package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"rbac/src/bootstrap"
	"rbac/src/config"
	"rbac/src/db"
	"rbac/src/queue"
	"rbac/src/router"
	"rbac/src/syncer"
	"rbac/src/utils/aws/secretsmanager"
	sqsutil "rbac/src/utils/aws/sqs"
)

func main() {
	// ── BadgerDB – permissions ─────────────────────────────────────────────────
	s, err := db.New(config.BadgerDir, config.MemTableSize, config.BlockCacheSize, config.IndexCacheSize)
	if err != nil {
		log.Fatalf("failed to open store: %v", err)
	}
	defer s.Close()

	// ── Bootstrap ──────────────────────────────────────────────────────────────
	// Blocks until the store is fully loaded and caught up with live events.
	//
	// Sequence (see src/bootstrap/bootstrap.go for full details):
	//   Phase 1 (parallel):
	//     a. Stream S3 backup → BadgerDB via s3util.RestoreFromS3
	//     b. Create per-instance FIFO SQS queue  (<SHARD_ID>-<hex4(ip)>.fifo)
	//   Phase 2: read snapshot StartTimestamp from S3 metadata + warm block cache
	//   Phase 3: publish SNS replay request → events from StartTimestamp → now
	//             land in the FIFO queue in order
	//   Phase 4: consume FIFO queue until lag < CATCHUP_LAG_SECONDS (default 2 min)
	//   Phase 5: return QueueConfig — live consumer keeps running; deleted on shutdown
	//
	// Set SNS_TOPIC_ARN="" to skip the SNS replay step (local/dev mode).
	bootCtx, bootCancel := context.WithCancel(context.Background())
	defer bootCancel()

	queueCfg, err := bootstrap.Run(bootCtx, s, bootstrap.Options{})
	if err != nil {
		log.Fatalf("bootstrap failed: %v", err)
	}
	log.Println("━━━ STORE READY — safe to serve traffic ━━━")

	// ── BadgerDB – grants ──────────────────────────────────────────────────────
	gs, err := db.NewGrantStore(config.GrantBadgerDir, config.GrantMemTableSize, config.GrantValueThreshold)
	if err != nil {
		log.Fatalf("failed to open grant store: %v", err)
	}
	defer gs.Close()

	// ── Namespace mapper (AWS Secrets Manager) ─────────────────────────────────
	nsMapper, err := secretsmanager.New(context.Background(), config.NamespaceSecretName)
	if err != nil {
		log.Fatalf("failed to load namespace map: %v", err)
	}
	nsCtx, nsCancel := context.WithCancel(context.Background())
	defer nsCancel()
	go nsMapper.Start(nsCtx, time.Duration(config.NamespaceRefreshInterval)*time.Second)
	log.Printf("namespace mapper ready (%d namespaces)", nsMapper.Len())

	// ── Live SQS consumer ──────────────────────────────────────────────────────
	// Re-use the same FIFO queue that bootstrap used for catch-up. After catch-up
	// the queue continues receiving live events; this consumer processes them.
	sqsClient, err := sqsutil.NewClient(context.Background())
	if err != nil {
		log.Fatalf("failed to create SQS client: %v", err)
	}
	liveConsumer := queue.NewConsumer(sqsClient, queueCfg.URL, s)
	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	go liveConsumer.Start(liveCtx)
	log.Printf("live consumer started — queue: %s", queueCfg.Name)

	// ── Gin router ─────────────────────────────────────────────────────────────
	r := router.Setup(s)

	// ── Background BadgerDB GC ─────────────────────────────────────────────────
	gcCtx, gcCancel := context.WithCancel(context.Background())
	defer gcCancel()
	go s.RunBackgroundGC(gcCtx, 5*time.Minute)

	// ── Background syncer ──────────────────────────────────────────────────────
	// Periodically fetches the full permission set from the upstream source.
	syncCtx, syncCancel := context.WithCancel(context.Background())
	defer syncCancel()
	go syncer.New("", s).Start(syncCtx)

	// ── HTTP server ────────────────────────────────────────────────────────────
	server := &http.Server{
		Addr:         config.ServerAddr,
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("server running on http://localhost%s", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-quit
	log.Println("shutting down…")

	// Stop live consumer before closing the queue.
	liveCancel()

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutCtx); err != nil {
		log.Fatalf("forced shutdown: %v", err)
	}
	log.Println("server stopped")

	// Delete the per-instance FIFO queue now that the server is fully shut down.
	log.Printf("deleting SQS queue %s…", queueCfg.Name)
	if err := sqsutil.DeleteQueue(context.Background(), queueCfg.URL); err != nil {
		log.Printf("WARNING: failed to delete SQS queue: %v", err)
	} else {
		log.Println("SQS queue deleted")
	}
}

// seedSource returns the value of the SEED_SOURCE env var, defaulting to
// "local". Supported values:
//
//	"local" — generate WarmUpSeedCount records in-process (default)
//	"s3"    — download a pre-built BadgerDB backup from S3
