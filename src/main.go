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

	// ── Seed / bootstrap strategy (SEED_SOURCE env var) ──────────────────────
	//
	//   SEED_SOURCE=local  (default)
	//     Generates WarmUpSeedCount random grants in-process on first start.
	//     Subsequent starts find data already present and skip generation.
	//     No AWS calls — good for local development and load testing.
	//
	//   SEED_SOURCE=s3  (production)
	//     Runs the full bootstrap sequence:
	//       1. Stream S3 backup → BadgerDB
	//       2. Create per-instance FIFO SQS queue
	//       3. SNS replay from snapshot timestamp
	//       4. Catch-up consumer until lag < CATCHUP_LAG_SECONDS
	//     Then keeps the queue alive for live event consumption.
	//
	var liveCancel context.CancelFunc
	var queueCfg *sqsutil.QueueConfig

	switch src := seedSource(); src {
	case "s3":
		bootCtx, bootCancel := context.WithCancel(context.Background())
		defer bootCancel()

		queueCfg, err = bootstrap.Run(bootCtx, s, bootstrap.Options{})
		if err != nil {
			log.Fatalf("bootstrap failed: %v", err)
		}

		// Start live consumer on the same FIFO queue.
		sqsClient, sqsErr := sqsutil.NewClient(context.Background())
		if sqsErr != nil {
			log.Fatalf("failed to create SQS client: %v", sqsErr)
		}
		var liveCtx context.Context
		liveCtx, liveCancel = context.WithCancel(context.Background())
		go queue.NewConsumer(sqsClient, queueCfg.URL, s).Start(liveCtx)
		log.Printf("live consumer started — queue: %s", queueCfg.Name)

	default: // "local" or unset
		if src != "local" {
			log.Printf("[warn] unknown SEED_SOURCE=%q — falling back to local", src)
		}
		// Generates data when empty; warms block cache on every start.
		if err := s.WarmUp(config.WarmUpSeedCount, config.WarmUpSeedWorkers); err != nil {
			log.Fatalf("store warm-up failed: %v", err)
		}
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

	// Stop live consumer (only running in s3 mode).
	if liveCancel != nil {
		liveCancel()
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutCtx); err != nil {
		log.Fatalf("forced shutdown: %v", err)
	}
	log.Println("server stopped")

	// Delete the per-instance FIFO queue — only exists in s3/bootstrap mode.
	if queueCfg != nil {
		log.Printf("deleting SQS queue %s…", queueCfg.Name)
		if err := sqsutil.DeleteQueue(context.Background(), queueCfg.URL); err != nil {
			log.Printf("WARNING: failed to delete SQS queue: %v", err)
		} else {
			log.Println("SQS queue deleted")
		}
	}
}

// seedSource returns the value of the SEED_SOURCE env var, defaulting to
// "local". Supported values:
//
//	"local" — generate WarmUpSeedCount records in-process (default)
//	"s3"    — full bootstrap: S3 restore + SQS FIFO queue + SNS replay
func seedSource() string {
	if v := os.Getenv("SEED_SOURCE"); v != "" {
		return v
	}
	return "local"
}
