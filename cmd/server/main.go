package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"rbac/src/config"
	"rbac/src/db"
	awsutil "rbac/src/utils/aws"
	"rbac/src/router"
	"rbac/src/syncer"
)

// seedSource returns the value of the SEED_SOURCE env var, defaulting to
// "local". Supported values:
//
//	"local" — generate WarmUpSeedCount records in-process (default)
//	"s3"    — download a pre-built BadgerDB backup from S3
func seedSource() string {
	if v := os.Getenv("SEED_SOURCE"); v != "" {
		return v
	}
	return "local"
}

func main() {
	// ── BadgerDB – permissions ─────────────────────────────────────────────────
	s, err := db.New(config.BadgerDir, config.MemTableSize, config.BlockCacheSize, config.IndexCacheSize)
	if err != nil {
		log.Fatalf("failed to open store: %v", err)
	}
	defer s.Close()

	// ── Seed strategy (controlled by SEED_SOURCE env var) ────────────────────
	//
	//  SEED_SOURCE=local (default)
	//      Generates WarmUpSeedCount random grants in-process on first startup.
	//      Subsequent startups find data already present and skip generation.
	//
	//  SEED_SOURCE=s3
	//      Downloads a pre-built BadgerDB backup from S3 (fast: ~5–10 s on EC2)
	//      then warms the block cache with a key-only scan.
	//      Set S3_BUCKET / S3_KEY env vars to override the defaults.
	switch src := seedSource(); src {
	case "s3":
		bucket := os.Getenv("S3_BUCKET")
		if bucket == "" {
			bucket = config.S3Bucket
		}
		key := os.Getenv("S3_KEY")
		if key == "" {
			key = config.S3BackupKey
		}
		if err := awsutil.RestoreFromS3(context.Background(), s, bucket, key); err != nil {
			log.Fatalf("s3 restore failed: %v", err)
		}
		// Warm block cache + seed permCount (no data generation — store already full).
		if err := s.WarmUp(0, 0); err != nil {
			log.Fatalf("store warm-up after s3 restore failed: %v", err)
		}
	default: // "local" or anything else
		if src != "local" {
			log.Printf("[warn] unknown SEED_SOURCE=%q — falling back to local", src)
		}
		// Generates data when empty; warms block cache on every start.
		if err := s.WarmUp(config.WarmUpSeedCount, config.WarmUpSeedWorkers); err != nil {
			log.Fatalf("store warm-up failed: %v", err)
		}
	}
	log.Println("━━━ STORE READY — safe to run load test ━━━")

	// ── BadgerDB – grants ─────────────────────────────────────────────────────
	// Separate BadgerDB instance with a much smaller 128 MB RAM budget.
	// Maps gi:<namespace>:<grantID> → []userID (null-byte-delimited).
	gs, err := db.NewGrantStore(config.GrantBadgerDir, config.GrantMemTableSize, config.GrantValueThreshold)
	if err != nil {
		log.Fatalf("failed to open grant store: %v", err)
	}
	defer gs.Close()

	// ── Namespace mapper ────────────────────────────────────────────────────────
	// Loads UUID → compact-int mapping from AWS Secrets Manager on startup.
	// The compact int is used as the namespace segment in all BadgerDB keys
	// instead of the full UUID, keeping keys short and dense.
	nsMapper, err := awsutil.New(context.Background(), config.NamespaceSecretName)
	if err != nil {
		log.Fatalf("failed to load namespace map: %v", err)
	}
	nsCtx, nsCancel := context.WithCancel(context.Background())
	defer nsCancel()
	go nsMapper.Start(nsCtx, time.Duration(config.NamespaceRefreshInterval)*time.Second)
	log.Printf("namespace mapper ready (%d namespaces)", nsMapper.Len())

	// ── Gin router ────────────────────────────────────────────────────────────
	r := router.Setup(s)

	// ── Background BadgerDB GC ────────────────────────────────────────────────
	// Reclaims stale MVCC versions from the value log every 5 minutes.
	// Prevents the compaction-pause tail-latency spikes seen under sustained load.
	gcCtx, gcCancel := context.WithCancel(context.Background())
	defer gcCancel()
	go s.RunBackgroundGC(gcCtx, 5*time.Minute)

	// ── Background syncer ─────────────────────────────────────────────────────
	// Periodically fetches the full permission set from the upstream source and
	// applies it to the local BadgerDB so the cache stays up-to-date even when
	// SQS events are missed. Interval is randomised between 30 and 45 seconds
	// to spread load across replicas.
	syncCtx, syncCancel := context.WithCancel(context.Background())
	defer syncCancel()
	go syncer.New("", s).Start(syncCtx)

	// ── HTTP server ───────────────────────────────────────────────────────────
	server := &http.Server{
		Addr:         config.ServerAddr,
		Handler:      r,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	// Graceful shutdown on SIGINT / SIGTERM.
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
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("forced shutdown: %v", err)
	}
	log.Println("server stopped")
}
