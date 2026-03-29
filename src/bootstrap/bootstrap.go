// Package bootstrap orchestrates the RBAC service startup sequence:
//
//  1. Open BadgerDB
//  2. In parallel:
//     a. Stream the S3 backup into BadgerDB (RestoreFromS3)
//     b. Create the per-instance FIFO SQS replay queue
//  3. Read the snapshot's StartTimestamp from S3 object metadata
//  4. Trigger SNS replay: ask the replay handler to re-publish all events that
//     occurred at or after StartTimestamp into our FIFO queue
//  5. Start the catch-up consumer; block until its lag drops below
//     CatchUpLagSeconds (default 120 s) AND the queue is drained
//  6. Return the QueueConfig to the caller — the queue stays alive for live
//     event consumption and must be deleted by the caller on server shutdown.
//
// All AWS service logic lives in src/utils/aws/{s3,sqs,sns}.
// The db package has no AWS imports; data crosses the boundary via io.Reader/Writer.
package bootstrap

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"rbac/src/config"
	"rbac/src/db"
	"rbac/src/queue"
	s3util "rbac/src/utils/aws/s3"
	snsutil "rbac/src/utils/aws/sns"
	sqsutil "rbac/src/utils/aws/sqs"
)

// Options controls the bootstrap process. All fields have config-driven defaults
// so callers can pass an empty Options{} for standard behaviour.
type Options struct {
	// S3Bucket / S3Key identify the BadgerDB backup object.
	S3Bucket string
	S3Key    string

	// SNSTopicARN is the ARN of the SNS topic that the replay handler listens on.
	// If empty, the SNS replay step is skipped (useful for local dev without AWS).
	SNSTopicARN string

	// ShardID is the logical shard identifier. Combined with a hash of the local
	// IP to form the per-instance FIFO queue name: "<shardID>-<hex4>.fifo".
	ShardID string

	// SQSVisibilityTimeoutSec is the SQS message visibility timeout in seconds.
	// Must be greater than the worst-case event processing time.
	SQSVisibilityTimeoutSec int

	// CatchUpLagSeconds is the maximum acceptable event lag (in seconds) before
	// the consumer declares itself ready. Default: 120 (2 minutes).
	CatchUpLagSeconds int64
}

// defaults fills in any zero-value Options fields from config / environment.
func (o *Options) defaults() {
	if o.S3Bucket == "" {
		if v := os.Getenv("S3_BUCKET"); v != "" {
			o.S3Bucket = v
		} else {
			o.S3Bucket = config.S3Bucket
		}
	}
	if o.S3Key == "" {
		if v := os.Getenv("S3_KEY"); v != "" {
			o.S3Key = v
		} else {
			o.S3Key = config.S3BackupKey
		}
	}
	if o.SNSTopicARN == "" {
		o.SNSTopicARN = os.Getenv("SNS_TOPIC_ARN") // empty → skip SNS step
	}
	if o.ShardID == "" {
		if v := os.Getenv("SHARD_ID"); v != "" {
			o.ShardID = v
		} else {
			o.ShardID = config.DefaultShardID
		}
	}
	if o.SQSVisibilityTimeoutSec == 0 {
		o.SQSVisibilityTimeoutSec = config.SQSVisibilityTimeoutSec
	}
	if o.CatchUpLagSeconds == 0 {
		o.CatchUpLagSeconds = config.CatchUpLagSeconds
	}
}

// Run executes the full bootstrap sequence and blocks until the store is ready
// to serve live traffic. It returns an error only on unrecoverable failures;
// the caller should log.Fatalf on error.
//
// Sequence
//
//	Phase 1 — parallel:
//	  goroutine A: s3util.RestoreFromS3  → streams backup into store
//	  goroutine B: sqsutil.CreateFIFOQueue → creates per-instance replay queue
//
//	Phase 2 — after both goroutines complete:
//	  s3util.GetMetadata → read snapshot StartTimestamp
//	  store.WarmUp(0,0)  → prime block cache + seed permCount atomic
//
//	Phase 3 — replay:
//	  snsutil.TriggerReplay(topicARN, queueARN, startTimestamp)
//
//	Phase 4 — catch-up:
//	  queue.NewCatchUpConsumer → polls FIFO queue until lag < CatchUpLagSeconds
//	  <-consumer.Ready()      → blocks here
//
//	Phase 5 — return QueueConfig:
//	  Caller continues consuming live events from this queue.
//	  Caller must call sqsutil.DeleteQueue on server shutdown.
func Run(ctx context.Context, store *db.RBACStore, opts Options) (*sqsutil.QueueConfig, error) {
	opts.defaults()

	log.Println("[bootstrap] starting — phase 1: S3 restore + SQS queue creation (parallel)")

	// ── Phase 1: parallel S3 restore and FIFO queue creation ─────────────────
	var (
		wg       sync.WaitGroup
		s3Err    error
		sqsErr   error
		queueCfg *sqsutil.QueueConfig
	)

	wg.Add(2)

	// Goroutine A — stream S3 backup into BadgerDB.
	go func() {
		defer wg.Done()
		s3Err = s3util.RestoreFromS3(ctx, store, opts.S3Bucket, opts.S3Key)
		if s3Err != nil {
			log.Printf("[bootstrap] S3 restore error: %v", s3Err)
		} else {
			log.Println("[bootstrap] S3 restore complete")
		}
	}()

	// Goroutine B — create the per-instance FIFO replay queue.
	go func() {
		defer wg.Done()
		queueCfg, sqsErr = sqsutil.CreateFIFOQueue(ctx, opts.ShardID, opts.SQSVisibilityTimeoutSec)
		if sqsErr != nil {
			log.Printf("[bootstrap] SQS queue creation error: %v", sqsErr)
		} else {
			log.Printf("[bootstrap] replay queue ready — %s", queueCfg.URL)
		}
	}()

	wg.Wait()

	if s3Err != nil {
		return nil, fmt.Errorf("bootstrap: S3 restore failed: %w", s3Err)
	}
	if sqsErr != nil {
		return nil, fmt.Errorf("bootstrap: SQS queue creation failed: %w", sqsErr)
	}

	// ── Phase 2: read snapshot metadata + warm block cache ───────────────────
	log.Println("[bootstrap] phase 2: reading snapshot metadata and warming block cache")

	meta, err := s3util.GetMetadata(ctx, opts.S3Bucket, opts.S3Key)
	if err != nil {
		return nil, fmt.Errorf("bootstrap: read S3 metadata: %w", err)
	}

	if meta.StartTimestamp.IsZero() {
		log.Println("[bootstrap] WARNING: snapshot metadata has no StartTimestamp — using (now - CatchUpLag) as fallback")
		meta.StartTimestamp = time.Now().Add(-time.Duration(opts.CatchUpLagSeconds) * time.Second)
	}
	log.Printf("[bootstrap] snapshot StartTimestamp = %s", meta.StartTimestamp.UTC().Format(time.RFC3339))

	// Warm block cache and seed the in-memory permCount atomic.
	// count=0 → skip data generation; the store was just restored from S3.
	if err := store.WarmUp(0, 0); err != nil {
		return nil, fmt.Errorf("bootstrap: warm-up after S3 restore: %w", err)
	}

	// ── Phase 3: trigger SNS replay ───────────────────────────────────────────
	if opts.SNSTopicARN != "" {
		log.Println("[bootstrap] phase 3: triggering SNS replay")
		if err := snsutil.TriggerReplay(ctx, opts.SNSTopicARN, queueCfg.ARN, meta.StartTimestamp); err != nil {
			return nil, fmt.Errorf("bootstrap: SNS replay trigger: %w", err)
		}
	} else {
		log.Println("[bootstrap] phase 3: SNS_TOPIC_ARN not set — skipping replay (local/dev mode)")
	}

	// ── Phase 4: catch-up consumer ────────────────────────────────────────────
	log.Printf("[bootstrap] phase 4: consuming replay queue until lag < %ds", opts.CatchUpLagSeconds)

	sqsClient, err := sqsutil.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("bootstrap: create SQS client: %w", err)
	}

	consumer := queue.NewCatchUpConsumer(sqsClient, queueCfg.URL, store, opts.CatchUpLagSeconds)

	consumerCtx, consumerCancel := context.WithCancel(ctx)
	defer consumerCancel()
	go consumer.Start(consumerCtx)

	// Block until the consumer declares itself ready or the parent context is
	// cancelled (e.g. SIGTERM during startup).
	select {
	case <-consumer.Ready():
		log.Println("[bootstrap] ━━━ STORE READY — catch-up complete ━━━")
	case <-ctx.Done():
		consumerCancel()
		return nil, fmt.Errorf("bootstrap: context cancelled during catch-up: %w", ctx.Err())
	}

	consumerCancel() // stop the catch-up consumer goroutine

	// Return the queue config — caller continues consuming live events from this
	// queue and is responsible for calling sqsutil.DeleteQueue on server shutdown.
	return queueCfg, nil
}
