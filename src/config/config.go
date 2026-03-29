package config

// Server configuration.
const (
	ServerAddr = ":8080"
)

// BadgerDB – permissions store configuration.
const (
	// MemTableSize is the LSM write buffer. 128 MB is enough for runtime
	// (almost no writes after seeding). Override with MEMTABLE_SIZE env var.
	MemTableSize = int64(128 * 1024 * 1024) // 128 MB

	// BlockCacheSize is BadgerDB's internal block cache — keeps hot SST blocks in
	// Go-managed RAM so reads never wait for an OS page-cache miss (SSD read).
	// With ZSTD the 20M dataset fits in ~1.1 GB compressed, so 1.5 GB covers ~95%.
	BlockCacheSize = int64(1536 * 1024 * 1024) // 1.5 GB

	// IndexCacheSize keeps Bloom-filter and index blocks in RAM, eliminating the
	// Bloom-filter disk read that precedes every point lookup.
	IndexCacheSize = int64(256 * 1024 * 1024) // 256 MB

	// BadgerDir is where BadgerDB persists its files on SSD.
	BadgerDir = "./data"
)

// BadgerDB – grant store configuration.
const (
	// GrantBadgerDir is where the grant-ID → []userID store persists its files.
	GrantBadgerDir = "./data-grants"

	// GrantMemTableSize caps the RAM the grant store uses for its LSM memtables.
	// Grants are metadata-only (no permission counters) so 128 MB is plenty.
	GrantMemTableSize = int64(128 * 1024 * 1024) // 128 MB

	// GrantValueThreshold is the max value size kept inside the LSM tree (RAM).
	// Entries with fewer than 512 userIDs in their list stay in memory;
	// larger lists spill to the value-log on SSD.
	GrantValueThreshold = int64(512)
)

// Namespace mapper configuration.
const (
	// NamespaceSecretName is the AWS Secrets Manager secret that holds the
	// namespace UUID → compact-integer mapping.
	// Override via NAMESPACE_SECRET_NAME environment variable at runtime.
	NamespaceSecretName = "rbac/namespaces"

	// NamespaceRefreshInterval is how often the mapper re-fetches the secret.
	NamespaceRefreshInterval = 15 * 60 // seconds
)

// Syncer configuration.
const (
	// SyncerEndpoint is the upstream URL that returns the full permission set.
	// Override via SYNCER_ENDPOINT environment variable at runtime.
	SyncerEndpoint = "http://localhost:9090/permissions/all"

	// SyncerMinInterval is the shortest wait between two sync cycles.
	SyncerMinInterval = 30 // seconds

	// SyncerMaxInterval is the longest wait between two sync cycles.
	// A random value in [SyncerMinInterval, SyncerMaxInterval] is chosen each
	// cycle so all replicas do not hammer the upstream at the exact same time.
	SyncerMaxInterval = 45 // seconds

	// SyncerHTTPTimeout caps the time spent waiting for the upstream response.
	SyncerHTTPTimeout = 10 // seconds

	// SyncerResourceRoutesEndpoint is the upstream URL that returns the full
	// set of known resource routes (namespace + resourceType + resource).
	// Override via SYNCER_RESOURCE_ROUTES_ENDPOINT environment variable.
	SyncerResourceRoutesEndpoint = "http://localhost:9090/resource-routes/all"
)

// WarmUp / data-generation configuration.
const (
	// WarmUpSeedCount is the number of unique permission grants to generate
	// when the store is found empty on startup. Set to 0 to skip generation.
	// Max unique combos = 100 × 200 × 5 × 100 × 5 = 50,000,000.
	WarmUpSeedCount = 20_000_000

	// WarmUpSeedWorkers is the number of parallel goroutines used during data
	// generation. Keep at 2× vCPU count to avoid context-switch overhead.
	// c6a.large = 2 vCPU → 4 workers; c6i.2xlarge = 8 vCPU → 16 workers.
	WarmUpSeedWorkers = 4
)

// S3 backup / restore configuration.
//
// Set the SEED_SOURCE environment variable to choose the startup strategy:
//
//	SEED_SOURCE=local  (default) — generate WarmUpSeedCount records locally
//	SEED_SOURCE=s3             — download a pre-built BadgerDB backup from S3
//
// S3Bucket and S3BackupKey can be overridden by the S3_BUCKET and S3_KEY env
// vars at runtime; the constants here serve as compile-time defaults.
const (
	// S3Bucket is the default S3 bucket that holds the BadgerDB backup.
	S3Bucket = "rbac-backups"

	// S3BackupKey is the default S3 object key for the BadgerDB backup.
	S3BackupKey = "badger/rbac-latest.bak"
)

// Bootstrap / catch-up configuration.
//
// On startup the service:
//   1. Streams the S3 backup into BadgerDB  (in parallel with step 2)
//   2. Creates a per-instance FIFO SQS queue named "<SHARD_ID>-<hex4(ip)>.fifo"
//   3. Reads the snapshot StartTimestamp from S3 object metadata
//   4. Triggers SNS replay: re-publishes all events from StartTimestamp → now
//      into the FIFO queue
//   5. Consumes the FIFO queue until the event lag < CatchUpLagSeconds
//   6. Deletes the temporary queue and opens the HTTP server
//
// Override any of these at runtime via the corresponding environment variable.
const (
	// DefaultShardID is the logical shard name used to prefix the FIFO queue.
	// Override with SHARD_ID env var.
	DefaultShardID = "rbac"

	// SQSVisibilityTimeoutSec is how long a received message is hidden from
	// other consumers. Must be longer than the worst-case processing time.
	// Override with SQS_VISIBILITY_TIMEOUT env var.
	SQSVisibilityTimeoutSec = 30

	// CatchUpLagSeconds is the maximum acceptable event lag (seconds) before
	// the catch-up consumer declares the store ready to serve traffic.
	// Default: 120 s (2 minutes).
	// Override with CATCHUP_LAG_SECONDS env var.
	CatchUpLagSeconds = int64(120)
)
