package s3util

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"rbac/src/db"
)

// BackupMeta holds metadata stored alongside the S3 backup object.
// It is written as S3 object metadata tags when the backup is uploaded and
// read back on restore so the caller knows the exact event timestamp to use
// as the SNS replay start point.
type BackupMeta struct {
	// StartTimestamp is the wall-clock time at which the BadgerDB snapshot was
	// taken. SNS replay should re-publish all events that occurred at or after
	// this time so there is no gap between the snapshot and the live stream.
	StartTimestamp time.Time
}

// GetMetadata fetches the object metadata for the given S3 key and returns
// the parsed BackupMeta. The StartTimestamp is stored in the object's
// user-defined metadata under the key "rbac-snapshot-ts" as a Unix epoch
// string (seconds). If the metadata key is absent the zero time is returned
// without error — the caller must decide how to handle that case.
func GetMetadata(ctx context.Context, bucket, key string) (*BackupMeta, error) {
	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("s3metadata: load AWS config: %w", err)
	}
	client := awss3.NewFromConfig(cfg)

	head, err := client.HeadObject(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("s3metadata: HeadObject s3://%s/%s: %w", bucket, key, err)
	}

	meta := &BackupMeta{}
	if tsStr, ok := head.Metadata["rbac-snapshot-ts"]; ok {
		epoch, err := strconv.ParseInt(tsStr, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("s3metadata: parse rbac-snapshot-ts %q: %w", tsStr, err)
		}
		meta.StartTimestamp = time.Unix(epoch, 0).UTC()
	}
	return meta, nil
}

// SnapshotMetadataHeaders returns the S3 user-metadata map to set when uploading
// a backup. The snapshot time is recorded so RestoreFromS3 callers can read it
// back via GetMetadata and pass it to the SNS replay trigger.
func SnapshotMetadataHeaders(snapshotAt time.Time) map[string]string {
	return map[string]string{
		"rbac-snapshot-ts": strconv.FormatInt(snapshotAt.Unix(), 10),
	}
}

// BackupToS3 streams a full BadgerDB backup to an S3 object.
//
// The backup is first written to a temp file (so we know the byte count for
// the Content-Length header required by PutObject), then uploaded in a single
// PUT request. The temp file is deleted after upload regardless of outcome.
//
// The upload records the snapshot time in S3 object metadata under the key
// "rbac-snapshot-ts" (Unix epoch string). Callers restore with RestoreFromS3
// then call GetMetadata to retrieve this timestamp and use it as the SNS replay
// start point — ensuring no events are missed between the snapshot and now.
//
// Flow: store.Backup(w) → temp file → S3 PutObject (with metadata)
// All AWS S3 logic lives here; the db package only sees an io.Writer.
func BackupToS3(ctx context.Context, store *db.RBACStore, bucket, key string) error {
	snapshotAt := time.Now().UTC() // record before the backup starts
	start := snapshotAt
	log.Printf("[s3] backing up to s3://%s/%s …", bucket, key)

	// ── Write backup to a temp file ───────────────────────────────────────────
	tmp, err := os.CreateTemp("", "rbac-backup-*.bak")
	if err != nil {
		return fmt.Errorf("s3backup: create temp file: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // always clean up

	// db.Backup writes via an io.Writer — no AWS dependency in the db package.
	if err = store.Backup(tmp); err != nil {
		tmp.Close()
		return fmt.Errorf("s3backup: db.Backup: %w", err)
	}

	// Seek back to the beginning so S3 reads the full file.
	if _, err = tmp.Seek(0, io.SeekStart); err != nil {
		tmp.Close()
		return fmt.Errorf("s3backup: seek to start: %w", err)
	}

	info, err := tmp.Stat()
	if err != nil {
		tmp.Close()
		return fmt.Errorf("s3backup: stat temp file: %w", err)
	}
	size := info.Size()
	log.Printf("[s3] backup written locally (%s) — uploading…", humanBytes(size))

	// ── Upload to S3 with snapshot metadata ───────────────────────────────────
	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		tmp.Close()
		return fmt.Errorf("s3backup: load AWS config: %w", err)
	}
	client := awss3.NewFromConfig(cfg)

	_, err = client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket:        aws.String(bucket),
		Key:           aws.String(key),
		Body:          tmp,
		ContentLength: aws.Int64(size),
		Metadata:      SnapshotMetadataHeaders(snapshotAt),
	})
	tmp.Close()
	if err != nil {
		return fmt.Errorf("s3backup: PutObject: %w", err)
	}

	log.Printf("[s3] backup uploaded — s3://%s/%s  size=%s  snapshotAt=%s  elapsed=%s",
		bucket, key, humanBytes(size),
		snapshotAt.Format(time.RFC3339),
		time.Since(start).Round(time.Millisecond))
	return nil
}

// RestoreFromS3 downloads a BadgerDB backup from S3 and replays it into the
// store. The S3 object body is streamed directly into db.Restore(r) —
// the full backup never has to land on disk a second time.
//
// Flow: S3 GetObject → resp.Body (io.Reader) → store.Restore(r)
// All AWS S3 logic lives here; the db package only sees an io.Reader.
//
// After RestoreFromS3 returns, call store.WarmUp(0, 0) to warm the block cache
// and seed the in-memory permCount atomic counter.
func RestoreFromS3(ctx context.Context, store *db.RBACStore, bucket, key string) error {
	start := time.Now()
	log.Printf("[s3] restoring from s3://%s/%s …", bucket, key)

	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return fmt.Errorf("s3restore: load AWS config: %w", err)
	}
	client := awss3.NewFromConfig(cfg)

	resp, err := client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("s3restore: GetObject: %w", err)
	}
	defer resp.Body.Close()

	if resp.ContentLength != nil {
		log.Printf("[s3] downloading %s…", humanBytes(*resp.ContentLength))
	}

	// db.Restore reads via an io.Reader — no AWS dependency in the db package.
	if err := store.Restore(resp.Body); err != nil {
		return fmt.Errorf("s3restore: db.Load: %w", err)
	}

	log.Printf("[s3] restore complete in %s", time.Since(start).Round(time.Millisecond))
	return nil
}

// humanBytes formats a byte count as a human-readable string (e.g. "1.1 GB").
func humanBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(b)/float64(div), "KMGTPE"[exp])
}
