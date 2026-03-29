package sqsutil

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// QueueConfig holds the resolved names and URLs for the per-instance FIFO queue.
type QueueConfig struct {
	// Name is the full SQS queue name, e.g. "shard-a-3d4f.fifo"
	Name string
	// URL is the SQS queue URL returned by CreateQueue / GetQueueUrl.
	URL string
	// ARN is the SQS queue ARN, needed when subscribing to an SNS topic.
	ARN string
}

// CreateFIFOQueue creates (or reuses) a per-instance FIFO SQS queue whose name
// is derived from the shard ID and a short hash of the local machine's outbound
// IP address:
//
//	<shardID>-<hex4(sha256(ip))>.fifo
//
// The queue is created with:
//   - ContentBasedDeduplication = true  (dedup by message body hash)
//   - FifoQueue = true
//   - VisibilityTimeout = visibilityTimeoutSec
//   - MessageRetentionPeriod = 1 hour (catch-up window only; deleted after bootstrap)
//
// If the queue already exists (e.g. the process restarted) CreateQueue returns
// success and the existing URL — this function handles that transparently.
func CreateFIFOQueue(ctx context.Context, shardID string, visibilityTimeoutSec int) (*QueueConfig, error) {
	name := buildQueueName(shardID)
	log.Printf("[sqs] creating FIFO queue %q …", name)

	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("sqs: load AWS config: %w", err)
	}
	client := awssqs.NewFromConfig(cfg)

	out, err := client.CreateQueue(ctx, &awssqs.CreateQueueInput{
		QueueName: aws.String(name),
		Attributes: map[string]string{
			// Required for FIFO queues.
			string(types.QueueAttributeNameFifoQueue):                 "true",
			string(types.QueueAttributeNameContentBasedDeduplication): "true",
			// Visibility timeout must be ≥ processing time.
			string(types.QueueAttributeNameVisibilityTimeout): fmt.Sprintf("%d", visibilityTimeoutSec),
			// Keep messages for 1 hour — more than enough for catch-up.
			// After bootstrap the queue is deleted entirely.
			string(types.QueueAttributeNameMessageRetentionPeriod): "3600",
		},
	})
	if err != nil {
		return nil, fmt.Errorf("sqs: CreateQueue %q: %w", name, err)
	}

	queueURL := aws.ToString(out.QueueUrl)

	// Fetch the ARN so the caller can subscribe to SNS.
	arnOut, err := client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl:       aws.String(queueURL),
		AttributeNames: []types.QueueAttributeName{types.QueueAttributeNameQueueArn},
	})
	if err != nil {
		return nil, fmt.Errorf("sqs: GetQueueAttributes %q: %w", name, err)
	}
	queueARN := arnOut.Attributes[string(types.QueueAttributeNameQueueArn)]

	log.Printf("[sqs] queue ready — name=%s url=%s", name, queueURL)
	return &QueueConfig{Name: name, URL: queueURL, ARN: queueARN}, nil
}

// DeleteQueue permanently deletes the queue. Call this after bootstrap is
// complete — the per-instance replay queue is no longer needed once the app
// has caught up and switched to the permanent event source.
func DeleteQueue(ctx context.Context, queueURL string) error {
	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return fmt.Errorf("sqs: load AWS config: %w", err)
	}
	client := awssqs.NewFromConfig(cfg)

	_, err = client.DeleteQueue(ctx, &awssqs.DeleteQueueInput{
		QueueUrl: aws.String(queueURL),
	})
	if err != nil {
		return fmt.Errorf("sqs: DeleteQueue %q: %w", queueURL, err)
	}
	log.Printf("[sqs] queue deleted — %s", queueURL)
	return nil
}

// ReceiveMessages fetches up to maxMessages from the FIFO queue with long polling.
// It is a thin convenience wrapper — the Consumer in src/queue drives the loop.
func ReceiveMessages(ctx context.Context, client *awssqs.Client, queueURL string, maxMessages int32, waitSec int32) ([]types.Message, error) {
	out, err := client.ReceiveMessage(ctx, &awssqs.ReceiveMessageInput{
		QueueUrl:              aws.String(queueURL),
		MaxNumberOfMessages:   maxMessages,
		WaitTimeSeconds:       waitSec,
		MessageAttributeNames: []string{"All"},
		AttributeNames:        []types.QueueAttributeName{types.QueueAttributeNameAll},
	})
	if err != nil {
		return nil, err
	}
	return out.Messages, nil
}

// DeleteMessage removes a successfully processed message from the queue.
func DeleteMessage(ctx context.Context, client *awssqs.Client, queueURL string, receiptHandle *string) error {
	_, err := client.DeleteMessage(ctx, &awssqs.DeleteMessageInput{
		QueueUrl:      aws.String(queueURL),
		ReceiptHandle: receiptHandle,
	})
	return err
}

// NewClient returns an SQS client using the default credential chain.
func NewClient(ctx context.Context) (*awssqs.Client, error) {
	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("sqs: load AWS config: %w", err)
	}
	return awssqs.NewFromConfig(cfg), nil
}

// ApproximateMessageCount returns the number of messages currently visible in
// the queue (ApproximateNumberOfMessages attribute). Used during catch-up to
// determine whether the queue is drained.
func ApproximateMessageCount(ctx context.Context, client *awssqs.Client, queueURL string) (int64, error) {
	out, err := client.GetQueueAttributes(ctx, &awssqs.GetQueueAttributesInput{
		QueueUrl: aws.String(queueURL),
		AttributeNames: []types.QueueAttributeName{
			types.QueueAttributeNameApproximateNumberOfMessages,
			types.QueueAttributeNameApproximateNumberOfMessagesNotVisible,
		},
	})
	if err != nil {
		return 0, err
	}
	var total int64
	if v, ok := out.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessages)]; ok {
		var n int64
		fmt.Sscanf(v, "%d", &n)
		total += n
	}
	if v, ok := out.Attributes[string(types.QueueAttributeNameApproximateNumberOfMessagesNotVisible)]; ok {
		var n int64
		fmt.Sscanf(v, "%d", &n)
		total += n
	}
	return total, nil
}

// ── helpers ───────────────────────────────────────────────────────────────────

// buildQueueName returns "<shardID>-<hex4(sha256(localIP))>.fifo".
// The short IP hash makes the name unique per instance while staying human-readable.
// Override the resolved IP with the LOCAL_IP env var for local development.
func buildQueueName(shardID string) string {
	ip := localIP()
	h := sha256.Sum256([]byte(ip))
	// Use the first 4 bytes → 8 hex chars; take the first 4 for brevity.
	shortHash := fmt.Sprintf("%x", h[:2]) // 4 hex chars
	name := fmt.Sprintf("%s-%s.fifo", strings.ToLower(shardID), shortHash)
	return name
}

// localIP returns the machine's preferred outbound IP address.
// Falls back to "127.0.0.1" if no network interface is available.
func localIP() string {
	if v := os.Getenv("LOCAL_IP"); v != "" {
		return v
	}
	// Dial a public address without actually sending any packets.
	conn, err := net.DialTimeout("udp", "8.8.8.8:80", time.Second)
	if err != nil {
		return "127.0.0.1"
	}
	defer conn.Close()
	return conn.LocalAddr().(*net.UDPAddr).IP.String()
}
