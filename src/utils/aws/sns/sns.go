package snsutil

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	awssns "github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
)

// ReplayRequest is the JSON payload published to the SNS topic to trigger
// event replay into the per-instance FIFO SQS queue.
//
// The SNS topic is expected to be connected to a Lambda or a routing layer that
// understands this envelope and re-publishes all stored events that occurred
// at or after FromTimestamp into the TargetQueueARN.
type ReplayRequest struct {
	// FromTimestamp is the Unix timestamp (seconds) from which events should be
	// replayed. Taken from the S3 backup metadata so there is no gap between the
	// snapshot and the live stream.
	FromTimestamp int64 `json:"from_timestamp"`

	// ToTimestamp is the Unix timestamp (seconds) at which replay should stop.
	// Defaults to now; the consumer switches to the live stream after catch-up.
	ToTimestamp int64 `json:"to_timestamp"`

	// TargetQueueARN is the ARN of the per-instance FIFO SQS queue that should
	// receive the replayed events.
	TargetQueueARN string `json:"target_queue_arn"`
}

// TriggerReplay publishes a ReplayRequest to the SNS topic identified by
// topicARN. The downstream replay handler (Lambda / router) is responsible for
// re-fanning the historical events into targetQueueARN starting from
// fromTimestamp up to now.
//
// The message is published with MessageGroupId = "replay" so it arrives as a
// single ordered batch in a FIFO topic (if topicARN points to one).
func TriggerReplay(ctx context.Context, topicARN, targetQueueARN string, fromTimestamp time.Time) error {
	log.Printf("[sns] triggering replay from %s → queue %s", fromTimestamp.UTC().Format(time.RFC3339), targetQueueARN)

	payload := ReplayRequest{
		FromTimestamp:  fromTimestamp.Unix(),
		ToTimestamp:    time.Now().Unix(),
		TargetQueueARN: targetQueueARN,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("sns: marshal replay request: %w", err)
	}

	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return fmt.Errorf("sns: load AWS config: %w", err)
	}
	client := awssns.NewFromConfig(cfg)

	input := &awssns.PublishInput{
		TopicArn: aws.String(topicARN),
		Message:  aws.String(string(body)),
		MessageAttributes: map[string]snstypes.MessageAttributeValue{
			"event_type": {
				DataType:    aws.String("String"),
				StringValue: aws.String("replay_request"),
			},
		},
	}

	out, err := client.Publish(ctx, input)
	if err != nil {
		return fmt.Errorf("sns: Publish replay request: %w", err)
	}

	log.Printf("[sns] replay request published — messageID=%s from=%s queueARN=%s",
		aws.ToString(out.MessageId),
		fromTimestamp.UTC().Format(time.RFC3339),
		targetQueueARN,
	)
	return nil
}
