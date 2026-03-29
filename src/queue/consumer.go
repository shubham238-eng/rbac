package queue

import (
	"context"
	"encoding/json"
	"log"
	"sync/atomic"
	"time"

	awssqs "github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"

	"rbac/src/db"
	sqsutil "rbac/src/utils/aws/sqs"
)

const (
	// batchSize is the SQS receive batch size (AWS max = 10).
	batchSize = 10

	// longPollSeconds holds the connection open waiting for messages.
	// 20 s is the AWS maximum; reduces API calls by ~95 % on sparse queues.
	longPollSeconds = 20
)

// Consumer polls a FIFO SQS queue, applies grant/revoke events to the local
// store, and tracks the event timestamp lag so the bootstrap orchestrator can
// know when catch-up is complete.
//
// Two operating modes
//
//	CatchUp mode (during bootstrap):
//	  The consumer drains the per-instance replay FIFO queue populated by the
//	  SNS replay trigger. It signals Ready() when:
//	    (a) the last processed event's EventTS is within catchUpLagSeconds of now, AND
//	    (b) the queue reports ≈ 0 in-flight + visible messages.
//	  The ready channel is closed exactly once.
//
//	Live mode (after bootstrap):
//	  Normal at-least-once consumption of the permanent event queue.
//	  Ready() returns a closed channel immediately in this mode.
type Consumer struct {
	client            *awssqs.Client
	queueURL          string
	store             *db.RBACStore
	catchUpLagSeconds int64  // max acceptable lag in seconds to declare ready
	catchUpMode       bool   // true while draining the replay queue
	readyCh           chan struct{}
	readyClosed       uint32 // atomic: 1 once readyCh has been closed
	lastEventTS       int64  // atomic: unix seconds of the last processed event
}

// NewConsumer creates a Consumer for live (non-catch-up) use.
// The consumer's Ready() channel is already closed on return.
func NewConsumer(client *awssqs.Client, queueURL string, s *db.RBACStore) *Consumer {
	c := &Consumer{
		client:   client,
		queueURL: queueURL,
		store:    s,
		readyCh:  make(chan struct{}),
	}
	c.markReady() // live consumers are always "ready"
	return c
}

// NewCatchUpConsumer creates a Consumer in catch-up mode.
// Ready() blocks until the replay lag drops below catchUpLagSeconds AND the
// queue is drained. The caller should call Start in a goroutine and wait on
// Ready() before opening the HTTP server.
func NewCatchUpConsumer(client *awssqs.Client, queueURL string, s *db.RBACStore, catchUpLagSeconds int64) *Consumer {
	return &Consumer{
		client:            client,
		queueURL:          queueURL,
		store:             s,
		catchUpLagSeconds: catchUpLagSeconds,
		catchUpMode:       true,
		readyCh:           make(chan struct{}),
	}
}

// Ready returns a channel that is closed when the consumer has caught up with
// the replay queue. In live mode it is already closed.
func (c *Consumer) Ready() <-chan struct{} {
	return c.readyCh
}

// Start begins the polling loop in the calling goroutine.
// Cancel ctx to stop it cleanly. In catch-up mode the loop exits automatically
// once Ready() is signalled.
func (c *Consumer) Start(ctx context.Context) {
	log.Printf("[queue] consumer started — queue=%s catchUp=%v lagSec=%d",
		c.queueURL, c.catchUpMode, c.catchUpLagSeconds)

	for {
		select {
		case <-ctx.Done():
			log.Println("[queue] consumer stopped")
			return
		default:
		}

		// In catch-up mode: exit once ready.
		if c.catchUpMode {
			select {
			case <-c.readyCh:
				log.Println("[queue] catch-up complete — consumer exiting")
				return
			default:
			}
		}

		msgs, err := sqsutil.ReceiveMessages(ctx, c.client, c.queueURL, batchSize, longPollSeconds)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[queue] consumer stopped")
				return
			}
			log.Printf("[queue] receive error: %v — retrying in 5s", err)
			time.Sleep(5 * time.Second)
			continue
		}

		for _, msg := range msgs {
			c.handle(ctx, msg)
		}

		// After each batch, check whether we have caught up.
		if c.catchUpMode {
			c.checkReady(ctx)
		}
	}
}

// ── internal ──────────────────────────────────────────────────────────────────

// handle processes a single SQS message and deletes it on success.
func (c *Consumer) handle(ctx context.Context, msg types.Message) {
	if msg.Body == nil {
		_ = sqsutil.DeleteMessage(ctx, c.client, c.queueURL, msg.ReceiptHandle)
		return
	}

	var event PermissionEvent
	if err := json.Unmarshal([]byte(*msg.Body), &event); err != nil {
		log.Printf("[queue] bad message body (id=%s): %v — skipping (DLQ handles retries)", safeID(msg), err)
		// Do NOT delete — let the DLQ policy handle it after N retries.
		return
	}

	if err := c.apply(event); err != nil {
		log.Printf("[queue] failed to apply event (id=%s op=%s): %v — will retry", safeID(msg), event.Operation, err)
		return
	}

	// Record the event timestamp for lag tracking.
	if ts := event.EventTS; ts > 0 {
		atomic.StoreInt64(&c.lastEventTS, ts)
	}

	// Success — delete so the message is never re-delivered.
	if err := sqsutil.DeleteMessage(ctx, c.client, c.queueURL, msg.ReceiptHandle); err != nil {
		log.Printf("[queue] delete failed (id=%s): %v", safeID(msg), err)
	}
}

// apply writes a single PermissionEvent to the local store.
func (c *Consumer) apply(e PermissionEvent) error {
	switch e.Operation {
	case "grant":
		return c.store.Grant(e.Namespace, e.ResourceType, e.UserID, e.Resource, e.Action)
	case "revoke":
		return c.store.Revoke(e.Namespace, e.ResourceType, e.UserID, e.Resource, e.Action)
	default:
		log.Printf("[queue] unknown operation %q — skipping", e.Operation)
		return nil
	}
}

// checkReady evaluates catch-up completion criteria:
//
//  1. The last processed event's EventTS must be within catchUpLagSeconds of now.
//  2. The queue must report ≈ 0 visible + in-flight messages.
//
// When both are true it closes readyCh exactly once.
func (c *Consumer) checkReady(ctx context.Context) {
	lastTS := atomic.LoadInt64(&c.lastEventTS)
	if lastTS == 0 {
		return // haven't processed any events yet
	}

	lagSec := time.Now().Unix() - lastTS
	if lagSec > c.catchUpLagSeconds {
		return // still too far behind
	}

	// Check queue depth.
	depth, err := sqsutil.ApproximateMessageCount(ctx, c.client, c.queueURL)
	if err != nil {
		log.Printf("[queue] checkReady: queue depth error: %v", err)
		return
	}
	if depth > int64(batchSize) {
		return // still messages in flight — keep consuming
	}

	log.Printf("[queue] catch-up criteria met — lagSec=%d queueDepth=%d", lagSec, depth)
	c.markReady()
}

// markReady closes readyCh exactly once (atomic guard prevents double-close).
func (c *Consumer) markReady() {
	if atomic.CompareAndSwapUint32(&c.readyClosed, 0, 1) {
		close(c.readyCh)
	}
}

func safeID(msg types.Message) string {
	if msg.MessageId != nil {
		return *msg.MessageId
	}
	return "unknown"
}
