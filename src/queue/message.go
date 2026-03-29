package queue

import "time"

// PermissionEvent is the JSON body expected inside each SQS message.
// The upstream service publishes one event per permission change.
//
// FIFO ordering: events are grouped by MessageGroupId = namespace so all
// changes for a single namespace are applied in order.
//
// Example SQS message body:
//
//	{
//	  "operation":    "grant",
//	  "namespace":    "acme",
//	  "resource_type":"reports",
//	  "user_id":      "alice",
//	  "resource":     "report-42",
//	  "action":       "read",
//	  "event_ts":     1711700000
//	}
type PermissionEvent struct {
	// Operation must be "grant" or "revoke".
	Operation    string `json:"operation"`
	Namespace    string `json:"namespace"`
	ResourceType string `json:"resource_type"`
	UserID       string `json:"user_id"`
	Resource     string `json:"resource"`
	Action       string `json:"action"`
	// EventTS is the Unix timestamp (seconds) at which the event was originally
	// produced. Used during catch-up to measure lag: when the last processed
	// event's EventTS is within CatchUpLagSeconds of now the consumer signals
	// that the bootstrap replay is complete and the app is ready.
	EventTS int64 `json:"event_ts"`
}

// EventTime returns EventTS as a time.Time in UTC.
// Falls back to the zero time if EventTS is not set.
func (e PermissionEvent) EventTime() time.Time {
	if e.EventTS == 0 {
		return time.Time{}
	}
	return time.Unix(e.EventTS, 0).UTC()
}
