package secretsmanager

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awscfg "github.com/aws/aws-sdk-go-v2/config"
	awssm "github.com/aws/aws-sdk-go-v2/service/secretsmanager"
)

// Mapper maintains a thread-safe UUID → compact-integer mapping for namespaces.
//
// The secret stored in AWS Secrets Manager is a flat JSON object:
//
//	{
//	    "550e8400-e29b-41d4-a716-446655440000": 1,
//	    "6ba7b810-9dad-11d1-80b4-00c04fd430c8": 2
//	}
//
// Keys are namespace UUIDs; values are compact uint32 IDs written into BadgerDB
// keys instead of the full UUID, keeping keys short and dense.
//
// All public methods are safe for concurrent use.
type Mapper struct {
	mu         sync.RWMutex
	m          map[string]uint32 // uuid → compact id (immutable after swap)
	secretName string
	client     smClient
}

// smClient is the subset of the Secrets Manager API we need.
// Using an interface makes the Mapper unit-testable without real AWS calls.
type smClient interface {
	GetSecretValue(ctx context.Context, in *awssm.GetSecretValueInput, opts ...func(*awssm.Options)) (*awssm.GetSecretValueOutput, error)
}

// New creates a Mapper and performs the first load synchronously.
// Returns an error if the initial load fails — the server should not start
// without a valid namespace map.
//
//   - secretName: the name or ARN of the Secrets Manager secret
//     (falls back to the NAMESPACE_SECRET_NAME env var if empty).
//
// Set NAMESPACE_MOCK=true to skip AWS entirely and start with an empty
// pass-through map, which is sufficient for local development.
func New(ctx context.Context, secretName string) (*Mapper, error) {
	if name := os.Getenv("NAMESPACE_SECRET_NAME"); name != "" && secretName == "" {
		secretName = name
	}

	// ── Mock mode: bypass AWS for local development ───────────────────────────
	if os.Getenv("NAMESPACE_MOCK") == "true" {
		log.Println("[secretsmanager] NAMESPACE_MOCK=true — skipping AWS Secrets Manager, using empty pass-through map")
		return &Mapper{
			secretName: secretName,
			m:          make(map[string]uint32),
		}, nil
	}

	cfg, err := awscfg.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("secretsmanager: load AWS config: %w", err)
	}

	m := &Mapper{
		secretName: secretName,
		client:     awssm.NewFromConfig(cfg),
	}

	if err := m.load(ctx); err != nil {
		return nil, err
	}

	return m, nil
}

// Resolve converts a namespace UUID into its compact integer string (e.g. "3").
// Returns ("", false) when the UUID is not in the current map.
func (m *Mapper) Resolve(uuid string) (string, bool) {
	m.mu.RLock()
	id, ok := m.m[uuid]
	m.mu.RUnlock()
	if !ok {
		return "", false
	}
	return strconv.FormatUint(uint64(id), 10), true
}

// MustResolve is like Resolve but returns the original UUID unchanged when the
// mapping is missing. Logs a warning so the gap is visible in metrics.
func (m *Mapper) MustResolve(uuid string) string {
	if id, ok := m.Resolve(uuid); ok {
		return id
	}
	log.Printf("[secretsmanager] WARNING: no compact id for %q — using raw UUID as fallback", uuid)
	return uuid
}

// Len returns the number of namespaces currently in the map.
func (m *Mapper) Len() int {
	m.mu.RLock()
	n := len(m.m)
	m.mu.RUnlock()
	return n
}

// Start runs the periodic refresh loop in the calling goroutine.
// Call it from a goroutine in main; cancel ctx to stop it cleanly.
//
// A small jitter (±10 % of interval) is added so replicas do not all hit
// Secrets Manager at the exact same wall-clock second.
//
// In mock mode (NAMESPACE_MOCK=true) the loop exits immediately.
func (m *Mapper) Start(ctx context.Context, interval time.Duration) {
	if m.client == nil {
		log.Println("[secretsmanager] mock mode — refresh loop disabled")
		return
	}
	jitterRange := int64(interval / 10) // ±10 % of interval
	log.Printf("[secretsmanager] refresh loop started — every ~%v", interval)

	for {
		jitter := time.Duration(rand.Int63n(jitterRange*2+1) - jitterRange)
		select {
		case <-ctx.Done():
			log.Println("[secretsmanager] refresh loop stopped")
			return
		case <-time.After(interval + jitter):
		}

		log.Println("[secretsmanager] refreshing namespace map…")
		if err := m.load(ctx); err != nil {
			if ctx.Err() != nil {
				log.Println("[secretsmanager] refresh loop stopped")
				return
			}
			// Keep the old map on error — do not crash the server.
			log.Printf("[secretsmanager] refresh failed (old map retained): %v", err)
		} else {
			log.Printf("[secretsmanager] namespace map refreshed (%d entries)", m.Len())
		}
	}
}

// load fetches the secret from Secrets Manager and atomically swaps the map.
func (m *Mapper) load(ctx context.Context) error {
	out, err := m.client.GetSecretValue(ctx, &awssm.GetSecretValueInput{
		SecretId: aws.String(m.secretName),
	})
	if err != nil {
		return fmt.Errorf("secretsmanager: get secret %q: %w", m.secretName, err)
	}

	if out.SecretString == nil {
		return fmt.Errorf("secretsmanager: secret %q has no string value", m.secretName)
	}

	// The secret is a flat JSON object: { "<uuid>": <uint32>, … }
	var raw map[string]uint32
	if err := json.Unmarshal([]byte(*out.SecretString), &raw); err != nil {
		return fmt.Errorf("secretsmanager: decode secret %q: %w", m.secretName, err)
	}

	next := make(map[string]uint32, len(raw))
	for uuid, id := range raw {
		next[uuid] = id
	}

	m.mu.Lock()
	m.m = next
	m.mu.Unlock()

	return nil
}
