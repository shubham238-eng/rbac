package db

import (
	"context"
	"encoding/binary"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// RBACStore wraps a BadgerDB instance and provides RBAC grant/revoke/check operations.
// Each permission is stored as a reference count so that multiple independent grants
// for the same tuple are properly tracked.
//
// Dual-key schema — every Grant writes two keys atomically:
//
//	"pr:<namespace>:<userID>:<resourceType>:<resourceID>:<permission>"
//	"rp:<namespace>:<userID>:<resourceType>:<permission>:<resourceID>"
//
// This makes both query axes an O(prefix-scan) with no in-loop filtering:
//
//	All permissions a user holds on a resource  → prefix "pr:<ns>:<uid>:<rt>:<rid>:"
//	All resources a user has for a permission   → prefix "rp:<ns>:<uid>:<rt>:<perm>:"
//
// Resource-route keys live under the completely separate "rr:" prefix.
type RBACStore struct {
	db        *badger.DB
	permCount int64 // atomic — number of active unique permissions (pr: keys with count>0)
}

// New opens (or creates) a BadgerDB database at dir.
// memTableSizeBytes controls how much data is kept in-memory before flushing to SSD.
func New(dir string, memTableSizeBytes, blockCacheBytes, indexCacheBytes int64) (*RBACStore, error) {
	opts := badger.DefaultOptions(dir).
		WithLogger(nil).
		WithMemTableSize(memTableSizeBytes).
		WithValueThreshold(1024 * 1024).     // 1 MB – keeps tiny 8-byte counters in LSM (RAM path)
		WithBlockCacheSize(blockCacheBytes). // keeps hot SST blocks in Go RAM → no SSD reads
		WithIndexCacheSize(indexCacheBytes). // keeps Bloom filters in RAM → faster point lookups
		WithCompression(options.ZSTD).       // compress SST blocks ~3x → block cache covers more data
		WithZSTDCompressionLevel(1).         // level 1 = fastest, still ~3x ratio
		WithNumCompactors(8)                 // more background compactors → less read interference

	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}

	return &RBACStore{db: db}, nil
}

// Close cleanly shuts down the BadgerDB instance.
func (s *RBACStore) Close() error {
	return s.db.Close()
}

// Backup writes a full BadgerDB backup to w.
// The caller is responsible for providing a writable destination (file, pipe, etc.).
func (s *RBACStore) Backup(w io.Writer) error {
	_, err := s.db.Backup(w, 0)
	return err
}

// Restore replays a BadgerDB backup from r into the store.
// The store should be freshly opened (empty) before calling Restore.
// maxPendingWrites=256 buffers up to 256 replayed transactions in RAM,
// matching the value recommended by the BadgerDB documentation.
func (s *RBACStore) Restore(r io.Reader) error {
	return s.db.Load(r, 256)
}

// RunBackgroundGC runs BadgerDB's value-log garbage collector on a fixed
// interval until ctx is cancelled. Call it from a goroutine in main.
//
// Even though our 8-byte counters sit in the LSM tree (not the vlog), BadgerDB
// still accumulates stale MVCC versions in the vlog over time. Running GC every
// 5 minutes reclaims that space and prevents the periodic compaction pauses that
// show up as tail-latency spikes under sustained load.
//
// discardRatio = 0.5 means: rewrite a vlog file when ≥ 50 % of it is stale.
func (s *RBACStore) RunBackgroundGC(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				// Keep rewriting until nothing is reclaimable.
				if err := s.db.RunValueLogGC(0.5); err != nil {
					break // ErrNoRewrite or ErrRejected — nothing left to do
				}
			}
		}
	}
}

// Stats returns permission counts and an estimated storage size in O(1).
//
// The active-permission count is maintained by an in-memory atomic that is
// incremented by Grant and decremented by Revoke, and seeded from the WarmUp
// scan on startup — so this call is instant regardless of dataset size.
//
// Size estimate is derived from the known fixed key/value layout:
//
//	pr: key  ≈ 3 + ns + user + rt + resource + action + 5 separators  ≈ 55 bytes
//	rp: key  ≈ same shape                                              ≈ 55 bytes
//	value    = 8 bytes (uint64 reference count) × 2 keys              = 16 bytes
//	BadgerDB per-key overhead (version, checksum, metadata)           ≈ 30 bytes
//	                                                        total      ≈ 156 bytes/permission
const bytesPerPermission = 156

func (s *RBACStore) Stats() (activePerms int64, estimatedBytes int64) {
	activePerms = atomic.LoadInt64(&s.permCount)
	estimatedBytes = activePerms * bytesPerPermission
	return
}

// Grant increments the reference count for a (namespace, resourceType, userID, resource, action) permission.
// Calling Grant multiple times for the same tuple requires the same number of Revoke
// calls before the permission is actually removed.
//
// Both pr: and rp: keys are written in a single atomic transaction so the two
// indexes are always consistent.
func (s *RBACStore) Grant(namespace, resourceType, userID, resource, action string) error {
	k1 := permKeyByResource(namespace, resourceType, userID, resource, action)
	k2 := permKeyByPermission(namespace, resourceType, userID, resource, action)

	var newPerm bool
	err := s.db.Update(func(txn *badger.Txn) error {
		count, err := readCount(txn, k1)
		if err != nil {
			return err
		}
		if count == 0 {
			newPerm = true // first grant for this tuple
		}
		count++
		if err := writeCount(txn, k1, count); err != nil {
			return err
		}
		return writeCount(txn, k2, count)
	})
	if err == nil && newPerm {
		atomic.AddInt64(&s.permCount, 1)
	}
	return err
}

// Revoke decrements the reference count for a permission.
// The permission is deleted from the store only when the count reaches zero.
// Both pr: and rp: keys are updated in the same atomic transaction.
func (s *RBACStore) Revoke(namespace, resourceType, userID, resource, action string) error {
	k1 := permKeyByResource(namespace, resourceType, userID, resource, action)
	k2 := permKeyByPermission(namespace, resourceType, userID, resource, action)

	var removed bool
	err := s.db.Update(func(txn *badger.Txn) error {
		count, err := readCount(txn, k1)
		if err != nil {
			return err
		}
		if count == 0 {
			return nil // Already absent – nothing to do.
		}
		if count == 1 {
			removed = true
			if err := txn.Delete(k1); err != nil {
				return err
			}
			if err := txn.Delete(k2); err != nil && err != badger.ErrKeyNotFound {
				return err
			}
			return nil
		}
		count--
		if err := writeCount(txn, k1, count); err != nil {
			return err
		}
		return writeCount(txn, k2, count)
	})
	if err == nil && removed {
		atomic.AddInt64(&s.permCount, -1)
	}
	return err
}

// Check returns true if the given user has at least one active grant for the
// (namespace, resourceType, resource, action) tuple.
func (s *RBACStore) Check(namespace, resourceType, userID, resource, action string) (bool, error) {
	key := permKeyByResource(namespace, resourceType, userID, resource, action)

	var allowed bool
	err := s.db.View(func(txn *badger.Txn) error {
		count, err := readCount(txn, key)
		if err != nil {
			return err
		}
		allowed = count > 0
		return nil
	})

	return allowed, err
}

// GetAllowedActions returns every action the user currently holds on the given
// resource within a namespace and resource type.
//
// Used by Route 2: GET /:namespace/:user/:resourceType/:resource
//
// Prefix scan: "pr:<namespace>:<userID>:<resourceType>:<resource>:"
// Each matching key is "pr:<namespace>:<userID>:<resourceType>:<resource>:<action>"
// so the segment after the prefix is the action — no filtering required.
func (s *RBACStore) GetAllowedActions(namespace, resourceType, userID, resource string) ([]string, error) {
	prefix := []byte("pr:" + namespace + ":" + userID + ":" + resourceType + ":" + resource + ":")
	var actions []string

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			// Strip the prefix — remainder is just "<action>".
			key := string(it.Item().Key())
			action := key[len(prefix):]
			actions = append(actions, action)
		}
		return nil
	})

	return actions, err
}

// GetResourcesWithPermission returns every resource (of the given type) on which
// the user holds the specified permission within a namespace.
//
// Used by Route 3: GET /:namespace/:user/:resourceType/permissions/:permission
//
// Prefix scan: "rp:<namespace>:<userID>:<resourceType>:<permission>:"
// Each matching key is "rp:<namespace>:<userID>:<resourceType>:<permission>:<resource>"
// so the segment after the prefix is the resource — no filtering required.
func (s *RBACStore) GetResourcesWithPermission(namespace, resourceType, userID, permission string) ([]string, error) {
	prefix := []byte("rp:" + namespace + ":" + userID + ":" + resourceType + ":" + permission + ":")
	var resources []string

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			// Strip the prefix — remainder is just "<resource>".
			key := string(it.Item().Key())
			resource := key[len(prefix):]
			resources = append(resources, resource)
		}
		return nil
	})

	return resources, err
}

// GetAllUserPermissions returns a nested map of resourceType → resource → []actions
// for every active permission the user holds within a namespace.
//
// Used by Route 4: GET /rbac/:namespace/:user/permissions
//
// Key schema: "pr:<namespace>:<userID>:<resourceType>:<resource>:<action>"
// Prefix scan on "pr:<namespace>:<userID>:" scopes directly to this user with
// no in-loop userID filter needed. PrefetchValues is disabled (keys only).
//
// Segment extraction after stripping the prefix:
//
//	rest = "<resourceType>:<resource>:<action>"
//	resourceType = first colon-delimited segment
//	action       = last colon-delimited segment (LastIndex handles resourceIDs with ":")
//	resource     = everything in between
func (s *RBACStore) GetAllUserPermissions(namespace, userID string) (map[string]map[string][]string, error) {
	prefix := []byte("pr:" + namespace + ":" + userID + ":")
	result := make(map[string]map[string][]string)

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			// rest = "<resourceType>:<resource>:<action>"
			key := string(it.Item().Key())
			rest := key[len(prefix):]

			// Extract resourceType from the front.
			firstColon := strings.Index(rest, ":")
			if firstColon < 0 {
				continue // malformed key – skip
			}
			resourceType := rest[:firstColon]
			rest2 := rest[firstColon+1:] // "<resource>:<action>"

			// Extract action from the back (handles resourceIDs that contain ":").
			lastColon := strings.LastIndex(rest2, ":")
			if lastColon < 0 {
				continue // malformed key – skip
			}
			resource := rest2[:lastColon]
			action := rest2[lastColon+1:]

			if result[resourceType] == nil {
				result[resourceType] = make(map[string][]string)
			}
			result[resourceType][resource] = append(result[resourceType][resource], action)
		}
		return nil
	})

	return result, err
}

// ── Resource-route store ──────────────────────────────────────────────────────
//
// Key schema: "rr:<namespace>:<resourceType>:<resource>"
// Value:      single 0x01 byte (existence marker — no reference count needed).
//
// These keys live in a completely separate prefix from the permission keys
// ("ur:") so scans never cross the two namespaces.

// UpsertResourceRoute records that a resource exists within the given
// namespace and resourceType. Calling it multiple times is idempotent.
func (s *RBACStore) UpsertResourceRoute(namespace, resourceType, resource string) error {
	key := routeKey(namespace, resourceType, resource)
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, []byte{1})
	})
}

// DeleteResourceRoute removes the resource-route marker for the given tuple.
// Returns nil if the key did not exist (idempotent).
func (s *RBACStore) DeleteResourceRoute(namespace, resourceType, resource string) error {
	key := routeKey(namespace, resourceType, resource)
	return s.db.Update(func(txn *badger.Txn) error {
		err := txn.Delete(key)
		if err == badger.ErrKeyNotFound {
			return nil
		}
		return err
	})
}

// GetResourceRoutes returns every resource recorded under the given
// namespace and resourceType.
//
// Prefix scan: "rr:<namespace>:<resourceType>:"
func (s *RBACStore) GetResourceRoutes(namespace, resourceType string) ([]string, error) {
	prefix := []byte("rr:" + namespace + ":" + resourceType + ":")
	var resources []string

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false
		it := txn.NewIterator(opts)
		defer it.Close()

		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			key := string(it.Item().Key())
			// Strip "rr:<namespace>:<resourceType>:" – remainder is the resource.
			resources = append(resources, key[len(prefix):])
		}
		return nil
	})

	return resources, err
}

// ── helpers ───────────────────────────────────────────────────────────────────

func routeKey(namespace, resourceType, resource string) []byte {
	return []byte("rr:" + namespace + ":" + resourceType + ":" + resource)
}

// permKeyByResource builds the primary index key.
//
//	"pr:<namespace>:<userID>:<resourceType>:<resourceID>:<permission>"
//
// Prefix scan on "pr:<namespace>:<userID>:<resourceType>:<resourceID>:"
// yields all permissions a user holds on a specific resource.
func permKeyByResource(namespace, resourceType, userID, resource, action string) []byte {
	return []byte("pr:" + namespace + ":" + userID + ":" + resourceType + ":" + resource + ":" + action)
}

// permKeyByPermission builds the secondary index key.
//
//	"rp:<namespace>:<userID>:<resourceType>:<permission>:<resourceID>"
//
// Prefix scan on "rp:<namespace>:<userID>:<resourceType>:<permission>:"
// yields all resources a user has for a specific permission.
func permKeyByPermission(namespace, resourceType, userID, resource, action string) []byte {
	return []byte("rp:" + namespace + ":" + userID + ":" + resourceType + ":" + action + ":" + resource)
}

// readCount reads the uint64 reference count stored at key.
// Returns 0 when the key does not exist yet (ErrKeyNotFound is treated as 0).
func readCount(txn *badger.Txn, key []byte) (uint64, error) {
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	val, err := item.ValueCopy(nil)
	if err != nil {
		return 0, err
	}
	if len(val) < 8 {
		return 0, nil // corrupt/legacy entry – treat as 0
	}

	return binary.LittleEndian.Uint64(val), nil
}

// writeCount persists a uint64 reference count at key.
func writeCount(txn *badger.Txn, key []byte, count uint64) error {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint64(buf, count)
	return txn.Set(key, buf)
}
