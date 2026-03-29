package db

import (
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
)

// ── random-data corpus ────────────────────────────────────────────────────────
//
// Dimensions mirror the load-test script so queries always hit real data.
//
//	namespaces   100  (ns-001 … ns-100)
//	users        200  (user-001 … user-200)
//	resourceTypes  5  (reports, dashboards, datasets, pipelines, models)
//	resources    100  (resource-001 … resource-100)
//	actions        5  (read, write, delete, admin, share)
//
// Total unique tuples = 100 × 200 × 5 × 100 × 5 = 50,000,000

var (
	warmupNamespaces    = makeSeqLabels("ns", 100)
	warmupUsers         = makeSeqLabels("user", 200)
	warmupResourceTypes = []string{"reports", "dashboards", "datasets", "pipelines", "models"}
	warmupResources     = makeSeqLabels("resource", 100)
	warmupActions       = []string{"read", "write", "delete", "admin", "share"}
)

func makeSeqLabels(prefix string, n int) []string {
	s := make([]string, n)
	width := len(fmt.Sprintf("%d", n))
	for i := range s {
		s[i] = fmt.Sprintf("%s-%0*d", prefix, width, i+1)
	}
	return s
}

func warmupTotalCombos() int64 {
	return int64(len(warmupNamespaces)) * int64(len(warmupUsers)) *
		int64(len(warmupResourceTypes)) * int64(len(warmupResources)) *
		int64(len(warmupActions))
}

// permTuple holds a unique permission combination.
type permTuple struct{ namespace, resourceType, userID, resource, action string }

// warmupComboAt maps a sequential index (mod totalCombos) to a unique permission
// tuple with zero random collisions for index < totalCombos.
func warmupComboAt(idx int64) permTuple {
	idx = idx % warmupTotalCombos()

	nA := int64(len(warmupActions))
	nR := int64(len(warmupResources))
	nRT := int64(len(warmupResourceTypes))
	nU := int64(len(warmupUsers))

	aIdx := idx % nA
	idx /= nA
	rIdx := idx % nR
	idx /= nR
	rtIdx := idx % nRT
	idx /= nRT
	uIdx := idx % nU
	idx /= nU
	nsIdx := idx % int64(len(warmupNamespaces))

	return permTuple{
		namespace:    warmupNamespaces[nsIdx],
		resourceType: warmupResourceTypes[rtIdx],
		userID:       warmupUsers[uIdx],
		resource:     warmupResources[rIdx],
		action:       warmupActions[aIdx],
	}
}

// ── WarmUp ────────────────────────────────────────────────────────────────────

// WarmUp iterates every key in the store before the server starts accepting
// requests. Because all permission counters are 8 bytes (well below the 1 MB
// value threshold) they live entirely in BadgerDB's LSM tree. A single
// keys-only pass pulls every SST block into the block cache and the OS page
// cache, so subsequent reads are served from RAM instead of SSD.
//
// When the store is empty (first startup), WarmUp automatically generates
// count unique permission grants using workers parallel goroutines so the
// server starts with a realistic dataset ready for query. Pass count=0 to
// skip data generation.
func (s *RBACStore) WarmUp(count, workers int) error {
	start := time.Now()
	log.Println("[db] warming up block cache…")

	var total, active uint64

	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.PrefetchValues = false // key-only scan: touches every LSM block
		it := txn.NewIterator(opts)
		defer it.Close()

		// pr: = primary (resource → permissions), rp: = secondary (permission → resources).
		for _, prefix := range [][]byte{[]byte("pr:"), []byte("rp:")} {
			for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
				total++
				c, err := readCount(txn, it.Item().KeyCopy(nil))
				if err != nil {
					continue
				}
				if c > 0 {
					active++
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	log.Printf("[db] warm-up scan complete in %s — %d keys scanned, %d active permissions",
		time.Since(start).Round(time.Millisecond), total, active)

	// Seed the in-memory counter so Stats() is accurate from first request.
	atomic.StoreInt64(&s.permCount, int64(active/2)) // /2 because pr: and rp: both counted

	// ── Auto-generate data when the store is empty ────────────────────────────
	if active == 0 && count > 0 {
		log.Printf("[db] store is empty — generating %d random grants with %d workers…", count, workers)
		if err := s.generateData(count, workers); err != nil {
			return fmt.Errorf("db: data generation failed: %w", err)
		}
	}

	return nil
}

// generateData writes count unique grants in parallel using workers goroutines.
// Each grant is derived from a monotonically incrementing counter via
// warmupComboAt(), guaranteeing zero duplicates for count ≤ totalCombos.
func (s *RBACStore) generateData(count, workers int) error {
	genStart := time.Now()
	total := warmupTotalCombos()
	if int64(count) > total {
		log.Printf("[db] WARNING: count %d > unique combos %d — duplicates will occur", count, total)
	}

	var (
		ok      int64
		failed  int64
		counter int64
		wg      sync.WaitGroup
	)

	// Progress reporter — prints every 3 seconds.
	progDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(3 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				cur := atomic.LoadInt64(&ok) + atomic.LoadInt64(&failed)
				elapsed := time.Since(genStart)
				log.Printf("[db] … %d/%d  ok=%d  failed=%d  elapsed=%v  rps=%.0f",
					cur, count,
					atomic.LoadInt64(&ok), atomic.LoadInt64(&failed),
					elapsed.Round(time.Millisecond),
					float64(cur)/elapsed.Seconds())
			case <-progDone:
				return
			}
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := atomic.AddInt64(&counter, 1) - 1
				if idx >= int64(count) {
					return
				}
				t := warmupComboAt(idx)
				if err := s.Grant(t.namespace, t.resourceType, t.userID, t.resource, t.action); err != nil {
					atomic.AddInt64(&failed, 1)
					if atomic.LoadInt64(&failed) <= 5 {
						log.Printf("[db] grant error: %v", err)
					}
				} else {
					atomic.AddInt64(&ok, 1)
				}
			}
		}()
	}

	wg.Wait()
	close(progDone)

	elapsed := time.Since(genStart)
	log.Printf("[db] data generation done in %v — ok=%d  failed=%d  avg_rps=%.0f",
		elapsed.Round(time.Millisecond),
		atomic.LoadInt64(&ok),
		atomic.LoadInt64(&failed),
		float64(atomic.LoadInt64(&ok))/elapsed.Seconds())

	// Flatten the LSM tree after a bulk write so all keys land in a single
	// sorted level. This eliminates read amplification (checking many L0 tables
	// per point-lookup) and removes the compaction-pause spikes seen under load.
	log.Println("[db] flattening LSM tree — this may take a moment…")
	flatStart := time.Now()
	if err := s.db.Flatten(4); err != nil { // 4 = parallel compaction goroutines
		log.Printf("[db] flatten warning (non-fatal): %v", err)
	} else {
		log.Printf("[db] LSM flatten done in %v", time.Since(flatStart).Round(time.Millisecond))
	}

	return nil
}
