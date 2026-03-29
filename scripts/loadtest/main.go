// loadtest/main.go
//
// Read load tester for the RBAC service.
//
// Fires all four read routes concurrently from --workers goroutines for
// --duration seconds, then prints a latency histogram (p50/p90/p95/p99).
// Seeding is handled by the server itself on startup — no seed phase here.
//
// Usage:
//
//	go run ./scripts/loadtest                              # 100 RPS, 30s, 50 workers
//	go run ./scripts/loadtest -workers 200 -rps 500 -duration 60s
//	go run ./scripts/loadtest -url http://10.0.0.5:8080 -rps 2000 -equal-routes
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ── corpus ────────────────────────────────────────────────────────────────────
//
// Total unique combos = 20 × 200 × 5 × 100 × 5 = 10,000,000
// Exactly matches the 10 M seed target with zero duplicates.

var (
	namespaces    = makeLabels("ns", 100)                                                 // ns-001 … ns-100
	users         = makeLabels("user", 200)                                              // user-001 … user-200
	resourceTypes = []string{"reports", "dashboards", "datasets", "pipelines", "models"} // 5
	resources     = makeLabels("resource", 100)                                          // resource-001 … resource-100
	actions       = []string{"read", "write", "delete", "admin", "share"}                // 5
)

// makeLabels generates ["<prefix>-001", …, "<prefix>-<n>"] with zero-padded indices.
func makeLabels(prefix string, n int) []string {
	s := make([]string, n)
	width := len(fmt.Sprintf("%d", n)) // e.g. n=100 → width=3
	for i := range s {
		s[i] = fmt.Sprintf("%s-%0*d", prefix, width, i+1)
	}
	return s
}

// ── stats collector ───────────────────────────────────────────────────────────

type routeStats struct {
	mu        sync.Mutex
	latencies []time.Duration
	dbFetchUs []int64 // raw db_fetch_us values from response body
	ok        int64
	failed    int64
}

func (rs *routeStats) record(d time.Duration, ok bool, dbUs int64) {
	rs.mu.Lock()
	rs.latencies = append(rs.latencies, d)
	if dbUs >= 0 {
		rs.dbFetchUs = append(rs.dbFetchUs, dbUs)
	}
	rs.mu.Unlock()
	if ok {
		atomic.AddInt64(&rs.ok, 1)
	} else {
		atomic.AddInt64(&rs.failed, 1)
	}
}

func (rs *routeStats) print(label string, elapsed time.Duration) {
	rs.mu.Lock()
	lats := make([]time.Duration, len(rs.latencies))
	copy(lats, rs.latencies)
	rs.mu.Unlock()

	n := len(lats)
	if n == 0 {
		fmt.Printf("  %-55s  no requests\n", label)
		return
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })

	pct := func(p float64) time.Duration {
		i := int(float64(n)*p/100) - 1
		if i < 0 {
			i = 0
		}
		if i >= n {
			i = n - 1
		}
		return lats[i].Round(time.Microsecond)
	}

	// Latency buckets
	type bucket struct {
		label string
		max   time.Duration
	}
	buckets := []bucket{
		{"<500µs  ", 500 * time.Microsecond},
		{"500µs-1ms", 1 * time.Millisecond},
		{"1ms-5ms ", 5 * time.Millisecond},
		{"5ms-10ms", 10 * time.Millisecond},
		{">10ms   ", 0},
	}
	counts := make([]int, len(buckets))
	for _, l := range lats {
		switch {
		case l < 500*time.Microsecond:
			counts[0]++
		case l < 1*time.Millisecond:
			counts[1]++
		case l < 5*time.Millisecond:
			counts[2]++
		case l < 10*time.Millisecond:
			counts[3]++
		default:
			counts[4]++
		}
	}

	fmt.Printf("\n  ── %s\n", label)
	fmt.Printf("     requests : %d  (ok=%d  failed=%d)\n", n, rs.ok, rs.failed)
	fmt.Printf("     RPS      : %.1f\n", float64(n)/elapsed.Seconds())
	fmt.Printf("     p50/p90/p95/p99 : %v / %v / %v / %v\n", pct(50), pct(90), pct(95), pct(99))
	fmt.Printf("     min/max  : %v / %v\n", lats[0].Round(time.Microsecond), lats[n-1].Round(time.Microsecond))

	// DB fetch stats
	if len(rs.dbFetchUs) > 0 {
		var minDb, maxDb, sumDb int64
		minDb = rs.dbFetchUs[0]
		maxDb = rs.dbFetchUs[0]
		for _, v := range rs.dbFetchUs {
			if v < minDb { minDb = v }
			if v > maxDb { maxDb = v }
			sumDb += v
		}
		avgDb := sumDb / int64(len(rs.dbFetchUs))
		fmt.Printf("     db fetch  : min=%dµs  avg=%dµs  max=%dµs\n", minDb, avgDb, maxDb)
	}
	fmt.Printf("     latency histogram:\n")
	const barWidth = 30
	for i, b := range buckets {
		pct100 := float64(counts[i]) / float64(n)
		barLen := int(pct100 * barWidth)
		bar := ""
		for k := 0; k < barLen; k++ {
			bar += "█"
		}
		fmt.Printf("       %s │%-*s│ %5.1f%%  (%d)\n",
			b.label, barWidth, bar, pct100*100, counts[i])
	}
}

// ── per-route stats map ───────────────────────────────────────────────────────

type allStats struct {
	route1        routeStats // specific permission check
	route2        routeStats // all permissions on a resource
	route3        routeStats // all resources for a permission
	route4        routeStats // all user permissions
	droppedTokens int64      // tokens dropped because all workers were busy
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

// dbFetchResp is the minimal shape we need to extract from every read response.
type dbFetchResp struct {
	DBFetchUs int64 `json:"db_fetch_us"`
}

func doGET(client *http.Client, url string) (elapsed time.Duration, ok bool, dbUs int64) {
	dbUs = -1
	start := time.Now()
	resp, err := client.Get(url)
	elapsed = time.Since(start)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	ok = resp.StatusCode == http.StatusOK
	if ok {
		var r dbFetchResp
		if json.Unmarshal(body, &r) == nil {
			dbUs = r.DBFetchUs
		}
	}
	return
}

// ── Phase 2: load test ────────────────────────────────────────────────────────

// buildURLPool returns a flat slice of read URLs across all corpus entries.
// Workers pick a random URL from the pool on each iteration.
func buildURLPool(base string) []string {
	var pool []string
	for _, ns := range namespaces {
		for _, u := range users {
			for _, rt := range resourceTypes {
				for _, res := range resources {
					// Route 1 – specific permission check
					for _, act := range actions {
						pool = append(pool, fmt.Sprintf("%s/%s/%s/%s/%s/%s", base, ns, u, rt, res, act))
					}
					// Route 2 – all permissions on a resource
					pool = append(pool, fmt.Sprintf("%s/%s/%s/%s/%s", base, ns, u, rt, res))
				}
				// Route 3 – all resources for a permission
				for _, act := range actions {
					pool = append(pool, fmt.Sprintf("%s/%s/%s/%s/permissions/%s", base, ns, u, rt, act))
				}
			}
			// Route 4 – all user permissions
			pool = append(pool, fmt.Sprintf("%s/rbac/%s/%s/permissions", base, ns, u))
		}
	}
	return pool
}

// buildRoutePools returns one URL slice per route.
// Used by -equal-routes so each route gets the same share of requests
// regardless of how many URLs each route type has.
func buildRoutePools(base string) [4][]string {
	var r1, r2, r3, r4 []string
	for _, ns := range namespaces {
		for _, u := range users {
			for _, rt := range resourceTypes {
				for _, res := range resources {
					for _, act := range actions {
						r1 = append(r1, fmt.Sprintf("%s/%s/%s/%s/%s/%s", base, ns, u, rt, res, act))
					}
					r2 = append(r2, fmt.Sprintf("%s/%s/%s/%s/%s", base, ns, u, rt, res))
				}
				for _, act := range actions {
					r3 = append(r3, fmt.Sprintf("%s/%s/%s/%s/permissions/%s", base, ns, u, rt, act))
				}
			}
			r4 = append(r4, fmt.Sprintf("%s/rbac/%s/%s/permissions", base, ns, u))
		}
	}
	return [4][]string{r1, r2, r3, r4}
}

// routeOf classifies a URL into one of the four route buckets.
func routeOf(url, base string) int {
	path := url[len(base):]
	// /rbac/... → Route 4
	if len(path) > 5 && path[:5] == "/rbac" {
		return 4
	}
	// count path segments (skip leading slash)
	segs := 0
	for _, c := range path {
		if c == '/' {
			segs++
		}
	}
	// /ns/user/rt/res/perm    → 5 slashes → Route 1
	// /ns/user/rt/res         → 4 slashes → Route 2
	// /ns/user/rt/permissions/perm → 5 slashes, "permissions" segment → Route 3
	// We distinguish R1 vs R3 by looking for "/permissions/" in the URL.
	switch segs {
	case 4:
		return 2
	case 5:
		// check for the literal "permissions" segment
		for i := len(base); i < len(url)-13; i++ {
			if url[i:i+13] == "/permissions/" {
				return 3
			}
		}
		return 1
	}
	return 0 // unknown
}

func loadTest(client *http.Client, baseURL string, workers, rps int, duration time.Duration, equalRoutes bool) allStats {
	// ── build pool(s) and print distribution ───────────────────────────────
	var (
		flatPool    []string
		routePools  [4][]string
	)
	if equalRoutes {
		routePools = buildRoutePools(baseURL)
	} else {
		flatPool = buildURLPool(baseURL)
		// Count how many URLs belong to each route for the skew warning.
		var rc [5]int
		for _, u := range flatPool {
			rc[routeOf(u, baseURL)]++
		}
		routePools = buildRoutePools(baseURL) // used only for pool-size reporting
		_ = rc
	}

	fmt.Printf("\n── Phase 2: load test ─────────────────────────────────────\n")
	rpsLabel := "unlimited"
	if rps > 0 {
		rpsLabel = fmt.Sprintf("%d", rps)
	}
	mode := "proportional (pool-weighted)"
	if equalRoutes {
		mode = "equal (25% each route)"
	}
	fmt.Printf("  workers=%d  rps=%s  duration=%v  mode=%s\n", workers, rpsLabel, duration, mode)

	// Show pool sizes per route so skew is visible.
	pools := buildRoutePools(baseURL)
	totalURLs := len(pools[0]) + len(pools[1]) + len(pools[2]) + len(pools[3])
	fmt.Printf("  pool distribution (urls / %% of flat pool):\n")
	routeLabels := [4]string{"Route 1 (point check)", "Route 2 (all perms on resource)", "Route 3 (all resources for perm)", "Route 4 (all user perms)"}
	for i, p := range pools {
		pct := float64(len(p)) / float64(totalURLs) * 100
		hit := "→ this route gets ~" + fmt.Sprintf("%.0f%%", pct) + " of requests in proportional mode"
		fmt.Printf("    %-34s %5d urls  %5.1f%%  %s\n", routeLabels[i], len(p), pct, hit)
	}
	fmt.Println()

	var st allStats
	var wg sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	// ── token-bucket rate limiter ────────────────────────────────────────────
	var tokens chan struct{}
	if rps > 0 {
		tokens = make(chan struct{}, rps)
		go func() {
			tick := time.NewTicker(time.Second / time.Duration(rps))
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					select {
					case tokens <- struct{}{}:
					default:
						// Workers can't consume fast enough — count every dropped token.
						atomic.AddInt64(&st.droppedTokens, 1)
					}
				}
			}
		}()
	}

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if tokens != nil {
					select {
					case <-ctx.Done():
						return
					case <-tokens:
					}
				} else {
					select {
					case <-ctx.Done():
						return
					default:
					}
				}

				var url string
				if equalRoutes {
					// Pick a route uniformly (0-3), then a random URL within it.
					route := rand.Intn(4)
					url = routePools[route][rand.Intn(len(routePools[route]))]
				} else {
					url = flatPool[rand.Intn(len(flatPool))]
				}

				elapsed, ok, dbUs := doGET(client, url)
				switch routeOf(url, baseURL) {
				case 1:
					st.route1.record(elapsed, ok, dbUs)
				case 2:
					st.route2.record(elapsed, ok, dbUs)
				case 3:
					st.route3.record(elapsed, ok, dbUs)
				case 4:
					st.route4.record(elapsed, ok, dbUs)
				}
			}
		}()
	}

	// ── progress ticker: shows per-window actual RPS ────────────────────────
	const windowSec = 5
	ticker := time.NewTicker(windowSec * time.Second)
	var prevTotal int64
	go func() {
		for {
			select {
			case <-ctx.Done():
				ticker.Stop()
				return
			case <-ticker.C:
				curTotal := atomic.LoadInt64(&st.route1.ok) + atomic.LoadInt64(&st.route1.failed) +
					atomic.LoadInt64(&st.route2.ok) + atomic.LoadInt64(&st.route2.failed) +
					atomic.LoadInt64(&st.route3.ok) + atomic.LoadInt64(&st.route3.failed) +
					atomic.LoadInt64(&st.route4.ok) + atomic.LoadInt64(&st.route4.failed)
				windowRPS := float64(curTotal-prevTotal) / windowSec
				dropped := atomic.LoadInt64(&st.droppedTokens)
				deadline, _ := ctx.Deadline()
				fmt.Printf("  … %v elapsed  total=%d  window_rps=%.0f  dropped_tokens=%d\n",
					(duration-time.Until(deadline)).Round(time.Second),
					curTotal, windowRPS, dropped)
				prevTotal = curTotal
			}
		}
	}()

	wg.Wait()
	return st
}

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	baseURL     := flag.String("url", "http://localhost:8080", "Base URL of the RBAC server")
	workers     := flag.Int("workers", 50, "Concurrent workers during the load test")
	duration    := flag.Duration("duration", 7*time.Minute, "How long to run the load test")
	rps         := flag.Int("rps", 50, "Target requests per second (0 = unlimited)")
	equalRoutes := flag.Bool("equal-routes", true, "Distribute requests equally across all 4 routes (25% each) instead of pool-proportional")
	flag.Parse()

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *workers + 10,
			MaxIdleConnsPerHost: *workers + 10,
			IdleConnTimeout:     90 * time.Second,
		},
	}

	// Quick health check before starting.
	resp, err := client.Get(*baseURL + "/health")
	if err != nil {
		log.Fatalf("server not reachable at %s: %v", *baseURL, err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		log.Fatalf("health check returned HTTP %d", resp.StatusCode)
	}
	fmt.Printf("Server healthy at %s\n", *baseURL)

	// Load test.
	start := time.Now()
	st := loadTest(client, *baseURL, *workers, *rps, *duration, *equalRoutes)
	elapsed := time.Since(start)

	// Results.
	fmt.Printf("\n══ Results (%v elapsed) ══════════════════════════════════\n", elapsed.Round(time.Millisecond))
	st.route1.print("Route 1  /:ns/:user/:rt/:resource/:permission  (point check)", elapsed)
	st.route2.print("Route 2  /:ns/:user/:rt/:resource              (all perms on resource)", elapsed)
	st.route3.print("Route 3  /:ns/:user/:rt/permissions/:perm      (all resources for perm)", elapsed)
	st.route4.print("Route 4  /rbac/:ns/:user/permissions           (all user permissions)", elapsed)

	total := int64(0)
	for _, rs := range []*routeStats{&st.route1, &st.route2, &st.route3, &st.route4} {
		rs.mu.Lock()
		total += int64(len(rs.latencies))
		rs.mu.Unlock()
	}
	fmt.Printf("\n  total requests : %d\n", total)
	fmt.Printf("  overall RPS    : %.1f\n", float64(total)/elapsed.Seconds())
	fmt.Printf("  dropped tokens : %d", st.droppedTokens)
	if st.droppedTokens > 0 {
		fmt.Printf("  ← workers couldn't keep up; increase -workers or lower -rps")
	}
	fmt.Println("\n")
}