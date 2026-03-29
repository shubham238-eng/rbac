package syncer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"time"

	"rbac/src/config"
	"rbac/src/db"
)

// ── Response types ────────────────────────────────────────────────────────────

// Permission is a single permission entry as returned by the upstream source.
// This mirrors the PermissionEvent in the queue package but represents the
// full current state rather than a delta event.
type Permission struct {
	Namespace    string `json:"namespace"`
	ResourceType string `json:"resource_type"`
	UserID       string `json:"user_id"`
	Resource     string `json:"resource"`
	Action       string `json:"action"`
}

// FetchAllResponse is the expected JSON envelope from the upstream endpoint.
//
// Example upstream response:
//
//	{
//	  "permissions": [
//	    {
//	      "namespace":     "acme",
//	      "resource_type": "reports",
//	      "user_id":       "alice",
//	      "resource":      "report-42",
//	      "action":        "read"
//	    }
//	  ]
//	}
type FetchAllResponse struct {
	Permissions []Permission `json:"permissions"`
}

// ResourceRoute is a single resource-route entry as returned by the upstream.
// It declares that a resource exists within a namespace + resourceType without
// being tied to any specific user or action.
type ResourceRoute struct {
	Namespace    string `json:"namespace"`
	ResourceType string `json:"resource_type"`
	Resource     string `json:"resource"`
}

// FetchAllResourceRoutesResponse is the expected JSON envelope from the
// resource-routes upstream endpoint.
//
// Example upstream response:
//
//	{
//	  "resource_routes": [
//	    {
//	      "namespace":     "acme",
//	      "resource_type": "reports",
//	      "resource":      "report-42"
//	    }
//	  ]
//	}
type FetchAllResourceRoutesResponse struct {
	ResourceRoutes []ResourceRoute `json:"resource_routes"`
}

// ── Syncer ────────────────────────────────────────────────────────────────────

// Syncer periodically fetches the full permission set from an upstream HTTP
// endpoint and hands the response back to the caller to apply to the local store.
//
// Interval jitter (30–45 s by default) prevents multiple replicas from
// slamming the upstream simultaneously.
type Syncer struct {
	client                 *http.Client
	endpoint               string
	resourceRoutesEndpoint string
	store                  *db.RBACStore
	minInt                 time.Duration
	maxInt                 time.Duration
}

// New creates a Syncer.
//
//   - endpoint: upstream URL (falls back to config.SyncerEndpoint; override
//     at runtime with the SYNCER_ENDPOINT environment variable).
//   - s: the local BadgerDB store that will be updated after each fetch.
func New(endpoint string, s *db.RBACStore) *Syncer {
	if ep := os.Getenv("SYNCER_ENDPOINT"); ep != "" {
		endpoint = ep
	}
	if endpoint == "" {
		endpoint = config.SyncerEndpoint
	}

	resourceRoutesEndpoint := os.Getenv("SYNCER_RESOURCE_ROUTES_ENDPOINT")
	if resourceRoutesEndpoint == "" {
		resourceRoutesEndpoint = config.SyncerResourceRoutesEndpoint
	}

	return &Syncer{
		client: &http.Client{
			Timeout: time.Duration(config.SyncerHTTPTimeout) * time.Second,
		},
		endpoint:               endpoint,
		resourceRoutesEndpoint: resourceRoutesEndpoint,
		store:                  s,
		minInt:                 time.Duration(config.SyncerMinInterval) * time.Second,
		maxInt:                 time.Duration(config.SyncerMaxInterval) * time.Second,
	}
}

// FetchAll calls the upstream endpoint and returns the parsed permission list.
// The caller decides how to reconcile the result with the local store.
//
// Returns an error if the HTTP request fails, the status is not 2xx, or the
// body cannot be decoded.
func (sy *Syncer) FetchAll(ctx context.Context) (*FetchAllResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sy.endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("syncer: build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := sy.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("syncer: http get %s: %w", sy.endpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("syncer: upstream returned %d", resp.StatusCode)
	}

	var result FetchAllResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("syncer: decode response: %w", err)
	}

	return &result, nil
}

// FetchAllResourceRoutes calls the resource-routes upstream endpoint and
// returns the parsed route list.
// The caller decides how to reconcile the result with the local store.
func (sy *Syncer) FetchAllResourceRoutes(ctx context.Context) (*FetchAllResourceRoutesResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sy.resourceRoutesEndpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("syncer: build resource-routes request: %w", err)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := sy.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("syncer: http get %s: %w", sy.resourceRoutesEndpoint, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("syncer: resource-routes upstream returned %d", resp.StatusCode)
	}

	var result FetchAllResourceRoutesResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("syncer: decode resource-routes response: %w", err)
	}

	return &result, nil
}

// applyAllResourceRoutes upserts every resource route in resp into the local store.
func (sy *Syncer) applyAllResourceRoutes(resp *FetchAllResourceRoutesResponse) {
	ok, failed := 0, 0
	for _, r := range resp.ResourceRoutes {
		if err := sy.store.UpsertResourceRoute(r.Namespace, r.ResourceType, r.Resource); err != nil {
			log.Printf("[syncer] upsert resource-route failed (%s/%s/%s): %v",
				r.Namespace, r.ResourceType, r.Resource, err)
			failed++
		} else {
			ok++
		}
	}
	log.Printf("[syncer] applied %d resource-route(s), %d failure(s)", ok, failed)
}

// applyAll writes every permission in resp to the local store.
// Each entry is applied as a Grant so the reference-count stays consistent.
//
// TODO: replace with a full-reconcile strategy once the upstream supports
// returning deletions or a diff endpoint is available.
func (sy *Syncer) applyAll(resp *FetchAllResponse) {
	ok, failed := 0, 0
	for _, p := range resp.Permissions {
		if err := sy.store.Grant(p.Namespace, p.ResourceType, p.UserID, p.Resource, p.Action); err != nil {
			log.Printf("[syncer] grant failed (%s/%s/%s/%s/%s): %v",
				p.Namespace, p.ResourceType, p.UserID, p.Resource, p.Action, err)
			failed++
		} else {
			ok++
		}
	}
	log.Printf("[syncer] applied %d permission(s), %d failure(s)", ok, failed)
}

// Start runs the sync loop in the calling goroutine.
// Call it from a goroutine in main; cancel ctx to stop it cleanly.
//
//	ctx, cancel := context.WithCancel(context.Background())
//	go syncer.Start(ctx)
//	// … later …
//	cancel()
func (sy *Syncer) Start(ctx context.Context) {
	log.Printf("[syncer] started — polling %s every %v–%v",
		sy.endpoint, sy.minInt, sy.maxInt)

	for {
		// jitter: pick a random interval in [minInt, maxInt]
		interval := sy.minInt + time.Duration(rand.Int63n(int64(sy.maxInt-sy.minInt+1)))
		select {
		case <-ctx.Done():
			log.Println("[syncer] stopped")
			return
		case <-time.After(interval):
		}

		log.Printf("[syncer] running sync (next in %v–%v)…", sy.minInt, sy.maxInt)

		// ── permissions ───────────────────────────────────────────────────────
		permResp, err := sy.FetchAll(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[syncer] stopped")
				return
			}
			log.Printf("[syncer] permissions fetch error: %v — will retry in next cycle", err)
		} else {
			log.Printf("[syncer] fetched %d permission(s) from upstream", len(permResp.Permissions))
			sy.applyAll(permResp)
		}

		// ── resource routes ───────────────────────────────────────────────────
		routeResp, err := sy.FetchAllResourceRoutes(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Println("[syncer] stopped")
				return
			}
			log.Printf("[syncer] resource-routes fetch error: %v — will retry in next cycle", err)
		} else {
			log.Printf("[syncer] fetched %d resource-route(s) from upstream", len(routeResp.ResourceRoutes))
			sy.applyAllResourceRoutes(routeResp)
		}
	}
}
