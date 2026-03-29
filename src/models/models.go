package models

import "time"

// ── Health ────────────────────────────────────────────────────────────────────

// HealthResponse is returned by GET /health.
type HealthResponse struct {
	Status    string `json:"status"`
	Timestamp string `json:"timestamp"`
}

// ── Grant / Revoke (write operations) ────────────────────────────────────────

// GrantRevokeRequest is the JSON body for POST /rbac/grant and POST /rbac/revoke.
type GrantRevokeRequest struct {
	Namespace    string `json:"namespace"      binding:"required"`
	ResourceType string `json:"resource_type"  binding:"required"`
	UserID       string `json:"user_id"        binding:"required"`
	ResourceID   string `json:"resource_id"    binding:"required"`
	Action       string `json:"action"         binding:"required"`
}

// GrantRevokeResponse is returned after a successful grant or revoke.
type GrantRevokeResponse struct {
	Status string `json:"status"` // "granted" | "revoked"
}

// ── Route 1: GET /:namespace/:user/:resourceType/:resource/:permission ────────

// PermissionCheckURI holds the five path parameters for Route 1.
type PermissionCheckURI struct {
	Namespace    string `uri:"namespace"    binding:"required"`
	User         string `uri:"user"         binding:"required"`
	ResourceType string `uri:"resourceType" binding:"required"`
	Resource     string `uri:"resource"     binding:"required"`
	Permission   string `uri:"permission"   binding:"required"`
}

// PermissionCheckResponse is the response body for Route 1.
type PermissionCheckResponse struct {
	Namespace    string `json:"namespace"`
	User         string `json:"user"`
	ResourceType string `json:"resource_type"`
	Resource     string `json:"resource"`
	Permission   string `json:"permission"`
	Allowed      bool   `json:"allowed"`
	DBFetchUs    int64  `json:"db_fetch_us"` // time spent inside BadgerDB (µs)
}

// ── Route 2: GET /:namespace/:user/:resourceType/:resource ───────────────────

// ResourceURI holds the four path parameters for Route 2.
type ResourceURI struct {
	Namespace    string `uri:"namespace"    binding:"required"`
	User         string `uri:"user"         binding:"required"`
	ResourceType string `uri:"resourceType" binding:"required"`
	Resource     string `uri:"resource"     binding:"required"`
}

// ResourceResponse is the response body for Route 2.
// Permissions lists every action the user holds on the given resource.
type ResourceResponse struct {
	Namespace    string    `json:"namespace"`
	User         string    `json:"user"`
	ResourceType string    `json:"resource_type"`
	Resource     string    `json:"resource"`
	Permissions  []string  `json:"permissions"`
	DBFetchUs    int64     `json:"db_fetch_us"` // time spent inside BadgerDB (µs)
	RetrievedAt  time.Time `json:"retrieved_at"`
}

// ── Route 3: GET /:namespace/:user/:resourceType/permissions/:permission ──────

// PermissionScopeURI holds the four path parameters for Route 3.
// The literal "permissions" segment in the URL keeps it unambiguous vs Route 2.
type PermissionScopeURI struct {
	Namespace    string `uri:"namespace"    binding:"required"`
	User         string `uri:"user"         binding:"required"`
	ResourceType string `uri:"resourceType" binding:"required"`
	Permission   string `uri:"permission"   binding:"required"`
}

// PermissionScopeResponse is the response body for Route 3.
// Resources lists every resource (of the given type) on which the user holds
// the specified permission.
type PermissionScopeResponse struct {
	Namespace    string    `json:"namespace"`
	User         string    `json:"user"`
	ResourceType string    `json:"resource_type"`
	Permission   string    `json:"permission"`
	Resources    []string  `json:"resources"`
	DBFetchUs    int64     `json:"db_fetch_us"` // time spent inside BadgerDB (µs)
	RetrievedAt  time.Time `json:"retrieved_at"`
}

// ── Route 4: GET /rbac/:namespace/:user/permissions ───────────────────────────

// AllUserPermissionsURI holds the two path parameters for Route 4.
type AllUserPermissionsURI struct {
	Namespace string `uri:"namespace" binding:"required"`
	User      string `uri:"user"      binding:"required"`
}

// AllUserPermissionsResponse is the response body for Route 4.
// Permissions is a nested map: resourceType → resource → []actions.
type AllUserPermissionsResponse struct {
	Namespace   string                         `json:"namespace"`
	User        string                         `json:"user"`
	Permissions map[string]map[string][]string `json:"permissions"`
	DBFetchUs   int64                          `json:"db_fetch_us"` // time spent inside BadgerDB (µs)
	RetrievedAt time.Time                      `json:"retrieved_at"`
}

// ── GET /stats ────────────────────────────────────────────────────────────────

// DBStatsResponse is returned by GET /stats.
type DBStatsResponse struct {
	ActivePermissions int64     `json:"active_permissions"`
	EstimatedBytes    int64     `json:"estimated_bytes"`
	EstimatedSize     string    `json:"estimated_size"`
	RetrievedAt       time.Time `json:"retrieved_at"`
}
