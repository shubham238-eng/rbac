package handlers

import (
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"rbac/src/db"
	"rbac/src/models"
)

// ── Health ────────────────────────────────────────────────────────────────────

func Health(c *gin.Context) {
	c.JSON(http.StatusOK, models.HealthResponse{
		Status:    "ok",
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	})
}

// ── Stats ─────────────────────────────────────────────────────────────────────

// DBStats handles GET /stats — returns record count and estimated storage size.
func DBStats(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		active, estBytes := s.Stats()
		c.JSON(http.StatusOK, models.DBStatsResponse{
			ActivePermissions: active,
			EstimatedBytes:    estBytes,
			EstimatedSize:     humanBytes(estBytes),
			RetrievedAt:       time.Now().UTC(),
		})
	}
}

// humanBytes converts a byte count to a human-readable string (KB / MB / GB).
func humanBytes(b int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
	)
	switch {
	case b >= gb:
		return fmt.Sprintf("%.2f GB", float64(b)/float64(gb))
	case b >= mb:
		return fmt.Sprintf("%.2f MB", float64(b)/float64(mb))
	case b >= kb:
		return fmt.Sprintf("%.2f KB", float64(b)/float64(kb))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

// ── Grant / Revoke ────────────────────────────────────────────────────────────

// Grant handles POST /rbac/grant
func Grant(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req models.GrantRevokeRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if err := s.Grant(req.Namespace, req.ResourceType, req.UserID, req.ResourceID, req.Action); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, models.GrantRevokeResponse{Status: "granted"})
	}
}

// Revoke handles POST /rbac/revoke
func Revoke(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req models.GrantRevokeRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		if err := s.Revoke(req.Namespace, req.ResourceType, req.UserID, req.ResourceID, req.Action); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.JSON(http.StatusOK, models.GrantRevokeResponse{Status: "revoked"})
	}
}

// ── Route 1: GET /:namespace/:user/:resourceType/:resource/:permission ─────────

// PermissionCheck checks whether the user has the given permission on the given resource.
func PermissionCheck(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		var uri models.PermissionCheckURI
		if err := c.ShouldBindUri(&uri); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		dbStart := time.Now()
		allowed, err := s.Check(uri.Namespace, uri.ResourceType, uri.User, uri.Resource, uri.Permission)
		dbUs := time.Since(dbStart).Microseconds()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, models.PermissionCheckResponse{
			Namespace:    uri.Namespace,
			User:         uri.User,
			ResourceType: uri.ResourceType,
			Resource:     uri.Resource,
			Permission:   uri.Permission,
			Allowed:      allowed,
			DBFetchUs:    dbUs,
		})
	}
}

// ── Route 2: GET /:namespace/:user/:resourceType/:resource ────────────────────

// ResourcePermissions returns all permissions the user holds on the given resource.
func ResourcePermissions(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		var uri models.ResourceURI
		if err := c.ShouldBindUri(&uri); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		dbStart := time.Now()
		permissions, err := s.GetAllowedActions(uri.Namespace, uri.ResourceType, uri.User, uri.Resource)
		dbUs := time.Since(dbStart).Microseconds()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if permissions == nil {
			permissions = []string{}
		}

		c.JSON(http.StatusOK, models.ResourceResponse{
			Namespace:    uri.Namespace,
			User:         uri.User,
			ResourceType: uri.ResourceType,
			Resource:     uri.Resource,
			Permissions:  permissions,
			DBFetchUs:    dbUs,
			RetrievedAt:  time.Now().UTC(),
		})
	}
}

// ── Route 3: GET /:namespace/:user/:resourceType/permissions/:permission ───────

// PermissionScope returns all resources (of the given type) on which the user
// holds the specified permission.
func PermissionScope(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		var uri models.PermissionScopeURI
		if err := c.ShouldBindUri(&uri); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		dbStart := time.Now()
		resources, err := s.GetResourcesWithPermission(uri.Namespace, uri.ResourceType, uri.User, uri.Permission)
		dbUs := time.Since(dbStart).Microseconds()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if resources == nil {
			resources = []string{}
		}

		c.JSON(http.StatusOK, models.PermissionScopeResponse{
			Namespace:    uri.Namespace,
			User:         uri.User,
			ResourceType: uri.ResourceType,
			Permission:   uri.Permission,
			Resources:    resources,
			DBFetchUs:    dbUs,
			RetrievedAt:  time.Now().UTC(),
		})
	}
}

// ── Route 4: GET /rbac/:namespace/:user/permissions ───────────────────────────

// AllUserPermissions returns every permission the user holds within a namespace,
// grouped as resourceType → resource → []actions.
func AllUserPermissions(s *db.RBACStore) gin.HandlerFunc {
	return func(c *gin.Context) {
		var uri models.AllUserPermissionsURI
		if err := c.ShouldBindUri(&uri); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		dbStart := time.Now()
		perms, err := s.GetAllUserPermissions(uri.Namespace, uri.User)
		dbUs := time.Since(dbStart).Microseconds()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		if perms == nil {
			perms = map[string]map[string][]string{}
		}

		c.JSON(http.StatusOK, models.AllUserPermissionsResponse{
			Namespace:   uri.Namespace,
			User:        uri.User,
			Permissions: perms,
			DBFetchUs:   dbUs,
			RetrievedAt: time.Now().UTC(),
		})
	}
}
