package router

import (
	"github.com/gin-gonic/gin"

	"rbac/src/db"
	"rbac/src/handlers"
)

// Setup wires all routes onto a new Gin engine and returns it.
func Setup(s *db.RBACStore) *gin.Engine {
	r := gin.New()
	r.Use(gin.Logger())
	r.Use(gin.Recovery())

	// ── System ────────────────────────────────────────────────────────────────
	r.GET("/health", handlers.Health)
	r.GET("/stats", handlers.DBStats(s))

	// ── Write operations ──────────────────────────────────────────────────────
	rbac := r.Group("/rbac")
	{
		rbac.POST("/grant", handlers.Grant(s))
		rbac.POST("/revoke", handlers.Revoke(s))

		// Route 4 – all permissions a user holds within a namespace (all resource types)
		//   GET /rbac/:namespace/:user/permissions
		//   Example: /rbac/acme/alice/permissions
		rbac.GET("/:namespace/:user/permissions", handlers.AllUserPermissions(s))
	}

	// ── Read / check routes ───────────────────────────────────────────────────
	//
	// Route 1 – specific permission check on a specific resource
	//   GET /:namespace/:user/:resourceType/:resource/:permission
	//   Example: /acme/alice/reports/report-42/read
	//
	// Route 2 – all permissions a user holds on a specific resource
	//   GET /:namespace/:user/:resourceType/:resource
	//   Example: /acme/alice/reports/report-42
	//
	// Route 3 – all resources (of a type) on which the user holds a permission
	//   GET /:namespace/:user/:resourceType/permissions/:permission
	//   The literal "permissions" segment keeps this unambiguous vs Route 2.
	//   Example: /acme/alice/reports/permissions/read
	r.GET("/:namespace/:user/:resourceType/:resource/:permission", handlers.PermissionCheck(s))
	r.GET("/:namespace/:user/:resourceType/:resource", handlers.ResourcePermissions(s))
	r.GET("/:namespace/:user/:resourceType/permissions/:permission", handlers.PermissionScope(s))

	return r
}
