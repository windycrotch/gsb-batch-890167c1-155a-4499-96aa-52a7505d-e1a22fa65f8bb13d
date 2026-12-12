package server

import (
	"testing"

	"github.com/gin-gonic/gin"
)

// TestRegisterRoutesBuildsWithoutConflict ensures the job lifecycle routes
// (including the new history endpoint) register on the gin tree without
// httprouter conflicts. A conflict panics during registration and would prevent
// the server from starting.
func TestRegisterRoutesBuildsWithoutConflict(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()

	// registerRoutes constructs the JWT middleware (random key when unconfigured)
	// and registers every API route; any static/param conflict panics here.
	registerRoutes(r)

	want := map[string]bool{
		"GET /api/jobs":              false,
		"POST /api/jobs":             false,
		"GET /api/jobs/:id":          false,
		"PUT /api/jobs/:id":          false,
		"GET /api/jobs/:id/status":   false,
		"GET /api/jobs/:id/history":  false,
		"POST /api/jobs/:id/cancel":  false,
		"POST /api/jobs/:id/restart": false,
	}

	for _, rt := range r.Routes() {
		key := rt.Method + " " + rt.Path
		if _, ok := want[key]; ok {
			want[key] = true
		}
	}
	for route, found := range want {
		if !found {
			t.Errorf("expected route %q to be registered", route)
		}
	}
}
