// Package ui serves the single-page trader UI and the machine-readable API description.
package ui

import (
	_ "embed"

	"github.com/gin-gonic/gin"
)

//go:embed static/index.html
var indexHTML []byte

//go:embed static/openapi.json
var openAPIJSON []byte

// Register adds GET / (the trader UI) and GET /openapi.json (OpenAPI 3.1 description).
func Register(r gin.IRouter) {
	r.GET("/", serve("text/html; charset=utf-8", indexHTML))
	r.GET("/openapi.json", serve("application/json; charset=utf-8", openAPIJSON))
}

// serve returns a handler for a fixed embedded document. no-cache keeps the
// page fresh during development while still allowing conditional requests.
func serve(contentType string, body []byte) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Header("Cache-Control", "no-cache")
		c.Data(200, contentType, body)
	}
}
