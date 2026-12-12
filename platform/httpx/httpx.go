// Package httpx holds the small HTTP helpers every controller shares.
package httpx

import (
	"github.com/gin-gonic/gin"
)

// ErrorBody is the JSON shape of every 4xx/5xx response.
type ErrorBody struct {
	Error string `json:"error"`
}

// Error writes {"error": msg} with the status and stops the handler chain.
func Error(c *gin.Context, status int, msg string) {
	c.AbortWithStatusJSON(status, ErrorBody{Error: msg})
}
