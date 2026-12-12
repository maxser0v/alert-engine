// Package httpx holds the small HTTP helpers every controller shares.
package httpx

import (
	"encoding/json"
	"errors"
	"io"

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

// DecodeJSON reads exactly one JSON value from r into v. Anything after it
// other than whitespace (a stray "}", a second object) is an error, so a
// malformed body is never half-accepted.
func DecodeJSON(r io.Reader, v any) error {
	dec := json.NewDecoder(r)
	if err := dec.Decode(v); err != nil {
		return err
	}
	if err := dec.Decode(&json.RawMessage{}); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the JSON value")
	}
	return nil
}
