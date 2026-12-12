package ui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func get(t *testing.T, path string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	Register(r)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func TestIndexIsHTML(t *testing.T) {
	w := get(t, "/")
	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("content-type = %q", ct)
	}
	if w.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("missing no-cache header")
	}
	if !strings.Contains(w.Body.String(), "<html") {
		t.Fatalf("body is not an HTML page")
	}
}

func TestOpenAPIIsValidJSON(t *testing.T) {
	w := get(t, "/openapi.json")
	if w.Code != 200 {
		t.Fatalf("status = %d", w.Code)
	}
	var doc map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &doc); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if _, ok := doc["openapi"]; !ok {
		t.Fatalf(`missing "openapi" key`)
	}
	if _, ok := doc["paths"]; !ok {
		t.Fatalf(`missing "paths" key`)
	}
}
