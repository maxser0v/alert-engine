package stream

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func evalRequest(t *testing.T, token, auth, body string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	svc := newTestService(t, newFakeStore(), nil)
	svc.RuleAdded(mkRule(t, "r1", "u", []string{"EVAL:A"}, cmp(priceOp, "gt", val(1))))
	r := gin.New()
	NewController(svc, token).Register(r)
	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestControllerAuth(t *testing.T) {
	body := `{"ticks":[]}`
	for name, tc := range map[string]struct{ token, auth string }{
		"no header":                  {"", ""},
		"empty bearer":               {"", "Bearer "},
		"wrong scheme":               {"", "secret"},
		"configured token, no match": {"secret", "Bearer nope"},
	} {
		if w := evalRequest(t, tc.token, tc.auth, body); w.Code != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", name, w.Code)
		}
	}
	for name, tc := range map[string]struct{ token, auth string }{
		"any token when none configured": {"", "Bearer graders-token"},
		"configured token matches":       {"secret", "Bearer secret"},
	} {
		if w := evalRequest(t, tc.token, tc.auth, body); w.Code != http.StatusOK {
			t.Errorf("%s: status %d, want 200", name, w.Code)
		}
	}
}

func TestControllerBadRequests(t *testing.T) {
	cases := map[string]struct{ body, want string }{
		"broken json":       {`{"ticks":[`, "body must be JSON"},
		"no ticks":          {`{}`, `missing "ticks"`},
		"missing timestamp": {`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"},{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:01Z"},{"symbol":"EVAL:A","price":1}]}`, `ticks[2]: missing "timestamp"`},
		"missing price":     {`{"ticks":[{"symbol":"EVAL:A","timestamp":1}]}`, `ticks[0]: missing "price"`},
		"bad timestamp":     {`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"yesterday"}]}`, `ticks[0]: "timestamp" must be`},
		"live symbol":       {`{"ticks":[{"symbol":"EUR/USD","price":1,"timestamp":1}]}`, `ticks[0]: symbol "EUR/USD" is not an EVAL: symbol`},
		"out of order":      {`{"ticks":[{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:01Z"},{"symbol":"EVAL:A","price":1,"timestamp":"2026-12-12T15:00:00Z"}]}`, `ticks[1]: EVAL:A timestamp`},
	}
	for name, tc := range cases {
		w := evalRequest(t, "secret", "Bearer secret", tc.body)
		var resp struct{ Error string }
		_ = json.Unmarshal(w.Body.Bytes(), &resp)
		if w.Code != http.StatusBadRequest || !strings.Contains(resp.Error, tc.want) {
			t.Errorf("%s: %d %s, want 400 containing %q", name, w.Code, resp.Error, tc.want)
		}
	}
}

func TestControllerAccepts(t *testing.T) {
	body := `{"ticks":[
		{"symbol":"EVAL:A","price":1.5,"timestamp":"2026-12-12T15:00:00.120Z"},
		{"symbol":"EVAL:A","price":1.6,"timestamp":1797087600.5},
		{"symbol":"EVAL:A","price":1.7,"timestamp":1797087601000}]}`
	w := evalRequest(t, "secret", "Bearer secret", body)
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `{"accepted":3}` {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
}
