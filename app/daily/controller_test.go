package daily

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/rules"
)

type fakeRules map[string]*rules.Rule

func (f fakeRules) Get(_ context.Context, userID, ruleID string) (*rules.Rule, error) {
	if r, ok := f[userID+"/"+ruleID]; ok {
		return r, nil
	}
	return nil, rules.ErrNotFound
}

func newTestRouter(t *testing.T, stored ...*rules.Rule) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	getter := fakeRules{}
	for _, r := range stored {
		getter[r.UserID+"/"+r.ID] = r
	}
	svc := NewService(Config{Data: loadPublicCandles(t), Alerts: &fakeStore{}, Now: func() time.Time { return publicNow }})
	router := gin.New()
	NewController(svc, getter).Register(router)
	return router
}

func get(router *gin.Engine, url string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, url, nil))
	return w
}

func TestControllerBacktest(t *testing.T) {
	daily := newRule(t, "r1", []string{"AAPL"}, `{"left":{"price":{}},"op":"crosses_above","right":{"value":355}}`)
	intraday := newRule(t, "r2", []string{"AAPL"}, `{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"lt","right":{"value":30}}`)
	unknown := newRule(t, "r3", []string{"NOPE"}, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	news := newRule(t, "r4", []string{"NVDA"}, `{"left":{"news":{}},"op":"gt","right":{"value":0}}`)
	router := newTestRouter(t, daily, intraday, unknown, news)

	tests := []struct {
		name   string
		url    string
		status int
		errHas string
	}{
		{"rule not found", "/users/u1/rules/missing/backtest", 404, "not found"},
		{"other user's rule", "/users/u2/rules/r1/backtest", 404, "not found"},
		{"days not a number", "/users/u1/rules/r1/backtest?days=abc", 400, "days must be a whole number from 1 to 500"},
		{"days zero", "/users/u1/rules/r1/backtest?days=0", 400, "days must be a whole number from 1 to 500"},
		{"days too big", "/users/u1/rules/r1/backtest?days=501", 400, "days must be a whole number from 1 to 500"},
		{"intraday rule", "/users/u1/rules/r2/backtest", 400, "5min"},
		{"unknown symbol", "/users/u1/rules/r3/backtest", 400, "NOPE"},
		{"news rule", "/users/u1/rules/r4/backtest", 400, "this is a news rule"},
	}
	for _, tc := range tests {
		w := get(router, tc.url)
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.errHas) {
			t.Errorf("%s: %d %s; want %d containing %q", tc.name, w.Code, w.Body.String(), tc.status, tc.errHas)
		}
	}

	w := get(router, "/users/u1/rules/r1/backtest?days=30")
	if w.Code != 200 {
		t.Fatalf("status %d: %s", w.Code, w.Body.String())
	}
	var body struct {
		Alerts []BacktestAlert `json:"alerts"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Alerts) != 3 || body.Alerts[0].Symbol != "AAPL" || body.Alerts[0].TriggeredAt != "2026-11-11" || body.Alerts[0].Values["price"] == 0 {
		t.Errorf("alerts = %+v", body.Alerts)
	}
	if w := get(router, "/users/u1/rules/r1/backtest?days=500"); w.Code != 200 {
		t.Errorf("days=500: %d", w.Code)
	}
}

func TestControllerParsesRuleWithoutCompiledCondition(t *testing.T) {
	r := newRule(t, "r1", []string{"AAPL"}, `{"left":{"price":{}},"op":"gt","right":{"value":1000}}`)
	r.Cond = nil
	w := get(newTestRouter(t, r), "/users/u1/rules/r1/backtest")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"alerts":[]`) {
		t.Errorf("%d %s", w.Code, w.Body.String())
	}
}
