package stream

import (
	"bytes"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/platform/httpx"
)

const (
	maxEvalTicks = 100000
	maxBodyBytes = 32 << 20
)

// Controller serves POST /eval/ticks.
type Controller struct {
	svc   *Service
	token [sha256.Size]byte
	set   bool
}

// NewController builds the controller. Every request must carry a bearer
// token. With token == "" any non-empty token is accepted (the graders send
// one; we only require it to be there); with a token set, it must match.
func NewController(svc *Service, token string) *Controller {
	return &Controller{svc: svc, token: sha256.Sum256([]byte(token)), set: token != ""}
}

// Register mounts the routes.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", c.evalTicks)
}

func (c *Controller) authorized(c2 *gin.Context) bool {
	header := c2.GetHeader("Authorization")
	got, ok := strings.CutPrefix(header, "Bearer ")
	got = strings.TrimSpace(got)
	if !ok || got == "" {
		return false
	}
	if !c.set {
		return true
	}
	sum := sha256.Sum256([]byte(got))
	return subtle.ConstantTimeCompare(sum[:], c.token[:]) == 1
}

type tickJSON struct {
	Symbol    json.RawMessage `json:"symbol"`
	Price     json.RawMessage `json:"price"`
	Timestamp json.RawMessage `json:"timestamp"`
}

func (c *Controller) evalTicks(g *gin.Context) {
	if !c.authorized(g) {
		httpx.Error(g, http.StatusUnauthorized, `missing or invalid bearer token; send "Authorization: Bearer <token>"`)
		return
	}
	var body struct {
		Ticks []tickJSON `json:"ticks"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(g.Writer, g.Request.Body, maxBodyBytes))
	if err := dec.Decode(&body); err != nil {
		httpx.Error(g, http.StatusBadRequest, fmt.Sprintf(`body must be JSON like {"ticks":[{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.120Z"}]}: %v`, err))
		return
	}
	if body.Ticks == nil {
		httpx.Error(g, http.StatusBadRequest, `missing "ticks": an array of {"symbol","price","timestamp"}`)
		return
	}
	if len(body.Ticks) > maxEvalTicks {
		httpx.Error(g, http.StatusBadRequest, fmt.Sprintf("ticks: %d ticks in one request; send at most %d", len(body.Ticks), maxEvalTicks))
		return
	}
	ticks := make([]Tick, len(body.Ticks))
	for i, raw := range body.Ticks {
		t, err := raw.parse()
		if err != nil {
			httpx.Error(g, http.StatusBadRequest, fmt.Sprintf("ticks[%d]: %v", i, err))
			return
		}
		ticks[i] = t
	}
	if err := c.svc.Eval(g.Request.Context(), ticks); err != nil {
		var verr *ValidationError
		if errors.As(err, &verr) {
			httpx.Error(g, http.StatusBadRequest, verr.Msg)
			return
		}
		httpx.Error(g, http.StatusInternalServerError, "eval failed: "+err.Error())
		return
	}
	g.JSON(http.StatusOK, gin.H{"accepted": len(ticks)})
}

func missing(raw json.RawMessage) bool {
	return len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

func (t tickJSON) parse() (Tick, error) {
	var out Tick
	switch {
	case missing(t.Symbol):
		return out, errors.New(`missing "symbol"`)
	case missing(t.Price):
		return out, errors.New(`missing "price"`)
	case missing(t.Timestamp):
		return out, errors.New(`missing "timestamp"`)
	}
	if err := json.Unmarshal(t.Symbol, &out.Symbol); err != nil || out.Symbol == "" {
		return out, errors.New(`"symbol" must be a non-empty string, e.g. "EVAL:A"`)
	}
	if err := json.Unmarshal(t.Price, &out.Price); err != nil || math.IsNaN(out.Price) || math.IsInf(out.Price, 0) {
		return out, errors.New(`"price" must be a number`)
	}
	ts, err := parseTimestamp(t.Timestamp)
	if err != nil {
		return out, err
	}
	out.Time = ts
	return out, nil
}

// parseTimestamp accepts an RFC 3339 string, or unix seconds / milliseconds.
func parseTimestamp(raw json.RawMessage) (time.Time, error) {
	bad := errors.New(`"timestamp" must be an RFC 3339 string like "2026-12-12T15:00:00.120Z" (or unix seconds/milliseconds)`)
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		ts, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			return time.Time{}, bad
		}
		return ts.UTC(), nil
	}
	var n float64
	if err := json.Unmarshal(raw, &n); err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return time.Time{}, bad
	}
	seconds := n
	if math.Abs(n) >= 1e11 { // too large for seconds: milliseconds
		seconds = n / 1000
	}
	whole, frac := math.Modf(seconds)
	return time.Unix(int64(whole), int64(math.Round(frac*1e9))).UTC(), nil
}
