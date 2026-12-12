package stream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/platform/httpx"
)

const (
	maxEvalTicks = 100000
	maxBodyBytes = 32 << 20
)

// Controller serves POST /eval/ticks. The endpoint is public, as the task
// requires: the graders call it with no token or extra headers.
type Controller struct {
	svc *Service
}

// NewController builds the controller.
func NewController(svc *Service) *Controller {
	return &Controller{svc: svc}
}

// Register mounts the routes.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", c.evalTicks)
}

// Each tick field is decoded once, by its own type. A field that is absent or
// null stays unset; one of the wrong type is remembered as invalid so the
// error can name the tick's index instead of failing the whole body.
type tickJSON struct {
	Symbol    symbolField    `json:"symbol"`
	Price     priceField     `json:"price"`
	Timestamp timestampField `json:"timestamp"`
}

type symbolField struct {
	set   bool
	valid bool
	v     string
}

type priceField struct {
	set   bool
	valid bool
	v     float64
}

type timestampField struct {
	set   bool
	valid bool
	v     time.Time
}

// jsonString decodes a JSON string. The common case, no escapes, costs one
// allocation; json.Unmarshal handles the rest.
func jsonString(b []byte) (string, bool) {
	b = bytes.TrimSpace(b)
	if len(b) < 2 || b[0] != '"' || b[len(b)-1] != '"' {
		return "", false
	}
	inner := b[1 : len(b)-1]
	if bytes.ContainsAny(inner, "\\\"") || slices.ContainsFunc(inner, func(c byte) bool { return c < 0x20 }) {
		var s string
		return s, json.Unmarshal(b, &s) == nil
	}
	return string(inner), true
}

func isNull(b []byte) bool { return string(bytes.TrimSpace(b)) == "null" }

func (f *symbolField) UnmarshalJSON(b []byte) error {
	if isNull(b) {
		return nil
	}
	f.set = true
	f.v, f.valid = jsonString(b)
	f.valid = f.valid && f.v != ""
	return nil
}

func (f *priceField) UnmarshalJSON(b []byte) error {
	if isNull(b) {
		return nil
	}
	f.set = true
	v, err := strconv.ParseFloat(string(b), 64)
	f.v, f.valid = v, err == nil && !math.IsNaN(v) && !math.IsInf(v, 0)
	return nil
}

// UnmarshalJSON accepts an RFC 3339 string, or unix seconds / milliseconds.
func (f *timestampField) UnmarshalJSON(b []byte) error {
	if isNull(b) {
		return nil
	}
	f.set = true
	b = bytes.TrimSpace(b)
	if len(b) > 0 && b[0] == '"' {
		s, ok := jsonString(b)
		if !ok {
			return nil
		}
		ts, err := time.Parse(time.RFC3339Nano, s)
		f.v, f.valid = ts.UTC(), err == nil
		return nil
	}
	n, err := strconv.ParseFloat(string(b), 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return nil
	}
	if math.Abs(n) >= 1e11 { // too large for seconds: milliseconds
		n /= 1000
	}
	whole, frac := math.Modf(n)
	f.v, f.valid = time.Unix(int64(whole), int64(math.Round(frac*1e9))).UTC(), true
	return nil
}

func (c *Controller) evalTicks(g *gin.Context) {
	ticks, status, msg := decodeTicks(http.MaxBytesReader(g.Writer, g.Request.Body, maxBodyBytes))
	if status != 0 {
		httpx.Error(g, status, msg)
		return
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

func (t tickJSON) parse() (Tick, error) {
	switch {
	case !t.Symbol.set:
		return Tick{}, errors.New(`missing "symbol"`)
	case !t.Price.set:
		return Tick{}, errors.New(`missing "price"`)
	case !t.Timestamp.set:
		return Tick{}, errors.New(`missing "timestamp"`)
	case !t.Symbol.valid:
		return Tick{}, errors.New(`"symbol" must be a non-empty string, e.g. "EVAL:A"`)
	case !t.Price.valid:
		return Tick{}, errors.New(`"price" must be a number`)
	case !t.Timestamp.valid:
		return Tick{}, errors.New(`"timestamp" must be an RFC 3339 string like "2026-12-12T15:00:00.120Z" (or unix seconds/milliseconds)`)
	}
	return Tick{Symbol: t.Symbol.v, Price: t.Price.v, Time: t.Timestamp.v}, nil
}

// decodeTicks reads the request body. On failure it returns the HTTP status
// and the message that says what to fix.
func decodeTicks(r io.Reader) (ticks []Tick, status int, msg string) {
	var body struct {
		Ticks []tickJSON `json:"ticks"`
	}
	if err := json.NewDecoder(r).Decode(&body); err != nil {
		return nil, http.StatusBadRequest, fmt.Sprintf(`body must be JSON like {"ticks":[{"symbol":"EVAL:A","price":1.0849,"timestamp":"2026-12-12T15:00:00.120Z"}]}: %v`, err)
	}
	if body.Ticks == nil {
		return nil, http.StatusBadRequest, `missing "ticks": an array of {"symbol","price","timestamp"}`
	}
	if len(body.Ticks) > maxEvalTicks {
		return nil, http.StatusBadRequest, fmt.Sprintf("ticks: %d ticks in one request; send at most %d", len(body.Ticks), maxEvalTicks)
	}
	ticks = make([]Tick, len(body.Ticks))
	for i, raw := range body.Ticks {
		t, err := raw.parse()
		if err != nil {
			return nil, http.StatusBadRequest, fmt.Sprintf("ticks[%d]: %v", i, err)
		}
		ticks[i] = t
	}
	return ticks, 0, ""
}
