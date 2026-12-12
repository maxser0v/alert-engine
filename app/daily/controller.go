package daily

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"alertengine/app/condition"
	"alertengine/app/rules"
	"alertengine/platform/httpx"
)

const (
	defaultBacktestDays = 30
	maxBacktestDays     = 500
)

// RuleGetter looks up one user's rule.
type RuleGetter interface {
	Get(ctx context.Context, userID, ruleID string) (*rules.Rule, error)
}

// Controller serves the backtest endpoint.
type Controller struct {
	svc   *Service
	rules RuleGetter
}

// NewController returns the backtest controller.
func NewController(svc *Service, rules RuleGetter) *Controller {
	return &Controller{svc: svc, rules: rules}
}

// Register adds GET /users/:user_id/rules/:rule_id/backtest.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", c.backtest)
}

func (c *Controller) backtest(ctx *gin.Context) {
	days, ok := parseDays(ctx.Query("days"))
	if !ok {
		httpx.Error(ctx, http.StatusBadRequest, "days must be a whole number from 1 to 500")
		return
	}
	rule, err := c.rules.Get(ctx, ctx.Param("user_id"), ctx.Param("rule_id"))
	if errors.Is(err, rules.ErrNotFound) {
		httpx.Error(ctx, http.StatusNotFound, "rule not found")
		return
	}
	if err != nil {
		httpx.Error(ctx, http.StatusInternalServerError, "could not load the rule: "+err.Error())
		return
	}
	if rule.Cond == nil {
		if rule.Cond, err = condition.Parse(rule.Condition); err != nil {
			httpx.Error(ctx, http.StatusBadRequest, err.Error())
			return
		}
	}
	if rule.Cond.Kind() == condition.KindNews {
		httpx.Error(ctx, http.StatusBadRequest, "backtest replays daily candles, but this is a news rule: it fires on new press releases as they appear; see GET /users/{user_id}/alerts")
		return
	}
	if interval := intradayInterval(rule.Cond); interval != "" {
		httpx.Error(ctx, http.StatusBadRequest, backtestUnsupported(interval).Error())
		return
	}

	found, err := c.svc.Backtest(ctx, rule, days)
	var input *InputError
	switch {
	case errors.As(err, &input):
		httpx.Error(ctx, http.StatusBadRequest, input.Msg)
	case err != nil:
		httpx.Error(ctx, http.StatusBadGateway, "market data unavailable: "+err.Error())
	default:
		ctx.JSON(http.StatusOK, gin.H{"alerts": found})
	}
}

func parseDays(raw string) (int, bool) {
	if raw == "" {
		return defaultBacktestDays, true
	}
	days, err := strconv.Atoi(raw)
	return days, err == nil && days >= 1 && days <= maxBacktestDays
}
