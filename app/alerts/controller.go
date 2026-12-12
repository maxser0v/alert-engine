package alerts

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/platform/httpx"
)

// Controller serves GET /users/{user_id}/alerts.
type Controller struct{ repo *Repository }

// NewController returns the alerts HTTP controller.
func NewController(repo *Repository) *Controller { return &Controller{repo: repo} }

// Register mounts the alerts routes.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", c.list)
}

func (c *Controller) list(ctx *gin.Context) {
	userID := ctx.Param("user_id")
	if userID == "" || len(userID) > 128 {
		httpx.Error(ctx, http.StatusBadRequest, "user_id: must be 1 to 128 characters")
		return
	}
	since, err := parseSince(ctx.Query("since"))
	if err != nil {
		httpx.Error(ctx, http.StatusBadRequest, `since: must be an RFC 3339 time like "2026-12-12T15:00:00Z" (or unix seconds/milliseconds)`)
		return
	}
	list, err := c.repo.List(ctx.Request.Context(), userID, since)
	if err != nil {
		httpx.Error(ctx, http.StatusInternalServerError, "could not read alerts")
		return
	}
	if list == nil {
		list = []Alert{}
	}
	ctx.JSON(http.StatusOK, gin.H{"alerts": list})
}

// parseSince accepts RFC 3339, unix seconds or unix milliseconds; empty
// means "from the beginning".
func parseSince(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	// An unescaped "+" in a query string arrives as a space.
	s = strings.ReplaceAll(s, " ", "+")
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC(), nil
	}
	n, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return time.Time{}, err
	}
	if n > 1e12 { // milliseconds
		return time.UnixMilli(int64(n)).UTC(), nil
	}
	return time.Unix(0, int64(n*1e9)).UTC(), nil
}
