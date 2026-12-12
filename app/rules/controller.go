package rules

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/platform/httpx"
)

const maxBodyBytes = 1 << 20

// Controller serves the rules endpoints.
type Controller struct{ svc *Service }

// NewController returns the rules HTTP controller.
func NewController(svc *Service) *Controller { return &Controller{svc: svc} }

// Register mounts the rules routes.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", c.create)
	r.GET("/users/:user_id/rules", c.list)
	r.GET("/users/:user_id/rules/:rule_id", c.get)
	r.DELETE("/users/:user_id/rules/:rule_id", c.delete)
}

type ruleView struct {
	ID        string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
	Kind      string          `json:"kind"`
	CreatedAt string          `json:"created_at"`
}

func view(r *Rule) ruleView {
	return ruleView{
		ID:        r.ID,
		Name:      r.Name,
		Symbols:   r.Symbols,
		Condition: r.Condition,
		Kind:      string(r.Kind),
		CreatedAt: r.CreatedAt.UTC().Format("2006-01-02T15:04:05.000Z07:00"),
	}
}

func (c *Controller) create(ctx *gin.Context) {
	userID, ok := UserID(ctx)
	if !ok {
		return
	}
	var in CreateInput
	dec := json.NewDecoder(http.MaxBytesReader(ctx.Writer, ctx.Request.Body, maxBodyBytes))
	if err := dec.Decode(&in); err != nil {
		httpx.Error(ctx, http.StatusBadRequest, "request body is not valid JSON: "+err.Error())
		return
	}
	r, err := c.svc.Create(ctx.Request.Context(), userID, in)
	var verr *ValidationError
	switch {
	case errors.As(err, &verr):
		httpx.Error(ctx, http.StatusBadRequest, verr.Error())
	case err != nil:
		httpx.Error(ctx, http.StatusInternalServerError, "could not store the rule")
	default:
		ctx.JSON(http.StatusCreated, gin.H{"rule_id": r.ID, "kind": r.Kind})
	}
}

func (c *Controller) list(ctx *gin.Context) {
	userID, ok := UserID(ctx)
	if !ok {
		return
	}
	rules, err := c.svc.List(ctx.Request.Context(), userID)
	if err != nil {
		httpx.Error(ctx, http.StatusInternalServerError, "could not list rules")
		return
	}
	out := make([]ruleView, 0, len(rules))
	for _, r := range rules {
		out = append(out, view(r))
	}
	ctx.JSON(http.StatusOK, gin.H{"rules": out})
}

func (c *Controller) get(ctx *gin.Context) {
	userID, ok := UserID(ctx)
	if !ok {
		return
	}
	r, err := c.svc.Get(ctx.Request.Context(), userID, ctx.Param("rule_id"))
	if !c.found(ctx, err) {
		return
	}
	ctx.JSON(http.StatusOK, view(r))
}

func (c *Controller) delete(ctx *gin.Context) {
	userID, ok := UserID(ctx)
	if !ok {
		return
	}
	err := c.svc.Delete(ctx.Request.Context(), userID, ctx.Param("rule_id"))
	if !c.found(ctx, err) {
		return
	}
	ctx.Status(http.StatusNoContent)
}

func (c *Controller) found(ctx *gin.Context, err error) bool {
	switch {
	case errors.Is(err, ErrNotFound):
		httpx.Error(ctx, http.StatusNotFound, "rule "+ctx.Param("rule_id")+" not found for user "+ctx.Param("user_id"))
		return false
	case err != nil:
		httpx.Error(ctx, http.StatusInternalServerError, "could not read the rule")
		return false
	}
	return true
}

// UserID reads and checks the :user_id path parameter, answering 400 itself
// when it is unusable.
func UserID(ctx *gin.Context) (string, bool) {
	id := ctx.Param("user_id")
	if id == "" || len(id) > 128 {
		httpx.Error(ctx, http.StatusBadRequest, "user_id: must be 1 to 128 characters")
		return "", false
	}
	return id, true
}
