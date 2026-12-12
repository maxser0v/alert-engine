package twelvedata

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// maxPressReleases is the most items /press_releases returns in one call.
const maxPressReleases = 10

// PressRelease is one news item from /press_releases (Twelve Data has no
// separate news endpoint).
type PressRelease struct {
	ID          string
	Title       string
	Source      string
	PublishedAt time.Time
}

// PressReleases returns the newest press releases of a symbol (at most 10,
// one credit), oldest first. It is never cached: freshness is the point.
// Symbols without releases (crypto, forex) return an empty list.
func (c *Client) PressReleases(ctx context.Context, symbol string, limit int) ([]PressRelease, error) {
	q := url.Values{}
	q.Set("symbol", symbol)
	q.Set("outputsize", strconv.Itoa(min(max(limit, 1), maxPressReleases)))
	body, err := c.get(ctx, "press_releases", q, 0)
	if err != nil {
		return nil, err
	}
	return parsePressReleases(body)
}

func parsePressReleases(body []byte) ([]PressRelease, error) {
	var r struct {
		PressReleases []struct {
			ID       string `json:"id"`
			Datetime string `json:"datetime"`
			Title    string `json:"title"`
			Source   string `json:"source"`
		} `json:"press_releases"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("twelvedata: bad press_releases response: %w", err)
	}
	out := make([]PressRelease, 0, len(r.PressReleases))
	for _, p := range r.PressReleases {
		t, err := time.Parse(time.RFC3339, p.Datetime)
		if err != nil || p.ID == "" {
			continue
		}
		out = append(out, PressRelease{
			ID:          p.ID,
			Title:       strings.TrimSpace(html.UnescapeString(p.Title)),
			Source:      strings.TrimSpace(p.Source),
			PublishedAt: t.UTC(),
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].PublishedAt.Equal(out[j].PublishedAt) {
			return out[i].PublishedAt.Before(out[j].PublishedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}
