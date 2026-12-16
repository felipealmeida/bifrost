package routing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
)

// weeklyQuotaConfigEnv names the JSON file that enables weekly-reset ordering. The config is never
// part of routing.Config and is never persisted.
const weeklyQuotaConfigEnv = "BIFROST_WEEKLY_QUOTA_CONFIG"

const (
	weeklyQuotaSourceTeamClaude = "teamclaude_capacity"
	weeklyQuotaSourceCodex      = "codex_usage_file"

	weeklyQuotaMaxBody = 1 << 20
	weeklyWindow       = 7 * 24 * time.Hour
)

type weeklyQuotaConfig struct {
	Enabled               bool                         `json:"enabled"`
	RefreshSeconds        int                          `json:"refresh_seconds"`
	HTTPTimeoutSeconds    int                          `json:"http_timeout_seconds"`
	MaxSnapshotAgeSeconds int                          `json:"max_snapshot_age_seconds"`
	MinHeadroom           float64                      `json:"min_headroom"`
	TieSeconds            int                          `json:"tie_seconds"`
	Providers             map[string]weeklyQuotaSource `json:"providers"`
}

type weeklyQuotaSource struct {
	Type string `json:"type"`
	URL  string `json:"url,omitempty"`
	Path string `json:"path,omitempty"`
}

// loadWeeklyQuotaConfig reads the file named by BIFROST_WEEKLY_QUOTA_CONFIG. It returns nil, nil
// when the env is unset or the file says "enabled": false (feature off).
func loadWeeklyQuotaConfig(getenv func(string) string, readFile func(string) ([]byte, error)) (*weeklyQuotaConfig, error) {
	path := getenv(weeklyQuotaConfigEnv)
	if path == "" {
		return nil, nil
	}
	data, err := readFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var cfg weeklyQuotaConfig
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse %s: trailing data after the JSON document", path)
	}
	if !cfg.Enabled {
		return nil, nil
	}
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid %s: %w", path, err)
	}
	return &cfg, nil
}

func (c *weeklyQuotaConfig) validate() error {
	if c.RefreshSeconds < 1 {
		return errors.New("refresh_seconds must be >= 1")
	}
	if c.HTTPTimeoutSeconds < 1 || c.HTTPTimeoutSeconds > c.RefreshSeconds {
		return errors.New("http_timeout_seconds must be between 1 and refresh_seconds")
	}
	if c.MaxSnapshotAgeSeconds < c.RefreshSeconds {
		return errors.New("max_snapshot_age_seconds must be >= refresh_seconds")
	}
	if c.MinHeadroom < 0 || c.MinHeadroom > 0.5 {
		return errors.New("min_headroom must be between 0 and 0.5")
	}
	if c.TieSeconds < 0 {
		return errors.New("tie_seconds must be >= 0")
	}
	if len(c.Providers) == 0 {
		return errors.New("providers must not be empty")
	}
	for name, src := range c.Providers {
		if name == "" {
			return errors.New("provider name must not be empty")
		}
		switch src.Type {
		case weeklyQuotaSourceTeamClaude:
			u, err := url.Parse(src.URL)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
				return fmt.Errorf("provider %s: %s needs an http:// or https:// url", name, src.Type)
			}
		case weeklyQuotaSourceCodex:
			if !filepath.IsAbs(src.Path) {
				return fmt.Errorf("provider %s: %s needs an absolute path", name, src.Type)
			}
		default:
			return fmt.Errorf("provider %s: unknown source type %q", name, src.Type)
		}
	}
	return nil
}

// parseTeamClaudeCapacity reads the "weekly" pool view of GET /teamclaude/capacity. Bifrost trusts
// TeamClaude's eligible / soonestResetMs and never recomputes Claude utilization.
func parseTeamClaudeCapacity(body []byte, now time.Time) (providerWeeklyQuota, error) {
	var doc struct {
		Weekly *struct {
			State          *string `json:"state"`
			Eligible       *int64  `json:"eligible"`
			SoonestResetMs *int64  `json:"soonestResetMs"`
		} `json:"weekly"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return providerWeeklyQuota{}, fmt.Errorf("decode capacity: %w", err)
	}
	w := doc.Weekly
	if w == nil {
		return providerWeeklyQuota{}, errors.New("capacity has no weekly view")
	}
	if w.State == nil || *w.State != "ok" {
		return providerWeeklyQuota{}, errors.New("capacity weekly state is not ok")
	}
	if w.Eligible == nil || *w.Eligible < 0 {
		return providerWeeklyQuota{}, errors.New("capacity weekly eligible is missing")
	}
	if *w.Eligible == 0 {
		return providerWeeklyQuota{State: weeklyQuotaExhausted}, nil
	}
	if w.SoonestResetMs == nil {
		return providerWeeklyQuota{}, errors.New("capacity weekly soonestResetMs is missing")
	}
	reset := time.UnixMilli(*w.SoonestResetMs)
	if !reset.After(now) {
		return providerWeeklyQuota{}, errors.New("capacity weekly soonestResetMs is not in the future")
	}
	return providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: reset}, nil
}

// parseCodexUsage reads a ChatGPT usage file written by litellm/chatgpt_usage.py. updated_at is
// ignored on purpose: an idle account keeps an old but still valid file.
func parseCodexUsage(body []byte, minHeadroom float64, now time.Time) (providerWeeklyQuota, error) {
	type window struct {
		UsedPercent *float64 `json:"used_percent"`
		ResetAt     *float64 `json:"reset_at"`
	}
	var doc struct {
		Windows map[string]*window `json:"windows"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return providerWeeklyQuota{}, fmt.Errorf("decode usage file: %w", err)
	}
	epoch := func(sec float64) time.Time { return time.UnixMilli(int64(sec * 1000)) }

	// Checked first: a window at 100 that has not reset yet (a 429 writes 100 for its window)
	// exhausts the provider, even when it is the only window in the file.
	for _, w := range doc.Windows {
		if w != nil && w.UsedPercent != nil && *w.UsedPercent >= 100 && w.ResetAt != nil && epoch(*w.ResetAt).After(now) {
			return providerWeeklyQuota{State: weeklyQuotaExhausted}, nil
		}
	}
	w := doc.Windows["7d"]
	if w == nil {
		return providerWeeklyQuota{}, errors.New("usage file has no 7d window")
	}
	if w.UsedPercent == nil || w.ResetAt == nil {
		return providerWeeklyQuota{}, errors.New("usage file 7d window has a null field")
	}
	reset := epoch(*w.ResetAt)
	if !reset.After(now) {
		return providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: now.Add(weeklyWindow)}, nil
	}
	if *w.UsedPercent/100 > 1-minHeadroom {
		return providerWeeklyQuota{State: weeklyQuotaExhausted}, nil
	}
	return providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: reset}, nil
}

// weeklyQuotaSnapshot is the immutable view the request path reads. Callers never mutate it.
type weeklyQuotaSnapshot struct {
	quotas map[schemas.ModelProvider]providerWeeklyQuota
	tie    time.Duration
}

// sourceResult is the last good value of one source plus its failure flag.
type sourceResult struct {
	quota     providerWeeklyQuota
	fetchedAt time.Time
	ok        bool // a good value exists
	failing   bool // the latest fetch or parse failed
}

// weeklyQuotaTracker polls the configured quota sources in the background and publishes an
// atomic snapshot. Only run (one goroutine) calls pollOnce; quotas is safe from any goroutine.
type weeklyQuotaTracker struct {
	cfg      *weeklyQuotaConfig
	client   *http.Client
	readFile func(string) ([]byte, error)
	now      func() time.Time
	snap     atomic.Pointer[weeklyQuotaSnapshot]
	last     map[schemas.ModelProvider]sourceResult
	logger   schemas.Logger

	providers []schemas.ModelProvider // sorted, for stable polling and log order
}

// newWeeklyQuotaTracker builds a tracker for a validated config and publishes an all-unknown
// snapshot, so quotas never returns nil. It starts nothing; the caller runs run(ctx).
func newWeeklyQuotaTracker(cfg *weeklyQuotaConfig, logger schemas.Logger) *weeklyQuotaTracker {
	t := &weeklyQuotaTracker{
		cfg:      cfg,
		client:   &http.Client{Timeout: time.Duration(cfg.HTTPTimeoutSeconds) * time.Second},
		readFile: readFileLimited,
		now:      time.Now,
		last:     make(map[schemas.ModelProvider]sourceResult, len(cfg.Providers)),
		logger:   logger,
	}
	for name := range cfg.Providers {
		t.providers = append(t.providers, schemas.ModelProvider(name))
	}
	sort.Slice(t.providers, func(i, j int) bool { return t.providers[i] < t.providers[j] })
	initial := make(map[schemas.ModelProvider]providerWeeklyQuota, len(t.providers))
	for _, p := range t.providers {
		initial[p] = providerWeeklyQuota{State: weeklyQuotaUnknown}
	}
	t.snap.Store(&weeklyQuotaSnapshot{quotas: initial, tie: time.Duration(cfg.TieSeconds) * time.Second})
	return t
}

// quotas returns the current snapshot. It does no I/O.
func (t *weeklyQuotaTracker) quotas() *weeklyQuotaSnapshot {
	return t.snap.Load()
}

// run polls immediately, then every refresh_seconds, until ctx is done.
func (t *weeklyQuotaTracker) run(ctx context.Context) {
	t.pollOnce(ctx)
	ticker := time.NewTicker(time.Duration(t.cfg.RefreshSeconds) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.pollOnce(ctx)
		}
	}
}

// pollOnce fetches and parses every source, then publishes a new snapshot.
func (t *weeklyQuotaTracker) pollOnce(ctx context.Context) {
	prev := t.snap.Load()
	maxAge := time.Duration(t.cfg.MaxSnapshotAgeSeconds) * time.Second
	next := make(map[schemas.ModelProvider]providerWeeklyQuota, len(t.providers))
	for _, p := range t.providers {
		src := t.cfg.Providers[string(p)]
		quota, err := t.fetch(ctx, src)
		now := t.now()
		r := t.last[p]
		if err == nil {
			if r.failing {
				t.logger.Info("[Routing] weekly quota source for provider %s recovered", p)
			}
			r = sourceResult{quota: quota, fetchedAt: now, ok: true}
		} else {
			if !r.failing {
				t.logger.Warn("[Routing] weekly quota source for provider %s failed: %v", p, err)
			}
			r.failing = true
		}
		t.last[p] = r

		q := providerWeeklyQuota{State: weeklyQuotaUnknown}
		if r.ok && now.Sub(r.fetchedAt) <= maxAge {
			q = r.quota
		}
		next[p] = q
		if old := prev.quotas[p].State; old != q.State {
			t.logger.Info("[Routing] weekly quota state of provider %s: %s -> %s", p, old, q.State)
		}
	}
	t.snap.Store(&weeklyQuotaSnapshot{quotas: next, tie: prev.tie})
}

func (t *weeklyQuotaTracker) fetch(ctx context.Context, src weeklyQuotaSource) (providerWeeklyQuota, error) {
	switch src.Type {
	case weeklyQuotaSourceTeamClaude:
		body, err := t.get(ctx, src.URL)
		if err != nil {
			return providerWeeklyQuota{}, err
		}
		return parseTeamClaudeCapacity(body, t.now())
	case weeklyQuotaSourceCodex:
		body, err := t.readFile(src.Path)
		if err != nil {
			return providerWeeklyQuota{}, err
		}
		return parseCodexUsage(body, t.cfg.MinHeadroom, t.now())
	default:
		return providerWeeklyQuota{}, fmt.Errorf("unknown source type %q", src.Type)
	}
}

func (t *weeklyQuotaTracker) get(ctx context.Context, rawURL string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(t.cfg.HTTPTimeoutSeconds)*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, weeklyQuotaMaxBody))
		return nil, fmt.Errorf("GET %s: status %d", rawURL, resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, weeklyQuotaMaxBody))
}

// readFileLimited reads at most 1 MiB of a usage file.
func readFileLimited(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, weeklyQuotaMaxBody))
}

func (s weeklyQuotaState) String() string {
	switch s {
	case weeklyQuotaHeadroom:
		return "headroom"
	case weeklyQuotaExhausted:
		return "exhausted"
	default:
		return "unknown"
	}
}
