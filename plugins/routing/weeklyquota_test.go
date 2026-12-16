package routing

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/plugins/routing/rules"
)

// weeklyTestLogger records the formatted Info/Warn/Error lines so tests can check their content.
type weeklyTestLogger struct {
	*rules.MockLogger
	mu    sync.Mutex
	infos []string
	warns []string
	errs  []string
}

func newWeeklyTestLogger() *weeklyTestLogger {
	return &weeklyTestLogger{MockLogger: rules.NewMockLogger()}
}

func (l *weeklyTestLogger) Info(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos = append(l.infos, fmt.Sprintf(format, args...))
}

func (l *weeklyTestLogger) Warn(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}

func (l *weeklyTestLogger) Error(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, fmt.Sprintf(format, args...))
}

func (l *weeklyTestLogger) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := append([]string{}, l.infos...)
	out = append(out, l.warns...)
	return append(out, l.errs...)
}

func (l *weeklyTestLogger) warnCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.warns)
}

const validWeeklyQuotaJSON = `{
  "enabled": true,
  "refresh_seconds": 30,
  "http_timeout_seconds": 3,
  "max_snapshot_age_seconds": 300,
  "min_headroom": 0.05,
  "tie_seconds": 3600,
  "providers": {
    "teamclaude-canary": {"type": "teamclaude_capacity", "url": "http://127.0.0.1:3456/teamclaude/capacity"},
    "chatgpt-xdpnet": {"type": "codex_usage_file", "path": "/var/lib/chatgpt-usage/xdpnet.json"}
  }
}`

func weeklyLoad(t *testing.T, env string, body string, readErr error) (*weeklyQuotaConfig, error) {
	t.Helper()
	getenv := func(k string) string {
		if k == weeklyQuotaConfigEnv {
			return env
		}
		return ""
	}
	readFile := func(p string) ([]byte, error) {
		if p != env {
			t.Fatalf("readFile called with %q, want %q", p, env)
		}
		if readErr != nil {
			return nil, readErr
		}
		return []byte(body), nil
	}
	return loadWeeklyQuotaConfig(getenv, readFile)
}

func TestWeeklyQuotaConfigUnset(t *testing.T) {
	cfg, err := weeklyLoad(t, "", "", nil)
	if cfg != nil || err != nil {
		t.Fatalf("unset env: got %v, %v; want nil, nil", cfg, err)
	}
}

func TestWeeklyQuotaConfigDisabled(t *testing.T) {
	cfg, err := weeklyLoad(t, "/cfg.json", `{"enabled": false}`, nil)
	if cfg != nil || err != nil {
		t.Fatalf("disabled: got %v, %v; want nil, nil", cfg, err)
	}
}

func TestWeeklyQuotaConfigValid(t *testing.T) {
	cfg, err := weeklyLoad(t, "/cfg.json", validWeeklyQuotaJSON, nil)
	if err != nil {
		t.Fatalf("valid config: %v", err)
	}
	if cfg == nil || !cfg.Enabled || cfg.RefreshSeconds != 30 || cfg.HTTPTimeoutSeconds != 3 ||
		cfg.MaxSnapshotAgeSeconds != 300 || cfg.MinHeadroom != 0.05 || cfg.TieSeconds != 3600 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	if got := cfg.Providers["teamclaude-canary"]; got.Type != "teamclaude_capacity" || got.URL != "http://127.0.0.1:3456/teamclaude/capacity" {
		t.Fatalf("teamclaude source: %+v", got)
	}
	if got := cfg.Providers["chatgpt-xdpnet"]; got.Type != "codex_usage_file" || got.Path != "/var/lib/chatgpt-usage/xdpnet.json" {
		t.Fatalf("codex source: %+v", got)
	}
}

func TestWeeklyQuotaConfigReadError(t *testing.T) {
	if _, err := weeklyLoad(t, "/cfg.json", "", errors.New("no such file")); err == nil {
		t.Fatal("read error: want error")
	}
}

func TestWeeklyQuotaConfigInvalid(t *testing.T) {
	cases := map[string]string{
		"bad json":                     `{"enabled": true,`,
		"unknown field":                `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}, "bogus": 1}`,
		"unknown source field":         `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "/a", "bogus": 1}}}`,
		"refresh 0":                    `{"enabled": true, "refresh_seconds": 0, "http_timeout_seconds": 0, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"timeout 0":                    `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 0, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"timeout above refresh":        `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 31, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"max age below refresh":        `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 29, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"min headroom negative":        `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "min_headroom": -0.01, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"min headroom above 0.5":       `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "min_headroom": 0.51, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"tie negative":                 `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "tie_seconds": -1, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}}`,
		"no providers":                 `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {}}`,
		"teamclaude without url":       `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "teamclaude_capacity"}}}`,
		"teamclaude non-http url":      `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "teamclaude_capacity", "url": "ftp://h/x"}}}`,
		"codex relative path":          `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "rel/a.json"}}}`,
		"codex without path":           `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file"}}}`,
		"unknown source type":          `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "other", "path": "/a"}}}`,
		"empty provider name":          `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"": {"type": "codex_usage_file", "path": "/a"}}}`,
		"trailing data after document": `{"enabled": true, "refresh_seconds": 30, "http_timeout_seconds": 3, "max_snapshot_age_seconds": 300, "providers": {"a": {"type": "codex_usage_file", "path": "/a"}}} {}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			cfg, err := weeklyLoad(t, "/cfg.json", body, nil)
			if err == nil {
				t.Fatalf("want error, got config %+v", cfg)
			}
		})
	}
	// Boundaries that are valid.
	ok := `{"enabled": true, "refresh_seconds": 1, "http_timeout_seconds": 1, "max_snapshot_age_seconds": 1, "min_headroom": 0.5, "tie_seconds": 0, "providers": {"a": {"type": "teamclaude_capacity", "url": "https://h/x"}}}`
	if _, err := weeklyLoad(t, "/cfg.json", ok, nil); err != nil {
		t.Fatalf("boundary config rejected: %v", err)
	}
}

var weeklyNow = time.Unix(1_800_000_000, 0)

func TestParseTeamClaudeCapacity(t *testing.T) {
	future := weeklyNow.Add(10 * time.Hour).UnixMilli()
	past := weeklyNow.Add(-time.Minute).UnixMilli()
	cases := []struct {
		name    string
		body    string
		want    providerWeeklyQuota
		wantErr bool
	}{
		{"headroom", fmt.Sprintf(`{"verdict":"green","weekly":{"state":"ok","minHeadroom":0.05,"eligible":2,"eligibleAll":3,"soonestResetMs":%d,"soonestAccount":"a@b","utilization":0.4}}`, future),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: time.UnixMilli(future)}, false},
		{"exhausted", `{"weekly":{"state":"ok","eligible":0,"eligibleAll":0,"soonestResetMs":null,"soonestAccount":null}}`,
			providerWeeklyQuota{State: weeklyQuotaExhausted}, false},
		{"state unknown", fmt.Sprintf(`{"weekly":{"state":"unknown","eligible":2,"soonestResetMs":%d}}`, future), providerWeeklyQuota{}, true},
		{"state missing", fmt.Sprintf(`{"weekly":{"eligible":2,"soonestResetMs":%d}}`, future), providerWeeklyQuota{}, true},
		{"weekly missing", `{"verdict":"green"}`, providerWeeklyQuota{}, true},
		{"weekly null", `{"weekly":null}`, providerWeeklyQuota{}, true},
		{"eligible missing", fmt.Sprintf(`{"weekly":{"state":"ok","soonestResetMs":%d}}`, future), providerWeeklyQuota{}, true},
		{"eligible null", fmt.Sprintf(`{"weekly":{"state":"ok","eligible":null,"soonestResetMs":%d}}`, future), providerWeeklyQuota{}, true},
		{"soonest missing", `{"weekly":{"state":"ok","eligible":1}}`, providerWeeklyQuota{}, true},
		{"soonest null", `{"weekly":{"state":"ok","eligible":1,"soonestResetMs":null}}`, providerWeeklyQuota{}, true},
		{"soonest in the past", fmt.Sprintf(`{"weekly":{"state":"ok","eligible":1,"soonestResetMs":%d}}`, past), providerWeeklyQuota{}, true},
		{"soonest equals now", fmt.Sprintf(`{"weekly":{"state":"ok","eligible":1,"soonestResetMs":%d}}`, weeklyNow.UnixMilli()), providerWeeklyQuota{}, true},
		{"not json", `<html>`, providerWeeklyQuota{}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseTeamClaudeCapacity([]byte(tc.body), weeklyNow)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want error, got %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.State != tc.want.State || !got.ResetAt.Equal(tc.want.ResetAt) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestParseCodexUsage(t *testing.T) {
	future := weeklyNow.Add(100 * time.Hour).Unix()
	soon := weeklyNow.Add(2 * time.Hour).Unix()
	past := weeklyNow.Add(-time.Hour).Unix()
	cases := []struct {
		name    string
		body    string
		want    providerWeeklyQuota
		wantErr bool
	}{
		{"headroom", fmt.Sprintf(`{"account":"xdpnet","updated_at":1,"windows":{"7d":{"used_percent":7,"window_minutes":10080,"reset_at":%d}}}`, future),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: time.Unix(future, 0)}, false},
		{"headroom at the min-headroom line", fmt.Sprintf(`{"windows":{"7d":{"used_percent":95,"reset_at":%d}}}`, future),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: time.Unix(future, 0)}, false},
		{"7d above the min-headroom line", fmt.Sprintf(`{"windows":{"7d":{"used_percent":95.5,"reset_at":%d}}}`, future),
			providerWeeklyQuota{State: weeklyQuotaExhausted}, false},
		{"7d at 100", fmt.Sprintf(`{"windows":{"7d":{"used_percent":100,"reset_at":%d}}}`, future),
			providerWeeklyQuota{State: weeklyQuotaExhausted}, false},
		{"5h only at 100", fmt.Sprintf(`{"windows":{"5h":{"used_percent":100,"window_minutes":300,"reset_at":%d}}}`, soon),
			providerWeeklyQuota{State: weeklyQuotaExhausted}, false},
		{"5h at 100 beside a fresh 7d", fmt.Sprintf(`{"windows":{"5h":{"used_percent":100,"reset_at":%d},"7d":{"used_percent":3,"reset_at":%d}}}`, soon, future),
			providerWeeklyQuota{State: weeklyQuotaExhausted}, false},
		{"5h at 100 with a passed reset is ignored", fmt.Sprintf(`{"windows":{"5h":{"used_percent":100,"reset_at":%d},"7d":{"used_percent":3,"reset_at":%d}}}`, past, future),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: time.Unix(future, 0)}, false},
		{"5h at 100 with a null reset is ignored", fmt.Sprintf(`{"windows":{"5h":{"used_percent":100,"reset_at":null},"7d":{"used_percent":3,"reset_at":%d}}}`, future),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: time.Unix(future, 0)}, false},
		{"passed 7d reset is a fresh window", fmt.Sprintf(`{"windows":{"7d":{"used_percent":99,"reset_at":%d}}}`, past),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: weeklyNow.Add(7 * 24 * time.Hour)}, false},
		{"7d at 100 with a passed reset is a fresh window", fmt.Sprintf(`{"windows":{"7d":{"used_percent":100,"reset_at":%d}}}`, past),
			providerWeeklyQuota{State: weeklyQuotaHeadroom, ResetAt: weeklyNow.Add(7 * 24 * time.Hour)}, false},
		{"5h below 100 and no 7d", fmt.Sprintf(`{"windows":{"5h":{"used_percent":40,"reset_at":%d}}}`, soon), providerWeeklyQuota{}, true},
		{"no windows", `{"account":"x","updated_at":1}`, providerWeeklyQuota{}, true},
		{"7d null", `{"windows":{"7d":null}}`, providerWeeklyQuota{}, true},
		{"7d used null", fmt.Sprintf(`{"windows":{"7d":{"used_percent":null,"reset_at":%d}}}`, future), providerWeeklyQuota{}, true},
		{"7d used missing", fmt.Sprintf(`{"windows":{"7d":{"reset_at":%d}}}`, future), providerWeeklyQuota{}, true},
		{"7d reset null", `{"windows":{"7d":{"used_percent":3,"reset_at":null}}}`, providerWeeklyQuota{}, true},
		{"not json", `garbage`, providerWeeklyQuota{}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseCodexUsage([]byte(tc.body), 0.05, weeklyNow)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want error, got %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.State != tc.want.State || !got.ResetAt.Equal(tc.want.ResetAt) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

// weeklyClock is an injectable, race-safe clock.
type weeklyClock struct{ ns atomic.Int64 }

func newWeeklyClock(t time.Time) *weeklyClock {
	c := &weeklyClock{}
	c.ns.Store(t.UnixNano())
	return c
}
func (c *weeklyClock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *weeklyClock) set(t time.Time)         { c.ns.Store(t.UnixNano()) }
func (c *weeklyClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

func weeklyTestConfig(providers map[string]weeklyQuotaSource) *weeklyQuotaConfig {
	return &weeklyQuotaConfig{
		Enabled:               true,
		RefreshSeconds:        30,
		HTTPTimeoutSeconds:    2,
		MaxSnapshotAgeSeconds: 300,
		MinHeadroom:           0.05,
		TieSeconds:            3600,
		Providers:             providers,
	}
}

func TestWeeklyQuotaTrackerBeforeFirstPollIsAllUnknown(t *testing.T) {
	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{
		"teamclaude-canary": {Type: "teamclaude_capacity", URL: "http://127.0.0.1:1/teamclaude/capacity"},
		"chatgpt-xdpnet":    {Type: "codex_usage_file", Path: "/nonexistent/xdpnet.json"},
	})
	tr := newWeeklyQuotaTracker(cfg, newWeeklyTestLogger())
	snap := tr.quotas()
	if snap == nil {
		t.Fatal("quotas() returned nil before the first poll")
	}
	if len(snap.quotas) != 2 {
		t.Fatalf("want 2 providers, got %d", len(snap.quotas))
	}
	for p, q := range snap.quotas {
		if q.State != weeklyQuotaUnknown {
			t.Fatalf("provider %s: want unknown, got %v", p, q.State)
		}
	}
	if snap.tie != time.Hour {
		t.Fatalf("tie: got %v", snap.tie)
	}

	chain := []weeklyRoute{
		{Provider: "teamclaude-canary", Model: "claude"},
		{Provider: "chatgpt-xdpnet", Model: "gpt"},
	}
	out, changed, _, reason := orderByWeeklyReset(chain, snap.quotas, snap.tie)
	if changed || &out[0] != &chain[0] {
		t.Fatalf("pre-poll snapshot changed the order: %+v", out)
	}
	if !strings.HasPrefix(reason, "unknown ") {
		t.Fatalf("staticReason: got %q", reason)
	}
}

func TestWeeklyQuotaTrackerHTTPKeepsLastGoodUntilMaxAge(t *testing.T) {
	reset := weeklyNow.Add(20 * time.Hour).UnixMilli()
	var fail atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method %s", r.Method)
		}
		if fail.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		fmt.Fprintf(w, `{"weekly":{"state":"ok","eligible":2,"soonestResetMs":%d,"soonestAccount":"secret-account@example.com"}}`, reset)
	}))
	defer srv.Close()

	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{
		"teamclaude-canary": {Type: "teamclaude_capacity", URL: srv.URL + "/teamclaude/capacity"},
	})
	logger := newWeeklyTestLogger()
	tr := newWeeklyQuotaTracker(cfg, logger)
	clock := newWeeklyClock(weeklyNow)
	tr.now = clock.now

	tr.pollOnce(context.Background())
	q := tr.quotas().quotas["teamclaude-canary"]
	if q.State != weeklyQuotaHeadroom || !q.ResetAt.Equal(time.UnixMilli(reset)) {
		t.Fatalf("after success: got %+v", q)
	}

	fail.Store(true)
	clock.advance(time.Duration(cfg.MaxSnapshotAgeSeconds) * time.Second)
	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["teamclaude-canary"]; q.State != weeklyQuotaHeadroom {
		t.Fatalf("at max age after a 500: want headroom kept, got %+v", q)
	}
	if logger.warnCount() != 1 {
		t.Fatalf("want one Warn on ok->error, got %d", logger.warnCount())
	}

	clock.advance(time.Second)
	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["teamclaude-canary"]; q.State != weeklyQuotaUnknown {
		t.Fatalf("past max age after a 500: want unknown, got %+v", q)
	}
	if logger.warnCount() != 1 {
		t.Fatalf("Warn repeated while still failing: %d", logger.warnCount())
	}

	fail.Store(false)
	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["teamclaude-canary"]; q.State != weeklyQuotaHeadroom {
		t.Fatalf("after recovery: got %+v", q)
	}

	for _, line := range logger.all() {
		if strings.Contains(line, "secret-account") {
			t.Fatalf("log line leaks an account name: %q", line)
		}
	}
	var transitions int
	for _, line := range logger.infos {
		if strings.Contains(line, "teamclaude-canary") && strings.Contains(line, "->") {
			transitions++
		}
	}
	// unknown -> headroom, headroom -> unknown, unknown -> headroom
	if transitions != 3 {
		t.Fatalf("want 3 state transition Info lines, got %d: %q", transitions, logger.infos)
	}
}

func TestWeeklyQuotaTrackerSnapshotIsNewEachPoll(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "xdpnet.json")
	writeUsage := func(used float64) {
		body := fmt.Sprintf(`{"windows":{"7d":{"used_percent":%v,"reset_at":%d}}}`, used, weeklyNow.Add(50*time.Hour).Unix())
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeUsage(10)
	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{"chatgpt-xdpnet": {Type: "codex_usage_file", Path: path}})
	tr := newWeeklyQuotaTracker(cfg, newWeeklyTestLogger())
	tr.now = newWeeklyClock(weeklyNow).now
	tr.pollOnce(context.Background())
	first := tr.quotas()
	writeUsage(100)
	tr.pollOnce(context.Background())
	second := tr.quotas()
	if first == second {
		t.Fatal("pollOnce reused the snapshot")
	}
	if first.quotas["chatgpt-xdpnet"].State != weeklyQuotaHeadroom {
		t.Fatalf("stored snapshot was mutated: %+v", first.quotas["chatgpt-xdpnet"])
	}
	if second.quotas["chatgpt-xdpnet"].State != weeklyQuotaExhausted {
		t.Fatalf("second poll: %+v", second.quotas["chatgpt-xdpnet"])
	}
}

func TestWeeklyQuotaTrackerFileRemovedBecomesUnknownAfterMaxAge(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "pessoal.json")
	reset := weeklyNow.Add(134 * time.Hour).Unix()
	body := fmt.Sprintf(`{"account":"secret-pessoal","updated_at":1,"windows":{"7d":{"used_percent":0,"window_minutes":10080,"reset_at":%d}}}`, reset)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{"chatgpt-pessoal": {Type: "codex_usage_file", Path: path}})
	logger := newWeeklyTestLogger()
	tr := newWeeklyQuotaTracker(cfg, logger)
	clock := newWeeklyClock(weeklyNow)
	tr.now = clock.now

	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["chatgpt-pessoal"]; q.State != weeklyQuotaHeadroom || !q.ResetAt.Equal(time.Unix(reset, 0)) {
		t.Fatalf("after read: %+v", q)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	clock.advance(time.Minute)
	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["chatgpt-pessoal"]; q.State != weeklyQuotaHeadroom {
		t.Fatalf("file removed, within max age: %+v", q)
	}
	clock.set(weeklyNow.Add(time.Duration(cfg.MaxSnapshotAgeSeconds)*time.Second + time.Second))
	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["chatgpt-pessoal"]; q.State != weeklyQuotaUnknown {
		t.Fatalf("file removed, past max age: %+v", q)
	}
	for _, line := range logger.all() {
		if strings.Contains(line, "secret-pessoal") {
			t.Fatalf("log line leaks an account name: %q", line)
		}
	}
}

func TestWeeklyQuotaTrackerNeverFetchedIsUnknown(t *testing.T) {
	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{
		"chatgpt-xdpnet": {Type: "codex_usage_file", Path: "/nonexistent/xdpnet.json"},
	})
	logger := newWeeklyTestLogger()
	tr := newWeeklyQuotaTracker(cfg, logger)
	tr.now = newWeeklyClock(weeklyNow).now
	tr.pollOnce(context.Background())
	tr.pollOnce(context.Background())
	if q := tr.quotas().quotas["chatgpt-xdpnet"]; q.State != weeklyQuotaUnknown {
		t.Fatalf("never fetched: %+v", q)
	}
	if logger.warnCount() != 1 {
		t.Fatalf("want exactly one Warn for a source that keeps failing, got %d", logger.warnCount())
	}
}

func TestWeeklyQuotaTrackerHTTPTimeout(t *testing.T) {
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-block:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(block)
	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{"teamclaude-canary": {Type: "teamclaude_capacity", URL: srv.URL}})
	cfg.HTTPTimeoutSeconds = 1
	tr := newWeeklyQuotaTracker(cfg, newWeeklyTestLogger())
	start := time.Now()
	tr.pollOnce(context.Background())
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("pollOnce did not honour the HTTP timeout: %v", elapsed)
	}
	if q := tr.quotas().quotas["teamclaude-canary"]; q.State != weeklyQuotaUnknown {
		t.Fatalf("timed-out source: %+v", q)
	}
}

func TestWeeklyQuotaTrackerRunStopsOnCancel(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprintf(w, `{"weekly":{"state":"ok","eligible":1,"soonestResetMs":%d}}`, time.Now().Add(time.Hour).UnixMilli())
	}))
	defer srv.Close()
	cfg := weeklyTestConfig(map[string]weeklyQuotaSource{"teamclaude-canary": {Type: "teamclaude_capacity", URL: srv.URL}})
	cfg.RefreshSeconds = 1
	cfg.HTTPTimeoutSeconds = 1
	tr := newWeeklyQuotaTracker(cfg, newWeeklyTestLogger())

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		tr.run(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for tr.quotas().quotas["teamclaude-canary"].State != weeklyQuotaHeadroom {
		if time.Now().After(deadline) {
			t.Fatal("run did not poll immediately")
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("run did not stop within 2 s after cancel")
	}
	if hits.Load() < 1 {
		t.Fatal("no fetch happened")
	}
}

var _ schemas.Logger = (*weeklyTestLogger)(nil)
