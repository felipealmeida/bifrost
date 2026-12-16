package openai

import (
	"context"
	"strings"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

func TestSetKVSessionHeaders(t *testing.T) {
	// OpenCode V2 child (subagent) request: the real id in x-opencode-session-id,
	// the root id in x-session-id / x-session-affinity / x-parent-session-id.
	child := map[string]string{
		"x-opencode-session-id": "ses_child",
		"x-session-id":          "ses_parent",
		"x-session-affinity":    "ses_parent",
		"x-parent-session-id":   "ses_parent",
	}
	oversized := strings.Repeat("a", schemas.MaxSessionIDLength+1)

	tests := []struct {
		name         string
		provider     schemas.ModelProvider
		clientHdrs   map[string]string
		noHeadersCtx bool
		preset       map[string]string
		wantSession  string
		wantParent   string
	}{
		{
			name:        "child request sends the real session id, not the parent",
			provider:    "qwen-kv-router",
			clientHdrs:  child,
			wantSession: "ses_child",
			wantParent:  "ses_parent",
		},
		{
			name:     "root request with all ids equal",
			provider: "qwen-kv-router",
			clientHdrs: map[string]string{
				"x-opencode-session-id": "ses_root",
				"x-session-id":          "ses_root",
				"x-session-affinity":    "ses_root",
			},
			wantSession: "ses_root",
		},
		{
			name:        "value is trimmed",
			provider:    "qwen-kv-router",
			clientHdrs:  map[string]string{"x-opencode-session-id": "  ses_child  "},
			wantSession: "ses_child",
		},
		{
			name:     "oversized x-opencode-session-id sets nothing, never the parent id",
			provider: "qwen-kv-router",
			clientHdrs: map[string]string{
				"x-opencode-session-id": oversized,
				"x-session-id":          "ses_parent",
				"x-session-affinity":    "ses_parent",
			},
		},
		{
			name:     "blank x-opencode-session-id sets nothing",
			provider: "qwen-kv-router",
			clientHdrs: map[string]string{
				"x-opencode-session-id": "   ",
				"x-session-id":          "ses_parent",
			},
		},
		{
			name:       "x-session-id alone is not used",
			provider:   "qwen-kv-router",
			clientHdrs: map[string]string{"x-session-id": "ses_parent"},
		},
		{
			name:       "x-session-affinity alone is not used",
			provider:   "qwen-kv-router",
			clientHdrs: map[string]string{"x-session-affinity": "ses_parent"},
		},
		{
			name:       "parent header still mapped without a session id",
			provider:   "qwen-kv-router",
			clientHdrs: map[string]string{"x-parent-session-id": "ses_parent"},
			wantParent: "ses_parent",
		},
		{
			name:       "openai provider does not leak",
			provider:   "openai",
			clientHdrs: child,
		},
		{
			name:       "teamclaude provider does not leak",
			provider:   "teamclaude-canary",
			clientHdrs: child,
		},
		{
			name:         "no request headers in ctx",
			provider:     "qwen-kv-router",
			noHeadersCtx: true,
		},
		{
			name:     "empty values are not set",
			provider: "qwen-kv-router",
			clientHdrs: map[string]string{
				"x-opencode-session-id": "",
				"x-parent-session-id":   "",
			},
		},
		{
			name:        "pre-existing value is overwritten",
			provider:    "qwen-kv-router",
			clientHdrs:  child,
			preset:      map[string]string{"x-kv-session-id": "stale", "x-kv-parent-session-id": "stale"},
			wantSession: "ses_child",
			wantParent:  "ses_parent",
		},
		{
			name:        "pre-existing value kept when the source is invalid",
			provider:    "qwen-kv-router",
			clientHdrs:  map[string]string{"x-opencode-session-id": oversized, "x-session-id": "ses_parent"},
			preset:      map[string]string{"x-kv-session-id": "keep"},
			wantSession: "keep",
		},
		{
			name:         "no headers in ctx keeps the pre-set value",
			provider:     "qwen-kv-router",
			noHeadersCtx: true,
			preset:       map[string]string{"x-kv-session-id": "keep"},
			wantSession:  "keep",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if !tc.noHeadersCtx {
				ctx = context.WithValue(ctx, schemas.BifrostContextKeyRequestHeaders, tc.clientHdrs)
			}
			req := fasthttp.AcquireRequest()
			defer fasthttp.ReleaseRequest(req)
			for k, v := range tc.preset {
				req.Header.Set(k, v)
			}
			snapshot := make(map[string]string, len(tc.clientHdrs))
			for k, v := range tc.clientHdrs {
				snapshot[k] = v
			}

			setKVSessionHeaders(ctx, req, tc.provider)

			if got := string(req.Header.Peek("x-kv-session-id")); got != tc.wantSession {
				t.Errorf("x-kv-session-id = %q; want %q", got, tc.wantSession)
			}
			if got := string(req.Header.Peek("x-kv-parent-session-id")); got != tc.wantParent {
				t.Errorf("x-kv-parent-session-id = %q; want %q", got, tc.wantParent)
			}
			// The client header map belongs to the request context; the helper reads it.
			for k, v := range snapshot {
				if tc.clientHdrs[k] != v {
					t.Errorf("client header %q mutated: %q -> %q", k, v, tc.clientHdrs[k])
				}
			}
			if len(snapshot) != len(tc.clientHdrs) {
				t.Errorf("client header map mutated: %d -> %d keys", len(snapshot), len(tc.clientHdrs))
			}
		})
	}
}

// The lowercased request-headers map in a real BifrostContext, as the HTTP
// transport builds it (lib/ctx.go), carries the child id through.
func TestSetKVSessionHeadersWithBifrostContext(t *testing.T) {
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, map[string]string{
		"x-opencode-session-id": "ses_child",
		"x-session-id":          "ses_parent",
		"x-session-affinity":    "ses_parent",
	})
	req := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(req)

	setKVSessionHeaders(ctx, req, kvRouterProviderName)

	if got := string(req.Header.Peek("x-kv-session-id")); got != "ses_child" {
		t.Errorf("x-kv-session-id = %q; want %q", got, "ses_child")
	}
}
