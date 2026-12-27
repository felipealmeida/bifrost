package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/plugins/routing/rules"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests of the production policy candidate (testdata/effort-policy-production.json, 2026-12-27)
// on the production chains of ai-terminal-config bifrost/routing-export.json. The file under test
// is the file that is deployed: copy it verbatim, do not edit a second copy.

const productionEffortPolicyPath = "testdata/effort-policy-production.json"

func loadProductionEffortPolicy(t *testing.T) *EffortPolicy {
	t.Helper()
	policy, err := LoadEffortPolicy(productionEffortPolicyPath)
	require.NoError(t, err)
	return policy
}

// productionRoute is one rung of a production chain.
type productionRoute struct {
	provider schemas.ModelProvider
	model    string
}

const (
	prodOpus      = "claude-opus-5-5"
	prodSonnet    = "claude-sonnet-5-5"
	prodHaiku     = "claude-haiku-4-5"
	prodAstra     = "bifrost-chatgpt-gpt-6.2-astra"
	prodSol       = "bifrost-chatgpt-gpt-6.2-sol"
	prodTerraMed  = "bifrost-chatgpt-gpt-6.1-terra-medium"
	prodTerraLow  = "bifrost-chatgpt-gpt-6.1-terra-low"
	prodLunaNone  = "bifrost-chatgpt-gpt-6-luna-none"
	prodQwenLocal = "ai-server1-local"
	prodTC        = schemas.ModelProvider("teamclaude-canary")
	prodXD        = schemas.ModelProvider("chatgpt-xdpnet")
	prodPE        = schemas.ModelProvider("chatgpt-pessoal")
	prodQwen      = schemas.ModelProvider("qwen-kv-router")
)

// productionChains are the base chains (priority 97 and 161-167) of routing-export.json at
// ai-terminal-config 2026-12-27. The -cloud and -local twins are subsets of these rungs.
var productionChains = map[string][]productionRoute{
	"review":          {{prodXD, prodAstra}, {prodPE, prodAstra}, {prodTC, prodOpus}, {prodQwen, prodQwenLocal}},
	"unspecified-low": {{prodQwen, prodQwenLocal}, {prodXD, prodTerraMed}, {prodPE, prodTerraMed}, {prodTC, prodSonnet}},
	"quick":           {{prodQwen, prodQwenLocal}, {prodXD, prodTerraMed}, {prodPE, prodTerraMed}, {prodTC, prodSonnet}},
	"explore":         {{prodQwen, prodQwenLocal}, {prodXD, prodTerraLow}, {prodPE, prodTerraLow}, {prodTC, prodSonnet}},
	"title":           {{prodQwen, prodQwenLocal}, {prodXD, prodLunaNone}, {prodPE, prodLunaNone}, {prodTC, prodHaiku}},
	"deep-high":       {{prodTC, prodOpus}, {prodXD, prodSol}, {prodPE, prodSol}, {prodQwen, prodQwenLocal}},
	"work-high":       {{prodTC, prodOpus}, {prodXD, prodSol}, {prodPE, prodSol}, {prodQwen, prodQwenLocal}},
	"writing-final":   {{prodTC, prodOpus}, {prodXD, prodAstra}, {prodPE, prodAstra}, {prodQwen, prodQwenLocal}},
}

// TestEffortPolicyProductionFileParses: the candidate loads, has no gate, and writes no Qwen rung
// and no LiteLLM fixed-effort group (those are pinned downstream, see the file comment).
func TestEffortPolicyProductionFileParses(t *testing.T) {
	policy := loadProductionEffortPolicy(t)
	assert.True(t, policy.Enabled)
	assert.Empty(t, policy.gateHeader, "no gate: only V2 OpenCode serves request these models")
	assert.ElementsMatch(t, []string{"review", "unspecified-low"}, keysOf(policy.VirtualModels))
	for name, vm := range policy.VirtualModels {
		for _, rung := range vm.Rungs {
			assert.NotEqual(t, string(prodQwen), rung.Provider, "%s: Qwen effort is pinned by the launcher and the kv-router", name)
			assert.NotEqual(t, prodQwenLocal, rung.Model, "%s: Qwen effort is pinned by the launcher and the kv-router", name)
			_, fixed := map[string]bool{prodTerraMed: true, prodTerraLow: true, prodLunaNone: true}[rung.Model]
			assert.False(t, fixed, "%s: %s is a LiteLLM fixed-effort group", name, rung.Model)
		}
	}
}

func keysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// TestEffortPolicyProductionPerRung runs the PreLLMHook of every rung of every production chain
// with the client effort the deployed pins send, and checks what the attempt carries. Rungs the
// policy does not name must come back as the very same request (pass-through) with the native
// restore override cleared.
func TestEffortPolicyProductionPerRung(t *testing.T) {
	plugin := newEffortTestPlugin(t, "")
	plugin.setEffortPolicy(loadProductionEffortPolicy(t))

	// Client effort of each virtual model: the variant pinned in opencode-v2-plugins and
	// opencode-v2/opencode.json on 2026-12-27 (live /api/agent).
	pins := map[string]string{
		"review": "high", "unspecified-low": "xhigh", "quick": "xhigh", "explore": "xhigh",
		"title": "xhigh", "deep-high": "xhigh", "work-high": "medium", "writing-final": "high",
	}
	want := map[string]map[productionRoute]string{
		"review":          {{prodTC, prodOpus}: "xhigh"},
		"unspecified-low": {{prodTC, prodSonnet}: "high"},
	}
	for virtual, chain := range productionChains {
		for _, route := range chain {
			t.Run(virtual+"/"+string(route.provider)+"/"+route.model, func(t *testing.T) {
				// No gate header at all: the production file has no gate.
				ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
				ctx.SetValue(schemas.BifrostContextKeyRequestedModel, virtual)
				ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, map[string]string{"user-agent": "opencode/latest/2.6.6/cli"})
				req := chatReq(route.provider, route.model, schemas.Ptr(pins[virtual]))
				out := hook(t, plugin, ctx, req)
				override, _ := ctx.Value(schemas.BifrostContextKeyReasoningPolicyOverride).(bool)

				expected, written := want[virtual][route]
				if !written {
					assert.Same(t, req, out, "pass-through returns the caller's request")
					assert.False(t, override)
					assert.Equal(t, pins[virtual], chatEffort(out))
					return
				}
				assert.NotSame(t, req, out)
				assert.True(t, override, "the Anthropic egress must not restore a native effort over the policy")
				assert.Equal(t, expected, chatEffort(out))
				assert.Equal(t, pins[virtual], chatEffort(req), "the caller's request is never modified")
			})
		}
	}
}

// --- real core, production chains, weekly-reset order on and off ---

// prodRecorder records the body each fake provider receives. A provider in fail answers 500;
// otherwise it answers in its own wire format (Anthropic Messages or OpenAI chat).
type prodRecorder struct {
	mu     sync.Mutex
	bodies []recordedBody
}

func (r *prodRecorder) server(t *testing.T, provider string, anthropicWire, fail bool) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		r.mu.Lock()
		r.bodies = append(r.bodies, recordedBody{provider: provider, body: body})
		r.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case fail:
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"error":{"message":"fake upstream down","type":"server_error"}}`)
		case anthropicWire:
			fmt.Fprint(w, `{"id":"msg_1","type":"message","role":"assistant","model":"m","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
		default:
			fmt.Fprint(w, `{"id":"c1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (r *prodRecorder) snapshot() []recordedBody {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedBody(nil), r.bodies...)
}

// productionRuleStore holds the two production rules the policy names, with their exported
// targets, fallbacks and priorities.
func productionRuleStore(t *testing.T) rules.Store {
	t.Helper()
	store, err := rules.NewLocalStore(context.Background(), rules.NewMockLogger(), nil)
	require.NoError(t, err)
	for _, spec := range []struct {
		name     string
		priority int
	}{{"review", 97}, {"unspecified-low", 164}} {
		chain := productionChains[spec.name]
		fallbacks := make([]configstoreTables.RoutingFallback, 0, len(chain)-1)
		for _, r := range chain[1:] {
			fallbacks = append(fallbacks, configstoreTables.RoutingFallback{Fallback: schemas.Fallback{Provider: r.provider, Model: r.model}})
		}
		require.NoError(t, store.UpsertRule(context.Background(), &configstoreTables.TableRoutingRule{
			ID: "opencode-" + spec.name, Name: "opencode-" + spec.name,
			CelExpression: "model == '" + spec.name + "'",
			Targets: []configstoreTables.TableRoutingTarget{
				{Provider: bifrost.Ptr(string(chain[0].provider)), Model: bifrost.Ptr(chain[0].model), Weight: 1.0},
			},
			ParsedFallbacks: fallbacks,
			Enabled:         bifrost.Ptr(true), Scope: "global", Priority: spec.priority,
		}))
	}
	return store
}

// wireEffort is the effort a fake provider received: output_config.effort for Anthropic,
// reasoning_effort for OpenAI chat.
func wireEffort(b recordedBody) string {
	if b.provider == string(prodTC) {
		if oc, ok := b.body["output_config"].(map[string]any); ok {
			if e, ok := oc["effort"].(string); ok {
				return e
			}
		}
		return "<none>"
	}
	if e, ok := b.body["reasoning_effort"].(string); ok {
		return e
	}
	return "<none>"
}

// TestEffortPolicyProductionAcrossRealChain sends one request per affected virtual model through
// a real Bifrost core with the real routing plugin (rule evaluation, weekly-reset order, effort
// policy) and fake providers, and checks the effort on the wire of every rung that was tried.
//
// With weekly order on and TeamClaude resetting first (the live state on 2026-12-27: the 7-day
// logs show every review request served by Opus at fallback_index 0), Opus becomes the review
// primary; the policy still matches it by (provider, model), not by position.
func TestEffortPolicyProductionAcrossRealChain(t *testing.T) {
	tcFirst := map[schemas.ModelProvider]providerWeeklyQuota{
		prodTC: headroomIn(10 * time.Hour), prodXD: headroomIn(60 * time.Hour), prodPE: headroomIn(100 * time.Hour),
	}
	cases := []struct {
		name      string
		virtual   string
		client    string
		weekly    map[schemas.ModelProvider]providerWeeklyQuota
		fail      map[schemas.ModelProvider]bool
		wantOrder []string
		wantWire  []string // effort per recorded body, same order
	}{
		{
			name: "review static order, Astra down, Opus serves", virtual: "review", client: "high",
			fail:      map[schemas.ModelProvider]bool{prodXD: true, prodPE: true},
			wantOrder: []string{"chatgpt-xdpnet", "chatgpt-pessoal", "teamclaude-canary"},
			wantWire:  []string{"high", "high", "xhigh"},
		},
		{
			name: "review weekly order puts Opus first", virtual: "review", client: "high", weekly: tcFirst,
			wantOrder: []string{"teamclaude-canary"},
			wantWire:  []string{"xhigh"},
		},
		{
			name: "review weekly order, cloud down, Qwen keeps the client value", virtual: "review", client: "high", weekly: tcFirst,
			fail:      map[schemas.ModelProvider]bool{prodTC: true, prodXD: true, prodPE: true},
			wantOrder: []string{"teamclaude-canary", "chatgpt-xdpnet", "chatgpt-pessoal", "qwen-kv-router"},
			wantWire:  []string{"xhigh", "high", "high", "high"},
		},
		{
			name: "unspecified-low static order, Sonnet is the last rung", virtual: "unspecified-low", client: "xhigh",
			fail:      map[schemas.ModelProvider]bool{prodQwen: true, prodXD: true, prodPE: true},
			wantOrder: []string{"qwen-kv-router", "chatgpt-xdpnet", "chatgpt-pessoal", "teamclaude-canary"},
			wantWire:  []string{"xhigh", "xhigh", "xhigh", "high"},
		},
		{
			name: "unspecified-low Qwen serves, nothing written", virtual: "unspecified-low", client: "xhigh", weekly: tcFirst,
			wantOrder: []string{"qwen-kv-router"},
			wantWire:  []string{"xhigh"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(weeklyQuotaConfigEnv, "")
			t.Setenv(EffortPolicyEnvVar, "")
			rec := &prodRecorder{}
			account := &effortTestAccount{configs: map[schemas.ModelProvider]*schemas.ProviderConfig{}}
			account.add(prodTC, rec.server(t, string(prodTC), true, tc.fail[prodTC]), schemas.Anthropic)
			account.add(prodXD, rec.server(t, string(prodXD), false, tc.fail[prodXD]), schemas.OpenAI)
			account.add(prodPE, rec.server(t, string(prodPE), false, tc.fail[prodPE]), schemas.OpenAI)
			account.add(prodQwen, rec.server(t, string(prodQwen), false, tc.fail[prodQwen]), schemas.OpenAI)

			plugin, err := InitFromStore(context.Background(), nil, rules.NewMockLogger(), nil, productionRuleStore(t), NewMockGovernance())
			require.NoError(t, err)
			t.Cleanup(func() { _ = plugin.Cleanup() })
			if tc.weekly != nil {
				plugin.weekly = newStaticWeeklyTracker(tc.weekly, time.Hour)
			}
			plugin.setEffortPolicy(loadProductionEffortPolicy(t))

			client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
				Account:    account,
				Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
				LLMPlugins: []schemas.LLMPlugin{plugin},
			})
			require.NoError(t, err)
			t.Cleanup(client.Shutdown)

			ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(30*time.Second))
			ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, map[string]string{"user-agent": "opencode/latest/2.6.6/cli"})
			clientReasoning := &schemas.ChatReasoning{Effort: schemas.Ptr(tc.client)}
			resp, bErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
				Model:  tc.virtual,
				Input:  []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
				Params: &schemas.ChatParameters{MaxCompletionTokens: schemas.Ptr(16000), Reasoning: clientReasoning},
			})
			require.Nil(t, bErr, "request: %v", bErr)
			require.NotNil(t, resp)

			got := rec.snapshot()
			order := make([]string, len(got))
			wire := make([]string, len(got))
			for i, b := range got {
				order[i] = b.provider
				wire[i] = wireEffort(b)
				if b.provider == string(prodTC) {
					thinking, _ := b.body["thinking"].(map[string]any)
					require.NotNil(t, thinking, "Claude 5.5 attempt carries thinking: %v", b.body)
					assert.Equal(t, "adaptive", thinking["type"])
				}
			}
			assert.Equal(t, tc.wantOrder, order)
			assert.Equal(t, tc.wantWire, wire)
			assert.Equal(t, tc.client, *clientReasoning.Effort, "the caller's Reasoning object is never modified")

			var policyLogs, weekly []string
			for _, entry := range ctx.GetRoutingEngineLogs() {
				switch {
				case strings.HasPrefix(entry.Message, effortPolicyLogPrefix):
					policyLogs = append(policyLogs, entry.Message)
				case strings.Contains(entry.Message, "weekly-reset order"):
					weekly = append(weekly, entry.Message)
				}
			}
			claudeAttempts := 0
			for _, p := range order {
				if p == string(prodTC) {
					claudeAttempts++
				}
			}
			require.Len(t, policyLogs, claudeAttempts, "one effort-policy line per Claude attempt, none for pass-through rungs: %v", policyLogs)
			for _, line := range policyLogs {
				assert.Contains(t, line, "virtual="+tc.virtual+" rung=teamclaude-canary/")
				assert.Contains(t, line, fmt.Sprintf("client=%q", tc.client))
			}
			if tc.weekly != nil {
				require.Len(t, weekly, 1, "routing logs: %v", ctx.GetRoutingEngineLogs())
				assert.Contains(t, weekly[0], "teamclaude-canary > chatgpt-xdpnet > chatgpt-pessoal")
			} else {
				assert.Empty(t, weekly)
			}
		})
	}
}

// productionPassThrough is the exact set of chain rungs the candidate leaves to the client value
// on purpose (their effort is pinned downstream, or the pin is already right). The export check
// reports every uncovered rung; here a rung outside this set (a forgotten rung, a new rung in a
// chain) is a failure, and so is a listed rung that is no longer in any chain.
var productionPassThrough = []string{
	"virtual model review: chain rung chatgpt-xdpnet/bifrost-chatgpt-gpt-6.2-astra has no policy entry (pass-through)",
	"virtual model review: chain rung chatgpt-pessoal/bifrost-chatgpt-gpt-6.2-astra has no policy entry (pass-through)",
	"virtual model review: chain rung qwen-kv-router/ai-server1-local has no policy entry (pass-through)",
	"virtual model unspecified-low: chain rung qwen-kv-router/ai-server1-local has no policy entry (pass-through)",
	"virtual model unspecified-low: chain rung chatgpt-xdpnet/bifrost-chatgpt-gpt-6.1-terra-medium has no policy entry (pass-through)",
	"virtual model unspecified-low: chain rung chatgpt-pessoal/bifrost-chatgpt-gpt-6.1-terra-medium has no policy entry (pass-through)",
}

// TestEffortPolicyProductionAgainstRoutingExport runs the export check on the candidate when the
// ai-terminal-config export is given; the unit suite needs no external file:
//
//	EFFORT_POLICY_CHECK_EXPORT=<ai-terminal-config>/bifrost/routing-export.json \
//	  go test ./plugins/routing/ -run TestEffortPolicyProductionAgainstRoutingExport -v
func TestEffortPolicyProductionAgainstRoutingExport(t *testing.T) {
	exportPath := os.Getenv("EFFORT_POLICY_CHECK_EXPORT")
	if exportPath == "" {
		t.Skip("set EFFORT_POLICY_CHECK_EXPORT=<ai-terminal-config>/bifrost/routing-export.json to run")
	}
	raw, err := os.ReadFile(exportPath)
	require.NoError(t, err)
	assert.ElementsMatch(t, productionPassThrough, checkPolicyAgainstExport(t, loadProductionEffortPolicy(t), raw),
		"only the intended pass-through rungs may be reported; anything else is a dead entry, a provider with two models, or a forgotten rung")
}

// TestEffortPolicyProductionAgainstEmbeddedChains is the same check on productionChains, so the
// unit suite covers it without the external export.
func TestEffortPolicyProductionAgainstEmbeddedChains(t *testing.T) {
	type rule struct {
		Name          string   `json:"name"`
		Enabled       bool     `json:"enabled"`
		CelExpression string   `json:"cel_expression"`
		Fallbacks     []string `json:"fallbacks"`
		Targets       []struct {
			Provider string `json:"provider"`
			Model    string `json:"model"`
		} `json:"targets"`
	}
	var export struct {
		Rules []rule `json:"rules"`
	}
	for name, chain := range productionChains {
		r := rule{Name: "opencode-" + name, Enabled: true, CelExpression: "model == '" + name + "'"}
		r.Targets = append(r.Targets, struct {
			Provider string `json:"provider"`
			Model    string `json:"model"`
		}{string(chain[0].provider), chain[0].model})
		for _, fb := range chain[1:] {
			r.Fallbacks = append(r.Fallbacks, string(fb.provider)+"/"+fb.model)
		}
		export.Rules = append(export.Rules, r)
	}
	raw, err := json.Marshal(export)
	require.NoError(t, err)
	assert.ElementsMatch(t, productionPassThrough, checkPolicyAgainstExport(t, loadProductionEffortPolicy(t), raw))
}
