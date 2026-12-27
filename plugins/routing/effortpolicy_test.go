package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/providers/anthropic"
	"github.com/maximhq/bifrost/core/providers/openai"
	providerUtils "github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/plugins/routing/rules"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testEffortPolicyJSON is the policy the unit and fallback tests share. "standard" has a capped
// Haiku rung with a fixed budget; "heavy" translates the client level; "fast" omits the effort on
// one rung and turns it off on another.
const testEffortPolicyJSON = `{
  "version": 1,
  "enabled": true,
  "gate_header": "X-AIT-Effort-Policy",
  "provider_aliases": {"chatgpt-xdpnet": "chatgpt", "chatgpt-pessoal": "chatgpt"},
  "virtual_models": {
    "standard": {
      "client": "ignore",
      "default_level": "medium",
      "rungs": [
        {"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "low"},
        {"provider": "anthropic", "model": "claude-sonnet-5-5", "effort": "high"},
        {"model": "bifrost-chatgpt-gpt-6-luna"}
      ]
    },
    "budget": {
      "rungs": [
        {"provider": "anthropic", "model": "claude-haiku-4-5", "effort": "medium", "thinking_budget": 4096},
        {"provider": "teamclaude-canary", "model": "claude-haiku-4-5", "effort": "xhigh", "cap": "medium"}
      ]
    },
    "heavy": {
      "client": "translate",
      "default_level": "high",
      "rungs": [
        {"provider": "anthropic", "model": "claude-opus-5-5"},
        {"provider": "chatgpt-xdpnet", "model": "bifrost-chatgpt-gpt-6.2-astra", "levels": {"high": "medium", "xhigh": "high"}}
      ]
    },
    "fast": {
      "rungs": [
        {"provider": "anthropic", "model": "claude-haiku-4-5", "effort": "none"},
        {"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "omit"},
        {"provider": "chatgpt-xdpnet", "model": "bifrost-chatgpt-gpt-6.1-terra", "effort": "none"}
      ]
    },
    "qwen-off": {"rungs": [{"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "off"}]},
    "qwen-none": {"rungs": [{"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "none"}]},
    "omit-claude": {"rungs": [
      {"provider": "anthropic", "model": "claude-sonnet-5-5", "effort": "omit"},
      {"provider": "chatgpt-xdpnet", "model": "bifrost-chatgpt-gpt-6.1-terra", "effort": "omit"}
    ]},
    "off": {"enabled": false, "rungs": [{"model": "ai-server1-local", "effort": "low"}]}
  }
}`

func newEffortTestPlugin(t *testing.T, policyJSON string) *RoutingPlugin {
	t.Helper()
	store, err := rules.NewLocalStore(context.Background(), rules.NewMockLogger(), nil)
	require.NoError(t, err)
	plugin, err := InitFromStore(context.Background(), nil, rules.NewMockLogger(), nil, store, NewMockGovernance())
	require.NoError(t, err)
	t.Cleanup(func() { _ = plugin.Cleanup() })
	if policyJSON != "" {
		plugin.setEffortPolicy(mustParseEffortPolicy(t, policyJSON))
	}
	return plugin
}

func mustParseEffortPolicy(t *testing.T, data string) *EffortPolicy {
	t.Helper()
	policy, err := ParseEffortPolicy([]byte(data))
	require.NoError(t, err)
	return policy
}

func effortCtx(requested string, gate bool) *schemas.BifrostContext {
	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
	ctx.SetValue(schemas.BifrostContextKeyRequestedModel, requested)
	headers := map[string]string{"content-type": "application/json"}
	if gate {
		headers["x-ait-effort-policy"] = "1"
	}
	ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, headers)
	return ctx
}

func chatReq(provider schemas.ModelProvider, model string, clientEffort *string) *schemas.BifrostRequest {
	params := &schemas.ChatParameters{MaxCompletionTokens: schemas.Ptr(16000)}
	if clientEffort != nil {
		params.Reasoning = &schemas.ChatReasoning{Effort: clientEffort}
	}
	return &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{
			Provider: provider,
			Model:    model,
			Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
			Params:   params,
		},
	}
}

func chatEffort(req *schemas.BifrostRequest) string {
	if req.ChatRequest.Params == nil || req.ChatRequest.Params.Reasoning == nil || req.ChatRequest.Params.Reasoning.Effort == nil {
		return "<unset>"
	}
	return *req.ChatRequest.Params.Reasoning.Effort
}

func hook(t *testing.T, plugin *RoutingPlugin, ctx *schemas.BifrostContext, req *schemas.BifrostRequest) *schemas.BifrostRequest {
	t.Helper()
	out, sc, err := plugin.PreLLMHook(ctx, req)
	require.NoError(t, err)
	require.Nil(t, sc, "the effort policy never short-circuits")
	return out
}

type countingLogger struct {
	*rules.MockLogger
	errors int
}

func (l *countingLogger) Error(format string, args ...interface{}) {
	l.errors++
	l.MockLogger.Error(format, args...)
}

// --- parsing and validation (review B1, S1, S3, S5) ---

func TestParseEffortPolicy(t *testing.T) {
	policy := mustParseEffortPolicy(t, testEffortPolicyJSON)
	assert.True(t, policy.Enabled)
	assert.Equal(t, "x-ait-effort-policy", policy.gateHeader, "the gate header is matched lowercased")
	assert.Len(t, policy.VirtualModels, 8)

	noGate := mustParseEffortPolicy(t, `{"version": 1, "enabled": true, "virtual_models": {}}`)
	assert.Empty(t, noGate.gateHeader, "an absent gate_header means no gate")

	token := mustParseEffortPolicy(t, `{"version": 1, "enabled": true, "gate_header": "X-Ait_Effort.Policy!1", "virtual_models": {}}`)
	assert.Equal(t, "x-ait_effort.policy!1", token.gateHeader, "any RFC 7230 token is accepted, lowercased")
}

func TestParseEffortPolicyRejects(t *testing.T) {
	vm := func(rungs string) string {
		return `{"version": 1, "enabled": true, "virtual_models": {"a": {"rungs": [` + rungs + `]}}}`
	}
	for name, bad := range map[string]string{
		"not json":                  `{`,
		"trailing object":           `{"version": 1, "enabled": true, "virtual_models": {}} {"version": 1}`,
		"trailing garbage":          `{"version": 1, "enabled": true, "virtual_models": {}} x`,
		"version":                   `{"version": 2, "enabled": true}`,
		"unknown field":             `{"version": 1, "enabled": true, "virtual_modelz": {}}`,
		"blank gate header":         `{"version": 1, "enabled": true, "gate_header": "  ", "virtual_models": {}}`,
		"empty gate header":         `{"version": 1, "enabled": true, "gate_header": "", "virtual_models": {}}`,
		"gate header with space":    `{"version": 1, "enabled": true, "gate_header": "x ait", "virtual_models": {}}`,
		"padded gate header":        `{"version": 1, "enabled": true, "gate_header": " x-ait", "virtual_models": {}}`,
		"null gate header":          `{"version": 1, "enabled": true, "gate_header": null, "virtual_models": {}}`,
		"number gate header":        `{"version": 1, "enabled": true, "gate_header": 1, "virtual_models": {}}`,
		"gate header with colon":    `{"version": 1, "enabled": true, "gate_header": "x-ait:1", "virtual_models": {}}`,
		"gate header non-ascii":     `{"version": 1, "enabled": true, "gate_header": "x-ait-é", "virtual_models": {}}`,
		"gate header separator":     `{"version": 1, "enabled": true, "gate_header": "x(ait)", "virtual_models": {}}`,
		"empty virtual model name":  `{"version": 1, "virtual_models": {"": {"rungs": []}}}`,
		"blank virtual model name":  `{"version": 1, "virtual_models": {"  ": {"rungs": []}}}`,
		"padded virtual model name": `{"version": 1, "virtual_models": {" a": {"rungs": []}}}`,
		"slash in virtual model":    `{"version": 1, "virtual_models": {"router/a": {"rungs": []}}}`,
		"null entry":                `{"version": 1, "virtual_models": {"a": null}}`,
		"client":                    `{"version": 1, "virtual_models": {"a": {"client": "maybe", "rungs": []}}}`,
		"default level typo":        `{"version": 1, "virtual_models": {"a": {"default_level": "hgh", "rungs": []}}}`,
		"translate default omit":    `{"version": 1, "virtual_models": {"a": {"client": "translate", "default_level": "omit", "rungs": []}}}`,
		"blank provider alias":      `{"version": 1, "provider_aliases": {"x": " "}, "virtual_models": {}}`,
		"missing model":             vm(`{"provider": "p"}`),
		"padded model":              vm(`{"model": "m "}`),
		"duplicate rung":            vm(`{"model": "m"}, {"model": "m"}`),
		"effort typo":               vm(`{"model": "m", "effort": "hgh"}`),
		"levels client typo":        vm(`{"model": "m", "levels": {"hgh": "low"}}`),
		"levels effort typo":        vm(`{"model": "m", "levels": {"high": "lw"}}`),
		"levels client omit":        vm(`{"model": "m", "levels": {"omit": "low"}}`),
		"cap typo":                  vm(`{"model": "m", "cap": "huge"}`),
		"cap omit":                  vm(`{"model": "m", "cap": "omit"}`),
		"skip true":                 vm(`{"model": "m", "skip": true}`),
		"skip false":                vm(`{"model": "m", "skip": false}`),
		"skip null":                 vm(`{"model": "m", "skip": null}`),
		"budget below minimum":      vm(`{"model": "claude-haiku-4-5", "effort": "low", "thinking_budget": 1023}`),
		"budget only":               vm(`{"model": "claude-haiku-4-5", "thinking_budget": 4096}`),
		"budget with none":          vm(`{"model": "claude-haiku-4-5", "effort": "none", "thinking_budget": 4096}`),
		"budget with omit":          vm(`{"model": "claude-haiku-4-5", "effort": "omit", "thinking_budget": 4096}`),
		"budget with cap":           vm(`{"model": "claude-haiku-4-5", "effort": "low", "cap": "low", "thinking_budget": 4096}`),
		"budget with levels":        vm(`{"model": "claude-haiku-4-5", "effort": "low", "levels": {"high": "low"}, "thinking_budget": 4096}`),
		"budget on adaptive model":  vm(`{"model": "claude-sonnet-5-5", "effort": "low", "thinking_budget": 4096}`),
		"two models one provider":   vm(`{"provider": "anthropic", "model": "claude-opus-5-5"}, {"provider": "anthropic", "model": "claude-sonnet-5-5"}`),
		"two models aliased accounts": `{"version": 1, "provider_aliases": {"cx": "chatgpt", "cp": "chatgpt"}, "virtual_models": {"a": {"rungs": [
		  {"provider": "cx", "model": "terra"}, {"provider": "cp", "model": "luna"}]}}}`,
	} {
		_, err := ParseEffortPolicy([]byte(bad))
		assert.Error(t, err, name)
	}

	for name, dup := range map[string]string{
		"bad gate then good gate": `{"version": 1, "enabled": true, "gate_header": "x y", "gate_header": "x-ait", "virtual_models": {}}`,
		"case-folded gate":        `{"version": 1, "enabled": true, "Gate_Header": null, "gate_header": "x-ait", "virtual_models": {}}`,
		"rungs overwrite skip":    `{"version": 1, "virtual_models": {"a": {"rungs": [{"model": "m", "skip": true}], "rungs": [{"model": "m"}]}}}`,
		"duplicate virtual model": `{"version": 1, "virtual_models": {"a": {"rungs": []}, "a": {"rungs": []}}}`,
		"long s folds to s":       `{"verſion": 0, "version": 1, "virtual_models": {}}`,
		"kelvin folds to k":       vm(`{"model": "m", "s\u212aip": true, "skip": false}`),
		"case-folded map field":   `{"version": 1, "virtual_models": {}, "Virtual_Models": {}}`,
		"duplicate in rung":       vm(`{"model": "m", "effort": "hgh", "effort": "low"}`),
		"duplicate levels key":    vm(`{"model": "m", "levels": {"high": "low", "high": "medium"}}`),
		"duplicate top level":     `{"version": 1, "version": 1, "virtual_models": {}}`,
	} {
		_, err := ParseEffortPolicy([]byte(dup))
		if assert.Error(t, err, name) {
			assert.Contains(t, err.Error(), "duplicate member", name)
		}
	}

	_, err := ParseEffortPolicy([]byte(vm(`{"model": "m", "skip": true}`)))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not supported", "skip is rejected with a clear message")

	// The same model on two accounts of one logical provider is allowed.
	_, err = ParseEffortPolicy([]byte(`{"version": 1, "provider_aliases": {"cx": "chatgpt", "cp": "chatgpt"}, "virtual_models": {"a": {"rungs": [
	  {"provider": "cx", "model": "terra"}, {"provider": "cp", "model": "terra"}]}}}`))
	assert.NoError(t, err)
}

// TestDuplicateScanMatchesDecoderFolding is review-4 F3: the duplicate scan must reject a pair of
// struct member names exactly when encoding/json would bind both to the same field. The Go decoder
// is the oracle: a struct whose only field is tagged <field> (built with reflect), decoded from
// {"<other>": 7}; the pair binds when the field comes out set.
func TestDuplicateScanMatchesDecoderFolding(t *testing.T) {
	pairs := [][2]string{
		{"version", "version"}, {"version", "VERSION"}, {"version", "Version"}, {"version", "verſion"},
		{"version", "VERſION"}, {"gate_header", "Gate_Header"}, {"skip", "s\u212aip"}, {"skip", "S\u212aIP"},
		{"model", "modeL"}, {"model", "models"}, {"model", "mode1"}, {"enabled", "énabled"},
		{"rungs", "rungſ"}, {"cap", "CAP"}, {"cap", "çap"}, {"effort", "EFFORT"}, {"levels", "levelſ"},
	}
	sawBind, sawApart := false, false
	for _, pair := range pairs {
		field, otherJSON := pair[0], `"`+pair[1]+`"`
		var other string
		require.NoError(t, json.Unmarshal([]byte(otherJSON), &other))

		typ := reflect.StructOf([]reflect.StructField{{
			Name: "F", Type: reflect.TypeOf((*int)(nil)), Tag: reflect.StructTag(`json:"` + field + `"`),
		}})
		v := reflect.New(typ)
		require.NoError(t, json.Unmarshal([]byte(`{`+otherJSON+`: 7}`), v.Interface()))
		binds := !v.Elem().Field(0).IsNil()

		doc := `{"` + field + `": 1, ` + otherJSON + `: 2}`
		err := walkJSONValue(json.NewDecoder(strings.NewReader(doc)), "$", false)
		if binds {
			sawBind = true
			assert.Error(t, err, "%q vs %q: the decoder binds both, the scan must reject", field, other)
		} else {
			sawApart = true
			assert.NoError(t, err, "%q vs %q: the decoder keeps them apart, the scan must accept", field, other)
		}
	}
	assert.True(t, sawBind && sawApart, "the oracle exercised both outcomes")
}

// TestDuplicateScanIdentifierMapsAreCaseSensitive is review-4 F5: virtual model names (and the other
// identifier maps) are looked up case-sensitively, so case-distinct keys are two entries; only exact
// duplicates are rejected there.
func TestDuplicateScanIdentifierMapsAreCaseSensitive(t *testing.T) {
	policy := mustParseEffortPolicy(t, `{"version": 1, "enabled": true,
	  "provider_aliases": {"cx": "chatgpt", "CX": "chatgpt"},
	  "virtual_models": {
	    "heavy": {"rungs": [{"model": "m", "effort": "low"}]},
	    "Heavy": {"rungs": [{"model": "m", "effort": "high"}]}}}`)
	assert.Len(t, policy.VirtualModels, 2)
	plugin := newEffortTestPlugin(t, "")
	plugin.setEffortPolicy(policy)
	assert.Equal(t, "low", chatEffort(hook(t, plugin, effortCtx("heavy", false), chatReq("p", "m", nil))))
	assert.Equal(t, "high", chatEffort(hook(t, plugin, effortCtx("Heavy", false), chatReq("p", "m", nil))))

	for name, dup := range map[string]string{
		"exact virtual model":  `{"version": 1, "virtual_models": {"heavy": {"rungs": []}, "heavy": {"rungs": []}}}`,
		"exact provider alias": `{"version": 1, "provider_aliases": {"cx": "a", "cx": "b"}, "virtual_models": {}}`,
		"struct inside a map":  `{"version": 1, "virtual_models": {"heavy": {"rungs": [], "Rungs": []}}}`,
	} {
		_, err := ParseEffortPolicy([]byte(dup))
		assert.Error(t, err, name)
	}
}

func TestLoadEffortPolicyFromEnv(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.json")
	require.NoError(t, os.WriteFile(good, []byte(testEffortPolicyJSON), 0o600))
	bad := filepath.Join(dir, "bad.json")
	require.NoError(t, os.WriteFile(bad, []byte(`{"version": 1, "enabled": tru`), 0o600))
	// One bad rung among good ones disables the whole policy.
	oneBadRung := filepath.Join(dir, "one-bad-rung.json")
	require.NoError(t, os.WriteFile(oneBadRung, []byte(strings.Replace(testEffortPolicyJSON, `"effort": "low"}`, `"effort": "lo"}`, 1)), 0o600))
	// An explicit null gate would otherwise read as "no gate" and open the policy to all traffic.
	nullGate := filepath.Join(dir, "null-gate.json")
	require.NoError(t, os.WriteFile(nullGate, []byte(strings.Replace(testEffortPolicyJSON, `"gate_header": "X-AIT-Effort-Policy"`, `"gate_header": null`, 1)), 0o600))
	// A null skip on one rung is still a skip entry.
	nullSkip := filepath.Join(dir, "null-skip.json")
	require.NoError(t, os.WriteFile(nullSkip, []byte(strings.Replace(testEffortPolicyJSON, `"effort": "low"}`, `"effort": "low", "skip": null}`, 1)), 0o600))

	t.Setenv(EffortPolicyEnvVar, "")
	assert.Nil(t, loadEffortPolicyFromEnv(rules.NewMockLogger()), "no variable: feature off")

	t.Setenv(EffortPolicyEnvVar, good)
	assert.NotNil(t, loadEffortPolicyFromEnv(rules.NewMockLogger()))

	for _, path := range []string{bad, oneBadRung, nullGate, nullSkip, filepath.Join(dir, "missing.json")} {
		t.Setenv(EffortPolicyEnvVar, path)
		logger := &countingLogger{MockLogger: rules.NewMockLogger()}
		assert.Nil(t, loadEffortPolicyFromEnv(logger), "a bad file is pass-through, not a crash: %s", path)
		assert.Equal(t, 1, logger.errors, "a bad file is one log line: %s", path)
	}

	// The plugin itself still starts with a bad file and passes requests through, gated or not.
	for _, path := range []string{oneBadRung, nullGate, nullSkip} {
		t.Setenv(EffortPolicyEnvVar, path)
		plugin := newEffortTestPlugin(t, "")
		for _, gate := range []bool{true, false} {
			req := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("high"))
			assert.Same(t, req, hook(t, plugin, effortCtx("standard", gate), req), "%s gate=%t", path, gate)
		}
	}
}

// TestEffortPolicyExampleFileParses keeps docs/effort-policy.example.json valid.
func TestEffortPolicyExampleFileParses(t *testing.T) {
	policy, err := LoadEffortPolicy(filepath.Join("..", "..", "docs", "effort-policy.example.json"))
	require.NoError(t, err)
	assert.Len(t, policy.VirtualModels, 3)
}

// --- resolution ---

func TestEffortPolicyResolution(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	high := schemas.Ptr("high")
	xhigh := schemas.Ptr("xhigh")

	cases := []struct {
		name      string
		requested string
		gate      bool
		provider  schemas.ModelProvider
		model     string
		client    *string
		want      string
		budget    *int
		same      bool // request passed through untouched
	}{
		{name: "ignore drops client effort", requested: "standard", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, want: "low"},
		{name: "explicit default when client sends nothing", requested: "standard", gate: true, provider: "anthropic", model: "claude-sonnet-5-5", want: "high"},
		{name: "rung without effort uses default_level, any provider", requested: "standard", gate: true, provider: "chatgpt-pessoal", model: "bifrost-chatgpt-gpt-6-luna", want: "medium"},
		{name: "fixed budget", requested: "budget", gate: true, provider: "anthropic", model: "claude-haiku-4-5", want: "medium", budget: schemas.Ptr(4096)},
		{name: "cap lowers only that rung, no budget", requested: "budget", gate: true, provider: "teamclaude-canary", model: "claude-haiku-4-5", want: "medium"},
		{name: "twins share the policy (provider-prefixed requested model)", requested: "router/standard", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", want: "low"},
		{name: "translate uses client level", requested: "heavy", gate: true, provider: "anthropic", model: "claude-opus-5-5", client: xhigh, want: "xhigh"},
		{name: "translate maps client level per rung", requested: "heavy", gate: true, provider: "chatgpt-xdpnet", model: "bifrost-chatgpt-gpt-6.2-astra", client: xhigh, want: "high"},
		{name: "translate default level when client sends nothing", requested: "heavy", gate: true, provider: "chatgpt-xdpnet", model: "bifrost-chatgpt-gpt-6.2-astra", want: "medium"},
		{name: "translate ignores an unknown client value", requested: "heavy", gate: true, provider: "anthropic", model: "claude-opus-5-5", client: schemas.Ptr("bogus"), want: "high"},
		{name: "none is written as none", requested: "fast", gate: true, provider: "anthropic", model: "claude-haiku-4-5", client: high, want: "none"},
		{name: "omit removes the reasoning object", requested: "fast", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, want: "<unset>"},
		{name: "gate header missing: pass-through", requested: "standard", gate: false, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
		{name: "unknown virtual model: pass-through", requested: "writing", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
		{name: "missing requested model: pass-through", requested: "", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
		{name: "unknown rung: pass-through", requested: "standard", gate: true, provider: "anthropic", model: "claude-opus-5-5", client: high, same: true},
		{name: "virtual model disabled: pass-through", requested: "off", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := chatReq(tc.provider, tc.model, tc.client)
			ctx := effortCtx(tc.requested, tc.gate)
			out := hook(t, plugin, ctx, req)
			if tc.same {
				assert.Same(t, req, out)
				return
			}
			assert.Equal(t, tc.want, chatEffort(out))
			if tc.want == "<unset>" {
				assert.Nil(t, out.ChatRequest.Params.Reasoning)
			}
			if tc.budget != nil {
				require.NotNil(t, out.ChatRequest.Params.Reasoning.MaxTokens)
				assert.Equal(t, *tc.budget, *out.ChatRequest.Params.Reasoning.MaxTokens)
			} else if out.ChatRequest.Params.Reasoning != nil {
				assert.Nil(t, out.ChatRequest.Params.Reasoning.MaxTokens)
			}
			logs := ctx.GetRoutingEngineLogs()
			require.Len(t, logs, 1, "one log line per matched attempt")
			assert.Contains(t, logs[0].Message, "effort-policy: ")
		})
	}
}

func TestEffortPolicyLogBoundsClientEffort(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	ctx := effortCtx("standard", true)
	hook(t, plugin, ctx, chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr(strings.Repeat("x", 5000))))
	logs := ctx.GetRoutingEngineLogs()
	require.Len(t, logs, 1)
	assert.Less(t, len(logs[0].Message), 300)
}

func TestEffortPolicyDisabledAndNil(t *testing.T) {
	disabled := strings.Replace(testEffortPolicyJSON, `"enabled": true,`, `"enabled": false,`, 1)
	for name, plugin := range map[string]*RoutingPlugin{
		"enabled false": newEffortTestPlugin(t, disabled),
		"no policy":     newEffortTestPlugin(t, ""),
	} {
		req := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("high"))
		assert.Same(t, req, hook(t, plugin, effortCtx("standard", true), req), name)
	}
}

// TestEffortPolicyBypassesUnparsedBodies covers large-payload mode and raw-body mode (review S2):
// the parsed Params never reach the wire there, so the request is left alone and the log says the
// policy was bypassed instead of claiming an effort was applied.
func TestEffortPolicyBypassesUnparsedBodies(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	for _, key := range []schemas.BifrostContextKey{schemas.BifrostContextKeyLargePayloadMode, schemas.BifrostContextKeyUseRawRequestBody} {
		ctx := effortCtx("standard", true)
		ctx.SetValue(key, true)
		req := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("high"))
		assert.Same(t, req, hook(t, plugin, ctx, req), string(key))
		logs := ctx.GetRoutingEngineLogs()
		require.Len(t, logs, 1, string(key))
		assert.Contains(t, logs[0].Message, "bypassed")
		assert.NotContains(t, logs[0].Message, "effort=")
	}
}

// --- isolation between attempts (review B2) ---

// TestEffortPolicyCloneIsolation reproduces how core builds attempts: prepareFallbackRequest copies
// the outer request and the inner ChatRequest, so Params, Reasoning and ExtraParams are shared by
// the primary and every fallback. The hook must never write into them.
func TestEffortPolicyCloneIsolation(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	ctx := effortCtx("standard", true)

	primary := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("xhigh"))
	primary.ChatRequest.Params.ExtraParams = map[string]any{"top_k": 40, "metadata": map[string]any{"tags": []any{"a"}}}
	sharedParams := primary.ChatRequest.Params
	sharedReasoning := sharedParams.Reasoning

	fallbackLike := func(provider schemas.ModelProvider, model string) *schemas.BifrostRequest {
		copied := *primary
		inner := *primary.ChatRequest
		inner.Provider, inner.Model = provider, model
		copied.ChatRequest = &inner
		return &copied
	}

	outPrimary := hook(t, plugin, ctx, primary)
	fb1 := fallbackLike("anthropic", "claude-sonnet-5-5")
	require.Same(t, sharedReasoning, fb1.ChatRequest.Params.Reasoning, "precondition: core shares Reasoning")
	outFb1 := hook(t, plugin, ctx, fb1)
	fb2 := fallbackLike("chatgpt-pessoal", "bifrost-chatgpt-gpt-6-luna")
	outFb2 := hook(t, plugin, ctx, fb2)

	assert.Equal(t, "low", chatEffort(outPrimary))
	assert.Equal(t, "high", chatEffort(outFb1))
	assert.Equal(t, "medium", chatEffort(outFb2))

	assert.Equal(t, "xhigh", *sharedReasoning.Effort, "the shared Reasoning keeps the client value")
	assert.Same(t, sharedParams, primary.ChatRequest.Params)
	assert.Same(t, sharedReasoning, fb2.ChatRequest.Params.Reasoning)
	assert.NotSame(t, outPrimary.ChatRequest.Params.Reasoning, outFb1.ChatRequest.Params.Reasoning)
	assert.NotSame(t, outFb1.ChatRequest.Params, outFb2.ChatRequest.Params)
	assert.Equal(t, 16000, *outFb1.ChatRequest.Params.MaxCompletionTokens, "other params are copied")
	assert.Equal(t, "claude-sonnet-5-5", outFb1.ChatRequest.Model)

	// Nested ExtraParams containers are copies too.
	outFb1.ChatRequest.Params.ExtraParams["metadata"].(map[string]any)["tags"].([]any)[0] = "changed"
	assert.Equal(t, "a", sharedParams.ExtraParams["metadata"].(map[string]any)["tags"].([]any)[0])
}

// TestEffortPolicyExtraParamsSurviveAnthropicAttempt is the review B2 regression: the Anthropic
// converter aliases ExtraParams and deletes top_k from it. Without a copy, the caller's map loses
// top_k and the next fallback converts a different request.
func TestEffortPolicyExtraParamsSurviveAnthropicAttempt(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	ctx := effortCtx("budget", true)
	caller := chatReq("anthropic", "claude-haiku-4-5", nil)
	caller.ChatRequest.Params.ExtraParams = map[string]any{"top_k": 40, "speed": "standard"}

	attempt := hook(t, plugin, ctx, caller)
	body := anthropicBody(t, attempt.ChatRequest)
	assert.EqualValues(t, 40, body["top_k"], "haiku accepts top_k")

	assert.Equal(t, map[string]any{"top_k": 40, "speed": "standard"}, caller.ChatRequest.Params.ExtraParams,
		"the caller's ExtraParams are untouched after the Anthropic conversion")
	fallback := *caller
	inner := *caller.ChatRequest
	inner.Provider, inner.Model = "teamclaude-canary", "claude-haiku-4-5"
	fallback.ChatRequest = &inner
	again := anthropicBody(t, hook(t, plugin, ctx, &fallback).ChatRequest)
	assert.EqualValues(t, 40, again["top_k"], "the next attempt sees the same top_k")
}

// --- omit (review B3) ---

func TestEffortPolicyOmitStripsNativeReasoning(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)

	t.Run("anthropic chat final body", func(t *testing.T) {
		caller := chatReq("anthropic", "claude-sonnet-5-5", nil)
		caller.ChatRequest.Params.Reasoning = &schemas.ChatReasoning{Effort: schemas.Ptr("high"), Type: schemas.Ptr("between_tools"), Display: schemas.Ptr("summarized")}
		caller.ChatRequest.Params.ExtraParams = map[string]any{
			"thinking":      map[string]any{"type": "adaptive"},
			"output_config": map[string]any{"effort": "max", "task_budget": map[string]any{"type": "tokens", "total": 20000}},
		}
		ctx := effortCtx("omit-claude", true)
		out := hook(t, plugin, ctx, caller)
		assert.Nil(t, out.ChatRequest.Params.Reasoning)
		body := anthropicChatWire(t, ctx, out.ChatRequest)
		assert.False(t, jsonHas(body, "thinking"), "no thinking rebuilt from ExtraParams or between_tools: %s", body)
		assert.False(t, jsonHas(body, "output_config.effort"), "%s", body)
		assert.EqualValues(t, 20000, jsonNum(body, "output_config.task_budget.total"), "the sibling output_config key reaches the wire: %s", body)
		assert.Equal(t, "between_tools", *caller.ChatRequest.Params.Reasoning.Type, "caller unchanged")
		assert.Contains(t, caller.ChatRequest.Params.ExtraParams, "thinking", "caller unchanged")
	})

	t.Run("openai chat final body", func(t *testing.T) {
		caller := chatReq("chatgpt-xdpnet", "bifrost-chatgpt-gpt-6.1-terra", schemas.Ptr("high"))
		caller.ChatRequest.Params.ExtraParams = map[string]any{"reasoning_effort": "high", "user_tag": "x"}
		ctx := effortCtx("omit-claude", true)
		body := openAIChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest)
		assert.False(t, jsonHas(body, "reasoning_effort"), "%s", body)
		assert.False(t, jsonHas(body, "reasoning"), "%s", body)
		assert.Equal(t, "x", jsonStr(body, "user_tag"), "other extra params still merged: %s", body)
	})

	t.Run("openai responses", func(t *testing.T) {
		caller := responsesReq("chatgpt-xdpnet", "bifrost-chatgpt-gpt-6.1-terra", &schemas.ResponsesParametersReasoning{Effort: schemas.Ptr("high"), Summary: schemas.Ptr("auto")})
		body := openAIResponsesBody(t, hook(t, plugin, effortCtx("omit-claude", true), caller).ResponsesRequest)
		reasoning, present := body["reasoning"]
		assert.True(t, !present || reasoning == nil, "no reasoning object (summary dropped too): %v", reasoning)
	})
}

// TestEffortPolicyOutputConfigEffortEveryShape is the review-2 R3 regression: ExtraParams reach
// the wire through MergeExtraParamsIntoJSON, which marshals whatever concrete type is stored. A
// caller's output_config.effort in any JSON-object shape must not override the policy, and the
// sibling output_config keys must still reach the FINAL serialized body.
func TestEffortPolicyOutputConfigEffortEveryShape(t *testing.T) {
	type taskBudget struct {
		Type  string `json:"type"`
		Total int    `json:"total"`
	}
	type outputConfig struct {
		Effort     string     `json:"effort"`
		TaskBudget taskBudget `json:"task_budget"`
	}
	shapes := map[string]any{
		"map[string]any":    map[string]any{"effort": "max", "task_budget": map[string]any{"type": "tokens", "total": 20000}},
		"json.RawMessage":   json.RawMessage(`{"effort":"max","task_budget":{"type":"tokens","total":20000}}`),
		"[]byte":            []byte(`{"effort":"max","task_budget":{"type":"tokens","total":20000}}`),
		"json string":       `{"effort":"max","task_budget":{"type":"tokens","total":20000}}`,
		"typed struct":      outputConfig{Effort: "max", TaskBudget: taskBudget{Type: "tokens", Total: 20000}},
		"pointer to struct": &outputConfig{Effort: "max", TaskBudget: taskBudget{Type: "tokens", Total: 20000}},
	}
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			caller := chatReq("anthropic", "claude-sonnet-5-5", schemas.Ptr("low"))
			caller.ChatRequest.Params.ExtraParams = map[string]any{"output_config": shape}
			before, err := json.Marshal(caller.ChatRequest.Params.ExtraParams)
			require.NoError(t, err)
			ctx := effortCtx("standard", true)
			body := anthropicChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest)
			assert.Equal(t, "high", jsonStr(body, "output_config.effort"), "the policy effort wins: %s", body)
			assert.EqualValues(t, 20000, jsonNum(body, "output_config.task_budget.total"), "sibling kept: %s", body)
			after, err := json.Marshal(caller.ChatRequest.Params.ExtraParams)
			require.NoError(t, err)
			assert.JSONEq(t, string(before), string(after), "the caller's ExtraParams are not modified by the hook or the conversion")
		})
	}
	// map[string]string (only string members): the effort is stripped, the sibling kept.
	t.Run("map[string]string", func(t *testing.T) {
		caller := chatReq("chatgpt-xdpnet", "bifrost-chatgpt-gpt-6-luna", nil)
		caller.ChatRequest.Params.ExtraParams = map[string]any{"output_config": map[string]string{"effort": "max", "verbosity": "low"}}
		ctx := effortCtx("standard", true)
		body := openAIChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest)
		assert.False(t, jsonHas(body, "output_config.effort"), "%s", body)
		assert.Equal(t, "low", jsonStr(body, "output_config.verbosity"), "%s", body)
		assert.Equal(t, "medium", jsonStr(body, "reasoning_effort"), "%s", body)
	})
	// A value that is not a JSON object is dropped (review-3 B1; see TestEffortPolicyNonObjectOutputConfigDropped).
	assert.NotContains(t, policyExtraParams(map[string]any{"output_config": 7}), "output_config")
}

// TestEffortPolicyBudgetBeatsClientThinkingType is review-2 R4: a client thinking type
// "between_tools" is checked before the budget by the Anthropic converters, so the policy clears
// it when it imposes a fixed budget. Asserted on the Chat and Responses wires.
// TestEffortPolicyNonObjectOutputConfigDropped is review-3 B1: with passthrough on, the final merge
// REPLACES the generated output_config with a caller value that is not an object, erasing the
// policy effort. Such values are dropped from the attempt copy.
func TestEffortPolicyNonObjectOutputConfigDropped(t *testing.T) {
	type outputConfig struct {
		Effort string `json:"effort"`
	}
	var typedNil *outputConfig
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	for name, value := range map[string]any{
		"null":                        nil,
		"typed nil pointer":           typedNil,
		"typed nil map":               map[string]any(nil),
		"number":                      7,
		"bool":                        true,
		"plain string":                "max",
		"json scalar string":          `"max"`,
		"raw object with trailing":    json.RawMessage(`{"effort":"max"} junk`),
		"string object with trailing": `{"effort":"max"}{"effort":"max"}`,
		"bytes array":                 []byte(`["max"]`),
		"empty object":                map[string]any{},
	} {
		t.Run(name, func(t *testing.T) {
			caller := chatReq("anthropic", "claude-sonnet-5-5", nil)
			caller.ChatRequest.Params.ExtraParams = map[string]any{"output_config": value, "keep": 1}
			ctx := effortCtx("standard", true)
			out := hook(t, plugin, ctx, caller)
			assert.NotContains(t, out.ChatRequest.Params.ExtraParams, "output_config")
			body := anthropicChatWire(t, ctx, out.ChatRequest)
			assert.Equal(t, "high", jsonStr(body, "output_config.effort"), "the policy effort survives the merge: %s", body)
			assert.EqualValues(t, 1, jsonNum(body, "keep"), "%s", body)
			assert.Contains(t, caller.ChatRequest.Params.ExtraParams, "output_config", "caller unchanged")
		})
	}
	// An object with a format sibling keeps the format next to the policy effort on the wire.
	caller := chatReq("anthropic", "claude-sonnet-5-5", nil)
	caller.ChatRequest.Params.ExtraParams = map[string]any{"output_config": json.RawMessage(`{"effort":"max","task_budget":{"type":"tokens","total":20000}}`)}
	ctx := effortCtx("standard", true)
	body := anthropicChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest)
	assert.Equal(t, "high", jsonStr(body, "output_config.effort"), "%s", body)
	assert.EqualValues(t, 20000, jsonNum(body, "output_config.task_budget.total"), "%s", body)
}

// TestEffortPolicyThinkingTypePerModel is review-3 B3: the caller's "between_tools" is kept only
// for a positive effort without a fixed budget on a model that accepts it (Sonnet 5.5). On Opus it
// is cleared so the adaptive path applies; on Haiku it is cleared so a budget is derived from the
// effort (instead of disabled thinking and no effort); none clears it everywhere.
func TestEffortPolicyThinkingTypePerModel(t *testing.T) {
	policy := `{"version": 1, "enabled": true, "virtual_models": {
	  "pos":  {"rungs": [{"model": "claude-opus-5-5", "effort": "low"}, {"model": "claude-sonnet-5-5", "effort": "low"}, {"model": "claude-haiku-4-5", "effort": "medium"}]},
	  "none": {"rungs": [{"model": "claude-sonnet-5-5", "effort": "none"}, {"model": "claude-haiku-4-5", "effort": "none"}]}}}`
	plugin := newEffortTestPlugin(t, policy)
	type want struct {
		thinking, effort string
		budget           float64
	}
	cases := []struct {
		virtual, model string
		want           want
	}{
		{"pos", "claude-opus-5-5", want{"adaptive", "low", 0}},
		{"pos", "claude-sonnet-5-5", want{"between_tools", "low", 0}},
		{"pos", "claude-haiku-4-5", want{"enabled", "", 7388}},
		{"none", "claude-haiku-4-5", want{"disabled", "", 0}},
	}
	for _, tc := range cases {
		t.Run(tc.virtual+" "+tc.model+" chat", func(t *testing.T) {
			caller := chatReq("anthropic", tc.model, nil)
			caller.ChatRequest.Params.Reasoning = &schemas.ChatReasoning{Type: schemas.Ptr("between_tools"), Effort: schemas.Ptr("max")}
			ctx := effortCtx(tc.virtual, false)
			body := anthropicChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest)
			assert.Equal(t, tc.want.thinking, jsonStr(body, "thinking.type"), "%s", body)
			assert.Equal(t, tc.want.effort, jsonStr(body, "output_config.effort"), "%s", body)
			assert.EqualValues(t, tc.want.budget, jsonNum(body, "thinking.budget_tokens"), "%s", body)
			assert.Equal(t, "between_tools", *caller.ChatRequest.Params.Reasoning.Type, "caller unchanged")
		})
		t.Run(tc.virtual+" "+tc.model+" responses", func(t *testing.T) {
			caller := responsesReq("anthropic", tc.model, &schemas.ResponsesParametersReasoning{Type: schemas.Ptr("between_tools"), Effort: schemas.Ptr("max")})
			caller.ResponsesRequest.Params.MaxOutputTokens = schemas.Ptr(16000)
			ctx := effortCtx(tc.virtual, false)
			body := anthropicResponsesWire(t, ctx, hook(t, plugin, ctx, caller).ResponsesRequest)
			assert.Equal(t, tc.want.thinking, jsonStr(body, "thinking.type"), "%s", body)
			assert.Equal(t, tc.want.effort, jsonStr(body, "output_config.effort"), "%s", body)
			assert.EqualValues(t, tc.want.budget, jsonNum(body, "thinking.budget_tokens"), "%s", body)
		})
	}
	// Sonnet 5.5 rejects thinking disabled; with none the type is cleared and no between_tools is sent.
	caller := chatReq("anthropic", "claude-sonnet-5-5", nil)
	caller.ChatRequest.Params.Reasoning = &schemas.ChatReasoning{Type: schemas.Ptr("between_tools")}
	ctx := effortCtx("none", false)
	out := hook(t, plugin, ctx, caller)
	assert.Nil(t, out.ChatRequest.Params.Reasoning.Type)
	body := anthropicChatWire(t, ctx, out.ChatRequest)
	assert.NotEqual(t, "between_tools", jsonStr(body, "thinking.type"), "%s", body)
}

// TestEffortPolicyStripsPerMessageEffort is review-3 B2: a Responses system/developer item can carry
// output_config.effort (Anthropic mid-conversation override); the egress emits it as a per-turn
// effort that would override the policy. The attempt copy drops effort-only items and strips the
// override from text-bearing ones; the caller's input is never modified.
func TestEffortPolicyStripsPerMessageEffort(t *testing.T) {
	plugin := newEffortTestPlugin(t, `{"version": 1, "enabled": true, "virtual_models": {"r": {"rungs": [
	  {"model": "claude-sonnet-5-5", "effort": "low"}, {"model": "claude-opus-5-5", "effort": "omit"}]}}}`)
	user := schemas.ResponsesInputMessageRoleUser
	system := schemas.ResponsesInputMessageRoleSystem
	developer := schemas.ResponsesInputMessageRoleDeveloper
	assistant := schemas.ResponsesInputMessageRoleAssistant
	msg := func(role schemas.ResponsesMessageRoleType, text string, effort string) schemas.ResponsesMessage {
		m := schemas.ResponsesMessage{Role: schemas.Ptr(role), Type: schemas.Ptr(schemas.ResponsesMessageTypeMessage)}
		if text != "" {
			m.Content = &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr(text)}
		}
		if effort != "" {
			m.OutputConfig = &schemas.ResponsesMessageOutputConfig{Effort: schemas.Ptr(effort)}
		}
		return m
	}
	for _, model := range []string{"claude-sonnet-5-5", "claude-opus-5-5"} {
		t.Run(model, func(t *testing.T) {
			input := []schemas.ResponsesMessage{
				msg(user, "first", ""),
				msg(assistant, "ok", ""),
				msg(system, "be brief", "max"), // text-bearing system item with an override
				msg(developer, "", "xhigh"),    // effort-only item
				msg(user, "second", ""),
			}
			req := &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &schemas.BifrostResponsesRequest{
				Provider: "anthropic", Model: model, Input: input,
				Params: &schemas.ResponsesParameters{MaxOutputTokens: schemas.Ptr(16000)},
			}}
			// Control: without the policy the overrides reach the wire.
			ctrl := anthropicResponsesWire(t, effortCtx("none-such", false), req.ResponsesRequest)
			require.Contains(t, string(ctrl), `"effort":"max"`, "precondition: the override is emitted: %s", ctrl)

			ctx := effortCtx("r", false)
			out := hook(t, plugin, ctx, req)
			body := anthropicResponsesWire(t, ctx, out.ResponsesRequest)
			for _, e := range []string{`"effort":"max"`, `"effort":"xhigh"`} {
				assert.NotContains(t, string(body), e, "per-message override stripped: %s", body)
			}
			assert.Contains(t, string(body), "be brief", "the system text is kept: %s", body)
			assert.Len(t, out.ResponsesRequest.Input, 4, "effort-only item dropped from the copy")
			// Caller history unchanged.
			require.Len(t, input, 5)
			assert.Equal(t, "max", *input[2].OutputConfig.Effort)
			assert.Equal(t, "xhigh", *input[3].OutputConfig.Effort)
			assert.Same(t, &input[0], &req.ResponsesRequest.Input[0])
		})
	}
}

// TestEffortPolicyThinkingTypeFollowsServingModel is review-4 F1: whether "between_tools" survives
// a positive policy effort is decided with the capability of the model that SERVES the attempt
// (canonical model after alias resolution, catalog overrides), not with the routing name.
func TestEffortPolicyThinkingTypeFollowsServingModel(t *testing.T) {
	policy := `{"version": 1, "enabled": true, "virtual_models": {"v": {"rungs": [{"model": "my-sonnet", "effort": "low"}, {"model": "claude-sonnet-5-5", "effort": "low"}, {"model": "claude-opus-5-5", "effort": "low"}]}}}`
	plugin := newEffortTestPlugin(t, policy)
	sonnetAlias := func(ctx *schemas.BifrostContext) {
		ctx.SetValue(schemas.BifrostContextKeyResolvedAlias, &schemas.ResolvedAlias{Key: "my-sonnet",
			Config: &schemas.AliasConfig{ModelID: "my-sonnet", ModelName: schemas.Ptr("claude-sonnet-5-5")}})
	}
	override := func(t *testing.T, model string, between bool) {
		schemas.SetCapabilityResolver(func(_ schemas.ModelProvider, m string) *schemas.ModelCapabilities {
			if m == model {
				return &schemas.ModelCapabilities{SupportsBetweenToolsThinking: schemas.Ptr(between)}
			}
			return nil
		})
		t.Cleanup(func() { schemas.SetCapabilityResolver(nil) })
	}
	cases := []struct {
		name, model string
		setup       func(t *testing.T, ctx *schemas.BifrostContext)
		thinking    string
	}{
		{"opaque alias of Sonnet 5.5 keeps between_tools", "my-sonnet", func(_ *testing.T, ctx *schemas.BifrostContext) { sonnetAlias(ctx) }, "between_tools"},
		{"catalog disables between_tools on Sonnet 5.5", "claude-sonnet-5-5", func(t *testing.T, _ *schemas.BifrostContext) { override(t, "claude-sonnet-5-5", false) }, "adaptive"},
		{"catalog enables between_tools on Opus 5.5", "claude-opus-5-5", func(t *testing.T, _ *schemas.BifrostContext) { override(t, "claude-opus-5-5", true) }, "between_tools"},
		{"no override: Opus 5.5 takes adaptive", "claude-opus-5-5", func(*testing.T, *schemas.BifrostContext) {}, "adaptive"},
	}
	for _, tc := range cases {
		t.Run(tc.name+" chat", func(t *testing.T) {
			ctx := effortCtx("v", false)
			tc.setup(t, ctx)
			caller := chatReq("anthropic", tc.model, nil)
			caller.ChatRequest.Params.Reasoning = &schemas.ChatReasoning{Type: schemas.Ptr("between_tools"), Effort: schemas.Ptr("max")}
			body := anthropicChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest)
			assert.Equal(t, tc.thinking, jsonStr(body, "thinking.type"), "%s", body)
			assert.Equal(t, "low", jsonStr(body, "output_config.effort"), "%s", body)
		})
		t.Run(tc.name+" responses", func(t *testing.T) {
			ctx := effortCtx("v", false)
			tc.setup(t, ctx)
			caller := responsesReq("anthropic", tc.model, &schemas.ResponsesParametersReasoning{Type: schemas.Ptr("between_tools"), Effort: schemas.Ptr("max")})
			caller.ResponsesRequest.Params.MaxOutputTokens = schemas.Ptr(16000)
			body := anthropicResponsesWire(t, ctx, hook(t, plugin, ctx, caller).ResponsesRequest)
			assert.Equal(t, tc.thinking, jsonStr(body, "thinking.type"), "%s", body)
			assert.Equal(t, "low", jsonStr(body, "output_config.effort"), "%s", body)
		})
	}
}

// TestEffortPolicyBudgetFitsMaxTokens is review-4 F2: a policy budget is fitted below the effective
// max_tokens and never raises it; when even the 1024 minimum cannot fit, the attempt goes without
// thinking (and one routing log line says so).
func TestEffortPolicyBudgetFitsMaxTokens(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON) // "budget": Haiku medium, thinking_budget 4096
	cases := []struct {
		maxTokens int
		budget    float64 // 0 = no thinking sent
	}{
		{16000, 4096}, // fits as configured
		{4097, 4096},  // just above: unchanged
		{4096, 4095},  // at: max_tokens-1
		{2048, 2047},  // below: max_tokens-1
		{1025, 1024},  // smallest max_tokens that still fits the 1024 minimum
		{1024, 0},     // the minimum cannot fit: no thinking
		{800, 0},
	}
	for _, tc := range cases {
		check := func(t *testing.T, ctx *schemas.BifrostContext, body []byte) {
			assert.EqualValues(t, tc.maxTokens, jsonNum(body, "max_tokens"), "max_tokens is never raised: %s", body)
			if tc.budget == 0 {
				assert.False(t, jsonHas(body, "thinking"), "no thinking when 1024 cannot fit: %s", body)
				found := false
				for _, e := range ctx.GetRoutingEngineLogs() {
					found = found || strings.Contains(e.Message, "thinking dropped for this attempt")
				}
				assert.True(t, found, "one log line for the dropped thinking")
				return
			}
			assert.Equal(t, "enabled", jsonStr(body, "thinking.type"), "%s", body)
			assert.EqualValues(t, tc.budget, jsonNum(body, "thinking.budget_tokens"), "%s", body)
			assert.Less(t, jsonNum(body, "thinking.budget_tokens"), jsonNum(body, "max_tokens"), "%s", body)
		}
		t.Run(fmt.Sprintf("chat max_tokens=%d", tc.maxTokens), func(t *testing.T) {
			caller := chatReq("anthropic", "claude-haiku-4-5", nil)
			caller.ChatRequest.Params.MaxCompletionTokens = schemas.Ptr(tc.maxTokens)
			ctx := effortCtx("budget", true)
			check(t, ctx, anthropicChatWire(t, ctx, hook(t, plugin, ctx, caller).ChatRequest))
		})
		t.Run(fmt.Sprintf("responses max_tokens=%d", tc.maxTokens), func(t *testing.T) {
			caller := responsesReq("anthropic", "claude-haiku-4-5", nil)
			caller.ResponsesRequest.Params.MaxOutputTokens = schemas.Ptr(tc.maxTokens)
			ctx := effortCtx("budget", true)
			check(t, ctx, anthropicResponsesWire(t, ctx, hook(t, plugin, ctx, caller).ResponsesRequest))
		})
	}
}

func TestEffortPolicyBudgetBeatsClientThinkingType(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)

	chat := chatReq("anthropic", "claude-haiku-4-5", nil)
	chat.ChatRequest.Params.Reasoning = &schemas.ChatReasoning{Type: schemas.Ptr("between_tools"), Effort: schemas.Ptr("high")}
	ctx := effortCtx("budget", true)
	body := anthropicChatWire(t, ctx, hook(t, plugin, ctx, chat).ChatRequest)
	assert.Equal(t, "enabled", jsonStr(body, "thinking.type"), "chat: %s", body)
	assert.EqualValues(t, 4096, jsonNum(body, "thinking.budget_tokens"), "chat: %s", body)
	assert.Equal(t, "between_tools", *chat.ChatRequest.Params.Reasoning.Type, "caller unchanged")

	responses := responsesReq("anthropic", "claude-haiku-4-5", &schemas.ResponsesParametersReasoning{Type: schemas.Ptr("between_tools"), Effort: schemas.Ptr("high")})
	responses.ResponsesRequest.Params.MaxOutputTokens = schemas.Ptr(16000)
	ctx = effortCtx("budget", true)
	body = anthropicResponsesWire(t, ctx, hook(t, plugin, ctx, responses).ResponsesRequest)
	assert.Equal(t, "enabled", jsonStr(body, "thinking.type"), "responses: %s", body)
	assert.EqualValues(t, 4096, jsonNum(body, "thinking.budget_tokens"), "responses: %s", body)
}

// anthropicMessagesIngress converts a native Anthropic Messages body the way the /anthropic/v1/messages
// integration does (typed path): it records the caller's native thinking / effort on ctx and
// returns the neutral Responses request the rest of the pipeline sees.
func anthropicMessagesIngress(t *testing.T, ctx *schemas.BifrostContext, body string) *schemas.BifrostResponsesRequest {
	t.Helper()
	var native anthropic.AnthropicMessageRequest
	require.NoError(t, json.Unmarshal([]byte(body), &native))
	req := native.ToBifrostResponsesRequest(ctx)
	require.NotNil(t, req)
	return req
}

// TestEffortPolicyBeatsAnthropicMessagesNativeRestore is review-2 R2. A typed Anthropic Messages
// ingress records the caller's own thinking and effort, and the Anthropic egress restores them
// when the neutral reasoning looks "unchanged" (a nil reasoning counts as unchanged) or when the
// caller sent an effort without thinking. A policy write on the attempt must win over both, and
// must not leak into a later attempt the policy leaves alone.
func TestEffortPolicyBeatsAnthropicMessagesNativeRestore(t *testing.T) {
	policy := `{"version": 1, "enabled": true, "virtual_models": {
	  "omit-sonnet": {"rungs": [{"provider": "anthropic", "model": "claude-sonnet-5-5", "effort": "omit"}]},
	  "low-sonnet":  {"rungs": [{"provider": "anthropic", "model": "claude-sonnet-5-5", "effort": "low"}]}}}`
	plugin := newEffortTestPlugin(t, policy)
	const betweenTools = `{"model": "claude-sonnet-5-5", "max_tokens": 16000, "messages": [{"role": "user", "content": "hi"}],
	  "thinking": {"type": "between_tools"}, "output_config": {"effort": "max"}}`
	const effortOnly = `{"model": "claude-sonnet-5-5", "max_tokens": 16000, "messages": [{"role": "user", "content": "hi"}],
	  "output_config": {"effort": "max"}}`

	attempt := func(virtual, body string) (*schemas.BifrostContext, *schemas.BifrostResponsesRequest) {
		ctx := effortCtx(virtual, false)
		req := anthropicMessagesIngress(t, ctx, body)
		req.Provider = "anthropic"
		out := hook(t, plugin, ctx, &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: req})
		return ctx, out.ResponsesRequest
	}

	t.Run("control: without a policy the caller's thinking is restored", func(t *testing.T) {
		ctx, req := attempt("no-policy", betweenTools)
		body := anthropicResponsesWire(t, ctx, req)
		assert.Equal(t, "between_tools", jsonStr(body, "thinking.type"), "%s", body)
		assert.Equal(t, "max", jsonStr(body, "output_config.effort"), "%s", body)
	})
	t.Run("omit wins over the restored between_tools thinking", func(t *testing.T) {
		ctx, req := attempt("omit-sonnet", betweenTools)
		body := anthropicResponsesWire(t, ctx, req)
		assert.False(t, jsonHas(body, "thinking"), "%s", body)
		assert.False(t, jsonHas(body, "output_config.effort"), "%s", body)
	})
	t.Run("positive effort wins over the caller's recorded effort", func(t *testing.T) {
		ctx, req := attempt("low-sonnet", betweenTools)
		body := anthropicResponsesWire(t, ctx, req)
		assert.Equal(t, "low", jsonStr(body, "output_config.effort"), "the policy effort, not the caller's max: %s", body)
		// The policy owns the effort. The caller's thinking MODE (between_tools, Sonnet 5.5's
		// lowest setting, documented as independent of effort) stays on the neutral request and
		// is converted from there, not restored from the recorded witness. It is cleared only by
		// "omit" and by a fixed thinking_budget (see TestEffortPolicyBudgetBeatsClientThinkingType).
		assert.Equal(t, "between_tools", jsonStr(body, "thinking.type"), "%s", body)
	})
	t.Run("positive effort on a caller with adaptive thinking", func(t *testing.T) {
		ctx, req := attempt("low-sonnet", `{"model": "claude-sonnet-5-5", "max_tokens": 16000, "messages": [{"role": "user", "content": "hi"}],
		  "thinking": {"type": "adaptive"}, "output_config": {"effort": "max"}}`)
		body := anthropicResponsesWire(t, ctx, req)
		assert.Equal(t, "adaptive", jsonStr(body, "thinking.type"), "%s", body)
		assert.Equal(t, "low", jsonStr(body, "output_config.effort"), "%s", body)
	})
	t.Run("positive effort wins over the recorded effort when thinking was omitted", func(t *testing.T) {
		ctx, req := attempt("low-sonnet", effortOnly)
		body := anthropicResponsesWire(t, ctx, req)
		assert.Equal(t, "low", jsonStr(body, "output_config.effort"), "%s", body)
	})
	t.Run("the override does not leak into a later attempt the policy leaves alone", func(t *testing.T) {
		ctx := effortCtx("low-sonnet", false)
		req := anthropicMessagesIngress(t, ctx, betweenTools)
		req.Provider = "anthropic"
		first := hook(t, plugin, ctx, &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: req})
		require.NotSame(t, req, first.ResponsesRequest)
		assert.Equal(t, true, ctx.Value(schemas.BifrostContextKeyReasoningPolicyOverride))
		// Next attempt: a rung the policy does not list (opus), same context, as core does.
		next := *req
		next.Model = "claude-opus-5-5"
		second := hook(t, plugin, ctx, &schemas.BifrostRequest{RequestType: schemas.ResponsesRequest, ResponsesRequest: &next})
		assert.Same(t, &next, second.ResponsesRequest)
		assert.Equal(t, false, ctx.Value(schemas.BifrostContextKeyReasoningPolicyOverride), "reset on the attempt the policy left alone")
	})
}

// --- request shape through the converters (no HTTP) ---

func anthropicBody(t *testing.T, req *schemas.BifrostChatRequest) map[string]any {
	t.Helper()
	ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
	defer cancel()
	converted, err := anthropic.ToAnthropicChatRequest(ctx, req)
	require.NoError(t, err)
	raw, err := json.Marshal(converted)
	require.NoError(t, err)
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	return body
}

// jsonAt walks a dotted path through a serialized JSON object.
func jsonAt(body []byte, path string) (any, bool) {
	var cur any
	if json.Unmarshal(body, &cur) != nil {
		return nil, false
	}
	for _, key := range strings.Split(path, ".") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		if cur, ok = m[key]; !ok {
			return nil, false
		}
	}
	return cur, true
}

func jsonHas(body []byte, path string) bool { _, ok := jsonAt(body, path); return ok }

func jsonStr(body []byte, path string) string {
	v, _ := jsonAt(body, path)
	str, _ := v.(string)
	return str
}

func jsonNum(body []byte, path string) float64 {
	v, _ := jsonAt(body, path)
	n, _ := v.(float64)
	return n
}

// anthropicChatWire builds the FINAL Anthropic Messages body through the production request
// builder (conversion, field strip, native restore, ExtraParams merge), as the provider sends it.
// ExtraParams are merged only when passthrough is on, which is when they can reach the wire.
func anthropicChatWire(t *testing.T, ctx *schemas.BifrostContext, req *schemas.BifrostChatRequest) []byte {
	t.Helper()
	ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, true)
	body, err := anthropic.BuildAnthropicChatRequestBody(ctx, req, anthropic.AnthropicRequestBuildConfig{Provider: schemas.Anthropic})
	require.Nil(t, err)
	return body
}

func anthropicResponsesWire(t *testing.T, ctx *schemas.BifrostContext, req *schemas.BifrostResponsesRequest) []byte {
	t.Helper()
	ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, true)
	body, err := anthropic.BuildAnthropicResponsesRequestBody(ctx, req, anthropic.AnthropicRequestBuildConfig{Provider: schemas.Anthropic})
	require.Nil(t, err)
	return body
}

// openAIChatWire builds the FINAL OpenAI chat body the way HandleOpenAIChatCompletionRequest does
// (converter, marshal, ExtraParams merge with passthrough on).
func openAIChatWire(t *testing.T, ctx *schemas.BifrostContext, req *schemas.BifrostChatRequest) []byte {
	t.Helper()
	ctx.SetValue(schemas.BifrostContextKeyIsCustomProvider, false)
	ctx.SetValue(schemas.BifrostContextKeyBaseProviderType, schemas.OpenAI)
	ctx.SetValue(schemas.BifrostContextKeyPassthroughExtraParams, true)
	body, err := providerUtils.CheckContextAndGetRequestBody(ctx, req, func() (providerUtils.RequestBodyWithExtraParams, error) {
		return openai.ToOpenAIChatRequest(ctx, req), nil
	})
	require.Nil(t, err)
	return body
}

func customOpenAICtx() (*schemas.BifrostContext, context.CancelFunc) {
	ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
	// qwen-kv-router and the chatgpt-* providers are custom providers on an OpenAI base. Core
	// stamps them exactly like this per attempt (bifrost.go: IsCustomProvider = !IsStandardProvider(base),
	// and base openai is standard), so the converter takes the generic OpenAI-compatible branch,
	// which normalizes the effort against the model name.
	ctx.SetValue(schemas.BifrostContextKeyIsCustomProvider, false)
	ctx.SetValue(schemas.BifrostContextKeyBaseProviderType, schemas.OpenAI)
	return ctx, cancel
}

func customOpenAIBody(t *testing.T, req *schemas.BifrostChatRequest) map[string]any {
	t.Helper()
	ctx, cancel := customOpenAICtx()
	defer cancel()
	converted := openai.ToOpenAIChatRequest(ctx, req)
	require.NotNil(t, converted)
	raw, err := json.Marshal(converted)
	require.NoError(t, err)
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	return body
}

func responsesReq(provider schemas.ModelProvider, model string, reasoning *schemas.ResponsesParametersReasoning) *schemas.BifrostRequest {
	return &schemas.BifrostRequest{
		RequestType: schemas.ResponsesRequest,
		ResponsesRequest: &schemas.BifrostResponsesRequest{
			Provider: provider,
			Model:    model,
			Input: []schemas.ResponsesMessage{{
				Role:    schemas.Ptr(schemas.ResponsesInputMessageRoleUser),
				Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("hi")},
			}},
			Params: &schemas.ResponsesParameters{Reasoning: reasoning},
		},
	}
}

func openAIResponsesBody(t *testing.T, req *schemas.BifrostResponsesRequest) map[string]any {
	t.Helper()
	ctx, cancel := customOpenAICtx()
	defer cancel()
	converted := openai.ToOpenAIResponsesRequest(ctx, req)
	require.NotNil(t, converted)
	raw, err := json.Marshal(converted)
	require.NoError(t, err)
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	return body
}

func hookChat(t *testing.T, requested string, provider schemas.ModelProvider, model string, client *string) *schemas.BifrostChatRequest {
	t.Helper()
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	return hook(t, plugin, effortCtx(requested, true), chatReq(provider, model, client)).ChatRequest
}

func TestEffortPolicyAnthropicRequestShape(t *testing.T) {
	t.Run("sonnet 5.5 adaptive with output_config.effort", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "standard", schemas.Anthropic, "claude-sonnet-5-5", schemas.Ptr("low")))
		assert.Equal(t, map[string]any{"type": "adaptive", "display": "summarized"}, body["thinking"])
		assert.Equal(t, "high", body["output_config"].(map[string]any)["effort"])
	})
	t.Run("opus 5.5 translate xhigh", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "heavy", schemas.Anthropic, "claude-opus-5-5", schemas.Ptr("xhigh")))
		assert.Equal(t, "adaptive", body["thinking"].(map[string]any)["type"])
		assert.Equal(t, "xhigh", body["output_config"].(map[string]any)["effort"])
	})
	// Review S1: real token counts with and without a fixed budget.
	t.Run("haiku fixed budget is sent as budget_tokens", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "budget", schemas.Anthropic, "claude-haiku-4-5", nil))
		thinking := body["thinking"].(map[string]any)
		assert.Equal(t, "enabled", thinking["type"])
		assert.EqualValues(t, 4096, thinking["budget_tokens"])
		assert.Nil(t, body["output_config"], "haiku takes no effort parameter")
	})
	t.Run("haiku capped medium without budget derives budget from max_tokens", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "budget", "teamclaude-canary", "claude-haiku-4-5", schemas.Ptr("max")))
		thinking := body["thinking"].(map[string]any)
		assert.Equal(t, "enabled", thinking["type"])
		// GetBudgetTokensFromReasoningEffort("medium", 1024, 16000) = 1024 + 0.425*(16000-1024).
		assert.EqualValues(t, 1024+6364, thinking["budget_tokens"])
	})
	t.Run("haiku none disables thinking", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "fast", schemas.Anthropic, "claude-haiku-4-5", schemas.Ptr("high")))
		assert.Equal(t, map[string]any{"type": "disabled"}, body["thinking"])
	})
}

// TestEffortPolicyOpenAIRequestShape covers the OpenAI-compatible chat wire (qwen-kv-router and
// the ChatGPT LiteLLM groups). Review S4: Qwen off/none are asserted explicitly.
func TestEffortPolicyOpenAIRequestShape(t *testing.T) {
	cases := []struct {
		name, requested string
		provider        schemas.ModelProvider
		model           string
		client          *string
		want            any // nil = field absent
	}{
		{"qwen low", "standard", "qwen-kv-router", "ai-server1-local", schemas.Ptr("xhigh"), "low"},
		{"qwen off is sent as off", "qwen-off", "qwen-kv-router", "ai-server1-local", schemas.Ptr("high"), "off"},
		{"qwen none is sent as none", "qwen-none", "qwen-kv-router", "ai-server1-local", schemas.Ptr("high"), "none"},
		{"qwen omit sends no reasoning_effort", "fast", "qwen-kv-router", "ai-server1-local", schemas.Ptr("xhigh"), nil},
		{"luna default medium", "standard", "chatgpt-xdpnet", "bifrost-chatgpt-gpt-6-luna", nil, "medium"},
		{"astra translate high to medium", "heavy", "chatgpt-xdpnet", "bifrost-chatgpt-gpt-6.2-astra", schemas.Ptr("high"), "medium"},
		// Core normalizes "none" for any "gpt-6" name except gpt-6-sol/gpt-6-luna
		// (core/providers/openai/utils.go defaultCanDisableReasoning), so Terra "none" leaves
		// Bifrost as "low". Pinned here; docs/effort-policy.md tells policy authors.
		{"terra none is normalized to low by core", "fast", "chatgpt-xdpnet", "bifrost-chatgpt-gpt-6.1-terra", nil, "low"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := customOpenAIBody(t, hookChat(t, tc.requested, tc.provider, tc.model, tc.client))
			if tc.want == nil {
				assert.NotContains(t, body, "reasoning_effort")
			} else {
				assert.Equal(t, tc.want, body["reasoning_effort"])
			}
			assert.NotContains(t, body, "reasoning", "the neutral object never reaches the chat wire")
		})
	}
}

// TestEffortPolicyOpenAIResponsesRequestShape covers the Responses wire with the deployed model
// aliases (review S4). The converter normalizes "none" to a positive level for models it thinks
// always reason (core/providers/openai/utils.go defaultCanDisableReasoning: any "gpt-6" name except
// "gpt-6-sol"/"gpt-6-luna"). So "bifrost-chatgpt-gpt-6.1-terra" + "none" leaves Bifrost as "low",
// while "bifrost-chatgpt-gpt-6-luna" keeps "none"; the Chat wire does the same (see
// TestEffortPolicyOpenAIRequestShape). This pins the current behaviour; a catalog override
// (supports_reasoning_disable for the terra alias) would be needed to send "none".
func TestEffortPolicyOpenAIResponsesRequestShape(t *testing.T) {
	policy := `{"version": 1, "enabled": true, "virtual_models": {"r": {"rungs": [
	  {"model": "bifrost-chatgpt-gpt-6.1-terra", "effort": "none"},
	  {"model": "bifrost-chatgpt-gpt-6-luna", "effort": "none"},
	  {"model": "bifrost-chatgpt-gpt-6.2-astra", "effort": "xhigh"},
	  {"model": "bifrost-chatgpt-gpt-6.2-sol", "effort": "max"},
	  {"model": "bifrost-chatgpt-gpt-6.1-terra-low", "effort": "low"}]}}}`
	plugin := newEffortTestPlugin(t, policy)
	for _, tc := range []struct{ model, want string }{
		{"bifrost-chatgpt-gpt-6.1-terra", "low"}, // "none" normalized by the converter, see above
		{"bifrost-chatgpt-gpt-6-luna", "none"},
		{"bifrost-chatgpt-gpt-6.2-astra", "xhigh"},
		{"bifrost-chatgpt-gpt-6.2-sol", "max"},
		{"bifrost-chatgpt-gpt-6.1-terra-low", "low"},
	} {
		for _, stream := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s stream=%t", tc.model, stream), func(t *testing.T) {
				caller := responsesReq("chatgpt-xdpnet", tc.model, &schemas.ResponsesParametersReasoning{Effort: schemas.Ptr("high"), Summary: schemas.Ptr("auto")})
				if stream {
					caller.RequestType = schemas.ResponsesStreamRequest
				}
				out := hook(t, plugin, effortCtx("r", true), caller)
				body := openAIResponsesBody(t, out.ResponsesRequest)
				reasoning := body["reasoning"].(map[string]any)
				assert.Equal(t, tc.want, reasoning["effort"])
				assert.Equal(t, "auto", reasoning["summary"], "other reasoning fields are kept")
				assert.Equal(t, "high", *caller.ResponsesRequest.Params.Reasoning.Effort, "the caller's reasoning is not modified")
			})
		}
	}
}

// TestEffortPolicyGPTFirstHop pins hop 1 (what Bifrost sends to LiteLLM) for every deployed ChatGPT
// alias, on Chat. core/providers/openai/utils.go defaultCanDisableReasoning returns true only for
// names CONTAINING "gpt-6-sol" or "gpt-6-luna"; "bifrost-chatgpt-gpt-6.2-sol" does not contain
// "gpt-6-sol" (the ".2" sits between), so without a catalog override Terra, Astra 6.2 AND Sol 6.2
// turn "none" into "low"; only Luna keeps "none". "off" is not a level core normalizes, so it passes.
func TestEffortPolicyGPTFirstHop(t *testing.T) {
	for _, tc := range []struct{ model, effort, want string }{
		{"bifrost-chatgpt-gpt-6.1-terra", "none", "low"},
		{"bifrost-chatgpt-gpt-6.2-astra", "none", "low"},
		{"bifrost-chatgpt-gpt-6.2-sol", "none", "low"},
		{"bifrost-chatgpt-gpt-6-luna", "none", "none"},
		{"bifrost-chatgpt-gpt-6-luna-none", "none", "none"},
		{"bifrost-chatgpt-gpt-6.1-terra", "off", "off"},
		{"bifrost-chatgpt-gpt-6.1-terra-low", "low", "low"},
		{"bifrost-chatgpt-gpt-6.2-sol", "max", "max"},
	} {
		t.Run(tc.model+" "+tc.effort, func(t *testing.T) {
			plugin := newEffortTestPlugin(t, `{"version": 1, "enabled": true, "virtual_models": {"g": {"rungs": [{"model": "`+tc.model+`", "effort": "`+tc.effort+`"}]}}}`)
			ctx := effortCtx("g", false)
			body := openAIChatWire(t, ctx, hook(t, plugin, ctx, chatReq("chatgpt-xdpnet", tc.model, nil)).ChatRequest)
			assert.Equal(t, tc.want, jsonStr(body, "reasoning_effort"), "%s", body)
		})
	}
}

// TestEffortPolicyLiteLLMChatGPTTable documents hop 2: what LiteLLM sends to ChatGPT for the value
// Bifrost sent (ai-terminal-config litellm/chatgpt_instructions.py translate_effort, commit 786b2b8).
// This is a COPY of that translator's logic, not an import (the file is Python in another repo).
// The same table was produced by running the real module offline with litellm stubbed; the result
// is recorded in docs/effort-policy.md. If the Python file changes, this copy goes stale silently.
func TestEffortPolicyLiteLLMChatGPTTable(t *testing.T) {
	codex := map[string]string{"minimal": "low", "low": "low", "medium": "medium", "high": "high", "xhigh": "xhigh", "max": "max"}
	noNone := []string{"gpt-6.2-astra", "gpt-6.2-sol"}
	litellm := func(upstreamModel, effort string) string {
		out, ok := codex[effort]
		if effort == "none" {
			for _, m := range noNone {
				if strings.Contains(upstreamModel, m) {
					return "<model default>"
				}
			}
			return "none"
		}
		if !ok {
			return "<model default>"
		}
		return out
	}
	table := []struct{ upstream, effort, want string }{
		{"chatgpt/gpt-6.1-terra", "none", "none"},
		{"chatgpt/gpt-6-luna", "none", "none"},
		{"chatgpt/gpt-6.2-astra", "none", "<model default>"},
		{"chatgpt/gpt-6.2-sol", "none", "<model default>"},
		{"chatgpt/gpt-6.2-sol", "minimal", "low"},
		{"chatgpt/gpt-6.2-astra", "max", "max"},
		{"chatgpt/gpt-6.1-terra", "off", "<model default>"},
		{"chatgpt/gpt-6.1-terra", "low", "low"},
	}
	for _, row := range table {
		assert.Equal(t, row.want, litellm(row.upstream, row.effort), "%s %s", row.upstream, row.effort)
	}
}

// --- real core with fake providers ---

// effortTestAccount serves provider configs pointing at local httptest servers. Nothing leaves the
// process: no TeamClaude, Anthropic, OpenAI or local model is contacted.
type effortTestAccount struct {
	configs map[schemas.ModelProvider]*schemas.ProviderConfig
}

func (a *effortTestAccount) add(provider schemas.ModelProvider, baseURL string, base schemas.ModelProvider) {
	cfg := &schemas.ProviderConfig{
		NetworkConfig: schemas.NetworkConfig{
			BaseURL:                        baseURL,
			DefaultRequestTimeoutInSeconds: 30,
			MaxRetries:                     0,
		},
		ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: 1, BufferSize: 4},
	}
	if base != "" {
		cfg.CustomProviderConfig = &schemas.CustomProviderConfig{BaseProviderType: base}
	}
	a.configs[provider] = cfg
}

func (a *effortTestAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	out := make([]schemas.ModelProvider, 0, len(a.configs))
	for p := range a.configs {
		out = append(out, p)
	}
	return out, nil
}

func (a *effortTestAccount) GetKeysForProvider(_ context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
	return []schemas.Key{{ID: string(p) + "-key", Value: *schemas.NewSecretVar("sk-test-" + string(p)), Models: schemas.WhiteList{"*"}, Weight: 1}}, nil
}

func (a *effortTestAccount) GetConfigForProvider(p schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	if cfg, ok := a.configs[p]; ok {
		c := *cfg
		return &c, nil
	}
	return nil, fmt.Errorf("provider %s not configured", p)
}

// bodyRecorder stores the outgoing body each fake provider received, in order.
type bodyRecorder struct {
	mu     sync.Mutex
	bodies []recordedBody
}

type recordedBody struct {
	provider string
	body     map[string]any
}

// server starts a fake provider. fail answers 500; otherwise it answers an OpenAI-shaped
// completion (streamed when the body asked for a stream), or the agent-loop tool call when
// toolTurn is set and the body has no tool result yet.
func (r *bodyRecorder) server(t *testing.T, provider string, fail, toolTurn bool) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		r.mu.Lock()
		r.bodies = append(r.bodies, recordedBody{provider: provider, body: body})
		r.mu.Unlock()
		if fail {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `{"error":{"message":"fake upstream down","type":"server_error"}}`)
			return
		}
		if stream, _ := body["stream"].(bool); stream {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"}}]}\n\n")
			fmt.Fprint(w, "data: {\"id\":\"c1\",\"object\":\"chat.completion.chunk\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
			fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if toolTurn && !strings.Contains(string(raw), `"role":"tool"`) {
			fmt.Fprint(w, `{"id":"c1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"","tool_calls":[{"id":"call-1","type":"function","function":{"name":"bifrostInternal-echo","arguments":"{\"message\":\"hi\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
			return
		}
		fmt.Fprint(w, `{"id":"c1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func (r *bodyRecorder) snapshot() []recordedBody {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]recordedBody(nil), r.bodies...)
}

func standardRuleStore(t *testing.T) rules.Store {
	t.Helper()
	store, err := rules.NewLocalStore(context.Background(), rules.NewMockLogger(), nil)
	require.NoError(t, err)
	require.NoError(t, store.UpsertRule(context.Background(), &configstoreTables.TableRoutingRule{
		ID:            "opencode-standard",
		Name:          "opencode-standard",
		CelExpression: "model == 'standard'",
		Targets: []configstoreTables.TableRoutingTarget{
			{Provider: bifrost.Ptr("qwen-kv-router"), Model: bifrost.Ptr("ai-server1-local"), Weight: 1.0},
		},
		ParsedFallbacks: []configstoreTables.RoutingFallback{
			{Fallback: schemas.Fallback{Provider: schemas.Anthropic, Model: "claude-sonnet-5-5"}},
			{Fallback: schemas.Fallback{Provider: "chatgpt-pessoal", Model: "bifrost-chatgpt-gpt-6-luna"}},
		},
		Enabled: bifrost.Ptr(true),
		Scope:   "global",
	}))
	return store
}

// TestEffortPolicyAcrossRealFallbackChain runs the real routing plugin inside a real Bifrost core:
// a routing rule picks the chain for "standard", every rung but the last fails, and each fake
// provider records the body it received. Each attempt must carry its own effort, and the caller's
// objects (Reasoning, ExtraParams) must be the same after the chain as before.
func TestEffortPolicyAcrossRealFallbackChain(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			rec := &bodyRecorder{}
			account := &effortTestAccount{configs: map[schemas.ModelProvider]*schemas.ProviderConfig{}}
			account.add("qwen-kv-router", rec.server(t, "qwen-kv-router", true, false), schemas.OpenAI)
			account.add(schemas.Anthropic, rec.server(t, "anthropic", true, false), "")
			account.add("chatgpt-pessoal", rec.server(t, "chatgpt-pessoal", false, false), schemas.OpenAI)

			plugin, err := InitFromStore(context.Background(), nil, rules.NewMockLogger(), nil, standardRuleStore(t), NewMockGovernance())
			require.NoError(t, err)
			plugin.setEffortPolicy(mustParseEffortPolicy(t, testEffortPolicyJSON))

			client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
				Account:    account,
				Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
				LLMPlugins: []schemas.LLMPlugin{plugin},
			})
			require.NoError(t, err)
			t.Cleanup(client.Shutdown)

			ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(30*time.Second))
			ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, map[string]string{"x-ait-effort-policy": "1"})
			clientReasoning := &schemas.ChatReasoning{Effort: schemas.Ptr("xhigh")}
			extra := map[string]any{"top_k": 40}
			req := &schemas.BifrostChatRequest{
				Provider: "qwen-kv-router",
				Model:    "standard",
				Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
				Params:   &schemas.ChatParameters{MaxCompletionTokens: schemas.Ptr(16000), Reasoning: clientReasoning, ExtraParams: extra},
			}

			if stream {
				ch, bErr := client.ChatCompletionStreamRequest(ctx, req)
				require.Nil(t, bErr, "stream setup: %v", bErr)
				var content strings.Builder
				for chunk := range ch {
					require.Nil(t, chunk.BifrostError)
					if chunk.BifrostChatResponse != nil {
						for _, c := range chunk.BifrostChatResponse.Choices {
							if c.ChatStreamResponseChoice != nil && c.ChatStreamResponseChoice.Delta != nil && c.ChatStreamResponseChoice.Delta.Content != nil {
								content.WriteString(*c.ChatStreamResponseChoice.Delta.Content)
							}
						}
					}
				}
				assert.Equal(t, "hello", content.String())
			} else {
				resp, bErr := client.ChatCompletionRequest(ctx, req)
				require.Nil(t, bErr, "request: %v", bErr)
				require.NotNil(t, resp)
			}

			got := rec.snapshot()
			providers := make([]string, len(got))
			for i, b := range got {
				providers[i] = b.provider
			}
			require.Equal(t, []string{"qwen-kv-router", "anthropic", "chatgpt-pessoal"}, providers)

			// Primary Qwen: reasoning_effort low (the client's xhigh is ignored).
			assert.Equal(t, "low", got[0].body["reasoning_effort"])
			assert.Equal(t, "ai-server1-local", got[0].body["model"])
			// Fallback Claude Sonnet 5.5: adaptive thinking plus output_config.effort high.
			outputConfig, _ := got[1].body["output_config"].(map[string]any)
			require.NotNil(t, outputConfig, "anthropic body: %v", got[1].body)
			assert.Equal(t, "high", outputConfig["effort"])
			thinking, _ := got[1].body["thinking"].(map[string]any)
			require.NotNil(t, thinking)
			assert.Equal(t, "adaptive", thinking["type"])
			// Fallback GPT Luna: the default_level medium, not the Claude value.
			assert.Equal(t, "medium", got[2].body["reasoning_effort"])
			assert.Equal(t, "bifrost-chatgpt-gpt-6-luna", got[2].body["model"])

			assert.Equal(t, "xhigh", *clientReasoning.Effort, "the caller's Reasoning object is never modified")
			assert.Equal(t, map[string]any{"top_k": 40}, extra, "the caller's ExtraParams survive the Anthropic attempt")

			var policyLogs []string
			for _, entry := range ctx.GetRoutingEngineLogs() {
				if strings.HasPrefix(entry.Message, "effort-policy: ") {
					policyLogs = append(policyLogs, entry.Message)
				}
			}
			require.Len(t, policyLogs, 3, "one log per attempt: %v", policyLogs)
		})
	}
}

// TestEffortPolicyAppliesOnAgentContinuation is the review S6 regression: an MCP agent loop's
// second turn goes through continueOnServedRoute, which re-enters tryRequest on the route that
// served turn 1 without running the fallback chain again. The hook must apply there too, with
// the rung that served turn 1.
func TestEffortPolicyAppliesOnAgentContinuation(t *testing.T) {
	rec := &bodyRecorder{}
	account := &effortTestAccount{configs: map[schemas.ModelProvider]*schemas.ProviderConfig{}}
	account.add("qwen-kv-router", rec.server(t, "qwen-kv-router", true, false), schemas.OpenAI)
	account.add(schemas.Anthropic, rec.server(t, "anthropic", true, false), "")
	account.add("chatgpt-pessoal", rec.server(t, "chatgpt-pessoal", false, true), schemas.OpenAI)

	plugin, err := InitFromStore(context.Background(), nil, rules.NewMockLogger(), nil, standardRuleStore(t), NewMockGovernance())
	require.NoError(t, err)
	plugin.setEffortPolicy(mustParseEffortPolicy(t, testEffortPolicyJSON))

	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account:    account,
		Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
		LLMPlugins: []schemas.LLMPlugin{plugin},
		MCPConfig:  &schemas.MCPConfig{},
	})
	require.NoError(t, err)
	t.Cleanup(client.Shutdown)
	echo := schemas.ChatTool{Type: schemas.ChatToolTypeFunction, Function: &schemas.ChatToolFunction{
		Name:       "echo",
		Parameters: &schemas.ToolFunctionParameters{Type: "object", Properties: schemas.NewOrderedMapFromPairs(schemas.KV("message", map[string]interface{}{"type": "string"}))},
	}}
	require.NoError(t, client.RegisterMCPTool("echo", "Echoes the message", func(args any) (string, error) { return "echoed", nil }, echo))
	for _, state := range client.MCPManager.GetClients() {
		if state.ExecutionConfig.ID == "bifrostInternal" {
			state.ExecutionConfig.ToolsToAutoExecute = []string{"*"}
			require.NoError(t, client.MCPManager.UpdateClient(state.ExecutionConfig.ID, state.ExecutionConfig))
		}
	}

	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(30*time.Second))
	ctx.SetValue(schemas.BifrostContextKeyRequestHeaders, map[string]string{"x-ait-effort-policy": "1"})
	resp, bErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
		Provider: "qwen-kv-router",
		Model:    "standard",
		Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("echo hi")}}},
		Params:   &schemas.ChatParameters{Reasoning: &schemas.ChatReasoning{Effort: schemas.Ptr("xhigh")}},
	})
	require.Nil(t, bErr, "request: %v", bErr)
	require.NotNil(t, resp)

	got := rec.snapshot()
	providers := make([]string, len(got))
	for i, b := range got {
		providers[i] = b.provider
	}
	require.Equal(t, []string{"qwen-kv-router", "anthropic", "chatgpt-pessoal", "chatgpt-pessoal"}, providers,
		"turn 2 stays on the fallback that served turn 1")
	assert.Equal(t, "medium", got[2].body["reasoning_effort"], "turn 1")
	assert.Equal(t, "medium", got[3].body["reasoning_effort"], "turn 2 (continuation)")
}

// --- standalone check against the deployed routing chains (review S5) ---

// TestEffortPolicyAgainstRoutingExport compares a policy with the resolved routing chains of a
// routing export (ai-terminal-config bifrost/routing-export.json, twins included). It runs only
// when both paths are given, so the unit suite needs no external file:
//
//	EFFORT_POLICY_CHECK_POLICY=<policy.json> EFFORT_POLICY_CHECK_EXPORT=<routing-export.json> \
//	  go test ./plugins/routing/ -run TestEffortPolicyAgainstRoutingExport -v
//
// It reports, per virtual model in the policy: rungs that match no rung of any chain for that
// model (dead entries), chain rungs the policy does not cover (pass-through), and chains that put
// two models of one logical provider in the same chain.
func TestEffortPolicyAgainstRoutingExport(t *testing.T) {
	policyPath, exportPath := os.Getenv("EFFORT_POLICY_CHECK_POLICY"), os.Getenv("EFFORT_POLICY_CHECK_EXPORT")
	if policyPath == "" || exportPath == "" {
		t.Skip("set EFFORT_POLICY_CHECK_POLICY and EFFORT_POLICY_CHECK_EXPORT to run")
	}
	policy, err := LoadEffortPolicy(policyPath)
	require.NoError(t, err)
	raw, err := os.ReadFile(exportPath)
	require.NoError(t, err)
	problems := checkPolicyAgainstExport(t, policy, raw)
	for _, p := range problems {
		t.Error(p)
	}
	t.Logf("%d problem(s)", len(problems))
}

type exportRule struct {
	Name          string   `json:"name"`
	Enabled       bool     `json:"enabled"`
	CelExpression string   `json:"cel_expression"`
	Fallbacks     []string `json:"fallbacks"`
	Targets       []struct {
		Provider string `json:"provider"`
		Model    string `json:"model"`
	} `json:"targets"`
}

// checkPolicyAgainstExport returns one message per problem. The virtual model of a rule is read
// from its CEL expression "model == '<name>'" (the shape every opencode-* rule uses). The
// one-model-per-provider rule is checked per virtual model ACROSS all its rules (the base rule and
// its -cloud / -local twins), because they are one virtual model to the policy.
func checkPolicyAgainstExport(t *testing.T, policy *EffortPolicy, raw []byte) []string {
	t.Helper()
	var export struct {
		Rules []exportRule `json:"rules"`
	}
	require.NoError(t, json.Unmarshal(raw, &export))
	chains := map[string][][2]string{} // virtual model -> rungs of all its rules (provider, model)
	var problems []string
	for _, rule := range export.Rules {
		if !rule.Enabled {
			continue
		}
		name, ok := virtualModelOfCEL(rule.CelExpression)
		if !ok {
			continue
		}
		for _, target := range rule.Targets {
			chains[name] = append(chains[name], [2]string{target.Provider, target.Model})
		}
		for _, fb := range rule.Fallbacks {
			provider, model, _ := strings.Cut(fb, "/")
			chains[name] = append(chains[name], [2]string{provider, model})
		}
	}
	for name, chain := range chains {
		if _, inPolicy := policy.VirtualModels[name]; !inPolicy {
			continue
		}
		models := map[string]string{}
		for _, r := range chain {
			logical := policy.logicalProvider(r[0])
			if other, ok := models[logical]; ok && other != r[1] {
				problems = append(problems, fmt.Sprintf("virtual model %s: provider %s has two models (%s, %s) across its rules", name, logical, other, r[1]))
				continue
			}
			models[logical] = r[1]
		}
	}
	for name, vm := range policy.VirtualModels {
		chain, ok := chains[name]
		if !ok {
			problems = append(problems, fmt.Sprintf("virtual model %s: no routing rule matches it", name))
			continue
		}
		for _, rung := range vm.Rungs {
			found := false
			for _, r := range chain {
				if r[1] == rung.Model && (rung.Provider == "" || rung.Provider == r[0]) {
					found = true
					break
				}
			}
			if !found {
				problems = append(problems, fmt.Sprintf("virtual model %s: rung %s/%s is in no chain (dead entry)", name, rung.Provider, rung.Model))
			}
		}
		for _, r := range chain {
			if vm.findRung(schemas.ModelProvider(r[0]), r[1]) == nil {
				problems = append(problems, fmt.Sprintf("virtual model %s: chain rung %s/%s has no policy entry (pass-through)", name, r[0], r[1]))
			}
		}
	}
	// A virtual model and its twins repeat the same rungs: report each message once.
	seenProblem := map[string]bool{}
	unique := problems[:0]
	for _, p := range problems {
		if !seenProblem[p] {
			seenProblem[p] = true
			unique = append(unique, p)
		}
	}
	return unique
}

// virtualModelOfCEL reads "<name>" out of a CEL expression containing "model == '<name>'". A
// missing or unterminated quote is not a match.
func virtualModelOfCEL(cel string) (string, bool) {
	const prefix = "model == '"
	i := strings.Index(cel, prefix)
	if i < 0 {
		return "", false
	}
	rest := cel[i+len(prefix):]
	end := strings.IndexByte(rest, '\'')
	if end <= 0 {
		return "", false
	}
	return rest[:end], true
}

// TestCheckPolicyAgainstExportAcrossTwins: each rule alone has one model per provider, but the
// -cloud twin uses a different Claude model than the base rule. To the policy they are the same
// virtual model, so this is two models on one provider.
func TestCheckPolicyAgainstExportAcrossTwins(t *testing.T) {
	export := []byte(`{"rules": [
	  {"name": "opencode-review", "enabled": true, "cel_expression": "model == 'review'",
	   "targets": [{"provider": "chatgpt-xdpnet", "model": "astra"}], "fallbacks": ["teamclaude-canary/claude-opus-5-5"]},
	  {"name": "opencode-review-cloud", "enabled": true, "cel_expression": "model == 'review' && 'x-ait-mode' in headers && headers['x-ait-mode'] == 'cloud'",
	   "targets": [{"provider": "chatgpt-pessoal", "model": "astra"}], "fallbacks": ["teamclaude-canary/claude-sonnet-5-5"]},
	  {"name": "broken", "enabled": true, "cel_expression": "model == 'review", "targets": [{"provider": "x", "model": "y"}]},
	  {"name": "empty", "enabled": true, "cel_expression": "model == ''", "targets": [{"provider": "x", "model": "y"}]}]}`)
	policy := mustParseEffortPolicy(t, `{"version": 1, "enabled": true,
	  "provider_aliases": {"chatgpt-xdpnet": "chatgpt", "chatgpt-pessoal": "chatgpt"},
	  "virtual_models": {"review": {"rungs": [{"model": "astra", "effort": "high"},
	    {"provider": "teamclaude-canary", "model": "claude-opus-5-5", "effort": "xhigh"}]}}}`)
	problems := checkPolicyAgainstExport(t, policy, export)
	assert.Contains(t, problems, "virtual model review: provider teamclaude-canary has two models (claude-opus-5-5, claude-sonnet-5-5) across its rules")
	assert.Contains(t, problems, "virtual model review: chain rung teamclaude-canary/claude-sonnet-5-5 has no policy entry (pass-through)")
	for _, p := range problems {
		assert.NotContains(t, p, "x/y", "rules with an unterminated or empty model quote are ignored")
	}

	for cel, want := range map[string]string{"model == 'a'": "a", "model == 'a' && x": "a", "model == 'a": "", "model == ''": "", "x": ""} {
		got, ok := virtualModelOfCEL(cel)
		assert.Equal(t, want, got, cel)
		assert.Equal(t, want != "", ok, cel)
	}
}

func TestCheckPolicyAgainstExport(t *testing.T) {
	export := []byte(`{"rules": [
	  {"name": "opencode-standard", "enabled": true, "cel_expression": "model == 'standard'",
	   "targets": [{"provider": "qwen-kv-router", "model": "ai-server1-local"}],
	   "fallbacks": ["teamclaude-canary/claude-sonnet-5-5", "chatgpt-xdpnet/terra", "chatgpt-pessoal/terra", "teamclaude-canary/claude-haiku-4-5"]},
	  {"name": "opencode-standard-local", "enabled": true, "cel_expression": "model == 'standard' && headers['x-ait-mode'] == 'local'",
	   "targets": [{"provider": "qwen-kv-router", "model": "ai-server1-local"}]}]}`)
	policy := mustParseEffortPolicy(t, `{"version": 1, "enabled": true,
	  "provider_aliases": {"chatgpt-xdpnet": "chatgpt", "chatgpt-pessoal": "chatgpt"},
	  "virtual_models": {
	    "standard": {"rungs": [{"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "low"},
	      {"provider": "teamclaude-canary", "model": "claude-sonnet-5-5", "effort": "high"},
	      {"model": "terra", "effort": "medium"}, {"model": "luna", "effort": "low"}]},
	    "ghost": {"rungs": []}}}`)
	problems := checkPolicyAgainstExport(t, policy, export)
	assert.ElementsMatch(t, []string{
		"virtual model standard: provider teamclaude-canary has two models (claude-sonnet-5-5, claude-haiku-4-5) across its rules",
		"virtual model standard: rung /luna is in no chain (dead entry)",
		"virtual model standard: chain rung teamclaude-canary/claude-haiku-4-5 has no policy entry (pass-through)",
		"virtual model ghost: no routing rule matches it",
	}, problems)
}
