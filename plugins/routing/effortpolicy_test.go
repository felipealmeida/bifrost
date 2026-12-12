package routing

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/plugins/routing/rules"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testEffortPolicyJSON is the policy the unit and fallback tests share. "standard" has a skipped
// rung and a capped rung; "heavy" translates the client level; "fast" omits the effort on one rung.
const testEffortPolicyJSON = `{
  "version": 1,
  "enabled": true,
  "gate_header": "X-AIT-Effort-Policy",
  "virtual_models": {
    "standard": {
      "client": "ignore",
      "default_level": "medium",
      "rungs": [
        {"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "low"},
        {"provider": "anthropic", "model": "claude-sonnet-5-5", "effort": "high"},
        {"provider": "chatgpt-xdpnet", "model": "bifrost-chatgpt-gpt-6.1-terra", "skip": true},
        {"model": "bifrost-chatgpt-gpt-6-luna"},
        {"provider": "anthropic", "model": "claude-haiku-4-5", "effort": "xhigh", "cap": "medium", "thinking_budget": 4096}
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
        {"provider": "qwen-kv-router", "model": "ai-server1-local", "effort": "omit"}
      ]
    },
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
		policy, err := ParseEffortPolicy([]byte(policyJSON))
		require.NoError(t, err)
		plugin.SetEffortPolicy(policy)
	}
	return plugin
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

func TestParseEffortPolicy(t *testing.T) {
	policy, err := ParseEffortPolicy([]byte(testEffortPolicyJSON))
	require.NoError(t, err)
	assert.True(t, policy.Enabled)
	assert.Equal(t, "x-ait-effort-policy", policy.GateHeader, "the gate header is matched lowercased")
	assert.Len(t, policy.VirtualModels, 4)

	for name, bad := range map[string]string{
		"not json":       `{`,
		"version":        `{"version": 2, "enabled": true}`,
		"unknown field":  `{"version": 1, "enabled": true, "virtual_modelz": {}}`,
		"client":         `{"version": 1, "virtual_models": {"a": {"client": "maybe", "rungs": []}}}`,
		"missing model":  `{"version": 1, "virtual_models": {"a": {"rungs": [{"provider": "p"}]}}}`,
		"duplicate rung": `{"version": 1, "virtual_models": {"a": {"rungs": [{"model": "m"}, {"model": "m"}]}}}`,
		"cap":            `{"version": 1, "virtual_models": {"a": {"rungs": [{"model": "m", "cap": "huge"}]}}}`,
		"budget":         `{"version": 1, "virtual_models": {"a": {"rungs": [{"model": "m", "thinking_budget": 0}]}}}`,
		"null entry":     `{"version": 1, "virtual_models": {"a": null}}`,
	} {
		_, err := ParseEffortPolicy([]byte(bad))
		assert.Error(t, err, name)
	}
}

func TestLoadEffortPolicyFromEnv(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, "good.json")
	require.NoError(t, os.WriteFile(good, []byte(testEffortPolicyJSON), 0o600))
	bad := filepath.Join(dir, "bad.json")
	require.NoError(t, os.WriteFile(bad, []byte(`{"version": 1, "enabled": tru`), 0o600))

	t.Setenv(EffortPolicyEnvVar, "")
	assert.Nil(t, loadEffortPolicyFromEnv(rules.NewMockLogger()), "no variable: feature off")

	t.Setenv(EffortPolicyEnvVar, good)
	assert.NotNil(t, loadEffortPolicyFromEnv(rules.NewMockLogger()))

	for _, path := range []string{bad, filepath.Join(dir, "missing.json")} {
		t.Setenv(EffortPolicyEnvVar, path)
		logger := &countingLogger{MockLogger: rules.NewMockLogger()}
		assert.Nil(t, loadEffortPolicyFromEnv(logger), "a bad file is pass-through, not a crash")
		assert.Equal(t, 1, logger.errors, "a bad file is one log line")
	}

	// The plugin itself still starts with a bad file and passes requests through.
	t.Setenv(EffortPolicyEnvVar, bad)
	plugin := newEffortTestPlugin(t, "")
	req := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("high"))
	out, sc, err := plugin.PreLLMHook(effortCtx("standard", true), req)
	require.NoError(t, err)
	assert.Nil(t, sc)
	assert.Same(t, req, out)
}

type countingLogger struct {
	*rules.MockLogger
	errors int
}

func (l *countingLogger) Error(format string, args ...interface{}) {
	l.errors++
	l.MockLogger.Error(format, args...)
}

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
		{name: "cap lowers only that rung, budget set", requested: "standard", gate: true, provider: "anthropic", model: "claude-haiku-4-5", want: "medium", budget: schemas.Ptr(4096)},
		{name: "twins share the policy (provider-prefixed requested model)", requested: "router/standard", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", want: "low"},
		{name: "translate uses client level", requested: "heavy", gate: true, provider: "anthropic", model: "claude-opus-5-5", client: xhigh, want: "xhigh"},
		{name: "translate maps client level per rung", requested: "heavy", gate: true, provider: "chatgpt-xdpnet", model: "bifrost-chatgpt-gpt-6.2-astra", client: xhigh, want: "high"},
		{name: "translate default level when client sends nothing", requested: "heavy", gate: true, provider: "chatgpt-xdpnet", model: "bifrost-chatgpt-gpt-6.2-astra", want: "medium"},
		{name: "none is written as none", requested: "fast", gate: true, provider: "anthropic", model: "claude-haiku-4-5", client: high, want: "none"},
		{name: "omit removes the reasoning field", requested: "fast", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, want: "<unset>"},
		{name: "gate header missing: pass-through", requested: "standard", gate: false, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
		{name: "unknown virtual model: pass-through", requested: "writing", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
		{name: "unknown rung: pass-through", requested: "standard", gate: true, provider: "anthropic", model: "claude-opus-5-5", client: high, same: true},
		{name: "virtual model disabled: pass-through", requested: "off", gate: true, provider: "qwen-kv-router", model: "ai-server1-local", client: high, same: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := chatReq(tc.provider, tc.model, tc.client)
			ctx := effortCtx(tc.requested, tc.gate)
			out, sc, err := plugin.PreLLMHook(ctx, req)
			require.NoError(t, err)
			require.Nil(t, sc)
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
			}
			logs := ctx.GetRoutingEngineLogs()
			require.NotEmpty(t, logs)
			assert.Contains(t, logs[len(logs)-1].Message, "effort-policy: ")
		})
	}
}

func TestEffortPolicySkipRung(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	req := chatReq("chatgpt-xdpnet", "bifrost-chatgpt-gpt-6.1-terra", nil)
	out, sc, err := plugin.PreLLMHook(effortCtx("standard", true), req)
	require.NoError(t, err)
	assert.Same(t, req, out)
	require.NotNil(t, sc)
	require.NotNil(t, sc.Error)
	assert.Nil(t, sc.Error.AllowFallbacks, "nil AllowFallbacks lets core try the next rung")
	assert.Equal(t, EffortPolicySkipErrorType, *sc.Error.Error.Type)
	assert.True(t, strings.HasPrefix(sc.Error.Error.Message, "effort-policy: "))
}

func TestEffortPolicyDisabledAndNil(t *testing.T) {
	disabled := strings.Replace(testEffortPolicyJSON, `"enabled": true,`, `"enabled": false,`, 1)
	for name, plugin := range map[string]*RoutingPlugin{
		"enabled false": newEffortTestPlugin(t, disabled),
		"no policy":     newEffortTestPlugin(t, ""),
	} {
		req := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("high"))
		out, sc, err := plugin.PreLLMHook(effortCtx("standard", true), req)
		require.NoError(t, err, name)
		assert.Nil(t, sc, name)
		assert.Same(t, req, out, name)
	}
}

func TestEffortPolicyResponsesRequest(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	original := &schemas.ResponsesParametersReasoning{Effort: schemas.Ptr("high"), Summary: schemas.Ptr("auto")}
	req := &schemas.BifrostRequest{
		RequestType: schemas.ResponsesRequest,
		ResponsesRequest: &schemas.BifrostResponsesRequest{
			Provider: "qwen-kv-router", Model: "ai-server1-local",
			Params: &schemas.ResponsesParameters{Reasoning: original},
		},
	}
	out, sc, err := plugin.PreLLMHook(effortCtx("standard", true), req)
	require.NoError(t, err)
	require.Nil(t, sc)
	assert.Equal(t, "low", *out.ResponsesRequest.Params.Reasoning.Effort)
	assert.Equal(t, "auto", *out.ResponsesRequest.Params.Reasoning.Summary, "other reasoning fields are kept")
	assert.Equal(t, "high", *original.Effort, "the incoming Responses reasoning is not modified")
}

func TestEffortPolicyLargePayloadPassesThrough(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	ctx := effortCtx("standard", true)
	ctx.SetValue(schemas.BifrostContextKeyLargePayloadMode, true)
	req := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("high"))
	out, sc, err := plugin.PreLLMHook(ctx, req)
	require.NoError(t, err)
	assert.Nil(t, sc)
	assert.Same(t, req, out)
}

// TestEffortPolicyCloneIsolation reproduces how core builds attempts: prepareFallbackRequest copies
// the outer request and the inner ChatRequest, so Params and Params.Reasoning are shared by the
// primary and every fallback. The hook must never write into them.
func TestEffortPolicyCloneIsolation(t *testing.T) {
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	ctx := effortCtx("standard", true)

	primary := chatReq("qwen-kv-router", "ai-server1-local", schemas.Ptr("xhigh"))
	sharedParams := primary.ChatRequest.Params
	sharedReasoning := sharedParams.Reasoning

	fallbackLike := func(provider schemas.ModelProvider, model string) *schemas.BifrostRequest {
		copied := *primary
		inner := *primary.ChatRequest
		inner.Provider, inner.Model = provider, model
		copied.ChatRequest = &inner
		return &copied
	}

	outPrimary, _, _ := plugin.PreLLMHook(ctx, primary)
	fb1 := fallbackLike("anthropic", "claude-sonnet-5-5")
	require.Same(t, sharedReasoning, fb1.ChatRequest.Params.Reasoning, "precondition: core shares Reasoning")
	outFb1, _, _ := plugin.PreLLMHook(ctx, fb1)
	fb2 := fallbackLike("chatgpt-pessoal", "bifrost-chatgpt-gpt-6-luna")
	outFb2, _, _ := plugin.PreLLMHook(ctx, fb2)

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
}

// TestEffortPolicyExampleFileParses keeps docs/effort-policy.example.json valid.
func TestEffortPolicyExampleFileParses(t *testing.T) {
	policy, err := LoadEffortPolicy(filepath.Join("..", "..", "docs", "effort-policy.example.json"))
	require.NoError(t, err)
	assert.Len(t, policy.VirtualModels, 3)
}
