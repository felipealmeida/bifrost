package routing

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/maximhq/bifrost/core/providers/anthropic"
	"github.com/maximhq/bifrost/core/providers/openai"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests run the hook output through the provider converters and assert the outgoing body
// only. No HTTP request is made.

func hookChat(t *testing.T, requested string, provider schemas.ModelProvider, model string, client *string) *schemas.BifrostChatRequest {
	t.Helper()
	plugin := newEffortTestPlugin(t, testEffortPolicyJSON)
	out, sc, err := plugin.PreLLMHook(effortCtx(requested, true), chatReq(provider, model, client))
	require.NoError(t, err)
	require.Nil(t, sc)
	return out.ChatRequest
}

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

func customOpenAIBody(t *testing.T, req *schemas.BifrostChatRequest) map[string]any {
	t.Helper()
	ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
	defer cancel()
	// qwen-kv-router and the chatgpt-* providers are custom providers on an OpenAI base.
	ctx.SetValue(schemas.BifrostContextKeyIsCustomProvider, true)
	converted := openai.ToOpenAIChatRequest(ctx, req)
	require.NotNil(t, converted)
	raw, err := json.Marshal(converted)
	require.NoError(t, err)
	var body map[string]any
	require.NoError(t, json.Unmarshal(raw, &body))
	return body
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
	t.Run("haiku capped with thinking budget", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "standard", schemas.Anthropic, "claude-haiku-4-5", nil))
		thinking := body["thinking"].(map[string]any)
		assert.Equal(t, "enabled", thinking["type"])
		assert.EqualValues(t, 4096, thinking["budget_tokens"])
		assert.Nil(t, body["output_config"], "haiku takes no effort parameter")
	})
	t.Run("haiku none disables thinking", func(t *testing.T) {
		body := anthropicBody(t, hookChat(t, "fast", schemas.Anthropic, "claude-haiku-4-5", schemas.Ptr("high")))
		assert.Equal(t, map[string]any{"type": "disabled"}, body["thinking"])
	})
}

func TestEffortPolicyOpenAIRequestShape(t *testing.T) {
	t.Run("qwen low", func(t *testing.T) {
		body := customOpenAIBody(t, hookChat(t, "standard", "qwen-kv-router", "ai-server1-local", schemas.Ptr("xhigh")))
		assert.Equal(t, "low", body["reasoning_effort"])
		assert.NotContains(t, body, "reasoning")
	})
	t.Run("qwen omit sends no reasoning_effort", func(t *testing.T) {
		body := customOpenAIBody(t, hookChat(t, "fast", "qwen-kv-router", "ai-server1-local", schemas.Ptr("xhigh")))
		assert.NotContains(t, body, "reasoning_effort")
	})
	t.Run("luna default medium", func(t *testing.T) {
		body := customOpenAIBody(t, hookChat(t, "standard", "chatgpt-xdpnet", "bifrost-chatgpt-gpt-6-luna", nil))
		assert.Equal(t, "medium", body["reasoning_effort"])
	})
	t.Run("astra translate high to medium", func(t *testing.T) {
		body := customOpenAIBody(t, hookChat(t, "heavy", "chatgpt-xdpnet", "bifrost-chatgpt-gpt-6.2-astra", schemas.Ptr("high")))
		assert.Equal(t, "medium", body["reasoning_effort"])
	})
}
