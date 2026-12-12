package routing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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
// completion, streamed when the body asked for a stream.
func (r *bodyRecorder) server(t *testing.T, provider string, fail bool) string {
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

// TestEffortPolicyAcrossRealFallbackChain runs the real routing plugin inside a real Bifrost core:
// a routing rule picks the chain for "standard", every rung but the last fails, and each fake
// provider records the body it received. The policy must give each attempt its own effort, skip
// the floored rung without calling it, and never leak one rung's effort into the next.
func TestEffortPolicyAcrossRealFallbackChain(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream=%t", stream), func(t *testing.T) {
			rec := &bodyRecorder{}
			account := &effortTestAccount{configs: map[schemas.ModelProvider]*schemas.ProviderConfig{}}
			account.add("qwen-kv-router", rec.server(t, "qwen-kv-router", true), schemas.OpenAI)
			account.add(schemas.Anthropic, rec.server(t, "anthropic", true), "")
			account.add("chatgpt-xdpnet", rec.server(t, "chatgpt-xdpnet", false), schemas.OpenAI)
			account.add("chatgpt-pessoal", rec.server(t, "chatgpt-pessoal", false), schemas.OpenAI)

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
					{Fallback: schemas.Fallback{Provider: "chatgpt-xdpnet", Model: "bifrost-chatgpt-gpt-6.1-terra"}},
					{Fallback: schemas.Fallback{Provider: "chatgpt-pessoal", Model: "bifrost-chatgpt-gpt-6-luna"}},
				},
				Enabled: bifrost.Ptr(true),
				Scope:   "global",
			}))
			plugin, err := InitFromStore(context.Background(), nil, rules.NewMockLogger(), nil, store, NewMockGovernance())
			require.NoError(t, err)
			policy, err := ParseEffortPolicy([]byte(testEffortPolicyJSON))
			require.NoError(t, err)
			plugin.SetEffortPolicy(policy)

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
			req := &schemas.BifrostChatRequest{
				Provider: "qwen-kv-router",
				Model:    "standard",
				Input:    []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
				Params:   &schemas.ChatParameters{MaxCompletionTokens: schemas.Ptr(16000), Reasoning: clientReasoning},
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
			require.Equal(t, []string{"qwen-kv-router", "anthropic", "chatgpt-pessoal"}, providers,
				"the skipped terra rung must never reach its provider")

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

			var policyLogs []string
			for _, entry := range ctx.GetRoutingEngineLogs() {
				if strings.HasPrefix(entry.Message, "effort-policy: ") {
					policyLogs = append(policyLogs, entry.Message)
				}
			}
			require.Len(t, policyLogs, 4, "one log per rung: %v", policyLogs)
			assert.Contains(t, policyLogs[2], "skipped")
		})
	}
}

// TestEffortPolicyAllRungsSkipped: when the policy skips every rung the caller gets the skip
// error, and no provider is called.
func TestEffortPolicyAllRungsSkipped(t *testing.T) {
	rec := &bodyRecorder{}
	account := &effortTestAccount{configs: map[schemas.ModelProvider]*schemas.ProviderConfig{}}
	account.add("chatgpt-xdpnet", rec.server(t, "chatgpt-xdpnet", false), schemas.OpenAI)

	plugin := newEffortTestPlugin(t, `{"version": 1, "enabled": true, "virtual_models": {
	  "review": {"rungs": [{"model": "terra-a", "skip": true}, {"model": "terra-b", "skip": true}]}}}`)
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account:    account,
		Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
		LLMPlugins: []schemas.LLMPlugin{plugin},
	})
	require.NoError(t, err)
	t.Cleanup(client.Shutdown)

	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(30*time.Second))
	_, bErr := client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
		Provider:  "chatgpt-xdpnet",
		Model:     "terra-a",
		Input:     []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
		Fallbacks: []schemas.Fallback{{Provider: "chatgpt-xdpnet", Model: "terra-b"}},
	})
	// The requested model is the primary's model here ("terra-a"), not "review", so the policy
	// does not match and the request is served: this pins that the key is the requested model.
	require.Nil(t, bErr)
	assert.Len(t, rec.snapshot(), 1)

	// Now key the policy on the requested model the core stamps ("terra-a").
	plugin.SetEffortPolicy(mustParseEffortPolicy(t, `{"version": 1, "enabled": true, "virtual_models": {
	  "terra-a": {"rungs": [{"model": "terra-a", "skip": true}, {"model": "terra-b", "skip": true}]}}}`))
	ctx = schemas.NewBifrostContext(context.Background(), time.Now().Add(30*time.Second))
	_, bErr = client.ChatCompletionRequest(ctx, &schemas.BifrostChatRequest{
		Provider:  "chatgpt-xdpnet",
		Model:     "terra-a",
		Input:     []schemas.ChatMessage{{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}}},
		Fallbacks: []schemas.Fallback{{Provider: "chatgpt-xdpnet", Model: "terra-b"}},
	})
	require.NotNil(t, bErr)
	require.NotNil(t, bErr.Error)
	// Core returns the primary's error once every fallback failed; both are skip errors.
	assert.Contains(t, bErr.Error.Message, "effort-policy: rung chatgpt-xdpnet/terra-a skipped")
	var skipLogs int
	for _, entry := range ctx.GetRoutingEngineLogs() {
		if strings.Contains(entry.Message, "skipped for virtual model terra-a") {
			skipLogs++
		}
	}
	assert.Equal(t, 2, skipLogs, "both rungs were refused by the hook")
	assert.Len(t, rec.snapshot(), 1, "no provider call for skipped rungs")
}

func mustParseEffortPolicy(t *testing.T, data string) *EffortPolicy {
	t.Helper()
	policy, err := ParseEffortPolicy([]byte(data))
	require.NoError(t, err)
	return policy
}
