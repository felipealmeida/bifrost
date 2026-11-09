package telemetry

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	schemas "github.com/maximhq/bifrost/core/schemas"
)

// End to end regression tests: the real Bifrost core, the real telemetry plugin and a fake
// upstream. Each scenario ends a streaming chat request in a different way and then checks
// that ai_inference_inflight and bifrost_active_requests returned to zero. A request that ran
// PreLLMHook but never reached PostLLMHook leaves the gauge above zero for the life of the
// process.

type e2eAccount struct {
	mu      sync.Mutex
	configs map[schemas.ModelProvider]*schemas.ProviderConfig
	keys    map[schemas.ModelProvider][]schemas.Key
}

func newE2EAccount() *e2eAccount {
	return &e2eAccount{
		configs: map[schemas.ModelProvider]*schemas.ProviderConfig{},
		keys:    map[schemas.ModelProvider][]schemas.Key{},
	}
}

func (a *e2eAccount) add(p schemas.ModelProvider, baseURL string, retries int, idleSec int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.configs[p] = &schemas.ProviderConfig{
		NetworkConfig: schemas.NetworkConfig{
			BaseURL:                        baseURL,
			DefaultRequestTimeoutInSeconds: 30,
			MaxRetries:                     retries,
			RetryBackoffInitial:            10 * time.Millisecond,
			RetryBackoffMax:                50 * time.Millisecond,
			StreamIdleTimeoutInSeconds:     idleSec,
		},
		ConcurrencyAndBufferSize: schemas.ConcurrencyAndBufferSize{Concurrency: 4, BufferSize: 8},
	}
	a.keys[p] = []schemas.Key{{
		ID: "k-" + string(p), Value: *schemas.NewSecretVar("sk-test"),
		Models: schemas.WhiteList{"*"}, Weight: 100,
	}}
}

func (a *e2eAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]schemas.ModelProvider, 0, len(a.configs))
	for p := range a.configs {
		out = append(out, p)
	}
	return out, nil
}

func (a *e2eAccount) GetKeysForProvider(_ context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if k, ok := a.keys[p]; ok {
		return k, nil
	}
	return nil, fmt.Errorf("no keys for %s", p)
}

func (a *e2eAccount) GetConfigForProvider(p schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if c, ok := a.configs[p]; ok {
		cp := *c
		return &cp, nil
	}
	return nil, fmt.Errorf("provider %s not configured", p)
}

const (
	e2eChunk  = `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"Hel"}}]}`
	e2eChunk2 = `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"lo"}}]}`
	e2eFinish = `{"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
	e2eUsage  = `{"id":"c1","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}`
)

func e2eFlush(w http.ResponseWriter, s string) {
	_, _ = io.WriteString(w, s)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

func e2eHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	if f, ok := w.(http.Flusher); ok {
		f.Flush()
	}
}

func e2eOK(w http.ResponseWriter, _ *http.Request) {
	e2eHeaders(w)
	for _, p := range []string{e2eChunk, e2eChunk2, e2eFinish, e2eUsage} {
		e2eFlush(w, "data: "+p+"\n\n")
	}
	e2eFlush(w, "data: [DONE]\n\n")
}

// Anthropic style success, for the fallback target.
func e2eAnthropicOK(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	for _, e := range [][2]string{
		{"message_start", `{"type":"message_start","message":{"id":"m","type":"message","role":"assistant","content":[],"model":"claude-3-5-haiku-20241022","usage":{"input_tokens":10,"output_tokens":1}}}`},
		{"content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`},
		{"content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}`},
		{"content_block_stop", `{"type":"content_block_stop","index":0}`},
		{"message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":2}}`},
		{"message_stop", `{"type":"message_stop"}`},
	} {
		e2eFlush(w, "event: "+e[0]+"\ndata: "+e[1]+"\n\n")
	}
}

type e2eEnv struct {
	client *bifrost.Bifrost
	plugin *PrometheusPlugin
}

func newE2E(t *testing.T, openaiH http.HandlerFunc, retries, idleSec int, withFallback bool) *e2eEnv {
	t.Helper()
	p := newTestPlugin(t)
	primary := httptest.NewServer(openaiH)
	t.Cleanup(primary.Close)
	acct := newE2EAccount()
	acct.add(schemas.OpenAI, primary.URL, retries, idleSec)
	if withFallback {
		fb := httptest.NewServer(http.HandlerFunc(e2eAnthropicOK))
		t.Cleanup(fb.Close)
		acct.add(schemas.Anthropic, fb.URL, 0, 5)
	}
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account:    acct,
		LLMPlugins: []schemas.LLMPlugin{p},
		Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(client.Shutdown)
	return &e2eEnv{client: client, plugin: p}
}

func e2eRequest(withFallback bool) *schemas.BifrostChatRequest {
	r := &schemas.BifrostChatRequest{
		Provider: schemas.OpenAI,
		Model:    "gpt-4o-mini",
		Input: []schemas.ChatMessage{
			{Role: schemas.ChatMessageRoleUser, Content: &schemas.ChatMessageContent{ContentStr: schemas.Ptr("hi")}},
		},
	}
	if withFallback {
		r.Fallbacks = []schemas.Fallback{{Provider: schemas.Anthropic, Model: "claude-3-5-haiku-20241022"}}
	}
	return r
}

func e2eDrain(ch chan *schemas.BifrostStreamChunk) {
	if ch == nil {
		return
	}
	for range ch {
	}
}

func (e *e2eEnv) inflight(t *testing.T) float64 {
	return gaugeTotal(t, e.plugin.registry, "ai_inference_inflight")
}

func (e *e2eEnv) active(t *testing.T) float64 {
	return gaugeTotal(t, e.plugin.registry, "bifrost_active_requests")
}

func (e *e2eEnv) expectZero(t *testing.T, label string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for {
		in, ac := e.inflight(t), e.active(t)
		if in == 0 && ac == 0 {
			t.Logf("%s: inflight=0 active=0 (ok)", label)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: LEAK inflight=%v active_requests=%v, want 0", label, in, ac)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// control, stream completes.
func TestInflightGauge_NormalStream(t *testing.T) {
	e := newE2E(t, e2eOK, 0, 5, false)
	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(20*time.Second))
	ch, err := e.client.ChatCompletionStreamRequest(ctx, e2eRequest(false))
	if err != nil {
		t.Fatalf("stream: %v", err.Error.Message)
	}
	e2eDrain(ch)
	e.expectZero(t, "normal stream")
}

// client cancels while waiting for the first byte (headers sent, no data yet).
func TestInflightGauge_ClientCancelsBeforeFirstByte(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop) // runs before cleanups, so a failing Fatalf does not hang httptest.Server.Close
	e := newE2E(t, func(w http.ResponseWriter, r *http.Request) {
		e2eHeaders(w)
		select {
		case <-r.Context().Done():
		case <-stop:
		}
	}, 0, 30, false)
	base, cancel := context.WithCancel(context.Background())
	ctx := schemas.NewBifrostContext(base, time.Now().Add(60*time.Second))
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()
	ch, err := e.client.ChatCompletionStreamRequest(ctx, e2eRequest(false))
	e2eDrain(ch)
	t.Logf("returned err=%v", err != nil)
	e.expectZero(t, "client cancel before first byte")
}

// SSE error inside a 200 after the preamble, with retries.
func TestInflightGauge_SSEErrorIn200WithRetries(t *testing.T) {
	e := newE2E(t, func(w http.ResponseWriter, r *http.Request) {
		e2eHeaders(w)
		e2eFlush(w, `data: {"error":{"message":"overloaded","type":"unavailable_error","code":503}}`+"\n\n")
		e2eFlush(w, "data: [DONE]\n\n")
	}, 2, 5, false)
	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(20*time.Second))
	ch, err := e.client.ChatCompletionStreamRequest(ctx, e2eRequest(false))
	e2eDrain(ch)
	t.Logf("returned err=%v", err != nil)
	e.expectZero(t, "SSE error in 200, 2 retries")
}

// the upstream never sends response headers (prefill in progress) and the client gives up.
// tryStreamRequest returns on ctx.Done() "while waiting for stream response".
func TestInflightGauge_ClientCancelsBeforeHeaders(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop) // runs before cleanups, so a failing Fatalf does not hang httptest.Server.Close
	e := newE2E(t, func(w http.ResponseWriter, r *http.Request) {
		select { // no headers, no body
		case <-r.Context().Done():
		case <-stop:
		}
	}, 0, 30, false)
	base, cancel := context.WithCancel(context.Background())
	ctx := schemas.NewBifrostContext(base, time.Now().Add(60*time.Second))
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()
	ch, err := e.client.ChatCompletionStreamRequest(ctx, e2eRequest(false))
	e2eDrain(ch)
	t.Logf("returned err=%v", err != nil)
	e.expectZero(t, "client cancel before response headers")
}

// same, but the end is the request deadline instead of an explicit cancel.
func TestInflightGauge_DeadlineBeforeHeaders(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop) // runs before cleanups, so a failing Fatalf does not hang httptest.Server.Close
	e := newE2E(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-stop:
		}
	}, 0, 30, false)
	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(1*time.Second))
	ch, err := e.client.ChatCompletionStreamRequest(ctx, e2eRequest(false))
	e2eDrain(ch)
	t.Logf("returned err=%v", err != nil)
	e.expectZero(t, "deadline before response headers")
}

// A mix of random endings, all at once: no headers, headers then silence, a retryable 503, a
// normal stream. Clients cancel or hit a deadline at a random moment, some while still queued.
// Whatever happens, every request that ran PreLLMHook must reach PostLLMHook exactly once
// overall, so both gauges end at zero.
func TestInflightGauge_RandomCancelStress(t *testing.T) {
	stop := make(chan struct{})
	defer close(stop) // runs before cleanups, so a failing Fatalf does not hang httptest.Server.Close
	e := newE2E(t, func(w http.ResponseWriter, r *http.Request) {
		hold := func() {
			select {
			case <-r.Context().Done():
			case <-stop:
			}
		}
		switch rand.IntN(4) {
		case 0:
			hold()
		case 1:
			e2eHeaders(w)
			hold()
		case 2:
			http.Error(w, "overloaded", http.StatusServiceUnavailable)
		default:
			e2eOK(w, r)
		}
	}, 1, 30, true)

	const requests = 150
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deadline := time.Now().Add(time.Duration(rand.IntN(80)) * time.Millisecond)
			base, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx := schemas.NewBifrostContext(base, deadline.Add(5*time.Second))
			if rand.IntN(2) == 0 {
				time.AfterFunc(time.Until(deadline), cancel)
			} else {
				ctx = schemas.NewBifrostContext(context.Background(), deadline)
			}
			ch, _ := e.client.ChatCompletionStreamRequest(ctx, e2eRequest(rand.IntN(2) == 0))
			e2eDrain(ch)
		}()
	}
	wg.Wait()
	e.expectZero(t, "random cancel stress")
}
