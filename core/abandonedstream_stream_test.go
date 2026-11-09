package bifrost

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/providers/openai"
	schemas "github.com/maximhq/bifrost/core/schemas"
)

// abandonedStreamUpstream is a schemas.Provider whose ChatCompletionStream parks until
// the test releases it, then returns an error (fail) or a stream holding one valid chunk.
type abandonedStreamUpstream struct {
	schemas.Provider
	started chan struct{}
	release chan struct{}
	fail    bool
}

func (p *abandonedStreamUpstream) ChatCompletionStream(_ *schemas.BifrostContext, _ schemas.PostHookRunner, _ func(context.Context), _ schemas.Key, _ *schemas.BifrostChatRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	p.started <- struct{}{}
	<-p.release
	if p.fail {
		return nil, &schemas.BifrostError{
			StatusCode: new(500),
			Error:      &schemas.ErrorField{Message: "stream upstream failed after the caller left"},
		}
	}
	ch := make(chan *schemas.BifrostStreamChunk, 1)
	ch <- &schemas.BifrostStreamChunk{BifrostChatResponse: &schemas.BifrostChatResponse{ID: "chunk-0", Object: "chat.completion.chunk"}}
	close(ch)
	return ch, nil
}

type streamWorkerEnv struct {
	client   *Bifrost
	counter  *terminalHookCounter
	upstream *abandonedStreamUpstream
	pq       *ProviderQueue
	wg       *sync.WaitGroup
}

func newStreamWorkerEnv(t *testing.T, n int, fail bool) *streamWorkerEnv {
	t.Helper()
	counter := &terminalHookCounter{}
	account := NewMockAccount()
	account.AddProvider(schemas.OpenAI, 1, n)
	account.SetKeysForProvider(schemas.OpenAI, []schemas.Key{{
		ID: "stream-key", Value: *schemas.NewSecretVar("sk-test"), Models: schemas.WhiteList{"*"}, Weight: 100,
	}})
	client, err := Init(context.Background(), schemas.BifrostConfig{
		Account: account, Logger: NewNoOpLogger(), LLMPlugins: []schemas.LLMPlugin{counter},
	})
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	t.Cleanup(client.Shutdown)
	cfg, err := account.GetConfigForProvider(schemas.OpenAI)
	if err != nil {
		t.Fatalf("GetConfigForProvider: %v", err)
	}
	cfg.NetworkConfig.MaxRetries = 0
	upstream := &abandonedStreamUpstream{
		Provider: openai.NewOpenAIProvider(cfg, NewNoOpLogger()),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
		fail:     fail,
	}
	pq := &ProviderQueue{queue: make(chan *ChannelMessage, n), done: make(chan struct{})}
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go client.requestWorker(upstream, cfg, pq, wg)
	return &streamWorkerEnv{client: client, counter: counter, upstream: upstream, pq: pq, wg: wg}
}

func (e *streamWorkerEnv) enqueue(t *testing.T) (*ChannelMessage, context.CancelFunc) {
	t.Helper()
	ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
	tracer := e.client.getTracer()
	ctx.SetValue(schemas.BifrostContextKeyTracer, tracer)
	ctx.SetValue(schemas.BifrostContextKeyTraceID, tracer.CreateTrace(""))
	msg := e.client.getChannelMessage(schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionStreamRequest,
		ChatRequest: &schemas.BifrostChatRequest{
			Provider: schemas.OpenAI,
			Model:    "gpt-4o-mini",
			Input: []schemas.ChatMessage{{
				Role:    schemas.ChatMessageRoleUser,
				Content: &schemas.ChatMessageContent{ContentStr: new("hi")},
			}},
		},
	})
	msg.Context = ctx
	e.pq.queue <- msg
	select {
	case <-e.upstream.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never reached the provider")
	}
	return msg, cancel
}

func (e *streamWorkerEnv) stop() {
	e.pq.signalClosing()
	e.wg.Wait()
}

// TestRequestWorkerEndsEveryAbandonedStreamError covers the leak behind the inflight
// gauge: tryStreamRequest returns on ctx.Done before the worker answers, so no stream
// and no error ever reaches it. The worker owns the terminal value then and must end
// the stream for plugins exactly once.
func TestRequestWorkerEndsEveryAbandonedStreamError(t *testing.T) {
	const n = 64
	e := newStreamWorkerEnv(t, n, true)
	for i := 0; i < n; i++ {
		msg, cancel := e.enqueue(t)
		cancel()
		if !msg.abandonStreamDelivery() {
			t.Fatalf("iteration %d: worker claimed delivery before the caller left", i)
		}
		e.upstream.release <- struct{}{}
	}
	e.stop()
	if got := e.counter.errors.Load(); got != n {
		t.Fatalf("PostLLMHook ran for %d of %d abandoned stream errors, want every one exactly once", got, n)
	}
	if got := e.counter.results.Load(); got != 0 {
		t.Fatalf("PostLLMHook saw %d results for failed stream upstream calls, want 0", got)
	}
}

// TestRequestWorkerLeavesClaimedStreamErrorToCaller pins the other order: the worker
// claims first, so the caller receives the error and runs the hooks itself. The worker
// must not run them as well.
func TestRequestWorkerLeavesClaimedStreamErrorToCaller(t *testing.T) {
	e := newStreamWorkerEnv(t, 1, true)
	msg, cancel := e.enqueue(t)
	defer cancel()
	e.upstream.release <- struct{}{}
	select {
	case got := <-msg.Err:
		if got.Error == nil {
			t.Fatal("worker delivered an error without a message")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker never delivered the error")
	}
	cancel()
	if msg.abandonStreamDelivery() {
		t.Fatal("caller abandoned a message the worker had already claimed")
	}
	e.stop()
	if got := e.counter.errors.Load() + e.counter.results.Load(); got != 0 {
		t.Fatalf("worker ran terminal hooks %d times for a delivered error; the caller owns that", got)
	}
}

// TestRequestWorkerEndsAbandonedStreamOnce covers an upstream that does return a stream
// after the caller left. The attempt runs with a cancelled context, so the retry loop
// turns it into a terminal error that no caller will read: the worker must end the
// stream for plugins exactly once per request, never zero (the leak) and never twice.
func TestRequestWorkerEndsAbandonedStreamOnce(t *testing.T) {
	const n = 16
	e := newStreamWorkerEnv(t, n, false)
	for i := 0; i < n; i++ {
		msg, cancel := e.enqueue(t)
		cancel()
		if !msg.abandonStreamDelivery() {
			t.Fatalf("iteration %d: worker claimed delivery before the caller left", i)
		}
		e.upstream.release <- struct{}{}
	}
	e.stop()
	if got := e.counter.errors.Load(); got != n {
		t.Fatalf("PostLLMHook ran for %d of %d abandoned streams, want every one exactly once (errors=%q)", got, n, e.counter.errorMessages())
	}
	if got := e.counter.results.Load(); got != 0 {
		t.Fatalf("PostLLMHook saw %d results for abandoned streams, want 0", got)
	}
}

// TestSendWorkerErrorEndsAbandonedStream covers errors the worker produces without a
// provider call (key discovery, shutdown drain): an abandoned stream caller still has
// pre-hooks outstanding, so the stream end must reach plugins once.
func TestSendWorkerErrorEndsAbandonedStream(t *testing.T) {
	e := newStreamWorkerEnv(t, 1, true)
	ctx, cancel := schemas.NewBifrostContextWithCancel(context.Background())
	tracer := e.client.getTracer()
	ctx.SetValue(schemas.BifrostContextKeyTracer, tracer)
	msg := e.client.getChannelMessage(schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionStreamRequest,
		ChatRequest: &schemas.BifrostChatRequest{Provider: schemas.OpenAI, Model: "gpt-4o-mini"},
	})
	msg.Context = ctx
	cancel()
	if !msg.abandonStreamDelivery() {
		t.Fatal("abandon CAS failed on a fresh message")
	}
	e.client.sendWorkerError(msg, schemas.BifrostError{Error: &schemas.ErrorField{Message: "worker side failure"}})
	e.stop()
	if got := e.counter.errors.Load(); got != 1 {
		t.Fatalf("PostLLMHook ran %d times for an abandoned worker error, want 1", got)
	}
	if msgs := e.counter.errorMessages(); len(msgs) != 1 || msgs[0] != "worker side failure" {
		t.Fatalf("billed errors = %v, want the worker failure", msgs)
	}
}
