package telemetry

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	schemas "github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/framework/modelcatalog/datasheet"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// newTestPlugin builds a PrometheusPlugin on a fresh registry with no pricing manager (cost
// skipped) and no custom labels, so each test's counters start at zero and are unambiguous.
func newTestPlugin(t *testing.T) *PrometheusPlugin {
	t.Helper()
	p, err := Init(&Config{}, nil, bifrost.NewDefaultLogger(schemas.LogLevelError))
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	return p
}

// newHookContext returns a BifrostContext primed the way the plugin pipeline primes it before
// PostLLMHook: PreLLMHook has run, so startTimeKey and activeRequestTypeKey are set. Without
// startTimeKey, PostLLMHook logs a warning and records nothing.
func newHookContext(reqType schemas.RequestType) *schemas.BifrostContext {
	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
	ctx.SetValue(startTimeKey, time.Now())
	ctx.SetValue(activeRequestTypeKey, reqType)
	return ctx
}

// counterTotal gathers the named counter family from the registry and sums every series'
// value. Summing over labels keeps the assertion independent of the exact label ordering.
func counterTotal(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range fams {
		if mf.GetName() != name {
			continue
		}
		var sum float64
		for _, m := range mf.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
		return sum
	}
	return 0
}

// waitForCounter polls until the named counter reaches want (PostLLMHook records tokens in a
// background goroutine, so the write is not synchronous with the hook returning).
func waitForCounter(t *testing.T, reg *prometheus.Registry, name string, want float64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if got := counterTotal(t, reg, name); got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("counter %s = %v, want %v (timed out)", name, counterTotal(t, reg, name), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// usageCase describes one usage-bearing response type and the input/output tokens the plugin
// must record for it.
type usageCase struct {
	name     string
	reqType  schemas.RequestType
	response *schemas.BifrostResponse
	wantIn   float64
	wantOut  float64
}

// tokenUsageCases enumerates every non-streaming, usage-bearing response type that the logging
// plugin records token usage for in plugins/logging/operations.go (applyNonStreamingOutputToEntry).
// Telemetry MUST record tokens for the same set, or Bifrost logs will report usage that never
// reaches the Prometheus counters (and therefore Grafana) — the Grafana-vs-logs mismatch.
//
// When logging learns a new usage-bearing response type, add it here AND to the switch in
// PostLLMHook; this list is the contract between the two plugins.
func tokenUsageCases() []usageCase {
	return []usageCase{
		{
			name:    "chat",
			reqType: schemas.ChatCompletionRequest,
			response: &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
				Usage: &schemas.BifrostLLMUsage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18},
			}},
			wantIn: 11, wantOut: 7,
		},
		{
			name:    "text_completion",
			reqType: schemas.TextCompletionRequest,
			response: &schemas.BifrostResponse{TextCompletionResponse: &schemas.BifrostTextCompletionResponse{
				Usage: &schemas.BifrostLLMUsage{PromptTokens: 5, CompletionTokens: 3, TotalTokens: 8},
			}},
			wantIn: 5, wantOut: 3,
		},
		{
			name:    "responses",
			reqType: schemas.ResponsesRequest,
			response: &schemas.BifrostResponse{ResponsesResponse: &schemas.BifrostResponsesResponse{
				Usage: &schemas.ResponsesResponseUsage{InputTokens: 9, OutputTokens: 4, TotalTokens: 13},
			}},
			wantIn: 9, wantOut: 4,
		},
		{
			name:    "embedding",
			reqType: schemas.EmbeddingRequest,
			response: &schemas.BifrostResponse{EmbeddingResponse: &schemas.BifrostEmbeddingResponse{
				Usage: &schemas.BifrostLLMUsage{PromptTokens: 6, CompletionTokens: 0, TotalTokens: 6},
			}},
			wantIn: 6, wantOut: 0,
		},
		// --- The three below regressed the Grafana-vs-logs parity before the fix. ---
		{
			name:    "compaction",
			reqType: schemas.CompactionRequest,
			response: &schemas.BifrostResponse{CompactionResponse: &schemas.BifrostCompactionResponse{
				Usage: &schemas.ResponsesResponseUsage{InputTokens: 20, OutputTokens: 8, TotalTokens: 28},
			}},
			wantIn: 20, wantOut: 8,
		},
		{
			name:    "image_generation",
			reqType: schemas.ImageGenerationRequest,
			response: &schemas.BifrostResponse{ImageGenerationResponse: &schemas.BifrostImageGenerationResponse{
				Usage: &schemas.ImageUsage{InputTokens: 15, OutputTokens: 2, TotalTokens: 17},
			}},
			wantIn: 15, wantOut: 2,
		},
		{
			name:    "passthrough",
			reqType: schemas.PassthroughRequest,
			response: &schemas.BifrostResponse{PassthroughResponse: &schemas.BifrostPassthroughResponse{
				PassthroughUsage: &schemas.BifrostPassthroughUsage{
					LLMUsage: &schemas.BifrostLLMUsage{PromptTokens: 30, CompletionTokens: 12, TotalTokens: 42},
				},
			}},
			wantIn: 30, wantOut: 12,
		},
	}
}

// TestTokenExtractionParityWithLogging is the regression guard for the customer-reported
// Grafana-vs-Bifrost-logs usage mismatch: it drives PostLLMHook with one response per
// usage-bearing type that logging records, and asserts bifrost_input_tokens_total /
// bifrost_output_tokens_total reflect the exact token counts. A response type that logging
// records but PostLLMHook's switch omits records zero here and fails the test.
func TestTokenExtractionParityWithLogging(t *testing.T) {
	for _, tc := range tokenUsageCases() {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			tc.response.PopulateExtraFields(tc.reqType, schemas.ModelProvider("openai"), "test-model", "test-model")

			ctx := newHookContext(tc.reqType)
			if _, _, err := p.PostLLMHook(ctx, tc.response, nil); err != nil {
				t.Fatalf("PostLLMHook: %v", err)
			}

			waitForCounter(t, p.registry, "bifrost_input_tokens_total", tc.wantIn)
			waitForCounter(t, p.registry, "bifrost_output_tokens_total", tc.wantOut)
		})
	}
}

// TestCancelledStreamRecordsBilledUsage pins Prometheus to the BilledUsage that logging and
// governance already bill on a mid-stream cancel: a terminal error with no result must still
// add its tokens, cache tokens and cost, not just the error count.
func TestCancelledStreamRecordsBilledUsage(t *testing.T) {
	ds := datasheet.NewTestStore(nil)
	ds.SetPricingRowsForTest([]configstoreTables.TableModelPricing{
		{Model: "claude-test", Provider: string(schemas.Anthropic), Mode: "chat", InputCostPerToken: new(3e-6), OutputCostPerToken: new(15e-6)},
	})
	mc := modelcatalog.NewTestCatalogWithDatasheet(ds)
	p, err := Init(&Config{}, mc, bifrost.NewDefaultLogger(schemas.LogLevelError))
	if err != nil {
		t.Fatalf("Init: %v", err)
	}

	// Anthropic message_start usage: exact input and cache tokens, placeholder output token.
	billed := &schemas.BifrostLLMUsage{
		PromptTokens:     30,
		CompletionTokens: 1,
		TotalTokens:      31,
		PromptTokensDetails: &schemas.ChatPromptTokensDetails{
			CachedReadTokens:        6,
			CachedWriteTokens:       4,
			CachedWriteTokenDetails: &schemas.ChatCachedWriteTokenDetails{CachedWriteTokens5m: 4},
		},
	}
	cancelErr := &schemas.BifrostError{
		StatusCode: new(499),
		Error:      &schemas.ErrorField{Message: "Request cancelled: client disconnected", Type: new(schemas.RequestCancelled)},
	}
	cancelErr.ExtraFields.RequestType = schemas.ChatCompletionStreamRequest
	cancelErr.ExtraFields.Provider = schemas.Anthropic
	cancelErr.ExtraFields.OriginalModelRequested = "claude-test"
	cancelErr.ExtraFields.BilledUsage = billed

	ctx := newHookContext(schemas.ChatCompletionStreamRequest)
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
	if _, _, err := p.PostLLMHook(ctx, nil, cancelErr); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "bifrost_error_requests_total", 1)
	waitForCounter(t, p.registry, "bifrost_input_tokens_total", 30)
	waitForCounter(t, p.registry, "bifrost_output_tokens_total", 1)
	waitForCounter(t, p.registry, "bifrost_cache_read_input_tokens_total", 6)
	waitForCounter(t, p.registry, "bifrost_cache_write_input_tokens_total", 4)
	waitForCounter(t, p.registry, "bifrost_cache_write_input_tokens_5m_total", 4)

	wantCost := mc.CalculateCostForUsage(billed, schemas.Anthropic, "claude-test", schemas.ChatCompletionStreamRequest, nil)
	if wantCost <= 0 {
		t.Fatalf("CalculateCostForUsage = %v, want > 0 (pricing row not matched)", wantCost)
	}
	waitForCounter(t, p.registry, "bifrost_cost_total", wantCost)
}

// TestErrorRequestsTotalClassifiesStreamTruncation pins the error counter to the
// normalized classification of a truncated upstream stream: the wire error stays
// 502/provider_connection_failed and carries no classification, while the plugin
// recognizes the producer's exact signature and the error_type label carries
// provider_stream_truncated — a value on the existing error_type label, not a new
// label or counter, and the error is not mutated.
func TestErrorRequestsTotalClassifiesStreamTruncation(t *testing.T) {
	p := newTestPlugin(t)

	truncErr := &schemas.BifrostError{
		IsBifrostError: false,
		StatusCode:     ptrInt(502),
		Error: &schemas.ErrorField{
			Message: schemas.ErrProviderStreamTruncated,
			Type:    new(schemas.ProviderConnectionFailed),
			Error:   io.ErrUnexpectedEOF,
		},
	}
	truncErr.PopulateExtraFields(schemas.ChatCompletionStreamRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionStreamRequest)
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
	if _, _, err := p.PostLLMHook(ctx, nil, truncErr); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	// Classifying must not touch the error: core still owns it.
	if truncErr.ExtraFields.ErrorType != "" {
		t.Errorf("PostLLMHook set ExtraFields.ErrorType to %q; the error must not be mutated", truncErr.ExtraFields.ErrorType)
	}

	waitForCounter(t, p.registry, "bifrost_error_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "bifrost_error_requests_total", "error_type", "provider_stream_truncated"); got != 1 {
		t.Errorf("error_type=provider_stream_truncated = %v, want 1 (the truncation signature must be recognized, not the marker inference)", got)
	}
	if got := counterTotalWithLabel(t, p.registry, "bifrost_error_requests_total", "status_code", "502"); got != 1 {
		t.Errorf("status_code=502 = %v, want 1", got)
	}

	fams, err := p.registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	// The declaration must not grow the label set: the family's labels are the
	// default dimensions plus status_code and error_type.
	wantLabels := map[string]bool{"status_code": true, "error_type": true}
	for _, name := range schemas.MetricSafeEnrichmentDimNames() {
		wantLabels[name] = true
	}
	for _, mf := range fams {
		if strings.Contains(mf.GetName(), "truncat") {
			t.Errorf("metric family %q registered; the classification adds a label value, not a metric", mf.GetName())
		}
		if mf.GetName() != "bifrost_error_requests_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			gotLabels := map[string]bool{}
			for _, lp := range m.GetLabel() {
				gotLabels[lp.GetName()] = true
			}
			for name := range wantLabels {
				if !gotLabels[name] {
					t.Errorf("bifrost_error_requests_total sample missing label %q", name)
				}
			}
			for name := range gotLabels {
				if !wantLabels[name] {
					t.Errorf("bifrost_error_requests_total carries label %q, which the declaration must not add", name)
				}
			}
		}
	}
}

// TestClassifyErrorTypeForMetric pins the telemetry-local normalization: only the
// producer's exact truncation signature earns provider_stream_truncated; anything
// else delegates to ClassifyErrorType unchanged.
func TestClassifyErrorTypeForMetric(t *testing.T) {
	mkErr := func(msg string, typ *string, wrapped error, status *int) *schemas.BifrostError {
		return &schemas.BifrostError{
			IsBifrostError: false,
			StatusCode:     status,
			Error:          &schemas.ErrorField{Message: msg, Type: typ, Error: wrapped},
		}
	}
	connType := new(schemas.ProviderConnectionFailed)
	cases := []struct {
		name string
		err  *schemas.BifrostError
		want schemas.ErrorType
	}{
		{"exact truncation signature", mkErr(schemas.ErrProviderStreamTruncated, connType, io.ErrUnexpectedEOF, ptrInt(502)), schemas.ErrorTypeProviderStreamTruncated},
		{"wrapped unexpected EOF still matches", mkErr(schemas.ErrProviderStreamTruncated, connType, fmt.Errorf("read tcp: %w", io.ErrUnexpectedEOF), ptrInt(502)), schemas.ErrorTypeProviderStreamTruncated},
		{"truncation message without the connection marker", mkErr(schemas.ErrProviderStreamTruncated, nil, io.ErrUnexpectedEOF, ptrInt(502)), schemas.ErrorTypeProviderServerError},
		{"marker and EOF without the truncation message", mkErr("connection reset", connType, io.ErrUnexpectedEOF, ptrInt(502)), schemas.ErrorTypeProviderConnectionFailed},
		{"message and marker with a different wrapped error", mkErr(schemas.ErrProviderStreamTruncated, connType, fmt.Errorf("connection reset"), ptrInt(502)), schemas.ErrorTypeProviderConnectionFailed},
		{"nil error", nil, ""},
		{"non-truncation error delegates to ClassifyErrorType", mkErr("rate limit exceeded", nil, nil, ptrInt(429)), schemas.ErrorTypeProviderRateLimited},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyErrorType(tc.err, schemas.ChatCompletionStreamRequest); got != tc.want {
				t.Errorf("classifyErrorType() = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestCancelledStreamPricesResolvedModel pins billed-usage pricing to the wire model, matching
// the logs table: the requested model is an unpriced alias name, or the primary's model on a
// fallback attempt, and pricing it records zero cost.
func TestCancelledStreamPricesResolvedModel(t *testing.T) {
	cases := []struct {
		name      string
		requested string
	}{
		{name: "key alias", requested: "fast"},
		{name: "fallback attempt", requested: "gpt-test"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ds := datasheet.NewTestStore(nil)
			ds.SetPricingRowsForTest([]configstoreTables.TableModelPricing{
				{Model: "claude-test", Provider: string(schemas.Anthropic), Mode: "chat", InputCostPerToken: new(3e-6), OutputCostPerToken: new(15e-6)},
			})
			mc := modelcatalog.NewTestCatalogWithDatasheet(ds)
			p, err := Init(&Config{}, mc, bifrost.NewDefaultLogger(schemas.LogLevelError))
			if err != nil {
				t.Fatalf("Init: %v", err)
			}

			billed := &schemas.BifrostLLMUsage{PromptTokens: 30, CompletionTokens: 1, TotalTokens: 31}
			cancelErr := &schemas.BifrostError{
				StatusCode: new(499),
				Error:      &schemas.ErrorField{Message: "Request cancelled: client disconnected", Type: new(schemas.RequestCancelled)},
			}
			cancelErr.ExtraFields.RequestType = schemas.ChatCompletionStreamRequest
			cancelErr.ExtraFields.Provider = schemas.Anthropic
			cancelErr.ExtraFields.OriginalModelRequested = tc.requested
			cancelErr.ExtraFields.ResolvedModelUsed = "claude-test"
			cancelErr.ExtraFields.BilledUsage = billed

			ctx := newHookContext(schemas.ChatCompletionStreamRequest)
			ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)
			if _, _, err := p.PostLLMHook(ctx, nil, cancelErr); err != nil {
				t.Fatalf("PostLLMHook: %v", err)
			}

			wantCost := mc.CalculateCostForUsage(billed, schemas.Anthropic, "claude-test", schemas.ChatCompletionStreamRequest, nil)
			if wantCost <= 0 {
				t.Fatalf("CalculateCostForUsage = %v, want > 0 (pricing row not matched)", wantCost)
			}
			waitForCounter(t, p.registry, "bifrost_cost_total", wantCost)
		})
	}
}

// TestPostLLMHookRequiresStartTime asserts the documented early-return: without startTimeKey in
// context (PreLLMHook never ran) PostLLMHook records nothing rather than panicking or recording
// with a bogus latency.
func TestPostLLMHookRequiresStartTime(t *testing.T) {
	p := newTestPlugin(t)
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 5, CompletionTokens: 5, TotalTokens: 10},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "openai", "m", "m")

	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
	// Deliberately omit startTimeKey.
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}
	// Give any (incorrectly-spawned) goroutine a chance to write before asserting zero.
	time.Sleep(50 * time.Millisecond)
	if got := counterTotal(t, p.registry, "bifrost_input_tokens_total"); got != 0 {
		t.Errorf("input tokens = %v, want 0 (no start time -> no recording)", got)
	}
}

// TestMetricsEnabledGating covers the pull-gateway (/metrics scrape) on/off switch: default-on
// when the config omits the field (back-compat), and honoring an explicit value.
// TestRoutingEmbeddingCounters: a response stamped with routing metadata increments
// bifrost_routing_embedding_requests_total regardless of the count_toward_budgets
// flag — the flag only controls budget folding (CalculateCost), never telemetry.
// Cost stays unrecorded here because the test plugin has no pricing manager;
// the routing embedding cost math is covered in modelcatalog's datasheet tests.
func TestRoutingEmbeddingCounters(t *testing.T) {
	for _, countTowardBudgets := range []bool{false, true} {
		p := newTestPlugin(t)

		provider := "openai"
		model := "text-embedding-3-small"
		inputTokens := 42
		resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18},
			ExtraFields: schemas.BifrostResponseExtraFields{
				RequestType: schemas.ChatCompletionRequest,
				RoutingMetadata: &schemas.BifrostRoutingMetadata{
					Calls: []schemas.BifrostRoutingCall{{
						ProviderUsed:       &provider,
						ModelUsed:          &model,
						InputTokens:        &inputTokens,
						CountTowardBudgets: countTowardBudgets,
					}},
				},
			},
		}}
		resp.PopulateExtraFields(schemas.ChatCompletionRequest, schemas.ModelProvider(provider), model, model)

		ctx := newHookContext(schemas.ChatCompletionRequest)
		if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
			t.Fatalf("PostLLMHook (flag=%v): %v", countTowardBudgets, err)
		}

		waitForCounter(t, p.registry, "bifrost_routing_embedding_requests_total", 1)
		if got := counterTotalWithLabel(t, p.registry, "bifrost_routing_embedding_requests_total", "phase", "request"); got != 1 {
			t.Fatalf("request-phase requests counter = %v, want 1", got)
		}
		if got := counterTotal(t, p.registry, "bifrost_routing_embedding_cost_total"); got != 0 {
			t.Fatalf("cost counter without pricing manager = %v, want 0", got)
		}
	}
}

// TestRoutingCountersRecordBothSemanticAndLLMCalls pins the fix for the bug
// where a request that classified via semantic and then fell back to the llm
// classifier lost the embedding's telemetry: both calls in one routing metadata record
// stamp must each increment their own counter family, not just the last one
// written.
func TestRoutingCountersRecordBothSemanticAndLLMCalls(t *testing.T) {
	p := newTestPlugin(t)

	embedProvider, embedModel, embedTokens := "openai", "text-embedding-3-small", 42
	llmProvider, llmModel, llmInput, llmOutput := "anthropic", "claude-haiku-4-5", 30, 5
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18},
		ExtraFields: schemas.BifrostResponseExtraFields{
			RequestType: schemas.ChatCompletionRequest,
			RoutingMetadata: &schemas.BifrostRoutingMetadata{
				Calls: []schemas.BifrostRoutingCall{
					{ProviderUsed: &embedProvider, ModelUsed: &embedModel, InputTokens: &embedTokens},
					{ProviderUsed: &llmProvider, ModelUsed: &llmModel, InputTokens: &llmInput, OutputTokens: &llmOutput},
				},
			},
		},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, schemas.ModelProvider(embedProvider), embedModel, embedModel)

	ctx := newHookContext(schemas.ChatCompletionRequest)
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "bifrost_routing_llm_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "bifrost_routing_embedding_requests_total", "phase", "request"); got != 1 {
		t.Fatalf("embedding requests counter = %v, want 1", got)
	}
	if got := counterTotal(t, p.registry, "bifrost_routing_llm_requests_total"); got != 1 {
		t.Fatalf("llm requests counter = %v, want 1 (must not be shadowed by the embed call)", got)
	}
}

// TestObserveWarmupRoutingEmbedding: warmup embeds report through the direct
// observer method (no request/response exists for them) and land under
// phase="warmup", separate from the request-phase series. Cost stays
// unrecorded without a pricing manager, same as the request phase.
func TestObserveWarmupRoutingEmbedding(t *testing.T) {
	p := newTestPlugin(t)

	p.ObserveWarmupRoutingEmbedding("openai", "text-embedding-3-small", 7)
	p.ObserveWarmupRoutingEmbedding("openai", "text-embedding-3-small", 9)

	if got := counterTotalWithLabel(t, p.registry, "bifrost_routing_embedding_requests_total", "phase", "warmup"); got != 2 {
		t.Fatalf("warmup-phase requests counter = %v, want 2", got)
	}
	if got := counterTotalWithLabel(t, p.registry, "bifrost_routing_embedding_requests_total", "phase", "request"); got != 0 {
		t.Fatalf("request-phase requests counter = %v, want 0 (warmup must not leak into it)", got)
	}
	if got := counterTotal(t, p.registry, "bifrost_routing_embedding_cost_total"); got != 0 {
		t.Fatalf("cost counter without pricing manager = %v, want 0", got)
	}
}

// counterTotalWithLabel sums every series of the named counter family whose
// labels include name=value.
func gaugeTotal(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range fams {
		if mf.GetName() == name {
			var sum float64
			for _, metric := range mf.GetMetric() {
				sum += metric.GetGauge().GetValue()
			}
			return sum
		}
	}
	return 0
}

func counterTotalWithLabel(t *testing.T, reg *prometheus.Registry, name, labelName, labelValue string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var sum float64
	for _, mf := range fams {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == labelName && lp.GetValue() == labelValue {
					sum += m.GetCounter().GetValue()
					break
				}
			}
		}
	}
	return sum
}

// TestRoutingEmbeddingCountersAbsentWithoutStamp: responses without routing metadata
// (no routing embed ran) must not touch the routing counters.
func TestRoutingEmbeddingCountersAbsentWithoutStamp(t *testing.T) {
	p := newTestPlugin(t)

	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 11, CompletionTokens: 7, TotalTokens: 18},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "openai", "test-model", "test-model")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	// Token counters record after the routing check in the same goroutine, so
	// once they land we know the routing check already ran without recording.
	waitForCounter(t, p.registry, "bifrost_input_tokens_total", 11)
	if got := counterTotal(t, p.registry, "bifrost_routing_embedding_requests_total"); got != 0 {
		t.Fatalf("routing requests counter = %v, want 0", got)
	}
}

func TestMetricsEnabledGating(t *testing.T) {
	cases := []struct {
		name string
		set  *bool
		want bool
	}{
		{"default omitted -> on", nil, true},
		{"explicit true", boolPtr(true), true},
		{"explicit false", boolPtr(false), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := Init(&Config{MetricsEnabled: tc.set}, nil, bifrost.NewDefaultLogger(schemas.LogLevelError))
			if err != nil {
				t.Fatalf("Init: %v", err)
			}
			if got := p.IsMetricsEnabled(); got != tc.want {
				t.Errorf("IsMetricsEnabled() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestMarshalConfigForStorageKeepsToggles guards the hand-maintained storage whitelist
// (Config.MarshalForStorage's configStorage struct): a toggle added to Config must be
// added there too, or it is silently dropped on save and the UI reverts it. Every *bool
// field on Config is enumerated by reflection so a new toggle cannot escape this test,
// which is how overhead_breakdown_enabled and later user_labels_enabled both regressed.
func TestMarshalConfigForStorageKeepsToggles(t *testing.T) {
	p := newTestPlugin(t)
	ct := reflect.TypeOf(Config{})
	for i := 0; i < ct.NumField(); i++ {
		f := ct.Field(i)
		if f.Type.Kind() != reflect.Ptr || f.Type.Elem().Kind() != reflect.Bool {
			continue
		}
		key := strings.Split(f.Tag.Get("json"), ",")[0]
		if key == "" || key == "-" {
			t.Fatalf("Config.%s is a toggle with no json tag", f.Name)
		}
		// Both values: omitempty would hide a dropped field if only false were sent.
		for _, want := range []bool{true, false} {
			out, err := p.MarshalConfigForStorage(map[string]any{key: want})
			if err != nil {
				t.Fatalf("MarshalConfigForStorage(%s=%v): %v", key, want, err)
			}
			got, ok := out[key].(bool)
			if !ok {
				t.Errorf("%s dropped by storage whitelist (Config.%s): got %v (%T), want %v", key, f.Name, out[key], out[key], want)
				continue
			}
			if got != want {
				t.Errorf("%s = %v after storage round-trip, want %v", key, got, want)
			}
		}
	}
}

// TestCleanupIdempotent guards the shutdown crash: the plugin is registered under several
// types, so Cleanup runs more than once. With the overhead sweeper enabled, a second call
// must not double-close its stop channel. Also covers the disabled path (no sweeper).
func TestCleanupIdempotent(t *testing.T) {
	log := bifrost.NewDefaultLogger(schemas.LogLevelError)
	for _, enabled := range []bool{true, false} {
		p, err := Init(&Config{OverheadBreakdownEnabled: boolPtr(enabled)}, nil, log)
		if err != nil {
			t.Fatalf("Init(enabled=%v): %v", enabled, err)
		}
		if err := p.Cleanup(); err != nil {
			t.Fatalf("Cleanup 1 (enabled=%v): %v", enabled, err)
		}
		// Second call must not panic on a closed channel.
		if err := p.Cleanup(); err != nil {
			t.Fatalf("Cleanup 2 (enabled=%v): %v", enabled, err)
		}
	}
}

// TestGetMetricsGathererCombinesRegistries asserts the /metrics scrape gatherer exposes both
// Bifrost metrics (from p.registry) and the Go/process runtime collectors (from p.systemRegistry).
func TestGetMetricsGathererCombinesRegistries(t *testing.T) {
	p := newTestPlugin(t)
	// Record one Bifrost metric so its family is present in the gather output.
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "openai", "m", "m")
	ctx := newHookContext(schemas.ChatCompletionRequest)
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}
	waitForCounter(t, p.registry, "bifrost_input_tokens_total", 1)

	fams, err := p.GetMetricsGatherer().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	present := map[string]bool{}
	for _, mf := range fams {
		present[mf.GetName()] = true
	}
	if !present["bifrost_input_tokens_total"] {
		t.Error("/metrics gatherer missing Bifrost metric bifrost_input_tokens_total")
	}
	if !present["go_goroutines"] {
		t.Error("/metrics gatherer missing Go runtime collector go_goroutines (systemRegistry not combined)")
	}
}

// TestPushGatewayLifecycle covers the push-gateway config plumbing: defaults are applied, the
// running flag toggles, and re-enabling replaces the previous pusher cleanly.
func TestPushGatewayLifecycle(t *testing.T) {
	p := newTestPlugin(t)
	if p.IsPushGatewayRunning() {
		t.Fatal("push gateway should not be running before EnablePushGateway")
	}

	cfg := &PushGatewayConfig{
		Enabled:        true,
		PushGatewayURL: schemas.NewSecretVar("http://127.0.0.1:0"), // never actually reached in this test
	}
	if err := p.EnablePushGateway(cfg); err != nil {
		t.Fatalf("EnablePushGateway: %v", err)
	}
	defer p.DisablePushGateway()

	if !p.IsPushGatewayRunning() {
		t.Error("push gateway should be running after EnablePushGateway")
	}
	got := p.GetPushGatewayConfig()
	if got.JobName != "bifrost" {
		t.Errorf("default JobName = %q, want bifrost", got.JobName)
	}
	if got.PushInterval != 15 {
		t.Errorf("default PushInterval = %d, want 15", got.PushInterval)
	}
	if got.InstanceID == "" {
		t.Error("default InstanceID should be the hostname, got empty")
	}

	// Re-enable must stop the previous loop and start a new one without leaking / hanging.
	if err := p.EnablePushGateway(cfg); err != nil {
		t.Fatalf("re-EnablePushGateway: %v", err)
	}
	if !p.IsPushGatewayRunning() {
		t.Error("push gateway should still be running after re-enable")
	}

	p.DisablePushGateway()
	if p.IsPushGatewayRunning() {
		t.Error("push gateway should be stopped after DisablePushGateway")
	}
}

// TestPushGatewayPushesBifrostButNotRuntimeCollectors stands up a fake push gateway and asserts
// the initial push carries Bifrost metrics but NOT the Go/process runtime collectors — the
// documented reason those live in a separate registry (they would collide with the gateway's own
// go_/process_ series). This exercises the real push path end-to-end without a live gateway.
func TestPushGatewayPushesBifrostButNotRuntimeCollectors(t *testing.T) {
	p := newTestPlugin(t)

	// Record a Bifrost metric so the push has a non-trivial payload.
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 3, CompletionTokens: 2, TotalTokens: 5},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "openai", "m", "m")
	if _, _, err := p.PostLLMHook(newHookContext(schemas.ChatCompletionRequest), resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}
	waitForCounter(t, p.registry, "bifrost_input_tokens_total", 3)

	bodies := make(chan []byte, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		select {
		case bodies <- body:
		default:
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := &PushGatewayConfig{
		Enabled:        true,
		PushGatewayURL: schemas.NewSecretVar(srv.URL),
		PushInterval:   3600, // long, so only the immediate initial push fires during the test
	}
	if err := p.EnablePushGateway(cfg); err != nil {
		t.Fatalf("EnablePushGateway: %v", err)
	}
	defer p.DisablePushGateway()

	select {
	case body := <-bodies:
		if !bytes.Contains(body, []byte("bifrost_input_tokens_total")) {
			t.Error("pushed payload missing Bifrost metric bifrost_input_tokens_total")
		}
		if bytes.Contains(body, []byte("go_goroutines")) || bytes.Contains(body, []byte("process_cpu_seconds_total")) {
			t.Error("pushed payload unexpectedly contains Go/process runtime collectors (should be push-excluded)")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fake push gateway received no push within 5s")
	}
}

func boolPtr(b bool) *bool { return &b }

// TestApplyCustomLabels covers applyCustomLabels' resolution behavior: values
// sourced from x-bf-dim-* dimensions, values from a direct typed context key,
// and dimension precedence when both are present. Header-level exclusion of the
// removed x-bf-prom-* prefix is enforced upstream in the HTTP transport, not here.
func TestApplyCustomLabels(t *testing.T) {
	tests := []struct {
		name         string
		customLabels []string
		dimensions   map[string]string
		typedKeys    map[string]string // set via ctx.SetValue(BifrostContextKey(k), v)
		want         map[string]string
	}{
		{
			name:         "resolves from dimensions",
			customLabels: []string{"environment"},
			dimensions:   map[string]string{"environment": "production"},
			want:         map[string]string{"environment": "production"},
		},
		{
			name:         "resolves from direct typed context key",
			customLabels: []string{"tenant"},
			typedKeys:    map[string]string{"tenant": "acme"},
			want:         map[string]string{"tenant": "acme"},
		},
		{
			name:         "dimension takes precedence over typed key",
			customLabels: []string{"region"},
			dimensions:   map[string]string{"region": "us-east-1"},
			typedKeys:    map[string]string{"region": "eu-west-1"},
			want:         map[string]string{"region": "us-east-1"},
		},
		{
			name:         "label absent from all sources is not emitted",
			customLabels: []string{"missing"},
			want:         map[string]string{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
			if tt.dimensions != nil {
				ctx.SetValue(schemas.BifrostContextKeyDimensions, tt.dimensions)
			}
			for k, v := range tt.typedKeys {
				ctx.SetValue(schemas.BifrostContextKey(k), v)
			}

			p := &PrometheusPlugin{customLabels: tt.customLabels}
			got := map[string]string{}
			p.applyCustomLabels(ctx, got)

			if len(got) != len(tt.want) {
				t.Fatalf("label count = %d, want %d (got %v)", len(got), len(tt.want), got)
			}
			for k, v := range tt.want {
				if got[k] != v {
					t.Errorf("label %q = %q, want %q", k, got[k], v)
				}
			}
		})
	}
}

// TestSpliceLabelValues pins the final label-value ordering produced for the latency,
// error, and cache-hit metrics: default labels first, then the metric's extra values
// (is_success / status_code+error_type / cache_type), then the custom labels. Metric
// vectors match values to label names purely by position, so any reordering here
// silently attributes values to the wrong labels.
func TestSpliceLabelValues(t *testing.T) {
	defaults := []string{"openai", "gpt-4o", "chat"} // provider, model, method
	custom := []string{"team-a", "env-prod"}         // custom dimension labels
	base := append(append([]string{}, defaults...), custom...)

	tests := []struct {
		name   string
		in     []string
		extras []string
		want   []string
	}{
		{
			name:   "latency is_success between defaults and custom labels",
			in:     base,
			extras: []string{"true"},
			want:   []string{"openai", "gpt-4o", "chat", "true", "team-a", "env-prod"},
		},
		{
			name:   "error status_code and error_type keep their order",
			in:     base,
			extras: []string{"429", "rate_limit"},
			want:   []string{"openai", "gpt-4o", "chat", "429", "rate_limit", "team-a", "env-prod"},
		},
		{
			name:   "cache_type between defaults and custom labels",
			in:     base,
			extras: []string{"semantic"},
			want:   []string{"openai", "gpt-4o", "chat", "semantic", "team-a", "env-prod"},
		},
		{
			name:   "no custom labels appends extras at the end",
			in:     defaults,
			extras: []string{"true"},
			want:   []string{"openai", "gpt-4o", "chat", "true"},
		},
		{
			name:   "no extras returns the input unchanged",
			in:     base,
			extras: nil,
			want:   []string{"openai", "gpt-4o", "chat", "team-a", "env-prod"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := slices.Clone(tt.in)
			got := spliceLabelValues(tt.in, len(defaults), tt.extras...)
			if !slices.Equal(got, tt.want) {
				t.Errorf("spliceLabelValues() = %v, want %v", got, tt.want)
			}
			if !slices.Equal(tt.in, before) {
				t.Errorf("input mutated: %v, was %v", tt.in, before)
			}
		})
	}
}

// gaugeValue gathers the named gauge family and returns the value of the single series whose
// labels all match, and whether such a series exists at all (a key the plugin never touched
// has no series, which is the "unchanged" the docs promise for model failures).
func gaugeValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) (float64, bool) {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range fams {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			matched := 0
			for _, lp := range m.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && lp.GetValue() == want {
					matched++
				}
			}
			if matched == len(labels) {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// TestProviderKeyUpSkipsModelAndRegionFailures pins the bifrost_provider_key_up contract the
// docs describe: a failed attempt marks its key 0, except when the failure says nothing about
// the key's health: a model this key cannot reach or that was retired (model_access,
// model_gone), or a region block that may be the gateway's location (region_blocked). Those
// leave the key's gauge untouched. A caller's cancellation carries no fail_reason, since the caller
// leaving says nothing about the key, so it leaves the gauge untouched too; a timeout carries one and
// marks the key down. The key that finally served is marked 1 either way.
func TestProviderKeyUpSkipsModelAndRegionFailures(t *testing.T) {
	cases := []struct {
		name       string
		class      schemas.FailureClass
		failReason string
		status     int
		wantSeries bool
	}{
		{"credential failure marks the key down", schemas.FailureClassCredential, "authentication_error", 401, true},
		{"rate limit marks the key down", schemas.FailureClassRateLimit, "rate_limit_error", 429, true},
		{"model_access leaves the key untouched", schemas.FailureClassModelAccess, "model_access_error", 404, false},
		{"model_gone leaves the key untouched", schemas.FailureClassModelGone, "model_retired_error", 404, false},
		{"region_blocked leaves the key untouched", schemas.FailureClassRegionBlocked, "region_blocked_error", 400, false},
		{"timeout marks the key down", schemas.FailureClassTimeout, schemas.RequestTimedOut, 504, true},
		{"a cancellation, with no fail_reason, leaves the key untouched", schemas.FailureClassCancelled, "", 499, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
				Usage: &schemas.BifrostLLMUsage{PromptTokens: 1, CompletionTokens: 1, TotalTokens: 2},
			}}
			resp.PopulateExtraFields(schemas.ChatCompletionRequest, schemas.OpenAI, "gpt-4o", "gpt-4o")

			status := tc.status
			var failReason *string
			if tc.failReason != "" {
				failReason = &tc.failReason
			}
			ctx := newHookContext(schemas.ChatCompletionRequest)
			ctx.SetValue(schemas.BifrostContextKeySelectedKeyID, "key-b")
			ctx.SetValue(schemas.BifrostContextKeySelectedKeyName, "Key B")
			ctx.SetValue(schemas.BifrostContextKeyNumberOfRetries, 1)
			ctx.SetValue(schemas.BifrostContextKeyAttemptTrail, []schemas.KeyAttemptRecord{
				{Attempt: 0, KeyID: "key-a", KeyName: "Key A", FailReason: failReason, FailureClass: tc.class, StatusCode: &status, TriggeredRotation: true},
				{Attempt: 1, KeyID: "key-b", KeyName: "Key B"},
			})
			if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
				t.Fatalf("PostLLMHook: %v", err)
			}
			// The key-health writes precede this counter in the same goroutine.
			waitForCounter(t, p.registry, "bifrost_upstream_requests_total", 1)

			got, ok := gaugeValue(t, p.registry, "bifrost_provider_key_up", map[string]string{"provider": "openai", "key_id": "key-a", "key_name": "Key A"})
			if tc.wantSeries && (!ok || got != 0) {
				t.Errorf("key-a gauge present=%v value=%v after %s failure, want 0", ok, got, tc.class)
			}
			if !tc.wantSeries && ok {
				t.Errorf("key-a gauge set to %v after %s failure, want untouched (no series): that failure says nothing about the key's health", got, tc.class)
			}
			if got, ok := gaugeValue(t, p.registry, "bifrost_provider_key_up", map[string]string{"provider": "openai", "key_id": "key-b", "key_name": "Key B"}); !ok || got != 1 {
				t.Errorf("key-b gauge present=%v value=%v, want 1 for the key that served", ok, got)
			}
		})
	}
}

// TestInferenceTelemetrySimpleSuccess: simple non-streaming success increments requests once.
func TestInferenceTelemetrySimpleSuccess(t *testing.T) {
	p := newTestPlugin(t)
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	p.PreLLMHook(ctx, &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Provider: "qwen-kv-router", Model: "ai-server1-local"}})
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	waitForCounter(t, p.registry, "ai_inference_executions_total", 1)
	if got := counterTotal(t, p.registry, "ai_inference_dispatches_total"); got != 1 {
		t.Errorf("dispatches = %v, want 1", got)
	}
	if got := gaugeTotal(t, p.registry, "ai_inference_inflight"); got != 0 {
		t.Errorf("inflight = %v, want 0", got)
	}
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "success"); got != 1 {
		t.Errorf("success outcome = %v, want 1", got)
	}
}

// TestInferenceTelemetryStreamOpenNotSuccess: stream open (not final) does not count success.
func TestInferenceTelemetryStreamOpenNotSuccess(t *testing.T) {
	p := newTestPlugin(t)
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 1, TotalTokens: 11},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionStreamRequest)
	resp.PopulateExtraFields(schemas.ChatCompletionStreamRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, false)

	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	if got := counterTotal(t, p.registry, "ai_inference_requests_total"); got != 0 {
		t.Errorf("stream open requests = %v, want 0 (intermediate chunks don't count)", got)
	}
}

// TestInferenceTelemetryStreamTerminalCountsOnce: stream terminal counts once, not per chunk.
func TestInferenceTelemetryStreamTerminalCountsOnce(t *testing.T) {
	p := newTestPlugin(t)
	provider := "qwen-kv-router"
	model := "ai-server1-local"
	ctx := newHookContext(schemas.ChatCompletionStreamRequest)

	for _, isFinal := range []bool{false, true} {
		resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
			Usage: &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
		}}
		resp.PopulateExtraFields(schemas.ChatCompletionStreamRequest, schemas.ModelProvider(provider), model, model)
		ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, isFinal)

		if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
			t.Fatalf("PostLLMHook (isFinal=%v): %v", isFinal, err)
		}
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "success"); got != 1 {
		t.Errorf("success outcome after 2 chunks (1 final) = %v, want 1", got)
	}
}

// TestInferenceTelemetryDisconnectReleasesInflightCancelled: disconnect releases inflight and counts cancelled.
func TestInferenceTelemetryDisconnectReleasesInflightCancelled(t *testing.T) {
	p := newTestPlugin(t)
	// Disconnect/client context cancelled = no response, error with cancelled marker
	bifrostErr := &schemas.BifrostError{
		Error:       &schemas.ErrorField{Message: "context cancelled"},
		StatusCode:  nil,
		ExtraFields: schemas.BifrostErrorExtraFields{},
	}
	// Core populates provider/model on the ctx-done error (newBifrostCtxDoneError + PopulateExtraFields).
	bifrostErr.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	p.PreLLMHook(ctx, &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest, ChatRequest: &schemas.BifrostChatRequest{Provider: "qwen-kv-router", Model: "ai-server1-local"}})
	if got := gaugeTotal(t, p.registry, "ai_inference_inflight"); got != 1 {
		t.Fatalf("inflight after dispatch = %v, want 1", got)
	}
	ctx.Cancel()
	if _, _, err := p.PostLLMHook(ctx, nil, bifrostErr); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "cancelled"); got != 1 {
		t.Errorf("cancelled outcome (disconnect) = %v, want 1", got)
	}
	waitForCounter(t, p.registry, "ai_inference_executions_total", 1)
	if got := gaugeTotal(t, p.registry, "ai_inference_inflight"); got != 0 {
		t.Errorf("inflight after disconnect = %v, want 0", got)
	}
}

// TestInferenceTelemetryErrorAfterFirstChunk: error after first chunk counts error once.
func TestInferenceTelemetryErrorAfterFirstChunk(t *testing.T) {
	p := newTestPlugin(t)

	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 1, TotalTokens: 11},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true) // Final chunk with error

	bifrostErr := &schemas.BifrostError{
		Error:      &schemas.ErrorField{Message: "stream error"},
		StatusCode: ptrInt(500),
	}

	if _, _, err := p.PostLLMHook(ctx, resp, bifrostErr); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "error"); got != 1 {
		t.Errorf("error outcome (after first chunk) = %v, want 1", got)
	}
}

// TestInferenceTelemetryDuplicateFinalizationCountsOnce: duplicate finalization guard ensures idempotence.
func TestInferenceTelemetryDuplicateFinalizationCountsOnce(t *testing.T) {
	p := newTestPlugin(t)
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, true)

	// Call PostLLMHook twice with the same context (simulating duplicate terminal call)
	for i := 0; i < 2; i++ {
		if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
			t.Fatalf("PostLLMHook (attempt %d): %v", i+1, err)
		}
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	if got := counterTotal(t, p.registry, "ai_inference_requests_total"); got != 1 {
		t.Errorf("after duplicate finalization = %v, want 1 (once-guard should prevent double-count)", got)
	}
}

// TestInferenceTelemetryPreDispatchFailureNotExecution: pre-dispatch rejection (no provider) is not an execution.
func TestInferenceTelemetryPreDispatchFailureNotExecution(t *testing.T) {
	p := newTestPlugin(t)

	ctx := newHookContext(schemas.ChatCompletionRequest)
	// Omit provider entirely (pre-dispatch rejection)
	if _, _, err := p.PostLLMHook(ctx, nil, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	time.Sleep(50 * time.Millisecond)
	if got := counterTotal(t, p.registry, "ai_inference_executions_total"); got != 0 {
		t.Errorf("pre-dispatch executions = %v, want 0", got)
	}
	if got := counterTotal(t, p.registry, "ai_inference_requests_total"); got != 0 {
		t.Errorf("pre-dispatch requests = %v, want 0", got)
	}
}

// TestInferenceTelemetryNonInferenceRequestsNotCounted: non-inference request types are excluded.
func TestInferenceTelemetryNonInferenceRequestsNotCounted(t *testing.T) {
	for _, reqType := range []schemas.RequestType{schemas.CountTokensRequest, schemas.ListModelsRequest} {
		t.Run(string(reqType), func(t *testing.T) {
			p := newTestPlugin(t)
			resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
				Usage: &schemas.BifrostLLMUsage{PromptTokens: 5, CompletionTokens: 0, TotalTokens: 5},
			}}
			resp.PopulateExtraFields(reqType, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

			ctx := newHookContext(reqType)
			if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
				t.Fatalf("PostLLMHook: %v", err)
			}

			time.Sleep(50 * time.Millisecond)
			if got := counterTotal(t, p.registry, "ai_inference_requests_total"); got != 0 {
				t.Errorf("%s inference requests = %v, want 0", reqType, got)
			}
		})
	}
}

// Metrics built their label sets by appending to one shared slice, so a spliced name
// (is_success etc.) got overwritten by a custom label and Gather failed with a
// duplicate. Needs both user_labels_enabled and custom labels to reproduce.
func TestLabelSetsAreNotAliased(t *testing.T) {
	log := bifrost.NewDefaultLogger(schemas.LogLevelError)
	for _, tc := range []struct {
		name       string
		userLabels bool
		custom     []string
	}{
		{"both on", true, []string{"user-email"}},
		{"custom only", false, []string{"user-email"}},
		{"user labels only", true, nil},
		{"neither", false, nil},
		{"several custom", true, []string{"user-email", "tenant", "region"}},
		{"many custom", true, manyLabels(50)},
		// A custom label naming one of the per-metric labels used to duplicate it on that
		// metric and panic during registration, which took the gateway down at boot.
		{"collides with spliced label", true, []string{"is_success"}},
		{"collides with error metric labels", false, []string{"status_code", "error_type"}},
		{"collides with cache label", false, []string{"cache_type"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{CustomLabels: tc.custom}
			if tc.userLabels {
				cfg.UserLabelsEnabled = boolPtr(true)
			}
			p, err := Init(cfg, nil, log)
			if err != nil {
				t.Fatalf("Init: %v", err)
			}
			defer p.Cleanup()

			// The spliced metric is the one that aliased; assert its set directly.
			want := append(append([]string{}, p.defaultBifrostLabels...), "is_success")
			want = append(want, p.customLabels...)
			seen := map[string]bool{}
			for _, l := range want {
				if seen[l] {
					t.Errorf("duplicate label %q in set of %d", l, len(want))
				}
				seen[l] = true
			}

			p.UpstreamLatencySeconds.WithLabelValues(make([]string, len(want))...).Observe(1)
			if _, err := p.GetMetricsGatherer().Gather(); err != nil {
				t.Fatalf("Gather failed (/metrics would 500): %v", err)
			}
		})
	}
}

func manyLabels(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = "custom_" + strconv.Itoa(i)
	}
	return out
}

// Init registers every metric through promauto, which panics rather than returning an
// error. At boot that killed the process over a stored config value, so Init recovers and
// reports the failure instead.
func TestInitReturnsErrorOnRegistrationConflict(t *testing.T) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewCounterVec(
		prometheus.CounterOpts{Name: "http_requests_total", Help: "conflicting registration"},
		[]string{"path", "method", "status"},
	))

	p, err := Init(&Config{Registry: registry}, nil, bifrost.NewDefaultLogger(schemas.LogLevelError))
	if err == nil {
		t.Fatal("Init succeeded despite a conflicting metric registration; a panic here takes the gateway down at boot")
	}
	if p != nil {
		t.Fatalf("Init returned a plugin alongside the error: %v", p)
	}
}

// overheadResponse is a minimal chat response PostLLMHook accepts as a completed request.
func overheadResponse() *schemas.BifrostResponse {
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "openai", "m", "m")
	return resp
}

// waitForOverheadSeries polls until bifrost_overhead_latency_microseconds has want series.
func waitForOverheadSeries(t *testing.T, p *PrometheusPlugin, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := testutil.CollectAndCount(p.OverheadLatencyMicros)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("bifrost_overhead_latency_microseconds series = %d, want %d (timed out)", got, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The HTTP server runs transport hooks on one BifrostContext and LLM hooks on a separate
// handler context seeded from it; values set on the handler context never flow back. The
// scalar overhead histogram was never observed over HTTP because of that split.
func TestOverheadLatencyRecordedAcrossTransportAndHandlerContexts(t *testing.T) {
	p := newTestPlugin(t)
	transportCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	if _, err := p.HTTPTransportPreHook(transportCtx, &schemas.HTTPRequest{}); err != nil {
		t.Fatalf("HTTPTransportPreHook: %v", err)
	}
	// Mirrors TransportInterceptorMiddleware -> fasthttp user values -> ConvertToBifrostContext.
	handlerCtx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
	for k, v := range transportCtx.GetUserValues() {
		handlerCtx.SetValue(k, v)
	}
	handlerCtx.ResetUpstreamLatency()
	if _, _, err := p.PreLLMHook(handlerCtx, &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest}); err != nil {
		t.Fatalf("PreLLMHook: %v", err)
	}
	schemas.AddUpstreamLatency(handlerCtx, time.Millisecond)
	if _, _, err := p.PostLLMHook(handlerCtx, overheadResponse(), nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}
	if err := p.HTTPTransportPostHook(transportCtx, &schemas.HTTPRequest{}, &schemas.HTTPResponse{}); err != nil {
		t.Fatalf("HTTPTransportPostHook: %v", err)
	}
	if got := testutil.CollectAndCount(p.OverheadLatencyMicros); got != 1 {
		t.Fatalf("bifrost_overhead_latency_microseconds series = %d, want 1", got)
	}
	// The LLM-hook goroutine must not record a second observation for an HTTP request.
	time.Sleep(50 * time.Millisecond)
	if got := histogramSampleCount(t, p.registry, "bifrost_overhead_latency_microseconds"); got != 1 {
		t.Fatalf("bifrost_overhead_latency_microseconds samples = %d, want 1", got)
	}
}

// runHTTPRequest drives one request through the plugin the way the HTTP server does: transport
// hooks on one context, LLM hooks on a separate handler context seeded from it. The LLM hooks get
// a plugin-scoped context that is released when they return, as the real pipeline does.
func runHTTPRequest(t *testing.T, p *PrometheusPlugin, reqType schemas.RequestType, transportAge, upstream time.Duration, result *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) {
	t.Helper()
	transportCtx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	if _, err := p.HTTPTransportPreHook(transportCtx, &schemas.HTTPRequest{}); err != nil {
		t.Fatalf("HTTPTransportPreHook: %v", err)
	}
	slot := transportCtx.Value(overheadSlotKey).(*overheadSlot)
	slot.start = time.Now().Add(-transportAge)
	handlerCtx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
	for k, v := range transportCtx.GetUserValues() {
		handlerCtx.SetValue(k, v)
	}
	handlerCtx.ResetUpstreamLatency()
	name := PluginName
	pre := handlerCtx.WithPluginScope(&name)
	if _, _, err := p.PreLLMHook(pre, &schemas.BifrostRequest{RequestType: reqType}); err != nil {
		t.Fatalf("PreLLMHook: %v", err)
	}
	pre.ReleasePluginScope()
	schemas.AddUpstreamLatency(handlerCtx, upstream)
	post := handlerCtx.WithPluginScope(&name)
	if _, _, err := p.PostLLMHook(post, result, bifrostErr); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}
	post.ReleasePluginScope()
	if err := p.HTTPTransportPostHook(transportCtx, &schemas.HTTPRequest{}, &schemas.HTTPResponse{}); err != nil {
		t.Fatalf("HTTPTransportPostHook: %v", err)
	}
}

// histogramSum sums the observed values across every series of a histogram family.
func histogramSum(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var sum float64
	for _, mf := range fams {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			sum += m.GetHistogram().GetSampleSum()
		}
	}
	return sum
}

// The observed value is the transport window minus upstream: 50ms - 20ms is ~30ms.
func TestOverheadLatencyValueIsTransportWindowMinusUpstream(t *testing.T) {
	p := newTestPlugin(t)
	runHTTPRequest(t, p, schemas.ChatCompletionRequest, 50*time.Millisecond, 20*time.Millisecond, overheadResponse(), nil)
	if got := histogramSampleCount(t, p.registry, "bifrost_overhead_latency_microseconds"); got != 1 {
		t.Fatalf("samples = %d, want 1", got)
	}
	if got := histogramSum(t, p.registry, "bifrost_overhead_latency_microseconds"); got < 30000 || got >= 45000 {
		t.Fatalf("overhead = %vus, want ~30000us (50ms window minus 20ms upstream)", got)
	}
}

// Upstream longer than the transport window clamps to zero rather than going negative.
func TestOverheadLatencyClampsAtZero(t *testing.T) {
	p := newTestPlugin(t)
	runHTTPRequest(t, p, schemas.ChatCompletionRequest, 10*time.Millisecond, 100*time.Millisecond, overheadResponse(), nil)
	if got := histogramSampleCount(t, p.registry, "bifrost_overhead_latency_microseconds"); got != 1 {
		t.Fatalf("samples = %d, want 1", got)
	}
	if got := histogramSum(t, p.registry, "bifrost_overhead_latency_microseconds"); got != 0 {
		t.Fatalf("overhead = %vus, want 0 (clamped)", got)
	}
}

// A plugin short-circuit rejecting a stream request runs post hooks with an error and no
// stream-end indicator. That still ends the request, so its overhead is recorded.
func TestOverheadLatencyRecordedForStreamShortCircuitError(t *testing.T) {
	p := newTestPlugin(t)
	runHTTPRequest(t, p, schemas.ResponsesStreamRequest, 10*time.Millisecond, 0, nil, streamError(schemas.ResponsesStreamRequest, 429))
	if got := histogramSampleCount(t, p.registry, "bifrost_overhead_latency_microseconds"); got != 1 {
		t.Fatalf("samples = %d, want 1: a rejected stream request recorded no overhead", got)
	}
}

// Go SDK callers have no transport hooks, so PostLLMHook records overhead itself.
func TestOverheadLatencyRecordedForSDKCaller(t *testing.T) {
	p := newTestPlugin(t)
	ctx := schemas.NewBifrostContext(context.Background(), time.Now().Add(time.Minute))
	ctx.ResetUpstreamLatency()
	if _, _, err := p.PreLLMHook(ctx, &schemas.BifrostRequest{RequestType: schemas.ChatCompletionRequest}); err != nil {
		t.Fatalf("PreLLMHook: %v", err)
	}
	if _, _, err := p.PostLLMHook(ctx, overheadResponse(), nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}
	waitForOverheadSeries(t, p, 1)
}

// histogramSampleCount sums the observation count across every series of a histogram family.
func histogramSampleCount(t *testing.T, reg *prometheus.Registry, name string) uint64 {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var n uint64
	for _, mf := range fams {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			n += m.GetHistogram().GetSampleCount()
		}
	}
	return n
}

// BenchmarkTransportOverheadHooks covers the per-request transport work: slot stamp,
// LLM-hook capture handoff, and the scalar overhead observation.
func BenchmarkTransportOverheadHooks(b *testing.B) {
	p, err := Init(&Config{}, nil, bifrost.NewDefaultLogger(schemas.LogLevelError))
	if err != nil {
		b.Fatalf("Init: %v", err)
	}
	labels := make([]string, len(p.defaultBifrostLabels))
	root := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	root.ResetUpstreamLatency()
	req := &schemas.HTTPRequest{}
	resp := &schemas.HTTPResponse{}
	b.ReportAllocs()
	for b.Loop() {
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		_, _ = p.HTTPTransportPreHook(ctx, req)
		slot := ctx.Value(overheadSlotKey).(*overheadSlot)
		slot.capture.Store(&overheadCapture{labels: labels, root: root})
		_ = p.HTTPTransportPostHook(ctx, req, resp)
	}
}

// TestInferenceTelemetryMissingUsageUnknownCounter: missing usage goes to unknown counter, not 0 on main counter.
func TestInferenceTelemetryMissingUsageUnknownCounter(t *testing.T) {
	p := newTestPlugin(t)
	// Response with no usage
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: nil, // No usage
	}}
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_output_tokens_unknown_total", 1)
	if got := counterTotal(t, p.registry, "ai_inference_output_tokens_total"); got != 0 {
		t.Errorf("output tokens with missing usage = %v, want 0 (not counted as 0, tracked separately)", got)
	}
}

func TestInferenceModelPreservesAllowedChatGPTLabels(t *testing.T) {
	for _, model := range []string{
		"bifrost-chatgpt-gpt-6-astra",
		"bifrost-chatgpt-gpt-5.6-luna",
		"bifrost-chatgpt-gpt-5.6-terra",
		"bifrost-chatgpt-gpt-6.2-astra",
		"bifrost-chatgpt-gpt-6.2-sol",
		"bifrost-chatgpt-gpt-6.1-terra",
		"bifrost-chatgpt-gpt-6-luna",
	} {
		t.Run(model, func(t *testing.T) {
			if got := inferenceModel(model); got != model {
				t.Errorf("inferenceModel(%q) = %q, want exact model label", model, got)
			}
		})
	}
}

func TestInferenceModelBoundsUnsupportedLabels(t *testing.T) {
	if got := inferenceModel("unsupported-chatgpt-model"); got != "unknown" {
		t.Errorf("inferenceModel(unsupported) = %q, want unknown", got)
	}
}

// TestInferenceTelemetryLabelBounding: arbitrary model strings are bounded or normalized.
func TestInferenceTelemetryLabelBounding(t *testing.T) {
	p := newTestPlugin(t)
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Usage: &schemas.BifrostLLMUsage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15},
	}}
	// Use a model that gets normalized by PostLLMHook's schemas.NormalizeModelName
	resp.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")

	ctx := newHookContext(schemas.ChatCompletionRequest)
	if _, _, err := p.PostLLMHook(ctx, resp, nil); err != nil {
		t.Fatalf("PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	// Verify the model label is not "unknown" (bounded, normalized)
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_executions_total", "model", "unknown"); got > 0 {
		t.Errorf("unknown model labels present = %v, want 0 (model should be normalized)", got)
	}
}

func ptrInt(v int) *int { return &v }

func TestInferenceTelemetryFallbackFinalization(t *testing.T) {
	p := newTestPlugin(t)
	request := &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{
			Provider:  "qwen-kv-router",
			Model:     "ai-server1-local",
			Fallbacks: []schemas.Fallback{{Provider: "teamclaude-canary", Model: "claude-haiku-4-5"}},
		},
	}
	ctx := newHookContext(schemas.ChatCompletionRequest)

	p.PreLLMHook(ctx, request)
	primary := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{}}
	primary.PopulateExtraFields(schemas.ChatCompletionRequest, "qwen-kv-router", "ai-server1-local", "ai-server1-local")
	primaryErr := &schemas.BifrostError{Error: &schemas.ErrorField{Message: "primary failed"}, StatusCode: ptrInt(500)}
	if _, _, err := p.PostLLMHook(ctx, primary, primaryErr); err != nil {
		t.Fatalf("primary PostLLMHook: %v", err)
	}

	ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	p.PreLLMHook(ctx, request)
	fallback := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{}}
	fallback.PopulateExtraFields(schemas.ChatCompletionRequest, "teamclaude-canary", "claude-haiku-4-5", "claude-haiku-4-5")
	if _, _, err := p.PostLLMHook(ctx, fallback, nil); err != nil {
		t.Fatalf("fallback PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "success"); got != 1 {
		t.Errorf("fallback success outcome = %v, want 1", got)
	}
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "error"); got != 0 {
		t.Errorf("primary error outcome = %v, want 0", got)
	}
}

func TestInferenceTelemetryFallbackExhaustedFinalization(t *testing.T) {
	p := newTestPlugin(t)
	request := &schemas.BifrostRequest{
		RequestType: schemas.ChatCompletionRequest,
		ChatRequest: &schemas.BifrostChatRequest{
			Provider:  "qwen-kv-router",
			Model:     "ai-server1-local",
			Fallbacks: []schemas.Fallback{{Provider: "teamclaude-canary", Model: "claude-haiku-4-5"}},
		},
	}
	ctx := newHookContext(schemas.ChatCompletionRequest)
	ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	p.PreLLMHook(ctx, request)
	attempt := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{}}
	attempt.PopulateExtraFields(schemas.ChatCompletionRequest, "teamclaude-canary", "claude-haiku-4-5", "claude-haiku-4-5")
	attemptErr := &schemas.BifrostError{Error: &schemas.ErrorField{Message: "fallback failed"}, StatusCode: ptrInt(500)}
	if _, _, err := p.PostLLMHook(ctx, attempt, attemptErr); err != nil {
		t.Fatalf("fallback PostLLMHook: %v", err)
	}

	waitForCounter(t, p.registry, "ai_inference_requests_total", 1)
	if got := counterTotalWithLabel(t, p.registry, "ai_inference_requests_total", "outcome", "error"); got != 1 {
		t.Errorf("exhausted fallback error outcome = %v, want 1", got)
	}
}

// bRouterBuckets is B_ROUTER from the frozen local-ai-observability contract.
var bRouterBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 45, 60, 90, 120, 180, 300, 600, 900}

func localChatRequest(reqType schemas.RequestType, provider schemas.ModelProvider, model string, fallbacks ...schemas.Fallback) *schemas.BifrostRequest {
	return &schemas.BifrostRequest{
		RequestType: reqType,
		ChatRequest: &schemas.BifrostChatRequest{Provider: provider, Model: model, Fallbacks: fallbacks},
	}
}

func chatChunk(reqType schemas.RequestType, provider schemas.ModelProvider, model string, content, role *string) *schemas.BifrostResponse {
	resp := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{
		Choices: []schemas.BifrostResponseChoice{{
			ChatStreamResponseChoice: &schemas.ChatStreamResponseChoice{
				Delta: &schemas.ChatStreamResponseChoiceDelta{Content: content, Role: role},
			},
		}},
	}}
	resp.PopulateExtraFields(reqType, provider, model, model)
	return resp
}

// seriesWith visits every series of the named family whose labels include all of labels.
// The client_model types are not named so the test adds no direct dependency.
func seriesWith(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string, visit func(counter float64, histCount uint64)) {
	t.Helper()
	fams, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range fams {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			matched := 0
			for _, lp := range m.GetLabel() {
				if want, ok := labels[lp.GetName()]; ok && lp.GetValue() == want {
					matched++
				}
			}
			if matched == len(labels) {
				visit(m.GetCounter().GetValue(), m.GetHistogram().GetSampleCount())
			}
		}
	}
}

func counterWith(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	var sum float64
	seriesWith(t, reg, name, labels, func(c float64, _ uint64) { sum += c })
	return sum
}

func histCountWith(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) uint64 {
	t.Helper()
	var n uint64
	seriesWith(t, reg, name, labels, func(_ float64, h uint64) { n += h })
	return n
}

func TestBifrostLocalStreamSuccessMetrics(t *testing.T) {
	p := newTestPlugin(t)
	st := schemas.ChatCompletionStreamRequest
	ctx := newHookContext(st)
	if _, _, err := p.PreLLMHook(ctx, localChatRequest(st, "qwen-kv-router", "ai-server1-local")); err != nil {
		t.Fatalf("PreLLMHook: %v", err)
	}
	role, empty, text := "assistant", "", "hi"
	chunks := []struct {
		resp  *schemas.BifrostResponse
		final bool
	}{
		{chatChunk(st, "qwen-kv-router", "ai-server1-local", nil, &role), false},  // role only, no content
		{chatChunk(st, "qwen-kv-router", "ai-server1-local", &empty, nil), false}, // empty content
		{chatChunk(st, "qwen-kv-router", "ai-server1-local", &text, nil), false},  // first content chunk
		{chatChunk(st, "qwen-kv-router", "ai-server1-local", &text, nil), false},
		{chatChunk(st, "qwen-kv-router", "ai-server1-local", nil, nil), true},
	}
	for i, c := range chunks {
		ctx.SetValue(schemas.BifrostContextKeyStreamEndIndicator, c.final)
		if _, _, err := p.PostLLMHook(ctx, c.resp, nil); err != nil {
			t.Fatalf("PostLLMHook chunk %d: %v", i, err)
		}
	}

	route := map[string]string{"route": "chat_completion_stream"}
	if got := counterWith(t, p.registry, "ai_bifrost_local_requests_total", route); got != 1 {
		t.Errorf("local requests = %v, want 1", got)
	}
	if got := counterWith(t, p.registry, "ai_bifrost_local_request_terminals_total", map[string]string{"route": "chat_completion_stream", "outcome": "success"}); got != 1 {
		t.Errorf("local terminals success = %v, want 1", got)
	}
	if got := counterTotal(t, p.registry, "ai_bifrost_local_request_terminals_total"); got != 1 {
		t.Errorf("local terminals total = %v, want 1", got)
	}
	if got := histCountWith(t, p.registry, "ai_bifrost_local_ttft_seconds", route); got != 1 {
		t.Errorf("local ttft count = %v, want 1", got)
	}
	if got := histCountWith(t, p.registry, "ai_bifrost_request_duration_seconds", map[string]string{"route": "chat_completion_stream", "environment": "local", "outcome": "success"}); got != 1 {
		t.Errorf("duration{environment=local} count = %v, want 1", got)
	}
}

func TestBifrostLocalRefusedWithoutFallback(t *testing.T) {
	for _, tc := range []struct {
		name string
		mark func(*schemas.BifrostError)
	}{
		{"parsed_local_reason", func(e *schemas.BifrostError) { e.ExtraFields.LocalReason = "backend_busy" }},
		{"raw_response_lpcache", func(e *schemas.BifrostError) {
			e.ExtraFields.RawResponse = map[string]interface{}{"lpcache": map[string]interface{}{"local_reason": "backend_busy"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestPlugin(t)
			ct := schemas.ChatCompletionRequest
			ctx := newHookContext(ct)
			p.PreLLMHook(ctx, localChatRequest(ct, "qwen-kv-router", "ai-server1-local"))
			refusal := &schemas.BifrostError{Error: &schemas.ErrorField{Message: "busy"}, StatusCode: ptrInt(503)}
			tc.mark(refusal)
			refusal.PopulateExtraFields(ct, "qwen-kv-router", "ai-server1-local", "ai-server1-local")
			if _, _, err := p.PostLLMHook(ctx, nil, refusal); err != nil {
				t.Fatalf("PostLLMHook: %v", err)
			}
			if got := counterWith(t, p.registry, "ai_bifrost_local_request_terminals_total", map[string]string{"route": "chat_completion", "outcome": "local_refused"}); got != 1 {
				t.Errorf("local_refused = %v, want 1", got)
			}
			if got := counterTotal(t, p.registry, "ai_bifrost_local_request_terminals_total"); got != 1 {
				t.Errorf("terminals total = %v, want 1", got)
			}
			if got := histCountWith(t, p.registry, "ai_bifrost_request_duration_seconds", map[string]string{"environment": "local", "outcome": "error"}); got != 1 {
				t.Errorf("duration{local,error} = %v, want 1", got)
			}
			if got := histCountWith(t, p.registry, "ai_bifrost_local_ttft_seconds", nil); got != 0 {
				t.Errorf("ttft on refusal = %v, want 0", got)
			}
		})
	}
}

// A local 5xx without lpcache.local_reason is a plain error, not a refusal.
func TestBifrostLocalErrorWithoutLocalReasonIsError(t *testing.T) {
	p := newTestPlugin(t)
	ct := schemas.ChatCompletionRequest
	ctx := newHookContext(ct)
	p.PreLLMHook(ctx, localChatRequest(ct, "qwen-kv-router", "ai-server1-local"))
	e := &schemas.BifrostError{Error: &schemas.ErrorField{Message: "boom"}, StatusCode: ptrInt(503)}
	e.ExtraFields.LocalReason = "not-allowlisted"
	e.PopulateExtraFields(ct, "qwen-kv-router", "ai-server1-local", "ai-server1-local")
	p.PostLLMHook(ctx, nil, e)
	if got := counterWith(t, p.registry, "ai_bifrost_local_request_terminals_total", map[string]string{"outcome": "error"}); got != 1 {
		t.Errorf("error = %v, want 1", got)
	}
	if got := counterWith(t, p.registry, "ai_bifrost_local_request_terminals_total", map[string]string{"outcome": "local_refused"}); got != 0 {
		t.Errorf("local_refused = %v, want 0", got)
	}
}

// A local refusal followed by a successful cloud fallback ends as success, counted once.
func TestBifrostLocalRefusalThenFallbackSuccess(t *testing.T) {
	p := newTestPlugin(t)
	ct := schemas.ChatCompletionRequest
	req := localChatRequest(ct, "qwen-kv-router", "ai-server1-local", schemas.Fallback{Provider: "teamclaude-canary", Model: "claude-haiku-4-5"})
	ctx := newHookContext(ct)
	p.PreLLMHook(ctx, req)
	refusal := &schemas.BifrostError{Error: &schemas.ErrorField{Message: "busy"}, StatusCode: ptrInt(503)}
	refusal.ExtraFields.LocalReason = "backend_busy"
	refusal.PopulateExtraFields(ct, "qwen-kv-router", "ai-server1-local", "ai-server1-local")
	p.PostLLMHook(ctx, nil, refusal)

	ctx.SetValue(schemas.BifrostContextKeyFallbackIndex, 1)
	p.PreLLMHook(ctx, req)
	ok := &schemas.BifrostResponse{ChatResponse: &schemas.BifrostChatResponse{}}
	ok.PopulateExtraFields(ct, "teamclaude-canary", "claude-haiku-4-5", "claude-haiku-4-5")
	p.PostLLMHook(ctx, ok, nil)

	if got := counterTotal(t, p.registry, "ai_bifrost_local_requests_total"); got != 1 {
		t.Errorf("local requests = %v, want 1", got)
	}
	if got := counterWith(t, p.registry, "ai_bifrost_local_request_terminals_total", map[string]string{"outcome": "success"}); got != 1 {
		t.Errorf("terminal success = %v, want 1", got)
	}
	if got := counterTotal(t, p.registry, "ai_bifrost_local_request_terminals_total"); got != 1 {
		t.Errorf("terminals total = %v, want 1", got)
	}
	if got := histCountWith(t, p.registry, "ai_bifrost_request_duration_seconds", map[string]string{"environment": "cloud", "outcome": "success"}); got != 1 {
		t.Errorf("duration{cloud,success} = %v, want 1", got)
	}
	if got := histCountWith(t, p.registry, "ai_bifrost_request_duration_seconds", nil); got != 1 {
		t.Errorf("duration total = %v, want 1", got)
	}
}

// Cloud-only traffic records duration but never the local families.
func TestBifrostCloudRequestNotLocal(t *testing.T) {
	p := newTestPlugin(t)
	ct := schemas.ChatCompletionRequest
	ctx := newHookContext(ct)
	p.PreLLMHook(ctx, localChatRequest(ct, "teamclaude-canary", "claude-haiku-4-5"))
	text := "x"
	p.PostLLMHook(ctx, chatChunk(ct, "teamclaude-canary", "claude-haiku-4-5", &text, nil), nil)
	if got := counterTotal(t, p.registry, "ai_bifrost_local_requests_total"); got != 0 {
		t.Errorf("local requests = %v, want 0", got)
	}
	if got := counterTotal(t, p.registry, "ai_bifrost_local_request_terminals_total"); got != 0 {
		t.Errorf("local terminals = %v, want 0", got)
	}
	if got := histCountWith(t, p.registry, "ai_bifrost_local_ttft_seconds", nil); got != 0 {
		t.Errorf("ttft = %v, want 0", got)
	}
	if got := histCountWith(t, p.registry, "ai_bifrost_request_duration_seconds", map[string]string{"route": "chat_completion", "environment": "cloud", "outcome": "success"}); got != 1 {
		t.Errorf("duration{cloud} = %v, want 1", got)
	}
}

// Request types outside the two chat routes map to route="other".
func TestBifrostLocalUnsupportedRouteIsOther(t *testing.T) {
	p := newTestPlugin(t)
	rt := schemas.ResponsesRequest
	ctx := newHookContext(rt)
	p.PreLLMHook(ctx, &schemas.BifrostRequest{RequestType: rt, ResponsesRequest: &schemas.BifrostResponsesRequest{Provider: "qwen-kv-router", Model: "ai-server1-local"}})
	resp := &schemas.BifrostResponse{ResponsesResponse: &schemas.BifrostResponsesResponse{}}
	resp.PopulateExtraFields(rt, "qwen-kv-router", "ai-server1-local", "ai-server1-local")
	p.PostLLMHook(ctx, resp, nil)
	if got := counterWith(t, p.registry, "ai_bifrost_local_requests_total", map[string]string{"route": "other"}); got != 1 {
		t.Errorf("local requests{other} = %v, want 1", got)
	}
	if got := counterWith(t, p.registry, "ai_bifrost_local_request_terminals_total", map[string]string{"route": "other", "outcome": "success"}); got != 1 {
		t.Errorf("terminals{other,success} = %v, want 1", got)
	}
	for _, r := range []string{"chat_completion", "chat_completion_stream"} {
		if got := counterWith(t, p.registry, "ai_bifrost_local_requests_total", map[string]string{"route": r}); got != 0 {
			t.Errorf("local requests{%s} = %v, want 0", r, got)
		}
	}
	if got := counterTotal(t, p.registry, "ai_bifrost_local_requests_total"); got != 1 {
		t.Errorf("local requests total = %v, want 1 (no unbounded route series)", got)
	}
}

func TestBifrostNewFamiliesAreExposedAtStartup(t *testing.T) {
	p := newTestPlugin(t)
	recorder := httptest.NewRecorder()
	promhttp.HandlerFor(p.registry, promhttp.HandlerOpts{}).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want %d", recorder.Code, http.StatusOK)
	}
	body := recorder.Body.String()

	for _, name := range []string{
		"ai_bifrost_local_requests_total",
		"ai_bifrost_local_request_terminals_total",
		"ai_bifrost_request_duration_seconds",
		"ai_bifrost_local_ttft_seconds",
		"ai_bifrost_process_start_seconds",
	} {
		if !strings.Contains(body, "# HELP "+name) || !strings.Contains(body, "# TYPE "+name) {
			t.Errorf("startup exposition missing HELP/TYPE for %s", name)
		}
	}

	for _, want := range []string{
		"ai_bifrost_local_requests_total{route=\"other\"} 0",
		"ai_bifrost_local_request_terminals_total{outcome=\"success\",route=\"other\"} 0",
		"ai_bifrost_request_duration_seconds_bucket{environment=\"unknown\",outcome=\"success\",route=\"other\",le=\"+Inf\"} 0",
		"ai_bifrost_local_ttft_seconds_bucket{route=\"other\",le=\"+Inf\"} 0",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("startup exposition missing seeded zero series %q", want)
		}
	}

	if got := counterTotal(t, p.registry, "ai_bifrost_local_requests_total"); got != 0 {
		t.Errorf("startup local requests = %v, want 0", got)
	}
	if got := counterTotal(t, p.registry, "ai_bifrost_local_request_terminals_total"); got != 0 {
		t.Errorf("startup local terminals = %v, want 0", got)
	}
	if !strings.Contains(body, "ai_bifrost_process_start_seconds ") {
		t.Error("startup exposition missing process start sample")
	}
}

func TestBifrostNewFamiliesBucketsAndProcessStart(t *testing.T) {
	p := newTestPlugin(t)
	p.BifrostRequestDurationSeconds.WithLabelValues("chat_completion", "local", "success").Observe(1)
	p.BifrostLocalTTFTSeconds.WithLabelValues("chat_completion").Observe(1)
	fams, err := p.registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	seen := map[string]bool{}
	for _, mf := range fams {
		switch name := mf.GetName(); name {
		case "ai_bifrost_request_duration_seconds", "ai_bifrost_local_ttft_seconds":
			seen[name] = true
			if mf.GetType().String() != "HISTOGRAM" {
				t.Fatalf("%s type = %s, want HISTOGRAM", name, mf.GetType())
			}
			var bounds []float64
			for _, b := range mf.GetMetric()[0].GetHistogram().GetBucket() {
				bounds = append(bounds, b.GetUpperBound())
			}
			if !slices.Equal(bounds, bRouterBuckets) {
				t.Errorf("%s buckets = %v, want B_ROUTER %v", name, bounds, bRouterBuckets)
			}
		case "ai_bifrost_process_start_seconds":
			seen[name] = true
			if mf.GetType().String() != "GAUGE" || len(mf.GetMetric()) != 1 || len(mf.GetMetric()[0].GetLabel()) != 0 {
				t.Fatalf("ai_bifrost_process_start_seconds must be one unlabelled gauge")
			}
			if v := mf.GetMetric()[0].GetGauge().GetValue(); v < 1.7e9 {
				t.Errorf("process start = %v, want unix seconds", v)
			}
		}
	}
	if len(seen) != 3 {
		t.Fatalf("families seen = %v, want duration, ttft and process start", seen)
	}
	if !slices.Equal(upstreamLatencyBuckets, bRouterBuckets) {
		t.Errorf("upstreamLatencyBuckets drifted from B_ROUTER")
	}
}

// Populates every allowed label combination and counts exposition series
// (histogram = 21 buckets + +Inf + _sum + _count = 24) against the contract
// budget: histograms 720 (limit 800), counters+gauges 16 (limit 20).
func TestBifrostNewFamiliesSeriesBudget(t *testing.T) {
	p := newTestPlugin(t)
	for _, r := range []string{"chat_completion", "chat_completion_stream", "other"} {
		p.BifrostLocalRequestsTotal.WithLabelValues(r).Inc()
		for _, o := range []string{"success", "error", "cancelled", "local_refused"} {
			p.BifrostLocalRequestTerminalsTotal.WithLabelValues(r, o).Inc()
		}
		for _, env := range []string{"local", "cloud", "unknown"} {
			for _, o := range []string{"success", "error", "cancelled"} {
				p.BifrostRequestDurationSeconds.WithLabelValues(r, env, o).Observe(1)
			}
		}
		p.BifrostLocalTTFTSeconds.WithLabelValues(r).Observe(1)
	}
	fams, err := p.registry.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	var hist, other int
	for _, mf := range fams {
		switch mf.GetName() {
		case "ai_bifrost_request_duration_seconds", "ai_bifrost_local_ttft_seconds":
			for _, m := range mf.GetMetric() {
				hist += len(m.GetHistogram().GetBucket()) + 3
			}
		case "ai_bifrost_local_requests_total", "ai_bifrost_local_request_terminals_total", "ai_bifrost_process_start_seconds":
			other += len(mf.GetMetric())
		}
	}
	if hist != 720 || hist > 800 {
		t.Errorf("histogram series = %d, want 720 (limit 800)", hist)
	}
	if other != 16 || other > 20 {
		t.Errorf("counter+gauge series = %d, want 16 (limit 20)", other)
	}
}
