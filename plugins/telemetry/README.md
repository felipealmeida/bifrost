# Telemetry plugin: fork-local Bifrost metrics

This file documents the metrics this fork adds to the upstream telemetry plugin
for local-AI observability. It is fork-owned. The stock upstream metrics
(`bifrost_*`, `http_*`, `bifrost_mcp_*`, and the rest of the upstream plugin) are
documented upstream and are intentionally not repeated here.

The fork adds two groups of families in `main.go`:

- `ai_inference_*` request and execution accounting, added in earlier work.
- `ai_bifrost_*` local request, timing, and fallback families.

This reference covers the `ai_bifrost_*` local request and timing families (the
five families documented in detail below) and lists the `ai_bifrost_*` fallback
families for context. The `ai_inference_*` accounting families are not the subject
of this file; see `main.go` for their definitions.

## Local request and timing families

These five families track local-provider requests, end-to-end request duration,
time to first token, and process start.

| Family | Type | Labels | Boundary |
| --- | --- | --- | --- |
| `ai_bifrost_local_requests_total` | Counter | `route` | A local-provider request accepted in `PreLLMHook`; counted once per logical request. |
| `ai_bifrost_local_request_terminals_total` | Counter | `route`, `outcome` | The single terminal of each request counted in `ai_bifrost_local_requests_total`. |
| `ai_bifrost_request_duration_seconds` | Histogram (B_ROUTER) | `route`, `environment`, `outcome` | Bifrost acceptance (first `PreLLMHook`) to request terminal, observed for all routes. |
| `ai_bifrost_local_ttft_seconds` | Histogram (B_ROUTER) | `route` | Bifrost acceptance to the first content chunk from the local provider. |
| `ai_bifrost_process_start_seconds` | Gauge | none | Unix time the Bifrost process started. |

### Label value sets

The labels use closed value sets, so the series count stays bounded:

- `route`: `chat_completion`, `chat_completion_stream`, or `other`. Any request type other than the two chat-completion routes maps to `other`.
- `environment`: `local`, `cloud`, or `unknown`. `local` is the `qwen-kv-router` provider; `cloud` is a configured cloud provider; anything else is `unknown`. On `ai_bifrost_request_duration_seconds` this is the environment of the terminal attempt, not of every attempt in the chain.
- `outcome`: `success`, `error`, or `cancelled`. The terminal counter adds a fourth value, `local_refused` (see below).
- `local_refused` (terminal counter only): the local provider returned a refusal-class 4xx/5xx status carrying an allowlisted `lpcache.local_reason` and the chain ended there without a fallback. The allowlisted reasons are `backend_busy`, `prefill_down`, and `template_mismatch`. A local error without an allowlisted reason records as `error`, not `local_refused`.

### Boundaries

- Request and terminal: `ai_bifrost_local_requests_total` increments once in `PreLLMHook` when the provider is the local provider (`qwen-kv-router`). `ai_bifrost_local_request_terminals_total` records the single terminal of that same logical request in `PostLLMHook`, which also covers the stream terminal path. A request that never reaches the local provider creates neither series.
- Duration: `ai_bifrost_request_duration_seconds` measures from Bifrost acceptance (the first `PreLLMHook`) to the request terminal and is observed for all routes, local and cloud. Its `environment` label is the environment of the terminal attempt.
- Time to first token: `ai_bifrost_local_ttft_seconds` measures from Bifrost acceptance to the first content chunk from the local provider. A content chunk carries generated text, reasoning, a refusal, or tool calls; role-only and usage-only chunks do not count.
- Process start: `ai_bifrost_process_start_seconds` is set at process start (package init, not plugin init). Its value is the Unix time in seconds, and a change marks a Bifrost restart.

### Histogram buckets (B_ROUTER)

`ai_bifrost_request_duration_seconds` and `ai_bifrost_local_ttft_seconds` share the Bifrost router latency bucket set (`upstreamLatencyBuckets`), in seconds:

`0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 45, 60, 90, 120, 180, 300, 600, 900`

That is 21 finite bounds; Prometheus appends `+Inf`.

## Fallback families (earlier fork work)

These `ai_bifrost_*` fallback families were added in earlier work. They are listed so the local request and timing families are not mistaken for the whole fork surface; they are not the subject of this reference.

| Family | Type | Labels |
| --- | --- | --- |
| `ai_bifrost_fallback_requests_total` | Counter | `route` |
| `ai_bifrost_fallback_transitions_total` | Counter | `from_provider`, `from_model`, `to_provider`, `to_model`, `reason`, `local_reason` |
| `ai_bifrost_retry_attempts_total` | Counter | `provider`, `model`, `reason` |
| `ai_bifrost_fallback_results_total` | Counter | `route`, `outcome` |
