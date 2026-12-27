# Effort policy (expertise fork)

This is a fork-only feature. It is not part of upstream Bifrost.

## What it does

A routing rule gives a virtual model (for example `standard`) one chain: a primary and its
fallbacks. Each rung of the chain is a different model. The same effort does not mean the same
thing on each model, and a model that needs `low` can sit in the same chain as a model that needs
`high`.

The effort policy names the reasoning effort that each rung receives. The routing plugin applies
it in `PreLLMHook` (`plugins/routing/effortpolicy.go`). Core runs that hook on the primary, on
every fallback, and on an MCP agent-loop continuation turn, with the rung's provider and model
already on the request. So each attempt gets its own value, and one rung's value never leaks into
the next one. The hook works on a copy of the request: the caller's reasoning object and its
extra parameters (for example `top_k`) are never changed, so every attempt starts from the same
input.

The policy is keyed by the model the caller requested (`BifrostContextKeyRequestedModel`), not by
the rule name. The `-cloud` and `-local` twin rules of a virtual model therefore share one entry.

## The file

The path comes from the environment variable `BIFROST_EFFORT_POLICY`. The file is read when the
routing plugin is created: when Bifrost starts, and again when the routing plugin is reloaded
(`ReloadPlugin` in `transports/bifrost-http/server/server.go`, for example after a routing plugin
config update through `/api/plugins`; the reload builds a new instance through `routing.Init`, which
calls `loadEffortPolicyFromEnv`). To change the policy, edit the file and restart the Bifrost unit.
An edit takes effect at the next start or plugin reload, `"enabled": false` included, and a reload
with a bad file turns the policy off (pass-through) like a start does.

- Variable not set: the feature is off.
- File missing, not valid JSON, trailing data after the object, an unknown field, an explicit
  `null` for `gate_header` or `skip`, or ANY bad value: one error line in the log, and the WHOLE policy is ignored: every request passes through
  unchanged. Bifrost does not fail to start. One bad rung never leaves a half-applied policy.
- Duplicate members: in the policy, a virtual model or a rung, two member names that Go's JSON
  decoder would bind to the same field are an error (the decoder matches names case-insensitively
  with Unicode folding, so `gate_header`/`Gate_Header` or `version`/`verſion` collide). In the
  identifier maps (`virtual_models`, `provider_aliases`, `levels`) only EXACT duplicates are an
  error: names are looked up case-sensitively, so `heavy` and `Heavy` are two separate virtual
  models.

See `docs/effort-policy.example.json`. Fields:

| Field | Meaning |
|---|---|
| `version` | Must be `1`. |
| `enabled` | `false` turns the whole policy off (after a restart). |
| `gate_header` | When present, the policy applies only to requests that carry this header with a value other than empty, `0`, `false`, `off` or `no`. Used for the canary. The value must be a string that is an HTTP header name (RFC 7230 token: letters, digits and ``!#$%&'*+-.^_`|~``); `null`, blank, a number or any other character rejects the whole policy (it never opens the gate). Leave the field OUT for no gate, and then read "Rollout" below: without a gate the policy applies to V1 traffic too. |
| `provider_aliases` | Account name to logical provider, for example both ChatGPT accounts to `chatgpt`. Used by the one-model-per-provider check. |
| `virtual_models.<name>` | Non-blank name, no surrounding spaces, no `/`. |
| `virtual_models.<name>.enabled` | `false` turns off one virtual model. Default `true`. |
| `virtual_models.<name>.client` | `ignore` (default): the policy decides and the client effort is dropped. `translate`: the client effort is the level, mapped per rung. An unknown client value counts as no value. |
| `virtual_models.<name>.default_level` | Used when a rung has no `effort`, and with `translate` when the client sends no known level. |
| `rungs[].provider` | Bifrost provider name. Empty matches any provider that serves `model` (for example both ChatGPT accounts). |
| `rungs[].model` | Model name as it appears in the routing rule. |
| `rungs[].effort` | The native value written to the reasoning effort: `minimal`, `low`, `medium`, `high`, `xhigh`, `max`, `none`, `off`, or `omit`. Any other value rejects the policy. |
| `rungs[].levels` | With `translate`: client level to native value for this rung. Both sides must be known values. A level not in the map uses `effort`, then the level itself. |
| `rungs[].cap` | Lowers this rung only (for example Haiku `medium`). Other rungs are never lowered. |
| `rungs[].thinking_budget` | Fixed reasoning budget in tokens for Anthropic budget thinking (Haiku 4.5): `thinking.budget_tokens`. Rules, enforced at load: at least 1024; needs an explicit `effort` that enables reasoning (not `none`/`off`/`omit`); not with `cap`, `levels` or `client: translate` (the budget replaces the effort on the wire, so they would contradict it); not on adaptive-only models (Opus 4.7+, Sonnet 5+), which ignore it. Without a budget, the converter derives one from the effort and `max_tokens` (`medium` with 16000 max_tokens = 7388). |

A virtual model or a rung that is not in the file passes through unchanged.

One model per provider: a virtual model may list at most one model per logical provider (rungs
with an explicit provider; account aliases count as one provider). Rungs without a provider are
not checked. To check a policy against the deployed chains (twins included), run:

```bash
EFFORT_POLICY_CHECK_POLICY=<policy.json> \
EFFORT_POLICY_CHECK_EXPORT=<ai-terminal-config>/bifrost/routing-export.json \
  go test ./plugins/routing/ -run TestEffortPolicyAgainstRoutingExport -v
```

It reports chains with two models of one provider, policy rungs that are in no chain (dead
entries), chain rungs without a policy entry (pass-through), and policy entries no rule matches.

### Skip and floors are deferred

`skip` (refuse a rung so the fallback loop goes on) is NOT supported, and a policy that contains it
is rejected, whatever its value (`true`, `false` or `null`). Reason (review S3): when every rung is skipped the client gets the primary's skip
error as an HTTP 500, and that error counts as a provider failure for post-hooks, telemetry and
session affinity. No current job needs a floor (every virtual model keeps all three providers),
so the feature waits until those semantics are specified.

Still deferred on 2026-12-27. In the production chains Qwen is the last rung of every judgment job
(`deep-high`, `work-high`, `writing-final`, `review`, `deep`, `heavy`, `compaction`, `vision`), so a
floor that skips it turns "Claude and GPT failed, Qwen answered" into an error for the client. If
that is wanted, remove the Qwen rung from the routing rule (`ai-terminal-config`
`bifrost/routing-export.json`); that needs no new core semantics.

## How the value reaches each provider

The existing converters do this; the policy only sets `reasoning.effort` and
`reasoning.max_tokens` on the attempt copy.

- Claude Opus 5.5 and Sonnet 5.5: `thinking: {type: adaptive}` plus `output_config.effort`.
- Claude Haiku 4.5: `thinking: {type: enabled, budget_tokens}` for any effort other than `none`;
  `none` gives `thinking: {type: disabled}`.
- OpenAI-compatible providers (`qwen-kv-router` and the ChatGPT LiteLLM groups): `reasoning_effort`
  on chat, `reasoning.effort` on Responses.
  - `ai-server1-local` (Qwen) gets `off`, `none`, `low`, ... as written. The kv-router keeps `off`;
    an omitted effort makes the template default to `high`.

### GPT rungs: two hops, and why `none` does not turn Terra off

A GPT rung goes Bifrost -> LiteLLM -> ChatGPT, and both hops rewrite the effort.

Hop 1, Bifrost core (`core/providers/openai/utils.go` `defaultCanDisableReasoning`, no catalog
override): `none` is kept only when the model NAME contains `gpt-6-sol` or `gpt-6-luna`. Every other
`gpt-6*` name gets `none` turned into `low`. The deployed names `bifrost-chatgpt-gpt-6.2-sol` and
`...-gpt-6.2-astra` do not contain `gpt-6-sol` (the `.2` is in between), so:

| Policy effort | Terra 6.1 | Astra 6.2 | Sol 6.2 | Luna 6 |
|---|---|---|---|---|
| `none` (hop 1) | `low` | `low` | `low` | `none` |
| `off` (hop 1) | `off` | `off` | `off` | `off` |

Hop 2, LiteLLM (`ai-terminal-config` `litellm/chatgpt_instructions.py` `translate_effort`, commit
786b2b8, run offline): `minimal` -> `low`; `low`..`max` kept; `none` kept for Terra and Luna, dropped
(model default) for Astra 6.2 and Sol 6.2; `off` and any other value dropped (model default).

So neither `none` nor `off` reliably disables reasoning on Terra: `none` arrives as `low`, `off`
arrives as the model default. Only Luna gets `none` end to end. Do not write `none` for a GPT rung
other than Luna, and never `off`. To pin Terra (or Luna `none`), point the routing rule at the fixed
LiteLLM groups, whose effort LiteLLM sets itself (`fixed_effort_by_group`) whatever arrives:

- `bifrost-chatgpt-gpt-6.1-terra-low`, `bifrost-chatgpt-gpt-6.1-terra-medium` (exist today);
- `bifrost-chatgpt-gpt-6.1-terra-high` (planned, Phase 1);
- `bifrost-chatgpt-gpt-6-luna-none` (exists today).

For those groups the policy effort is overridden by LiteLLM; give the rung the same value (or leave
it out) so logs match the wire. A catalog override (`supports_reasoning_disable` for an alias) would
also change hop 1, but none is configured.

The Go tests `TestEffortPolicyGPTFirstHop` (hop 1, real converter) and
`TestEffortPolicyLiteLLMChatGPTTable` (hop 2, a copy of the Python logic) pin these tables.

### `omit`

`omit` removes the whole reasoning object from the attempt, plus the native fields a caller can
put in extra parameters (`thinking`, `reasoning`, `reasoning_effort`, and `output_config.effort`;
other `output_config` members are kept). The provider then applies its OWN default. This is NOT
"thinking disabled": Opus 5.5 and Sonnet 5.5 think adaptively by default, and Qwen defaults to
`high`. To turn reasoning off: `none` on Claude Haiku, `off` on Qwen, the `-luna-none` group (or
Luna `none`) on GPT. There is no setting that turns Terra, Astra 6.2 or Sol 6.2 off (see above).

### Caller fields that could override the policy

When the policy writes or omits the effort on an attempt, the attempt copy is cleaned so nothing
the caller sent can override it. The caller's own request is never modified.

- Extra parameters: `thinking`, `reasoning`, `reasoning_effort` and `output_config.effort` are
  removed. `output_config` is normalized from any JSON-object shape (map, raw JSON, JSON string,
  struct); its other members (for example `task_budget` or a format) still reach the wire. An
  `output_config` that is NOT exactly one JSON object (null, a typed nil, an empty object, a scalar,
  an array, or a string with data after the object) is dropped, because the final passthrough merge
  would otherwise replace the whole generated `output_config` with it.
- Responses input: a system or developer item can carry `output_config.effort` (the Anthropic
  mid-conversation override), which the Anthropic egress would send as a per-turn effort. Effort-only
  items are dropped from the attempt copy; text-bearing items keep their text without the override.
- Thinking type (`between_tools`): kept only for a positive effort, without a fixed budget, on a
  model that accepts it. "Accepts" is decided at egress for the model that SERVES the attempt: the
  canonical model after key-alias resolution and any catalog override
  (`supports_between_tools_thinking`), the same lookup the converter uses. By default only Sonnet
  5.5 accepts it; an opaque alias of Sonnet 5.5 does too. Otherwise it is cleared: Opus then takes
  its adaptive path, Haiku derives a budget from the effort (instead of thinking disabled and no
  effort). `none`/`off`, `omit` and a fixed `thinking_budget` never keep it.
- Fixed `thinking_budget` and `max_tokens`: the budget must stay below the attempt's effective
  `max_tokens` (after the model's output ceiling). If it does not, it is lowered to
  `max_tokens - 1`; `max_tokens` is never raised. If even the minimum of 1024 cannot fit
  (`max_tokens` of 1024 or less), the attempt is sent WITHOUT thinking and one routing log line says
  `effort-policy: thinking dropped for this attempt ...`.
- Anthropic Messages ingress (`/anthropic/v1/messages`): Bifrost records the caller's own
  `thinking` and `output_config.effort` and normally restores them at egress. When the policy
  rewrote the attempt, the routing plugin sets `BifrostContextKeyReasoningPolicyOverride` and the
  Anthropic egress does not restore them (small fork change in
  `core/providers/anthropic/responses.go`). The key is set to true or false on every attempt the
  hook sees, so it never carries over to the next fallback. Internal plugin sub-requests shed the
  key and both recorded witnesses (`ClearContextForInternalRequest`).

### Behaviour change that applies without a policy

`ClearContextForInternalRequest` (used by plugins for their own internal sub-requests) now also hides
the caller's recorded Anthropic native EFFORT from the child request. Before this branch the child
inherited it, so a plugin's own sub-request on Sonnet/Opus could be sent the caller's `effort`
instead of its own. This is an intentional, independent fix of a pre-existing leak and it applies
even when no effort policy is loaded or `enabled` is false: rolling back the policy does NOT give
byte-identical behaviour for those internal sub-requests. The caller's own request is unchanged.

### Context ownership (one request per context)

The override above is a value on the request's `BifrostContext`, written once per attempt. That is
correct when one context belongs to one request and its attempts run one after another, which is
how the HTTP gateway works (a new context per HTTP request). It is NOT safe when two requests share
one context at the same time: Go SDK calls made with a nil context reuse the client's own context
(`core/bifrost.go`, for example `ResponsesRequest`), and two of them running concurrently could read
each other's value. The effort policy is supported only on the HTTP gateway, or on SDK calls that
pass their own context per request.

### Requests the policy cannot change

Large-payload requests (body streamed unparsed) and raw-body requests
(`bifrost-use-raw-request-body`) send the caller's bytes, so the policy leaves them alone and logs
`effort-policy: bypassed ...` instead of an applied effort.

## Production policy (2026-12-27)

The file to deploy is `plugins/routing/testdata/effort-policy-production.json`; the tests in
`plugins/routing/effortpolicy_production_test.go` load that exact file. Copy it verbatim to
`ai-terminal-config` `bifrost/effort-policy.json`; do not keep a second, edited copy.

Rule: the policy writes only the rungs it changes. A rung whose effort is already pinned
downstream keeps the client value, so each rung has one owner:

- Qwen (`qwen-kv-router/ai-server1-local`) runs `xhigh` whatever arrives: the launcher passes
  `--reasoning-effort xhigh`, the kv-router `REASONING_EFFORT_MAP` maps every level to `xhigh`, and
  `FORCE_THINKING=true` removes every way to turn thinking off. A policy value on a Qwen rung would
  be rewritten by the router and would only make the Bifrost log disagree with the backend.
- The LiteLLM fixed-effort groups (`-terra-medium`, `-terra-low`, `-luna-none`) are set by LiteLLM
  `fixed_effort_by_group`.

| Virtual model | Rung | Client pin today | Policy writes |
|---|---|---|---|
| `review` | `teamclaude-canary/claude-opus-5-5` | `high` | `xhigh` |
| `unspecified-low` | `teamclaude-canary/claude-sonnet-5-5` | `xhigh` | `high` |

Every other rung of these two chains, and every other virtual model, passes through. There is no
`gate_header`: on 2026-12-27 the only clients of `review` and `unspecified-low` were the V2 OpenCode
serves (Bifrost `logs.db`, 7 days). Weekly-reset order (`BIFROST_WEEKLY_QUOTA_CONFIG`) reorders
the chain before the attempts; the policy matches each attempt by (provider, model), so a reorder
does not change which effort a rung gets.

The export check reports a chain rung without a policy entry as "pass-through". For this file
the six pass-through rungs of `review` and `unspecified-low` are expected and listed in the test;
any other message fails it:

```bash
EFFORT_POLICY_CHECK_EXPORT=<ai-terminal-config>/bifrost/routing-export.json \
  go test ./plugins/routing/ -run TestEffortPolicyProductionAgainstRoutingExport -v
```

## Logs

Each matched attempt adds one routing engine log entry that starts with `effort-policy: `, with
the virtual model, the rung, the client value (cut to 16 characters), the level and the effort
written. The routing engine log has no debug level that is filtered out, so the entry is info.

In the HTTP gateway the entries land in the `routing_engine_logs` column of `logs.db`, next to
`routing_rule_name`, `provider`, `model` and `fallback_index`. Do not read the effort sent upstream
from the `params` column: the logging plugin (order 3) runs its `PreLLMHook` before the routing
plugin (order 5), so `params.reasoning` records the client value, not the policy value (seen in the
production check below: the Opus row of `review` says `high` while the wire carried `xhigh`). Each
attempt is its own row, and a row carries the request's routing log up to that attempt, so a later
rung's row repeats the lines of the earlier rungs. The receiving side shows the wire value too: TeamClaude tags each Claude request with
`[<model>·<output_config.effort>]` in its activity log (`GET /teamclaude/deck`, field `log`).

## Rollout and rollback

1. Ship the image with the variable, the mounted file, `gate_header` set and the virtual models
   you want to try. Only requests with the header are affected.
2. Turn the header on in one OpenCode serve (canary), watch the logs, then the others.
3. Keep `gate_header` as long as V1 traffic reaches this Bifrost. Removing the gate applies the
   policy to EVERY request whose requested model is in the file, V1 serves included, because the
   key is only the model name. Drop the gate only when V1 is in scope too.

Rollback: set `"enabled": false` and restart the unit (pass-through; the file is read only at start
and on a routing plugin reload, so
without the restart nothing changes), or remove the variable and restart, or put the previous
image back. An image without this code ignores the variable and the file.

## Tests

- Go: `go test ./plugins/routing/ -run 'EffortPolicy|CheckPolicy'` (no network; fake providers are
  local `httptest` servers).
- Production policy on a built gateway: `tests/e2e/api/runners/effort-policy-production-check.sh
  --image <tag>` (or `--binary <path>`), with the same local stub; no provider call. It checks the
  wire effort of every rung of `review`, `unspecified-low` and an `explore` control, the startup
  load line and the `effort-policy:` lines in the gateway's own `logs.db`.
- Provider harness: folder `297. Effort policy per rung` in
  `tests/e2e/api/collections/provider-harness.json`, run against a local stub (see
  `tests/e2e/api/README.md`, "Effort policy per rung").
