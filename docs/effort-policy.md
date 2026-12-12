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

The path comes from the environment variable `BIFROST_EFFORT_POLICY`. The file is read once, when
Bifrost starts. To change the policy, edit the file and restart the Bifrost unit. Nothing in the
file takes effect without a restart, `"enabled": false` included.

- Variable not set: the feature is off.
- File missing, not valid JSON, trailing data after the object, an unknown field, or ANY bad
  value: one error line in the log, and the WHOLE policy is ignored: every request passes through
  unchanged. Bifrost does not fail to start. One bad rung never leaves a half-applied policy.

See `docs/effort-policy.example.json`. Fields:

| Field | Meaning |
|---|---|
| `version` | Must be `1`. |
| `enabled` | `false` turns the whole policy off (after a restart). |
| `gate_header` | When present, the policy applies only to requests that carry this header with a value other than empty, `0`, `false`, `off` or `no`. Used for the canary. A blank value is an error (it never opens the gate). Omit the field for no gate. |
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
is rejected. Reason (review S3): when every rung is skipped the client gets the primary's skip
error as an HTTP 500, and that error counts as a provider failure for post-hooks, telemetry and
session affinity. No current job needs a floor (every virtual model keeps all three providers),
so the feature waits until those semantics are specified.

## How the value reaches each provider

The existing converters do this; the policy only sets `reasoning.effort` and
`reasoning.max_tokens` on the attempt copy.

- Claude Opus 5.5 and Sonnet 5.5: `thinking: {type: adaptive}` plus `output_config.effort`.
- Claude Haiku 4.5: `thinking: {type: enabled, budget_tokens}` for any effort other than `none`;
  `none` gives `thinking: {type: disabled}`.
- OpenAI-compatible providers (the ChatGPT LiteLLM groups, `qwen-kv-router`): `reasoning_effort`
  on chat, `reasoning.effort` on Responses. Core normalizes the value against the model NAME:
  - `none` on a `gpt-6*` name other than `gpt-6-sol` / `gpt-6-luna` becomes `low` (core thinks
    those models always reason). So `bifrost-chatgpt-gpt-6.1-terra` + `none` is sent as `low`. To
    get Terra without reasoning, use the LiteLLM group `bifrost-chatgpt-gpt-6.1-terra-*` with its
    fixed effort, or a catalog override `supports_reasoning_disable` for that alias.
  - `ai-server1-local` (Qwen) gets `off`, `none`, `low`, ... as written. The kv-router keeps `off`;
    an omitted effort makes the template default to `high`.
- What LiteLLM then sends to ChatGPT (`ai-terminal-config` `litellm/chatgpt_instructions.py`):
  `minimal` becomes `low`; `low`..`max` are kept; `none` is kept for Terra and Luna, and dropped
  (model default) for Astra and Sol 6.2; any other value is dropped.

### `omit`

`omit` removes the whole reasoning object from the attempt, plus the native fields a caller can
put in extra parameters (`thinking`, `reasoning`, `reasoning_effort`, and `output_config.effort`;
other `output_config` members are kept). The provider then applies its OWN default. This is NOT
"thinking disabled": Opus 5.5 and Sonnet 5.5 think adaptively by default, and Qwen defaults to
`high`. Use `none` (Claude Haiku, GPT) or `off` (Qwen) to turn reasoning off.

### Requests the policy cannot change

Large-payload requests (body streamed unparsed) and raw-body requests
(`bifrost-use-raw-request-body`) send the caller's bytes, so the policy leaves them alone and logs
`effort-policy: bypassed ...` instead of an applied effort.

## Logs

Each matched attempt adds one routing engine log entry that starts with `effort-policy: `, with
the virtual model, the rung, the client value (cut to 16 characters), the level and the effort
written. The routing engine log has no debug level that is filtered out, so the entry is info.

## Rollout and rollback

1. Ship the image with the variable, the mounted file, `gate_header` set and the virtual models
   you want to try. Only requests with the header are affected.
2. Turn the header on in one OpenCode serve (canary), watch the logs, then the others.
3. Keep `gate_header` as long as V1 traffic reaches this Bifrost. Removing the gate applies the
   policy to EVERY request whose requested model is in the file, V1 serves included, because the
   key is only the model name. Drop the gate only when V1 is in scope too.

Rollback: set `"enabled": false` and restart the unit (pass-through; the file is read once, so
without the restart nothing changes), or remove the variable and restart, or put the previous
image back. An image without this code ignores the variable and the file.

## Tests

- Go: `go test ./plugins/routing/ -run 'EffortPolicy|CheckPolicy'` (no network; fake providers are
  local `httptest` servers).
- Provider harness: folder `297. Effort policy per rung` in
  `tests/e2e/api/collections/provider-harness.json`, run against a local stub (see
  `tests/e2e/api/README.md`, "Effort policy per rung").
