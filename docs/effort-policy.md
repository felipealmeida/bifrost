# Effort policy (expertise fork)

This is a fork-only feature. It is not part of upstream Bifrost.

## What it does

A routing rule gives a virtual model (for example `standard`) one chain: a primary and its
fallbacks. Each rung of the chain is a different model. The same effort does not mean the same
thing on each model, and a model that needs `low` can sit in the same chain as a model that needs
`high`.

The effort policy names the reasoning effort that each rung receives. The routing plugin applies
it in `PreLLMHook` (`plugins/routing/effortpolicy.go`). Core runs that hook on the primary and
again on every fallback, with the rung's provider and model already on the request. So each
attempt gets its own value, and one rung's value never leaks into the next one.

The policy is keyed by the model the caller requested (`BifrostContextKeyRequestedModel`), not by
the rule name. The `-cloud` and `-local` twin rules of a virtual model therefore share one entry.

## The file

The path comes from the environment variable `BIFROST_EFFORT_POLICY`. The file is read once, when
Bifrost starts. To change the policy, edit the file and restart the Bifrost unit.

- Variable not set: the feature is off.
- File missing, not valid JSON, an unknown field, or a bad value: one error line in the log, and
  every request passes through unchanged. Bifrost does not fail to start.

See `docs/effort-policy.example.json`. Fields:

| Field | Meaning |
|---|---|
| `version` | Must be `1`. |
| `enabled` | `false` turns the whole policy off. |
| `gate_header` | When set, the policy applies only to requests that carry this header with a value other than empty, `0`, `false`, `off` or `no`. Used for the canary. |
| `virtual_models.<name>.enabled` | `false` turns off one virtual model. Default `true`. |
| `virtual_models.<name>.client` | `ignore` (default): the policy decides and the client effort is dropped. `translate`: the client effort is the level, mapped per rung. |
| `virtual_models.<name>.default_level` | Used when a rung has no `effort`, and with `translate` when the client sends no effort. |
| `rungs[].provider` | Bifrost provider name. Empty matches any provider that serves `model` (for example both ChatGPT accounts). |
| `rungs[].model` | Model name as it appears in the routing rule. |
| `rungs[].effort` | The native value written to the reasoning effort: `low`, `medium`, `high`, `xhigh`, `max`, `none`, `off`, or `omit` (send no reasoning field). |
| `rungs[].levels` | With `translate`: client level to native value for this rung. A level not in the map uses `effort`, then the level itself. |
| `rungs[].cap` | Lowers this rung only (for example Haiku `medium`). Other rungs are never lowered. |
| `rungs[].thinking_budget` | Reasoning budget in tokens. For Anthropic models with budget thinking (Haiku 4.5), it becomes `thinking.budget_tokens`. |
| `rungs[].skip` | `true`: the hook refuses this rung without calling the provider, and core goes to the next fallback. If every rung is skipped, the client gets the error. |

A virtual model or a rung that is not in the file passes through unchanged.

How the value reaches each provider (the existing converters do this, the policy only sets
`reasoning.effort` and `reasoning.max_tokens`):

- Claude Opus 5.5 and Sonnet 5.5: `thinking: {type: adaptive}` plus `output_config.effort`.
- Claude Haiku 4.5: `thinking: {type: enabled, budget_tokens}` for any effort other than `none`;
  `none` gives `thinking: {type: disabled}`.
- OpenAI-compatible providers (the ChatGPT LiteLLM groups, `qwen-kv-router`): `reasoning_effort`.
  `omit` removes it.

Responses API requests get the same treatment. Large-payload requests (body not parsed) pass
through unchanged.

## Logs

Each applied rung adds a routing engine log entry that starts with `effort-policy: `, with the
virtual model, the rung, the client value, the level and the effort written. A skipped rung adds
`effort-policy: rung <provider>/<model> skipped for virtual model <name>`.

## Rollout and rollback

1. Ship the image with the variable, the mounted file, `gate_header` set and the virtual models
   you want to try. Only requests with the header are affected.
2. Turn the header on in one OpenCode serve (canary), watch the logs, then the others.
3. Remove `gate_header` when all serves send it, or when it is no longer needed.

Rollback: set `"enabled": false` and restart the unit (pass-through), or remove the variable, or
put the previous image back. An image without this code ignores the variable and the file.
