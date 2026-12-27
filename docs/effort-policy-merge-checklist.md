# Merge checklist: feat/effort-policy (expertise fork)

For the human who merges this branch. Nothing here is done by the branch itself; nothing was pushed.

## What the branch is

- Per-rung reasoning effort policy in the routing plugin `PreLLMHook` (`plugins/routing/effortpolicy.go`),
  read from `BIFROST_EFFORT_POLICY`, gated by `gate_header` for the canary. Docs: `docs/effort-policy.md`.
- Small fork changes in core (conflict areas on an upstream rebase, FORK.md):
  - `core/schemas/bifrost.go`: one context key `BifrostContextKeyReasoningPolicyOverride`.
  - `core/providers/anthropic/responses.go`: `reasoningPolicyOverride` + two guards, and the exported
    `ShedNativeWitnesses`.
  - `core/providers/anthropic/chat.go`, `responses.go`: under the override only, `between_tools` is
    dropped for a serving model that does not accept it, and a policy budget is fitted below
    `max_tokens` (or thinking dropped when 1024 cannot fit).
  - `core/utils.go`: `ClearContextForInternalRequest` sheds the override and both native witnesses.
    This also changes behaviour WITHOUT a policy (internal sub-requests no longer inherit the
    caller's native effort); see docs/effort-policy.md, "Behaviour change that applies without a
    policy". Rollback of the policy is therefore not byte-identical for internal sub-requests.
- Provider-harness folder `297. Effort policy per rung (effort-policy) [fork]` with a local stub
  (`tests/e2e/api/runners/effort-policy-fixture.mjs`). It makes no live provider calls.

## FORK.md rules that apply

1. Every change ends up in `expertise-main`; a change outside it is not part of our Bifrost.
2. Work starts from `expertise-main` on a short-lived branch (done: base `3c0612629`; on 2026-12-27 the
   reviewed commits were merged onto `5eb751dd6` on `feat/effort-policy-2026-12-27`, see "Port to 5eb751dd6").
3. Merge `--no-ff` into `expertise-main` after tests; push to `origin` only when Felipe asks.
4. Build deploy images only from a commit already in `expertise-main` (never from this branch).
5. No force push and no rebase of `expertise-main`.
6. Before merging: build `core` and run the tests of the changed packages.

## What to run before the merge (from the branch tip)

Go 1.27.3 with an external `go.work` covering `core`, `framework`, `plugins/routing`,
`plugins/governance` (the setup used: `~/.cache/bifrost-effort-policy/env.sh` on the VM host).

```sh
go build ./core/... ./plugins/routing/...
go vet ./plugins/routing/ ./core/providers/anthropic/
gofmt -l plugins/routing/effortpolicy.go plugins/routing/effortpolicy_test.go plugins/routing/main.go \
  core/providers/anthropic/responses.go core/schemas/bifrost.go core/utils.go core/utils_test.go \
  core/providers/anthropic/effortwithoutthinking_test.go          # must print nothing
go test ./plugins/routing/... ./core/providers/anthropic/... ./core/schemas/... -count=1   # all ok
go test ./plugins/routing/ -run 'EffortPolicy|CheckPolicy' -race -count=1                # ok
(cd core && go test ./... -count=1)            # red on baseline too, see below
```

Optional checks:

- Export check, against the deployed routing chains:
  `EFFORT_POLICY_CHECK_POLICY=<policy.json> EFFORT_POLICY_CHECK_EXPORT=<ai-terminal-config>/bifrost/routing-export.json go test ./plugins/routing/ -run TestEffortPolicyAgainstRoutingExport -v`
  The 2026-12-12 policy was expected to report "0 problem(s)". The production policy of 2026-12-27
  leaves six rungs on purpose to the client value; check it with
  `TestEffortPolicyProductionAgainstRoutingExport` instead (docs/effort-policy.md, "Production policy").
- Harness folder 297 (local stub, no provider): see `tests/e2e/api/README.md`, "Effort policy per
  rung". Expected: 36 passed, 0 failed, and the same on a second run against the same stub process.
  On `origin/expertise-main` the folder is red (6 effort assertions: "expected 'xhigh'").

## What is red on the baseline (not caused by this branch)

The full core suite fails with 41 tests on `origin/expertise-main` `3c0612629` (clean worktree,
2026-12-12). The package-qualified names and causes are in
`docs/effort-policy-core-baseline-failures.txt`:

- 39 `MCP-FIXTURE` in `core/internal/mcptests`: the STDIO/Node test servers under `examples/mcps` are
  not built (`make setup-mcp-tests`, needs Node). Signatures: "test-tools-server not found at
  .../dist/index.js", "MCP client ... is unstable; expected connected", fewer tool results than
  expected.
- 1 `CANCEL-BILLING`: `core/internal/mcptests TestInjectedWebSearch_ChatStreamCancelBetweenTurnsBillsCompletedTurn`,
  "expected: 10, actual: 0" billed tokens after a stream cancel between turns. It uses an in-process
  fake and does NOT depend on the MCP fixtures. It is flaky: `-count=10` failed 5 of 10 runs on the
  baseline worktree and 5 of 10 on the branch tip, so a run may show it as passing.
- 1 `TIMEOUT`: `core TestListAllModelsIncludesEveryPageOfASlowLargeProvider`, "context deadline
  exceeded" (timing-sensitive).

Executable comparison (needs Go and jq; exit code 0 = no new failure):

```sh
sh docs/effort-policy-core-baseline-compare.sh            # runs cd core && go test ./... -json
sh docs/effort-policy-core-baseline-compare.sh run.json   # or reuse an existing -json run
```

To regenerate the baseline itself: `git worktree add --detach /tmp/base origin/expertise-main`, run
`cd /tmp/base/core && go test ./... -count=1 -json > /tmp/base.json`, then
`jq -r 'select(.Action=="fail" and .Test!=null and (.Test|contains("/")|not)) | .Package+" "+.Test' /tmp/base.json | sort -u`,
and remove the worktree with `git worktree remove /tmp/base`.

## Port to 5eb751dd6 (2026-12-27)

- The 18 reviewed commits (`57677c9f5`..`fdd0b8bf7`) are unchanged. They were exported from the host
  worktree `/home/felipe/dev/bifrost-effort-policy` as a git bundle and merged with `--no-ff` onto
  `5eb751dd6` (the commit of the running image `bifrost:v2.4.0-weeklyreset-5eb751dd`).
- One conflict, `plugins/routing/main.go` (weekly-reset routing vs. effort policy): both kept. The
  struct has the weekly fields and `effortPolicy`; `PreLLMHook` is the effort-policy hook (the base
  one was a no-op). `TestEffortPolicyProductionAcrossRealChain` runs both features in one real core.
- New: `plugins/routing/testdata/effort-policy-production.json` (the file to deploy) and
  `plugins/routing/effortpolicy_production_test.go`.

## History: squash or keep

The branch has more than 10 commits from three review rounds. Two notes:

- `5d7c8b4c0` alone fails `TestEffortPolicyExampleFileParses` (round-2 ordering mistake; the next
  commit fixes it). `bf8564fce` only deletes two test files. Every other commit builds and passes.
- `61b6c5054` builds and passes, but `gofmt -l core/utils.go` flags it (import order); `6fb836801`
  fixes it.

## Known non-blocking points (left open after the last review round)

- Context ownership: the per-attempt override is a value on the request context; concurrent SDK
  calls sharing one context are not supported (documented, not enforced).
- Bedrock/Vertex hosts of Claude were not checked for the native-restore guards and the budget fit
  (they use their own converters for some paths).
- The LiteLLM hop-2 table in the Go tests is a copy of `chatgpt_instructions.py`; it can go stale.
- Terra, Astra 6.2 and Sol 6.2 cannot be sent `none` without a catalog override.
- The harness covers `/v1/chat/completions` only; Anthropic Messages ingress and Responses are
  covered by Go tests.

FORK.md forbids rewriting `expertise-main`, not this unpublished branch. Two acceptable choices:

- Keep history: `git merge --no-ff feat/effort-policy` (bisect may land on the one red commit; skip it).
- Squash: make a squash commit on a fresh short-lived branch from `expertise-main`, run the checks
  above on it, then `git merge --no-ff` that branch. Do not force-push anything.

## After the merge (not part of this branch)

- New image tag from the merge commit in `expertise-main` (FORK.md rule 4), the unit change (env var +
  read-only mount of the policy file), and the policy file in `ai-terminal-config`. Keep
  `gate_header` until V1 traffic is in scope (docs, "Rollout and rollback").
- Rollback: `"enabled": false` + restart the unit (the file is read at start and on a routing plugin
  reload), or the previous image.
