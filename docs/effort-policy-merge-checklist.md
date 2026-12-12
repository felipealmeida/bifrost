# Merge checklist: feat/effort-policy (expertise fork)

For the human who merges this branch. Nothing here is done by the branch itself; nothing was pushed.

## What the branch is

- Per-rung reasoning effort policy in the routing plugin `PreLLMHook` (`plugins/routing/effortpolicy.go`),
  read from `BIFROST_EFFORT_POLICY`, gated by `gate_header` for the canary. Docs: `docs/effort-policy.md`.
- Small fork changes in core (conflict areas on an upstream rebase, FORK.md):
  - `core/schemas/bifrost.go`: one context key `BifrostContextKeyReasoningPolicyOverride`.
  - `core/providers/anthropic/responses.go`: `reasoningPolicyOverride` + two guards, and the exported
    `ShedNativeWitnesses`.
  - `core/utils.go`: `ClearContextForInternalRequest` sheds the override and both native witnesses.
- Provider-harness folder `297. Effort policy per rung (effort-policy) [fork]` with a local stub
  (`tests/e2e/api/runners/effort-policy-fixture.mjs`). It makes no live provider calls.

## FORK.md rules that apply

1. Every change ends up in `expertise-main`; a change outside it is not part of our Bifrost.
2. Work starts from `expertise-main` on a short-lived branch (done: base `3c0612629`).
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
  The policy that will be deployed should report "0 problem(s)".
- Harness folder 297 (local stub, no provider): see `tests/e2e/api/README.md`, "Effort policy per
  rung". Expected: 36 passed, 0 failed, and the same on a second run against the same stub process.
  On `origin/expertise-main` the folder is red (6 effort assertions: "expected 'xhigh'").

## What is red on the baseline (not caused by this branch)

The full core suite (`cd core && go test ./...`) fails with 41 tests on `origin/expertise-main`
`3c0612629` and on this branch, with the same test names:

- 39 MCP/STDIO tests in `core/internal/mcptests` (and 3 `TestToolsToExecute_*`): the MCP test servers
  are not built (`make setup-mcp-tests`, needs Node).
- `TestInjectedWebSearch_ChatStreamCancelBetweenTurnsBillsCompletedTurn` (mcptests).
- `TestListAllModelsIncludesEveryPageOfASlowLargeProvider` (`core`): a timeout, probably host load.

Compare by NAME: a failure that is not in this list is new and blocks the merge.

## History: squash or keep

The branch has more than 10 commits from three review rounds. Two notes:

- `5d7c8b4c0` alone fails `TestEffortPolicyExampleFileParses` (round-2 ordering mistake; the next
  commit fixes it). `bf8564fce` only deletes two test files. Every other commit builds and passes.
- `61b6c5054` builds and passes, but `gofmt -l core/utils.go` flags it (import order); `6fb836801`
  fixes it.

FORK.md forbids rewriting `expertise-main`, not this unpublished branch. Two acceptable choices:

- Keep history: `git merge --no-ff feat/effort-policy` (bisect may land on the one red commit; skip it).
- Squash: make a squash commit on a fresh short-lived branch from `expertise-main`, run the checks
  above on it, then `git merge --no-ff` that branch. Do not force-push anything.

## After the merge (not part of this branch)

- New image tag from the merge commit in `expertise-main` (FORK.md rule 4), the unit change (env var +
  read-only mount of the policy file), and the policy file in `ai-terminal-config`. Keep
  `gate_header` until V1 traffic is in scope (docs, "Rollout and rollback").
- Rollback: `"enabled": false` + restart the unit (the file is read once), or the previous image.
