#!/usr/bin/env bash
# Pre-deploy check of the PRODUCTION effort policy (expertise fork) on a built gateway, with no
# provider call: every upstream is the local effort-policy stub (effort-policy-fixture.mjs), which
# records the serialized body of every attempt. It asserts what Bifrost SENDS on every rung of the
# production chains of review and unspecified-low (and an explore control), through the real HTTP
# ingress, rule evaluation, effort-policy PreLLMHook and converters, and reads the effort-policy
# lines back from the gateway's own logs.db.
#
#   bash tests/e2e/api/runners/effort-policy-production-check.sh --image bifrost:v2.4.0-effortpolicy-<sha8>
#   bash tests/e2e/api/runners/effort-policy-production-check.sh --binary /path/to/bifrost-http
#
# --policy FILE   policy to load (default plugins/routing/testdata/effort-policy-production.json;
#                 pass the deployed ai-terminal-config bifrost/effort-policy.json to check that copy)
# --keep          leave the temp dir for debugging
#
# Ports: gateway 4330, stub 19640 (refuses to start if either is in use). Container name
# bf-effort-check. Never touches the production container, port 4100 or ~/.local/state/bifrost.
# Needs: bash, curl, jq, node, sqlite3; docker for --image.
# Exit: 0 all PASS; 1 a case FAILED (product result); 2 usage or infrastructure error.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/../../../.." && pwd)
IMAGE="" BINARY="" KEEP=0
POLICY="$ROOT/plugins/routing/testdata/effort-policy-production.json"
GW_PORT=4330 STUB_PORT=19640 NAME=bf-effort-check

usage() { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
while [ $# -gt 0 ]; do
  case "$1" in
    --image) IMAGE=${2:-}; shift 2 ;;
    --binary) BINARY=${2:-}; shift 2 ;;
    --policy) POLICY=${2:-}; shift 2 ;;
    --keep) KEEP=1; shift ;;
    *) usage ;;
  esac
done
{ [ -n "$IMAGE" ] && [ -z "$BINARY" ]; } || { [ -z "$IMAGE" ] && [ -n "$BINARY" ]; } || usage
for tool in curl jq node sqlite3; do command -v "$tool" >/dev/null || { echo "infra: $tool not found" >&2; exit 2; }; done
[ -f "$POLICY" ] || { echo "infra: policy $POLICY not found" >&2; exit 2; }
for port in $GW_PORT $STUB_PORT; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then echo "infra: port $port in use" >&2; exit 2; fi
done
if [ -n "$IMAGE" ]; then
  docker image inspect "$IMAGE" >/dev/null 2>&1 || { echo "infra: image $IMAGE not found" >&2; exit 2; }
  docker inspect "$NAME" >/dev/null 2>&1 && { echo "infra: container $NAME exists" >&2; exit 2; }
fi

T=$(mktemp -d /tmp/bf-effort-check.XXXXXX)
mkdir -p "$T/data" "$T/policy"
cp "$POLICY" "$T/policy/effort-policy.json"
chmod 0755 "$T" "$T/data" "$T/policy"; chmod 0644 "$T/policy/effort-policy.json"
STUB_PID="" GW_PID=""
cleanup() {
  [ -n "$GW_PID" ] && kill "$GW_PID" 2>/dev/null
  [ -n "$IMAGE" ] && docker rm -f "$NAME" >/dev/null 2>&1
  [ -n "$STUB_PID" ] && kill "$STUB_PID" 2>/dev/null
  if [ "$KEEP" = 1 ]; then echo "kept: $T"; else rm -rf "$T"; fi
}
trap cleanup EXIT

if [ -n "$IMAGE" ]; then DATA=/app/data; PDIR=/etc/bifrost-effort; else DATA=$T/data; PDIR=$T/policy; fi
STUB=http://127.0.0.1:$STUB_PORT
# Every upstream fails (the stub's /qwen and /anthropic paths answer 500), so each request walks
# its whole chain and every rung's body is recorded. Both ChatGPT accounts use the OpenAI-shaped
# /qwen path; the recorded body.model tells the rungs apart. Chains copied from ai-terminal-config
# bifrost/routing-export.json (2026-12-27).
jq -n --arg stub "$STUB" --arg logs "$DATA/logs.db" '
  def prov($path; $base): {
    keys: [{name: "effort-check", value: "test-key", models: ["*"], weight: 1}],
    custom_provider_config: {base_provider_type: $base, is_key_less: false},
    network_config: {base_url: ($stub + $path), max_retries: 0, default_request_timeout_in_seconds: 10, allow_private_network: true}
  };
  def rule($name; $prio; $target; $fallbacks): {
    id: ("opencode-" + $name), name: ("opencode-" + $name), enabled: true,
    cel_expression: ("model == '\''" + $name + "'\''"),
    targets: [{provider: ($target | split("/")[0]), model: ($target | split("/")[1]), weight: 1}],
    fallbacks: $fallbacks, scope: "global", priority: $prio
  };
  {
    providers: {
      "teamclaude-canary": prov("/anthropic"; "anthropic"),
      "chatgpt-xdpnet": prov("/qwen"; "openai"),
      "chatgpt-pessoal": prov("/qwen"; "openai"),
      "qwen-kv-router": prov("/qwen"; "openai")
    },
    governance: {routing_rules: [
      rule("review"; 97; "chatgpt-xdpnet/bifrost-chatgpt-gpt-6.2-astra";
        ["chatgpt-pessoal/bifrost-chatgpt-gpt-6.2-astra", "teamclaude-canary/claude-opus-5-5", "qwen-kv-router/ai-server1-local"]),
      rule("unspecified-low"; 164; "qwen-kv-router/ai-server1-local";
        ["chatgpt-xdpnet/bifrost-chatgpt-gpt-6.1-terra-medium", "chatgpt-pessoal/bifrost-chatgpt-gpt-6.1-terra-medium", "teamclaude-canary/claude-sonnet-5-5"]),
      rule("explore"; 162; "qwen-kv-router/ai-server1-local";
        ["chatgpt-xdpnet/bifrost-chatgpt-gpt-6.1-terra-low", "chatgpt-pessoal/bifrost-chatgpt-gpt-6.1-terra-low", "teamclaude-canary/claude-sonnet-5-5"])
    ]},
    client: {enable_logging: true, enforce_auth_on_inference: false},
    logs_store: {enabled: true, type: "sqlite", config: {path: $logs}}
  }' > "$T/data/config.json" || { echo "infra: config generation failed" >&2; exit 2; }

EFFORT_POLICY_FIXTURE_PORT=$STUB_PORT node "$ROOT/tests/e2e/api/runners/effort-policy-fixture.mjs" > "$T/stub.log" 2>&1 &
STUB_PID=$!
if [ -n "$IMAGE" ]; then
  docker run -d --name "$NAME" --network host --user "$(id -u):$(id -g)" \
    -e APP_HOST=127.0.0.1 -e APP_PORT=$GW_PORT \
    -e BIFROST_EFFORT_POLICY=$PDIR/effort-policy.json \
    -v "$T/data":/app/data:rw -v "$T/policy":$PDIR:ro "$IMAGE" >/dev/null \
    || { echo "infra: docker run failed" >&2; exit 2; }
else
  BIFROST_EFFORT_POLICY=$PDIR/effort-policy.json "$BINARY" -app-dir "$T/data" -host 127.0.0.1 -port $GW_PORT > "$T/gateway.log" 2>&1 &
  GW_PID=$!
fi
gateway_log() { if [ -n "$IMAGE" ]; then docker logs "$NAME" 2>&1; else cat "$T/gateway.log"; fi; }

up=0
for _ in $(seq 1 60); do
  if curl -fsS -m 2 "$STUB/__effort/health" >/dev/null 2>&1 && curl -fsS -m 2 "http://127.0.0.1:$GW_PORT/health" >/dev/null 2>&1; then up=1; break; fi
  sleep 1
done
[ "$up" = 1 ] || { echo "infra: gateway or stub not healthy" >&2; gateway_log | tail -20 >&2; exit 2; }

FAIL=0
pass() { printf 'PASS  %s\n' "$1"; }
fail() { printf 'FAIL  %s: %s\n' "$1" "$2"; FAIL=1; }

# The JSON log style escapes the quotes; strip backslashes before matching. Read the log into a
# variable first: with pipefail, grep -q closing the pipe early would fail the whole pipeline.
startup_log=$(gateway_log | tr -d '\\')
if grep -qF "effort policy loaded from $PDIR/effort-policy.json: enabled=true gate_header=\"\" virtual_models=2" <<<"$startup_log"; then
  pass "startup: policy loaded, enabled, no gate, 2 virtual models"
else
  fail "startup" "no 'effort policy loaded ... enabled=true gate_header=\"\" virtual_models=2' line"
  gateway_log | grep -i "effort policy" >&2
fi

# send <case> <model> <client effort or -> <stream true|false>; prints "model=effort" per attempt.
# OpenAI rungs: reasoning_effort. Anthropic rungs: output_config.effort plus "/" thinking.type.
send() {
  local key="$1-$RANDOM$RANDOM" model=$2 effort=$3 stream=$4 body
  body=$(jq -n --arg m "$model" --arg k "$key" --arg e "$effort" --argjson s "$stream" \
    '{model: $m, stream: $s, max_completion_tokens: 16000, messages: [{role: "user", content: ("effort-case: " + $k)}]}
     + (if $e == "-" then {} else {reasoning_effort: $e} end)')
  curl -sS -m 60 -o /dev/null -H 'Content-Type: application/json' -d "$body" "http://127.0.0.1:$GW_PORT/v1/chat/completions" || true
  curl -fsS -m 5 "$STUB/__effort/attempts?case=$key" | jq -r '.attempts[] |
    .body.model + "=" + (if .upstream == "anthropic"
      then ((.body.output_config.effort // "<none>") + "/" + (.body.thinking.type // "<none>"))
      else (.body.reasoning_effort // "<none>") end)' | paste -sd' '
}

check() { # <label> <expected> <actual>
  if [ "$2" = "$3" ]; then pass "$1: $3"; else fail "$1" "expected [$2] got [$3]"; fi
}

for stream in false true; do
  check "review client=high stream=$stream" \
    "bifrost-chatgpt-gpt-6.2-astra=high bifrost-chatgpt-gpt-6.2-astra=high claude-opus-5-5=xhigh/adaptive ai-server1-local=high" \
    "$(send review review high $stream)"
done
check "review client=none" \
  "bifrost-chatgpt-gpt-6.2-astra=<none> bifrost-chatgpt-gpt-6.2-astra=<none> claude-opus-5-5=xhigh/adaptive ai-server1-local=<none>" \
  "$(send review-none review - false)"
for stream in false true; do
  check "unspecified-low client=xhigh stream=$stream" \
    "ai-server1-local=xhigh bifrost-chatgpt-gpt-6.1-terra-medium=xhigh bifrost-chatgpt-gpt-6.1-terra-medium=xhigh claude-sonnet-5-5=high/adaptive" \
    "$(send ul unspecified-low xhigh $stream)"
done
check "explore control client=xhigh (not in the policy)" \
  "ai-server1-local=xhigh bifrost-chatgpt-gpt-6.1-terra-low=xhigh bifrost-chatgpt-gpt-6.1-terra-low=xhigh claude-sonnet-5-5=xhigh/adaptive" \
  "$(send explore explore xhigh false)"

# The gateway's own log store has one row per attempt, and each row carries the request's routing
# log so far. On the Claude rows (review x3, unspecified-low x2, explore x1) there must be exactly
# one effort-policy line per review / unspecified-low row and none on the explore row. Writes are
# batched and asynchronous: wait until the six Claude rows are visible.
DB=$T/data/logs.db
CLAUDE="FROM logs WHERE provider = 'teamclaude-canary'"
for _ in $(seq 1 30); do
  [ -f "$DB" ] && [ "$(sqlite3 -readonly "$DB" "SELECT count(*) $CLAUDE" 2>/dev/null)" = 6 ] && break
  sleep 1
done
if [ -f "$DB" ]; then
  lines=$(sqlite3 -readonly "$DB" "SELECT routing_engine_logs $CLAUDE" \
    | grep -o 'effort-policy: virtual=[^ ]* rung=[^ ]* client="[^"]*" level="[^"]*" effort="[^"]*"' | sort | uniq -c | sed 's/^ *//' | paste -sd';')
  check "logs.db effort-policy lines" \
    '1 effort-policy: virtual=review rung=teamclaude-canary/claude-opus-5-5 client="" level="" effort="xhigh";2 effort-policy: virtual=review rung=teamclaude-canary/claude-opus-5-5 client="high" level="" effort="xhigh";2 effort-policy: virtual=unspecified-low rung=teamclaude-canary/claude-sonnet-5-5 client="xhigh" level="" effort="high"' \
    "$lines"
else
  fail "logs.db" "no log store at $DB"
fi

[ "$FAIL" = 0 ] && echo "RESULT: all PASS" || echo "RESULT: FAIL"
exit "$FAIL"
