// Stub providers for the "Effort policy per rung" harness folder (expertise fork). They stand
// in for the three upstreams of one virtual model so the cases can assert the SERIALIZED body
// Bifrost sends on every attempt of a fallback chain (primary + fallbacks), with no paid call, no
// key and no claim about what the live services accept.
//
// One process listens on one port and serves three upstreams by path prefix, so a single
// isolated gateway (provider_config/effort-policy.config.json) can point its three providers here:
//
//   /qwen/v1/chat/completions       qwen-kv-router stand-in (OpenAI chat). Always 500.
//   /anthropic/v1/messages          teamclaude-canary stand-in (Anthropic Messages). Always 500.
//   /chatgpt/v1/chat/completions    chatgpt-xdpnet stand-in (OpenAI chat). Answers 200.
//
// Every request is recorded with the case marker of its user message ("effort-case: <key>").
// The harness cases put a fresh id in the marker on every send ("effort-case: chat-unary-<guid>"),
// so a second run of the folder never mixes its attempts with the first run's:
//   GET /__effort/attempts?case=<key>   {"case": ..., "attempts": [{"upstream", "body"}, ...]}
//   GET /__effort/health                {"ok": true, "fixture": "effort-policy"}
//
// The ChatGPT stub answers with the recorded attempts of the case embedded in the message
// content, so a harness case can check every attempt from the one response it gets back. The
// verdict itself is computed in the Postman test script, not here.
//
// Run it, then point an isolated gateway at it (see tests/e2e/api/README.md, "Effort policy
// per rung"):
//   node tests/e2e/api/runners/effort-policy-fixture.mjs

import http from "node:http";
import { pathToFileURL } from "node:url";

const port = Number(process.env.EFFORT_POLICY_FIXTURE_PORT || "8796");

const attempts = new Map();

function caseKeyFromBody(body) {
	const text = JSON.stringify(body?.messages ?? body?.input ?? "");
	const m = /effort-case: ([A-Za-z0-9-]+)/.exec(text);
	return m ? m[1] : "";
}

function send(res, status, body, headers = {}) {
	res.writeHead(status, { "Content-Type": "application/json", ...headers });
	res.end(typeof body === "string" ? body : JSON.stringify(body));
}

function chatCompletion(content, stream, res) {
	if (stream) {
		res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache" });
		const delta = (d, finish) =>
			`data: ${JSON.stringify({ id: "c1", object: "chat.completion.chunk", created: 1, model: "m", choices: [{ index: 0, delta: d, finish_reason: finish ?? null }] })}\n\n`;
		res.write(delta({ role: "assistant", content }));
		res.write(delta({}, "stop"));
		res.end("data: [DONE]\n\n");
		return;
	}
	send(res, 200, {
		id: "c1",
		object: "chat.completion",
		created: 1,
		model: "m",
		choices: [{ index: 0, message: { role: "assistant", content }, finish_reason: "stop" }],
		usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
	});
}

export async function handleFixtureRequest(req, res) {
	let url;
	try {
		url = new URL(req.url ?? "", "http://localhost");
	} catch {
		send(res, 404, { error: "bad target" });
		return;
	}
	if (req.method === "GET" && url.pathname === "/__effort/health") {
		send(res, 200, { ok: true, fixture: "effort-policy" });
		return;
	}
	if (req.method === "GET" && url.pathname === "/__effort/attempts") {
		const key = url.searchParams.get("case") || "";
		send(res, 200, { case: key, attempts: attempts.get(key) || [] });
		return;
	}
	const upstream = ["qwen", "anthropic", "chatgpt"].find((u) => url.pathname.startsWith(`/${u}/`));
	if (req.method !== "POST" || !upstream) {
		send(res, 404, { error: "unknown path" });
		return;
	}
	let body;
	try {
		req.setEncoding("utf8");
		let raw = "";
		for await (const chunk of req) raw += chunk;
		body = JSON.parse(raw);
	} catch {
		send(res, 400, { error: "invalid json" });
		return;
	}
	const key = caseKeyFromBody(body);
	if (!attempts.has(key)) attempts.set(key, []);
	attempts.get(key).push({ upstream, body });

	if (upstream === "anthropic") {
		send(res, 500, { type: "error", error: { type: "api_error", message: "effort-policy fixture: forced failure" } });
		return;
	}
	if (upstream === "qwen") {
		send(res, 500, { error: { message: "effort-policy fixture: forced failure", type: "server_error" } });
		return;
	}
	// The serving rung returns every attempt the case produced so far, as the message content.
	chatCompletion(JSON.stringify({ effortAttempts: attempts.get(key) }), body.stream === true, res);
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
	http.createServer((req, res) => {
		handleFixtureRequest(req, res).catch(() => {
			if (!res.headersSent) send(res, 500, { error: "fixture error" });
		});
	}).listen(port, "127.0.0.1", () => {
		console.log(`effort-policy fixture listening on 127.0.0.1:${port}`);
	});
}
