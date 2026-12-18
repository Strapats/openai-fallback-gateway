import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";

function listen(handler) {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, "127.0.0.1", () => resolve({ server, port: server.address().port }));
  });
}

async function waitFor(url, timeoutMs = 5000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    try { const r = await fetch(url); if (r.ok) return; } catch {}
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error("gateway did not become ready");
}

test("falls back from failing provider and serves chat + responses", async () => {
  let firstCalls = 0, secondCalls = 0;
  const first = await listen((req, res) => {
    firstCalls += 1;
    res.writeHead(429, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: { message: "rate limited" } }));
  });
  const second = await listen(async (req, res) => {
    secondCalls += 1;
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      id: "chatcmpl-test",
      object: "chat.completion",
      model: body.model,
      choices: [{ index: 0, message: { role: "assistant", content: "OK" }, finish_reason: "stop" }],
      usage: { prompt_tokens: 3, completion_tokens: 1, total_tokens: 4 },
    }));
  });

  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "gateway-test-"));
  const configPath = path.join(tmp, "config.json");
  const port = 18000 + Math.floor(Math.random() * 1000);
  fs.writeFileSync(configPath, JSON.stringify({
    host: "127.0.0.1", port, gatewayTokenEnv: "GATEWAY_TOKEN", logFile: path.join(tmp, "gateway.log"),
    providers: [
      { name: "first", baseUrl: `http://127.0.0.1:${first.port}`, apiKeyEnv: "TEST_KEY_A", defaultModel: "model-a" },
      { name: "second", baseUrl: `http://127.0.0.1:${second.port}`, apiKeyEnv: "TEST_KEY_B", defaultModel: "model-b" },
    ],
  }));
  const child = spawn(process.execPath, [path.resolve("src/server.js")], {
    env: { ...process.env, GATEWAY_CONFIG: configPath, GATEWAY_TOKEN: "test-token", TEST_KEY_A: "a", TEST_KEY_B: "b" },
    stdio: "ignore",
  });
  try {
    await waitFor(`http://127.0.0.1:${port}/healthz`);
    const unauth = await fetch(`http://127.0.0.1:${port}/v1/models`);
    assert.equal(unauth.status, 401);

    const chat = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
      method: "POST",
      headers: { Authorization: "Bearer test-token", "Content-Type": "application/json" },
      body: JSON.stringify({ model: "model-a", messages: [{ role: "user", content: "hi" }] }),
    });
    assert.equal(chat.status, 200);
    const chatJson = await chat.json();
    assert.equal(chatJson.choices[0].message.content, "OK");
    assert.equal(chatJson.model, "model-b");
    assert.equal(firstCalls, 1);
    assert.equal(secondCalls, 1);

    const responses = await fetch(`http://127.0.0.1:${port}/v1/responses`, {
      method: "POST",
      headers: { Authorization: "Bearer test-token", "Content-Type": "application/json" },
      body: JSON.stringify({ model: "model-a", input: "hi" }),
    });
    assert.equal(responses.status, 200);
    const respJson = await responses.json();
    assert.equal(respJson.object, "response");
    assert.equal(respJson.output[0].content[0].text, "OK");
    assert.equal(secondCalls, 2);
  } finally {
    child.kill("SIGTERM");
    first.server.close();
    second.server.close();
    fs.rmSync(tmp, { recursive: true, force: true });
  }
});
