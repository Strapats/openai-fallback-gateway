#!/usr/bin/env node
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CONFIG_PATH = process.env.GATEWAY_CONFIG || path.join(process.cwd(), "config.json");
if (!fs.existsSync(CONFIG_PATH)) {
  console.error(`Gateway config not found: ${CONFIG_PATH}. Copy config.example.json to config.json or set GATEWAY_CONFIG.`);
  process.exit(1);
}
const config = JSON.parse(fs.readFileSync(CONFIG_PATH, "utf8"));
const HOST = config.host || "127.0.0.1";
const PORT = Number(config.port || 8787);
const TOKEN = process.env[config.gatewayTokenEnv || "GATEWAY_TOKEN"] || "";
const LOG_PATH = process.env.GATEWAY_LOG || path.resolve(path.dirname(CONFIG_PATH), config.logFile || "gateway.log");
const UPSTREAM_TIMEOUT_MS = Number(process.env.GATEWAY_UPSTREAM_TIMEOUT_MS || config.upstreamTimeoutMs || 180000);
if (!TOKEN) {
  console.error(`Missing gateway token env: ${config.gatewayTokenEnv || "GATEWAY_TOKEN"}`);
  process.exit(1);
}
const cooldowns = new Map();
const counters = { requests: 0, byProvider: {}, failures: 0 };
const budgetCfg = config.budget || {};
const BUDGET_LIMIT_KEYS = ["dailyRequests", "monthlyRequests", "dailyTokens", "monthlyTokens", "dailyCostUsd", "monthlyCostUsd"];
const BUDGET_LIMITS_PATH = process.env.GATEWAY_BUDGET_LIMITS || path.resolve(path.dirname(CONFIG_PATH), budgetCfg.stateFile ? budgetCfg.stateFile.replace(/state\.json$/, "limits.json") : "budget-limits.json");
function defaultBudgetLimits() {
  return {
    dailyRequests: Number(process.env.GATEWAY_DAILY_REQUEST_CAP || budgetCfg.dailyRequests || 150),
    monthlyRequests: Number(process.env.GATEWAY_MONTHLY_REQUEST_CAP || budgetCfg.monthlyRequests || 2000),
    dailyTokens: Number(process.env.GATEWAY_DAILY_TOKEN_CAP || budgetCfg.dailyTokens || 3000000),
    monthlyTokens: Number(process.env.GATEWAY_MONTHLY_TOKEN_CAP || budgetCfg.monthlyTokens || 30000000),
    dailyCostUsd: Number(process.env.GATEWAY_DAILY_COST_USD_CAP || budgetCfg.dailyCostUsd || 2),
    monthlyCostUsd: Number(process.env.GATEWAY_MONTHLY_COST_USD_CAP || budgetCfg.monthlyCostUsd || 15),
  };
}
function loadBudgetLimits() {
  const limits = defaultBudgetLimits();
  try {
    const parsed = JSON.parse(fs.readFileSync(BUDGET_LIMITS_PATH, "utf8"));
    for (const key of BUDGET_LIMIT_KEYS) {
      if (Number.isFinite(parsed[key]) && parsed[key] >= 0) limits[key] = Number(parsed[key]);
    }
  } catch {}
  return limits;
}
function saveBudgetLimits() {
  fs.writeFileSync(BUDGET_LIMITS_PATH, JSON.stringify(BUDGET_LIMITS, null, 2) + "\n", { mode: 0o600 });
}
let BUDGET_LIMITS = loadBudgetLimits();
const BUDGET_PATH = process.env.GATEWAY_BUDGET_STATE || path.resolve(path.dirname(CONFIG_PATH), budgetCfg.stateFile || "budget-state.json");
const todayKey = () => new Date().toISOString().slice(0, 10);
const monthKey = () => new Date().toISOString().slice(0, 7);
function freshBudget() {
  return { day: todayKey(), month: monthKey(), dailyRequests: 0, monthlyRequests: 0, dailyTokens: 0, monthlyTokens: 0, dailyCostUsd: 0, monthlyCostUsd: 0 };
}
function loadBudget() {
  try {
    const parsed = JSON.parse(fs.readFileSync(BUDGET_PATH, "utf8"));
    const b = { ...freshBudget(), ...parsed };
    if (b.day !== todayKey()) { b.day = todayKey(); b.dailyRequests = 0; b.dailyTokens = 0; b.dailyCostUsd = 0; }
    if (b.month !== monthKey()) { b.month = monthKey(); b.monthlyRequests = 0; b.monthlyTokens = 0; b.monthlyCostUsd = 0; }
    return b;
  } catch { return freshBudget(); }
}
let budget = loadBudget();
function saveBudget() {
  try { fs.writeFileSync(BUDGET_PATH, JSON.stringify(budget, null, 2) + "\n", { mode: 0o600 }); } catch {}
}
function budgetBlockReason() {
  if (budget.dailyRequests >= BUDGET_LIMITS.dailyRequests) return "daily request budget reached";
  if (budget.monthlyRequests >= BUDGET_LIMITS.monthlyRequests) return "monthly request budget reached";
  if (budget.dailyTokens >= BUDGET_LIMITS.dailyTokens) return "daily token budget reached";
  if (budget.monthlyTokens >= BUDGET_LIMITS.monthlyTokens) return "monthly token budget reached";
  return null;
}
function beginRequestBudget() {
  budget = loadBudget();
  const reason = budgetBlockReason();
  if (reason) return reason;
  budget.dailyRequests += 1;
  budget.monthlyRequests += 1;
  saveBudget();
  return null;
}
function costBudgetBlocked() {
  budget = loadBudget();
  return budget.dailyCostUsd >= BUDGET_LIMITS.dailyCostUsd || budget.monthlyCostUsd >= BUDGET_LIMITS.monthlyCostUsd;
}
function recordUsageBudget(provider, mappedModel, usage) {
  if (!usage || typeof usage !== "object") return;
  const prompt = Number(usage.prompt_tokens || usage.input_tokens || 0);
  const completion = Number(usage.completion_tokens || usage.output_tokens || 0);
  const total = Number(usage.total_tokens || prompt + completion || 0);
  if (!Number.isFinite(total) || total <= 0) return;
  budget = loadBudget();
  budget.dailyTokens += total;
  budget.monthlyTokens += total;
  if (provider.pricing) {
    const p = provider.pricing;
    const perModel = p.perModel?.[mappedModel];
    const inputPerM = Number(perModel?.input ?? p.inputPerM ?? 0);
    const outputPerM = Number(perModel?.output ?? p.outputPerM ?? 0);
    const usd = (prompt / 1e6) * inputPerM + (completion / 1e6) * outputPerM;
    budget.dailyCostUsd += usd;
    budget.monthlyCostUsd += usd;
  }
  saveBudget();
}

function stripPrefixes(value) {
  let s = String(value || "").trim();
  for (let i = 0; i < 6; i++) {
    const slash = s.indexOf("/");
    if (slash <= 0) break;
    const head = s.slice(0, slash);
    if (["openrouter", "opencode-go", "opencode", "paperclip", "openai", "deepseek"].includes(head)) s = s.slice(slash + 1);
    else break;
  }
  return s;
}

function selectModel(provider, requestedModel) {
  const raw = String(requestedModel || "");
  const stripped = stripPrefixes(raw);
  const models = Array.isArray(provider.models) ? provider.models : [];
  const match = models.find((id) => raw.includes(id) || stripped === id || stripped.includes(id));
  if (match) return match;
  if (provider.defaultModel) return provider.defaultModel;
  if (models.length) return models[0];
  return stripped || raw;
}

function loadProviders() {
  const list = Array.isArray(config.providers) ? config.providers : [];
  if (!list.length) throw new Error("Gateway config needs at least one provider");
  return list.map((p) => ({
    name: p.name,
    baseUrl: String(p.baseUrl || "").replace(/\/+$/, ""),
    url: `${String(p.baseUrl || "").replace(/\/+$/, "")}${p.chatCompletionsPath || "/chat/completions"}`,
    key: process.env[p.apiKeyEnv] || "",
    apiKeyEnv: p.apiKeyEnv,
    models: p.models || [],
    defaultModel: p.defaultModel || "",
    userAgent: p.userAgent || "openai-fallback-gateway/0.1.0",
    sendSessionHeader: p.sendSessionHeader !== false,
    headers: p.headers || {},
    pricing: p.pricing || null,
    cooldownMs: {
      rateLimit: p.cooldownMs?.rateLimit ?? 60000,
      auth: p.cooldownMs?.auth ?? 300000,
      server: p.cooldownMs?.server ?? 15000,
      network: p.cooldownMs?.network ?? 15000,
    },
    selectModel: (model) => selectModel(p, model),
  }));
}
const providers = loadProviders();

function log(entry) {
  const line = JSON.stringify({ ts: new Date().toISOString(), ...entry });
  try { fs.appendFileSync(LOG_PATH, line + "\n", { mode: 0o600 }); } catch {}
  try { console.log(line); } catch {}
}

function writeJson(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(payload) });
  res.end(payload);
}

function adminPageHtml() {
  return `<!doctype html><html><head><meta charset="utf-8"><title>Gateway Budget</title>
<style>body{font-family:system-ui,sans-serif;max-width:680px;margin:2rem auto;padding:0 1rem}label{display:block;margin:.6rem 0}input{padding:.4rem;width:12rem}button{padding:.5rem 1rem;margin-top:1rem}pre{background:#f4f4f4;padding:1rem;overflow:auto}</style></head>
<body><h1>Gateway Budget</h1>
<p>Token: <input id="token" type="password" placeholder="GATEWAY_TOKEN" autocomplete="off"></p>
<button id="load">Load</button> <button id="save">Save limits</button> <span id="msg"></span>
<div id="fields"></div>
<h3>Current usage</h3><pre id="usage">Load to view</pre>
<script>
const keys=["dailyRequests","monthlyRequests","dailyTokens","monthlyTokens","dailyCostUsd","monthlyCostUsd"];
const tok=document.getElementById("token"), msg=document.getElementById("msg"), fields=document.getElementById("fields");
tok.value=localStorage.getItem("gatewayToken")||"";
function api(method,path,body){const t=tok.value.trim();localStorage.setItem("gatewayToken",t);return fetch(path,{method,headers:{Authorization:"Bearer "+t,"Content-Type":"application/json"},body:body?JSON.stringify(body):undefined}).then(async r=>{const d=await r.json();if(!r.ok)throw new Error(d.error?.message||r.status);return d;});}
function render(d){fields.innerHTML=keys.map(k=>'<label>'+k+' <input data-k="'+k+'" type="number" min="0" step="1" value="'+d.limits[k]+'"></label>').join("");document.getElementById("usage").textContent=JSON.stringify(d.usage,null,2);}
document.getElementById("load").onclick=()=>api("GET","/admin/budget").then(render).catch(e=>msg.textContent=e.message);
document.getElementById("save").onclick=()=>{const limits={};for(const k of keys){const v=Number(fields.querySelector('[data-k="'+k+'"]').value);if(!Number.isFinite(v)||v<0)return msg.textContent="Invalid "+k;limits[k]=v;}api("PUT","/admin/budget",{limits}).then(d=>{msg.textContent="Saved";render(d);}).catch(e=>msg.textContent=e.message);};
</script></body></html>`;
}

function isCoolingDown(name) {
  const until = cooldowns.get(name) || 0;
  return Number.isFinite(until) && until > Date.now();
}

function setCooldown(name, ms) {
  cooldowns.set(name, Date.now() + ms);
}

function retryAfterMs(resp) {
  const raw = resp.headers.get("retry-after");
  if (!raw) return null;
  const seconds = Number(raw);
  if (Number.isFinite(seconds) && seconds > 0) return Math.min(seconds * 1000, 300_000);
  const date = Date.parse(raw);
  if (Number.isFinite(date)) return Math.min(Math.max(1000, date - Date.now()), 300_000);
  return null;
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on("data", (chunk) => {
      size += chunk.length;
      if (size > 8 * 1024 * 1024) {
        reject(Object.assign(new Error("Request body too large"), { statusCode: 413 }));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

function checkAuth(req) {
  const auth = req.headers.authorization || "";
  return auth === `Bearer ${TOKEN}`;
}

function sessionIdFrom(req, body) {
  const direct = req.headers["x-opencode-session"] || req.headers["x-session-id"] || req.headers["x-paperclip-run-id"];
  if (typeof direct === "string" && direct.trim()) return direct.trim().slice(0, 200);
  if (typeof body?.session_id === "string" && body.session_id.trim()) return body.session_id.trim().slice(0, 200);
  return `fallback-gateway-${randomUUID()}`;
}

async function handleChat(req, res) {
  const started = Date.now();
  counters.requests += 1;
  let body;
  try {
    const raw = await readBody(req);
    body = JSON.parse(raw || "{}");
  } catch (err) {
    return writeJson(res, err.statusCode || 400, { error: { message: "Invalid JSON request body" } });
  }
  if (!body || typeof body !== "object" || !Array.isArray(body.messages)) {
    return writeJson(res, 400, { error: { message: "messages array is required" } });
  }
  const requestedModel = String(body.model || config.defaultPublicModel || "auto");
  const sessionId = sessionIdFrom(req, body);
  const attempts = [];
  const budgetReason = beginRequestBudget();
  if (budgetReason) {
    return writeJson(res, 429, { error: { type: "budget_exceeded", message: `Gateway budget exceeded: ${budgetReason}`, budget, limits: BUDGET_LIMITS } });
  }

  for (const provider of providers) {
    if (!provider.key) {
      attempts.push({ provider: provider.name, skipped: "missing_key" });
      continue;
    }
    if (isCoolingDown(provider.name)) {
      attempts.push({ provider: provider.name, skipped: "cooldown" });
      continue;
    }
    if (provider.pricing && costBudgetBlocked()) {
      attempts.push({ provider: provider.name, skipped: "budget_exceeded" });
      continue;
    }
    const mappedModel = provider.selectModel(requestedModel);
    const upstreamBody = { ...body, model: mappedModel };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);
    let upstream;
    try {
      upstream = await fetch(provider.url, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Accept: body.stream ? "text/event-stream" : "application/json",
          "User-Agent": provider.userAgent,
          ...(provider.sendSessionHeader ? { "x-opencode-session": sessionId } : {}),
          Authorization: `Bearer ${provider.key}`,
          ...provider.headers,
        },
        body: JSON.stringify(upstreamBody),
        signal: controller.signal,
      });
    } catch (err) {
      clearTimeout(timer);
      const msg = err instanceof Error ? err.message : String(err);
      attempts.push({ provider: provider.name, model: mappedModel, error: msg.slice(0, 200) });
      setCooldown(provider.name, provider.cooldownMs.network);
      log({ event: "upstream_error", provider: provider.name, requestedModel, mappedModel, error: msg.slice(0, 200), ms: Date.now() - started });
      continue;
    }
    clearTimeout(timer);

    if (!upstream.ok) {
      const retryMs = retryAfterMs(upstream);
      let snippet = "";
      try { snippet = (await upstream.text()).slice(0, 400); } catch {}
      attempts.push({ provider: provider.name, model: mappedModel, status: upstream.status, error: snippet });
      if ([429, 402].includes(upstream.status)) setCooldown(provider.name, retryMs || provider.cooldownMs.rateLimit);
      else if ([401, 403].includes(upstream.status)) setCooldown(provider.name, provider.cooldownMs.auth);
      else if (upstream.status >= 500) setCooldown(provider.name, provider.cooldownMs.network);
      log({ event: "upstream_http_error", provider: provider.name, requestedModel, mappedModel, status: upstream.status, ms: Date.now() - started });
      continue;
    }

    counters.byProvider[provider.name] = (counters.byProvider[provider.name] || 0) + 1;
    const contentType = upstream.headers.get("content-type") || (body.stream ? "text/event-stream" : "application/json");
    if (body.stream) {
      res.writeHead(200, { "Content-Type": contentType, "Cache-Control": "no-cache", Connection: "keep-alive" });
      if (!upstream.body) { res.end(); return; }
      try {
        const nodeStream = Readable.fromWeb(upstream.body);
        nodeStream.on("error", () => { try { res.end(); } catch {} });
        nodeStream.pipe(res);
      } catch {
        res.end();
      }
      log({ event: "success", provider: provider.name, requestedModel, mappedModel, stream: true, ms: Date.now() - started });
      return;
    }
    let text;
    try { text = await upstream.text(); } catch (err) {
      attempts.push({ provider: provider.name, model: mappedModel, error: "body_read_failed" });
      continue;
    }
    let usage = null;
    try { const parsed = JSON.parse(text); usage = parsed.usage || null; } catch {}
    recordUsageBudget(provider, mappedModel, usage);
    res.writeHead(200, { "Content-Type": contentType, "Content-Length": Buffer.byteLength(text) });
    res.end(text);
    log({ event: "success", provider: provider.name, requestedModel, mappedModel, status: 200, usage, ms: Date.now() - started });
    return;
  }

  counters.failures += 1;
  log({ event: "all_failed", requestedModel, attempts, ms: Date.now() - started });
  writeJson(res, 502, { error: { message: "All configured providers failed", attempts } });
}


function contentToText(content) {
  if (typeof content === "string") return content;
  if (!Array.isArray(content)) return "";
  return content.map((part) => {
    if (typeof part === "string") return part;
    if (!part || typeof part !== "object") return "";
    return part.text ?? part.input_text ?? part.output_text ?? part.content ?? "";
  }).join("");
}

function responsesToChat(body) {
  const messages = [];
  if (typeof body.instructions === "string" && body.instructions.trim()) {
    messages.push({ role: "system", content: body.instructions });
  }
  const input = body.input;
  if (typeof input === "string") {
    messages.push({ role: "user", content: input });
  } else if (Array.isArray(input)) {
    for (const item of input) {
      if (!item || typeof item !== "object") continue;
      if (item.type === "message" || item.role) {
        const role = ["developer", "system"].includes(item.role) ? "system" : item.role === "assistant" ? "assistant" : item.role === "tool" ? "tool" : "user";
        if (role === "tool") {
          messages.push({ role: "tool", tool_call_id: item.tool_call_id || item.call_id || item.id || "", content: contentToText(item.content) });
        } else {
          messages.push({ role, content: contentToText(item.content) });
        }
      } else if (item.type === "function_call" || item.type === "custom_tool_call") {
        const call = {
          id: item.call_id || item.id || `call_${randomUUID().replace(/-/g, "")}`,
          type: "function",
          function: { name: item.name || "", arguments: item.type === "custom_tool_call" ? JSON.stringify({ input: item.input ?? "" }) : (item.arguments || "{}") },
        };
        const last = messages[messages.length - 1];
        if (last && last.role === "assistant" && Array.isArray(last.tool_calls)) last.tool_calls.push(call);
        else messages.push({ role: "assistant", content: null, tool_calls: [call] });
      } else if (item.type === "function_call_output" || item.type === "custom_tool_call_output") {
        const output = typeof item.output === "string" ? item.output : JSON.stringify(item.output ?? "");
        messages.push({ role: "tool", tool_call_id: item.call_id || item.id || "", content: output });
      }
    }
  }
  const chat = { model: body.model, messages };
  if (Array.isArray(body.tools)) {
    const tools = body.tools
      .filter((t) => t && t.type === "function" && t.name)
      .map((t) => ({ type: "function", function: { name: t.name, description: t.description || "", parameters: t.parameters || { type: "object", properties: {} }, ...(t.strict !== undefined ? { strict: t.strict } : {}) } }));
    if (tools.length) chat.tools = tools;
  }
  if (body.tool_choice !== undefined) {
    if (typeof body.tool_choice === "string") chat.tool_choice = body.tool_choice;
    else if (body.tool_choice && body.tool_choice.type === "function" && body.tool_choice.name) chat.tool_choice = { type: "function", function: { name: body.tool_choice.name } };
  }
  if (typeof body.max_output_tokens === "number") chat.max_tokens = body.max_output_tokens;
  else if (typeof body.max_tokens === "number") chat.max_tokens = body.max_tokens;
  if (typeof body.temperature === "number") chat.temperature = body.temperature;
  if (typeof body.top_p === "number") chat.top_p = body.top_p;
  if (typeof body.parallel_tool_calls === "boolean") chat.parallel_tool_calls = body.parallel_tool_calls;
  if (typeof body.user === "string") chat.user = body.user;
  return chat;
}

function chatToResponse(chatJson, requestedModel, body) {
  const choice = Array.isArray(chatJson.choices) ? chatJson.choices[0] : null;
  const message = choice?.message || {};
  const output = [];
  if (typeof message.content === "string" && message.content.length > 0) {
    output.push({
      id: `msg_${randomUUID().replace(/-/g, "")}`,
      type: "message",
      status: "completed",
      role: "assistant",
      content: [{ type: "output_text", text: message.content, annotations: [] }],
    });
  }
  if (Array.isArray(message.tool_calls)) {
    for (const tc of message.tool_calls) {
      output.push({
        id: `fc_${randomUUID().replace(/-/g, "")}`,
        type: "function_call",
        status: "completed",
        call_id: tc.id || `call_${randomUUID().replace(/-/g, "")}`,
        name: tc.function?.name || "",
        arguments: tc.function?.arguments || "{}",
      });
    }
  }
  if (!output.length) {
    output.push({ id: `msg_${randomUUID().replace(/-/g, "")}`, type: "message", status: "completed", role: "assistant", content: [{ type: "output_text", text: "", annotations: [] }] });
  }
  const u = chatJson.usage || {};
  return {
    id: `resp_${randomUUID().replace(/-/g, "")}`,
    object: "response",
    created_at: Math.floor(Date.now() / 1000),
    status: "completed",
    error: null,
    incomplete_details: null,
    instructions: body.instructions ?? null,
    max_output_tokens: body.max_output_tokens ?? null,
    model: requestedModel,
    output,
    parallel_tool_calls: body.parallel_tool_calls ?? true,
    previous_response_id: body.previous_response_id ?? null,
    reasoning: body.reasoning ?? { effort: null, summary: null },
    store: false,
    temperature: body.temperature ?? null,
    text: { format: { type: "text" } },
    tool_choice: body.tool_choice ?? "auto",
    tools: body.tools ?? [],
    top_p: body.top_p ?? null,
    truncation: body.truncation ?? "disabled",
    usage: {
      input_tokens: u.prompt_tokens ?? 0,
      input_tokens_details: { cached_tokens: u.prompt_tokens_details?.cached_tokens ?? u.prompt_cache_hit_tokens ?? 0 },
      output_tokens: u.completion_tokens ?? 0,
      output_tokens_details: { reasoning_tokens: u.completion_tokens_details?.reasoning_tokens ?? 0 },
      total_tokens: u.total_tokens ?? 0,
    },
    user: body.user ?? null,
    metadata: body.metadata ?? {},
  };
}

function writeResponsesStream(res, response) {
  res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", Connection: "keep-alive" });
  let seq = 0;
  const send = (type, payload) => {
    res.write(`event: ${type}\ndata: ${JSON.stringify({ type, sequence_number: seq++, ...payload })}\n\n`);
  };
  const inProgress = { ...response, status: "in_progress", output: [] };
  send("response.created", { response: inProgress });
  send("response.in_progress", { response: inProgress });
  response.output.forEach((item, outputIndex) => {
    if (item.type === "message") {
      send("response.output_item.added", { output_index: outputIndex, item: { ...item, status: "in_progress", content: [] } });
      send("response.content_part.added", { item_id: item.id, output_index: outputIndex, content_index: 0, part: { type: "output_text", text: "", annotations: [] } });
      const text = item.content?.[0]?.text || "";
      if (text) send("response.output_text.delta", { item_id: item.id, output_index: outputIndex, content_index: 0, delta: text });
      send("response.output_text.done", { item_id: item.id, output_index: outputIndex, content_index: 0, text });
      send("response.content_part.done", { item_id: item.id, output_index: outputIndex, content_index: 0, part: item.content?.[0] || { type: "output_text", text, annotations: [] } });
      send("response.output_item.done", { output_index: outputIndex, item });
    } else if (item.type === "function_call") {
      send("response.output_item.added", { output_index: outputIndex, item: { ...item, status: "in_progress", arguments: "" } });
      send("response.function_call_arguments.delta", { item_id: item.id, output_index: outputIndex, delta: item.arguments });
      send("response.function_call_arguments.done", { item_id: item.id, output_index: outputIndex, arguments: item.arguments });
      send("response.output_item.done", { output_index: outputIndex, item });
    } else {
      send("response.output_item.done", { output_index: outputIndex, item });
    }
  });
  send("response.completed", { response });
  res.end();
}

async function handleResponses(req, res) {
  const started = Date.now();
  counters.requests += 1;
  let body;
  try { body = JSON.parse((await readBody(req)) || "{}"); }
  catch { return writeJson(res, 400, { error: { message: "Invalid JSON request body" } }); }
  if (!body || typeof body !== "object" || (typeof body.input !== "string" && !Array.isArray(body.input))) {
    return writeJson(res, 400, { error: { message: "input is required" } });
  }
  const requestedModel = String(body.model || config.defaultPublicModel || "auto");
  const chatBodyBase = responsesToChat(body);
  chatBodyBase.stream = false;
  const sessionId = sessionIdFrom(req, body);
  const attempts = [];
  const budgetReason = beginRequestBudget();
  if (budgetReason) {
    return writeJson(res, 429, { error: { type: "budget_exceeded", message: `Gateway budget exceeded: ${budgetReason}`, budget, limits: BUDGET_LIMITS } });
  }

  for (const provider of providers) {
    if (!provider.key) { attempts.push({ provider: provider.name, skipped: "missing_key" }); continue; }
    if (isCoolingDown(provider.name)) { attempts.push({ provider: provider.name, skipped: "cooldown" }); continue; }
    if (provider.pricing && costBudgetBlocked()) { attempts.push({ provider: provider.name, skipped: "budget_exceeded" }); continue; }
    const mappedModel = provider.selectModel(requestedModel);
    const upstreamBody = { ...chatBodyBase, model: mappedModel };
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), UPSTREAM_TIMEOUT_MS);
    let upstream;
    try {
      upstream = await fetch(provider.url, {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json", "User-Agent": provider.userAgent, ...(provider.sendSessionHeader ? { "x-opencode-session": sessionId } : {}), Authorization: `Bearer ${provider.key}`, ...provider.headers },
        body: JSON.stringify(upstreamBody),
        signal: controller.signal,
      });
    } catch (err) {
      clearTimeout(timer);
      const msg = err instanceof Error ? err.message : String(err);
      attempts.push({ provider: provider.name, model: mappedModel, error: msg.slice(0, 200) });
      setCooldown(provider.name, provider.cooldownMs.network);
      log({ event: "responses_upstream_error", provider: provider.name, requestedModel, mappedModel, error: msg.slice(0, 200), ms: Date.now() - started });
      continue;
    }
    clearTimeout(timer);
    if (!upstream.ok) {
      const retryMs = retryAfterMs(upstream);
      let snippet = "";
      try { snippet = (await upstream.text()).slice(0, 400); } catch {}
      attempts.push({ provider: provider.name, model: mappedModel, status: upstream.status, error: snippet });
      if ([429, 402].includes(upstream.status)) setCooldown(provider.name, retryMs || provider.cooldownMs.rateLimit);
      else if ([401, 403].includes(upstream.status)) setCooldown(provider.name, provider.cooldownMs.auth);
      else if (upstream.status >= 500) setCooldown(provider.name, provider.cooldownMs.network);
      log({ event: "responses_upstream_http_error", provider: provider.name, requestedModel, mappedModel, status: upstream.status, ms: Date.now() - started });
      continue;
    }
    let chatJson;
    try { chatJson = await upstream.json(); } catch {
      attempts.push({ provider: provider.name, model: mappedModel, error: "invalid_json" });
      continue;
    }
    counters.byProvider[provider.name] = (counters.byProvider[provider.name] || 0) + 1;
    recordUsageBudget(provider, mappedModel, chatJson.usage || null);
    const response = chatToResponse(chatJson, requestedModel, body);
    if (body.stream === true) writeResponsesStream(res, response);
    else writeJson(res, 200, response);
    log({ event: "responses_success", provider: provider.name, requestedModel, mappedModel, stream: body.stream === true, usage: chatJson.usage || null, ms: Date.now() - started });
    return;
  }
  counters.failures += 1;
  log({ event: "responses_all_failed", requestedModel, attempts, ms: Date.now() - started });
  writeJson(res, 502, { error: { message: "All configured providers failed", attempts } });
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", `http://${HOST}:${PORT}`);
    if (url.pathname === "/healthz" && req.method === "GET") {
      return writeJson(res, 200, {
        ok: true,
        providers: providers.map((p) => ({ name: p.name, configured: Boolean(p.key), cooldownUntil: cooldowns.get(p.name) && cooldowns.get(p.name) > Date.now() ? new Date(cooldowns.get(p.name)).toISOString() : null })),
        counters,
        budget,
        budgetLimits: BUDGET_LIMITS,
      });
    }
    if (url.pathname === "/admin" && req.method === "GET") {
      const html = adminPageHtml();
      res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Content-Length": Buffer.byteLength(html) });
      res.end(html);
      return;
    }
    if (!checkAuth(req)) {
      return writeJson(res, 401, { error: { message: "Unauthorized" } });
    }
    if (url.pathname === "/admin/budget" && req.method === "GET") {
      budget = loadBudget();
      return writeJson(res, 200, { limits: BUDGET_LIMITS, usage: budget });
    }
    if (url.pathname === "/admin/budget" && req.method === "PUT") {
      try {
        const parsed = JSON.parse((await readBody(req)) || "{}");
        const next = { ...BUDGET_LIMITS };
        for (const key of BUDGET_LIMIT_KEYS) {
          if (parsed.limits?.[key] !== undefined) {
            const value = Number(parsed.limits[key]);
            if (!Number.isFinite(value) || value < 0) throw new Error("Invalid " + key);
            next[key] = value;
          }
        }
        BUDGET_LIMITS = next;
        saveBudgetLimits();
        log({ event: "budget_limits_updated", limits: BUDGET_LIMITS });
        budget = loadBudget();
        return writeJson(res, 200, { limits: BUDGET_LIMITS, usage: budget });
      } catch (err) {
        return writeJson(res, 400, { error: { message: err instanceof Error ? err.message : "Invalid limits" } });
      }
    }
    if (url.pathname === "/v1/models" && req.method === "GET") {
      return writeJson(res, 200, {
        object: "list",
        data: (config.publicModels || ["auto"]).map((id) => ({ id, object: "model", owned_by: "openai-fallback-gateway" })),
      });
    }
    if (url.pathname === "/v1/chat/completions" && req.method === "POST") {
      return await handleChat(req, res);
    }
    if (url.pathname === "/v1/responses" && req.method === "POST") {
      return await handleResponses(req, res);
    }
    writeJson(res, 404, { error: { message: "Not found" } });
  } catch (err) {
    try { writeJson(res, 500, { error: { message: "Internal gateway error" } }); } catch {}
  }
});

server.listen(PORT, HOST, () => {
  log({ event: "started", host: HOST, port: PORT, providers: providers.map((p) => p.name) });
});
