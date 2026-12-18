# OpenAI Fallback Gateway

A small local **OpenAI-compatible gateway** that tries an ordered list of API-key providers and automatically falls back when one is rate-limited, out of quota, unauthorized, or unavailable.

It exposes:

- `POST /v1/chat/completions` (OpenAI Chat Completions proxy, streaming and non-streaming)
- `POST /v1/responses` (OpenAI Responses API adapter for Codex/Paperclip Runner)
- `GET /v1/models`
- `GET /healthz`
- `GET /admin` — token-protected browser UI to view usage and edit budget limits live (`/admin/budget` GET/PUT)
- `GET/PUT /admin/settings` — provider order, enabled/disabled providers, cooldown durations, upstream timeout, log path, model mapping rules, and custom OpenAI-compatible providers
- `POST /admin/cooldowns/clear` — clear one provider or all active cooldowns
- `POST /admin/budget/reset` — reset daily/monthly gateway usage counters

Keys stay in environment variables. The gateway binds to `127.0.0.1` and requires a bearer token.

## Use cases

- Put a prepaid subscription API (e.g. OpenCode Go) before a prepaid API (e.g. DeepSeek) and a pay-as-you-go API (e.g. OpenRouter).
- Plug it into Paperclip as a local `openai` AI connection with `routing.kind: "local"` and add it to a Paperclip AI connection pool.
- Keep provider-specific model aliases/config out of agent prompts.

## Quick start

```bash
npm run setup
# Writes config.json and a private .env (0600) with token + provider keys.
set -a; source .env; set +a
npm start
```

Or configure manually: copy `config.example.json` to `config.json`, set `GATEWAY_TOKEN`, `OPENCODE_API_KEY`, `DEEPSEEK_API_KEY`, `OPENROUTER_API_KEY` in the environment, then run `node src/server.js`.

Health:

```bash
curl http://127.0.0.1:8787/healthz
```

Chat:

```bash
curl http://127.0.0.1:8787/v1/chat/completions \
  -H "Authorization: Bearer $GATEWAY_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"model":"auto","messages":[{"role":"user","content":"Say hi"}]}'
```

## Configuration

See `config.example.json`:

- `host` (default `127.0.0.1`), `port` (default `8787`)
- `gatewayTokenEnv` (default `GATEWAY_TOKEN`)
- `providers[]` in priority order:
  - `name`, `baseUrl`, `apiKeyEnv`
  - `models[]` and `defaultModel` (model alias matching)
  - optional `headers`, `userAgent`, `sendSessionHeader`, `cooldownMs`
- `publicModels` for `/v1/models`
- `upstreamTimeoutMs` / env `GATEWAY_UPSTREAM_TIMEOUT_MS`
- `budget`: daily/monthly request, token and estimated USD caps (persisted in `budget-state.json`; env overrides `GATEWAY_DAILY_REQUEST_CAP`, `GATEWAY_MONTHLY_REQUEST_CAP`, `GATEWAY_DAILY_TOKEN_CAP`, `GATEWAY_MONTHLY_TOKEN_CAP`, `GATEWAY_DAILY_COST_USD_CAP`, `GATEWAY_MONTHLY_COST_USD_CAP`)
- `providers[].pricing`: optional per-1M-token input/output prices for estimated-cost caps (overall or `perModel`)

### Provider order example

```json
[
  { "name": "opencode-go", "baseUrl": "https://opencode.ai/inference/go/openai/v1", "apiKeyEnv": "OPENCODE_API_KEY", "defaultModel": "deepseek-v4.1-flash" },
  { "name": "deepseek", "baseUrl": "https://api.deepseek.com", "apiKeyEnv": "DEEPSEEK_API_KEY", "defaultModel": "deepseek-flash" },
  { "name": "openrouter", "baseUrl": "https://openrouter.ai/api/v1", "apiKeyEnv": "OPENROUTER_API_KEY", "defaultModel": "qwen/qwen3.7-flash" }
]
```

## Paperclip integration

Create a shared AI connection in Paperclip:

```json
{
  "provider": "openai",
  "method": "api_key",
  "ownership": "shared",
  "name": "Local Fallback Gateway",
  "apiKey": "<GATEWAY_TOKEN>",
  "routing": {
    "kind": "local",
    "protocol": "responses",
    "baseUrl": "http://127.0.0.1:8787/v1",
    "auth": "bearer",
    "models": [{ "id": "gpt-6-astra" }]
  }
}
```

Then add it as a pool member with profile `{ "provider": "codex", "model": "gpt-6-astra" }`.

For OpenAI Chat Completions clients, use `routing.protocol: "chat"` and a compatible `opencode` profile/client.

## Behavior

- Tries providers in order; skips providers with missing keys or active cooldowns.
- Falls back on network errors/timeouts and 401/402/403/429/5xx.
- Cooldowns: rate/quota 60s (or `Retry-After`), auth 5m, server/network 15s (configurable).
- Logs provider, model mapping, latency, status and usage counters to `gateway.log`; no prompt/key logging.
- Enforces persisted daily/monthly request, token and estimated-cost budgets; returns HTTP `429` with `budget_exceeded` when exceeded.
- Admins can view usage and update limits at `/admin` (enter the gateway token); changes persist to `budget-limits.json` and apply without restart. Environment/config values provide defaults, persisted limits override them on restart.
- `x-opencode-session` is forwarded/generated automatically when `sendSessionHeader` is enabled.
- Responses API translation parses DeepSeek DSML tool-call text into proper `function_call` output items and replays `reasoning_content` placeholders on DeepSeek tool turns.
- Operator settings persist to `gateway-settings.json` next to `config.json` (override path with `GATEWAY_SETTINGS_PATH`).

## systemd user service

```ini
[Unit]
Description=OpenAI Fallback Gateway

[Service]
WorkingDirectory=%h/src/openai-fallback-gateway
EnvironmentFile=%h/.config/openai-fallback-gateway.env
ExecStart=/usr/bin/env node src/server.js
Restart=always

[Install]
WantedBy=default.target
```

## Test

```bash
npm test
```

## License

MIT

## LLM / automation configuration

See [LLM_SETUP.md](LLM_SETUP.md) for machine-friendly admin API endpoints, payload examples, and rules.
