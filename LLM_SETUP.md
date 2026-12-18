# LLM setup guide — OpenAI Fallback Gateway

Base URL example: `http://127.0.0.1:8787`. Admin endpoints require `Authorization: Bearer <GATEWAY_TOKEN>`.

## Read state

- `GET /healthz` — providers, configured/enabled status, cooldowns, counters, budget usage.
- `GET /admin/settings` — provider order, disabled providers, cooldowns, timeout, log path, model rules, custom providers.
- `GET /admin/budget` — current limits and usage.

## Update settings

`PUT /admin/settings` with the full settings object (read current first, preserve unrelated fields):

```json
{
  "providerOrder": ["opencode-go", "deepseek", "openrouter"],
  "disabledProviders": [],
  "cooldownSeconds": { "rateLimit": 60, "authError": 300, "serverError": 15, "networkError": 15 },
  "upstreamTimeoutMs": 180000,
  "logPath": "/absolute/path/to/gateway.log",
  "modelRules": {
    "deepseek": {
      "fallback": "deepseek-flash",
      "rules": [{ "contains": "pro", "target": "deepseek-v4-pro" }]
    }
  },
  "customProviders": []
}
```

Rules:

- `providerOrder` must contain every built-in and custom provider exactly once.
- `customProviders`: `[{ name, chatCompletionsUrl, apiKeyEnv }]`; set the API key in the named env var and restart the gateway. Never store keys in settings.
- `cooldownSeconds` values `0..86400`; `0` disables skipping for that error type. `Retry-After` still takes precedence for rate limits.
- `upstreamTimeoutMs` must be `1000..600000`.

## Other admin writes

- `PUT /admin/budget` with `{ "limits": { ...all limit keys... } }`.
- `POST /admin/cooldowns/clear` with `{}` or `{ "provider": "deepseek" }`.
- `POST /admin/budget/reset` with `{ "scope": "day" | "month" | "all" }`.
