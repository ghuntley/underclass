# underclass

underclass pools Codex, GitHub Copilot, Claude Code, Grok, Gemini, and Antigravity subscriptions behind OpenAI-compatible and Anthropic-compatible HTTP APIs. It routes requests by model and account health, keeps sessions on the same subscription when possible, and provides standalone pooled web search. Manage the pool in the Web UI or monitor it from the terminal with `utop`.

## Installation & deployment

### Nix flake

```sh
nix run github:ghuntley/underclass -- serve
nix run github:ghuntley/underclass#utop
```

From a checkout, `nix build .#underclass` builds both `bin/underclass` and `bin/utop`. The flake exports `packages.<system>.underclass` and `packages.<system>.default` (same package), `apps.<system>.default` and `apps.<system>.utop`, `overlays.default`, and `nixosModules.default`. The `utop` wrapper runs `underclass top` with the supplied arguments.

### Cargo

Use a Unix host and a Rust toolchain with edition 2024 support.

```sh
cargo build --release --locked
./target/release/underclass serve
```

Cargo builds `underclass`; use `underclass top` instead of the Nix wrapper.

### First run

1. Set `UNDERCLASS_UI_TOKEN` and `UNDERCLASS_PROXY_KEY` to distinct, privately generated values before starting the server. If omitted, the server generates each missing credential, stores it in `pool.db`, and reuses it. **Startup output does not print either credential.**
2. Open <http://localhost:8080/>, enter the UI token, and add a subscription from **Overview**. Google sign-in requires additional server environment variables listed below.
3. Check the advertised models. Use `http://localhost:8080/v1` as the OpenAI client base URL, or run `underclass connect` for OpenCode.

```sh
curl -H 'Authorization: Bearer <proxy-key>' http://localhost:8080/v1/models
```

### NixOS

With `underclass` in your flake inputs and available as `inputs.underclass`:

```nix
{ inputs, ... }:
{
  imports = [ inputs.underclass.nixosModules.default ];
  services.underclass = {
    enable = true;
    environmentFile = "/run/secrets/underclass.env";
    settings.stats_retention_days = 90;
  };
}
```

[Module options](nixos/module.nix) under `services.underclass`:

| Option | Default | Effect |
| --- | --- | --- |
| `enable` | `false` | Install the package and start the systemd service. |
| `package` | Flake's `underclass` package | Select the executable package. |
| `bindAddress` | `127.0.0.1:8080` | Pass `host:port` to `serve --bind`. |
| `stateDirectory` | `"underclass"` | Store the database at `/var/lib/<name>/pool.db`. |
| `openFirewall` | `false` | Allow TCP on the bind port. Does not change the bind address. |
| `environmentFile` | `null` | Load a systemd environment file at runtime. Put secrets here. |
| `settings` | `{ }` | Generate flat `config.toml` entries from booleans, numbers, or strings. Values enter the Nix store; keep them non-secret. |

The service uses `DynamicUser`, restarts on failure, and exposes a read-only monitor socket at `/run/underclass/monitor.sock`.

## Features & backends

Clients send model IDs without a backend prefix. **OpenAI** below means Responses and Chat Completions; **Anthropic** means Messages and token counting. The table lists built-in catalog IDs, not guaranteed account entitlements. Live catalogs and operator edits can change availability.

| Backend | Sign-in | APIs and built-in models | Quota handling and limits |
| --- | --- | --- | --- |
| `codex` | ChatGPT device code | OpenAI: `gpt-6.3-astra`, `gpt-6.2-sol`, `gpt-6.2-astra` | Translates chat to Responses. Tracks usage windows and reset deadlines. Can redeem banked reset credits automatically or manually. |
| `copilot` | GitHub device code; optional Enterprise domain | OpenAI: fetched Copilot catalog; fallback IDs match Codex | A `429` uses retry headers or the configured cooldown. Enterprise accounts use their own API host. No issuer token refresh. |
| `claude` | Claude Code OAuth with PKCE; paste `code#state` or the callback URL | Anthropic only: `claude-fable-5-2`, `claude-opus-5-5`, `claude-sonnet-5-5`, `claude-haiku-5-5` | Official Claude Code clients only. Polls five-hour and seven-day usage windows and reset credits. Distinguishes model limits from account limits. Manual resets only. |
| `grok` | xAI device code | OpenAI: `grok-4.6`, `grok-4.5`, `grok-4.3`, `grok-4`, `grok-4-fast` | Translates chat to Responses. Treats `402`, `429`, and recognized quota errors as exhaustion. |
| `gemini` | Google OAuth with PKCE; paste the localhost callback URL | OpenAI: `gemini-neon`, `gemini-carbon`, `gemini-helium`, `gemini-auto`; image, music, and video generation | Uses the undocumented Gemini consumer app protocol, not the public developer API. Limits concurrency to two per account and checks quota reset times on exhaustion or model downgrade. |
| `antigravity` | Google OAuth with PKCE; paste the localhost callback URL | OpenAI and Anthropic: `claude-opus-5-5-high`, `claude-opus-5-5-medium`, `claude-opus-5-5-low`, `claude-sonnet-5-5-high`, `claude-sonnet-5-5-medium`, `claude-sonnet-5-5-low`; standalone search | Uses Cloud Code Assist. Inference `429` responses trigger cooldowns based on upstream retry delays. Search has separate quota state. Token counts are estimates. |

For either Google flow, copy the full callback URL, including `code` and `state`, even if the localhost page fails to load. Accounts identified as free are disabled automatically. A known upgrade re-enables accounts disabled by that check, not accounts disabled by an operator.

## HTTP API endpoints

Send `Authorization: Bearer <proxy-key>` or `x-api-key: <proxy-key>` on every route below. POST bodies are JSON. Missing or invalid credentials return `401`.

| Method | Path | Behavior |
| --- | --- | --- |
| GET | `/v1/models` | Merge catalogs from backends with a healthy account. Duplicate IDs keep the entry with the larger context window. Includes Anthropic-only models. |
| POST | `/v1/responses` | OpenAI Responses, including streaming. |
| POST | `/v1/chat/completions` | OpenAI Chat Completions, including streaming. |
| POST | `/v1/messages`, `/messages` | Anthropic Messages. |
| POST | `/v1/messages/count_tokens`, `/messages/count_tokens` | Anthropic input token count. |
| POST | `/v1/images/generations` | Gemini image generation or editing. Only `b64_json` is supported for `response_format`. |
| POST | `/v1/music/generations` | Gemini music generation. |
| POST | `/v1/videos/generations` | Gemini video generation with server-side polling. |
| POST | `/v1/web_search`, `/v1/search` | Standalone Google Search grounding through Antigravity. |

The Anthropic routes require an official Claude Code client; other clients receive `403` even with a valid proxy key. A model missing from the requested API's populated catalogs returns `404 model_not_found`. All three media routes require `prompt`, use `gemini-auto` for pool selection regardless of the request's `model`, and return base64 data.

### Standalone web search

**Inline `web_search` tools in chat requests are not supported.** Call `/v1/web_search` separately. `/v1/search` uses the same handler.

```sh
curl http://localhost:8080/v1/web_search \
  -H 'Authorization: Bearer <proxy-key>' \
  -H 'Content-Type: application/json' \
  -d '{"query":"What is example.com for?","max_results":3,"allowed_domains":["example.com"],"blocked_domains":[],"model":"gemini-3-flash"}'
```

Only `query` is required; a blank query returns `400`. Omit `model` to select an available Gemini model for the chosen Antigravity account, falling back to `gemini-3-flash`. Domain arrays are instructions to the model, not enforced filters. `max_results` truncates `results`, not `citations`.

Example response:

```json
{
  "query": "What is example.com for?",
  "queries": ["example.com purpose"],
  "answer": "It is for documentation.",
  "results": [
    {"title": "Example Domain", "url": "https://example.com/", "snippet": "It is for documentation."}
  ],
  "citations": [
    {"url": "https://example.com/", "title": "Example Domain", "text": "It is for documentation.", "start_index": 0, "end_index": 24}
  ],
  "model": "gemini-3-flash",
  "account": "search@example.com"
}
```

`queries` reports upstream searches or falls back to the input query. Citation offsets are optional. `account` is the serving account's label; it may contain an email address.

Search tries Antigravity accounts in least-recently-used order, skipping disabled accounts, authentication failures, and accounts on search cooldown. Search quota and reset deadlines are stored separately from inference cooldowns. No active accounts returns `503`. If all are cooling for search, the server returns `429` with `Retry-After` in seconds, `error.code: search_quota_exhausted`, and `error.retry_after_ms`.

## Web UI

The page at <http://localhost:8080/> loads without authentication. `/admin/api/*` requires `Authorization: Bearer <ui-token>`. The browser stores the token in local storage until sign-out. An authenticated `GET /admin/api/client-key` returns the proxy key; do not distribute the UI token to inference clients.

### Overview

Add or reauthenticate subscriptions, inspect health and quota windows, enable or disable accounts, and review recent requests.

![Overview: account health and recent requests](docs/screenshots/webui-overview.png)

### Statistics

Inspect requests, sessions, token totals, peak concurrency, capacity errors, and refusals over a selected time range.

![Statistics: activity over time and breakdowns](docs/screenshots/webui-statistics.png)

### Token Accounting

Inspect individual upstream attempts and grouped token counts. Attempts with unknown usage are reported separately.

![Token Accounting: measured and unknown usage](docs/screenshots/webui-tokens.png)

### Catalog & Connect

Edit backend catalogs, refresh Copilot models, and copy the OpenCode provider configuration.

![Catalog and Connect: model catalog and client configuration](docs/screenshots/webui-catalog.png)

## Terminal monitor (`utop`)

`underclass top` and the Nix `utop` wrapper show account health, quota, in-flight activity, and recent requests. The dashboard is read-only and polls once per second.

Without `--url`, the monitor checks the configured Unix socket first (default: `monitor.sock` beside `pool.db`), then `/run/underclass/monitor.sock`. The socket serves only `GET /monitor` and requires no UI token. If neither socket exists, the monitor uses the HTTP admin API with the configured or locally stored token.

An explicit `--url` skips socket discovery and requires `UNDERCLASS_UI_TOKEN` in the environment. Pass an HTTP(S) origin without a path, query, or credentials. For remote access, use a TLS endpoint.

```sh
utop --url https://proxy.example.com
```

| Keys | Action |
| --- | --- |
| `j` / Down, `k` / Up | Select next or previous account. |
| Page Down / Page Up | Move ten accounts. |
| Home / End | Select first or last account. |
| `q`, Esc, Ctrl-C | Quit. |

![utop terminal monitor](docs/screenshots/utop.png)

## CLI reference

`underclass` without a subcommand starts the server. Global `--log-format auto|pretty|json` defaults to `auto` (pretty on a terminal, JSON otherwise).

```text
underclass serve [--bind HOST:PORT]
underclass connect [--base-url ORIGIN] [--api-key KEY] [--model ID]
                   [--no-default-model] [--project] [--dry-run] [--remove]
underclass top [--url ORIGIN]
underclass reset ACCOUNT [--force] [--url ORIGIN]
underclass refresh (ACCOUNT | --all) [--url ORIGIN]
underclass stats [--since WINDOW] [--bucket minute|hour|day]
                 [--by total|model|account] [--json] [--url ORIGIN]
underclass stats import-codex [--dir PATH]... [--dry-run] [--url ORIGIN]
```

- **`serve`** starts HTTP and the local monitor socket. `--bind` overrides environment and file settings.
- **`connect`** configures OpenCode globally, preferring `opencode.jsonc` over `opencode.json`. `--project` targets `./.opencode/opencode.json`; `auth.json` remains global. Pass the server origin without `/v1`; the command appends it. The default model is `gpt-6.3-astra`. `--no-default-model` leaves the default alone. Key lookup order: `--api-key`, `UNDERCLASS_PROXY_KEY`, local database. `--remove` removes the provider and credentials. **Treat dry-run output and generated configuration as sensitive:** they can contain keys. Do not commit them.
- **`top`** opens the monitor. **`reset`**, **`refresh`**, and **`stats`** use the running server's admin API. Explicit `--url` always requires `UNDERCLASS_UI_TOKEN`. `ACCOUNT` accepts a label, account ID, or unique ID prefix.
- **`reset`** redeems one banked Codex or Claude Code reset credit. `--force` permits redemption even when upstream reports no rate limit.
- **`refresh`** forces token refresh for one account or, with `--all`, every refreshable account. Copilot does not support this operation.
- **`stats`** defaults to `--since 24h --by total`. Buckets default to hours for windows up to two days, days otherwise. Example: `underclass stats --since 90d --by model --json`.
- **`stats import-codex`** backfills capacity, quota, and policy errors from Codex session logs. Repeat `--dir` to specify directories; defaults are `sessions` and `archived_sessions` under `CODEX_HOME` (normally `~/.codex`). `--dry-run` summarizes without uploading.

## Configuration & environment variables

The server reads `~/.config/underclass/config.toml`. Environment overrides take precedence over TOML. The default SQLite database is `~/.local/share/underclass/pool.db`. Protect the data directory: it contains subscription credentials and generated keys.

| TOML key | Environment variable | Default |
| --- | --- | --- |
| `bind` | `UNDERCLASS_BIND` | `127.0.0.1:8080` |
| `proxy_key` | `UNDERCLASS_PROXY_KEY` | Generated and persisted |
| `ui_token` | `UNDERCLASS_UI_TOKEN` | Generated and persisted |
| `auto_codex_resets` | `UNDERCLASS_AUTO_CODEX_RESETS` | `true` |
| `stats_retention_days` | `UNDERCLASS_STATS_RETENTION_DAYS` | `730`, minimum `1` |
| — | `UNDERCLASS_CONFIG_DIR` | `~/.config/underclass` |
| — | `UNDERCLASS_DATA_DIR` | `~/.local/share/underclass` |
| — | `UNDERCLASS_MONITOR_SOCKET` | `<data-dir>/monitor.sock` |
| — | `RUST_LOG` | `info` |

Fallback cooldowns are TOML-only. For each of `codex`, `copilot`, `claude`, `grok`, `gemini`, and `antigravity`, set `<backend>_cooldown_secs` or `<backend>_cooldown_ms`. Milliseconds take precedence. Each defaults to 30 minutes when no upstream deadline is available.

### Google OAuth

Set the corresponding pair in the server environment before onboarding. These credentials are not read from TOML.

- Gemini: `UNDERCLASS_GEMINI_CLIENT_ID`, `UNDERCLASS_GEMINI_CLIENT_SECRET`
- Antigravity: `UNDERCLASS_ANTIGRAVITY_CLIENT_ID`, `UNDERCLASS_ANTIGRAVITY_CLIENT_SECRET`

### Backend overrides

These are server environment variables. Leave endpoint overrides unset unless you control and trust the destination.

| Variable | Default |
| --- | --- |
| `UNDERCLASS_CODEX_UPSTREAM` | `https://chatgpt.com/backend-api/codex/responses` |
| `UNDERCLASS_CODEX_USAGE_BASE` | `https://chatgpt.com/backend-api` |
| `UNDERCLASS_COPILOT_UPSTREAM` | `https://api.githubcopilot.com` for non-Enterprise accounts |
| `UNDERCLASS_CLAUDE_UPSTREAM` | `https://api.anthropic.com` |
| `UNDERCLASS_GROK_UPSTREAM` | `https://cli-chat-proxy.grok.com/v1/responses` |
| `UNDERCLASS_GROK_ISSUER` | `https://auth.x.ai` |
| `UNDERCLASS_GEMINI_CALLBACK_PORT` | `18765` (callback `http://localhost:18765`) |
| `UNDERCLASS_ANTIGRAVITY_CALLBACK_PORT` | `51121` (callback `http://localhost:51121/oauth-callback`) |
| `UNDERCLASS_GEMINI_OAUTH_BASE`, `UNDERCLASS_ANTIGRAVITY_OAUTH_BASE` | `https://accounts.google.com` |
| `UNDERCLASS_GEMINI_TOKEN_URL` | `https://www.googleapis.com/oauth2/v4/token` |
| `UNDERCLASS_ANTIGRAVITY_TOKEN_URL` | `https://oauth2.googleapis.com/token` |
| `UNDERCLASS_GEMINI_USERINFO_URL` | `https://www.googleapis.com/oauth2/v3/userinfo` |
| `UNDERCLASS_ANTIGRAVITY_USERINFO_URL` | `https://www.googleapis.com/oauth2/v1/userinfo` |
| `UNDERCLASS_GEMINI_REFRESH_SCOPES` | Space-separated `MINIMAL_REFRESH_SCOPES` in [src/gemini/mod.rs](src/gemini/mod.rs) |
| `UNDERCLASS_GEMINI_ORIGIN` | `https://robinfrontend-pa.googleapis.com` |
| `UNDERCLASS_GEMINI_UPLOAD_ORIGIN` | `https://push.clients6.google.com` |
| `UNDERCLASS_GEMINI_VIDEO_POLL_MS` | `5000` |
| `UNDERCLASS_GEMINI_ALLOW_LOOPBACK_ASSETS` | Disabled; only `1` enables loopback asset URLs |
| `UNDERCLASS_ANTIGRAVITY_ORIGIN` | `https://daily-cloudcode-pa.googleapis.com`, then `https://cloudcode-pa.googleapis.com`; an override replaces both |

## Architecture & ADRs

Axum handles HTTP and authentication. The synchronous pool filters accounts by API surface, model catalog, health, and model cooldown. On a new session it selects a healthy account with the fewest requests in flight. OpenAI requests use `prompt_cache_key`, `promptCacheKey`, or the `session-id` header for affinity. Claude Code uses `x-claude-code-session-id` or session metadata. Bindings expire after 24 hours and are capped at 10,000.

The proxy can retry another account before sending output. It briefly holds streaming responses to detect overload before model output. Once the client receives bytes, errors pass through without replay. If all eligible accounts are cooling and recovery fails, the proxy returns `429` with `Retry-After` based on the earliest reset. SQLite persists accounts, credentials, health, bindings, catalogs, usage, and search state.

See [architecture decision records](docs/adr/), especially [0005: SQLite store](docs/adr/0005-sqlite-account-store.md), [0010: unprefixed routing](docs/adr/0010-unprefixed-routing-flat-pool.md), [0016: monitor socket](docs/adr/0016-local-monitor-socket.md), [0022: pre-output failover](docs/adr/0022-failover-on-overload-before-output.md), [0024: surface-partitioned routing](docs/adr/0024-surface-partitioned-routing.md), and [0027: Gemini app backend](docs/adr/0027-gemini-app-backend.md).
