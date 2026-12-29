# 0027. Native Google Gemini Consumer App Backend

Date: 2026-12-29

## Status

Accepted

## Context

`underclass` pools consumer AI subscriptions behind OpenAI-compatible and Anthropic-compatible APIs. We want to pool dedicated Google AI Pro / Ultra accounts using the consumer Gemini app's `RobinService` gRPC protocol (ported natively in Rust from [ShawTim/gemini-app2api](https://github.com/ShawTim/gemini-app2api), MIT License, Copyright (c) 2026 shawtim), with no Node sidecar.

## Decision

1. **Native Rust backend (`src/gemini/`)**:
   - `wire.rs`: pure protobuf wire encoder/decoder and gRPC frame reader (with gzip decompression via `flate2`) for `ProcessQuery`, `GetUserStatus`, `GetUsageInfo`, `DeleteConversation`, `DownloadGeneratedImage`, and `GetConversationTurn`.
   - `transport.rs`: HTTP/2 gRPC client via `hyper` + `hyper-rustls` (with HTTP/2 trailer `grpc-status` inspection), resumable media upload to `push.clients6.google.com/upload/`, and no-redirect Google asset downloader.
   - `translate.rs`: OpenAI `/v1/chat/completions` and `/v1/responses` normalization, reasoning effort -> Gemini thinking level mapping, prompt-based function tools (`tool_call` fence splitter with chunk-boundary invariance), structured output validation, and strict model attribution / downgrade checks.
   - `media.rs`: OpenAI-compatible media generation for `/v1/images/generations` (Nano Banana), `/v1/music/generations` (Lyria 3.5), and `/v1/videos/generations` (Veo MP4/GIF with `GetConversationTurn` polling and `DeleteConversation` cleanup).
   - `mod.rs`: Google OAuth PKCE S256 paste-back flow (`http://localhost:18765`), runtime-only client credentials via `UNDERCLASS_GEMINI_CLIENT_ID` and `UNDERCLASS_GEMINI_CLIENT_SECRET` (never committed to this public repo), minimal refresh scopes (excluding Drive, Calendar, Photos, and Cloud Platform), and `GeminiBackend` implementing `provider::Backend::execute_custom`.
2. **Backend-agnostic proxy core**:
   - `provider::Backend::execute_custom` lets non-JSON-passthrough backends execute requests cleanly inside `proxy::attempt_account` while preserving pool selection, single-refresh 401/403 retry, pre-output failover, usage recording, and health reporting.
3. **Models**:
   - Advertises `gemini-neon`, `gemini-carbon`, `gemini-helium`, and `gemini-auto` (original names, subject to live verification).

## Consequences

- Zero external sidecar process; single static Rust binary.
- Uses undocumented consumer endpoints; accounts should be dedicated Google AI Pro / Ultra accounts to isolate ToS/suspension risk.
- Quota exhaustion and model downgrades map directly to `Outcome::QuotaExhausted` / `Outcome::ModelQuotaExhausted` using `GetUsageInfo` reset deadlines when available.


## Amendment: Pooled Antigravity Web Search (2026-12-29)

- Added `src/antigravity/search.rs` exposing `POST /v1/web_search` (alias `POST /v1/search`) under the standard `UNDERCLASS_PROXY_KEY` middleware.
- Because Cloud Code Assist only executes `googleSearch` grounding on Gemini models (Claude models ignore it), both standalone `/v1/web_search` and inline `web_search` tool calls automatically select the account's best available Gemini Flash model via `v1internal:fetchAvailableModels` (cached 10 minutes, fallback `gemini-3-flash`).
- Standalone web search pools across all active Antigravity accounts (LRU rotation + failover) and tracks search quota/cooldown in a dedicated `web_search_state` SQLite table so search `429` / `RESOURCE_EXHAUSTED` responses cool only the search capability for that account without affecting chat routing.
- Admin API (`/admin/api/state`) and WebUI expose per-account `web_search` status, cooldown countdown, and 24h/total search counts.
- Inline `web_search` tools on `/v1/messages`, `/v1/responses`, and `/v1/chat/completions` translate to `googleSearch: {}` when no client function tools are mixed (or `tool_choice` forces `web_search`), resolve allowlisted `vertexaisearch.cloud.google.com/grounding-api-redirect/*` URLs, and emit canonical Anthropic `server_tool_use` / `web_search_tool_result` blocks or OpenAI `web_search_call` + `url_citation` annotations.
