// Pooled Google Search grounding via Antigravity (Cloud Code Assist).
// Exposes standalone POST /v1/web_search (and /v1/search alias) pooled across all
// Antigravity accounts with separate per-account search quota/cooldown tracking,
// plus shared grounding/model-routing helpers for inline web_search tool calls.

use crate::antigravity::translate::{
    ANTIGRAVITY_SYSTEM_INSTRUCTION, DecodedParts, extract_cloudcode_parts,
};
use crate::antigravity::{
    ANTIGRAVITY_USER_AGENT, cloudcode_origins, discover_project, json_error, parse_retry_delay_ms,
};
use crate::models::{AccountStatus, BackendId, RequestLogEntry, now_ms};
use crate::proxy::AppState;
use crate::store::{UpstreamEvent, UsageRecord};
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use futures::future::join_all;
use http::StatusCode;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

pub const DEFAULT_SEARCH_MODEL: &str = "gemini-3-flash";
const MODEL_CACHE_TTL_MS: i64 = 10 * 60 * 1000;
const REDIRECT_RESOLVE_TIMEOUT_SECS: u64 = 3;
const LOG_BUFFER_MAX: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroundingChunk {
    pub title: String,
    pub url: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroundingSupport {
    pub text: String,
    pub start_index: Option<u64>,
    pub end_index: Option<u64>,
    pub chunk_indices: Vec<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GroundingMetadata {
    pub web_search_queries: Vec<String>,
    pub chunks: Vec<GroundingChunk>,
    pub supports: Vec<GroundingSupport>,
}

impl GroundingMetadata {
    pub fn is_empty(&self) -> bool {
        self.web_search_queries.is_empty() && self.chunks.is_empty()
    }
}

/// Merge progressive Google Search groundingMetadata chunks from SSE streams
/// so earlier fields (e.g. webSearchQueries) are preserved and chunk indices stay valid.
pub fn merge_grounding_metadata(acc: &mut GroundingMetadata, next: GroundingMetadata) {
    if next.web_search_queries.is_empty() && next.chunks.is_empty() && next.supports.is_empty() {
        return;
    }

    let mut seen_queries: HashSet<String> = acc.web_search_queries.iter().cloned().collect();
    for q in next.web_search_queries {
        if !q.is_empty() && seen_queries.insert(q.clone()) {
            acc.web_search_queries.push(q);
        }
    }

    let mut url_to_idx: HashMap<String, usize> = acc
        .chunks
        .iter()
        .enumerate()
        .map(|(i, c)| (c.url.clone(), i))
        .collect();
    let mut index_remap = Vec::with_capacity(next.chunks.len());
    for chunk in next.chunks {
        if chunk.url.is_empty() {
            index_remap.push(None);
            continue;
        }
        if let Some(&existing) = url_to_idx.get(&chunk.url) {
            if acc.chunks[existing].title.is_empty() && !chunk.title.is_empty() {
                acc.chunks[existing].title = chunk.title;
            }
            index_remap.push(Some(existing));
        } else {
            let idx = acc.chunks.len();
            url_to_idx.insert(chunk.url.clone(), idx);
            acc.chunks.push(chunk);
            index_remap.push(Some(idx));
        }
    }

    for mut sup in next.supports {
        sup.chunk_indices = sup
            .chunk_indices
            .into_iter()
            .filter_map(|old| index_remap.get(old).copied().flatten())
            .collect();
        if !sup.text.is_empty() || !sup.chunk_indices.is_empty() {
            acc.supports.push(sup);
        }
    }
}

/// Allowlist check for Vertex AI grounding redirect URLs.
/// Only HTTPS URLs on vertexaisearch.cloud.google.com/grounding-api-redirect/* are resolved.
pub fn is_grounding_redirect_url(uri: &str) -> bool {
    let Ok(parsed) = reqwest::Url::parse(uri) else {
        return false;
    };
    parsed.scheme() == "https"
        && parsed.host_str() == Some("vertexaisearch.cloud.google.com")
        && parsed.path().starts_with("/grounding-api-redirect/")
}

fn no_redirect_client() -> &'static Client {
    static CLIENT: OnceLock<Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(REDIRECT_RESOLVE_TIMEOUT_SECS))
            .build()
            .expect("no-redirect reqwest client")
    })
}

/// Resolve a Vertex AI grounding redirect URL via HEAD without following redirects.
/// Falls back to the original URI on any error, timeout, or non-HTTP(S) Location header.
pub async fn resolve_grounding_url(uri: &str) -> String {
    if !is_grounding_redirect_url(uri) {
        return uri.to_string();
    }
    let resp = match no_redirect_client().head(uri).send().await {
        Ok(r) => r,
        Err(_) => return uri.to_string(),
    };
    if let Some(loc) = resp
        .headers()
        .get(reqwest::header::LOCATION)
        .and_then(|v| v.to_str().ok())
    {
        if loc.starts_with("http://") || loc.starts_with("https://") {
            return loc.to_string();
        }
    }
    uri.to_string()
}

/// Resolve all Vertex AI redirect URLs inside a GroundingMetadata in parallel.
pub async fn resolve_grounding_metadata_urls(meta: &mut GroundingMetadata) {
    if meta.chunks.is_empty() {
        return;
    }
    let futures: Vec<_> = meta
        .chunks
        .iter()
        .map(|c| resolve_grounding_url(&c.url))
        .collect();
    let resolved = join_all(futures).await;
    for (chunk, new_url) in meta.chunks.iter_mut().zip(resolved) {
        chunk.url = new_url;
    }
}

/// Whether a tool declaration is a server-side web search tool
/// (Anthropic web_search_20250305, OpenAI Responses web_search / web_search_preview, etc.).
pub fn is_web_search_tool(tool: &Value) -> bool {
    tool.get("type")
        .and_then(Value::as_str)
        .is_some_and(|t| t.starts_with("web_search"))
}

/// Whether a request should use Google Search grounding:
/// it declares a web_search tool, tool_choice is not "none", and either no client
/// function tools are present OR tool_choice explicitly forces a web_search tool
/// (Cloud Code rejects mixing googleSearch with functionDeclarations).
pub fn uses_google_search_grounding(tools: &[Value], tool_choice: Option<&Value>) -> bool {
    if tools.is_empty() {
        return false;
    }
    let web_search_tools: Vec<&Value> = tools.iter().filter(|t| is_web_search_tool(t)).collect();
    if web_search_tools.is_empty() {
        return false;
    }
    let choice_type =
        tool_choice.and_then(|c| c.as_str().or_else(|| c.get("type").and_then(Value::as_str)));
    if choice_type == Some("none") {
        return false;
    }
    let has_client_tools = tools.iter().any(|t| !is_web_search_tool(t));
    if !has_client_tools {
        return true;
    }
    if choice_type.is_some_and(|ct| ct.starts_with("web_search")) {
        return true;
    }
    if choice_type == Some("tool") {
        let forced_name = tool_choice
            .and_then(|c| c.get("name"))
            .and_then(Value::as_str);
        if let Some(name) = forced_name {
            return web_search_tools.iter().any(|t| {
                t.get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("web_search")
                    == name
            });
        }
    }
    false
}

/// Extract domain restriction hints from web_search tool definitions or explicit arrays.
pub fn format_domain_hints(allowed: &[String], blocked: &[String]) -> Option<String> {
    let mut hints = Vec::new();
    let allowed: Vec<&str> = allowed
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let blocked: Vec<&str> = blocked
        .iter()
        .map(String::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if !allowed.is_empty() {
        hints.push(format!(
            "Restrict web search results to these domains: {}.",
            allowed.join(", ")
        ));
    }
    if !blocked.is_empty() {
        hints.push(format!(
            "Exclude these domains from web search results: {}.",
            blocked.join(", ")
        ));
    }
    if hints.is_empty() {
        None
    } else {
        Some(hints.join(" "))
    }
}

/// Rank a Gemini model id for web search grounding (smaller tuple is better):
/// full Flash at low effort first, then other Flash, then other Gemini; Lite last; higher version wins ties.
pub fn rank_search_model(id: &str) -> (u8, u8, u8, i64) {
    let lower = id.to_ascii_lowercase();
    let is_lite = u8::from(lower.contains("lite"));
    let is_flash = u8::from(!lower.contains("flash"));
    let is_low = u8::from(!lower.ends_with("-low"));
    let version_hundredths = parse_gemini_version_hundredths(&lower);
    (is_lite, is_flash, is_low, -version_hundredths)
}

fn parse_gemini_version_hundredths(lower: &str) -> i64 {
    let Some(rest) = lower.strip_prefix("gemini-") else {
        return 0;
    };
    let num_part: String = rest
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    if num_part.is_empty() {
        return 0;
    }
    num_part
        .parse::<f64>()
        .map(|v| (v * 100.0).round() as i64)
        .unwrap_or(0)
}

/// Pick the best Gemini model for running Google Search grounding from an account's available models.
pub fn pick_web_search_model(available_models: &[String]) -> Option<String> {
    let mut gemini: Vec<&String> = available_models
        .iter()
        .filter(|id| {
            let l = id.to_ascii_lowercase();
            l.starts_with("gemini") && !l.ends_with("-disabled")
        })
        .collect();
    if gemini.is_empty() {
        return None;
    }
    gemini.sort_by(|a, b| {
        rank_search_model(a)
            .cmp(&rank_search_model(b))
            .then_with(|| a.cmp(b))
    });
    gemini.first().map(|s| (*s).clone())
}

fn model_cache() -> &'static Mutex<HashMap<String, (i64, Vec<String>)>> {
    static CACHE: OnceLock<Mutex<HashMap<String, (i64, Vec<String>)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Fetch available Gemini models for an Antigravity account via Cloud Code Assist.
pub async fn fetch_available_gemini_models(
    client: &Client,
    token: &str,
    project_id: &str,
) -> Vec<String> {
    let body = if project_id.is_empty() {
        json!({})
    } else {
        json!({ "project": project_id })
    };
    for origin in cloudcode_origins() {
        let url = format!("{origin}/v1internal:fetchAvailableModels");
        let Ok(resp) = client
            .post(&url)
            .timeout(Duration::from_secs(15))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .header(reqwest::header::USER_AGENT, ANTIGRAVITY_USER_AGENT)
            .header(
                "X-Goog-Api-Client",
                "google-cloud-sdk vscode_cloudshelleditor/0.1",
            )
            .json(&body)
            .send()
            .await
        else {
            continue;
        };
        if !resp.status().is_success() {
            continue;
        }
        let Ok(val) = resp.json::<Value>().await else {
            continue;
        };
        let Some(models_obj) = val.get("models").and_then(Value::as_object) else {
            continue;
        };
        let mut out = Vec::new();
        for (id, meta) in models_obj {
            if meta.get("disabled").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            let lower = id.to_ascii_lowercase();
            if lower.starts_with("gemini") && !lower.ends_with("-disabled") {
                out.push(id.clone());
            }
        }
        if !out.is_empty() {
            return out;
        }
    }
    Vec::new()
}

/// Resolve the Gemini model to use for web search on an Antigravity account (cached 10 minutes).
pub async fn resolve_search_model(
    client: &Client,
    account_id: &str,
    token: &str,
    project_id: &str,
) -> String {
    let now = now_ms();
    if let Some((ts, cached)) = model_cache().lock().unwrap().get(account_id).cloned() {
        if now.saturating_sub(ts) < MODEL_CACHE_TTL_MS {
            if let Some(best) = pick_web_search_model(&cached) {
                return best;
            }
        }
    }
    let models = fetch_available_gemini_models(client, token, project_id).await;
    if !models.is_empty() {
        model_cache()
            .lock()
            .unwrap()
            .insert(account_id.to_string(), (now, models.clone()));
        if let Some(best) = pick_web_search_model(&models) {
            return best;
        }
    }
    DEFAULT_SEARCH_MODEL.to_string()
}

/// Detect whether an upstream Cloud Code error is a search/grounding quota or rate-limit error.
pub fn is_search_quota_error(status: StatusCode, body: &str) -> bool {
    if status == StatusCode::TOO_MANY_REQUESTS {
        return true;
    }
    let upper = body.to_ascii_uppercase();
    upper.contains("RESOURCE_EXHAUSTED")
        || upper.contains("QUOTA_EXCEEDED")
        || upper.contains("RATE_LIMIT_EXCEEDED")
        || (upper.contains("QUOTA") && upper.contains("SEARCH"))
}

#[derive(Debug, Deserialize)]
pub struct WebSearchRequest {
    pub query: String,
    #[serde(default)]
    pub max_results: Option<usize>,
    #[serde(default)]
    pub allowed_domains: Vec<String>,
    #[serde(default)]
    pub blocked_domains: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WebSearchResultItem {
    pub title: String,
    pub url: String,
    pub snippet: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WebSearchCitation {
    pub url: String,
    pub title: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_index: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_index: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSearchResponse {
    pub query: String,
    pub queries: Vec<String>,
    pub answer: String,
    pub results: Vec<WebSearchResultItem>,
    pub citations: Vec<WebSearchCitation>,
    pub model: String,
    pub account: String,
}

pub fn build_web_search_response(
    query: &str,
    model: &str,
    account_label: &str,
    acc: &DecodedParts,
    max_results: Option<usize>,
) -> WebSearchResponse {
    let mut snippets_by_chunk: HashMap<usize, Vec<String>> = HashMap::new();
    let mut citations = Vec::new();
    for sup in &acc.grounding.supports {
        let seg = sup.text.trim();
        for &idx in &sup.chunk_indices {
            if let Some(chunk) = acc.grounding.chunks.get(idx) {
                if !seg.is_empty() {
                    let entry = snippets_by_chunk.entry(idx).or_default();
                    if !entry.iter().any(|s| s == seg) {
                        entry.push(seg.to_string());
                    }
                }
                citations.push(WebSearchCitation {
                    url: chunk.url.clone(),
                    title: if chunk.title.is_empty() {
                        chunk.url.clone()
                    } else {
                        chunk.title.clone()
                    },
                    text: seg.to_string(),
                    start_index: sup.start_index,
                    end_index: sup.end_index,
                });
            }
        }
    }

    let mut results: Vec<WebSearchResultItem> = acc
        .grounding
        .chunks
        .iter()
        .enumerate()
        .map(|(i, chunk)| {
            let snippet = snippets_by_chunk
                .remove(&i)
                .map(|parts| parts.join(" ... "))
                .unwrap_or_default();
            WebSearchResultItem {
                title: if chunk.title.is_empty() {
                    chunk.url.clone()
                } else {
                    chunk.title.clone()
                },
                url: chunk.url.clone(),
                snippet,
            }
        })
        .collect();

    if let Some(limit) = max_results {
        results.truncate(limit);
    }

    let queries = if acc.grounding.web_search_queries.is_empty() {
        vec![query.to_string()]
    } else {
        acc.grounding.web_search_queries.clone()
    };

    WebSearchResponse {
        query: query.to_string(),
        queries,
        answer: acc.text.trim().to_string(),
        results,
        citations,
        model: model.to_string(),
        account: account_label.to_string(),
    }
}

fn build_search_cloudcode_payload(
    project_id: &str,
    model: &str,
    query: &str,
    allowed_domains: &[String],
    blocked_domains: &[String],
) -> Value {
    let mut sys_parts = vec![json!({ "text": ANTIGRAVITY_SYSTEM_INSTRUCTION })];
    sys_parts.push(json!({
        "text": "You are a web search assistant. Always use the Google Search tool to look up current, accurate information for the user's query, and respond with a concise, factual summary grounded in the search results."
    }));
    if let Some(hints) = format_domain_hints(allowed_domains, blocked_domains) {
        sys_parts.push(json!({ "text": hints }));
    }

    json!({
        "project": project_id,
        "model": model,
        "userAgent": "antigravity",
        "requestId": format!("search-{}", uuid::Uuid::new_v4()),
        "request": {
            "contents": [{
                "role": "user",
                "parts": [{ "text": query }]
            }],
            "systemInstruction": {
                "role": "user",
                "parts": sys_parts,
            },
            "generationConfig": {
                "maxOutputTokens": 4096,
            },
            "tools": [{ "googleSearch": {} }],
            "sessionId": format!("ag-search-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]),
        }
    })
}

enum SearchAttempt {
    Ok(DecodedParts),
    RefreshAndRetry,
    QuotaExhausted {
        status: u16,
        until_ms: i64,
        message: String,
    },
    Failed {
        status: u16,
        message: String,
    },
}

async fn execute_search_once(
    client: &Client,
    token: &str,
    payload: &Value,
    default_cooldown_ms: i64,
    now: i64,
) -> SearchAttempt {
    let mut last_err: Option<(u16, String)> = None;
    for origin in cloudcode_origins() {
        let url = format!("{origin}/v1internal:streamGenerateContent?alt=sse");
        let resp = match client
            .post(&url)
            .timeout(Duration::from_secs(60))
            .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
            .header(reqwest::header::USER_AGENT, ANTIGRAVITY_USER_AGENT)
            .header(
                "X-Goog-Api-Client",
                "google-cloud-sdk vscode_cloudshelleditor/0.1",
            )
            .header("Accept", "text/event-stream")
            .json(payload)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                last_err = Some((502, e.to_string()));
                continue;
            }
        };

        let status = resp.status();
        let headers = resp.headers().clone();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            let text = resp.text().await.unwrap_or_default();
            if is_search_quota_error(status, &text) {
                let until_ms = parse_retry_delay_ms(&text, &headers, default_cooldown_ms, now);
                return SearchAttempt::QuotaExhausted {
                    status: status.as_u16(),
                    until_ms,
                    message: text.chars().take(200).collect(),
                };
            }
            return SearchAttempt::RefreshAndRetry;
        }
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            if is_search_quota_error(status, &text) {
                let until_ms = parse_retry_delay_ms(&text, &headers, default_cooldown_ms, now);
                return SearchAttempt::QuotaExhausted {
                    status: status.as_u16(),
                    until_ms,
                    message: text.chars().take(200).collect(),
                };
            }
            last_err = Some((status.as_u16(), text));
            continue;
        }

        let raw_sse = match resp.text().await {
            Ok(t) => t,
            Err(e) => {
                last_err = Some((502, e.to_string()));
                continue;
            }
        };

        let mut acc = DecodedParts::default();
        for line in raw_sse.lines() {
            let Some(data) = line.strip_prefix("data:").map(str::trim) else {
                continue;
            };
            if data.is_empty() || data == "[DONE]" {
                continue;
            }
            if let Ok(chunk) = serde_json::from_str::<Value>(data) {
                let parts = extract_cloudcode_parts(&chunk);
                acc.text.push_str(&parts.text);
                acc.thinking.push_str(&parts.thinking);
                acc.tool_calls.extend(parts.tool_calls);
                merge_grounding_metadata(&mut acc.grounding, parts.grounding);
                if parts.finish_reason.is_some() {
                    acc.finish_reason = parts.finish_reason;
                }
                if parts.input_tokens > 0 {
                    acc.input_tokens = parts.input_tokens;
                }
                if parts.output_tokens > 0 {
                    acc.output_tokens = parts.output_tokens;
                }
            }
        }
        return SearchAttempt::Ok(acc);
    }

    let (status, message) = last_err.unwrap_or((502, "upstream unavailable".into()));
    SearchAttempt::Failed { status, message }
}

fn push_log(state: &AppState, entry: RequestLogEntry) {
    let mut logs = state.logs.lock().unwrap();
    if logs.len() >= LOG_BUFFER_MAX {
        logs.pop_front();
    }
    logs.push_back(entry);
}

/// Standalone pooled web search endpoint: POST /v1/web_search (and /v1/search).
/// Pools across all Antigravity accounts with separate per-account search quota/cooldown tracking.
pub async fn handle_web_search(
    State(state): State<Arc<AppState>>,
    axum::Json(req): axum::Json<WebSearchRequest>,
) -> Response {
    let query = req.query.trim();
    if query.is_empty() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "query must not be empty",
            "invalid_request_error",
        );
    }

    let request_id = format!("ws-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let started = Instant::now();
    let now = now_ms();
    let default_cooldown_ms = state
        .backends
        .get(&BackendId::Antigravity)
        .map(|b| b.default_cooldown_ms())
        .unwrap_or(60_000);

    let all_ag: Vec<_> = state
        .store
        .list_accounts()
        .into_iter()
        .filter(|a| {
            a.backend == BackendId::Antigravity
                && !matches!(a.status, AccountStatus::Disabled | AccountStatus::AuthError)
        })
        .collect();

    if all_ag.is_empty() {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "no active Antigravity accounts configured for web search",
            "no_accounts_available",
        );
    }

    let ws_states = state.store.list_web_search_states();
    let mut earliest_cooling: Option<i64> = None;
    let mut candidates = Vec::new();
    for acct in all_ag {
        let st = ws_states.get(&acct.id);
        let reset_at = st.map(|s| s.reset_at).unwrap_or(0);
        if reset_at > now {
            earliest_cooling = Some(match earliest_cooling {
                Some(prev) => prev.min(reset_at),
                None => reset_at,
            });
            continue;
        }
        let last_used_at = st.map(|s| s.last_used_at).unwrap_or(0);
        candidates.push((last_used_at, acct));
    }
    // LRU rotation across all eligible Antigravity accounts
    candidates.sort_by_key(|(last_used, acct)| (*last_used, acct.id.clone()));

    if candidates.is_empty() {
        let until_ms = earliest_cooling.unwrap_or(now + default_cooldown_ms);
        let retry_ms = (until_ms - now).max(1000);
        let retry_secs = (retry_ms + 999) / 1000;
        let mut resp = (
            StatusCode::TOO_MANY_REQUESTS,
            axum::Json(json!({
                "error": {
                    "message": "all Antigravity accounts are cooling for web search",
                    "type": "rate_limit_exceeded",
                    "code": "search_quota_exhausted",
                    "retry_after_ms": retry_ms,
                }
            })),
        )
            .into_response();
        if let Ok(v) = http::HeaderValue::from_str(&retry_secs.to_string()) {
            resp.headers_mut().insert(http::header::RETRY_AFTER, v);
        }
        return resp;
    }

    let mut last_err: Option<(u16, String)> = None;

    for (_, account) in candidates {
        let mut token = match state.tokens.access_token(&account).await {
            Ok(t) => t,
            Err(e) => {
                last_err = Some((502, e.to_string()));
                continue;
            }
        };

        let project_id = match account.residency.as_deref().filter(|s| !s.is_empty()) {
            Some(p) => p.to_string(),
            None => discover_project(&state.client, &token)
                .await
                .0
                .unwrap_or_default(),
        };

        let model = match req
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(m) => m.to_string(),
            None => resolve_search_model(&state.client, &account.id, &token, &project_id).await,
        };

        let payload = build_search_cloudcode_payload(
            &project_id,
            &model,
            query,
            &req.allowed_domains,
            &req.blocked_domains,
        );

        let attempt_now = now_ms();
        let mut attempt = execute_search_once(
            &state.client,
            &token,
            &payload,
            default_cooldown_ms,
            attempt_now,
        )
        .await;

        if matches!(attempt, SearchAttempt::RefreshAndRetry) {
            match state.tokens.force_refresh(&account.id).await {
                Ok(refreshed) => {
                    token = refreshed;
                    attempt = execute_search_once(
                        &state.client,
                        &token,
                        &payload,
                        default_cooldown_ms,
                        now_ms(),
                    )
                    .await;
                }
                Err(e) => {
                    last_err = Some((401, e.to_string()));
                    continue;
                }
            }
        }

        let elapsed_ms = started.elapsed().as_millis() as i64;
        match attempt {
            SearchAttempt::Ok(mut acc) => {
                resolve_grounding_metadata_urls(&mut acc.grounding).await;
                let resp =
                    build_web_search_response(query, &model, &account.label, &acc, req.max_results);
                let finished_at = now_ms();
                state
                    .store
                    .record_web_search_success(&account.id, finished_at);
                let _ = state.store.insert_usage(&UsageRecord {
                    id: 0,
                    request_id: request_id.clone(),
                    ts: finished_at,
                    endpoint: "/v1/web_search".into(),
                    backend: BackendId::Antigravity.as_str().into(),
                    model: model.clone(),
                    account_id: account.id.clone(),
                    account_label: account.label.clone(),
                    cache_key: None,
                    status: 200,
                    input_tokens: Some(acc.input_tokens as i64),
                    output_tokens: Some(acc.output_tokens as i64),
                    duration_ms: Some(elapsed_ms),
                    stream_outcome: Some("completed".into()),
                    error_code: None,
                    saw_output: Some(!acc.text.is_empty() || !acc.grounding.chunks.is_empty()),
                });
                push_log(
                    &state,
                    RequestLogEntry {
                        ts: finished_at,
                        request_id,
                        model,
                        backend: Some(BackendId::Antigravity.as_str().into()),
                        account: Some(account.id.clone()),
                        label: Some(account.label.clone()),
                        sticky: "web_search".into(),
                        status: 200,
                        duration_ms: elapsed_ms.max(0) as u64,
                        stream_outcome: Some("completed".into()),
                        error_code: None,
                    },
                );
                return (StatusCode::OK, axum::Json(resp)).into_response();
            }
            SearchAttempt::QuotaExhausted {
                status,
                until_ms,
                message,
            } => {
                let ts = now_ms();
                state
                    .store
                    .record_web_search_cooldown(&account.id, until_ms, &message, ts);
                state.store.insert_upstream_event(&UpstreamEvent {
                    ts,
                    source: "proxy".into(),
                    kind: "quota_exhausted".into(),
                    detail: Some("web_search".into()),
                    error_code: Some("search_quota_exhausted".into()),
                    backend: Some(BackendId::Antigravity.as_str().into()),
                    model: Some(model.clone()),
                    account_id: Some(account.id.clone()),
                    account_label: Some(account.label.clone()),
                    request_id: Some(request_id.clone()),
                    until_ms: Some(until_ms),
                    dedupe_key: None,
                });
                let _ = state.store.insert_usage(&UsageRecord {
                    id: 0,
                    request_id: request_id.clone(),
                    ts,
                    endpoint: "/v1/web_search".into(),
                    backend: BackendId::Antigravity.as_str().into(),
                    model: model.clone(),
                    account_id: account.id.clone(),
                    account_label: account.label.clone(),
                    cache_key: None,
                    status,
                    input_tokens: None,
                    output_tokens: None,
                    duration_ms: Some(elapsed_ms),
                    stream_outcome: Some("failed".into()),
                    error_code: Some("search_quota_exhausted".into()),
                    saw_output: Some(false),
                });
                earliest_cooling = Some(match earliest_cooling {
                    Some(prev) => prev.min(until_ms),
                    None => until_ms,
                });
                last_err = Some((status, message));
                continue;
            }
            SearchAttempt::RefreshAndRetry => {
                last_err = Some((401, "Antigravity credential rejected".into()));
                continue;
            }
            SearchAttempt::Failed { status, message } => {
                last_err = Some((status, message));
                continue;
            }
        }
    }

    if let Some(until_ms) = earliest_cooling {
        let retry_ms = (until_ms - now_ms()).max(1000);
        let retry_secs = (retry_ms + 999) / 1000;
        let mut resp = (
            StatusCode::TOO_MANY_REQUESTS,
            axum::Json(json!({
                "error": {
                    "message": "all Antigravity accounts are cooling for web search",
                    "type": "rate_limit_exceeded",
                    "code": "search_quota_exhausted",
                    "retry_after_ms": retry_ms,
                }
            })),
        )
            .into_response();
        if let Ok(v) = http::HeaderValue::from_str(&retry_secs.to_string()) {
            resp.headers_mut().insert(http::header::RETRY_AFTER, v);
        }
        return resp;
    }

    let (code, msg) = last_err.unwrap_or((502, "upstream unavailable".into()));
    json_error(
        StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY),
        &format!(
            "Antigravity web search failed ({code}): {}",
            &msg[..msg.len().min(300)]
        ),
        "upstream_error",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_web_search_tools_and_grounding_eligibility() {
        let ws = json!({ "type": "web_search_20250305", "name": "web_search" });
        let openai_ws = json!({ "type": "web_search_preview" });
        let client_tool = json!({ "name": "get_weather", "input_schema": { "type": "object" } });

        assert!(is_web_search_tool(&ws));
        assert!(is_web_search_tool(&openai_ws));
        assert!(!is_web_search_tool(&client_tool));

        // Only web_search -> enabled
        assert!(uses_google_search_grounding(&[ws.clone()], None));
        assert!(uses_google_search_grounding(&[openai_ws.clone()], None));
        // tool_choice none -> disabled
        assert!(!uses_google_search_grounding(
            &[ws.clone()],
            Some(&json!({ "type": "none" }))
        ));
        assert!(!uses_google_search_grounding(
            &[ws.clone()],
            Some(&json!("none"))
        ));
        // Mixed with client tool without forced choice -> disabled (Cloud Code rejects mixing)
        assert!(!uses_google_search_grounding(
            &[ws.clone(), client_tool.clone()],
            None
        ));
        // Mixed with client tool AND forced web_search -> enabled
        assert!(uses_google_search_grounding(
            &[ws.clone(), client_tool.clone()],
            Some(&json!({ "type": "tool", "name": "web_search" }))
        ));
        assert!(uses_google_search_grounding(
            &[openai_ws, client_tool],
            Some(&json!({ "type": "web_search_preview" }))
        ));
    }

    #[test]
    fn picks_best_gemini_search_model() {
        let models: Vec<String> = vec![
            "claude-sonnet-5-5-low".into(),
            "gemini-3-flash-lite".into(),
            "gemini-3.5-pro-high".into(),
            "gemini-3-flash".into(),
            "gemini-3.5-flash-low".into(),
            "gemini-4-flash-disabled".into(),
        ];
        assert_eq!(
            pick_web_search_model(&models).as_deref(),
            Some("gemini-3.5-flash-low")
        );

        let no_low: Vec<String> = vec![
            "gemini-2.5-flash".into(),
            "gemini-3-flash".into(),
            "gemini-3-pro".into(),
        ];
        assert_eq!(
            pick_web_search_model(&no_low).as_deref(),
            Some("gemini-3-flash")
        );
    }

    #[test]
    fn allowlists_only_vertex_grounding_redirects() {
        assert!(is_grounding_redirect_url(
            "https://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQ123"
        ));
        assert!(!is_grounding_redirect_url(
            "http://vertexaisearch.cloud.google.com/grounding-api-redirect/AUZIYQ123"
        ));
        assert!(!is_grounding_redirect_url(
            "https://vertexaisearch.cloud.google.com/other/path"
        ));
        assert!(!is_grounding_redirect_url(
            "https://evil.example.com/grounding-api-redirect/AUZIYQ123"
        ));
        assert!(!is_grounding_redirect_url("https://example.com/article"));
    }

    #[test]
    fn merges_progressive_grounding_metadata_and_remaps_indices() {
        let mut acc = GroundingMetadata::default();
        merge_grounding_metadata(
            &mut acc,
            GroundingMetadata {
                web_search_queries: vec!["rust 1.90".into()],
                chunks: vec![GroundingChunk {
                    title: "Rust Blog".into(),
                    url: "https://blog.rust-lang.org".into(),
                }],
                supports: vec![],
            },
        );
        merge_grounding_metadata(
            &mut acc,
            GroundingMetadata {
                web_search_queries: vec!["rust 1.90".into(), "rust release notes".into()],
                chunks: vec![
                    GroundingChunk {
                        title: "Rust Blog".into(),
                        url: "https://blog.rust-lang.org".into(),
                    },
                    GroundingChunk {
                        title: "GitHub".into(),
                        url: "https://github.com/rust-lang/rust".into(),
                    },
                ],
                supports: vec![GroundingSupport {
                    text: "Rust released.".into(),
                    start_index: Some(0),
                    end_index: Some(14),
                    chunk_indices: vec![0, 1],
                }],
            },
        );
        assert_eq!(
            acc.web_search_queries,
            vec!["rust 1.90", "rust release notes"]
        );
        assert_eq!(acc.chunks.len(), 2);
        assert_eq!(acc.supports.len(), 1);
        assert_eq!(acc.supports[0].chunk_indices, vec![0, 1]);
    }

    #[test]
    fn builds_web_search_response_with_snippets_and_limit() {
        let acc = DecodedParts {
            text: "Sydney is sunny today.".into(),
            grounding: GroundingMetadata {
                web_search_queries: vec!["sydney weather".into()],
                chunks: vec![
                    GroundingChunk {
                        title: "BOM".into(),
                        url: "https://bom.gov.au".into(),
                    },
                    GroundingChunk {
                        title: "Weatherzone".into(),
                        url: "https://weatherzone.com.au".into(),
                    },
                ],
                supports: vec![GroundingSupport {
                    text: "Sydney is sunny today.".into(),
                    start_index: Some(0),
                    end_index: Some(22),
                    chunk_indices: vec![0],
                }],
            },
            ..Default::default()
        };
        let resp =
            build_web_search_response("sydney weather", "gemini-3-flash", "ag-1", &acc, Some(1));
        assert_eq!(resp.results.len(), 1);
        assert_eq!(resp.results[0].url, "https://bom.gov.au");
        assert_eq!(resp.results[0].snippet, "Sydney is sunny today.");
        assert_eq!(resp.citations.len(), 1);
        assert_eq!(resp.citations[0].url, "https://bom.gov.au");
    }

    #[test]
    fn detects_search_quota_errors() {
        assert!(is_search_quota_error(StatusCode::TOO_MANY_REQUESTS, ""));
        assert!(is_search_quota_error(
            StatusCode::BAD_REQUEST,
            r#"{"error":{"status":"RESOURCE_EXHAUSTED"}}"#
        ));
        assert!(!is_search_quota_error(
            StatusCode::BAD_GATEWAY,
            "upstream error"
        ));
    }
}
