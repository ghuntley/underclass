use crate::flows::{FlowRegistry, FlowState};
use crate::jwt;
use crate::models::{Account, Outcome, now_ms};
use crate::provider::Backend;
use crate::store::Store;
use http::HeaderMap;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

pub const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
pub const ISSUER: &str = "https://auth.openai.com";
pub const CODEX_ENDPOINT: &str = "https://chatgpt.com/backend-api/codex/responses";
pub const USER_AGENT: &str = concat!(
    "opencode/",
    env!("CARGO_PKG_VERSION"),
    " (underclass-pool-proxy)"
);

pub fn codex_endpoint() -> String {
    std::env::var("UNDERCLASS_CODEX_UPSTREAM").unwrap_or_else(|_| CODEX_ENDPOINT.to_string())
}

#[derive(Debug, Deserialize)]
pub struct DeviceCodeInit {
    #[serde(rename = "device_auth_id")]
    pub device_auth_id: String,
    pub user_code: String,
    pub interval: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct DeviceCodeToken {
    pub authorization_code: String,
    pub code_verifier: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TokenResponse {
    pub id_token: Option<String>,
    pub access_token: String,
    pub refresh_token: String,
    pub expires_in: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected status {0}")]
    Status(u16),
    #[error("authorization failed: {0}")]
    Failed(String),
}

async fn init_device_code(client: &Client) -> Result<DeviceCodeInit, AuthError> {
    let resp = client
        .post(format!("{ISSUER}/api/accounts/deviceauth/usercode"))
        .header("User-Agent", USER_AGENT)
        .json(&json!({ "client_id": CLIENT_ID }))
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    Ok(resp.json().await?)
}

async fn poll_device_token(
    client: &Client,
    init: &DeviceCodeInit,
) -> Result<DeviceCodeToken, AuthError> {
    let resp = client
        .post(format!("{ISSUER}/api/accounts/deviceauth/token"))
        .header("User-Agent", USER_AGENT)
        .json(&json!({
            "device_auth_id": init.device_auth_id,
            "user_code": init.user_code,
        }))
        .send()
        .await?;
    let status = resp.status();
    if status.as_u16() == 403 || status.as_u16() == 404 {
        return Err(AuthError::Failed("pending".into()));
    }
    if !status.is_success() {
        return Err(AuthError::Status(status.as_u16()));
    }
    Ok(resp.json().await?)
}

async fn exchange_code(
    client: &Client,
    code: &str,
    verifier: &str,
) -> Result<TokenResponse, AuthError> {
    let resp = client
        .post(format!("{ISSUER}/oauth/token"))
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", &format!("{ISSUER}/deviceauth/callback")),
            ("client_id", CLIENT_ID),
            ("code_verifier", verifier),
        ])
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    Ok(resp.json().await?)
}

pub fn identity_from_token(token: &str) -> Option<String> {
    let claims = jwt::parse_jwt_claims(token)?;
    jwt::extract_email(&claims).or_else(|| jwt::extract_display_name(&claims))
}

/// @cc [owner:ghuntley,label:auth] codex-refresh-rotates
/// A successful Codex token refresh MUST return a fresh `refresh_token` along with the access
/// token; the previous refresh token MUST be considered invalidated by the caller.
pub async fn refresh(client: &Client, refresh_token: &str) -> Result<TokenResponse, AuthError> {
    let resp = client
        .post(format!("{ISSUER}/oauth/token"))
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", CLIENT_ID),
        ])
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    Ok(resp.json().await?)
}

/// @cc [owner:ghuntley,label:identity] codex-onboarding-identity-label
/// A completed Codex device flow MUST create (or replace the tokens of) a `Healthy` account
/// persisted to the store, labeled with the email or display name from the exchanged token's JWT
/// claims, falling back to `chatgpt` when no identity is present.
pub async fn start_flow(
    client: Client,
    store: Arc<Store>,
    flows: FlowRegistry,
    replace_account: Option<String>,
) -> Result<String, AuthError> {
    let init = init_device_code(&client).await?;
    let interval_ms = init
        .interval
        .as_deref()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(5)
        .max(1)
        * 1000;
    let flow_id = flows.create(
        crate::models::BackendId::Codex,
        FlowState::Pending {
            user_code: init.user_code.clone(),
            verify_url: format!("{ISSUER}/codex/device"),
        },
        replace_account,
    );

    let flows = flows.clone();
    let store = store.clone();
    let flow_id_out = flow_id.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(interval_ms + 3000)).await;
            match poll_device_token(&client, &init).await {
                Err(AuthError::Failed(_)) => continue,
                Err(_) => {
                    flows.set_state(
                        &flow_id,
                        FlowState::Failed {
                            message: "device authorization failed".into(),
                        },
                    );
                    return;
                }
                Ok(code) => {
                    match exchange_code(&client, &code.authorization_code, &code.code_verifier)
                        .await
                    {
                        Ok(tokens) => {
                            let claims = jwt::parse_jwt_claims(&tokens.access_token);
                            let account_id_claim =
                                claims.as_ref().and_then(|c| jwt::extract_account_id(c));
                            let residency = claims
                                .as_ref()
                                .and_then(|c| jwt::extract_residency(c))
                                .or_else(|| {
                                    tokens
                                        .id_token
                                        .as_deref()
                                        .and_then(jwt::parse_jwt_claims)
                                        .as_ref()
                                        .and_then(|c| jwt::extract_residency(c))
                                });
                            let identity =
                                identity_from_token(&tokens.access_token).or_else(|| {
                                    tokens.id_token.as_deref().and_then(identity_from_token)
                                });
                            let ts = now_ms();
                            match flows.get(&flow_id).and_then(|f| f.replace_account) {
                                Some(existing_id) => {
                                    if let Some(mut account) = store.get_account(&existing_id) {
                                        account.refresh_token = Some(tokens.refresh_token);
                                        account.access_token = Some(tokens.access_token.clone());
                                        account.expires_at =
                                            ts + (tokens.expires_in.unwrap_or(3600) as i64) * 1000;
                                        account.account_id =
                                            account_id_claim.or(account.account_id);
                                        account.residency = residency.or(account.residency);
                                        account.status = crate::models::AccountStatus::Healthy;
                                        account.reset_at = 0;
                                        account.token_refreshed_at = ts;
                                        account.updated_at = ts;
                                        store.upsert_account(&account);
                                        flows.set_state(
                                            &flow_id,
                                            FlowState::Authorized {
                                                account_id: account.id,
                                            },
                                        );
                                    } else {
                                        flows.set_state(
                                            &flow_id,
                                            FlowState::Failed {
                                                message: "account being replaced no longer exists"
                                                    .into(),
                                            },
                                        );
                                    }
                                }
                                None => {
                                    let mut account = crate::flows::new_account(
                                        crate::models::BackendId::Codex,
                                        identity.unwrap_or_else(|| "chatgpt".into()),
                                    );
                                    account.refresh_token = Some(tokens.refresh_token);
                                    account.access_token = Some(tokens.access_token.clone());
                                    account.expires_at =
                                        ts + (tokens.expires_in.unwrap_or(3600) as i64) * 1000;
                                    account.account_id = account_id_claim;
                                    account.residency = residency;
                                    account.token_refreshed_at = ts;
                                    store.upsert_account(&account);
                                    flows.set_state(
                                        &flow_id,
                                        FlowState::Authorized {
                                            account_id: account.id.clone(),
                                        },
                                    );
                                }
                            }
                            return;
                        }
                        Err(e) => {
                            flows.set_state(
                                &flow_id,
                                FlowState::Failed {
                                    message: e.to_string(),
                                },
                            );
                            return;
                        }
                    }
                }
            }
        }
    });
    Ok(flow_id_out)
}

pub struct CodexBackend {
    pub cooldown_ms: i64,
}

/// How long an account is benched after Codex refuses a model for its ChatGPT plan.
const UNSUPPORTED_MODEL_COOLDOWN_MS: i64 = 60 * 60 * 1000;

/// True for Codex's `{"detail":"The '<model>' model is not supported when using Codex with a
/// ChatGPT account."}` refusal.
fn is_unsupported_model_refusal(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| v.get("detail").and_then(Value::as_str).map(str::to_owned))
        .is_some_and(|detail| {
            detail.contains("model is not supported when using Codex with a ChatGPT account")
        })
}

impl Backend for CodexBackend {
    fn usage_is_chat(&self, _path: &str) -> bool {
        false
    }
    fn id(&self) -> crate::models::BackendId {
        crate::models::BackendId::Codex
    }

    fn surfaces(&self) -> &'static [crate::models::Surface] {
        &[crate::models::Surface::OpenAI]
    }

    fn default_cooldown_ms(&self) -> i64 {
        self.cooldown_ms
    }

    /// @cc [owner:ghuntley,label:pool] codex-quota-deadline
    /// A Codex usage-limit error MUST cool the account until the later valid future deadline from
    /// `error.resets_at` (epoch seconds) and Retry-After. Without either, it MUST use the configured
    /// cooldown. Overload errors MUST remain transient. Legacy plain-text quota indicators MUST
    /// remain recognized by this backend. A "model is not supported when using Codex with a
    /// ChatGPT account" refusal MUST cool the account for one hour.
    fn classify(&self, status: u16, body: &str, headers: &HeaderMap, now_ms: i64) -> Outcome {
        if is_unsupported_model_refusal(body) {
            return Outcome::QuotaExhausted {
                until_ms: now_ms.saturating_add(UNSUPPORTED_MODEL_COOLDOWN_MS),
            };
        }
        let error = serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|v| v.get("error").cloned());
        let error_type = error
            .as_ref()
            .and_then(|e| e.get("type"))
            .and_then(Value::as_str);
        let error_code = error
            .as_ref()
            .and_then(|e| e.get("code"))
            .and_then(Value::as_str);
        if error_type == Some("server_is_overloaded") || error_code == Some("server_is_overloaded")
        {
            return Outcome::Transient;
        }
        let legacy_quota = [
            "usage_limit_reached",
            "insufficient_quota",
            "usage_not_included",
            "FreeUsageLimitError",
            "rate_limit",
            "too_many_requests",
        ];
        let quota_body = error_type
            .into_iter()
            .chain(error_code)
            .any(|v| legacy_quota.iter().any(|q| v.eq_ignore_ascii_case(q)))
            || (error.is_none() && {
                let lower = body.to_ascii_lowercase();
                legacy_quota
                    .iter()
                    .any(|q| lower.contains(&q.to_ascii_lowercase()))
            });
        if status == 429 || quota_body {
            let body_deadline = if error_type == Some("usage_limit_reached")
                || error_code == Some("usage_limit_reached")
            {
                error
                    .as_ref()
                    .and_then(|e| e.get("resets_at"))
                    .and_then(Value::as_i64)
                    .and_then(|seconds| seconds.checked_mul(1000))
                    .filter(|deadline| *deadline > now_ms)
            } else {
                None
            };
            let header_deadline = crate::health::parse_retry_after_headers(headers, now_ms)
                .filter(|deadline| *deadline > now_ms);
            return Outcome::QuotaExhausted {
                until_ms: body_deadline
                    .into_iter()
                    .chain(header_deadline)
                    .max()
                    .unwrap_or(now_ms.saturating_add(self.cooldown_ms)),
            };
        }
        crate::health::classify(status, headers, self.cooldown_ms, now_ms)
    }

    /// @cc [owner:ghuntley,label:proxy] codex-store-false
    /// Every outbound Codex request body MUST have `store` set to `false`; the upstream endpoint
    /// rejects requests otherwise.
    fn prepare_body(&self, body: &mut Value) {
        if let Some(obj) = body.as_object_mut() {
            obj.insert("store".to_string(), Value::Bool(false));
            // Codex only answers streamed requests ("Stream must be set to true"); clients that
            // asked for a non-stream response get the aggregated result instead.
            obj.insert("stream".to_string(), Value::Bool(true));
            // Codex rejects `role: "system"` input items ("System messages are not allowed");
            // clients such as OpenClaw send them, and `developer` is the accepted equivalent.
            if let Some(Value::Array(items)) = obj.get_mut("input") {
                for item in items {
                    if let Some(item) = item.as_object_mut()
                        && item.get("role").and_then(Value::as_str) == Some("system")
                    {
                        item.insert("role".to_string(), Value::String("developer".to_string()));
                    }
                }
            }
        }
    }

    fn rewrite_url(&self, path: &str, _account: &Account) -> String {
        if path.ends_with("/responses") || path.ends_with("/chat/completions") {
            codex_endpoint()
        } else {
            format!("https://api.openai.com{path}")
        }
    }

    /// @cc [owner:ghuntley,label:auth] codex-header-injection
    /// Outbound Codex requests MUST carry `Authorization: Bearer <account access token>`, and,
    /// when known on the account, the `ChatGPT-Account-Id` and
    /// `x-openai-internal-codex-residency` headers, plus `originator: opencode`. No
    /// client-supplied credential may survive into these headers.
    fn inject_headers(
        &self,
        account: &Account,
        token: &str,
        _sticky: Option<&str>,
        _body: &Value,
        _client: &HeaderMap,
        headers: &mut HeaderMap,
    ) {
        headers.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer"),
        );
        if let Some(account_id) = &account.account_id {
            if let Ok(v) = http::HeaderValue::from_str(account_id) {
                headers.insert("ChatGPT-Account-Id", v);
            }
        }
        if let Some(residency) = &account.residency {
            if let Ok(v) = http::HeaderValue::from_str(residency) {
                headers.insert("x-openai-internal-codex-residency", v);
            }
        }
        headers.insert("originator", http::HeaderValue::from_static("opencode"));
        if let Ok(v) = http::HeaderValue::from_str(USER_AGENT) {
            headers.insert(http::header::USER_AGENT, v);
        }
    }
}

/// The Codex CLI version the models endpoint uses to decide which models to list.
const MODELS_CLIENT_VERSION: &str = "1.0.0";

/// Fetches the models the Codex subscription currently offers, as listed by
/// `GET /backend-api/codex/models`. Only models with `visibility: "list"` are kept.
/// An empty result means the response was unusable; callers keep the previous catalog.
pub async fn fetch_catalog(
    client: &reqwest::Client,
    account: &Account,
    token: &str,
) -> Result<Vec<crate::models::ModelInfo>, String> {
    let base = codex_endpoint();
    let url = format!(
        "{}/models?client_version={MODELS_CLIENT_VERSION}",
        base.trim_end_matches('/').trim_end_matches("/responses")
    );
    let mut req = client
        .get(url)
        .bearer_auth(token)
        .header("originator", "codex_cli_rs")
        .header(reqwest::header::USER_AGENT, USER_AGENT);
    if let Some(id) = &account.account_id {
        req = req.header("ChatGPT-Account-Id", id);
    }
    let resp = req.send().await.map_err(|e| e.to_string())?;
    if !resp.status().is_success() {
        return Err(format!("codex models: HTTP {}", resp.status().as_u16()));
    }
    let body: Value = resp.json().await.map_err(|e| e.to_string())?;
    Ok(parse_models_response(&body))
}

pub fn parse_models_response(body: &Value) -> Vec<crate::models::ModelInfo> {
    let Some(items) = body.get("models").and_then(Value::as_array) else {
        return Vec::new();
    };
    items
        .iter()
        .filter(|m| m.get("visibility").and_then(Value::as_str) == Some("list"))
        // GPT-5.x models are superseded; the subscription still lists them, clients should not see them.
        .filter(|m| {
            !m.get("slug")
                .and_then(Value::as_str)
                .is_some_and(|s| s.starts_with("gpt-5"))
        })
        .filter_map(|m| {
            let id = m
                .get("slug")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            let context = m.get("context_window").and_then(Value::as_i64).unwrap_or(0);
            Some(crate::models::ModelInfo {
                id: id.to_string(),
                name: m
                    .get("display_name")
                    .and_then(Value::as_str)
                    .unwrap_or(id)
                    .to_string(),
                context,
                input: context,
                output: 0,
            })
        })
        .collect()
}

pub fn default_catalog() -> Vec<crate::models::ModelInfo> {
    let entries: &[(&str, &str, i64, i64, i64)] = &[
        ("gpt-6.3-astra", "GPT-6.3 Astra", 272_000, 272_000, 128_000),
        ("gpt-6.2-sol", "GPT-6.2 Sol", 500_000, 500_000, 128_000),
        ("gpt-6.2-astra", "GPT-6.2 Astra", 272_000, 272_000, 128_000),
    ];
    entries
        .iter()
        .map(
            |(id, name, context, input, output)| crate::models::ModelInfo {
                id: id.to_string(),
                name: name.to_string(),
                context: *context,
                input: *input,
                output: *output,
            },
        )
        .collect()
}

/// Rewrites a Chat Completions request body into the Responses API shape Codex accepts.
/// System messages become developer input items.
pub fn chat_to_responses(body: &mut Value) {
    let Some(obj) = body.as_object_mut() else {
        return;
    };
    let Some(Value::Array(messages)) = obj.remove("messages") else {
        return;
    };
    let mut input = Vec::new();
    for msg in messages {
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("user");
        let role = if role == "system" { "developer" } else { role };
        let text = match msg.get("content") {
            Some(Value::String(s)) => s.clone(),
            Some(Value::Array(parts)) => parts
                .iter()
                .filter_map(|p| p.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n"),
            _ => String::new(),
        };
        if role == "tool" {
            input.push(serde_json::json!({
                "type": "function_call_output",
                "call_id": msg.get("tool_call_id").and_then(Value::as_str).unwrap_or(""),
                "output": text,
            }));
            continue;
        }
        let kind = if role == "assistant" {
            "output_text"
        } else {
            "input_text"
        };
        input.push(serde_json::json!({
            "type": "message",
            "role": role,
            "content": [{"type": kind, "text": text}],
        }));
        if let Some(Value::Array(calls)) = msg.get("tool_calls") {
            for call in calls {
                input.push(serde_json::json!({
                    "type": "function_call",
                    "call_id": call.get("id").and_then(Value::as_str).unwrap_or(""),
                    "name": call.pointer("/function/name").and_then(Value::as_str).unwrap_or(""),
                    "arguments": call.pointer("/function/arguments").and_then(Value::as_str).unwrap_or("{}"),
                }));
            }
        }
    }
    obj.insert("input".to_string(), Value::Array(input));
    for key in [
        "stream_options",
        "frequency_penalty",
        "presence_penalty",
        "stop",
        "n",
    ] {
        obj.remove(key);
    }
    if let Some(max) = obj
        .remove("max_tokens")
        .or_else(|| obj.remove("max_completion_tokens"))
    {
        obj.insert("max_output_tokens".to_string(), max);
    }
}

fn sse_events(sse: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for block in sse.replace("\r\n", "\n").split("\n\n") {
        let data = block
            .lines()
            .filter_map(|l| l.strip_prefix("data:"))
            .map(str::trim_start)
            .collect::<Vec<_>>()
            .join("\n");
        if data.is_empty() || data == "[DONE]" {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<Value>(&data) {
            out.push(v);
        }
    }
    out
}

/// Builds the final Responses object from a Codex SSE stream.
pub fn aggregate_responses_sse(sse: &str) -> Value {
    let events = sse_events(sse);
    let mut text = String::new();
    let mut created: Option<Value> = None;
    let mut finished: Option<Value> = None;
    let mut items: Vec<Value> = Vec::new();
    for ev in &events {
        match ev.get("type").and_then(Value::as_str) {
            Some("response.created") => created = ev.get("response").cloned(),
            Some("response.output_text.delta") => {
                if let Some(d) = ev.get("delta").and_then(Value::as_str) {
                    text.push_str(d);
                }
            }
            Some("response.output_item.done") => {
                if let Some(item) = ev.get("item") {
                    items.push(item.clone());
                }
            }
            Some("response.completed") | Some("response.incomplete") | Some("response.failed") => {
                finished = ev.get("response").cloned();
            }
            _ => {}
        }
    }
    let mut resp = finished
        .or(created)
        .unwrap_or_else(|| serde_json::json!({"object": "response"}));
    if let Some(obj) = resp.as_object_mut() {
        let has_output = obj
            .get("output")
            .and_then(Value::as_array)
            .is_some_and(|o| !o.is_empty());
        if !has_output {
            if items.is_empty() {
                items.push(serde_json::json!({
                    "type": "message",
                    "role": "assistant",
                    "status": "completed",
                    "content": [{"type": "output_text", "text": text}],
                }));
            }
            obj.insert("output".to_string(), Value::Array(items));
        }
        if !obj.contains_key("status")
            || obj.get("status").and_then(Value::as_str) == Some("in_progress")
        {
            obj.insert("status".to_string(), Value::String("completed".to_string()));
        }
    }
    resp
}

/// Text of the assistant message in a Responses object.
pub fn response_output_text(resp: &Value) -> String {
    if let Some(t) = resp.get("output_text").and_then(Value::as_str) {
        return t.to_string();
    }
    let mut out = String::new();
    if let Some(items) = resp.get("output").and_then(Value::as_array) {
        for item in items {
            if let Some(parts) = item.get("content").and_then(Value::as_array) {
                for part in parts {
                    if let Some(t) = part.get("text").and_then(Value::as_str) {
                        out.push_str(t);
                    }
                }
            }
        }
    }
    out
}

fn chat_usage(resp: &Value) -> Value {
    let u = resp.get("usage").cloned().unwrap_or(Value::Null);
    let input = u.get("input_tokens").and_then(Value::as_i64).unwrap_or(0);
    let output = u.get("output_tokens").and_then(Value::as_i64).unwrap_or(0);
    serde_json::json!({
        "prompt_tokens": input,
        "completion_tokens": output,
        "total_tokens": input + output,
    })
}

fn chat_id(resp: &Value) -> String {
    let id = resp
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("underclass");
    format!("chatcmpl-{}", id.trim_start_matches("resp_"))
}

/// Converts a final Responses object into a Chat Completions response.
pub fn response_to_chat_completion(resp: &Value, model: &str) -> Value {
    let mut message = serde_json::json!({
        "role": "assistant",
        "content": response_output_text(resp),
    });
    let mut tool_calls = Vec::new();
    if let Some(items) = resp.get("output").and_then(Value::as_array) {
        for item in items {
            if item.get("type").and_then(Value::as_str) == Some("function_call") {
                tool_calls.push(serde_json::json!({
                    "id": item.get("call_id").cloned().unwrap_or(Value::Null),
                    "type": "function",
                    "function": {
                        "name": item.get("name").cloned().unwrap_or(Value::Null),
                        "arguments": item.get("arguments").cloned().unwrap_or(Value::Null),
                    },
                }));
            }
        }
    }
    let finish = if !tool_calls.is_empty() {
        message["tool_calls"] = Value::Array(tool_calls);
        if message["content"] == "" {
            message["content"] = Value::Null;
        }
        "tool_calls"
    } else if resp.get("status").and_then(Value::as_str) == Some("incomplete") {
        "length"
    } else {
        "stop"
    };
    serde_json::json!({
        "id": chat_id(resp),
        "object": "chat.completion",
        "created": resp.get("created_at").cloned().unwrap_or(serde_json::json!(0)),
        "model": resp.get("model").and_then(Value::as_str).unwrap_or(model),
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish,
        }],
        "usage": chat_usage(resp),
    })
}

/// Converts a Codex Responses SSE stream into a Chat Completions SSE stream.
pub fn responses_sse_to_chat_sse(sse: &str, model: &str) -> String {
    let events = sse_events(sse);
    let resp = aggregate_responses_sse(sse);
    let id = chat_id(&resp);
    let created = resp
        .get("created_at")
        .cloned()
        .unwrap_or(serde_json::json!(0));
    let model = resp
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or(model)
        .to_string();
    let chunk = |delta: Value, finish: Value| {
        serde_json::json!({
            "id": id,
            "object": "chat.completion.chunk",
            "created": created,
            "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        })
    };
    let mut out = String::new();
    out.push_str(&format!(
        "data: {}\n\n",
        chunk(
            serde_json::json!({"role": "assistant", "content": ""}),
            Value::Null
        )
    ));
    let mut streamed_text = false;
    let mut tool_index = 0;
    for ev in &events {
        match ev.get("type").and_then(Value::as_str) {
            Some("response.output_text.delta") => {
                streamed_text = true;
                let d = ev
                    .get("delta")
                    .cloned()
                    .unwrap_or(Value::String(String::new()));
                out.push_str(&format!(
                    "data: {}\n\n",
                    chunk(serde_json::json!({"content": d}), Value::Null)
                ));
            }
            Some("response.output_item.done")
                if ev.pointer("/item/type").and_then(Value::as_str) == Some("function_call") =>
            {
                let item = &ev["item"];
                let call = serde_json::json!({"tool_calls": [{
                    "index": tool_index,
                    "id": item.get("call_id").cloned().unwrap_or(Value::Null),
                    "type": "function",
                    "function": {
                        "name": item.get("name").cloned().unwrap_or(Value::Null),
                        "arguments": item.get("arguments").cloned().unwrap_or(Value::Null),
                    },
                }]});
                tool_index += 1;
                out.push_str(&format!("data: {}\n\n", chunk(call, Value::Null)));
            }
            _ => {}
        }
    }
    if !streamed_text {
        let text = response_output_text(&resp);
        if !text.is_empty() {
            out.push_str(&format!(
                "data: {}\n\n",
                chunk(serde_json::json!({"content": text}), Value::Null)
            ));
        }
    }
    let finish = if tool_index > 0 {
        "tool_calls"
    } else if resp.get("status").and_then(Value::as_str) == Some("incomplete") {
        "length"
    } else {
        "stop"
    };
    let mut last = chunk(serde_json::json!({}), serde_json::json!(finish));
    last["usage"] = chat_usage(&resp);
    out.push_str(&format!("data: {last}\n\ndata: [DONE]\n\n"));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_models_response_keeps_listed_models_only() {
        let body = serde_json::json!({"models": [
            {"slug": "gpt-6.3-astra", "visibility": "list", "display_name": "GPT-6.3-Astra", "context_window": 272000},
            {"slug": "gpt-reserve", "visibility": "hide"},
            {"slug": "gpt-5.6-sol", "visibility": "list"},
            {"slug": "", "visibility": "list"}
        ]});
        let models = parse_models_response(&body);
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].id, "gpt-6.3-astra");
        assert_eq!(models[0].context, 272000);
        assert!(parse_models_response(&serde_json::json!({"models": []})).is_empty());
    }

    #[test]
    fn system_input_items_become_developer() {
        let backend = CodexBackend {
            cooldown_ms: 30_000,
        };
        let mut body = serde_json::json!({
            "input": [
                {"type": "message", "role": "system", "content": "Terse."},
                {"type": "message", "role": "user", "content": "ok?"}
            ]
        });
        backend.prepare_body(&mut body);
        assert_eq!(body["input"][0]["role"], "developer");
        assert_eq!(body["input"][1]["role"], "user");
        assert_eq!(body["store"], false);
    }

    #[test]
    fn quota_body_deadline_outlasts_short_header() {
        let backend = CodexBackend {
            cooldown_ms: 30_000,
        };
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", http::HeaderValue::from_static("10"));
        let body = r#"{"error":{"type":"usage_limit_reached","resets_at":100}}"#;
        assert!(matches!(
            backend.classify(429, body, &headers, 1_000),
            Outcome::QuotaExhausted { until_ms: 100_000 }
        ));
        assert!(matches!(
            backend.classify(429, body, &headers, 200_000),
            Outcome::QuotaExhausted { until_ms: 210_000 }
        ));
        headers.insert("retry-after", http::HeaderValue::from_static("200"));
        assert!(matches!(
            backend.classify(429, body, &headers, 1_000),
            Outcome::QuotaExhausted { until_ms: 201_000 }
        ));
    }

    #[test]
    fn overload_is_transient_and_legacy_quota_remains_supported() {
        let backend = CodexBackend {
            cooldown_ms: 30_000,
        };
        let headers = HeaderMap::new();
        assert!(matches!(
            backend.classify(
                429,
                r#"{"error":{"type":"server_is_overloaded"}}"#,
                &headers,
                1_000
            ),
            Outcome::Transient
        ));
        assert!(matches!(
            backend.classify(
                400,
                r#"{"error":{"code":"usage_not_included"}}"#,
                &headers,
                1_000
            ),
            Outcome::QuotaExhausted { until_ms: 31_000 }
        ));
        assert!(matches!(
            backend.classify(400, "FreeUsageLimitError oops", &headers, 1_000),
            Outcome::QuotaExhausted { until_ms: 31_000 }
        ));
    }

    #[test]
    fn unsupported_model_refusal_cools_account_for_an_hour() {
        let backend = CodexBackend {
            cooldown_ms: 30_000,
        };
        let body = r#"{"detail":"The 'gpt-6-astra' model is not supported when using Codex with a ChatGPT account."}"#;
        assert!(matches!(
            backend.classify(400, body, &HeaderMap::new(), 1_000),
            Outcome::QuotaExhausted {
                until_ms: 3_601_000
            }
        ));
        assert!(matches!(
            backend.classify(400, r#"{"detail":"Bad request"}"#, &HeaderMap::new(), 1_000),
            Outcome::Ok
        ));
    }

    #[test]
    fn rewrites_completion_paths_to_codex_endpoint() {
        let backend = CodexBackend { cooldown_ms: 1000 };
        let account = crate::flows::new_account(crate::models::BackendId::Codex, "x".into());
        assert_eq!(
            backend.rewrite_url("/v1/responses", &account),
            CODEX_ENDPOINT
        );
        assert_eq!(
            backend.rewrite_url("/v1/chat/completions", &account),
            CODEX_ENDPOINT
        );
        assert_eq!(
            backend.rewrite_url("/v1/other", &account),
            "https://api.openai.com/v1/other"
        );
    }

    #[test]
    fn default_catalog_lists_current_models_only() {
        let ids: Vec<String> = default_catalog().into_iter().map(|m| m.id).collect();
        assert_eq!(ids, ["gpt-6.3-astra", "gpt-6.2-sol", "gpt-6.2-astra"]);
    }

    #[test]
    fn injects_codex_headers() {
        let backend = CodexBackend { cooldown_ms: 1000 };
        let mut account = crate::flows::new_account(crate::models::BackendId::Codex, "x".into());
        account.account_id = Some("acct-123".into());
        account.residency = Some("eu".into());
        let mut headers = HeaderMap::new();
        backend.inject_headers(
            &account,
            "tok",
            None,
            &Value::Null,
            &HeaderMap::new(),
            &mut headers,
        );
        assert_eq!(headers.get("authorization").unwrap(), "Bearer tok");
        assert_eq!(headers.get("ChatGPT-Account-Id").unwrap(), "acct-123");
        assert_eq!(
            headers.get("x-openai-internal-codex-residency").unwrap(),
            "eu"
        );
        assert_eq!(headers.get("originator").unwrap(), "opencode");
    }

    #[test]
    fn non_stream_sse_aggregates_to_final_response_and_chat() {
        let sse = concat!(
            "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"in_progress\",\"model\":\"gpt-6.3-astra\"}}\n\n",
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"o\"}\n\n",
            "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"k\"}\n\n",
            "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-6.3-astra\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}],\"usage\":{\"input_tokens\":5,\"output_tokens\":1}}}\n\n",
        );
        let resp = aggregate_responses_sse(sse);
        assert_eq!(resp["status"], "completed");
        assert_eq!(response_output_text(&resp), "ok");
        let chat = response_to_chat_completion(&resp, "x");
        assert_eq!(chat["object"], "chat.completion");
        assert_eq!(chat["choices"][0]["message"]["content"], "ok");
        assert_eq!(chat["usage"]["total_tokens"], 6);
        let stream = responses_sse_to_chat_sse(sse, "x");
        assert!(stream.contains("\"content\":\"o\""));
        assert!(stream.contains("\"content\":\"k\""));
        assert!(stream.ends_with("data: [DONE]\n\n"));

        // Without a completed event the text is rebuilt from the deltas.
        let partial = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n";
        assert_eq!(
            response_output_text(&aggregate_responses_sse(partial)),
            "hi"
        );
    }

    #[test]
    fn chat_request_becomes_responses_request() {
        let mut body = serde_json::json!({
            "model": "gpt-6.3-astra",
            "stream": false,
            "max_tokens": 50,
            "messages": [
                {"role": "system", "content": "Be terse."},
                {"role": "user", "content": "hi"}
            ]
        });
        chat_to_responses(&mut body);
        assert!(body.get("messages").is_none());
        assert_eq!(body["input"][0]["role"], "developer");
        assert_eq!(body["input"][1]["content"][0]["text"], "hi");
        assert_eq!(body["max_output_tokens"], 50);
        let backend = CodexBackend {
            cooldown_ms: 30_000,
        };
        backend.prepare_body(&mut body);
        assert_eq!(body["stream"], true);
        assert_eq!(body["store"], false);
    }
}
