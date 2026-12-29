// Native Google Antigravity (Cloud Code Assist) backend for underclass.
// Serves Anthropic Claude models (and Antigravity-hosted models) over both Anthropic Messages
// (/v1/messages) and OpenAI (/v1/chat/completions, /v1/responses) surfaces.
// Protocol adapted from badrisnarayanan/antigravity-claude-proxy (MIT License).

pub mod search;
pub mod translate;

use crate::antigravity::translate::{
    DecodedParts, build_cloudcode_request, extract_cloudcode_parts, format_non_stream_response,
    render_sse_from_decoded,
};
use crate::flows::{FlowRegistry, FlowState, OAuthState};
use crate::gemini::parse_callback_input;
use crate::models::{Account, AccountStatus, BackendId, ModelInfo, Outcome, Surface, now_ms};
use crate::provider::{Backend, CustomRequest, CustomResult};
use crate::store::Store;
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use http::{HeaderMap, StatusCode};
use rand::RngExt;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

pub const DEFAULT_OAUTH_BASE: &str = "https://accounts.google.com";
pub const DEFAULT_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";
pub const DEFAULT_USERINFO_URL: &str = "https://www.googleapis.com/oauth2/v1/userinfo";
pub const DEFAULT_CALLBACK_PORT: u16 = 51121;
pub const ANTIGRAVITY_USER_AGENT: &str =
    "antigravity/hub/2.40.0 (aidev_client; os_type=darwin; arch=arm64; cl=1042482837)";

pub const DEFAULT_CLOUDCODE_ORIGINS: &[&str] = &[
    "https://daily-cloudcode-pa.googleapis.com",
    "https://cloudcode-pa.googleapis.com",
];

pub const ANTIGRAVITY_SCOPES: &[&str] = &[
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
    "https://www.googleapis.com/auth/cclog",
    "https://www.googleapis.com/auth/experimentsandconfigs",
];

const DEFAULT_TOKEN_TTL_SECS: u64 = 3600;

#[derive(Debug, Clone)]
pub struct OAuthClientConfig {
    pub client_id: String,
    pub client_secret: String,
    pub redirect_uri: String,
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error(
        "missing Antigravity OAuth configuration: set UNDERCLASS_ANTIGRAVITY_CLIENT_ID and UNDERCLASS_ANTIGRAVITY_CLIENT_SECRET"
    )]
    MissingConfig,
    #[error("request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected status {0}")]
    Status(u16),
    #[error("authorization failed: {0}")]
    Failed(String),
}

pub fn load_oauth_config() -> Result<OAuthClientConfig, AuthError> {
    let client_id = std::env::var("UNDERCLASS_ANTIGRAVITY_CLIENT_ID")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(AuthError::MissingConfig)?;
    let client_secret = std::env::var("UNDERCLASS_ANTIGRAVITY_CLIENT_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(AuthError::MissingConfig)?;
    let port = std::env::var("UNDERCLASS_ANTIGRAVITY_CALLBACK_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(DEFAULT_CALLBACK_PORT);
    Ok(OAuthClientConfig {
        client_id,
        client_secret,
        redirect_uri: format!("http://localhost:{port}/oauth-callback"),
    })
}

fn oauth_base() -> String {
    std::env::var("UNDERCLASS_ANTIGRAVITY_OAUTH_BASE")
        .unwrap_or_else(|_| DEFAULT_OAUTH_BASE.to_string())
}

fn token_url() -> String {
    std::env::var("UNDERCLASS_ANTIGRAVITY_TOKEN_URL")
        .unwrap_or_else(|_| DEFAULT_TOKEN_URL.to_string())
}

fn userinfo_url() -> String {
    std::env::var("UNDERCLASS_ANTIGRAVITY_USERINFO_URL")
        .unwrap_or_else(|_| DEFAULT_USERINFO_URL.to_string())
}

pub fn cloudcode_origins() -> Vec<String> {
    if let Ok(custom) = std::env::var("UNDERCLASS_ANTIGRAVITY_ORIGIN") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return vec![trimmed.trim_end_matches('/').to_string()];
        }
    }
    DEFAULT_CLOUDCODE_ORIGINS
        .iter()
        .map(|s| s.to_string())
        .collect()
}

fn random_b64url(len: usize) -> String {
    let mut bytes = vec![0u8; len];
    rand::rng().fill(&mut bytes[..]);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn pkce_challenge(verifier: &str) -> String {
    let digest = Sha256::digest(verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(digest)
}

fn constant_time_eq(a: &str, b: &str) -> bool {
    let (ab, bb) = (a.as_bytes(), b.as_bytes());
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn url_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[derive(Debug, Clone, Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub expires_in: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct UserInfoResponse {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    sub: Option<String>,
    #[serde(default)]
    email: Option<String>,
}

pub fn token_expires_at(expires_in: Option<u64>, now_ms: i64) -> i64 {
    now_ms
        .saturating_add((expires_in.unwrap_or(DEFAULT_TOKEN_TTL_SECS) as i64).saturating_mul(1000))
}

pub async fn start_flow(
    flows: FlowRegistry,
    replace_account: Option<String>,
) -> Result<String, AuthError> {
    let cfg = load_oauth_config()?;
    let verifier = random_b64url(32);
    let state = random_b64url(32);
    let challenge = pkce_challenge(&verifier);
    let scope = ANTIGRAVITY_SCOPES.join(" ");
    let authorize_url = format!(
        "{}/o/oauth2/v2/auth?client_id={}&redirect_uri={}&response_type=code&scope={}&access_type=offline&prompt=consent&state={}&code_challenge={}&code_challenge_method=S256",
        oauth_base().trim_end_matches('/'),
        url_encode(&cfg.client_id),
        url_encode(&cfg.redirect_uri),
        url_encode(&scope),
        url_encode(&state),
        url_encode(&challenge),
    );
    let flow_id = flows.create_with_oauth(
        BackendId::Antigravity,
        FlowState::AwaitingCode { authorize_url },
        replace_account,
        Some(OAuthState { verifier, state }),
    );
    Ok(flow_id)
}

pub async fn submit_code(
    client: Client,
    store: Arc<Store>,
    flows: FlowRegistry,
    flow_id: &str,
    raw_input: &str,
) -> Result<String, AuthError> {
    let cfg = load_oauth_config()?;
    let flow = flows
        .get(flow_id)
        .ok_or_else(|| AuthError::Failed("unknown flow id".into()))?;
    if flow.backend != BackendId::Antigravity {
        return Err(AuthError::Failed("flow is not an Antigravity flow".into()));
    }
    let oauth = flow
        .oauth
        .ok_or_else(|| AuthError::Failed("flow missing PKCE state".into()))?;
    let (code, pasted_state) =
        parse_callback_input(raw_input).map_err(|e| AuthError::Failed(e.to_string()))?;
    let Some(st) = pasted_state else {
        return Err(AuthError::Failed(
            "callback URL must include state parameter".into(),
        ));
    };
    if !constant_time_eq(&st, &oauth.state) {
        return Err(AuthError::Failed("OAuth state mismatch".into()));
    }

    let resp = client
        .post(token_url())
        .header(reqwest::header::ACCEPT, "application/json")
        .form(&[
            ("grant_type", "authorization_code"),
            ("client_id", cfg.client_id.as_str()),
            ("client_secret", cfg.client_secret.as_str()),
            ("redirect_uri", cfg.redirect_uri.as_str()),
            ("code", code.as_str()),
            ("code_verifier", oauth.verifier.as_str()),
        ])
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status().as_u16();
        flows.set_state(
            flow_id,
            FlowState::Failed {
                message: format!("token exchange failed (HTTP {status})"),
            },
        );
        return Err(AuthError::Status(status));
    }
    let tokens: TokenResponse = resp.json().await?;
    if tokens.access_token.is_empty() {
        return Err(AuthError::Failed("missing access_token".into()));
    }
    let Some(refresh_token) = tokens.refresh_token.filter(|s| !s.is_empty()) else {
        return Err(AuthError::Failed(
            "Google did not return a refresh_token; retry sign-in".into(),
        ));
    };

    let (email, sub) = fetch_userinfo(&client, &tokens.access_token)
        .await
        .unwrap_or((None, None));
    let (project_id, plan) = discover_project(&client, &tokens.access_token).await;

    let ts = now_ms();
    let expires_at = token_expires_at(tokens.expires_in, ts);
    let label = email.unwrap_or_else(|| "antigravity".to_string());

    let existing = flow
        .replace_account
        .and_then(|id| store.get_account(&id))
        .or_else(|| {
            sub.as_deref().and_then(|s| {
                store.list_accounts().into_iter().find(|a| {
                    a.backend == BackendId::Antigravity && a.account_id.as_deref() == Some(s)
                })
            })
        });

    let account_id = if let Some(mut account) = existing {
        account.refresh_token = Some(refresh_token);
        account.access_token = Some(tokens.access_token);
        account.expires_at = expires_at;
        account.token_refreshed_at = ts;
        account.label = label;
        if sub.is_some() {
            account.account_id = sub;
        }
        if project_id.is_some() {
            account.residency = project_id;
        }
        if plan.is_some() {
            account.plan = plan;
        }
        account.status = AccountStatus::Healthy;
        account.disabled_reason = None;
        account.reset_at = 0;
        account.updated_at = ts;
        let id = account.id.clone();
        store.upsert_account(&account);
        id
    } else {
        let id = crate::models::new_id();
        let account = Account {
            id: id.clone(),
            backend: BackendId::Antigravity,
            label,
            refresh_token: Some(refresh_token),
            access_token: Some(tokens.access_token),
            expires_at,
            token_refreshed_at: ts,
            account_id: sub,
            residency: project_id,
            enterprise_url: None,
            plan,
            status: AccountStatus::Healthy,
            disabled_reason: None,
            reset_at: 0,
            created_at: ts,
            updated_at: ts,
        };
        store.upsert_account(&account);
        id
    };

    flows.set_state(
        flow_id,
        FlowState::Authorized {
            account_id: account_id.clone(),
        },
    );
    Ok(account_id)
}

pub async fn refresh(client: &Client, refresh_token: &str) -> Result<TokenResponse, AuthError> {
    let cfg = load_oauth_config()?;
    let resp = client
        .post(token_url())
        .header(reqwest::header::ACCEPT, "application/json")
        .form(&[
            ("grant_type", "refresh_token"),
            ("client_id", cfg.client_id.as_str()),
            ("client_secret", cfg.client_secret.as_str()),
            ("refresh_token", refresh_token),
        ])
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    let tokens: TokenResponse = resp.json().await?;
    if tokens.access_token.is_empty() {
        return Err(AuthError::Failed(
            "refresh response missing access_token".into(),
        ));
    }
    Ok(tokens)
}

pub async fn fetch_userinfo(
    client: &Client,
    access_token: &str,
) -> Result<(Option<String>, Option<String>), AuthError> {
    let resp = client
        .get(userinfo_url())
        .header(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {access_token}"),
        )
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    let info: UserInfoResponse = resp.json().await?;
    let sub = info.sub.or(info.id).filter(|s| !s.trim().is_empty());
    let email = info.email.filter(|s| !s.trim().is_empty());
    Ok((email, sub))
}

pub async fn discover_project(
    client: &Client,
    access_token: &str,
) -> (Option<String>, Option<String>) {
    let body = json!({
        "metadata": {
            "ideType": "ANTIGRAVITY",
            "platform": "LINUX_AMD64",
            "pluginType": "GEMINI",
        }
    });
    for origin in cloudcode_origins() {
        let url = format!("{origin}/v1internal:loadCodeAssist");
        let Ok(resp) = client
            .post(&url)
            .timeout(Duration::from_secs(15))
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {access_token}"),
            )
            .header(reqwest::header::USER_AGENT, ANTIGRAVITY_USER_AGENT)
            .header(
                "X-Goog-Api-Client",
                "google-cloud-sdk vscode_cloudshelleditor/0.1",
            )
            .header(
                "Client-Metadata",
                r#"{"ideType":"ANTIGRAVITY","platform":"LINUX_AMD64","pluginType":"GEMINI"}"#,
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
        let proj = val
            .get("cloudaicompanionProject")
            .and_then(|v| v.as_str().or_else(|| v.get("id").and_then(Value::as_str)))
            .map(String::from);
        let tier = val
            .get("currentTier")
            .and_then(|t| t.get("id"))
            .and_then(Value::as_str)
            .map(String::from);
        if proj.is_some() || tier.is_some() {
            return (proj, tier);
        }
    }
    (None, None)
}

pub fn default_catalog() -> Vec<ModelInfo> {
    vec![
        ModelInfo {
            id: "claude-opus-5-5-high".into(),
            name: "Claude Opus 5.5 High (Antigravity)".into(),
            context: 200_000,
            input: 200_000,
            output: 64_000,
        },
        ModelInfo {
            id: "claude-opus-5-5-medium".into(),
            name: "Claude Opus 5.5 Medium (Antigravity)".into(),
            context: 200_000,
            input: 200_000,
            output: 64_000,
        },
        ModelInfo {
            id: "claude-opus-5-5-low".into(),
            name: "Claude Opus 5.5 Low (Antigravity)".into(),
            context: 200_000,
            input: 200_000,
            output: 64_000,
        },
        ModelInfo {
            id: "claude-sonnet-5-5-high".into(),
            name: "Claude Sonnet 5.5 High (Antigravity)".into(),
            context: 200_000,
            input: 200_000,
            output: 64_000,
        },
        ModelInfo {
            id: "claude-sonnet-5-5-medium".into(),
            name: "Claude Sonnet 5.5 Medium (Antigravity)".into(),
            context: 200_000,
            input: 200_000,
            output: 64_000,
        },
        ModelInfo {
            id: "claude-sonnet-5-5-low".into(),
            name: "Claude Sonnet 5.5 Low (Antigravity)".into(),
            context: 200_000,
            input: 200_000,
            output: 64_000,
        },
    ]
}

pub(crate) fn parse_retry_delay_ms(
    body_text: &str,
    headers: &HeaderMap,
    default_ms: i64,
    now_ms: i64,
) -> i64 {
    if let Some(ra) = headers
        .get(http::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
    {
        return now_ms.saturating_add(ra.max(1) * 1000);
    }
    if let Ok(val) = serde_json::from_str::<Value>(body_text) {
        if let Some(details) = val
            .get("error")
            .and_then(|e| e.get("details"))
            .and_then(Value::as_array)
        {
            for d in details {
                if let Some(delay) = d
                    .get("retryDelay")
                    .or_else(|| d.get("metadata").and_then(|m| m.get("quotaResetDelay")))
                    .and_then(Value::as_str)
                {
                    if let Some(secs_str) = delay.strip_suffix('s') {
                        if let Ok(secs) = secs_str.parse::<f64>() {
                            return now_ms.saturating_add((secs.ceil() as i64).max(1) * 1000);
                        }
                    }
                }
            }
        }
    }
    now_ms.saturating_add(default_ms)
}

pub struct AntigravityBackend {
    pub cooldown_ms: i64,
}

impl AntigravityBackend {
    pub fn new(cooldown_ms: i64) -> Self {
        Self { cooldown_ms }
    }

    async fn execute(&self, req: CustomRequest<'_>) -> CustomResult {
        if req.endpoint.ends_with("/messages/count_tokens") {
            let approx = (req.body.to_string().len() / 4).max(1);
            return CustomResult::Respond(
                (
                    StatusCode::OK,
                    axum::Json(json!({ "input_tokens": approx })),
                )
                    .into_response(),
            );
        }

        let project_id = match req.account.residency.as_deref().filter(|s| !s.is_empty()) {
            Some(p) => p.to_string(),
            None => discover_project(req.client, req.token)
                .await
                .0
                .unwrap_or_default(),
        };

        let mut turn = match build_cloudcode_request(req.endpoint, req.body, &project_id) {
            Ok(t) => t,
            Err(e) => {
                return CustomResult::Respond(json_error(
                    StatusCode::BAD_REQUEST,
                    &e.to_string(),
                    "invalid_request_error",
                ));
            }
        };

        // Google Search grounding only works on Gemini models; route web_search requests
        // to the account's best Gemini Flash model while preserving the client-facing model name.
        if turn.web_search && !turn.model.to_ascii_lowercase().starts_with("gemini") {
            let search_model =
                search::resolve_search_model(req.client, &req.account.id, req.token, &project_id)
                    .await;
            turn.payload["model"] = Value::String(search_model);
        }

        let origins = cloudcode_origins();
        let mut last_err: Option<(u16, String, HeaderMap)> = None;

        for origin in &origins {
            let url = format!("{origin}/v1internal:streamGenerateContent?alt=sse");
            let resp = match req
                .client
                .post(&url)
                .timeout(Duration::from_secs(180))
                .header(
                    reqwest::header::AUTHORIZATION,
                    format!("Bearer {}", req.token),
                )
                .header(reqwest::header::USER_AGENT, ANTIGRAVITY_USER_AGENT)
                .header(
                    "X-Goog-Api-Client",
                    "google-cloud-sdk vscode_cloudshelleditor/0.1",
                )
                .header("Accept", "text/event-stream")
                .json(&turn.payload)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    last_err = Some((502, e.to_string(), HeaderMap::new()));
                    continue;
                }
            };

            let status = resp.status();
            let headers = resp.headers().clone();
            if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
                return CustomResult::RefreshAndRetry;
            }
            if status == StatusCode::TOO_MANY_REQUESTS {
                let text = resp.text().await.unwrap_or_default();
                let until_ms = parse_retry_delay_ms(&text, &headers, self.cooldown_ms, req.now_ms);
                return CustomResult::Failover {
                    outcome: Outcome::QuotaExhausted { until_ms },
                    status: 429,
                    error_code: Some("rate_limit_exceeded".into()),
                    passthrough: Some(json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "Antigravity quota exhausted",
                        "rate_limit_exceeded",
                    )),
                };
            }
            if !status.is_success() {
                let text = resp.text().await.unwrap_or_default();
                last_err = Some((status.as_u16(), text, headers));
                continue;
            }

            let raw_sse = match resp.text().await {
                Ok(t) => t,
                Err(e) => {
                    last_err = Some((502, e.to_string(), HeaderMap::new()));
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
                    search::merge_grounding_metadata(&mut acc.grounding, parts.grounding);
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

            if !acc.grounding.is_empty() {
                search::resolve_grounding_metadata_urls(&mut acc.grounding).await;
            }

            if turn.stream {
                let sse = render_sse_from_decoded(turn.dialect, &turn.model, &acc);
                return CustomResult::Respond(
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(http::header::CONTENT_TYPE, "text/event-stream")
                        .header(http::header::CACHE_CONTROL, "no-cache")
                        .body(Body::from(sse))
                        .unwrap(),
                );
            }
            let payload = format_non_stream_response(turn.dialect, &turn.model, &acc);
            return CustomResult::Respond((StatusCode::OK, axum::Json(payload)).into_response());
        }

        let (code, msg, _) =
            last_err.unwrap_or((502, "upstream unavailable".into(), HeaderMap::new()));
        CustomResult::Failover {
            outcome: Outcome::Transient,
            status: code,
            error_code: Some("upstream_error".into()),
            passthrough: Some(json_error(
                StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY),
                &format!(
                    "Antigravity upstream error ({code}): {}",
                    &msg[..msg.len().min(300)]
                ),
                "upstream_error",
            )),
        }
    }
}

pub(crate) fn json_error(status: StatusCode, message: &str, code: &str) -> Response {
    (
        status,
        axum::Json(json!({
            "error": {
                "message": message,
                "type": code,
                "code": code,
            }
        })),
    )
        .into_response()
}

impl Backend for AntigravityBackend {
    fn id(&self) -> BackendId {
        BackendId::Antigravity
    }

    fn surfaces(&self) -> &'static [Surface] {
        &[Surface::OpenAI, Surface::Anthropic]
    }

    fn accepts_client(&self, headers: &HeaderMap, body: &Value) -> bool {
        crate::claude::is_claude_code_client(headers, body)
    }

    fn default_cooldown_ms(&self) -> i64 {
        self.cooldown_ms
    }

    fn rewrite_url(&self, path: &str, _account: &Account) -> String {
        format!("{}{path}", cloudcode_origins()[0])
    }

    fn inject_headers(
        &self,
        _account: &Account,
        token: &str,
        _sticky: Option<&str>,
        _body: &Value,
        _client: &HeaderMap,
        headers: &mut HeaderMap,
    ) {
        if let Ok(v) = http::HeaderValue::from_str(&format!("Bearer {token}")) {
            headers.insert(http::header::AUTHORIZATION, v);
        }
    }

    fn execute_custom<'a>(
        &'a self,
        req: CustomRequest<'a>,
    ) -> Option<Pin<Box<dyn Future<Output = CustomResult> + Send + 'a>>> {
        Some(Box::pin(async move { self.execute(req).await }))
    }
}
