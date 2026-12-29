// Native Google Gemini consumer app (RobinService) backend for underclass.
// Protocol and wire format adapted from ShawTim/gemini-app2api (MIT License, Copyright (c) 2026 shawtim).

pub mod media;
pub mod translate;
pub mod transport;
pub mod wire;

use crate::flows::{FlowRegistry, FlowState, OAuthState};
use crate::gemini::media::{MediaError, generate_image, generate_music, generate_video};
use crate::gemini::translate::{
    ParsedToolCall, SplitEvent, ToolCallSplitter, TranslateError, build_chat_completion_json,
    build_responses_json, chat_sse_chunk, normalize_request, responses_sse_event,
    validate_structured_output, verify_model_attribution,
};
use crate::gemini::transport::{
    RPC_DELETE_CONVERSATION, RPC_GET_USAGE_INFO, RPC_GET_USER_STATUS, RPC_PROCESS_QUERY,
    RobinError, robin_origin, robin_stream, robin_unary, upload_media,
};
use crate::gemini::wire::{
    ProcessQueryParams, UploadedAttachment, build_delete_conversation_request,
    build_get_user_status_request, build_process_query_wire, decode_earliest_quota_reset_ms,
    decode_process_query_frame, decode_user_subscription_tier,
};
use crate::models::{Account, AccountStatus, BackendId, ModelInfo, Outcome, Surface, now_ms};
use crate::provider::{Backend, CustomRequest, CustomResult};
use crate::store::Store;
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures::stream;
use http::{HeaderMap, StatusCode};
use rand::RngExt;
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Semaphore, mpsc};

pub const DEFAULT_OAUTH_BASE: &str = "https://accounts.google.com";
pub const DEFAULT_TOKEN_URL: &str = "https://www.googleapis.com/oauth2/v4/token";
pub const DEFAULT_USERINFO_URL: &str = "https://www.googleapis.com/oauth2/v3/userinfo";
pub const DEFAULT_CALLBACK_PORT: u16 = 18765;
pub const FLEXIBLE_API_SCOPE: &str = "https://www.googleapis.com/auth/flexible-api";
pub const USER_AGENT: &str = "node";

/// Minimal Google OAuth scopes needed for Gemini chat, multimodal generation, and identity.
/// Excludes Drive, Calendar, Photos, and Cloud Platform.
pub const MINIMAL_REFRESH_SCOPES: &[&str] = &[
    "openid",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
    "https://www.googleapis.com/auth/assistant",
    "https://www.googleapis.com/auth/client_channel",
    "https://www.googleapis.com/auth/gemini",
    "https://www.googleapis.com/auth/mobile_user_preferences",
];

const DEFAULT_TOKEN_TTL_SECS: u64 = 3600;
const MAX_CONCURRENT_PER_ACCOUNT: usize = 2;

#[derive(Debug, Clone)]
pub struct OAuthClientConfig {
    pub client_id: String,
    pub client_secret: String,
    pub redirect_uri: String,
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error(
        "missing Gemini OAuth configuration: set UNDERCLASS_GEMINI_CLIENT_ID and UNDERCLASS_GEMINI_CLIENT_SECRET"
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
    let client_id = std::env::var("UNDERCLASS_GEMINI_CLIENT_ID")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(AuthError::MissingConfig)?;
    let client_secret = std::env::var("UNDERCLASS_GEMINI_CLIENT_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or(AuthError::MissingConfig)?;
    let port = std::env::var("UNDERCLASS_GEMINI_CALLBACK_PORT")
        .ok()
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(DEFAULT_CALLBACK_PORT);
    Ok(OAuthClientConfig {
        client_id,
        client_secret,
        redirect_uri: format!("http://localhost:{port}"),
    })
}

fn oauth_base() -> String {
    std::env::var("UNDERCLASS_GEMINI_OAUTH_BASE").unwrap_or_else(|_| DEFAULT_OAUTH_BASE.to_string())
}

fn token_url() -> String {
    std::env::var("UNDERCLASS_GEMINI_TOKEN_URL").unwrap_or_else(|_| DEFAULT_TOKEN_URL.to_string())
}

fn userinfo_url() -> String {
    std::env::var("UNDERCLASS_GEMINI_USERINFO_URL")
        .unwrap_or_else(|_| DEFAULT_USERINFO_URL.to_string())
}

fn refresh_scopes_string() -> String {
    if let Ok(custom) = std::env::var("UNDERCLASS_GEMINI_REFRESH_SCOPES") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    MINIMAL_REFRESH_SCOPES.join(" ")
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

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Parse pasted callback input: accepts full localhost URL, query string, or code#state.
pub fn parse_callback_input(raw: &str) -> Result<(String, Option<String>), AuthError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 4096 {
        return Err(AuthError::Failed(
            "empty or oversized callback input".into(),
        ));
    }
    if trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
        || trimmed.contains("code=")
    {
        let query = trimmed
            .split_once('?')
            .map(|(_, q)| q)
            .unwrap_or(trimmed)
            .split('#')
            .next()
            .unwrap_or("");
        let mut code = None;
        let mut state = None;
        let mut error = None;
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                let val = url_decode(v);
                match k {
                    "code" => code = Some(val),
                    "state" => state = Some(val),
                    "error" => error = Some(val),
                    _ => {}
                }
            }
        }
        if let Some(err) = error {
            return Err(AuthError::Failed(format!("Google login declined: {err}")));
        }
        let code = code
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AuthError::Failed("callback URL missing authorization code".into()))?;
        return Ok((code, state.filter(|s| !s.is_empty())));
    }
    if let Some((code, state)) = trimmed.split_once('#') {
        if code.is_empty() {
            return Err(AuthError::Failed("missing authorization code".into()));
        }
        return Ok((
            code.trim().to_string(),
            Some(state.trim().to_string()).filter(|s| !s.is_empty()),
        ));
    }
    Ok((trimmed.to_string(), None))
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
    sub: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    email_verified: Option<bool>,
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
    let authorize_url = format!(
        "{}/o/oauth2/auth?client_id={}&redirect_uri={}&response_type=code&scope={}&access_type=offline&prompt=consent&state={}&code_challenge={}&code_challenge_method=S256",
        oauth_base().trim_end_matches('/'),
        url_encode(&cfg.client_id),
        url_encode(&cfg.redirect_uri),
        url_encode(FLEXIBLE_API_SCOPE),
        url_encode(&state),
        url_encode(&challenge),
    );
    let flow_id = flows.create_with_oauth(
        BackendId::Gemini,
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
    if flow.backend != BackendId::Gemini {
        return Err(AuthError::Failed("flow is not a Gemini flow".into()));
    }
    let oauth = flow
        .oauth
        .ok_or_else(|| AuthError::Failed("flow missing PKCE state".into()))?;
    let (code, pasted_state) = parse_callback_input(raw_input)?;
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
        .header(reqwest::header::USER_AGENT, USER_AGENT)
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

    // Immediately exchange refresh token with minimal scopes to verify and obtain scoped access token.
    let scoped = refresh(&client, &refresh_token)
        .await
        .unwrap_or(TokenResponse {
            access_token: tokens.access_token,
            refresh_token: Some(refresh_token.clone()),
            expires_in: tokens.expires_in,
        });
    let final_refresh = scoped
        .refresh_token
        .filter(|s| !s.is_empty())
        .unwrap_or(refresh_token);

    let (email, sub) = fetch_userinfo(&client, &scoped.access_token)
        .await
        .unwrap_or((None, None));
    let plan = fetch_subscription_tier(&scoped.access_token).await;

    let ts = now_ms();
    let expires_at = token_expires_at(scoped.expires_in, ts);
    let label = email.unwrap_or_else(|| "gemini".to_string());

    let existing =
        flow.replace_account
            .and_then(|id| store.get_account(&id))
            .or_else(|| {
                sub.as_deref().and_then(|s| {
                    store.list_accounts().into_iter().find(|a| {
                        a.backend == BackendId::Gemini && a.account_id.as_deref() == Some(s)
                    })
                })
            });

    let account_id = if let Some(mut account) = existing {
        account.refresh_token = Some(final_refresh);
        account.access_token = Some(scoped.access_token);
        account.expires_at = expires_at;
        account.token_refreshed_at = ts;
        account.label = label;
        if sub.is_some() {
            account.account_id = sub;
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
            backend: BackendId::Gemini,
            label,
            refresh_token: Some(final_refresh),
            access_token: Some(scoped.access_token),
            expires_at,
            token_refreshed_at: ts,
            account_id: sub,
            residency: None,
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
    let scopes = refresh_scopes_string();
    let resp = client
        .post(token_url())
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::USER_AGENT, USER_AGENT)
        .form(&[
            ("grant_type", "refresh_token"),
            ("client_id", cfg.client_id.as_str()),
            ("client_secret", cfg.client_secret.as_str()),
            ("refresh_token", refresh_token),
            ("scope", scopes.as_str()),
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
        .header(reqwest::header::USER_AGENT, USER_AGENT)
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    let info: UserInfoResponse = resp.json().await?;
    let email = if info.email_verified == Some(false) {
        None
    } else {
        info.email.filter(|s| !s.trim().is_empty())
    };
    Ok((email, info.sub.filter(|s| !s.trim().is_empty())))
}

pub async fn fetch_subscription_tier(access_token: &str) -> Option<String> {
    let origin = robin_origin();
    let req = build_get_user_status_request();
    let resp = robin_unary(
        &origin,
        access_token,
        RPC_GET_USER_STATUS,
        &req,
        Duration::from_secs(10),
    )
    .await
    .ok()?;
    decode_user_subscription_tier(&resp).map(String::from)
}

pub async fn fetch_earliest_quota_reset_ms(access_token: &str, now_ms: i64) -> Option<i64> {
    let origin = robin_origin();
    let resp = robin_unary(
        &origin,
        access_token,
        RPC_GET_USAGE_INFO,
        &[],
        Duration::from_secs(5),
    )
    .await
    .ok()?;
    decode_earliest_quota_reset_ms(&resp, now_ms)
}

pub fn default_catalog() -> Vec<ModelInfo> {
    vec![
        ModelInfo {
            id: "gemini-neon".into(),
            name: "Gemini Neon".into(),
            context: 256_000,
            input: 256_000,
            output: 16_384,
        },
        ModelInfo {
            id: "gemini-carbon".into(),
            name: "Gemini Carbon".into(),
            context: 256_000,
            input: 256_000,
            output: 16_384,
        },
        ModelInfo {
            id: "gemini-helium".into(),
            name: "Gemini Helium".into(),
            context: 256_000,
            input: 256_000,
            output: 16_384,
        },
        ModelInfo {
            id: "gemini-auto".into(),
            name: "Gemini Auto".into(),
            context: 128_000,
            input: 128_000,
            output: 65_536,
        },
    ]
}

pub struct GeminiBackend {
    pub cooldown_ms: i64,
    semaphores: Mutex<HashMap<String, Arc<Semaphore>>>,
    instance_ids: Mutex<HashMap<String, String>>,
}

impl GeminiBackend {
    pub fn new(cooldown_ms: i64) -> Self {
        Self {
            cooldown_ms,
            semaphores: Mutex::new(HashMap::new()),
            instance_ids: Mutex::new(HashMap::new()),
        }
    }

    fn semaphore_for(&self, account_id: &str) -> Arc<Semaphore> {
        self.semaphores
            .lock()
            .unwrap()
            .entry(account_id.to_string())
            .or_insert_with(|| Arc::new(Semaphore::new(MAX_CONCURRENT_PER_ACCOUNT)))
            .clone()
    }

    fn instance_id_for(&self, account_id: &str) -> String {
        self.instance_ids
            .lock()
            .unwrap()
            .entry(account_id.to_string())
            .or_insert_with(|| uuid::Uuid::new_v4().to_string())
            .clone()
    }

    async fn map_robin_error(&self, err: RobinError, token: &str, now_ms: i64) -> CustomResult {
        match err {
            RobinError::AuthRejected {
                http: Some(401), ..
            }
            | RobinError::AuthRejected { grpc: Some(16), .. } => CustomResult::RefreshAndRetry,
            RobinError::AuthRejected { .. } => CustomResult::RefreshAndRetry,
            RobinError::RateLimited => {
                let until_ms = fetch_earliest_quota_reset_ms(token, now_ms)
                    .await
                    .unwrap_or_else(|| now_ms.saturating_add(self.cooldown_ms));
                CustomResult::Failover {
                    outcome: Outcome::QuotaExhausted { until_ms },
                    status: 429,
                    error_code: Some("rate_limit_exceeded".into()),
                    passthrough: Some(json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "Gemini quota exhausted",
                        "rate_limit_exceeded",
                    )),
                }
            }
            RobinError::Precondition(msg) => CustomResult::Respond(json_error(
                StatusCode::PRECONDITION_FAILED,
                &format!("Gemini account precondition required (check History/ToS): {msg}"),
                "precondition_required",
            )),
            RobinError::Timeout => CustomResult::Failover {
                outcome: Outcome::Transient,
                status: 504,
                error_code: Some("upstream_timeout".into()),
                passthrough: Some(json_error(
                    StatusCode::GATEWAY_TIMEOUT,
                    "Gemini upstream timed out",
                    "upstream_timeout",
                )),
            },
            other => CustomResult::Failover {
                outcome: Outcome::Transient,
                status: 502,
                error_code: Some("upstream_error".into()),
                passthrough: Some(json_error(
                    StatusCode::BAD_GATEWAY,
                    &format!("Gemini upstream error: {other}"),
                    "upstream_error",
                )),
            },
        }
    }

    async fn execute_media(&self, req: CustomRequest<'_>) -> CustomResult {
        let sem = self.semaphore_for(&req.account.id);
        let Ok(_permit) = tokio::time::timeout(Duration::from_secs(5), sem.acquire_owned()).await
        else {
            return CustomResult::Failover {
                outcome: Outcome::Transient,
                status: 429,
                error_code: Some("account_busy".into()),
                passthrough: Some(json_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Gemini account concurrency limit reached",
                    "account_busy",
                )),
            };
        };
        let instance_id = self.instance_id_for(&req.account.id);
        let res = if req.endpoint.ends_with("/images/generations") {
            generate_image(req.client, req.token, req.body, &instance_id).await
        } else if req.endpoint.ends_with("/music/generations") {
            generate_music(req.token, req.body, &instance_id).await
        } else {
            generate_video(req.client, req.token, req.body, &instance_id).await
        };
        match res {
            Ok(media) => {
                let mut resp = (media.status, axum::Json(media.body)).into_response();
                for (k, v) in media.headers {
                    if let Some(name) = k {
                        resp.headers_mut().insert(name, v);
                    }
                }
                CustomResult::Respond(resp)
            }
            Err(MediaError::BadRequest(msg)) => CustomResult::Respond(json_error(
                StatusCode::BAD_REQUEST,
                &msg,
                "invalid_request_error",
            )),
            Err(MediaError::Robin(err)) => self.map_robin_error(err, req.token, req.now_ms).await,
            Err(MediaError::GenerationFailed(msg)) => CustomResult::Respond(json_error(
                StatusCode::BAD_GATEWAY,
                &msg,
                "generation_failed",
            )),
        }
    }

    async fn execute_chat_or_responses(&self, req: CustomRequest<'_>) -> CustomResult {
        let is_responses = req.endpoint.ends_with("/responses");
        let turn = match normalize_request(req.body, is_responses) {
            Ok(t) => t,
            Err(TranslateError::BadRequest(msg)) => {
                return CustomResult::Respond(json_error(
                    StatusCode::BAD_REQUEST,
                    &msg,
                    "invalid_request_error",
                ));
            }
            Err(TranslateError::Unprocessable(msg)) => {
                return CustomResult::Respond(json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    &msg,
                    "invalid_request_error",
                ));
            }
            Err(TranslateError::UpstreamProtocol(msg)) => {
                return CustomResult::Respond(json_error(
                    StatusCode::BAD_GATEWAY,
                    &msg,
                    "upstream_protocol_error",
                ));
            }
        };

        let sem = self.semaphore_for(&req.account.id);
        let permit = match tokio::time::timeout(Duration::from_secs(5), sem.acquire_owned()).await {
            Ok(Ok(p)) => p,
            _ => {
                return CustomResult::Failover {
                    outcome: Outcome::Transient,
                    status: 429,
                    error_code: Some("account_busy".into()),
                    passthrough: Some(json_error(
                        StatusCode::TOO_MANY_REQUESTS,
                        "Gemini account concurrency limit reached",
                        "account_busy",
                    )),
                };
            }
        };

        // Upload inline attachments (images, PDFs, audio, video)
        let mut uploaded: Vec<UploadedAttachment> = Vec::with_capacity(turn.attachments.len());
        for att in &turn.attachments {
            match upload_media(req.client, req.token, &att.mime_type, &att.data).await {
                Ok(blob_id) => uploaded.push(UploadedAttachment {
                    blob_id,
                    mime_type: att.mime_type.clone(),
                }),
                Err(err) => {
                    drop(permit);
                    return self.map_robin_error(err, req.token, req.now_ms).await;
                }
            }
        }

        let instance_id = self.instance_id_for(&req.account.id);
        let wire = build_process_query_wire(&ProcessQueryParams {
            user_text: &turn.prompt,
            // Never populate protobuf field 29 (systemText) on RobinService chat turns:
            // Google silently downgrades neon/carbon/helium to "Used Legacy model" when
            // field 29 is set. System instructions are already folded into turn.prompt.
            system_text: None,
            attachments: &uploaded,
            mode_category: turn.model.mode_category,
            thinking_level: turn.thinking_level,
            smart_model_selection: turn.model.smart_selection,
            temporary_chat: turn.model.temporary_chat,
            allow_native_tools: false,
            image_generation: false,
            music_generation: false,
            video_generation: false,
            video_aspect_ratio: None,
            video_format: None,
            client_instance_id: &instance_id,
        });

        let origin = robin_origin();
        let mut rx = match robin_stream(
            &origin,
            req.token,
            RPC_PROCESS_QUERY,
            wire,
            Duration::from_secs(180),
        )
        .await
        {
            Ok(rx) => rx,
            Err(err) => {
                drop(permit);
                return self.map_robin_error(err, req.token, req.now_ms).await;
            }
        };

        // Non-streaming or structured-output turns buffer the full response before replying.
        let must_buffer = !turn.stream || turn.structured_output.is_some();
        let mut cumulative = String::new();
        let mut conversation_id: Option<String> = None;
        let mut splitter = ToolCallSplitter::new(
            &turn.tools,
            turn.tool_choice.clone(),
            turn.parallel_tool_calls,
        );

        let resp_id = if turn.is_responses_api {
            format!("resp_{}", &uuid::Uuid::new_v4().simple().to_string()[..16])
        } else {
            format!(
                "chatcmpl-{}",
                &uuid::Uuid::new_v4().simple().to_string()[..16]
            )
        };
        let created = chrono::Utc::now().timestamp();
        let model_id = turn.model.id.to_string();

        if must_buffer {
            let mut final_text = String::new();
            let mut tool_calls: Vec<ParsedToolCall> = Vec::new();
            let mut completed = false;

            while let Some(frame_res) = rx.recv().await {
                let frame = match frame_res {
                    Ok(f) => f,
                    Err(err) => {
                        spawn_cleanup(
                            &origin,
                            req.token,
                            conversation_id.take(),
                            turn.model.temporary_chat,
                        );
                        drop(permit);
                        return self.map_robin_error(err, req.token, req.now_ms).await;
                    }
                };
                let decoded = match decode_process_query_frame(&frame) {
                    Ok(Some(d)) => d,
                    Ok(None) => continue,
                    Err(e) => {
                        spawn_cleanup(
                            &origin,
                            req.token,
                            conversation_id.take(),
                            turn.model.temporary_chat,
                        );
                        drop(permit);
                        return self
                            .map_robin_error(RobinError::Wire(e), req.token, req.now_ms)
                            .await;
                    }
                };
                if decoded.conversation_id.is_some() {
                    conversation_id = decoded.conversation_id;
                }
                if let Err(TranslateError::UpstreamProtocol(reason)) = verify_model_attribution(
                    turn.model,
                    decoded.resolved_mode,
                    decoded.attribution.as_deref(),
                    decoded.downgrade_reason,
                ) {
                    spawn_cleanup(
                        &origin,
                        req.token,
                        conversation_id.take(),
                        turn.model.temporary_chat,
                    );
                    drop(permit);
                    return self
                        .map_downgrade_error(&reason, req.token, req.now_ms)
                        .await;
                }
                if let Some(full) = decoded.text {
                    let delta = compute_delta(&mut cumulative, &full);
                    if !delta.is_empty() {
                        match splitter.push(&delta) {
                            Ok(evs) => {
                                for ev in evs {
                                    match ev {
                                        SplitEvent::Text(t) => final_text.push_str(&t),
                                        SplitEvent::ToolCall(c) => tool_calls.push(c),
                                    }
                                }
                            }
                            Err(TranslateError::UpstreamProtocol(msg)) => {
                                spawn_cleanup(
                                    &origin,
                                    req.token,
                                    conversation_id.take(),
                                    turn.model.temporary_chat,
                                );
                                drop(permit);
                                return CustomResult::Respond(json_error(
                                    StatusCode::BAD_GATEWAY,
                                    &msg,
                                    "tool_protocol_error",
                                ));
                            }
                            Err(_) => {}
                        }
                    }
                }
                if decoded.completed {
                    completed = true;
                }
            }
            spawn_cleanup(
                &origin,
                req.token,
                conversation_id.take(),
                turn.model.temporary_chat,
            );
            drop(permit);

            match splitter.finish() {
                Ok(evs) => {
                    for ev in evs {
                        match ev {
                            SplitEvent::Text(t) => final_text.push_str(&t),
                            SplitEvent::ToolCall(c) => tool_calls.push(c),
                        }
                    }
                }
                Err(TranslateError::UpstreamProtocol(msg)) => {
                    return CustomResult::Respond(json_error(
                        StatusCode::BAD_GATEWAY,
                        &msg,
                        "tool_protocol_error",
                    ));
                }
                Err(_) => {}
            }

            if !completed && final_text.is_empty() && tool_calls.is_empty() {
                return CustomResult::Failover {
                    outcome: Outcome::Transient,
                    status: 502,
                    error_code: Some("generation_failed".into()),
                    passthrough: Some(json_error(
                        StatusCode::BAD_GATEWAY,
                        "Gemini returned empty incomplete turn",
                        "generation_failed",
                    )),
                };
            }

            if tool_calls.is_empty() {
                if let Some(so) = &turn.structured_output {
                    match validate_structured_output(&final_text, so) {
                        Ok(valid) => final_text = valid,
                        Err(TranslateError::UpstreamProtocol(msg)) => {
                            return CustomResult::Respond(json_error(
                                StatusCode::BAD_GATEWAY,
                                &msg,
                                "structured_output_invalid",
                            ));
                        }
                        Err(_) => {}
                    }
                }
            }

            if !turn.stream {
                let payload = if turn.is_responses_api {
                    build_responses_json(&resp_id, created, &model_id, &final_text, &tool_calls)
                } else {
                    build_chat_completion_json(
                        &resp_id,
                        created,
                        &model_id,
                        &final_text,
                        &tool_calls,
                    )
                };
                return CustomResult::Respond(
                    (StatusCode::OK, axum::Json(payload)).into_response(),
                );
            }

            // Stream the buffered structured-output response as SSE.
            let sse = render_buffered_sse(
                turn.is_responses_api,
                &resp_id,
                created,
                &model_id,
                &final_text,
                &tool_calls,
            );
            return CustomResult::Respond(
                Response::builder()
                    .status(StatusCode::OK)
                    .header(http::header::CONTENT_TYPE, "text/event-stream")
                    .header(http::header::CACHE_CONTROL, "no-cache")
                    .body(Body::from(sse))
                    .unwrap(),
            );
        }

        // True streaming path: hold until first output event (or terminal frame) so pre-output
        // errors/quota downgrades fail over cleanly before any byte is sent to the client.
        let mut initial_events: Vec<SplitEvent> = Vec::new();
        let mut stream_done = false;
        while initial_events.is_empty() {
            let Some(frame_res) = rx.recv().await else {
                stream_done = true;
                break;
            };
            let frame = match frame_res {
                Ok(f) => f,
                Err(err) => {
                    spawn_cleanup(
                        &origin,
                        req.token,
                        conversation_id.take(),
                        turn.model.temporary_chat,
                    );
                    drop(permit);
                    return self.map_robin_error(err, req.token, req.now_ms).await;
                }
            };
            let decoded = match decode_process_query_frame(&frame) {
                Ok(Some(d)) => d,
                Ok(None) => continue,
                Err(e) => {
                    spawn_cleanup(
                        &origin,
                        req.token,
                        conversation_id.take(),
                        turn.model.temporary_chat,
                    );
                    drop(permit);
                    return self
                        .map_robin_error(RobinError::Wire(e), req.token, req.now_ms)
                        .await;
                }
            };
            if decoded.conversation_id.is_some() {
                conversation_id = decoded.conversation_id;
            }
            if let Err(TranslateError::UpstreamProtocol(reason)) = verify_model_attribution(
                turn.model,
                decoded.resolved_mode,
                decoded.attribution.as_deref(),
                decoded.downgrade_reason,
            ) {
                spawn_cleanup(
                    &origin,
                    req.token,
                    conversation_id.take(),
                    turn.model.temporary_chat,
                );
                drop(permit);
                return self
                    .map_downgrade_error(&reason, req.token, req.now_ms)
                    .await;
            }
            if let Some(full) = decoded.text {
                let delta = compute_delta(&mut cumulative, &full);
                if !delta.is_empty() {
                    if let Ok(evs) = splitter.push(&delta) {
                        initial_events.extend(evs);
                    }
                }
            }
            if decoded.completed {
                stream_done = true;
                if let Ok(evs) = splitter.finish() {
                    initial_events.extend(evs);
                }
                break;
            }
        }

        if stream_done && initial_events.is_empty() {
            if let Ok(evs) = splitter.finish() {
                initial_events.extend(evs);
            }
        }
        if stream_done && initial_events.is_empty() {
            spawn_cleanup(
                &origin,
                req.token,
                conversation_id.take(),
                turn.model.temporary_chat,
            );
            drop(permit);
            return CustomResult::Failover {
                outcome: Outcome::Transient,
                status: 502,
                error_code: Some("generation_failed".into()),
                passthrough: Some(json_error(
                    StatusCode::BAD_GATEWAY,
                    "Gemini stream ended without output",
                    "generation_failed",
                )),
            };
        }

        let (tx, out_rx) = mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(64);
        let token_owned = req.token.to_string();
        let temp_chat = turn.model.temporary_chat;
        let is_resp = turn.is_responses_api;
        let spec = turn.model;

        tokio::spawn(async move {
            let _permit_guard = permit;
            let mut full_text = String::new();
            let mut all_calls: Vec<ParsedToolCall> = Vec::new();
            let mut call_index = 0usize;
            let mut started_msg = false;

            if is_resp {
                let _ = tx
                    .send(Ok(bytes::Bytes::from(responses_sse_event(
                        "response.created",
                        &json!({
                            "type": "response.created",
                            "response": {
                                "id": resp_id,
                                "object": "response",
                                "created_at": created,
                                "status": "in_progress",
                                "model": model_id,
                                "output": [],
                            }
                        }),
                    ))))
                    .await;
            } else {
                let _ = tx
                    .send(Ok(bytes::Bytes::from(chat_sse_chunk(
                        &resp_id,
                        created,
                        &model_id,
                        json!({"role": "assistant", "content": ""}),
                        None,
                    ))))
                    .await;
            }

            let emit_event = |ev: SplitEvent,
                              full_text: &mut String,
                              all_calls: &mut Vec<ParsedToolCall>,
                              call_index: &mut usize,
                              started_msg: &mut bool|
             -> Vec<String> {
                let mut chunks = Vec::new();
                match ev {
                    SplitEvent::Text(t) => {
                        full_text.push_str(&t);
                        if is_resp {
                            if !*started_msg {
                                *started_msg = true;
                                chunks.push(responses_sse_event(
                                    "response.output_item.added",
                                    &json!({
                                        "type": "response.output_item.added",
                                        "output_index": 0,
                                        "item": {
                                            "id": format!("msg_{resp_id}"),
                                            "type": "message",
                                            "status": "in_progress",
                                            "role": "assistant",
                                            "content": [],
                                        }
                                    }),
                                ));
                            }
                            chunks.push(responses_sse_event(
                                "response.output_text.delta",
                                &json!({
                                    "type": "response.output_text.delta",
                                    "item_id": format!("msg_{resp_id}"),
                                    "output_index": 0,
                                    "content_index": 0,
                                    "delta": t,
                                }),
                            ));
                        } else {
                            chunks.push(chat_sse_chunk(
                                &resp_id,
                                created,
                                &model_id,
                                json!({"content": t}),
                                None,
                            ));
                        }
                    }
                    SplitEvent::ToolCall(c) => {
                        let idx = *call_index;
                        *call_index += 1;
                        if is_resp {
                            let out_idx = if *started_msg { idx + 1 } else { idx };
                            chunks.push(responses_sse_event(
                                "response.output_item.added",
                                &json!({
                                    "type": "response.output_item.added",
                                    "output_index": out_idx,
                                    "item": {
                                        "id": format!("fc_{}", c.id),
                                        "type": "function_call",
                                        "status": "in_progress",
                                        "call_id": c.id,
                                        "name": c.name,
                                        "arguments": "",
                                    }
                                }),
                            ));
                            chunks.push(responses_sse_event(
                                "response.function_call_arguments.done",
                                &json!({
                                    "type": "response.function_call_arguments.done",
                                    "item_id": format!("fc_{}", c.id),
                                    "output_index": out_idx,
                                    "arguments": c.arguments,
                                }),
                            ));
                            chunks.push(responses_sse_event(
                                "response.output_item.done",
                                &json!({
                                    "type": "response.output_item.done",
                                    "output_index": out_idx,
                                    "item": {
                                        "id": format!("fc_{}", c.id),
                                        "type": "function_call",
                                        "status": "completed",
                                        "call_id": c.id,
                                        "name": c.name,
                                        "arguments": c.arguments,
                                    }
                                }),
                            ));
                        } else {
                            chunks.push(chat_sse_chunk(
                                &resp_id,
                                created,
                                &model_id,
                                json!({
                                    "tool_calls": [{
                                        "index": idx,
                                        "id": c.id,
                                        "type": "function",
                                        "function": {
                                            "name": c.name,
                                            "arguments": c.arguments,
                                        }
                                    }]
                                }),
                                None,
                            ));
                        }
                        all_calls.push(c);
                    }
                }
                chunks
            };

            for ev in initial_events {
                for chunk in emit_event(
                    ev,
                    &mut full_text,
                    &mut all_calls,
                    &mut call_index,
                    &mut started_msg,
                ) {
                    if tx.send(Ok(bytes::Bytes::from(chunk))).await.is_err() {
                        spawn_cleanup(&origin, &token_owned, conversation_id.take(), temp_chat);
                        return;
                    }
                }
            }

            if !stream_done {
                while let Some(frame_res) = rx.recv().await {
                    let Ok(frame) = frame_res else { break };
                    let Ok(Some(decoded)) = decode_process_query_frame(&frame) else {
                        continue;
                    };
                    if decoded.conversation_id.is_some() {
                        conversation_id = decoded.conversation_id;
                    }
                    if verify_model_attribution(
                        spec,
                        decoded.resolved_mode,
                        decoded.attribution.as_deref(),
                        decoded.downgrade_reason,
                    )
                    .is_err()
                    {
                        break;
                    }
                    if let Some(full) = decoded.text {
                        let delta = compute_delta(&mut cumulative, &full);
                        if !delta.is_empty() {
                            if let Ok(evs) = splitter.push(&delta) {
                                for ev in evs {
                                    for chunk in emit_event(
                                        ev,
                                        &mut full_text,
                                        &mut all_calls,
                                        &mut call_index,
                                        &mut started_msg,
                                    ) {
                                        if tx.send(Ok(bytes::Bytes::from(chunk))).await.is_err() {
                                            spawn_cleanup(
                                                &origin,
                                                &token_owned,
                                                conversation_id.take(),
                                                temp_chat,
                                            );
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if decoded.completed {
                        break;
                    }
                }
                if let Ok(evs) = splitter.finish() {
                    for ev in evs {
                        for chunk in emit_event(
                            ev,
                            &mut full_text,
                            &mut all_calls,
                            &mut call_index,
                            &mut started_msg,
                        ) {
                            let _ = tx.send(Ok(bytes::Bytes::from(chunk))).await;
                        }
                    }
                }
            }

            // Final terminal SSE event
            if is_resp {
                let completed_obj =
                    build_responses_json(&resp_id, created, &model_id, &full_text, &all_calls);
                let _ = tx
                    .send(Ok(bytes::Bytes::from(responses_sse_event(
                        "response.completed",
                        &json!({
                            "type": "response.completed",
                            "response": completed_obj,
                        }),
                    ))))
                    .await;
            } else {
                let finish = if all_calls.is_empty() {
                    "stop"
                } else {
                    "tool_calls"
                };
                let _ = tx
                    .send(Ok(bytes::Bytes::from(chat_sse_chunk(
                        &resp_id,
                        created,
                        &model_id,
                        json!({}),
                        Some(finish),
                    ))))
                    .await;
                let _ = tx.send(Ok(bytes::Bytes::from("data: [DONE]\n\n"))).await;
            }

            spawn_cleanup(&origin, &token_owned, conversation_id.take(), temp_chat);
        });

        let body = Body::from_stream(stream::unfold(out_rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        }));
        CustomResult::Respond(
            Response::builder()
                .status(StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "text/event-stream")
                .header(http::header::CACHE_CONTROL, "no-cache")
                .body(body)
                .unwrap(),
        )
    }

    async fn map_downgrade_error(&self, reason: &str, token: &str, now_ms: i64) -> CustomResult {
        if let Some(code_str) = reason.strip_prefix("quota_downgrade:") {
            let until_ms = fetch_earliest_quota_reset_ms(token, now_ms)
                .await
                .unwrap_or_else(|| now_ms.saturating_add(self.cooldown_ms));
            let outcome = if code_str == "3" {
                Outcome::ModelQuotaExhausted { until_ms }
            } else {
                Outcome::QuotaExhausted { until_ms }
            };
            return CustomResult::Failover {
                outcome,
                status: 429,
                error_code: Some("rate_limit_exceeded".into()),
                passthrough: Some(json_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Gemini model quota exhausted",
                    "rate_limit_exceeded",
                )),
            };
        }
        CustomResult::Failover {
            outcome: Outcome::Transient,
            status: 502,
            error_code: Some("model_downgrade_rejected".into()),
            passthrough: Some(json_error(
                StatusCode::BAD_GATEWAY,
                &format!("Gemini model attribution failed: {reason}"),
                "model_downgrade_rejected",
            )),
        }
    }
}

fn compute_delta(cumulative: &mut String, snapshot: &str) -> String {
    if snapshot.len() >= cumulative.len() && snapshot.starts_with(cumulative.as_str()) {
        let delta = snapshot[cumulative.len()..].to_string();
        cumulative.push_str(&delta);
        delta
    } else if cumulative.is_empty() {
        *cumulative = snapshot.to_string();
        snapshot.to_string()
    } else {
        String::new()
    }
}

fn spawn_cleanup(origin: &str, token: &str, conversation_id: Option<String>, temporary_chat: bool) {
    if temporary_chat {
        return;
    }
    let Some(cid) = conversation_id.filter(|s| !s.is_empty()) else {
        return;
    };
    let origin = origin.to_string();
    let token = token.to_string();
    tokio::spawn(async move {
        let req = build_delete_conversation_request(&cid);
        let _ = robin_unary(
            &origin,
            &token,
            RPC_DELETE_CONVERSATION,
            &req,
            Duration::from_secs(5),
        )
        .await;
    });
}

fn render_buffered_sse(
    is_responses: bool,
    resp_id: &str,
    created: i64,
    model_id: &str,
    text: &str,
    calls: &[ParsedToolCall],
) -> String {
    let mut out = String::new();
    if is_responses {
        out.push_str(&responses_sse_event(
            "response.created",
            &json!({
                "type": "response.created",
                "response": {
                    "id": resp_id,
                    "object": "response",
                    "created_at": created,
                    "status": "in_progress",
                    "model": model_id,
                    "output": [],
                }
            }),
        ));
        if !text.is_empty() {
            out.push_str(&responses_sse_event(
                "response.output_text.delta",
                &json!({
                    "type": "response.output_text.delta",
                    "item_id": format!("msg_{resp_id}"),
                    "output_index": 0,
                    "content_index": 0,
                    "delta": text,
                }),
            ));
        }
        let completed = build_responses_json(resp_id, created, model_id, text, calls);
        out.push_str(&responses_sse_event(
            "response.completed",
            &json!({
                "type": "response.completed",
                "response": completed,
            }),
        ));
    } else {
        out.push_str(&chat_sse_chunk(
            resp_id,
            created,
            model_id,
            json!({"role": "assistant", "content": text}),
            None,
        ));
        let finish = if calls.is_empty() {
            "stop"
        } else {
            "tool_calls"
        };
        out.push_str(&chat_sse_chunk(
            resp_id,
            created,
            model_id,
            json!({}),
            Some(finish),
        ));
        out.push_str("data: [DONE]\n\n");
    }
    out
}

fn json_error(status: StatusCode, message: &str, code: &str) -> Response {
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

impl Backend for GeminiBackend {
    fn id(&self) -> BackendId {
        BackendId::Gemini
    }

    fn surfaces(&self) -> &'static [Surface] {
        &[Surface::OpenAI]
    }

    fn default_cooldown_ms(&self) -> i64 {
        self.cooldown_ms
    }

    fn rewrite_url(&self, path: &str, _account: &Account) -> String {
        format!("{}{path}", robin_origin().trim_end_matches('/'))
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
        Some(Box::pin(async move {
            if req.endpoint.ends_with("/images/generations")
                || req.endpoint.ends_with("/music/generations")
                || req.endpoint.ends_with("/videos/generations")
            {
                self.execute_media(req).await
            } else {
                self.execute_chat_or_responses(req).await
            }
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_callback_input_handles_full_url_query_and_hash() {
        let (c1, s1) =
            parse_callback_input("http://localhost:18765/?state=abc123&code=4%2F0AXcode&scope=x")
                .unwrap();
        assert_eq!(c1, "4/0AXcode");
        assert_eq!(s1.as_deref(), Some("abc123"));

        let (c2, s2) = parse_callback_input("code_xyz#state_999").unwrap();
        assert_eq!(c2, "code_xyz");
        assert_eq!(s2.as_deref(), Some("state_999"));
    }

    #[test]
    fn minimal_scopes_exclude_drive_calendar_photos_and_cloud() {
        for s in MINIMAL_REFRESH_SCOPES {
            assert!(!s.contains("drive"));
            assert!(!s.contains("calendar"));
            assert!(!s.contains("photos"));
            assert!(!s.contains("cloud-platform"));
        }
    }
}
