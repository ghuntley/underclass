use crate::flows::{FlowRegistry, FlowState};
use crate::jwt;
use crate::models::{Account, AccountStatus, BackendId, ModelInfo, Outcome, Surface, now_ms};
use crate::provider::Backend;
use crate::store::Store;
use http::HeaderMap;
use reqwest::Client;
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

/// Public Grok-CLI OAuth client (shared with OpenCode, Hermes Agent, and shunt).
pub const CLIENT_ID: &str = "b1a00492-073a-47ea-816f-4c329264a828";
pub const ISSUER: &str = "https://auth.x.ai";
pub const DEVICE_AUTHORIZATION_PATH: &str = "/oauth2/device/code";
pub const TOKEN_PATH: &str = "/oauth2/token";
pub const DEVICE_CODE_GRANT_TYPE: &str = "urn:ietf:params:oauth:grant-type:device_code";
pub const SCOPE: &str = "openid profile email offline_access grok-cli:access api:access conversations:read conversations:write";
pub const GROK_ENDPOINT: &str = "https://cli-chat-proxy.grok.com/v1/responses";
pub const GROK_TOKEN_AUTH: &str = "xai-grok-cli";
pub const GROK_CLIENT_IDENTIFIER: &str = "grok-shell";
pub const GROK_CLIENT_VERSION: &str = "1.0.46";
pub const USER_AGENT: &str = concat!(
    "opencode/",
    env!("CARGO_PKG_VERSION"),
    " (underclass-pool-proxy)"
);

const DEFAULT_DEVICE_INTERVAL_SECS: u64 = 5;
const MAX_DEVICE_INTERVAL_SECS: u64 = 30;
const SLOW_DOWN_INCREMENT_SECS: u64 = 5;
const DEFAULT_DEVICE_EXPIRES_SECS: u64 = 300;
const DEFAULT_TOKEN_TTL_SECS: u64 = 3600;

pub fn grok_endpoint() -> String {
    std::env::var("UNDERCLASS_GROK_UPSTREAM").unwrap_or_else(|_| GROK_ENDPOINT.to_string())
}

fn issuer_url() -> String {
    std::env::var("UNDERCLASS_GROK_ISSUER").unwrap_or_else(|_| ISSUER.to_string())
}

#[derive(Debug, Deserialize)]
pub struct DeviceCodeInit {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    #[serde(default)]
    pub verification_uri_complete: Option<String>,
    #[serde(default)]
    pub expires_in: Option<u64>,
    #[serde(default)]
    pub interval: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TokenResponse {
    pub access_token: String,
    #[serde(default)]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub id_token: Option<String>,
    #[serde(default)]
    pub expires_in: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DeviceTokenError {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    error_description: Option<String>,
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

enum PollResult {
    Pending,
    SlowDown,
    Tokens(TokenResponse),
    Terminal(String),
}

async fn init_device_code(client: &Client) -> Result<DeviceCodeInit, AuthError> {
    let url = format!(
        "{}{DEVICE_AUTHORIZATION_PATH}",
        issuer_url().trim_end_matches('/')
    );
    let resp = client
        .post(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::USER_AGENT, USER_AGENT)
        .form(&[
            ("client_id", CLIENT_ID),
            ("scope", SCOPE),
            ("referrer", "opencode"),
        ])
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(AuthError::Status(resp.status().as_u16()));
    }
    let init: DeviceCodeInit = resp.json().await?;
    if init.device_code.is_empty() || init.user_code.is_empty() || init.verification_uri.is_empty()
    {
        return Err(AuthError::Failed(
            "device code response missing required fields".into(),
        ));
    }
    Ok(init)
}

async fn poll_device_token(client: &Client, device_code: &str) -> Result<PollResult, AuthError> {
    let url = format!("{}{TOKEN_PATH}", issuer_url().trim_end_matches('/'));
    let resp = client
        .post(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::USER_AGENT, USER_AGENT)
        .form(&[
            ("grant_type", DEVICE_CODE_GRANT_TYPE),
            ("client_id", CLIENT_ID),
            ("device_code", device_code),
        ])
        .send()
        .await?;
    let status = resp.status();
    if status.is_success() {
        let tokens: TokenResponse = resp.json().await?;
        if tokens.access_token.is_empty() {
            return Ok(PollResult::Terminal(
                "token response missing access_token".into(),
            ));
        }
        if tokens.refresh_token.as_deref().is_none_or(|s| s.is_empty()) {
            return Ok(PollResult::Terminal(
                "token response missing refresh_token".into(),
            ));
        }
        return Ok(PollResult::Tokens(tokens));
    }
    let err_body = resp.json::<DeviceTokenError>().await.ok();
    let code = err_body.as_ref().and_then(|b| b.error.as_deref());
    match code {
        Some("authorization_pending") => Ok(PollResult::Pending),
        Some("slow_down") => Ok(PollResult::SlowDown),
        Some("expired_token") => Ok(PollResult::Terminal("device code expired".into())),
        Some("access_denied" | "authorization_denied") => {
            Ok(PollResult::Terminal("authorization denied".into()))
        }
        Some(other) => {
            let desc = err_body
                .as_ref()
                .and_then(|b| b.error_description.as_deref())
                .filter(|s| !s.is_empty());
            let msg = match desc {
                Some(d) => format!("{other}: {d}"),
                None => other.to_string(),
            };
            Ok(PollResult::Terminal(msg))
        }
        None => Ok(PollResult::Terminal(format!(
            "unexpected status {}",
            status.as_u16()
        ))),
    }
}

pub fn identity_from_token(token: &str) -> Option<String> {
    let claims = jwt::parse_jwt_claims(token)?;
    jwt::extract_email(&claims)
        .or_else(|| {
            claims
                .get("preferred_username")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
        .or_else(|| {
            claims
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
        .or_else(|| jwt::extract_display_name(&claims))
        .or_else(|| {
            claims
                .get("sub")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(String::from)
        })
}

/// Computes the access token's expiry in epoch milliseconds. Prefers the JWT `exp` claim when
/// present and in the future, falling back to `now_ms + expires_in` (or 1 hour).
pub fn token_expires_at(token: &str, expires_in: Option<u64>, now_ms: i64) -> i64 {
    if let Some(claims) = jwt::parse_jwt_claims(token)
        && let Some(exp_secs) = claims.get("exp").and_then(Value::as_i64)
        && let Some(exp_ms) = exp_secs.checked_mul(1000)
        && exp_ms > now_ms
    {
        return exp_ms;
    }
    now_ms
        .saturating_add((expires_in.unwrap_or(DEFAULT_TOKEN_TTL_SECS) as i64).saturating_mul(1000))
}

/// Exchanges an xAI refresh token for a fresh access token and rotated refresh token.
pub async fn refresh(client: &Client, refresh_token: &str) -> Result<TokenResponse, AuthError> {
    let url = format!("{}{TOKEN_PATH}", issuer_url().trim_end_matches('/'));
    let resp = client
        .post(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(reqwest::header::USER_AGENT, USER_AGENT)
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
    let tokens: TokenResponse = resp.json().await?;
    if tokens.access_token.is_empty() {
        return Err(AuthError::Failed(
            "refresh response missing access_token".into(),
        ));
    }
    Ok(tokens)
}

pub async fn start_flow(
    client: Client,
    store: Arc<Store>,
    flows: FlowRegistry,
    replace_account: Option<String>,
) -> Result<String, AuthError> {
    let init = init_device_code(&client).await?;
    let verify_url = init
        .verification_uri_complete
        .clone()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| init.verification_uri.clone());
    let mut interval_secs = init
        .interval
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_DEVICE_INTERVAL_SECS)
        .max(1);
    let expires_secs = init
        .expires_in
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_DEVICE_EXPIRES_SECS);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(expires_secs);

    let flow_id = flows.create(
        BackendId::Grok,
        FlowState::Pending {
            user_code: init.user_code.clone(),
            verify_url,
        },
        replace_account,
    );

    let flows = flows.clone();
    let store = store.clone();
    let flow_id_out = flow_id.clone();
    let device_code = init.device_code;
    tokio::spawn(async move {
        loop {
            let sleep_for = std::time::Duration::from_secs(interval_secs);
            if tokio::time::Instant::now() + sleep_for >= deadline {
                flows.set_state(
                    &flow_id,
                    FlowState::Failed {
                        message: "device code expired".into(),
                    },
                );
                return;
            }
            tokio::time::sleep(sleep_for).await;
            match poll_device_token(&client, &device_code).await {
                Ok(PollResult::Pending) => continue,
                Ok(PollResult::SlowDown) => {
                    interval_secs =
                        (interval_secs + SLOW_DOWN_INCREMENT_SECS).min(MAX_DEVICE_INTERVAL_SECS);
                    continue;
                }
                Ok(PollResult::Terminal(message)) => {
                    flows.set_state(&flow_id, FlowState::Failed { message });
                    return;
                }
                Err(e) => {
                    flows.set_state(
                        &flow_id,
                        FlowState::Failed {
                            message: format!("device authorization failed: {e}"),
                        },
                    );
                    return;
                }
                Ok(PollResult::Tokens(tokens)) => {
                    let ts = now_ms();
                    let expires_at = token_expires_at(&tokens.access_token, tokens.expires_in, ts);
                    let identity = tokens
                        .id_token
                        .as_deref()
                        .and_then(identity_from_token)
                        .or_else(|| identity_from_token(&tokens.access_token));
                    match flows.get(&flow_id).and_then(|f| f.replace_account) {
                        Some(existing_id) => {
                            if let Some(mut account) = store.get_account(&existing_id) {
                                account.refresh_token =
                                    tokens.refresh_token.or(account.refresh_token);
                                account.access_token = Some(tokens.access_token);
                                account.expires_at = expires_at;
                                account.status = AccountStatus::Healthy;
                                account.disabled_reason = None;
                                account.reset_at = 0;
                                account.token_refreshed_at = ts;
                                if let Some(label) = identity {
                                    account.label = label;
                                }
                                account.updated_at = ts;
                                store.upsert_account(&account);
                                flows.set_state(
                                    &flow_id,
                                    FlowState::Authorized {
                                        account_id: existing_id,
                                    },
                                );
                                return;
                            }
                        }
                        None => {}
                    }
                    let id = crate::models::new_id();
                    let account = Account {
                        id: id.clone(),
                        backend: BackendId::Grok,
                        label: identity.unwrap_or_else(|| "grok".to_string()),
                        refresh_token: tokens.refresh_token,
                        access_token: Some(tokens.access_token),
                        expires_at,
                        token_refreshed_at: ts,
                        account_id: None,
                        residency: None,
                        enterprise_url: None,
                        plan: Some("subscription".to_string()),
                        status: AccountStatus::Healthy,
                        disabled_reason: None,
                        reset_at: 0,
                        created_at: ts,
                        updated_at: ts,
                    };
                    store.upsert_account(&account);
                    flows.set_state(&flow_id, FlowState::Authorized { account_id: id });
                    return;
                }
            }
        }
    });

    Ok(flow_id_out)
}

pub struct GrokBackend {
    pub cooldown_ms: i64,
}

impl Backend for GrokBackend {
    fn id(&self) -> BackendId {
        BackendId::Grok
    }

    fn surfaces(&self) -> &'static [Surface] {
        &[Surface::OpenAI]
    }

    fn default_cooldown_ms(&self) -> i64 {
        self.cooldown_ms
    }

    fn classify(&self, status: u16, body: &str, headers: &HeaderMap, now_ms: i64) -> Outcome {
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

        let quota_indicators = [
            "rate_limit",
            "rate_limit_exceeded",
            "too_many_requests",
            "usage_limit_reached",
            "insufficient_quota",
            "quota_exceeded",
        ];
        let quota_body = error_type
            .into_iter()
            .chain(error_code)
            .any(|v| quota_indicators.iter().any(|q| v.eq_ignore_ascii_case(q)))
            || (error.is_none() && {
                let lower = body.to_ascii_lowercase();
                quota_indicators.iter().any(|q| lower.contains(q))
            });

        if status == 429 || status == 402 || quota_body {
            let until_ms = crate::health::parse_retry_after_headers(headers, now_ms)
                .filter(|deadline| *deadline > now_ms)
                .unwrap_or_else(|| now_ms.saturating_add(self.cooldown_ms));
            return Outcome::QuotaExhausted { until_ms };
        }
        crate::health::classify(status, headers, self.cooldown_ms, now_ms)
    }

    fn prepare_body(&self, body: &mut Value) {
        if let Some(obj) = body.as_object_mut() {
            obj.insert("store".to_string(), Value::Bool(false));
            // Drop OpenAI-specific parameters that xAI's Responses proxy rejects.
            obj.remove("service_tier");
            obj.remove("text");
            obj.remove("prompt_cache_key");
            obj.remove("safety_identifier");
            if let Some(Value::Object(reasoning)) = obj.get_mut("reasoning") {
                reasoning.remove("summary");
                if reasoning.is_empty() {
                    obj.remove("reasoning");
                }
            }
        }
    }

    fn rewrite_url(&self, path: &str, _account: &Account) -> String {
        if path.ends_with("/responses") || path.ends_with("/chat/completions") {
            grok_endpoint()
        } else {
            let base = grok_endpoint();
            let origin = base
                .trim_end_matches('/')
                .trim_end_matches("/v1/responses")
                .trim_end_matches("/responses");
            format!("{origin}{path}")
        }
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
        headers.insert(
            http::header::AUTHORIZATION,
            http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer"),
        );
        headers.insert(
            "x-xai-token-auth",
            http::HeaderValue::from_static(GROK_TOKEN_AUTH),
        );
        headers.insert(
            "x-grok-client-identifier",
            http::HeaderValue::from_static(GROK_CLIENT_IDENTIFIER),
        );
        headers.insert(
            "x-grok-client-version",
            http::HeaderValue::from_static(GROK_CLIENT_VERSION),
        );
        if let Ok(v) = http::HeaderValue::from_str(USER_AGENT) {
            headers.insert(http::header::USER_AGENT, v);
        }
    }
}

pub fn default_catalog() -> Vec<ModelInfo> {
    vec![
        ModelInfo {
            id: "grok-4.6".into(),
            name: "Grok 4.6".into(),
            context: 256_000,
            input: 256_000,
            output: 65_536,
        },
        ModelInfo {
            id: "grok-4.5".into(),
            name: "Grok 4.5".into(),
            context: 256_000,
            input: 256_000,
            output: 65_536,
        },
        ModelInfo {
            id: "grok-4.3".into(),
            name: "Grok 4.3".into(),
            context: 256_000,
            input: 256_000,
            output: 65_536,
        },
        ModelInfo {
            id: "grok-4".into(),
            name: "Grok 4".into(),
            context: 256_000,
            input: 256_000,
            output: 65_536,
        },
        ModelInfo {
            id: "grok-4-fast".into(),
            name: "Grok 4 Fast".into(),
            context: 2_000_000,
            input: 2_000_000,
            output: 65_536,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use serde_json::json;

    fn encode_jwt(claims: &Value) -> String {
        let h = URL_SAFE_NO_PAD.encode(br#"{"alg":"none"}"#);
        let p = URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap());
        format!("{h}.{p}.sig")
    }

    fn dummy_account() -> Account {
        Account {
            id: "g1".into(),
            backend: BackendId::Grok,
            label: "user@example.test".into(),
            refresh_token: Some("rt".into()),
            access_token: Some("at".into()),
            expires_at: i64::MAX,
            token_refreshed_at: 0,
            account_id: None,
            residency: None,
            enterprise_url: None,
            plan: Some("subscription".into()),
            status: AccountStatus::Healthy,
            disabled_reason: None,
            reset_at: 0,
            created_at: 0,
            updated_at: 0,
        }
    }

    #[test]
    fn prepare_body_sets_store_false_and_strips_rejected_fields() {
        let backend = GrokBackend {
            cooldown_ms: 60_000,
        };
        let mut body = json!({
            "model": "grok-4.6",
            "input": "hello",
            "store": true,
            "service_tier": "auto",
            "text": {"verbosity": "low"},
            "prompt_cache_key": "abc",
            "safety_identifier": "xyz",
            "reasoning": {"effort": "high", "summary": "auto"}
        });
        backend.prepare_body(&mut body);
        assert_eq!(body["store"], json!(false));
        assert!(body.get("service_tier").is_none());
        assert!(body.get("text").is_none());
        assert!(body.get("prompt_cache_key").is_none());
        assert!(body.get("safety_identifier").is_none());
        assert_eq!(body["reasoning"], json!({"effort": "high"}));
    }

    #[test]
    fn prepare_body_removes_empty_reasoning_object() {
        let backend = GrokBackend {
            cooldown_ms: 60_000,
        };
        let mut body = json!({
            "model": "grok-4.6",
            "reasoning": {"summary": "auto"}
        });
        backend.prepare_body(&mut body);
        assert!(body.get("reasoning").is_none());
    }

    #[test]
    fn inject_headers_sets_grok_cli_identity() {
        let backend = GrokBackend {
            cooldown_ms: 60_000,
        };
        let mut headers = HeaderMap::new();
        backend.inject_headers(
            &dummy_account(),
            "tok-123",
            None,
            &json!({}),
            &HeaderMap::new(),
            &mut headers,
        );
        assert_eq!(
            headers.get(http::header::AUTHORIZATION).unwrap(),
            "Bearer tok-123"
        );
        assert_eq!(headers.get("x-xai-token-auth").unwrap(), GROK_TOKEN_AUTH);
        assert_eq!(
            headers.get("x-grok-client-identifier").unwrap(),
            GROK_CLIENT_IDENTIFIER
        );
        assert_eq!(
            headers.get("x-grok-client-version").unwrap(),
            GROK_CLIENT_VERSION
        );
    }

    #[test]
    fn classify_maps_429_402_and_auth_errors() {
        let backend = GrokBackend {
            cooldown_ms: 30_000,
        };
        let mut h = HeaderMap::new();
        h.insert("retry-after", http::HeaderValue::from_static("120"));
        assert_eq!(
            backend.classify(429, "{}", &h, 1_000),
            Outcome::QuotaExhausted { until_ms: 121_000 }
        );
        assert_eq!(
            backend.classify(402, "spending limit", &HeaderMap::new(), 1_000),
            Outcome::QuotaExhausted { until_ms: 31_000 }
        );
        assert_eq!(
            backend.classify(401, "unauthorized", &HeaderMap::new(), 1_000),
            Outcome::AuthFailed
        );
        assert_eq!(
            backend.classify(503, "unavailable", &HeaderMap::new(), 1_000),
            Outcome::Transient
        );
    }

    #[test]
    fn token_expires_at_prefers_jwt_exp_claim() {
        let jwt = encode_jwt(&json!({"exp": 2_000_000_000_i64}));
        assert_eq!(
            token_expires_at(&jwt, Some(3600), 1_000_000),
            2_000_000_000_000
        );
        assert_eq!(token_expires_at("opaque", Some(900), 1_000), 901_000);
    }

    #[test]
    fn identity_from_token_reads_email_or_username_or_sub() {
        let t1 = encode_jwt(&json!({"email": "g@example.test"}));
        assert_eq!(identity_from_token(&t1).as_deref(), Some("g@example.test"));
        let t2 = encode_jwt(&json!({"preferred_username": "ghuntley"}));
        assert_eq!(identity_from_token(&t2).as_deref(), Some("ghuntley"));
        let t3 = encode_jwt(&json!({"sub": "user-42"}));
        assert_eq!(identity_from_token(&t3).as_deref(), Some("user-42"));
    }
}
