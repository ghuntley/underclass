// HTTP/2 gRPC transport for RobinService, resumable media upload, and asset downloads.

use crate::gemini::wire::{GrpcFrameReader, MAX_MESSAGE_BYTES, WireError, frame_grpc_message};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, StatusCode, Uri};
use http_body_util::{BodyExt, Full};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::client::legacy::Client as HyperClient;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::mpsc;

pub const DEFAULT_ROBIN_ORIGIN: &str = "https://robinfrontend-pa.googleapis.com";
pub const DEFAULT_UPLOAD_ORIGIN: &str = "https://push.clients6.google.com";
pub const USER_AGENT: &str = "node";

pub const RPC_PROCESS_QUERY: &str = "/assistant.mobile.robin.RobinService/ProcessQuery";
pub const RPC_GET_USER_STATUS: &str = "/assistant.mobile.robin.RobinService/GetUserStatus";
pub const RPC_GET_USAGE_INFO: &str = "/assistant.mobile.robin.RobinService/GetUsageInfo";
pub const RPC_DELETE_CONVERSATION: &str = "/assistant.mobile.robin.RobinService/DeleteConversation";
pub const RPC_DOWNLOAD_GENERATED_IMAGE: &str =
    "/assistant.mobile.robin.RobinService/DownloadGeneratedImage";
pub const RPC_GET_CONVERSATION_TURN: &str =
    "/assistant.mobile.robin.RobinService/GetConversationTurn";

pub fn robin_origin() -> String {
    std::env::var("UNDERCLASS_GEMINI_ORIGIN").unwrap_or_else(|_| DEFAULT_ROBIN_ORIGIN.to_string())
}

pub fn upload_origin() -> String {
    std::env::var("UNDERCLASS_GEMINI_UPLOAD_ORIGIN")
        .unwrap_or_else(|_| DEFAULT_UPLOAD_ORIGIN.to_string())
}

#[derive(Debug, thiserror::Error)]
pub enum RobinError {
    #[error("rate limited by upstream")]
    RateLimited,
    #[error("authentication or permission rejected (http={http:?}, grpc={grpc:?})")]
    AuthRejected {
        http: Option<u16>,
        grpc: Option<u32>,
    },
    #[error("upstream precondition required: {0}")]
    Precondition(String),
    #[error("upstream HTTP {0}")]
    HttpStatus(u16),
    #[error("upstream gRPC status {0}: {1}")]
    GrpcStatus(u32, String),
    #[error("upstream timeout")]
    Timeout,
    #[error("wire error: {0}")]
    Wire(#[from] WireError),
    #[error("transport error: {0}")]
    Transport(String),
}

type H2Client = HyperClient<hyper_rustls::HttpsConnector<HttpConnector>, Full<Bytes>>;

fn h2_client() -> Result<&'static H2Client, RobinError> {
    static CLIENT: OnceLock<Result<H2Client, String>> = OnceLock::new();
    let res = CLIENT.get_or_init(|| {
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        http.set_connect_timeout(Some(Duration::from_secs(10)));
        let https = HttpsConnectorBuilder::new()
            .with_native_roots()
            .map_err(|e| format!("native TLS roots: {e}"))?
            .https_or_http()
            .enable_http2()
            .wrap_connector(http);
        let client = HyperClient::builder(TokioExecutor::new())
            .timer(TokioTimer::new())
            .http2_only(true)
            .http2_keep_alive_interval(Some(Duration::from_secs(15)))
            .http2_keep_alive_timeout(Duration::from_secs(30))
            .http2_keep_alive_while_idle(false)
            .build(https);
        Ok(client)
    });
    match res {
        Ok(c) => Ok(c),
        Err(e) => Err(RobinError::Transport(e.clone())),
    }
}

fn check_grpc_headers(headers: &HeaderMap) -> Result<Option<u32>, RobinError> {
    let Some(raw) = headers.get("grpc-status").and_then(|v| v.to_str().ok()) else {
        return Ok(None);
    };
    let code = raw
        .trim()
        .parse::<u32>()
        .map_err(|_| RobinError::Transport(format!("invalid grpc-status header: {raw}")))?;
    let msg = headers
        .get("grpc-message")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    match code {
        0 => Ok(Some(0)),
        8 => Err(RobinError::RateLimited),
        7 | 16 => Err(RobinError::AuthRejected {
            http: None,
            grpc: Some(code),
        }),
        9 => Err(RobinError::Precondition(msg)),
        other => Err(RobinError::GrpcStatus(other, msg)),
    }
}

fn build_grpc_request(
    origin: &str,
    rpc: &str,
    token: &str,
    timeout: Duration,
    body: Vec<u8>,
) -> Result<Request<Full<Bytes>>, RobinError> {
    let url = format!("{}{}", origin.trim_end_matches('/'), rpc);
    let uri: Uri = url
        .parse()
        .map_err(|e| RobinError::Transport(format!("invalid URI: {e}")))?;
    let timeout_ms = timeout.as_millis().clamp(1000, 600_000);
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .header(http::header::USER_AGENT, USER_AGENT)
        .header("grpc-timeout", format!("{timeout_ms}m"))
        .body(Full::new(Bytes::from(body)))
        .map_err(|e| RobinError::Transport(format!("build request: {e}")))?;
    let auth = HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
        RobinError::AuthRejected {
            http: Some(401),
            grpc: None,
        }
    })?;
    req.headers_mut().insert(http::header::AUTHORIZATION, auth);
    Ok(req)
}

pub async fn robin_unary(
    origin: &str,
    token: &str,
    rpc: &str,
    payload: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>, RobinError> {
    let client = h2_client()?;
    let req = build_grpc_request(origin, rpc, token, timeout, frame_grpc_message(payload))?;
    let resp = tokio::time::timeout(timeout, client.request(req))
        .await
        .map_err(|_| RobinError::Timeout)?
        .map_err(|e| RobinError::Transport(e.to_string()))?;

    let status = resp.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(RobinError::RateLimited);
    }
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(RobinError::AuthRejected {
            http: Some(status.as_u16()),
            grpc: None,
        });
    }
    if status != StatusCode::OK {
        return Err(RobinError::HttpStatus(status.as_u16()));
    }
    let mut seen_grpc_status = check_grpc_headers(resp.headers())?;

    let mut body = resp.into_body();
    let mut reader = GrpcFrameReader::new(MAX_MESSAGE_BYTES);
    let mut frames = Vec::new();
    let read_fut = async {
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|e| RobinError::Transport(e.to_string()))?;
            if let Some(data) = frame.data_ref() {
                frames.extend(reader.push(data)?);
                if frames.len() > 1 {
                    return Err(RobinError::Transport(
                        "unary RPC returned multiple gRPC frames".into(),
                    ));
                }
            }
            if let Some(trailers) = frame.trailers_ref() {
                if let Some(code) = check_grpc_headers(trailers)? {
                    seen_grpc_status = Some(code);
                }
            }
        }
        reader.finish()?;
        Ok::<(), RobinError>(())
    };
    tokio::time::timeout(timeout, read_fut)
        .await
        .map_err(|_| RobinError::Timeout)??;

    if seen_grpc_status != Some(0) {
        return Err(RobinError::Transport(
            "missing grpc-status: 0 trailer".into(),
        ));
    }
    frames
        .into_iter()
        .next()
        .ok_or_else(|| RobinError::Transport("empty unary gRPC response".into()))
}

pub async fn robin_stream(
    origin: &str,
    token: &str,
    rpc: &str,
    wire_body: Vec<u8>,
    timeout: Duration,
) -> Result<mpsc::Receiver<Result<Vec<u8>, RobinError>>, RobinError> {
    let client = h2_client()?;
    let req = build_grpc_request(origin, rpc, token, timeout, wire_body)?;
    let resp = tokio::time::timeout(Duration::from_secs(30).min(timeout), client.request(req))
        .await
        .map_err(|_| RobinError::Timeout)?
        .map_err(|e| RobinError::Transport(e.to_string()))?;

    let status = resp.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(RobinError::RateLimited);
    }
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(RobinError::AuthRejected {
            http: Some(status.as_u16()),
            grpc: None,
        });
    }
    if status != StatusCode::OK {
        return Err(RobinError::HttpStatus(status.as_u16()));
    }
    let initial_grpc = check_grpc_headers(resp.headers())?;

    let (tx, rx) = mpsc::channel(64);
    let mut body = resp.into_body();
    tokio::spawn(async move {
        let mut reader = GrpcFrameReader::new(MAX_MESSAGE_BYTES);
        let mut seen_grpc = initial_grpc;
        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            let next = tokio::time::timeout_at(deadline, body.frame()).await;
            let frame_opt = match next {
                Ok(opt) => opt,
                Err(_) => {
                    let _ = tx.send(Err(RobinError::Timeout)).await;
                    return;
                }
            };
            let Some(frame_res) = frame_opt else {
                break;
            };
            let frame = match frame_res {
                Ok(f) => f,
                Err(e) => {
                    let _ = tx.send(Err(RobinError::Transport(e.to_string()))).await;
                    return;
                }
            };
            if let Some(data) = frame.data_ref() {
                match reader.push(data) {
                    Ok(frames) => {
                        for f in frames {
                            if tx.send(Ok(f)).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(RobinError::Wire(e))).await;
                        return;
                    }
                }
            }
            if let Some(trailers) = frame.trailers_ref() {
                match check_grpc_headers(trailers) {
                    Ok(Some(code)) => seen_grpc = Some(code),
                    Ok(None) => {}
                    Err(e) => {
                        let _ = tx.send(Err(e)).await;
                        return;
                    }
                }
            }
        }
        if let Err(e) = reader.finish() {
            let _ = tx.send(Err(RobinError::Wire(e))).await;
            return;
        }
        if seen_grpc != Some(0) {
            let _ = tx
                .send(Err(RobinError::Transport(
                    "stream ended without grpc-status: 0".into(),
                )))
                .await;
        }
    });

    Ok(rx)
}

/// Upload a single media attachment (image, PDF, audio, video) via Google's resumable upload API.
pub async fn upload_media(
    client: &reqwest::Client,
    token: &str,
    mime_type: &str,
    data: &[u8],
) -> Result<String, RobinError> {
    let origin = upload_origin();
    let start_url = format!("{}/upload/", origin.trim_end_matches('/'));
    let start_resp = client
        .post(&start_url)
        .header(http::header::AUTHORIZATION, format!("Bearer {token}"))
        .header(http::header::USER_AGENT, USER_AGENT)
        .header("push-id", "feeds/mcudyrk2a4khkz")
        .header("x-tenant-id", "bard-storage")
        .header("x-goog-upload-protocol", "resumable")
        .header("x-goog-upload-command", "start")
        .header("x-goog-upload-content-type", mime_type)
        .header("x-goog-upload-content-length", data.len().to_string())
        .body(Vec::new())
        .send()
        .await
        .map_err(|e| RobinError::Transport(format!("upload start: {e}")))?;

    let status = start_resp.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(RobinError::RateLimited);
    }
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(RobinError::AuthRejected {
            http: Some(status.as_u16()),
            grpc: None,
        });
    }
    if !status.is_success() {
        return Err(RobinError::HttpStatus(status.as_u16()));
    }
    let upload_status = start_resp
        .headers()
        .get("x-goog-upload-status")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !upload_status.eq_ignore_ascii_case("active") {
        return Err(RobinError::Transport("upload start not active".into()));
    }
    let upload_url = start_resp
        .headers()
        .get("x-goog-upload-url")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| RobinError::Transport("missing x-goog-upload-url".into()))?
        .to_string();

    // Validate upload URL stays on the expected origin.
    if !upload_url.starts_with(origin.trim_end_matches('/')) {
        return Err(RobinError::Transport(
            "unexpected upload redirect origin".into(),
        ));
    }

    let put_resp = client
        .put(&upload_url)
        .header(http::header::USER_AGENT, USER_AGENT)
        .header("x-goog-upload-protocol", "resumable")
        .header("x-goog-upload-command", "upload, finalize")
        .header("x-goog-upload-offset", "0")
        .body(data.to_vec())
        .send()
        .await
        .map_err(|e| RobinError::Transport(format!("upload finalize: {e}")))?;

    let pstatus = put_resp.status();
    if pstatus == StatusCode::TOO_MANY_REQUESTS {
        return Err(RobinError::RateLimited);
    }
    if pstatus == StatusCode::UNAUTHORIZED || pstatus == StatusCode::FORBIDDEN {
        return Err(RobinError::AuthRejected {
            http: Some(pstatus.as_u16()),
            grpc: None,
        });
    }
    if !pstatus.is_success() {
        return Err(RobinError::HttpStatus(pstatus.as_u16()));
    }
    let fin_status = put_resp
        .headers()
        .get("x-goog-upload-status")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !fin_status.eq_ignore_ascii_case("final") {
        return Err(RobinError::Transport("upload finalize not final".into()));
    }
    let blob_id = put_resp
        .text()
        .await
        .map_err(|e| RobinError::Transport(format!("upload blob id: {e}")))?;
    if blob_id.is_empty() || blob_id.len() > 4096 || blob_id.chars().any(|c| c.is_whitespace()) {
        return Err(RobinError::Transport("invalid upload blob id".into()));
    }
    Ok(blob_id)
}

pub fn validate_google_asset_url(raw: &str) -> Result<String, RobinError> {
    let parsed: Uri = raw
        .parse()
        .map_err(|_| RobinError::Transport("invalid asset URL".into()))?;
    let host = parsed.host().unwrap_or("");
    let allow_loopback = std::env::var("UNDERCLASS_GEMINI_ALLOW_LOOPBACK_ASSETS")
        .ok()
        .as_deref()
        == Some("1");
    let scheme = parsed.scheme_str().unwrap_or("");
    let ok = if allow_loopback && (host == "127.0.0.1" || host == "localhost") {
        scheme == "http" || scheme == "https"
    } else {
        scheme == "https"
            && (host == "lh3.googleusercontent.com"
                || host == "googleusercontent.com"
                || host.ends_with(".googleusercontent.com")
                || host == "contribution.usercontent.google.com"
                || host.ends_with(".usercontent.google.com")
                || host.ends_with(".googlevideo.com"))
    };
    if !ok {
        return Err(RobinError::Transport(format!(
            "rejected untrusted asset host: {host}"
        )));
    }
    Ok(raw.to_string())
}

/// Download a generated Google asset (image/music/video) with redirects disabled so OAuth tokens never leak.
pub async fn download_google_asset(
    token: &str,
    raw_url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Result<(Vec<u8>, String), RobinError> {
    let url = validate_google_asset_url(raw_url)?;
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
        .map_err(|e| RobinError::Transport(e.to_string()))?;
    let resp = client
        .get(&url)
        .header(http::header::AUTHORIZATION, format!("Bearer {token}"))
        .header(http::header::USER_AGENT, USER_AGENT)
        .send()
        .await
        .map_err(|e| RobinError::Transport(format!("asset download: {e}")))?;
    let status = resp.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(RobinError::AuthRejected {
            http: Some(status.as_u16()),
            grpc: None,
        });
    }
    if !status.is_success() {
        return Err(RobinError::HttpStatus(status.as_u16()));
    }
    let content_type = resp
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .split(';')
        .next()
        .unwrap_or("application/octet-stream")
        .trim()
        .to_ascii_lowercase();
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| RobinError::Transport(format!("asset read: {e}")))?;
    if bytes.is_empty() || bytes.len() > max_bytes {
        return Err(RobinError::Transport("asset size out of bounds".into()));
    }
    Ok((bytes.to_vec(), content_type))
}
