// Native Gemini multimodal generation handlers:
// - POST /v1/images/generations (Nano Banana)
// - POST /v1/music/generations (Lyria 3.5)
// - POST /v1/videos/generations (Veo MP4 / GIF)

use crate::gemini::translate::decode_data_url;
use crate::gemini::transport::{
    RPC_DELETE_CONVERSATION, RPC_DOWNLOAD_GENERATED_IMAGE, RPC_GET_CONVERSATION_TURN,
    RPC_PROCESS_QUERY, RobinError, download_google_asset, robin_origin, robin_stream, robin_unary,
    upload_media,
};
use crate::gemini::wire::{
    DownloadImageRpcResult, ProcessQueryParams, UploadedAttachment,
    build_delete_conversation_request, build_download_generated_image_request,
    build_get_conversation_turn_request, build_process_query_wire, decode_conversation_turn_videos,
    decode_download_generated_image_response, decode_generated_images, decode_generated_music,
    decode_process_query_frame, decode_video_blocks_from_fields, parse_fields,
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::{HeaderMap, HeaderValue, StatusCode};
use serde_json::{Value, json};
use std::time::Duration;

const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;
const MAX_MUSIC_BYTES: usize = 50 * 1024 * 1024;
const MAX_VIDEO_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
pub struct MediaResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Value,
}

#[derive(Debug)]
pub enum MediaError {
    BadRequest(String),
    Robin(RobinError),
    GenerationFailed(String),
}

impl From<RobinError> for MediaError {
    fn from(e: RobinError) -> Self {
        MediaError::Robin(e)
    }
}

fn aspect_ratio_from_size(size: &str) -> Option<&'static str> {
    match size.trim() {
        "1024x1024" | "512x512" | "256x256" => Some("1:1"),
        "1792x1024" | "1536x1024" => Some("16:9"),
        "1024x1792" | "1024x1536" => Some("9:16"),
        _ => None,
    }
}

fn extract_reference_media(
    body: &Value,
    field: &str,
    max_count: usize,
) -> Result<Vec<(String, Vec<u8>)>, MediaError> {
    let mut out = Vec::new();
    let Some(arr) = body.get(field).and_then(Value::as_array) else {
        return Ok(out);
    };
    if arr.len() > max_count {
        return Err(MediaError::BadRequest(format!(
            "too many entries in {field} (max {max_count})"
        )));
    }
    for item in arr {
        let url = item
            .as_str()
            .or_else(|| item.get("url").and_then(Value::as_str))
            .or_else(|| item.get("image_url").and_then(Value::as_str))
            .ok_or_else(|| MediaError::BadRequest(format!("invalid entry in {field}")))?;
        let (mime, data) =
            decode_data_url(url).map_err(|e| MediaError::BadRequest(format!("{field}: {e:?}")))?;
        out.push((mime, data));
    }
    Ok(out)
}

async fn upload_refs(
    client: &reqwest::Client,
    token: &str,
    refs: &[(String, Vec<u8>)],
) -> Result<Vec<UploadedAttachment>, MediaError> {
    let mut uploaded = Vec::with_capacity(refs.len());
    for (mime, bytes) in refs {
        let blob_id = upload_media(client, token, mime, bytes).await?;
        uploaded.push(UploadedAttachment {
            blob_id,
            mime_type: mime.clone(),
        });
    }
    Ok(uploaded)
}

pub async fn generate_image(
    client: &reqwest::Client,
    token: &str,
    body: &Value,
    client_instance_id: &str,
) -> Result<MediaResponse, MediaError> {
    let prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MediaError::BadRequest("prompt is required".into()))?;
    if let Some(rf) = body.get("response_format").and_then(Value::as_str) {
        if rf != "b64_json" {
            return Err(MediaError::BadRequest(
                "only response_format=\"b64_json\" is supported".into(),
            ));
        }
    }
    let quality = body
        .get("quality")
        .and_then(Value::as_str)
        .unwrap_or("auto")
        .to_ascii_lowercase();
    let aspect = body
        .get("aspect_ratio")
        .and_then(Value::as_str)
        .or_else(|| {
            body.get("size")
                .and_then(Value::as_str)
                .and_then(aspect_ratio_from_size)
        });
    let refs = extract_reference_media(body, "images", 4)?;
    let attachments = upload_refs(client, token, &refs).await?;

    let mut full_prompt = String::new();
    if refs.is_empty() {
        full_prompt.push_str("Generate an image: ");
    } else {
        full_prompt.push_str("Edit the attached reference image(s): ");
    }
    full_prompt.push_str(prompt);
    if let Some(ar) = aspect {
        full_prompt.push_str(&format!(" (aspect ratio {ar})"));
    }

    let wire = build_process_query_wire(&ProcessQueryParams {
        system_text: None,
        user_text: &full_prompt,
        attachments: &attachments,
        mode_category: None,
        thinking_level: None,
        smart_model_selection: true,
        temporary_chat: true,
        allow_native_tools: true,
        image_generation: true,
        music_generation: false,
        video_generation: false,
        video_aspect_ratio: None,
        video_format: None,
        client_instance_id,
    });

    let origin = robin_origin();
    let mut rx = robin_stream(
        &origin,
        token,
        RPC_PROCESS_QUERY,
        wire,
        Duration::from_secs(180),
    )
    .await?;

    let mut images = Vec::new();
    let mut attribution = None;
    while let Some(frame_res) = rx.recv().await {
        let frame = frame_res?;
        if let Some(decoded) = decode_process_query_frame(&frame).map_err(RobinError::Wire)? {
            if decoded.attribution.is_some() {
                attribution = decoded.attribution;
            }
            let found = decode_generated_images(&decoded.raw_inner);
            if !found.is_empty() {
                images = found;
            }
        }
    }

    let selected = images
        .into_iter()
        .next()
        .ok_or_else(|| MediaError::GenerationFailed("no generated image returned".into()))?;

    let mut download_url = selected.url.clone();
    let mut download_source = "direct";
    if quality != "standard" {
        if let Some(ticket) = &selected.download_ticket {
            let rpc_req = build_download_generated_image_request(ticket);
            if let Ok(rpc_resp) = robin_unary(
                &origin,
                token,
                RPC_DOWNLOAD_GENERATED_IMAGE,
                &rpc_req,
                Duration::from_secs(15),
            )
            .await
            {
                if let Ok(DownloadImageRpcResult::Url(hi_url)) =
                    decode_download_generated_image_response(&rpc_resp)
                {
                    download_url = hi_url;
                    download_source = "download-rpc";
                }
            }
        }
    }

    let (data, dl_mime) = download_google_asset(
        token,
        &download_url,
        MAX_IMAGE_BYTES,
        Duration::from_secs(30),
    )
    .await?;
    let mime = selected
        .mime_type
        .filter(|m| m.starts_with("image/"))
        .unwrap_or(dl_mime);

    let created = chrono::Utc::now().timestamp();
    let mut entry = json!({
        "b64_json": BASE64.encode(&data),
        "mime_type": mime,
    });
    if let Some(w) = selected.width {
        entry["width"] = json!(w);
    }
    if let Some(h) = selected.height {
        entry["height"] = json!(h);
    }

    let mut resp_body = json!({
        "created": created,
        "data": [entry],
        "model": body.get("model").and_then(Value::as_str).unwrap_or("nano-banana"),
    });
    if let Some(attr) = attribution {
        resp_body["attribution"] = json!(attr);
    }
    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&quality) {
        headers.insert("x-gemini-image-quality", v);
    }
    headers.insert(
        "x-gemini-image-download",
        HeaderValue::from_static(download_source),
    );
    Ok(MediaResponse {
        status: StatusCode::OK,
        headers,
        body: resp_body,
    })
}

pub async fn generate_music(
    token: &str,
    body: &Value,
    client_instance_id: &str,
) -> Result<MediaResponse, MediaError> {
    let prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MediaError::BadRequest("prompt is required".into()))?;
    let format = body
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or("mp3")
        .to_ascii_lowercase();
    if format != "mp3" && format != "mp4" {
        return Err(MediaError::BadRequest(
            "format must be \"mp3\" or \"mp4\"".into(),
        ));
    }

    let wire = build_process_query_wire(&ProcessQueryParams {
        system_text: None,
        user_text: prompt,
        attachments: &[],
        mode_category: None,
        thinking_level: None,
        smart_model_selection: true,
        temporary_chat: true,
        allow_native_tools: true,
        image_generation: false,
        music_generation: true,
        video_generation: false,
        video_aspect_ratio: None,
        video_format: None,
        client_instance_id,
    });

    let origin = robin_origin();
    let mut rx = robin_stream(
        &origin,
        token,
        RPC_PROCESS_QUERY,
        wire,
        Duration::from_secs(180),
    )
    .await?;

    let mut tracks = Vec::new();
    let mut attribution = None;
    while let Some(frame_res) = rx.recv().await {
        let frame = frame_res?;
        if let Some(decoded) = decode_process_query_frame(&frame).map_err(RobinError::Wire)? {
            if decoded.attribution.is_some() {
                attribution = decoded.attribution;
            }
            let found = decode_generated_music(&decoded.raw_inner);
            if !found.is_empty() {
                tracks = found;
            }
        }
    }

    let selected = tracks
        .into_iter()
        .next()
        .ok_or_else(|| MediaError::GenerationFailed("no generated music track returned".into()))?;

    let (asset_url, mime, filename) = if format == "mp4" {
        let url = selected
            .video_url
            .or(selected.audio_url)
            .ok_or_else(|| MediaError::GenerationFailed("missing music download URL".into()))?;
        (
            url,
            "video/mp4",
            selected
                .video_filename
                .unwrap_or_else(|| "track.mp4".to_string()),
        )
    } else {
        let url = selected
            .audio_url
            .or(selected.video_url)
            .ok_or_else(|| MediaError::GenerationFailed("missing music download URL".into()))?;
        (
            url,
            "audio/mpeg",
            selected
                .audio_filename
                .unwrap_or_else(|| "track.mp3".to_string()),
        )
    };

    let (data, _) =
        download_google_asset(token, &asset_url, MAX_MUSIC_BYTES, Duration::from_secs(60)).await?;

    let mut item = json!({
        "b64_json": BASE64.encode(&data),
        "format": format,
        "mime_type": mime,
        "filename": filename,
        "bytes": data.len(),
    });
    if let Some(dur) = selected.duration_ms {
        item["duration_ms"] = json!(dur);
    }
    if let Some(cover_url) = &selected.cover_url {
        if let Ok((cover_bytes, cover_mime)) =
            download_google_asset(token, cover_url, MAX_IMAGE_BYTES, Duration::from_secs(15)).await
        {
            item["cover_b64_json"] = json!(BASE64.encode(&cover_bytes));
            item["cover_mime_type"] = json!(cover_mime);
        }
    }

    let mut resp_body = json!({
        "created": chrono::Utc::now().timestamp(),
        "data": [item],
        "model": body.get("model").and_then(Value::as_str).unwrap_or("lyria"),
    });
    if let Some(attr) = attribution {
        resp_body["attribution"] = json!(attr);
    }
    Ok(MediaResponse {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        body: resp_body,
    })
}

pub async fn generate_video(
    client: &reqwest::Client,
    token: &str,
    body: &Value,
    client_instance_id: &str,
) -> Result<MediaResponse, MediaError> {
    let prompt = body
        .get("prompt")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MediaError::BadRequest("prompt is required".into()))?;
    let aspect_ratio = body
        .get("aspect_ratio")
        .and_then(Value::as_str)
        .unwrap_or("16:9");
    if aspect_ratio != "16:9" && aspect_ratio != "9:16" {
        return Err(MediaError::BadRequest(
            "aspect_ratio must be \"16:9\" or \"9:16\"".into(),
        ));
    }
    let format = body
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or("mp4")
        .to_ascii_lowercase();
    if format != "mp4" && format != "gif" {
        return Err(MediaError::BadRequest(
            "format must be \"mp4\" or \"gif\"".into(),
        ));
    }

    let mut refs = extract_reference_media(body, "images", 5)?;
    refs.extend(extract_reference_media(body, "videos", 1)?);
    let attachments = upload_refs(client, token, &refs).await?;

    let wire = build_process_query_wire(&ProcessQueryParams {
        system_text: None,
        user_text: prompt,
        attachments: &attachments,
        mode_category: None,
        thinking_level: None,
        smart_model_selection: true,
        temporary_chat: false, // Veo requires saved conversation for GetConversationTurn polling
        allow_native_tools: true,
        image_generation: false,
        music_generation: false,
        video_generation: true,
        video_aspect_ratio: Some(aspect_ratio),
        video_format: Some(&format),
        client_instance_id,
    });

    let origin = robin_origin();
    let mut rx = robin_stream(
        &origin,
        token,
        RPC_PROCESS_QUERY,
        wire,
        Duration::from_secs(120),
    )
    .await?;

    let mut conversation_id: Option<String> = None;
    let mut request_id: Option<String> = None;
    let mut response_id: Option<String> = None;
    let mut attribution: Option<String> = None;
    let mut ready_asset = None;

    while let Some(frame_res) = rx.recv().await {
        let frame = frame_res?;
        if let Some(decoded) = decode_process_query_frame(&frame).map_err(RobinError::Wire)? {
            if decoded.conversation_id.is_some() {
                conversation_id = decoded.conversation_id;
            }
            if decoded.request_id.is_some() {
                request_id = decoded.request_id;
            }
            if decoded.response_id.is_some() {
                response_id = decoded.response_id;
            }
            if decoded.attribution.is_some() {
                attribution = decoded.attribution;
            }
            if let Ok(fields) = parse_fields(&decoded.raw_inner) {
                let state = decode_video_blocks_from_fields(&fields);
                if let Some(err) = state.errors.first() {
                    if err.error_type == 5 {
                        return Err(MediaError::Robin(RobinError::RateLimited));
                    }
                    return Err(MediaError::GenerationFailed(
                        err.message
                            .clone()
                            .unwrap_or_else(|| format!("video error type {}", err.error_type)),
                    ));
                }
                let picked = if format == "gif" {
                    state.gifs.into_iter().next()
                } else {
                    state.videos.into_iter().next()
                };
                if picked.is_some() {
                    ready_asset = picked;
                }
            }
        }
    }

    // Poll GetConversationTurn until video is available or timeout (300s).
    let poll_deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    if ready_asset.is_none() {
        let (Some(conv_id), Some(req_id)) = (conversation_id.as_deref(), request_id.as_deref())
        else {
            return Err(MediaError::GenerationFailed(
                "missing conversation/request id for Veo polling".into(),
            ));
        };
        let poll_interval = std::env::var("UNDERCLASS_GEMINI_VIDEO_POLL_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(5_000);
        while tokio::time::Instant::now() < poll_deadline {
            let poll_req = build_get_conversation_turn_request(
                conv_id,
                req_id,
                response_id.as_deref(),
                client_instance_id,
            );
            let poll_resp = robin_unary(
                &origin,
                token,
                RPC_GET_CONVERSATION_TURN,
                &poll_req,
                Duration::from_secs(15),
            )
            .await?;
            let state = decode_conversation_turn_videos(&poll_resp).map_err(RobinError::Wire)?;
            if state.attribution.is_some() {
                attribution = state.attribution;
            }
            if let Some(err) = state.errors.first() {
                let cleanup_id = conversation_id.clone();
                if let Some(cid) = cleanup_id {
                    let _ = robin_unary(
                        &origin,
                        token,
                        RPC_DELETE_CONVERSATION,
                        &build_delete_conversation_request(&cid),
                        Duration::from_secs(5),
                    )
                    .await;
                }
                if err.error_type == 5 {
                    return Err(MediaError::Robin(RobinError::RateLimited));
                }
                return Err(MediaError::GenerationFailed(
                    err.message
                        .clone()
                        .unwrap_or_else(|| format!("video error type {}", err.error_type)),
                ));
            }
            let picked = if format == "gif" {
                state.gifs.into_iter().next()
            } else {
                state.videos.into_iter().next()
            };
            if let Some(asset) = picked {
                ready_asset = Some(asset);
                break;
            }
            tokio::time::sleep(Duration::from_millis(poll_interval)).await;
        }
    }

    let result = async {
        let selected = ready_asset.ok_or_else(|| {
            MediaError::GenerationFailed("video generation timed out before completion".into())
        })?;
        let (data, dl_mime) = download_google_asset(
            token,
            &selected.url,
            MAX_VIDEO_BYTES,
            Duration::from_secs(90),
        )
        .await?;
        let mime = if format == "gif" {
            "image/gif"
        } else if dl_mime.starts_with("video/") {
            "video/mp4"
        } else {
            "video/mp4"
        };
        let filename = selected.filename.unwrap_or_else(|| {
            if format == "gif" {
                "video.gif".to_string()
            } else {
                "video.mp4".to_string()
            }
        });
        let mut item = json!({
            "b64_json": BASE64.encode(&data),
            "format": format,
            "aspect_ratio": aspect_ratio,
            "mime_type": mime,
            "filename": filename,
            "bytes": data.len(),
        });
        if let Some(w) = selected.width {
            item["width"] = json!(w);
        }
        if let Some(h) = selected.height {
            item["height"] = json!(h);
        }
        if let Some(dur) = selected.duration_ms {
            item["duration_ms"] = json!(dur);
        }
        if let Some(thumb_url) = &selected.thumbnail_url {
            if let Ok((thumb_bytes, thumb_mime)) =
                download_google_asset(token, thumb_url, MAX_IMAGE_BYTES, Duration::from_secs(15))
                    .await
            {
                item["thumbnail_b64_json"] = json!(BASE64.encode(&thumb_bytes));
                item["thumbnail_mime_type"] = json!(thumb_mime);
            }
        }
        let mut resp_body = json!({
            "created": chrono::Utc::now().timestamp(),
            "data": [item],
            "model": body.get("model").and_then(Value::as_str).unwrap_or("veo"),
        });
        if let Some(attr) = attribution {
            resp_body["attribution"] = json!(attr);
        }
        Ok(MediaResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: resp_body,
        })
    }
    .await;

    // Best-effort cleanup of the non-temporary Veo conversation.
    if let Some(cid) = conversation_id {
        let _ = robin_unary(
            &origin,
            token,
            RPC_DELETE_CONVERSATION,
            &build_delete_conversation_request(&cid),
            Duration::from_secs(5),
        )
        .await;
    }

    result
}
