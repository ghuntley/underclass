// Adapted from ShawTim/gemini-app2api (MIT License, Copyright (c) 2026 shawtim).
// Pure protobuf wire codec and RobinService gRPC message builders/decoders.

use flate2::read::GzDecoder;
use std::io::Read;

pub const NATIVE_VERSION: &str = "1.159.4.1815";
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_FIELDS: usize = 100_000;
const MAX_FIELD_NUMBER: u32 = 0x1fff_ffff;

pub const IMAGE_GENERATION_CAPABILITIES: &[u64] = &[1, 374, 579];
pub const MUSIC_GENERATION_CAPABILITIES: &[u64] = &[1, 374, 579, 615, 647];
pub const VIDEO_GENERATION_CAPABILITIES: &[u64] = &[
    1, 346, 363, 374, 418, 429, 430, 435, 455, 529, 550, 579, 591, 639, 641, 667, 705, 732, 738,
    822, 824,
];
pub const MUSIC_DESKTOP_CAPABILITIES: &[u64] = &[362, 373];
pub const FEATURE_MODE_MUSIC_GENERATION: u64 = 21;
pub const VIDEO_AUTO_MODEL_ID: &str = "8c46e95b1a07cecc";

pub const SUBSCRIPTION_CAPABILITY_USER_TIER: u64 = 529;

#[derive(Debug, thiserror::Error)]
pub enum WireError {
    #[error("protobuf wire error: {0}")]
    Invalid(String),
    #[error("gRPC frame exceeds budget")]
    FrameTooLarge,
    #[error("truncated gRPC stream")]
    TruncatedStream,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field<'a> {
    pub number: u32,
    pub wire: u8,
    pub payload: &'a [u8],
}

pub fn encode_varint(mut n: u64, out: &mut Vec<u8>) {
    loop {
        let mut byte = (n & 0x7f) as u8;
        n >>= 7;
        if n != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if n == 0 {
            break;
        }
    }
}

pub fn push_varint_field(out: &mut Vec<u8>, field: u32, value: u64) {
    encode_varint(((field as u64) << 3) | 0, out);
    encode_varint(value, out);
}

pub fn push_bytes_field(out: &mut Vec<u8>, field: u32, value: &[u8]) {
    encode_varint(((field as u64) << 3) | 2, out);
    encode_varint(value.len() as u64, out);
    out.extend_from_slice(value);
}

pub fn push_string_field(out: &mut Vec<u8>, field: u32, value: &str) {
    push_bytes_field(out, field, value.as_bytes());
}

fn read_varint(input: &[u8], pos: &mut usize) -> Result<u64, WireError> {
    let mut result: u64 = 0;
    let mut shift: u32 = 0;
    while *pos < input.len() {
        let b = input[*pos];
        *pos += 1;
        if shift >= 64 {
            return Err(WireError::Invalid("varint overflow".into()));
        }
        result |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    Err(WireError::Invalid("truncated varint".into()))
}

pub fn parse_fields(input: &[u8]) -> Result<Vec<Field<'_>>, WireError> {
    if input.len() > MAX_MESSAGE_BYTES {
        return Err(WireError::FrameTooLarge);
    }
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < input.len() {
        if out.len() >= MAX_FIELDS {
            return Err(WireError::Invalid("field count limit".into()));
        }
        let tag = read_varint(input, &mut pos)?;
        let number = (tag >> 3) as u32;
        let wire = (tag & 7) as u8;
        if number == 0 || number > MAX_FIELD_NUMBER {
            return Err(WireError::Invalid(format!("invalid field number {number}")));
        }
        let start = pos;
        match wire {
            0 => {
                let _ = read_varint(input, &mut pos)?;
            }
            1 => {
                if pos + 8 > input.len() {
                    return Err(WireError::Invalid("truncated 64-bit field".into()));
                }
                pos += 8;
            }
            2 => {
                let len = read_varint(input, &mut pos)? as usize;
                if pos.saturating_add(len) > input.len() {
                    return Err(WireError::Invalid(
                        "truncated length-delimited field".into(),
                    ));
                }
                let payload = &input[pos..pos + len];
                pos += len;
                out.push(Field {
                    number,
                    wire,
                    payload,
                });
                continue;
            }
            5 => {
                if pos + 4 > input.len() {
                    return Err(WireError::Invalid("truncated 32-bit field".into()));
                }
                pos += 4;
            }
            _ => return Err(WireError::Invalid(format!("unsupported wire type {wire}"))),
        }
        out.push(Field {
            number,
            wire,
            payload: &input[start..pos],
        });
    }
    Ok(out)
}

pub fn decode_varint_payload(payload: &[u8]) -> Result<u64, WireError> {
    let mut pos = 0;
    let val = read_varint(payload, &mut pos)?;
    if pos != payload.len() {
        return Err(WireError::Invalid("trailing bytes in varint".into()));
    }
    Ok(val)
}

pub fn first_scalar(fields: &[Field<'_>], number: u32) -> Option<u64> {
    fields
        .iter()
        .find(|f| f.number == number && f.wire == 0)
        .and_then(|f| decode_varint_payload(f.payload).ok())
}

pub fn first_bytes<'a>(fields: &[Field<'a>], number: u32) -> Option<&'a [u8]> {
    fields
        .iter()
        .find(|f| f.number == number && f.wire == 2)
        .map(|f| f.payload)
}

pub fn first_string(fields: &[Field<'_>], number: u32) -> Option<String> {
    let b = first_bytes(fields, number)?;
    if b.is_empty() {
        return None;
    }
    std::str::from_utf8(b).ok().map(String::from)
}

pub fn frame_grpc_message(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(0u8);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

pub struct GrpcFrameReader {
    buf: Vec<u8>,
    max_frame_bytes: usize,
}

impl GrpcFrameReader {
    pub fn new(max_frame_bytes: usize) -> Self {
        Self {
            buf: Vec::new(),
            max_frame_bytes,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, WireError> {
        self.buf.extend_from_slice(chunk);
        let mut frames = Vec::new();
        loop {
            if self.buf.len() < 5 {
                break;
            }
            let flag = self.buf[0];
            if flag != 0 && flag != 1 {
                return Err(WireError::Invalid(format!("invalid gRPC flag {flag}")));
            }
            let len =
                u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
            if len > self.max_frame_bytes {
                return Err(WireError::FrameTooLarge);
            }
            if self.buf.len() < 5 + len {
                break;
            }
            let payload: Vec<u8> = self.buf.drain(..5 + len).skip(5).collect();
            if flag == 1 {
                if payload.is_empty() {
                    return Err(WireError::Invalid("empty compressed gRPC frame".into()));
                }
                let mut decoder = GzDecoder::new(&payload[..]);
                let mut decompressed = Vec::new();
                decoder
                    .by_ref()
                    .take((self.max_frame_bytes as u64) + 1)
                    .read_to_end(&mut decompressed)
                    .map_err(|e| WireError::Invalid(format!("gzip decode failed: {e}")))?;
                if decompressed.len() > self.max_frame_bytes {
                    return Err(WireError::FrameTooLarge);
                }
                frames.push(decompressed);
            } else {
                frames.push(payload);
            }
        }
        Ok(frames)
    }

    pub fn finish(&self) -> Result<(), WireError> {
        if !self.buf.is_empty() {
            return Err(WireError::TruncatedStream);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct RequestMetadataOptions {
    pub client_instance_id: Option<String>,
    pub subscription_tier: bool,
    pub image_generation: bool,
    pub music_generation: bool,
    pub video_generation: bool,
}

pub fn build_request_metadata(opts: &RequestMetadataOptions) -> Vec<u8> {
    let mut out = Vec::new();
    let mut trigger = Vec::new();
    push_varint_field(&mut trigger, 1, 1);
    push_bytes_field(&mut out, 1, &trigger);

    let mut iface_lang = Vec::new();
    push_string_field(&mut iface_lang, 1, "en");
    push_bytes_field(&mut out, 2, &iface_lang);

    let mut ver = Vec::new();
    push_string_field(&mut ver, 1, NATIVE_VERSION);
    push_bytes_field(&mut out, 3, &ver);

    push_varint_field(&mut out, 4, 21);
    push_string_field(&mut out, 7, "en");
    push_varint_field(&mut out, 5, 1);

    let mut caps: Vec<u64> = Vec::new();
    let mut push_cap = |c: u64| {
        if !caps.contains(&c) {
            caps.push(c);
        }
    };
    if opts.image_generation {
        for &c in IMAGE_GENERATION_CAPABILITIES {
            push_cap(c);
        }
    }
    if opts.music_generation {
        for &c in MUSIC_GENERATION_CAPABILITIES {
            push_cap(c);
        }
    }
    if opts.video_generation {
        for &c in VIDEO_GENERATION_CAPABILITIES {
            push_cap(c);
        }
    }
    if opts.subscription_tier {
        push_cap(SUBSCRIPTION_CAPABILITY_USER_TIER);
    }
    if !caps.is_empty() {
        let mut packed = Vec::new();
        for c in caps {
            encode_varint(c, &mut packed);
        }
        let mut cap_wrap = Vec::new();
        push_bytes_field(&mut cap_wrap, 2, &packed);
        push_bytes_field(&mut out, 6, &cap_wrap);
    }
    if let Some(id) = &opts.client_instance_id {
        push_string_field(&mut out, 23, id);
    }
    out
}

#[derive(Debug, Clone)]
pub struct UploadedAttachment {
    pub blob_id: String,
    pub mime_type: String,
}

pub fn attachment_extension(mime: &str) -> Option<(&'static str, &'static str)> {
    match mime {
        "image/png" => Some(("image", "png")),
        "image/jpeg" => Some(("image", "jpg")),
        "image/webp" => Some(("image", "webp")),
        "image/gif" => Some(("image", "gif")),
        "audio/mpeg" => Some(("audio", "mp3")),
        "audio/wav" => Some(("audio", "wav")),
        "audio/mp4" => Some(("audio", "m4a")),
        "audio/aac" => Some(("audio", "aac")),
        "audio/ogg" => Some(("audio", "ogg")),
        "audio/flac" => Some(("audio", "flac")),
        "audio/webm" => Some(("audio", "webm")),
        "video/mp4" => Some(("video", "mp4")),
        "video/webm" => Some(("video", "webm")),
        "video/quicktime" => Some(("video", "mov")),
        "video/mpeg" => Some(("video", "mpeg")),
        "application/pdf" => Some(("pdf", "pdf")),
        _ => None,
    }
}

#[derive(Debug, Clone)]
pub struct ProcessQueryParams<'a> {
    pub user_text: &'a str,
    pub system_text: Option<&'a str>,
    pub attachments: &'a [UploadedAttachment],
    pub mode_category: Option<u64>,
    pub thinking_level: Option<u64>,
    pub smart_model_selection: bool,
    pub temporary_chat: bool,
    pub allow_native_tools: bool,
    pub image_generation: bool,
    pub music_generation: bool,
    pub video_generation: bool,
    pub video_aspect_ratio: Option<&'a str>,
    pub video_format: Option<&'a str>,
    pub client_instance_id: &'a str,
}

pub fn build_process_query_wire(params: &ProcessQueryParams<'_>) -> Vec<u8> {
    let meta_opts = RequestMetadataOptions {
        client_instance_id: Some(params.client_instance_id.to_string()),
        subscription_tier: false,
        image_generation: params.image_generation,
        music_generation: params.music_generation,
        video_generation: params.video_generation,
    };
    let metadata = build_request_metadata(&meta_opts);

    let mut query = Vec::new();
    push_string_field(&mut query, 1, params.user_text);
    for (idx, att) in params.attachments.iter().enumerate() {
        let (kind, ext) = attachment_extension(&att.mime_type).unwrap_or(("file", "bin"));
        let file_type = if att.mime_type == "application/pdf" {
            11
        } else {
            1
        };
        let mut blob = Vec::new();
        push_string_field(&mut blob, 1, &att.blob_id);
        push_varint_field(&mut blob, 2, file_type);
        push_string_field(&mut blob, 3, &att.mime_type);
        push_varint_field(&mut blob, 4, 1);

        let mut attachment = Vec::new();
        push_bytes_field(&mut attachment, 1, &blob);
        push_string_field(&mut attachment, 2, &format!("{kind}-{}.{ext}", idx + 1));
        push_bytes_field(&mut query, 3, &attachment);
    }
    if params.music_generation {
        let mut inner = Vec::new();
        push_bytes_field(&mut inner, 3, &[]);
        let mut ctx = Vec::new();
        push_bytes_field(&mut ctx, 5, &inner);
        push_bytes_field(&mut query, 5, &ctx);
    } else if params.video_generation {
        let mut inner = Vec::new();
        push_bytes_field(&mut inner, 1, &[]);
        push_varint_field(&mut inner, 11, 3);
        let mut ctx = Vec::new();
        push_bytes_field(&mut ctx, 5, &inner);
        push_bytes_field(&mut query, 5, &ctx);
    }

    let mut req = Vec::new();
    push_bytes_field(&mut req, 1, &query);
    if params.video_generation {
        let mut m3 = Vec::new();
        push_string_field(&mut m3, 2, VIDEO_AUTO_MODEL_ID);
        push_bytes_field(&mut req, 3, &m3);
    }
    push_varint_field(&mut req, 5, 1);
    if params.image_generation || params.music_generation || params.video_generation {
        let mut tree = Vec::new();
        push_varint_field(&mut tree, 1, 1);
        push_bytes_field(&mut req, 8, &tree);
    }
    push_bytes_field(&mut req, 13, &metadata);
    push_varint_field(&mut req, 15, if params.allow_native_tools { 0 } else { 1 });
    if params.video_generation {
        push_varint_field(&mut req, 17, 2);
        push_varint_field(&mut req, 18, 1);
    }
    if params.music_generation {
        push_varint_field(&mut req, 26, FEATURE_MODE_MUSIC_GENERATION);
    }
    if let Some(sys) = params.system_text.filter(|s| !s.trim().is_empty()) {
        let mut s29 = Vec::new();
        push_string_field(&mut s29, 4, sys);
        push_bytes_field(&mut req, 29, &s29);
    }
    if params.temporary_chat {
        push_varint_field(&mut req, 31, 1);
    }
    if params.video_generation {
        let mut companions = Vec::new();
        let ar_id = match params.video_aspect_ratio {
            Some("9:16") => 17u64,
            _ => 16u64,
        };
        encode_varint(ar_id, &mut companions);
        if params.video_format == Some("gif") {
            encode_varint(66, &mut companions);
        }
        let mut c35 = Vec::new();
        push_bytes_field(&mut c35, 1, &companions);
        push_bytes_field(&mut req, 35, &c35);
    }
    push_varint_field(&mut req, 39, 1);
    push_varint_field(&mut req, 55, 0);
    push_varint_field(
        &mut req,
        56,
        if params.smart_model_selection { 1 } else { 0 },
    );

    if let Some(mode) = params.mode_category {
        push_varint_field(&mut req, 47, mode);
    }
    if let Some(thinking) = params.thinking_level {
        push_varint_field(&mut req, 48, thinking);
    }
    if params.music_generation {
        let mut packed = Vec::new();
        for &c in MUSIC_DESKTOP_CAPABILITIES {
            encode_varint(c, &mut packed);
        }
        let mut f7 = Vec::new();
        push_bytes_field(&mut f7, 7, &packed);
        let mut f3 = Vec::new();
        push_bytes_field(&mut f3, 3, &f7);
        push_bytes_field(&mut req, 51, &f3);
    }

    let mut initial = Vec::new();
    push_bytes_field(&mut initial, 1, &metadata);
    let mut ext1001 = Vec::new();
    push_bytes_field(&mut ext1001, 1, &req);
    push_bytes_field(&mut initial, 1001, &ext1001);
    push_bytes_field(&mut initial, 1004, &[]);

    let mut frame1 = Vec::new();
    push_varint_field(&mut frame1, 1, 1);
    push_bytes_field(&mut frame1, 1000, &initial);

    let mut f2_inner = Vec::new();
    push_string_field(&mut f2_inner, 1, params.user_text);
    let mut frame2 = Vec::new();
    push_varint_field(&mut frame2, 1, 1);
    push_bytes_field(&mut frame2, 1007, &f2_inner);

    let mut f3_inner = Vec::new();
    push_bytes_field(&mut f3_inner, 2, &[]);
    let mut frame3 = Vec::new();
    push_varint_field(&mut frame3, 1, 1);
    push_bytes_field(&mut frame3, 1007, &f3_inner);

    let mut wire = Vec::new();
    wire.extend_from_slice(&frame_grpc_message(&frame1));
    wire.extend_from_slice(&frame_grpc_message(&frame2));
    wire.extend_from_slice(&frame_grpc_message(&frame3));
    wire
}

#[derive(Debug, Clone, Default)]
pub struct DecodedGenerateFrame {
    pub text: Option<String>,
    pub thought_text: Option<String>,
    pub response_id: Option<String>,
    pub conversation_id: Option<String>,
    pub request_id: Option<String>,
    pub completed: bool,
    pub fallback: Option<u64>,
    pub attribution: Option<String>,
    pub downgrade_reason: Option<u64>,
    pub resolved_mode: Option<u64>,
    pub thinking_level: Option<u64>,
    pub has_tool_operations: bool,
    pub raw_inner: Vec<u8>,
}

pub fn decode_process_query_frame(frame: &[u8]) -> Result<Option<DecodedGenerateFrame>, WireError> {
    let outer = parse_fields(frame)?;
    let Some(wrapper_bytes) = first_bytes(&outer, 1003) else {
        return Ok(None);
    };
    let wrapper = parse_fields(wrapper_bytes)?;
    let Some(inner_bytes) = first_bytes(&wrapper, 1) else {
        return Ok(None);
    };
    let fields = parse_fields(inner_bytes)?;
    let mut out = DecodedGenerateFrame {
        completed: first_scalar(&fields, 9) == Some(1),
        fallback: first_scalar(&fields, 11),
        attribution: first_string(&fields, 30),
        downgrade_reason: first_scalar(&fields, 31),
        resolved_mode: first_scalar(&fields, 41),
        thinking_level: first_scalar(&fields, 42),
        has_tool_operations: fields.iter().any(|f| f.number == 7),
        raw_inner: inner_bytes.to_vec(),
        ..Default::default()
    };

    if let Some(ids_bytes) = first_bytes(&fields, 2) {
        if let Ok(id_fields) = parse_fields(ids_bytes) {
            out.conversation_id = first_string(&id_fields, 1);
            out.request_id = first_string(&id_fields, 2);
        }
    }

    if let Some(model_bytes) = first_bytes(&fields, 1) {
        let model_fields = parse_fields(model_bytes)?;
        out.response_id = first_string(&model_fields, 1);
        if let Some(display_bytes) = first_bytes(&model_fields, 2) {
            let display_fields = parse_fields(display_bytes)?;
            out.text = first_string(&display_fields, 1);
        }
        if let Some(t_bytes) = first_bytes(&model_fields, 12) {
            if let Ok(s) = std::str::from_utf8(t_bytes) {
                if !s.is_empty() {
                    out.thought_text = Some(s.to_string());
                }
            } else if let Ok(tf) = parse_fields(t_bytes) {
                out.thought_text = first_string(&tf, 1);
            }
        }
    }

    Ok(Some(out))
}

/// Build GetUserStatusRequest advertising ENABLE_USER_SUBSCRIPTION_TIER (529).
pub fn build_get_user_status_request() -> Vec<u8> {
    let meta = build_request_metadata(&RequestMetadataOptions {
        subscription_tier: true,
        ..Default::default()
    });
    let mut out = Vec::new();
    push_bytes_field(&mut out, 1, &meta);
    out
}

/// Decode GetUserStatusResponse.user_subscription_tier (field 21).
pub fn decode_user_subscription_tier(payload: &[u8]) -> Option<&'static str> {
    let fields = parse_fields(payload).ok()?;
    match first_scalar(&fields, 21)? {
        1 => Some("free"),
        2 => Some("pro"),
        3 => Some("ultra"),
        4 => Some("plus"),
        5 => Some("ultra_neon"),
        _ => None,
    }
}

/// Decode GetUsageInfoResponse and return the earliest future reset deadline in epoch ms.
pub fn decode_earliest_quota_reset_ms(payload: &[u8], now_ms: i64) -> Option<i64> {
    let fields = parse_fields(payload).ok()?;
    let mut earliest: Option<i64> = None;
    for f in fields.iter().filter(|f| f.number == 3 && f.wire == 2) {
        let Ok(group) = parse_fields(f.payload) else {
            continue;
        };
        for info_f in group.iter().filter(|f| f.number == 2 && f.wire == 2) {
            let Ok(info) = parse_fields(info_f.payload) else {
                continue;
            };
            if let Some(ts_bytes) = first_bytes(&info, 1) {
                if let Ok(ts_fields) = parse_fields(ts_bytes) {
                    if let Some(secs) = first_scalar(&ts_fields, 1) {
                        let nanos = first_scalar(&ts_fields, 2).unwrap_or(0);
                        let ms = (secs as i64)
                            .saturating_mul(1000)
                            .saturating_add((nanos / 1_000_000) as i64);
                        if ms > now_ms {
                            earliest = Some(match earliest {
                                Some(prev) => prev.min(ms),
                                None => ms,
                            });
                        }
                    }
                }
            }
        }
    }
    earliest
}

pub fn build_delete_conversation_request(conversation_id: &str) -> Vec<u8> {
    let mut out = Vec::new();
    push_string_field(&mut out, 1, conversation_id);
    out
}

pub fn build_download_generated_image_request(ticket: &[u8]) -> Vec<u8> {
    let meta = build_request_metadata(&RequestMetadataOptions {
        image_generation: true,
        ..Default::default()
    });
    let mut out = Vec::new();
    push_bytes_field(&mut out, 1, ticket);
    push_bytes_field(&mut out, 2, &meta);
    push_varint_field(&mut out, 3, 1);
    out
}

#[derive(Debug, Clone)]
pub enum DownloadImageRpcResult {
    Url(String),
    ResourceExhausted,
    NoUrl,
}

pub fn decode_download_generated_image_response(
    payload: &[u8],
) -> Result<DownloadImageRpcResult, WireError> {
    let fields = parse_fields(payload)?;
    if first_scalar(&fields, 3) == Some(1) {
        return Ok(DownloadImageRpcResult::ResourceExhausted);
    }
    if let Some(url) = first_string(&fields, 1) {
        return Ok(DownloadImageRpcResult::Url(url));
    }
    Ok(DownloadImageRpcResult::NoUrl)
}

#[derive(Debug, Clone)]
pub struct GeneratedImageAsset {
    pub url: String,
    pub mime_type: Option<String>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub download_ticket: Option<Vec<u8>>,
}

/// Decode ImageGenerationBlock (MessageNode field 21 -> GeneratedImage field 1).
pub fn decode_generated_images(inner_response: &[u8]) -> Vec<GeneratedImageAsset> {
    let mut images = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let Ok(fields) = parse_fields(inner_response) else {
        return images;
    };
    for model in fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let Ok(mf) = parse_fields(model.payload) else {
            continue;
        };
        for tree in mf.iter().filter(|f| f.number == 5 && f.wire == 2) {
            let Ok(tf) = parse_fields(tree.payload) else {
                continue;
            };
            for node in tf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                let Ok(nf) = parse_fields(node.payload) else {
                    continue;
                };
                for block in nf.iter().filter(|f| f.number == 21 && f.wire == 2) {
                    let Ok(bf) = parse_fields(block.payload) else {
                        continue;
                    };
                    for img in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        let Ok(igf) = parse_fields(img.payload) else {
                            continue;
                        };
                        let preview_url = first_string(&igf, 1);
                        let download_url = first_string(&igf, 2);
                        let att8 = first_bytes(&igf, 8).and_then(|b| parse_fields(b).ok());
                        let att8_url = att8.as_ref().and_then(|f| first_string(f, 4));
                        let mime_type = att8.as_ref().and_then(|f| first_string(f, 12));
                        let url = download_url.or(att8_url).or(preview_url);
                        let Some(url) = url else { continue };
                        if !seen.insert(url.clone()) {
                            continue;
                        }
                        let (width, height) = first_bytes(&igf, 14)
                            .and_then(|b| parse_fields(b).ok())
                            .map(|sz| {
                                (
                                    first_scalar(&sz, 1).map(|v| v as u32),
                                    first_scalar(&sz, 2).map(|v| v as u32),
                                )
                            })
                            .unwrap_or((None, None));
                        let download_ticket = first_bytes(&igf, 3)
                            .filter(|b| !b.is_empty() && b.len() <= 128 * 1024)
                            .map(|b| b.to_vec());
                        images.push(GeneratedImageAsset {
                            url,
                            mime_type,
                            width,
                            height,
                            download_ticket,
                        });
                    }
                }
            }
        }
    }
    images
}

#[derive(Debug, Clone)]
pub struct GeneratedMusicAsset {
    pub audio_url: Option<String>,
    pub audio_filename: Option<String>,
    pub video_url: Option<String>,
    pub video_filename: Option<String>,
    pub cover_url: Option<String>,
    pub duration_ms: Option<u64>,
}

/// Decode MusicGenerationBlock (MessageNode field 38 -> field 1 -> field 1).
pub fn decode_generated_music(inner_response: &[u8]) -> Vec<GeneratedMusicAsset> {
    let mut tracks = Vec::new();
    let Ok(fields) = parse_fields(inner_response) else {
        return tracks;
    };
    for model in fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let Ok(mf) = parse_fields(model.payload) else {
            continue;
        };
        for tree in mf.iter().filter(|f| f.number == 5 && f.wire == 2) {
            let Ok(tf) = parse_fields(tree.payload) else {
                continue;
            };
            for node in tf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                let Ok(nf) = parse_fields(node.payload) else {
                    continue;
                };
                for block in nf.iter().filter(|f| f.number == 38 && f.wire == 2) {
                    let Ok(bf) = parse_fields(block.payload) else {
                        continue;
                    };
                    for wrap in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        let Ok(wf) = parse_fields(wrap.payload) else {
                            continue;
                        };
                        for trk_f in wf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                            let Ok(trk) = parse_fields(trk_f.payload) else {
                                continue;
                            };
                            let primary_url = first_string(&trk, 1);
                            let cover_url = first_string(&trk, 2);
                            let duration_ms = first_bytes(&trk, 3)
                                .and_then(|b| parse_fields(b).ok())
                                .and_then(|m3| {
                                    first_bytes(&m3, 1).and_then(|b| parse_fields(b).ok())
                                })
                                .and_then(|dur| {
                                    let secs = first_scalar(&dur, 1)?;
                                    let nanos = first_scalar(&dur, 2).unwrap_or(0);
                                    Some(
                                        secs.saturating_mul(1000).saturating_add(nanos / 1_000_000),
                                    )
                                });

                            let mut audio_url = None;
                            let mut audio_filename = None;
                            let mut video_url = None;
                            let mut video_filename = None;

                            if let Some(opts8) =
                                first_bytes(&trk, 8).and_then(|b| parse_fields(b).ok())
                            {
                                for opt_f in opts8.iter().filter(|f| f.number == 1 && f.wire == 2) {
                                    let Ok(opt) = parse_fields(opt_f.payload) else {
                                        continue;
                                    };
                                    let Some(opt_url) = first_string(&opt, 1) else {
                                        continue;
                                    };
                                    let mime = first_string(&opt, 6)
                                        .map(|s| s.trim().to_ascii_lowercase())
                                        .unwrap_or_default();
                                    let kind = first_scalar(&opt, 7);
                                    let fname = first_string(&opt, 8);
                                    if mime == "audio/mpeg" || (mime.is_empty() && kind == Some(2))
                                    {
                                        if audio_url.is_none() {
                                            audio_url = Some(opt_url);
                                            audio_filename = fname;
                                        }
                                    } else if mime == "video/mp4"
                                        || (mime.is_empty() && kind == Some(1))
                                    {
                                        if video_url.is_none() {
                                            video_url = Some(opt_url);
                                            video_filename = fname;
                                        }
                                    }
                                }
                            }
                            if video_url.is_none() {
                                video_url = primary_url;
                            }
                            if audio_url.is_some() || video_url.is_some() {
                                tracks.push(GeneratedMusicAsset {
                                    audio_url,
                                    audio_filename,
                                    video_url,
                                    video_filename,
                                    cover_url,
                                    duration_ms,
                                });
                            }
                        }
                    }
                }
            }
        }
    }
    tracks
}

pub fn build_get_conversation_turn_request(
    conversation_id: &str,
    request_id: &str,
    response_id: Option<&str>,
    client_instance_id: &str,
) -> Vec<u8> {
    let mut out = Vec::new();
    push_string_field(&mut out, 1, conversation_id);
    push_string_field(&mut out, 2, request_id);
    if let Some(rid) = response_id.filter(|s| !s.is_empty()) {
        push_string_field(&mut out, 3, rid);
    }
    let mut tree = Vec::new();
    push_varint_field(&mut tree, 1, 1);
    push_bytes_field(&mut out, 4, &tree);
    let meta = build_request_metadata(&RequestMetadataOptions {
        client_instance_id: Some(client_instance_id.to_string()),
        video_generation: true,
        ..Default::default()
    });
    push_bytes_field(&mut out, 6, &meta);
    out
}

#[derive(Debug, Clone)]
pub struct GeneratedVideoAsset {
    pub url: String,
    pub gif_url: Option<String>,
    pub thumbnail_url: Option<String>,
    pub duration_ms: Option<u64>,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub filename: Option<String>,
}

#[derive(Debug, Clone)]
pub struct VideoBlockError {
    pub error_type: u64,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct DecodedVideoState {
    pub videos: Vec<GeneratedVideoAsset>,
    pub gifs: Vec<GeneratedVideoAsset>,
    pub pending: bool,
    pub errors: Vec<VideoBlockError>,
    pub attribution: Option<String>,
}

pub fn decode_video_blocks_from_fields(fields: &[Field<'_>]) -> DecodedVideoState {
    let mut state = DecodedVideoState::default();
    for model in fields.iter().filter(|f| f.number == 1 && f.wire == 2) {
        let Ok(mf) = parse_fields(model.payload) else {
            continue;
        };
        for tree in mf.iter().filter(|f| f.number == 5 && f.wire == 2) {
            let Ok(tf) = parse_fields(tree.payload) else {
                continue;
            };
            for node in tf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                let Ok(nf) = parse_fields(node.payload) else {
                    continue;
                };
                for block in nf.iter().filter(|f| f.number == 21 && f.wire == 2) {
                    let Ok(bf) = parse_fields(block.payload) else {
                        continue;
                    };
                    for img in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        let Ok(igf) = parse_fields(img.payload) else {
                            continue;
                        };
                        let att8 = first_bytes(&igf, 8).and_then(|b| parse_fields(b).ok());
                        let mime = att8.as_ref().and_then(|f| first_string(f, 12));
                        let content_uri = first_bytes(&igf, 11)
                            .and_then(|b| parse_fields(b).ok())
                            .and_then(|f| first_string(&f, 1));
                        let is_gif = mime.as_deref() == Some("image/gif")
                            || content_uri
                                .as_deref()
                                .is_some_and(|u| u.contains("generated_animated_image"));
                        if !is_gif {
                            continue;
                        }
                        let url = first_string(&igf, 2)
                            .or_else(|| att8.as_ref().and_then(|f| first_string(f, 4)))
                            .or_else(|| first_string(&igf, 1));
                        if let Some(url) = url {
                            let (w, h) = first_bytes(&igf, 14)
                                .and_then(|b| parse_fields(b).ok())
                                .map(|sz| {
                                    (
                                        first_scalar(&sz, 1).map(|v| v as u32),
                                        first_scalar(&sz, 2).map(|v| v as u32),
                                    )
                                })
                                .unwrap_or((None, None));
                            state.gifs.push(GeneratedVideoAsset {
                                url: url.clone(),
                                gif_url: Some(url),
                                thumbnail_url: None,
                                duration_ms: None,
                                width: w,
                                height: h,
                                filename: att8.as_ref().and_then(|f| first_string(f, 3)),
                            });
                        }
                    }
                }
                for block in nf.iter().filter(|f| f.number == 38 && f.wire == 2) {
                    let Ok(bf) = parse_fields(block.payload) else {
                        continue;
                    };
                    for vid in bf.iter().filter(|f| f.number == 1 && f.wire == 2) {
                        let Ok(vf) = parse_fields(vid.payload) else {
                            continue;
                        };
                        for sf in &vf {
                            match (sf.number, sf.wire) {
                                (1, 2) => {
                                    let Ok(av) = parse_fields(sf.payload) else {
                                        continue;
                                    };
                                    let serving_url = first_string(&av, 1);
                                    let thumbnail_url = first_string(&av, 2);
                                    let duration_ms = first_bytes(&av, 3)
                                        .and_then(|b| parse_fields(b).ok())
                                        .and_then(|m3| {
                                            first_bytes(&m3, 1).and_then(|b| parse_fields(b).ok())
                                        })
                                        .and_then(|dur| {
                                            let secs = first_scalar(&dur, 1)?;
                                            let nanos = first_scalar(&dur, 2).unwrap_or(0);
                                            Some(
                                                secs.saturating_mul(1000)
                                                    .saturating_add(nanos / 1_000_000),
                                            )
                                        });
                                    let anim_att = first_bytes(&av, 9)
                                        .and_then(|b| parse_fields(b).ok())
                                        .and_then(|f9| {
                                            first_bytes(&f9, 1).and_then(|b| parse_fields(b).ok())
                                        });
                                    let gif_url =
                                        anim_att.as_ref().and_then(|f| first_string(f, 4));
                                    let gif_name =
                                        anim_att.as_ref().and_then(|f| first_string(f, 3));
                                    if let Some(url) = serving_url {
                                        state.videos.push(GeneratedVideoAsset {
                                            url,
                                            gif_url: gif_url.clone(),
                                            thumbnail_url,
                                            duration_ms,
                                            width: None,
                                            height: None,
                                            filename: None,
                                        });
                                    }
                                    if let Some(gurl) = gif_url {
                                        state.gifs.push(GeneratedVideoAsset {
                                            url: gurl.clone(),
                                            gif_url: Some(gurl),
                                            thumbnail_url: None,
                                            duration_ms,
                                            width: None,
                                            height: None,
                                            filename: gif_name,
                                        });
                                    }
                                }
                                (2, 2) => {
                                    state.pending = true;
                                }
                                (3, 2) => {
                                    if let Ok(ef) = parse_fields(sf.payload) {
                                        let error_type = first_scalar(&ef, 1).unwrap_or(0);
                                        let message = first_string(&ef, 2);
                                        state.errors.push(VideoBlockError {
                                            error_type,
                                            message,
                                        });
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
    }
    state
}

pub fn decode_conversation_turn_videos(payload: &[u8]) -> Result<DecodedVideoState, WireError> {
    let top = parse_fields(payload)?;
    let Some(turn_bytes) = first_bytes(&top, 1) else {
        return Ok(DecodedVideoState::default());
    };
    let turn = parse_fields(turn_bytes)?;
    let Some(resp_bytes) = first_bytes(&turn, 4) else {
        return Ok(DecodedVideoState::default());
    };
    let resp_fields = parse_fields(resp_bytes)?;
    let mut state = decode_video_blocks_from_fields(&resp_fields);
    state.attribution = first_string(&resp_fields, 17).or_else(|| first_string(&resp_fields, 30));
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    #[test]
    fn varint_and_fields_roundtrip() {
        let mut msg = Vec::new();
        push_varint_field(&mut msg, 1, 150);
        push_string_field(&mut msg, 2, "gemini-neon");
        push_varint_field(&mut msg, 47, 3);
        let parsed = parse_fields(&msg).unwrap();
        assert_eq!(first_scalar(&parsed, 1), Some(150));
        assert_eq!(first_string(&parsed, 2).as_deref(), Some("gemini-neon"));
        assert_eq!(first_scalar(&parsed, 47), Some(3));
    }

    #[test]
    fn grpc_frame_reader_handles_split_and_gzip_frames() {
        let f1 = frame_grpc_message(b"hello");
        let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
        enc.write_all(b"compressed-payload").unwrap();
        let gz = enc.finish().unwrap();
        let mut f2 = Vec::with_capacity(5 + gz.len());
        f2.push(1u8);
        f2.extend_from_slice(&(gz.len() as u32).to_be_bytes());
        f2.extend_from_slice(&gz);

        let mut combined = Vec::new();
        combined.extend_from_slice(&f1);
        combined.extend_from_slice(&f2);

        let mut reader = GrpcFrameReader::new(1024 * 1024);
        let mut got = Vec::new();
        for chunk in combined.chunks(3) {
            got.extend(reader.push(chunk).unwrap());
        }
        reader.finish().unwrap();
        assert_eq!(got, vec![b"hello".to_vec(), b"compressed-payload".to_vec()]);
    }

    #[test]
    fn process_query_wire_contains_three_valid_frames() {
        let wire = build_process_query_wire(&ProcessQueryParams {
            system_text: None,
            user_text: "hello world",
            attachments: &[],
            mode_category: Some(3),
            thinking_level: Some(2),
            smart_model_selection: false,
            temporary_chat: false,
            allow_native_tools: false,
            image_generation: false,
            music_generation: false,
            video_generation: false,
            video_aspect_ratio: None,
            video_format: None,
            client_instance_id: "00000000-0000-4000-8000-000000000001",
        });
        let mut reader = GrpcFrameReader::new(1024 * 1024);
        let frames = reader.push(&wire).unwrap();
        reader.finish().unwrap();
        assert_eq!(frames.len(), 3);
        let f1 = parse_fields(&frames[0]).unwrap();
        assert_eq!(first_scalar(&f1, 1), Some(1));
        assert!(first_bytes(&f1, 1000).is_some());
    }

    #[test]
    fn decode_generate_frame_extracts_text_mode_and_attribution() {
        let mut display = Vec::new();
        push_string_field(&mut display, 1, "Hi there!");
        let mut model = Vec::new();
        push_string_field(&mut model, 1, "resp_1");
        push_bytes_field(&mut model, 2, &display);

        let mut ids = Vec::new();
        push_string_field(&mut ids, 1, "conv_1");
        push_string_field(&mut ids, 2, "req_1");

        let mut inner = Vec::new();
        push_bytes_field(&mut inner, 1, &model);
        push_bytes_field(&mut inner, 2, &ids);
        push_varint_field(&mut inner, 9, 1);
        push_string_field(&mut inner, 30, "Gemini 4 Neon");
        push_varint_field(&mut inner, 41, 3);
        push_varint_field(&mut inner, 42, 2);

        let mut wrapper = Vec::new();
        push_bytes_field(&mut wrapper, 1, &inner);
        let mut outer = Vec::new();
        push_bytes_field(&mut outer, 1003, &wrapper);

        let decoded = decode_process_query_frame(&outer).unwrap().unwrap();
        assert_eq!(decoded.text.as_deref(), Some("Hi there!"));
        assert_eq!(decoded.conversation_id.as_deref(), Some("conv_1"));
        assert_eq!(decoded.request_id.as_deref(), Some("req_1"));
        assert_eq!(decoded.response_id.as_deref(), Some("resp_1"));
        assert!(decoded.completed);
        assert_eq!(decoded.resolved_mode, Some(3));
        assert_eq!(decoded.attribution.as_deref(), Some("Gemini 4 Neon"));
    }

    #[test]
    fn decode_subscription_tier_maps_known_values() {
        let mut p = Vec::new();
        push_varint_field(&mut p, 21, 2);
        assert_eq!(decode_user_subscription_tier(&p), Some("pro"));
        let mut p3 = Vec::new();
        push_varint_field(&mut p3, 21, 3);
        assert_eq!(decode_user_subscription_tier(&p3), Some("ultra"));
        let mut p1 = Vec::new();
        push_varint_field(&mut p1, 21, 1);
        assert_eq!(decode_user_subscription_tier(&p1), Some("free"));
    }
}
