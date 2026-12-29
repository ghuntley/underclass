// Adapted from ShawTim/gemini-app2api (MIT License, Copyright (c) 2026 shawtim).
// Pure OpenAI Chat Completions & Responses request/response translation for Gemini RobinService.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

const FENCE: &str = "```";
use std::collections::{HashMap, HashSet};

pub const MAX_ATTACHMENTS: usize = 24;
pub const MAX_ATTACHMENT_BYTES: usize = 20 * 1024 * 1024;
pub const MAX_TOOLS: usize = 256;
pub const MAX_TOOL_CALLS_PER_TURN: usize = 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelSpec {
    pub id: &'static str,
    pub mode_category: Option<u64>,
    pub smart_selection: bool,
    pub temporary_chat: bool,
    pub expected_attribution_needle: Option<&'static str>,
}

pub fn resolve_model_spec(raw: &str) -> Option<ModelSpec> {
    let norm = raw.trim().to_ascii_lowercase();
    let norm = norm.strip_prefix("models/").unwrap_or(&norm);
    match norm {
        "gemini-neon" => Some(ModelSpec {
            id: "gemini-neon",
            mode_category: Some(3),
            smart_selection: false,
            temporary_chat: false,
            expected_attribution_needle: Some("neon"),
        }),
        "gemini-carbon" => Some(ModelSpec {
            id: "gemini-carbon",
            mode_category: Some(8),
            smart_selection: false,
            temporary_chat: false,
            expected_attribution_needle: Some("carbon"),
        }),
        "gemini-helium" => Some(ModelSpec {
            id: "gemini-helium",
            mode_category: Some(1),
            smart_selection: false,
            temporary_chat: false,
            expected_attribution_needle: Some("helium"),
        }),
        "gemini-auto" => Some(ModelSpec {
            id: "gemini-auto",
            mode_category: None,
            smart_selection: true,
            temporary_chat: true,
            expected_attribution_needle: None,
        }),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TranslateError {
    BadRequest(String),
    Unprocessable(String),
    UpstreamProtocol(String),
}

#[derive(Debug, Clone)]
pub struct InlineAttachment {
    pub mime_type: String,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct DeclaredTool {
    pub name: String,
    pub description: Option<String>,
    pub parameters: Value,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolChoice {
    Auto,
    None,
    Required,
    Named(String),
}

#[derive(Debug, Clone)]
pub enum StructuredOutput {
    JsonObject,
    JsonSchema { name: String, schema: Value },
}

#[derive(Debug, Clone)]
pub struct NormalizedTurn {
    pub model: ModelSpec,
    pub system_text: Option<String>,
    pub prompt: String,
    pub attachments: Vec<InlineAttachment>,
    pub thinking_level: Option<u64>,
    pub tools: Vec<DeclaredTool>,
    pub tool_choice: ToolChoice,
    pub parallel_tool_calls: bool,
    pub structured_output: Option<StructuredOutput>,
    pub stream: bool,
    pub is_responses_api: bool,
}

pub fn resolve_thinking_level(
    body: &Value,
    spec: ModelSpec,
) -> Result<Option<u64>, TranslateError> {
    if spec.smart_selection {
        return Ok(None);
    }
    if let Some(level) = body.get("thinking_level").and_then(Value::as_u64) {
        if level == 3 {
            return Err(TranslateError::Unprocessable(
                "thinking_level 3 (async Deep Think) is not supported".into(),
            ));
        }
        if level > 4 {
            return Err(TranslateError::BadRequest(format!(
                "invalid thinking_level: {level}"
            )));
        }
        return Ok(Some(level));
    }
    let effort = body
        .get("reasoning_effort")
        .and_then(Value::as_str)
        .or_else(|| {
            body.get("reasoning")
                .and_then(|r| r.get("effort"))
                .and_then(Value::as_str)
        });
    let level = match effort.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None => 2,
        Some("none" | "minimal") => 0,
        Some("low") => 1,
        Some("medium") => 4,
        Some("high" | "xhigh") => 2,
        Some(other) => {
            return Err(TranslateError::BadRequest(format!(
                "unsupported reasoning effort: {other}"
            )));
        }
    };
    Ok(Some(level))
}

pub fn decode_data_url(url: &str) -> Result<(String, Vec<u8>), TranslateError> {
    let rest = url.strip_prefix("data:").ok_or_else(|| {
        TranslateError::BadRequest("only inline base64 data: URLs are supported for media".into())
    })?;
    let (meta, payload) = rest
        .split_once(',')
        .ok_or_else(|| TranslateError::BadRequest("malformed data URL (missing comma)".into()))?;
    if !meta.to_ascii_lowercase().contains(";base64") {
        return Err(TranslateError::BadRequest(
            "media data URL must be base64 encoded".into(),
        ));
    }
    let mime = meta
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if crate::gemini::wire::attachment_extension(&mime).is_none() {
        return Err(TranslateError::BadRequest(format!(
            "unsupported media MIME type: {mime}"
        )));
    }
    let bytes = BASE64
        .decode(payload.trim())
        .map_err(|_| TranslateError::BadRequest("invalid base64 media payload".into()))?;
    if bytes.is_empty() || bytes.len() > MAX_ATTACHMENT_BYTES {
        return Err(TranslateError::BadRequest(
            "attachment size out of bounds (max 20 MiB)".into(),
        ));
    }
    Ok((mime, bytes))
}

fn push_attachment(
    attachments: &mut Vec<InlineAttachment>,
    mime: String,
    data: Vec<u8>,
) -> Result<usize, TranslateError> {
    if attachments.len() >= MAX_ATTACHMENTS {
        return Err(TranslateError::BadRequest(format!(
            "too many attachments (max {MAX_ATTACHMENTS})"
        )));
    }
    attachments.push(InlineAttachment {
        mime_type: mime,
        data,
    });
    Ok(attachments.len())
}

fn parse_tools(body: &Value) -> Result<(Vec<DeclaredTool>, ToolChoice, bool), TranslateError> {
    let mut tools = Vec::new();
    let mut seen = HashSet::new();
    if let Some(arr) = body.get("tools").and_then(Value::as_array) {
        if arr.len() > MAX_TOOLS {
            return Err(TranslateError::BadRequest(format!(
                "too many tools declared (max {MAX_TOOLS})"
            )));
        }
        for item in arr {
            let kind = item.get("type").and_then(Value::as_str).unwrap_or("");
            if kind != "function" {
                return Err(TranslateError::BadRequest(format!(
                    "unsupported tool type: {kind}"
                )));
            }
            let func = item.get("function").unwrap_or(item);
            let name = func
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| TranslateError::BadRequest("function tool missing name".into()))?
                .to_string();
            if !seen.insert(name.clone()) {
                return Err(TranslateError::BadRequest(format!(
                    "duplicate tool name: {name}"
                )));
            }
            let description = func
                .get("description")
                .and_then(Value::as_str)
                .map(String::from);
            let parameters = func
                .get("parameters")
                .cloned()
                .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
            tools.push(DeclaredTool {
                name,
                description,
                parameters,
            });
        }
    }

    let tool_choice = match body.get("tool_choice") {
        None | Some(Value::Null) => ToolChoice::Auto,
        Some(Value::String(s)) => match s.as_str() {
            "auto" => ToolChoice::Auto,
            "none" => ToolChoice::None,
            "required" => {
                if tools.is_empty() {
                    return Err(TranslateError::BadRequest(
                        "tool_choice=required requires declared tools".into(),
                    ));
                }
                ToolChoice::Required
            }
            other => {
                return Err(TranslateError::BadRequest(format!(
                    "unsupported tool_choice: {other}"
                )));
            }
        },
        Some(Value::Object(obj)) => {
            let name = obj
                .get("function")
                .and_then(|f| f.get("name"))
                .and_then(Value::as_str)
                .or_else(|| obj.get("name").and_then(Value::as_str))
                .ok_or_else(|| {
                    TranslateError::BadRequest("named tool_choice missing function name".into())
                })?;
            if !seen.contains(name) {
                return Err(TranslateError::BadRequest(format!(
                    "tool_choice references undeclared tool: {name}"
                )));
            }
            ToolChoice::Named(name.to_string())
        }
        _ => {
            return Err(TranslateError::BadRequest("invalid tool_choice".into()));
        }
    };

    let parallel_tool_calls = body
        .get("parallel_tool_calls")
        .and_then(Value::as_bool)
        .unwrap_or(true);

    Ok((tools, tool_choice, parallel_tool_calls))
}

fn parse_structured_output(
    body: &Value,
    is_responses: bool,
) -> Result<Option<StructuredOutput>, TranslateError> {
    let fmt = if is_responses {
        body.get("text").and_then(|t| t.get("format"))
    } else {
        body.get("response_format")
    };
    let Some(obj) = fmt.and_then(Value::as_object) else {
        return Ok(None);
    };
    let kind = obj.get("type").and_then(Value::as_str).unwrap_or("text");
    match kind {
        "text" => Ok(None),
        "json_object" => Ok(Some(StructuredOutput::JsonObject)),
        "json_schema" => {
            let inner = obj
                .get("json_schema")
                .and_then(Value::as_object)
                .unwrap_or(obj);
            let name = inner
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("response")
                .to_string();
            let schema = inner
                .get("schema")
                .cloned()
                .ok_or_else(|| TranslateError::BadRequest("json_schema missing schema".into()))?;
            Ok(Some(StructuredOutput::JsonSchema { name, schema }))
        }
        other => Err(TranslateError::BadRequest(format!(
            "unsupported response format type: {other}"
        ))),
    }
}

fn extract_content_parts(
    content: &Value,
    attachments: &mut Vec<InlineAttachment>,
) -> Result<String, TranslateError> {
    match content {
        Value::Null => Ok(String::new()),
        Value::String(s) => Ok(s.clone()),
        Value::Array(parts) => {
            let mut buf = Vec::new();
            for part in parts {
                let Some(obj) = part.as_object() else {
                    continue;
                };
                let kind = obj.get("type").and_then(Value::as_str).unwrap_or("");
                match kind {
                    "text" | "input_text" | "output_text" => {
                        if let Some(t) = obj.get("text").and_then(Value::as_str) {
                            if !t.is_empty() {
                                buf.push(t.to_string());
                            }
                        }
                    }
                    "image_url" | "input_image" => {
                        let url = obj
                            .get("image_url")
                            .and_then(|v| {
                                v.as_str().or_else(|| v.get("url").and_then(Value::as_str))
                            })
                            .ok_or_else(|| {
                                TranslateError::BadRequest("image part missing image_url".into())
                            })?;
                        let (mime, data) = decode_data_url(url)?;
                        let idx = push_attachment(attachments, mime, data)?;
                        buf.push(format!("[Attached image #{idx}]"));
                    }
                    "file" | "input_file" => {
                        let file_obj = obj.get("file").and_then(Value::as_object).unwrap_or(obj);
                        let raw = file_obj
                            .get("file_data")
                            .and_then(Value::as_str)
                            .ok_or_else(|| {
                                TranslateError::BadRequest(
                                    "file attachment must provide inline base64 file_data".into(),
                                )
                            })?;
                        let (mime, data) = if raw.starts_with("data:") {
                            decode_data_url(raw)?
                        } else {
                            let bytes = BASE64.decode(raw.trim()).map_err(|_| {
                                TranslateError::BadRequest("invalid base64 file_data".into())
                            })?;
                            if bytes.is_empty() || bytes.len() > MAX_ATTACHMENT_BYTES {
                                return Err(TranslateError::BadRequest(
                                    "file attachment size out of bounds".into(),
                                ));
                            }
                            ("application/pdf".to_string(), bytes)
                        };
                        let idx = push_attachment(attachments, mime, data)?;
                        buf.push(format!("[Attached file #{idx}]"));
                    }
                    "input_audio" => {
                        let audio = obj
                            .get("input_audio")
                            .and_then(Value::as_object)
                            .ok_or_else(|| {
                                TranslateError::BadRequest("input_audio missing object".into())
                            })?;
                        let raw = audio.get("data").and_then(Value::as_str).ok_or_else(|| {
                            TranslateError::BadRequest("input_audio missing data".into())
                        })?;
                        let fmt = audio
                            .get("format")
                            .and_then(Value::as_str)
                            .unwrap_or("mp3")
                            .to_ascii_lowercase();
                        let mime = match fmt.as_str() {
                            "mp3" => "audio/mpeg",
                            "wav" => "audio/wav",
                            "ogg" => "audio/ogg",
                            "flac" => "audio/flac",
                            "m4a" | "mp4" => "audio/mp4",
                            "aac" => "audio/aac",
                            "webm" => "audio/webm",
                            other => {
                                return Err(TranslateError::BadRequest(format!(
                                    "unsupported audio format: {other}"
                                )));
                            }
                        };
                        let bytes = BASE64.decode(raw.trim()).map_err(|_| {
                            TranslateError::BadRequest("invalid base64 audio data".into())
                        })?;
                        let idx = push_attachment(attachments, mime.to_string(), bytes)?;
                        buf.push(format!("[Attached audio #{idx}]"));
                    }
                    _ => {}
                }
            }
            Ok(buf.join("\n"))
        }
        _ => Ok(String::new()),
    }
}

fn build_tool_instruction(
    tools: &[DeclaredTool],
    choice: &ToolChoice,
    parallel: bool,
) -> Option<String> {
    if tools.is_empty() || *choice == ToolChoice::None {
        return None;
    }
    let mut lines = Vec::new();
    lines.push(
        "You have access to caller-executed function tools. Native built-in tools are disabled."
            .to_string(),
    );
    lines.push(format!(
        "To invoke a tool, emit a fenced block with language tag tool_call containing strict JSON:\n{FENCE}tool_call\n{{\"name\":\"<tool_name>\",\"arguments\":{{...}}}}\n{FENCE}"
    ));
    if parallel {
        lines.push("You may emit multiple tool_call blocks in one turn if needed. After emitting tool_call block(s), STOP immediately and wait for [Caller tool result]. Never fabricate tool results.".to_string());
    } else {
        lines.push("Emit at most ONE tool_call block in this turn, then STOP immediately and wait for [Caller tool result]. Never fabricate tool results.".to_string());
    }
    match choice {
        ToolChoice::Required => {
            lines.push("You MUST invoke at least one declared tool in this turn.".to_string());
        }
        ToolChoice::Named(name) => {
            lines.push(format!(
                "You MUST invoke the tool named \"{name}\" in this turn."
            ));
        }
        _ => {}
    }
    lines.push("Declared tools:".to_string());
    for t in tools {
        let spec = json!({
            "name": t.name,
            "description": t.description,
            "parameters": t.parameters,
        });
        lines.push(spec.to_string());
    }
    Some(lines.join("\n"))
}

fn build_structured_instruction(structured: &StructuredOutput) -> String {
    match structured {
        StructuredOutput::JsonObject => {
            "Respond with a single valid JSON object only, with no surrounding prose.".to_string()
        }
        StructuredOutput::JsonSchema { name, schema } => {
            format!(
                "Respond with a single valid JSON value matching the schema \"{name}\" with no surrounding prose:\n{}",
                schema
            )
        }
    }
}

/// Normalize either /v1/chat/completions or /v1/responses into a NormalizedTurn.
pub fn normalize_request(
    body: &Value,
    is_responses_api: bool,
) -> Result<NormalizedTurn, TranslateError> {
    if is_responses_api
        && body
            .get("previous_response_id")
            .is_some_and(|v| !v.is_null())
    {
        return Err(TranslateError::BadRequest(
            "previous_response_id is not supported; send full conversation input".into(),
        ));
    }

    let raw_model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("gemini-neon");
    let model = resolve_model_spec(raw_model).ok_or_else(|| {
        TranslateError::BadRequest(format!("unsupported Gemini model: {raw_model}"))
    })?;
    let thinking_level = resolve_thinking_level(body, model)?;
    let (tools, tool_choice, parallel_tool_calls) = parse_tools(body)?;
    let structured_output = parse_structured_output(body, is_responses_api)?;
    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);

    let mut system_blocks: Vec<String> = Vec::new();
    let mut conv_blocks: Vec<String> = Vec::new();
    let mut attachments: Vec<InlineAttachment> = Vec::new();

    if is_responses_api {
        if let Some(inst) = body.get("instructions").and_then(Value::as_str) {
            if !inst.trim().is_empty() {
                system_blocks.push(inst.to_string());
            }
        }
        match body.get("input") {
            Some(Value::String(s)) => {
                conv_blocks.push(format!("[User]\n{s}"));
            }
            Some(Value::Array(items)) => {
                for item in items {
                    let Some(obj) = item.as_object() else {
                        continue;
                    };
                    let item_type = obj.get("type").and_then(Value::as_str).unwrap_or("message");
                    match item_type {
                        "function_call" => {
                            let name = obj.get("name").and_then(Value::as_str).unwrap_or("");
                            let args_raw =
                                obj.get("arguments").and_then(Value::as_str).unwrap_or("{}");
                            let args_val: Value =
                                serde_json::from_str(args_raw).unwrap_or_else(|_| json!({}));
                            let call_json = json!({"name": name, "arguments": args_val});
                            conv_blocks.push(format!(
                                "[Assistant]\n{FENCE}tool_call\n{call_json}\n{FENCE}"
                            ));
                        }
                        "function_call_output" => {
                            let call_id = obj.get("call_id").and_then(Value::as_str).unwrap_or("");
                            let output = match obj.get("output") {
                                Some(Value::String(s)) => s.clone(),
                                Some(v) => extract_content_parts(v, &mut attachments)?,
                                None => String::new(),
                            };
                            conv_blocks
                                .push(format!("[Caller tool result id={call_id}]\n{output}"));
                        }
                        "reasoning" => {}
                        _ => {
                            let role = obj.get("role").and_then(Value::as_str).unwrap_or("user");
                            let text = extract_content_parts(
                                obj.get("content").unwrap_or(&Value::Null),
                                &mut attachments,
                            )?;
                            match role {
                                "system" | "developer" => {
                                    if !text.trim().is_empty() {
                                        system_blocks.push(text);
                                    }
                                }
                                "assistant" => {
                                    conv_blocks.push(format!("[Assistant]\n{text}"));
                                }
                                _ => {
                                    conv_blocks.push(format!("[User]\n{text}"));
                                }
                            }
                        }
                    }
                }
            }
            _ => {
                return Err(TranslateError::BadRequest(
                    "Responses request missing input".into(),
                ));
            }
        }
    } else {
        let messages = body
            .get("messages")
            .and_then(Value::as_array)
            .ok_or_else(|| TranslateError::BadRequest("Chat request missing messages".into()))?;
        for msg in messages {
            let Some(obj) = msg.as_object() else {
                continue;
            };
            let role = obj.get("role").and_then(Value::as_str).unwrap_or("user");
            let text = extract_content_parts(
                obj.get("content").unwrap_or(&Value::Null),
                &mut attachments,
            )?;
            match role {
                "system" | "developer" => {
                    if !text.trim().is_empty() {
                        system_blocks.push(text);
                    }
                }
                "assistant" => {
                    let mut parts = Vec::new();
                    if !text.is_empty() {
                        parts.push(text);
                    }
                    if let Some(calls) = obj.get("tool_calls").and_then(Value::as_array) {
                        for c in calls {
                            let func = c.get("function").unwrap_or(c);
                            let name = func.get("name").and_then(Value::as_str).unwrap_or("");
                            let args_raw = func
                                .get("arguments")
                                .and_then(Value::as_str)
                                .unwrap_or("{}");
                            let args_val: Value =
                                serde_json::from_str(args_raw).unwrap_or_else(|_| json!({}));
                            let call_json = json!({"name": name, "arguments": args_val});
                            parts.push(format!("{FENCE}tool_call\n{call_json}\n{FENCE}"));
                        }
                    }
                    conv_blocks.push(format!("[Assistant]\n{}", parts.join("\n")));
                }
                "tool" => {
                    let call_id = obj
                        .get("tool_call_id")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    conv_blocks.push(format!("[Caller tool result id={call_id}]\n{text}"));
                }
                _ => {
                    conv_blocks.push(format!("[User]\n{text}"));
                }
            }
        }
    }

    if let Some(ti) = build_tool_instruction(&tools, &tool_choice, parallel_tool_calls) {
        system_blocks.push(ti);
    }
    if let Some(so) = &structured_output {
        system_blocks.push(build_structured_instruction(so));
    }

    let system_text = if system_blocks.is_empty() {
        None
    } else {
        Some(system_blocks.join("\n\n"))
    };
    let mut sections = Vec::new();
    if let Some(sys) = &system_text {
        sections.push(format!("[System Instructions]\n{sys}"));
    }
    if !conv_blocks.is_empty() {
        sections.push(format!("[Conversation]\n{}", conv_blocks.join("\n\n")));
    }
    let mut prompt = sections.join("\n\n");
    if !tools.is_empty() && tool_choice != ToolChoice::None {
        let names = tools
            .iter()
            .map(|t| format!("`{}`", t.name))
            .collect::<Vec<_>>()
            .join(", ");
        prompt.push_str(&format!(
            "\n\n[Tool Protocol Reminder]\nNative/internal function-calling channels are disabled. To call {names}, write a literal plain-text Markdown {FENCE}tool_call fenced JSON block in your visible assistant response with {{\"name\":\"<tool_name>\",\"arguments\":{{...}}}}. Stop immediately after your tool_call block(s) and never emit [Caller tool result] yourself."
        ));
    }
    if prompt.trim().is_empty() {
        return Err(TranslateError::BadRequest("empty prompt".into()));
    }

    Ok(NormalizedTurn {
        model,
        system_text,
        prompt,
        attachments,
        thinking_level,
        tools,
        tool_choice,
        parallel_tool_calls,
        structured_output,
        stream,
        is_responses_api,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitEvent {
    Text(String),
    ToolCall(ParsedToolCall),
}

/// Streaming splitter that separates ordinary text from fenced tool_call JSON blocks across
/// arbitrary chunk boundaries.
pub struct ToolCallSplitter {
    declared: HashMap<String, DeclaredTool>,
    tool_choice: ToolChoice,
    parallel: bool,
    buf: String,
    in_fence: bool,
    skip_leading_newline: bool,
    fence_buf: String,
    emitted_calls: usize,
    suppressed_after_calls: bool,
    next_id_seq: usize,
}

impl ToolCallSplitter {
    pub fn new(tools: &[DeclaredTool], tool_choice: ToolChoice, parallel: bool) -> Self {
        let declared = tools.iter().cloned().map(|t| (t.name.clone(), t)).collect();
        Self {
            declared,
            tool_choice,
            parallel,
            buf: String::new(),
            in_fence: false,
            skip_leading_newline: false,
            fence_buf: String::new(),
            emitted_calls: 0,
            suppressed_after_calls: false,
            next_id_seq: 0,
        }
    }

    pub fn push(&mut self, delta: &str) -> Result<Vec<SplitEvent>, TranslateError> {
        if self.suppressed_after_calls || delta.is_empty() {
            return Ok(Vec::new());
        }
        self.buf.push_str(delta);
        self.drain(false)
    }

    pub fn finish(&mut self) -> Result<Vec<SplitEvent>, TranslateError> {
        let mut events = self.drain(true)?;
        if self.in_fence {
            return Err(TranslateError::UpstreamProtocol(
                "unclosed tool_call fence from model".into(),
            ));
        }
        if !self.buf.is_empty() && !self.suppressed_after_calls {
            let text = std::mem::take(&mut self.buf);
            if !text.is_empty() {
                events.push(SplitEvent::Text(text));
            }
        }
        match &self.tool_choice {
            ToolChoice::Required if self.emitted_calls == 0 => {
                return Err(TranslateError::UpstreamProtocol(
                    "model did not invoke a required tool".into(),
                ));
            }
            ToolChoice::Named(name) if self.emitted_calls == 0 => {
                return Err(TranslateError::UpstreamProtocol(format!(
                    "model did not invoke required tool {name}"
                )));
            }
            _ => {}
        }
        Ok(events)
    }

    fn drain(&mut self, eof: bool) -> Result<Vec<SplitEvent>, TranslateError> {
        let mut events = Vec::new();
        if self.declared.is_empty() || self.tool_choice == ToolChoice::None {
            if !self.buf.is_empty() {
                events.push(SplitEvent::Text(std::mem::take(&mut self.buf)));
            }
            return Ok(events);
        }

        const OPEN_TAG: &str = "```tool_call";
        const CLOSE_TAG: &str = "```";

        loop {
            if self.suppressed_after_calls {
                self.buf.clear();
                break;
            }
            if !self.in_fence {
                if self.skip_leading_newline {
                    if self.buf.is_empty() {
                        break;
                    }
                    if self.buf == "\r" && !eof {
                        break;
                    }
                    if self.buf.starts_with("\r\n") {
                        self.buf.drain(..2);
                    } else if self.buf.starts_with('\n') {
                        self.buf.drain(..1);
                    }
                    self.skip_leading_newline = false;
                }
                if self.emitted_calls > 0 && self.buf.contains("[Caller tool result") {
                    self.suppressed_after_calls = true;
                    self.buf.clear();
                    break;
                }
                if let Some(pos) = self.buf.find(OPEN_TAG) {
                    let after_tag = pos + OPEN_TAG.len();
                    let rest = &self.buf[after_tag..];
                    let nl = rest.find('\n');
                    if nl.is_none() && !eof {
                        if pos > 0 {
                            let prefix = self.buf[..pos].to_string();
                            self.buf.drain(..pos);
                            events.push(SplitEvent::Text(prefix));
                        }
                        break;
                    }
                    let prefix = self.buf[..pos].to_string();
                    if !prefix.is_empty() {
                        events.push(SplitEvent::Text(prefix));
                    }
                    let skip = after_tag + nl.map(|i| i + 1).unwrap_or(rest.len());
                    self.buf.drain(..skip);
                    self.in_fence = true;
                    self.fence_buf.clear();
                    continue;
                }
                if !eof {
                    let keep = OPEN_TAG.len().max("[Caller tool result".len());
                    if self.buf.len() > keep {
                        let mut cut = self.buf.len() - keep;
                        while cut > 0 && !self.buf.is_char_boundary(cut) {
                            cut -= 1;
                        }
                        if cut > 0 {
                            let safe = self.buf[..cut].to_string();
                            self.buf.drain(..cut);
                            events.push(SplitEvent::Text(safe));
                        }
                    }
                    break;
                } else {
                    if !self.buf.is_empty() {
                        events.push(SplitEvent::Text(std::mem::take(&mut self.buf)));
                    }
                    break;
                }
            } else {
                let close_pos = self.buf.find(CLOSE_TAG);
                let Some(cpos) = close_pos else {
                    if !eof {
                        let keep = CLOSE_TAG.len();
                        if self.buf.len() > keep {
                            let mut cut = self.buf.len() - keep;
                            while cut > 0 && !self.buf.is_char_boundary(cut) {
                                cut -= 1;
                            }
                            self.fence_buf.push_str(&self.buf[..cut]);
                            self.buf.drain(..cut);
                        }
                    } else {
                        self.fence_buf.push_str(&std::mem::take(&mut self.buf));
                    }
                    break;
                };
                self.fence_buf.push_str(&self.buf[..cpos]);
                let after = cpos + CLOSE_TAG.len();
                self.buf.drain(..after);
                self.in_fence = false;
                self.skip_leading_newline = true;
                let raw = std::mem::take(&mut self.fence_buf);
                let call = self.parse_and_validate_call(raw.trim())?;
                events.push(SplitEvent::ToolCall(call));
            }
        }

        Ok(events)
    }

    fn parse_and_validate_call(&mut self, raw: &str) -> Result<ParsedToolCall, TranslateError> {
        let parsed: Value = serde_json::from_str(raw).map_err(|e| {
            TranslateError::UpstreamProtocol(format!("malformed tool_call JSON: {e}"))
        })?;
        let obj = parsed.as_object().ok_or_else(|| {
            TranslateError::UpstreamProtocol("tool_call payload must be a JSON object".into())
        })?;
        let name = obj
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| TranslateError::UpstreamProtocol("tool_call missing name".into()))?;
        if !self.declared.contains_key(name) {
            return Err(TranslateError::UpstreamProtocol(format!(
                "model called undeclared tool: {name}"
            )));
        }
        if let ToolChoice::Named(expected) = &self.tool_choice {
            if name != expected {
                return Err(TranslateError::UpstreamProtocol(format!(
                    "model called {name} instead of required tool {expected}"
                )));
            }
        }
        if !self.parallel && self.emitted_calls >= 1 {
            return Err(TranslateError::UpstreamProtocol(
                "parallel tool calls disabled but model emitted multiple calls".into(),
            ));
        }
        if self.emitted_calls >= MAX_TOOL_CALLS_PER_TURN {
            return Err(TranslateError::UpstreamProtocol(
                "exceeded max tool calls per turn".into(),
            ));
        }
        let args = obj.get("arguments").cloned().unwrap_or_else(|| json!({}));
        let args_str = match args {
            Value::String(s) => {
                let _: Value = serde_json::from_str(&s).map_err(|_| {
                    TranslateError::UpstreamProtocol(
                        "tool_call arguments string is not JSON".into(),
                    )
                })?;
                s
            }
            other => other.to_string(),
        };
        self.emitted_calls += 1;
        self.next_id_seq += 1;
        let id = format!(
            "call_{}_{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12],
            self.next_id_seq
        );
        Ok(ParsedToolCall {
            id,
            name: name.to_string(),
            arguments: args_str,
        })
    }
}

/// Validate structured JSON output, stripping a single outer json code fence if present.
pub fn validate_structured_output(
    text: &str,
    structured: &StructuredOutput,
) -> Result<String, TranslateError> {
    let trimmed = text.trim();
    let candidate = if trimmed.starts_with(FENCE_OPEN_JSON) || trimmed.starts_with(FENCE_OPEN_PLAIN)
    {
        let after_nl = trimmed
            .find('\n')
            .map(|i| &trimmed[i + 1..])
            .unwrap_or(trimmed);
        after_nl.strip_suffix("```").unwrap_or(after_nl).trim()
    } else {
        trimmed
    };
    let val: Value = serde_json::from_str(candidate).map_err(|e| {
        TranslateError::UpstreamProtocol(format!("structured output is not valid JSON: {e}"))
    })?;
    if matches!(structured, StructuredOutput::JsonObject) && !val.is_object() {
        return Err(TranslateError::UpstreamProtocol(
            "response_format json_object requires a JSON object".into(),
        ));
    }
    Ok(candidate.to_string())
}

const FENCE_OPEN_JSON: &str = "```json";
const FENCE_OPEN_PLAIN: &str = "```";

pub fn verify_model_attribution(
    spec: ModelSpec,
    resolved_mode: Option<u64>,
    attribution: Option<&str>,
    downgrade_reason: Option<u64>,
) -> Result<(), TranslateError> {
    if let Some(reason) = downgrade_reason {
        if matches!(reason, 2 | 3 | 6 | 8) {
            return Err(TranslateError::UpstreamProtocol(format!(
                "quota_downgrade:{reason}"
            )));
        }
        return Err(TranslateError::UpstreamProtocol(format!(
            "model_downgrade:{reason}"
        )));
    }
    if let Some(expected_mode) = spec.mode_category {
        if let Some(actual) = resolved_mode {
            if actual != expected_mode {
                return Err(TranslateError::UpstreamProtocol(format!(
                    "model mode mismatch: expected {expected_mode}, got {actual}"
                )));
            }
        }
    }
    if let Some(needle) = spec.expected_attribution_needle {
        if let Some(attr) = attribution {
            if !attr.to_ascii_lowercase().contains(needle) {
                return Err(TranslateError::UpstreamProtocol(format!(
                    "model attribution mismatch: expected {needle}, got {attr}"
                )));
            }
        }
    }
    Ok(())
}

// --- OpenAI JSON & SSE formatters ---

pub fn build_chat_completion_json(
    id: &str,
    created: i64,
    model: &str,
    text: &str,
    tool_calls: &[ParsedToolCall],
) -> Value {
    let finish_reason = if tool_calls.is_empty() {
        "stop"
    } else {
        "tool_calls"
    };
    let mut message = json!({
        "role": "assistant",
        "content": if text.is_empty() && !tool_calls.is_empty() { Value::Null } else { json!(text) },
    });
    if !tool_calls.is_empty() {
        let tc: Vec<Value> = tool_calls
            .iter()
            .map(|c| {
                json!({
                    "id": c.id,
                    "type": "function",
                    "function": {
                        "name": c.name,
                        "arguments": c.arguments,
                    }
                })
            })
            .collect();
        message["tool_calls"] = Value::Array(tc);
    }
    json!({
        "id": id,
        "object": "chat.completion",
        "created": created,
        "model": model,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": finish_reason,
        }],
    })
}

pub fn build_responses_json(
    id: &str,
    created: i64,
    model: &str,
    text: &str,
    tool_calls: &[ParsedToolCall],
) -> Value {
    let mut output = Vec::new();
    if !text.is_empty() || tool_calls.is_empty() {
        output.push(json!({
            "id": format!("msg_{id}"),
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{
                "type": "output_text",
                "text": text,
                "annotations": [],
            }]
        }));
    }
    for c in tool_calls {
        output.push(json!({
            "id": format!("fc_{}", c.id),
            "type": "function_call",
            "status": "completed",
            "call_id": c.id,
            "name": c.name,
            "arguments": c.arguments,
        }));
    }
    json!({
        "id": id,
        "object": "response",
        "created_at": created,
        "status": "completed",
        "model": model,
        "output": output,
    })
}

pub fn chat_sse_chunk(
    id: &str,
    created: i64,
    model: &str,
    delta: Value,
    finish: Option<&str>,
) -> String {
    let payload = json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [{
            "index": 0,
            "delta": delta,
            "finish_reason": finish,
        }]
    });
    format!("data: {payload}\n\n")
}

pub fn responses_sse_event(event: &str, payload: &Value) -> String {
    format!("event: {event}\ndata: {payload}\n\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_chat_system_and_tools() {
        let body = json!({
            "model": "gemini-neon",
            "reasoning_effort": "low",
            "messages": [
                {"role": "system", "content": "Be terse."},
                {"role": "user", "content": "Weather in Sydney?"}
            ],
            "tools": [{
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "description": "Fetch weather",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}
                }
            }]
        });
        let turn = normalize_request(&body, false).unwrap();
        assert_eq!(turn.model.id, "gemini-neon");
        assert_eq!(turn.model.mode_category, Some(3));
        assert_eq!(turn.thinking_level, Some(1));
        assert!(
            turn.system_text
                .as_deref()
                .unwrap_or("")
                .contains("Be terse.")
        );
        assert!(turn.prompt.contains("get_weather"));
        assert!(turn.prompt.contains("[User]\nWeather in Sydney?"));
    }

    #[test]
    fn normalize_responses_instructions_and_pdf() {
        let pdf_b64 = BASE64.encode(b"%PDF-1.4 test");
        let body = json!({
            "model": "gemini-helium",
            "instructions": "Summarize PDFs.",
            "input": [{
                "role": "user",
                "content": [
                    {"type": "input_text", "text": "Read this"},
                    {"type": "input_file", "file_data": format!("data:application/pdf;base64,{pdf_b64}")}
                ]
            }]
        });
        let turn = normalize_request(&body, true).unwrap();
        assert_eq!(turn.model.id, "gemini-helium");
        assert_eq!(turn.model.mode_category, Some(1));
        assert_eq!(turn.attachments.len(), 1);
        assert_eq!(turn.attachments[0].mime_type, "application/pdf");
        assert!(turn.prompt.contains("[Attached file #1]"));
    }

    #[test]
    fn tool_call_splitter_is_chunk_invariant() {
        let tools = vec![DeclaredTool {
            name: "read_file".into(),
            description: None,
            parameters: json!({"type": "object"}),
        }];
        let sample = format!(
            "Checking now.\n{FENCE}tool_call\n{{\"name\":\"read_file\",\"arguments\":{{\"path\":\"Cargo.toml\"}}}}\n{FENCE}\nDone."
        );
        for chunk_size in [1, 2, 3, 5, 11, 50, sample.len()] {
            let mut splitter = ToolCallSplitter::new(&tools, ToolChoice::Auto, true);
            let mut text = String::new();
            let mut calls = Vec::new();
            for chunk in sample.as_bytes().chunks(chunk_size) {
                let s = std::str::from_utf8(chunk).unwrap();
                for ev in splitter.push(s).unwrap() {
                    match ev {
                        SplitEvent::Text(t) => text.push_str(&t),
                        SplitEvent::ToolCall(c) => calls.push(c),
                    }
                }
            }
            for ev in splitter.finish().unwrap() {
                match ev {
                    SplitEvent::Text(t) => text.push_str(&t),
                    SplitEvent::ToolCall(c) => calls.push(c),
                }
            }
            assert_eq!(text, "Checking now.\nDone.");
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].name, "read_file");
            assert_eq!(calls[0].arguments, r#"{"path":"Cargo.toml"}"#);
        }
    }

    #[test]
    fn structured_output_strips_fence_and_validates() {
        let raw = format!("{FENCE}json\n{{\"ok\":true}}\n{FENCE}");
        let out = validate_structured_output(&raw, &StructuredOutput::JsonObject).unwrap();
        assert_eq!(out, r#"{"ok":true}"#);
        assert!(validate_structured_output("[1,2]", &StructuredOutput::JsonObject).is_err());
    }
}
