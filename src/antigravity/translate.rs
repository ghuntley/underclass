// Bidirectional translator between Anthropic Messages API / OpenAI Chat & Responses
// and Google Antigravity Cloud Code Assist (v1internal:generateContent / streamGenerateContent).
// Adapted from badrisnarayanan/antigravity-claude-proxy (MIT License).

use serde_json::{Map, Value, json};

pub const ANTIGRAVITY_SYSTEM_INSTRUCTION: &str = "You are Antigravity, a powerful agentic AI coding assistant designed by the Google Deepmind team working on Advanced Agentic Coding.You are pair programming with a USER to solve their coding task. The task may require creating a new codebase, modifying or debugging an existing codebase, or simply answering a question.**Absolute paths only****Proactiveness**";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientDialect {
    AnthropicMessages,
    OpenAIChat,
    OpenAIResponses,
}

#[derive(Debug, Clone)]
pub struct CloudCodeTurn {
    pub model: String,
    pub stream: bool,
    pub dialect: ClientDialect,
    pub payload: Value,
}

#[derive(Debug, thiserror::Error)]
pub enum TranslateError {
    #[error("{0}")]
    BadRequest(String),
}

pub fn is_thinking_model(model: &str) -> bool {
    let m = model.to_ascii_lowercase();
    m.contains("thinking")
        || m.contains("opus-4-6")
        || m.contains("opus-4.6")
        || m.contains("sonnet-4-6")
}

/// Recursively strip JSON Schema fields rejected by Google Cloud Code's functionDeclarations validator.
pub fn sanitize_schema(val: &Value) -> Value {
    match val {
        Value::Object(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                if matches!(
                    k.as_str(),
                    "$schema"
                        | "$id"
                        | "$ref"
                        | "$defs"
                        | "definitions"
                        | "additionalProperties"
                        | "exclusiveMinimum"
                        | "exclusiveMaximum"
                        | "const"
                        | "default"
                        | "examples"
                        | "title"
                        | "format"
                        | "minLength"
                        | "maxLength"
                        | "pattern"
                        | "minItems"
                        | "maxItems"
                        | "uniqueItems"
                ) {
                    continue;
                }
                if k == "type" {
                    if let Value::Array(arr) = v {
                        let first = arr
                            .iter()
                            .filter_map(Value::as_str)
                            .find(|s| *s != "null")
                            .unwrap_or("string");
                        out.insert(k.clone(), Value::String(first.to_string()));
                        continue;
                    }
                }
                out.insert(k.clone(), sanitize_schema(v));
            }
            if !out.contains_key("type") && out.contains_key("properties") {
                out.insert("type".into(), Value::String("object".into()));
            }
            Value::Object(out)
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sanitize_schema).collect()),
        other => other.clone(),
    }
}

fn prepend_caller_system(contents: &mut Vec<Value>, system_text: &str) {
    let trimmed = system_text.trim();
    if trimmed.is_empty() {
        return;
    }
    let part = json!({ "text": format!(" 
{trimmed}
 ") });
    if let Some(first) = contents.first_mut() {
        let is_user = first.get("role").and_then(Value::as_str) == Some("user");
        let is_fn_resp = first
            .get("parts")
            .and_then(Value::as_array)
            .and_then(|p| p.first())
            .and_then(|p| p.get("functionResponse"))
            .is_some();
        if is_user && !is_fn_resp {
            if let Some(parts) = first.get_mut("parts").and_then(Value::as_array_mut) {
                parts.insert(0, part);
                return;
            }
        }
    }
    contents.insert(0, json!({ "role": "user", "parts": [part] }));
}

fn parse_data_uri(uri: &str) -> Option<(String, String)> {
    let rest = uri.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let mime = meta.split(';').next()?.trim();
    if mime.is_empty() || data.is_empty() {
        return None;
    }
    Some((mime.to_string(), data.trim().to_string()))
}

fn build_wrapper(
    project_id: &str,
    model: &str,
    contents: Vec<Value>,
    tools: Option<Vec<Value>>,
    max_output_tokens: Option<u64>,
    temperature: Option<f64>,
    thinking_budget: Option<u64>,
) -> Value {
    let mut gen_cfg = Map::new();
    gen_cfg.insert(
        "maxOutputTokens".into(),
        json!(max_output_tokens.unwrap_or(16_384).min(64_000)),
    );
    if let Some(t) = temperature {
        gen_cfg.insert("temperature".into(), json!(t));
    }
    if let Some(budget) = thinking_budget {
        gen_cfg.insert(
            "thinkingConfig".into(),
            json!({
                "includeThoughts": true,
                "thinkingBudget": budget,
            }),
        );
    } else if is_thinking_model(model) {
        gen_cfg.insert(
            "thinkingConfig".into(),
            json!({
                "includeThoughts": true,
                "thinkingBudget": 10_240,
            }),
        );
    }

    let mut inner = Map::new();
    inner.insert("contents".into(), Value::Array(contents));
    inner.insert(
        "systemInstruction".into(),
        json!({
            "role": "user",
            "parts": [{ "text": ANTIGRAVITY_SYSTEM_INSTRUCTION }],
        }),
    );
    inner.insert("generationConfig".into(), Value::Object(gen_cfg));
    if let Some(t) = tools.filter(|v| !v.is_empty()) {
        inner.insert("tools".into(), json!([{ "functionDeclarations": t }]));
    }
    inner.insert(
        "sessionId".into(),
        Value::String(format!(
            "ag-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..16]
        )),
    );

    json!({
        "project": project_id,
        "model": model,
        "userAgent": "antigravity",
        "requestId": format!("agent-{}", uuid::Uuid::new_v4()),
        "request": Value::Object(inner),
    })
}

pub fn build_cloudcode_request(
    endpoint: &str,
    body: &Value,
    project_id: &str,
) -> Result<CloudCodeTurn, TranslateError> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| TranslateError::BadRequest("missing model".into()))?
        .to_string();
    let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);

    if endpoint.ends_with("/messages") || endpoint.ends_with("/messages/count_tokens") {
        let mut system_parts = Vec::new();
        match body.get("system") {
            Some(Value::String(s)) if !s.trim().is_empty() => system_parts.push(s.clone()),
            Some(Value::Array(arr)) => {
                for item in arr {
                    if let Some(t) = item.get("text").and_then(Value::as_str) {
                        if !t.trim().is_empty() {
                            system_parts.push(t.to_string());
                        }
                    }
                }
            }
            _ => {}
        }

        let mut contents = Vec::new();
        let mut tool_names_by_id = std::collections::HashMap::<String, String>::new();
        if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
            for msg in msgs {
                let role = match msg.get("role").and_then(Value::as_str).unwrap_or("user") {
                    "assistant" => "model",
                    _ => "user",
                };
                let mut parts = Vec::new();
                match msg.get("content") {
                    Some(Value::String(s)) => {
                        parts.push(json!({ "text": s }));
                    }
                    Some(Value::Array(blocks)) => {
                        for b in blocks {
                            let btype = b.get("type").and_then(Value::as_str).unwrap_or("");
                            match btype {
                                "text" => {
                                    if let Some(t) = b.get("text").and_then(Value::as_str) {
                                        parts.push(json!({ "text": t }));
                                    }
                                }
                                "image" | "document" => {
                                    if let Some(src) = b.get("source") {
                                        if let (Some(mime), Some(data)) = (
                                            src.get("media_type").and_then(Value::as_str),
                                            src.get("data").and_then(Value::as_str),
                                        ) {
                                            parts.push(json!({
                                                "inlineData": { "mimeType": mime, "data": data }
                                            }));
                                        }
                                    }
                                }
                                "tool_use" => {
                                    let id = b.get("id").and_then(Value::as_str).unwrap_or("");
                                    let name = b.get("name").and_then(Value::as_str).unwrap_or("");
                                    let args = b.get("input").cloned().unwrap_or_else(|| json!({}));
                                    if !id.is_empty() && !name.is_empty() {
                                        tool_names_by_id.insert(id.to_string(), name.to_string());
                                    }
                                    parts.push(json!({
                                        "functionCall": { "id": id, "name": name, "args": args }
                                    }));
                                }
                                "tool_result" => {
                                    let id =
                                        b.get("tool_use_id").and_then(Value::as_str).unwrap_or("");
                                    let name = tool_names_by_id
                                        .get(id)
                                        .cloned()
                                        .unwrap_or_else(|| "tool".to_string());
                                    let result_text = match b.get("content") {
                                        Some(Value::String(s)) => s.clone(),
                                        Some(Value::Array(arr)) => arr
                                            .iter()
                                            .filter_map(|x| x.get("text").and_then(Value::as_str))
                                            .collect::<Vec<_>>()
                                            .join(
                                                "
",
                                            ),
                                        Some(other) => other.to_string(),
                                        None => String::new(),
                                    };
                                    parts.push(json!({
                                        "functionResponse": {
                                            "id": id,
                                            "name": name,
                                            "response": { "result": result_text }
                                        }
                                    }));
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
                if !parts.is_empty() {
                    contents.push(json!({ "role": role, "parts": parts }));
                }
            }
        }
        if contents.is_empty() {
            return Err(TranslateError::BadRequest(
                "messages must not be empty".into(),
            ));
        }
        prepend_caller_system(
            &mut contents,
            &system_parts.join(
                "

",
            ),
        );

        let mut decls = Vec::new();
        if let Some(tools) = body.get("tools").and_then(Value::as_array) {
            for t in tools {
                if let Some(name) = t.get("name").and_then(Value::as_str) {
                    let desc = t.get("description").and_then(Value::as_str).unwrap_or("");
                    let schema = t
                        .get("input_schema")
                        .map(sanitize_schema)
                        .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
                    decls.push(json!({
                        "name": name,
                        "description": desc,
                        "parameters": schema,
                    }));
                }
            }
        }
        let max_tokens = body.get("max_tokens").and_then(Value::as_u64);
        let temp = body.get("temperature").and_then(Value::as_f64);
        let thinking_budget = body
            .get("thinking")
            .and_then(|t| t.get("budget_tokens"))
            .and_then(Value::as_u64);

        let payload = build_wrapper(
            project_id,
            &model,
            contents,
            Some(decls),
            max_tokens,
            temp,
            thinking_budget,
        );
        return Ok(CloudCodeTurn {
            model,
            stream,
            dialect: ClientDialect::AnthropicMessages,
            payload,
        });
    }

    // OpenAI /v1/chat/completions or /v1/responses
    let is_responses = endpoint.ends_with("/responses");
    let mut system_parts = Vec::new();
    let mut contents = Vec::new();
    let mut tool_names_by_id = std::collections::HashMap::<String, String>::new();

    if is_responses {
        if let Some(inst) = body.get("instructions").and_then(Value::as_str) {
            if !inst.trim().is_empty() {
                system_parts.push(inst.to_string());
            }
        }
        match body.get("input") {
            Some(Value::String(s)) => {
                contents.push(json!({ "role": "user", "parts": [{ "text": s }] }));
            }
            Some(Value::Array(items)) => {
                for item in items {
                    let itype = item
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("message");
                    match itype {
                        "function_call" => {
                            let id = item.get("call_id").and_then(Value::as_str).unwrap_or("");
                            let name = item.get("name").and_then(Value::as_str).unwrap_or("");
                            let args: Value = item
                                .get("arguments")
                                .and_then(Value::as_str)
                                .and_then(|s| serde_json::from_str(s).ok())
                                .unwrap_or_else(|| json!({}));
                            if !id.is_empty() && !name.is_empty() {
                                tool_names_by_id.insert(id.to_string(), name.to_string());
                            }
                            contents.push(json!({
                                "role": "model",
                                "parts": [{ "functionCall": { "id": id, "name": name, "args": args } }]
                            }));
                        }
                        "function_call_output" => {
                            let id = item.get("call_id").and_then(Value::as_str).unwrap_or("");
                            let name = tool_names_by_id
                                .get(id)
                                .cloned()
                                .unwrap_or_else(|| "tool".to_string());
                            let out = item
                                .get("output")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string();
                            contents.push(json!({
                                "role": "user",
                                "parts": [{ "functionResponse": { "id": id, "name": name, "response": { "result": out } } }]
                            }));
                        }
                        _ => {
                            let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
                            let parts = extract_openai_parts(item.get("content"));
                            if matches!(role, "system" | "developer") {
                                for p in parts {
                                    if let Some(t) = p.get("text").and_then(Value::as_str) {
                                        system_parts.push(t.to_string());
                                    }
                                }
                            } else if !parts.is_empty() {
                                let g_role = if role == "assistant" { "model" } else { "user" };
                                contents.push(json!({ "role": g_role, "parts": parts }));
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    } else if let Some(msgs) = body.get("messages").and_then(Value::as_array) {
        for msg in msgs {
            let role = msg.get("role").and_then(Value::as_str).unwrap_or("user");
            match role {
                "system" | "developer" => {
                    for p in extract_openai_parts(msg.get("content")) {
                        if let Some(t) = p.get("text").and_then(Value::as_str) {
                            system_parts.push(t.to_string());
                        }
                    }
                }
                "tool" => {
                    let id = msg
                        .get("tool_call_id")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let name = tool_names_by_id
                        .get(id)
                        .cloned()
                        .unwrap_or_else(|| "tool".to_string());
                    let text = msg
                        .get("content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string();
                    contents.push(json!({
                        "role": "user",
                        "parts": [{ "functionResponse": { "id": id, "name": name, "response": { "result": text } } }]
                    }));
                }
                "assistant" => {
                    let mut parts = extract_openai_parts(msg.get("content"));
                    if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
                        for tc in tcs {
                            let id = tc.get("id").and_then(Value::as_str).unwrap_or("");
                            let fn_obj = tc.get("function").unwrap_or(tc);
                            let name = fn_obj.get("name").and_then(Value::as_str).unwrap_or("");
                            let args: Value = fn_obj
                                .get("arguments")
                                .and_then(Value::as_str)
                                .and_then(|s| serde_json::from_str(s).ok())
                                .unwrap_or_else(|| json!({}));
                            if !id.is_empty() && !name.is_empty() {
                                tool_names_by_id.insert(id.to_string(), name.to_string());
                            }
                            parts.push(json!({
                                "functionCall": { "id": id, "name": name, "args": args }
                            }));
                        }
                    }
                    if !parts.is_empty() {
                        contents.push(json!({ "role": "model", "parts": parts }));
                    }
                }
                _ => {
                    let parts = extract_openai_parts(msg.get("content"));
                    if !parts.is_empty() {
                        contents.push(json!({ "role": "user", "parts": parts }));
                    }
                }
            }
        }
    }

    if contents.is_empty() {
        return Err(TranslateError::BadRequest("empty prompt".into()));
    }
    prepend_caller_system(
        &mut contents,
        &system_parts.join(
            "

",
        ),
    );

    let mut decls = Vec::new();
    if let Some(tools) = body.get("tools").and_then(Value::as_array) {
        for t in tools {
            let fn_obj = t.get("function").unwrap_or(t);
            if let Some(name) = fn_obj.get("name").and_then(Value::as_str) {
                let desc = fn_obj
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let schema = fn_obj
                    .get("parameters")
                    .map(sanitize_schema)
                    .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
                decls.push(json!({
                    "name": name,
                    "description": desc,
                    "parameters": schema,
                }));
            }
        }
    }

    let max_tokens = body
        .get("max_output_tokens")
        .or_else(|| body.get("max_completion_tokens"))
        .or_else(|| body.get("max_tokens"))
        .and_then(Value::as_u64);
    let temp = body.get("temperature").and_then(Value::as_f64);

    let payload = build_wrapper(
        project_id,
        &model,
        contents,
        Some(decls),
        max_tokens,
        temp,
        None,
    );
    Ok(CloudCodeTurn {
        model,
        stream,
        dialect: if is_responses {
            ClientDialect::OpenAIResponses
        } else {
            ClientDialect::OpenAIChat
        },
        payload,
    })
}

fn extract_openai_parts(content: Option<&Value>) -> Vec<Value> {
    let mut parts = Vec::new();
    match content {
        Some(Value::String(s)) if !s.is_empty() => {
            parts.push(json!({ "text": s }));
        }
        Some(Value::Array(items)) => {
            for item in items {
                let itype = item.get("type").and_then(Value::as_str).unwrap_or("");
                match itype {
                    "text" | "input_text" | "output_text" => {
                        if let Some(t) = item.get("text").and_then(Value::as_str) {
                            parts.push(json!({ "text": t }));
                        }
                    }
                    "image_url" | "input_image" => {
                        let url = item
                            .get("image_url")
                            .and_then(|v| {
                                v.as_str().or_else(|| v.get("url").and_then(Value::as_str))
                            })
                            .unwrap_or("");
                        if let Some((mime, data)) = parse_data_uri(url) {
                            parts.push(json!({ "inlineData": { "mimeType": mime, "data": data } }));
                        }
                    }
                    "file" | "input_file" => {
                        let data_uri = item
                            .get("file_data")
                            .and_then(Value::as_str)
                            .or_else(|| {
                                item.get("file")
                                    .and_then(|f| f.get("file_data"))
                                    .and_then(Value::as_str)
                            })
                            .unwrap_or("");
                        if let Some((mime, data)) = parse_data_uri(data_uri) {
                            parts.push(json!({ "inlineData": { "mimeType": mime, "data": data } }));
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
    parts
}

#[derive(Debug, Clone, Default)]
pub struct DecodedParts {
    pub text: String,
    pub thinking: String,
    pub tool_calls: Vec<(String, String, Value)>, // (id, name, args)
    pub finish_reason: Option<String>,
    pub input_tokens: u64,
    pub output_tokens: u64,
}

pub fn extract_cloudcode_parts(chunk: &Value) -> DecodedParts {
    let mut out = DecodedParts::default();
    let resp = chunk.get("response").unwrap_or(chunk);
    if let Some(usage) = resp.get("usageMetadata") {
        out.input_tokens = usage
            .get("promptTokenCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        out.output_tokens = usage
            .get("candidatesTokenCount")
            .and_then(Value::as_u64)
            .unwrap_or(0);
    }
    let Some(cand) = resp
        .get("candidates")
        .and_then(Value::as_array)
        .and_then(|a| a.first())
    else {
        return out;
    };
    out.finish_reason = cand
        .get("finishReason")
        .and_then(Value::as_str)
        .map(String::from);
    if let Some(parts) = cand
        .get("content")
        .and_then(|c| c.get("parts"))
        .and_then(Value::as_array)
    {
        for p in parts {
            if let Some(fc) = p.get("functionCall") {
                let id = fc
                    .get("id")
                    .and_then(Value::as_str)
                    .map(String::from)
                    .unwrap_or_else(|| {
                        format!("toolu_{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
                    });
                let name = fc
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let args = fc.get("args").cloned().unwrap_or_else(|| json!({}));
                if !name.is_empty() {
                    out.tool_calls.push((id, name, args));
                }
            } else if let Some(t) = p.get("text").and_then(Value::as_str) {
                if p.get("thought").and_then(Value::as_bool) == Some(true) {
                    out.thinking.push_str(t);
                } else {
                    out.text.push_str(t);
                }
            }
        }
    }
    out
}

pub fn format_non_stream_response(
    dialect: ClientDialect,
    model: &str,
    acc: &DecodedParts,
) -> Value {
    let created = chrono::Utc::now().timestamp();
    let short_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    match dialect {
        ClientDialect::AnthropicMessages => {
            let mut content = Vec::new();
            if !acc.thinking.is_empty() {
                content.push(json!({ "type": "thinking", "thinking": acc.thinking }));
            }
            if !acc.text.is_empty() {
                content.push(json!({ "type": "text", "text": acc.text }));
            }
            for (id, name, args) in &acc.tool_calls {
                content.push(json!({
                    "type": "tool_use",
                    "id": id,
                    "name": name,
                    "input": args,
                }));
            }
            let stop_reason = if !acc.tool_calls.is_empty() {
                "tool_use"
            } else if acc.finish_reason.as_deref() == Some("MAX_TOKENS") {
                "max_tokens"
            } else {
                "end_turn"
            };
            json!({
                "id": format!("msg_{short_id}"),
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": content,
                "stop_reason": stop_reason,
                "stop_sequence": null,
                "usage": {
                    "input_tokens": acc.input_tokens,
                    "output_tokens": acc.output_tokens,
                }
            })
        }
        ClientDialect::OpenAIChat => {
            let finish = if !acc.tool_calls.is_empty() {
                "tool_calls"
            } else {
                "stop"
            };
            let mut msg = Map::new();
            msg.insert("role".into(), json!("assistant"));
            if acc.tool_calls.is_empty() {
                msg.insert("content".into(), json!(acc.text));
            } else {
                msg.insert(
                    "content".into(),
                    if acc.text.is_empty() {
                        Value::Null
                    } else {
                        json!(acc.text)
                    },
                );
                let tcs: Vec<Value> = acc
                    .tool_calls
                    .iter()
                    .map(|(id, name, args)| {
                        json!({
                            "id": id,
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": args.to_string(),
                            }
                        })
                    })
                    .collect();
                msg.insert("tool_calls".into(), Value::Array(tcs));
            }
            json!({
                "id": format!("chatcmpl-{short_id}"),
                "object": "chat.completion",
                "created": created,
                "model": model,
                "choices": [{
                    "index": 0,
                    "message": Value::Object(msg),
                    "finish_reason": finish,
                }],
                "usage": {
                    "prompt_tokens": acc.input_tokens,
                    "completion_tokens": acc.output_tokens,
                    "total_tokens": acc.input_tokens + acc.output_tokens,
                }
            })
        }
        ClientDialect::OpenAIResponses => {
            let mut output = Vec::new();
            if !acc.text.is_empty() || acc.tool_calls.is_empty() {
                output.push(json!({
                    "id": format!("msg_{short_id}"),
                    "type": "message",
                    "status": "completed",
                    "role": "assistant",
                    "content": [{
                        "type": "output_text",
                        "text": acc.text,
                        "annotations": [],
                    }]
                }));
            }
            for (id, name, args) in &acc.tool_calls {
                output.push(json!({
                    "id": format!("fc_{id}"),
                    "type": "function_call",
                    "status": "completed",
                    "call_id": id,
                    "name": name,
                    "arguments": args.to_string(),
                }));
            }
            json!({
                "id": format!("resp_{short_id}"),
                "object": "response",
                "created_at": created,
                "status": "completed",
                "model": model,
                "output": output,
                "usage": {
                    "input_tokens": acc.input_tokens,
                    "output_tokens": acc.output_tokens,
                    "total_tokens": acc.input_tokens + acc.output_tokens,
                }
            })
        }
    }
}

pub fn render_sse_from_decoded(dialect: ClientDialect, model: &str, acc: &DecodedParts) -> String {
    let mut out = String::new();
    let short_id = &uuid::Uuid::new_v4().simple().to_string()[..16];
    let created = chrono::Utc::now().timestamp();
    match dialect {
        ClientDialect::AnthropicMessages => {
            let msg_id = format!("msg_{short_id}");
            let start = json!({
                "type": "message_start",
                "message": {
                    "id": msg_id,
                    "type": "message",
                    "role": "assistant",
                    "model": model,
                    "content": [],
                    "stop_reason": null,
                    "stop_sequence": null,
                    "usage": { "input_tokens": acc.input_tokens, "output_tokens": 0 }
                }
            });
            out.push_str(&format!(
                "event: message_start
data: {start}

"
            ));
            let mut idx = 0usize;
            if !acc.thinking.is_empty() {
                out.push_str(&format!(
                    "event: content_block_start
data: {}

",
                    json!({ "type": "content_block_start", "index": idx, "content_block": { "type": "thinking", "thinking": "" } })
                ));
                out.push_str(&format!(
                    "event: content_block_delta
data: {}

",
                    json!({ "type": "content_block_delta", "index": idx, "delta": { "type": "thinking_delta", "thinking": acc.thinking } })
                ));
                out.push_str(&format!(
                    "event: content_block_stop
data: {}

",
                    json!({ "type": "content_block_stop", "index": idx })
                ));
                idx += 1;
            }
            if !acc.text.is_empty() {
                out.push_str(&format!(
                    "event: content_block_start
data: {}

",
                    json!({ "type": "content_block_start", "index": idx, "content_block": { "type": "text", "text": "" } })
                ));
                out.push_str(&format!(
                    "event: content_block_delta
data: {}

",
                    json!({ "type": "content_block_delta", "index": idx, "delta": { "type": "text_delta", "text": acc.text } })
                ));
                out.push_str(&format!(
                    "event: content_block_stop
data: {}

",
                    json!({ "type": "content_block_stop", "index": idx })
                ));
                idx += 1;
            }
            for (id, name, args) in &acc.tool_calls {
                out.push_str(&format!(
                    "event: content_block_start
data: {}

",
                    json!({ "type": "content_block_start", "index": idx, "content_block": { "type": "tool_use", "id": id, "name": name, "input": {} } })
                ));
                out.push_str(&format!(
                    "event: content_block_delta
data: {}

",
                    json!({ "type": "content_block_delta", "index": idx, "delta": { "type": "input_json_delta", "partial_json": args.to_string() } })
                ));
                out.push_str(&format!(
                    "event: content_block_stop
data: {}

",
                    json!({ "type": "content_block_stop", "index": idx })
                ));
                idx += 1;
            }
            let stop_reason = if !acc.tool_calls.is_empty() {
                "tool_use"
            } else {
                "end_turn"
            };
            out.push_str(&format!(
                "event: message_delta
data: {}

",
                json!({ "type": "message_delta", "delta": { "stop_reason": stop_reason, "stop_sequence": null }, "usage": { "output_tokens": acc.output_tokens } })
            ));
            out.push_str("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        }
        ClientDialect::OpenAIChat => {
            let cid = format!("chatcmpl-{short_id}");
            out.push_str(&format!(
                "data: {}

",
                json!({
                    "id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
                    "choices": [{ "index": 0, "delta": { "role": "assistant", "content": acc.text }, "finish_reason": null }]
                })
            ));
            for (i, (id, name, args)) in acc.tool_calls.iter().enumerate() {
                out.push_str(&format!(
                    "data: {}

",
                    json!({
                        "id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
                        "choices": [{
                            "index": 0,
                            "delta": { "tool_calls": [{ "index": i, "id": id, "type": "function", "function": { "name": name, "arguments": args.to_string() } }] },
                            "finish_reason": null
                        }]
                    })
                ));
            }
            let finish = if acc.tool_calls.is_empty() {
                "stop"
            } else {
                "tool_calls"
            };
            out.push_str(&format!(
                "data: {}

",
                json!({
                    "id": cid, "object": "chat.completion.chunk", "created": created, "model": model,
                    "choices": [{ "index": 0, "delta": {}, "finish_reason": finish }]
                })
            ));
            out.push_str(
                "data: [DONE]

",
            );
        }
        ClientDialect::OpenAIResponses => {
            let completed = format_non_stream_response(dialect, model, acc);
            let rid = completed["id"].as_str().unwrap_or("resp_ag");
            out.push_str(&format!(
                "event: response.created
data: {}

",
                json!({ "type": "response.created", "response": { "id": rid, "object": "response", "created_at": created, "status": "in_progress", "model": model, "output": [] } })
            ));
            if !acc.text.is_empty() {
                out.push_str(&format!(
                    "event: response.output_text.delta
data: {}

",
                    json!({ "type": "response.output_text.delta", "item_id": format!("msg_{rid}"), "output_index": 0, "content_index": 0, "delta": acc.text })
                ));
            }
            out.push_str(&format!(
                "event: response.completed
data: {}

",
                json!({ "type": "response.completed", "response": completed })
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_anthropic_messages_and_tools_to_cloudcode() {
        let body = json!({
            "model": "claude-sonnet-4-6",
            "system": "Be concise.",
            "max_tokens": 1024,
            "messages": [{ "role": "user", "content": "Weather in Sydney?" }],
            "tools": [{
                "name": "get_weather",
                "description": "Get weather",
                "input_schema": {
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "type": "object",
                    "additionalProperties": false,
                    "properties": { "city": { "type": "string" } },
                    "required": ["city"]
                }
            }]
        });
        let turn = build_cloudcode_request("/v1/messages", &body, "proj-123").unwrap();
        assert_eq!(turn.dialect, ClientDialect::AnthropicMessages);
        assert_eq!(turn.payload["project"], "proj-123");
        assert_eq!(turn.payload["model"], "claude-sonnet-4-6");
        let decl = &turn.payload["request"]["tools"][0]["functionDeclarations"][0];
        assert_eq!(decl["name"], "get_weather");
        assert!(decl["parameters"].get("$schema").is_none());
        assert!(decl["parameters"].get("additionalProperties").is_none());
    }
    #[test]
    fn chat_endpoints_do_not_enable_google_search() {
        for (endpoint, tool) in [
            (
                "/v1/messages",
                json!({ "type": "web_search_20250305", "name": "web_search" }),
            ),
            ("/v1/responses", json!({ "type": "web_search" })),
            ("/v1/responses", json!({ "type": "web_search_preview" })),
            ("/v1/chat/completions", json!({ "type": "web_search" })),
        ] {
            let body = json!({
                "model": "claude-sonnet-5-5-low",
                "messages": [{ "role": "user", "content": "Latest news?" }],
                "input": "Latest news?",
                "tools": [tool],
                "web_search_options": {}
            });
            let turn = build_cloudcode_request(endpoint, &body, "proj-1").unwrap();
            assert_eq!(turn.payload["model"], "claude-sonnet-5-5-low");
            assert!(!turn.payload.to_string().contains("googleSearch"));
        }
    }
}
