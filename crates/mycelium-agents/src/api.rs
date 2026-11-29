//! Plain HTTP/HTTPS streaming client for `POST /v1/messages` (`stream: true`)
//! with Server-Sent Events parsing, prompt-cache breakpoints, adaptive
//! thinking, explicit effort, server-side refusal fallback, and optional
//! server-side compaction.

use crate::model::{ContentBlock, Effort, LogEntry, StopReason, ToolSpec, Usage};
use mycelium::Result;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

pub const ANTHROPIC_API_BASE: &str = "https://api.anthropic.com";
const ANTHROPIC_VERSION: &str = "2023-06-01";
const BETA_FALLBACK: &str = "server-side-fallback-2026-07-01";
const BETA_COMPACT: &str = "compact-2026-01-12";

/// One parsed SSE event from `/v1/messages`.
#[derive(Clone, Debug, PartialEq)]
pub enum SseEvent {
    MessageStart {
        message_id: String,
        model: String,
        usage: Usage,
    },
    ContentBlockStart {
        index: usize,
        block_type: String,
        id: Option<String>,
        name: Option<String>,
        initial_text: Option<String>,
    },
    TextDelta {
        index: usize,
        text: String,
    },
    ThinkingDelta {
        index: usize,
        thinking: String,
    },
    InputJsonDelta {
        index: usize,
        partial_json: String,
    },
    SignatureDelta {
        index: usize,
        signature: String,
    },
    ContentBlockStop {
        index: usize,
    },
    MessageDelta {
        stop_reason: Option<StopReason>,
        usage: Usage,
    },
    MessageStop,
    Ping,
    Error(String),
}

/// Request parameters for one `/v1/messages` streaming turn.
#[derive(Clone, Debug)]
pub struct MessagesRequest {
    pub model: String,
    pub max_tokens: u32,
    pub system_prompt: String,
    pub tools: Vec<ToolSpec>,
    pub effort: Effort,
    pub compaction_enabled: bool,
    pub history: Vec<LogEntry>,
}

impl MessagesRequest {
    /// Build the exact JSON body sent to `POST /v1/messages`, preserving frozen
    /// system/tool order, cache breakpoints, exact assistant content blocks,
    /// adaptive summarized thinking, explicit effort, and refusal fallbacks.
    pub fn to_json(&self) -> Value {
        let system = if self.system_prompt.is_empty() {
            Value::Null
        } else {
            json!([{
                "type": "text",
                "text": self.system_prompt,
                "cache_control": { "type": "ephemeral" }
            }])
        };

        let tools_json: Vec<Value> = self
            .tools
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let mut obj = json!({
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.input_schema,
                    "eager_input_streaming": true,
                });
                if i + 1 == self.tools.len() {
                    obj["cache_control"] = json!({ "type": "ephemeral" });
                }
                obj
            })
            .collect();

        let mut messages: Vec<Value> = Vec::new();
        for entry in &self.history {
            match entry {
                LogEntry::UserMessage { text, .. } => {
                    messages.push(json!({
                        "role": "user",
                        "content": [{ "type": "text", "text": text }]
                    }));
                }
                LogEntry::MidSystemMessage { text, .. } => {
                    messages.push(json!({
                        "role": "user",
                        "content": [{ "type": "text", "text": format!("[system]: {text}") }]
                    }));
                }
                LogEntry::AssistantMessage { content, .. } => {
                    let blocks: Vec<Value> = content
                        .iter()
                        .map(|b| match b {
                            ContentBlock::Text { text } => {
                                json!({ "type": "text", "text": text })
                            }
                            ContentBlock::Thinking {
                                thinking,
                                signature,
                            } => json!({
                                "type": "thinking",
                                "thinking": thinking,
                                "signature": signature
                            }),
                            ContentBlock::RedactedThinking { data } => json!({
                                "type": "redacted_thinking",
                                "data": data
                            }),
                            ContentBlock::ToolUse { id, name, input } => json!({
                                "type": "tool_use",
                                "id": id,
                                "name": name,
                                "input": input
                            }),
                            ContentBlock::Compaction { content } => json!({
                                "type": "compaction",
                                "content": content
                            }),
                        })
                        .collect();
                    messages.push(json!({ "role": "assistant", "content": blocks }));
                }
                LogEntry::ToolResults { results } => {
                    let blocks: Vec<Value> = results
                        .iter()
                        .map(|r| {
                            json!({
                                "type": "tool_result",
                                "tool_use_id": r.tool_use_id,
                                "content": r.content,
                                "is_error": r.is_error
                            })
                        })
                        .collect();
                    messages.push(json!({ "role": "user", "content": blocks }));
                }
            }
        }

        // Place a cache breakpoint on the newest turn's last content block.
        if let Some(last_msg) = messages.last_mut() {
            if let Some(arr) = last_msg["content"].as_array_mut() {
                if let Some(last_block) = arr.last_mut() {
                    last_block["cache_control"] = json!({ "type": "ephemeral" });
                }
            }
        }

        let effort_str = match self.effort {
            Effort::Low => "low",
            Effort::Medium => "medium",
            Effort::High => "high",
        };

        let mut body = json!({
            "model": self.model,
            "max_tokens": self.max_tokens,
            "stream": true,
            "thinking": { "type": "adaptive", "display": "summarized" },
            "output_config": { "effort": effort_str },
            "fallbacks": "default",
            "messages": messages,
        });
        if !system.is_null() {
            body["system"] = system;
        }
        if !tools_json.is_empty() {
            body["tools"] = Value::Array(tools_json);
        }
        if self.compaction_enabled {
            body["context_management"] = json!({
                "edits": [{ "type": "compact_20260112" }]
            });
        }
        body
    }

    pub fn beta_header(&self) -> String {
        if self.compaction_enabled {
            format!("{BETA_FALLBACK},{BETA_COMPACT}")
        } else {
            BETA_FALLBACK.to_string()
        }
    }
}

/// Client for streaming `POST /v1/messages` over HTTP (for tests) or HTTPS.
#[derive(Clone, Debug)]
pub struct MessagesClient {
    base_url: String,
}

impl MessagesClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
        }
    }

    pub fn anthropic() -> Self {
        Self::new(ANTHROPIC_API_BASE)
    }

    /// Stream SSE events from `POST /v1/messages`, invoking `on_event` for each
    /// parsed event as soon as it arrives.
    pub async fn stream_messages(
        &self,
        api_key: &str,
        req: &MessagesRequest,
        mut on_event: impl FnMut(
            SseEvent,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
    ) -> Result<()> {
        let (use_tls, host, port, path_prefix) = parse_base_url(&self.base_url)?;
        let body = serde_json::to_vec(&req.to_json())?;
        let beta = req.beta_header();
        let path = format!("{path_prefix}/v1/messages");
        let http_req = format!(
            "POST {path} HTTP/1.1\r\n\
             Host: {host}\r\n\
             Content-Type: application/json\r\n\
             Accept: text/event-stream\r\n\
             x-api-key: {api_key}\r\n\
             anthropic-version: {ANTHROPIC_VERSION}\r\n\
             anthropic-beta: {beta}\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n",
            body.len()
        );

        let tcp = TcpStream::connect((host.as_str(), port)).await?;
        if use_tls {
            let mut stream = tls_connect(tcp, &host).await?;
            stream.write_all(http_req.as_bytes()).await?;
            stream.write_all(&body).await?;
            stream.flush().await?;
            read_sse_response(stream, &mut on_event).await
        } else {
            let mut stream = tcp;
            stream.write_all(http_req.as_bytes()).await?;
            stream.write_all(&body).await?;
            stream.flush().await?;
            read_sse_response(stream, &mut on_event).await
        }
    }
}

fn parse_base_url(url: &str) -> Result<(bool, String, u16, String)> {
    let (use_tls, rest, default_port) = if let Some(r) = url.strip_prefix("https://") {
        (true, r, 443u16)
    } else if let Some(r) = url.strip_prefix("http://") {
        (false, r, 80u16)
    } else {
        return Err(format!("unsupported URL scheme: {url}").into());
    };
    let (authority, path_prefix) = match rest.split_once('/') {
        Some((a, p)) => (a, format!("/{}", p.trim_end_matches('/'))),
        None => (rest, String::new()),
    };
    let (host, port) = if let Some(stripped) = authority.strip_prefix('[') {
        let (h, tail) = stripped.split_once(']').ok_or("bad IPv6 URL host")?;
        let p = tail
            .strip_prefix(':')
            .map(|p| p.parse::<u16>())
            .transpose()?
            .unwrap_or(default_port);
        (h.to_string(), p)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        (h.to_string(), p.parse::<u16>()?)
    } else {
        (authority.to_string(), default_port)
    };
    Ok((use_tls, host, port, path_prefix))
}

/// Minimal async rustls wrapper over `TcpStream` so HTTPS works without adding
/// `tokio-rustls` or `reqwest` to `Cargo.lock`.
struct TlsStream {
    tcp: TcpStream,
    conn: ClientConnection,
    read_buf: Vec<u8>,
    read_pos: usize,
}

async fn tls_connect(tcp: TcpStream, host: &str) -> Result<TlsStream> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let native = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    for cert in native.certs {
        let _ = roots.add(cert);
    }
    let cfg = ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = ServerName::try_from(host.to_string())?;
    let conn = ClientConnection::new(Arc::new(cfg), server_name)?;
    let mut s = TlsStream {
        tcp,
        conn,
        read_buf: Vec::new(),
        read_pos: 0,
    };
    while s.conn.is_handshaking() {
        s.flush_tls_write().await?;
        if s.conn.wants_read() {
            s.pump_tls_read().await?;
        }
    }
    s.flush_tls_write().await?;
    Ok(s)
}

impl TlsStream {
    async fn flush_tls_write(&mut self) -> Result<()> {
        let mut out = Vec::new();
        while self.conn.wants_write() {
            self.conn.write_tls(&mut out)?;
        }
        if !out.is_empty() {
            self.tcp.write_all(&out).await?;
        }
        Ok(())
    }

    async fn pump_tls_read(&mut self) -> Result<usize> {
        let mut raw = [0u8; 8192];
        let n = self.tcp.read(&mut raw).await?;
        if n == 0 {
            return Ok(0);
        }
        let mut slice = &raw[..n];
        while !slice.is_empty() {
            let consumed = self.conn.read_tls(&mut slice)?;
            if consumed == 0 {
                break;
            }
            self.conn.process_new_packets()?;
        }
        self.flush_tls_write().await?;
        Ok(n)
    }

    async fn write_all(&mut self, data: &[u8]) -> Result<()> {
        self.conn.writer().write_all(data)?;
        self.flush_tls_write().await
    }

    async fn flush(&mut self) -> Result<()> {
        self.flush_tls_write().await?;
        self.tcp.flush().await?;
        Ok(())
    }

    async fn read_chunk(&mut self, dst: &mut [u8]) -> Result<usize> {
        loop {
            if self.read_pos < self.read_buf.len() {
                let avail = self.read_buf.len() - self.read_pos;
                let n = avail.min(dst.len());
                dst[..n].copy_from_slice(&self.read_buf[self.read_pos..self.read_pos + n]);
                self.read_pos += n;
                if self.read_pos == self.read_buf.len() {
                    self.read_buf.clear();
                    self.read_pos = 0;
                }
                return Ok(n);
            }
            let mut tmp = [0u8; 8192];
            match self.conn.reader().read(&mut tmp) {
                Ok(0) => return Ok(0),
                Ok(n) => {
                    self.read_buf.extend_from_slice(&tmp[..n]);
                    continue;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                Err(e) => return Err(e.into()),
            }
            let n = self.pump_tls_read().await?;
            if n == 0 {
                return Ok(0);
            }
        }
    }
}

enum AnyStream {
    Plain(BufReader<TcpStream>),
    Tls(Box<TlsStream>, Vec<u8>),
}

impl AnyStream {
    async fn read_line_raw(&mut self, out: &mut String) -> Result<usize> {
        out.clear();
        match self {
            AnyStream::Plain(r) => Ok(r.read_line(out).await?),
            AnyStream::Tls(s, buf) => loop {
                if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = buf.drain(..=pos).collect();
                    *out = String::from_utf8_lossy(&line).into_owned();
                    return Ok(out.len());
                }
                let mut chunk = [0u8; 4096];
                let n = s.read_chunk(&mut chunk).await?;
                if n == 0 {
                    if !buf.is_empty() {
                        let rest = std::mem::take(buf);
                        *out = String::from_utf8_lossy(&rest).into_owned();
                        return Ok(out.len());
                    }
                    return Ok(0);
                }
                buf.extend_from_slice(&chunk[..n]);
            },
        }
    }

    async fn read_exact_bytes(&mut self, len: usize) -> Result<Vec<u8>> {
        let mut out = vec![0u8; len];
        match self {
            AnyStream::Plain(r) => {
                r.read_exact(&mut out).await?;
                Ok(out)
            }
            AnyStream::Tls(s, buf) => {
                let mut filled = 0;
                while filled < len {
                    if !buf.is_empty() {
                        let take = (len - filled).min(buf.len());
                        out[filled..filled + take].copy_from_slice(&buf[..take]);
                        buf.drain(..take);
                        filled += take;
                        continue;
                    }
                    let mut chunk = [0u8; 4096];
                    let n = s.read_chunk(&mut chunk).await?;
                    if n == 0 {
                        return Err("unexpected EOF in TLS chunked stream".into());
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                Ok(out)
            }
        }
    }
}

trait IntoAnyStream {
    fn into_any(self) -> AnyStream;
}

impl IntoAnyStream for TcpStream {
    fn into_any(self) -> AnyStream {
        AnyStream::Plain(BufReader::new(self))
    }
}

impl IntoAnyStream for TlsStream {
    fn into_any(self) -> AnyStream {
        AnyStream::Tls(Box::new(self), Vec::new())
    }
}

async fn read_sse_response<S: IntoAnyStream>(
    stream: S,
    on_event: &mut impl FnMut(
        SseEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
) -> Result<()> {
    let mut s = stream.into_any();
    let mut line = String::new();

    // Parse status line.
    if s.read_line_raw(&mut line).await? == 0 {
        return Err("empty HTTP response from Messages API".into());
    }
    let status_code: u16 = line
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .ok_or_else(|| format!("malformed HTTP status line: {line:?}"))?;

    // Parse response headers.
    let mut chunked = false;
    loop {
        if s.read_line_raw(&mut line).await? == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            }
        }
    }

    if !(200..300).contains(&status_code) {
        let mut err_body = String::new();
        while s.read_line_raw(&mut line).await? > 0 {
            err_body.push_str(&line);
            if err_body.len() > 4096 {
                break;
            }
        }
        return Err(format!("Messages API HTTP {status_code}: {}", err_body.trim()).into());
    }

    // Stream SSE lines (handling chunked transfer framing transparently if present).
    let mut event_name = String::new();
    let mut data_lines = Vec::<String>::new();
    let mut sse_buf = String::new();

    loop {
        let n = s.read_line_raw(&mut line).await?;
        if n == 0 {
            break;
        }
        if chunked {
            let size_hex = line.trim().split(';').next().unwrap_or("");
            if size_hex.is_empty() {
                continue;
            }
            let chunk_len = usize::from_str_radix(size_hex, 16)
                .map_err(|_| format!("invalid chunk size: {size_hex:?}"))?;
            if chunk_len == 0 {
                break;
            }
            let bytes = s.read_exact_bytes(chunk_len).await?;
            // Consume trailing CRLF after the chunk payload.
            let _ = s.read_line_raw(&mut line).await?;
            sse_buf.push_str(&String::from_utf8_lossy(&bytes));
            while let Some(pos) = sse_buf.find('\n') {
                let one = sse_buf[..pos].trim_end_matches('\r').to_string();
                sse_buf.drain(..=pos);
                process_sse_line(&one, &mut event_name, &mut data_lines, on_event).await;
            }
            continue;
        }
        let one = line.trim_end_matches(['\r', '\n']);
        process_sse_line(one, &mut event_name, &mut data_lines, on_event).await;
    }

    // Flush any final event without trailing newline.
    if !data_lines.is_empty() {
        process_sse_line("", &mut event_name, &mut data_lines, on_event).await;
    }
    Ok(())
}

async fn process_sse_line(
    line: &str,
    event_name: &mut String,
    data_lines: &mut Vec<String>,
    on_event: &mut impl FnMut(
        SseEvent,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
) {
    if line.is_empty() {
        if !data_lines.is_empty() {
            let data = data_lines.join("\n");
            data_lines.clear();
            let ev_type = std::mem::take(event_name);
            if let Some(ev) = parse_sse_event(&ev_type, &data) {
                on_event(ev).await;
            }
        }
        return;
    }
    if let Some(rest) = line.strip_prefix("event:") {
        *event_name = rest.trim().to_string();
    } else if let Some(rest) = line.strip_prefix("data:") {
        data_lines.push(rest.trim_start().to_string());
    }
}

pub fn parse_sse_event(event_type: &str, data: &str) -> Option<SseEvent> {
    let v: Value = serde_json::from_str(data).ok()?;
    let ty = v["type"].as_str().unwrap_or(event_type);
    match ty {
        "message_start" => {
            let msg = &v["message"];
            let usage: Usage = serde_json::from_value(msg["usage"].clone()).unwrap_or_default();
            Some(SseEvent::MessageStart {
                message_id: msg["id"].as_str().unwrap_or_default().to_string(),
                model: msg["model"].as_str().unwrap_or_default().to_string(),
                usage,
            })
        }
        "content_block_start" => {
            let index = v["index"].as_u64()? as usize;
            let cb = &v["content_block"];
            Some(SseEvent::ContentBlockStart {
                index,
                block_type: cb["type"].as_str().unwrap_or("text").to_string(),
                id: cb["id"].as_str().map(str::to_string),
                name: cb["name"].as_str().map(str::to_string),
                initial_text: cb["content"]
                    .as_str()
                    .or_else(|| cb["text"].as_str())
                    .or_else(|| cb["data"].as_str())
                    .map(str::to_string),
            })
        }
        "content_block_delta" => {
            let index = v["index"].as_u64()? as usize;
            let delta = &v["delta"];
            match delta["type"].as_str()? {
                "text_delta" => Some(SseEvent::TextDelta {
                    index,
                    text: delta["text"].as_str()?.to_string(),
                }),
                "thinking_delta" => Some(SseEvent::ThinkingDelta {
                    index,
                    thinking: delta["thinking"].as_str()?.to_string(),
                }),
                "input_json_delta" => Some(SseEvent::InputJsonDelta {
                    index,
                    partial_json: delta["partial_json"].as_str()?.to_string(),
                }),
                "signature_delta" => Some(SseEvent::SignatureDelta {
                    index,
                    signature: delta["signature"].as_str()?.to_string(),
                }),
                _ => None,
            }
        }
        "content_block_stop" => Some(SseEvent::ContentBlockStop {
            index: v["index"].as_u64()? as usize,
        }),
        "message_delta" => {
            let stop_reason = v["delta"]["stop_reason"]
                .as_str()
                .and_then(|s| serde_json::from_value::<StopReason>(Value::String(s.into())).ok());
            let usage: Usage = serde_json::from_value(v["usage"].clone()).unwrap_or_default();
            Some(SseEvent::MessageDelta { stop_reason, usage })
        }
        "message_stop" => Some(SseEvent::MessageStop),
        "ping" => Some(SseEvent::Ping),
        "error" => Some(SseEvent::Error(
            v["error"]["message"]
                .as_str()
                .unwrap_or("API stream error")
                .to_string(),
        )),
        _ => None,
    }
}
