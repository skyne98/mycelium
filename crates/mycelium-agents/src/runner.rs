//! Agent session helpers and the multiplayer `AgentRunner`.
//!
//! Responsibilities:
//! - Session lifecycle in doc `sessions` (create, list, get, owner handover).
//! - Shared collaborative prompt draft in text doc `session/<id>/draft`.
//! - Append-only verbatim API transcript in stream `session/<id>/log`.
//! - Real-time streaming fan-out over channel `session/<id>/live` + partial
//!   reply persistence in text doc `session/<id>/inflight` for late joiners.
//! - Schema-validated parallel tool execution with cross-device approval gates
//!   in doc `session/<id>/approvals`.
//! - API key loading from M6 sealed secrets (`anthropic_api_key`), falling back
//!   to `ANTHROPIC_API_KEY`.

use crate::api::{MessagesClient, MessagesRequest, SseEvent};
use crate::model::{
    approvals_doc, draft_doc, inflight_doc, live_channel, log_stream, ApprovalDecision,
    ApprovalRecord, ContentBlock, Effort, LiveEvent, LogEntry, SessionMeta, SessionStatus,
    StopReason, ToolResultBlock, ToolSpec, Usage, API_KEY_SECRET, DEFAULT_MODEL, SESSIONS_DOC,
};
use crate::tools::{execute_tool, validate_tool_input, ToolRegistry};
use mycelium::{Activity, ChannelEvent, DeviceId, Here, Mycelium, Result};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};

const LOG_TYPE_TAG: &str = "mycelium_agents::log";
const LIVE_TYPE_TAG: &str = "mycelium_agents::live";

/// Parameters for creating a new session.
#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub title: String,
    pub model: String,
    pub effort: Effort,
    pub system_prompt: String,
    pub tools: Vec<ToolSpec>,
    pub compaction_enabled: bool,
}

impl SessionConfig {
    pub fn new(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
            model: DEFAULT_MODEL.to_string(),
            effort: Effort::High,
            system_prompt: String::new(),
            tools: Vec::new(),
            compaction_enabled: false,
        }
    }
}

/// Snapshot of a session suitable for rendering or catching up a late joiner.
#[derive(Clone, Debug)]
pub struct SessionView {
    pub meta: Option<SessionMeta>,
    pub log: Vec<(u64, LogEntry)>,
    pub inflight: String,
    pub draft: String,
    pub approvals: Vec<ApprovalRecord>,
}

/// Result of running one complete agent turn (potentially multiple tool rounds).
#[derive(Clone, Debug)]
pub struct TurnOutcome {
    pub stop_reason: StopReason,
    pub rounds: usize,
    pub usage: Usage,
    pub last_message_id: String,
}

// ------------------------------------------------------------ session helpers

/// Create a new session in doc `sessions`, owned by this user and assigned to
/// this device as its initial runner.
pub async fn create_session(
    db: &Mycelium,
    session_id: impl Into<String>,
    cfg: SessionConfig,
) -> Result<SessionMeta> {
    let id = session_id.into();
    let me = db.me();
    let meta = SessionMeta {
        id: id.clone(),
        title: cfg.title,
        owner: me.user.clone(),
        runner: me.id,
        model: cfg.model,
        effort: cfg.effort,
        status: SessionStatus::Idle,
        participants: vec![me.user],
        system_prompt: cfg.system_prompt,
        tools: cfg.tools,
        compaction_enabled: cfg.compaction_enabled,
    };
    save_session_meta(db, &meta).await?;
    Ok(meta)
}

pub async fn save_session_meta(db: &Mycelium, meta: &SessionMeta) -> Result<()> {
    let doc = db.doc(SESSIONS_DOC);
    let raw = serde_json::to_vec(meta)?;
    doc.set_raw(&meta.id, raw)?;
    doc.sync().await?;
    Ok(())
}

pub async fn get_session(db: &Mycelium, session_id: &str) -> Result<Option<SessionMeta>> {
    let doc = db.doc(SESSIONS_DOC);
    let _ = doc.sync().await;
    let Some(raw) = doc.get_raw(session_id) else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_slice(&raw)?))
}

pub async fn list_sessions(db: &Mycelium) -> Result<Vec<SessionMeta>> {
    let doc = db.doc(SESSIONS_DOC);
    let _ = doc.sync().await;
    let mut out: Vec<SessionMeta> = doc
        .entries_raw()
        .into_values()
        .filter_map(|b| serde_json::from_slice::<SessionMeta>(&b).ok())
        .collect();
    out.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(out)
}

/// Hand over a session's active runner to `new_runner`. Only the session owner
/// may perform a handover.
pub async fn handover_session(
    db: &Mycelium,
    session_id: &str,
    new_runner: DeviceId,
) -> Result<SessionMeta> {
    let mut meta = get_session(db, session_id)
        .await?
        .ok_or_else(|| format!("session '{session_id}' not found"))?;
    let me = db.me();
    if me.user != meta.owner {
        return Err(format!(
            "only session owner {} can hand over session '{session_id}'",
            meta.owner
        )
        .into());
    }
    meta.runner = new_runner;
    meta.status = SessionStatus::Idle;
    save_session_meta(db, &meta).await?;
    Ok(meta)
}

/// Append a user message to `session/<id>/log`.
pub async fn submit_prompt(
    db: &Mycelium,
    session_id: &str,
    text: impl Into<String>,
) -> Result<u64> {
    let me = db.me();
    let entry = LogEntry::UserMessage {
        author: me.user,
        device: me.id,
        text: text.into(),
    };
    append_log(db, session_id, &entry).await
}

/// Read the collaborative `session/<id>/draft`, clear it, and submit it as a
/// `UserMessage`. Returns `Ok(None)` if the draft is empty or whitespace-only.
pub async fn submit_draft(db: &Mycelium, session_id: &str) -> Result<Option<u64>> {
    let draft = db.text(&draft_doc(session_id));
    let _ = draft.sync().await;
    let text = draft.get();
    if text.trim().is_empty() {
        return Ok(None);
    }
    let char_len = text.chars().count();
    draft.splice(0, char_len, "")?;
    let _ = draft.sync().await;
    let idx = submit_prompt(db, session_id, text).await?;
    Ok(Some(idx))
}

/// Append a mid-conversation operator instruction without mutating the frozen
/// `system_prompt` (preserving prompt-cache prefixes).
pub async fn add_mid_system_message(
    db: &Mycelium,
    session_id: &str,
    text: impl Into<String>,
) -> Result<u64> {
    let me = db.me();
    let entry = LogEntry::MidSystemMessage {
        author: me.user,
        text: text.into(),
    };
    append_log(db, session_id, &entry).await
}

pub async fn append_log(db: &Mycelium, session_id: &str, entry: &LogEntry) -> Result<u64> {
    let json = serde_json::to_string(entry)?;
    db.stream::<String>(&log_stream(session_id))
        .type_tag(LOG_TYPE_TAG)
        .append(&json)
        .await
}

/// Read all currently committed entries in `session/<id>/log`.
pub async fn read_log(db: &Mycelium, session_id: &str) -> Result<Vec<(u64, LogEntry)>> {
    let stream = db
        .stream::<String>(&log_stream(session_id))
        .type_tag(LOG_TYPE_TAG);
    let len = stream.len().await?;
    if len == 0 {
        return Ok(Vec::new());
    }
    let mut rx = stream.watch(0).await?;
    let mut out = Vec::with_capacity(len as usize);
    while out.len() < len as usize {
        let Some((idx, raw)) = rx.recv().await else {
            break;
        };
        if let Ok(entry) = serde_json::from_str::<LogEntry>(&raw) {
            out.push((idx, entry));
        }
        if idx + 1 >= len {
            break;
        }
    }
    Ok(out)
}

/// Subscribe to real-time `LiveEvent`s on channel `session/<id>/live`.
pub async fn subscribe_live(
    db: &Mycelium,
    session_id: &str,
) -> Result<mpsc::Receiver<ChannelEvent<LiveEvent>>> {
    let mut raw_rx = db
        .channel::<String>(&live_channel(session_id))
        .type_tag(LIVE_TYPE_TAG)
        .subscribe()
        .await?;
    let (tx, rx) = mpsc::channel(256);
    tokio::spawn(async move {
        while let Some(ev) = raw_rx.recv().await {
            let mapped = match ev {
                ChannelEvent::Message(dev, s) => match serde_json::from_str::<LiveEvent>(&s) {
                    Ok(le) => ChannelEvent::Message(dev, le),
                    Err(_) => continue,
                },
                ChannelEvent::Gap(n) => ChannelEvent::Gap(n),
                ChannelEvent::PublisherClosed(dev) => ChannelEvent::PublisherClosed(dev),
            };
            if tx.send(mapped).await.is_err() {
                return;
            }
        }
    });
    Ok(rx)
}

async fn publish_live(db: &Mycelium, session_id: &str, ev: &LiveEvent) {
    if let Ok(json) = serde_json::to_string(ev) {
        let _ = db
            .channel::<String>(&live_channel(session_id))
            .type_tag(LIVE_TYPE_TAG)
            .publish(&json)
            .await;
    }
}

/// List all approval records for `session_id`.
pub async fn list_approvals(db: &Mycelium, session_id: &str) -> Result<Vec<ApprovalRecord>> {
    let doc = db.doc(&approvals_doc(session_id));
    let _ = doc.sync().await;
    let mut out: Vec<ApprovalRecord> = doc
        .entries_raw()
        .into_values()
        .filter_map(|b| serde_json::from_slice::<ApprovalRecord>(&b).ok())
        .collect();
    out.sort_by(|a, b| a.call_id.cmp(&b.call_id));
    Ok(out)
}

/// Approve or deny a pending tool call from any device.
pub async fn resolve_approval(
    db: &Mycelium,
    session_id: &str,
    call_id: &str,
    approved: bool,
) -> Result<ApprovalRecord> {
    let doc = db.doc(&approvals_doc(session_id));
    let _ = doc.sync().await;
    let raw = doc
        .get_raw(call_id)
        .ok_or_else(|| format!("approval request '{call_id}' not found"))?;
    let mut rec: ApprovalRecord = serde_json::from_slice(&raw)?;
    let me = db.me();
    rec.decision = Some(ApprovalDecision {
        approved,
        by: me.user.clone(),
        device: me.id,
    });
    doc.set_raw(call_id, serde_json::to_vec(&rec)?)?;
    doc.sync().await?;
    publish_live(
        db,
        session_id,
        &LiveEvent::ToolApprovalResolved {
            call_id: call_id.to_string(),
            approved,
            by: me.user,
        },
    )
    .await;
    Ok(rec)
}

/// Reconstruct the complete current view of a session (committed log + partial
/// in-flight response + collaborative draft + approvals). Used by UIs and late
/// joiners catching up mid-reply.
pub async fn reconstruct_view(db: &Mycelium, session_id: &str) -> Result<SessionView> {
    let meta = get_session(db, session_id).await?;
    let log = read_log(db, session_id).await?;
    let inflight_t = db.text(&inflight_doc(session_id));
    let _ = inflight_t.sync().await;
    let inflight = inflight_t.get();
    let draft_t = db.text(&draft_doc(session_id));
    let _ = draft_t.sync().await;
    let draft = draft_t.get();
    let approvals = list_approvals(db, session_id).await?;
    Ok(SessionView {
        meta,
        log,
        inflight,
        draft,
        approvals,
    })
}

// ----------------------------------------------------------------- AgentRunner

/// Runs LLM turns for sessions assigned to this device, fanning out live
/// streaming events over mycelium channels and persisting the verbatim
/// transcript to the session's Raft log.
#[derive(Clone)]
pub struct AgentRunner {
    db: Mycelium,
    api: MessagesClient,
    tools: Arc<ToolRegistry>,
    max_tokens: u32,
    tool_timeout: Duration,
    approval_timeout: Duration,
}

impl AgentRunner {
    pub fn new(db: Mycelium, api: MessagesClient, tools: Arc<ToolRegistry>) -> Self {
        Self {
            db,
            api,
            tools,
            max_tokens: 4096,
            tool_timeout: Duration::from_secs(30),
            approval_timeout: Duration::from_secs(300),
        }
    }

    pub fn with_max_tokens(mut self, max_tokens: u32) -> Self {
        self.max_tokens = max_tokens;
        self
    }

    pub fn with_tool_timeout(mut self, timeout: Duration) -> Self {
        self.tool_timeout = timeout;
        self
    }

    pub fn with_approval_timeout(mut self, timeout: Duration) -> Self {
        self.approval_timeout = timeout;
        self
    }

    /// Resolve the Anthropic API key from M6 sealed secrets (`anthropic_api_key`)
    /// first, falling back to `ANTHROPIC_API_KEY`.
    pub async fn resolve_api_key(&self) -> Result<String> {
        let mut secret_err = None;
        match self.db.secrets().get(API_KEY_SECRET).await {
            Ok(Some(secret)) => {
                let s = String::from_utf8(secret.as_bytes().to_vec())
                    .map_err(|_| "anthropic_api_key secret is not valid UTF-8")?;
                let trimmed = s.trim().to_string();
                if !trimmed.is_empty() {
                    return Ok(trimmed);
                }
            }
            Ok(None) => {}
            Err(e) => secret_err = Some(e),
        }
        if let Ok(env_key) = std::env::var("ANTHROPIC_API_KEY") {
            let trimmed = env_key.trim().to_string();
            if !trimmed.is_empty() {
                return Ok(trimmed);
            }
        }
        if let Some(e) = secret_err {
            return Err(e);
        }
        Err(
            "API key unavailable: store 'anthropic_api_key' in mycelium secrets or set ANTHROPIC_API_KEY"
                .into(),
        )
    }

    /// Run one full turn (including any `tool_use` follow-up rounds) for
    /// `session_id`. Requires this device to be the session's active `runner`.
    pub async fn run_turn(&self, session_id: &str) -> Result<TurnOutcome> {
        let mut meta = get_session(&self.db, session_id)
            .await?
            .ok_or_else(|| format!("session '{session_id}' not found"))?;
        if meta.runner != self.db.device_id() {
            return Err(format!(
                "device {} is not the active runner for session '{}' (active runner: {})",
                self.db.device_id(),
                session_id,
                meta.runner
            )
            .into());
        }

        let api_key = self.resolve_api_key().await?;
        let mut total_usage = Usage::default();
        let mut rounds = 0usize;

        let presence = self.db.presence();
        let _ = presence
            .set(Here {
                activity: Activity::Custom(format!("running:{session_id}")),
                status: Some("streaming".to_string()),
            })
            .await;

        let result = loop {
            rounds += 1;
            meta.status = SessionStatus::Running;
            let _ = save_session_meta(&self.db, &meta).await;

            let history: Vec<LogEntry> = read_log(&self.db, session_id)
                .await?
                .into_iter()
                .map(|(_, e)| e)
                .collect();

            let req = MessagesRequest {
                model: meta.model.clone(),
                max_tokens: self.max_tokens,
                system_prompt: meta.system_prompt.clone(),
                tools: meta.tools.clone(),
                effort: meta.effort,
                compaction_enabled: meta.compaction_enabled,
                history,
            };

            let round_res = self.run_single_round(session_id, &api_key, &req).await;
            let (msg_id, model, content, stop_reason, usage) = match round_res {
                Ok(v) => v,
                Err(e) => {
                    meta.status = SessionStatus::Error;
                    let _ = save_session_meta(&self.db, &meta).await;
                    break Err(e);
                }
            };

            total_usage.input_tokens += usage.input_tokens;
            total_usage.output_tokens += usage.output_tokens;
            total_usage.cache_creation_input_tokens += usage.cache_creation_input_tokens;
            total_usage.cache_read_input_tokens += usage.cache_read_input_tokens;

            // Append exact assistant blocks to the durable log, then clear inflight.
            append_log(
                &self.db,
                session_id,
                &LogEntry::AssistantMessage {
                    message_id: msg_id.clone(),
                    model,
                    content: content.clone(),
                    stop_reason,
                    usage,
                },
            )
            .await?;
            clear_inflight(&self.db, session_id).await;

            // Check stop_reason BEFORE acting on content.
            match stop_reason {
                StopReason::ToolUse => {
                    let results = self
                        .handle_tool_uses(session_id, &mut meta, &content)
                        .await?;
                    append_log(&self.db, session_id, &LogEntry::ToolResults { results }).await?;
                    // Check we are still the assigned runner before next round.
                    if let Ok(Some(latest)) = get_session(&self.db, session_id).await {
                        meta = latest;
                        if meta.runner != self.db.device_id() {
                            break Ok(TurnOutcome {
                                stop_reason,
                                rounds,
                                usage: total_usage,
                                last_message_id: msg_id,
                            });
                        }
                    }
                    continue;
                }
                StopReason::Refusal => {
                    meta.status = SessionStatus::Error;
                    let _ = save_session_meta(&self.db, &meta).await;
                    break Ok(TurnOutcome {
                        stop_reason,
                        rounds,
                        usage: total_usage,
                        last_message_id: msg_id,
                    });
                }
                StopReason::MaxTokens | StopReason::PauseTurn => {
                    meta.status = SessionStatus::Paused;
                    let _ = save_session_meta(&self.db, &meta).await;
                    break Ok(TurnOutcome {
                        stop_reason,
                        rounds,
                        usage: total_usage,
                        last_message_id: msg_id,
                    });
                }
                StopReason::EndTurn | StopReason::StopSequence | StopReason::Other => {
                    meta.status = SessionStatus::Idle;
                    let _ = save_session_meta(&self.db, &meta).await;
                    break Ok(TurnOutcome {
                        stop_reason,
                        rounds,
                        usage: total_usage,
                        last_message_id: msg_id,
                    });
                }
            }
        };

        let _ = presence.clear().await;
        result
    }

    async fn run_single_round(
        &self,
        session_id: &str,
        api_key: &str,
        req: &MessagesRequest,
    ) -> Result<(String, String, Vec<ContentBlock>, StopReason, Usage)> {
        clear_inflight(&self.db, session_id).await;

        let (ev_tx, mut ev_rx) = mpsc::channel::<SseEvent>(256);
        let api = self.api.clone();
        let api_key_owned = api_key.to_string();
        let req_owned = req.clone();
        let stream_task = tokio::spawn(async move {
            api.stream_messages(&api_key_owned, &req_owned, move |ev| {
                let tx = ev_tx.clone();
                Box::pin(async move {
                    let _ = tx.send(ev).await;
                })
            })
            .await
        });

        let mut message_id = String::new();
        let mut model = req.model.clone();
        let mut stop_reason = StopReason::EndTurn;
        let mut usage = Usage::default();
        let mut blocks: BTreeMap<usize, BlockAccum> = BTreeMap::new();
        let mut stream_err: Option<String> = None;

        let inflight = self.db.text(&inflight_doc(session_id));

        while let Some(ev) = ev_rx.recv().await {
            match ev {
                SseEvent::MessageStart {
                    message_id: id,
                    model: m,
                    usage: u,
                } => {
                    message_id = id.clone();
                    if !m.is_empty() {
                        model = m.clone();
                    }
                    usage.input_tokens = u.input_tokens;
                    usage.cache_creation_input_tokens = u.cache_creation_input_tokens;
                    usage.cache_read_input_tokens = u.cache_read_input_tokens;
                    publish_live(
                        &self.db,
                        session_id,
                        &LiveEvent::MessageStart {
                            message_id: id,
                            model: model.clone(),
                        },
                    )
                    .await;
                }
                SseEvent::ContentBlockStart {
                    index,
                    block_type,
                    id,
                    name,
                    initial_text,
                } => {
                    let acc = match block_type.as_str() {
                        "thinking" => BlockAccum::Thinking {
                            thinking: initial_text.unwrap_or_default(),
                            signature: String::new(),
                        },
                        "redacted_thinking" => BlockAccum::RedactedThinking {
                            data: initial_text.unwrap_or_default(),
                        },
                        "tool_use" => BlockAccum::ToolUse {
                            id: id.clone().unwrap_or_default(),
                            name: name.clone().unwrap_or_default(),
                            partial_json: String::new(),
                        },
                        "compaction" => BlockAccum::Compaction {
                            content: initial_text.unwrap_or_default(),
                        },
                        _ => {
                            let initial = initial_text.unwrap_or_default();
                            if !initial.is_empty() {
                                let pos = inflight.len();
                                let _ = inflight.insert(pos, &initial);
                                let _ = inflight.sync().await;
                            }
                            BlockAccum::Text(initial)
                        }
                    };
                    blocks.insert(index, acc);
                    publish_live(
                        &self.db,
                        session_id,
                        &LiveEvent::ContentBlockStart {
                            index,
                            block_type,
                            id,
                            name,
                        },
                    )
                    .await;
                }
                SseEvent::TextDelta { index, text } => {
                    if let Some(BlockAccum::Text(buf)) = blocks.get_mut(&index) {
                        buf.push_str(&text);
                    }
                    if !text.is_empty() {
                        let pos = inflight.len();
                        let _ = inflight.insert(pos, &text);
                        let _ = inflight.sync().await;
                    }
                    publish_live(&self.db, session_id, &LiveEvent::TextDelta { index, text }).await;
                }
                SseEvent::ThinkingDelta { index, thinking } => {
                    if let Some(BlockAccum::Thinking { thinking: buf, .. }) = blocks.get_mut(&index)
                    {
                        buf.push_str(&thinking);
                    }
                    publish_live(
                        &self.db,
                        session_id,
                        &LiveEvent::ThinkingDelta { index, thinking },
                    )
                    .await;
                }
                SseEvent::InputJsonDelta {
                    index,
                    partial_json,
                } => {
                    if let Some(BlockAccum::ToolUse {
                        partial_json: buf, ..
                    }) = blocks.get_mut(&index)
                    {
                        buf.push_str(&partial_json);
                    }
                    publish_live(
                        &self.db,
                        session_id,
                        &LiveEvent::InputJsonDelta {
                            index,
                            partial_json,
                        },
                    )
                    .await;
                }
                SseEvent::SignatureDelta { index, signature } => {
                    if let Some(BlockAccum::Thinking { signature: buf, .. }) =
                        blocks.get_mut(&index)
                    {
                        buf.push_str(&signature);
                    }
                    publish_live(
                        &self.db,
                        session_id,
                        &LiveEvent::SignatureDelta { index, signature },
                    )
                    .await;
                }
                SseEvent::ContentBlockStop { index } => {
                    publish_live(&self.db, session_id, &LiveEvent::ContentBlockStop { index })
                        .await;
                }
                SseEvent::MessageDelta {
                    stop_reason: sr,
                    usage: u,
                } => {
                    if let Some(sr) = sr {
                        stop_reason = sr;
                    }
                    if u.output_tokens > 0 {
                        usage.output_tokens = u.output_tokens;
                    }
                    if u.input_tokens > 0 {
                        usage.input_tokens = u.input_tokens;
                    }
                    if u.cache_creation_input_tokens > 0 {
                        usage.cache_creation_input_tokens = u.cache_creation_input_tokens;
                    }
                    if u.cache_read_input_tokens > 0 {
                        usage.cache_read_input_tokens = u.cache_read_input_tokens;
                    }
                    publish_live(
                        &self.db,
                        session_id,
                        &LiveEvent::MessageDelta {
                            stop_reason: sr,
                            usage: u,
                        },
                    )
                    .await;
                }
                SseEvent::MessageStop => {
                    publish_live(&self.db, session_id, &LiveEvent::MessageStop).await;
                }
                SseEvent::Ping => {}
                SseEvent::Error(msg) => {
                    stream_err = Some(msg);
                }
            }
        }

        let http_res = stream_task
            .await
            .map_err(|e| format!("stream task panicked: {e}"))?;
        http_res?;
        if let Some(err) = stream_err {
            return Err(format!("Messages API stream error: {err}").into());
        }

        let content: Vec<ContentBlock> = blocks.into_values().map(BlockAccum::into_block).collect();

        Ok((message_id, model, content, stop_reason, usage))
    }

    /// Validate, gate on cross-device approvals, and run all `ToolUse` blocks
    /// in `content` concurrently, preserving original order.
    async fn handle_tool_uses(
        &self,
        session_id: &str,
        meta: &mut SessionMeta,
        content: &[ContentBlock],
    ) -> Result<Vec<ToolResultBlock>> {
        let calls: Vec<(String, String, Value)> = content
            .iter()
            .filter_map(|b| match b {
                ContentBlock::ToolUse { id, name, input } => {
                    Some((id.clone(), name.clone(), input.clone()))
                }
                _ => None,
            })
            .collect();

        let mut immediate: Vec<Option<ToolResultBlock>> = vec![None; calls.len()];
        let mut to_run: Vec<(usize, String, ToolSpec, Value)> = Vec::new();
        let mut pending_approvals: Vec<(usize, String, ToolSpec, Value)> = Vec::new();

        for (idx, (call_id, name, input)) in calls.into_iter().enumerate() {
            let Some(spec) = meta.tools.iter().find(|t| t.name == name).cloned() else {
                immediate[idx] = Some(ToolResultBlock {
                    tool_use_id: call_id,
                    content: format!("unknown tool '{name}'"),
                    is_error: true,
                });
                continue;
            };
            if let Err(err) = validate_tool_input(&spec.input_schema, &input) {
                immediate[idx] = Some(ToolResultBlock {
                    tool_use_id: call_id,
                    content: format!("schema validation error: {err}"),
                    is_error: true,
                });
                continue;
            }
            if spec.needs_approval {
                let rec = ApprovalRecord {
                    call_id: call_id.clone(),
                    tool_name: spec.name.clone(),
                    input: input.clone(),
                    decision: None,
                };
                let doc = self.db.doc(&approvals_doc(session_id));
                doc.set_raw(&call_id, serde_json::to_vec(&rec)?)?;
                let _ = doc.sync().await;
                publish_live(
                    &self.db,
                    session_id,
                    &LiveEvent::ToolApprovalRequested {
                        call_id: call_id.clone(),
                        tool_name: spec.name.clone(),
                        input: input.clone(),
                    },
                )
                .await;
                pending_approvals.push((idx, call_id, spec, input));
            } else {
                to_run.push((idx, call_id, spec, input));
            }
        }

        if !pending_approvals.is_empty() {
            meta.status = SessionStatus::WaitingApproval;
            let _ = save_session_meta(&self.db, meta).await;

            // Wait for all pending approvals concurrently.
            let mut wait_handles = Vec::with_capacity(pending_approvals.len());
            for (idx, call_id, spec, input) in pending_approvals {
                let db = self.db.clone();
                let sid = session_id.to_string();
                let timeout = self.approval_timeout;
                let cid = call_id.clone();
                wait_handles.push(tokio::spawn(async move {
                    let approved = wait_for_approval(&db, &sid, &cid, timeout).await;
                    (idx, call_id, spec, input, approved)
                }));
            }
            for h in wait_handles {
                if let Ok((idx, call_id, spec, input, decision)) = h.await {
                    match decision {
                        Ok(true) => to_run.push((idx, call_id, spec, input)),
                        Ok(false) => {
                            immediate[idx] = Some(ToolResultBlock {
                                tool_use_id: call_id,
                                content: format!("tool '{}' denied by user", spec.name),
                                is_error: true,
                            });
                        }
                        Err(reason) => {
                            immediate[idx] = Some(ToolResultBlock {
                                tool_use_id: call_id,
                                content: reason,
                                is_error: true,
                            });
                        }
                    }
                }
            }
            meta.status = SessionStatus::Running;
            let _ = save_session_meta(&self.db, meta).await;
        }

        // Execute all approved tool calls in parallel.
        let mut exec_handles = Vec::with_capacity(to_run.len());
        for (idx, call_id, spec, input) in to_run {
            let db = self.db.clone();
            let local = self.tools.clone();
            let timeout = self.tool_timeout;
            let sid = session_id.to_string();
            exec_handles.push(tokio::spawn(async move {
                let res = execute_tool(&db, Some(&local), &spec, &call_id, input, timeout).await;
                publish_live(
                    &db,
                    &sid,
                    &LiveEvent::ToolFinished {
                        call_id: res.tool_use_id.clone(),
                        is_error: res.is_error,
                    },
                )
                .await;
                (idx, res)
            }));
        }

        for h in exec_handles {
            if let Ok((idx, res)) = h.await {
                immediate[idx] = Some(res);
            }
        }

        Ok(immediate.into_iter().flatten().collect())
    }

    /// Background runner loop: watches `session/<id>/log` and runs a turn
    /// whenever a new `UserMessage` commits while this device is the session's
    /// assigned `runner`.
    pub async fn run_loop(&self, session_id: &str, mut stop: watch::Receiver<bool>) -> Result<()> {
        let mut log_rx = self
            .db
            .stream::<String>(&log_stream(session_id))
            .type_tag(LOG_TYPE_TAG)
            .watch(0)
            .await?;
        let mut last_seen: Option<u64> = None;

        loop {
            let ev = tokio::select! {
                r = log_rx.recv() => r,
                _ = stop.changed() => return Ok(()),
            };
            let Some((idx, raw)) = ev else {
                return Ok(());
            };
            if last_seen.is_some_and(|prev| idx <= prev) {
                continue;
            }
            last_seen = Some(idx);
            let Ok(entry) = serde_json::from_str::<LogEntry>(&raw) else {
                continue;
            };
            if matches!(entry, LogEntry::UserMessage { .. }) {
                if let Ok(Some(meta)) = get_session(&self.db, session_id).await {
                    if meta.runner == self.db.device_id() {
                        let _ = self.run_turn(session_id).await;
                    }
                }
            }
        }
    }
}

async fn clear_inflight(db: &Mycelium, session_id: &str) {
    let inflight = db.text(&inflight_doc(session_id));
    let _ = inflight.sync().await;
    let len = inflight.len();
    if len > 0 {
        let _ = inflight.splice(0, len, "");
        let _ = inflight.sync().await;
    }
}

async fn wait_for_approval(
    db: &Mycelium,
    session_id: &str,
    call_id: &str,
    timeout: Duration,
) -> std::result::Result<bool, String> {
    let doc = db.doc(&approvals_doc(session_id));
    let mut rx = doc.watch();
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        let _ = doc.sync().await;
        if let Some(raw) = doc.get_raw(call_id) {
            if let Ok(rec) = serde_json::from_slice::<ApprovalRecord>(&raw) {
                if let Some(dec) = rec.decision {
                    return Ok(dec.approved);
                }
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!("approval timed out for tool call '{call_id}'"));
        }
        let step = (deadline - now).min(Duration::from_millis(200));
        let _ = tokio::time::timeout(step, rx.recv()).await;
    }
}

enum BlockAccum {
    Text(String),
    Thinking {
        thinking: String,
        signature: String,
    },
    RedactedThinking {
        data: String,
    },
    ToolUse {
        id: String,
        name: String,
        partial_json: String,
    },
    Compaction {
        content: String,
    },
}

impl BlockAccum {
    fn into_block(self) -> ContentBlock {
        match self {
            BlockAccum::Text(text) => ContentBlock::Text { text },
            BlockAccum::Thinking {
                thinking,
                signature,
            } => ContentBlock::Thinking {
                thinking,
                signature,
            },
            BlockAccum::RedactedThinking { data } => ContentBlock::RedactedThinking { data },
            BlockAccum::ToolUse {
                id,
                name,
                partial_json,
            } => {
                let input = if partial_json.trim().is_empty() {
                    Value::Object(serde_json::Map::new())
                } else {
                    serde_json::from_str::<Value>(&partial_json)
                        .unwrap_or(Value::String(partial_json))
                };
                ContentBlock::ToolUse { id, name, input }
            }
            BlockAccum::Compaction { content } => ContentBlock::Compaction { content },
        }
    }
}
