//! Shared data model for multiplayer LLM agent sessions on mycelium:
//! - doc `sessions`: metadata, owner, active runner device, model, effort, tools
//! - stream `session/<id>/log`: append-only transcript storing exact API blocks
//! - text doc `session/<id>/draft`: collaborative prompt draft
//! - channel `session/<id>/live`: live streaming deltas and tool/approval events
//! - text doc `session/<id>/inflight`: partial reply for late joiners
//! - doc `session/<id>/approvals`: pending/resolved tool approval gates

use mycelium::{DeviceId, UserId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const SESSIONS_DOC: &str = "sessions";
pub const DEFAULT_MODEL: &str = "claude-opus-5-5";
pub const API_KEY_SECRET: &str = "anthropic_api_key";

pub fn log_stream(session_id: &str) -> String {
    format!("session/{session_id}/log")
}

pub fn draft_doc(session_id: &str) -> String {
    format!("session/{session_id}/draft")
}

pub fn inflight_doc(session_id: &str) -> String {
    format!("session/{session_id}/inflight")
}

pub fn live_channel(session_id: &str) -> String {
    format!("session/{session_id}/live")
}

pub fn approvals_doc(session_id: &str) -> String {
    format!("session/{session_id}/approvals")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effort {
    Low,
    Medium,
    High,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    Idle,
    Running,
    WaitingApproval,
    Paused,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ToolTarget {
    Any,
    Device { id: DeviceId },
    User { id: UserId },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolSpec {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    pub target: ToolTarget,
    #[serde(default)]
    pub needs_approval: bool,
}

/// Session entry stored in doc `sessions` under `<session_id>`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionMeta {
    pub id: String,
    pub title: String,
    pub owner: UserId,
    pub runner: DeviceId,
    pub model: String,
    pub effort: Effort,
    pub status: SessionStatus,
    pub participants: Vec<UserId>,
    /// Frozen per session to keep prompt-cache prefixes stable.
    pub system_prompt: String,
    /// Frozen tool list in fixed order for prompt-cache stability.
    pub tools: Vec<ToolSpec>,
    #[serde(default)]
    pub compaction_enabled: bool,
}

/// Exact API content blocks stored verbatim in `session/<id>/log` so history
/// sent back to `/v1/messages` preserves prompt-cache prefixes and thinking
/// signatures unchanged.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentBlock {
    Text {
        text: String,
    },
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
        input: Value,
    },
    Compaction {
        content: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolResultBlock {
    pub tool_use_id: String,
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    EndTurn,
    ToolUse,
    MaxTokens,
    PauseTurn,
    Refusal,
    StopSequence,
    #[serde(other)]
    Other,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cache_creation_input_tokens: u64,
    #[serde(default)]
    pub cache_read_input_tokens: u64,
}

/// One append-only entry in `session/<id>/log`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LogEntry {
    UserMessage {
        author: UserId,
        device: DeviceId,
        text: String,
    },
    /// Mid-conversation operator instruction (never mutates the frozen `system`
    /// prompt, preserving prompt cache prefixes).
    MidSystemMessage {
        author: UserId,
        text: String,
    },
    AssistantMessage {
        message_id: String,
        model: String,
        content: Vec<ContentBlock>,
        stop_reason: StopReason,
        usage: Usage,
    },
    ToolResults {
        results: Vec<ToolResultBlock>,
    },
}

/// Live streaming deltas published on channel `session/<id>/live`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum LiveEvent {
    MessageStart {
        message_id: String,
        model: String,
    },
    ContentBlockStart {
        index: usize,
        block_type: String,
        id: Option<String>,
        name: Option<String>,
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
    ToolApprovalRequested {
        call_id: String,
        tool_name: String,
        input: Value,
    },
    ToolApprovalResolved {
        call_id: String,
        approved: bool,
        by: UserId,
    },
    ToolFinished {
        call_id: String,
        is_error: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ApprovalRecord {
    pub call_id: String,
    pub tool_name: String,
    pub input: Value,
    pub decision: Option<ApprovalDecision>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalDecision {
    pub approved: bool,
    pub by: UserId,
    pub device: DeviceId,
}
