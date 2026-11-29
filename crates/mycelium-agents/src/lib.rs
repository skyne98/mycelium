//! Multiplayer LLM agent harness built on mycelium.
//!
//! Uses mycelium streams (verbatim API log), local-first CRDT docs (sessions,
//! collaborative prompt draft, partial in-flight response, tool approvals),
//! live channels (real-time streaming deltas and mesh tool routing), presence,
//! identity, and M6 sealed secrets (runner-only API keys).

pub mod api;
pub mod model;
pub mod runner;
pub mod tools;

pub use api::{MessagesClient, MessagesRequest, SseEvent, ANTHROPIC_API_BASE};
pub use model::{
    approvals_doc, draft_doc, inflight_doc, live_channel, log_stream, ApprovalDecision,
    ApprovalRecord, ContentBlock, Effort, LiveEvent, LogEntry, SessionMeta, SessionStatus,
    StopReason, ToolResultBlock, ToolSpec, ToolTarget, Usage, API_KEY_SECRET, DEFAULT_MODEL,
    SESSIONS_DOC,
};
pub use runner::{
    add_mid_system_message, append_log, create_session, get_session, handover_session,
    list_approvals, list_sessions, read_log, reconstruct_view, resolve_approval, save_session_meta,
    submit_draft, submit_prompt, subscribe_live, AgentRunner, SessionConfig, SessionView,
    TurnOutcome,
};
pub use tools::{execute_tool, matches_target, validate_tool_input, ToolHost, ToolRegistry};
