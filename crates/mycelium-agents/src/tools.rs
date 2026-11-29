//! Tool schema validation, local registry, and mesh-routed tool execution.
//!
//! Each tool declares a `ToolTarget` (`Any`, `Device { id }`, or `User { id }`).
//! Before any tool runs, its JSON input is validated against `input_schema`.
//! If a matching local handler exists on the runner it runs directly; otherwise
//! the runner dispatches the call over mycelium channels to a `ToolHost` on a
//! matching device.

use crate::model::{ToolResultBlock, ToolSpec, ToolTarget};
use mycelium::{ChannelEvent, Mycelium, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

pub type ToolFuture = Pin<Box<dyn Future<Output = std::result::Result<String, String>> + Send>>;
pub type ToolHandler = Arc<dyn Fn(Value) -> ToolFuture + Send + Sync>;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ToolCallRequest {
    call_id: String,
    tool_name: String,
    input: Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ToolCallResponse {
    call_id: String,
    content: String,
    is_error: bool,
}

/// Wire wrapper so `serde_json::Value` passes through mycelium's bincode-encoded
/// channels without hitting `deserialize_any`.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct JsonEnvelope(String);

fn target_channel(target: &ToolTarget) -> String {
    match target {
        ToolTarget::Any => "_tools/req/any".to_string(),
        ToolTarget::Device { id } => format!("_tools/req/device/{}", id.as_str()),
        ToolTarget::User { id } => format!("_tools/req/user/{}", id.as_str()),
    }
}

fn response_channel(call_id: &str) -> String {
    format!("_tools/res/{call_id}")
}

/// Validate a tool call's JSON `input` against its JSON Schema `schema`.
pub fn validate_tool_input(schema: &Value, input: &Value) -> std::result::Result<(), String> {
    validate_node(schema, input, "$")
}

fn validate_node(schema: &Value, val: &Value, path: &str) -> std::result::Result<(), String> {
    let Some(schema_obj) = schema.as_object() else {
        return Ok(());
    };

    if let Some(allowed) = schema_obj.get("enum").and_then(Value::as_array) {
        if !allowed.iter().any(|v| v == val) {
            return Err(format!("{path}: value is not one of allowed enum values"));
        }
    }

    if let Some(ty) = schema_obj.get("type").and_then(Value::as_str) {
        let ok = match ty {
            "object" => val.is_object(),
            "array" => val.is_array(),
            "string" => val.is_string(),
            "boolean" => val.is_boolean(),
            "number" => val.is_number(),
            "integer" => val.is_i64() || val.is_u64(),
            "null" => val.is_null(),
            _ => true,
        };
        if !ok {
            return Err(format!("{path}: expected type {ty}"));
        }
    }

    if let Some(obj) = val.as_object() {
        if let Some(req) = schema_obj.get("required").and_then(Value::as_array) {
            for k in req.iter().filter_map(Value::as_str) {
                if !obj.contains_key(k) {
                    return Err(format!("{path}: missing required field '{k}'"));
                }
            }
        }
        let props = schema_obj.get("properties").and_then(Value::as_object);
        if let Some(props) = props {
            for (k, sub_schema) in props {
                if let Some(v) = obj.get(k) {
                    validate_node(sub_schema, v, &format!("{path}.{k}"))?;
                }
            }
        }
        if schema_obj
            .get("additionalProperties")
            .and_then(Value::as_bool)
            == Some(false)
        {
            for k in obj.keys() {
                let known = props.map(|p| p.contains_key(k)).unwrap_or(false);
                if !known {
                    return Err(format!("{path}: unexpected field '{k}'"));
                }
            }
        }
    }

    if let (Some(arr), Some(item_schema)) = (val.as_array(), schema_obj.get("items")) {
        for (i, item) in arr.iter().enumerate() {
            validate_node(item_schema, item, &format!("{path}[{i}]"))?;
        }
    }

    Ok(())
}

/// Registry of executable tools on a runner or tool host device.
#[derive(Clone, Default)]
pub struct ToolRegistry {
    handlers: HashMap<String, ToolHandler>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register<F, Fut>(&mut self, name: impl Into<String>, f: F)
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<String, String>> + Send + 'static,
    {
        self.handlers
            .insert(name.into(), Arc::new(move |v| Box::pin(f(v))));
    }

    pub fn register_sync<F>(&mut self, name: impl Into<String>, f: F)
    where
        F: Fn(Value) -> std::result::Result<String, String> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        self.register(name, move |v| {
            let f = f.clone();
            async move { f(v) }
        });
    }

    pub fn has(&self, name: &str) -> bool {
        self.handlers.contains_key(name)
    }

    pub async fn invoke(
        &self,
        name: &str,
        input: Value,
    ) -> Option<std::result::Result<String, String>> {
        let handler = self.handlers.get(name)?.clone();
        Some(handler(input).await)
    }
}

/// Returns true if `db`'s identity matches `target`.
pub fn matches_target(db: &Mycelium, target: &ToolTarget) -> bool {
    let me = db.me();
    match target {
        ToolTarget::Any => true,
        ToolTarget::Device { id } => &me.id == id,
        ToolTarget::User { id } => &me.user == id,
    }
}

/// Background service exposing a `ToolRegistry` to remote runners over mycelium
/// channels. Dropping the `ToolHost` stops listening.
pub struct ToolHost {
    stop: watch::Sender<bool>,
}

impl ToolHost {
    pub async fn spawn(db: Mycelium, registry: Arc<ToolRegistry>) -> Result<Self> {
        let me = db.me();
        let channels = vec![
            target_channel(&ToolTarget::Any),
            target_channel(&ToolTarget::Device { id: me.id.clone() }),
            target_channel(&ToolTarget::User {
                id: me.user.clone(),
            }),
        ];
        let (stop_tx, stop_rx) = watch::channel(false);

        for ch_name in channels {
            let mut rx = db
                .channel::<JsonEnvelope>(&ch_name)
                .type_tag("mycelium_agents::tool_req")
                .subscribe()
                .await?;
            let db_c = db.clone();
            let reg_c = registry.clone();
            let mut stop_c = stop_rx.clone();
            tokio::spawn(async move {
                loop {
                    let ev = tokio::select! {
                        r = rx.recv() => r,
                        _ = stop_c.changed() => return,
                    };
                    let Some(ev) = ev else { return };
                    let ChannelEvent::Message(_, JsonEnvelope(raw)) = ev else {
                        continue;
                    };
                    let Ok(req) = serde_json::from_str::<ToolCallRequest>(&raw) else {
                        continue;
                    };
                    if !reg_c.has(&req.tool_name) {
                        continue;
                    }
                    let db_r = db_c.clone();
                    let reg_r = reg_c.clone();
                    tokio::spawn(async move {
                        let (content, is_error) =
                            match reg_r.invoke(&req.tool_name, req.input).await {
                                Some(Ok(out)) => (out, false),
                                Some(Err(err)) => (err, true),
                                None => return,
                            };
                        let resp = ToolCallResponse {
                            call_id: req.call_id.clone(),
                            content,
                            is_error,
                        };
                        if let Ok(json) = serde_json::to_string(&resp) {
                            let res_ch = db_r
                                .channel::<JsonEnvelope>(&response_channel(&req.call_id))
                                .type_tag("mycelium_agents::tool_res");
                            let _ = res_ch.publish(&JsonEnvelope(json)).await;
                        }
                    });
                }
            });
        }

        Ok(Self { stop: stop_tx })
    }
}

impl Drop for ToolHost {
    fn drop(&mut self) {
        let _ = self.stop.send(true);
    }
}

/// Validate input against `spec.input_schema` and execute the tool either
/// locally (if this device matches `spec.target` and has a local handler) or
/// remotely over the mycelium mesh via a `ToolHost`.
pub async fn execute_tool(
    db: &Mycelium,
    local: Option<&ToolRegistry>,
    spec: &ToolSpec,
    call_id: &str,
    input: Value,
    timeout: Duration,
) -> ToolResultBlock {
    if let Err(err) = validate_tool_input(&spec.input_schema, &input) {
        return ToolResultBlock {
            tool_use_id: call_id.to_string(),
            content: format!("schema validation error: {err}"),
            is_error: true,
        };
    }

    if matches_target(db, &spec.target) {
        if let Some(reg) = local {
            if let Some(res) = reg.invoke(&spec.name, input.clone()).await {
                return match res {
                    Ok(content) => ToolResultBlock {
                        tool_use_id: call_id.to_string(),
                        content,
                        is_error: false,
                    },
                    Err(err) => ToolResultBlock {
                        tool_use_id: call_id.to_string(),
                        content: err,
                        is_error: true,
                    },
                };
            }
        }
    }

    // Remote execution over mycelium channels.
    let res_ch = db
        .channel::<JsonEnvelope>(&response_channel(call_id))
        .type_tag("mycelium_agents::tool_res");
    let mut rx = match res_ch.subscribe().await {
        Ok(rx) => rx,
        Err(e) => {
            return ToolResultBlock {
                tool_use_id: call_id.to_string(),
                content: format!("failed to open tool response channel: {e}"),
                is_error: true,
            };
        }
    };

    let req = ToolCallRequest {
        call_id: call_id.to_string(),
        tool_name: spec.name.clone(),
        input,
    };
    let req_json = match serde_json::to_string(&req) {
        Ok(s) => s,
        Err(e) => {
            return ToolResultBlock {
                tool_use_id: call_id.to_string(),
                content: format!("failed to serialize tool request: {e}"),
                is_error: true,
            };
        }
    };

    let req_ch = db
        .channel::<JsonEnvelope>(&target_channel(&spec.target))
        .type_tag("mycelium_agents::tool_req");

    let deadline = tokio::time::Instant::now() + timeout;
    let mut attempts = 0u32;
    loop {
        if attempts == 0 || attempts <= 3 {
            let _ = req_ch.publish(&JsonEnvelope(req_json.clone())).await;
            attempts += 1;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return ToolResultBlock {
                tool_use_id: call_id.to_string(),
                content: format!("tool '{}' timed out waiting for tool host", spec.name),
                is_error: true,
            };
        }
        let step = (deadline - now).min(Duration::from_millis(250));
        match tokio::time::timeout(step, rx.recv()).await {
            Ok(Some(ChannelEvent::Message(_, JsonEnvelope(raw)))) => {
                if let Ok(resp) = serde_json::from_str::<ToolCallResponse>(&raw) {
                    if resp.call_id == call_id {
                        return ToolResultBlock {
                            tool_use_id: call_id.to_string(),
                            content: resp.content,
                            is_error: resp.is_error,
                        };
                    }
                }
            }
            Ok(Some(_)) => {}
            Ok(None) => {
                return ToolResultBlock {
                    tool_use_id: call_id.to_string(),
                    content: "tool response channel closed".to_string(),
                    is_error: true,
                };
            }
            Err(_) => {}
        }
    }
}
