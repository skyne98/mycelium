use mycelium::{
    colour_for, ChannelEvent, Client, DeviceKey, DeviceKind, Mycelium, Node, Reader, User, UserId,
};
use mycelium_agents::{
    add_mid_system_message, create_session, get_session, handover_session, read_log,
    reconstruct_view, resolve_approval, submit_draft, submit_prompt, subscribe_live, AgentRunner,
    ContentBlock, Effort, LiveEvent, LogEntry, MessagesClient, SessionConfig, SessionStatus,
    StopReason, ToolHost, ToolRegistry, ToolSpec, ToolTarget, API_KEY_SECRET, DEFAULT_MODEL,
};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Notify;

// ------------------------------------------------------------ fake SSE server

struct FakeTurn {
    /// SSE chunks written sequentially. If `pause_after_chunk` is `Some(i)`,
    /// the server notifies `paused_tx` and waits on `resume_rx` after flushing chunk `i`.
    chunks: Vec<String>,
    pause_after: Option<(usize, Arc<Notify>, Arc<Notify>)>,
}

struct RecordedRequest {
    headers: Vec<(String, String)>,
    body: Value,
}

struct FakeApiServer {
    base_url: String,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
    _task: tokio::task::JoinHandle<()>,
}

impl FakeApiServer {
    async fn start(turns: Vec<FakeTurn>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let queue = Arc::new(Mutex::new(VecDeque::from(turns)));
        let recorded = Arc::new(Mutex::new(Vec::<RecordedRequest>::new()));
        let rec_c = recorded.clone();

        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let turn = queue.lock().unwrap().pop_front();
                let rec = rec_c.clone();
                tokio::spawn(async move {
                    let _ = handle_fake_conn(stream, turn, rec).await;
                });
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            recorded,
            _task: task,
        }
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        let guard = self.recorded.lock().unwrap();
        guard
            .iter()
            .map(|r| RecordedRequest {
                headers: r.headers.clone(),
                body: r.body.clone(),
            })
            .collect()
    }
}

async fn handle_fake_conn(
    stream: tokio::net::TcpStream,
    turn: Option<FakeTurn>,
    recorded: Arc<Mutex<Vec<RecordedRequest>>>,
) -> std::io::Result<()> {
    let (rd, mut wr) = stream.into_split();
    let mut reader = BufReader::new(rd);

    // Request line
    let mut line = String::new();
    reader.read_line(&mut line).await?;

    // Headers
    let mut headers = Vec::new();
    let mut content_len = 0usize;
    loop {
        line.clear();
        let n = reader.read_line(&mut line).await?;
        if n == 0 || line.trim().is_empty() {
            break;
        }
        if let Some((k, v)) = line.trim().split_once(':') {
            let k_low = k.trim().to_ascii_lowercase();
            let v_trim = v.trim().to_string();
            if k_low == "content-length" {
                content_len = v_trim.parse().unwrap_or(0);
            }
            headers.push((k_low, v_trim));
        }
    }

    let mut body_bytes = vec![0u8; content_len];
    reader.read_exact(&mut body_bytes).await?;
    let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
    recorded
        .lock()
        .unwrap()
        .push(RecordedRequest { headers, body });

    let Some(turn) = turn else {
        wr.write_all(b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 7\r\n\r\nno turn")
            .await?;
        return Ok(());
    };

    wr.write_all(
        b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
    )
    .await?;
    wr.flush().await?;

    for (idx, chunk) in turn.chunks.iter().enumerate() {
        let header = format!("{:x}\r\n", chunk.len());
        wr.write_all(header.as_bytes()).await?;
        wr.write_all(chunk.as_bytes()).await?;
        wr.write_all(b"\r\n").await?;
        wr.flush().await?;

        if let Some((pause_idx, ref paused, ref resume)) = turn.pause_after {
            if idx == pause_idx {
                paused.notify_one();
                resume.notified().await;
            }
        }
    }

    wr.write_all(b"0\r\n\r\n").await?;
    wr.flush().await?;
    Ok(())
}

fn sse(event: &str, data: Value) -> String {
    format!("event: {event}\ndata: {data}\n\n")
}

async fn start_cluster() -> (mycelium::Running, SocketAddr, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let running = Node::bind("127.0.0.1:0".parse().unwrap())
        .with_data_dir(dir.path())
        .start()
        .await
        .unwrap();
    let addr = running.addr;
    (running, addr, dir)
}

async fn connect_device(addr: SocketAddr, user: &str, name: &str) -> (Mycelium, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let key = DeviceKey::load_or_create(dir.path()).unwrap();
    let db = Client::to(addr)
        .with_device_key(key)
        .connect()
        .await
        .unwrap();
    let u = User {
        id: UserId::from(user),
        name: user.to_string(),
        colour: colour_for(user),
    };
    db.register_identity(u, name, DeviceKind::Desktop)
        .await
        .unwrap();
    (db, dir)
}

// ---------------------------------------------------------------------- tests

#[tokio::test]
async fn deltas_fan_out_to_two_watchers_and_api_key_is_runner_only() {
    let (node, addr, _ndir) = start_cluster().await;
    let (runner_db, _d1) = connect_device(addr, "alice", "runner-box").await;
    let (watcher1, _d2) = connect_device(addr, "bob", "watch-1").await;
    let (watcher2, _d3) = connect_device(addr, "carol", "watch-2").await;

    // Seal API key in M6 secrets readable ONLY by the runner device.
    runner_db
        .secrets()
        .put(
            API_KEY_SECRET,
            b"sk-ant-runner-secret-42",
            [Reader::Device(runner_db.device_id())],
        )
        .await
        .unwrap();

    // Watchers MUST NOT be able to decrypt the API key.
    assert!(watcher1.secrets().get(API_KEY_SECRET).await.is_err());
    assert!(watcher2.secrets().get(API_KEY_SECRET).await.is_err());

    let turn = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({
                    "type": "message_start",
                    "message": {
                        "id": "msg_01",
                        "model": DEFAULT_MODEL,
                        "usage": { "input_tokens": 120, "cache_creation_input_tokens": 80 }
                    }
                }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "thinking", "thinking": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "thinking_delta", "thinking": "Considering options..." } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "signature_delta", "signature": "sig-01" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 1, "content_block": { "type": "text", "text": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 1, "delta": { "type": "text_delta", "text": "Hello " } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 1, "delta": { "type": "text_delta", "text": "multiplayer!" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 1 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 15 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    let server = FakeApiServer::start(vec![turn]).await;

    let mut cfg = SessionConfig::new("Demo session");
    cfg.system_prompt = "You are a helpful multiplayer assistant.".to_string();
    cfg.effort = Effort::High;
    create_session(&runner_db, "s1", cfg).await.unwrap();

    // Collaborative draft edited by watcher1, submitted by watcher2!
    let draft1 = watcher1.text(&mycelium_agents::draft_doc("s1"));
    draft1.insert(0, "Say hello").unwrap();
    draft1.sync().await.unwrap();
    let submitted = submit_draft(&watcher2, "s1").await.unwrap();
    assert!(submitted.is_some());

    // Both watchers subscribe to live events before runner starts streaming.
    let mut w1_rx = subscribe_live(&watcher1, "s1").await.unwrap();
    let mut w2_rx = subscribe_live(&watcher2, "s1").await.unwrap();
    // Give _subs lease propagation a brief moment.
    tokio::time::sleep(Duration::from_millis(150)).await;

    let runner = AgentRunner::new(
        runner_db.clone(),
        MessagesClient::new(&server.base_url),
        Arc::new(ToolRegistry::new()),
    );
    let outcome = runner.run_turn("s1").await.unwrap();
    assert_eq!(outcome.stop_reason, StopReason::EndTurn);
    assert_eq!(outcome.rounds, 1);

    // Collect text & thinking deltas from both watchers.
    async fn collect_until_stop(
        rx: &mut tokio::sync::mpsc::Receiver<ChannelEvent<LiveEvent>>,
    ) -> (String, String) {
        let mut thinking = String::new();
        let mut text = String::new();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            match tokio::time::timeout(Duration::from_secs(2), rx.recv()).await {
                Ok(Some(ChannelEvent::Message(
                    _,
                    LiveEvent::ThinkingDelta { thinking: t, .. },
                ))) => {
                    thinking.push_str(&t);
                }
                Ok(Some(ChannelEvent::Message(_, LiveEvent::TextDelta { text: t, .. }))) => {
                    text.push_str(&t);
                }
                Ok(Some(ChannelEvent::Message(_, LiveEvent::MessageStop))) => break,
                Ok(Some(_)) => {}
                _ => break,
            }
        }
        (thinking, text)
    }

    let ((t1, s1), (t2, s2)) = tokio::join!(
        collect_until_stop(&mut w1_rx),
        collect_until_stop(&mut w2_rx)
    );
    assert_eq!(t1, "Considering options...");
    assert_eq!(t2, "Considering options...");
    assert_eq!(s1, "Hello multiplayer!");
    assert_eq!(s2, "Hello multiplayer!");

    // Inspect the HTTP request the runner sent to the Messages API.
    let reqs = server.requests();
    assert_eq!(reqs.len(), 1);
    assert!(reqs[0]
        .headers
        .iter()
        .any(|(k, v)| k == "x-api-key" && v == "sk-ant-runner-secret-42"));
    assert!(reqs[0]
        .headers
        .iter()
        .any(|(k, v)| k == "anthropic-beta" && v.contains("server-side-fallback-2026-07-01")));
    assert_eq!(reqs[0].body["model"], DEFAULT_MODEL);
    assert_eq!(reqs[0].body["thinking"]["type"], "adaptive");
    assert_eq!(reqs[0].body["thinking"]["display"], "summarized");
    assert_eq!(reqs[0].body["output_config"]["effort"], "high");
    assert_eq!(reqs[0].body["fallbacks"], "default");
    assert_eq!(
        reqs[0].body["system"][0]["cache_control"]["type"],
        "ephemeral"
    );

    // Durable log contains exact assistant blocks (including signature).
    let log = read_log(&watcher1, "s1").await.unwrap();
    assert_eq!(log.len(), 2);
    match &log[1].1 {
        LogEntry::AssistantMessage { content, .. } => {
            assert_eq!(
                content,
                &vec![
                    ContentBlock::Thinking {
                        thinking: "Considering options...".to_string(),
                        signature: "sig-01".to_string(),
                    },
                    ContentBlock::Text {
                        text: "Hello multiplayer!".to_string(),
                    },
                ]
            );
        }
        other => panic!("expected AssistantMessage, got {other:?}"),
    }

    drop(runner_db);
    drop(watcher1);
    drop(watcher2);
    node.stop().await;
}

#[tokio::test]
async fn late_joiner_rebuilds_partial_reply_mid_stream() {
    let (node, addr, _ndir) = start_cluster().await;
    let (runner_db, _d1) = connect_device(addr, "alice", "runner").await;
    runner_db
        .secrets()
        .put(
            API_KEY_SECRET,
            b"sk-ant-late-join",
            [Reader::Device(runner_db.device_id())],
        )
        .await
        .unwrap();

    let paused = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());

    let turn = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_late", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "Partial reply so far..." } }),
            ),
            // Server pauses right here!
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": " and finished!" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 9 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: Some((2, paused.clone(), resume.clone())),
    };

    let server = FakeApiServer::start(vec![turn]).await;
    create_session(&runner_db, "s-late", SessionConfig::new("Late Join"))
        .await
        .unwrap();
    submit_prompt(&runner_db, "s-late", "Write something long")
        .await
        .unwrap();

    let runner = AgentRunner::new(
        runner_db.clone(),
        MessagesClient::new(&server.base_url),
        Arc::new(ToolRegistry::new()),
    );
    let run_handle = tokio::spawn(async move { runner.run_turn("s-late").await });

    // Wait until the first text delta has been sent by the fake API.
    paused.notified().await;

    // A brand-new participant connects mid-stream and reconstructs the view.
    let (late_joiner, _d2) = connect_device(addr, "dave", "late-laptop").await;

    let mut saw_partial = false;
    for _ in 0..40 {
        let view = reconstruct_view(&late_joiner, "s-late").await.unwrap();
        if view.inflight == "Partial reply so far..." {
            assert_eq!(view.log.len(), 1, "assistant reply must not be in log yet");
            saw_partial = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(saw_partial, "late joiner never saw partial inflight text");

    // Let the stream finish.
    resume.notify_one();
    let outcome = run_handle.await.unwrap().unwrap();
    assert_eq!(outcome.stop_reason, StopReason::EndTurn);

    // Once committed, inflight is cleared and log has the complete reply.
    let mut cleared = false;
    for _ in 0..40 {
        let view = reconstruct_view(&late_joiner, "s-late").await.unwrap();
        if view.inflight.is_empty() && view.log.len() == 2 {
            match &view.log[1].1 {
                LogEntry::AssistantMessage { content, .. } => {
                    assert_eq!(
                        content,
                        &vec![ContentBlock::Text {
                            text: "Partial reply so far... and finished!".to_string()
                        }]
                    );
                }
                other => panic!("unexpected entry: {other:?}"),
            }
            cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(cleared, "inflight was not cleared after commit");

    drop(late_joiner);
    drop(runner_db);
    node.stop().await;
}

#[tokio::test]
async fn parallel_tool_use_with_schema_validation_remote_host_and_cross_device_approval() {
    let (node, addr, _ndir) = start_cluster().await;
    let (runner_db, _d1) = connect_device(addr, "alice", "runner").await;
    let (approver_db, _d2) = connect_device(addr, "bob", "approver-phone").await;
    let (tool_host_db, _d3) = connect_device(addr, "alice", "gpu-box").await;

    runner_db
        .secrets()
        .put(
            API_KEY_SECRET,
            b"sk-ant-tools-key",
            [Reader::Device(runner_db.device_id())],
        )
        .await
        .unwrap();

    // Register remote tool on `tool_host_db`.
    let mut remote_reg = ToolRegistry::new();
    remote_reg.register_sync("remote_double", |input| {
        let x = input["x"].as_i64().ok_or("missing x")?;
        Ok(format!("{}", x * 2))
    });
    let _tool_host = ToolHost::spawn(tool_host_db.clone(), Arc::new(remote_reg))
        .await
        .unwrap();

    // Register local tool on `runner_db`.
    let mut local_reg = ToolRegistry::new();
    local_reg.register_sync("local_echo", |input| {
        let msg = input["msg"].as_str().ok_or("missing msg")?;
        Ok(format!("echo:{msg}"))
    });
    local_reg.register_sync("strict_count", |_input| {
        panic!("strict_count must never execute on invalid schema input");
    });

    // Turn 1: three parallel tool calls (1 remote needing approval, 1 local, 1 schema-invalid).
    let turn1 = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_t1", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            // Tool 0: remote_double (needs approval)
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "tool_use", "id": "call_remote", "name": "remote_double" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "input_json_delta", "partial_json": "{\"x\":" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "input_json_delta", "partial_json": "21}" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            // Tool 1: local_echo
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 1, "content_block": { "type": "tool_use", "id": "call_local", "name": "local_echo" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 1, "delta": { "type": "input_json_delta", "partial_json": "{\"msg\":\"hi\"}" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 1 }),
            ),
            // Tool 2: strict_count with wrong type (string instead of integer)
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 2, "content_block": { "type": "tool_use", "id": "call_bad", "name": "strict_count" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 2, "delta": { "type": "input_json_delta", "partial_json": "{\"count\":\"oops\"}" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 2 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "tool_use" }, "usage": { "output_tokens": 30 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    // Turn 2: model consumes tool results and finishes.
    let turn2 = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_t2", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "Computed 42 and echoed hi." } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 10 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    let server = FakeApiServer::start(vec![turn1, turn2]).await;

    let mut cfg = SessionConfig::new("Tool Session");
    cfg.tools = vec![
        ToolSpec {
            name: "remote_double".to_string(),
            description: "Double an integer on gpu-box".to_string(),
            input_schema: json!({
                "type": "object",
                "required": ["x"],
                "properties": { "x": { "type": "integer" } }
            }),
            target: ToolTarget::Device {
                id: tool_host_db.device_id(),
            },
            needs_approval: true,
        },
        ToolSpec {
            name: "local_echo".to_string(),
            description: "Echo a message".to_string(),
            input_schema: json!({
                "type": "object",
                "required": ["msg"],
                "properties": { "msg": { "type": "string" } }
            }),
            target: ToolTarget::Any,
            needs_approval: false,
        },
        ToolSpec {
            name: "strict_count".to_string(),
            description: "Needs an integer count".to_string(),
            input_schema: json!({
                "type": "object",
                "required": ["count"],
                "properties": { "count": { "type": "integer" } }
            }),
            target: ToolTarget::Any,
            needs_approval: false,
        },
    ];

    create_session(&runner_db, "s-tools", cfg).await.unwrap();
    submit_prompt(&approver_db, "s-tools", "Run all three tools")
        .await
        .unwrap();

    // Approver watches live events and approves `call_remote` from another device!
    let mut approver_live = subscribe_live(&approver_db, "s-tools").await.unwrap();
    let approver_clone = approver_db.clone();
    let approve_task = tokio::spawn(async move {
        while let Some(ev) = approver_live.recv().await {
            if let ChannelEvent::Message(_, LiveEvent::ToolApprovalRequested { call_id, .. }) = ev {
                resolve_approval(&approver_clone, "s-tools", &call_id, true)
                    .await
                    .unwrap();
                break;
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(150)).await;

    let runner = AgentRunner::new(
        runner_db.clone(),
        MessagesClient::new(&server.base_url),
        Arc::new(local_reg),
    )
    .with_tool_timeout(Duration::from_secs(5))
    .with_approval_timeout(Duration::from_secs(5));

    let outcome = runner.run_turn("s-tools").await.unwrap();
    approve_task.await.unwrap();

    assert_eq!(outcome.stop_reason, StopReason::EndTurn);
    assert_eq!(outcome.rounds, 2);

    // Verify the second API request sent all 3 tool_results in ONE user message in order.
    let reqs = server.requests();
    assert_eq!(reqs.len(), 2);
    // Tools have eager_input_streaming + cache breakpoint on last tool.
    assert_eq!(reqs[0].body["tools"][0]["eager_input_streaming"], true);
    assert_eq!(
        reqs[0].body["tools"][2]["cache_control"]["type"],
        "ephemeral"
    );

    let msgs = reqs[1].body["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 3); // user, assistant(tool_use), user(tool_results)
    let results = msgs[2]["content"].as_array().unwrap();
    assert_eq!(results.len(), 3);

    assert_eq!(results[0]["tool_use_id"], "call_remote");
    assert_eq!(results[0]["content"], "42");
    assert_eq!(results[0]["is_error"], false);

    assert_eq!(results[1]["tool_use_id"], "call_local");
    assert_eq!(results[1]["content"], "echo:hi");
    assert_eq!(results[1]["is_error"], false);

    assert_eq!(results[2]["tool_use_id"], "call_bad");
    assert_eq!(results[2]["is_error"], true);
    assert!(results[2]["content"]
        .as_str()
        .unwrap()
        .contains("schema validation error"));

    drop(_tool_host);
    drop(tool_host_db);
    drop(approver_db);
    drop(runner_db);
    node.stop().await;
}

#[tokio::test]
async fn runner_crash_and_handover_resumes_verbatim_from_log() {
    let (node, addr, _ndir) = start_cluster().await;
    let (runner1_db, _d1) = connect_device(addr, "alice", "laptop-1").await;
    let (runner2_db, _d2) = connect_device(addr, "alice", "desktop-2").await;

    // Seal API key for alice's devices (both runners belong to alice).
    runner1_db
        .secrets()
        .put(
            API_KEY_SECRET,
            b"sk-ant-handover-key",
            [Reader::User(UserId::from("alice"))],
        )
        .await
        .unwrap();

    let turn1 = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_h1", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "thinking", "thinking": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "thinking_delta", "thinking": "Exact thought 1" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "signature_delta", "signature": "sig-preserved-999" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 1, "content_block": { "type": "text", "text": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 1, "delta": { "type": "text_delta", "text": "Answer 1" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 1 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 8 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    let turn2 = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_h2", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "" } }),
            ),
            sse(
                "content_block_delta",
                json!({ "type": "content_block_delta", "index": 0, "delta": { "type": "text_delta", "text": "Resumed answer 2" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "end_turn" }, "usage": { "output_tokens": 6 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    let server = FakeApiServer::start(vec![turn1, turn2]).await;

    let mut cfg = SessionConfig::new("Handover Session");
    cfg.system_prompt = "Frozen system prompt".to_string();
    cfg.compaction_enabled = true;
    create_session(&runner1_db, "s-handover", cfg)
        .await
        .unwrap();
    submit_prompt(&runner1_db, "s-handover", "Question 1")
        .await
        .unwrap();

    // Runner 1 handles turn 1.
    let r1 = AgentRunner::new(
        runner1_db.clone(),
        MessagesClient::new(&server.base_url),
        Arc::new(ToolRegistry::new()),
    );
    let out1 = r1.run_turn("s-handover").await.unwrap();
    assert_eq!(out1.last_message_id, "msg_h1");

    // Simulate runner 1 crash / disconnect.
    drop(r1);
    drop(runner1_db);

    // Before handover, runner 2 refuses to run.
    let r2 = AgentRunner::new(
        runner2_db.clone(),
        MessagesClient::new(&server.base_url),
        Arc::new(ToolRegistry::new()),
    );
    assert!(r2.run_turn("s-handover").await.is_err());

    // Owner hands over session to runner 2, adds a mid-conversation system
    // instruction, and submits Question 2.
    let handed = handover_session(&runner2_db, "s-handover", runner2_db.device_id())
        .await
        .unwrap();
    assert_eq!(handed.runner, runner2_db.device_id());
    add_mid_system_message(&runner2_db, "s-handover", "Be concise.")
        .await
        .unwrap();
    submit_prompt(&runner2_db, "s-handover", "Question 2")
        .await
        .unwrap();

    let out2 = r2.run_turn("s-handover").await.unwrap();
    assert_eq!(out2.last_message_id, "msg_h2");
    assert_eq!(
        get_session(&runner2_db, "s-handover")
            .await
            .unwrap()
            .unwrap()
            .status,
        SessionStatus::Idle
    );

    // Inspect turn 2 request: frozen system prompt + compaction beta + EXACT verbatim turn 1 blocks!
    let reqs = server.requests();
    assert_eq!(reqs.len(), 2);
    assert!(reqs[1]
        .headers
        .iter()
        .any(|(k, v)| k == "anthropic-beta" && v.contains("compact-2026-01-12")));
    assert_eq!(reqs[1].body["system"][0]["text"], "Frozen system prompt");
    assert_eq!(
        reqs[1].body["context_management"]["edits"][0]["type"],
        "compact_20260112"
    );

    let msgs = reqs[1].body["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 4);
    assert_eq!(msgs[1]["role"], "assistant");
    assert_eq!(msgs[1]["content"][0]["type"], "thinking");
    assert_eq!(msgs[1]["content"][0]["thinking"], "Exact thought 1");
    assert_eq!(msgs[1]["content"][0]["signature"], "sig-preserved-999");
    assert_eq!(msgs[1]["content"][1]["type"], "text");
    assert_eq!(msgs[1]["content"][1]["text"], "Answer 1");
    assert_eq!(msgs[2]["content"][0]["text"], "[system]: Be concise.");
    assert_eq!(msgs[3]["content"][0]["text"], "Question 2");
    assert_eq!(msgs[3]["content"][0]["cache_control"]["type"], "ephemeral");

    drop(r2);
    drop(runner2_db);
    node.stop().await;
}

#[tokio::test]
async fn stop_reasons_refusal_and_max_tokens_checked_before_acting() {
    let (node, addr, _ndir) = start_cluster().await;
    let (runner_db, _d1) = connect_device(addr, "alice", "runner").await;
    runner_db
        .secrets()
        .put(
            API_KEY_SECRET,
            b"sk-ant-stop-reasons",
            [Reader::Device(runner_db.device_id())],
        )
        .await
        .unwrap();

    // Even if a refusal response includes a tool_use block, stop_reason is
    // checked BEFORE acting on content so the tool MUST NOT run.
    let mut reg = ToolRegistry::new();
    reg.register_sync("never_run", |_v| {
        panic!("tool must not run when stop_reason is refusal or max_tokens");
    });

    let refusal_turn = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_ref", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "tool_use", "id": "c_ref", "name": "never_run" } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "refusal" }, "usage": { "output_tokens": 1 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    let max_tokens_turn = FakeTurn {
        chunks: vec![
            sse(
                "message_start",
                json!({ "type": "message_start", "message": { "id": "msg_max", "model": DEFAULT_MODEL, "usage": {} } }),
            ),
            sse(
                "content_block_start",
                json!({ "type": "content_block_start", "index": 0, "content_block": { "type": "text", "text": "cut off..." } }),
            ),
            sse(
                "content_block_stop",
                json!({ "type": "content_block_stop", "index": 0 }),
            ),
            sse(
                "message_delta",
                json!({ "type": "message_delta", "delta": { "stop_reason": "max_tokens" }, "usage": { "output_tokens": 100 } }),
            ),
            sse("message_stop", json!({ "type": "message_stop" })),
        ],
        pause_after: None,
    };

    let server = FakeApiServer::start(vec![refusal_turn, max_tokens_turn]).await;
    let mut cfg = SessionConfig::new("Stop Reasons");
    cfg.tools = vec![ToolSpec {
        name: "never_run".to_string(),
        description: "Must not run".to_string(),
        input_schema: json!({ "type": "object" }),
        target: ToolTarget::Any,
        needs_approval: false,
    }];
    create_session(&runner_db, "s-stop", cfg).await.unwrap();
    submit_prompt(&runner_db, "s-stop", "Prompt 1")
        .await
        .unwrap();

    let runner = AgentRunner::new(
        runner_db.clone(),
        MessagesClient::new(&server.base_url),
        Arc::new(reg),
    );
    let out1 = runner.run_turn("s-stop").await.unwrap();
    assert_eq!(out1.stop_reason, StopReason::Refusal);
    assert_eq!(
        get_session(&runner_db, "s-stop")
            .await
            .unwrap()
            .unwrap()
            .status,
        SessionStatus::Error
    );

    submit_prompt(&runner_db, "s-stop", "Prompt 2")
        .await
        .unwrap();
    let out2 = runner.run_turn("s-stop").await.unwrap();
    assert_eq!(out2.stop_reason, StopReason::MaxTokens);
    assert_eq!(
        get_session(&runner_db, "s-stop")
            .await
            .unwrap()
            .unwrap()
            .status,
        SessionStatus::Paused
    );

    drop(runner);
    drop(runner_db);
    node.stop().await;
}

/// Live smoke test against the real Anthropic Messages API.
/// Run with: `ANTHROPIC_API_KEY=... cargo test -p mycelium-agents -- --ignored`
#[tokio::test]
#[ignore]
async fn live_anthropic_messages_api_smoke() {
    assert!(
        std::env::var("ANTHROPIC_API_KEY").is_ok(),
        "set ANTHROPIC_API_KEY to run live API test"
    );
    let db = Mycelium::local();
    let mut cfg = SessionConfig::new("Live smoke");
    cfg.effort = Effort::Low;
    create_session(&db, "live-smoke", cfg).await.unwrap();
    submit_prompt(&db, "live-smoke", "Reply with the single word: pong")
        .await
        .unwrap();

    let runner = AgentRunner::new(
        db.clone(),
        MessagesClient::anthropic(),
        Arc::new(ToolRegistry::new()),
    )
    .with_max_tokens(128);
    let out = runner.run_turn("live-smoke").await.unwrap();
    assert_eq!(out.stop_reason, StopReason::EndTurn);
    let log = read_log(&db, "live-smoke").await.unwrap();
    assert_eq!(log.len(), 2);
}
