//! Terminal UI and runner CLI for multiplayer LLM agent sessions on mycelium.
//!
//! Usage:
//!   mycelium-agents [--connect <addr>] [--secret <hex>] [--api-base <url>]
//!                   [--session <id>] [--runner]
//!
//! Interactive commands inside the terminal UI:
//!   /sessions                  list sessions
//!   /new <id> [title...]       create and join a session
//!   /join <id>                 switch to an existing session
//!   /draft <text>              append text to the collaborative draft
//!   /draft-clear               clear the collaborative draft
//!   /send                      submit the collaborative draft as a prompt
//!   /say <text>                submit a prompt directly
//!   /sys <text>                append a mid-conversation system instruction
//!   /approvals                 list pending/resolved tool approvals
//!   /approve <call_id>         approve a pending tool call
//!   /deny <call_id>            deny a pending tool call
//!   /handover <device_id>      hand over the session runner to another device
//!   /run                       run one agent turn (if this device is the runner)
//!   /status                    show session metadata, draft, and inflight text
//!   /quit                      exit

use mycelium::{Activity, ChannelEvent, Client, DeviceId, Here, Mycelium, Result};
use mycelium_agents::{
    add_mid_system_message, create_session, handover_session, list_approvals, list_sessions,
    reconstruct_view, resolve_approval, submit_draft, submit_prompt, subscribe_live, AgentRunner,
    ContentBlock, LiveEvent, LogEntry, MessagesClient, SessionConfig, ToolRegistry,
    ANTHROPIC_API_BASE,
};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::watch;

struct Args {
    connect: Option<SocketAddr>,
    secret: Option<String>,
    api_base: String,
    session: Option<String>,
    runner_mode: bool,
}

fn parse_args() -> Result<Args> {
    let mut args = Args {
        connect: None,
        secret: None,
        api_base: ANTHROPIC_API_BASE.to_string(),
        session: None,
        runner_mode: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--connect" => {
                let s = it.next().ok_or("--connect requires <ip:port>")?;
                args.connect = Some(s.parse()?);
            }
            "--secret" => {
                let s = it.next().ok_or("--secret requires a cluster secret")?;
                args.secret = Some(s);
            }
            "--api-base" => {
                args.api_base = it.next().ok_or("--api-base requires a URL")?;
            }
            "--session" => {
                args.session = Some(it.next().ok_or("--session requires an id")?);
            }
            "--runner" => {
                args.runner_mode = true;
            }
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument: {other}").into()),
        }
    }
    Ok(args)
}

fn print_help() {
    println!(
        "mycelium-agents — multiplayer LLM agent terminal UI\n\
         \n\
         FLAGS:\n\
         \x20 --connect <ip:port>   connect to an existing mycelium cluster (default: local)\n\
         \x20 --secret <64-hex>     cluster secret\n\
         \x20 --api-base <url>      Messages API base URL (default: {ANTHROPIC_API_BASE})\n\
         \x20 --session <id>        initial session to join\n\
         \x20 --runner              auto-run incoming prompts for sessions assigned to this device\n\
         \n\
         COMMANDS:\n\
         \x20 /sessions, /new <id> [title], /join <id>, /draft <text>, /draft-clear,\n\
         \x20 /send, /say <text>, /sys <text>, /approvals, /approve <id>, /deny <id>,\n\
         \x20 /handover <device>, /run, /status, /quit"
    );
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = parse_args()?;
    let db = match args.connect {
        Some(addr) => {
            let mut c = Client::to(addr);
            if let Some(sec) = args.secret {
                c = c.with_secret(sec);
            }
            c.connect().await?
        }
        None => Mycelium::local(),
    };

    let me = db.me();
    println!(
        "connected as user={} device={}",
        me.user.as_str(),
        me.id.as_str()
    );

    let api = MessagesClient::new(args.api_base);
    let runner = AgentRunner::new(db.clone(), api, Arc::new(ToolRegistry::new()));

    let mut active_session = args.session.clone();
    let mut live_stop: Option<watch::Sender<bool>> = None;
    let mut runner_stop: Option<watch::Sender<bool>> = None;

    if let Some(ref sid) = active_session {
        attach_session(
            &db,
            &runner,
            sid,
            args.runner_mode,
            &mut live_stop,
            &mut runner_stop,
        )
        .await?;
    }

    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    print_prompt(active_session.as_deref());

    while let Some(line) = stdin.next_line().await? {
        let line = line.trim();
        if line.is_empty() {
            print_prompt(active_session.as_deref());
            continue;
        }
        if line == "/quit" || line == "/exit" {
            break;
        }
        if let Err(e) = handle_command(
            &db,
            &runner,
            line,
            args.runner_mode,
            &mut active_session,
            &mut live_stop,
            &mut runner_stop,
        )
        .await
        {
            eprintln!("error: {e}");
        }
        print_prompt(active_session.as_deref());
    }

    if let Some(tx) = live_stop {
        let _ = tx.send(true);
    }
    if let Some(tx) = runner_stop {
        let _ = tx.send(true);
    }
    let _ = db.presence().clear().await;
    Ok(())
}

fn print_prompt(session: Option<&str>) {
    match session {
        Some(sid) => print!("[{sid}]> "),
        None => print!("[no session]> "),
    }
    let _ = io::stdout().flush();
}

async fn attach_session(
    db: &Mycelium,
    runner: &AgentRunner,
    session_id: &str,
    runner_mode: bool,
    live_stop: &mut Option<watch::Sender<bool>>,
    runner_stop: &mut Option<watch::Sender<bool>>,
) -> Result<()> {
    if let Some(tx) = live_stop.take() {
        let _ = tx.send(true);
    }
    if let Some(tx) = runner_stop.take() {
        let _ = tx.send(true);
    }

    let view = reconstruct_view(db, session_id).await?;
    println!("--- session: {session_id} ---");
    if let Some(meta) = &view.meta {
        println!(
            "title: {} | model: {} | status: {:?} | runner: {}",
            meta.title,
            meta.model,
            meta.status,
            meta.runner.as_str()
        );
    }
    for (_, entry) in &view.log {
        render_log_entry(entry);
    }
    if !view.inflight.is_empty() {
        println!("[inflight] {}", view.inflight);
    }
    if !view.draft.is_empty() {
        println!("[draft] {}", view.draft);
    }

    let _ = db
        .presence()
        .set(Here {
            activity: Activity::Viewing(format!("session:{session_id}")),
            status: None,
        })
        .await;

    let (tx, mut rx_stop) = watch::channel(false);
    *live_stop = Some(tx);
    let mut live_rx = subscribe_live(db, session_id).await?;
    tokio::spawn(async move {
        loop {
            let ev = tokio::select! {
                r = live_rx.recv() => r,
                _ = rx_stop.changed() => return,
            };
            let Some(ev) = ev else { return };
            if let ChannelEvent::Message(_, le) = ev {
                render_live_event(&le);
            }
        }
    });

    if runner_mode {
        let (rtx, rrx) = watch::channel(false);
        *runner_stop = Some(rtx);
        let r = runner.clone();
        let sid = session_id.to_string();
        tokio::spawn(async move {
            let _ = r.run_loop(&sid, rrx).await;
        });
    }

    Ok(())
}

async fn handle_command(
    db: &Mycelium,
    runner: &AgentRunner,
    line: &str,
    runner_mode: bool,
    active_session: &mut Option<String>,
    live_stop: &mut Option<watch::Sender<bool>>,
    runner_stop: &mut Option<watch::Sender<bool>>,
) -> Result<()> {
    let mut parts = line.splitn(2, ' ');
    let cmd = parts.next().unwrap_or("");
    let rest = parts.next().unwrap_or("").trim();

    match cmd {
        "/help" => print_help(),
        "/sessions" => {
            let list = list_sessions(db).await?;
            if list.is_empty() {
                println!("(no sessions)");
            }
            for s in list {
                println!(
                    "  {} — {} (status={:?}, runner={})",
                    s.id,
                    s.title,
                    s.status,
                    s.runner.as_str()
                );
            }
        }
        "/new" => {
            let mut p = rest.splitn(2, ' ');
            let id = p.next().unwrap_or("").trim();
            if id.is_empty() {
                return Err("usage: /new <id> [title]".into());
            }
            let title = p
                .next()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(id);
            create_session(db, id, SessionConfig::new(title)).await?;
            *active_session = Some(id.to_string());
            attach_session(db, runner, id, runner_mode, live_stop, runner_stop).await?;
        }
        "/join" => {
            if rest.is_empty() {
                return Err("usage: /join <id>".into());
            }
            *active_session = Some(rest.to_string());
            attach_session(db, runner, rest, runner_mode, live_stop, runner_stop).await?;
        }
        "/draft" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            let draft = db.text(&mycelium_agents::draft_doc(sid));
            let _ = draft.sync().await;
            let pos = draft.len();
            draft.insert(pos, rest)?;
            let _ = draft.sync().await;
            println!("[draft] {}", draft.get());
        }
        "/draft-clear" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            let draft = db.text(&mycelium_agents::draft_doc(sid));
            let _ = draft.sync().await;
            let len = draft.len();
            if len > 0 {
                draft.splice(0, len, "")?;
                let _ = draft.sync().await;
            }
            println!("[draft cleared]");
        }
        "/send" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            if submit_draft(db, sid).await?.is_none() {
                println!("(draft is empty)");
            }
        }
        "/say" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            if rest.is_empty() {
                return Err("usage: /say <text>".into());
            }
            submit_prompt(db, sid, rest).await?;
        }
        "/sys" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            if rest.is_empty() {
                return Err("usage: /sys <text>".into());
            }
            add_mid_system_message(db, sid, rest).await?;
        }
        "/approvals" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            for a in list_approvals(db, sid).await? {
                println!(
                    "  {} tool={} decision={:?} input={}",
                    a.call_id, a.tool_name, a.decision, a.input
                );
            }
        }
        "/approve" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            if rest.is_empty() {
                return Err("usage: /approve <call_id>".into());
            }
            resolve_approval(db, sid, rest, true).await?;
            println!("approved {rest}");
        }
        "/deny" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            if rest.is_empty() {
                return Err("usage: /deny <call_id>".into());
            }
            resolve_approval(db, sid, rest, false).await?;
            println!("denied {rest}");
        }
        "/handover" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            if rest.is_empty() {
                return Err("usage: /handover <device_id>".into());
            }
            let meta = handover_session(db, sid, DeviceId(rest.to_string())).await?;
            println!("handed over {} to {}", meta.id, meta.runner.as_str());
        }
        "/run" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            let out = runner.run_turn(sid).await?;
            println!(
                "\n[turn done: stop={:?} rounds={} in={} out={}]",
                out.stop_reason, out.rounds, out.usage.input_tokens, out.usage.output_tokens
            );
        }
        "/status" => {
            let sid = active_session.as_deref().ok_or("join a session first")?;
            let view = reconstruct_view(db, sid).await?;
            println!("meta: {:?}", view.meta);
            println!("log entries: {}", view.log.len());
            println!("draft: {:?}", view.draft);
            println!("inflight: {:?}", view.inflight);
            println!("approvals: {}", view.approvals.len());
        }
        _ => {
            // Bare text submits a prompt to the active session.
            let sid = active_session
                .as_deref()
                .ok_or("unknown command (or join a session with /new <id>)")?;
            submit_prompt(db, sid, line).await?;
        }
    }
    Ok(())
}

fn render_log_entry(entry: &LogEntry) {
    match entry {
        LogEntry::UserMessage { author, text, .. } => {
            println!("user({}): {text}", author.as_str());
        }
        LogEntry::MidSystemMessage { author, text } => {
            println!("system({}): {text}", author.as_str());
        }
        LogEntry::AssistantMessage {
            content,
            stop_reason,
            ..
        } => {
            for b in content {
                match b {
                    ContentBlock::Thinking { thinking, .. } => {
                        println!("  [thinking] {thinking}");
                    }
                    ContentBlock::RedactedThinking { .. } => {
                        println!("  [redacted thinking]");
                    }
                    ContentBlock::Text { text } => {
                        println!("assistant: {text}");
                    }
                    ContentBlock::ToolUse { id, name, input } => {
                        println!("  [tool_use {id}] {name}({input})");
                    }
                    ContentBlock::Compaction { .. } => {
                        println!("  [compaction summary]");
                    }
                }
            }
            println!("  (stop={stop_reason:?})");
        }
        LogEntry::ToolResults { results } => {
            for r in results {
                let tag = if r.is_error { "ERR" } else { "OK" };
                println!("  [tool_result {} {tag}] {}", r.tool_use_id, r.content);
            }
        }
    }
}

fn render_live_event(ev: &LiveEvent) {
    match ev {
        LiveEvent::ThinkingDelta { thinking, .. } => {
            print!("{thinking}");
            let _ = io::stdout().flush();
        }
        LiveEvent::TextDelta { text, .. } => {
            print!("{text}");
            let _ = io::stdout().flush();
        }
        LiveEvent::ToolApprovalRequested {
            call_id,
            tool_name,
            input,
        } => {
            println!("\n[approval requested] {call_id}: {tool_name}({input})");
        }
        LiveEvent::ToolApprovalResolved {
            call_id,
            approved,
            by,
        } => {
            println!(
                "\n[approval {}] {call_id} by {}",
                if *approved { "approved" } else { "denied" },
                by.as_str()
            );
        }
        LiveEvent::MessageStop => {
            println!();
        }
        _ => {}
    }
}
