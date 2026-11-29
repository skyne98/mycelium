# From shared state to one multiplayer computer

The plan for taking mycelium from what it is today (A) to a platform on which
every machine and every person shares one real-time, multiplayer environment
(B): a shared desktop where any app on any machine can be used from any other,
an LLM agent harness whose sessions everyone sees live, and whatever else is
built on the same base.

Sizes are rough, for one person working steadily: **S** a few days, **M** one
to two weeks, **L** two to four weeks, **XL** one to two months.

---

## A: where we are

- **Streams**: Raft-replicated, durable, totally ordered, linearizable reads,
  exactly-once retries, compaction with a log window, retention, watches with
  failover. Stress-tested (200,000 simulated seeds; ~1.7M entries under
  process kills, freezes and partitions; a 3-machine soak with 25 faults).
- **Maps**: loro CRDTs, always writable, converge after partitions.
- **Transport**: QUIC, one-hop relays between members, clients that move off
  nodes that cannot serve, stable reset keys so restarts are noticed at once.
- **Security**: a cluster secret (derived private CA, mutual TLS, nothing
  issued or published) or real certificates; allowlist and join policy.
- **Gaps**: no live data path (everything is either consensus or CRDT), clients
  are thin (every read is a request to a node), no notion of people or
  devices, everything is replicated to everyone, values are plaintext on disk,
  only maps of opaque values, no protocol versioning, Linux only in practice.

## B: where we are going

Concrete end-to-end demos, each one a milestone's acceptance:

1. Three machines and a phone share sessions of an LLM agent: everyone sees
   tokens appear live, can type into the same prompt, approve tool calls; the
   API key is readable only by the machine that runs the session.
2. On the workstation, an app running on the laptop opens as a window in niri,
   driven with the workstation's keyboard and mouse; the laptop sees a cursor
   in the workstation user's colour.
3. From the phone, open any app on any machine, take control, type, touch.
4. On the LAN the focused app streams with PyroWave; on WiFi or LTE it falls
   back to hardware HEVC/AV1/H.264; the viewer can force any quality.
5. On the iPad, Photoshop running on a Windows PC, drawn with the Apple Pencil
   (pressure, tilt, hover), the stroke feeling immediate.
6. Copy on one device, paste on any other.

## Principles

1. **Apps say what they share, mycelium decides how it travels.** No app ever
   opens, picks or manages a connection.
2. **Three ways data travels**, all on one network:

   | Type | Guarantee | Route | For |
   |---|---|---|---|
   | **Stream** | durable, one total order, never forks | writes through the leader; reads from the nearest copy | history, transcripts, audit, anything that needs one order |
   | **Doc** | always writable, converges, offline-capable | peer to peer, to whoever is interested | state: directories, sessions, drafts, settings, presence colours |
   | **Channel** | live, not stored; reliable or latest-only | direct publisher to subscribers | tokens as they stream, video, audio, input, cursors |

3. **Authority lives where the thing lives.** The machine that runs an app
   decides who controls it; the device that runs an agent session runs its
   loop. No consensus is needed for ownership, so it keeps working in
   partitions.
4. **Control plane on docs, heavy data on channels, history on streams.**
5. **Every milestone ends in a demo, automated tests, and a run on the real
   machines** (workstation, laptop, VPS; the `xm` harness).
6. **The protocol is versioned from the first new milestone on**: we have
   already broken wire compatibility three times.

## Architecture

```text
 apps          niri-mycelium   iPad viewer   Android viewer   Windows host   agent harness
               ────────────────────────────────────────────────────────────────────────────
 platform API  Stream   Doc (map, text, list, counter)   Channel   Presence   Identity   Secrets
               ────────────────────────────────────────────────────────────────────────────
 mesh          device identity · routes (direct / via a member) · one QUIC connection per pair
               · streams and datagrams · subscriptions · connection lifecycle · protocol version
               ────────────────────────────────────────────────────────────────────────────
 transport     QUIC (quinn) + TLS: cluster secret, tailnet identity, or certificates
```

## Repositories

- **mycelium** (this repo) becomes a Cargo workspace:
  - `crates/mycelium`: the core library (today's `src/`).
  - `crates/mycelium-ffi`: UniFFI bindings for Swift and Kotlin.
  - `crates/mycelium-media`: codec-agnostic media: encoder and decoder traits,
    frame protocol over channels, rate control, quality tiers.
  - `crates/myc`: the command line (what `examples/hello.rs` is today):
    `myc secret`, `myc status`, `myc devices approve`, ...
  - `tools/stress`, `tools/xm`: the stress driver and the cross-machine harness
    used so far, moved from scratch space into the repo.
- **niri-mycelium**: a fork of niri.
- **mycelium-windows-host**: capture, encode and input injection on Windows.
- **mycelium-apple**: the iPad (and later iPhone/macOS) viewer.
- **mycelium-android**: the Android viewer.
- **mycelium-agents**: the agent harness (runner, tool hosts, terminal UI).

---

## Milestones

### M0: baseline (S)

- Commit the current work (relays, client failover, map name limit, access
  control, snapshot writer, vote file, reset key, compaction window, watch
  leaks, cluster secret, fault-injection feature).
- Split into the workspace above; move `stress` and `xm` into `tools/`.
- CI: Linux (fmt, clippy `-D warnings` with and without `fault-injection`,
  tests, 500 chaos seeds) and a Windows build of the core library.
- Fix what Windows needs in the core: data dir via the platform's app-data
  location, `cfg(unix)` file permissions already guarded.

**Done when** CI is green on both, and the README test counts match.

### M1: the mesh, one network nobody manages (L)

Build:
- `crates/mycelium/src/mesh/`: everything that is in `node.rs` today about
  links, `rpc`, relays and probes, generalized:
  - one QUIC endpoint per process, both dialing and accepting;
  - a peer table keyed by device id (M3 fills in real ids; until then the
    address), with each peer's addresses and route state;
  - `Route::Direct` or `Route::Via(peer)`, chosen per peer as relays do now,
    for any traffic, not just Raft;
  - connection lifecycle: open on first use, keep alive while anything is
    subscribed, close after 30 s idle;
  - QUIC datagrams enabled (`TransportConfig::datagram_receive_buffer_size`);
  - three stream kinds: request/response, long-lived subscription, push.
- Clients become mesh participants: today's `Remote` is replaced by a mesh
  client that connects to any node but can also open routes to other
  participants (needed for channels between two phones, say).
- Raft, map gossip and client requests all call the mesh.
- Protocol version: ALPN `mycelium/2`; a peer on another version is refused
  with "this node speaks mycelium/N", not a decode error.

Tests: all existing tests unchanged; new in-process tests: client-to-client
request over a direct route, the same with the link blocked (fault injection)
going through a member, idle connections closing, protocol mismatch refused.
On the machines: the soak and relay scenarios from `xm`.

### M2: channels (L)

API:

```rust
// reliable: ordered per publisher, every subscriber gets every message while subscribed
let tokens = db.channel::<Delta>("session/42/live");
tokens.publish(&delta).await?;
let mut rx = tokens.subscribe().await?;          // yields (DeviceId, Delta) and Gap events

// latest-only: datagrams, newest per publisher wins, nothing queues
let cursors = db.channel::<Cursor>("cursors/app-7").latest();
cursors.publish(&Cursor { x: 0.41, y: 0.77 }).await?;
```

Semantics:
- Nothing is stored. A subscriber that needs what came before combines the
  channel with a stream or a doc (the harness does exactly that, M7).
- Reliable: FIFO per publisher; a subscriber that falls behind is cut off with
  `Gap(n)` and resubscribes, the publisher is never slowed by one slow reader.
- Latest: one datagram per message up to about 1 KB; larger latest-only
  values go on a stream that drops all but the newest.

Routing:
- A subscription registry, itself a doc (`_subs`: channel name to subscribing
  devices, each with a 10 s lease renewed every 5 s), on every participant.
- The publisher sends straight to each subscriber over the mesh. With many
  subscribers, or none reachable directly, it sends once to a member that
  fans out.

Tests: fan-out to three subscribers; latest-only drops; a slow subscriber
gets `Gap` while the others are unaffected; a publisher crash ends the
subscribers' streams; channel across machines via a relay. Benchmarks:
same host p50 under 0.5 ms; LAN p50 within 1 ms of the round trip; 100,000
small messages per second from one publisher.

### M3: identity, people and devices (M to L)

Model: `DeviceId` (hash of the device's key), `Device { id, user, name, kind:
Desktop | Laptop | Phone | Tablet | Server, platform }`, `User { id, name, colour }`.

Two sources, behind one trait:
- **Tailnet** (first): encryption with a throwaway self-signed certificate;
  the peer's identity from tailscaled's local API `whois` for its address,
  which gives the person's login and the machine's name; anything tailscaled
  does not recognize is refused.
- **Device keys** (second, works off-tailnet): each device makes `device.key`
  on first start; with the cluster secret its certificate carries the device
  id; a new device shows a six-digit code and an existing device of the same
  person approves it (`myc devices approve 482913`); bindings live in a
  durable stream `_identity`, so every change is on record.

API: `db.me()`, `db.devices()`, `db.users()`; every channel message and
request carries the sender's device id; doc entries record their writer.

Tests: two people in process; `whois` behind a trait with a fake; the
enrollment flow; on the machines, the laptop as one person and the VPS as
another.

### M4: presence (S to M)

API:

```rust
let p = db.presence();
p.set(Here { activity: Activity::Viewing(app), .. }).await;  // expires 10 s after the last renewal
let mut who = p.watch();                                      // (User, Device, Option<Here>)
p.cursor(app, 0.41, 0.77).await;                              // window-relative, latest-only, at most 120 Hz
```

Built on latest-only channels plus a renewal lease; colours picked once per
person and kept in a doc.

Tests: join, leave, expiry; cursor rate limiting; two people's cursors on
one app.

### M5: local-first docs and richer types (L)

- Every participant, phones included, keeps a local loro replica of each doc
  it opened: reads are immediate, writes apply locally and sync in the
  background; clients may persist replicas (`with_cache_dir`).
- New types: `db.text(name)` (insert, delete, splice; `watch()` yields
  deltas), `db.list::<T>(name)`, `db.counter(name)`, and `db.doc(name)` for
  nested structures.
- Interest-based delivery: a doc goes to its subscribers and to the voting
  nodes (for durability), not to everyone.
- Watches survive failover: on resubscribe, compare with the local replica
  and emit what changed, deletions included (fixes today's known limit).

Tests: offline edits merge; concurrent text edits converge; a watch after
failover sees missed deletions; randomized concurrent operations on three
replicas always converge.

### M6: secrets (M)

API: `db.secrets()`: `put(name, bytes, readers)`, `get(name)`, where
`readers` is a set of people or devices.

- Each secret has its own random data key; values are sealed with
  ChaCha20-Poly1305 (ring); the data key is wrapped for each allowed device's
  public key (X25519), which needs M3's device keys.
- Stored in a doc; never traced; wiped from memory after use.
- First cut, before device keys: the data key derives from the cluster
  secret, so every holder can read. Good enough for one person's devices.

Tests: a device not among the readers cannot decrypt; rotation; a grep of
every data directory finds no plaintext.

### M7: the agent harness, v1 (L)

The first real application, before video: it uses streams, docs, channels,
identity and presence, at low technical risk, and gives a usable product early.

Data model:
- doc `sessions`: id to `{ title, owner, runner device, model, effort,
  status, participants }`.
- stream `session/<id>/log`: the transcript, append only: people's messages
  (with author), the assistant's responses **as the exact content blocks the
  API returned** (text, `tool_use`, thinking blocks with their signatures,
  compaction blocks), and tool results. This log is the history sent back to
  the API unchanged, which keeps the prompt-cache prefix stable and satisfies
  preserved thinking's rule against editing history.
- text doc `session/<id>/draft`: the next prompt, written together.
- channel `session/<id>/live`: every streaming delta as it arrives.
- text doc `session/<id>/inflight`: the partial response, so someone joining
  mid-reply sees it at once; cleared when the response lands in the log.
- presence: who is watching, who is typing.

The runner (one per session, on the runner device; handing over means the
owner changes `runner` in the sessions doc):
- Rust, plain HTTPS to `POST /v1/messages` with `stream: true` (there is no
  official Rust SDK), parsing the event stream: `message_start`,
  `content_block_start`, `content_block_delta` (`text_delta`,
  `thinking_delta`, `input_json_delta`, `signature_delta`),
  `content_block_stop`, `message_delta` (stop reason, usage), `message_stop`.
- Model `claude-opus-5-5`; `thinking: { type: "adaptive", display:
  "summarized" }` so watchers see reasoning summaries; `output_config.effort`
  set per session and explicitly (Opus 5.5 defaults to `medium`; `high` for
  agentic work); the server-side refusal fallback on by default (`fallbacks:
  "default"` with beta `server-side-fallback-2026-07-01`).
- Check the stop reason (`refusal`, `max_tokens`, `pause_turn`, `tool_use`,
  `end_turn`) before acting on content.
- Tools are client tools with `eager_input_streaming: true`, so their inputs
  stream to watchers too; each input is checked against its schema before it
  runs. Parallel `tool_use` blocks run concurrently and all results go back in
  one message; failures as `is_error: true`.
- Where tools run: each tool says `any`, `device:<id>` or `user:<id>`; the
  runner sends the call over the mesh to a tool host there and appends the
  result to the log. Approval gates: a person on any device approves.
- Caching: system prompt and tool list frozen per session, in a fixed order;
  breakpoints after them and on the newest turn; operator instructions in the
  middle of a session as mid-conversation system messages rather than edits
  to `system`; long sessions use server-side compaction (beta
  `compact-2026-01-12`), its blocks appended to the log as returned.
- The API key in M6 secrets, readable by runner devices only (an environment
  variable until M6 lands).

UI: a terminal UI first (sessions, live view, shared draft, approvals);
desktop and web later.

Tests: a fake Messages API replaying recorded event streams: deltas fan out
to two watchers; a late joiner rebuilds the partial reply; a runner crash
and handover resume from the log. One live test against the API, behind an
environment variable.

### M8: niri, directory and control, no video yet (M)

- Fork niri; run a tokio runtime on its own thread, bridged to niri's calloop
  event loop through channels.
- Publish toplevel windows to doc `desktop/apps`: key `<device>/<window>` to
  `{ app_id, title, size, scale, host, controller, viewers, profile }`; each
  host writes only its own keys.
- An overview of remote apps grouped by machine, with host name and the
  owner's colour; opening one places a remote window in the layout (a
  placeholder until M9).
- Control: `request_control(app)` is a mesh request to the host, which decides
  (the app's owner always wins; otherwise granted when idle or approved),
  updates `controller`, and takes control back when the controller goes away.

Tests: two niri instances headless; control handover; host restart.

### M9: video v1, one app, hardware codec, input back (XL)

- **Capture** (niri): render one window, popups and subsurfaces included,
  offscreen into a dmabuf at the window's own size, reusing niri's window
  screencast path; frames only when damaged; the cursor sent as metadata and
  drawn on the viewer.
- **Encode** (`mycelium-media`): an `Encoder` trait; first VAAPI through
  FFmpeg's hardware path from the dmabuf without copies; low-latency
  settings: no B-frames, about one frame of rate-control buffer, periodic
  intra refresh, a keyframe on request.
- **Transport**: each frame on its own QUIC stream with a deadline; the sender
  never queues more than one frame and drops when the connection is
  congested; keyframe requests come back as requests.
- **Viewer** (niri): a remote-window element in the layout, decoding with
  VAAPI into a texture.
- **Input**: when this device controls the app, keyboard, pointer, scroll and
  touch go over a reliable channel `input/<app>`; the host injects them through
  niri's own seat into that surface, keymaps synced. The host accepts input
  only from the controller's device id.
- **Size**: the controller's viewport sets the app's size; other viewers scale.
- **Audio**: PipeWire capture of the app's stream, Opus, its own channel,
  synchronized by capture timestamps.

Done when a laptop app is driven from the workstation on the LAN with
glass-to-glass p50 under 50 ms and input-to-photon under 60 ms (measured with
a timestamp overlay), and a one-hour run leaks nothing.

### M10: phone viewer and presence in niri (L)

- `mycelium-ffi` with UniFFI: connect, docs, channels, presence.
- Android app: Kotlin UI; MediaCodec decoding to a SurfaceView; touch and
  stylus from MotionEvent (pressure, tilt, orientation); the soft keyboard
  through text input rather than raw keys.
- niri: other people's cursors on shared windows in their colour, "controlled
  by" badges, a notice when control changes hands.

### M11: adaptive quality, PyroWave, clipboard (XL)

- Per viewer, measure the path (QUIC round trip, congestion window, loss) and
  pick a tier: PyroWave on the LAN (round trip under 5 ms, at least 200 Mbps
  of headroom), then HEVC or AV1 at high bitrate, then H.264. Profiles: app
  (sharpness, variable frame rate) and game (fixed high frame rate, latency
  first). The viewer can force a tier from a menu (Auto, PyroWave, High,
  Balanced, Low). One encode per active tier, shared by its viewers.
- PyroWave: build it as a C++ library with a Rust wrapper; import the captured
  dmabuf into Vulkan; decode with Vulkan compute on Linux viewers. Check its
  licence before integrating.
- Clipboard: doc `clipboard` with `{ owner device, types, inline up to 64 KiB }`;
  pasting elsewhere fetches the content from the owner over the mesh; niri's
  data-device integration, then the Android and iPad clipboards.

### M12: iPad with Apple Pencil, Windows host (XL)

- iPad (Swift): VideoToolbox decoding (HEVC, H.264, AV1 on recent chips),
  Metal rendering; Pencil force, altitude and azimuth, barrel roll, hover
  (`UIHoverGestureRecognizer`), coalesced and predicted touches; a local ink
  overlay drawn at once and replaced by the host's frame; the keyboard.
- Windows host (Rust, `windows` crate): per-window capture with
  Windows.Graphics.Capture; encoding through Media Foundation, NVENC or AMF;
  per-process loopback audio capture; input through `SendInput` and
  `InjectSyntheticPointerInput` (pen pressure, tilt, rotation; touch); window
  size through `SetWindowPos`; publishes to `desktop/apps` like niri does.
  Known limit: while controlled remotely it takes the PC's foreground.

Done when Photoshop on the Windows PC is drawn on from the iPad with Pencil
pressure, and stroke-to-photon is close to what Sidecar and Astropad manage.

### M13: co-op and polish (M)

- Several controllers per app (for example two gamepads), with an arbitration
  policy per input device; a permissions UI; recording and replay of sessions.

---

## Order and parallelism

```text
M0 → M1 → M2 ─┬─ M3 → M4 ─┬─ M7 (agent harness, first product)
              └─ M5 ──────┘
                 M6 (after M3)
              M8 → M9 → M10 → M11 → M12 → M13   (desktop, after M2, M3, M4)
```

The agent harness (M7) comes before video: it puts channels, docs, identity
and presence to real use at low risk, and it is useful on its own. The desktop
track can start in parallel once M4 lands.

## Cross-cutting

- **Testing**: every new primitive gets in-process tests, randomized tests
  where state can diverge, a fault-injection scenario, and a run on the three
  machines. The stress driver learns channels, docs and presence.
- **Budgets**:

  | Path | Target |
  |---|---|
  | channel, same host | p50 under 0.5 ms |
  | channel, LAN | p50 within 1 ms of the round trip |
  | token fan-out to watchers | under 5 ms after arrival from the API |
  | video glass-to-glass, LAN, hardware codec | p50 under 50 ms |
  | video glass-to-glass, LAN, PyroWave | p50 under 20 ms |
  | pen stroke to photon (iPad, local ink) | indistinguishable from local |

- **Security**: cluster secret or tailnet identity at the door; device keys
  for who is who; secrets sealed per reader; control granted by the app's
  host; input accepted only from the controller.
- **Versioning**: ALPN per protocol version; within one version, nodes and
  clients interoperate.
- **Observability**: `status` grows mesh routes, channel subscribers and
  per-link round trips; `MYCELIUM_TRACE` covers the new paths.

## Decisions needed

1. Identity: tailnet first and device keys later (recommended), or device keys
   first so it works off-tailnet from the start.
2. Harness UI: terminal first (recommended), or desktop/web first.
3. Windows: accept that remote control takes the PC's foreground, or invest
   in a separate session per remote user.
4. PyroWave: its licence has to allow use in this project.
5. Agent tools: which tools run where, and which need approval.
