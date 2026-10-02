# portalmechanics — design (lab proof of concept)

## Context

ObjectSpell (`~/lab/objectspell-rs`, crates.io 0.1.0) wires async components inside one process:
the channel is the emitting struct's type name, the route is the method name, payloads are
`Arc<dyn Any + Send + Sync>`, listeners run on `tokio::spawn`, and receivers self-register via
`inventory`. Two lab crates (`~/lab/webtransport_server`, `~/lab/webtransport_ui`) show
WebTransport working between a `wtransport` server and a Yew/wasm client.

`portalmechanics` (`~/lab/portalmechanics-rs`, empty) lets an application be split into
**subsystems** — each one an ordinary ObjectSpell topology with its own `Connector` — running on a
server or in a browser, with signals crossing between them over WebTransport. A subsystem
declares a component that lives elsewhere by writing only its emitter block; local receivers
listen to it by name exactly as they would to a local component.

Goal of this first version: prove it end to end, then decide about publishing.

## Decisions

1. **Lab proof of concept.** YAGNI on API polish; no crates.io release.
2. **objectspell change on a branch** (`wasm-listeners` in `~/lab/objectspell-rs`), used as a
   path dependency. Nothing published.
3. **Many browsers, broadcast.** A signal leaving the server reaches every connected browser
   that imports its channel; browser signals arrive at the server anonymously. No addressing,
   no replies.
4. **Demo: chat room**, preceded by a minimal `chief`/`mate` pair (Max's sketch).
5. **Declaring a crossing channel: the facade** `use portalmechanics::objectspell;` — same
   attribute text as plain objectspell; *no struct in scope* means *remote*. Spike first.
6. **Browser ↔ server links only.** A native Portal listens; a browser Portal dials. No
   server-to-server, no relaying. Lifecycle (`connected`/`disconnected`) never crosses.
   Peers exchange imports/exports at session open and refuse a signature mismatch.

## Design

### How it reads (Max's sketch)

```rust
//! chief/z.rs -- remote front-end component    //! mate/z.rs -- front-end component
use portalmechanics::objectspell;                use portalmechanics::objectspell;

#[objectspell::emitter]                          #[objectspell::emitter]
pub trait Z {                                    pub trait Z {
    async fn reacted(status: String);                async fn reacted(status: String);
}                                                }
                                                 #[objectspell::state]
                                                 pub struct Z {}

                                                 #[objectspell::receiver]
                                                 impl X for Z {
                                                     async fn something_happened(&self, message: String) { … }
                                                 }
```

```rust
// chief/main.rs (server)                        // mate/main.rs (browser)
let portal = Portal::listen(config)?;            let portal = Portal::dial(url, digest);
Connector::new()                                 spawn_local(async move {
    .connect((portal, X::new(), Y::new()))           Connector::new().connect((portal, Z::new())).await
    .await?;                                     });
```

`portal` contributes itself **plus one stand-in per remote declaration** to the topology
(`Connectable::into_states` can push several components), so remote components never have to be
listed, and `connect()`'s wiring validation covers them like any other component.

### The facade (`portalmechanics::objectspell`)

- `pub use ::objectspell::*;` plus its own `emitter`, plus hidden re-exports
  (`__plain_emitter` = objectspell's emitter, `__portal` = registration types, `serde`, `postcard`).
- Works because every path objectspell's macros generate is relative (`objectspell::Signal`,
  `objectspell::inventory::submit`, …) and so resolves through the caller's `use`.
- Opting in is per file. Only facade emitters require `Serialize + DeserializeOwned` on their
  parameters; plain-objectspell files are unaffected.
- Subsystem crates depend on `portalmechanics` only (a direct `objectspell` dependency would make
  `use objectspell::…` ambiguous in facade files, E0659).

### The facade `emitter` macro (`portalmechanics-macros`)

For `#[objectspell::emitter] pub trait Z { async fn reacted(status: String); }` it emits:

1. The trait again under `#[objectspell::__plain_emitter]`: objectspell's usual senders on `Z`.
2. A **fallback stand-in type**, glob-imported so that a real `struct Z` shadows it:
   ```rust
   #[doc(hidden)] pub mod __portal_z { pub struct Z { pub emitter_core: objectspell::EmitterCore } }
   #[doc(hidden)] #[allow(unused_imports)] pub use self::__portal_z::*;
   ```
3. A `ChannelRegistration` submitted to `inventory`:
   - `channel: "Z"`, `routes: &[RouteSpec { name: "reacted", params: &["status"] }]`
   - `resolved: || TypeId::of::<Z>()`, `fallback: || TypeId::of::<__portal_z::Z>()`.
     Equal means **remote** (the Portal makes a stand-in); different means **local** (the Portal
     exports it).
   - `encode: fn(&Signal) -> Result<Vec<u8>, CodecError>`: reads typed params, then
     `postcard::to_allocvec(&(status,))`.
   - `decode: fn(route: &str, &[u8]) -> Result<Signal, CodecError>`: `postcard::from_bytes` into
     the tuple, then `Signal::new("Z", route).with_param("status", status)`. It never panics.

Positional tuples are safe because the session-open check compares route and parameter names.
Type names are **not** compared: `type_name` differs across crates for the same user struct.
A type mismatch surfaces as a decode error.

### Runtime pieces (`portalmechanics`)

- **Stand-in** (`stand_in.rs`): a hand-written `AnyState` per remote registration.
  `emitter_name` = the channel, `emitter_routes` from the registration, no queue, no listener.
  Its `EmitterCore` sits in an `Arc<Mutex<_>>` shared with the session reader, which calls
  `broadcast(decoded_signal)`. This is how signals enter a topology from outside any handler.
- **Portal** (`portal.rs`): one hand-written `AnyState`, named `Portal`.
  - It listens to `Connector`: on `connected` it starts the network; on `disconnected` it closes
    the sessions and its listener ends, so `connect()` returns (server).
  - It listens to every **local** facade channel (`declared_routes` = their routes). Each such
    signal is encoded once and queued to every session that imports the channel. Nothing is
    encoded if no session imports it.
  - It emits its own local channel, `Portal { opened(); closed(reason: String); }`, per session.
    It is injected the same way as a stand-in's signals. Example: chief's `X` speaks on `opened`.
  - Because it declares receivers for local facade channels, a facade component compiled in but
    not connected is a `WiringError::UnknownChannel`. That is the same rule as objectspell's
    "one topology per binary".
- **Session** (`session.rs`): transport-agnostic logic over a frame sink and a frame stream.
  It does the hello exchange, the signature check, the import set, inbound demux to stand-ins,
  and outbound queueing. It is unit-testable without a network.

### Wire protocol (`wire.rs`)

- One bidirectional stream per session, opened by the browser right after `ready`. It is ordered
  and reliable, which matches ObjectSpell's per-queue FIFO. Datagrams and uni streams are unused.
- Framing is moved from the examples: 4-byte big-endian length + payload,
  `MAX_FRAME_LEN = 64 KiB`, `FrameDecoder` (sans-IO, used on both targets) and `encode_frame`.
- Frames are postcard-encoded `Message`:
  - `Hello { protocol: u16, imports: Vec<ChannelSpec>, exports: Vec<ChannelSpec> }`, sent once by
    each side. `ChannelSpec = { channel, routes: [{ name, params }] }`.
  - `Signal { channel: String, route: String, payload: Vec<u8> }`.
- Hello rules:
  - For each channel one side imports and the other exports, the specs must be equal; otherwise
    the session closes with a reason naming the channel and the difference.
  - An import nobody exports is logged (`tracing::warn`). That catches a misspelt struct turning
    into a remote declaration.
  - Inbound `Signal`s are accepted only for channels this side imports.

### Transports

- **Native** (`native.rs`, `cfg(not(target_arch = "wasm32"))`):
  - `Portal::listen(PortalConfig { port, identity })` uses a `wtransport` server endpoint and an
    accept loop on `tokio::spawn`.
  - Per session there is a reader task and a writer task (an unbounded mpsc of frames).
  - `Portal::cert_digest()` returns the digest so the app can serve `/cert-digest`. The axum HTTP
    server stays in the examples, not the library.
- **Browser** (`browser.rs`, `cfg(target_arch = "wasm32")`): `Portal::dial(url, cert_digest)`.
  - The connect/stream code is lifted from `webtransport_ui/src/transport.rs`.
  - JS handles live only inside `spawn_local` futures. The Portal's `AnyState` holds just Send
    things (an mpsc sender, the config), so the `Send + Sync` bounds hold.
  - No auto-reconnect: `closed(reason)` is emitted, and a reload reconnects.

### objectspell branch `wasm-listeners`

- Add `objectspell/src/listener.rs` with `pub struct ListenerHandle` and
  `pub fn ListenerHandle::spawn(fut)`: `tokio::spawn` natively;
  `wasm_bindgen_futures::spawn_local` + `oneshot` on wasm32. Add `pub async fn finished(self)`.
- `AnyState::start_listener` returns `Option<ListenerHandle>`. Update `StateCore::spawn_listener`,
  the `state` macro's wrapper (`objectspell-macros/src/lib.rs`), and `Connector::connect`.
- `[target.'cfg(target_arch = "wasm32")'.dependencies] wasm-bindgen-futures = "0.4"`. The native
  build keeps four dependencies.
- Do **not** turn the macros' relative `objectspell::` paths into `::objectspell::`; the facade
  depends on them. Add a comment saying so.

### Browser subsystem ↔ Yew (example-level pattern, no library API)

- **UI → topology.** A component holds a `tokio::sync::mpsc::UnboundedReceiver`. Its
  `Connector.connected` handler loops `recv()` and emits; that is the existing "source
  component" idiom from `examples/pubsub`. The Yew app holds the sender.
- **Topology → UI.** A component's receivers push into an `UnboundedSender<UiEvent>`. A
  `spawn_local` loop forwards those to `link.send_message`.

### Chat demo

- `chat-server` (native): `Room` (local, exported) listens to remote `Composer`. It keeps the
  history. On `Portal.opened` it emits `history_replayed(posts)`; tabs replace their list, so it
  is idempotent. It also serves the UI dist and `/cert-digest` over axum (as the example does).
- `chat-browser` (wasm, Yew): `Composer` (local, exported) emits `message_sent(author, text)`.
  `ChatView` listens to remote `Room` (`message_posted(post)`, `history_replayed(posts)`) and to
  `Portal` (status line).

### Errors

- Wiring problems: `connect()` returns `WiringError` as today. Stand-ins and the Portal take part
  in validation.
- These close **that session** with a reason (logged on the server; `Portal.closed(reason)` in the
  browser):
  - a hello mismatch;
  - an undecodable payload;
  - a signal on a channel this side doesn't import;
  - an oversized frame.
- A signal too large to encode is dropped and logged.
- Panics: unchanged objectspell behaviour. On wasm32 a panic traps the whole module. Documented.

### Out of scope (PoC)

- Server-to-server links and relaying.
- Session identity, addressing and replies.
- Auto-reconnect.
- Backpressure (queues stay unbounded).
- Datagrams.
- Schema evolution and type-level signature checks.
- Auth beyond certificate-hash pinning.
- Publishing.

## Repository layout (`~/lab/portalmechanics-rs`, new git repo)

```
Cargo.toml                 workspace; default-members exclude the wasm-only examples
.cargo/config.toml         [target.wasm32-unknown-unknown] rustflags = ["--cfg=web_sys_unstable_apis"]
portalmechanics/           lib: objectspell.rs (facade), registry.rs, wire.rs, session.rs,
                           stand_in.rs, portal.rs, native.rs, browser.rs
portalmechanics-macros/    the facade `emitter`
examples/chief/            native: X (exported), Y, remote Z; axum serves mate's dist + digest
examples/mate/             wasm (Trunk, console only): Z (exported), remote X
examples/chat-server/      native
examples/chat-browser/     wasm, Yew 0.22
docs/design/2026-10-02-portalmechanics.md   this design, committed first
```

Dependencies:
- lib: `objectspell` (path `../../objectspell-rs/objectspell`), `serde`, `postcard`
  (`alloc`), and `tracing`.
- native: `wtransport 0.7`, `tokio`.
- wasm: `wasm-bindgen`, `wasm-bindgen-futures`, `js-sys`, `web-sys` (WebTransport features as
  in `webtransport_ui/Cargo.toml`), and `tokio` (`sync`).

## Implementation milestones

After approval, the detailed task-by-task plan is written with `superpowers:writing-plans`, test
first throughout.

0. **Spike (throwaway, scratchpad).** Two attribute macros reproduce the glob-fallback:
   - a macro-expanded `struct Z` shadows a glob-imported fallback `Z` without E0659;
   - `TypeId` comparison distinguishes the two cases;
   - a crate depending only on the facade resolves objectspell's relative generated paths.
   **Gate:** if this fails, switch decision 5 to `#[objectspell::emitter(remote)]`.
   **Done 2026-10-02 — passed.** It was tested against the real objectspell 0.1.0 macros (the
   state, the receiver, and `init` on the local struct), on editions 2021 and 2024, and with
   `cargo check --target wasm32-unknown-unknown`; clippy is clean.
   One detail for the real macro: the fallback module is a child module, and child modules do
   not inherit the parent's `use`. So it must name the facade as `super::objectspell::…`.
1. **objectspell `wasm-listeners` branch.** Add `ListenerHandle`, update the trait, macro and
   Connector; existing tests stay green; it builds for wasm32.
2. **portalmechanics skeleton.** `git init`, workspace, the facade module, `wire.rs` (framing
   moved from the examples, `Message`, postcard), and the registry types.
3. **Facade `emitter` macro.** Plain emitter + fallback stand-in + `ChannelRegistration`.
4. **Stand-in, Portal (export + lifecycle), and the transport-agnostic session**, tested over
   in-memory frame pipes.
5. **Native transport** (`Portal::listen`) plus an integration test with a scripted
   `wtransport` client peer (test-only code, no browser).
6. **Browser transport** (`Portal::dial`) plus the `chief`/`mate` examples: first browser
   end-to-end run.
7. **Chat demo** (`chat-server`, `chat-browser`).
8. **README** in objectspell's house style, standing on its own terms (never "a port of"). Also
   a short section in objectspell-rs `docs/proposals/distributed-transports.md` pointing at this
   PoC as one answer to "core vs. companion crate".

## Verification

- **Spike:** it compiles in both cases (struct present and absent), and a test asserts the
  `TypeId`s are equal or different as expected.
- **objectspell branch:** `cargo test --workspace` is all green;
  `cargo build -p objectspell --target wasm32-unknown-unknown` succeeds;
  `cargo clippy --all-targets` is clean.
- **portalmechanics (native):** `cargo test`, which covers:
  - framing, the codec round trip, and the hello match/mismatch cases;
  - registration locality (local vs remote);
  - a stand-in wired and validated in a real topology;
  - session demux and fan-out over memory pipes;
  - `tests/native_session.rs`: a real `Portal::listen` topology plus a scripted wtransport client.
    It checks that the hello is exchanged, a server signal reaches the client, a client signal
    reaches a server receiver, and a mismatched hello is refused.
- **portalmechanics (wasm):** `cargo build -p portalmechanics --target wasm32-unknown-unknown`
  and `cargo clippy` for the wasm32 target.
- **Browser end to end** (Chrome, driven through Claude in Chrome):
  - **chief/mate:** `trunk build` mate, then `cargo run -p chief` and open
    `http://127.0.0.1:4434`. Chief's stdout shows `Y` receiving `Z.reacted`, and the browser
    console shows `Z` receiving `X.something_happened`.
  - **chat:**
    - Two tabs: a message sent in one appears in both.
    - A third tab opened later shows the history.
    - Stopping the server shows `closed(reason)` in the open tabs.
