# portalcraft — design (lab proof of concept)

Revised 2026-10-03: explicit contracts, plain objectspell components, the objectspell `serde`
feature, an explicit `Portal::new`, and the rename to portalcraft. See [History](#history).

## Context

ObjectSpell (`~/lab/objectspell-rs`, crates.io 0.1.0) wires async components inside one process:
the channel is the emitting struct's type name, the route is the method name, payloads are
`Arc<dyn Any + Send + Sync>`, listeners run on `tokio::spawn`, and receivers self-register via
`inventory`. Two lab crates (`~/lab/webtransport_server`, `~/lab/webtransport_ui`) show
WebTransport working between a `wtransport` server and a Yew/wasm client.

portalcraft lets an application be split into **subsystems**. Each subsystem is an ordinary
ObjectSpell topology with its own `Connector`, running on a server or in a browser, and signals
cross between subsystems over WebTransport. Components are written as plain objectspell. A
subsystem that listens to a component living elsewhere declares that component's **contract**,
which is its emitter block, marked `#[portalcraft::emitter]`.

The goal of this version is to prove the idea end to end, then decide about publishing.

## Decisions

1. **Lab proof of concept.** YAGNI on API polish; nothing is published.
2. **Two objectspell changes**, on branch `portalcraft` in `~/lab/objectspell-rs`, used as a
   path dependency:
   - (a) listeners that run on the browser's event loop (`ListenerHandle`);
   - (b) an optional `serde` feature, with which every emitter registers an encoder for its
     signals.
3. **Many browsers, broadcast.** A signal leaving the server reaches every connected browser that
   imports its channel. Browser signals arrive at the server anonymously, with no addressing and
   no replies. A signal emitted while no peer imports it is **dropped**, as with a local emitter
   that has no receivers. A component that needs a peer reacts to `Portal.opened`.
4. **Contracts are explicit.** A component living in another subsystem is declared with
   `#[portalcraft::emitter]` on its emitter block, with no struct. Local components use plain
   `#[objectspell::emitter]`, `#[objectspell::state]` and `#[objectspell::receiver]`, unchanged.
5. **The Portal is explicit:** `connect((app, monitor, portal))`.
   - Server: `Portal::new(addr)`, which generates its own self-signed certificate; its digest is
     available as `portal.cert_digest()`.
   - Browser: `Portal::new(url, digest)`.
   - Contracts are never listed; the Portal brings them.
6. **Browser ↔ server links only.** A server Portal listens and a browser Portal dials; there are
   no server-to-server links and no relaying. Lifecycle signals (`connected`/`disconnected`)
   never cross. Peers exchange imports and exports when a session opens and refuse a signature
   mismatch.
7. **Demos:**
   - Max's server/browser sketch first: `App` and `Monitor` on the server, `View` and
     `Dashboard` in the browser, with Yew;
   - then a chat room.
8. **Name: portalcraft**, in `~/lab/portalcraft-rs`, with crates `portalcraft` and
   `portalcraft-macros`.

## How it reads (Max's sketch)

### The server subsystem

```rust
// main.rs
pub mod app;
pub mod connector;
pub mod monitor;
pub mod view; // front-end contract

use objectspell::Connector;
use portalcraft::Portal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let portal = Portal::new("0.0.0.0:4433")?;
    // …serve the page and portal.cert_digest() over HTTP…
    Connector::new()
        .connect((app::App::new(), monitor::Monitor::new(), portal))
        .await?; // View is not connected: it lives in the browser

    Ok(())
}
```

```rust
// app.rs
#[objectspell::emitter]
pub trait App {
    async fn something_happened(message: String);
    async fn completed();
}

#[objectspell::state]
pub struct App {}

// Acts once a browser is there to hear it.
#[objectspell::receiver]
impl Portal for App {
    async fn opened(&self) {
        self.something_happened("OK".to_string()).await;
    }

    async fn closed(&self, _reason: String) {}
}

// Receives the front-end signals.
#[objectspell::receiver]
impl View for App {
    async fn updated(&self) {
        self.completed().await;
    }
}
```

```rust
// view.rs — front-end contract
#[portalcraft::emitter]
pub trait View {
    async fn updated();
}
```

`monitor.rs` (`impl App for Monitor`) and `connector.rs` (`impl App for Connector`, disconnecting
on `completed`) are plain objectspell, exactly as sketched.

### The browser subsystem

```rust
// main.rs
fn main() {
    // No Tokio runtime in a browser: the topology runs on the page's event loop.
    wasm_bindgen_futures::spawn_local(async {
        let digest = fetch_cert_digest().await; // from the page's own origin
        let portal = Portal::new(server_url(), digest);
        let (ui, ui_events) = tokio::sync::mpsc::unbounded_channel();
        let _ = Connector::new()
            .connect((view::View::new(ui_events), dashboard::Dashboard::new(ui), portal))
            .await; // App is not connected: it lives on the server
    });
}
```

```rust
// app.rs — back-end contract
#[portalcraft::emitter]
pub trait App {
    async fn something_happened(message: String);
    async fn completed();
}
```

`view.rs` (emits `updated`, listens to `App`), `dashboard.rs` (listens to `View`, emits `closed`)
and `connector.rs` (`impl Dashboard for Connector`) are plain objectspell.

### Where this differs from the sketch, and why

- **`App` speaks on `Portal.opened`, not `Connector.connected`.** The server connects before any
  browser exists, and a signal with no peer is dropped (decision 3).
- **The browser's `main` uses `spawn_local`, not `#[tokio::main]`.** A browser has no Tokio
  runtime.
- **Yew is reached through channels.** objectspell states must be `Send + Sync`, and Yew handles
  are not. `View` renders the Yew app on `connected`, handing it the receiving end of a Tokio
  channel. `Dashboard` holds the sending end and pushes updates into it.

## objectspell changes (branch `portalcraft`)

### (a) Listeners in the browser

- `objectspell/src/listener.rs`: `pub struct ListenerHandle` with
  `pub fn ListenerHandle::spawn(fut)`. It uses `tokio::spawn` natively, and on wasm32
  `wasm_bindgen_futures::spawn_local` plus a `oneshot` that stands in for the join. It also has
  `pub async fn finished(self)`.
- `AnyState::start_listener` returns `Option<ListenerHandle>`. `StateCore::spawn_listener`, the
  `state` macro's wrapper and `Connector::connect` follow.
- `wasm-bindgen-futures` is a wasm32-only target dependency, so the native build keeps four
  dependencies.

### (b) The optional `serde` feature: encoders for every emitter

- The `serde` feature enables optional dependencies `serde` and `erased-serde`. It is off by
  default, so a default build is unchanged.
- After each emitter, the `emitter` proc-macro also emits a declarative-macro call carrying the
  channel, routes, parameter names and types:
  ```rust
  objectspell::__encoders! { "App", [
      "something_happened" => ("message": String),
      "completed" => (),
  ] }
  ```
- objectspell defines `__encoders` twice, under `cfg(feature = "serde")` and its negation. A
  proc-macro cannot see the runtime crate's features; a `macro_rules!` defined in that crate
  can. Without the feature it expands to nothing. With it, it submits an `EncoderRegistration`,
  naming everything through `$crate`:
  ```rust
  pub struct EncoderRegistration {
      pub channel: &'static str,
      pub routes: &'static [RouteParams],          // name + parameter names
      pub encode: fn(&Signal) -> Result<Box<dyn erased_serde::Serialize + Send + Sync>, EncodeError>,
  }
  ```
  `encode` clones the arguments out of the signal into a tuple, in declaration order, and boxes
  it. erased-serde keeps objectspell format-agnostic: portalcraft serialises the box with
  postcard. `RouteParams { name, params }` is shared with portalcraft's contracts.
- With the feature on, every emitter parameter compiled into that binary must be `Serialize`.
  portalcraft turns the feature on, so in a subsystem every signal is serialisable.
- `pub fn encoders()` iterates the registrations. `EncodeError { channel, route, reason }`
  reports a missing or differently typed argument; it never panics.

## portalcraft

### The contract macro, `#[portalcraft::emitter]`

For `#[portalcraft::emitter] pub trait View { async fn updated(); }` it emits only a
`ContractRegistration`; the trait itself is consumed:

```rust
::portalcraft::__private::inventory::submit! {
    ::portalcraft::__private::ContractRegistration {
        channel: "View",
        routes: &[RouteParams { name: "updated", params: &[] }],
        decode: |route, bytes| match route { /* postcard tuple → Signal::with_param(..) */ },
    }
}
```

- Parameter types must be `DeserializeOwned + Clone + Send + Sync + 'static`.
- Decoding never panics: an undeclared route or undecodable bytes are a `CodecError`.
- A contract and a local component with the same name in one topology are rejected by
  objectspell (`DuplicateName`).

### Runtime pieces

- **Stand-in** (`stand_in.rs`): a hand-written `AnyState` per contract.
  - `emitter_name` is the channel and `emitter_routes` come from the contract; it has no queue and
    no listener.
  - Its `EmitterCore` sits in an `Arc<Mutex<_>>` shared with the network, which calls
    `broadcast(decoded_signal)`. This is how signals enter a topology from outside any handler.
- **Portal** (`portal.rs`): `Connectable`. `into_states` pushes one stand-in per contract, plus
  the Portal's own `AnyState`, named `Portal`.
  - **Listens** to `Connector` and to every local channel with an encoder: `channels()` returns
    those names. `declared_routes()` is empty, so an emitter compiled in but not connected is not
    a wiring error; nothing is wired to it.
  - **Lifecycle:** on `connected` it starts the network. On `disconnected` it shuts the sessions
    down gracefully (below), and its listener ends.
  - **Export:** every other signal is encoded once, and only if some session imports its
    channel, then queued to each such session.
  - **Emits** its own channel, `Portal { opened(); closed(reason: String); }`, per session. A
    session refused before it opened is reported as `closed` alone.
- **Hub** (`hub.rs`): open sessions with their import sets; it builds the hello, exports, and
  delivers decoded signals to stand-ins.
- **Session** (`session.rs`): transport-agnostic logic over two in-memory pipes: frame payloads in,
  framed bytes out. It runs the hello exchange, the signature check and the demux.
- **Graceful shutdown.** `Hub::shutdown` drops every session's outbound sender. Each writer then
  drains its queue, finishes its stream and closes the connection. A signal emitted just before
  `disconnect()` (`App.completed` in the sketch) is in the Portal's queue ahead of `disconnected`,
  so it still reaches the browsers.

### Wire protocol

- One bidirectional stream per session, opened by the browser. It is ordered and reliable,
  matching ObjectSpell's per-queue FIFO.
- Framing: a 4-byte big-endian length prefix, `MAX_FRAME_LEN = 64 KiB`, with a sans-IO
  `FrameDecoder` used on both targets.
- `Message::Hello { protocol: 1, imports: [ChannelSpec], exports: [ChannelSpec] }` is sent once by
  each side; then `Message::Signal { channel, route, payload }`. `ChannelSpec` is route names and
  parameter names; types are never compared, because `type_name` differs across crates for the
  same struct. A type mismatch surfaces as a decode error.
- Hello rules:
  - A channel one side imports and the other exports must be declared the same way, or the
    session closes with a reason naming both declarations.
  - An import nobody exports is logged.
  - Signals are accepted only on agreed channels.

### Transports

- **Native** (`native.rs`):
  - `Portal::new(addr: impl ToSocketAddrs) -> io::Result<Portal>` binds a `wtransport` server.
  - Its certificate is `Identity::self_signed(["localhost", "127.0.0.1", "::1"])`. With
    `serverCertificateHashes`, browsers check the hash and the validity period (at most 14 days),
    not the host name.
  - `portal.cert_digest() -> [u8; 32]` and `portal.local_addr()` expose the rest. Serving the
    page and the digest over HTTP stays in the application (axum in the examples).
- **Browser** (`browser.rs`): `Portal::new(url: impl Into<String>, cert_digest: Vec<u8>) -> Portal`.
  - The connect and stream code comes from `webtransport_ui/src/transport.rs`.
  - JS handles live only inside `spawn_local` futures.
  - It honours `disconnected`, as the sketch's browser topology does disconnect.
  - It has no auto-reconnect.

### Chat demo

- `chat-server`: `Room` (local) listens to the contract `Composer`.
  - It keeps a bounded history.
  - On `Portal.opened` it emits `history_replayed(posts)`; tabs replace their list, so this is
    idempotent.
- `chat-browser` (Yew):
  - `Composer` (local) is fed by the UI through a channel.
  - `ChatView` listens to the contract `Room` and to `Portal`, and pushes to the UI through a
    channel.

### Errors

- Wiring problems come back from `connect()` as `WiringError`, as today. Stand-ins take part in
  validation.
- Each of these closes **that session** with a reason, logged on the server and reported as
  `Portal.closed(reason)` everywhere:
  - a hello mismatch;
  - an undecodable payload;
  - a signal on a channel that wasn't agreed;
  - an oversized frame.
- A signal that cannot be encoded or framed is dropped and logged.
- Panics keep objectspell's behaviour. On wasm32 a panic traps the whole module.

### Out of scope (PoC)

- Server-to-server links and relaying.
- Session identity, addressing and replies.
- Buffering for late peers.
- Auto-reconnect.
- Backpressure: queues stay unbounded.
- Datagrams.
- Schema evolution and type-level signature checks.
- Custom certificates and authentication beyond certificate-hash pinning.
- Publishing.

## Repository layout (`~/lab/portalcraft-rs`)

```
Cargo.toml                workspace; default-members exclude the wasm-only examples
.cargo/config.toml        [target.wasm32-unknown-unknown] rustflags = ["--cfg=web_sys_unstable_apis"]
portalcraft/              lib: wire.rs, registry.rs, handshake.rs, stand_in.rs, hub.rs,
                          session.rs, portal.rs, native.rs, browser.rs
portalcraft-macros/       the contract macro
examples/server/          native: App, Monitor, contract View; axum serves the page + digest
examples/browser/         wasm (Trunk, Yew): View, Dashboard, contract App
examples/chat-server/     native
examples/chat-browser/    wasm (Trunk, Yew)
```

Dependencies:
- **lib:**
  - `objectspell` (path `../../objectspell-rs/objectspell`, `features = ["serde"]`);
  - `erased-serde` 0.4, `serde`, `postcard` (`alloc`), `tracing`, `tokio` (`sync`, `macros`);
- **native:** `wtransport 0.7.2`, plus `tokio` (`rt`, `time`);
- **wasm:** `wasm-bindgen`, `wasm-bindgen-futures`, `js-sys`, `web-sys` (WebTransport features as
  in `webtransport_ui/Cargo.toml`).

## Milestones

1. objectspell `portalcraft` branch: `ListenerHandle`.
2. objectspell `portalcraft` branch: the `serde` feature and `EncoderRegistration`.
3. portalcraft workspace and the wire format.
4. Contract registrations and the hello agreement.
5. The contract macro.
6. Stand-ins and the hub.
7. Sessions.
8. The Portal and the native transport, with graceful shutdown, plus a scripted wtransport
   client test.
9. The browser transport.
10. The server/browser sketch as examples: the first run in Chrome.
11. The chat demo.
12. README, crate docs, and a pointer from objectspell's `distributed-transports.md` proposal.

## Verification

- **objectspell branch.** All of these succeed:
  - `cargo test --workspace`;
  - `cargo test -p objectspell --features serde`;
  - `cargo build -p objectspell --target wasm32-unknown-unknown`;
  - clippy on both targets, with and without the feature.
- **portalcraft, native: `cargo test`.** It covers:
  - framing and codec round trips;
  - hello match and mismatch;
  - contract decoding;
  - a stand-in in a real topology;
  - session demux and fan-out over memory pipes;
  - a real `Portal::new` topology against a scripted wtransport client. That test checks the
    hello, signals both ways, a mismatched hello being refused, a vanished peer, and a
    last-moment signal flushed before shutdown.
- **portalcraft, wasm:** the wasm32 build and clippy succeed.
- **In Chrome (Claude in Chrome):**
  - The sketch: the server prints Monitor's lines and exits after `completed`. The page shows
    the update and its topology disconnects.
  - The chat:
    - two tabs see each other's messages;
    - a late tab gets the history;
    - stopping the server shows `closed(reason)` in the open tabs.

## History

- **2026-10-02:** the first design marked crossing channels with a facade module
  (`use portalmechanics::objectspell;`). An emitter with no struct in scope fell back to a
  glob-imported stand-in, so locality could be read from `TypeId`s. A spike proved it worked
  (editions 2021 and 2024, wasm32).
- **2026-10-03:** that design was superseded by Max's sketch. Explicit contracts replace the
  fallback trick, and the objectspell `serde` feature lets local components stay plain
  objectspell. The library was renamed to portalcraft.
