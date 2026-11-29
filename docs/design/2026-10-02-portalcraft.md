# portalcraft — design (lab proof of concept)

Revised 2026-10-03: explicit contracts, plain objectspell components, the objectspell `serde`
feature, an explicit `Portal::new`, and the rename to portalcraft. Revised 2026-10-19 from Max's
notes: `main` only constructs and connects, and the Portal is configured by a signal. See
[History](#history).

## Context

ObjectSpell ([objectspell-rs](https://github.com/invertedpoint/objectspell-rs), crates.io 0.1.0)
wires async components inside one process: the channel is the emitting struct's type name, the
route is the method name, payloads are `Arc<dyn Any + Send + Sync>`, listeners run on
`tokio::spawn`, and receivers self-register via `inventory`. Two unpublished lab crates,
`webtransport_server` and `webtransport_ui`, show WebTransport working between a `wtransport`
server and a Yew/wasm client.

portalcraft lets an application be split into **subsystems**. Each subsystem is an ordinary
ObjectSpell topology with its own `Connector`, running on a server or in a browser, and signals
cross between subsystems over WebTransport. Components are written as plain objectspell. A
subsystem that listens to a component living elsewhere declares that component's **contract**,
which is its emitter block, marked `#[portalcraft::emitter]`.

The goal of this version is to prove the idea end to end, then decide about publishing.

## Decisions

1. **Lab proof of concept.** YAGNI on API polish; nothing is published.
2. **Two objectspell changes**, on branch
   [`portalcraft`](https://github.com/invertedpoint/objectspell-rs/tree/portalcraft) in
   objectspell-rs, used as a path dependency:
   - (a) listeners that run on the browser's event loop (`ListenerHandle`);
   - (b) an optional `serde` feature, with which every emitter registers an encoder for its
     signals. Only routes whose parameters are all `Serialize` can cross; the others stay local.
3. **Many browsers, broadcast.** A signal leaving the server reaches every connected browser that
   imports its channel. Browser signals arrive at the server anonymously, with no addressing and
   no replies. A signal emitted while no peer imports it is **dropped**, as with a local emitter
   that has no receivers. A component that needs a peer reacts to `Portal.opened`.
4. **Contracts are explicit.** A component living in another subsystem is declared with
   `#[portalcraft::emitter]` on its emitter block, with no struct. Local components use plain
   `#[objectspell::emitter]`, `#[objectspell::state]` and `#[objectspell::receiver]`, unchanged.
5. **The Portal is explicit, and configured by a signal:** `connect((app, monitor, web, portal))`,
   with `Portal::new()` on both sides.
   - A local component, `Web` in the demos, sends the configuration. Only the Portal listens to
     it, through a receiver the application writes on the Portal (`impl Web for Portal`).
   - Server: that receiver calls `self.listen(addr)`. The Portal generates its own self-signed
     certificate and emits `listening(addr, cert_digest)` once bound.
   - Browser: it calls `self.dial(url, digest)`.
   - Contracts are never listed; the Portal brings them.
6. **Browser ↔ server links only.** A server Portal listens and a browser Portal dials; there are
   no server-to-server links and no relaying. Lifecycle signals (`connected`, `disconnecting` and
   `disconnected`) never cross. Peers exchange imports and exports when a session opens and refuse a signature
   mismatch.
7. **Demos**, each a server crate and a browser crate under `examples/<demo>/`:
   - Max's server/browser sketch first, as `examples/simple`: `App` and `Monitor` on the
     server, `View` and `Dashboard` in the browser, with Yew;
   - then a chat room, as `examples/chat`.
8. **Name: portalcraft**, in [portalcraft-rs](https://github.com/invertedpoint/portalcraft-rs),
   with crates `portalcraft` and `portalcraft-macros`.

## How it reads (Max's sketch)

### The server subsystem

```rust
// main.rs
pub mod app;
pub mod connector;
pub mod monitor;
pub mod portal;
pub mod view; // front-end contract
pub mod web;

use objectspell::Connector;
use portalcraft::Portal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let app = app::App::new();
    let monitor = monitor::Monitor::new();
    let web = web::Web::new();
    let portal = Portal::new();

    Connector::new().connect((app, monitor, web, portal)).await?; // View lives in the browser

    Ok(())
}
```

```rust
// web.rs
#[objectspell::emitter]
pub trait Web {
    async fn configured(addr: String);
}

#[objectspell::state]
pub struct Web {}

// Tells the Portal where to listen.
#[objectspell::receiver]
impl Connector for Web {
    async fn connected(&self) {
        self.configured("127.0.0.1:4433".to_string()).await;
    }

    async fn disconnecting(&self) {}

    async fn disconnected(&self) {}
}

// Serves the page, and the digest it pins, once the Portal listens.
#[objectspell::receiver]
impl Portal for Web {
    async fn listening(&self, _addr: String, cert_digest: Vec<u8>) {
        tokio::spawn(serve_page(cert_digest));
    }

    async fn opened(&self) {}

    async fn closed(&self, _reason: String) {}
}
```

```rust
// portal.rs
use portalcraft::Portal;

#[objectspell::receiver]
impl Web for Portal {
    async fn configured(&mut self, addr: String) {
        self.listen(addr);
    }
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
    async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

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
        let view = view::View::new();
        let dashboard = dashboard::Dashboard::new();
        let web = web::Web::new();
        let portal = Portal::new();

        let _ = Connector::new().connect((view, dashboard, web, portal)).await; // App lives on the server
    });
}
```

```rust
// web.rs
#[objectspell::emitter]
pub trait Web {
    async fn configured(url: String, cert_digest: Vec<u8>);
}

#[objectspell::state]
pub struct Web {}

// Finds the server: this page's host, and the digest served next to the page.
#[objectspell::receiver]
impl Connector for Web {
    async fn connected(&self) {
        let cert_digest = fetch_cert_digest().await;
        self.configured(server_url(), cert_digest).await;
    }

    async fn disconnecting(&self) {}

    async fn disconnected(&self) {}
}
```

```rust
// portal.rs
use portalcraft::Portal;

#[objectspell::receiver]
impl Web for Portal {
    async fn configured(&mut self, url: String, cert_digest: Vec<u8>) {
        self.dial(url, cert_digest);
    }
}
```

```rust
// view.rs
#[objectspell::emitter]
pub trait View {
    async fn updated();
    async fn ui_ready(ui: UnboundedSender<UiEvent>); // stays local: a sender is not Serialize
}

#[objectspell::state]
pub struct View {}

// Renders the page, and hands the dashboard a way to update it.
#[objectspell::receiver]
impl Connector for View {
    async fn connected(&self) {
        let (ui, ui_events) = tokio::sync::mpsc::unbounded_channel();
        page::render(ui_events);
        self.ui_ready(ui).await;
    }

    async fn disconnecting(&self) {}

    async fn disconnected(&self) {}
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

`view.rs` also listens to `App` and emits `updated`. `dashboard.rs` listens to `View`: it keeps the
sender from `ui_ready`, pushes updates into it, and emits `closed`. `connector.rs`
(`impl Dashboard for Connector`) is plain objectspell.

### Where this differs from the sketch, and why

- **`App` speaks on `Portal.opened`, not `Connector.connected`.** The server connects before any
  browser exists, and a signal with no peer is dropped (decision 3).
- **The browser's `main` uses `spawn_local`, not `#[tokio::main]`.** A browser has no Tokio
  runtime.
- **The configuration comes from `Web`, not from `App` or `View`.** Max's notes had
  `impl App for Portal` and `impl View for Portal`. But a receiver must handle every route of its
  channel, and peers compare whole channels in the hello. A `configured` route on `App` or `View`
  would need a no-op handler in each of their listeners, on both sides of the wire. `Web` has one
  listener: the Portal.
- **One verb per side, not setters.** `listen(addr)` and `dial(url, digest)` take the whole
  configuration and start the network, so a Portal is never half configured.
- **The page server waits for `Portal.listening`.** The certificate is made when the Portal binds,
  so `Web` can serve the digest only from then on.
- **Yew is reached through channels.** objectspell states must be `Send + Sync`, and Yew handles
  are not. `View` makes a Tokio channel on `connected`, renders the Yew app with the receiving
  end, and hands the sending end to `Dashboard` with `ui_ready`. A sender is not `Serialize`, so
  `ui_ready` stays local, and the server's `View` contract is still just `updated`.
- **`fetch_cert_digest` returns a `Send` future.** Handler futures must be `Send`, and a browser
  fetch is not. The fetch runs in `spawn_local`, and the handler awaits its result on a `oneshot`.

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
      pub serializable: fn(route: &str) -> bool,
      pub encode: fn(&Signal) -> Result<Box<dyn erased_serde::Serialize + Send + Sync>, EncodeError>,
  }
  ```
  `encode` clones the arguments out of the signal into a tuple, in declaration order, and boxes
  it. erased-serde keeps objectspell format-agnostic: portalcraft serialises the box with
  postcard. `RouteParams { name, params }` is shared with portalcraft's contracts.
- **Each route's parameter tuple is probed** with autoref specialization. The expansion calls
  `(&Probe::<(String,)>(PhantomData)).boxed(args)`. That resolves to an impl on `Probe<T>` for a
  `Serialize` tuple when there is one, and to a fallback on `&Probe<T>` otherwise. The types are
  concrete where the macro expands, so this works on stable Rust and across crates (spike,
  2026-10-19). `serializable(route)` reports the result, and `encode` returns an `EncodeError`
  for a route that stays local.
- Routes whose parameters are not all `Serialize` stay local, such as `View.ui_ready(ui)`.
  portalcraft turns the feature on, leaves those routes out of the hello, and logs each one once
  when the topology starts. A missing `derive(Serialize)` therefore shows when a session opens,
  as a hello mismatch naming the channel, not at compile time.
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
- Decoding never panics: an undeclared route or undecodable bytes are a `CodecError`. The exception
  is a recursive parameter type: postcard has no nesting limit, so a peer can exhaust the stack
  with one deeply nested payload, which aborts a native process. No contract here is recursive; a
  depth-limited decoder is left for a decision to publish.
- A contract and a local component with the same name in one topology are rejected by
  objectspell (`DuplicateName`).

### Runtime pieces

- **Stand-in** (`stand_in.rs`): a hand-written `AnyState` per contract.
  - `emitter_name` is the channel and `emitter_routes` come from the contract; it has no queue and
    no listener.
  - Its `EmitterCore` sits in an `Arc<Mutex<_>>` shared with the network, which calls
    `broadcast(decoded_signal)`. This is how signals enter a topology from outside any handler.
- **Portal** (`portal.rs`): `Connectable`. `into_states` pushes one stand-in per contract, plus
  the Portal itself, named `Portal`.
  - **It is an objectspell state.** `into_states` wraps it in
    `Arc<objectspell::tokio::sync::Mutex<Portal>>` and applies the `DispatcherRegistration`s
    written for it, as `#[objectspell::state]` does. So the application can write receivers on
    it, such as `impl Web for Portal`, and they are validated like any other. The Portal
    snapshots its declared routes before it adds its own dispatchers, so only what the
    application wrote is checked.
  - **Listens** to `Connector`, to the channels the application wrote receivers for, and to every
    local channel with an encoder, through one export dispatcher per route. An emitter compiled
    in but not connected is not a wiring error; nothing is wired to it.
  - **Configuration:** `listen(addr)` on the server or `dial(url, digest)` in the browser,
    called from an application receiver, starts the network. A second call is ignored and
    logged. Signals before that are dropped, as with no peer.
  - **Lifecycle:** `connected` starts nothing. On `disconnecting` it stops importing: the hub
    drops what peers send and the Portal's own emits (below). On `disconnected` it shuts the
    sessions down gracefully (below), before the built-in receiver stops its listener.
  - **Export:** every signal on a route that crosses is encoded once, and only if some session
    imports its channel, then queued to each such session.
  - **Emits** its own channel, per session: `opened()` and `closed(reason: String)`. On the
    server it also emits `listening(addr: String, cert_digest: Vec<u8>)` once bound; `addr` is
    the address actually bound, which matters for port 0. A session refused before it opened, a
    failed bind and a failed dial are each reported as `closed` alone.
- **Hub** (`hub.rs`): open sessions with their import sets; it builds the hello, exports, and
  delivers decoded signals to stand-ins.
- **Session** (`session.rs`): transport-agnostic logic over two in-memory pipes: frame payloads in,
  framed bytes out. It runs the hello exchange, the signature check and the demux. The transport
  also reports how its stream ended: closed, or broken by a bad frame, which refuses the session.
- **Graceful shutdown.** `Hub::shutdown` raises a flag that every session watches, including one
  that opens later. Each session then ends, which drops its senders, so its writer drains its queue,
  finishes its stream and closes the connection. A signal emitted just before `disconnect()`
  (`App.completed` in the sketch) is exported before `disconnected`, which comes only once the
  topology is silent, so it still reaches the browsers. The Portal stops importing on
  `disconnecting`: the hub keeps a `closing` flag in its sessions lock, and under that lock
  `deliver` and the `Portal.*` emits drop their signal once it is set, so each is entirely before
  the flag or not at all. A peer that kept sending would otherwise keep the topology from falling
  silent. The lock is taken before the injector's, never after.

### Wire protocol

- One bidirectional stream per session, opened by the browser. It is ordered and reliable,
  matching ObjectSpell's per-queue FIFO.
- Framing: a 4-byte big-endian length prefix, `MAX_FRAME_LEN = 64 KiB`, with a sans-IO
  `FrameDecoder` used on both targets.
- `Message::Hello { protocol: 1, imports: [ChannelSpec], exports: [ChannelSpec] }` is sent once by
  each side; then `Message::Signal { channel, route, payload }`. `ChannelSpec` is route names and
  parameter names; types are never compared, because `type_name` differs across crates for the same
  struct. A type mismatch usually surfaces as a decode error, but types that encode alike (`i32` and
  `u32`, `u8` and `i8`, structs of the same shape) decode silently into wrong values, so shared
  types must be kept in step by hand. Exports list only the routes that cross.
- A side that refuses the session sends `Message::Refused(reason)` as its last frame, and the
  peer ends the session with that reason. The reason travels in the stream because a page never
  sees a QUIC close reason, and wtransport sends no WebTransport close capsule.
- Hello rules:
  - A channel one side imports and the other exports must be declared the same way, or the
    session closes with a reason naming both declarations.
  - An import nobody exports is logged.
  - Signals are accepted only on agreed channels.

### Transports

- `Portal::new() -> Portal` on both targets.
- **Native** (`native.rs`):
  - `portal.listen(addr: String)` binds a `wtransport` server, from inside the topology.
  - Its certificate is `Identity::self_signed(["localhost", "127.0.0.1", "::1"])`. With
    `serverCertificateHashes`, browsers check the hash and the validity period (at most 14 days),
    not the host name.
  - It sends keep-alives every 3 s and closes a peer that stays silent for 10 s, such as a killed
    tab. A server that dies is noticed by the browsers the same way.
  - Once bound, the Portal emits `listening(addr, cert_digest)`; a bind failure is
    `closed(reason)`. Serving the page and the digest over HTTP stays in the application (the
    `Web` component, with axum, in the examples).
- **Browser** (`browser.rs`): `portal.dial(url: String, cert_digest: Vec<u8>)`.
  - The connect and stream code comes from `webtransport_ui/src/transport.rs`.
  - JS handles live only inside `spawn_local` futures.
  - It honours `disconnected`, as the sketch's browser topology does disconnect.
  - It has no auto-reconnect.

### Chat demo

- Both sides configure their Portal with a `Web` component, as in the sketch.
- `chat-server`: `Room` (local) listens to the contract `Composer`.
  - It keeps a bounded history.
  - On `Portal.opened` it emits `history_replayed(posts)`. A tab keeps only the first replay it
    receives, so a tab that opens later leaves the open ones as they are.
- `chat-browser` (Yew):
  - `Composer` (local) is fed by the UI through a channel. It makes the channel on `connected`
    and hands the sending end over with a local `ready(drafts)`; a receiving end is not `Clone`,
    so it cannot travel in a signal.
  - `ChatView` listens to the contract `Room`, to `Portal` and to `Composer`. On `ready` it
    renders the page with the drafts sender and the receiving end of its own channel, which it
    then pushes to.

### Errors

- Wiring problems come back from `connect()` as `WiringError`, as today. Stand-ins take part in
  validation.
- Each of these closes **that session** with a reason, logged on the server and reported as
  `Portal.closed(reason)` everywhere:
  - a hello mismatch;
  - an undecodable payload;
  - a signal on a channel that wasn't agreed;
  - an oversized frame.
- A failed `listen` or `dial` is logged and reported as `Portal.closed(reason)`; the topology
  keeps running. A second `listen` or `dial` is ignored and logged.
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

## Repository layout

```
Cargo.toml                workspace; default-members exclude the wasm-only examples
.cargo/config.toml        [target.wasm32-unknown-unknown] rustflags = ["--cfg=web_sys_unstable_apis"]
portalcraft/              lib: wire.rs, registry.rs, handshake.rs, stand_in.rs, hub.rs,
                          session.rs, portal.rs, native.rs, browser.rs
portalcraft-macros/       the contract macro
examples/simple/server/   native: App, Monitor, Web, contract View; Web serves the page + digest
examples/simple/browser/  wasm (Trunk, Yew): View, Dashboard, Web, contract App
examples/chat/server/     native: Room, Web, contract Composer
examples/chat/browser/    wasm (Trunk, Yew): Composer, ChatView, Web, contract Room
```

Dependencies:
- **lib:**
  - `objectspell` (path `../../objectspell-rs/objectspell`, `features = ["serde"]`);
  - `serde`, `postcard` (`alloc`), `tracing`, `tokio` (`sync`, `macros`); erased-serde comes
    through objectspell's `serde` feature;
- **native:** `wtransport 0.7.2`, plus `tokio` (`rt`, `time`);
- **wasm:** `wasm-bindgen`, `wasm-bindgen-futures`, `js-sys`, `web-sys` (WebTransport features as
  in `webtransport_ui/Cargo.toml`).

## Milestones

1. objectspell `portalcraft` branch: `ListenerHandle`.
2. objectspell `portalcraft` branch: the `serde` feature, `EncoderRegistration` and the
   `Serialize` probe.
3. portalcraft workspace and the wire format.
4. Contract registrations and the hello agreement.
5. The contract macro.
6. Stand-ins and the hub.
7. Sessions.
8. The Portal as an objectspell state and the native transport (`listen`), with graceful
   shutdown, plus a scripted wtransport client test.
9. The browser transport (`dial`).
10. The server/browser sketch as examples: the first run in Chrome.
11. The chat demo.
12. README, crate docs, and a pointer from objectspell's `distributed-transports.md` proposal.

## Verification

- **objectspell branch.** All of these succeed:
  - `cargo test --workspace`;
  - `cargo test -p objectspell --features serde`, including a route whose parameter is not
    `Serialize` and stays local;
  - `cargo build -p objectspell --target wasm32-unknown-unknown`;
  - clippy on both targets, with and without the feature.
- **portalcraft, native: `cargo test`.** It covers:
  - framing and codec round trips;
  - hello match and mismatch;
  - contract decoding;
  - a stand-in in a real topology;
  - session demux and fan-out over memory pipes;
  - a real Portal, configured by a receiver written on it, against a scripted wtransport client.
    That test checks `listening`, the hello, signals both ways, a mismatched hello being
    refused, a peer that drops its connection, and a last-moment signal flushed before shutdown.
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
- **2026-10-19:** Max's notes made `main` construct and connect only. The Portal is configured
  by a signal, through a receiver the application writes on it, and the browser's `View` makes
  its own UI channel. The configuration moved from `App`/`View` to a dedicated `Web` component,
  because receivers handle whole channels and hellos compare them. Setters became `listen` and
  `dial`, and the server's digest arrives with `Portal.listening`. Routes with parameters that
  are not `Serialize` stay local. A spike confirmed both new mechanisms: a receiver on a
  library-owned Portal, and the `Serialize` probe expanded across crates.
- **2026-10-25:** a review before implementation. The server now closes a peer that stays silent
  for 10 s, a bad frame refuses the session as the Errors section requires, and the sketch
  listens on 127.0.0.1.
- **2026-11-02:** the review of the browser transport found that a refusal's reason reached only
  the side that refused. A refusing side now sends the reason as its last frame.
- **2026-11-06:** the review of the chat demo found that each replay of the room's bounded
  history cut the open tabs back to 25 posts. A tab now keeps only the first replay it receives.
- **2026-11-09:** the final review found three claims that went further than the code, and the text
  now matches it. A recursive contract type lets a peer exhaust the stack, because postcard has no
  nesting limit. Types that encode alike decode silently. `Hub::shutdown` raises a flag that every
  session watches instead of dropping senders. Two items stay open. On a multi-threaded runtime,
  `disconnected` can reach the Portal ahead of a signal emitted just before `disconnect()`, in a
  narrow race, because objectspell wires the Connector's own receiver first; wiring it last is left
  for merging objectspell's `portalcraft` branch. And before any decision to publish: depth-limited
  decoding, a hello timeout and a cap on sessions, an Origin check, and one export per channel name
  when two compiled-in emitters share one.
- **2026-11-17:** the Portal stops importing on `Connector.disconnecting`, because objectspell now
  emits `disconnected` only once the topology is silent, and a peer that keeps sending would keep
  it from ever falling silent. `Shutdown` stays on `disconnected`, which now runs after everything
  was exported. Emitters are wired with the topology, so the Portal and the stand-ins pass it on
  in `connect_receiver`. Every Connector receiver gains `disconnecting`.
