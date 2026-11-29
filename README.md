# portalcraft

portalcraft links ObjectSpell subsystems, on a server and in browsers, over WebTransport. It is a
lab proof of concept.

## How it reads

This is the sketch in [`examples/simple`](examples/simple), simplified. `App` and `Monitor` live on
the server, `View` and `Dashboard` in the browser. Each side is an ordinary ObjectSpell topology
with its own `Connector`.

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
on `completed`) are plain objectspell.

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

A **contract** declares a component that lives in the other subsystem, with its emitter block
under `#[portalcraft::emitter]` and nothing else, like the server's `View` and the browser's `App`
above; the Portal brings them, so `connect` never lists them.

The **Portal** starts when a receiver written on it says where: make it with `Portal::new()`, and
have that receiver call `listen(addr)` on the server or `dial(url, cert_digest)` in a browser.

## Run the examples

Both need [objectspell-rs](https://github.com/invertedpoint/objectspell-rs) on branch
[`portalcraft`](https://github.com/invertedpoint/objectspell-rs/tree/portalcraft), cloned next to
this repository, because portalcraft depends on it by path. That branch adds what portalcraft relies
on: listeners that run on a browser's event loop, and the optional `serde` feature. You also need
`trunk`, the `wasm32-unknown-unknown` target, and Chrome, where both examples were checked. Run each
example from the repository root.

The Portal listens on `127.0.0.1:4433` (UDP). The server serves the page, and the certificate
digest it pins, on `127.0.0.1:4434`. Both ports must be free. Open the pages at `127.0.0.1`, not
`localhost`: a page dials the host it was loaded from, and in Chrome a dial to `localhost` fails.

**The sketch** is the full version of the code above.

```sh
cd examples/simple/browser && trunk build
cargo run -p simple-server
```

Then open `http://127.0.0.1:4434`. The server prints `Monitor`'s lines and exits after
`completed`. The page shows the update, and its topology disconnects.

**The chat** is a room. `Room` lives on the server and keeps a bounded history. Each tab has a
`Composer` that sends what is typed, and a `ChatView` that renders the page and shows what the
`Room` posts.

```sh
cd examples/chat/browser && trunk build
cargo run -p chat-server
```

Then open `http://127.0.0.1:4434` in two tabs. Each tab sees the other's messages. The room replays
its history when a session opens. A tab keeps only the first replay it receives, so a tab that opens
later leaves the open ones as they are. Stop the server, and within about ten seconds the open tabs
report why the session closed.

## What crosses, and what does not

A signal that leaves the server reaches every connected browser that imports its channel. Browser
signals arrive at the server anonymously: no addressing, no replies. A link is always a browser to
a server. The server's Portal listens and the browser's Portal dials. There are no server-to-server
links and no relaying.

On the wire, a session is one bidirectional stream, opened by the browser. Each frame is a 4-byte
big-endian length followed by a postcard-encoded message of at most 64 KiB. Each side sends one
`Hello` first, then `Signal`s, and `Refused(reason)` last if it refuses the session.

- **The `Portal` channel.** The Portal is a component too, and local components listen to it like
  any other. It emits `opened()` for each session once the peers' hellos agree, and
  `closed(reason)` when that session ends. On the server it also emits
  `listening(addr, cert_digest)` once bound: the address actually bound, and the SHA-256 digest of
  its certificate, which browsers pin. `closed` also reports a session refused before it opened, a
  failed `listen` and a failed `dial`. A receiver handles every route of its channel, which is why
  the sketch's `App` has an empty `listening`. A browser's Portal emits only `opened` and `closed`.
- **No peer, no signal.** A signal emitted while no peer imports its channel is dropped, as with a
  local emitter that has no receivers. That is why `App` speaks on `Portal.opened`, not on
  `Connector.connected`: the server connects before any browser exists.
- **Lifecycle stays local.** `Connector.connected`, `Connector.disconnecting` and
  `Connector.disconnected` never cross.
- **Every session opens with a signature check.** Each side says what it imports (its contracts) and
  what it exports (its local components whose signals can cross). A channel that one side imports
  and the other exports must be declared the same way: the same signals, with the same parameter
  names in the same order. The protocol version must match too. A mismatch closes the session with a
  reason that names both declarations. Types are never compared. A type mismatch usually shows up as
  a decode error, but types that encode alike decode silently into wrong values: `i32` and `u32`,
  `u8` and `i8`, or structs of the same shape. Shared types, such as the chat's `Post`, must be kept
  in step by hand. An import that nobody exports is only logged. A signal is accepted only on an
  agreed channel.
- **A refusal carries its reason.** A side that refuses a session sends its reason as its last
  frame (`Message::Refused`), because a page never sees a QUIC close reason. Both sides then report
  it in `Portal.closed(reason)`.
- **Shutdown is graceful.** On `Connector.disconnecting`, the Portal stops importing: what peers
  send, and its own `Portal.*` signals, are dropped from then on, so a talkative peer cannot keep
  the topology from falling silent. Everything the topology still emits goes out. On
  `Connector.disconnected`, which comes once the topology is silent, each session sends what is
  queued, finishes its stream and closes, so a signal emitted just before `disconnect()`
  (`App.completed` in the sketch) still reaches the peers.
- **Only serialisable signals cross.** portalcraft turns on ObjectSpell's `serde` feature, with
  which every emitter registers an encoder for its signals. A signal crosses only if all its
  parameters are `Serialize`, and a contract's parameters must be `Deserialize`. The others stay
  local, such as `View.ui_ready`, whose parameter is a channel sender. portalcraft leaves them out
  of the hello and logs each one once when the topology starts. A missing `derive(Serialize)`
  therefore shows when a session opens, as a hello mismatch naming the channel, not at compile
  time.

Four errors close a session, and only that session, with a reason: a hello mismatch, an undecodable
payload, a signal on a channel that was not agreed, and an oversized frame. The reason is logged on
the server and reported as `Portal.closed(reason)` on both sides. A failed `listen` or `dial` is
logged and reported as `Portal.closed(reason)` on that side, and the topology keeps running. A
second `listen` or `dial` is ignored and logged. A signal that cannot be encoded or framed is
dropped and logged. Wiring problems come back from `connect()` as `WiringError`, as in any
ObjectSpell topology.

## Limitations

Not in this version:

- Server-to-server links and relaying.
- Session identity, addressing and replies.
- Buffering for late peers.
- Auto-reconnect.
- Backpressure: queues stay unbounded.
- Datagrams.
- Schema evolution and type-level signature checks.
- A nesting limit when decoding: postcard has none, so with a recursive contract type a peer can
  exhaust the stack with one deeply nested payload.
- Custom certificates and authentication beyond certificate-hash pinning.
- Publishing: every crate has `publish = false`.
- Panic recovery: a panic in a browser handler stops the page's whole module.

## Design

Decisions, protocol and history are in
[`docs/design/2026-10-02-portalcraft.md`](docs/design/2026-10-02-portalcraft.md).
