# portalmechanics Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let ObjectSpell subsystems — one on a server, any number in browsers — exchange signals
over WebTransport, where a subsystem declares a component that lives elsewhere by writing only
its emitter block.

**Architecture:** A facade module, `use portalmechanics::objectspell;`, swaps in an `emitter`
macro that also registers an encoder/decoder and a fallback stand-in type. If no struct of the
same name is in scope, the component is remote. A `Portal` value placed in
`Connector::connect((portal, …))` adds itself plus one stand-in component per remote declaration.
The Portal exports local crossing signals to every session that imports them, and the stand-ins
inject decoded signals from the network into the local topology. Sessions speak postcard frames
over one WebTransport bidirectional stream: `wtransport` on the server, the browser's own
WebTransport in wasm.

**Tech Stack:**
- Rust (edition 2024 here; objectspell stays 2021)
- objectspell (local branch `wasm-listeners`)
- syn/quote, serde + postcard, tokio
- `wtransport` 0.7.2 (server); `web-sys` 0.3.106 WebTransport + `wasm-bindgen-futures` (browser)
- Yew 0.22 + Trunk 0.21 (chat demo); axum 0.8 (serving the demos' UI)

**Spec:** `docs/design/2026-10-02-portalmechanics.md` (approved; milestone 0 spike passed).

## Global Constraints

- Lab proof of concept: `publish = false` on every crate; nothing goes to crates.io.
- objectspell is a path dependency, `../../objectspell-rs/objectspell`, and
  `~/lab/objectspell-rs` must be checked out on branch `wasm-listeners` when building.
- The native objectspell build keeps its four dependencies; `wasm-bindgen-futures` is a
  `cfg(target_arch = "wasm32")` dependency only.
- Do **not** change objectspell's macros to emit `::objectspell::` paths; the facade depends on
  the relative `objectspell::` paths.
- Wire constants: `PROTOCOL = 1`, `MAX_FRAME_LEN = 64 * 1024` (4-byte big-endian length prefix).
- Demo ports: WebTransport UDP `4433`; HTTP `127.0.0.1:4434` (serves the UI and `/cert-digest`).
- web-sys WebTransport needs `--cfg=web_sys_unstable_apis` for `wasm32-unknown-unknown`.
- Subsystem crates (examples) depend on `portalmechanics`, not on `objectspell` directly.
- The library never panics on data that came from the network; such data closes the session.
- Inside the `portalmechanics` crate, name the dependency as `::objectspell::…` (the crate root
  also has a module called `objectspell`).
- Prose (README, docs, doc comments) is concise and plain. Never describe anything as "a port
  of" another project.
- Every commit message is a single imperative line (like `Add the wire format`): no body, no
  trailers. The git identity is already set per repo (`signaldetect <signaldetect@gmail.com>`).

## Review Focus

These are the five most likely failure modes that no single feature test would naturally
exercise. Each is pinned by a test in the task named.

1. **A browser tab that vanishes without closing** (killed tab, dropped network). The server must
   end that session, emit `Portal.closed`, and stop sending to it. → Task 7,
   `a_peer_that_vanishes_is_closed_on_the_server`.
2. **An exported signal emitted while no browser is connected.** It must be dropped quietly:
   nothing queued, no panic. → Task 5, `exporting_with_no_sessions_sends_nothing`.
3. **Two browsers, only one importing a channel.** Only that one may receive it. → Task 5,
   `an_export_reaches_only_the_sessions_that_import_it`.
4. **A peer sending a route its channel does not declare** (contract drift between subsystems).
   The session must be refused with a reason naming the route, never a panic. → Task 5,
   `a_route_the_channel_does_not_declare_is_refused`; Task 6,
   `an_undecodable_signal_ends_the_session`.
5. **A frame split across reads, or several frames in one read.** It must be reassembled
   exactly. → Task 2, `decodes_frames_split_across_chunks` and
   `decodes_several_frames_in_one_chunk`.

## File Structure

```
~/lab/objectspell-rs (branch wasm-listeners)
  objectspell/src/listener.rs          NEW  ListenerHandle: spawn on Tokio or the browser loop
  objectspell/src/{lib,any_state,state,connector}.rs   use ListenerHandle
  objectspell-macros/src/lib.rs        generated start_listener type; path comment
  objectspell/Cargo.toml               wasm32-only wasm-bindgen-futures
  objectspell/tests/listener.rs        NEW
  CHANGELOG.md, docs/proposals/distributed-transports.md

~/lab/portalmechanics-rs
  Cargo.toml, .cargo/config.toml, LICENSE, README.md
  portalmechanics/src/
    lib.rs          module list, re-exports, crate docs
    wire.rs         frames, Hello/Envelope/Message, postcard
    registry.rs     ChannelRegistration (inventory), RouteSpec, CodecError, codec helpers
    handshake.rs    agree(ours, theirs) -> Agreement
    objectspell.rs  the facade module
    stand_in.rs     Injector + StandIn (a component fed from outside)
    hub.rs          sessions, export fan-out, inbound delivery, Portal lifecycle signals
    session.rs      one session over in-memory frame pipes (hello, demux)
    portal.rs       Portal (Connectable) + PortalState (AnyState) + listen loop
    native.rs       Portal::listen, wtransport accept loop          cfg(not wasm32)
    browser.rs      Portal::dial, web-sys WebTransport               cfg(wasm32)
    testing.rs      test fixtures (hand-written registrations)       cfg(test)
  portalmechanics/tests/{facade,wiring,native_session}.rs
  portalmechanics-macros/src/lib.rs    the facade `emitter`
  examples/chief, examples/mate, examples/chat-server, examples/chat-browser
```

---

### Task 1: Run objectspell listeners in the browser (objectspell-rs, branch `wasm-listeners`)

**Files:**
- Create: `~/lab/objectspell-rs/objectspell/src/listener.rs`
- Create: `~/lab/objectspell-rs/objectspell/tests/listener.rs`
- Modify: `objectspell/src/lib.rs`, `objectspell/src/any_state.rs:3,12`, `objectspell/src/state.rs:6,155-167`, `objectspell/src/connector.rs:104-117`, `objectspell-macros/src/lib.rs:1-9,292`, `objectspell/Cargo.toml`, `CHANGELOG.md`

**Interfaces:**
- Produces: `objectspell::ListenerHandle` with
  - `pub fn spawn<F: Future<Output = ()> + Send + 'static>(F) -> Self` (native);
  - `pub fn spawn<F: Future<Output = ()> + 'static>(F) -> Self` (wasm32);
  - `pub async fn finished(self)`.
- Produces: `AnyState::start_listener(&self) -> Option<ListenerHandle>`.

- [ ] **Step 1: Branch**

```bash
cd ~/lab/objectspell-rs && git status --short && git switch -c wasm-listeners
```
Expected: clean tree, `Switched to a new branch 'wasm-listeners'`.

- [ ] **Step 2: Write the failing test** — `objectspell/tests/listener.rs`

```rust
//! A started listener can be waited on, however it ends.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use objectspell::ListenerHandle;

#[tokio::test]
async fn finished_resolves_after_the_task_has_run() {
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);

    let handle = ListenerHandle::spawn(async move {
        tokio::task::yield_now().await;
        flag.store(true, Ordering::SeqCst);
    });
    handle.finished().await;

    assert!(ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn finished_resolves_even_if_the_task_panicked() {
    let handle = ListenerHandle::spawn(async { panic!("listener failed") });
    handle.finished().await;
}
```

- [ ] **Step 3: Run it to see it fail**

Run: `cargo test -p objectspell --test listener`
Expected: compile error `no ListenerHandle in the root`.

- [ ] **Step 4: Add `objectspell/src/listener.rs`**

```rust
//! A running listener, on whichever executor this target has.
//!
//! Natively a listener is a Tokio task. In a browser there is no Tokio runtime to spawn onto —
//! nothing can drive one without blocking the page — so the listener goes to the browser's own
//! event loop instead, and a oneshot channel stands in for the join.

use std::future::Future;

/// A listener that has been started. Await [`ListenerHandle::finished`] to learn it has ended.
pub struct ListenerHandle(Inner);

#[cfg(not(target_arch = "wasm32"))]
type Inner = tokio::task::JoinHandle<()>;

#[cfg(target_arch = "wasm32")]
type Inner = tokio::sync::oneshot::Receiver<()>;

impl ListenerHandle {
    /// Start `task` on Tokio.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn spawn<F>(task: F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        Self(tokio::spawn(task))
    }

    /// Start `task` on the browser's event loop.
    #[cfg(target_arch = "wasm32")]
    pub fn spawn<F>(task: F) -> Self
    where
        F: Future<Output = ()> + 'static,
    {
        let (done, finished) = tokio::sync::oneshot::channel();
        wasm_bindgen_futures::spawn_local(async move {
            task.await;
            let _ = done.send(());
        });
        Self(finished)
    }

    /// Resolves once the listener has ended, however it ended.
    pub async fn finished(self) {
        let _ = self.0.await;
    }
}
```

- [ ] **Step 5: Export it** — in `objectspell/src/lib.rs`, after `pub mod emitter;` add

```rust
/// Running a listener on this target's executor.
pub mod listener;
```
and after `pub use emitter::EmitterCore;` add `pub use listener::ListenerHandle;`.

- [ ] **Step 6: Use it everywhere a `JoinHandle` was**

`objectspell/src/any_state.rs`: replace `use tokio::task::JoinHandle;` with
`use crate::listener::ListenerHandle;` and the method with
```rust
    /// Start the signal listening loop.
    async fn start_listener(&self) -> Option<ListenerHandle>;
```

`objectspell/src/state.rs`: replace `use tokio::task::JoinHandle;` with
`use crate::listener::ListenerHandle;`, and in `spawn_listener` change the return type to
`Option<ListenerHandle>` and the spawn to
```rust
        Some(ListenerHandle::spawn(async move {
            Self::listen(rx, dispatchers, is_stopped).await;
        }))
```

`objectspell/src/connector.rs`: replace the final loop with
```rust
        for handle in handles {
            handle.finished().await;
        }
```

`objectspell-macros/src/lib.rs:292`: the generated method becomes
```rust
            async fn start_listener(&self) -> Option<objectspell::ListenerHandle> {
```
and append to the crate docs (after line 7):
```rust
//!
//! Generated code names the runtime crate as `objectspell::…`, never `::objectspell::…`. That
//! is deliberate: a caller can put a module called `objectspell` in scope and the generated code
//! resolves through it (portalmechanics' facade relies on this).
```

`objectspell/Cargo.toml`, after `[dependencies]`:
```toml
[target.'cfg(target_arch = "wasm32")'.dependencies]
wasm-bindgen-futures = "0.4"
```

- [ ] **Step 7: Run the whole suite**

Run: `cargo test --workspace`
Expected: all tests pass, including the two new ones (`finished_resolves_even_if_the_task_panicked` prints a panic message to stderr; that is expected).

- [ ] **Step 8: Build for the browser and lint both targets**

Run:
```bash
cargo build -p objectspell --target wasm32-unknown-unknown
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p objectspell --target wasm32-unknown-unknown -- -D warnings
```
Expected: all three succeed with no warnings.

- [ ] **Step 9: Changelog** — at the top of `CHANGELOG.md`, below the intro paragraph, add

```markdown
## Unreleased

### Changed

- **Listeners run in browsers.** On `wasm32` a listener is spawned onto the browser's event loop
  rather than Tokio. `AnyState::start_listener` now returns `Option<ListenerHandle>`; code that
  implements `AnyState` by hand must follow. Components written with the macros are unaffected.
```

- [ ] **Step 10: Commit**

```bash
git add -A objectspell objectspell-macros CHANGELOG.md
git commit -m "Run listeners on the browser's event loop on wasm32"
```

---

### Task 2: Workspace and the wire format

**Files:**
- Create: `~/lab/portalmechanics-rs/Cargo.toml`, `.cargo/config.toml`, `LICENSE`, `portalmechanics/Cargo.toml`, `portalmechanics/src/lib.rs`, `portalmechanics/src/wire.rs`

**Interfaces:**
- Produces (`portalmechanics::wire`, all `pub`):
  - constants `PROTOCOL: u16 = 1` and `MAX_FRAME_LEN: usize`;
  - `encode_frame(&[u8]) -> Result<Vec<u8>, String>`;
  - `FrameDecoder::default()` and `FrameDecoder::push(&mut self, &[u8]) -> Result<Vec<Vec<u8>>, String>`;
  - structs `ChannelSpec { channel: String, routes: Vec<RouteSig> }`,
    `RouteSig { name: String, params: Vec<String> }`,
    `Hello { protocol: u16, imports: Vec<ChannelSpec>, exports: Vec<ChannelSpec> }` and
    `Envelope { channel: String, route: String, payload: Vec<u8> }`;
  - `enum Message { Hello(Hello), Signal(Envelope) }`, with
    `Message::to_frame(&self) -> Result<Vec<u8>, String>` and
    `Message::from_payload(&[u8]) -> Result<Message, String>`.

- [ ] **Step 1: Workspace files**

`Cargo.toml`:
```toml
[workspace]
resolver = "3"
members = [
    "portalmechanics",
]
default-members = [
    "portalmechanics",
]

[workspace.package]
version = "0.1.0"
edition = "2024"
rust-version = "1.85"
license = "MIT"
authors = ["Max Sukhorukov <signaldetect@gmail.com>"]
publish = false
```

`.cargo/config.toml`:
```toml
[target.wasm32-unknown-unknown]
rustflags = ["--cfg=web_sys_unstable_apis"]
```

`LICENSE`: `cp ~/lab/objectspell-rs/LICENSE LICENSE` (same author, same year).

`portalmechanics/Cargo.toml`:
```toml
[package]
name = "portalmechanics"
description = "Link ObjectSpell subsystems, on a server and in browsers, over WebTransport."
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
authors.workspace = true
publish.workspace = true

[dependencies]
objectspell = { path = "../../objectspell-rs/objectspell" }
serde = { version = "1", features = ["derive"] }
postcard = { version = "1", features = ["alloc"] }
tracing = "0.1"
tokio = { version = "1", features = ["sync"] }
```

`portalmechanics/src/lib.rs`:
```rust
//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

pub mod wire;
```

- [ ] **Step 2: Write the failing tests** — `portalmechanics/src/wire.rs` (tests first; the
  rest of the file follows in Step 4)

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_big_endian_length_prefix() {
        assert_eq!(encode_frame(b"hello").unwrap(), b"\0\0\0\x05hello");
        assert_eq!(encode_frame(b"").unwrap(), b"\0\0\0\0");
    }

    #[test]
    fn decodes_several_frames_in_one_chunk() {
        let mut wire = encode_frame(b"one").unwrap();
        wire.extend(encode_frame(b"").unwrap());
        wire.extend(encode_frame(b"three").unwrap());

        let frames = FrameDecoder::default().push(&wire).unwrap();

        assert_eq!(frames, [b"one".to_vec(), vec![], b"three".to_vec()]);
    }

    #[test]
    fn decodes_frames_split_across_chunks() {
        let mut wire = encode_frame(b"hello").unwrap();
        wire.extend(encode_frame(b"world").unwrap());

        let mut decoder = FrameDecoder::default();
        let mut frames = Vec::new();
        for byte in &wire {
            frames.extend(decoder.push(std::slice::from_ref(byte)).unwrap());
        }

        assert_eq!(frames, [b"hello".to_vec(), b"world".to_vec()]);
    }

    #[test]
    fn rejects_oversized_frames() {
        assert!(encode_frame(&vec![0; MAX_FRAME_LEN + 1]).is_err());
        let header = ((MAX_FRAME_LEN + 1) as u32).to_be_bytes();
        assert!(FrameDecoder::default().push(&header).is_err());
    }

    #[test]
    fn a_message_survives_a_frame() {
        let message = Message::Hello(Hello {
            protocol: PROTOCOL,
            imports: vec![ChannelSpec {
                channel: "Z".into(),
                routes: vec![RouteSig { name: "reacted".into(), params: vec!["status".into()] }],
            }],
            exports: vec![],
        });

        let frame = message.to_frame().unwrap();
        let payloads = FrameDecoder::default().push(&frame).unwrap();

        assert_eq!(payloads.len(), 1);
        assert_eq!(Message::from_payload(&payloads[0]).unwrap(), message);
    }

    #[test]
    fn a_message_too_large_for_one_frame_is_an_error() {
        let message = Message::Signal(Envelope {
            channel: "Z".into(),
            route: "reacted".into(),
            payload: vec![0; MAX_FRAME_LEN],
        });

        assert!(message.to_frame().is_err());
    }

    #[test]
    fn bytes_that_are_not_a_message_are_an_error() {
        assert!(Message::from_payload(&[0xff, 0xff, 0xff]).is_err());
    }
}
```

- [ ] **Step 3: Run them to see them fail**

Run: `cargo test -p portalmechanics wire`
Expected: compile errors (`encode_frame`, `FrameDecoder`, `Message` not found).

- [ ] **Step 4: Implement** — top of `portalmechanics/src/wire.rs`, above the tests

```rust
//! What crosses the wire: length-prefixed frames, each carrying one postcard-encoded message.
//!
//! A session is one bidirectional stream. Each side sends its [`Hello`] first, then any number of
//! [`Envelope`]s.

use serde::{Deserialize, Serialize};

/// The protocol version both sides announce in their hello.
pub const PROTOCOL: u16 = 1;

/// Largest frame payload either side accepts, so a bad length cannot force a huge allocation.
pub const MAX_FRAME_LEN: usize = 64 * 1024;

const HEADER_LEN: usize = 4;

/// A channel as the other side sees it: its routes and their parameter names, never types.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct ChannelSpec {
    /// The component's name.
    pub channel: String,
    /// Its signals, sorted by name.
    pub routes: Vec<RouteSig>,
}

/// One signal's name and parameter names, in declaration order.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct RouteSig {
    /// The signal's name.
    pub name: String,
    /// Its parameter names, in declaration order.
    pub params: Vec<String>,
}

/// What each side says first: the channels it needs from the peer and the ones it offers.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    /// Must equal [`PROTOCOL`] on both sides.
    pub protocol: u16,
    /// Remote components this side listens to.
    pub imports: Vec<ChannelSpec>,
    /// Local components whose signals this side can send.
    pub exports: Vec<ChannelSpec>,
}

/// One signal in transit. The payload is the arguments, postcard-encoded as a tuple.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    /// The emitting component's name.
    pub channel: String,
    /// The signal's name.
    pub route: String,
    /// The arguments, in declaration order.
    pub payload: Vec<u8>,
}

/// Everything a frame can carry.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Sent once by each side, before anything else.
    Hello(Hello),
    /// A signal.
    Signal(Envelope),
}

impl Message {
    /// Encode as one complete frame, length prefix included.
    pub fn to_frame(&self) -> Result<Vec<u8>, String> {
        let payload = postcard::to_allocvec(self).map_err(|error| error.to_string())?;
        encode_frame(&payload)
    }

    /// Decode one frame's payload, the bytes after the length prefix.
    pub fn from_payload(payload: &[u8]) -> Result<Self, String> {
        postcard::from_bytes(payload).map_err(|error| format!("unreadable message: {error}"))
    }
}

/// Encode `payload` as one frame.
pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, String> {
    if payload.len() > MAX_FRAME_LEN {
        return Err(format!(
            "frame of {} bytes exceeds the {MAX_FRAME_LEN}-byte limit",
            payload.len()
        ));
    }
    let mut frame = Vec::with_capacity(HEADER_LEN + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Reassembles frames from stream chunks, which can split or merge frames arbitrarily.
#[derive(Default)]
pub struct FrameDecoder {
    buffer: Vec<u8>,
}

impl FrameDecoder {
    /// Add a chunk and return the payload of every frame it completes.
    pub fn push(&mut self, chunk: &[u8]) -> Result<Vec<Vec<u8>>, String> {
        self.buffer.extend_from_slice(chunk);

        let mut frames = Vec::new();
        let mut start = 0;
        while let Some(header) = self.buffer.get(start..start + HEADER_LEN) {
            let len = u32::from_be_bytes(header.try_into().unwrap()) as usize;
            if len > MAX_FRAME_LEN {
                self.buffer.clear();
                return Err(format!("frame of {len} bytes exceeds the {MAX_FRAME_LEN}-byte limit"));
            }
            let Some(payload) = self.buffer.get(start + HEADER_LEN..start + HEADER_LEN + len) else {
                break;
            };
            frames.push(payload.to_vec());
            start += HEADER_LEN + len;
        }
        self.buffer.drain(..start);
        Ok(frames)
    }
}
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p portalmechanics wire`
Expected: 7 passed. (Make sure `~/lab/objectspell-rs` is on `wasm-listeners`.)

- [ ] **Step 6: Commit**

```bash
cd ~/lab/portalmechanics-rs
git add Cargo.toml Cargo.lock .cargo LICENSE portalmechanics
git commit -m "Add the workspace and the wire format"
```

---

### Task 3: Channel registrations and the hello agreement

**Files:**
- Create: `portalmechanics/src/registry.rs`, `portalmechanics/src/handshake.rs`, `portalmechanics/src/testing.rs`
- Modify: `portalmechanics/src/lib.rs`

**Interfaces:**
- Consumes: `wire::{ChannelSpec, RouteSig, Hello, PROTOCOL}`.
- Produces (`portalmechanics::registry`, `pub`):
  - `RouteSpec { name: &'static str, params: &'static [&'static str] }`;
  - `ChannelRegistration`, with fields:
    - `channel: &'static str`, `routes: &'static [RouteSpec]`;
    - `resolved: fn() -> TypeId`, `fallback: fn() -> TypeId`;
    - `encode: fn(&Signal) -> Result<Vec<u8>, CodecError>`;
    - `decode: fn(&str, &[u8]) -> Result<Signal, CodecError>`;
  - and methods `is_remote(&self) -> bool`, `spec(&self) -> ChannelSpec`;
  - `registrations() -> impl Iterator<Item = &'static ChannelRegistration>`;
  - `CodecError { channel: String, route: String, reason: String }` (it implements `Display`
    and `Error`);
  - helpers for generated code:
    - `argument<T: Any + Clone>(&Signal, &str) -> Result<T, CodecError>`;
    - `encode_args<T: Serialize>(&Signal, &T) -> Result<Vec<u8>, CodecError>`;
    - `decode_args<T: DeserializeOwned>(channel: &str, route: &str, &[u8]) -> Result<T, CodecError>`;
    - `unknown_route(channel: &str, route: &str) -> CodecError`.
- Produces (`crate::handshake`, crate-private):
  - `Agreement { send: BTreeSet<String>, receive: BTreeSet<String>, unmatched: Vec<String> }`;
  - `agree(ours: &Hello, theirs: &Hello) -> Result<Agreement, String>`.
- Produces (`crate::testing`, test-only): statics `PINGER` (remote; routes `pinged(n: u32)` and
  `armed()`) and `BELL` (local; route `rang(times: u32)`), plus
  `spec(channel, &[(route, &[params])]) -> ChannelSpec`.

- [ ] **Step 1: Fixtures** — `portalmechanics/src/testing.rs`

```rust
//! Registrations written by hand, standing in for what the facade emitter generates.

use std::any::TypeId;

use ::objectspell::Signal;

use crate::registry::{
    argument, decode_args, encode_args, unknown_route, ChannelRegistration, RouteSpec,
};
use crate::wire::{ChannelSpec, RouteSig};

struct PingerType;
struct BellType;
struct BellFallback;

/// A remote component: `resolved` and `fallback` are the same type.
pub(crate) static PINGER: ChannelRegistration = ChannelRegistration {
    channel: "Pinger",
    routes: &[
        RouteSpec { name: "pinged", params: &["n"] },
        RouteSpec { name: "armed", params: &[] },
    ],
    resolved: || TypeId::of::<PingerType>(),
    fallback: || TypeId::of::<PingerType>(),
    encode: |signal| match signal.route.as_str() {
        "pinged" => {
            let n: u32 = argument(signal, "n")?;
            encode_args(signal, &(n,))
        }
        "armed" => encode_args(signal, &()),
        _ => Err(unknown_route(&signal.channel, &signal.route)),
    },
    decode: |route, bytes| match route {
        "pinged" => {
            let (n,): (u32,) = decode_args("Pinger", route, bytes)?;
            Ok(Signal::new("Pinger", route).with_param("n", n))
        }
        "armed" => {
            let (): () = decode_args("Pinger", route, bytes)?;
            Ok(Signal::new("Pinger", route))
        }
        _ => Err(unknown_route("Pinger", route)),
    },
};

/// A local component: a struct of its own shadowed the fallback.
pub(crate) static BELL: ChannelRegistration = ChannelRegistration {
    channel: "Bell",
    routes: &[RouteSpec { name: "rang", params: &["times"] }],
    resolved: || TypeId::of::<BellType>(),
    fallback: || TypeId::of::<BellFallback>(),
    encode: |signal| match signal.route.as_str() {
        "rang" => {
            let times: u32 = argument(signal, "times")?;
            encode_args(signal, &(times,))
        }
        _ => Err(unknown_route(&signal.channel, &signal.route)),
    },
    decode: |route, bytes| match route {
        "rang" => {
            let (times,): (u32,) = decode_args("Bell", route, bytes)?;
            Ok(Signal::new("Bell", route).with_param("times", times))
        }
        _ => Err(unknown_route("Bell", route)),
    },
};

/// A channel spec from literals: `spec("Pinger", &[("pinged", &["n"])])`.
pub(crate) fn spec(channel: &str, routes: &[(&str, &[&str])]) -> ChannelSpec {
    ChannelSpec {
        channel: channel.to_string(),
        routes: routes
            .iter()
            .map(|(name, params)| RouteSig {
                name: name.to_string(),
                params: params.iter().map(|param| param.to_string()).collect(),
            })
            .collect(),
    }
}
```

- [ ] **Step 2: Write the failing registry tests** — end of `portalmechanics/src/registry.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{spec, BELL, PINGER};

    #[test]
    fn locality_comes_from_comparing_the_two_types() {
        assert!(PINGER.is_remote());
        assert!(!BELL.is_remote());
    }

    #[test]
    fn the_spec_sorts_routes_and_keeps_parameter_order() {
        assert_eq!(PINGER.spec(), spec("Pinger", &[("armed", &[]), ("pinged", &["n"])]));
    }

    #[test]
    fn a_signal_survives_encoding_and_decoding() {
        let signal = Signal::new("Pinger", "pinged").with_param("n", 7u32);

        let bytes = (PINGER.encode)(&signal).unwrap();
        let back = (PINGER.decode)("pinged", &bytes).unwrap();

        assert_eq!((back.channel.as_str(), back.route.as_str()), ("Pinger", "pinged"));
        assert_eq!(back.param::<u32>("n"), Some(7));
    }

    #[test]
    fn an_argument_of_another_type_is_an_error_not_a_panic() {
        let signal = Signal::new("Pinger", "pinged").with_param("n", "seven".to_string());

        let error = (PINGER.encode)(&signal).unwrap_err();

        assert_eq!((error.channel.as_str(), error.route.as_str()), ("Pinger", "pinged"));
        assert!(error.reason.contains("`n`"), "{error}");
    }

    #[test]
    fn bytes_that_do_not_decode_are_an_error() {
        assert!((PINGER.decode)("pinged", &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).is_err());
    }

    #[test]
    fn an_undeclared_route_is_an_error() {
        let error = (PINGER.decode)("vanished", &[]).unwrap_err();
        assert_eq!(error.to_string(), "Pinger.vanished: not a signal this channel declares");
    }
}
```

- [ ] **Step 3: Write the failing handshake tests** — end of `portalmechanics/src/handshake.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::spec;
    use crate::wire::PROTOCOL;

    fn hello(imports: Vec<ChannelSpec>, exports: Vec<ChannelSpec>) -> Hello {
        Hello { protocol: PROTOCOL, imports, exports }
    }

    fn pinger(param: &str) -> ChannelSpec {
        spec("Pinger", &[("pinged", &[param])])
    }

    fn bell() -> ChannelSpec {
        spec("Bell", &[("rang", &["times"])])
    }

    #[test]
    fn matching_declarations_agree_on_both_directions() {
        let ours = hello(vec![pinger("n")], vec![bell()]);
        let theirs = hello(vec![bell()], vec![pinger("n")]);

        let agreement = agree(&ours, &theirs).unwrap();

        assert_eq!(agreement.send, BTreeSet::from(["Bell".to_string()]));
        assert_eq!(agreement.receive, BTreeSet::from(["Pinger".to_string()]));
        assert!(agreement.unmatched.is_empty());
    }

    #[test]
    fn a_channel_declared_differently_is_refused_with_both_sides_named() {
        let ours = hello(vec![pinger("n")], vec![]);
        let theirs = hello(vec![], vec![pinger("count")]);

        let reason = agree(&ours, &theirs).unwrap_err();

        assert_eq!(
            reason,
            "channel Pinger is declared differently: pinged(n) here, pinged(count) there"
        );
    }

    #[test]
    fn an_import_nobody_exports_is_unmatched_not_refused() {
        let ours = hello(vec![pinger("n")], vec![]);
        let theirs = hello(vec![], vec![]);

        let agreement = agree(&ours, &theirs).unwrap();

        assert_eq!(agreement.unmatched, ["Pinger"]);
        assert!(agreement.receive.is_empty());
    }

    #[test]
    fn a_channel_they_import_but_we_do_not_export_is_ignored() {
        let ours = hello(vec![], vec![]);
        let theirs = hello(vec![bell()], vec![]);

        assert!(agree(&ours, &theirs).unwrap().send.is_empty());
    }

    #[test]
    fn different_protocols_are_refused() {
        let ours = hello(vec![], vec![]);
        let theirs = Hello { protocol: PROTOCOL + 1, ..hello(vec![], vec![]) };

        assert_eq!(agree(&ours, &theirs).unwrap_err(), "protocol 1 here, 2 there");
    }
}
```

- [ ] **Step 4: Wire the modules in and see the tests fail** — `portalmechanics/src/lib.rs`

```rust
//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

mod handshake;
pub mod registry;
#[cfg(test)]
mod testing;
pub mod wire;
```

Run: `cargo test -p portalmechanics`
Expected: compile errors (`ChannelRegistration`, `agree` not found).

- [ ] **Step 5: Implement `registry.rs`** (above its tests)

```rust
//! What every facade emitter compiled into this binary declares, and how to encode its signals.

use std::any::{Any, TypeId};
use std::fmt;

use ::objectspell::Signal;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::wire::{ChannelSpec, RouteSig};

/// One signal: its name and parameter names, in declaration order.
pub struct RouteSpec {
    /// The signal's name.
    pub name: &'static str,
    /// Its parameter names.
    pub params: &'static [&'static str],
}

/// Submitted by each facade emitter.
///
/// `resolved` is the type the component's name resolves to where the emitter is declared;
/// `fallback` is the stand-in the emitter generated. They are the same type exactly when no
/// component of that name is defined there, which is what makes the component remote.
pub struct ChannelRegistration {
    /// The component's name.
    pub channel: &'static str,
    /// Its signals, in declaration order.
    pub routes: &'static [RouteSpec],
    /// The type the component's name resolves to.
    pub resolved: fn() -> TypeId,
    /// The generated stand-in type.
    pub fallback: fn() -> TypeId,
    /// A signal of this channel, to bytes.
    pub encode: fn(&Signal) -> Result<Vec<u8>, CodecError>,
    /// Bytes for one route, back to a signal.
    pub decode: fn(&str, &[u8]) -> Result<Signal, CodecError>,
}

::objectspell::inventory::collect!(ChannelRegistration);

impl ChannelRegistration {
    /// True when the component lives in another subsystem.
    pub fn is_remote(&self) -> bool {
        (self.resolved)() == (self.fallback)()
    }

    /// The channel as a peer sees it, routes sorted by name.
    pub fn spec(&self) -> ChannelSpec {
        let mut routes: Vec<RouteSig> = self
            .routes
            .iter()
            .map(|route| RouteSig {
                name: route.name.to_string(),
                params: route.params.iter().map(|param| param.to_string()).collect(),
            })
            .collect();
        routes.sort_by(|a, b| a.name.cmp(&b.name));

        ChannelSpec { channel: self.channel.to_string(), routes }
    }
}

/// Every facade emitter compiled into this binary.
pub fn registrations() -> impl Iterator<Item = &'static ChannelRegistration> {
    ::objectspell::inventory::iter::<ChannelRegistration>.into_iter()
}

/// A signal that could not be encoded or decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecError {
    /// The channel it was on.
    pub channel: String,
    /// The signal's name.
    pub route: String,
    /// What went wrong.
    pub reason: String,
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}: {}", self.channel, self.route, self.reason)
    }
}

impl std::error::Error for CodecError {}

fn codec_error(channel: &str, route: &str, reason: String) -> CodecError {
    CodecError { channel: channel.to_string(), route: route.to_string(), reason }
}

/// Read one argument for encoding. A missing or differently typed argument is an error.
pub fn argument<T: Any + Clone>(signal: &Signal, name: &str) -> Result<T, CodecError> {
    signal.param::<T>(name).ok_or_else(|| {
        codec_error(
            &signal.channel,
            &signal.route,
            format!("no argument `{name}` of type `{}`", std::any::type_name::<T>()),
        )
    })
}

/// Encode a signal's arguments, given as a tuple in declaration order.
pub fn encode_args<T: Serialize>(signal: &Signal, args: &T) -> Result<Vec<u8>, CodecError> {
    postcard::to_allocvec(args)
        .map_err(|error| codec_error(&signal.channel, &signal.route, error.to_string()))
}

/// Decode a signal's arguments into a tuple in declaration order.
pub fn decode_args<T: DeserializeOwned>(
    channel: &str,
    route: &str,
    bytes: &[u8],
) -> Result<T, CodecError> {
    postcard::from_bytes(bytes).map_err(|error| codec_error(channel, route, error.to_string()))
}

/// The error for a route the channel does not declare.
pub fn unknown_route(channel: &str, route: &str) -> CodecError {
    codec_error(channel, route, "not a signal this channel declares".to_string())
}
```

- [ ] **Step 6: Implement `handshake.rs`** (above its tests)

```rust
//! Comparing two hellos: what each side may send, and whether their declarations agree.

use std::collections::BTreeSet;

use crate::wire::{ChannelSpec, Hello};

/// What two peers agreed on.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Agreement {
    /// Channels this side exports and the peer imports.
    pub(crate) send: BTreeSet<String>,
    /// Channels this side imports and the peer exports.
    pub(crate) receive: BTreeSet<String>,
    /// Channels this side imports that the peer does not export.
    pub(crate) unmatched: Vec<String>,
}

/// Compare hellos. A channel both sides declare must be declared the same way.
pub(crate) fn agree(ours: &Hello, theirs: &Hello) -> Result<Agreement, String> {
    if ours.protocol != theirs.protocol {
        return Err(format!("protocol {} here, {} there", ours.protocol, theirs.protocol));
    }

    let mut send = BTreeSet::new();
    for wanted in &theirs.imports {
        if let Some(offered) = find(&ours.exports, &wanted.channel) {
            same(offered, wanted)?;
            send.insert(wanted.channel.clone());
        }
    }

    let mut receive = BTreeSet::new();
    let mut unmatched = Vec::new();
    for wanted in &ours.imports {
        match find(&theirs.exports, &wanted.channel) {
            Some(offered) => {
                same(wanted, offered)?;
                receive.insert(wanted.channel.clone());
            }
            None => unmatched.push(wanted.channel.clone()),
        }
    }

    Ok(Agreement { send, receive, unmatched })
}

fn find<'a>(specs: &'a [ChannelSpec], channel: &str) -> Option<&'a ChannelSpec> {
    specs.iter().find(|spec| spec.channel == channel)
}

/// `here` is this side's declaration, `there` the peer's.
fn same(here: &ChannelSpec, there: &ChannelSpec) -> Result<(), String> {
    if here == there {
        return Ok(());
    }
    Err(format!(
        "channel {} is declared differently: {} here, {} there",
        here.channel,
        describe(here),
        describe(there)
    ))
}

fn describe(spec: &ChannelSpec) -> String {
    spec.routes
        .iter()
        .map(|route| format!("{}({})", route.name, route.params.join(", ")))
        .collect::<Vec<_>>()
        .join(", ")
}
```

- [ ] **Step 7: Run the tests**

Run: `cargo test -p portalmechanics`
Expected: all pass (7 wire + 6 registry + 5 handshake). Warnings that `agree` and `Agreement`
are unused are expected until Task 6.

- [ ] **Step 8: Commit**

```bash
git add portalmechanics
git commit -m "Add channel registrations and the hello agreement"
```

---

### Task 4: The facade and its emitter macro

**Files:**
- Create: `portalmechanics-macros/Cargo.toml`, `portalmechanics-macros/src/lib.rs`, `portalmechanics/src/objectspell.rs`, `portalmechanics/tests/facade.rs`
- Modify: `Cargo.toml` (members), `portalmechanics/Cargo.toml`, `portalmechanics/src/lib.rs`

**Interfaces:**
- Consumes: everything `pub` in `registry` (Task 3).
- Produces: `portalmechanics::objectspell`, which contains:
  - all of `::objectspell::*`;
  - `emitter`, the facade macro;
  - `#[doc(hidden)] __plain_emitter`, which is objectspell's emitter;
  - `#[doc(hidden)] __portal::{argument, decode_args, encode_args, unknown_route, ChannelRegistration, CodecError, RouteSpec}`.
- Produces: for a trait `Z`, a hidden module `__portal_Z` holding `pub struct Z { pub emitter_core }`, glob-imported next to the trait.

- [ ] **Step 1: Write the failing test** — `portalmechanics/tests/facade.rs`

```rust
//! One declaration, local or remote depending on whether the component is defined next to it.

use portalmechanics::objectspell::Signal;
use portalmechanics::registry::{registrations, ChannelRegistration};
use portalmechanics::wire::{ChannelSpec, RouteSig};

mod x {
    //! x -- remote component
    use portalmechanics::objectspell;

    #[objectspell::emitter]
    pub trait X {
        async fn something_happened(message: String);
    }
}

mod z {
    //! z -- local component
    use portalmechanics::objectspell;

    #[objectspell::emitter]
    pub trait Z {
        async fn reacted(status: String);
        async fn reset();
    }

    #[objectspell::state]
    pub struct Z {}

    #[objectspell::receiver]
    impl X for Z {
        async fn something_happened(&self, message: String) {
            self.reacted(format!("got {message}")).await;
        }
    }
}

fn registration(channel: &str) -> &'static ChannelRegistration {
    registrations()
        .find(|registration| registration.channel == channel)
        .unwrap_or_else(|| panic!("{channel} is not registered"))
}

#[test]
fn a_component_defined_next_to_its_emitter_is_local() {
    assert!(!registration("Z").is_remote());
}

#[test]
fn an_emitter_with_no_component_is_remote() {
    assert!(registration("X").is_remote());
}

#[test]
fn the_spec_lists_routes_by_name_with_their_parameters() {
    assert_eq!(
        registration("Z").spec(),
        ChannelSpec {
            channel: "Z".into(),
            routes: vec![
                RouteSig { name: "reacted".into(), params: vec!["status".into()] },
                RouteSig { name: "reset".into(), params: vec![] },
            ],
        }
    );
}

#[test]
fn a_signal_survives_encoding_and_decoding() {
    let z = registration("Z");
    let signal = Signal::new("Z", "reacted").with_param("status", "ok".to_string());

    let back = (z.decode)("reacted", &(z.encode)(&signal).unwrap()).unwrap();

    assert_eq!((back.channel.as_str(), back.route.as_str()), ("Z", "reacted"));
    assert_eq!(back.param::<String>("status"), Some("ok".to_string()));
}

#[test]
fn a_signal_without_arguments_round_trips() {
    let z = registration("Z");

    let back = (z.decode)("reset", &(z.encode)(&Signal::new("Z", "reset")).unwrap()).unwrap();

    assert_eq!(back.route, "reset");
}

#[test]
fn an_argument_of_the_wrong_type_is_an_error_not_a_panic() {
    let signal = Signal::new("Z", "reacted").with_param("status", 7u32);

    let error = (registration("Z").encode)(&signal).unwrap_err();

    assert!(error.reason.contains("`status`"), "{error}");
}

#[test]
fn an_undeclared_route_is_an_error() {
    assert!((registration("X").decode)("vanished", &[]).is_err());
}
```

- [ ] **Step 2: Run it to see it fail**

Run: `cargo test -p portalmechanics --test facade`
Expected: compile error `could not find objectspell in portalmechanics`.

- [ ] **Step 3: The macro crate** — `portalmechanics-macros/Cargo.toml`

```toml
[package]
name = "portalmechanics-macros"
description = "The facade emitter behind portalmechanics::objectspell. Use portalmechanics instead."
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
authors.workspace = true
publish.workspace = true

[lib]
proc-macro = true

[dependencies]
syn = { version = "2", features = ["full"] }
quote = "1"
proc-macro2 = "1"
```

Add `"portalmechanics-macros"` to both `members` and `default-members` in the root
`Cargo.toml`, and to `portalmechanics/Cargo.toml` `[dependencies]`:
```toml
portalmechanics-macros = { path = "../portalmechanics-macros" }
```

- [ ] **Step 4: The macro** — `portalmechanics-macros/src/lib.rs`

```rust
//! The facade `emitter` behind `portalmechanics::objectspell`.
//!
//! Use it through `use portalmechanics::objectspell;` and `#[objectspell::emitter]`. The
//! generated code names `objectspell::…`, so it only resolves where that `use` is in scope.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use syn::{parse_macro_input, FnArg, ItemTrait, Pat, TraitItem};

/// The name a parameter travels under: leading underscores dropped, as objectspell does.
fn wire_name(ident: &syn::Ident) -> String {
    ident.to_string().trim_start_matches('_').to_string()
}

/// objectspell's emitter, plus what lets the component live in another subsystem.
///
/// Generates, next to objectspell's usual senders:
/// - a stand-in struct, glob-imported, so that a component defined in this module shadows it;
/// - a `ChannelRegistration` with the channel's routes and its encoder and decoder.
#[proc_macro_attribute]
pub fn emitter(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let block = parse_macro_input!(item as ItemTrait);
    let name = &block.ident;
    let vis = &block.vis;
    let channel = name.to_string();
    let fallback = format_ident!("__portal_{}", name);

    let mut specs = Vec::new();
    let mut encode_arms = Vec::new();
    let mut decode_arms = Vec::new();

    for item in &block.items {
        let TraitItem::Fn(method) = item else {
            return syn::Error::new_spanned(
                item,
                "an emitter declares signals only: `async fn name(param: Type);`",
            )
            .to_compile_error()
            .into();
        };

        let route = method.sig.ident.to_string();
        let mut idents = Vec::new();
        let mut names = Vec::new();
        let mut types = Vec::new();

        for input in &method.sig.inputs {
            let FnArg::Typed(typed) = input else {
                return syn::Error::new_spanned(input, "a signal declaration takes no `self`")
                    .to_compile_error()
                    .into();
            };
            let Pat::Ident(pat) = &*typed.pat else {
                return syn::Error::new_spanned(&typed.pat, "a signal parameter must be a name")
                    .to_compile_error()
                    .into();
            };
            idents.push(pat.ident.clone());
            names.push(wire_name(&pat.ident));
            types.push((*typed.ty).clone());
        }

        specs.push(quote! {
            objectspell::__portal::RouteSpec { name: #route, params: &[#(#names),*] }
        });

        encode_arms.push(quote! {
            #route => {
                #(let #idents: #types = objectspell::__portal::argument(signal, #names)?;)*
                objectspell::__portal::encode_args(signal, &(#(#idents,)*))
            }
        });

        decode_arms.push(quote! {
            #route => {
                let (#(#idents,)*): (#(#types,)*) =
                    objectspell::__portal::decode_args(#channel, route, bytes)?;
                Ok(objectspell::Signal::new(#channel, route) #(.with_param(#names, #idents))*)
            }
        });
    }

    quote! {
        // `allow(dead_code)` lands on objectspell's generated `impl`: a remote component's
        // senders exist only so the declaration compiles, and are never called.
        #[objectspell::__plain_emitter]
        #[allow(dead_code)]
        #block

        #[doc(hidden)]
        #[allow(non_snake_case, dead_code)]
        #vis mod #fallback {
            /// Stands for the component when it lives in another subsystem.
            pub struct #name {
                pub emitter_core: super::objectspell::EmitterCore,
            }
        }

        // A component defined in this module shadows this glob import, so the name means the
        // local component when there is one and the stand-in when there is not.
        #[doc(hidden)]
        #[allow(unused_imports)]
        #vis use self::#fallback::*;

        objectspell::inventory::submit! {
            objectspell::__portal::ChannelRegistration {
                channel: #channel,
                routes: &[#(#specs),*],
                resolved: || ::core::any::TypeId::of::<#name>(),
                fallback: || ::core::any::TypeId::of::<#fallback::#name>(),
                encode: |signal| match signal.route.as_str() {
                    #(#encode_arms)*
                    _ => Err(objectspell::__portal::unknown_route(&signal.channel, &signal.route)),
                },
                decode: |route, bytes| {
                    let _ = &bytes;
                    match route {
                        #(#decode_arms)*
                        _ => Err(objectspell::__portal::unknown_route(#channel, route)),
                    }
                },
            }
        }
    }
    .into()
}
```

- [ ] **Step 5: The facade module** — `portalmechanics/src/objectspell.rs`

```rust
//! ObjectSpell, with an emitter whose component may live in another subsystem.
//!
//! Write `use portalmechanics::objectspell;` at the top of a component's file. From then on
//! `#[objectspell::emitter]`, `#[objectspell::state]` and `#[objectspell::receiver]` work as
//! they always do, with one difference: an emitter written with no component of the same name
//! next to it declares a **remote** component — one that lives in another subsystem and whose
//! signals arrive through the [`Portal`](crate::Portal).
//!
//! Every parameter of an emitter declared here must be `Serialize + DeserializeOwned`, because
//! its signals may cross the network. Files that use plain `objectspell` are unaffected.

pub use ::objectspell::*;

pub use portalmechanics_macros::emitter;

#[doc(hidden)]
pub use ::objectspell::emitter as __plain_emitter;

#[doc(hidden)]
pub mod __portal {
    pub use crate::registry::{
        argument, decode_args, encode_args, unknown_route, ChannelRegistration, CodecError,
        RouteSpec,
    };
}
```

In `portalmechanics/src/lib.rs` add `pub mod objectspell;` (keep modules alphabetical).

- [ ] **Step 6: Run the tests**

Run: `cargo test -p portalmechanics`
Expected: all pass, including 7 in `facade`, with no warnings from `tests/facade.rs`.

- [ ] **Step 7: Lint**

Run: `cargo clippy --all-targets`
Expected: no warnings except the expected unused `handshake` items.

- [ ] **Step 8: Commit**

```bash
git add Cargo.toml Cargo.lock portalmechanics portalmechanics-macros
git commit -m "Add the facade and its emitter macro"
```

---

### Task 5: Stand-ins and the hub

**Files:**
- Create: `portalmechanics/src/stand_in.rs`, `portalmechanics/src/hub.rs`
- Modify: `portalmechanics/src/lib.rs`, `portalmechanics/src/testing.rs`, `portalmechanics/Cargo.toml`

**Interfaces:**
- Consumes: `registry::ChannelRegistration`, `wire::{Hello, Envelope, Message, PROTOCOL}`, and
  the `testing::{PINGER, BELL}` fixtures.
- Produces (`crate::stand_in`):
  - `Injector`: `Clone`, with `new(&'static str)`, `emit(&self, Signal)` and
    `connect(&self, UnboundedSender<Signal>)`;
  - `StandIn`: `new(&'static ChannelRegistration, Injector)`; it implements `AnyState`.
- Produces (`crate::hub`):
  - constants `PORTAL = "Portal"` and `PORTAL_ROUTES = &["closed", "opened"]`;
  - `Hub` (`Clone`), with:
    - `new(local: Vec<&'static ChannelRegistration>, remote: Vec<(&'static ChannelRegistration, Injector)>, portal: Injector)`;
    - `hello(&self) -> &Hello`;
    - `open(&self, sends: BTreeSet<String>, outbound: UnboundedSender<Vec<u8>>) -> u64`;
    - `close(&self, id: u64, reason: &str)`, `fail(&self, reason: &str)`;
    - `sessions(&self) -> usize`;
    - `export(&self, &Signal)`;
    - `deliver(&self, Envelope, receive: &BTreeSet<String>) -> Result<(), String>`.
- Produces (`crate::testing`): `receiver_of(&Injector) -> UnboundedReceiver<Signal>`.

- [ ] **Step 1: Dev-dependencies** — `portalmechanics/Cargo.toml`

```toml
[dev-dependencies]
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
```

- [ ] **Step 2: Test helper** — append to `portalmechanics/src/testing.rs`

```rust
/// A receiver wired to `injector`, as the Connector would wire one.
pub(crate) fn receiver_of(
    injector: &crate::stand_in::Injector,
) -> tokio::sync::mpsc::UnboundedReceiver<Signal> {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    injector.connect(sender);
    receiver
}
```

- [ ] **Step 3: Write the failing stand-in tests** — end of `portalmechanics/src/stand_in.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{receiver_of, PINGER};

    #[tokio::test]
    async fn a_stand_in_emits_under_its_channel_with_its_routes() {
        let stand_in = StandIn::new(&PINGER, Injector::new("Pinger"));

        assert_eq!(stand_in.emitter_name().await, "Pinger");
        assert_eq!(stand_in.emitter_routes().await, ["pinged", "armed"]);
        assert!(stand_in.sender().await.is_none());
        assert!(stand_in.declared_routes().await.is_empty());
        assert!(stand_in.start_listener().await.is_none());
    }

    #[tokio::test]
    async fn what_is_injected_reaches_every_wired_receiver() {
        let injector = Injector::new("Pinger");
        let stand_in = StandIn::new(&PINGER, injector.clone());
        let (sender, mut wired) = tokio::sync::mpsc::unbounded_channel();
        stand_in.connect_receiver(sender).await;
        let mut also = receiver_of(&injector);

        injector.emit(Signal::new("Pinger", "armed"));

        assert_eq!(wired.recv().await.unwrap().route, "armed");
        assert_eq!(also.recv().await.unwrap().route, "armed");
    }
}
```

- [ ] **Step 4: Write the failing hub tests** — end of `portalmechanics/src/hub.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{receiver_of, BELL, PINGER};
    use crate::wire::FrameDecoder;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    struct Fixture {
        hub: Hub,
        pinger: Injector,
        portal: Injector,
    }

    fn fixture() -> Fixture {
        let pinger = Injector::new("Pinger");
        let portal = Injector::new(PORTAL);
        let hub = Hub::new(vec![&BELL], vec![(&PINGER, pinger.clone())], portal.clone());
        Fixture { hub, pinger, portal }
    }

    fn channels(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn message(frame: &[u8]) -> Message {
        let payloads = FrameDecoder::default().push(frame).unwrap();
        assert_eq!(payloads.len(), 1);
        Message::from_payload(&payloads[0]).unwrap()
    }

    fn rang(times: u32) -> Signal {
        Signal::new("Bell", "rang").with_param("times", times)
    }

    fn open(hub: &Hub, sends: &[&str]) -> (u64, UnboundedReceiver<Vec<u8>>) {
        let (outbound, frames) = unbounded_channel();
        (hub.open(channels(sends), outbound), frames)
    }

    #[test]
    fn the_hello_imports_remote_channels_and_exports_local_ones() {
        let hello = fixture().hub.hello().clone();

        assert_eq!(hello.protocol, PROTOCOL);
        assert_eq!(hello.imports, [PINGER.spec()]);
        assert_eq!(hello.exports, [BELL.spec()]);
    }

    #[test]
    fn exporting_with_no_sessions_sends_nothing() {
        fixture().hub.export(&rang(1));
    }

    #[test]
    fn an_export_reaches_only_the_sessions_that_import_it() {
        let Fixture { hub, .. } = fixture();
        let (_, mut importer) = open(&hub, &["Bell"]);
        let (_, mut other) = open(&hub, &[]);

        hub.export(&rang(2));

        let Message::Signal(envelope) = message(&importer.try_recv().unwrap()) else {
            panic!("expected a signal");
        };
        assert_eq!((envelope.channel.as_str(), envelope.route.as_str()), ("Bell", "rang"));
        assert_eq!((BELL.decode)("rang", &envelope.payload).unwrap().param::<u32>("times"), Some(2));
        assert!(other.try_recv().is_err());
    }

    #[test]
    fn a_channel_that_is_not_exported_is_not_sent() {
        let Fixture { hub, .. } = fixture();
        let (_, mut frames) = open(&hub, &["Bell"]);

        hub.export(&Signal::new("Pinger", "armed"));

        assert!(frames.try_recv().is_err());
    }

    #[test]
    fn an_export_that_cannot_be_encoded_is_dropped_not_a_panic() {
        let Fixture { hub, .. } = fixture();
        let (_, mut frames) = open(&hub, &["Bell"]);

        hub.export(&Signal::new("Bell", "rang").with_param("times", "twice".to_string()));

        assert!(frames.try_recv().is_err());
    }

    #[test]
    fn opening_and_closing_a_session_is_reported_on_the_portal_channel() {
        let Fixture { hub, portal, .. } = fixture();
        let mut lifecycle = receiver_of(&portal);

        let (id, _frames) = open(&hub, &[]);
        assert_eq!(hub.sessions(), 1);
        hub.close(id, "gone");
        hub.close(id, "gone again");

        assert_eq!(lifecycle.try_recv().unwrap().route, "opened");
        let closed = lifecycle.try_recv().unwrap();
        assert_eq!(closed.route, "closed");
        assert_eq!(closed.param::<String>("reason"), Some("gone".to_string()));
        assert!(lifecycle.try_recv().is_err(), "a session closes once");
        assert_eq!(hub.sessions(), 0);
    }

    #[test]
    fn a_failure_before_any_session_is_reported_as_closed() {
        let Fixture { hub, portal, .. } = fixture();
        let mut lifecycle = receiver_of(&portal);

        hub.fail("unreachable");

        assert_eq!(
            lifecycle.try_recv().unwrap().param::<String>("reason"),
            Some("unreachable".to_string())
        );
    }

    #[test]
    fn a_delivered_signal_reaches_the_stand_in_typed() {
        let Fixture { hub, pinger, .. } = fixture();
        let mut wired = receiver_of(&pinger);
        let payload = (PINGER.encode)(&Signal::new("Pinger", "pinged").with_param("n", 9u32)).unwrap();

        hub.deliver(
            Envelope { channel: "Pinger".into(), route: "pinged".into(), payload },
            &channels(&["Pinger"]),
        )
        .unwrap();

        assert_eq!(wired.try_recv().unwrap().param::<u32>("n"), Some(9));
    }

    #[test]
    fn a_channel_this_side_did_not_agree_to_receive_is_refused() {
        let reason = fixture()
            .hub
            .deliver(
                Envelope { channel: "Pinger".into(), route: "armed".into(), payload: vec![] },
                &channels(&[]),
            )
            .unwrap_err();

        assert_eq!(reason, "the peer sent Pinger.armed, but this side does not import Pinger");
    }

    #[test]
    fn a_route_the_channel_does_not_declare_is_refused() {
        let reason = fixture()
            .hub
            .deliver(
                Envelope { channel: "Pinger".into(), route: "vanished".into(), payload: vec![] },
                &channels(&["Pinger"]),
            )
            .unwrap_err();

        assert_eq!(reason, "Pinger.vanished: not a signal this channel declares");
    }
}
```

- [ ] **Step 5: Wire modules in and see the tests fail**

`portalmechanics/src/lib.rs` gains `mod hub;` and `mod stand_in;`.
Run: `cargo test -p portalmechanics`
Expected: compile errors (`Injector`, `Hub` not found).

- [ ] **Step 6: Implement `stand_in.rs`** (above its tests)

```rust
//! Components whose signals come from outside the topology.
//!
//! An ObjectSpell component normally emits from inside its own handlers. A stand-in has no
//! handlers: its emitter is shared with the network, which calls [`Injector::emit`] for each
//! signal that arrives. To the Connector it is an ordinary component that sends and never
//! listens, so wiring and validation treat it like any other.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ::objectspell::{AnyState, EmitterCore, ListenerHandle, Signal};
use tokio::sync::mpsc::UnboundedSender;

use crate::registry::ChannelRegistration;

/// A shared emitter: whoever holds one can emit on its channel.
#[derive(Clone)]
pub(crate) struct Injector {
    channel: &'static str,
    emitter: Arc<Mutex<EmitterCore>>,
}

impl Injector {
    pub(crate) fn new(channel: &'static str) -> Self {
        Self { channel, emitter: Arc::new(Mutex::new(EmitterCore::new(channel))) }
    }

    pub(crate) fn channel(&self) -> &'static str {
        self.channel
    }

    /// Send `signal` to every receiver wired to this channel.
    pub(crate) fn emit(&self, signal: Signal) {
        self.lock().broadcast(signal);
    }

    pub(crate) fn connect(&self, receiver: UnboundedSender<Signal>) {
        self.lock().connect(receiver);
    }

    fn lock(&self) -> MutexGuard<'_, EmitterCore> {
        self.emitter.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A remote component, as this subsystem sees it.
pub(crate) struct StandIn {
    injector: Injector,
    routes: Vec<&'static str>,
}

impl StandIn {
    pub(crate) fn new(registration: &'static ChannelRegistration, injector: Injector) -> Self {
        let routes = registration.routes.iter().map(|route| route.name).collect();
        Self { injector, routes }
    }
}

#[::objectspell::async_trait]
impl AnyState for StandIn {
    async fn start_listener(&self) -> Option<ListenerHandle> {
        None
    }

    async fn sender(&self) -> Option<UnboundedSender<Signal>> {
        None
    }

    async fn channels(&self) -> Vec<String> {
        Vec::new()
    }

    async fn emitter_name(&self) -> String {
        self.injector.channel().to_string()
    }

    async fn emitter_routes(&self) -> Vec<&'static str> {
        self.routes.clone()
    }

    async fn declared_routes(&self) -> HashMap<String, BTreeSet<String>> {
        HashMap::new()
    }

    async fn broadcast(&self, signal: Signal) {
        self.injector.emit(signal);
    }

    async fn connect_receiver(&self, sender: UnboundedSender<Signal>) {
        self.injector.connect(sender);
    }
}
```

- [ ] **Step 7: Implement `hub.rs`** (above its tests)

```rust
//! What every session of one Portal shares: who is connected, what each one imports, and
//! where arriving signals go.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use ::objectspell::Signal;
use tokio::sync::mpsc::UnboundedSender;

use crate::registry::ChannelRegistration;
use crate::stand_in::Injector;
use crate::wire::{ChannelSpec, Envelope, Hello, Message, PROTOCOL};

/// The Portal's own channel: session lifecycle, local to each subsystem.
pub(crate) const PORTAL: &str = "Portal";

/// Its routes: `opened()` and `closed(reason: String)`.
pub(crate) const PORTAL_ROUTES: &[&str] = &["closed", "opened"];

#[derive(Clone)]
pub(crate) struct Hub {
    shared: Arc<Shared>,
}

struct Shared {
    hello: Hello,
    local: HashMap<&'static str, &'static ChannelRegistration>,
    remote: HashMap<&'static str, (&'static ChannelRegistration, Injector)>,
    portal: Injector,
    sessions: Mutex<Sessions>,
}

#[derive(Default)]
struct Sessions {
    next: u64,
    open: HashMap<u64, Session>,
}

struct Session {
    sends: BTreeSet<String>,
    outbound: UnboundedSender<Vec<u8>>,
}

impl Hub {
    pub(crate) fn new(
        local: Vec<&'static ChannelRegistration>,
        remote: Vec<(&'static ChannelRegistration, Injector)>,
        portal: Injector,
    ) -> Self {
        let sorted = |mut specs: Vec<ChannelSpec>| {
            specs.sort_by(|a, b| a.channel.cmp(&b.channel));
            specs
        };
        let hello = Hello {
            protocol: PROTOCOL,
            imports: sorted(remote.iter().map(|(registration, _)| registration.spec()).collect()),
            exports: sorted(local.iter().map(|registration| registration.spec()).collect()),
        };

        Self {
            shared: Arc::new(Shared {
                hello,
                local: local.into_iter().map(|r| (r.channel, r)).collect(),
                remote: remote.into_iter().map(|(r, injector)| (r.channel, (r, injector))).collect(),
                portal,
                sessions: Mutex::new(Sessions::default()),
            }),
        }
    }

    /// What this side says first.
    pub(crate) fn hello(&self) -> &Hello {
        &self.shared.hello
    }

    /// Register an agreed session and emit `Portal.opened`.
    pub(crate) fn open(&self, sends: BTreeSet<String>, outbound: UnboundedSender<Vec<u8>>) -> u64 {
        let id = {
            let mut sessions = self.lock();
            let id = sessions.next;
            sessions.next += 1;
            sessions.open.insert(id, Session { sends, outbound });
            id
        };
        self.shared.portal.emit(Signal::new(PORTAL, "opened"));
        id
    }

    /// Forget a session and emit `Portal.closed(reason)`. Closing twice reports once.
    pub(crate) fn close(&self, id: u64, reason: &str) {
        let removed = self.lock().open.remove(&id);
        if removed.is_some() {
            self.fail(reason);
        }
    }

    /// Emit `Portal.closed(reason)` for a session that never opened.
    pub(crate) fn fail(&self, reason: &str) {
        self.shared
            .portal
            .emit(Signal::new(PORTAL, "closed").with_param("reason", reason.to_string()));
    }

    pub(crate) fn sessions(&self) -> usize {
        self.lock().open.len()
    }

    /// Send a local signal to every session that imports its channel. Encoded once, and only
    /// if someone wants it; a signal that cannot be encoded or framed is dropped and logged.
    pub(crate) fn export(&self, signal: &Signal) {
        let Some(registration) = self.shared.local.get(signal.channel.as_str()) else {
            return;
        };

        let targets: Vec<UnboundedSender<Vec<u8>>> = self
            .lock()
            .open
            .values()
            .filter(|session| session.sends.contains(&signal.channel))
            .map(|session| session.outbound.clone())
            .collect();
        if targets.is_empty() {
            return;
        }

        let payload = match (registration.encode)(signal) {
            Ok(payload) => payload,
            Err(error) => {
                tracing::warn!("not sent: {error}");
                return;
            }
        };
        let envelope = Envelope {
            channel: signal.channel.clone(),
            route: signal.route.clone(),
            payload,
        };
        let frame = match Message::Signal(envelope).to_frame() {
            Ok(frame) => frame,
            Err(error) => {
                tracing::warn!("{}.{} not sent: {error}", signal.channel, signal.route);
                return;
            }
        };

        for target in targets {
            let _ = target.send(frame.clone());
        }
    }

    /// Decode a signal from a peer and emit it from its stand-in.
    pub(crate) fn deliver(&self, envelope: Envelope, receive: &BTreeSet<String>) -> Result<(), String> {
        let refused = || {
            format!(
                "the peer sent {}.{}, but this side does not import {}",
                envelope.channel, envelope.route, envelope.channel
            )
        };
        if !receive.contains(&envelope.channel) {
            return Err(refused());
        }
        let Some((registration, injector)) = self.shared.remote.get(envelope.channel.as_str()) else {
            return Err(refused());
        };

        let signal = (registration.decode)(&envelope.route, &envelope.payload)
            .map_err(|error| error.to_string())?;
        injector.emit(signal);
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, Sessions> {
        self.shared.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
```

- [ ] **Step 8: Run the tests**

Run: `cargo test -p portalmechanics`
Expected: all pass (2 stand-in + 10 hub, plus the earlier ones).

- [ ] **Step 9: Commit**

```bash
git add portalmechanics
git commit -m "Add stand-ins and the hub that routes signals between sessions"
```

---

### Task 6: One session, independent of the transport

**Files:**
- Create: `portalmechanics/src/session.rs`
- Modify: `portalmechanics/src/lib.rs`

**Interfaces:**
- Consumes: `Hub` (Task 5), `handshake::agree` (Task 3), `wire::Message`.
- Produces (`crate::session`):
  - `Inbound = UnboundedReceiver<Result<Vec<u8>, String>>`. Each item is one frame payload, or
    the transport's reason for ending.
  - `Ending::{Peer(String), Refused(String)}`, with `reason(&self) -> &str`.
  - `run(hub: &Hub, inbound: &mut Inbound, outbound: UnboundedSender<Vec<u8>>) -> Ending`.
    `outbound` carries complete frames, prefix included.

- [ ] **Step 1: Write the failing tests** — end of `portalmechanics/src/session.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::PORTAL;
    use crate::stand_in::Injector;
    use crate::testing::{receiver_of, BELL, PINGER};
    use crate::wire::{Envelope, FrameDecoder, Hello, PROTOCOL};
    use ::objectspell::Signal;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    struct Peer {
        to_session: UnboundedSender<Result<Vec<u8>, String>>,
        from_session: UnboundedReceiver<Vec<u8>>,
    }

    impl Peer {
        fn say(&self, message: &Message) {
            self.to_session.send(Ok(postcard::to_allocvec(message).unwrap())).unwrap();
        }

        async fn hear(&mut self) -> Message {
            let frame = self.from_session.recv().await.expect("the session sent nothing");
            let payloads = FrameDecoder::default().push(&frame).unwrap();
            Message::from_payload(&payloads[0]).unwrap()
        }
    }

    fn hub() -> (Hub, Injector, Injector) {
        let pinger = Injector::new("Pinger");
        let portal = Injector::new(PORTAL);
        let hub = Hub::new(vec![&BELL], vec![(&PINGER, pinger.clone())], portal.clone());
        (hub, pinger, portal)
    }

    /// Start a session; the returned future must be polled (spawned) for it to run.
    fn start(hub: &Hub) -> (Peer, tokio::task::JoinHandle<Ending>) {
        let (to_session, mut inbound) = unbounded_channel();
        let (outbound, from_session) = unbounded_channel();
        let hub = hub.clone();
        let session = tokio::spawn(async move { run(&hub, &mut inbound, outbound).await });
        (Peer { to_session, from_session }, session)
    }

    fn peer_hello(pinger_param: &str) -> Message {
        Message::Hello(Hello {
            protocol: PROTOCOL,
            imports: vec![BELL.spec()],
            exports: vec![crate::testing::spec(
                "Pinger",
                &[("armed", &[]), ("pinged", &[pinger_param])],
            )],
        })
    }

    #[tokio::test]
    async fn the_session_says_hello_first() {
        let (hub, _, _) = hub();
        let (mut peer, session) = start(&hub);

        assert_eq!(peer.hear().await, Message::Hello(hub.hello().clone()));

        drop(peer.to_session);
        assert!(matches!(session.await.unwrap(), Ending::Peer(_)));
    }

    #[tokio::test]
    async fn a_mismatched_hello_is_refused_and_reported() {
        let (hub, _, portal) = hub();
        let mut lifecycle = receiver_of(&portal);
        let (peer, session) = start(&hub);

        peer.say(&peer_hello("count"));

        let Ending::Refused(reason) = session.await.unwrap() else { panic!("not refused") };
        assert!(reason.contains("channel Pinger is declared differently"), "{reason}");
        assert_eq!(lifecycle.recv().await.unwrap().param::<String>("reason"), Some(reason));
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn a_signal_before_the_hello_is_refused() {
        let (hub, _, _) = hub();
        let (peer, session) = start(&hub);

        peer.say(&Message::Signal(Envelope {
            channel: "Pinger".into(),
            route: "armed".into(),
            payload: vec![],
        }));

        assert!(matches!(session.await.unwrap(), Ending::Refused(_)));
    }

    #[tokio::test]
    async fn signals_cross_both_ways_once_hellos_agree() {
        let (hub, pinger, portal) = hub();
        let mut stand_in = receiver_of(&pinger);
        let mut lifecycle = receiver_of(&portal);
        let (mut peer, _session) = start(&hub);

        peer.say(&peer_hello("n"));
        assert!(matches!(peer.hear().await, Message::Hello(_)));
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        let payload = (PINGER.encode)(&Signal::new("Pinger", "pinged").with_param("n", 5u32)).unwrap();
        peer.say(&Message::Signal(Envelope { channel: "Pinger".into(), route: "pinged".into(), payload }));
        assert_eq!(stand_in.recv().await.unwrap().param::<u32>("n"), Some(5));

        hub.export(&Signal::new("Bell", "rang").with_param("times", 3u32));
        let Message::Signal(envelope) = peer.hear().await else { panic!("expected a signal") };
        assert_eq!(envelope.channel, "Bell");
    }

    #[tokio::test]
    async fn an_undecodable_signal_ends_the_session() {
        let (hub, _, _) = hub();
        let (mut peer, session) = start(&hub);
        peer.say(&peer_hello("n"));
        peer.hear().await;

        peer.say(&Message::Signal(Envelope {
            channel: "Pinger".into(),
            route: "pinged".into(),
            payload: vec![0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
        }));

        let Ending::Refused(reason) = session.await.unwrap() else { panic!("not refused") };
        assert!(reason.starts_with("Pinger.pinged:"), "{reason}");
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn bytes_that_are_not_a_message_end_the_session() {
        let (hub, _, _) = hub();
        let (peer, session) = start(&hub);

        peer.to_session.send(Ok(vec![0xff, 0xff, 0xff])).unwrap();

        assert!(matches!(session.await.unwrap(), Ending::Refused(_)));
    }

    #[tokio::test]
    async fn the_transport_ending_closes_the_session_with_its_reason() {
        let (hub, _, portal) = hub();
        let mut lifecycle = receiver_of(&portal);
        let (mut peer, session) = start(&hub);
        peer.say(&peer_hello("n"));
        peer.hear().await;
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        peer.to_session.send(Err("connection reset".into())).unwrap();

        assert!(matches!(session.await.unwrap(), Ending::Peer(reason) if reason == "connection reset"));
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some("connection reset".to_string())
        );
        assert_eq!(hub.sessions(), 0);
    }
}
```

- [ ] **Step 2: Wire the module in and see the tests fail**

Add `mod session;` to `lib.rs`. Run: `cargo test -p portalmechanics session`
Expected: compile errors (`run`, `Ending` not found).

- [ ] **Step 3: Implement** — top of `portalmechanics/src/session.rs`

```rust
//! One session with one peer, whatever carries its frames.
//!
//! The transport turns its stream into two pipes: frame payloads in, complete frames out. Both
//! sides say hello; if the hellos agree, signals flow until either side stops. Anything
//! unexpected from the peer ends the session — never the program.

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::handshake::{self, Agreement};
use crate::hub::Hub;
use crate::wire::Message;

/// Frame payloads from the peer, or the transport's reason for ending.
pub(crate) type Inbound = UnboundedReceiver<Result<Vec<u8>, String>>;

/// Why a session ended.
#[derive(Debug)]
pub(crate) enum Ending {
    /// The transport ended: the peer closed, or the connection broke.
    Peer(String),
    /// This side ended it: the peer said something it should not have.
    Refused(String),
}

impl Ending {
    pub(crate) fn reason(&self) -> &str {
        match self {
            Self::Peer(reason) | Self::Refused(reason) => reason,
        }
    }
}

/// Run one session to its end. `Portal.opened` and `Portal.closed` are emitted through the hub.
pub(crate) async fn run(hub: &Hub, inbound: &mut Inbound, outbound: UnboundedSender<Vec<u8>>) -> Ending {
    let agreement = match greet(hub, inbound, &outbound).await {
        Ok(agreement) => agreement,
        Err(ending) => {
            hub.fail(ending.reason());
            return ending;
        }
    };
    for channel in &agreement.unmatched {
        tracing::warn!("this side imports {channel}, but the peer does not export it");
    }

    let id = hub.open(agreement.send, outbound);
    let ending = loop {
        match next(inbound).await {
            Err(ending) => break ending,
            Ok(Message::Signal(envelope)) => {
                if let Err(reason) = hub.deliver(envelope, &agreement.receive) {
                    break Ending::Refused(reason);
                }
            }
            Ok(Message::Hello(_)) => break Ending::Refused("the peer said hello twice".to_string()),
        }
    };
    hub.close(id, ending.reason());
    ending
}

async fn greet(
    hub: &Hub,
    inbound: &mut Inbound,
    outbound: &UnboundedSender<Vec<u8>>,
) -> Result<Agreement, Ending> {
    let hello = Message::Hello(hub.hello().clone())
        .to_frame()
        .map_err(|error| Ending::Refused(format!("this side's hello does not fit a frame: {error}")))?;
    let _ = outbound.send(hello);

    match next(inbound).await? {
        Message::Hello(theirs) => handshake::agree(hub.hello(), &theirs).map_err(Ending::Refused),
        Message::Signal(_) => Err(Ending::Refused("the peer sent a signal before its hello".to_string())),
    }
}

async fn next(inbound: &mut Inbound) -> Result<Message, Ending> {
    match inbound.recv().await {
        None => Err(Ending::Peer("the connection closed".to_string())),
        Some(Err(reason)) => Err(Ending::Peer(reason)),
        Some(Ok(payload)) => Message::from_payload(&payload).map_err(Ending::Refused),
    }
}
```

- [ ] **Step 4: Run the tests**

Run: `cargo test -p portalmechanics`
Expected: all pass (7 new session tests).

- [ ] **Step 5: Commit**

```bash
git add portalmechanics
git commit -m "Add sessions: hello, agreement, and signals both ways"
```

---

### Task 7: The Portal and the server transport

**Files:**
- Create: `portalmechanics/src/portal.rs`, `portalmechanics/src/native.rs`, `portalmechanics/tests/native_session.rs`, `portalmechanics/tests/wiring.rs`
- Modify: `portalmechanics/src/lib.rs`, `portalmechanics/Cargo.toml`

**Interfaces:**
- Consumes: `Hub`, `Injector`, `StandIn`, `session::{run, Ending}`, `registry::registrations`,
  `wire::FrameDecoder`, and `objectspell::{ListenerHandle, AnyState, connector::Connectable}`.
- Produces (public):
  - `portalmechanics::Portal`, which implements `Connectable`;
  - `portalmechanics::PortalConfig { pub port: u16, pub identity: Identity }`;
  - `portalmechanics::Identity` (re-exported from wtransport);
  - `Portal::listen(PortalConfig) -> std::io::Result<Portal>`, `Portal::cert_digest(&self) -> [u8; 32]`
    and `Portal::port(&self) -> u16` (all native only).
- Produces (crate-private): the `crate::native` module, with
  - `Config`;
  - `run(config: Config, hub: Hub, stop: oneshot::Receiver<()>)`.

  Task 8 gives `crate::browser` the same shape.

- [ ] **Step 1: Dependencies** — `portalmechanics/Cargo.toml`

```toml
[target.'cfg(not(target_arch = "wasm32"))'.dependencies]
wtransport = "0.7.2"
tokio = { version = "1", features = ["sync", "rt", "macros", "time"] }
```

- [ ] **Step 2: Write the failing wiring test** — `portalmechanics/tests/wiring.rs`

```rust
//! A remote component takes part in connect-time validation like any local one.
//!
//! Its own file, because objectspell collects receivers per binary: this deliberately broken
//! receiver would break every other topology in the same file.

use portalmechanics::objectspell::{Connector, WiringError};
use portalmechanics::{Identity, Portal, PortalConfig};

mod weather {
    //! weather -- remote component
    use portalmechanics::objectspell;

    #[objectspell::emitter]
    pub trait Weather {
        async fn sunny();
        async fn rainy();
    }
}

mod display {
    //! display -- forgets one of Weather's signals
    use portalmechanics::objectspell;

    #[objectspell::state]
    pub struct Display {}

    #[objectspell::receiver]
    impl Weather for Display {
        async fn sunny(&self) {}
    }
}

#[tokio::test]
async fn a_receiver_missing_part_of_a_remote_channel_is_rejected() {
    let identity = Identity::self_signed(["localhost"]).unwrap();
    let portal = Portal::listen(PortalConfig { port: 0, identity }).unwrap();

    let error = Connector::new()
        .connect((portal, display::Display::default()))
        .await
        .unwrap_err();

    let WiringError::MissingRoutes { component, channel, missing } = error else {
        panic!("expected MissingRoutes, got {error}");
    };
    assert_eq!((component.as_str(), channel.as_str()), ("Display", "Weather"));
    assert_eq!(missing, ["rainy"]);
}
```

- [ ] **Step 3: Write the failing end-to-end test** — `portalmechanics/tests/native_session.rs`

```rust
//! A real server Portal, and a hand-scripted WebTransport client standing in for a browser.

use std::collections::VecDeque;
use std::time::Duration;

use portalmechanics::objectspell::Connector;
use portalmechanics::wire::{ChannelSpec, Envelope, FrameDecoder, Hello, Message, RouteSig, PROTOCOL};
use portalmechanics::{Identity, Portal, PortalConfig};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use wtransport::endpoint::endpoint_side::Client;
use wtransport::tls::Sha256Digest;
use wtransport::{ClientConfig, Connection, Endpoint, RecvStream, SendStream};

mod beacon {
    //! beacon -- local, exported: pings each peer as its session opens
    use portalmechanics::objectspell;

    #[objectspell::emitter]
    pub trait Beacon {
        async fn pinged(n: u32);
    }

    #[objectspell::state]
    pub struct Beacon {}

    #[objectspell::receiver]
    impl Portal for Beacon {
        async fn opened(&self) {
            self.pinged(7).await;
        }

        async fn closed(&self, _reason: String) {}
    }
}

mod echo {
    //! echo -- remote: lives in the client
    use portalmechanics::objectspell;

    #[objectspell::emitter]
    pub trait Echo {
        async fn echoed(n: u32);
    }
}

mod probe {
    //! probe -- reports what reaches the server
    use portalmechanics::objectspell;
    use tokio::sync::mpsc::UnboundedSender;

    #[derive(Debug, PartialEq)]
    pub enum Seen {
        Echoed(u32),
        Closed(String),
    }

    #[objectspell::state]
    pub struct Probe {
        pub seen: Option<UnboundedSender<Seen>>,
    }

    impl Probe {
        fn report(&self, seen: Seen) {
            if let Some(seen_tx) = &self.seen {
                let _ = seen_tx.send(seen);
            }
        }
    }

    #[objectspell::receiver]
    impl Echo for Probe {
        async fn echoed(&self, n: u32) {
            self.report(Seen::Echoed(n));
        }
    }

    #[objectspell::receiver]
    impl Portal for Probe {
        async fn opened(&self) {}

        async fn closed(&self, reason: String) {
            self.report(Seen::Closed(reason));
        }
    }
}

use probe::Seen;

const WAIT: Duration = Duration::from_secs(5);

/// The client side of one session, speaking the wire format by hand.
struct Peer {
    _endpoint: Endpoint<Client>,
    connection: Connection,
    send: SendStream,
    recv: RecvStream,
    decoder: FrameDecoder,
    pending: VecDeque<Message>,
}

impl Peer {
    async fn dial(port: u16, digest: [u8; 32]) -> Peer {
        let config = ClientConfig::builder()
            .with_bind_default()
            .with_server_certificate_hashes([Sha256Digest::from(digest)])
            .build();
        let endpoint = Endpoint::client(config).unwrap();
        let connection = endpoint.connect(format!("https://127.0.0.1:{port}")).await.unwrap();
        let (send, recv) = connection.open_bi().await.unwrap().await.unwrap();
        Peer {
            _endpoint: endpoint,
            connection,
            send,
            recv,
            decoder: FrameDecoder::default(),
            pending: VecDeque::new(),
        }
    }

    async fn say(&mut self, message: Message) {
        self.send.write_all(&message.to_frame().unwrap()).await.unwrap();
    }

    /// The next message, or `None` once the server has closed the stream.
    async fn hear(&mut self) -> Option<Message> {
        loop {
            if let Some(message) = self.pending.pop_front() {
                return Some(message);
            }
            let mut buffer = [0; 4096];
            let read = tokio::time::timeout(WAIT, self.recv.read(&mut buffer))
                .await
                .expect("the server said nothing within 5 s");
            match read {
                Ok(Some(len)) => {
                    for payload in self.decoder.push(&buffer[..len]).unwrap() {
                        self.pending.push_back(Message::from_payload(&payload).unwrap());
                    }
                }
                Ok(None) | Err(_) => return None,
            }
        }
    }
}

fn spec(channel: &str, route: &str, params: &[&str]) -> ChannelSpec {
    ChannelSpec {
        channel: channel.into(),
        routes: vec![RouteSig {
            name: route.into(),
            params: params.iter().map(|param| param.to_string()).collect(),
        }],
    }
}

fn client_hello(echo_param: &str) -> Message {
    Message::Hello(Hello {
        protocol: PROTOCOL,
        imports: vec![spec("Beacon", "pinged", &["n"])],
        exports: vec![spec("Echo", "echoed", &[echo_param])],
    })
}

/// A server Portal on a free port, and what its probe sees.
fn server() -> (Portal, u16, [u8; 32]) {
    let identity = Identity::self_signed(["localhost", "127.0.0.1", "::1"]).unwrap();
    let portal = Portal::listen(PortalConfig { port: 0, identity }).unwrap();
    let (port, digest) = (portal.port(), portal.cert_digest());
    (portal, port, digest)
}

async fn next_seen(seen: &mut UnboundedReceiver<Seen>) -> Seen {
    tokio::time::timeout(WAIT, seen.recv()).await.expect("the probe saw nothing").unwrap()
}

#[tokio::test]
async fn signals_cross_both_ways_between_a_server_and_a_peer() {
    let (portal, port, digest) = server();
    let (seen_tx, mut seen) = unbounded_channel();
    let topology = Connector::new().connect((
        portal,
        beacon::Beacon::default(),
        probe::Probe::init(Some(seen_tx)),
    ));

    let script = async {
        let mut peer = Peer::dial(port, digest).await;
        peer.say(client_hello("n")).await;

        assert_eq!(
            peer.hear().await,
            Some(Message::Hello(Hello {
                protocol: PROTOCOL,
                imports: vec![spec("Echo", "echoed", &["n"])],
                exports: vec![spec("Beacon", "pinged", &["n"])],
            }))
        );
        assert_eq!(
            peer.hear().await,
            Some(Message::Signal(Envelope {
                channel: "Beacon".into(),
                route: "pinged".into(),
                payload: postcard::to_allocvec(&(7u32,)).unwrap(),
            }))
        );

        peer.say(Message::Signal(Envelope {
            channel: "Echo".into(),
            route: "echoed".into(),
            payload: postcard::to_allocvec(&(42u32,)).unwrap(),
        }))
        .await;
        assert_eq!(next_seen(&mut seen).await, Seen::Echoed(42));
    };

    tokio::select! {
        result = topology => panic!("the topology stopped: {result:?}"),
        () = script => {}
    }
}

#[tokio::test]
async fn a_peer_declaring_a_channel_differently_is_refused() {
    let (portal, port, digest) = server();
    let (seen_tx, mut seen) = unbounded_channel();
    let topology = Connector::new().connect((
        portal,
        beacon::Beacon::default(),
        probe::Probe::init(Some(seen_tx)),
    ));

    let script = async {
        let mut peer = Peer::dial(port, digest).await;
        peer.say(client_hello("count")).await;

        assert!(matches!(peer.hear().await, Some(Message::Hello(_))));
        let Seen::Closed(reason) = next_seen(&mut seen).await else { panic!("not closed") };
        assert!(reason.contains("channel Echo is declared differently"), "{reason}");
        assert_eq!(peer.hear().await, None, "the server ends a refused session");
    };

    tokio::select! {
        result = topology => panic!("the topology stopped: {result:?}"),
        () = script => {}
    }
}

#[tokio::test]
async fn a_peer_that_vanishes_is_closed_on_the_server() {
    let (portal, port, digest) = server();
    let (seen_tx, mut seen) = unbounded_channel();
    let topology = Connector::new().connect((
        portal,
        beacon::Beacon::default(),
        probe::Probe::init(Some(seen_tx)),
    ));

    let script = async {
        let mut peer = Peer::dial(port, digest).await;
        peer.say(client_hello("n")).await;
        peer.hear().await;
        peer.hear().await;

        peer.connection.close(wtransport::VarInt::from_u32(0), b"");
        drop(peer);

        assert!(matches!(next_seen(&mut seen).await, Seen::Closed(_)));
    };

    tokio::select! {
        result = topology => panic!("the topology stopped: {result:?}"),
        () = script => {}
    }
}
```

- [ ] **Step 4: Export the API and see the tests fail** — `portalmechanics/src/lib.rs` becomes

```rust
//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

mod handshake;
mod hub;
#[cfg(not(target_arch = "wasm32"))]
mod native;
pub mod objectspell;
mod portal;
pub mod registry;
mod session;
mod stand_in;
#[cfg(test)]
mod testing;
pub mod wire;

#[cfg(not(target_arch = "wasm32"))]
pub use native::PortalConfig;
pub use portal::Portal;
#[cfg(not(target_arch = "wasm32"))]
pub use wtransport::Identity;
```

Run: `cargo test -p portalmechanics --test wiring --test native_session`
Expected: compile errors (`portal`, `native` modules missing).

- [ ] **Step 5: Implement `portal.rs`**

```rust
//! The Portal: the component that carries a subsystem's crossing channels to and from its peers.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};

use ::objectspell::connector::Connectable;
use ::objectspell::{AnyState, ListenerHandle, Signal};
use tokio::sync::{mpsc, oneshot};

#[cfg(target_arch = "wasm32")]
use crate::browser as net;
use crate::hub::{Hub, PORTAL, PORTAL_ROUTES};
#[cfg(not(target_arch = "wasm32"))]
use crate::native as net;
use crate::registry::registrations;
use crate::stand_in::{Injector, StandIn};

const CONNECTOR: &str = "Connector";

/// Carries this subsystem's crossing channels to and from its peers.
///
/// Put it in the tuple given to `Connector::connect`. It brings one stand-in for every remote
/// component declared in this binary, so those are never listed, and it listens to every local
/// component declared through the facade, so each of those must be connected.
///
/// It also emits, per session, on its own channel `Portal`:
/// `opened()` once the peers' hellos agree, and `closed(reason: String)` when the session ends
/// (also for a session refused before it opened).
pub struct Portal {
    pub(crate) net: net::Config,
}

impl Connectable for Portal {
    fn into_states(self, states: &mut Vec<Box<dyn AnyState>>) {
        let portal = Injector::new(PORTAL);
        let mut local = Vec::new();
        let mut remote = Vec::new();

        for registration in registrations() {
            if registration.is_remote() {
                let injector = Injector::new(registration.channel);
                states.push(Box::new(StandIn::new(registration, injector.clone())));
                remote.push((registration, injector));
            } else {
                local.push(registration);
            }
        }

        let declared = local
            .iter()
            .map(|registration| {
                let routes = registration.routes.iter().map(|route| route.name.to_string());
                (registration.channel.to_string(), routes.collect())
            })
            .collect();
        let (tx, rx) = mpsc::unbounded_channel();

        states.push(Box::new(PortalState {
            hub: Hub::new(local, remote, portal.clone()),
            injector: portal,
            declared,
            tx,
            rx: Mutex::new(Some(rx)),
            net: Mutex::new(Some(self.net)),
        }));
    }
}

struct PortalState {
    hub: Hub,
    injector: Injector,
    declared: HashMap<String, BTreeSet<String>>,
    tx: mpsc::UnboundedSender<Signal>,
    rx: Mutex<Option<mpsc::UnboundedReceiver<Signal>>>,
    net: Mutex<Option<net::Config>>,
}

fn take<T>(slot: &Mutex<Option<T>>) -> Option<T> {
    slot.lock().unwrap_or_else(PoisonError::into_inner).take()
}

#[::objectspell::async_trait]
impl AnyState for PortalState {
    async fn start_listener(&self) -> Option<ListenerHandle> {
        let rx = take(&self.rx)?;
        let config = take(&self.net)?;
        Some(ListenerHandle::spawn(listen(rx, self.hub.clone(), config)))
    }

    async fn sender(&self) -> Option<mpsc::UnboundedSender<Signal>> {
        Some(self.tx.clone())
    }

    async fn channels(&self) -> Vec<String> {
        let mut channels: Vec<String> = self.declared.keys().cloned().collect();
        channels.push(CONNECTOR.to_string());
        channels
    }

    async fn emitter_name(&self) -> String {
        PORTAL.to_string()
    }

    async fn emitter_routes(&self) -> Vec<&'static str> {
        PORTAL_ROUTES.to_vec()
    }

    async fn declared_routes(&self) -> HashMap<String, BTreeSet<String>> {
        self.declared.clone()
    }

    async fn broadcast(&self, signal: Signal) {
        self.injector.emit(signal);
    }

    async fn connect_receiver(&self, sender: mpsc::UnboundedSender<Signal>) {
        self.injector.connect(sender);
    }
}

/// The Portal's listener: start the network on `connected`, stop it on `disconnected`, and
/// export every local signal in between.
async fn listen(mut rx: mpsc::UnboundedReceiver<Signal>, hub: Hub, config: net::Config) {
    let mut pending = Some(config);
    let mut running: Option<(oneshot::Sender<()>, ListenerHandle)> = None;

    while let Some(signal) = rx.recv().await {
        match (signal.channel.as_str(), signal.route.as_str()) {
            (CONNECTOR, "connected") => {
                if let Some(config) = pending.take() {
                    let (stop, stopped) = oneshot::channel();
                    let network = ListenerHandle::spawn(net::run(config, hub.clone(), stopped));
                    running = Some((stop, network));
                }
            }
            (CONNECTOR, "disconnected") => {
                if let Some((stop, network)) = running.take() {
                    let _ = stop.send(());
                    network.finished().await;
                }
                break;
            }
            _ => hub.export(&signal),
        }
    }
}
```

- [ ] **Step 6: Implement `native.rs`**

```rust
//! Accepting browser sessions on a server, with wtransport.

use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use wtransport::endpoint::endpoint_side::Server;
use wtransport::endpoint::IncomingSession;
use wtransport::{Endpoint, Identity, ServerConfig, VarInt};

use crate::hub::Hub;
use crate::session::{self, Ending};
use crate::wire::FrameDecoder;
use crate::Portal;

/// Where, and as whom, a server Portal listens.
pub struct PortalConfig {
    /// UDP port; `0` picks a free one (see [`Portal::port`]).
    pub port: u16,
    /// The certificate browsers pin by its SHA-256 (see [`Portal::cert_digest`]).
    pub identity: Identity,
}

pub(crate) struct Config {
    endpoint: Endpoint<Server>,
    digest: [u8; 32],
}

impl Portal {
    /// Bind a WebTransport endpoint. Sessions are accepted once the topology is connected.
    ///
    /// Must be called inside a Tokio runtime.
    pub fn listen(config: PortalConfig) -> std::io::Result<Portal> {
        let digest = *config.identity.certificate_chain().as_slice()[0].hash().as_ref();
        let server = ServerConfig::builder()
            .with_bind_default(config.port)
            .with_identity(config.identity)
            .keep_alive_interval(Some(Duration::from_secs(3)))
            .build();
        let endpoint = Endpoint::server(server)?;
        Ok(Portal { net: Config { endpoint, digest } })
    }

    /// The SHA-256 of the certificate, for a browser's `serverCertificateHashes`.
    pub fn cert_digest(&self) -> [u8; 32] {
        self.net.digest
    }

    /// The UDP port actually bound.
    pub fn port(&self) -> u16 {
        self.net.endpoint.local_addr().map(|address| address.port()).unwrap_or(0)
    }
}

/// Accept sessions until told to stop, then close every connection.
pub(crate) async fn run(config: Config, hub: Hub, mut stop: oneshot::Receiver<()>) {
    let endpoint = config.endpoint;
    loop {
        tokio::select! {
            _ = &mut stop => break,
            incoming = endpoint.accept() => {
                let hub = hub.clone();
                tokio::spawn(async move {
                    if let Err(error) = serve(incoming, hub).await {
                        tracing::warn!("session not established: {error}");
                    }
                });
            }
        }
    }
    endpoint.close(VarInt::from_u32(0), b"shutdown");
}

async fn serve(incoming: IncomingSession, hub: Hub) -> Result<(), String> {
    let request = incoming.await.map_err(|error| error.to_string())?;
    let connection = request.accept().await.map_err(|error| error.to_string())?;
    let (mut send, mut recv) = connection.accept_bi().await.map_err(|error| error.to_string())?;

    let (inbound_tx, mut inbound) = mpsc::unbounded_channel();
    let reader = tokio::spawn(async move {
        let mut decoder = FrameDecoder::default();
        let mut buffer = vec![0; 16 * 1024];
        let reason = loop {
            match recv.read(&mut buffer).await {
                Ok(Some(len)) => match decoder.push(&buffer[..len]) {
                    Ok(payloads) => {
                        for payload in payloads {
                            if inbound_tx.send(Ok(payload)).is_err() {
                                return;
                            }
                        }
                    }
                    Err(error) => break error,
                },
                Ok(None) => break "the peer finished its stream".to_string(),
                Err(error) => break error.to_string(),
            }
        };
        let _ = inbound_tx.send(Err(reason));
    });

    let (outbound, mut frames) = mpsc::unbounded_channel::<Vec<u8>>();
    let writer = tokio::spawn(async move {
        while let Some(frame) = frames.recv().await {
            if send.write_all(&frame).await.is_err() {
                return;
            }
        }
        let _ = send.finish().await;
    });

    let ending = session::run(&hub, &mut inbound, outbound).await;
    reader.abort();
    match &ending {
        Ending::Refused(reason) => {
            tracing::warn!("session refused: {reason}");
            // Let what is already queued (this side's hello among it) reach the peer first.
            let _ = tokio::time::timeout(Duration::from_secs(1), writer).await;
            connection.close(VarInt::from_u32(1), reason.as_bytes());
        }
        Ending::Peer(reason) => {
            tracing::info!("session ended: {reason}");
            writer.abort();
        }
    }
    Ok(())
}
```

- [ ] **Step 7: Run all native tests**

Run: `cargo test -p portalmechanics`
Expected: all pass, including `wiring` (1) and `native_session` (3).

- [ ] **Step 8: Lint**

Run: `cargo clippy -p portalmechanics --all-targets -- -D warnings`
Expected: clean. All crate-private items are now used.

- [ ] **Step 9: Commit**

```bash
git add portalmechanics Cargo.lock
git commit -m "Add the Portal and the server transport"
```

---

### Task 8: The browser transport

**Files:**
- Create: `portalmechanics/src/browser.rs`
- Modify: `portalmechanics/src/lib.rs`, `portalmechanics/Cargo.toml`

**Interfaces:**
- Consumes: `Hub`, `session::{run, Ending}`, `wire::FrameDecoder`.
- Produces: `Portal::dial(url: impl Into<String>, cert_digest: Vec<u8>) -> Portal` (wasm32 only);
  `crate::browser::{Config, run(config, hub, stop)}`.

- [ ] **Step 1: Confirm the wasm build is currently broken**

Run: `cargo build -p portalmechanics --target wasm32-unknown-unknown`
Expected: error `could not find browser in the crate root` — the failing check this task fixes.

- [ ] **Step 2: Dependencies** — `portalmechanics/Cargo.toml`

```toml
[target.'cfg(target_arch = "wasm32")'.dependencies]
wasm-bindgen = "0.2.129"
wasm-bindgen-futures = "0.4.79"
js-sys = "0.3.106"
web-sys = { version = "0.3.106", features = [
    "ReadableStream",
    "ReadableStreamDefaultReader",
    "ReadableStreamReadResult",
    "WebTransport",
    "WebTransportBidirectionalStream",
    "WebTransportCloseInfo",
    "WebTransportHash",
    "WebTransportOptions",
    "WebTransportReceiveStream",
    "WebTransportSendStream",
    "WritableStream",
    "WritableStreamDefaultWriter",
] }
```

In `lib.rs`, add next to `native`:
```rust
#[cfg(target_arch = "wasm32")]
mod browser;
```

- [ ] **Step 3: Implement `browser.rs`** (connection code taken from
  `~/lab/webtransport_ui/src/transport.rs`, which is known to work with these versions)

```rust
//! Dialling a server from a browser, with the browser's own WebTransport.

use js_sys::Uint8Array;
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::{spawn_local, JsFuture};
use web_sys::{
    ReadableStream, ReadableStreamDefaultReader, ReadableStreamReadResult, WebTransport,
    WebTransportHash, WebTransportOptions, WritableStreamDefaultWriter,
};

use crate::hub::Hub;
use crate::session::{self, Ending};
use crate::wire::FrameDecoder;
use crate::Portal;

pub(crate) struct Config {
    url: String,
    cert_digest: Vec<u8>,
}

impl Portal {
    /// A Portal that dials `url` (`https://host:port`) once the topology is connected, trusting
    /// only the server certificate whose SHA-256 is `cert_digest`.
    pub fn dial(url: impl Into<String>, cert_digest: Vec<u8>) -> Portal {
        Portal { net: Config { url: url.into(), cert_digest } }
    }
}

/// One session for the life of the page. A browser topology is never disconnected, so `stop`
/// is not watched, and a lost session is not redialled: `Portal.closed` reports it.
pub(crate) async fn run(config: Config, hub: Hub, _stop: oneshot::Receiver<()>) {
    let transport = match connect(&config.url, &config.cert_digest).await {
        Ok(transport) => transport,
        Err(reason) => return hub.fail(&format!("cannot reach {}: {reason}", config.url)),
    };
    let stream = match transport.create_bidirectional_stream().await {
        Ok(stream) => stream,
        Err(error) => return hub.fail(&js_error(error)),
    };
    let writer = match stream.writable().get_writer() {
        Ok(writer) => writer,
        Err(error) => return hub.fail(&js_error(error)),
    };

    let (inbound_tx, mut inbound) = mpsc::unbounded_channel();
    let chunks = reader(&stream.readable());
    let watched = transport.clone();
    spawn_local(async move {
        let mut decoder = FrameDecoder::default();
        let mut broken = None;
        let result = read_bytes(chunks, |chunk| {
            if broken.is_some() {
                return;
            }
            match decoder.push(&chunk) {
                Ok(payloads) => {
                    for payload in payloads {
                        let _ = inbound_tx.send(Ok(payload));
                    }
                }
                Err(error) => broken = Some(error),
            }
        })
        .await;
        let reason = match (broken, result) {
            (Some(reason), _) => reason,
            (None, Ok(())) => "the server finished the stream".to_string(),
            (None, Err(_)) => closed_reason(&watched).await,
        };
        let _ = inbound_tx.send(Err(reason));
    });

    let (outbound, mut frames) = mpsc::unbounded_channel::<Vec<u8>>();
    spawn_local(async move {
        while let Some(frame) = frames.recv().await {
            if write(&writer, &frame).await.is_err() {
                break;
            }
        }
    });

    if let Ending::Refused(reason) = session::run(&hub, &mut inbound, outbound).await {
        tracing::warn!("session refused: {reason}");
        transport.close();
    }
}

async fn connect(url: &str, cert_digest: &[u8]) -> Result<WebTransport, String> {
    let hash = WebTransportHash::new();
    hash.set_algorithm("sha-256");
    hash.set_value_u8_array(&Uint8Array::from(cert_digest));

    let options = WebTransportOptions::new();
    options.set_server_certificate_hashes(&[hash]);

    let transport = WebTransport::new_with_options(url, &options).map_err(js_error)?;
    transport.ready().await.map_err(js_error)?;
    Ok(transport)
}

/// Why the server closed the session, as the browser reports it.
async fn closed_reason(transport: &WebTransport) -> String {
    match transport.closed().await {
        Ok(info) => match (info.get_close_code(), info.get_reason()) {
            (Some(code), Some(reason)) if !reason.is_empty() => format!("{reason} (code {code})"),
            (Some(code), _) => format!("closed with code {code}"),
            _ => "closed".to_string(),
        },
        Err(error) => js_error(error),
    }
}

async fn write(writer: &WritableStreamDefaultWriter, frame: &[u8]) -> Result<(), String> {
    JsFuture::from(writer.ready()).await.map_err(js_error)?;
    JsFuture::from(writer.write_with_chunk(&Uint8Array::from(frame)))
        .await
        .map_err(js_error)?;
    Ok(())
}

fn reader(stream: &ReadableStream) -> ReadableStreamDefaultReader {
    stream.get_reader().unchecked_into()
}

/// Read `reader` until it is done, passing each chunk to `on_chunk`.
async fn read_bytes(
    reader: ReadableStreamDefaultReader,
    mut on_chunk: impl FnMut(Vec<u8>),
) -> Result<(), String> {
    loop {
        let result: ReadableStreamReadResult =
            JsFuture::from(reader.read()).await.map_err(js_error)?.unchecked_into();
        if result.get_done().unwrap_or(true) {
            return Ok(());
        }
        on_chunk(result.get_value().unchecked_into::<Uint8Array>().to_vec());
    }
}

fn js_error(error: JsValue) -> String {
    error.as_string().unwrap_or_else(|| format!("{error:?}"))
}
```

- [ ] **Step 4: Build and lint for the browser; rerun native tests**

Run:
```bash
cargo build -p portalmechanics --target wasm32-unknown-unknown
cargo clippy -p portalmechanics --target wasm32-unknown-unknown -- -D warnings
cargo test -p portalmechanics
```
Expected: the wasm build and clippy succeed; native tests still all pass. (If
`stream.writable()`/`stream.readable()` don't coerce to `&WritableStream`/`&ReadableStream`,
compare with `webtransport_ui/src/transport.rs`, which calls the same methods the same way.)

- [ ] **Step 5: Commit**

```bash
git add portalmechanics Cargo.lock
git commit -m "Add the browser transport"
```

---

### Task 9: chief and mate — the first browser run

**Files:**
- Create: `examples/chief/{Cargo.toml,src/main.rs,src/x.rs,src/y.rs,src/z.rs}`
- Create: `examples/mate/{Cargo.toml,index.html,src/main.rs,src/x.rs,src/z.rs}`
- Modify: root `Cargo.toml` (members: both; default-members: `examples/chief` only)

**Interfaces:**
- Consumes: `Portal::{listen, dial, cert_digest}`, `PortalConfig`, `Identity`, the facade, and
  the `Portal` channel (`opened()`, `closed(reason: String)`).

- [ ] **Step 1: chief** — `examples/chief/Cargo.toml`

```toml
[package]
name = "chief"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
portalmechanics = { path = "../../portalmechanics" }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }
axum = "0.8.9"
tower-http = { version = "0.7.1", features = ["fs"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

`examples/chief/src/main.rs`:
```rust
//! chief -- the server subsystem.
//!
//! - `X` lives here and speaks whenever a browser's session opens
//! - `Z` lives in the browser (`mate`); `Y`, here, prints what it reports
//! - mate's build and the certificate digest are served on http://127.0.0.1:4434

mod x;
mod y;
mod z;

use axum::Router;
use axum::http::header::CONTENT_TYPE;
use axum::routing::get;
use portalmechanics::objectspell::Connector;
use portalmechanics::{Identity, Portal, PortalConfig};
use tower_http::services::ServeDir;

const WEBTRANSPORT_PORT: u16 = 4433;
const HTTP_ADDR: &str = "127.0.0.1:4434";
/// `trunk build` output of the sibling `mate` crate.
const UI_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../mate/dist");

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .init();

    let identity = Identity::self_signed(["localhost", "127.0.0.1", "::1"])?;
    let portal = Portal::listen(PortalConfig { port: WEBTRANSPORT_PORT, identity })?;
    tokio::spawn(serve_ui(format!("{:?}", portal.cert_digest().to_vec())));
    println!("chief: open http://{HTTP_ADDR}/");

    Connector::new().connect((portal, x::X::new(), y::Y::new())).await?;
    Ok(())
}

/// The page and, from the same origin, the digest it pins (a JSON array of bytes).
async fn serve_ui(digest: String) {
    let router = Router::new()
        .route(
            "/cert-digest",
            get(move || async move { ([(CONTENT_TYPE, "application/json")], digest) }),
        )
        .fallback_service(ServeDir::new(UI_DIR));
    let listener = tokio::net::TcpListener::bind(HTTP_ADDR).await.expect("bind 127.0.0.1:4434");
    axum::serve(listener, router).await.expect("serve the UI");
}
```

`examples/chief/src/x.rs`:
```rust
//! x -- lives here; its signals cross to mate

use portalmechanics::objectspell;

#[objectspell::emitter]
pub trait X {
    async fn something_happened(message: String);
}

#[objectspell::state]
pub struct X {}

impl X {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Portal for X {
    async fn opened(&self) {
        println!("X: a browser joined; saying something");
        self.something_happened("OK".to_string()).await;
    }

    async fn closed(&self, reason: String) {
        println!("X: a session closed ({reason})");
    }
}
```

`examples/chief/src/y.rs`:
```rust
//! y -- lives here; listens to Z, which lives in mate

use portalmechanics::objectspell;

#[objectspell::state]
pub struct Y {}

impl Y {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Z for Y {
    async fn reacted(&self, status: String) {
        println!("Y: Z reacted: {status}");
    }
}
```

`examples/chief/src/z.rs`:
```rust
//! z -- remote front-end component

use portalmechanics::objectspell;

#[objectspell::emitter]
pub trait Z {
    async fn reacted(status: String);
}
```

- [ ] **Step 2: mate** — `examples/mate/Cargo.toml`

```toml
[package]
name = "mate"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
portalmechanics = { path = "../../portalmechanics" }
wasm-bindgen-futures = "0.4.79"
gloo-net = { version = "0.7.0", default-features = false, features = ["http", "json"] }
web-sys = { version = "0.3.106", features = ["console", "Location", "Window"] }
```

`examples/mate/index.html`:
```html
<!DOCTYPE html>
<html>
    <head>
        <meta charset="utf-8" />
        <title>mate</title>
    </head>
    <body>
        <p>mate runs in this page. Open the console.</p>
    </body>
</html>
```

`examples/mate/src/main.rs`:
```rust
//! mate -- the browser subsystem.
//!
//! - `Z` lives here, listens to `X` (which lives in chief), and reacts
//! - everything is logged to the browser console

mod x;
mod z;

use portalmechanics::Portal;
use portalmechanics::objectspell::Connector;
use wasm_bindgen_futures::spawn_local;

/// Served by chief on this page's own origin.
const DIGEST_URL: &str = "/cert-digest";
const WEBTRANSPORT_PORT: u16 = 4433;

fn main() {
    spawn_local(async {
        if let Err(error) = run().await {
            log(&format!("mate: {error}"));
        }
    });
}

async fn run() -> Result<(), String> {
    let digest = gloo_net::http::Request::get(DIGEST_URL)
        .send()
        .await
        .map_err(|error| error.to_string())?
        .json::<Vec<u8>>()
        .await
        .map_err(|error| error.to_string())?;

    let portal = Portal::dial(server_url(), digest);
    Connector::new()
        .connect((portal, z::Z::new()))
        .await
        .map_err(|error| error.to_string())
}

/// The WebTransport endpoint on the host this page came from.
fn server_url() -> String {
    let host = web_sys::window()
        .and_then(|window| window.location().hostname().ok())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    format!("https://{host}:{WEBTRANSPORT_PORT}")
}

pub fn log(text: &str) {
    web_sys::console::log_1(&text.into());
}
```

`examples/mate/src/x.rs`:
```rust
//! x -- remote component

use portalmechanics::objectspell;

#[objectspell::emitter]
pub trait X {
    async fn something_happened(message: String);
}
```

`examples/mate/src/z.rs`:
```rust
//! z -- front-end component

use portalmechanics::objectspell;

use crate::log;

#[objectspell::emitter]
pub trait Z {
    async fn reacted(status: String);
}

#[objectspell::state]
pub struct Z {}

impl Z {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl X for Z {
    async fn something_happened(&self, message: String) {
        log(&format!("Z: X said {message:?}"));
        self.reacted(format!("got {message}")).await;
    }
}

#[objectspell::receiver]
impl Portal for Z {
    async fn opened(&self) {
        log("Z: connected to chief");
    }

    async fn closed(&self, reason: String) {
        log(&format!("Z: disconnected ({reason})"));
    }
}
```

Root `Cargo.toml`: add both `"examples/chief"` and `"examples/mate"` to `members`, and
`"examples/chief"` to `default-members` (`mate` only builds for wasm32).

- [ ] **Step 3: Build both sides**

Run:
```bash
cargo build -p chief
cargo clippy -p chief -- -D warnings
cargo clippy -p mate --target wasm32-unknown-unknown -- -D warnings
cd examples/mate && trunk build && cd ../..
```
Expected: all succeed; `examples/mate/dist/index.html` exists. No dead-code warnings for the
remote `Z`/`X` (the facade puts `allow(dead_code)` on their senders).

- [ ] **Step 4: Run it end to end in Chrome**

Start the server (background): `cargo run -p chief`
Expected stdout: `chief: open http://127.0.0.1:4434/`.

Open `http://127.0.0.1:4434/` in Chrome (Claude in Chrome: new tab, navigate, then read console
messages with pattern `Z:`). Expected:
- **browser console:** `Z: connected to chief`, then `Z: X said "OK"`;
- **chief stdout:** `X: a browser joined; saying something`, then `Y: Z reacted: got OK`.

Open a second tab: both lines appear again in that tab's console, and chief prints them again. The
first tab also logs `Z: X said "OK"` once more, because X broadcasts to every browser.

Close a tab: chief prints `X: a session closed (…)`. Stop chief (Ctrl-C or kill): the open tab
logs `Z: disconnected (…)`.

**If the console instead shows a wiring error** saying Z listens to `X` but nothing emits `X`,
then `inventory`'s constructors did not run in the wasm module. Fix it by calling them at the
start of `main` in `examples/mate/src/main.rs`, as `inventory`'s docs prescribe:
```rust
#[cfg(target_family = "wasm")]
unsafe extern "C" {
    fn __wasm_call_ctors();
}
// first line of main():
#[cfg(target_family = "wasm")]
unsafe { __wasm_call_ctors() };
```
and record this in the README's limitations (Task 11).

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock examples/chief examples/mate
git commit -m "Add chief and mate: a server and a browser subsystem"
```

---

### Task 10: The chat demo

**Files:**
- Create: `examples/chat-server/{Cargo.toml,src/main.rs,src/post.rs,src/room.rs,src/composer.rs}`
- Create: `examples/chat-browser/{Cargo.toml,index.html,src/main.rs,src/post.rs,src/room.rs,src/composer.rs,src/chat_view.rs,src/app.rs}`
- Modify: root `Cargo.toml` (members: both; default-members: `examples/chat-server`)

**Interfaces:**
- Consumes: `Portal::{listen, dial, cert_digest}`, `PortalConfig`, `Identity`, the facade, and
  the `Portal` channel (`opened()`, `closed(reason: String)`).
- The two subsystems share a contract, written once on each side:
  - `Post { author: String, text: String, at_ms: u64 }`, which is
    `Clone + Debug + PartialEq + Serialize + Deserialize`;
  - `Room`: `message_posted(post: Post)` and `history_replayed(posts: Vec<Post>)`;
  - `Composer`: `message_sent(author: String, text: String)`.

- [ ] **Step 1: chat-server** — `examples/chat-server/Cargo.toml`

```toml
[package]
name = "chat-server"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
portalmechanics = { path = "../../portalmechanics" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }
axum = "0.8.9"
tower-http = { version = "0.7.1", features = ["fs"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

`examples/chat-server/src/post.rs` (and the identical `examples/chat-browser/src/post.rs`):
```rust
//! post -- one message in the room

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Post {
    pub author: String,
    pub text: String,
    /// Milliseconds since the Unix epoch, on the server's clock.
    pub at_ms: u64,
}
```

`examples/chat-server/src/room.rs`:
```rust
//! room -- holds the conversation; its signals cross to every browser

use std::time::{SystemTime, UNIX_EPOCH};

use portalmechanics::objectspell;

use crate::post::Post;

/// Kept small enough that a full replay fits one 64 KiB frame.
const HISTORY: usize = 50;
const TEXT_CHARS: usize = 500;

#[objectspell::emitter]
pub trait Room {
    async fn message_posted(post: Post);
    async fn history_replayed(posts: Vec<Post>);
}

#[objectspell::state]
pub struct Room {
    pub history: Vec<Post>,
}

impl Room {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Composer for Room {
    async fn message_sent(&mut self, author: String, text: String) {
        let text: String = text.trim().chars().take(TEXT_CHARS).collect();
        if text.is_empty() {
            return;
        }
        let author = match author.trim() {
            "" => "anonymous".to_string(),
            name => name.chars().take(40).collect(),
        };

        let post = Post { author, text, at_ms: now_ms() };
        self.history.push(post.clone());
        if self.history.len() > HISTORY {
            self.history.remove(0);
        }
        self.message_posted(post).await;
    }
}

#[objectspell::receiver]
impl Portal for Room {
    /// A new tab gets the conversation so far. Every tab receives it and replaces its list,
    /// so the tabs already open are unaffected.
    async fn opened(&self) {
        self.history_replayed(self.history.clone()).await;
    }

    async fn closed(&self, _reason: String) {}
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}
```

`examples/chat-server/src/composer.rs`:
```rust
//! composer -- remote: one lives in each browser

use portalmechanics::objectspell;

#[objectspell::emitter]
pub trait Composer {
    async fn message_sent(author: String, text: String);
}
```

`examples/chat-server/src/main.rs`:
```rust
//! chat-server -- the room.
//!
//! - `Room` lives here; one `Composer` lives in each browser (`chat-browser`)
//! - chat-browser's build and the certificate digest are served on http://127.0.0.1:4434

mod composer;
mod post;
mod room;

use axum::Router;
use axum::http::header::CONTENT_TYPE;
use axum::routing::get;
use portalmechanics::objectspell::Connector;
use portalmechanics::{Identity, Portal, PortalConfig};
use tower_http::services::ServeDir;

const WEBTRANSPORT_PORT: u16 = 4433;
const HTTP_ADDR: &str = "127.0.0.1:4434";
/// `trunk build` output of the sibling `chat-browser` crate.
const UI_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../chat-browser/dist");

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .init();

    let identity = Identity::self_signed(["localhost", "127.0.0.1", "::1"])?;
    let portal = Portal::listen(PortalConfig { port: WEBTRANSPORT_PORT, identity })?;
    tokio::spawn(serve_ui(format!("{:?}", portal.cert_digest().to_vec())));
    println!("chat-server: open http://{HTTP_ADDR}/ in two tabs");

    Connector::new().connect((portal, room::Room::new())).await?;
    Ok(())
}

/// The page and, from the same origin, the digest it pins (a JSON array of bytes).
async fn serve_ui(digest: String) {
    let router = Router::new()
        .route(
            "/cert-digest",
            get(move || async move { ([(CONTENT_TYPE, "application/json")], digest) }),
        )
        .fallback_service(ServeDir::new(UI_DIR));
    let listener = tokio::net::TcpListener::bind(HTTP_ADDR).await.expect("bind 127.0.0.1:4434");
    axum::serve(listener, router).await.expect("serve the UI");
}
```

- [ ] **Step 2: chat-browser** — `examples/chat-browser/Cargo.toml`

```toml
[package]
name = "chat-browser"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
portalmechanics = { path = "../../portalmechanics" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["sync"] }
yew = { version = "0.22.0", features = ["csr"] }
wasm-bindgen-futures = "0.4.79"
js-sys = "0.3.106"
gloo-net = { version = "0.7.0", default-features = false, features = ["http", "json"] }
web-sys = { version = "0.3.106", features = ["HtmlInputElement", "InputEvent", "KeyboardEvent", "Location", "Window"] }
```

`examples/chat-browser/index.html`:
```html
<!DOCTYPE html>
<html>
    <head>
        <meta charset="utf-8" />
        <title>portalmechanics chat</title>
        <style>
            body { font: 16px/1.5 system-ui, sans-serif; max-width: 40rem; margin: 2rem auto; padding: 0 1rem; }
            .status { color: #666; }
            .posts { list-style: none; padding: 0; }
            input { font: inherit; margin-right: .5rem; }
        </style>
    </head>
    <body></body>
</html>
```

`examples/chat-browser/src/room.rs`:
```rust
//! room -- remote: lives in chat-server

use portalmechanics::objectspell;

use crate::post::Post;

#[objectspell::emitter]
pub trait Room {
    async fn message_posted(post: Post);
    async fn history_replayed(posts: Vec<Post>);
}
```

`examples/chat-browser/src/composer.rs`:
```rust
//! composer -- lives here; turns what is typed into signals for the room

use portalmechanics::objectspell;
use tokio::sync::mpsc::UnboundedReceiver;

/// One message as typed, before the room has it.
pub struct Draft {
    pub author: String,
    pub text: String,
}

#[objectspell::emitter]
pub trait Composer {
    async fn message_sent(author: String, text: String);
}

#[objectspell::state]
pub struct Composer {
    pub drafts: Option<UnboundedReceiver<Draft>>,
}

#[objectspell::receiver]
impl Connector for Composer {
    /// A source component: runs for the life of the page, fed by the UI.
    async fn connected(&mut self) {
        let Some(mut drafts) = self.drafts.take() else {
            return;
        };
        while let Some(draft) = drafts.recv().await {
            self.message_sent(draft.author, draft.text).await;
        }
    }

    async fn disconnected(&self) {}
}
```

`examples/chat-browser/src/chat_view.rs`:
```rust
//! chat_view -- lives here; tells the page what the room and the portal report

use portalmechanics::objectspell;
use tokio::sync::mpsc::UnboundedSender;

use crate::post::Post;

pub enum UiEvent {
    Posted(Post),
    Replayed(Vec<Post>),
    Opened,
    Closed(String),
}

#[objectspell::state]
pub struct ChatView {
    pub ui: Option<UnboundedSender<UiEvent>>,
}

impl ChatView {
    fn tell(&self, event: UiEvent) {
        if let Some(ui) = &self.ui {
            let _ = ui.send(event);
        }
    }
}

#[objectspell::receiver]
impl Room for ChatView {
    async fn message_posted(&self, post: Post) {
        self.tell(UiEvent::Posted(post));
    }

    async fn history_replayed(&self, posts: Vec<Post>) {
        self.tell(UiEvent::Replayed(posts));
    }
}

#[objectspell::receiver]
impl Portal for ChatView {
    async fn opened(&self) {
        self.tell(UiEvent::Opened);
    }

    async fn closed(&self, reason: String) {
        self.tell(UiEvent::Closed(reason));
    }
}
```

`examples/chat-browser/src/app.rs`:
```rust
//! The page: posts, a status line, and a composer.

use std::cell::RefCell;
use std::rc::Rc;

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use wasm_bindgen_futures::spawn_local;
use web_sys::{HtmlInputElement, InputEvent, KeyboardEvent};
use yew::{html, Component, Context, Html, Properties, TargetCast};

use crate::chat_view::UiEvent;
use crate::composer::Draft;
use crate::post::Post;

#[derive(Properties)]
pub struct Props {
    pub drafts: UnboundedSender<Draft>,
    /// Taken once, by the first `create`.
    pub events: Rc<RefCell<Option<UnboundedReceiver<UiEvent>>>>,
}

impl PartialEq for Props {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.events, &other.events)
    }
}

pub enum Msg {
    Event(UiEvent),
    SetAuthor(String),
    SetText(String),
    Send,
}

pub struct App {
    posts: Vec<Post>,
    status: String,
    author: String,
    text: String,
}

impl Component for App {
    type Message = Msg;
    type Properties = Props;

    fn create(ctx: &Context<Self>) -> Self {
        if let Some(mut events) = ctx.props().events.borrow_mut().take() {
            let link = ctx.link().clone();
            spawn_local(async move {
                while let Some(event) = events.recv().await {
                    link.send_message(Msg::Event(event));
                }
            });
        }
        Self {
            posts: Vec::new(),
            status: "connecting…".to_string(),
            author: format!("guest-{:04}", (js_sys::Math::random() * 10_000.0) as u32),
            text: String::new(),
        }
    }

    fn update(&mut self, ctx: &Context<Self>, msg: Self::Message) -> bool {
        match msg {
            Msg::Event(UiEvent::Posted(post)) => self.posts.push(post),
            Msg::Event(UiEvent::Replayed(posts)) => self.posts = posts,
            Msg::Event(UiEvent::Opened) => self.status = "connected".to_string(),
            Msg::Event(UiEvent::Closed(reason)) => {
                self.status = format!("disconnected: {reason} — reload to reconnect");
            }
            Msg::SetAuthor(author) => {
                self.author = author;
                return false;
            }
            Msg::SetText(text) => {
                self.text = text;
                return false;
            }
            Msg::Send => {
                if self.text.trim().is_empty() {
                    return false;
                }
                let text = std::mem::take(&mut self.text);
                let _ = ctx.props().drafts.send(Draft { author: self.author.clone(), text });
            }
        }
        true
    }

    fn view(&self, ctx: &Context<Self>) -> Html {
        let link = ctx.link();
        html! {
            <main>
                <h1>{ "portalmechanics chat" }</h1>
                <p class="status">{ &self.status }</p>
                <ul class="posts">
                    { for self.posts.iter().map(|post| html! {
                        <li><b>{ &post.author }</b>{ ": " }{ &post.text }</li>
                    }) }
                </ul>
                <input
                    placeholder="name"
                    value={ self.author.clone() }
                    oninput={ link.callback(|event: InputEvent| {
                        Msg::SetAuthor(event.target_unchecked_into::<HtmlInputElement>().value())
                    }) }
                />
                <input
                    id="message"
                    placeholder="message"
                    value={ self.text.clone() }
                    oninput={ link.callback(|event: InputEvent| {
                        Msg::SetText(event.target_unchecked_into::<HtmlInputElement>().value())
                    }) }
                    onkeydown={ link.batch_callback(|event: KeyboardEvent| {
                        (event.key() == "Enter").then_some(Msg::Send)
                    }) }
                />
                <button onclick={ link.callback(|_| Msg::Send) }>{ "Send" }</button>
            </main>
        }
    }
}
```

`examples/chat-browser/src/main.rs`:
```rust
//! chat-browser -- one person's side of the chat.
//!
//! - `Composer` lives here and sends what is typed to the room
//! - `Room` lives in chat-server; `ChatView`, here, shows what it posts

mod app;
mod chat_view;
mod composer;
mod post;
mod room;

use std::cell::RefCell;
use std::rc::Rc;

use portalmechanics::Portal;
use portalmechanics::objectspell::Connector;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use wasm_bindgen_futures::spawn_local;

use chat_view::UiEvent;
use composer::Draft;

const DIGEST_URL: &str = "/cert-digest";
const WEBTRANSPORT_PORT: u16 = 4433;

fn main() {
    let (drafts_tx, drafts) = mpsc::unbounded_channel();
    let (events_tx, events) = mpsc::unbounded_channel();

    let failed = events_tx.clone();
    spawn_local(async move {
        if let Err(reason) = run(drafts, events_tx).await {
            let _ = failed.send(UiEvent::Closed(reason));
        }
    });

    yew::Renderer::<app::App>::with_props(app::Props {
        drafts: drafts_tx,
        events: Rc::new(RefCell::new(Some(events))),
    })
    .render();
}

async fn run(drafts: UnboundedReceiver<Draft>, events: UnboundedSender<UiEvent>) -> Result<(), String> {
    let digest = gloo_net::http::Request::get(DIGEST_URL)
        .send()
        .await
        .map_err(|error| error.to_string())?
        .json::<Vec<u8>>()
        .await
        .map_err(|error| error.to_string())?;

    let portal = Portal::dial(server_url(), digest);
    let composer = composer::Composer::init(Some(drafts));
    let view = chat_view::ChatView::init(Some(events));

    Connector::new()
        .connect((portal, composer, view))
        .await
        .map_err(|error| error.to_string())
}

fn server_url() -> String {
    let host = web_sys::window()
        .and_then(|window| window.location().hostname().ok())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    format!("https://{host}:{WEBTRANSPORT_PORT}")
}
```

If Task 9 needed the `__wasm_call_ctors` call, add the same lines to this `main`.

Root `Cargo.toml`: add `"examples/chat-server"` and `"examples/chat-browser"` to `members`,
and `"examples/chat-server"` to `default-members`.

- [ ] **Step 3: Build both sides**

Run:
```bash
cargo clippy -p chat-server -- -D warnings
cargo clippy -p chat-browser --target wasm32-unknown-unknown -- -D warnings
cd examples/chat-browser && trunk build && cd ../..
```
Expected: clean; `examples/chat-browser/dist/index.html` exists.

- [ ] **Step 4: Run it end to end in Chrome**

Stop chief if it is still running (same ports). Start `cargo run -p chat-server` in the background.
In Chrome:
1. Open `http://127.0.0.1:4434/` in tab A and tab B. Both show `connected`.
2. In A, type `hello` in the message field and press Enter. Both A and B list `guest-…: hello`.
3. In B, send `hi back`. Both list both posts, in order.
4. Open tab C. It shows both posts at once (the history replay), and A and B still show exactly
   two posts.
5. Stop chat-server. Every open tab's status changes to `disconnected: … — reload to reconnect`.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock examples/chat-server examples/chat-browser
git commit -m "Add the chat demo"
```

---

### Task 11: Documentation

**Files:**
- Create: `~/lab/portalmechanics-rs/README.md`
- Modify: `portalmechanics/src/lib.rs` (crate docs)
- Modify: `~/lab/objectspell-rs/docs/proposals/distributed-transports.md` (branch `wasm-listeners`)

- [ ] **Step 1: Crate docs** — replace the first line of `portalmechanics/src/lib.rs` with

```rust
//! Link ObjectSpell subsystems — one on a server, any number in browsers — over WebTransport.
//!
//! A subsystem is an ordinary ObjectSpell topology. To listen to a component that lives in
//! another subsystem, declare its emitter and nothing else:
//!
//! ```ignore
//! use portalmechanics::objectspell;
//!
//! #[objectspell::emitter]
//! pub trait Z {
//!     async fn reacted(status: String);
//! }
//! ```
//!
//! With no `struct Z` next to it, `Z` is remote. Receivers listen to it by name as usual, and a
//! [`Portal`] in the topology delivers its signals:
//!
//! ```ignore
//! Connector::new().connect((Portal::listen(config)?, Y::new())).await?;
//! ```
//!
//! Signals of local components declared through the facade go to every connected peer that
//! declares them remote. See the README for the protocol, the examples, and the limitations.
#![warn(missing_docs)]
```

Run: `cargo doc -p portalmechanics --no-deps` and `cargo clippy -p portalmechanics --all-targets -- -D warnings`.
Expected: no `missing_docs` warnings. Add a one-line `///` doc to any public item that is
reported.

- [ ] **Step 2: README** — `README.md`, with these sections, in objectspell-rs's README style
  (short sentences, code first):
  - **Intro (2 sentences):** what it does (ObjectSpell subsystems on a server and in browsers,
    over WebTransport) and that it is a lab proof of concept.
  - **How it reads:** the chief/mate `z.rs` pair from the spec ("How it reads"), and both
    `main.rs` snippets.
  - **Run the examples:**
    - chief/mate: `cd examples/mate && trunk build`, then `cargo run -p chief`, then open
      `http://127.0.0.1:4434` and its console;
    - chat: `cd examples/chat-browser && trunk build`, then `cargo run -p chat-server`, then two
      tabs.
  - **What crosses, and what does not:** Copy the Decisions 3 and 6 and the Errors section of
    the spec as prose. Include the `Portal` channel (`opened()`, `closed(reason)`) and the
    rule that every facade component compiled in must be connected.
  - **Limitations:** the spec's "Out of scope" list as bullets, plus these:
    - a misspelt struct silently makes a component remote (it is reported as an unmatched
      import at session open);
    - a panic in a browser handler stops the whole page's module;
    - the `__wasm_call_ctors` note, if Task 9 needed it.
  - **Design:** a link to `docs/design/2026-10-02-portalmechanics.md`.

  Never call it a port of anything; never call objectspell-rs a port.

- [ ] **Step 3: A pointer from the objectspell proposal** — on branch `wasm-listeners` in
  `~/lab/objectspell-rs`, append to `docs/proposals/distributed-transports.md`:

```markdown
## Prototype: a companion crate

`~/lab/portalmechanics-rs` tries the "companion crate" side of the first open question, for
browsers over WebTransport rather than a broker. It needs one core change — listeners that run
on the browser's event loop (`ListenerHandle`) — and nothing else: a facade module re-exports
this crate with its own `emitter`, and remote components enter a topology as ordinary
components implementing `AnyState`. What it learns about naming contracts (signatures compared
at session open) applies here too.
```

- [ ] **Step 4: Final verification, all of it**

```bash
cd ~/lab/objectspell-rs && cargo test --workspace && cargo clippy --workspace --all-targets -- -D warnings
cd ~/lab/portalmechanics-rs && cargo test && cargo clippy --all-targets -- -D warnings
cargo clippy -p portalmechanics -p mate -p chat-browser --target wasm32-unknown-unknown -- -D warnings
```
Expected: everything green. Re-run the Task 10 Step 4 browser check once more on the final tree.

- [ ] **Step 5: Commit both repos**

```bash
cd ~/lab/portalmechanics-rs && git add README.md portalmechanics/src/lib.rs
git commit -m "Write the README and the crate documentation"
cd ~/lab/objectspell-rs && git add docs/proposals/distributed-transports.md
git commit -m "Point the transports proposal at the portalmechanics prototype"
```
