# portalcraft Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let ObjectSpell subsystems — one on a server, any number in browsers — exchange signals
over WebTransport, where a subsystem declares a component living elsewhere by its contract
(`#[portalcraft::emitter]`) and every other component stays plain objectspell.

**Architecture:**
- **objectspell gains two things:** listeners that run on the browser's event loop, and an
  optional `serde` feature. With that feature, every emitter registers an erased-serde encoder for
  its signals; a signal with a parameter that is not `Serialize` stays local.
- **portalcraft adds the rest:**
  - a contract macro, which registers a decoder;
  - a `Portal` placed explicitly in `connect((…, web, Portal::new()))`. It is an objectspell
    state, so the application configures it with a receiver written on it
    (`impl Web for Portal`, calling `listen` or `dial`). It brings one stand-in component per
    contract, exports local signals to the sessions that import them, and injects decoded remote
    signals through the stand-ins.
- **Sessions** exchange postcard frames over one WebTransport bidirectional stream: `wtransport` on
  the server, and the browser's own WebTransport in wasm.

**Tech Stack:**
- Rust (edition 2024 here; objectspell stays on 2021);
- objectspell (local branch `portalcraft`), erased-serde 0.4, serde + postcard, syn/quote, tokio;
- `wtransport` 0.7.2 on the server; in the browser, `web-sys` 0.3.106 WebTransport with
  `wasm-bindgen-futures`;
- for the demos: Yew 0.22 + Trunk 0.21, and axum 0.8 to serve the page.

**Spec:** `docs/design/2026-10-02-portalcraft.md` (revised 2026-10-19 from Max's notes,
approved).

## Global Constraints

- Lab proof of concept: every crate has `publish = false`; nothing is published.
- objectspell is a path dependency, `../../objectspell-rs/objectspell` (from the examples,
  `../../../../objectspell-rs/objectspell`). `~/lab/objectspell-rs` must be on branch `portalcraft`
  while building.
- objectspell's default build is unchanged: the `serde` feature is off by default, and
  `wasm-bindgen-futures` is a `cfg(target_arch = "wasm32")` dependency only.
- Contracts use `#[portalcraft::emitter]`. Local components use plain `#[objectspell::…]`
  attributes and are never edited for portalcraft.
- Wire constants: `PROTOCOL = 1`, `MAX_FRAME_LEN = 64 * 1024`, 4-byte big-endian length prefix.
- Demo ports: WebTransport `127.0.0.1:4433` (UDP), HTTP `127.0.0.1:4434` (page + `/cert-digest`).
- web-sys WebTransport needs `--cfg=web_sys_unstable_apis` for `wasm32-unknown-unknown`.
- The library never panics on data that came from the network; such data closes the session.
- Prose (README, docs, doc comments) is concise and plain; never describe anything as "a port of"
  another project.
- Commit messages are a single imperative line, such as `Add the wire format`, with no body and
  no trailers. Git identity is already set per repo.
- Run `cargo fmt --all` before each commit; objectspell-rs's CI checks formatting.

## Review Focus

These are the seven failure modes most likely to bite that no feature test would naturally
exercise. Each is pinned by a test in the task named.

1. **A browser tab that goes away** (closed, killed, or cut off). The server must end that
   session, emit `Portal.closed`, and stop sending to it. Task 8:
   `a_peer_that_closes_is_closed_on_the_server` pins a peer that closes its connection. One that
   goes silent instead is closed by the 10 s idle timeout set in `native::bind`; a wtransport
   client cannot fake that, since dropping one sends a close.
2. **A crossing signal emitted while no browser is connected.** It must be dropped quietly, with
   nothing queued and no panic. Task 6: `exporting_with_no_sessions_sends_nothing`.
3. **Two browsers, only one importing a channel.** Only that one may receive it. Task 6:
   `an_export_reaches_only_the_sessions_that_import_it`.
4. **A peer sending a route its contract does not declare** (drift between subsystems). The
   session must be refused with a reason naming the route, never a panic. Task 6:
   `a_route_the_contract_does_not_declare_is_refused`; Task 7:
   `an_undecodable_signal_ends_the_session`.
5. **A frame split across reads, or several frames in one read.** It must be reassembled exactly.
   Task 3: `decodes_frames_split_across_chunks` and `decodes_several_frames_in_one_chunk`.
6. **A receiver written on the Portal.** It must run, and be validated like any other receiver,
   while the Portal's own dispatchers are not. Task 8:
   `a_receiver_written_on_the_portal_makes_it_listen` and
   `a_receiver_on_the_portal_missing_part_of_its_channel_is_rejected`.
7. **A signal that hands over a channel.** It must compile with the `serde` feature, stay out of
   the hello, and never be sent. Task 2:
   `a_route_with_a_parameter_that_is_not_serialize_stays_local`; Task 6:
   `a_route_that_stays_local_is_never_sent`.

## File Structure

```
~/lab/objectspell-rs (branch portalcraft)
  objectspell/src/listener.rs        NEW  ListenerHandle: Tokio task, or the browser's event loop
  objectspell/src/encoding.rs        NEW  EncoderRegistration, the Serialize probe (feature "serde")
  objectspell/src/lib.rs             module + the two cfg variants of `__encoders!`
  objectspell/src/{any_state,state,connector}.rs      use ListenerHandle
  objectspell-macros/src/lib.rs      start_listener type; emit `objectspell::__encoders!`
  objectspell/tests/{listener,encoding}.rs            NEW
  objectspell/Cargo.toml, CHANGELOG.md, docs/proposals/distributed-transports.md

~/lab/portalcraft-rs
  Cargo.toml, .cargo/config.toml, LICENSE, README.md
  portalcraft/src/
    lib.rs        modules, re-exports, `__private` for the macro, crate docs
    wire.rs       frames; Hello / Envelope / Message
    registry.rs   ContractRegistration, spec_of, encode/decode helpers, CodecError
    handshake.rs  agree(ours, theirs) -> Agreement
    stand_in.rs   Injector + StandIn (a component fed from outside)
    hub.rs        sessions, export fan-out, inbound delivery, Portal signals, shutdown flag
    session.rs    one session over in-memory pipes
    portal.rs     Portal (Connectable, an objectspell state) + export and shutdown dispatchers
    native.rs     Portal::listen(addr), wtransport accept loop, graceful close   cfg(not wasm32)
    browser.rs    Portal::dial(url, digest), web-sys WebTransport               cfg(wasm32)
    testing.rs    hand-written fixtures                                          cfg(test)
  portalcraft/tests/{common/mod.rs,contracts.rs,wiring.rs,portal_wiring.rs,native_session.rs,shutdown.rs}
  portalcraft-macros/src/lib.rs      the contract macro
  examples/simple/{server,browser}, examples/chat/{server,browser}
```

---

### Task 1: Run objectspell listeners in the browser (objectspell-rs, new branch `portalcraft`)

**Files:**
- Create: `~/lab/objectspell-rs/objectspell/src/listener.rs`, `objectspell/tests/listener.rs`
- Modify: `objectspell/src/lib.rs`, `objectspell/src/any_state.rs:3,12`, `objectspell/src/state.rs:6,155-167`, `objectspell/src/connector.rs:104-117`, `objectspell-macros/src/lib.rs:292`, `objectspell/Cargo.toml`, `CHANGELOG.md`

**Interfaces:**
- Produces `objectspell::ListenerHandle`:
  - `pub fn spawn<F: Future<Output = ()> + Send + 'static>(F) -> Self` natively;
  - `pub fn spawn<F: Future<Output = ()> + 'static>(F) -> Self` on wasm32;
  - `pub async fn finished(self)`.
- Produces `AnyState::start_listener(&self) -> Option<ListenerHandle>`.

- [ ] **Step 1: Branch**

```bash
cd ~/lab/objectspell-rs && git status --short && git switch -c portalcraft
```
Expected: clean tree, `Switched to a new branch 'portalcraft'`.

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
Expected: compile error, `no ListenerHandle in the root`.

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

- [ ] **Step 5: Export it** — `objectspell/src/lib.rs`: after `pub mod emitter;` add

```rust
/// Running a listener on this target's executor.
pub mod listener;
```
and after `pub use emitter::EmitterCore;` add `pub use listener::ListenerHandle;`.

- [ ] **Step 6: Use it wherever a `JoinHandle` was**

- `objectspell/src/any_state.rs`: replace `use tokio::task::JoinHandle;` with
  `use crate::listener::ListenerHandle;`, and replace the method with
  ```rust
      /// Start the signal listening loop.
      async fn start_listener(&self) -> Option<ListenerHandle>;
  ```
- `objectspell/src/state.rs`: replace `use tokio::task::JoinHandle;` with
  `use crate::listener::ListenerHandle;`. Give `spawn_listener` the return type
  `Option<ListenerHandle>`, and make its spawn
  ```rust
          Some(ListenerHandle::spawn(async move {
              Self::listen(rx, dispatchers, is_stopped).await;
          }))
  ```
- `objectspell/src/connector.rs`: the final loop becomes
  ```rust
          for handle in handles {
              handle.finished().await;
          }
  ```
- `objectspell-macros/src/lib.rs:292`: the generated method becomes
  `async fn start_listener(&self) -> Option<objectspell::ListenerHandle> {`.
- `objectspell/Cargo.toml`: after `[dependencies]`, add
  ```toml
  [target.'cfg(target_arch = "wasm32")'.dependencies]
  wasm-bindgen-futures = "0.4"
  ```

- [ ] **Step 7: Run the whole suite, build for the browser, lint**

```bash
cargo test --workspace
cargo build -p objectspell --target wasm32-unknown-unknown
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p objectspell --target wasm32-unknown-unknown -- -D warnings
cargo fmt --all --check
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
```
Expected: everything passes. `finished_resolves_even_if_the_task_panicked` prints a panic
message to stderr, and that is expected.

- [ ] **Step 7b: Run a topology in Chrome** (throwaway, never committed; the controller runs it
  with Claude in Chrome)

The builds above prove that objectspell compiles for wasm32, not that it runs there. This runs
listeners on the page's event loop, receivers found through `inventory`, and connect and
disconnect. Make a Trunk crate in a scratch directory outside both repos.

`Cargo.toml`:
```toml
[package]
name = "objectspell-smoke"
version = "0.1.0"
edition = "2024"
publish = false

[workspace]

[dependencies]
objectspell = { path = "/Users/signaldetect/lab/objectspell-rs/objectspell" }
wasm-bindgen = "0.2.129"
wasm-bindgen-futures = "0.4.79"
web-sys = { version = "0.3.106", features = ["console"] }
```

`index.html`:
```html
<!DOCTYPE html>
<html>
    <head><meta charset="utf-8" /><title>objectspell smoke</title></head>
    <body></body>
</html>
```

`src/main.rs`:
```rust
use objectspell::Connector;

#[objectspell::emitter]
pub trait Pinger {
    async fn pinged(n: u32);
}

#[objectspell::state]
pub struct Pinger {}

#[objectspell::receiver]
impl Connector for Pinger {
    async fn connected(&self) {
        self.pinged(1).await;
    }

    async fn disconnected(&self) {}
}

#[objectspell::state]
pub struct Logger {}

#[objectspell::receiver]
impl Pinger for Logger {
    async fn pinged(&self, n: u32) {
        web_sys::console::log_1(&format!("pinged {n}").into());
    }
}

#[objectspell::receiver]
impl Pinger for Connector {
    async fn pinged(&self, _n: u32) {
        self.disconnect().await;
    }
}

fn main() {
    wasm_bindgen_futures::spawn_local(async {
        match Connector::new().connect((Pinger::default(), Logger::default())).await {
            Ok(()) => web_sys::console::log_1(&"disconnected".into()),
            Err(error) => web_sys::console::error_1(&error.to_string().into()),
        }
    });
}
```

Run `trunk build`, then serve the build in the background with
`python3 -m http.server 8090 --bind 127.0.0.1 --directory dist`. Open `http://127.0.0.1:8090/` in
a new tab and read the console.

Expected: `pinged 1`, then `disconnected`.

If the console shows `disconnected` alone, the module's constructors did not run. Nothing that
registers through `inventory` exists then: no receivers, so the topology has nothing to run, and
no wiring error appears either. Call them first thing in `main`, as `inventory`'s documentation
prescribes (repeated calls are harmless), and run it again:
```rust
#[cfg(target_family = "wasm")]
unsafe extern "C" {
    fn __wasm_call_ctors();
}

fn main() {
    #[cfg(target_family = "wasm")]
    unsafe { __wasm_call_ctors() };
    // …
}
```
Then record the outcome in this plan, in Task 10 Step 4: whether the browser `main`s of Tasks 10
and 11 need the call. Stop the server and delete the scratch crate.

- [ ] **Step 8: Changelog** — in `CHANGELOG.md`, below the intro paragraph, add

```markdown
## Unreleased

### Changed

- **Listeners run in browsers.** On `wasm32` a listener is spawned onto the browser's event loop
  rather than Tokio. `AnyState::start_listener` now returns `Option<ListenerHandle>`; code that
  implements `AnyState` by hand must follow. Components written with the macros are unaffected.
```

- [ ] **Step 9: Commit**

```bash
git add -A objectspell objectspell-macros CHANGELOG.md Cargo.lock
git commit -m "Run listeners on the browser's event loop on wasm32"
```

---

### Task 2: The `serde` feature — every emitter registers an encoder (objectspell-rs)

**Files:**
- Create: `objectspell/src/encoding.rs`, `objectspell/tests/encoding.rs`
- Modify: `objectspell/src/lib.rs`, `objectspell-macros/src/lib.rs:89-167`, `objectspell/Cargo.toml`, `CHANGELOG.md`

**Interfaces:**
- Produces, under the `serde` feature, `objectspell::encoding` (all `pub`):
  - `type Encoded = Box<dyn erased_serde::Serialize + Send + Sync>`;
  - `RouteParams { name: &'static str, params: &'static [&'static str] }`;
  - `EncoderRegistration { channel: &'static str, routes: &'static [RouteParams], serializable: fn(&str) -> bool, encode: fn(&Signal) -> Result<Encoded, EncodeError> }`;
  - `encoders() -> impl Iterator<Item = &'static EncoderRegistration>`;
  - `EncodeError { channel: String, route: String, reason: String }` (`Display` + `Error`);
  - `argument<T: Any + Clone>(&Signal, &str) -> Result<T, EncodeError>`;
  - `unknown_route(&Signal) -> EncodeError` and `local_route(&Signal) -> EncodeError`;
  - hidden, for the macro: `Probe<T>` and its two traits, `ViaSerde` (on `Probe<T>`, for a
    `Serialize` tuple) and `LocalOnly` (on `&Probe<T>`, the fallback).
- Produces `objectspell::__encoders!` (hidden): a no-op without the feature.

- [ ] **Step 1: Write the failing test** — `objectspell/tests/encoding.rs`

```rust
//! With the `serde` feature, every emitter registers an encoder for its signals.

#![cfg(feature = "serde")]

use objectspell::encoding::{encoders, EncoderRegistration};
use objectspell::Signal;

#[objectspell::emitter]
pub trait Reporter {
    async fn reported(text: String, count: u32);
    async fn idled();
}

#[objectspell::state]
pub struct Reporter {}

fn reporter() -> &'static EncoderRegistration {
    encoders()
        .find(|registration| registration.channel == "Reporter")
        .expect("Reporter registers an encoder")
}

#[test]
fn routes_and_parameters_are_registered_in_declaration_order() {
    let routes: Vec<(&str, &[&str])> =
        reporter().routes.iter().map(|route| (route.name, route.params)).collect();

    assert_eq!(routes, [("reported", &["text", "count"][..]), ("idled", &[][..])]);
}

#[test]
fn arguments_are_encoded_as_a_tuple_in_declaration_order() {
    let signal = Signal::new("Reporter", "reported")
        .with_param("text", "hello".to_string())
        .with_param("count", 3u32);

    let encoded = (reporter().encode)(&signal).unwrap();

    assert_eq!(serde_json::to_string(&encoded).unwrap(), r#"["hello",3]"#);
}

#[test]
fn a_signal_without_arguments_encodes_as_unit() {
    let encoded = (reporter().encode)(&Signal::new("Reporter", "idled")).unwrap();

    assert_eq!(serde_json::to_string(&encoded).unwrap(), "null");
}

#[test]
fn an_argument_of_another_type_is_an_error_not_a_panic() {
    let signal = Signal::new("Reporter", "reported")
        .with_param("text", "hello".to_string())
        .with_param("count", "three".to_string());

    let error = (reporter().encode)(&signal).err().expect("an error");

    assert_eq!(error.to_string(), "Reporter.reported: no argument `count` of type `u32`");
}

#[test]
fn an_undeclared_route_is_an_error() {
    let error = (reporter().encode)(&Signal::new("Reporter", "vanished")).err().expect("an error");

    assert_eq!(error.to_string(), "Reporter.vanished: not a signal this channel declares");
}

#[test]
fn the_connector_registers_one_too() {
    assert!(encoders().any(|registration| registration.channel == "Connector"));
}

/// Hands a channel to a neighbour: a sender is not `Serialize`.
#[objectspell::emitter]
pub trait Handover {
    async fn handed(link: objectspell::tokio::sync::mpsc::UnboundedSender<u32>);
    async fn said(text: String);
}

#[objectspell::state]
pub struct Handover {}

#[test]
fn every_declared_route_of_a_serialisable_emitter_is_serializable() {
    assert!((reporter().serializable)("reported"));
    assert!((reporter().serializable)("idled"));
    assert!(!(reporter().serializable)("vanished"));
}

#[test]
fn a_route_with_a_parameter_that_is_not_serialize_stays_local() {
    let handover = encoders()
        .find(|registration| registration.channel == "Handover")
        .expect("Handover registers an encoder");
    let (link, _) = objectspell::tokio::sync::mpsc::unbounded_channel::<u32>();

    assert!(!(handover.serializable)("handed"));
    assert!((handover.serializable)("said"));
    let error = (handover.encode)(&Signal::new("Handover", "handed").with_param("link", link))
        .err()
        .expect("an error");
    assert_eq!(error.to_string(), "Handover.handed: stays local: a parameter is not Serialize");
}
```

`objectspell/Cargo.toml`:
```toml
[dependencies]
# …existing…
serde = { version = "1", optional = true }
erased-serde = { version = "0.4", optional = true }

[features]
# Every emitter also registers an encoder for its signals; see `objectspell::encoding`.
serde = ["dep:serde", "dep:erased-serde"]

[dev-dependencies]
# …existing…
serde_json = "1"
```

- [ ] **Step 2: Run it to see it fail**

Run: `cargo test -p objectspell --features serde --test encoding`
Expected: compile error, `could not find encoding in objectspell`.

- [ ] **Step 3: Add `objectspell/src/encoding.rs`**

```rust
//! Encoders for every emitter's signals, so they can leave the process.
//!
//! Only with the `serde` feature. Every `#[objectspell::emitter]` then registers an
//! [`EncoderRegistration`] whose `encode` turns one of its signals into a value any serde
//! serialiser accepts: the arguments as a tuple, in declaration order. The format is the
//! caller's choice.
//!
//! A route whose parameters are not all `serde::Serialize` gets no encoder: `serializable`
//! reports it, and `encode` returns an error for it. That is decided where each emitter is
//! declared, by autoref specialization on the tuple of its argument types, so components that
//! hand each other channels or handles still compile.

use std::any::Any;
use std::fmt;
use std::marker::PhantomData;

use crate::signal::Signal;

/// A signal's arguments, ready for any serde serialiser.
pub type Encoded = Box<dyn erased_serde::Serialize + Send + Sync>;

/// One signal's name and its parameter names, in declaration order.
pub struct RouteParams {
    /// The signal's name.
    pub name: &'static str,
    /// Its parameter names.
    pub params: &'static [&'static str],
}

/// What each emitter registers when the `serde` feature is on.
pub struct EncoderRegistration {
    /// The emitting component's name.
    pub channel: &'static str,
    /// Its signals, in declaration order.
    pub routes: &'static [RouteParams],
    /// Whether this declared signal's parameters are all `Serialize`; `false` for any other name.
    pub serializable: fn(&str) -> bool,
    /// One of its signals, as a serialisable tuple of arguments.
    pub encode: fn(&Signal) -> Result<Encoded, EncodeError>,
}

inventory::collect!(EncoderRegistration);

/// Every encoder compiled into this binary.
pub fn encoders() -> impl Iterator<Item = &'static EncoderRegistration> {
    inventory::iter::<EncoderRegistration>.into_iter()
}

/// A signal that could not be encoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodeError {
    /// The channel it was on.
    pub channel: String,
    /// The signal's name.
    pub route: String,
    /// What went wrong.
    pub reason: String,
}

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}: {}", self.channel, self.route, self.reason)
    }
}

impl std::error::Error for EncodeError {}

/// Read one argument for encoding. A missing or differently typed argument is an error.
pub fn argument<T: Any + Clone>(signal: &Signal, name: &str) -> Result<T, EncodeError> {
    signal.param::<T>(name).ok_or_else(|| EncodeError {
        channel: signal.channel.clone(),
        route: signal.route.clone(),
        reason: format!("no argument `{name}` of type `{}`", std::any::type_name::<T>()),
    })
}

/// The error for a signal its channel does not declare.
pub fn unknown_route(signal: &Signal) -> EncodeError {
    EncodeError {
        channel: signal.channel.clone(),
        route: signal.route.clone(),
        reason: "not a signal this channel declares".to_string(),
    }
}

/// The error for a signal with a parameter that is not `Serialize`.
pub fn local_route(signal: &Signal) -> EncodeError {
    EncodeError {
        channel: signal.channel.clone(),
        route: signal.route.clone(),
        reason: "stays local: a parameter is not Serialize".to_string(),
    }
}

/// Asks, where `__encoders!` expands, whether the argument tuple `T` is `Serialize`.
///
/// Called as `(&Probe::<T>(PhantomData)).boxed(..)`. Method lookup tries `Probe<T>` before
/// `&Probe<T>`, so [`ViaSerde`] wins whenever its bound holds, and [`LocalOnly`] answers
/// otherwise. `T` is concrete at the call, so this needs no unstable specialization.
#[doc(hidden)]
pub struct Probe<T>(pub PhantomData<T>);

/// The answer for a `Serialize` argument tuple.
#[doc(hidden)]
pub trait ViaSerde {
    /// The argument tuple.
    type Args;
    /// Whether the tuple can be encoded.
    fn serializable(&self) -> bool;
    /// The tuple, boxed for encoding, if it can be.
    fn boxed(&self, args: Self::Args) -> Option<Encoded>;
}

impl<T: serde::Serialize + Send + Sync + 'static> ViaSerde for Probe<T> {
    type Args = T;

    fn serializable(&self) -> bool {
        true
    }

    fn boxed(&self, args: T) -> Option<Encoded> {
        Some(Box::new(args))
    }
}

/// The answer for any other argument tuple.
#[doc(hidden)]
pub trait LocalOnly {
    /// The argument tuple.
    type Args;
    /// Whether the tuple can be encoded.
    fn serializable(&self) -> bool;
    /// The tuple, boxed for encoding, if it can be.
    fn boxed(&self, args: Self::Args) -> Option<Encoded>;
}

impl<T> LocalOnly for &Probe<T> {
    type Args = T;

    fn serializable(&self) -> bool {
        false
    }

    fn boxed(&self, _args: T) -> Option<Encoded> {
        None
    }
}
```

- [ ] **Step 4: The module and both variants of `__encoders!`** — `objectspell/src/lib.rs`, after
  the `pub mod emitter;` block, add

```rust
/// Encoders for every emitter's signals (feature `serde`).
#[cfg(feature = "serde")]
pub mod encoding;
```

and at the end of the file:

```rust
/// Registers an encoder for one emitter's signals. Called by `#[objectspell::emitter]`.
///
/// A proc-macro cannot see this crate's features, so the macro always calls this, and the
/// feature decides what it expands to.
#[doc(hidden)]
#[cfg(feature = "serde")]
#[macro_export]
macro_rules! __encoders {
    ($channel:literal, [$($route:literal => ($($param:literal : $ty:ty),*)),* $(,)?]) => {
        $crate::inventory::submit! {
            $crate::encoding::EncoderRegistration {
                channel: $channel,
                routes: &[$($crate::encoding::RouteParams { name: $route, params: &[$($param),*] }),*],
                serializable: |route| {
                    #[allow(unused_imports)]
                    use $crate::encoding::{LocalOnly as _, ViaSerde as _};
                    match route {
                        $($route => (&$crate::encoding::Probe::<($($ty,)*)>(::core::marker::PhantomData))
                            .serializable(),)*
                        _ => false,
                    }
                },
                encode: |signal| {
                    #[allow(unused_imports)]
                    use $crate::encoding::{LocalOnly as _, ViaSerde as _};
                    match signal.route.as_str() {
                        $($route => (&$crate::encoding::Probe::<($($ty,)*)>(::core::marker::PhantomData))
                            .boxed(($($crate::encoding::argument::<$ty>(signal, $param)?,)*))
                            .ok_or_else(|| $crate::encoding::local_route(signal)),)*
                        _ => Err($crate::encoding::unknown_route(signal)),
                    }
                },
            }
        }
    };
}

/// Without the `serde` feature there are no encoders.
#[doc(hidden)]
#[cfg(not(feature = "serde"))]
#[macro_export]
macro_rules! __encoders {
    ($($anything:tt)*) => {};
}
```

- [ ] **Step 5: Emit the call from every emitter** — `objectspell-macros/src/lib.rs`, in `emitter`:

  - Next to `let mut route_names = Vec::new();`, add `let mut encoder_routes = Vec::new();`.
  - Next to `let mut with_params = Vec::new();`, add `let mut encoder_params = Vec::new();`.
  - Inside the parameter loop, after the `with_params.push(…)` line, add
    `encoder_params.push(quote! { #p_name_str: #ty });`.
  - After the parameter loop (before `let attrs = &method.attrs;`), add
    `encoder_routes.push(quote! { #sig_name_str => (#(#encoder_params),*) });`.
  - In `gen`, after the `EmitterRegistration` submission, add
    ```rust
            objectspell::__encoders! { #channel_name, [#(#encoder_routes),*] }
    ```
    and define `let channel_name = name.to_string();` just before `let gen = …`.

- [ ] **Step 6: Run the tests, with and without the feature**

```bash
cargo test -p objectspell --features serde
cargo test --workspace
```
Expected: with the feature, all pass, including 8 in `encoding`. Without it, all pass and
`encoding` runs no tests. An emitter with a parameter that is not `Serialize` (`Handover`)
compiles either way.

- [ ] **Step 7: Build for the browser and lint every combination**

```bash
cargo build -p objectspell --target wasm32-unknown-unknown --features serde
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p objectspell --all-targets --features serde -- -D warnings
cargo clippy -p objectspell --target wasm32-unknown-unknown --features serde -- -D warnings
cargo fmt --all --check
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p objectspell --features serde
```
Expected: all clean.

- [ ] **Step 8: Changelog** — under `## Unreleased`, add an `### Added` section

```markdown
### Added

- **The `serde` feature.** Every emitter also registers an encoder that turns one of its signals
  into a serialisable tuple of arguments (`objectspell::encoding`). Off by default. A signal
  with a parameter that is not `serde::Serialize` gets no encoder, and `serializable` says so.
```

- [ ] **Step 9: Commit**

```bash
git add -A objectspell objectspell-macros CHANGELOG.md Cargo.lock
git commit -m "Add the serde feature: emitters register encoders"
```

---

### Task 3: portalcraft workspace and the wire format

**Files:**
- Create: `~/lab/portalcraft-rs/Cargo.toml`, `.cargo/config.toml`, `LICENSE`, `portalcraft/Cargo.toml`, `portalcraft/src/lib.rs`, `portalcraft/src/wire.rs`
- Modify: `.gitignore`

**Interfaces:**
- Produces, in `portalcraft::wire` (all `pub`):
  - `PROTOCOL: u16 = 1` and `MAX_FRAME_LEN: usize`;
  - `encode_frame(&[u8]) -> Result<Vec<u8>, String>`;
  - `FrameDecoder::default()` with `push(&mut self, &[u8]) -> Result<Vec<Vec<u8>>, String>`;
  - `ChannelSpec { channel: String, routes: Vec<RouteSig> }` and
    `RouteSig { name: String, params: Vec<String> }`;
  - `Hello { protocol: u16, imports: Vec<ChannelSpec>, exports: Vec<ChannelSpec> }`;
  - `Envelope { channel: String, route: String, payload: Vec<u8> }`;
  - `enum Message { Hello(Hello), Signal(Envelope) }`, with
    `to_frame(&self) -> Result<Vec<u8>, String>` and
    `from_payload(&[u8]) -> Result<Message, String>`.

- [ ] **Step 1: Workspace files**

`Cargo.toml`:
```toml
[workspace]
resolver = "3"
members = [
    "portalcraft",
]
default-members = [
    "portalcraft",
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

`.gitignore`: each demo's Trunk build lands in `examples/<demo>/browser/dist`, one level deeper
than the existing `/examples/*/dist` reaches:
```gitignore
/target
/examples/*/*/dist
```

`LICENSE`: `cp ~/lab/objectspell-rs/LICENSE LICENSE`.

`portalcraft/Cargo.toml`:
```toml
[package]
name = "portalcraft"
description = "Link ObjectSpell subsystems, on a server and in browsers, over WebTransport."
version.workspace = true
edition.workspace = true
rust-version.workspace = true
license.workspace = true
authors.workspace = true
publish.workspace = true

[dependencies]
objectspell = { path = "../../objectspell-rs/objectspell", features = ["serde"] }
serde = { version = "1", features = ["derive"] }
postcard = { version = "1", features = ["alloc"] }
tracing = "0.1"
tokio = { version = "1", features = ["sync", "macros"] }

[dev-dependencies]
tokio = { version = "1", features = ["rt-multi-thread", "macros", "time"] }
```

`portalcraft/src/lib.rs`:
```rust
//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

pub mod wire;
```

- [ ] **Step 2: Write the failing tests** — end of `portalcraft/src/wire.rs`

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
                channel: "App".into(),
                routes: vec![RouteSig { name: "completed".into(), params: vec![] }],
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
            channel: "App".into(),
            route: "something_happened".into(),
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

Run: `cargo test -p portalcraft wire`
Expected: compile errors (`encode_frame`, `FrameDecoder`, `Message` not found). Make sure
objectspell-rs is on branch `portalcraft`: the `serde` feature has to exist.

- [ ] **Step 4: Implement** — `portalcraft/src/wire.rs`, above the tests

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
    /// Contracts: remote components this side listens to.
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

Run: `cargo test -p portalcraft wire`
Expected: 7 passed.

- [ ] **Step 6: Commit**

```bash
git add -A Cargo.toml Cargo.lock .cargo .gitignore LICENSE portalcraft
git commit -m "Add the workspace and the wire format"
```

---

### Task 4: Contract registrations, encoding, and the hello agreement

**Files:**
- Create: `portalcraft/src/registry.rs`, `portalcraft/src/handshake.rs`, `portalcraft/src/testing.rs`
- Modify: `portalcraft/src/lib.rs`

**Interfaces:**
- Consumes: `wire::{ChannelSpec, RouteSig, Hello, PROTOCOL}`, and from objectspell
  `encoding::{EncoderRegistration, RouteParams, encoders, argument, Encoded}`.
- Produces, in `portalcraft::registry` (all `pub`):
  - `pub use objectspell::encoding::{EncoderRegistration, RouteParams}`;
  - `ContractRegistration { channel: &'static str, routes: &'static [RouteParams], decode: fn(&str, &[u8]) -> Result<Signal, CodecError> }`,
    with `spec(&self) -> ChannelSpec`;
  - `contracts() -> impl Iterator<Item = &'static ContractRegistration>`;
  - `exportable() -> impl Iterator<Item = &'static EncoderRegistration>`: every encoder except
    the `Connector`'s;
  - `spec_of(channel: &str, routes: &[RouteParams]) -> ChannelSpec`;
  - `export_spec(&EncoderRegistration) -> ChannelSpec`: the same, keeping only the routes that
    cross (`serializable`);
  - `encode(&EncoderRegistration, &Signal) -> Result<Vec<u8>, CodecError>`;
  - `decode_args<T: DeserializeOwned>(channel: &str, route: &str, &[u8]) -> Result<T, CodecError>`;
  - `unknown_route(channel: &str, route: &str) -> CodecError`;
  - `CodecError { channel: String, route: String, reason: String }`, with `Display` and `Error`.
- Produces `crate::handshake::agree(ours: &Hello, theirs: &Hello) -> Result<Agreement, String>`,
  where `Agreement { send: BTreeSet<String>, receive: BTreeSet<String>, unmatched: Vec<String> }`.
- Produces `crate::testing` (tests only), with three helpers:
  - `BELL: EncoderRegistration`, which is local, with `rang(times: u32)` and `wired(rope)`,
    which stays local;
  - `PINGER: ContractRegistration`, which is remote, with `pinged(n: u32)` and `armed()`;
  - `spec(channel, &[(route, &[params])]) -> ChannelSpec`.

- [ ] **Step 1: Fixtures** — `portalcraft/src/testing.rs`

```rust
//! Registrations written by hand, standing in for what objectspell and the contract macro
//! generate.

use objectspell::encoding::{argument, Encoded, EncoderRegistration, RouteParams};
use objectspell::Signal;

use crate::registry::{decode_args, unknown_route, ContractRegistration};
use crate::wire::{ChannelSpec, RouteSig};

/// A local component's encoder, as objectspell's `serde` feature registers it. `wired` hands
/// over something that is not `Serialize`, so it stays local.
pub(crate) static BELL: EncoderRegistration = EncoderRegistration {
    channel: "Bell",
    routes: &[
        RouteParams { name: "rang", params: &["times"] },
        RouteParams { name: "wired", params: &["rope"] },
    ],
    serializable: |route| route == "rang",
    encode: |signal| match signal.route.as_str() {
        "rang" => Ok(Box::new((argument::<u32>(signal, "times")?,)) as Encoded),
        "wired" => Err(objectspell::encoding::local_route(signal)),
        _ => Err(objectspell::encoding::unknown_route(signal)),
    },
};

/// A contract, as `#[portalcraft::emitter]` registers it.
pub(crate) static PINGER: ContractRegistration = ContractRegistration {
    channel: "Pinger",
    routes: &[
        RouteParams { name: "pinged", params: &["n"] },
        RouteParams { name: "armed", params: &[] },
    ],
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

- [ ] **Step 2: Write the failing registry tests** — end of `portalcraft/src/registry.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{spec, BELL, PINGER};

    #[test]
    fn a_contract_spec_sorts_routes_and_keeps_parameter_order() {
        assert_eq!(PINGER.spec(), spec("Pinger", &[("armed", &[]), ("pinged", &["n"])]));
    }

    #[test]
    fn a_local_channel_exports_only_the_routes_that_cross() {
        assert_eq!(export_spec(&BELL), spec("Bell", &[("rang", &["times"])]));
    }

    #[test]
    fn a_local_signal_encodes_as_a_postcard_tuple() {
        let signal = Signal::new("Bell", "rang").with_param("times", 3u32);

        assert_eq!(encode(&BELL, &signal).unwrap(), postcard::to_allocvec(&(3u32,)).unwrap());
    }

    #[test]
    fn a_local_argument_of_another_type_is_an_error_not_a_panic() {
        let signal = Signal::new("Bell", "rang").with_param("times", "twice".to_string());

        let error = encode(&BELL, &signal).unwrap_err();

        assert_eq!((error.channel.as_str(), error.route.as_str()), ("Bell", "rang"));
        assert!(error.reason.contains("`times`"), "{error}");
    }

    #[test]
    fn a_contract_decodes_a_postcard_tuple() {
        let bytes = postcard::to_allocvec(&(7u32,)).unwrap();

        let signal = (PINGER.decode)("pinged", &bytes).unwrap();

        assert_eq!((signal.channel.as_str(), signal.route.as_str()), ("Pinger", "pinged"));
        assert_eq!(signal.param::<u32>("n"), Some(7));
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

    #[test]
    fn the_connector_is_never_exported() {
        assert!(objectspell::encoding::encoders().any(|r| r.channel == "Connector"));
        assert!(exportable().all(|r| r.channel != "Connector"));
    }
}
```

- [ ] **Step 3: Write the failing handshake tests** — end of `portalcraft/src/handshake.rs`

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

        assert_eq!(
            agree(&ours, &theirs).unwrap_err(),
            "channel Pinger is declared differently: pinged(n) here, pinged(count) there"
        );
    }

    #[test]
    fn an_import_nobody_exports_is_unmatched_not_refused() {
        let agreement = agree(&hello(vec![pinger("n")], vec![]), &hello(vec![], vec![])).unwrap();

        assert_eq!(agreement.unmatched, ["Pinger"]);
        assert!(agreement.receive.is_empty());
    }

    #[test]
    fn a_channel_they_import_but_we_do_not_export_is_ignored() {
        let agreement = agree(&hello(vec![], vec![]), &hello(vec![bell()], vec![])).unwrap();

        assert!(agreement.send.is_empty());
    }

    #[test]
    fn different_protocols_are_refused() {
        let theirs = Hello { protocol: PROTOCOL + 1, ..hello(vec![], vec![]) };

        assert_eq!(
            agree(&hello(vec![], vec![]), &theirs).unwrap_err(),
            "protocol 1 here, 2 there"
        );
    }
}
```

- [ ] **Step 4: Add the modules and see the tests fail** — `portalcraft/src/lib.rs`

```rust
//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

mod handshake;
pub mod registry;
#[cfg(test)]
mod testing;
pub mod wire;
```

Run: `cargo test -p portalcraft`
Expected: compile errors (`ContractRegistration`, `agree`, … not found).

- [ ] **Step 5: Implement `registry.rs`** (above its tests)

```rust
//! What crosses: the contracts compiled into this binary, and the encoders objectspell
//! registers for every local emitter.

use std::fmt;

use objectspell::Signal;
use serde::de::DeserializeOwned;

use crate::wire::{ChannelSpec, RouteSig};

pub use objectspell::encoding::{EncoderRegistration, RouteParams};

/// What `#[portalcraft::emitter]` registers for a contract.
pub struct ContractRegistration {
    /// The remote component's name.
    pub channel: &'static str,
    /// Its signals, in declaration order.
    pub routes: &'static [RouteParams],
    /// Bytes for one route, back to a signal.
    pub decode: fn(&str, &[u8]) -> Result<Signal, CodecError>,
}

objectspell::inventory::collect!(ContractRegistration);

impl ContractRegistration {
    /// The contract as a peer sees it.
    pub fn spec(&self) -> ChannelSpec {
        spec_of(self.channel, self.routes)
    }
}

/// Every contract compiled into this binary.
pub fn contracts() -> impl Iterator<Item = &'static ContractRegistration> {
    objectspell::inventory::iter::<ContractRegistration>.into_iter()
}

/// Every local channel that can cross: each emitter with an encoder, except the `Connector`,
/// whose lifecycle signals stay in their own subsystem.
pub fn exportable() -> impl Iterator<Item = &'static EncoderRegistration> {
    objectspell::encoding::encoders().filter(|registration| registration.channel != "Connector")
}

/// A local channel as a peer sees it: only the routes that cross.
pub fn export_spec(registration: &EncoderRegistration) -> ChannelSpec {
    let mut spec = spec_of(registration.channel, registration.routes);
    spec.routes.retain(|route| (registration.serializable)(&route.name));
    spec
}

/// A channel as a peer sees it, routes sorted by name.
pub fn spec_of(channel: &str, routes: &[RouteParams]) -> ChannelSpec {
    let mut routes: Vec<RouteSig> = routes
        .iter()
        .map(|route| RouteSig {
            name: route.name.to_string(),
            params: route.params.iter().map(|param| param.to_string()).collect(),
        })
        .collect();
    routes.sort_by(|a, b| a.name.cmp(&b.name));

    ChannelSpec { channel: channel.to_string(), routes }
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

/// A local signal, as the bytes of an envelope's payload.
pub fn encode(registration: &EncoderRegistration, signal: &Signal) -> Result<Vec<u8>, CodecError> {
    let encoded = (registration.encode)(signal)
        .map_err(|error| codec_error(&error.channel, &error.route, error.reason))?;
    postcard::to_allocvec(&encoded)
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

/// The error for a route the contract does not declare.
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

Run: `cargo test -p portalcraft`
Expected: all pass (7 wire + 8 registry + 5 handshake). Warnings that `agree` is unused are
expected until Task 7.

- [ ] **Step 8: Commit**

```bash
git add portalcraft
git commit -m "Add contract registrations, encoding and the hello agreement"
```

---

### Task 5: The contract macro, `#[portalcraft::emitter]`

**Files:**
- Create: `portalcraft-macros/Cargo.toml`, `portalcraft-macros/src/lib.rs`, `portalcraft/tests/contracts.rs`
- Modify: root `Cargo.toml` (members), `portalcraft/Cargo.toml`, `portalcraft/src/lib.rs`

**Interfaces:**
- Consumes: `registry::{ContractRegistration, RouteParams, decode_args, unknown_route}`.
- Produces:
  - `portalcraft::emitter`, an attribute for an emitter-only block;
  - `portalcraft::__private`, a hidden module with `inventory`, `Signal`, `ContractRegistration`,
    `RouteParams`, `decode_args` and `unknown_route`.

- [ ] **Step 1: Write the failing test** — `portalcraft/tests/contracts.rs`

```rust
//! A contract declares a component that lives in another subsystem.

use objectspell::Signal;
use portalcraft::registry::{contracts, encode, exportable, ContractRegistration};
use portalcraft::wire::{ChannelSpec, RouteSig};

mod app {
    //! app -- back-end contract

    #[portalcraft::emitter]
    pub trait App {
        async fn something_happened(message: String);
        async fn completed();
    }
}

mod view {
    //! view -- lives here, and listens to the remote App

    #[objectspell::emitter]
    pub trait View {
        async fn updated();
    }

    #[objectspell::state]
    pub struct View {}

    #[objectspell::receiver]
    impl App for View {
        async fn something_happened(&self, _message: String) {
            self.updated().await;
        }

        async fn completed(&self) {}
    }
}

mod chime {
    //! chime -- local, shaped exactly like the contract below

    #[objectspell::emitter]
    pub trait Chime {
        async fn rang(times: u32, by: String);
    }

    #[objectspell::state]
    pub struct Chime {}
}

mod bell {
    //! bell -- a contract with the same signal as Chime

    #[portalcraft::emitter]
    pub trait Bell {
        async fn rang(times: u32, by: String);
    }
}

fn contract(channel: &str) -> &'static ContractRegistration {
    contracts()
        .find(|registration| registration.channel == channel)
        .unwrap_or_else(|| panic!("no contract for {channel}"))
}

#[test]
fn a_contract_registers_its_routes_and_parameters() {
    assert_eq!(
        contract("App").spec(),
        ChannelSpec {
            channel: "App".into(),
            routes: vec![
                RouteSig { name: "completed".into(), params: vec![] },
                RouteSig { name: "something_happened".into(), params: vec!["message".into()] },
            ],
        }
    );
}

#[test]
fn a_contract_is_not_a_local_channel() {
    assert!(exportable().all(|registration| registration.channel != "App"));
    assert!(exportable().any(|registration| registration.channel == "View"));
}

#[test]
fn a_contract_decodes_its_signals() {
    let bytes = postcard::to_allocvec(&("OK".to_string(),)).unwrap();

    let signal = (contract("App").decode)("something_happened", &bytes).unwrap();

    assert_eq!((signal.channel.as_str(), signal.route.as_str()), ("App", "something_happened"));
    assert_eq!(signal.param::<String>("message"), Some("OK".to_string()));
}

#[test]
fn a_signal_without_arguments_decodes_from_no_bytes() {
    assert_eq!((contract("App").decode)("completed", &[]).unwrap().route, "completed");
}

#[test]
fn what_a_local_emitter_encodes_its_contract_decodes() {
    let chime = exportable().find(|registration| registration.channel == "Chime").unwrap();
    let signal = Signal::new("Chime", "rang")
        .with_param("times", 2u32)
        .with_param("by", "max".to_string());

    let bytes = encode(chime, &signal).unwrap();
    let back = (contract("Bell").decode)("rang", &bytes).unwrap();

    assert_eq!(back.param::<u32>("times"), Some(2));
    assert_eq!(back.param::<String>("by"), Some("max".to_string()));
}

#[test]
fn bytes_that_do_not_decode_are_an_error_not_a_panic() {
    assert!((contract("App").decode)("something_happened", &[0xff; 6]).is_err());
}

#[test]
fn an_undeclared_route_is_an_error() {
    let error = (contract("App").decode)("vanished", &[]).unwrap_err();
    assert_eq!(error.to_string(), "App.vanished: not a signal this channel declares");
}
```

- [ ] **Step 2: Run it to see it fail**

Run: `cargo test -p portalcraft --test contracts`
Expected: compile error, `could not find emitter in portalcraft`.

- [ ] **Step 3: The macro crate** — `portalcraft-macros/Cargo.toml`

```toml
[package]
name = "portalcraft-macros"
description = "The contract macro behind portalcraft::emitter. Use portalcraft instead."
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

Add `"portalcraft-macros"` to `members` and `default-members` in the root `Cargo.toml`. Then add
to `portalcraft/Cargo.toml` `[dependencies]`:
`portalcraft-macros = { path = "../portalcraft-macros" }`.

- [ ] **Step 4: The macro** — `portalcraft-macros/src/lib.rs`

```rust
//! The contract macro behind `portalcraft::emitter`.

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, FnArg, ItemTrait, Pat, TraitItem};

/// The name a parameter travels under: leading underscores dropped, as objectspell does.
fn wire_name(ident: &syn::Ident) -> String {
    ident.to_string().trim_start_matches('_').to_string()
}

/// Declares a component that lives in another subsystem: its emitter block, and nothing else.
///
/// Registers the contract — routes, parameter names, and a decoder for each signal — so a
/// `Portal` can stand the component in locally. The block itself is consumed.
#[proc_macro_attribute]
pub fn emitter(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let contract = parse_macro_input!(item as ItemTrait);
    let channel = contract.ident.to_string();

    let mut routes = Vec::new();
    let mut arms = Vec::new();

    for item in &contract.items {
        let TraitItem::Fn(method) = item else {
            return syn::Error::new_spanned(
                item,
                "a contract declares signals only: `async fn name(param: Type);`",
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

        routes.push(quote! {
            ::portalcraft::__private::RouteParams { name: #route, params: &[#(#names),*] }
        });
        arms.push(quote! {
            #route => {
                let (#(#idents,)*): (#(#types,)*) =
                    ::portalcraft::__private::decode_args(#channel, route, bytes)?;
                Ok(::portalcraft::__private::Signal::new(#channel, route)
                    #(.with_param(#names, #idents))*)
            }
        });
    }

    quote! {
        ::portalcraft::__private::inventory::submit! {
            ::portalcraft::__private::ContractRegistration {
                channel: #channel,
                routes: &[#(#routes),*],
                decode: |route, bytes| {
                    let _ = &bytes;
                    match route {
                        #(#arms)*
                        _ => Err(::portalcraft::__private::unknown_route(#channel, route)),
                    }
                },
            }
        }
    }
    .into()
}
```

- [ ] **Step 5: Export it** — add to `portalcraft/src/lib.rs`

```rust
// Lets `::portalcraft::…` paths in macro output resolve inside this crate too.
extern crate self as portalcraft;

pub use portalcraft_macros::emitter;

#[doc(hidden)]
pub mod __private {
    pub use crate::registry::{decode_args, unknown_route, ContractRegistration, RouteParams};
    pub use objectspell::{inventory, Signal};
}
```

- [ ] **Step 6: Run the tests and lint**

Run: `cargo test -p portalcraft && cargo clippy -p portalcraft --all-targets`
Expected: all pass, including 7 in `contracts`. The only warnings are the expected unused
`handshake` items.

- [ ] **Step 7: Commit**

```bash
git add Cargo.toml Cargo.lock portalcraft portalcraft-macros
git commit -m "Add the contract macro"
```

---

### Task 6: Stand-ins and the hub

**Files:**
- Create: `portalcraft/src/stand_in.rs`, `portalcraft/src/hub.rs`
- Modify: `portalcraft/src/lib.rs`, `portalcraft/src/testing.rs`

**Interfaces:**
- Consumes: `registry::{ContractRegistration, EncoderRegistration, encode, export_spec}`,
  `wire::{Hello, Envelope, Message, PROTOCOL}`, and the fixtures.
- Produces `crate::stand_in`:
  - `Injector`: `Clone`, with `new(&'static str)`, `channel()`, `emit(&self, Signal)` and
    `connect(&self, UnboundedSender<Signal>)`;
  - `StandIn::new(&'static ContractRegistration, Injector)`, which implements `AnyState`.
- Produces `crate::hub`:
  - `PORTAL = "Portal"` and `PORTAL_ROUTES`: `&["closed", "listening", "opened"]` natively,
    `&["closed", "opened"]` on wasm32;
  - `Hub` (`Clone`), with these methods:
    - `new(local: Vec<&'static EncoderRegistration>, remote: Vec<(&'static ContractRegistration, Injector)>, portal: Injector)`;
    - `hello(&self) -> &Hello`;
    - `open(&self, sends: BTreeSet<String>, outbound: UnboundedSender<Vec<u8>>) -> u64`;
    - `close(&self, id, reason: &str)` and `fail(&self, reason: &str)`;
    - natively, `listening(&self, addr: String, cert_digest: Vec<u8>)`;
    - `sessions(&self) -> usize`;
    - `export(&self, &Signal)`;
    - `deliver(&self, Envelope, receive: &BTreeSet<String>) -> Result<(), String>`;
    - `shutdown(&self)` and `watch_shutdown(&self) -> watch::Receiver<bool>`.
- Produces `crate::testing::receiver_of(&Injector) -> UnboundedReceiver<Signal>`.

- [ ] **Step 1: Test helper** — append to `portalcraft/src/testing.rs`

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

- [ ] **Step 2: Write the failing stand-in tests** — end of `portalcraft/src/stand_in.rs`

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

- [ ] **Step 3: Write the failing hub tests** — end of `portalcraft/src/hub.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{receiver_of, spec, BELL, PINGER};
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
    fn the_hello_imports_contracts_and_exports_local_channels() {
        let hello = fixture().hub.hello().clone();

        assert_eq!(hello.protocol, PROTOCOL);
        assert_eq!(hello.imports, [PINGER.spec()]);
        assert_eq!(hello.exports, [spec("Bell", &[("rang", &["times"])])]);
    }

    #[test]
    fn a_route_that_stays_local_is_never_sent() {
        let Fixture { hub, .. } = fixture();
        let (_, mut frames) = open(&hub, &["Bell"]);

        hub.export(&Signal::new("Bell", "wired").with_param("rope", ()));

        assert!(frames.try_recv().is_err());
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
        assert_eq!(postcard::from_bytes::<(u32,)>(&envelope.payload).unwrap(), (2,));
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
    fn listening_is_reported_on_the_portal_channel() {
        let Fixture { hub, portal, .. } = fixture();
        let mut lifecycle = receiver_of(&portal);

        hub.listening("127.0.0.1:4433".to_string(), vec![7; 32]);

        let listening = lifecycle.try_recv().unwrap();
        assert_eq!(listening.route, "listening");
        assert_eq!(listening.param::<String>("addr"), Some("127.0.0.1:4433".to_string()));
        assert_eq!(listening.param::<Vec<u8>>("cert_digest"), Some(vec![7; 32]));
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
        let payload = postcard::to_allocvec(&(9u32,)).unwrap();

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
    fn a_route_the_contract_does_not_declare_is_refused() {
        let reason = fixture()
            .hub
            .deliver(
                Envelope { channel: "Pinger".into(), route: "vanished".into(), payload: vec![] },
                &channels(&["Pinger"]),
            )
            .unwrap_err();

        assert_eq!(reason, "Pinger.vanished: not a signal this channel declares");
    }

    #[test]
    fn shutting_down_is_seen_by_every_watcher() {
        let Fixture { hub, .. } = fixture();
        let watcher = hub.watch_shutdown();
        assert!(!*watcher.borrow());

        hub.shutdown();

        assert!(*watcher.borrow());
        assert!(*hub.watch_shutdown().borrow(), "a late watcher sees it too");
    }
}
```

- [ ] **Step 4: Add the modules and see the tests fail**

Add `mod hub;` and `mod stand_in;` to `lib.rs` (alphabetically).
Run: `cargo test -p portalcraft`
Expected: compile errors (`Injector`, `Hub` not found).

- [ ] **Step 5: Implement `stand_in.rs`** (above its tests)

```rust
//! Components whose signals come from outside the topology.
//!
//! An ObjectSpell component normally emits from inside its own handlers. A stand-in has no
//! handlers: its emitter is shared with the network, which calls [`Injector::emit`] for each
//! signal that arrives. To the Connector it is an ordinary component that sends and never
//! listens, so wiring and validation treat it like any other.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use objectspell::{AnyState, EmitterCore, ListenerHandle, Signal};
use tokio::sync::mpsc::UnboundedSender;

use crate::registry::ContractRegistration;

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
    pub(crate) fn new(contract: &'static ContractRegistration, injector: Injector) -> Self {
        let routes = contract.routes.iter().map(|route| route.name).collect();
        Self { injector, routes }
    }
}

#[objectspell::async_trait]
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

- [ ] **Step 6: Implement `hub.rs`** (above its tests)

```rust
//! What every session of one Portal shares: who is connected, what each one imports, where
//! arriving signals go, and whether the Portal is shutting down.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use objectspell::Signal;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::watch;

use crate::registry::{encode, export_spec, ContractRegistration, EncoderRegistration};
use crate::stand_in::Injector;
use crate::wire::{ChannelSpec, Envelope, Hello, Message, PROTOCOL};

/// The Portal's own channel: session lifecycle, local to each subsystem.
pub(crate) const PORTAL: &str = "Portal";

/// Its routes: `opened()` and `closed(reason: String)`, and on a server
/// `listening(addr: String, cert_digest: Vec<u8>)`.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) const PORTAL_ROUTES: &[&str] = &["closed", "listening", "opened"];
#[cfg(target_arch = "wasm32")]
pub(crate) const PORTAL_ROUTES: &[&str] = &["closed", "opened"];

#[derive(Clone)]
pub(crate) struct Hub {
    shared: Arc<Shared>,
}

struct Shared {
    hello: Hello,
    local: HashMap<&'static str, &'static EncoderRegistration>,
    remote: HashMap<&'static str, (&'static ContractRegistration, Injector)>,
    portal: Injector,
    sessions: Mutex<Sessions>,
    shutdown: watch::Sender<bool>,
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
        local: Vec<&'static EncoderRegistration>,
        remote: Vec<(&'static ContractRegistration, Injector)>,
        portal: Injector,
    ) -> Self {
        let sorted = |mut specs: Vec<ChannelSpec>| {
            specs.sort_by(|a, b| a.channel.cmp(&b.channel));
            specs
        };
        let hello = Hello {
            protocol: PROTOCOL,
            imports: sorted(remote.iter().map(|(contract, _)| contract.spec()).collect()),
            exports: sorted(local.iter().map(|r| export_spec(r)).collect()),
        };

        Self {
            shared: Arc::new(Shared {
                hello,
                local: local.into_iter().map(|r| (r.channel, r)).collect(),
                remote: remote.into_iter().map(|(c, injector)| (c.channel, (c, injector))).collect(),
                portal,
                sessions: Mutex::new(Sessions::default()),
                shutdown: watch::Sender::new(false),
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

    /// Forget a session — dropping its outbound sender, so its writer drains and ends — and
    /// emit `Portal.closed(reason)`. Closing twice reports once.
    pub(crate) fn close(&self, id: u64, reason: &str) {
        let removed = self.lock().open.remove(&id);
        if removed.is_some() {
            self.fail(reason);
        }
    }

    /// Emit `Portal.closed(reason)` for a session that never opened, or a Portal that could not
    /// listen or dial.
    pub(crate) fn fail(&self, reason: &str) {
        self.shared
            .portal
            .emit(Signal::new(PORTAL, "closed").with_param("reason", reason.to_string()));
    }

    /// Emit `Portal.listening(addr, cert_digest)`: the server is bound.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn listening(&self, addr: String, cert_digest: Vec<u8>) {
        self.shared.portal.emit(
            Signal::new(PORTAL, "listening")
                .with_param("addr", addr)
                .with_param("cert_digest", cert_digest),
        );
    }

    #[cfg(test)]
    pub(crate) fn sessions(&self) -> usize {
        self.lock().open.len()
    }

    /// Send a local signal to every session that imports its channel. Encoded once, and only
    /// if someone wants it; a signal that cannot be encoded or framed is dropped and logged. A
    /// route that stays local is skipped quietly: no peer can have agreed to it.
    pub(crate) fn export(&self, signal: &Signal) {
        let Some(registration) = self.shared.local.get(signal.channel.as_str()) else {
            return;
        };
        if !(registration.serializable)(&signal.route) {
            return;
        }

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

        let payload = match encode(registration, signal) {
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
        let Some((contract, injector)) = self.shared.remote.get(envelope.channel.as_str()) else {
            return Err(refused());
        };

        let signal = (contract.decode)(&envelope.route, &envelope.payload)
            .map_err(|error| error.to_string())?;
        injector.emit(signal);
        Ok(())
    }

    /// Ask every session to end once what is already queued for it has been sent.
    pub(crate) fn shutdown(&self) {
        self.shared.shutdown.send_replace(true);
    }

    pub(crate) fn watch_shutdown(&self) -> watch::Receiver<bool> {
        self.shared.shutdown.subscribe()
    }

    fn lock(&self) -> MutexGuard<'_, Sessions> {
        self.shared.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
```

- [ ] **Step 7: Run the tests**

Run: `cargo test -p portalcraft`
Expected: all pass (2 stand-in + 13 hub, plus the earlier ones).

- [ ] **Step 8: Commit**

```bash
git add portalcraft
git commit -m "Add stand-ins and the hub that routes signals between sessions"
```

---

### Task 7: One session, independent of the transport

**Files:**
- Create: `portalcraft/src/session.rs`
- Modify: `portalcraft/src/lib.rs`

**Interfaces:**
- Consumes: `Hub` (Task 6), `handshake::agree` (Task 4), `wire::Message`.
- Produces `crate::session`:
  - `Inbound = UnboundedReceiver<Result<Vec<u8>, Ending>>`: frame payloads, or how the transport
    ended (`Peer` when its stream or connection ended, `Refused` when the peer broke the framing);
  - `Ending::{Peer(String), Refused(String), Shutdown}` with `reason(&self) -> &str`;
  - `run(hub: &Hub, inbound: &mut Inbound, outbound: UnboundedSender<Vec<u8>>) -> Ending`, where
    `outbound` carries complete frames.

- [ ] **Step 1: Write the failing tests** — end of `portalcraft/src/session.rs`

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::PORTAL;
    use crate::registry::export_spec;
    use crate::stand_in::Injector;
    use crate::testing::{receiver_of, spec, BELL, PINGER};
    use crate::wire::{Envelope, FrameDecoder, Hello, PROTOCOL};
    use objectspell::Signal;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    struct Peer {
        to_session: UnboundedSender<Result<Vec<u8>, Ending>>,
        from_session: UnboundedReceiver<Vec<u8>>,
    }

    impl Peer {
        fn say(&self, message: &Message) {
            self.to_session.send(Ok(postcard::to_allocvec(message).unwrap())).unwrap();
        }

        /// The next frame from the session, or `None` once it has dropped its sender.
        async fn hear(&mut self) -> Option<Message> {
            let frame = self.from_session.recv().await?;
            let payloads = FrameDecoder::default().push(&frame).unwrap();
            Some(Message::from_payload(&payloads[0]).unwrap())
        }
    }

    fn hub() -> (Hub, Injector, Injector) {
        let pinger = Injector::new("Pinger");
        let portal = Injector::new(PORTAL);
        let hub = Hub::new(vec![&BELL], vec![(&PINGER, pinger.clone())], portal.clone());
        (hub, pinger, portal)
    }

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
            imports: vec![export_spec(&BELL)],
            exports: vec![spec("Pinger", &[("armed", &[]), ("pinged", &[pinger_param])])],
        })
    }

    async fn greeted(peer: &mut Peer) {
        peer.say(&peer_hello("n"));
        assert!(matches!(peer.hear().await, Some(Message::Hello(_))));
    }

    #[tokio::test]
    async fn the_session_says_hello_first() {
        let (hub, _, _) = hub();
        let (mut peer, session) = start(&hub);

        assert_eq!(peer.hear().await, Some(Message::Hello(hub.hello().clone())));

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
        assert!(reason.starts_with("channel Pinger is declared differently"), "{reason}");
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

        greeted(&mut peer).await;
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        peer.say(&Message::Signal(Envelope {
            channel: "Pinger".into(),
            route: "pinged".into(),
            payload: postcard::to_allocvec(&(5u32,)).unwrap(),
        }));
        assert_eq!(stand_in.recv().await.unwrap().param::<u32>("n"), Some(5));

        hub.export(&Signal::new("Bell", "rang").with_param("times", 3u32));
        let Some(Message::Signal(envelope)) = peer.hear().await else { panic!("expected a signal") };
        assert_eq!(envelope.channel, "Bell");
    }

    #[tokio::test]
    async fn an_undecodable_signal_ends_the_session() {
        let (hub, _, _) = hub();
        let (mut peer, session) = start(&hub);
        greeted(&mut peer).await;

        peer.say(&Message::Signal(Envelope {
            channel: "Pinger".into(),
            route: "pinged".into(),
            payload: vec![0xff; 6],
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
        greeted(&mut peer).await;
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        peer.to_session.send(Err(Ending::Peer("connection reset".into()))).unwrap();

        assert!(matches!(session.await.unwrap(), Ending::Peer(reason) if reason == "connection reset"));
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some("connection reset".to_string())
        );
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn shutdown_ends_the_session_after_what_was_already_queued() {
        let (hub, _, portal) = hub();
        let mut lifecycle = receiver_of(&portal);
        let (mut peer, session) = start(&hub);
        greeted(&mut peer).await;
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        hub.export(&Signal::new("Bell", "rang").with_param("times", 1u32));
        hub.shutdown();

        assert!(matches!(session.await.unwrap(), Ending::Shutdown));
        assert!(matches!(peer.hear().await, Some(Message::Signal(_))), "the queued signal survives");
        assert_eq!(peer.hear().await, None, "and then the session stops sending");
        assert_eq!(hub.sessions(), 0);
    }
}
```

- [ ] **Step 2: Add the module and see the tests fail**

Add `mod session;` to `lib.rs`. Run: `cargo test -p portalcraft session`
Expected: compile errors (`run`, `Ending` not found).

- [ ] **Step 3: Implement** — top of `portalcraft/src/session.rs`

```rust
//! One session with one peer, whatever carries its frames.
//!
//! The transport turns its stream into two pipes: frame payloads in, complete frames out. It also
//! says how its stream ended: closed, or broken by a bad frame. Both sides say hello; if the
//! hellos agree, signals flow until either side stops or the Portal shuts down. Anything
//! unexpected from the peer ends the session — never the program.

use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

use crate::handshake::{self, Agreement};
use crate::hub::Hub;
use crate::wire::Message;

/// Frame payloads from the peer, then how the transport ended: [`Ending::Peer`] when its stream
/// or connection ended, [`Ending::Refused`] when the peer broke the framing.
pub(crate) type Inbound = UnboundedReceiver<Result<Vec<u8>, Ending>>;

/// Why a session ended.
#[derive(Debug)]
pub(crate) enum Ending {
    /// The transport ended: the peer closed, or the connection broke.
    Peer(String),
    /// This side ended it: the peer said something it should not have.
    Refused(String),
    /// The Portal is shutting down. What was queued is still to be sent.
    Shutdown,
}

impl Ending {
    pub(crate) fn reason(&self) -> &str {
        match self {
            Self::Peer(reason) | Self::Refused(reason) => reason,
            Self::Shutdown => "the portal shut down",
        }
    }
}

/// Run one session to its end. `Portal.opened` and `Portal.closed` are emitted through the hub.
///
/// On every ending the session's outbound sender is dropped, so the transport's writer sends
/// what is queued and then stops.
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
    let mut shutdown = hub.watch_shutdown();
    let ending = loop {
        if *shutdown.borrow_and_update() {
            break Ending::Shutdown;
        }
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() {
                    break Ending::Shutdown;
                }
            }
            message = next(inbound) => match message {
                Err(ending) => break ending,
                Ok(Message::Signal(envelope)) => {
                    if let Err(reason) = hub.deliver(envelope, &agreement.receive) {
                        break Ending::Refused(reason);
                    }
                }
                Ok(Message::Hello(_)) => {
                    break Ending::Refused("the peer said hello twice".to_string());
                }
            },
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
        Some(Err(ending)) => Err(ending),
        Some(Ok(payload)) => Message::from_payload(&payload).map_err(Ending::Refused),
    }
}
```

- [ ] **Step 4: Run the tests**

Run: `cargo test -p portalcraft`
Expected: all pass (8 new session tests).

- [ ] **Step 5: Commit**

```bash
git add portalcraft
git commit -m "Add sessions: hello, agreement, signals both ways and shutdown"
```

---

### Task 8: The Portal and the server transport

**Files:**
- Create:
  - library: `portalcraft/src/portal.rs`, `portalcraft/src/native.rs`;
  - tests: `portalcraft/tests/common/mod.rs`, `portalcraft/tests/wiring.rs`,
    `portalcraft/tests/portal_wiring.rs`, `portalcraft/tests/native_session.rs`,
    `portalcraft/tests/shutdown.rs`.
- Modify: `portalcraft/src/lib.rs`, `portalcraft/Cargo.toml`

**Interfaces:**
- Consumes: `Hub`, `Injector`, `StandIn`, `session::{run, Ending}`,
  `registry::{contracts, exportable}`, `wire::FrameDecoder`, and from objectspell
  `ListenerHandle`, `AnyState`, `StateCore`, `SignalDispatcher`, `DispatcherRegistration` and
  `connector::Connectable`.
- Produces, as public API:
  - `portalcraft::Portal: Connectable + Default`, with `Portal::new() -> Portal`. It is an
    objectspell state: `#[objectspell::receiver] impl Web for Portal` in an application runs on
    it and is validated like any receiver;
  - natively, `Portal::listen(&mut self, addr: String)`, which emits
    `Portal.listening(addr, cert_digest)` once bound, or `Portal.closed(reason)`.
- Produces, in `crate::portal`, `Running { stop: oneshot::Sender<()>, network: ListenerHandle }`
  and the field `Portal::running: Option<Running>`, which `native::listen` and, in Task 9,
  `browser::dial` fill.

- [ ] **Step 1: Dependencies** — `portalcraft/Cargo.toml`

```toml
[target.'cfg(not(target_arch = "wasm32"))'.dependencies]
wtransport = "0.7.2"
tokio = { version = "1", features = ["sync", "macros", "rt", "time"] }
```

- [ ] **Step 2: Shared test client** — `portalcraft/tests/common/mod.rs`

```rust
//! A hand-scripted WebTransport client standing in for a browser, and helpers around it.
//!
//! Every topology in a binary that uses this module must connect a [`setup`]: the receiver
//! below, written on the Portal, listens to it.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::time::Duration;

use portalcraft::wire::{ChannelSpec, FrameDecoder, Message, RouteSig};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use wtransport::endpoint::endpoint_side::Client;
use wtransport::tls::Sha256Digest;
use wtransport::{ClientConfig, Connection, Endpoint, RecvStream, SendStream};

pub const WAIT: Duration = Duration::from_secs(5);

pub mod setup {
    //! setup -- tells the Portal to listen on a free port, and reports where it did

    use tokio::sync::mpsc::UnboundedSender;

    #[objectspell::emitter]
    pub trait Setup {
        async fn configured(addr: String);
    }

    #[objectspell::state]
    pub struct Setup {
        pub bound: Option<UnboundedSender<(u16, [u8; 32])>>,
    }

    #[objectspell::receiver]
    impl Connector for Setup {
        async fn connected(&self) {
            self.configured("127.0.0.1:0".to_string()).await;
        }

        async fn disconnected(&self) {}
    }

    #[objectspell::receiver]
    impl Portal for Setup {
        async fn listening(&self, addr: String, cert_digest: Vec<u8>) {
            let port = addr.parse::<std::net::SocketAddr>().unwrap().port();
            if let Some(bound) = &self.bound {
                let _ = bound.send((port, cert_digest.try_into().unwrap()));
            }
        }

        async fn opened(&self) {}

        async fn closed(&self, _reason: String) {}
    }
}

mod portal {
    //! portal -- the receiver an application writes on its Portal

    use portalcraft::Portal;

    #[objectspell::receiver]
    impl Setup for Portal {
        async fn configured(&mut self, addr: String) {
            self.listen(addr);
        }
    }
}

/// A `Setup` to connect with a server Portal, and where that Portal will listen.
pub fn setup() -> (setup::Setup, UnboundedReceiver<(u16, [u8; 32])>) {
    let (bound, listening) = unbounded_channel();
    (setup::Setup::init(Some(bound)), listening)
}

/// The port and certificate digest, once the Portal listens.
pub async fn listening(bound: &mut UnboundedReceiver<(u16, [u8; 32])>) -> (u16, [u8; 32]) {
    tokio::time::timeout(WAIT, bound.recv())
        .await
        .expect("the Portal did not listen within 5 s")
        .unwrap()
}

pub fn spec(channel: &str, route: &str, params: &[&str]) -> ChannelSpec {
    ChannelSpec {
        channel: channel.into(),
        routes: vec![RouteSig {
            name: route.into(),
            params: params.iter().map(|param| param.to_string()).collect(),
        }],
    }
}

/// The client side of one session, speaking the wire format by hand.
pub struct Peer {
    _endpoint: Endpoint<Client>,
    pub connection: Connection,
    send: SendStream,
    recv: RecvStream,
    decoder: FrameDecoder,
    pending: VecDeque<Message>,
}

impl Peer {
    pub async fn dial(port: u16, digest: [u8; 32]) -> Peer {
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

    pub async fn say(&mut self, message: Message) {
        self.send.write_all(&message.to_frame().unwrap()).await.unwrap();
    }

    /// The next message, or `None` once the server has ended the stream.
    pub async fn hear(&mut self) -> Option<Message> {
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
```

- [ ] **Step 3: Write the failing wiring test** — `portalcraft/tests/wiring.rs`

```rust
//! A contract takes part in connect-time validation like any local component.
//!
//! Its own file, because objectspell collects receivers per binary: this deliberately broken
//! receiver would break every other topology in the same file.

use objectspell::{Connector, WiringError};
use portalcraft::Portal;

mod weather {
    //! weather -- contract

    #[portalcraft::emitter]
    pub trait Weather {
        async fn sunny();
        async fn rainy();
    }
}

mod display {
    //! display -- forgets one of Weather's signals

    #[objectspell::state]
    pub struct Display {}

    #[objectspell::receiver]
    impl Weather for Display {
        async fn sunny(&self) {}
    }
}

#[tokio::test]
async fn a_receiver_missing_part_of_a_contract_is_rejected() {
    let error = Connector::new()
        .connect((display::Display::default(), Portal::new()))
        .await
        .unwrap_err();

    let WiringError::MissingRoutes { component, channel, missing } = error else {
        panic!("expected MissingRoutes, got {error}");
    };
    assert_eq!((component.as_str(), channel.as_str()), ("Display", "Weather"));
    assert_eq!(missing, ["rainy"]);
}
```

`portalcraft/tests/portal_wiring.rs`:
```rust
//! A receiver written on the Portal is validated like any other.
//!
//! Its own file, for the same reason as `wiring.rs`.

use objectspell::{Connector, WiringError};
use portalcraft::Portal;

mod dial {
    //! dial -- local; configures the Portal

    #[objectspell::emitter]
    pub trait Dial {
        async fn configured(addr: String);
        async fn retried();
    }

    #[objectspell::state]
    pub struct Dial {}
}

mod portal {
    //! portal -- forgets one of Dial's signals

    use portalcraft::Portal;

    #[objectspell::receiver]
    impl Dial for Portal {
        async fn configured(&mut self, addr: String) {
            self.listen(addr);
        }
    }
}

#[tokio::test]
async fn a_receiver_on_the_portal_missing_part_of_its_channel_is_rejected() {
    let error = Connector::new()
        .connect((dial::Dial::default(), Portal::new()))
        .await
        .unwrap_err();

    let WiringError::MissingRoutes { component, channel, missing } = error else {
        panic!("expected MissingRoutes, got {error}");
    };
    assert_eq!((component.as_str(), channel.as_str()), ("Portal", "Dial"));
    assert_eq!(missing, ["retried"]);
}
```

- [ ] **Step 4: Write the failing session tests** — `portalcraft/tests/native_session.rs`

```rust
//! A real server Portal, against a scripted client.

mod common;

use common::{listening, setup, spec, Peer, WAIT};
use objectspell::Connector;
use portalcraft::Portal;
use portalcraft::wire::{Envelope, Hello, Message, PROTOCOL};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

mod beacon {
    //! beacon -- local; pings each peer as its session opens

    #[objectspell::emitter]
    pub trait Beacon {
        async fn pinged(n: u32);
    }

    #[objectspell::state]
    pub struct Beacon {}

    #[objectspell::receiver]
    impl Portal for Beacon {
        async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

        async fn opened(&self) {
            self.pinged(7).await;
        }

        async fn closed(&self, _reason: String) {}
    }
}

mod echo {
    //! echo -- contract: lives in the client

    #[portalcraft::emitter]
    pub trait Echo {
        async fn echoed(n: u32);
    }
}

mod probe {
    //! probe -- reports what reaches the server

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
        async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

        async fn opened(&self) {}

        async fn closed(&self, reason: String) {
            self.report(Seen::Closed(reason));
        }
    }
}

use probe::Seen;

fn client_hello(echo_param: &str) -> Message {
    Message::Hello(Hello {
        protocol: PROTOCOL,
        imports: vec![spec("Beacon", "pinged", &["n"])],
        exports: vec![spec("Echo", "echoed", &[echo_param])],
    })
}

async fn next_seen(seen: &mut UnboundedReceiver<Seen>) -> Seen {
    tokio::time::timeout(WAIT, seen.recv()).await.expect("the probe saw nothing").unwrap()
}

#[tokio::test]
async fn a_receiver_written_on_the_portal_makes_it_listen() {
    let (setup, mut bound) = setup();
    let topology = Connector::new().connect((setup, Portal::new()));

    let script = async {
        let (port, _digest) = listening(&mut bound).await;
        assert_ne!(port, 0, "the address actually bound");
    };

    tokio::select! {
        result = topology => panic!("the topology stopped: {result:?}"),
        () = script => {}
    }
}

#[tokio::test]
async fn signals_cross_both_ways_between_a_server_and_a_peer() {
    let (setup, mut bound) = setup();
    let (seen_tx, mut seen) = unbounded_channel();
    let topology = Connector::new().connect((
        beacon::Beacon::default(),
        probe::Probe::init(Some(seen_tx)),
        setup,
        Portal::new(),
    ));

    let script = async {
        let (port, digest) = listening(&mut bound).await;
        let mut peer = Peer::dial(port, digest).await;
        peer.say(client_hello("n")).await;

        assert_eq!(
            peer.hear().await,
            Some(Message::Hello(Hello {
                protocol: PROTOCOL,
                imports: vec![spec("Echo", "echoed", &["n"])],
                // Setup's signal can cross too; no peer imports it.
                exports: vec![
                    spec("Beacon", "pinged", &["n"]),
                    spec("Setup", "configured", &["addr"]),
                ],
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
async fn a_peer_declaring_a_contract_differently_is_refused() {
    let (setup, mut bound) = setup();
    let (seen_tx, mut seen) = unbounded_channel();
    let topology = Connector::new().connect((
        beacon::Beacon::default(),
        probe::Probe::init(Some(seen_tx)),
        setup,
        Portal::new(),
    ));

    let script = async {
        let (port, digest) = listening(&mut bound).await;
        let mut peer = Peer::dial(port, digest).await;
        peer.say(client_hello("count")).await;

        assert!(matches!(peer.hear().await, Some(Message::Hello(_))));
        let Seen::Closed(reason) = next_seen(&mut seen).await else { panic!("not closed") };
        assert!(reason.starts_with("channel Echo is declared differently"), "{reason}");
        assert_eq!(peer.hear().await, None, "the server ends a refused session");
    };

    tokio::select! {
        result = topology => panic!("the topology stopped: {result:?}"),
        () = script => {}
    }
}

#[tokio::test]
async fn a_peer_that_closes_is_closed_on_the_server() {
    let (setup, mut bound) = setup();
    let (seen_tx, mut seen) = unbounded_channel();
    let topology = Connector::new().connect((
        beacon::Beacon::default(),
        probe::Probe::init(Some(seen_tx)),
        setup,
        Portal::new(),
    ));

    let script = async {
        let (port, digest) = listening(&mut bound).await;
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

- [ ] **Step 5: Write the failing shutdown test** — `portalcraft/tests/shutdown.rs`

```rust
//! A signal emitted just before `disconnect()` still reaches the peers.
//!
//! Its own file: the receiver on the Connector applies to every topology in the binary.

mod common;

use common::{listening, setup, spec, Peer, WAIT};
use objectspell::Connector;
use portalcraft::Portal;
use portalcraft::wire::{Envelope, Hello, Message, PROTOCOL};

mod finale {
    //! finale -- says farewell when knocked, which ends the topology

    #[objectspell::emitter]
    pub trait Finale {
        async fn farewell(n: u32);
    }

    #[objectspell::state]
    pub struct Finale {}

    #[objectspell::receiver]
    impl Knock for Finale {
        async fn knocked(&self) {
            self.farewell(99).await;
        }
    }
}

mod knock {
    //! knock -- contract: lives in the client

    #[portalcraft::emitter]
    pub trait Knock {
        async fn knocked();
    }
}

mod connector {
    use objectspell::Connector;

    #[objectspell::receiver]
    impl Finale for Connector {
        async fn farewell(&self, _n: u32) {
            self.disconnect().await;
        }
    }
}

#[tokio::test]
async fn a_signal_emitted_just_before_disconnecting_still_reaches_the_peer() {
    let (setup, mut bound) = setup();
    let topology = Connector::new().connect((finale::Finale::default(), setup, Portal::new()));

    let script = async {
        let (port, digest) = listening(&mut bound).await;
        let mut peer = Peer::dial(port, digest).await;
        peer.say(Message::Hello(Hello {
            protocol: PROTOCOL,
            imports: vec![spec("Finale", "farewell", &["n"])],
            exports: vec![spec("Knock", "knocked", &[])],
        }))
        .await;
        assert!(matches!(peer.hear().await, Some(Message::Hello(_))));

        peer.say(Message::Signal(Envelope {
            channel: "Knock".into(),
            route: "knocked".into(),
            payload: vec![],
        }))
        .await;

        assert_eq!(
            peer.hear().await,
            Some(Message::Signal(Envelope {
                channel: "Finale".into(),
                route: "farewell".into(),
                payload: postcard::to_allocvec(&(99u32,)).unwrap(),
            }))
        );
        assert_eq!(peer.hear().await, None, "then the server closes the session");
    };

    let (result, ()) = tokio::time::timeout(WAIT * 2, async { tokio::join!(topology, script) })
        .await
        .expect("the topology did not shut down");
    result.unwrap();
}
```

- [ ] **Step 6: Export the API and see the tests fail** — `portalcraft/src/lib.rs` becomes

```rust
//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

// Lets `::portalcraft::…` paths in macro output resolve inside this crate too.
extern crate self as portalcraft;

mod handshake;
mod hub;
#[cfg(not(target_arch = "wasm32"))]
mod native;
mod portal;
pub mod registry;
mod session;
mod stand_in;
#[cfg(test)]
mod testing;
pub mod wire;

pub use portal::Portal;
pub use portalcraft_macros::emitter;

#[doc(hidden)]
pub mod __private {
    pub use crate::registry::{decode_args, unknown_route, ContractRegistration, RouteParams};
    pub use objectspell::{inventory, Signal};
}
```

Run: `cargo test -p portalcraft --test wiring --test portal_wiring --test native_session --test shutdown`
Expected: compile errors (the `portal` and `native` modules are missing).

- [ ] **Step 7: Implement `portal.rs`**

```rust
//! The Portal: the component that carries a subsystem's signals to and from its peers.

use std::any::{Any, TypeId};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use objectspell::connector::Connectable;
use objectspell::tokio::sync::Mutex;
use objectspell::{AnyState, DispatcherRegistration, ListenerHandle, Signal, SignalDispatcher, StateCore};
use tokio::sync::{mpsc, oneshot};

use crate::hub::{Hub, PORTAL, PORTAL_ROUTES};
use crate::registry::{contracts, exportable, ContractRegistration};
use crate::stand_in::{Injector, StandIn};

/// Carries this subsystem's signals to and from its peers.
///
/// Put it in the tuple given to `Connector::connect`. It brings one stand-in for every contract
/// (`#[portalcraft::emitter]`) compiled into this binary, so remote components are never listed.
/// It sends every local signal a peer imports.
///
/// It starts when told where. Write a receiver on it, such as `impl Web for Portal`, that calls
/// `listen(addr)` on a server or `dial(url, cert_digest)` in a browser. That receiver is
/// validated like any other.
///
/// It emits on its own channel, `Portal`: per session, `opened()` once the peers' hellos agree
/// and `closed(reason: String)` when the session ends. `closed` also reports a session refused
/// before it opened, and a failed `listen` or `dial`. A server Portal also emits
/// `listening(addr: String, cert_digest: Vec<u8>)` once bound. A signal no peer imports is
/// dropped, so a component that needs a peer should act on `opened`.
pub struct Portal {
    pub(crate) hub: Hub,
    /// The Portal's own channel, shared with the hub.
    injector: Injector,
    remote: Vec<(&'static ContractRegistration, Injector)>,
    /// Set by `listen` or `dial`.
    pub(crate) running: Option<Running>,
}

/// A network that `listen` or `dial` started.
pub(crate) struct Running {
    pub(crate) stop: oneshot::Sender<()>,
    pub(crate) network: ListenerHandle,
}

impl Portal {
    /// A Portal that has not started; see [`Portal`].
    pub fn new() -> Self {
        let injector = Injector::new(PORTAL);
        let remote: Vec<_> =
            contracts().map(|contract| (contract, Injector::new(contract.channel))).collect();
        let hub = Hub::new(exportable().collect(), remote.clone(), injector.clone());
        Self { hub, injector, remote, running: None }
    }
}

impl Default for Portal {
    fn default() -> Self {
        Self::new()
    }
}

impl Connectable for Portal {
    fn into_states(self, states: &mut Vec<Box<dyn AnyState>>) {
        for (contract, injector) in &self.remote {
            states.push(Box::new(StandIn::new(contract, injector.clone())));
        }

        let hub = self.hub.clone();
        let injector = self.injector.clone();
        let portal = Arc::new(Mutex::new(self));
        let mut core = StateCore::new();

        // What the application wrote on the Portal, as `#[objectspell::state]` attaches it.
        let any = Arc::clone(&portal) as Arc<dyn Any + Send + Sync>;
        for registration in objectspell::inventory::iter::<DispatcherRegistration> {
            if (registration.target_type)() == TypeId::of::<Portal>() {
                (registration.register)(&mut core, Arc::clone(&any));
            }
        }
        // Only that is validated. The dispatchers below handle signals generically, and must not
        // make an emitter that is compiled in but not connected a wiring error.
        let declared = core.declared_routes().clone();

        // Every route of every local channel, so none is reported unhandled; the hub skips the
        // ones that stay local.
        for registration in exportable() {
            for route in registration.routes {
                if !(registration.serializable)(route.name) {
                    let (channel, name) = (registration.channel, route.name);
                    tracing::info!("{channel}.{name} stays local: a parameter is not Serialize");
                }
                core.register(Box::new(Export {
                    channel: registration.channel,
                    route: route.name,
                    hub: hub.clone(),
                }));
            }
        }
        // Ahead of the built-in receiver, which stops the listener.
        core.register(Box::new(Shutdown { portal }));
        core.install_connector_receiver();

        states.push(Box::new(PortalState { core: Mutex::new(core), declared, injector }));
    }
}

/// Sends one local route to the sessions that import its channel.
struct Export {
    channel: &'static str,
    route: &'static str,
    hub: Hub,
}

#[objectspell::async_trait]
impl SignalDispatcher for Export {
    fn channel(&self) -> &'static str {
        self.channel
    }

    fn route(&self) -> &'static str {
        self.route
    }

    async fn dispatch(&self, signal: &Signal) {
        self.hub.export(signal);
    }
}

/// On `Connector.disconnected`, lets the network send what is queued before it stops.
struct Shutdown {
    portal: Arc<Mutex<Portal>>,
}

#[objectspell::async_trait]
impl SignalDispatcher for Shutdown {
    fn channel(&self) -> &'static str {
        "Connector"
    }

    fn route(&self) -> &'static str {
        "disconnected"
    }

    async fn dispatch(&self, _signal: &Signal) {
        let running = self.portal.lock().await.running.take();
        if let Some(Running { stop, network }) = running {
            let _ = stop.send(());
            network.finished().await;
        }
    }
}

struct PortalState {
    core: Mutex<StateCore>,
    declared: HashMap<String, BTreeSet<String>>,
    injector: Injector,
}

#[objectspell::async_trait]
impl AnyState for PortalState {
    async fn start_listener(&self) -> Option<ListenerHandle> {
        self.core.lock().await.spawn_listener()
    }

    async fn sender(&self) -> Option<mpsc::UnboundedSender<Signal>> {
        Some(self.core.lock().await.sender())
    }

    async fn channels(&self) -> Vec<String> {
        self.core.lock().await.channels()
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
```

- [ ] **Step 8: Implement `native.rs`**

```rust
//! Accepting browser sessions on a server, with wtransport.

use std::io;
use std::net::ToSocketAddrs;
use std::time::Duration;

use objectspell::ListenerHandle;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use wtransport::endpoint::endpoint_side::Server;
use wtransport::endpoint::IncomingSession;
use wtransport::{Endpoint, Identity, ServerConfig, VarInt};

use crate::Portal;
use crate::hub::Hub;
use crate::portal::Running;
use crate::session::{self, Ending};
use crate::wire::FrameDecoder;

impl Portal {
    /// Accept browser sessions on `addr`, such as `"127.0.0.1:4433"`. Call it from a receiver
    /// written on the Portal; it returns at once.
    ///
    /// The Portal makes its own self-signed certificate. Once bound it emits
    /// `listening(addr, cert_digest)`: the address actually bound, and the SHA-256 that browsers
    /// pin, which the page has to fetch from the server. A failure to bind is `closed(reason)`.
    /// A browser that goes silent, such as a killed tab, is closed after 10 s. A second call is
    /// ignored.
    pub fn listen(&mut self, addr: String) {
        if self.running.is_some() {
            tracing::warn!("listen({addr}) ignored: this Portal has already started");
            return;
        }
        let (stop, stopped) = oneshot::channel();
        let network = ListenerHandle::spawn(run(addr, self.hub.clone(), stopped));
        self.running = Some(Running { stop, network });
    }
}

fn bind(addr: &str) -> io::Result<(Endpoint<Server>, [u8; 32])> {
    let address = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "no address to bind"))?;
    let identity =
        Identity::self_signed(["localhost", "127.0.0.1", "::1"]).map_err(io::Error::other)?;
    let digest = *identity.certificate_chain().as_slice()[0].hash().as_ref();

    // Keep-alives hold an idle session open; a peer that stops answering them is closed after
    // the idle timeout. The timeout's error type is a bare struct, hence the explicit message.
    let server = ServerConfig::builder()
        .with_bind_address(address)
        .with_identity(identity)
        .keep_alive_interval(Some(Duration::from_secs(3)))
        .max_idle_timeout(Some(Duration::from_secs(10)))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid idle timeout"))?
        .build();
    Ok((Endpoint::server(server)?, digest))
}

/// Bind, then accept sessions until told to stop; then let every session send what is queued,
/// and close.
async fn run(addr: String, hub: Hub, mut stop: oneshot::Receiver<()>) {
    let (endpoint, digest) = match bind(&addr) {
        Ok(bound) => bound,
        Err(error) => {
            let reason = format!("cannot listen on {addr}: {error}");
            tracing::error!("{reason}");
            return hub.fail(&reason);
        }
    };
    let bound = endpoint.local_addr().map_or(addr, |bound| bound.to_string());
    tracing::info!("listening on {bound}");
    hub.listening(bound, digest.to_vec());

    let mut sessions = JoinSet::new();

    loop {
        tokio::select! {
            _ = &mut stop => break,
            incoming = endpoint.accept() => {
                let hub = hub.clone();
                sessions.spawn(async move {
                    if let Err(error) = serve(incoming, hub).await {
                        tracing::warn!("session not established: {error}");
                    }
                });
            }
            Some(_) = sessions.join_next(), if !sessions.is_empty() => {}
        }
    }

    hub.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        while sessions.join_next().await.is_some() {}
    })
    .await;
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
        let ending = loop {
            match recv.read(&mut buffer).await {
                Ok(Some(len)) => match decoder.push(&buffer[..len]) {
                    Ok(payloads) => {
                        for payload in payloads {
                            if inbound_tx.send(Ok(payload)).is_err() {
                                return;
                            }
                        }
                    }
                    Err(error) => break Ending::Refused(error),
                },
                Ok(None) => break Ending::Peer("the peer finished its stream".to_string()),
                Err(error) => break Ending::Peer(error.to_string()),
            }
        };
        let _ = inbound_tx.send(Err(ending));
    });

    let (outbound, mut frames) = mpsc::unbounded_channel::<Vec<u8>>();
    let writer = tokio::spawn(async move {
        while let Some(frame) = frames.recv().await {
            if send.write_all(&frame).await.is_err() {
                return;
            }
        }
        // Completes once the peer has acknowledged everything sent.
        let _ = send.finish().await;
    });

    let ending = session::run(&hub, &mut inbound, outbound).await;
    reader.abort();
    match &ending {
        Ending::Peer(reason) => {
            tracing::info!("session ended: {reason}");
            writer.abort();
        }
        Ending::Refused(reason) => {
            tracing::warn!("session refused: {reason}");
            flushed(writer).await;
            connection.close(VarInt::from_u32(1), reason.as_bytes());
        }
        Ending::Shutdown => {
            flushed(writer).await;
            connection.close(VarInt::from_u32(0), b"shutdown");
        }
    }
    Ok(())
}

/// Wait, briefly, for the writer to send what is queued and have it acknowledged.
async fn flushed(writer: JoinHandle<()>) {
    let _ = tokio::time::timeout(Duration::from_secs(2), writer).await;
}
```

- [ ] **Step 9: Run all native tests and lint**

```bash
cargo test -p portalcraft
cargo clippy -p portalcraft --all-targets -- -D warnings
```
Expected: all pass, including `wiring` (1), `portal_wiring` (1), `native_session` (4) and
`shutdown` (1); clippy is clean.

- [ ] **Step 10: Commit**

```bash
git add portalcraft Cargo.lock
git commit -m "Add the Portal and the server transport"
```

---

### Task 9: The browser transport

**Files:**
- Create: `portalcraft/src/browser.rs`
- Modify: `portalcraft/src/lib.rs`, `portalcraft/Cargo.toml`

**Interfaces:**
- Consumes: `Hub`, `portal::Running`, `session::{run, Ending}`, `wire::FrameDecoder`.
- Produces: on wasm32, `Portal::dial(&mut self, url: String, cert_digest: Vec<u8>)`.

- [ ] **Step 1: Confirm a browser Portal cannot start yet**

Run: `cargo build -p portalcraft --target wasm32-unknown-unknown`
Expected: it builds, with a warning that `Running` is never constructed: on wasm32 nothing can
start the network yet. This task adds `dial`, which does.

- [ ] **Step 2: Dependencies and the module**

`portalcraft/Cargo.toml`:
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

`lib.rs`: next to `native`, add
```rust
#[cfg(target_arch = "wasm32")]
mod browser;
```

- [ ] **Step 3: Implement `browser.rs`** (the connect and stream code comes from
  `~/lab/webtransport_ui/src/transport.rs`, which works with these versions)

```rust
//! Dialling a server from a browser, with the browser's own WebTransport.

use js_sys::Uint8Array;
use objectspell::ListenerHandle;
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::{spawn_local, JsFuture};
use web_sys::{
    ReadableStream, ReadableStreamDefaultReader, ReadableStreamReadResult, WebTransport,
    WebTransportHash, WebTransportOptions, WritableStreamDefaultWriter,
};

use crate::Portal;
use crate::hub::Hub;
use crate::portal::Running;
use crate::session::{self, Ending};
use crate::wire::FrameDecoder;

impl Portal {
    /// Dial `url` (`https://host:port`), trusting only the server certificate whose SHA-256 is
    /// `cert_digest`. Call it from a receiver written on the Portal; it returns at once.
    ///
    /// A failure to connect is `closed(reason)`. A second call is ignored.
    pub fn dial(&mut self, url: String, cert_digest: Vec<u8>) {
        if self.running.is_some() {
            tracing::warn!("dial({url}) ignored: this Portal has already started");
            return;
        }
        let (stop, stopped) = oneshot::channel();
        let network = ListenerHandle::spawn(run(url, cert_digest, self.hub.clone(), stopped));
        self.running = Some(Running { stop, network });
    }
}

/// One session; a lost session is not redialled (`Portal.closed` reports it). On `stop`, what is
/// queued is sent before the session closes.
async fn run(url: String, cert_digest: Vec<u8>, hub: Hub, stop: oneshot::Receiver<()>) {
    {
        let hub = hub.clone();
        spawn_local(async move {
            let _ = stop.await;
            hub.shutdown();
        });
    }

    let transport = match connect(&url, &cert_digest).await {
        Ok(transport) => transport,
        Err(reason) => return hub.fail(&format!("cannot reach {url}: {reason}")),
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
        let ending = match (broken, result) {
            (Some(reason), _) => Ending::Refused(reason),
            (None, Ok(())) => Ending::Peer("the server finished the stream".to_string()),
            (None, Err(_)) => Ending::Peer(closed_reason(&watched).await),
        };
        let _ = inbound_tx.send(Err(ending));
    });

    let (outbound, mut frames) = mpsc::unbounded_channel::<Vec<u8>>();
    let (written_tx, written) = oneshot::channel::<()>();
    spawn_local(async move {
        while let Some(frame) = frames.recv().await {
            if write(&writer, &frame).await.is_err() {
                break;
            }
        }
        let _ = JsFuture::from(writer.close()).await;
        let _ = written_tx.send(());
    });

    match session::run(&hub, &mut inbound, outbound).await {
        Ending::Peer(_) => {}
        Ending::Refused(reason) => {
            tracing::warn!("session refused: {reason}");
            let _ = written.await;
            transport.close();
        }
        Ending::Shutdown => {
            let _ = written.await;
            transport.close();
        }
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

```bash
cargo build -p portalcraft --target wasm32-unknown-unknown
cargo clippy -p portalcraft --target wasm32-unknown-unknown -- -D warnings
cargo test -p portalcraft
```
Expected: the wasm build and clippy succeed, and the native tests still all pass. If
`stream.writable()` or `stream.readable()` do not coerce to `&WritableStream` /
`&ReadableStream`, compare with `webtransport_ui/src/transport.rs`, which calls the same methods
the same way.

- [ ] **Step 5: Commit**

```bash
git add portalcraft Cargo.lock
git commit -m "Add the browser transport"
```

---

### Task 10: The server/browser sketch (`examples/simple`) — the first run in Chrome

**Files:**
- Create: `examples/simple/server/{Cargo.toml,src/main.rs,src/app.rs,src/monitor.rs,src/connector.rs,src/view.rs,src/web.rs,src/portal.rs}`
- Create: `examples/simple/browser/{Cargo.toml,index.html,src/main.rs,src/view.rs,src/dashboard.rs,src/connector.rs,src/app.rs,src/page.rs,src/web.rs,src/portal.rs}`
- Modify: root `Cargo.toml`

**Interfaces:**
- Consumes `Portal::new`, `Portal::listen`, `Portal::dial`, `#[portalcraft::emitter]`, and the
  `Portal` channel: `listening(addr: String, cert_digest: Vec<u8>)` on the server, `opened()`,
  `closed(reason: String)`.

- [ ] **Step 1: The server** — `examples/simple/server/Cargo.toml`

```toml
[package]
name = "simple-server"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
objectspell = { path = "../../../../objectspell-rs/objectspell" }
portalcraft = { path = "../../../portalcraft" }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }
axum = "0.8.9"
tower-http = { version = "0.7.1", features = ["fs"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

`examples/simple/server/src/main.rs`:
```rust
//! The server subsystem.
//!
//! - `App` speaks once a browser joins, and completes when the browser's `View` has updated
//! - `Monitor` shows what `App` does; the program ends once `App` completes
//! - `Web` tells the Portal where to listen, then serves the browser's build and the
//!   certificate digest on http://127.0.0.1:4434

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
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .init();

    let app = app::App::new();
    let monitor = monitor::Monitor::new();
    let web = web::Web::new();
    let portal = Portal::new();

    Connector::new().connect((app, monitor, web, portal)).await?; // View lives in the browser

    Ok(())
}
```

`examples/simple/server/src/web.rs`:
```rust
//! web -- tells the Portal where to listen, then serves the page and the digest it pins

use axum::Router;
use axum::http::header::CONTENT_TYPE;
use axum::routing::get;
use tower_http::services::ServeDir;

const PORTAL_ADDR: &str = "127.0.0.1:4433";
const HTTP_ADDR: &str = "127.0.0.1:4434";
/// `trunk build` output of the browser subsystem next to this one.
const PAGE_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../browser/dist");

#[objectspell::emitter]
pub trait Web {
    async fn configured(addr: String);
}

#[objectspell::state]
pub struct Web {}

impl Web {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Connector for Web {
    async fn connected(&self) {
        self.configured(PORTAL_ADDR.to_string()).await;
    }

    async fn disconnected(&self) {}
}

// The certificate exists once the Portal is bound, so the page is served from then on.
#[objectspell::receiver]
impl Portal for Web {
    async fn listening(&self, _addr: String, cert_digest: Vec<u8>) {
        tokio::spawn(serve_page(format!("{cert_digest:?}")));
        println!("server: open http://{HTTP_ADDR}/");
    }

    async fn opened(&self) {}

    async fn closed(&self, _reason: String) {}
}

/// The page and, from the same origin, the digest it pins (a JSON array of bytes).
async fn serve_page(digest: String) {
    let router = Router::new()
        .route(
            "/cert-digest",
            get(move || async move { ([(CONTENT_TYPE, "application/json")], digest) }),
        )
        .fallback_service(ServeDir::new(PAGE_DIR));
    let listener = tokio::net::TcpListener::bind(HTTP_ADDR).await.expect("bind 127.0.0.1:4434");
    axum::serve(listener, router).await.expect("serve the page");
}
```

`examples/simple/server/src/portal.rs`:
```rust
//! portal -- the Portal listens where `Web` says

use portalcraft::Portal;

#[objectspell::receiver]
impl Web for Portal {
    async fn configured(&mut self, addr: String) {
        self.listen(addr);
    }
}
```

`examples/simple/server/src/app.rs`:
```rust
#[objectspell::emitter]
pub trait App {
    async fn something_happened(message: String);
    async fn completed();
}

#[objectspell::state]
pub struct App {}

impl App {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub async fn action(&self) {
        self.something_happened("OK".to_string()).await;
    }
}

// Acts once a browser is there to hear it: signals no peer imports are dropped.
#[objectspell::receiver]
impl Portal for App {
    async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

    async fn opened(&self) {
        self.action().await;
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

`examples/simple/server/src/monitor.rs`:
```rust
#[objectspell::emitter]
pub trait Monitor {}

#[objectspell::state]
pub struct Monitor {}

impl Monitor {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub fn show(&self, text: &str) {
        println!("[Monitor] {}", text);
    }
}

#[objectspell::receiver]
impl App for Monitor {
    async fn something_happened(&self, message: String) {
        self.show(&format!("App said {message:?}"));
    }

    async fn completed(&self) {
        self.show("App completed");
    }
}
```

`examples/simple/server/src/connector.rs`:
```rust
use objectspell::Connector;

#[objectspell::receiver]
impl App for Connector {
    async fn something_happened(&self, _message: String) {}

    async fn completed(&self) {
        self.disconnect().await;
    }
}
```

`examples/simple/server/src/view.rs`:
```rust
// front-end contract

#[portalcraft::emitter]
pub trait View {
    async fn updated();
}
```

- [ ] **Step 2: The browser** — `examples/simple/browser/Cargo.toml`

```toml
[package]
name = "simple-browser"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
objectspell = { path = "../../../../objectspell-rs/objectspell" }
portalcraft = { path = "../../../portalcraft" }
tokio = { version = "1", features = ["sync"] }
yew = { version = "0.22.0", features = ["csr"] }
wasm-bindgen-futures = "0.4.79"
gloo-net = { version = "0.7.0", default-features = false, features = ["http", "json"] }
web-sys = { version = "0.3.106", features = ["console", "Location", "Window"] }
```

`examples/simple/browser/index.html`:
```html
<!DOCTYPE html>
<html>
    <head>
        <meta charset="utf-8" />
        <title>portalcraft</title>
        <style>body { font: 16px/1.5 system-ui, sans-serif; max-width: 40rem; margin: 2rem auto; padding: 0 1rem; }</style>
    </head>
    <body></body>
</html>
```

`examples/simple/browser/src/main.rs`:
```rust
//! The browser subsystem.
//!
//! - `View` renders the page, and updates once the server's `App` says something
//! - `Dashboard` shows the update and closes; the topology then disconnects
//! - `Web` finds the server: this page's host, and the digest served next to the page

pub mod app; // back-end contract
pub mod connector;
pub mod dashboard;
pub mod page;
pub mod portal;
pub mod view;
pub mod web;

use objectspell::Connector;
use portalcraft::Portal;
use wasm_bindgen_futures::spawn_local;

fn main() {
    // No Tokio runtime in a browser: the topology runs on the page's event loop.
    spawn_local(async {
        let view = view::View::new();
        let dashboard = dashboard::Dashboard::new();
        let web = web::Web::new();
        let portal = Portal::new();

        // no need for App: it lives on the server
        match Connector::new().connect((view, dashboard, web, portal)).await {
            Ok(()) => web_sys::console::log_1(&"browser: disconnected".into()),
            Err(error) => web_sys::console::error_1(&error.to_string().into()),
        }
    });
}
```

`examples/simple/browser/src/web.rs`:
```rust
//! web -- finds the server: this page's host, and the digest served next to the page

use tokio::sync::oneshot;
use wasm_bindgen_futures::spawn_local;

/// Served by the server on this page's own origin.
const DIGEST_URL: &str = "/cert-digest";
const PORTAL_PORT: u16 = 4433;

#[objectspell::emitter]
pub trait Web {
    async fn configured(url: String, cert_digest: Vec<u8>);
}

#[objectspell::state]
pub struct Web {}

impl Web {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Connector for Web {
    async fn connected(&self) {
        match fetch_cert_digest().await {
            Ok(cert_digest) => self.configured(server_url(), cert_digest).await,
            Err(error) => {
                web_sys::console::error_1(&format!("cannot fetch {DIGEST_URL}: {error}").into());
            }
        }
    }

    async fn disconnected(&self) {}
}

/// The Portal on the host this page came from.
fn server_url() -> String {
    let host = web_sys::window()
        .and_then(|window| window.location().hostname().ok())
        .unwrap_or_else(|| "127.0.0.1".to_string());
    format!("https://{host}:{PORTAL_PORT}")
}

/// The digest, as a `Send` future. Handlers must be `Send` and a browser fetch is not, so the
/// fetch runs on the page's event loop and its result comes back on a channel.
async fn fetch_cert_digest() -> Result<Vec<u8>, String> {
    let (done, result) = oneshot::channel();
    spawn_local(async move {
        let _ = done.send(fetch().await);
    });
    result.await.map_err(|_| "the fetch was dropped".to_string())?
}

async fn fetch() -> Result<Vec<u8>, String> {
    gloo_net::http::Request::get(DIGEST_URL)
        .send()
        .await
        .map_err(|error| error.to_string())?
        .json::<Vec<u8>>()
        .await
        .map_err(|error| error.to_string())
}
```

`examples/simple/browser/src/portal.rs`:
```rust
//! portal -- the Portal dials where `Web` says

use portalcraft::Portal;

#[objectspell::receiver]
impl Web for Portal {
    async fn configured(&mut self, url: String, cert_digest: Vec<u8>) {
        self.dial(url, cert_digest);
    }
}
```

`examples/simple/browser/src/view.rs`:
```rust
use tokio::sync::mpsc::{self, UnboundedSender};

use crate::page::{self, UiEvent};

#[objectspell::emitter]
pub trait View {
    async fn updated();
    /// Stays local: a sender is not `Serialize`.
    async fn ui_ready(ui: UnboundedSender<UiEvent>);
}

#[objectspell::state]
pub struct View {}

impl View {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub async fn update(&self) {
        self.updated().await;
    }
}

#[objectspell::receiver]
impl Connector for View {
    async fn connected(&self) {
        // Prepare the Yew stuff here: the page listens for what the dashboard reports.
        let (ui, ui_events) = mpsc::unbounded_channel();
        page::render(ui_events);
        self.ui_ready(ui).await;
    }

    async fn disconnected(&self) {}
}

// Receives the back-end signals.
#[objectspell::receiver]
impl App for View {
    async fn something_happened(&self, _message: String) {
        self.update().await;
    }

    async fn completed(&self) {}
}
```

`examples/simple/browser/src/dashboard.rs`:
```rust
use tokio::sync::mpsc::UnboundedSender;

use crate::page::UiEvent;

#[objectspell::emitter]
pub trait Dashboard {
    async fn closed();
}

#[objectspell::state]
pub struct Dashboard {
    /// Yew handles are not `Send`, so the page is reached through a channel.
    pub ui: Option<UnboundedSender<UiEvent>>,
}

impl Dashboard {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl View for Dashboard {
    async fn updated(&self) {
        // Update the Yew component...
        if let Some(ui) = &self.ui {
            let _ = ui.send(UiEvent::Updated);
        }
        // ...and then:
        self.closed().await;
    }

    async fn ui_ready(&mut self, ui: UnboundedSender<UiEvent>) {
        self.ui = Some(ui);
    }
}
```

`examples/simple/browser/src/connector.rs`:
```rust
use objectspell::Connector;

#[objectspell::receiver]
impl Dashboard for Connector {
    async fn closed(&self) {
        self.disconnect().await;
    }
}
```

`examples/simple/browser/src/app.rs`:
```rust
// back-end contract

#[portalcraft::emitter]
pub trait App {
    async fn something_happened(message: String);
    async fn completed();
}
```

`examples/simple/browser/src/page.rs`:
```rust
//! The Yew page: one line of status.

use std::cell::RefCell;
use std::rc::Rc;

use tokio::sync::mpsc::UnboundedReceiver;
use wasm_bindgen_futures::spawn_local;
use yew::{html, Component, Context, Html, Properties};

pub enum UiEvent {
    Updated,
}

/// Render the page into `<body>`; it lives as long as the tab.
pub fn render(ui_events: UnboundedReceiver<UiEvent>) {
    let handle = yew::Renderer::<Page>::with_props(PageProps {
        ui_events: Rc::new(RefCell::new(Some(ui_events))),
    })
    .render();
    std::mem::forget(handle);
}

#[derive(Properties)]
pub struct PageProps {
    /// Taken once, by the first `create`.
    ui_events: Rc<RefCell<Option<UnboundedReceiver<UiEvent>>>>,
}

impl PartialEq for PageProps {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.ui_events, &other.ui_events)
    }
}

pub struct Page {
    updated: bool,
}

impl Component for Page {
    type Message = UiEvent;
    type Properties = PageProps;

    fn create(ctx: &Context<Self>) -> Self {
        if let Some(mut ui_events) = ctx.props().ui_events.borrow_mut().take() {
            let link = ctx.link().clone();
            spawn_local(async move {
                while let Some(event) = ui_events.recv().await {
                    link.send_message(event);
                }
            });
        }
        Self { updated: false }
    }

    fn update(&mut self, _ctx: &Context<Self>, msg: Self::Message) -> bool {
        match msg {
            UiEvent::Updated => self.updated = true,
        }
        true
    }

    fn view(&self, _ctx: &Context<Self>) -> Html {
        html! {
            <main>
                <h1>{ "portalcraft" }</h1>
                <p>{ if self.updated {
                    "The server spoke, the view updated, and the dashboard closed."
                } else {
                    "Waiting for the server…"
                } }</p>
            </main>
        }
    }
}
```

Root `Cargo.toml`: add `"examples/simple/server"` and `"examples/simple/browser"` to `members`, and
`"examples/simple/server"` to `default-members` (`simple-browser` only builds for wasm32).

- [ ] **Step 3: Build both sides**

```bash
cargo clippy -p simple-server -- -D warnings
cargo clippy -p simple-browser --target wasm32-unknown-unknown -- -D warnings
cd examples/simple/browser && trunk build && cd ../../..
```
Expected: all succeed, and `examples/simple/browser/dist/index.html` exists.

- [ ] **Step 4: Run it end to end in Chrome**

Start the server in the background: `cargo run -p simple-server`
Expected stdout: `server: open http://127.0.0.1:4434/`.

Open `http://127.0.0.1:4434/` in Chrome: in Claude in Chrome, open a new tab, navigate there,
then read the page and the console messages. Expected:
- **The page** first shows `Waiting for the server…`, then
  `The server spoke, the view updated, and the dashboard closed.`
- **The browser console** shows `browser: disconnected`.
- **Server stdout** shows `[Monitor] App said "OK"`, then `[Monitor] App completed`, and the
  process exits on its own.

**`__wasm_call_ctors`.** Task 1 Step 7b settled whether the module's constructors run on their
own. Outcome: _(recorded by Task 1 Step 7b)_. If they do not, this `main`
(`examples/simple/browser/src/main.rs`) makes the call first, as `inventory`'s documentation
prescribes, and the README's limitations say so (Task 12):
```rust
#[cfg(target_family = "wasm")]
unsafe extern "C" {
    fn __wasm_call_ctors();
}

fn main() {
    #[cfg(target_family = "wasm")]
    unsafe { __wasm_call_ctors() };
    // …
}
```
Without the call, nothing registered through `inventory` exists in the module: no receivers, no
contracts and no encoders. The page then never renders and the console stays empty; no wiring
error appears.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock examples/simple/server examples/simple/browser
git commit -m "Add the server and browser subsystems from the sketch"
```

---

### Task 11: The chat demo (`examples/chat`)

**Files:**
- Create: `examples/chat/server/{Cargo.toml,src/main.rs,src/post.rs,src/room.rs,src/composer.rs,src/web.rs,src/portal.rs}`
- Create: `examples/chat/browser/{Cargo.toml,index.html,src/main.rs,src/post.rs,src/room.rs,src/composer.rs,src/chat_view.rs,src/app.rs,src/web.rs,src/portal.rs}`
- Modify: root `Cargo.toml`

**Interfaces:**
- Consumes the same API as Task 10.
- The two subsystems share a contract, written on each side:
  - `Post { author: String, text: String, at_ms: u64 }`, which is
    `Clone + Debug + PartialEq + Serialize + Deserialize`;
  - `Room`: `message_posted(post: Post)` and `history_replayed(posts: Vec<Post>)`;
  - `Composer`: `message_sent(author: String, text: String)`. The browser's `Composer` also has
    `ready(drafts)`, which stays local, so the server's contract does not declare it.

- [ ] **Step 1: chat-server** — `examples/chat/server/Cargo.toml`

```toml
[package]
name = "chat-server"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
objectspell = { path = "../../../../objectspell-rs/objectspell" }
portalcraft = { path = "../../../portalcraft" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["rt-multi-thread", "macros", "net"] }
axum = "0.8.9"
tower-http = { version = "0.7.1", features = ["fs"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
```

`examples/chat/server/src/post.rs` (and the same file as `examples/chat/browser/src/post.rs`):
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

`examples/chat/server/src/room.rs`:
```rust
//! room -- holds the conversation; its signals reach every browser

use std::time::{SystemTime, UNIX_EPOCH};

use crate::post::Post;

/// Kept small enough that a full replay fits one 64 KiB frame: 25 posts of at most 540
/// characters (500 of text, 40 of name), at up to 4 bytes each, come to 54,000 bytes.
const HISTORY: usize = 25;
const TEXT_CHARS: usize = 500;
const AUTHOR_CHARS: usize = 40;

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
            name => name.chars().take(AUTHOR_CHARS).collect(),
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
    async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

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

`examples/chat/server/src/composer.rs`:
```rust
//! composer -- contract: one lives in each browser

#[portalcraft::emitter]
pub trait Composer {
    async fn message_sent(author: String, text: String);
}
```

`examples/chat/server/src/main.rs`:
```rust
//! chat-server -- the room.
//!
//! - `Room` lives here; one `Composer` lives in each browser (`chat-browser`)
//! - `Web` tells the Portal where to listen, then serves chat-browser's build and the
//!   certificate digest on http://127.0.0.1:4434

mod composer;
mod portal;
mod post;
mod room;
mod web;

use objectspell::Connector;
use portalcraft::Portal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .init();

    let room = room::Room::new();
    let web = web::Web::new();
    let portal = Portal::new();

    Connector::new().connect((room, web, portal)).await?;
    Ok(())
}
```

`examples/chat/server/src/web.rs`: the same as `examples/simple/server/src/web.rs`, whose
`PAGE_DIR` already names the sibling `browser` dir, except for the line printed on `listening`:
`chat-server: open http://{HTTP_ADDR}/ in two tabs`.

`examples/chat/server/src/portal.rs`: the same as `examples/simple/server/src/portal.rs`.

- [ ] **Step 2: chat-browser** — `examples/chat/browser/Cargo.toml`

```toml
[package]
name = "chat-browser"
version.workspace = true
edition.workspace = true
rust-version.workspace = true
publish.workspace = true

[dependencies]
objectspell = { path = "../../../../objectspell-rs/objectspell" }
portalcraft = { path = "../../../portalcraft" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["sync"] }
yew = { version = "0.22.0", features = ["csr"] }
wasm-bindgen-futures = "0.4.79"
js-sys = "0.3.106"
gloo-net = { version = "0.7.0", default-features = false, features = ["http", "json"] }
web-sys = { version = "0.3.106", features = ["console", "HtmlInputElement", "InputEvent", "KeyboardEvent", "Location", "Window"] }
```

`examples/chat/browser/index.html`:
```html
<!DOCTYPE html>
<html>
    <head>
        <meta charset="utf-8" />
        <title>portalcraft chat</title>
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

`examples/chat/browser/src/room.rs`:
```rust
//! room -- contract: lives in chat-server

use crate::post::Post;

#[portalcraft::emitter]
pub trait Room {
    async fn message_posted(post: Post);
    async fn history_replayed(posts: Vec<Post>);
}
```

`examples/chat/browser/src/composer.rs`:
```rust
//! composer -- lives here; turns what is typed into signals for the room

use tokio::sync::mpsc::{self, UnboundedSender};

/// One message as typed, before the room has it.
pub struct Draft {
    pub author: String,
    pub text: String,
}

#[objectspell::emitter]
pub trait Composer {
    async fn message_sent(author: String, text: String);
    /// Stays local: hands the page a way to send drafts here.
    async fn ready(drafts: UnboundedSender<Draft>);
}

#[objectspell::state]
pub struct Composer {}

impl Composer {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Connector for Composer {
    /// A source component: runs for the life of the page, fed by the UI. It keeps the
    /// receiving end, which is not `Clone` and so cannot travel in a signal.
    async fn connected(&self) {
        let (drafts_tx, mut drafts) = mpsc::unbounded_channel();
        self.ready(drafts_tx).await;
        while let Some(draft) = drafts.recv().await {
            self.message_sent(draft.author, draft.text).await;
        }
    }

    async fn disconnected(&self) {}
}
```

`examples/chat/browser/src/chat_view.rs`:
```rust
//! chat_view -- lives here; renders the page, and tells it what the room and the portal report

use tokio::sync::mpsc::{self, UnboundedSender};

use crate::app;
use crate::composer::Draft;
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
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    fn tell(&self, event: UiEvent) {
        if let Some(ui) = &self.ui {
            let _ = ui.send(event);
        }
    }
}

#[objectspell::receiver]
impl Composer for ChatView {
    /// The page needs both ends: drafts go to the composer, events come from here.
    async fn ready(&mut self, drafts: UnboundedSender<Draft>) {
        let (ui, events) = mpsc::unbounded_channel();
        app::render(drafts, events);
        self.ui = Some(ui);
    }

    async fn message_sent(&self, _author: String, _text: String) {}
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

`examples/chat/browser/src/app.rs`:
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

/// Render the page into `<body>`; it lives as long as the tab.
pub fn render(drafts: UnboundedSender<Draft>, events: UnboundedReceiver<UiEvent>) {
    let handle = yew::Renderer::<App>::with_props(Props {
        drafts,
        events: Rc::new(RefCell::new(Some(events))),
    })
    .render();
    std::mem::forget(handle);
}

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
                <h1>{ "portalcraft chat" }</h1>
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

`examples/chat/browser/src/main.rs`:
```rust
//! chat-browser -- one person's side of the chat.
//!
//! - `Composer` lives here and sends what is typed to the room
//! - `Room` lives in chat-server; `ChatView`, here, renders the page and shows what it posts
//! - `Web` finds the server, as in the sketch

mod app;
mod chat_view;
mod composer;
mod portal;
mod post;
mod room;
mod web;

use objectspell::Connector;
use portalcraft::Portal;
use wasm_bindgen_futures::spawn_local;

fn main() {
    spawn_local(async {
        let composer = composer::Composer::new();
        let view = chat_view::ChatView::new();
        let web = web::Web::new();
        let portal = Portal::new();

        if let Err(error) = Connector::new().connect((composer, view, web, portal)).await {
            web_sys::console::error_1(&error.to_string().into());
        }
    });
}
```

`examples/chat/browser/src/web.rs` and `src/portal.rs`: the same as in `examples/simple/browser`. A
failed digest fetch is logged to the console; a failed dial reaches the page as
`disconnected: …` through `Portal.closed`.

If Task 1 Step 7b found the `__wasm_call_ctors` call necessary, add the same lines to this
`main`.

Root `Cargo.toml`: add `"examples/chat/server"` and `"examples/chat/browser"` to `members`, and
`"examples/chat/server"` to `default-members`.

- [ ] **Step 3: Build both sides**

```bash
cargo clippy -p chat-server -- -D warnings
cargo clippy -p chat-browser --target wasm32-unknown-unknown -- -D warnings
cd examples/chat/browser && trunk build && cd ../../..
```
Expected: all clean, and `examples/chat/browser/dist/index.html` exists.

- [ ] **Step 4: Run it end to end in Chrome**

Start `cargo run -p chat-server` in the background. The sketch server must not still be running,
since both use the same ports. Then, in Chrome:
1. Open `http://127.0.0.1:4434/` in tab A and in tab B. Both show `connected`.
2. In A, type `hello` in the message field and press Enter. Both tabs list `guest-…: hello`.
3. In B, send `hi back`. Both tabs list both posts, in order.
4. Open tab C. It shows both posts at once, the history replay, and A and B still show exactly
   two posts.
5. Stop chat-server. Within about 10 s, every open tab's status becomes
   `disconnected: … — reload to reconnect`. A killed process sends no close, so the browser
   notices through the idle timeout.

- [ ] **Step 5: Commit**

```bash
git add Cargo.toml Cargo.lock examples/chat/server examples/chat/browser
git commit -m "Add the chat demo"
```

---

### Task 12: Documentation

**Files:**
- Create: `~/lab/portalcraft-rs/README.md`
- Modify: `portalcraft/src/lib.rs` (crate docs)
- Modify: `~/lab/objectspell-rs/docs/proposals/distributed-transports.md` (branch `portalcraft`)

- [ ] **Step 1: Crate docs** — replace the first line of `portalcraft/src/lib.rs` with

````rust
//! Link ObjectSpell subsystems — one on a server, any number in browsers — over WebTransport.
//!
//! Components stay plain objectspell. To listen to a component that lives in another
//! subsystem, declare its contract — its emitter block, and nothing else:
//!
//! ```ignore
//! #[portalcraft::emitter]
//! pub trait View {
//!     async fn updated();
//! }
//! ```
//!
//! Receivers listen to it by name as usual (`impl View for App`), and a [`Portal`] in the
//! topology delivers its signals and sends local ones to every peer that declares them. The
//! Portal starts when a receiver written on it says where:
//!
//! ```ignore
//! #[objectspell::receiver]
//! impl Web for Portal {
//!     async fn configured(&mut self, addr: String) {
//!         self.listen(addr); // in a browser: self.dial(url, cert_digest)
//!     }
//! }
//!
//! Connector::new().connect((app, monitor, web, Portal::new())).await?;
//! ```
//!
//! See the README for the protocol, the examples, and the limitations.
#![warn(missing_docs)]
````

Run: `cargo doc -p portalcraft --no-deps` and `cargo clippy -p portalcraft --all-targets -- -D warnings`.
Expected: no `missing_docs` warnings. Add a one-line `///` doc to any public item reported.

- [ ] **Step 2: README** — write `README.md` in objectspell-rs's README style: short sentences,
  code first. Sections, in order:
  1. **Title and intro**, in two sentences: portalcraft links ObjectSpell subsystems, on a server
     and in browsers, over WebTransport; it is a lab proof of concept.
  2. **How it reads.** Copy the spec's "How it reads" code: the server `main.rs`, `web.rs`,
     `portal.rs`, `app.rs` and the `view.rs` contract; the browser `main.rs`, `web.rs`,
     `portal.rs`, `view.rs` and the `app.rs` contract. Add one sentence each on contracts and on
     configuring the Portal: `Portal::new()`, then `listen` or `dial` from a receiver written on
     it.
  3. **Run the examples.**
     - The sketch: `cd examples/simple/browser && trunk build`, then `cargo run -p simple-server`, then open
       `http://127.0.0.1:4434`.
     - The chat: `cd examples/chat/browser && trunk build`, then `cargo run -p chat-server`, then
       open two tabs.
     - Both need `~/lab/objectspell-rs` on branch `portalcraft`.
  4. **What crosses, and what does not.** Prose from the spec's decisions 3 and 6 and its Errors
     section, covering:
     - the `Portal` channel (`opened()`, `closed(reason)`, and on the server
       `listening(addr, cert_digest)`);
     - signals with no peer are dropped;
     - lifecycle signals stay local;
     - the session-open signature check;
     - graceful shutdown;
     - the objectspell `serde` feature: a signal crosses only if all its parameters are
       `Serialize`; the others, such as `View.ui_ready`, stay local.
  5. **Limitations.** The spec's "Out of scope" list as bullets, plus:
     - a panic in a browser handler stops the page's whole module;
     - the `__wasm_call_ctors` note, if Task 1 Step 7b found the call necessary.
  6. **Design:** a link to `docs/design/2026-10-02-portalcraft.md`.

  Never call it a port of anything; never call objectspell-rs a port.

- [ ] **Step 3: A pointer from the objectspell proposal** — on branch `portalcraft` in
  `~/lab/objectspell-rs`, append to `docs/proposals/distributed-transports.md`:

```markdown
## Prototype: a companion crate

`~/lab/portalcraft-rs` tries the "companion crate" side of the first open question, for browsers
over WebTransport rather than a broker. It needs two core changes and no `Transport` trait:
listeners that run on the browser's event loop (`ListenerHandle`), and an optional `serde`
feature with which every emitter registers an encoder (`objectspell::encoding`). Remote
components are declared by a contract (their emitter block, under the companion's own attribute)
and enter a topology as ordinary components implementing `AnyState`. Contracts are checked when
two subsystems connect, by comparing route and parameter names.
```

- [ ] **Step 4: Final verification, all of it**

```bash
cd ~/lab/objectspell-rs && cargo test --workspace && cargo test -p objectspell --features serde \
  && cargo clippy --workspace --all-targets -- -D warnings
cd ~/lab/portalcraft-rs && cargo test && cargo clippy --all-targets -- -D warnings
cargo clippy -p portalcraft -p simple-browser -p chat-browser --target wasm32-unknown-unknown -- -D warnings
```
Expected: everything green. Then re-run the Task 10 and Task 11 browser checks once more on the
final tree.

- [ ] **Step 5: Commit both repos**

```bash
cd ~/lab/portalcraft-rs && git add README.md portalcraft/src/lib.rs
git commit -m "Write the README and the crate documentation"
cd ~/lab/objectspell-rs && git add docs/proposals/distributed-transports.md
git commit -m "Point the transports proposal at the portalcraft prototype"
```

- [ ] **Step 6: Retire this plan**, as objectspell-rs did once its wiring validation was in: the
  design doc stays as the record.

```bash
cd ~/lab/portalcraft-rs && git rm docs/plans/2026-10-04-portalcraft.md
git commit -m "Remove the implementation plan now that it is done"
```
