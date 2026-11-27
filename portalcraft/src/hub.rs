//! What every session of one Portal shares: who is connected, what each one imports, where
//! arriving signals go, whether the Portal still imports, and whether it is shutting down.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use objectspell::Signal;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::watch;

use crate::registry::{ContractRegistration, EncoderRegistration, encode, export_spec};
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
    /// Set on `Connector.disconnecting`. From then on what peers send and the `Portal.*` emits
    /// are dropped. It sits under the lock that each delivery and emit holds, so a delivery is
    /// entirely before the flag or not at all. The lock is taken before the injector's, never
    /// after.
    closing: bool,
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
                remote: remote
                    .into_iter()
                    .map(|(c, injector)| (c.channel, (c, injector)))
                    .collect(),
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
        let mut sessions = self.lock();
        let id = sessions.next;
        sessions.next += 1;
        sessions.open.insert(id, Session { sends, outbound });
        self.emit_portal(&sessions, Signal::new(PORTAL, "opened"));
        id
    }

    /// Forget a session and emit `Portal.closed(reason)`. Closing twice reports once. This drops
    /// the hub's sender for the session; its writer ends once the session drops its own.
    pub(crate) fn close(&self, id: u64, reason: &str) {
        let mut sessions = self.lock();
        if sessions.open.remove(&id).is_some() {
            self.emit_closed(&sessions, reason);
        }
    }

    /// Emit `Portal.closed(reason)` for a session that never opened, or a Portal that could not
    /// listen or dial.
    pub(crate) fn fail(&self, reason: &str) {
        self.emit_closed(&self.lock(), reason);
    }

    fn emit_closed(&self, sessions: &Sessions, reason: &str) {
        self.emit_portal(
            sessions,
            Signal::new(PORTAL, "closed").with_param("reason", reason.to_string()),
        );
    }

    /// Emit on the Portal's channel unless importing has stopped. The caller holds the sessions
    /// lock, which is what makes the check and the emit one step.
    fn emit_portal(&self, sessions: &Sessions, signal: Signal) {
        if !sessions.closing {
            self.shared.portal.emit(signal);
        }
    }

    /// Emit `Portal.listening(addr, cert_digest)`: the server is bound.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn listening(&self, addr: String, cert_digest: Vec<u8>) {
        self.emit_portal(
            &self.lock(),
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

    /// Decode a signal from a peer and emit it from its stand-in. Once importing has stopped, the
    /// signal is checked and dropped.
    pub(crate) fn deliver(
        &self,
        envelope: Envelope,
        receive: &BTreeSet<String>,
    ) -> Result<(), String> {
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
        let sessions = self.lock();
        if !sessions.closing {
            injector.emit(signal);
        }
        Ok(())
    }

    /// Stop importing: drop what peers send and the `Portal.*` emits from now on. Sessions stay
    /// open, and `export` goes on, so what the topology still emits reaches the peers.
    pub(crate) fn stop_importing(&self) {
        self.lock().closing = true;
    }

    /// Ask every session to end once what is already queued for it has been sent.
    pub(crate) fn shutdown(&self) {
        self.shared.shutdown.send_replace(true);
    }

    pub(crate) fn watch_shutdown(&self) -> watch::Receiver<bool> {
        self.shared.shutdown.subscribe()
    }

    fn lock(&self) -> MutexGuard<'_, Sessions> {
        self.shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{BELL, PINGER, receiver_of, spec};
    use crate::wire::FrameDecoder;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

    struct Fixture {
        hub: Hub,
        pinger: Injector,
        portal: Injector,
    }

    fn fixture() -> Fixture {
        let pinger = Injector::new("Pinger");
        let portal = Injector::new(PORTAL);
        let hub = Hub::new(vec![&BELL], vec![(&PINGER, pinger.clone())], portal.clone());
        Fixture {
            hub,
            pinger,
            portal,
        }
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
        let Fixture { hub, .. } = fixture();

        hub.export(&rang(1));
        let (_, mut frames) = open(&hub, &["Bell"]);

        assert!(
            frames.try_recv().is_err(),
            "nothing is queued for a session that opens later"
        );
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
        assert_eq!(
            (envelope.channel.as_str(), envelope.route.as_str()),
            ("Bell", "rang")
        );
        assert_eq!(
            postcard::from_bytes::<(u32,)>(&envelope.payload).unwrap(),
            (2,)
        );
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
        assert_eq!(
            listening.param::<String>("addr"),
            Some("127.0.0.1:4433".to_string())
        );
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
            Envelope {
                channel: "Pinger".into(),
                route: "pinged".into(),
                payload,
            },
            &channels(&["Pinger"]),
        )
        .unwrap();

        assert_eq!(wired.try_recv().unwrap().param::<u32>("n"), Some(9));
    }

    #[test]
    fn a_signal_from_a_peer_after_disconnecting_is_dropped() {
        let Fixture {
            hub,
            pinger,
            portal,
            ..
        } = fixture();
        let mut wired = receiver_of(&pinger);
        let mut lifecycle = receiver_of(&portal);
        let armed = || Envelope {
            channel: "Pinger".into(),
            route: "armed".into(),
            payload: vec![],
        };

        hub.stop_importing();

        hub.deliver(armed(), &channels(&["Pinger"])).unwrap();
        let (id, _frames) = open(&hub, &[]);
        hub.close(id, "gone");
        hub.fail("unreachable");
        hub.listening("127.0.0.1:4433".to_string(), vec![7; 32]);

        assert!(wired.try_recv().is_err(), "a peer's signal is dropped");
        assert!(lifecycle.try_recv().is_err(), "so are the Portal's own");
        assert_eq!(hub.sessions(), 0, "the session still closed");
    }

    #[test]
    fn a_channel_this_side_did_not_agree_to_receive_is_refused() {
        let reason = fixture()
            .hub
            .deliver(
                Envelope {
                    channel: "Pinger".into(),
                    route: "armed".into(),
                    payload: vec![],
                },
                &channels(&[]),
            )
            .unwrap_err();

        assert_eq!(
            reason,
            "the peer sent Pinger.armed, but this side does not import Pinger"
        );
    }

    #[test]
    fn a_route_the_contract_does_not_declare_is_refused() {
        let reason = fixture()
            .hub
            .deliver(
                Envelope {
                    channel: "Pinger".into(),
                    route: "vanished".into(),
                    payload: vec![],
                },
                &channels(&["Pinger"]),
            )
            .unwrap_err();

        assert_eq!(
            reason,
            "Pinger.vanished: not a signal this channel declares"
        );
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
