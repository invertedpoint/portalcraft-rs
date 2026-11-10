//! One session with one peer, whatever carries its frames.
//!
//! The transport turns its stream into two pipes: frame payloads in, complete frames out. It also
//! says how its stream ended: closed, or broken by a bad frame. Both sides say hello; if the
//! hellos agree, signals flow until either side stops or the Portal shuts down. Anything
//! unexpected from the peer ends the session, not the program. The one exception is a recursive
//! contract type: postcard has no nesting limit, so a deeply nested payload can exhaust the stack.
//!
//! A side that refuses the session sends its reason as a last message, because a page never sees
//! a QUIC close reason. The peer ends the session with that reason.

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
    /// The peer ended it: the transport ended (the peer closed, or the connection broke), or the
    /// peer refused the session and said why.
    Peer(String),
    /// This side ended it: the peer said something it should not have. The peer is told why.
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

    /// The peer refused the session, saying `reason`.
    fn peer_refused(reason: &str) -> Self {
        Self::Peer(format!("the peer refused the session: {reason}"))
    }
}

/// Run one session to its end. `Portal.opened` and `Portal.closed` are emitted through the hub.
///
/// On every ending the session's outbound sender is dropped, so the transport's writer sends
/// what is queued and then stops. When this side refuses the session, the last thing queued is
/// `Message::Refused` with the reason.
pub(crate) async fn run(
    hub: &Hub,
    inbound: &mut Inbound,
    outbound: UnboundedSender<Vec<u8>>,
) -> Ending {
    let agreement = match greet(hub, inbound, &outbound).await {
        Ok(agreement) => agreement,
        Err(ending) => {
            hub.fail(ending.reason());
            tell_why(&outbound, &ending);
            return ending;
        }
    };
    for channel in &agreement.unmatched {
        tracing::warn!("this side imports {channel}, but the peer does not export it");
    }

    // The hub keeps one sender, to queue signals; this clone is for the last word.
    let id = hub.open(agreement.send, outbound.clone());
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
                Ok(Message::Refused(reason)) => break Ending::peer_refused(&reason),
            },
        }
    };
    hub.close(id, ending.reason());
    // The hub dropped the session and picks it for no more signals, so the reason goes last.
    tell_why(&outbound, &ending);
    ending
}

/// If this side refused the session, queue the reason for the peer. A reason that does not fit
/// a frame is not sent.
fn tell_why(outbound: &UnboundedSender<Vec<u8>>, ending: &Ending) {
    let Ending::Refused(reason) = ending else {
        return;
    };
    if let Ok(frame) = Message::Refused(reason.clone()).to_frame() {
        let _ = outbound.send(frame);
    }
}

async fn greet(
    hub: &Hub,
    inbound: &mut Inbound,
    outbound: &UnboundedSender<Vec<u8>>,
) -> Result<Agreement, Ending> {
    let hello = Message::Hello(hub.hello().clone())
        .to_frame()
        .map_err(|error| {
            Ending::Refused(format!("this side's hello does not fit a frame: {error}"))
        })?;
    let _ = outbound.send(hello);

    match next(inbound).await? {
        Message::Hello(theirs) => handshake::agree(hub.hello(), &theirs).map_err(Ending::Refused),
        Message::Signal(_) => Err(Ending::Refused(
            "the peer sent a signal before its hello".to_string(),
        )),
        Message::Refused(reason) => Err(Ending::peer_refused(&reason)),
    }
}

async fn next(inbound: &mut Inbound) -> Result<Message, Ending> {
    match inbound.recv().await {
        None => Err(Ending::Peer("the connection closed".to_string())),
        Some(Err(ending)) => Err(ending),
        Some(Ok(payload)) => Message::from_payload(&payload).map_err(Ending::Refused),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::PORTAL;
    use crate::registry::export_spec;
    use crate::stand_in::Injector;
    use crate::testing::{BELL, PINGER, receiver_of, spec};
    use crate::wire::{Envelope, FrameDecoder, Hello, PROTOCOL};
    use objectspell::Signal;
    use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

    struct Peer {
        to_session: UnboundedSender<Result<Vec<u8>, Ending>>,
        from_session: UnboundedReceiver<Vec<u8>>,
    }

    impl Peer {
        fn say(&self, message: &Message) {
            self.to_session
                .send(Ok(postcard::to_allocvec(message).unwrap()))
                .unwrap();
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
        (
            Peer {
                to_session,
                from_session,
            },
            session,
        )
    }

    fn peer_hello(pinger_param: &str) -> Message {
        Message::Hello(Hello {
            protocol: PROTOCOL,
            imports: vec![export_spec(&BELL)],
            exports: vec![spec(
                "Pinger",
                &[("armed", &[]), ("pinged", &[pinger_param])],
            )],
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

        let Ending::Refused(reason) = session.await.unwrap() else {
            panic!("not refused")
        };
        assert!(
            reason.starts_with("channel Pinger is declared differently"),
            "{reason}"
        );
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some(reason)
        );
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
    async fn a_refusal_before_the_hello_is_told_to_the_peer() {
        let (hub, _, _) = hub();
        let (mut peer, session) = start(&hub);

        peer.say(&Message::Signal(Envelope {
            channel: "Pinger".into(),
            route: "armed".into(),
            payload: vec![],
        }));

        let Ending::Refused(reason) = session.await.unwrap() else {
            panic!("not refused")
        };
        assert_eq!(peer.hear().await, Some(Message::Hello(hub.hello().clone())));
        assert_eq!(peer.hear().await, Some(Message::Refused(reason)));
        assert_eq!(
            peer.hear().await,
            None,
            "and then the session stops sending"
        );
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
        let Some(Message::Signal(envelope)) = peer.hear().await else {
            panic!("expected a signal")
        };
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

        let Ending::Refused(reason) = session.await.unwrap() else {
            panic!("not refused")
        };
        assert!(reason.starts_with("Pinger.pinged:"), "{reason}");
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn a_refusal_after_the_hello_is_told_to_the_peer_last() {
        let (hub, _, portal) = hub();
        let mut lifecycle = receiver_of(&portal);
        let (mut peer, session) = start(&hub);
        greeted(&mut peer).await;
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        hub.export(&Signal::new("Bell", "rang").with_param("times", 1u32));
        peer.say(&Message::Signal(Envelope {
            channel: "Pinger".into(),
            route: "pinged".into(),
            payload: vec![0xff; 6],
        }));

        let Ending::Refused(reason) = session.await.unwrap() else {
            panic!("not refused")
        };
        assert!(
            matches!(peer.hear().await, Some(Message::Signal(_))),
            "what was queued comes first"
        );
        assert_eq!(peer.hear().await, Some(Message::Refused(reason.clone())));
        assert_eq!(
            peer.hear().await,
            None,
            "and then the session stops sending"
        );
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some(reason),
            "the peer is told what this side reports"
        );
    }

    #[tokio::test]
    async fn a_framing_error_from_the_transport_is_told_to_the_peer() {
        let (hub, _, _) = hub();
        let (mut peer, session) = start(&hub);
        greeted(&mut peer).await;

        let why = "frame of 70000 bytes exceeds the 65536-byte limit".to_string();
        peer.to_session
            .send(Err(Ending::Refused(why.clone())))
            .unwrap();

        assert!(matches!(session.await.unwrap(), Ending::Refused(_)));
        assert_eq!(peer.hear().await, Some(Message::Refused(why)));
        assert_eq!(peer.hear().await, None);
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

        peer.to_session
            .send(Err(Ending::Peer("connection reset".into())))
            .unwrap();

        assert!(
            matches!(session.await.unwrap(), Ending::Peer(reason) if reason == "connection reset")
        );
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some("connection reset".to_string())
        );
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn the_peer_refusing_ends_the_session_with_its_reason() {
        let (hub, _, portal) = hub();
        let mut lifecycle = receiver_of(&portal);
        let (mut peer, session) = start(&hub);
        greeted(&mut peer).await;
        assert_eq!(lifecycle.recv().await.unwrap().route, "opened");

        peer.say(&Message::Refused("nothing agreed".into()));

        let reason = "the peer refused the session: nothing agreed";
        assert!(matches!(session.await.unwrap(), Ending::Peer(why) if why == reason));
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some(reason.to_string())
        );
        assert_eq!(peer.hear().await, None, "a refusal is not answered");
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn the_peer_refusing_instead_of_saying_hello_ends_the_session_with_its_reason() {
        let (hub, _, portal) = hub();
        let mut lifecycle = receiver_of(&portal);
        let (mut peer, session) = start(&hub);

        peer.say(&Message::Refused("no room".into()));

        let reason = "the peer refused the session: no room";
        assert!(matches!(session.await.unwrap(), Ending::Peer(why) if why == reason));
        assert_eq!(
            lifecycle.recv().await.unwrap().param::<String>("reason"),
            Some(reason.to_string())
        );
        assert_eq!(peer.hear().await, Some(Message::Hello(hub.hello().clone())));
        assert_eq!(peer.hear().await, None, "a refusal is not answered");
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
        assert!(
            matches!(peer.hear().await, Some(Message::Signal(_))),
            "the queued signal survives"
        );
        assert_eq!(
            peer.hear().await,
            None,
            "and then the session stops sending"
        );
        assert_eq!(hub.sessions(), 0);
    }

    #[tokio::test]
    async fn a_session_that_opens_after_shutdown_ends_at_once() {
        let (hub, _, _) = hub();
        hub.shutdown();
        let (mut peer, session) = start(&hub);

        greeted(&mut peer).await;

        let ending = tokio::time::timeout(std::time::Duration::from_secs(5), session)
            .await
            .expect("the session saw the shutdown that came before it")
            .unwrap();
        assert!(matches!(ending, Ending::Shutdown));
        assert_eq!(hub.sessions(), 0);
    }
}
