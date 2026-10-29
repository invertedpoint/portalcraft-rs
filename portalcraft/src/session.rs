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
pub(crate) async fn run(
    hub: &Hub,
    inbound: &mut Inbound,
    outbound: UnboundedSender<Vec<u8>>,
) -> Ending {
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
        .map_err(|error| {
            Ending::Refused(format!("this side's hello does not fit a frame: {error}"))
        })?;
    let _ = outbound.send(hello);

    match next(inbound).await? {
        Message::Hello(theirs) => handshake::agree(hub.hello(), &theirs).map_err(Ending::Refused),
        Message::Signal(_) => Err(Ending::Refused(
            "the peer sent a signal before its hello".to_string(),
        )),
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
