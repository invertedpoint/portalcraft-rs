//! A real server Portal, against a scripted client.

mod common;

use common::{Peer, WAIT, listening, setup, spec};
use objectspell::Connector;
use portalcraft::Portal;
use portalcraft::wire::{Envelope, Hello, Message, PROTOCOL};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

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
    tokio::time::timeout(WAIT, seen.recv())
        .await
        .expect("the probe saw nothing")
        .unwrap()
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
        let Seen::Closed(reason) = next_seen(&mut seen).await else {
            panic!("not closed")
        };
        assert!(
            reason.starts_with("channel Echo is declared differently"),
            "{reason}"
        );
        assert_eq!(
            peer.hear().await,
            Some(Message::Refused(reason)),
            "the server tells the peer why"
        );
        assert_eq!(peer.hear().await, None, "and ends a refused session");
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
