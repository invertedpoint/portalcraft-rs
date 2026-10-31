//! A signal emitted just before `disconnect()` still reaches the peers.
//!
//! Its own file: the receiver on the Connector applies to every topology in the binary.

mod common;

use common::{Peer, WAIT, listening, setup, spec};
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
        assert_eq!(
            peer.hear().await,
            None,
            "then the server closes the session"
        );
    };

    let (result, ()) = tokio::time::timeout(WAIT * 2, async { tokio::join!(topology, script) })
        .await
        .expect("the topology did not shut down");
    result.unwrap();
}
