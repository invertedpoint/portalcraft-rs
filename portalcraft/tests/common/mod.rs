//! A hand-scripted WebTransport client standing in for a browser, and helpers around it.
//!
//! Every topology in a binary that uses this module must connect a [`setup`]: the receiver
//! below, written on the Portal, listens to it.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::time::Duration;

use portalcraft::wire::{ChannelSpec, FrameDecoder, Message, RouteSig};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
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

        async fn disconnecting(&self) {}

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
            // Loopback only: a dual-stack socket can lose replies to another program's IPv4 socket.
            .with_bind_address("127.0.0.1:0".parse().unwrap())
            .with_server_certificate_hashes([Sha256Digest::from(digest)])
            .build();
        let endpoint = Endpoint::client(config).unwrap();
        let connection = endpoint
            .connect(format!("https://127.0.0.1:{port}"))
            .await
            .unwrap();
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
        self.send
            .write_all(&message.to_frame().unwrap())
            .await
            .unwrap();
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
                        self.pending
                            .push_back(Message::from_payload(&payload).unwrap());
                    }
                }
                Ok(None) | Err(_) => return None,
            }
        }
    }
}
