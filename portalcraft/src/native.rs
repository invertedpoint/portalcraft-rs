//! Accepting browser sessions on a server, with wtransport.

use std::io;
use std::net::ToSocketAddrs;
use std::time::Duration;

use objectspell::ListenerHandle;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use wtransport::endpoint::IncomingSession;
use wtransport::endpoint::endpoint_side::Server;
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
    let bound = endpoint
        .local_addr()
        .map_or(addr, |bound| bound.to_string());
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
    let (mut send, mut recv) = connection
        .accept_bi()
        .await
        .map_err(|error| error.to_string())?;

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
