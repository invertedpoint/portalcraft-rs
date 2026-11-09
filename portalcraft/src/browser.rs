//! Dialling a server from a browser, with the browser's own WebTransport.

use js_sys::Uint8Array;
use objectspell::ListenerHandle;
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::{JsFuture, spawn_local};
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
        Err(reason) => return fail(&hub, &format!("cannot reach {url}: {reason}")),
    };
    let stream = match transport.create_bidirectional_stream().await {
        Ok(stream) => stream,
        Err(error) => return fail(&hub, &js_error(error)),
    };
    let writer = match stream.writable().get_writer() {
        Ok(writer) => writer,
        Err(error) => return fail(&hub, &js_error(error)),
    };

    let (inbound_tx, mut inbound) = mpsc::unbounded_channel();
    let chunks = reader(&stream.readable());
    let watched = transport.clone();
    spawn_local(async move {
        let mut decoder = FrameDecoder::default();
        let mut broken = false;
        let result = read_bytes(chunks, |chunk| {
            if broken {
                return;
            }
            match decoder.push(&chunk) {
                Ok(payloads) => {
                    for payload in payloads {
                        let _ = inbound_tx.send(Ok(payload));
                    }
                }
                // Refuse at once; the session then closes the transport, which ends this read.
                Err(error) => {
                    broken = true;
                    let _ = inbound_tx.send(Err(Ending::Refused(error)));
                }
            }
        })
        .await;
        if !broken {
            let ending = match result {
                Ok(()) => Ending::Peer("the server finished the stream".to_string()),
                Err(_) => Ending::Peer(closed_reason(&watched).await),
            };
            let _ = inbound_tx.send(Err(ending));
        }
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

/// Log why the session could not be set up, and report it as `Portal.closed(reason)`.
fn fail(hub: &Hub, reason: &str) {
    tracing::error!("{reason}");
    hub.fail(reason);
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
        let result: ReadableStreamReadResult = JsFuture::from(reader.read())
            .await
            .map_err(js_error)?
            .unchecked_into();
        if result.get_done().unwrap_or(true) {
            return Ok(());
        }
        on_chunk(result.get_value().unchecked_into::<Uint8Array>().to_vec());
    }
}

/// An error's text: a JavaScript `Error` as its `toString()`, a thrown string as is, and
/// anything else in its debug form.
fn js_error(error: JsValue) -> String {
    if let Some(text) = error.as_string() {
        return text;
    }
    match error.dyn_ref::<js_sys::Error>() {
        Some(error) => String::from(error.to_string()),
        None => format!("{error:?}"),
    }
}
