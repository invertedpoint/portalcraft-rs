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

    async fn disconnecting(&self) {}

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
    result
        .await
        .map_err(|_| "the fetch was dropped".to_string())?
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
