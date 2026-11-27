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

    async fn disconnecting(&self) {}

    async fn disconnected(&self) {}
}

// The certificate exists once the Portal is bound, so the page is served from then on.
#[objectspell::receiver]
impl Portal for Web {
    async fn listening(&self, _addr: String, cert_digest: Vec<u8>) {
        tokio::spawn(serve_page(format!("{cert_digest:?}")));
        println!("chat-server: open http://{HTTP_ADDR}/ in two tabs");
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
    let listener = tokio::net::TcpListener::bind(HTTP_ADDR)
        .await
        .expect("bind 127.0.0.1:4434");
    axum::serve(listener, router).await.expect("serve the page");
}
