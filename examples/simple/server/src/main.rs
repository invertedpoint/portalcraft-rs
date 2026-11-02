//! The server subsystem.
//!
//! - `App` speaks once a browser joins, and completes when the browser's `View` has updated
//! - `Monitor` shows what `App` does; the program ends once `App` completes
//! - `Web` tells the Portal where to listen, then serves the browser's build and the
//!   certificate digest on http://127.0.0.1:4434

pub mod app;
pub mod connector;
pub mod monitor;
pub mod portal;
pub mod view; // front-end contract
pub mod web;

use objectspell::Connector;
use portalcraft::Portal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .init();

    let app = app::App::new();
    let monitor = monitor::Monitor::new();
    let web = web::Web::new();
    let portal = Portal::new();

    Connector::new()
        .connect((app, monitor, web, portal))
        .await?; // View lives in the browser

    Ok(())
}
