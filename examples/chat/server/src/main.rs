//! chat-server -- the room.
//!
//! - `Room` lives here; one `Composer` lives in each browser (`chat-browser`)
//! - `Web` tells the Portal where to listen, then serves chat-browser's build and the
//!   certificate digest on http://127.0.0.1:4434

mod composer;
mod portal;
mod post;
mod room;
mod web;

use objectspell::Connector;
use portalcraft::Portal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new("info"))
        .init();

    let room = room::Room::new();
    let web = web::Web::new();
    let portal = Portal::new();

    Connector::new().connect((room, web, portal)).await?;
    Ok(())
}
