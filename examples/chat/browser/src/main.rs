//! chat-browser -- one person's side of the chat.
//!
//! - `Composer` lives here and sends what is typed to the room
//! - `Room` lives in chat-server; `ChatView`, here, renders the page and shows what it posts
//! - `Web` finds the server, as in the sketch

mod app;
mod chat_view;
mod composer;
mod portal;
mod post;
mod room;
mod web;

use objectspell::Connector;
use portalcraft::Portal;
use wasm_bindgen_futures::spawn_local;

fn main() {
    spawn_local(async {
        let composer = composer::Composer::new();
        let view = chat_view::ChatView::new();
        let web = web::Web::new();
        let portal = Portal::new();

        if let Err(error) = Connector::new()
            .connect((composer, view, web, portal))
            .await
        {
            web_sys::console::error_1(&error.to_string().into());
        }
    });
}
