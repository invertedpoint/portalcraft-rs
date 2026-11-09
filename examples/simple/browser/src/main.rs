//! The browser subsystem.
//!
//! - `View` renders the page, and updates once the server's `App` says something
//! - `Dashboard` shows the update and closes; the topology then disconnects
//! - `Web` finds the server: this page's host, and the digest served next to the page

pub mod app; // back-end contract
pub mod connector;
pub mod dashboard;
pub mod page;
pub mod portal;
pub mod view;
pub mod web;

use objectspell::Connector;
use portalcraft::Portal;
use wasm_bindgen_futures::spawn_local;

fn main() {
    // Show portalcraft's warnings and errors in the browser's console.
    tracing_wasm::set_as_global_default_with_config(
        tracing_wasm::WASMLayerConfigBuilder::new()
            .set_max_level(tracing::Level::WARN)
            .build(),
    );

    // No Tokio runtime in a browser: the topology runs on the page's event loop.
    spawn_local(async {
        let view = view::View::new();
        let dashboard = dashboard::Dashboard::new();
        let web = web::Web::new();
        let portal = Portal::new();

        // no need for App: it lives on the server
        match Connector::new()
            .connect((view, dashboard, web, portal))
            .await
        {
            Ok(()) => web_sys::console::log_1(&"browser: disconnected".into()),
            Err(error) => web_sys::console::error_1(&error.to_string().into()),
        }
    });
}
