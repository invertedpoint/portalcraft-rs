//! Link ObjectSpell subsystems — one on a server, any number in browsers — over WebTransport.
//!
//! Components stay plain objectspell. To listen to a component that lives in another
//! subsystem, declare its contract — its emitter block, and nothing else:
//!
//! ```ignore
//! #[portalcraft::emitter]
//! pub trait View {
//!     async fn updated();
//! }
//! ```
//!
//! Receivers listen to it by name as usual (`impl View for App`), and a [`Portal`] in the
//! topology delivers its signals and sends local ones to every peer that declares them. The
//! Portal starts when a receiver written on it says where:
//!
//! ```ignore
//! #[objectspell::receiver]
//! impl Web for Portal {
//!     async fn configured(&mut self, addr: String) {
//!         self.listen(addr); // in a browser: self.dial(url, cert_digest)
//!     }
//! }
//!
//! Connector::new().connect((app, monitor, web, Portal::new())).await?;
//! ```
//!
//! See the README for the protocol, the examples, and the limitations.
#![warn(missing_docs)]

// Lets `::portalcraft::…` paths in macro output resolve inside this crate too.
extern crate self as portalcraft;

#[cfg(target_arch = "wasm32")]
mod browser;
mod handshake;
mod hub;
#[cfg(not(target_arch = "wasm32"))]
mod native;
mod portal;
pub mod registry;
mod session;
mod stand_in;
#[cfg(test)]
mod testing;
pub mod wire;

pub use portal::Portal;
pub use portalcraft_macros::emitter;

#[doc(hidden)]
pub mod __private {
    pub use crate::registry::{ContractRegistration, RouteParams, decode_args, unknown_route};
    pub use objectspell::{Signal, inventory};
}
