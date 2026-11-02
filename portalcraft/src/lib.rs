//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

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
