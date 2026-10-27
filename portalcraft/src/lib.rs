//! Link ObjectSpell subsystems, on a server and in browsers, over WebTransport.

mod handshake;
pub mod registry;
#[cfg(test)]
mod testing;
pub mod wire;
