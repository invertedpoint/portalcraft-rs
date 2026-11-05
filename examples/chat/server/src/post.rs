//! post -- one message in the room

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Post {
    pub author: String,
    pub text: String,
    /// Milliseconds since the Unix epoch, on the server's clock.
    pub at_ms: u64,
}
