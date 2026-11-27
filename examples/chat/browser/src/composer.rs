//! composer -- lives here; turns what is typed into signals for the room

use tokio::sync::mpsc::{self, UnboundedSender};

/// One message as typed, before the room has it.
pub struct Draft {
    pub author: String,
    pub text: String,
}

#[objectspell::emitter]
pub trait Composer {
    async fn message_sent(author: String, text: String);
    /// Stays local: hands the page a way to send drafts here.
    async fn ready(drafts: UnboundedSender<Draft>);
}

#[objectspell::state]
pub struct Composer {}

impl Composer {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Connector for Composer {
    /// A source component: runs for the life of the page, fed by the UI. It keeps the
    /// receiving end, which is not `Clone` and so cannot travel in a signal.
    async fn connected(&self) {
        let (drafts_tx, mut drafts) = mpsc::unbounded_channel();
        self.ready(drafts_tx).await;
        while let Some(draft) = drafts.recv().await {
            self.message_sent(draft.author, draft.text).await;
        }
    }

    async fn disconnecting(&self) {}

    async fn disconnected(&self) {}
}
