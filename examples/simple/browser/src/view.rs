use tokio::sync::mpsc::{self, UnboundedSender};

use crate::page::{self, UiEvent};

#[objectspell::emitter]
pub trait View {
    async fn updated();
    /// Stays local: a sender is not `Serialize`.
    async fn ui_ready(ui: UnboundedSender<UiEvent>);
}

#[objectspell::state]
pub struct View {}

impl View {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub async fn update(&self) {
        self.updated().await;
    }
}

#[objectspell::receiver]
impl Connector for View {
    async fn connected(&self) {
        // Prepare the Yew stuff here: the page listens for what the dashboard reports.
        let (ui, ui_events) = mpsc::unbounded_channel();
        page::render(ui_events);
        self.ui_ready(ui).await;
    }

    async fn disconnecting(&self) {}

    async fn disconnected(&self) {}
}

// Receives the back-end signals.
#[objectspell::receiver]
impl App for View {
    async fn something_happened(&self, _message: String) {
        self.update().await;
    }

    async fn completed(&self) {}
}
