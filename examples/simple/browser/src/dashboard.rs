use tokio::sync::mpsc::UnboundedSender;

use crate::page::UiEvent;

#[objectspell::emitter]
pub trait Dashboard {
    async fn closed();
}

#[objectspell::state]
pub struct Dashboard {
    /// Yew handles are not `Send`, so the page is reached through a channel.
    pub ui: Option<UnboundedSender<UiEvent>>,
}

impl Dashboard {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl View for Dashboard {
    async fn updated(&self) {
        // Update the Yew component...
        if let Some(ui) = &self.ui {
            let _ = ui.send(UiEvent::Updated);
        }
        // ...and then:
        self.closed().await;
    }

    async fn ui_ready(&mut self, ui: UnboundedSender<UiEvent>) {
        self.ui = Some(ui);
    }
}
