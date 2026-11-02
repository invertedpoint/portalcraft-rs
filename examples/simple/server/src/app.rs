#[objectspell::emitter]
pub trait App {
    async fn something_happened(message: String);
    async fn completed();
}

#[objectspell::state]
pub struct App {}

impl App {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub async fn action(&self) {
        self.something_happened("OK".to_string()).await;
    }
}

// Acts once a browser is there to hear it: signals no peer imports are dropped.
#[objectspell::receiver]
impl Portal for App {
    async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

    async fn opened(&self) {
        self.action().await;
    }

    async fn closed(&self, _reason: String) {}
}

// Receives the front-end signals.
#[objectspell::receiver]
impl View for App {
    async fn updated(&self) {
        self.completed().await;
    }
}
