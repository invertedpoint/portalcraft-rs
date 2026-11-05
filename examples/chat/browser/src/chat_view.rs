//! chat_view -- lives here; renders the page, and tells it what the room and the portal report

use tokio::sync::mpsc::{self, UnboundedSender};

use crate::app;
use crate::composer::Draft;
use crate::post::Post;

pub enum UiEvent {
    Posted(Post),
    Replayed(Vec<Post>),
    Opened,
    Closed(String),
}

#[objectspell::state]
pub struct ChatView {
    pub ui: Option<UnboundedSender<UiEvent>>,
}

impl ChatView {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    fn tell(&self, event: UiEvent) {
        if let Some(ui) = &self.ui {
            let _ = ui.send(event);
        }
    }
}

#[objectspell::receiver]
impl Composer for ChatView {
    /// The page needs both ends: drafts go to the composer, events come from here.
    async fn ready(&mut self, drafts: UnboundedSender<Draft>) {
        let (ui, events) = mpsc::unbounded_channel();
        app::render(drafts, events);
        self.ui = Some(ui);
    }

    async fn message_sent(&self, _author: String, _text: String) {}
}

#[objectspell::receiver]
impl Room for ChatView {
    async fn message_posted(&self, post: Post) {
        self.tell(UiEvent::Posted(post));
    }

    async fn history_replayed(&self, posts: Vec<Post>) {
        self.tell(UiEvent::Replayed(posts));
    }
}

#[objectspell::receiver]
impl Portal for ChatView {
    async fn opened(&self) {
        self.tell(UiEvent::Opened);
    }

    async fn closed(&self, reason: String) {
        self.tell(UiEvent::Closed(reason));
    }
}
