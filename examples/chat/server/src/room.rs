//! room -- holds the conversation; its signals reach every browser

use std::time::{SystemTime, UNIX_EPOCH};

use crate::post::Post;

/// Kept small enough that a full replay fits one 64 KiB frame: 25 posts of at most 540
/// characters (500 of text, 40 of name), at up to 4 bytes each, come to 54,000 bytes.
const HISTORY: usize = 25;
const TEXT_CHARS: usize = 500;
const AUTHOR_CHARS: usize = 40;

#[objectspell::emitter]
pub trait Room {
    async fn message_posted(post: Post);
    async fn history_replayed(posts: Vec<Post>);
}

#[objectspell::state]
pub struct Room {
    pub history: Vec<Post>,
}

impl Room {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }
}

#[objectspell::receiver]
impl Composer for Room {
    async fn message_sent(&mut self, author: String, text: String) {
        let text: String = text.trim().chars().take(TEXT_CHARS).collect();
        if text.is_empty() {
            return;
        }
        let author = match author.trim() {
            "" => "anonymous".to_string(),
            name => name.chars().take(AUTHOR_CHARS).collect(),
        };

        let post = Post {
            author,
            text,
            at_ms: now_ms(),
        };
        self.history.push(post.clone());
        if self.history.len() > HISTORY {
            self.history.remove(0);
        }
        self.message_posted(post).await;
    }
}

#[objectspell::receiver]
impl Portal for Room {
    async fn listening(&self, _addr: String, _cert_digest: Vec<u8>) {}

    /// A new tab gets the conversation so far. Every tab receives it, but a tab keeps only
    /// the first replay it gets, so the tabs already open are unaffected.
    async fn opened(&self) {
        self.history_replayed(self.history.clone()).await;
    }

    async fn closed(&self, _reason: String) {}
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}
