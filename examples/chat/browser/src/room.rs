//! room -- contract: lives in chat-server

use crate::post::Post;

#[portalcraft::emitter]
pub trait Room {
    async fn message_posted(post: Post);
    async fn history_replayed(posts: Vec<Post>);
}
