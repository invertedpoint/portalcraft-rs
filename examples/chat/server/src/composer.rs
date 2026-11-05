//! composer -- contract: one lives in each browser

#[portalcraft::emitter]
pub trait Composer {
    async fn message_sent(author: String, text: String);
}
