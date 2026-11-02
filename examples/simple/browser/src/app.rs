// back-end contract

#[portalcraft::emitter]
pub trait App {
    async fn something_happened(message: String);
    async fn completed();
}
