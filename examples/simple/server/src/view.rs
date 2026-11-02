// front-end contract

#[portalcraft::emitter]
pub trait View {
    async fn updated();
}
