use objectspell::Connector;

#[objectspell::receiver]
impl Dashboard for Connector {
    async fn closed(&self) {
        self.disconnect().await;
    }
}
