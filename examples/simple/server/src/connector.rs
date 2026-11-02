use objectspell::Connector;

#[objectspell::receiver]
impl App for Connector {
    async fn something_happened(&self, _message: String) {}

    async fn completed(&self) {
        self.disconnect().await;
    }
}
