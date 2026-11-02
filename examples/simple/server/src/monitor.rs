#[objectspell::emitter]
pub trait Monitor {}

#[objectspell::state]
pub struct Monitor {}

impl Monitor {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub fn show(&self, text: &str) {
        println!("[Monitor] {}", text);
    }
}

#[objectspell::receiver]
impl App for Monitor {
    async fn something_happened(&self, message: String) {
        self.show(&format!("App said {message:?}"));
    }

    async fn completed(&self) {
        self.show("App completed");
    }
}
