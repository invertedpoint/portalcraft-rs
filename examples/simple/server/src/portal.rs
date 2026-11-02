//! portal -- the Portal listens where `Web` says

use portalcraft::Portal;

#[objectspell::receiver]
impl Web for Portal {
    async fn configured(&mut self, addr: String) {
        self.listen(addr);
    }
}
