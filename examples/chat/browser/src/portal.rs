//! portal -- the Portal dials where `Web` says

use portalcraft::Portal;

#[objectspell::receiver]
impl Web for Portal {
    async fn configured(&mut self, url: String, cert_digest: Vec<u8>) {
        self.dial(url, cert_digest);
    }
}
