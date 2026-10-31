//! A receiver written on the Portal is validated like any other.
//!
//! Its own file, for the same reason as `wiring.rs`.

use objectspell::{Connector, WiringError};
use portalcraft::Portal;

mod dial {
    //! dial -- local; configures the Portal

    #[objectspell::emitter]
    pub trait Dial {
        async fn configured(addr: String);
        async fn retried();
    }

    #[objectspell::state]
    pub struct Dial {}
}

mod portal {
    //! portal -- forgets one of Dial's signals

    use portalcraft::Portal;

    #[objectspell::receiver]
    impl Dial for Portal {
        async fn configured(&mut self, addr: String) {
            self.listen(addr);
        }
    }
}

#[tokio::test]
async fn a_receiver_on_the_portal_missing_part_of_its_channel_is_rejected() {
    let error = Connector::new()
        .connect((dial::Dial::default(), Portal::new()))
        .await
        .unwrap_err();

    let WiringError::MissingRoutes {
        component,
        channel,
        missing,
    } = error
    else {
        panic!("expected MissingRoutes, got {error}");
    };
    assert_eq!((component.as_str(), channel.as_str()), ("Portal", "Dial"));
    assert_eq!(missing, ["retried"]);
}
