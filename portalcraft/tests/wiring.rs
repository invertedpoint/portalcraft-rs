//! A contract takes part in connect-time validation like any local component.
//!
//! Its own file, because objectspell collects receivers per binary: this deliberately broken
//! receiver would break every other topology in the same file.

use objectspell::{Connector, WiringError};
use portalcraft::Portal;

mod weather {
    //! weather -- contract

    #[portalcraft::emitter]
    pub trait Weather {
        async fn sunny();
        async fn rainy();
    }
}

mod display {
    //! display -- forgets one of Weather's signals

    #[objectspell::state]
    pub struct Display {}

    #[objectspell::receiver]
    impl Weather for Display {
        async fn sunny(&self) {}
    }
}

#[tokio::test]
async fn a_receiver_missing_part_of_a_contract_is_rejected() {
    let error = Connector::new()
        .connect((display::Display::default(), Portal::new()))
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
    assert_eq!(
        (component.as_str(), channel.as_str()),
        ("Display", "Weather")
    );
    assert_eq!(missing, ["rainy"]);
}
