//! A contract declares a component that lives in another subsystem.

use objectspell::Signal;
use portalcraft::registry::{ContractRegistration, contracts, encode, exportable};
use portalcraft::wire::{ChannelSpec, RouteSig};

mod app {
    //! app -- back-end contract

    #[portalcraft::emitter]
    pub trait App {
        async fn something_happened(message: String);
        async fn completed();
    }
}

mod view {
    //! view -- lives here, and listens to the remote App

    #[objectspell::emitter]
    pub trait View {
        async fn updated();
    }

    #[objectspell::state]
    pub struct View {}

    #[objectspell::receiver]
    impl App for View {
        async fn something_happened(&self, _message: String) {
            self.updated().await;
        }

        async fn completed(&self) {}
    }
}

mod chime {
    //! chime -- local, shaped exactly like the contract below

    #[objectspell::emitter]
    pub trait Chime {
        async fn rang(times: u32, by: String);
    }

    #[objectspell::state]
    pub struct Chime {}
}

mod bell {
    //! bell -- a contract with the same signal as Chime

    #[portalcraft::emitter]
    pub trait Bell {
        async fn rang(times: u32, by: String);
    }
}

mod relay {
    //! relay -- a contract whose parameters share names with the decoder's own variables

    #[portalcraft::emitter]
    pub trait Relay {
        async fn forwarded(route: String, bytes: Vec<u8>);
    }
}

fn contract(channel: &str) -> &'static ContractRegistration {
    contracts()
        .find(|registration| registration.channel == channel)
        .unwrap_or_else(|| panic!("no contract for {channel}"))
}

#[test]
fn a_contract_registers_its_routes_and_parameters() {
    assert_eq!(
        contract("App").spec(),
        ChannelSpec {
            channel: "App".into(),
            routes: vec![
                RouteSig {
                    name: "completed".into(),
                    params: vec![]
                },
                RouteSig {
                    name: "something_happened".into(),
                    params: vec!["message".into()]
                },
            ],
        }
    );
}

#[test]
fn a_contract_is_not_a_local_channel() {
    assert!(exportable().all(|registration| registration.channel != "App"));
    assert!(exportable().any(|registration| registration.channel == "View"));
}

#[test]
fn a_contract_decodes_its_signals() {
    let bytes = postcard::to_allocvec(&("OK".to_string(),)).unwrap();

    let signal = (contract("App").decode)("something_happened", &bytes).unwrap();

    assert_eq!(
        (signal.channel.as_str(), signal.route.as_str()),
        ("App", "something_happened")
    );
    assert_eq!(signal.param::<String>("message"), Some("OK".to_string()));
}

#[test]
fn a_signal_without_arguments_decodes_from_no_bytes() {
    assert_eq!(
        (contract("App").decode)("completed", &[]).unwrap().route,
        "completed"
    );
}

#[test]
fn what_a_local_emitter_encodes_its_contract_decodes() {
    let chime = exportable()
        .find(|registration| registration.channel == "Chime")
        .unwrap();
    let signal = Signal::new("Chime", "rang")
        .with_param("times", 2u32)
        .with_param("by", "max".to_string());

    let bytes = encode(chime, &signal).unwrap();
    let back = (contract("Bell").decode)("rang", &bytes).unwrap();

    assert_eq!(back.param::<u32>("times"), Some(2));
    assert_eq!(back.param::<String>("by"), Some("max".to_string()));
}

#[test]
fn bytes_that_do_not_decode_are_an_error_not_a_panic() {
    assert!((contract("App").decode)("something_happened", &[0xff; 6]).is_err());
}

#[test]
fn an_undeclared_route_is_an_error() {
    let error = (contract("App").decode)("vanished", &[]).unwrap_err();
    assert_eq!(
        error.to_string(),
        "App.vanished: not a signal this channel declares"
    );
}

#[test]
fn a_parameter_may_share_a_name_with_the_decoders_variables() {
    let bytes = postcard::to_allocvec(&("north".to_string(), vec![1u8, 2])).unwrap();

    let signal = (contract("Relay").decode)("forwarded", &bytes).unwrap();

    assert_eq!(signal.route, "forwarded");
    assert_eq!(signal.param::<String>("route"), Some("north".to_string()));
    assert_eq!(signal.param::<Vec<u8>>("bytes"), Some(vec![1, 2]));
}
