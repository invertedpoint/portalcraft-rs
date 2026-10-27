//! What crosses: the contracts compiled into this binary, and the encoders objectspell
//! registers for every local emitter.

use std::fmt;

use objectspell::Signal;
use serde::de::DeserializeOwned;

use crate::wire::{ChannelSpec, RouteSig};

pub use objectspell::encoding::{EncoderRegistration, RouteParams};

/// What `#[portalcraft::emitter]` registers for a contract.
pub struct ContractRegistration {
    /// The remote component's name.
    pub channel: &'static str,
    /// Its signals, in declaration order.
    pub routes: &'static [RouteParams],
    /// Bytes for one route, back to a signal.
    pub decode: fn(&str, &[u8]) -> Result<Signal, CodecError>,
}

objectspell::inventory::collect!(ContractRegistration);

impl ContractRegistration {
    /// The contract as a peer sees it.
    pub fn spec(&self) -> ChannelSpec {
        spec_of(self.channel, self.routes)
    }
}

/// Every contract compiled into this binary.
pub fn contracts() -> impl Iterator<Item = &'static ContractRegistration> {
    objectspell::inventory::iter::<ContractRegistration>.into_iter()
}

/// Every local channel that can cross: each emitter with an encoder, except the `Connector`,
/// whose lifecycle signals stay in their own subsystem.
pub fn exportable() -> impl Iterator<Item = &'static EncoderRegistration> {
    objectspell::encoding::encoders().filter(|registration| registration.channel != "Connector")
}

/// A local channel as a peer sees it: only the routes that cross.
pub fn export_spec(registration: &EncoderRegistration) -> ChannelSpec {
    let mut spec = spec_of(registration.channel, registration.routes);
    spec.routes
        .retain(|route| (registration.serializable)(&route.name));
    spec
}

/// A channel as a peer sees it, routes sorted by name.
pub fn spec_of(channel: &str, routes: &[RouteParams]) -> ChannelSpec {
    let mut routes: Vec<RouteSig> = routes
        .iter()
        .map(|route| RouteSig {
            name: route.name.to_string(),
            params: route.params.iter().map(|param| param.to_string()).collect(),
        })
        .collect();
    routes.sort_by(|a, b| a.name.cmp(&b.name));

    ChannelSpec {
        channel: channel.to_string(),
        routes,
    }
}

/// A signal that could not be encoded or decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodecError {
    /// The channel it was on.
    pub channel: String,
    /// The signal's name.
    pub route: String,
    /// What went wrong.
    pub reason: String,
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}: {}", self.channel, self.route, self.reason)
    }
}

impl std::error::Error for CodecError {}

fn codec_error(channel: &str, route: &str, reason: String) -> CodecError {
    CodecError {
        channel: channel.to_string(),
        route: route.to_string(),
        reason,
    }
}

/// A local signal, as the bytes of an envelope's payload.
pub fn encode(registration: &EncoderRegistration, signal: &Signal) -> Result<Vec<u8>, CodecError> {
    let encoded = (registration.encode)(signal)
        .map_err(|error| codec_error(&error.channel, &error.route, error.reason))?;
    postcard::to_allocvec(&encoded)
        .map_err(|error| codec_error(&signal.channel, &signal.route, error.to_string()))
}

/// Decode a signal's arguments into a tuple in declaration order. Bytes left over mean the
/// peer declared other types.
pub fn decode_args<T: DeserializeOwned>(
    channel: &str,
    route: &str,
    bytes: &[u8],
) -> Result<T, CodecError> {
    let (args, rest) = postcard::take_from_bytes(bytes)
        .map_err(|error| codec_error(channel, route, error.to_string()))?;
    if !rest.is_empty() {
        return Err(codec_error(
            channel,
            route,
            format!("{} bytes left over after the arguments", rest.len()),
        ));
    }
    Ok(args)
}

/// The error for a route the contract does not declare.
pub fn unknown_route(channel: &str, route: &str) -> CodecError {
    codec_error(
        channel,
        route,
        "not a signal this channel declares".to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{BELL, PINGER, spec};

    #[test]
    fn a_contract_spec_sorts_routes_and_keeps_parameter_order() {
        assert_eq!(
            PINGER.spec(),
            spec("Pinger", &[("armed", &[]), ("pinged", &["n"])])
        );
    }

    #[test]
    fn a_local_channel_exports_only_the_routes_that_cross() {
        assert_eq!(export_spec(&BELL), spec("Bell", &[("rang", &["times"])]));
    }

    #[test]
    fn a_local_signal_encodes_as_a_postcard_tuple() {
        let signal = Signal::new("Bell", "rang").with_param("times", 3u32);

        assert_eq!(
            encode(&BELL, &signal).unwrap(),
            postcard::to_allocvec(&(3u32,)).unwrap()
        );
    }

    #[test]
    fn a_local_argument_of_another_type_is_an_error_not_a_panic() {
        let signal = Signal::new("Bell", "rang").with_param("times", "twice".to_string());

        let error = encode(&BELL, &signal).unwrap_err();

        assert_eq!(
            (error.channel.as_str(), error.route.as_str()),
            ("Bell", "rang")
        );
        assert!(error.reason.contains("`times`"), "{error}");
    }

    #[test]
    fn a_contract_decodes_a_postcard_tuple() {
        let bytes = postcard::to_allocvec(&(7u32,)).unwrap();

        let signal = (PINGER.decode)("pinged", &bytes).unwrap();

        assert_eq!(
            (signal.channel.as_str(), signal.route.as_str()),
            ("Pinger", "pinged")
        );
        assert_eq!(signal.param::<u32>("n"), Some(7));
    }

    #[test]
    fn bytes_that_do_not_decode_are_an_error() {
        assert!((PINGER.decode)("pinged", &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).is_err());
    }

    #[test]
    fn bytes_left_over_after_the_arguments_are_an_error() {
        let bytes = postcard::to_allocvec(&("ab".to_string(),)).unwrap();

        let error = (PINGER.decode)("pinged", &bytes).unwrap_err();

        assert_eq!(
            error.to_string(),
            "Pinger.pinged: 2 bytes left over after the arguments"
        );
    }

    #[test]
    fn an_undeclared_route_is_an_error() {
        let error = (PINGER.decode)("vanished", &[]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Pinger.vanished: not a signal this channel declares"
        );
    }

    #[test]
    fn the_connector_is_never_exported() {
        assert!(objectspell::encoding::encoders().any(|r| r.channel == "Connector"));
        assert!(exportable().all(|r| r.channel != "Connector"));
    }
}
