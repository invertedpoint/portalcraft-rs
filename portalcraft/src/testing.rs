//! Registrations written by hand, standing in for what objectspell and the contract macro
//! generate.

use objectspell::Signal;
use objectspell::encoding::{Encoded, EncoderRegistration, RouteParams, argument};

use crate::registry::{ContractRegistration, decode_args, unknown_route};
use crate::wire::{ChannelSpec, RouteSig};

/// A local component's encoder, as objectspell's `serde` feature registers it. `wired` hands
/// over something that is not `Serialize`, so it stays local.
pub(crate) static BELL: EncoderRegistration = EncoderRegistration {
    channel: "Bell",
    routes: &[
        RouteParams {
            name: "rang",
            params: &["times"],
        },
        RouteParams {
            name: "wired",
            params: &["rope"],
        },
    ],
    serializable: |route| route == "rang",
    encode: |signal| match signal.route.as_str() {
        "rang" => Ok(Box::new((argument::<u32>(signal, "times")?,)) as Encoded),
        "wired" => Err(objectspell::encoding::local_route(signal)),
        _ => Err(objectspell::encoding::unknown_route(signal)),
    },
};

/// A contract, as `#[portalcraft::emitter]` registers it.
pub(crate) static PINGER: ContractRegistration = ContractRegistration {
    channel: "Pinger",
    routes: &[
        RouteParams {
            name: "pinged",
            params: &["n"],
        },
        RouteParams {
            name: "armed",
            params: &[],
        },
    ],
    decode: |route, bytes| match route {
        "pinged" => {
            let (n,): (u32,) = decode_args("Pinger", route, bytes)?;
            Ok(Signal::new("Pinger", route).with_param("n", n))
        }
        "armed" => {
            let (): () = decode_args("Pinger", route, bytes)?;
            Ok(Signal::new("Pinger", route))
        }
        _ => Err(unknown_route("Pinger", route)),
    },
};

/// A channel spec from literals: `spec("Pinger", &[("pinged", &["n"])])`.
pub(crate) fn spec(channel: &str, routes: &[(&str, &[&str])]) -> ChannelSpec {
    ChannelSpec {
        channel: channel.to_string(),
        routes: routes
            .iter()
            .map(|(name, params)| RouteSig {
                name: name.to_string(),
                params: params.iter().map(|param| param.to_string()).collect(),
            })
            .collect(),
    }
}

/// A receiver wired to `injector`, as the Connector would wire one.
pub(crate) fn receiver_of(
    injector: &crate::stand_in::Injector,
) -> tokio::sync::mpsc::UnboundedReceiver<Signal> {
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    injector.connect(sender, &objectspell::Topology::new());
    receiver
}
