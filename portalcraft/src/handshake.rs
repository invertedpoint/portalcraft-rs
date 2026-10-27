//! Comparing two hellos: what each side may send, and whether their declarations agree.

use std::collections::BTreeSet;

use crate::wire::{ChannelSpec, Hello};

/// What two peers agreed on.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Agreement {
    /// Channels this side exports and the peer imports.
    pub(crate) send: BTreeSet<String>,
    /// Channels this side imports and the peer exports.
    pub(crate) receive: BTreeSet<String>,
    /// Channels this side imports that the peer does not export.
    pub(crate) unmatched: Vec<String>,
}

/// Compare hellos. A channel both sides declare must be declared the same way.
pub(crate) fn agree(ours: &Hello, theirs: &Hello) -> Result<Agreement, String> {
    if ours.protocol != theirs.protocol {
        return Err(format!(
            "protocol {} here, {} there",
            ours.protocol, theirs.protocol
        ));
    }

    let mut send = BTreeSet::new();
    for wanted in &theirs.imports {
        if let Some(offered) = find(&ours.exports, &wanted.channel) {
            same(offered, wanted)?;
            send.insert(wanted.channel.clone());
        }
    }

    let mut receive = BTreeSet::new();
    let mut unmatched = Vec::new();
    for wanted in &ours.imports {
        match find(&theirs.exports, &wanted.channel) {
            Some(offered) => {
                same(wanted, offered)?;
                receive.insert(wanted.channel.clone());
            }
            None => unmatched.push(wanted.channel.clone()),
        }
    }

    Ok(Agreement {
        send,
        receive,
        unmatched,
    })
}

fn find<'a>(specs: &'a [ChannelSpec], channel: &str) -> Option<&'a ChannelSpec> {
    specs.iter().find(|spec| spec.channel == channel)
}

/// `here` is this side's declaration, `there` the peer's.
fn same(here: &ChannelSpec, there: &ChannelSpec) -> Result<(), String> {
    if here == there {
        return Ok(());
    }
    Err(format!(
        "channel {} is declared differently: {} here, {} there",
        here.channel,
        describe(here),
        describe(there)
    ))
}

fn describe(spec: &ChannelSpec) -> String {
    spec.routes
        .iter()
        .map(|route| format!("{}({})", route.name, route.params.join(", ")))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::spec;
    use crate::wire::PROTOCOL;

    fn hello(imports: Vec<ChannelSpec>, exports: Vec<ChannelSpec>) -> Hello {
        Hello {
            protocol: PROTOCOL,
            imports,
            exports,
        }
    }

    fn pinger(param: &str) -> ChannelSpec {
        spec("Pinger", &[("pinged", &[param])])
    }

    fn bell() -> ChannelSpec {
        spec("Bell", &[("rang", &["times"])])
    }

    #[test]
    fn matching_declarations_agree_on_both_directions() {
        let ours = hello(vec![pinger("n")], vec![bell()]);
        let theirs = hello(vec![bell()], vec![pinger("n")]);

        let agreement = agree(&ours, &theirs).unwrap();

        assert_eq!(agreement.send, BTreeSet::from(["Bell".to_string()]));
        assert_eq!(agreement.receive, BTreeSet::from(["Pinger".to_string()]));
        assert!(agreement.unmatched.is_empty());
    }

    #[test]
    fn a_channel_declared_differently_is_refused_with_both_sides_named() {
        let ours = hello(vec![pinger("n")], vec![]);
        let theirs = hello(vec![], vec![pinger("count")]);

        assert_eq!(
            agree(&ours, &theirs).unwrap_err(),
            "channel Pinger is declared differently: pinged(n) here, pinged(count) there"
        );
    }

    #[test]
    fn an_import_nobody_exports_is_unmatched_not_refused() {
        let agreement = agree(&hello(vec![pinger("n")], vec![]), &hello(vec![], vec![])).unwrap();

        assert_eq!(agreement.unmatched, ["Pinger"]);
        assert!(agreement.receive.is_empty());
    }

    #[test]
    fn a_channel_they_import_but_we_do_not_export_is_ignored() {
        let agreement = agree(&hello(vec![], vec![]), &hello(vec![bell()], vec![])).unwrap();

        assert!(agreement.send.is_empty());
    }

    #[test]
    fn different_protocols_are_refused() {
        let theirs = Hello {
            protocol: PROTOCOL + 1,
            ..hello(vec![], vec![])
        };

        assert_eq!(
            agree(&hello(vec![], vec![]), &theirs).unwrap_err(),
            "protocol 1 here, 2 there"
        );
    }
}
