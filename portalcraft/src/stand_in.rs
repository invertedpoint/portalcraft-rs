//! Components whose signals come from outside the topology.
//!
//! An ObjectSpell component normally emits from inside its own handlers. A stand-in has no
//! handlers: its emitter is shared with the network, which calls [`Injector::emit`] for each
//! signal that arrives. To the Connector it is an ordinary component that sends and never
//! listens, so wiring and validation treat it like any other.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use objectspell::{AnyState, EmitterCore, ListenerHandle, Signal, Topology};
use tokio::sync::mpsc::UnboundedSender;

use crate::registry::ContractRegistration;

/// A shared emitter: whoever holds one can emit on its channel.
#[derive(Clone)]
pub(crate) struct Injector {
    channel: &'static str,
    emitter: Arc<Mutex<EmitterCore>>,
}

impl Injector {
    pub(crate) fn new(channel: &'static str) -> Self {
        Self {
            channel,
            emitter: Arc::new(Mutex::new(EmitterCore::new(channel))),
        }
    }

    pub(crate) fn channel(&self) -> &'static str {
        self.channel
    }

    /// Send `signal` to every receiver wired to this channel.
    pub(crate) fn emit(&self, signal: Signal) {
        self.lock().broadcast(signal);
    }

    pub(crate) fn connect(&self, receiver: UnboundedSender<Signal>, topology: &Topology) {
        self.lock().connect(receiver, topology);
    }

    fn lock(&self) -> MutexGuard<'_, EmitterCore> {
        self.emitter.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A remote component, as this subsystem sees it.
pub(crate) struct StandIn {
    injector: Injector,
    routes: Vec<&'static str>,
}

impl StandIn {
    pub(crate) fn new(contract: &'static ContractRegistration, injector: Injector) -> Self {
        let routes = contract.routes.iter().map(|route| route.name).collect();
        Self { injector, routes }
    }
}

#[objectspell::async_trait]
impl AnyState for StandIn {
    async fn start_listener(&self, _topology: &Topology) -> Option<ListenerHandle> {
        None
    }

    async fn sender(&self) -> Option<UnboundedSender<Signal>> {
        None
    }

    async fn channels(&self) -> Vec<String> {
        Vec::new()
    }

    async fn emitter_name(&self) -> String {
        self.injector.channel().to_string()
    }

    async fn emitter_routes(&self) -> Vec<&'static str> {
        self.routes.clone()
    }

    async fn declared_routes(&self) -> HashMap<String, BTreeSet<String>> {
        HashMap::new()
    }

    async fn broadcast(&self, signal: Signal) {
        self.injector.emit(signal);
    }

    async fn connect_receiver(&self, sender: UnboundedSender<Signal>, topology: &Topology) {
        self.injector.connect(sender, topology);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{PINGER, receiver_of};

    #[tokio::test]
    async fn a_stand_in_emits_under_its_channel_with_its_routes() {
        let stand_in = StandIn::new(&PINGER, Injector::new("Pinger"));

        assert_eq!(stand_in.emitter_name().await, "Pinger");
        assert_eq!(stand_in.emitter_routes().await, ["pinged", "armed"]);
        assert!(stand_in.sender().await.is_none());
        assert!(stand_in.declared_routes().await.is_empty());
        assert!(stand_in.start_listener(&Topology::new()).await.is_none());
    }

    #[tokio::test]
    async fn what_is_injected_reaches_every_wired_receiver() {
        let injector = Injector::new("Pinger");
        let stand_in = StandIn::new(&PINGER, injector.clone());
        let (sender, mut wired) = tokio::sync::mpsc::unbounded_channel();
        stand_in.connect_receiver(sender, &Topology::new()).await;
        let mut also = receiver_of(&injector);

        injector.emit(Signal::new("Pinger", "armed"));

        assert_eq!(wired.recv().await.unwrap().route, "armed");
        assert_eq!(also.recv().await.unwrap().route, "armed");
    }
}
