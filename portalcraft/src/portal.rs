//! The Portal: the component that carries a subsystem's signals to and from its peers.

use std::any::{Any, TypeId};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use objectspell::connector::Connectable;
use objectspell::tokio::sync::Mutex;
use objectspell::{
    AnyState, DispatcherRegistration, ListenerHandle, Signal, SignalDispatcher, StateCore, Topology,
};
use tokio::sync::{mpsc, oneshot};

use crate::hub::{Hub, PORTAL, PORTAL_ROUTES};
use crate::registry::{ContractRegistration, contracts, exportable};
use crate::stand_in::{Injector, StandIn};

/// Carries this subsystem's signals to and from its peers.
///
/// Put it in the tuple given to `Connector::connect`. It brings one stand-in for every contract
/// (`#[portalcraft::emitter]`) compiled into this binary, so remote components are never listed.
/// It sends every local signal a peer imports.
///
/// It starts when told where. Write a receiver on it, such as `impl Web for Portal`, that calls
/// `listen(addr)` on a server or `dial(url, cert_digest)` in a browser. That receiver is
/// validated like any other.
///
/// It emits on its own channel, `Portal`: per session, `opened()` once the peers' hellos agree
/// and `closed(reason: String)` when the session ends. `closed` also reports a session refused
/// before it opened, and a failed `listen` or `dial`. A server Portal also emits
/// `listening(addr: String, cert_digest: Vec<u8>)` once bound. From `Connector.disconnecting`
/// on, it emits none of these. A signal no peer imports is dropped, so a component that needs a
/// peer should act on `opened`.
pub struct Portal {
    pub(crate) hub: Hub,
    /// The Portal's own channel, shared with the hub.
    injector: Injector,
    remote: Vec<(&'static ContractRegistration, Injector)>,
    /// Set by `listen` or `dial`.
    pub(crate) running: Option<Running>,
}

/// A network that `listen` or `dial` started.
pub(crate) struct Running {
    pub(crate) stop: oneshot::Sender<()>,
    pub(crate) network: ListenerHandle,
}

impl Portal {
    /// A Portal that has not started; see [`Portal`].
    pub fn new() -> Self {
        let injector = Injector::new(PORTAL);
        let remote: Vec<_> = contracts()
            .map(|contract| (contract, Injector::new(contract.channel)))
            .collect();
        let hub = Hub::new(exportable().collect(), remote.clone(), injector.clone());
        Self {
            hub,
            injector,
            remote,
            running: None,
        }
    }
}

impl Default for Portal {
    fn default() -> Self {
        Self::new()
    }
}

impl Connectable for Portal {
    fn into_states(self, states: &mut Vec<Box<dyn AnyState>>) {
        for (contract, injector) in &self.remote {
            states.push(Box::new(StandIn::new(contract, injector.clone())));
        }

        let hub = self.hub.clone();
        let injector = self.injector.clone();
        let portal = Arc::new(Mutex::new(self));
        let mut core = StateCore::new();

        // What the application wrote on the Portal, as `#[objectspell::state]` attaches it.
        let any = Arc::clone(&portal) as Arc<dyn Any + Send + Sync>;
        for registration in objectspell::inventory::iter::<DispatcherRegistration> {
            if (registration.target_type)() == TypeId::of::<Portal>() {
                (registration.register)(&mut core, Arc::clone(&any));
            }
        }
        // Only that is validated. The dispatchers below handle signals generically, and must not
        // make an emitter that is compiled in but not connected a wiring error.
        let declared = core.declared_routes().clone();

        // Every route of every local channel, so none is reported unhandled; the hub skips the
        // ones that stay local.
        for registration in exportable() {
            for route in registration.routes {
                if !(registration.serializable)(route.name) {
                    let (channel, name) = (registration.channel, route.name);
                    tracing::info!("{channel}.{name} stays local: a parameter is not Serialize");
                }
                core.register(Box::new(Export {
                    channel: registration.channel,
                    route: route.name,
                    hub: hub.clone(),
                }));
            }
        }
        // Ahead of the built-in receiver, which stops the listener.
        core.register(Box::new(StopImporting { hub: hub.clone() }));
        core.register(Box::new(Shutdown { portal }));
        core.install_connector_receiver();

        states.push(Box::new(PortalState {
            core: Mutex::new(core),
            declared,
            injector,
        }));
    }
}

/// Sends one local route to the sessions that import its channel.
struct Export {
    channel: &'static str,
    route: &'static str,
    hub: Hub,
}

#[objectspell::async_trait]
impl SignalDispatcher for Export {
    fn channel(&self) -> &'static str {
        self.channel
    }

    fn route(&self) -> &'static str {
        self.route
    }

    async fn dispatch(&self, signal: &Signal) {
        self.hub.export(signal);
    }
}

/// On `Connector.disconnecting`, stops importing what peers send, which would keep the topology
/// from falling silent.
struct StopImporting {
    hub: Hub,
}

#[objectspell::async_trait]
impl SignalDispatcher for StopImporting {
    fn channel(&self) -> &'static str {
        "Connector"
    }

    fn route(&self) -> &'static str {
        "disconnecting"
    }

    async fn dispatch(&self, _signal: &Signal) {
        self.hub.stop_importing();
    }
}

/// On `Connector.disconnected`, lets the network send what is queued before it stops.
struct Shutdown {
    portal: Arc<Mutex<Portal>>,
}

#[objectspell::async_trait]
impl SignalDispatcher for Shutdown {
    fn channel(&self) -> &'static str {
        "Connector"
    }

    fn route(&self) -> &'static str {
        "disconnected"
    }

    async fn dispatch(&self, _signal: &Signal) {
        let running = self.portal.lock().await.running.take();
        if let Some(Running { stop, network }) = running {
            let _ = stop.send(());
            network.finished().await;
        }
    }
}

struct PortalState {
    core: Mutex<StateCore>,
    declared: HashMap<String, BTreeSet<String>>,
    injector: Injector,
}

#[objectspell::async_trait]
impl AnyState for PortalState {
    async fn start_listener(&self, topology: &Topology) -> Option<ListenerHandle> {
        self.core.lock().await.spawn_listener(topology)
    }

    async fn sender(&self) -> Option<mpsc::UnboundedSender<Signal>> {
        Some(self.core.lock().await.sender())
    }

    async fn channels(&self) -> Vec<String> {
        self.core.lock().await.channels()
    }

    async fn emitter_name(&self) -> String {
        PORTAL.to_string()
    }

    async fn emitter_routes(&self) -> Vec<&'static str> {
        PORTAL_ROUTES.to_vec()
    }

    async fn declared_routes(&self) -> HashMap<String, BTreeSet<String>> {
        self.declared.clone()
    }

    async fn broadcast(&self, signal: Signal) {
        self.injector.emit(signal);
    }

    async fn connect_receiver(&self, sender: mpsc::UnboundedSender<Signal>, topology: &Topology) {
        self.injector.connect(sender, topology);
    }
}
