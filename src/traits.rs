use air::{Identity, Name, Response, Secret};
use dyn_clone::{DynClone, clone_trait_object};
use std::{any::Any, collections::HashMap, fmt::Debug, future::Future, pin::Pin, sync::Arc};
use crate::{ContractType, Id, Request, Value};
use crate::service::{Key, Service, ServiceInit};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
pub type ContractUpdate = Update<Box<dyn DynPending>, Value>;

#[derive(Clone, Debug)]
pub enum Update<P, R> {Init, Pending(P), Confirmed(R)}

pub trait DynRef: Debug {
    fn value(&self) -> &(dyn Any + Send + Sync);
}

pub trait DynInstances: DynClone + Debug + Send + Sync {
    fn notify_new(&self, enabled: bool);
    fn create(&self, init: Request) -> Box<dyn DynInstance>;
    fn list(&self) -> HashMap<Id, Box<dyn DynInstance>>;
    fn try_next(&mut self) -> Option<Box<dyn DynInstance>>;
    fn next(&mut self) -> BoxFuture<'_, Box<dyn DynInstance>>;
}
clone_trait_object!(DynInstances);

pub trait DynInstance: DynClone + Debug + Send + Sync {
    fn id(&self) -> Id;
    fn notify(&self, enabled: bool);
    fn notifications_enabled(&self) -> bool;
    fn notifications_muted(&self) -> bool;
    fn send(&mut self, message: Request) -> Box<dyn DynPending>;
    fn share(&self, name: Name);
    fn pending(&self) -> Box<dyn DynRef + '_>;
    fn confirmed(&self) -> Option<Box<dyn DynRef + '_>>;
    fn coalesced(&mut self) {}
    fn next_snapshot(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {self.next().await;})
    }
    fn try_next(&mut self) -> Option<ContractUpdate>;
    fn next(&mut self) -> BoxFuture<'_, ContractUpdate>;
}
clone_trait_object!(DynInstance);

pub trait DynPending: DynClone + Debug + Send + Sync {
    fn pending(&self) -> Box<dyn DynRef + '_>;
    fn try_confirmed(&self) -> Option<Value>;
    fn try_next(&mut self) -> Option<bool>;
    fn next(&mut self) -> BoxFuture<'_, bool>;
}
clone_trait_object!(DynPending);

/// Protocol adapter supplied by each contract's typed facade; execution stays in the backend.
pub trait DynContract: DynClone + Debug + erased_serde::Serialize + Send + Sync {
    fn id(&self) -> Id;
    fn location(&self) -> air::Location;
    fn subscription(&self) -> Option<(air::PublicKey, Name)>;
    fn pending(&self) -> Option<&(dyn Any + Send + Sync)>;
    fn confirmed(&self) -> Option<&(dyn Any + Send + Sync)>;
    fn send(&mut self, message: Request) -> Value;
    fn start(&mut self) -> air::Request;
    fn request(&mut self) -> Option<air::Request>;
    fn response<'a>(&'a mut self, resolver: &'a dyn Resolver, response: Response) -> BoxFuture<'a, air::Output<Value>>;
}
clone_trait_object!(DynContract);
erased_serde::serialize_trait_object!(DynContract);

pub trait Resolver: Send + Sync {
    fn resolve(&self, name: Name, timestamp: Option<u64>) -> BoxFuture<'_, Arc<Identity>>;
}

pub trait DynService: Send {
    fn run(&mut self) -> BoxFuture<'_, ()>;
}
impl<S: Service> DynService for S {
    fn run(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let predicate = self.predicate().await;
            self.handle(predicate).await;
        })
    }
}

pub trait DynAir: DynClone + Send + Sync {
    fn me(&self) -> Name;
    fn root_secret(&self) -> Option<Secret> {None}
    fn with_identity(&self, secret: Secret) -> Box<dyn DynAir>;
    fn loaded(&self) -> BoxFuture<'_, ()> {Box::pin(async {})}
    fn instances(&self, contract: ContractType) -> Box<dyn DynInstances>;
    fn start(&self, service: ServiceInit);
    fn shutdown(&self, key: Key);
}
clone_trait_object!(DynAir);

pub trait Air: Clone + Send + Sync + 'static {
    fn me(&self) -> Name;
    fn root_secret(&self) -> Option<Secret> {None}
    /// Reuses transport while isolating identity state and leaving push registration disabled.
    fn with_identity(&self, secret: Secret) -> Self;
    fn loaded(&self) -> impl Future<Output = ()> + Send {async {}}
    fn instances(&self, contract: ContractType) -> Box<dyn DynInstances>;
    fn start(&self, service: ServiceInit);
    fn shutdown(&self, key: Key);
}
impl<A: Air> DynAir for A {
    fn me(&self) -> Name {Air::me(self)}
    fn root_secret(&self) -> Option<Secret> {Air::root_secret(self)}
    fn with_identity(&self, secret: Secret) -> Box<dyn DynAir> {
        Box::new(Air::with_identity(self, secret))
    }
    fn loaded(&self) -> BoxFuture<'_, ()> {Box::pin(Air::loaded(self))}
    fn instances(&self, contract: ContractType) -> Box<dyn DynInstances> {Air::instances(self, contract)}
    fn start(&self, service: ServiceInit) {Air::start(self, service)}
    fn shutdown(&self, key: Key) {Air::shutdown(self, key)}
}
