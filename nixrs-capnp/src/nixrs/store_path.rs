use std::borrow::Borrow;
use std::cell::RefCell;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::ready;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use capnp::Error as CapError;
use capnp_convert::{ReadFrom, ReadInto as _, SetFrom as _, SetInto};
use capnp_rpc::{new_client, new_future_client};
use futures::TryFutureExt as _;
use futures::future::{select_all, try_join, try_join_all};
use korio::{KorioInstrument, Span, korio_debug_span, korio_info_span};
use nixrs::daemon::{UnkeyedValidPathInfo, ValidPathInfo};
use nixrs::store_path::{StorePath, StorePathHash};
use taniwha_log_korio::attrs::{
    ATTR_MESSAGE, ATTR_NIX_STORE_PATH, ATTR_PROGRESS_DONE, ATTR_PROGRESS_EXPECTED,
};
use tokio::sync::watch;
use tokio::task::spawn_local;
use tracing::{Instrument, debug, info_span, warn};
use tracing_indicatif::span_ext::IndicatifSpanExt;

use crate::capnp::nix_daemon_capnp::nix_daemon;
use crate::capnp::nix_types_capnp;
use crate::capnp::nixrs_capnp::{
    lookup_params, remote_store_path, store_path_access, store_path_store,
};
use crate::io::ReportingByteStream;
use crate::nixrs::DaemonNar;

#[derive(Clone)]
pub struct RemoteStorePath {
    pub store_path: Rc<StorePath>,
    pub client: store_path_access::Client,
}
impl<'de> serde::Deserialize<'de> for RemoteStorePath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let store_path = StorePath::deserialize(deserializer)?;
        Ok(RemoteStorePath {
            store_path: Rc::new(store_path),
            client: new_future_client(ready(Err(capnp::Error::disconnected(
                "No such client".into(),
            )))),
        })
    }
}
impl serde::Serialize for RemoteStorePath {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.store_path.serialize(serializer)
    }
}

impl fmt::Debug for RemoteStorePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorePathAccess")
            .field("store_path", &self.store_path)
            .finish()
    }
}

impl std::hash::Hash for RemoteStorePath {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.store_path, state);
    }
}

impl PartialEq for RemoteStorePath {
    fn eq(&self, other: &Self) -> bool {
        self.store_path == other.store_path
    }
}

impl Eq for RemoteStorePath {}

impl PartialOrd for RemoteStorePath {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RemoteStorePath {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.store_path.cmp(&other.store_path)
    }
}

impl Borrow<StorePath> for RemoteStorePath {
    fn borrow(&self) -> &StorePath {
        &self.store_path
    }
}

impl<'b> SetInto<nix_types_capnp::store_path::Builder<'b>> for RemoteStorePath {
    fn set_into(
        &self,
        builder: &mut nix_types_capnp::store_path::Builder<'b>,
    ) -> capnp::Result<()> {
        builder.set_from(&*self.store_path)
    }
}

impl<'b> SetInto<remote_store_path::Builder<'b>> for RemoteStorePath {
    fn set_into(&self, builder: &mut remote_store_path::Builder<'b>) -> capnp::Result<()> {
        builder
            .reborrow()
            .init_store_path()
            .set_from(&*self.store_path)?;
        builder.set_access(self.client.clone());
        Ok(())
    }
}

impl<'r> ReadFrom<remote_store_path::Reader<'r>> for RemoteStorePath {
    fn read_from(reader: remote_store_path::Reader<'r>) -> Result<Self, CapError> {
        if !reader.has_store_path() {
            return Err(CapError::failed("No store path was sent".to_string()));
        }
        let store_path = Rc::new(reader.get_store_path()?.read_into()?);
        let client = reader.get_access()?;
        Ok(RemoteStorePath { store_path, client })
    }
}

impl<'r> ReadFrom<remote_store_path::Reader<'r>> for Option<RemoteStorePath> {
    fn read_from(reader: remote_store_path::Reader<'r>) -> Result<Self, CapError> {
        if !reader.has_store_path() {
            return Ok(None);
        }
        let store_path = Rc::new(reader.get_store_path()?.read_into()?);
        let client = reader.get_access()?;
        Ok(Some(RemoteStorePath { store_path, client }))
    }
}

impl RemoteStorePath {
    pub fn daemon_path(store: nix_daemon::Client, store_path: StorePath) -> Self {
        let store_path = Rc::new(store_path);
        let client = new_client(DaemonStorePathAccess::new(store, store_path.clone()));
        RemoteStorePath { store_path, client }
    }

    pub fn from_store_path(
        store_path: StorePath,
        client: &store_path_store::Client,
    ) -> capnp::Result<Self> {
        let mut req = client.lookup_request();
        req.get()
            .init_params()
            .init_by_store_path()
            .set_from(&store_path)?;
        let client = req.send().pipeline.get_path().get_access();
        let store_path = Rc::new(store_path);
        Ok(RemoteStorePath { store_path, client })
    }

    pub async fn load_from_store_path(
        store_path: StorePath,
        client: &store_path_store::Client,
    ) -> capnp::Result<Option<Self>> {
        let mut req = client.lookup_request();
        req.get()
            .init_params()
            .init_by_store_path()
            .set_from(&store_path)?;
        let res = req.send().promise.await?;
        let r = res.get()?.get_path()?;
        if r.has_access() {
            let client = r.get_access()?;
            let store_path = Rc::new(store_path);
            Ok(Some(RemoteStorePath { store_path, client }))
        } else {
            Ok(None)
        }
    }

    pub async fn load(client: store_path_access::Client) -> Result<Self, CapError> {
        let res = client.get_store_path_request().send().promise.await?;
        let store_path = Rc::new(res.get()?.get_path()?.read_into()?);
        Ok(Self { store_path, client })
    }

    pub async fn compute_closure(&self) -> Result<RemoteStorePathSet, CapError> {
        let mut ret = RemoteStorePathSet::new();
        ret.insert_closure(self.clone()).await?;
        Ok(ret)
    }
}

#[derive(Clone, Default)]
pub struct RemoteStorePathSet(BTreeSet<RemoteStorePath>);
impl RemoteStorePathSet {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub async fn insert_closure(&mut self, store_path: RemoteStorePath) -> capnp::Result<bool> {
        if !self.contains(&store_path) {
            let mut pending = vec![store_path.client.get_references_request().send().promise];
            self.insert(store_path);
            while !pending.is_empty() {
                let (res, _, mut new_pending) = select_all(pending).await;
                debug!("Got response");
                for reader in res?.get()?.get_references()? {
                    debug!(
                        "Parse store path {}",
                        reader.get_store_path()?.get_name()?.to_str()?
                    );
                    let access: RemoteStorePath = reader.read_into()?;
                    debug!("Check store path {}", access.store_path);
                    if !self.contains(&access) {
                        new_pending.push(access.client.get_references_request().send().promise);
                        self.insert(access);
                    }
                }
                pending = new_pending;
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub async fn toposort(&self) -> capnp::Result<Vec<RemoteStorePath>> {
        let mut refs = BTreeMap::new();
        let mut rrefs: BTreeMap<RemoteStorePath, BTreeSet<RemoteStorePath>> = BTreeMap::new();
        let mut roots = BTreeSet::new();
        let mut infos = BTreeMap::new();
        let edges = try_join_all(self.iter().map(|access| {
            access
                .client
                .info_request()
                .send()
                .promise
                .map_ok(|refs| (access.clone(), refs))
        }))
        .await?;
        for (remote_store_path, info_resp) in edges {
            let info_r = info_resp.get()?.get_info()?;
            let info: ValidPathInfo = info_r.read_into()?;
            infos.insert(remote_store_path.clone(), info);
            let mut arefs: BTreeSet<RemoteStorePath> = info_r.get_references()?.read_into()?;
            arefs.remove(&remote_store_path);
            let edges: BTreeSet<RemoteStorePath> = arefs.intersection(self).cloned().collect();
            if edges.is_empty() {
                roots.insert(remote_store_path);
            } else {
                for edge in &edges {
                    rrefs
                        .entry(edge.clone())
                        .or_default()
                        .insert(remote_store_path.clone());
                }
                refs.insert(remote_store_path, edges);
            }
        }

        let mut sorted = Vec::with_capacity(self.0.len());
        while !roots.is_empty() {
            let n = roots.pop_first().unwrap();
            sorted.push(n.clone());
            if let Some(edges) = rrefs.get(&n) {
                for edge in edges {
                    if let Entry::Occupied(mut oci) = refs.entry(edge.clone()) {
                        let references = oci.get_mut();
                        references.remove(&n);
                        if references.is_empty() {
                            oci.remove_entry();
                            roots.insert(edge.clone());
                        }
                    }
                }
            }
        }
        if refs.is_empty() {
            Ok(sorted)
        } else {
            Err(CapError::failed("detected cycle in store paths".into()))
        }
    }

    pub async fn copy_to(&self, receiver: &store_path_store::Client) -> capnp::Result<()> {
        let mut res = Vec::with_capacity(self.0.len());
        for path in self.iter() {
            let mut req = receiver.add_request();
            req.get().init_path().set_from(path)?;
            res.push(req.send().promise);
        }
        try_join_all(res).await?;
        Ok(())
    }
}

impl Deref for RemoteStorePathSet {
    type Target = BTreeSet<RemoteStorePath>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for RemoteStorePathSet {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl SetInto<capnp::struct_list::Builder<'_, remote_store_path::Owned>> for RemoteStorePathSet {
    fn set_into(
        &self,
        builder: &mut capnp::struct_list::Builder<'_, remote_store_path::Owned>,
    ) -> capnp::Result<()> {
        builder.set_from(&self.0)
    }
}

impl SetInto<capnp::struct_list::Builder<'_, nix_types_capnp::store_path::Owned>>
    for RemoteStorePathSet
{
    fn set_into(
        &self,
        builder: &mut capnp::struct_list::Builder<'_, nix_types_capnp::store_path::Owned>,
    ) -> capnp::Result<()> {
        builder.set_from(&self.0)
    }
}

pub struct DaemonStorePathAccess {
    store: nix_daemon::Client,
    store_path: Rc<StorePath>,
    info_sender: RefCell<Option<watch::Sender<Result<UnkeyedValidPathInfo, CapError>>>>,
    info_receiver: watch::Receiver<Result<UnkeyedValidPathInfo, CapError>>,
}

impl DaemonStorePathAccess {
    pub fn new(store: nix_daemon::Client, store_path: Rc<StorePath>) -> Self {
        let (sender, receiver) = watch::channel(Err(CapError::disconnected("No such info".into())));
        Self {
            store,
            store_path,
            info_sender: RefCell::new(Some(sender)),
            info_receiver: receiver,
        }
    }

    fn send_for_info(&self) {
        if let Some(sender) = self.info_sender.take() {
            let mut req = self.store.query_path_info_request();
            let store_path = self.store_path.clone();

            spawn_local(async move {
                debug!("Requesting info for {}", store_path);
                if let Err(err) = req.get().init_path().set_from(&*store_path) {
                    let _ = sender.send(Err(err));
                    return;
                }
                tokio::select! {
                    _ = sender.closed() => {
                        warn!(%store_path, "Canceling info request because all receivers were dropped");
                    },
                    res = req.send().promise => {
                        debug!("Got info for {}", store_path);
                        let value = res.and_then(|res| {
                            let r = res.get()?;
                            if r.has_info() {
                                let info = r.get_info()?.read_into()?;
                                Ok(info)
                            } else {
                                Err(CapError::failed(format!("info for {store_path} is missing")))
                            }
                        });
                        let _ = sender.send(value);
                    }
                }
            }.in_current_korio_span());
        }
    }

    async fn with_info<F>(self: Rc<Self>, f: F) -> capnp::Result<()>
    where
        F: FnOnce(&UnkeyedValidPathInfo) -> capnp::Result<()> + 'static,
    {
        if matches!(self.info_receiver.has_changed(), Ok(true) | Err(_)) {
            let info = self.info_receiver.borrow();
            match info.as_ref() {
                Ok(info) => f(info),
                Err(err) => Err(err.clone()),
            }
        } else {
            self.send_for_info();
            let mut receiver = self.info_receiver.clone();
            let store_path = self.store_path.clone();
            receiver.changed().await.map_err(|err| {
                CapError::failed(format!("Could not get info for {store_path}: {err}"))
            })?;
            let info = receiver.borrow();
            match info.as_ref() {
                Ok(info) => f(info),
                Err(err) => Err(err.clone()),
            }
        }
    }
}

impl store_path_access::Server for DaemonStorePathAccess {
    async fn get_store_path(
        self: Rc<Self>,
        _params: store_path_access::GetStorePathParams,
        mut result: store_path_access::GetStorePathResults,
    ) -> capnp::Result<()> {
        result.get().init_path().set_from(&*self.store_path)?;
        Ok(())
    }

    async fn get_deriver(
        self: Rc<Self>,
        _params: store_path_access::GetDeriverParams,
        mut result: store_path_access::GetDeriverResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        self.with_info(move |info| {
            if let Some(deriver) = info.deriver.as_ref() {
                let remote_store_path = RemoteStorePath::daemon_path(store, deriver.clone());
                result.get().init_deriver().set_from(&remote_store_path)?;
            }
            Ok(())
        })
        .await
    }

    async fn get_references(
        self: Rc<Self>,
        _params: store_path_access::GetReferencesParams,
        mut result: store_path_access::GetReferencesResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        debug!("Store path {} references", self.store_path);
        self.with_info(move |info| {
            let mut b = result.get().init_references(info.references.len() as u32);
            for (index, store_path) in info.references.iter().enumerate() {
                let remote_store_path =
                    RemoteStorePath::daemon_path(store.clone(), store_path.clone());
                b.reborrow()
                    .get(index as u32)
                    .set_from(&remote_store_path)?;
            }
            Ok(())
        })
        .await
    }

    async fn get_registration_time(
        self: Rc<Self>,
        _params: store_path_access::GetRegistrationTimeParams,
        mut result: store_path_access::GetRegistrationTimeResults,
    ) -> capnp::Result<()> {
        self.with_info(move |info| {
            result.get().set_time(info.registration_time);
            Ok(())
        })
        .await
    }

    async fn get_size(
        self: Rc<Self>,
        _params: store_path_access::GetSizeParams,
        mut result: store_path_access::GetSizeResults,
    ) -> capnp::Result<()> {
        self.with_info(move |info| {
            result.get().set_size(info.nar_size);
            Ok(())
        })
        .await
    }

    async fn is_ultimate(
        self: Rc<Self>,
        _params: store_path_access::IsUltimateParams,
        mut result: store_path_access::IsUltimateResults,
    ) -> capnp::Result<()> {
        self.with_info(move |info| {
            result.get().set_trusted(info.ultimate);
            Ok(())
        })
        .await
    }

    async fn get_signatures(
        self: Rc<Self>,
        _params: store_path_access::GetSignaturesParams,
        mut result: store_path_access::GetSignaturesResults,
    ) -> capnp::Result<()> {
        self.with_info(move |info| {
            let mut b = result.get().init_signatures(info.signatures.len() as u32);
            for (index, signature) in info.signatures.iter().enumerate() {
                let mut ib = b.reborrow().get(index as u32);
                ib.set_key(signature.name());
                ib.set_hash(signature.signature_bytes());
            }
            Ok(())
        })
        .await
    }

    async fn info(
        self: Rc<Self>,
        _params: store_path_access::InfoParams,
        mut result: store_path_access::InfoResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        debug!("Store path {} info", self.store_path);
        let store_path = self.store_path.clone();
        self.with_info(move |info| {
            debug!("Store path {} info parse", store_path);
            let b = result.get();
            let mut builder = b.init_info();
            builder
                .reborrow()
                .init_store_path()
                .set_from(store_path.as_ref())?;
            if let Some(deriver) = info.deriver.as_ref() {
                let remote_store_path =
                    RemoteStorePath::daemon_path(store.clone(), deriver.clone());
                builder
                    .reborrow()
                    .init_deriver()
                    .set_from(&remote_store_path)?;
            }
            builder.set_nar_hash(info.nar_hash.digest_bytes());
            let mut b = builder
                .reborrow()
                .init_references(info.references.len() as u32);
            for (index, store_path) in info.references.iter().enumerate() {
                let remote_store_path =
                    RemoteStorePath::daemon_path(store.clone(), store_path.clone());
                b.reborrow()
                    .get(index as u32)
                    .set_from(&remote_store_path)?;
            }
            builder.set_registration_time(info.registration_time);
            builder.set_nar_size(info.nar_size);
            builder.set_ultimate(info.ultimate);
            builder
                .reborrow()
                .init_signatures(info.signatures.len() as u32)
                .set_from(&info.signatures)?;
            if let Some(ca) = info.ca.as_ref() {
                builder.init_ca().set_from(ca)?;
            }
            debug!("Store path {} info done", store_path);
            Ok(())
        })
        .await
    }

    async fn nar(
        self: Rc<Self>,
        _params: store_path_access::NarParams,
        mut result: store_path_access::NarResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        let store_path = self.store_path.clone();
        self.with_info(move |info| {
            let client = new_client(DaemonNar {
                store,
                store_path,
                nar_hash: info.nar_hash,
                nar_size: info.nar_size,
            });
            result.get().set_nar(client);
            Ok(())
        })
        .await
    }
}

pub struct DaemonStorePathStore {
    store: nix_daemon::Client,
}

impl DaemonStorePathStore {
    pub fn new(store: nix_daemon::Client) -> Self {
        Self { store }
    }
}

impl store_path_store::Server for DaemonStorePathStore {
    async fn list(
        self: Rc<Self>,
        _params: store_path_store::ListParams,
        mut result: store_path_store::ListResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        let paths = store.query_all_valid_paths_request().send().promise.await?;
        let r = paths.get()?.get_paths()?;
        let mut b = result.get().init_paths(r.len());
        for (index, item) in r.iter().enumerate() {
            let store_path = item.read_into()?;
            let remote_store_path = RemoteStorePath::daemon_path(store.clone(), store_path);
            b.reborrow()
                .get(index as u32)
                .set_from(&remote_store_path)?;
        }
        Ok(())
    }

    async fn lookup(
        self: Rc<Self>,
        params: store_path_store::LookupParams,
        mut result: store_path_store::LookupResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        match params.get()?.get_params()?.which()? {
            lookup_params::Which::ByStorePath(store_path) => {
                let store_path = store_path?.read_into()?;
                debug!("Lookup store path {store_path}");
                let mut req = store.is_valid_path_request();
                req.get().init_path().set_from(&store_path)?;
                let resp = req.send().promise.await?;
                if resp.get()?.get_valid() {
                    debug!("Store path {store_path} is valid");
                    let remote_store_path = RemoteStorePath::daemon_path(store, store_path);
                    result.get().init_path().set_from(&remote_store_path)?;
                } else {
                    debug!("Store path {store_path} is invalid");
                }
            }
            lookup_params::Which::ByHash(hash) => {
                let store_hash = StorePathHash::from_slice(hash?)
                    .map_err(|err| capnp::Error::failed(err.to_string()))?;
                debug!("Lookup store hash {store_hash}");
                let mut req = store.query_path_from_hash_part_request();
                req.get().set_hash(&store_hash);
                let resp = req.send().promise.await?;
                let r = resp.get()?;
                if r.has_path() {
                    let store_path: StorePath = r.get_path()?.read_into()?;
                    let remote_store_path = RemoteStorePath::daemon_path(store, store_path);
                    result.get().init_path().set_from(&remote_store_path)?;
                }
            }
        }
        Ok(())
    }

    async fn add(
        self: Rc<Self>,
        params: store_path_store::AddParams,
        _result: store_path_store::AddResults,
    ) -> capnp::Result<()> {
        let store = self.store.clone();
        let rp = params.get()?;
        let remote_store_path: RemoteStorePath = rp.get_path()?.read_into()?;
        // ComputeFSClosure
        debug!("Compute closure of {}", remote_store_path.store_path);
        let span = korio_debug_span!(
            "ComputeClosure",
            message = &format!("Compute closure of {}", remote_store_path.store_path)
        );
        let mut closure = RemoteStorePathSet::new();
        span.in_scope(|| {
            eprintln!(
                "Insert closure! {:?} {}",
                Span::current().id(),
                remote_store_path.store_path
            );
            closure.insert_closure(remote_store_path)
        })
        .korio_instrument(span.clone())
        .await?;
        eprintln!("After closure! {:?} {}", span.id(), closure.len());

        // Remove already valid
        debug!("Check validity of {} paths", closure.len());
        let span = korio_debug_span!(
            "CheckValidity",
            message = &format!("Check validity of {} paths", closure.len())
        );
        let valid_res = span
            .in_scope(|| -> capnp::Result<_> {
                let mut req = store.query_valid_paths_request();
                let mut b = req.get();
                b.reborrow()
                    .init_paths(closure.len() as u32)
                    .set_from(&closure)?;
                b.set_substitute(rp.get_substitute());
                Ok(req.send().promise)
            })?
            .korio_instrument(span.clone())
            .await?;

        span.in_scope(|| -> capnp::Result<()> {
            for v in valid_res.get()?.get_valid_set()? {
                let store_path: StorePath = v.read_into()?;
                closure.remove(&store_path);
            }
            Ok(())
        })?;
        if closure.is_empty() {
            return Ok(());
        }

        // Toposort missing
        debug!("Topssort {} paths", closure.len());
        let span = korio_debug_span!(
            "TopSort",
            message = &format!("Topssort {} paths", closure.len())
        );
        let sorted = closure.toposort().korio_instrument(span).await?;

        // AddMultipleToStore
        let mut total_transfer = 0;
        let copies_span = info_span!(
            "CopyPaths",
            message = format_args!("copying {} paths", sorted.len()),
            progress.expected = sorted.len(),
            progress.done = 0,
            progress.running = 0,
            progress.failed = 0,
            transfer.expected = total_transfer,
        );
        let ctx = korio_info_span!(
            "CopyPaths",
            message = &format!("copying {} paths", sorted.len()),
            progress.expected = &(sorted.len() as u64),
            progress.done = &0u64,
            progress.running = &0u64,
            progress.failed = &0u64,
            transfer.expected = &0u64,
        );
        debug!("copying {} paths", closure.len());
        let (res, stream) = ctx.in_scope(|| {
            let mut req = store.add_multiple_to_store_request();
            let mut b = req.get();
            b.set_count(sorted.len() as u16);
            b.set_dont_check_sigs(rp.get_dont_check_sigs());
            b.set_repair(rp.get_repair());
            let res = req.send();
            let stream = res.pipeline.get_stream();
            (res, stream)
        });
        let mut work = Vec::with_capacity(sorted.len());
        for item in sorted {
            let copy_span = tracing::info_span!(parent: &copies_span, "CopyPath",
                message = format_args!("copying path {}", item.store_path),
                {ATTR_NIX_STORE_PATH.as_str()} = %item.store_path,
                {ATTR_PROGRESS_EXPECTED.as_str()} = tracing::field::Empty,
                {ATTR_PROGRESS_DONE.as_str()} = tracing::field::Empty,
                nix.narSize = tracing::field::Empty,
            );
            let span = korio_info_span!(parent: &ctx, "CopyPath",
                { ATTR_NIX_STORE_PATH } = item.store_path.to_string(),
                { ATTR_MESSAGE } = format!("copying path {}", item.store_path));
            let info: ValidPathInfo = ctx
                .in_scope(|| item.client.info_request().send().promise)
                .korio_instrument(ctx.clone())
                .instrument(copy_span.clone())
                .await?
                .get()?
                .get_info()?
                .read_into()?;
            total_transfer += info.info.nar_size;
            copies_span.pb_inc_length(info.info.nar_size);
            copy_span.pb_set_length(info.info.nar_size);
            copies_span.record(ATTR_PROGRESS_EXPECTED.as_str(), total_transfer);
            tracing::record_all!(
                copy_span,
                nix.narSize = info.info.nar_size,
                { ATTR_PROGRESS_EXPECTED.as_str() } = info.info.nar_size,
                { ATTR_PROGRESS_DONE.as_str() } = 0u64,
            );
            korio::korio_record_all!(
                span,
                nix.narSize = info.info.nar_size,
                { ATTR_PROGRESS_EXPECTED } = info.info.nar_size,
                { ATTR_PROGRESS_DONE } = 0u64,
            );
            let mut req = stream.add_request();
            req.get().init_info().set_from(&info)?;
            let res = req.send();
            let bs = res.pipeline.get_stream();
            let copies2 = copies_span.clone();
            let bs2 = ReportingByteStream::new(bs, span, copy_span, 0, move |written| {
                copies2.pb_inc(written);
            });
            let bs2 = new_client(bs2);
            let mut write = item
                .client
                .nar_request()
                .send()
                .pipeline
                .get_nar()
                .write_to_request();
            write.get().set_stream(bs2);
            work.push(try_join(res.promise, write.send().promise));
        }
        try_join(res.promise, try_join_all(work))
            .korio_instrument(ctx)
            .await?;
        Ok(())
    }
}
