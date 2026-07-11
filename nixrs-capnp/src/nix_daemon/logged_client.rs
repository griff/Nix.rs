use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use capnp::capability::{FromClientHook, Rc};
use capnp_convert::ReadInto as _;
use capnp_rpc::new_client;
use futures::future::ready;
use korio::Span;
use nixrs::daemon::{DaemonError, DaemonResult, HasTrustLevel};
use nixrs::log::LogMessage;
use nixrs::store_path::{HasStoreDir, StoreDir};
use taniwha_daemon_unlogged::LocalUnloggedDaemonStore;
use taniwha_log_korio::sending::LogProcessor;

use crate::capnp::nix_daemon_capnp;
use crate::nix_daemon::UnloggedCapnpStore;

pub struct LoggerStream {
    span: Span,
    processor: RefCell<LogProcessor>,
}

impl LoggerStream {
    pub fn with_current() -> Self {
        Self::with_span(Span::current())
    }

    pub fn with_span(span: Span) -> Self {
        Self {
            span,
            processor: Default::default(),
        }
    }
}

impl nix_daemon_capnp::logger::Server for LoggerStream {
    async fn write(
        self: Rc<Self>,
        params: nix_daemon_capnp::logger::WriteParams,
    ) -> capnp::Result<()> {
        let _guard = self.span.enter();
        let msg: LogMessage = params.get()?.get_event()?.read_into()?;
        self.processor.borrow_mut().process_log_message(msg);
        Ok(())
    }

    async fn end(
        self: Rc<Self>,
        _: nix_daemon_capnp::logger::EndParams,
        _: nix_daemon_capnp::logger::EndResults,
    ) -> capnp::Result<()> {
        self.processor.borrow_mut().end_logs();
        Ok(())
    }
}

pub struct LoggedCapnpStore {
    store_dir: StoreDir,
    store: nix_daemon_capnp::logged_nix_daemon::Client,
}

impl LoggedCapnpStore {
    pub async fn load(store: nix_daemon_capnp::logged_nix_daemon::Client) -> capnp::Result<Self> {
        let store_dir_res = store
            .clone()
            .cast_to::<nix_daemon_capnp::has_store_dir::Client>()
            .store_dir_request()
            .send()
            .promise
            .await?;
        let store_dir = StoreDir::new(store_dir_res.get()?.get_store_dir()?.to_string()?)
            .map_err(|err| capnp::Error::failed(err.to_string()))?;
        Ok(Self::with_store_dir(store, store_dir))
    }

    pub fn with_default(store: nix_daemon_capnp::logged_nix_daemon::Client) -> Self {
        Self::with_store_dir(store, Default::default())
    }

    pub fn with_store_dir(
        store: nix_daemon_capnp::logged_nix_daemon::Client,
        store_dir: StoreDir,
    ) -> Self {
        Self { store, store_dir }
    }
}

impl fmt::Debug for LoggedCapnpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoggedCapnpStore").finish()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl HasStoreDir for LoggedCapnpStore {
    fn store_dir(&self) -> &StoreDir {
        &self.store_dir
    }
}

#[forbid(clippy::missing_trait_methods)]
impl HasTrustLevel for LoggedCapnpStore {
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        nixrs::daemon::TrustLevel::Trusted
    }
}

macro_rules! make_request {
    ($self:ident, |$store:ident| $($block:tt)*) => {
        {
            eprintln!("makinng request");
            let sender = LoggerStream::with_current();
            let mut req = $self.store.capture_logs_request();
            req.get().set_logger(new_client(sender));
            let capnp_store = req.send().promise.await.map_err(DaemonError::custom)?
                .get().map_err(DaemonError::custom)?
                .get_daemon().map_err(DaemonError::custom)?;
            let mut $store = UnloggedCapnpStore::new(capnp_store);
            let res = {
                $($block)*
            };
            eprintln!("Shutting down request");
            let end_res = $store.shutdown().await;
            let value = res.map_err(DaemonError::custom)?;
            end_res?;
            Ok(value)
        }
    };
}

#[forbid(clippy::missing_trait_methods)]
impl LocalUnloggedDaemonStore for LoggedCapnpStore {
    fn shutdown(&mut self) -> impl Future<Output = DaemonResult<()>> + '_ {
        ready(Ok(()))
    }

    async fn ping(&mut self) -> DaemonResult<()> {
        eprintln!("Pinging");
        make_request!(self, |store| Ok(()) as DaemonResult<()>)
    }

    async fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> DaemonResult<()> {
        make_request!(self, |store| store.set_options(options).await)
    }

    async fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<bool> {
        make_request!(self, |store| store.is_valid_path(path).await)
    }

    async fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> DaemonResult<nixrs::store_path::StorePathSet> {
        make_request!(self, |store| {
            store.query_valid_paths(paths, substitute).await
        })
    }

    async fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>> {
        make_request!(self, |store| store.query_path_info(path).await)
    }

    async fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> DaemonResult<impl tokio::io::AsyncBufRead + use<>> {
        make_request!(self, |store| store.nar_from_path(path).await)
    }

    async fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> DaemonResult<()> {
        make_request!(self, |store| store.build_paths(drvs, mode).await)
    }

    async fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>> {
        make_request!(self, |store| {
            store.build_paths_with_results(drvs, mode).await
        })
    }

    async fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> DaemonResult<nixrs::daemon::BuildResult> {
        make_request!(self, |store| store.build_derivation(drv, mode).await)
    }

    async fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> DaemonResult<nixrs::daemon::QueryMissingResult> {
        make_request!(self, |store| store.query_missing(paths).await)
    }

    async fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> DaemonResult<()>
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        make_request!(self, |store| {
            store
                .add_to_store_nar(info, source, repair, dont_check_sigs)
                .await
        })
    }

    async fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> DaemonResult<()>
    where
        S: futures::Stream<Item = Result<nixrs::daemon::AddToStoreItem<R>, DaemonError>> + 'i,
        R: tokio::io::AsyncBufRead + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        make_request!(self, |store| {
            store
                .add_multiple_to_store(repair, dont_check_sigs, stream)
                .await
        })
    }

    async fn query_all_valid_paths(&mut self) -> DaemonResult<nixrs::store_path::StorePathSet> {
        make_request!(self, |store| store.query_all_valid_paths().await)
    }

    async fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<nixrs::store_path::StorePathSet> {
        make_request!(self, |store| store.query_referrers(path).await)
    }

    async fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<()> {
        make_request!(self, |store| store.ensure_path(path).await)
    }

    async fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<()> {
        make_request!(self, |store| store.add_temp_root(path).await)
    }

    async fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> DaemonResult<()> {
        make_request!(self, |store| store.add_indirect_root(path).await)
    }

    async fn find_roots(
        &mut self,
    ) -> DaemonResult<BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>> {
        make_request!(self, |store| store.find_roots().await)
    }

    async fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> DaemonResult<nixrs::daemon::CollectGarbageResponse> {
        make_request!(self, |store| {
            store
                .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
                .await
        })
    }

    async fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> DaemonResult<Option<nixrs::store_path::StorePath>> {
        make_request!(self, |store| {
            store.query_path_from_hash_part(hash).await
        })
    }

    async fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> DaemonResult<nixrs::store_path::StorePathSet> {
        make_request!(self, |store| {
            store.query_substitutable_paths(paths).await
        })
    }

    async fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<nixrs::store_path::StorePathSet> {
        make_request!(self, |store| store.query_valid_derivers(path).await)
    }

    async fn optimise_store(&mut self) -> DaemonResult<()> {
        make_request!(self, |store| store.optimise_store().await)
    }

    async fn verify_store(&mut self, check_contents: bool, repair: bool) -> DaemonResult<bool> {
        make_request!(self, |store| {
            store.verify_store(check_contents, repair).await
        })
    }

    async fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> DaemonResult<()> {
        make_request!(self, |store| {
            store.add_signatures(path, signatures).await
        })
    }

    async fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<BTreeMap<nixrs::derivation::OutputName, Option<nixrs::store_path::StorePath>>>
    {
        make_request!(self, |store| {
            store.query_derivation_output_map(path).await
        })
    }

    async fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> DaemonResult<()> {
        make_request!(self, |store| {
            store.register_drv_output(realisation).await
        })
    }

    async fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> DaemonResult<Option<nixrs::realisation::Realisation>> {
        make_request!(self, |store| store.query_realisation(output_id).await)
    }

    async fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> DaemonResult<()>
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        make_request!(self, |store| store.add_build_log(path, source).await)
    }

    async fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> DaemonResult<nixrs::daemon::DaemonPath> {
        make_request!(self, |store| store.add_perm_root(path, gc_root).await)
    }

    async fn sync_with_gc(&mut self) -> DaemonResult<()> {
        make_request!(self, |store| store.sync_with_gc().await)
    }

    async fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<nixrs::store_path::StorePathSet> {
        make_request!(self, |store| store.query_derivation_outputs(path).await)
    }

    async fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> DaemonResult<BTreeSet<nixrs::derivation::OutputName>> {
        make_request!(self, |store| {
            store.query_derivation_output_names(path).await
        })
    }

    async fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> DaemonResult<nixrs::daemon::ValidPathInfo>
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        make_request!(self, |store| {
            store.add_ca_to_store(name, cam, refs, repair, source).await
        })
    }
}
