use futures_channel::mpsc;
use korio::{KorioInstrument, korio_debug_span};
use korio_capture::export::CloseOnEnd;
use korio_capture::{Capture, SpanCaptureExt, default_capture_dispatch};
use nixrs::daemon::{
    DaemonResult, DaemonStore, FutureResultExt as _, HandshakeDaemonStore, HasTrustLevel,
    LocalDaemonStore, LocalHandshakeDaemonStore, ResultLog, ResultLogExt as _,
};
use nixrs::store_path::HasStoreDir;
use taniwha_log_korio::capture::LogMessageCapture;
use tracing::trace;

use crate::dispatch::WithOptionalDispatch;
use crate::{LocalUnloggedDaemonStore, UnloggedDaemonStore};

#[derive(Debug)]
pub struct CaptureDaemonStore<ST> {
    store: ST,
}

impl<ST> CaptureDaemonStore<ST> {
    pub fn new(store: ST) -> Self {
        CaptureDaemonStore { store }
    }

    pub fn force_capture(store: ST) -> WithOptionalDispatch<Self> {
        let dispatch = default_capture_dispatch();
        WithOptionalDispatch::new(dispatch, Self::new(store))
    }
}

impl<ST: HasStoreDir> HasStoreDir for CaptureDaemonStore<ST> {
    fn store_dir(&self) -> &nixrs::store_path::StoreDir {
        self.store.store_dir()
    }
}

macro_rules! capture {
    ($name:expr, $block:block) => {{
        trace!(op = $name, "capturing korio");
        let (sender, receiver) = mpsc::unbounded();
        let span = korio_debug_span!($name);
        trace!(op = $name, "capturing korio output");
        span.capture(&Capture::new(LogMessageCapture::with_exporter(
            sender.clone(),
        )));
        trace!(op = $name, "capturing span end");
        span.capture(&Capture::new(CloseOnEnd::with_exporter(sender)));
        trace!(op = $name, "making lifecycle");

        let _enter = span.enter();
        async move {
            trace!(op = $name, "running lifecycle");
            let _end = korio::span::Span::current().lifecycle();
            { $block }
        }
        .in_current_korio_span()
        .with_logs(receiver)
    }};
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> HandshakeDaemonStore for CaptureDaemonStore<ST>
where
    ST: UnloggedDaemonStore,
{
    type Store = Self;

    fn handshake(mut self) -> impl ResultLog<Output = DaemonResult<Self::Store>> + Send {
        trace!("Unlogged handshake");
        capture!("handshake", {
            trace!("doing ping");
            self.store.ping().await?;
            trace!("handshake done");
            Ok(self)
        })
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> HasTrustLevel for CaptureDaemonStore<ST>
where
    ST: HasTrustLevel,
{
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        self.store.trust_level()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> DaemonStore for CaptureDaemonStore<ST>
where
    ST: UnloggedDaemonStore,
{
    fn shutdown(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + Send + '_ {
        capture!("shutdown", { self.store.shutdown().await })
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("set_options", { self.store.set_options(options).await })
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + Send + 'a {
        capture!("is_valid_path", { self.store.is_valid_path(path).await })
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        capture!("query_valid_paths", {
            self.store.query_valid_paths(paths, substitute).await
        })
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>>> + Send + 'a
    {
        capture!("query_path_info", {
            self.store.query_path_info(path).await
        })
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<impl tokio::io::AsyncBufRead + Send + use<ST>>> + Send + 's
    {
        capture!("nar_from_path", { self.store.nar_from_path(path).await })
    }

    fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("build_paths", { self.store.build_paths(drvs, mode).await })
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>> + Send + 'a
    {
        capture!("build_paths_with_results", {
            self.store.build_paths_with_results(drvs, mode).await
        })
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::BuildResult>> + Send + 'a {
        capture!("build_derivation", {
            self.store.build_derivation(drv, mode).await
        })
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::QueryMissingResult>> + Send + 'a {
        capture!("query_missing", { self.store.query_missing(paths).await })
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> std::pin::Pin<Box<dyn ResultLog<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        capture!("add_to_store_nar", {
            self.store
                .add_to_store_nar(info, source, repair, dont_check_sigs)
                .await
        })
        .boxed_result()
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> std::pin::Pin<Box<dyn ResultLog<Output = DaemonResult<()>> + Send + 'r>>
    where
        S: futures_util::Stream<
                Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>,
            > + Send
            + 'i,
        R: tokio::io::AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        capture!("add_multiple_to_store", {
            self.store
                .add_multiple_to_store(repair, dont_check_sigs, stream)
                .await
        })
        .boxed_result()
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + '_ {
        capture!("query_all_valid_paths", {
            self.store.query_all_valid_paths().await
        })
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        capture!("query_referrers", {
            self.store.query_referrers(path).await
        })
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("ensure_path", { self.store.ensure_path(path).await })
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("add_temp_root", { self.store.add_temp_root(path).await })
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("add_indirect_root", {
            self.store.add_indirect_root(path).await
        })
    }

    fn find_roots(
        &mut self,
    ) -> impl ResultLog<
        Output = DaemonResult<
            std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
        >,
    > + Send
    + '_ {
        capture!("find_roots", { self.store.find_roots().await })
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::CollectGarbageResponse>> + Send + 'a
    {
        capture!("collect_garbage", {
            self.store
                .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
                .await
        })
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl ResultLog<Output = DaemonResult<Option<nixrs::store_path::StorePath>>> + Send + 'a
    {
        capture!("query_path_from_hash_part", {
            self.store.query_path_from_hash_part(hash).await
        })
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        capture!("query_substitutable_paths", {
            self.store.query_substitutable_paths(paths).await
        })
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        capture!("query_valid_derivers", {
            self.store.query_valid_derivers(path).await
        })
    }

    fn optimise_store(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + Send + '_ {
        capture!("optimise_store", { self.store.optimise_store().await })
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + Send + '_ {
        capture!("verify_store", {
            self.store.verify_store(check_contents, repair).await
        })
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("add_signatures", {
            self.store.add_signatures(path, signatures).await
        })
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = DaemonResult<
            std::collections::BTreeMap<
                nixrs::derivation::OutputName,
                Option<nixrs::store_path::StorePath>,
            >,
        >,
    > + Send
    + 'a {
        capture!("query_derivation_output_map", {
            self.store.query_derivation_output_map(path).await
        })
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        capture!("register_drv_output", {
            self.store.register_drv_output(realisation).await
        })
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl ResultLog<Output = DaemonResult<Option<nixrs::realisation::Realisation>>> + Send + 'a
    {
        capture!("query_realisation", {
            self.store.query_realisation(output_id).await
        })
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> std::pin::Pin<Box<dyn ResultLog<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        capture!("add_build_log", {
            self.store.add_build_log(path, source).await
        })
        .boxed_result()
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::DaemonPath>> + Send + 'a {
        capture!("add_perm_root", {
            self.store.add_perm_root(path, gc_root).await
        })
    }

    fn sync_with_gc(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + Send + '_ {
        capture!("sync_with_gc", { self.store.sync_with_gc().await })
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        capture!("query_derivation_outputs", {
            self.store.query_derivation_outputs(path).await
        })
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>,
    > + Send
    + 'a {
        capture!("query_derivation_output_names", {
            self.store.query_derivation_output_names(path).await
        })
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> std::pin::Pin<
        Box<dyn ResultLog<Output = DaemonResult<nixrs::daemon::ValidPathInfo>> + Send + 'r>,
    >
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        capture!("add_ca_to_store", {
            self.store
                .add_ca_to_store(name, cam, refs, repair, source)
                .await
        })
        .boxed_result()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> LocalHandshakeDaemonStore for CaptureDaemonStore<ST>
where
    ST: LocalUnloggedDaemonStore,
{
    type Store = Self;

    fn handshake(mut self) -> impl ResultLog<Output = DaemonResult<Self::Store>> {
        capture!("handshake", {
            self.store.ping().await?;
            Ok(self)
        })
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> LocalDaemonStore for CaptureDaemonStore<ST>
where
    ST: LocalUnloggedDaemonStore,
{
    fn shutdown(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + '_ {
        capture!("shutdown", { self.store.shutdown().await })
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("set_options", { self.store.set_options(options).await })
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + 'a {
        capture!("is_valid_path", { self.store.is_valid_path(path).await })
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        capture!("query_valid_paths", {
            self.store.query_valid_paths(paths, substitute).await
        })
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>>> + 'a
    {
        capture!("query_path_info", {
            self.store.query_path_info(path).await
        })
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<impl tokio::io::AsyncBufRead + use<ST>>> + 's {
        capture!("nar_from_path", { self.store.nar_from_path(path).await })
    }

    fn build_paths<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("build_paths", { self.store.build_paths(paths, mode).await })
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>> + 'a {
        capture!("build_paths_with_results", {
            self.store.build_paths_with_results(drvs, mode).await
        })
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::BuildResult>> + 'a {
        capture!("build_derivation", {
            self.store.build_derivation(drv, mode).await
        })
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::QueryMissingResult>> + 'a {
        capture!("query_missing", { self.store.query_missing(paths).await })
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        capture!("add_to_store_nar", {
            self.store
                .add_to_store_nar(info, source, repair, dont_check_sigs)
                .await
        })
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'r
    where
        S: futures_util::Stream<
                Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>,
            > + 'i,
        R: tokio::io::AsyncBufRead + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        capture!("add_multiple_to_store", {
            self.store
                .add_multiple_to_store(repair, dont_check_sigs, stream)
                .await
        })
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + '_ {
        capture!("query_all_valid_paths", {
            self.store.query_all_valid_paths().await
        })
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        capture!("query_referrers", {
            self.store.query_referrers(path).await
        })
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("ensure_path", { self.store.ensure_path(path).await })
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("add_temp_root", { self.store.add_temp_root(path).await })
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("add_indirect_root", {
            self.store.add_indirect_root(path).await
        })
    }

    fn find_roots(
        &mut self,
    ) -> impl ResultLog<
        Output = DaemonResult<
            std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
        >,
    > + '_ {
        capture!("find_roots", { self.store.find_roots().await })
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::CollectGarbageResponse>> + 'a {
        capture!("collect_garbage", {
            self.store
                .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
                .await
        })
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl ResultLog<Output = DaemonResult<Option<nixrs::store_path::StorePath>>> + 'a {
        capture!("query_path_from_hash_part", {
            self.store.query_path_from_hash_part(hash).await
        })
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        capture!("query_substitutable_paths", {
            self.store.query_substitutable_paths(paths).await
        })
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        capture!("query_valid_derivers", {
            self.store.query_valid_derivers(path).await
        })
    }

    fn optimise_store(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + '_ {
        capture!("optimise_store", { self.store.optimise_store().await })
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + '_ {
        capture!("verify_store", {
            self.store.verify_store(check_contents, repair).await
        })
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("add_signatures", {
            self.store.add_signatures(path, signatures).await
        })
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = DaemonResult<
            std::collections::BTreeMap<
                nixrs::derivation::OutputName,
                Option<nixrs::store_path::StorePath>,
            >,
        >,
    > + 'a {
        capture!("query_derivation_output_map", {
            self.store.query_derivation_output_map(path).await
        })
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        capture!("register_drv_output", {
            self.store.register_drv_output(realisation).await
        })
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl ResultLog<Output = DaemonResult<Option<nixrs::realisation::Realisation>>> + 'a {
        capture!("query_realisation", {
            self.store.query_realisation(output_id).await
        })
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        capture!("add_build_log", {
            self.store.add_build_log(path, source).await
        })
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::DaemonPath>> + 'a {
        capture!("add_perm_root", {
            self.store.add_perm_root(path, gc_root).await
        })
    }

    fn sync_with_gc(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + '_ {
        capture!("sync_with_gc", { self.store.sync_with_gc().await })
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        capture!("query_derivation_outputs", {
            self.store.query_derivation_outputs(path).await
        })
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>,
    > + 'a {
        capture!("query_derivation_output_names", {
            self.store.query_derivation_output_names(path).await
        })
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> impl ResultLog<Output = DaemonResult<nixrs::daemon::ValidPathInfo>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        capture!("add_ca_to_store", {
            self.store
                .add_ca_to_store(name, cam, refs, repair, source)
                .await
        })
    }
}
