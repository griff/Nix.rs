use std::fmt;

use deadpool::managed::{Manager, Object};
use futures_util::FutureExt as _;
use nixrs::daemon::{DaemonError, DaemonResult, HasTrustLevel, TrustLevel};
use nixrs::store_path::{HasStoreDir, StoreDir};

use taniwha_daemon_unlogged::{LocalUnloggedDaemonStore, UnloggedDaemonStore};

pub struct PooledConnection<M: Manager> {
    trust_level: TrustLevel,
    store_dir: StoreDir,
    object: Option<Object<M>>,
}

impl<M> PooledConnection<M>
where
    M: Manager,
{
    pub fn connection(&mut self) -> DaemonResult<&mut M::Type> {
        self.object
            .as_deref_mut()
            .ok_or_else(|| DaemonError::custom("connection has been shut down"))
    }
}

impl<M> From<Object<M>> for PooledConnection<M>
where
    M: Manager,
    M::Type: HasStoreDir + HasTrustLevel,
{
    fn from(object: Object<M>) -> Self {
        Self {
            trust_level: object.trust_level(),
            store_dir: object.store_dir().clone(),
            object: Some(object),
        }
    }
}

impl<M> fmt::Debug for PooledConnection<M>
where
    M: Manager + fmt::Debug,
    M::Type: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledConnection")
            .field("trust", &self.trust_level)
            .field("store_dir", &self.store_dir)
            .field("object", &self.object)
            .finish()
    }
}

macro_rules! connection_result {
    ($self:ident, |$store:ident| $($stm:tt)* ) => {{
        let $store = $self.connection()?;
        { $($stm)* }.await
    }};
}

impl<M> HasStoreDir for PooledConnection<M>
where
    M: Manager,
    M::Type: HasStoreDir + 'static,
{
    fn store_dir(&self) -> &nixrs::store_path::StoreDir {
        &self.store_dir
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<M: Manager> HasTrustLevel for PooledConnection<M> {
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        self.trust_level
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<M> UnloggedDaemonStore for PooledConnection<M>
where
    M: Manager,
    M::Type: UnloggedDaemonStore + 'static,
{
    async fn shutdown(&mut self) -> nixrs::daemon::DaemonResult<()> {
        self.object.take();
        Ok(())
    }

    async fn ping(&mut self) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.ping())
    }

    async fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.set_options(options))
    }

    async fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<bool> {
        connection_result!(self, |store| store.is_valid_path(path))
    }

    async fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_valid_paths(paths, substitute))
    }

    async fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>> {
        connection_result!(self, |store| store.query_path_info(path))
    }

    async fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<impl tokio::io::AsyncBufRead + Send + use<M>> {
        connection_result!(self, |store| store.nar_from_path(path))
    }

    async fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.build_paths(drvs, mode))
    }

    async fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> nixrs::daemon::DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>> {
        connection_result!(self, |store| store.build_paths_with_results(drvs, mode))
    }

    async fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::BuildResult> {
        connection_result!(self, |store| store.build_derivation(drv, mode))
    }

    async fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::QueryMissingResult> {
        connection_result!(self, |store| store.query_missing(paths))
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> std::pin::Pin<Box<dyn Future<Output = nixrs::daemon::DaemonResult<()>> + Send + 'r>>
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        async move {
            connection_result!(self, |store| store.add_to_store_nar(
                info,
                source,
                repair,
                dont_check_sigs
            ))
        }
        .boxed()
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> std::pin::Pin<Box<dyn Future<Output = nixrs::daemon::DaemonResult<()>> + Send + 'r>>
    where
        S: futures_core::Stream<
                Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>,
            > + Send
            + 'i,
        R: tokio::io::AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        async move {
            connection_result!(self, |store| store.add_multiple_to_store(
                repair,
                dont_check_sigs,
                stream
            ))
        }
        .boxed()
    }

    async fn query_all_valid_paths(
        &mut self,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_all_valid_paths())
    }

    async fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_referrers(path))
    }

    async fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.ensure_path(path))
    }

    async fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.add_temp_root(path))
    }

    async fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.add_indirect_root(path))
    }

    async fn find_roots(
        &mut self,
    ) -> nixrs::daemon::DaemonResult<
        std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
    > {
        connection_result!(self, |store| store.find_roots())
    }

    async fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::CollectGarbageResponse> {
        connection_result!(self, |store| store.collect_garbage(
            action,
            paths_to_delete,
            ignore_liveness,
            max_freed
        ))
    }

    async fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> nixrs::daemon::DaemonResult<Option<nixrs::store_path::StorePath>> {
        connection_result!(self, |store| store.query_path_from_hash_part(hash))
    }

    async fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_substitutable_paths(paths))
    }

    async fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_valid_derivers(path))
    }

    async fn optimise_store(&mut self) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.optimise_store())
    }

    async fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> nixrs::daemon::DaemonResult<bool> {
        connection_result!(self, |store| store.verify_store(check_contents, repair))
    }

    async fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.add_signatures(path, signatures))
    }

    async fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<
        std::collections::BTreeMap<
            nixrs::derivation::OutputName,
            Option<nixrs::store_path::StorePath>,
        >,
    > {
        connection_result!(self, |store| store.query_derivation_output_map(path))
    }

    async fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.register_drv_output(realisation))
    }

    async fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> nixrs::daemon::DaemonResult<Option<nixrs::realisation::Realisation>> {
        connection_result!(self, |store| store.query_realisation(output_id))
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> std::pin::Pin<Box<dyn Future<Output = nixrs::daemon::DaemonResult<()>> + Send + 'r>>
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        async move { connection_result!(self, |store| store.add_build_log(path, source)) }.boxed()
    }

    async fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::DaemonPath> {
        connection_result!(self, |store| store.add_perm_root(path, gc_root))
    }

    async fn sync_with_gc(&mut self) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.sync_with_gc())
    }

    async fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_derivation_outputs(path))
    }

    async fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>
    {
        connection_result!(self, |store| store.query_derivation_output_names(path))
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = nixrs::daemon::DaemonResult<nixrs::daemon::ValidPathInfo>>
                + Send
                + 'r,
        >,
    >
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        async move {
            connection_result!(self, |store| store
                .add_ca_to_store(name, cam, refs, repair, source))
        }
        .boxed()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<M> LocalUnloggedDaemonStore for PooledConnection<M>
where
    M: Manager,
    M::Type: LocalUnloggedDaemonStore + 'static,
{
    async fn shutdown(&mut self) -> nixrs::daemon::DaemonResult<()> {
        self.object.take();
        Ok(())
    }

    async fn ping(&mut self) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.ping())
    }

    async fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.set_options(options))
    }

    async fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<bool> {
        connection_result!(self, |store| store.is_valid_path(path))
    }

    async fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_valid_paths(paths, substitute))
    }

    async fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>> {
        connection_result!(self, |store| store.query_path_info(path))
    }

    async fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<impl tokio::io::AsyncBufRead + use<M>> {
        connection_result!(self, |store| store.nar_from_path(path))
    }

    async fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.build_paths(drvs, mode))
    }

    async fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> nixrs::daemon::DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>> {
        connection_result!(self, |store| store.build_paths_with_results(drvs, mode))
    }

    async fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::BuildResult> {
        connection_result!(self, |store| store.build_derivation(drv, mode))
    }

    async fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::QueryMissingResult> {
        connection_result!(self, |store| store.query_missing(paths))
    }

    async fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> nixrs::daemon::DaemonResult<()>
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        connection_result!(self, |store| store.add_to_store_nar(
            info,
            source,
            repair,
            dont_check_sigs
        ))
    }

    async fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> nixrs::daemon::DaemonResult<()>
    where
        S: futures_core::Stream<
                Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>,
            > + 'i,
        R: tokio::io::AsyncBufRead + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        connection_result!(self, |store| store.add_multiple_to_store(
            repair,
            dont_check_sigs,
            stream
        ))
    }

    async fn query_all_valid_paths(
        &mut self,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_all_valid_paths())
    }

    async fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_referrers(path))
    }

    async fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.ensure_path(path))
    }

    async fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.add_temp_root(path))
    }

    async fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.add_indirect_root(path))
    }

    async fn find_roots(
        &mut self,
    ) -> nixrs::daemon::DaemonResult<
        std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
    > {
        connection_result!(self, |store| store.find_roots())
    }

    async fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::CollectGarbageResponse> {
        connection_result!(self, |store| store.collect_garbage(
            action,
            paths_to_delete,
            ignore_liveness,
            max_freed
        ))
    }

    async fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> nixrs::daemon::DaemonResult<Option<nixrs::store_path::StorePath>> {
        connection_result!(self, |store| store.query_path_from_hash_part(hash))
    }

    async fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_substitutable_paths(paths))
    }

    async fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_valid_derivers(path))
    }

    async fn optimise_store(&mut self) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.optimise_store())
    }

    async fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> nixrs::daemon::DaemonResult<bool> {
        connection_result!(self, |store| store.verify_store(check_contents, repair))
    }

    async fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.add_signatures(path, signatures))
    }

    async fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<
        std::collections::BTreeMap<
            nixrs::derivation::OutputName,
            Option<nixrs::store_path::StorePath>,
        >,
    > {
        connection_result!(self, |store| store.query_derivation_output_map(path))
    }

    async fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.register_drv_output(realisation))
    }

    async fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> nixrs::daemon::DaemonResult<Option<nixrs::realisation::Realisation>> {
        connection_result!(self, |store| store.query_realisation(output_id))
    }

    async fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> nixrs::daemon::DaemonResult<()>
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        connection_result!(self, |store| store.add_build_log(path, source))
    }

    async fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::DaemonPath> {
        connection_result!(self, |store| store.add_perm_root(path, gc_root))
    }

    async fn sync_with_gc(&mut self) -> nixrs::daemon::DaemonResult<()> {
        connection_result!(self, |store| store.sync_with_gc())
    }

    async fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet> {
        connection_result!(self, |store| store.query_derivation_outputs(path))
    }

    async fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> nixrs::daemon::DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>
    {
        connection_result!(self, |store| store.query_derivation_output_names(path))
    }

    async fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> nixrs::daemon::DaemonResult<nixrs::daemon::ValidPathInfo>
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        connection_result!(self, |store| store
            .add_ca_to_store(name, cam, refs, repair, source))
    }
}
