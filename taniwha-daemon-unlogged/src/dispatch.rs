use korio::{
    dispatcher::{Dispatch, with_optional_default},
    instrument::WithSubscriber,
};
use nixrs::{
    daemon::{
        DaemonStore, HandshakeDaemonStore, HasTrustLevel, LocalDaemonStore,
        LocalHandshakeDaemonStore, ResultLog, ResultLogExt,
    },
    store_path::HasStoreDir,
};

#[derive(Debug)]
pub struct WithOptionalDispatch<ST> {
    dispatch: Dispatch,
    store: ST,
}

impl<ST> WithOptionalDispatch<ST> {
    pub fn new(dispatch: Dispatch, store: ST) -> Self {
        Self { dispatch, store }
    }
}

impl<ST> HasStoreDir for WithOptionalDispatch<ST>
where
    ST: HasStoreDir,
{
    fn store_dir(&self) -> &nixrs::store_path::StoreDir {
        with_optional_default(&self.dispatch, || self.store.store_dir())
    }
}

impl<ST> HasTrustLevel for WithOptionalDispatch<ST>
where
    ST: HasTrustLevel,
{
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        with_optional_default(&self.dispatch, || self.store.trust_level())
    }
}

impl<ST> HandshakeDaemonStore for WithOptionalDispatch<ST>
where
    ST: HandshakeDaemonStore + 'static,
{
    type Store = WithOptionalDispatch<ST::Store>;

    fn handshake(self) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Self::Store>> + Send {
        let dispatch = self.dispatch.clone();
        with_optional_default(&self.dispatch, || {
            self.store
                .handshake()
                .with_current_subscriber()
                .map_ok(|store| WithOptionalDispatch { dispatch, store })
        })
    }
}

impl<ST> DaemonStore for WithOptionalDispatch<ST>
where
    ST: DaemonStore,
{
    fn shutdown(&mut self) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.shutdown().with_current_subscriber()
        })
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.set_options(options).with_current_subscriber()
        })
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<bool>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.is_valid_path(path).with_current_subscriber()
        })
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_valid_paths(paths, substitute)
                .with_current_subscriber()
        })
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>>,
    > + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.query_path_info(path).with_current_subscriber()
        })
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<impl tokio::io::AsyncBufRead + Send + use<ST>>,
    > + Send
    + 's {
        with_optional_default(&self.dispatch, || {
            self.store.nar_from_path(path).with_current_subscriber()
        })
    }

    fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.build_paths(drvs, mode).with_current_subscriber()
        })
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>>
    + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .build_paths_with_results(drvs, mode)
                .with_current_subscriber()
        })
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::BuildResult>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .build_derivation(drv, mode)
                .with_current_subscriber()
        })
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::QueryMissingResult>>
    + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.query_missing(paths).with_current_subscriber()
        })
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> std::pin::Pin<Box<dyn ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'r>>
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_to_store_nar(info, source, repair, dont_check_sigs)
                .with_current_subscriber()
                .boxed_result()
        })
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> std::pin::Pin<Box<dyn ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'r>>
    where
        S: futures_util::Stream<
                Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>,
            > + Send
            + 'i,
        R: tokio::io::AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_multiple_to_store(repair, dont_check_sigs, stream)
                .with_current_subscriber()
                .boxed_result()
        })
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + Send + '_
    {
        with_optional_default(&self.dispatch, || {
            self.store.query_all_valid_paths().with_current_subscriber()
        })
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store.query_referrers(path).with_current_subscriber()
        })
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.ensure_path(path).with_current_subscriber()
        })
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.add_temp_root(path).with_current_subscriber()
        })
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.add_indirect_root(path).with_current_subscriber()
        })
    }

    fn find_roots(
        &mut self,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<
            std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
        >,
    > + Send
    + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.find_roots().with_current_subscriber()
        })
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::CollectGarbageResponse>>
    + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
                .with_current_subscriber()
        })
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Option<nixrs::store_path::StorePath>>>
    + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_path_from_hash_part(hash)
                .with_current_subscriber()
        })
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_substitutable_paths(paths)
                .with_current_subscriber()
        })
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_valid_derivers(path)
                .with_current_subscriber()
        })
    }

    fn optimise_store(
        &mut self,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.optimise_store().with_current_subscriber()
        })
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<bool>> + Send + '_ {
        with_optional_default(&self.dispatch, || {
            self.store
                .verify_store(check_contents, repair)
                .with_current_subscriber()
        })
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_signatures(path, signatures)
                .with_current_subscriber()
        })
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<
            std::collections::BTreeMap<
                nixrs::derivation::OutputName,
                Option<nixrs::store_path::StorePath>,
            >,
        >,
    > + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_derivation_output_map(path)
                .with_current_subscriber()
        })
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .register_drv_output(realisation)
                .with_current_subscriber()
        })
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<Option<nixrs::realisation::Realisation>>,
    > + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_realisation(output_id)
                .with_current_subscriber()
        })
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> std::pin::Pin<Box<dyn ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + 'r>>
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_build_log(path, source)
                .with_current_subscriber()
                .boxed_result()
        })
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::DaemonPath>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_perm_root(path, gc_root)
                .with_current_subscriber()
        })
    }

    fn sync_with_gc(
        &mut self,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + Send + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.sync_with_gc().with_current_subscriber()
        })
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_derivation_outputs(path)
                .with_current_subscriber()
        })
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<
            std::collections::BTreeSet<nixrs::derivation::OutputName>,
        >,
    > + Send
    + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_derivation_output_names(path)
                .with_current_subscriber()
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
        Box<
            dyn ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::ValidPathInfo>>
                + Send
                + 'r,
        >,
    >
    where
        R: tokio::io::AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_ca_to_store(name, cam, refs, repair, source)
                .with_current_subscriber()
                .boxed_result()
        })
    }
}

impl<ST> LocalHandshakeDaemonStore for WithOptionalDispatch<ST>
where
    ST: LocalHandshakeDaemonStore + 'static,
{
    type Store = WithOptionalDispatch<ST::Store>;

    fn handshake(self) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Self::Store>> {
        let dispatch = self.dispatch.clone();
        with_optional_default(&self.dispatch, || {
            self.store
                .handshake()
                .with_current_subscriber()
                .map_ok(|store| WithOptionalDispatch { dispatch, store })
        })
    }
}

impl<ST> LocalDaemonStore for WithOptionalDispatch<ST>
where
    ST: LocalDaemonStore,
{
    fn shutdown(&mut self) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.shutdown().with_current_subscriber()
        })
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.set_options(options).with_current_subscriber()
        })
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<bool>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.is_valid_path(path).with_current_subscriber()
        })
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_valid_paths(paths, substitute)
                .with_current_subscriber()
        })
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>>,
    > + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.query_path_info(path).with_current_subscriber()
        })
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<impl tokio::io::AsyncBufRead + use<ST>>> + 's
    {
        with_optional_default(&self.dispatch, || {
            self.store.nar_from_path(path).with_current_subscriber()
        })
    }

    fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.build_paths(drvs, mode).with_current_subscriber()
        })
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .build_paths_with_results(drvs, mode)
                .with_current_subscriber()
        })
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::BuildResult>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .build_derivation(drv, mode)
                .with_current_subscriber()
        })
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::QueryMissingResult>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store.query_missing(paths).with_current_subscriber()
        })
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_to_store_nar(info, source, repair, dont_check_sigs)
                .with_current_subscriber()
        })
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'r
    where
        S: futures_util::Stream<
                Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>,
            > + 'i,
        R: tokio::io::AsyncBufRead + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_multiple_to_store(repair, dont_check_sigs, stream)
                .with_current_subscriber()
        })
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + '_
    {
        with_optional_default(&self.dispatch, || {
            self.store.query_all_valid_paths().with_current_subscriber()
        })
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store.query_referrers(path).with_current_subscriber()
        })
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.ensure_path(path).with_current_subscriber()
        })
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.add_temp_root(path).with_current_subscriber()
        })
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store.add_indirect_root(path).with_current_subscriber()
        })
    }

    fn find_roots(
        &mut self,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<
            std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
        >,
    > + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.find_roots().with_current_subscriber()
        })
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::CollectGarbageResponse>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
                .with_current_subscriber()
        })
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Option<nixrs::store_path::StorePath>>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_path_from_hash_part(hash)
                .with_current_subscriber()
        })
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_substitutable_paths(paths)
                .with_current_subscriber()
        })
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_valid_derivers(path)
                .with_current_subscriber()
        })
    }

    fn optimise_store(&mut self) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.optimise_store().with_current_subscriber()
        })
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<bool>> + '_ {
        with_optional_default(&self.dispatch, || {
            self.store
                .verify_store(check_contents, repair)
                .with_current_subscriber()
        })
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_signatures(path, signatures)
                .with_current_subscriber()
        })
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<
            std::collections::BTreeMap<
                nixrs::derivation::OutputName,
                Option<nixrs::store_path::StorePath>,
            >,
        >,
    > + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_derivation_output_map(path)
                .with_current_subscriber()
        })
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .register_drv_output(realisation)
                .with_current_subscriber()
        })
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<Option<nixrs::realisation::Realisation>>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_realisation(output_id)
                .with_current_subscriber()
        })
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_build_log(path, source)
                .with_current_subscriber()
        })
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::DaemonPath>> + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_perm_root(path, gc_root)
                .with_current_subscriber()
        })
    }

    fn sync_with_gc(&mut self) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<()>> + '_ {
        with_optional_default(&self.dispatch, || {
            self.store.sync_with_gc().with_current_subscriber()
        })
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::store_path::StorePathSet>> + 'a
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_derivation_outputs(path)
                .with_current_subscriber()
        })
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl ResultLog<
        Output = nixrs::daemon::DaemonResult<
            std::collections::BTreeSet<nixrs::derivation::OutputName>,
        >,
    > + 'a {
        with_optional_default(&self.dispatch, || {
            self.store
                .query_derivation_output_names(path)
                .with_current_subscriber()
        })
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> impl ResultLog<Output = nixrs::daemon::DaemonResult<nixrs::daemon::ValidPathInfo>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        with_optional_default(&self.dispatch, || {
            self.store
                .add_ca_to_store(name, cam, refs, repair, source)
                .with_current_subscriber()
        })
    }
}
