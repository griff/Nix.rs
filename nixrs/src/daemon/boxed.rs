use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;

use futures::Stream;
use tokio::io::AsyncBufRead;

use crate::daemon::{
    AddToStoreItem, CollectGarbageResponse, DaemonError, DaemonPath, DaemonResult, DaemonStore,
    GCAction, HasTrustLevel, LocalDaemonStore, ResultLog, ResultLogExt as _, TrustLevel,
    ValidPathInfo,
};
use crate::derivation::{BasicDerivation, OutputName};
use crate::derived_path::DerivedPath;
use crate::realisation::{DrvOutput, Realisation};
use crate::signature::Signature;
use crate::store_path::{
    ContentAddressMethodAlgorithm, HasStoreDir, StorePath, StorePathHash, StorePathSet,
};

pub struct BoxedStore<S>(S);

impl<S: HasStoreDir> HasStoreDir for BoxedStore<S> {
    fn store_dir(&self) -> &crate::store_path::StoreDir {
        self.0.store_dir()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> HasTrustLevel for BoxedStore<S>
where
    S: HasTrustLevel,
{
    fn trust_level(&self) -> TrustLevel {
        self.0.trust_level()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> DaemonStore for BoxedStore<S>
where
    S: DaemonStore,
{
    fn set_options<'a>(
        &'a mut self,
        options: &'a super::ClientOptions,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.set_options(options).boxed_result()
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + Send + 'a {
        self.0.is_valid_path(path).boxed_result()
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a crate::store_path::StorePathSet,
        substitute: bool,
    ) -> impl ResultLog<Output = DaemonResult<crate::store_path::StorePathSet>> + Send + 'a {
        self.0.query_valid_paths(paths, substitute).boxed_result()
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<Option<super::UnkeyedValidPathInfo>>> + Send + 'a
    {
        self.0.query_path_info(path).boxed_result()
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s StorePath,
    ) -> impl ResultLog<Output = DaemonResult<impl AsyncBufRead + use<S>>> + Send + 's {
        self.0.nar_from_path(path).boxed_result()
    }

    fn build_paths<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
        mode: super::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.build_paths(paths, mode).boxed_result()
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a BasicDerivation,
        mode: super::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<super::BuildResult>> + Send + 'a {
        self.0.build_derivation(drv, mode).boxed_result()
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
    ) -> impl ResultLog<Output = DaemonResult<super::QueryMissingResult>> + Send + 'a {
        self.0.query_missing(paths).boxed_result()
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> Pin<Box<dyn ResultLog<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        self.0
            .add_to_store_nar(info, source, repair, dont_check_sigs)
    }

    fn add_multiple_to_store<'s, 'i, 'r, ST, STR>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: ST,
    ) -> Pin<Box<dyn ResultLog<Output = DaemonResult<()>> + Send + 'r>>
    where
        ST: Stream<Item = Result<AddToStoreItem<STR>, DaemonError>> + Send + 'i,
        STR: AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        self.0
            .add_multiple_to_store(repair, dont_check_sigs, stream)
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: super::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<Vec<super::KeyedBuildResult>>> + Send + 'a {
        self.0.build_paths_with_results(drvs, mode).boxed_result()
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl ResultLog<Output = DaemonResult<crate::store_path::StorePathSet>> + Send + '_ {
        self.0.query_all_valid_paths().boxed_result()
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<BTreeSet<StorePath>>> + Send + 'a {
        self.0.query_referrers(path).boxed_result()
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.ensure_path(path).boxed_result()
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.add_temp_root(path).boxed_result()
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.add_indirect_root(path).boxed_result()
    }

    fn find_roots(
        &mut self,
    ) -> impl ResultLog<Output = DaemonResult<BTreeMap<DaemonPath, StorePath>>> + Send + '_ {
        self.0.find_roots().boxed_result()
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: GCAction,
        paths_to_delete: &'a StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl ResultLog<Output = DaemonResult<CollectGarbageResponse>> + Send + 'a {
        self.0
            .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
            .boxed_result()
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a StorePathHash,
    ) -> impl ResultLog<Output = DaemonResult<Option<StorePath>>> + Send + 'a {
        self.0.query_path_from_hash_part(hash).boxed_result()
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
    ) -> impl ResultLog<Output = DaemonResult<StorePathSet>> + Send + 'a {
        self.0.query_substitutable_paths(paths).boxed_result()
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<StorePathSet>> + Send + 'a {
        self.0.query_valid_derivers(path).boxed_result()
    }

    fn optimise_store(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + Send + '_ {
        self.0.optimise_store().boxed_result()
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + Send + '_ {
        self.0.verify_store(check_contents, repair).boxed_result()
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a StorePath,
        signatures: &'a [Signature],
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.add_signatures(path, signatures).boxed_result()
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<BTreeMap<OutputName, Option<StorePath>>>> + Send + 'a
    {
        self.0.query_derivation_output_map(path).boxed_result()
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a Realisation,
    ) -> impl ResultLog<Output = DaemonResult<()>> + Send + 'a {
        self.0.register_drv_output(realisation).boxed_result()
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a DrvOutput,
    ) -> impl ResultLog<Output = DaemonResult<Option<Realisation>>> + Send + 'a {
        self.0.query_realisation(output_id).boxed_result()
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p StorePath,
        source: R,
    ) -> Pin<Box<dyn ResultLog<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        self.0.add_build_log(path, source)
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a StorePath,
        gc_root: &'a DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<DaemonPath>> + Send + 'a {
        self.0.add_perm_root(path, gc_root).boxed_result()
    }

    fn sync_with_gc(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + Send + '_ {
        self.0.sync_with_gc().boxed_result()
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<StorePathSet>> + Send + 'a {
        self.0.query_derivation_outputs(path).boxed_result()
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<BTreeSet<OutputName>>> + Send + 'a {
        self.0.query_derivation_output_names(path).boxed_result()
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: ContentAddressMethodAlgorithm,
        refs: &'a StorePathSet,
        repair: bool,
        source: R,
    ) -> Pin<Box<dyn ResultLog<Output = DaemonResult<ValidPathInfo>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        self.0
            .add_ca_to_store(name, cam, refs, repair, source)
            .boxed_result()
    }

    fn shutdown(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + Send + '_ {
        self.0.shutdown().boxed_result()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> LocalDaemonStore for BoxedStore<S>
where
    S: LocalDaemonStore,
{
    fn set_options<'a>(
        &'a mut self,
        options: &'a super::ClientOptions,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.set_options(options).boxed_local_result()
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + 'a {
        self.0.is_valid_path(path).boxed_local_result()
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a crate::store_path::StorePathSet,
        substitute: bool,
    ) -> impl ResultLog<Output = DaemonResult<crate::store_path::StorePathSet>> + 'a {
        self.0
            .query_valid_paths(paths, substitute)
            .boxed_local_result()
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<Option<super::UnkeyedValidPathInfo>>> + 'a {
        self.0.query_path_info(path).boxed_local_result()
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s StorePath,
    ) -> impl ResultLog<Output = DaemonResult<impl AsyncBufRead + use<S>>> + 's {
        self.0.nar_from_path(path).boxed_local_result()
    }

    fn build_paths<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
        mode: super::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.build_paths(paths, mode).boxed_local_result()
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a BasicDerivation,
        mode: super::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<super::BuildResult>> + 'a {
        self.0.build_derivation(drv, mode).boxed_local_result()
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
    ) -> impl ResultLog<Output = DaemonResult<super::QueryMissingResult>> + 'a {
        self.0.query_missing(paths).boxed_local_result()
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'r
    where
        R: AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        self.0
            .add_to_store_nar(info, source, repair, dont_check_sigs)
            .boxed_local_result()
    }

    fn add_multiple_to_store<'s, 'i, 'r, ST, STR>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: ST,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'r
    where
        ST: Stream<Item = Result<AddToStoreItem<STR>, DaemonError>> + 'i,
        STR: AsyncBufRead + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        self.0
            .add_multiple_to_store(repair, dont_check_sigs, stream)
            .boxed_local_result()
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: super::BuildMode,
    ) -> impl ResultLog<Output = DaemonResult<Vec<super::KeyedBuildResult>>> + 'a {
        self.0
            .build_paths_with_results(drvs, mode)
            .boxed_local_result()
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl ResultLog<Output = DaemonResult<crate::store_path::StorePathSet>> + '_ {
        self.0.query_all_valid_paths().boxed_local_result()
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<BTreeSet<StorePath>>> + 'a {
        self.0.query_referrers(path).boxed_local_result()
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.ensure_path(path).boxed_local_result()
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.add_temp_root(path).boxed_local_result()
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.add_indirect_root(path).boxed_local_result()
    }

    fn find_roots(
        &mut self,
    ) -> impl ResultLog<Output = DaemonResult<BTreeMap<DaemonPath, StorePath>>> + '_ {
        self.0.find_roots().boxed_local_result()
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: GCAction,
        paths_to_delete: &'a StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl ResultLog<Output = DaemonResult<CollectGarbageResponse>> + 'a {
        self.0
            .collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
            .boxed_local_result()
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a StorePathHash,
    ) -> impl ResultLog<Output = DaemonResult<Option<StorePath>>> + 'a {
        self.0.query_path_from_hash_part(hash).boxed_local_result()
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
    ) -> impl ResultLog<Output = DaemonResult<StorePathSet>> + 'a {
        self.0.query_substitutable_paths(paths).boxed_local_result()
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<StorePathSet>> + 'a {
        self.0.query_valid_derivers(path).boxed_local_result()
    }

    fn optimise_store(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + '_ {
        self.0.optimise_store().boxed_local_result()
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl ResultLog<Output = DaemonResult<bool>> + '_ {
        self.0
            .verify_store(check_contents, repair)
            .boxed_local_result()
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a StorePath,
        signatures: &'a [Signature],
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.add_signatures(path, signatures).boxed_local_result()
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<BTreeMap<OutputName, Option<StorePath>>>> + 'a {
        self.0
            .query_derivation_output_map(path)
            .boxed_local_result()
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a Realisation,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'a {
        self.0.register_drv_output(realisation).boxed_local_result()
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a DrvOutput,
    ) -> impl ResultLog<Output = DaemonResult<Option<Realisation>>> + 'a {
        self.0.query_realisation(output_id).boxed_local_result()
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p StorePath,
        source: R,
    ) -> impl ResultLog<Output = DaemonResult<()>> + 'r
    where
        R: AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        self.0.add_build_log(path, source).boxed_local_result()
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a StorePath,
        gc_root: &'a DaemonPath,
    ) -> impl ResultLog<Output = DaemonResult<DaemonPath>> + 'a {
        self.0.add_perm_root(path, gc_root).boxed_local_result()
    }

    fn sync_with_gc(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + '_ {
        self.0.sync_with_gc().boxed_local_result()
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<StorePathSet>> + 'a {
        self.0.query_derivation_outputs(path).boxed_local_result()
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl ResultLog<Output = DaemonResult<BTreeSet<OutputName>>> + 'a {
        self.0
            .query_derivation_output_names(path)
            .boxed_local_result()
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: ContentAddressMethodAlgorithm,
        refs: &'a StorePathSet,
        repair: bool,
        source: R,
    ) -> impl ResultLog<Output = DaemonResult<ValidPathInfo>> + 'r
    where
        R: AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        self.0
            .add_ca_to_store(name, cam, refs, repair, source)
            .boxed_local_result()
    }

    fn shutdown(&mut self) -> impl ResultLog<Output = DaemonResult<()>> + '_ {
        self.0.shutdown().boxed_local_result()
    }
}
