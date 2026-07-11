use std::collections::{BTreeMap, BTreeSet};
use std::future::ready;
use std::pin::Pin;

use futures_util::{FutureExt as _, Stream};
use tokio::io::AsyncBufRead;

use nixrs::daemon::{
    AddToStoreItem, BuildMode, BuildResult, ClientOptions, CollectGarbageResponse, DaemonError,
    DaemonPath, DaemonResult, GCAction, HasTrustLevel, KeyedBuildResult, Operation,
    QueryMissingResult, UnkeyedValidPathInfo, ValidPathInfo,
};
use nixrs::derivation::{BasicDerivation, OutputName};
use nixrs::derived_path::DerivedPath;
use nixrs::realisation::{DrvOutput, Realisation};
use nixrs::signature::Signature;
use nixrs::store_path::{
    ContentAddressMethodAlgorithm, HasStoreDir, StorePath, StorePathHash, StorePathSet,
};

#[allow(unused_variables)]
pub trait UnloggedDaemonStore: HasStoreDir + HasTrustLevel + Send {
    fn ping(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        ready(Ok(()))
    }

    /// Sets options on server.
    /// This is usually called by the client just after the handshake to set
    /// options for the rest of the session.
    fn set_options<'a>(
        &'a mut self,
        options: &'a ClientOptions,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::SetOptions)))
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<bool>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::IsValidPath)))
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
        substitute: bool,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::QueryValidPaths)))
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<Option<UnkeyedValidPathInfo>>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::QueryPathInfo)))
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s StorePath,
    ) -> impl Future<Output = DaemonResult<impl AsyncBufRead + Send + use<Self>>> + Send + 's {
        ready(Err(DaemonError::unimplemented(Operation::NarFromPath)) as Result<&[u8], DaemonError>)
    }

    fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::BuildPaths)))
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<Vec<KeyedBuildResult>>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::BuildPathsWithResults,
        )))
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a BasicDerivation,
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<BuildResult>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::BuildDerivation)))
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
    ) -> impl Future<Output = DaemonResult<QueryMissingResult>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::QueryMissing)))
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        ready(Err(DaemonError::unimplemented(Operation::AddToStoreNar))).boxed()
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        S: Stream<Item = Result<AddToStoreItem<R>, DaemonError>> + Send + 'i,
        R: AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        ready(Err(DaemonError::unimplemented(
            Operation::AddMultipleToStore,
        )))
        .boxed()
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + '_ {
        ready(Err(DaemonError::unimplemented(
            Operation::QueryAllValidPaths,
        )))
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::QueryReferrers)))
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::EnsurePath)))
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::AddTempRoot)))
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a DaemonPath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::AddIndirectRoot)))
    }

    fn find_roots(
        &mut self,
    ) -> impl Future<Output = DaemonResult<BTreeMap<DaemonPath, StorePath>>> + Send + '_ {
        ready(Err(DaemonError::unimplemented(Operation::FindRoots)))
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: GCAction,
        paths_to_delete: &'a StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl Future<Output = DaemonResult<CollectGarbageResponse>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::CollectGarbage)))
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a StorePathHash,
    ) -> impl Future<Output = DaemonResult<Option<StorePath>>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::QueryPathFromHashPart,
        )))
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::QuerySubstitutablePaths,
        )))
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::QueryValidDerivers,
        )))
    }

    fn optimise_store(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        ready(Err(DaemonError::unimplemented(Operation::OptimiseStore)))
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl Future<Output = DaemonResult<bool>> + Send + '_ {
        ready(Err(DaemonError::unimplemented(Operation::VerifyStore)))
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a StorePath,
        signatures: &'a [Signature],
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::AddSignatures)))
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<BTreeMap<OutputName, Option<StorePath>>>> + Send + 'a
    {
        ready(Err(DaemonError::unimplemented(
            Operation::QueryDerivationOutputMap,
        )))
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a Realisation,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::RegisterDrvOutput,
        )))
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a DrvOutput,
    ) -> impl Future<Output = DaemonResult<Option<Realisation>>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::QueryRealisation)))
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p StorePath,
        source: R,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        ready(Err(DaemonError::unimplemented(Operation::AddBuildLog))).boxed()
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a StorePath,
        gc_root: &'a DaemonPath,
    ) -> impl Future<Output = DaemonResult<DaemonPath>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(Operation::AddPermRoot)))
    }

    fn sync_with_gc(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        ready(Err(DaemonError::unimplemented(Operation::SyncWithGC)))
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::QueryDerivationOutputs,
        )))
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<BTreeSet<OutputName>>> + Send + 'a {
        ready(Err(DaemonError::unimplemented(
            Operation::QueryDerivationOutputNames,
        )))
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: ContentAddressMethodAlgorithm,
        refs: &'a StorePathSet,
        repair: bool,
        source: R,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<ValidPathInfo>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        ready(Err(DaemonError::unimplemented(Operation::AddToStore))).boxed()
    }

    fn shutdown(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_;
}

#[forbid(clippy::missing_trait_methods)]
impl<'os, S> UnloggedDaemonStore for &'os mut S
where
    S: UnloggedDaemonStore,
{
    fn ping(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        (**self).ping()
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a ClientOptions,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).set_options(options)
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<bool>> + Send + 'a {
        (**self).is_valid_path(path)
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
        substitute: bool,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        (**self).query_valid_paths(paths, substitute)
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<Option<UnkeyedValidPathInfo>>> + Send + 'a {
        (**self).query_path_info(path)
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s StorePath,
    ) -> impl Future<Output = DaemonResult<impl AsyncBufRead + use<'os, S>>> + Send + 's {
        (**self).nar_from_path(path)
    }

    fn build_paths<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).build_paths(paths, mode)
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a BasicDerivation,
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<BuildResult>> + 'a {
        (**self).build_derivation(drv, mode)
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
    ) -> impl Future<Output = DaemonResult<QueryMissingResult>> + 'a {
        (**self).query_missing(paths)
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        (**self).add_to_store_nar(info, source, repair, dont_check_sigs)
    }

    fn add_multiple_to_store<'s, 'i, 'r, I, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: I,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        I: Stream<Item = Result<AddToStoreItem<R>, DaemonError>> + Send + 'i,
        R: AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        (**self).add_multiple_to_store(repair, dont_check_sigs, stream)
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<Vec<KeyedBuildResult>>> + Send + 'a {
        (**self).build_paths_with_results(drvs, mode)
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + '_ {
        (**self).query_all_valid_paths()
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        (**self).query_referrers(path)
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).ensure_path(path)
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).add_temp_root(path)
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a DaemonPath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).add_indirect_root(path)
    }

    fn find_roots(
        &mut self,
    ) -> impl Future<Output = DaemonResult<BTreeMap<DaemonPath, StorePath>>> + Send + '_ {
        (**self).find_roots()
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: GCAction,
        paths_to_delete: &'a StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl Future<Output = DaemonResult<CollectGarbageResponse>> + Send + 'a {
        (**self).collect_garbage(action, paths_to_delete, ignore_liveness, max_freed)
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a StorePathHash,
    ) -> impl Future<Output = DaemonResult<Option<StorePath>>> + Send + 'a {
        (**self).query_path_from_hash_part(hash)
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        (**self).query_substitutable_paths(paths)
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        (**self).query_valid_derivers(path)
    }

    fn optimise_store(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        (**self).optimise_store()
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl Future<Output = DaemonResult<bool>> + Send + '_ {
        (**self).verify_store(check_contents, repair)
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a StorePath,
        signatures: &'a [Signature],
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).add_signatures(path, signatures)
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<BTreeMap<OutputName, Option<StorePath>>>> + Send + 'a
    {
        (**self).query_derivation_output_map(path)
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a Realisation,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        (**self).register_drv_output(realisation)
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a DrvOutput,
    ) -> impl Future<Output = DaemonResult<Option<Realisation>>> + Send + 'a {
        (**self).query_realisation(output_id)
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p StorePath,
        source: R,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        (**self).add_build_log(path, source)
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a StorePath,
        gc_root: &'a DaemonPath,
    ) -> impl Future<Output = DaemonResult<DaemonPath>> + Send + 'a {
        (**self).add_perm_root(path, gc_root)
    }

    fn sync_with_gc(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        (**self).sync_with_gc()
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + Send + 'a {
        (**self).query_derivation_outputs(path)
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<BTreeSet<OutputName>>> + Send + 'a {
        (**self).query_derivation_output_names(path)
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: ContentAddressMethodAlgorithm,
        refs: &'a StorePathSet,
        repair: bool,
        source: R,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<ValidPathInfo>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        (**self).add_ca_to_store(name, cam, refs, repair, source)
    }

    fn shutdown(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        (**self).shutdown()
    }
}
