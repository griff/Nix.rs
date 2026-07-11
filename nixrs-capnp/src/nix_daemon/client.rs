use std::fmt;
use std::pin::pin;

use bytes::Bytes;
use capnp_convert::{ReadInto as _, SetFrom as _};
use capnp_rpc::new_client;
use capnp_rpc_tokio::stream::{ByteStreamWrap, ByteStreamWriter, from_cap_error};
use futures::{TryFutureExt as _, TryStreamExt as _};
use nixrs::daemon::{
    BuildMode, DaemonError, DaemonResult, DriveResult, HasTrustLevel, UnkeyedValidPathInfo,
};
use nixrs::derived_path::DerivedPath;
use nixrs::store_path::{HasStoreDir, StoreDir, StorePath, StorePathSet};
use taniwha_daemon_unlogged::LocalUnloggedDaemonStore;
use tokio::io::{AsyncWriteExt as _, BufReader, copy_buf, simplex};

use crate::{DEFAULT_BUF_SIZE, capnp::nix_daemon_capnp};

pub struct UnloggedCapnpStore {
    store_dir: StoreDir,
    store: nix_daemon_capnp::nix_daemon::Client,
}

impl UnloggedCapnpStore {
    pub fn new(store: nix_daemon_capnp::nix_daemon::Client) -> Self {
        Self::with_store_dir(store, StoreDir::default())
    }

    pub fn with_store_dir(
        store: nix_daemon_capnp::nix_daemon::Client,
        store_dir: StoreDir,
    ) -> Self {
        Self { store, store_dir }
    }
}

impl fmt::Debug for UnloggedCapnpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnloggedCapnpStore").finish()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl HasStoreDir for UnloggedCapnpStore {
    fn store_dir(&self) -> &StoreDir {
        &self.store_dir
    }
}

#[forbid(clippy::missing_trait_methods)]
impl HasTrustLevel for UnloggedCapnpStore {
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        nixrs::daemon::TrustLevel::Trusted
    }
}

#[forbid(clippy::missing_trait_methods)]
impl LocalUnloggedDaemonStore for UnloggedCapnpStore {
    async fn ping(&mut self) -> DaemonResult<()> {
        let req = self.store.ping_request();
        req.send()
            .promise
            .await
            .map(|_| ())
            .map_err(DaemonError::custom)
    }

    async fn shutdown(&mut self) -> DaemonResult<()> {
        let req = self.store.end_request();
        req.send()
            .promise
            .await
            .map(|_| ())
            .map_err(DaemonError::custom)
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        (async move {
            let mut req = self.store.set_options_request();
            req.get().init_options().set_from(options)?;
            req.send().promise.await.map(|_| ())
        })
        .map_err(DaemonError::custom)
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<bool>> + 'a {
        (async move {
            let mut req = self.store.is_valid_path_request();
            req.get().init_path().set_from(path)?;
            let resp = req.send().promise.await?;
            resp.get().map(|r| r.get_valid())
        })
        .map_err(DaemonError::custom)
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a StorePathSet,
        substitute: bool,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + 'a {
        (async move {
            let mut req = self.store.query_valid_paths_request();
            let mut params = req.get();
            let mut c_paths = params.reborrow().init_paths(paths.len() as u32);
            c_paths.set_from(paths)?;
            params.set_substitute(substitute);
            let resp = req.send().promise.await?;
            let r = resp.get()?;
            r.get_valid_set()?.read_into()
        })
        .map_err(DaemonError::custom)
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<Option<UnkeyedValidPathInfo>>> + 'a {
        (async move {
            let mut req = self.store.query_path_info_request();
            req.get().init_path().set_from(path)?;

            let resp = req.send().promise.await?;
            let r = resp.get()?;
            if r.has_info() {
                Ok(Some(r.get_info()?.read_into()?))
            } else {
                Ok(None) as capnp::Result<_>
            }
        })
        .map_err(DaemonError::custom)
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s StorePath,
    ) -> impl Future<Output = DaemonResult<impl tokio::io::AsyncBufRead + use<>>> + 's {
        (async move {
            let (reader, writer) = simplex(DEFAULT_BUF_SIZE);
            let reader = BufReader::new(reader);
            let bs_write = ByteStreamWrap::new(writer);

            let mut req = self.store.nar_from_path_request();
            let mut params = req.get();
            params.reborrow().init_path().set_from(path)?;
            params.set_stream(new_client(bs_write));

            let driver = req.send().promise.map_ok(|_| ()).map_err(from_cap_error);
            let stream = DriveResult::new(reader, driver);
            Ok(stream) as capnp::Result<_>
        })
        .map_err(DaemonError::custom)
    }

    fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        (async move {
            let mut req = self.store.build_paths_request();
            let mut params = req.get();
            let mut c_paths = params.reborrow().init_drvs(drvs.len() as u32);
            c_paths.set_from(&drvs)?;
            params.set_mode(mode.into());
            let resp = req.send().promise.await?;
            resp.get()?;
            Ok(()) as capnp::Result<_>
        })
        .map_err(DaemonError::custom)
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [DerivedPath],
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>> + 'a {
        (async move {
            let mut req = self.store.build_paths_with_results_request();
            let mut params = req.get();
            let mut c_paths = params.reborrow().init_drvs(drvs.len() as u32);
            c_paths.set_from(&drvs)?;
            params.set_mode(mode.into());
            let resp = req.send().promise.await?;
            resp.get()?.get_results()?.read_into()
        })
        .map_err(DaemonError::custom)
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: BuildMode,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::BuildResult>> + 'a {
        (async move {
            let mut req = self.store.build_derivation_request();
            let mut params = req.get();
            params.reborrow().init_drv().set_from(drv)?;
            /*
            let mut drv_b = params.reborrow().init_drv();
            drv_b.set_from(drv)?;
            */
            params.set_mode(mode.into());
            let resp = req.send().promise.await?;
            resp.get()?.get_result()?.read_into()
        })
        .map_err(DaemonError::custom)
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [DerivedPath],
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::QueryMissingResult>> + 'a {
        (async move {
            let mut req = self.store.query_missing_request();
            let mut params = req.get();
            let mut paths_b = params.reborrow().init_paths(paths.len() as u32);
            paths_b.set_from(&paths)?;
            let resp = req.send().promise.await?;
            resp.get()?.get_missing()?.read_into()
        })
        .map_err(DaemonError::custom)
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        mut source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> impl Future<Output = DaemonResult<()>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        (async move {
            let mut req = self.store.add_to_store_nar_request();
            let mut params = req.get();
            params.reborrow().init_info().set_from(info)?;
            params.set_repair(repair);
            params.set_dont_check_sigs(dont_check_sigs);
            let res = req.send();
            let stream = res.pipeline.get_stream();
            let mut writer = ByteStreamWriter::new(stream);
            let written = copy_buf(&mut source, &mut writer).await?;
            eprintln!("add_to_store_nar Done writing {written}");
            writer.shutdown().await?;
            eprintln!("add_to_store_nar Shutdown");
            res.promise.await?;
            Ok(()) as capnp::Result<()>
        })
        .map_err(DaemonError::custom)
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
        let size = stream.size_hint().1.expect("Stream with size");
        let mut req = self.store.add_multiple_to_store_request();
        let mut params = req.get();
        params.set_repair(repair);
        params.set_dont_check_sigs(dont_check_sigs);
        params.set_count(size.try_into().map_err(DaemonError::custom)?);
        let res = req.send();
        let add_multiple = res.pipeline.get_stream();
        let mut stream = pin!(stream);
        while let Some(mut item) = stream.try_next().await? {
            let mut add_req = add_multiple.add_request();
            let params = add_req.get();
            params
                .init_info()
                .set_from(&item.info)
                .map_err(DaemonError::custom)?;
            let res = add_req.send();
            let stream = res.pipeline.get_stream();
            let mut writer = ByteStreamWriter::new(stream);
            copy_buf(&mut item.reader, &mut writer).await?;
            writer.shutdown().await?;
            eprintln!("add_multiple_to_store waiting for add result");
            res.promise.await.map_err(DaemonError::custom)?;
        }
        eprintln!("add_multiple_to_store waiting for result");
        res.promise.await.map_err(DaemonError::custom)?;
        eprintln!("add_multiple_to_store request done");
        Ok(())
    }

    fn query_all_valid_paths(&mut self) -> impl Future<Output = DaemonResult<StorePathSet>> + '_ {
        (async move {
            let req = self.store.query_all_valid_paths_request();
            let resp = req.send().promise.await?;
            resp.get()?.get_paths()?.read_into()
        })
        .map_err(DaemonError::custom)
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl Future<Output = DaemonResult<Option<StorePath>>> + 'a {
        (async move {
            let mut req = self.store.query_path_from_hash_part_request();
            let mut params = req.get();
            params.set_hash(hash.as_ref());
            let resp = req.send().promise.await?;
            let r = resp.get()?;
            if r.has_path() {
                let store_path: StorePath = r.get_path()?.read_into()?;
                Ok(Some(store_path)) as capnp::Result<_>
            } else {
                Ok(None) as capnp::Result<_>
            }
        })
        .map_err(DaemonError::custom)
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        (async move {
            let mut req = self.store.add_temp_root_request();
            req.get().init_path().set_from(path)?;
            req.send().promise.await?;
            Ok(()) as capnp::Result<_>
        })
        .map_err(DaemonError::custom)
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        (async move {
            let mut req = self.store.add_indirect_root_request();
            let mut params = req.get();
            params.set_path(path);
            req.send().promise.await?;
            Ok(()) as capnp::Result<_>
        })
        .map_err(DaemonError::custom)
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::DaemonPath>> + 'a {
        (async move {
            let mut req = self.store.add_perm_root_request();
            let mut params = req.get();
            params.reborrow().init_path().set_from(path)?;
            params.set_gc_root(gc_root);
            let resp = req.send().promise.await?;
            let ret_path = Bytes::copy_from_slice(resp.get()?.get_path()?);
            Ok(ret_path) as capnp::Result<_>
        })
        .map_err(DaemonError::custom)
    }

    fn query_referrers<'a>(
        &'a mut self,
        _path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QueryReferrers,
        )))
    }

    fn ensure_path<'a>(
        &'a mut self,
        _path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::EnsurePath,
        )))
    }

    fn find_roots(
        &mut self,
    ) -> impl Future<
        Output = DaemonResult<std::collections::BTreeMap<nixrs::daemon::DaemonPath, StorePath>>,
    > + '_ {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::FindRoots,
        )))
    }

    fn collect_garbage<'a>(
        &'a mut self,
        _action: nixrs::daemon::GCAction,
        _paths_to_delete: &'a StorePathSet,
        _ignore_liveness: bool,
        _max_freed: u64,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::CollectGarbageResponse>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::CollectGarbage,
        )))
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        _paths: &'a StorePathSet,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QuerySubstitutablePaths,
        )))
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        _path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QueryValidDerivers,
        )))
    }

    fn optimise_store(&mut self) -> impl Future<Output = DaemonResult<()>> + '_ {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::OptimiseStore,
        )))
    }

    fn verify_store(
        &mut self,
        _check_contents: bool,
        _repair: bool,
    ) -> impl Future<Output = DaemonResult<bool>> + '_ {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::VerifyStore,
        )))
    }

    fn add_signatures<'a>(
        &'a mut self,
        _path: &'a StorePath,
        _signatures: &'a [nixrs::signature::Signature],
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::AddSignatures,
        )))
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        _path: &'a StorePath,
    ) -> impl Future<
        Output = DaemonResult<
            std::collections::BTreeMap<nixrs::derivation::OutputName, Option<StorePath>>,
        >,
    > + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QueryDerivationOutputMap,
        )))
    }

    fn register_drv_output<'a>(
        &'a mut self,
        _realisation: &'a nixrs::realisation::Realisation,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::RegisterDrvOutput,
        )))
    }

    fn query_realisation<'a>(
        &'a mut self,
        _output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::realisation::Realisation>>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QueryRealisation,
        )))
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        _path: &'p StorePath,
        _source: R,
    ) -> impl Future<Output = DaemonResult<()>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::AddBuildLog,
        )))
    }

    fn sync_with_gc(&mut self) -> impl Future<Output = DaemonResult<()>> + '_ {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::SyncWithGC,
        )))
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        _path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<StorePathSet>> + 'a {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QueryDerivationOutputs,
        )))
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        _path: &'a StorePath,
    ) -> impl Future<Output = DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>> + 'a
    {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::QueryDerivationOutputNames,
        )))
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        _name: &'a str,
        _cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        _refs: &'a StorePathSet,
        _repair: bool,
        _source: R,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::ValidPathInfo>> + 'r
    where
        R: tokio::io::AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        std::future::ready(Err(DaemonError::unimplemented(
            nixrs::daemon::Operation::AddToStore,
        )))
    }
}
