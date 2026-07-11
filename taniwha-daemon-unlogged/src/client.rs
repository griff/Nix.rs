use std::{fmt, path::Path, pin::Pin};

use futures_util::{FutureExt as _, Stream};
use korio::{KorioInstrument as _, korio_span, metadata::Severity};
use nixrs::{
    daemon::{
        DaemonResult, DaemonStore, HandshakeDaemonStore, HasTrustLevel, LazyDaemonConnection,
        LocalDaemonStore, LocalHandshakeDaemonStore, LocalLazyDaemonConnection, ReadyConnection,
        ResultLog,
        client::{
            DaemonClient, DaemonClientBuilder, DaemonHandshakeClient, compat::CompatAddPermRoot,
        },
    },
    store_path::{HasStoreDir, StoreDir},
};
use taniwha_log_korio::{attrs::ATTR_NIX_STORE_PATH, sending::LogProcessor};
#[cfg(feature = "daemon-client-process")]
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::{
    io::{AsyncBufRead, AsyncRead, AsyncWrite},
    net::unix::{OwnedReadHalf, OwnedWriteHalf},
};
use tracing::trace;

use crate::{LocalUnloggedDaemonStore, UnloggedDaemonStore};

pub type UnloggedDaemonClient<R, W, CP> =
    KorioDaemonStore<DaemonHandshakeClient<R, W, CP>, DaemonClient<R, W, CP>>;
#[cfg(feature = "daemon-client-process")]
pub type UnloggedChildStore<CP> = KorioDaemonStore<
    nixrs::daemon::client::ChildHandshakeStore<CP>,
    nixrs::daemon::client::ChildStore<CP>,
>;

pub trait DaemonClientBuilderExt<CP> {
    fn build_unlogged<R, W>(self, reader: R, writer: W) -> UnloggedDaemonClient<R, W, CP>
    where
        R: AsyncRead + fmt::Debug + Unpin + Send + 'static,
        W: AsyncWrite + fmt::Debug + Unpin + Send + 'static,
        CP: CompatAddPermRoot<DaemonClient<R, W, CP>>;

    fn build_unix_unlogged<P>(
        self,
        path: P,
    ) -> impl Future<Output = DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>;

    fn build_daemon_unlogged(
        self,
    ) -> impl Future<Output = DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>;

    #[cfg(feature = "daemon-client-process")]
    fn build_process_unlogged(self, cmd: &mut Command) -> DaemonResult<UnloggedChildStore<CP>>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>>;

    fn connect_unlogged<R, W>(
        self,
        reader: R,
        writer: W,
    ) -> impl Future<Output = DaemonResult<UnloggedDaemonClient<R, W, CP>>>
    where
        R: AsyncRead + fmt::Debug + Unpin + Send + 'static,
        W: AsyncWrite + fmt::Debug + Unpin + Send + 'static,
        CP: CompatAddPermRoot<DaemonClient<R, W, CP>>;

    fn connect_unix_unlogged<P>(
        self,
        path: P,
    ) -> impl Future<Output = DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>;

    fn connect_daemon_unlogged(
        self,
    ) -> impl Future<Output = DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>;

    #[cfg(feature = "daemon-client-process")]
    fn connect_process_unlogged(
        self,
        cmd: &mut Command,
    ) -> impl Future<Output = DaemonResult<UnloggedChildStore<CP>>>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>>;
}

impl<CP> DaemonClientBuilderExt<CP> for DaemonClientBuilder<CP>
where
    CP: Clone + Send,
{
    fn build_unlogged<R, W>(self, reader: R, writer: W) -> UnloggedDaemonClient<R, W, CP>
    where
        R: AsyncRead + fmt::Debug + Unpin + Send + 'static,
        W: AsyncWrite + fmt::Debug + Unpin + Send + 'static,
        CP: CompatAddPermRoot<DaemonClient<R, W, CP>>,
    {
        KorioDaemonStore::with_pre_handshake(self.build(reader, writer))
    }

    async fn build_unix_unlogged<P>(
        self,
        path: P,
    ) -> DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>,
    {
        let store = self.build_unix(path).await?;
        Ok(KorioDaemonStore::with_pre_handshake(store))
    }

    async fn build_daemon_unlogged(
        self,
    ) -> DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>,
    {
        let store = self.build_daemon().await?;
        Ok(KorioDaemonStore::with_pre_handshake(store))
    }

    #[cfg(feature = "daemon-client-process")]
    fn build_process_unlogged(self, cmd: &mut Command) -> DaemonResult<UnloggedChildStore<CP>>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>>,
    {
        let store = self.build_process(cmd)?;
        Ok(KorioDaemonStore::with_pre_handshake(store))
    }

    async fn connect_unlogged<R, W>(
        self,
        reader: R,
        writer: W,
    ) -> DaemonResult<UnloggedDaemonClient<R, W, CP>>
    where
        R: AsyncRead + fmt::Debug + Unpin + Send + 'static,
        W: AsyncWrite + fmt::Debug + Unpin + Send + 'static,
        CP: CompatAddPermRoot<DaemonClient<R, W, CP>>,
    {
        let mut conn = self.build_unlogged(reader, writer);
        conn.ping().await?;
        Ok(conn)
    }

    async fn connect_unix_unlogged<P>(
        self,
        path: P,
    ) -> DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>,
    {
        let mut conn = self.build_unix_unlogged(path).await?;
        conn.ping().await?;
        Ok(conn)
    }

    async fn connect_daemon_unlogged(
        self,
    ) -> DaemonResult<UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>,
    {
        let mut conn = self.build_daemon_unlogged().await?;
        conn.ping().await?;
        Ok(conn)
    }

    #[cfg(feature = "daemon-client-process")]
    async fn connect_process_unlogged(
        self,
        cmd: &mut Command,
    ) -> DaemonResult<UnloggedChildStore<CP>>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>>,
    {
        let mut conn = self.build_process_unlogged(cmd)?;
        conn.ping().await?;
        Ok(conn)
    }
}

pub struct KorioDaemonStore<HC, C> {
    store: LazyDaemonConnection<HC, C>,
    processor: LogProcessor,
}

impl<C> KorioDaemonStore<ReadyConnection<C>, C>
where
    C: DaemonStore,
{
    pub fn with_connection(conn: C) -> Self {
        Self {
            store: LazyDaemonConnection::with_connection(conn),
            processor: Default::default(),
        }
    }

    pub fn with_result<R>(store_dir: StoreDir, result: R) -> Self
    where
        R: ResultLog<Output = DaemonResult<C>> + Send + 'static,
    {
        Self {
            store: LazyDaemonConnection::with_result(store_dir, result),
            processor: Default::default(),
        }
    }
}

impl<HC, C> KorioDaemonStore<HC, C>
where
    HC: HandshakeDaemonStore<Store = C>,
    C: Send,
{
    pub fn with_pre_handshake(pre_handshake: HC) -> Self {
        Self {
            store: LazyDaemonConnection::with_pre_handshake(pre_handshake),
            processor: Default::default(),
        }
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<HC, C> HasStoreDir for KorioDaemonStore<HC, C> {
    fn store_dir(&self) -> &nixrs::store_path::StoreDir {
        self.store.store_dir()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<HC, C> HasTrustLevel for KorioDaemonStore<HC, C>
where
    HC: HandshakeDaemonStore<Store = C> + Send,
    C: HasTrustLevel + Send,
{
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        self.store.trust_level()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<HC, C> UnloggedDaemonStore for KorioDaemonStore<HC, C>
where
    HC: HandshakeDaemonStore<Store = C> + Send,
    C: DaemonStore,
{
    async fn ping(&mut self) -> DaemonResult<()> {
        trace!("ping ping");
        self.processor.process_logs(self.store.connection()).await?;
        Ok(())
    }

    async fn shutdown(&mut self) -> DaemonResult<()> {
        self.processor.process_logs(self.store.shutdown()).await?;
        self.processor.end_logs();
        Ok(())
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor.process_logs(self.store.set_options(options))
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<bool>> + Send + 'a {
        self.processor.process_logs(self.store.is_valid_path(path))
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        self.processor
            .process_logs(self.store.query_valid_paths(paths, substitute))
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>>> + Send + 'a
    {
        let span = korio_span!(Severity::Info, "query_path_info", {ATTR_NIX_STORE_PATH} = %path);
        let _enter = span.enter();
        self.processor
            .process_logs(self.store.query_path_info(path))
            .in_current_korio_span()
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<impl AsyncBufRead + Send + use<HC, C>>> + Send + 's {
        self.processor.process_logs(self.store.nar_from_path(path))
    }

    fn build_paths<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor
            .process_logs(self.store.build_paths(drvs, mode))
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl Future<Output = DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>> + Send + 'a {
        self.processor
            .process_logs(self.store.build_paths_with_results(drvs, mode))
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::BuildResult>> + Send + 'a {
        self.processor
            .process_logs(self.store.build_derivation(drv, mode))
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::QueryMissingResult>> + Send + 'a {
        self.processor.process_logs(self.store.query_missing(paths))
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        self.processor
            .process_logs(
                self.store
                    .add_to_store_nar(info, source, repair, dont_check_sigs),
            )
            .boxed()
    }

    fn add_multiple_to_store<'s, 'i, 'r, ST, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: ST,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        ST: Stream<Item = DaemonResult<nixrs::daemon::AddToStoreItem<R>>> + Send + 'i,
        R: AsyncBufRead + Send + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        self.processor
            .process_logs(
                self.store
                    .add_multiple_to_store(repair, dont_check_sigs, stream),
            )
            .boxed()
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + '_ {
        self.processor
            .process_logs(self.store.query_all_valid_paths())
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        self.processor
            .process_logs(self.store.query_referrers(path))
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor.process_logs(self.store.ensure_path(path))
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor.process_logs(self.store.add_temp_root(path))
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor
            .process_logs(self.store.add_indirect_root(path))
    }

    fn find_roots(
        &mut self,
    ) -> impl Future<
        Output = DaemonResult<
            std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
        >,
    > + Send
    + '_ {
        self.processor.process_logs(self.store.find_roots())
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::CollectGarbageResponse>> + Send + 'a {
        self.processor.process_logs(self.store.collect_garbage(
            action,
            paths_to_delete,
            ignore_liveness,
            max_freed,
        ))
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::store_path::StorePath>>> + Send + 'a {
        self.processor
            .process_logs(self.store.query_path_from_hash_part(hash))
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        self.processor
            .process_logs(self.store.query_substitutable_paths(paths))
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        self.processor
            .process_logs(self.store.query_valid_derivers(path))
    }

    fn optimise_store(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        self.processor.process_logs(self.store.optimise_store())
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl Future<Output = DaemonResult<bool>> + Send + '_ {
        self.processor
            .process_logs(self.store.verify_store(check_contents, repair))
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor
            .process_logs(self.store.add_signatures(path, signatures))
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<
        Output = DaemonResult<
            std::collections::BTreeMap<
                nixrs::derivation::OutputName,
                Option<nixrs::store_path::StorePath>,
            >,
        >,
    > + Send
    + 'a {
        self.processor
            .process_logs(self.store.query_derivation_output_map(path))
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> impl Future<Output = DaemonResult<()>> + Send + 'a {
        self.processor
            .process_logs(self.store.register_drv_output(realisation))
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::realisation::Realisation>>> + Send + 'a
    {
        self.processor
            .process_logs(self.store.query_realisation(output_id))
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<()>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        self.processor
            .process_logs(self.store.add_build_log(path, source))
            .boxed()
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::DaemonPath>> + Send + 'a {
        self.processor
            .process_logs(self.store.add_perm_root(path, gc_root))
    }

    fn sync_with_gc(&mut self) -> impl Future<Output = DaemonResult<()>> + Send + '_ {
        self.processor.process_logs(self.store.sync_with_gc())
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + Send + 'a {
        self.processor
            .process_logs(self.store.query_derivation_outputs(path))
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<
        Output = DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>,
    > + Send
    + 'a {
        self.processor
            .process_logs(self.store.query_derivation_output_names(path))
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> Pin<Box<dyn Future<Output = DaemonResult<nixrs::daemon::ValidPathInfo>> + Send + 'r>>
    where
        R: AsyncBufRead + Send + Unpin + 'r,
        'a: 'r,
    {
        self.processor
            .process_logs(self.store.add_ca_to_store(name, cam, refs, repair, source))
            .boxed()
    }
}

pub struct LocalKorioDaemonStore<HC, C> {
    store: LocalLazyDaemonConnection<HC, C>,
    processor: LogProcessor,
}

impl<C> LocalKorioDaemonStore<ReadyConnection<C>, C>
where
    C: LocalDaemonStore,
{
    pub fn with_connection(conn: C) -> Self {
        Self {
            store: LocalLazyDaemonConnection::with_connection(conn),
            processor: Default::default(),
        }
    }

    pub fn with_result<R>(store_dir: StoreDir, result: R) -> Self
    where
        R: ResultLog<Output = DaemonResult<C>> + 'static,
    {
        Self {
            store: LocalLazyDaemonConnection::with_result(store_dir, result),
            processor: Default::default(),
        }
    }
}

impl<HC, C> LocalKorioDaemonStore<HC, C>
where
    HC: LocalHandshakeDaemonStore<Store = C>,
    C: LocalDaemonStore,
{
    pub fn with_pre_handshake(pre_handshake: HC) -> Self {
        Self {
            store: LocalLazyDaemonConnection::with_pre_handshake(pre_handshake),
            processor: Default::default(),
        }
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<HC, C> HasStoreDir for LocalKorioDaemonStore<HC, C> {
    fn store_dir(&self) -> &nixrs::store_path::StoreDir {
        self.store.store_dir()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<HC, C> HasTrustLevel for LocalKorioDaemonStore<HC, C>
where
    HC: LocalHandshakeDaemonStore<Store = C>,
    C: HasTrustLevel,
{
    fn trust_level(&self) -> nixrs::daemon::TrustLevel {
        self.store.trust_level()
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<HC, C> LocalUnloggedDaemonStore for LocalKorioDaemonStore<HC, C>
where
    HC: LocalHandshakeDaemonStore<Store = C>,
    C: LocalDaemonStore,
{
    async fn ping(&mut self) -> DaemonResult<()> {
        self.processor.process_logs(self.store.connection()).await?;
        Ok(())
    }

    async fn shutdown(&mut self) -> DaemonResult<()> {
        self.processor.process_logs(self.store.shutdown()).await?;
        self.processor.end_logs();
        Ok(())
    }

    fn set_options<'a>(
        &'a mut self,
        options: &'a nixrs::daemon::ClientOptions,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor.process_logs(self.store.set_options(options))
    }

    fn is_valid_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<bool>> + 'a {
        self.processor.process_logs(self.store.is_valid_path(path))
    }

    fn query_valid_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
        substitute: bool,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        self.processor
            .process_logs(self.store.query_valid_paths(paths, substitute))
    }

    fn query_path_info<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::daemon::UnkeyedValidPathInfo>>> + 'a {
        self.processor
            .process_logs(self.store.query_path_info(path))
    }

    fn nar_from_path<'s>(
        &'s mut self,
        path: &'s nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<impl AsyncBufRead + use<HC, C>>> + 's {
        self.processor.process_logs(self.store.nar_from_path(path))
    }

    fn build_paths<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor
            .process_logs(self.store.build_paths(paths, mode))
    }

    fn build_paths_with_results<'a>(
        &'a mut self,
        drvs: &'a [nixrs::derived_path::DerivedPath],
        mode: nixrs::daemon::BuildMode,
    ) -> impl Future<Output = DaemonResult<Vec<nixrs::daemon::KeyedBuildResult>>> + 'a {
        self.processor
            .process_logs(self.store.build_paths_with_results(drvs, mode))
    }

    fn build_derivation<'a>(
        &'a mut self,
        drv: &'a nixrs::derivation::BasicDerivation,
        mode: nixrs::daemon::BuildMode,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::BuildResult>> + 'a {
        self.processor
            .process_logs(self.store.build_derivation(drv, mode))
    }

    fn query_missing<'a>(
        &'a mut self,
        paths: &'a [nixrs::derived_path::DerivedPath],
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::QueryMissingResult>> + 'a {
        self.processor.process_logs(self.store.query_missing(paths))
    }

    fn add_to_store_nar<'s, 'r, 'i, R>(
        &'s mut self,
        info: &'i nixrs::daemon::ValidPathInfo,
        source: R,
        repair: bool,
        dont_check_sigs: bool,
    ) -> impl Future<Output = DaemonResult<()>> + 'r
    where
        R: AsyncBufRead + Unpin + 'r,
        's: 'r,
        'i: 'r,
    {
        self.processor.process_logs(self.store.add_to_store_nar(
            info,
            source,
            repair,
            dont_check_sigs,
        ))
    }

    fn add_multiple_to_store<'s, 'i, 'r, S, R>(
        &'s mut self,
        repair: bool,
        dont_check_sigs: bool,
        stream: S,
    ) -> impl Future<Output = DaemonResult<()>> + 'r
    where
        S: Stream<Item = Result<nixrs::daemon::AddToStoreItem<R>, nixrs::daemon::DaemonError>> + 'i,
        R: AsyncBufRead + Unpin + 'i,
        's: 'r,
        'i: 'r,
    {
        self.processor
            .process_logs(
                self.store
                    .add_multiple_to_store(repair, dont_check_sigs, stream),
            )
    }

    fn query_all_valid_paths(
        &mut self,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + '_ {
        self.processor
            .process_logs(self.store.query_all_valid_paths())
    }

    fn query_referrers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        self.processor
            .process_logs(self.store.query_referrers(path))
    }

    fn ensure_path<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor.process_logs(self.store.ensure_path(path))
    }

    fn add_temp_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor.process_logs(self.store.add_temp_root(path))
    }

    fn add_indirect_root<'a>(
        &'a mut self,
        path: &'a nixrs::daemon::DaemonPath,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor
            .process_logs(self.store.add_indirect_root(path))
    }

    fn find_roots(
        &mut self,
    ) -> impl Future<
        Output = DaemonResult<
            std::collections::BTreeMap<nixrs::daemon::DaemonPath, nixrs::store_path::StorePath>,
        >,
    > + '_ {
        self.processor.process_logs(self.store.find_roots())
    }

    fn collect_garbage<'a>(
        &'a mut self,
        action: nixrs::daemon::GCAction,
        paths_to_delete: &'a nixrs::store_path::StorePathSet,
        ignore_liveness: bool,
        max_freed: u64,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::CollectGarbageResponse>> + 'a {
        self.processor.process_logs(self.store.collect_garbage(
            action,
            paths_to_delete,
            ignore_liveness,
            max_freed,
        ))
    }

    fn query_path_from_hash_part<'a>(
        &'a mut self,
        hash: &'a nixrs::store_path::StorePathHash,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::store_path::StorePath>>> + 'a {
        self.processor
            .process_logs(self.store.query_path_from_hash_part(hash))
    }

    fn query_substitutable_paths<'a>(
        &'a mut self,
        paths: &'a nixrs::store_path::StorePathSet,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        self.processor
            .process_logs(self.store.query_substitutable_paths(paths))
    }

    fn query_valid_derivers<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        self.processor
            .process_logs(self.store.query_valid_derivers(path))
    }

    fn optimise_store(&mut self) -> impl Future<Output = DaemonResult<()>> + '_ {
        self.processor.process_logs(self.store.optimise_store())
    }

    fn verify_store(
        &mut self,
        check_contents: bool,
        repair: bool,
    ) -> impl Future<Output = DaemonResult<bool>> + '_ {
        self.processor
            .process_logs(self.store.verify_store(check_contents, repair))
    }

    fn add_signatures<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        signatures: &'a [nixrs::signature::Signature],
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor
            .process_logs(self.store.add_signatures(path, signatures))
    }

    fn query_derivation_output_map<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<
        Output = DaemonResult<
            std::collections::BTreeMap<
                nixrs::derivation::OutputName,
                Option<nixrs::store_path::StorePath>,
            >,
        >,
    > + 'a {
        self.processor
            .process_logs(self.store.query_derivation_output_map(path))
    }

    fn register_drv_output<'a>(
        &'a mut self,
        realisation: &'a nixrs::realisation::Realisation,
    ) -> impl Future<Output = DaemonResult<()>> + 'a {
        self.processor
            .process_logs(self.store.register_drv_output(realisation))
    }

    fn query_realisation<'a>(
        &'a mut self,
        output_id: &'a nixrs::realisation::DrvOutput,
    ) -> impl Future<Output = DaemonResult<Option<nixrs::realisation::Realisation>>> + 'a {
        self.processor
            .process_logs(self.store.query_realisation(output_id))
    }

    fn add_build_log<'s, 'r, 'p, R>(
        &'s mut self,
        path: &'p nixrs::store_path::StorePath,
        source: R,
    ) -> impl Future<Output = DaemonResult<()>> + 'r
    where
        R: AsyncBufRead + Unpin + 'r,
        's: 'r,
        'p: 'r,
    {
        self.processor
            .process_logs(self.store.add_build_log(path, source))
    }

    fn add_perm_root<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
        gc_root: &'a nixrs::daemon::DaemonPath,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::DaemonPath>> + 'a {
        self.processor
            .process_logs(self.store.add_perm_root(path, gc_root))
    }

    fn sync_with_gc(&mut self) -> impl Future<Output = DaemonResult<()>> + '_ {
        self.processor.process_logs(self.store.sync_with_gc())
    }

    fn query_derivation_outputs<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<nixrs::store_path::StorePathSet>> + 'a {
        self.processor
            .process_logs(self.store.query_derivation_outputs(path))
    }

    fn query_derivation_output_names<'a>(
        &'a mut self,
        path: &'a nixrs::store_path::StorePath,
    ) -> impl Future<Output = DaemonResult<std::collections::BTreeSet<nixrs::derivation::OutputName>>> + 'a
    {
        self.processor
            .process_logs(self.store.query_derivation_output_names(path))
    }

    fn add_ca_to_store<'a, 'r, R>(
        &'a mut self,
        name: &'a str,
        cam: nixrs::store_path::ContentAddressMethodAlgorithm,
        refs: &'a nixrs::store_path::StorePathSet,
        repair: bool,
        source: R,
    ) -> impl Future<Output = DaemonResult<nixrs::daemon::ValidPathInfo>> + 'r
    where
        R: AsyncBufRead + Unpin + 'r,
        'a: 'r,
    {
        self.processor
            .process_logs(self.store.add_ca_to_store(name, cam, refs, repair, source))
    }
}
