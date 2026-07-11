use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use deadpool::managed::Manager;
use nixrs::daemon::{
    DaemonError, DaemonResult,
    client::{DAEMON_SOCKET_PATH, DaemonClient, DaemonClientBuilder, compat::CompatAddPermRoot},
};
#[cfg(feature = "daemon-client-process")]
use taniwha_daemon_unlogged::client::UnloggedChildStore;
use taniwha_daemon_unlogged::client::{DaemonClientBuilderExt as _, UnloggedDaemonClient};
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
#[cfg(feature = "daemon-client-process")]
use tokio::process::{ChildStdin, ChildStdout, Command};

use crate::PooledStore;

pub trait DaemonClientBuilderExt<CP> {
    fn build_unix_pool<P>(self, path: P) -> DaemonUnixPoolManager<CP>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>> + Send + Sync;

    fn build_unix_pooled<P>(self, path: P) -> DaemonResult<PooledStore<DaemonUnixPoolManager<CP>>>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
            + Clone
            + Send
            + Sync;

    fn build_daemon_pool(self) -> DaemonUnixPoolManager<CP>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>> + Send + Sync;

    fn build_daemon_pooled(
        self,
    ) -> impl Future<Output = DaemonResult<PooledStore<DaemonUnixPoolManager<CP>>>>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
            + Clone
            + Send
            + Sync;

    #[cfg(feature = "daemon-client-process")]
    fn build_process_pool(self, cmd: Command) -> DaemonProcessPoolManager<CP>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>> + Send + Sync;

    #[cfg(feature = "daemon-client-process")]
    fn build_process_pooled(
        self,
        cmd: Command,
    ) -> DaemonResult<PooledStore<DaemonProcessPoolManager<CP>>>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>> + Clone + Send + Sync;
}

impl<CP> DaemonClientBuilderExt<CP> for DaemonClientBuilder<CP> {
    fn build_unix_pool<P>(self, path: P) -> DaemonUnixPoolManager<CP>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>> + Send + Sync,
    {
        DaemonUnixPoolManager {
            builder: self,
            path: Arc::new(path.as_ref().to_path_buf()),
        }
    }

    fn build_unix_pooled<P>(self, path: P) -> DaemonResult<PooledStore<DaemonUnixPoolManager<CP>>>
    where
        P: AsRef<Path> + Send,
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
            + Clone
            + Send
            + Sync,
    {
        PooledStore::new(self.build_unix_pool(path)).map_err(DaemonError::custom)
    }

    fn build_daemon_pool(self) -> DaemonUnixPoolManager<CP>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>> + Send + Sync,
    {
        DaemonUnixPoolManager {
            builder: self,
            path: Arc::new(PathBuf::from(DAEMON_SOCKET_PATH)),
        }
    }

    async fn build_daemon_pooled(self) -> DaemonResult<PooledStore<DaemonUnixPoolManager<CP>>>
    where
        CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>>
            + Clone
            + Send
            + Sync,
    {
        PooledStore::new(self.build_daemon_pool()).map_err(DaemonError::custom)
    }

    #[cfg(feature = "daemon-client-process")]
    fn build_process_pool(self, cmd: Command) -> DaemonProcessPoolManager<CP>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>>,
    {
        DaemonProcessPoolManager { builder: self, cmd }
    }

    #[cfg(feature = "daemon-client-process")]
    fn build_process_pooled(
        self,
        cmd: Command,
    ) -> DaemonResult<PooledStore<DaemonProcessPoolManager<CP>>>
    where
        CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>> + Clone + Send + Sync,
    {
        PooledStore::new(self.build_process_pool(cmd)).map_err(DaemonError::custom)
    }
}

pub struct DaemonUnixPoolManager<CP> {
    builder: DaemonClientBuilder<CP>,
    path: Arc<PathBuf>,
}

impl<CP> Manager for DaemonUnixPoolManager<CP>
where
    CP: CompatAddPermRoot<DaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>> + Clone + Send + Sync,
{
    type Type = UnloggedDaemonClient<OwnedReadHalf, OwnedWriteHalf, CP>;
    type Error = DaemonError;

    async fn create(&self) -> Result<Self::Type, Self::Error> {
        self.builder
            .clone()
            .connect_unix_unlogged(&*self.path)
            .await
    }

    async fn recycle(
        &self,
        _obj: &mut Self::Type,
        _metrics: &deadpool::managed::Metrics,
    ) -> deadpool::managed::RecycleResult<Self::Error> {
        Ok(())
    }
}

#[cfg(feature = "daemon-client-process")]
pub struct DaemonProcessPoolManager<CP> {
    builder: DaemonClientBuilder<CP>,
    cmd: Command,
}

#[cfg(feature = "daemon-client-process")]
impl<CP> Manager for DaemonProcessPoolManager<CP>
where
    CP: CompatAddPermRoot<DaemonClient<ChildStdout, ChildStdin, CP>> + Clone + Send + Sync,
{
    type Type = UnloggedChildStore<CP>;
    type Error = DaemonError;

    async fn create(&self) -> Result<Self::Type, Self::Error> {
        let mut cmd = Command::new(self.cmd.as_std().get_program());
        cmd.args(self.cmd.as_std().get_args());
        if let Some(dir) = self.cmd.as_std().get_current_dir() {
            cmd.current_dir(dir);
        }
        for (key, v) in self.cmd.as_std().get_envs() {
            if let Some(val) = v {
                cmd.env(key, val);
            } else {
                cmd.env_remove(key);
            }
        }
        self.builder
            .clone()
            .connect_process_unlogged(&mut cmd)
            .await
    }

    async fn recycle(
        &self,
        _obj: &mut Self::Type,
        _metrics: &deadpool::managed::Metrics,
    ) -> deadpool::managed::RecycleResult<Self::Error> {
        Ok(())
    }
}
