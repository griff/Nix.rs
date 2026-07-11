use std::cell::{Cell, RefCell};
use std::pin::pin;
use std::task::{Poll, ready};

use capnp::Error;
use capnp::capability::Rc;
use capnp_convert::{ReadInto as _, SetFrom as _};
use capnp_rpc::new_client;
use capnp_rpc_tokio::stream::{ByteStreamWrap, ByteStreamWriter};
use futures::channel::mpsc;
use futures::{FutureExt as _, SinkExt as _, Stream};
use nixrs::daemon::{AddToStoreItem, DaemonResult};
use nixrs::derived_path::DerivedPath;
use nixrs::store_path::{HasStoreDir, StorePathHash};
use pin_project_lite::pin_project;
use taniwha_daemon_unlogged::{LocalUnloggedDaemonStore, UnloggedDaemonStore};
use tokio::io::{AsyncWriteExt as _, BufReader, ReadHalf, SimplexStream, copy_buf, simplex};
use tracing::{debug, trace};

use crate::capnp::nix_daemon_capnp::{add_multiple_stream, has_store_dir, nix_daemon};
use crate::{DEFAULT_BUF_SIZE, from_error};

pub struct LocalCapnpServer<ST> {
    store: RefCell<Option<ST>>,
    skip_shutdown_call: bool,
}

impl<ST: Clone> LocalCapnpServer<ST> {
    pub fn new(store: ST) -> Self {
        Self {
            store: RefCell::new(Some(store)),
            skip_shutdown_call: false,
        }
    }

    pub fn without_shutdown(store: ST) -> Self {
        Self {
            store: RefCell::new(Some(store)),
            skip_shutdown_call: true,
        }
    }

    fn store(&self) -> capnp::Result<ST> {
        self.store
            .borrow()
            .clone()
            .ok_or_else(|| capnp::Error::failed("Store already shut down".into()))
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<ST: HasStoreDir + Clone + 'static> has_store_dir::Server for LocalCapnpServer<ST> {
    async fn store_dir(
        self: Rc<Self>,
        _: has_store_dir::StoreDirParams,
        mut result: has_store_dir::StoreDirResults,
    ) -> capnp::Result<()> {
        result
            .get()
            .set_store_dir(self.store()?.store_dir().to_str());
        Ok(())
    }
}

pub struct CapnpServer<ST> {
    store: RefCell<Option<ST>>,
    skip_shutdown_call: bool,
}

impl<ST: Clone> CapnpServer<ST> {
    pub fn new(store: ST) -> Self {
        Self {
            store: RefCell::new(Some(store)),
            skip_shutdown_call: false,
        }
    }

    pub fn without_shutdown(store: ST) -> Self {
        Self {
            store: RefCell::new(Some(store)),
            skip_shutdown_call: true,
        }
    }

    fn store(&self) -> capnp::Result<ST> {
        self.store
            .borrow()
            .clone()
            .ok_or_else(|| capnp::Error::failed("Store already shut down".into()))
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<ST: HasStoreDir + Clone + 'static> has_store_dir::Server for CapnpServer<ST> {
    async fn store_dir(
        self: Rc<Self>,
        _: has_store_dir::StoreDirParams,
        mut result: has_store_dir::StoreDirResults,
    ) -> capnp::Result<()> {
        result
            .get()
            .set_store_dir(self.store()?.store_dir().to_str());
        Ok(())
    }
}

macro_rules! impl_server {
    () => {
        async fn end(
            self: Rc<Self>,
            _: nix_daemon::EndParams,
            _: nix_daemon::EndResults,
        ) -> capnp::Result<()> {
            if let Some(mut store) = self.store.take() {
                eprintln!("shutdown - shutdown store {}", self.skip_shutdown_call);
                if !self.skip_shutdown_call {
                    store.shutdown().await.map_err(from_error)?;
                }
                eprintln!("shutdown - completed shutdown store");
            } else {
                eprintln!("shutdown - store already shut down");
            }
            Ok(())
        }

        async fn ping(
            self: Rc<Self>,
            _: nix_daemon::PingParams,
            _: nix_daemon::PingResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            store.ping().await.map_err(from_error)
        }

        fn set_options(
            self: Rc<Self>,
            params: nix_daemon::SetOptionsParams,
            _: nix_daemon::SetOptionsResults,
        ) -> impl Future<Output = capnp::Result<()>> {
            async move {
                let mut store = self.store()?;
                let options = params.get()?.get_options()?.read_into()?;
                store.set_options(&options).await.map_err(from_error)
            }
            .boxed_local()
        }

        async fn is_valid_path(
            self: Rc<Self>,
            params: nix_daemon::IsValidPathParams,
            mut result: nix_daemon::IsValidPathResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            debug!("is_valid_path");
            let path = params.get()?.get_path()?.read_into()?;
            debug!("is_valid_path {path}");
            let valid = store.is_valid_path(&path).await.map_err(from_error)?;
            debug!("is_valid_path {path} result {valid}");
            result.get().set_valid(valid);
            Ok(())
        }

        async fn query_valid_paths(
            self: Rc<Self>,
            params: nix_daemon::QueryValidPathsParams,
            mut result: nix_daemon::QueryValidPathsResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let paths = p.get_paths()?.read_into()?;
            let substitute = p.get_substitute();
            let valid = store
                .query_valid_paths(&paths, substitute)
                .await
                .map_err(from_error)?;
            result
                .get()
                .init_valid_set(valid.len() as u32)
                .set_from(&valid)?;
            Ok(())
        }

        async fn query_path_info(
            self: Rc<Self>,
            params: nix_daemon::QueryPathInfoParams,
            mut result: nix_daemon::QueryPathInfoResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let path = params.get()?.get_path()?.read_into()?;
            if let Some(info) = store.query_path_info(&path).await.map_err(from_error)? {
                result.get().init_info().set_from(&info)?;
            }
            Ok(())
        }

        async fn nar_from_path(
            self: Rc<Self>,
            params: nix_daemon::NarFromPathParams,
            _: nix_daemon::NarFromPathResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let path = p.get_path()?.read_into()?;
            let stream = p.get_stream()?;
            let writer = ByteStreamWriter::new(stream);
            let reader = store.nar_from_path(&path).await.map_err(from_error)?;
            let mut writer = pin!(writer);
            let mut reader = pin!(reader);
            copy_buf(&mut reader, &mut writer).await?;
            writer.shutdown().await?;
            Ok(())
        }

        async fn build_paths(
            self: Rc<Self>,
            params: nix_daemon::BuildPathsParams,
            _: nix_daemon::BuildPathsResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let drvs: Vec<DerivedPath> = p.get_drvs()?.read_into()?;
            let mode = p.get_mode()?.into();
            store.build_paths(&drvs, mode).await.map_err(from_error)?;
            Ok(())
        }

        async fn build_paths_with_results(
            self: Rc<Self>,
            params: nix_daemon::BuildPathsWithResultsParams,
            mut result: nix_daemon::BuildPathsWithResultsResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let drvs: Vec<DerivedPath> = p.get_drvs()?.read_into()?;
            let mode = p.get_mode()?.into();
            let results = store
                .build_paths_with_results(&drvs, mode)
                .await
                .map_err(from_error)?;
            result
                .get()
                .init_results(results.len() as u32)
                .set_from(&results)?;
            Ok(())
        }

        async fn build_derivation(
            self: Rc<Self>,
            params: nix_daemon::BuildDerivationParams,
            mut result: nix_daemon::BuildDerivationResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let drv = p.get_drv()?.read_into()?;
            let mode = p.get_mode()?.into();
            let build_result = store
                .build_derivation(&drv, mode)
                .await
                .map_err(from_error)?;
            result.get().init_result().set_from(&build_result)?;
            Ok(())
        }

        async fn query_missing(
            self: Rc<Self>,
            params: nix_daemon::QueryMissingParams,
            mut result: nix_daemon::QueryMissingResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let paths: Vec<DerivedPath> = p.get_paths()?.read_into()?;
            let missing = store.query_missing(&paths).await.map_err(from_error)?;
            result.get().init_missing().set_from(&missing)?;
            Ok(())
        }

        async fn add_to_store_nar(
            self: Rc<Self>,
            params: nix_daemon::AddToStoreNarParams,
            mut result: nix_daemon::AddToStoreNarResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let info = p.get_info()?.read_into()?;
            let repair = p.get_repair();
            let dont_check_sigs = p.get_dont_check_sigs();
            let (reader, writer) = simplex(DEFAULT_BUF_SIZE);
            let source = BufReader::new(reader);
            let wrap = ByteStreamWrap::new(writer);
            let bs_client = new_client(wrap);
            result.get().set_stream(bs_client);
            result.set_pipeline()?;
            eprintln!("add_to_store_nar set_pipeline");
            store
                .add_to_store_nar(&info, source, repair, dont_check_sigs)
                .await
                .map_err(from_error)?;
            eprintln!("add_to_store_nar Done");
            Ok(())
        }

        async fn add_multiple_to_store(
            self: Rc<Self>,
            params: nix_daemon::AddMultipleToStoreParams,
            mut result: nix_daemon::AddMultipleToStoreResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let repair = p.get_repair();
            let dont_check_sigs = p.get_dont_check_sigs();
            let remaining = p.get_count();
            trace!(count = remaining, "add_multiple_to_store Processing stream");
            let (mut sender, stream) = mpsc::channel(2);
            if remaining == 0 {
                sender.close_channel();
            }
            let sender = AddMultipleStreamServer {
                remaining: Cell::new(remaining),
                sender,
            };
            let add_stream = new_client(sender);
            result.get().set_stream(add_stream);
            result.set_pipeline()?;
            trace!(count = remaining, "add_multiple_to_store set_pipeline");
            let stream = CountedStream { remaining, stream };
            store
                .add_multiple_to_store(repair, dont_check_sigs, stream)
                .await
                .map_err(from_error)?;
            trace!(count = remaining, "add_multiple_to_store Done");
            Ok(())
        }

        async fn query_all_valid_paths(
            self: Rc<Self>,
            _params: nix_daemon::QueryAllValidPathsParams,
            mut result: nix_daemon::QueryAllValidPathsResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let paths = store.query_all_valid_paths().await.map_err(from_error)?;
            result
                .get()
                .init_paths(paths.len() as u32)
                .set_from(&paths)?;
            Ok(())
        }

        async fn query_path_from_hash_part(
            self: Rc<Self>,
            params: nix_daemon::QueryPathFromHashPartParams,
            mut result: nix_daemon::QueryPathFromHashPartResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let hash: StorePathHash = StorePathHash::from_slice(p.get_hash()?)
                .map_err(|err| Error::failed(err.to_string()))?;
            let res = store
                .query_path_from_hash_part(&hash)
                .await
                .map_err(from_error)?;
            if let Some(path) = res {
                result.get().init_path().set_from(&path)?;
            }
            Ok(())
        }

        async fn add_temp_root(
            self: Rc<Self>,
            params: nix_daemon::AddTempRootParams,
            _result: nix_daemon::AddTempRootResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let path = p.get_path()?.read_into()?;
            store.add_temp_root(&path).await.map_err(from_error)
        }

        async fn add_indirect_root(
            self: Rc<Self>,
            params: nix_daemon::AddIndirectRootParams,
            _result: nix_daemon::AddIndirectRootResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let path = p.get_path()?.read_into()?;
            store.add_indirect_root(&path).await.map_err(from_error)
        }

        async fn add_perm_root(
            self: Rc<Self>,
            params: nix_daemon::AddPermRootParams,
            mut result: nix_daemon::AddPermRootResults,
        ) -> capnp::Result<()> {
            let mut store = self.store()?;
            let p = params.get()?;
            let path = p.get_path()?.read_into()?;
            let gc_root = p.get_gc_root()?.read_into()?;
            let res = store
                .add_perm_root(&path, &gc_root)
                .await
                .map_err(from_error)?;
            result.get().set_path(&*res);
            Ok(())
        }
    };
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> nix_daemon::Server for LocalCapnpServer<ST>
where
    ST: LocalUnloggedDaemonStore + Clone + 'static,
{
    impl_server!();
}

#[forbid(clippy::missing_trait_methods)]
impl<ST> nix_daemon::Server for CapnpServer<ST>
where
    ST: UnloggedDaemonStore + Clone + 'static,
{
    impl_server!();
}

struct AddMultipleStreamServer {
    remaining: Cell<u16>,
    sender: mpsc::Sender<DaemonResult<AddToStoreItem<BufReader<ReadHalf<SimplexStream>>>>>,
}

#[forbid(clippy::missing_trait_methods)]
impl add_multiple_stream::Server for AddMultipleStreamServer {
    async fn add(
        self: Rc<Self>,
        params: add_multiple_stream::AddParams,
        mut result: add_multiple_stream::AddResults,
    ) -> capnp::Result<()> {
        if self.remaining.get() == 0 {
            return Err(capnp::Error::failed(
                "Sending more items than specified in addMultipleToStore call".into(),
            ));
        }
        self.remaining.update(|old| old - 1);
        let remaining = self.remaining.get();
        let mut sender = self.sender.clone();
        let p = params.get()?;
        let info = p.get_info()?.read_into()?;
        let (reader, writer) = simplex(DEFAULT_BUF_SIZE);
        let reader = BufReader::new(reader);
        let wrap = ByteStreamWrap::new(writer);
        let bs_client = new_client(wrap);
        result.get().set_stream(bs_client);
        result.set_pipeline()?;
        sender
            .send(Ok(AddToStoreItem { info, reader }))
            .await
            .map_err(from_error)?;
        trace!(remaining, "returning from add");
        if remaining == 0 {
            sender.close_channel();
        }
        Ok(())
    }
}

pin_project! {
    struct CountedStream {
        remaining: u16,
        #[pin]
        stream: mpsc::Receiver<DaemonResult<AddToStoreItem<BufReader<ReadHalf<SimplexStream>>>>>,
    }
}

#[forbid(clippy::missing_trait_methods)]
impl Stream for CountedStream {
    type Item = DaemonResult<AddToStoreItem<BufReader<ReadHalf<SimplexStream>>>>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.project();
        trace!(remaining = *this.remaining, "CountedStream: poll_next");
        if let Some(result) = ready!(this.stream.poll_next(cx)) {
            trace!(
                remaining = *this.remaining,
                "CountedStream: Returning result"
            );
            *this.remaining -= 1;
            Poll::Ready(Some(result))
        } else {
            trace!(remaining = *this.remaining, "CountedStream: Done");
            Poll::Ready(None)
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining as usize, Some(self.remaining as usize))
    }
}
