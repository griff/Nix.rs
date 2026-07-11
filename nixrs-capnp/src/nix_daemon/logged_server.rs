use std::pin::pin;

use capnp::capability::{FromClientHook, Rc};
use capnp::private::capability::ClientHook;
use capnp_convert::SetFrom as _;
use capnp_rpc::new_client;
use futures::channel::mpsc::UnboundedReceiver;
use futures::{StreamExt as _, TryFutureExt};
use korio::{KorioInstrument, korio_debug_span};
use korio_capnp::instrument::{WithDispatch, WithSpan};
use korio_capture::export::CloseOnEnd;
use korio_capture::{Capture, SpanCaptureExt};
use nixrs::log::LogMessage;
use nixrs::store_path::HasStoreDir;
use taniwha_daemon_unlogged::{LocalUnloggedDaemonStore, UnloggedDaemonStore};
use taniwha_log_korio::capture::LogMessageCapture;
use tokio::task::spawn_local;
use tracing::{debug, error};

use crate::capnp::nix_daemon_capnp::{has_store_dir, logged_nix_daemon, logger, nix_daemon};
use crate::from_error;
use crate::nix_daemon::{CapnpServer, LocalCapnpServer};

#[derive(Clone)]
pub struct LocalLoggedCapnpServer<S> {
    store: S,
}

impl<S> LocalLoggedCapnpServer<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> has_store_dir::Server for LocalLoggedCapnpServer<S>
where
    S: HasStoreDir + 'static,
{
    async fn store_dir(
        self: Rc<Self>,
        _: has_store_dir::StoreDirParams,
        mut result: has_store_dir::StoreDirResults,
    ) -> capnp::Result<()> {
        result.get().set_store_dir(self.store.store_dir().to_str());
        Ok(())
    }
}

async fn try_send_logs(
    receiver: UnboundedReceiver<LogMessage>,
    logger: logger::Client,
) -> capnp::Result<()> {
    let mut logs = pin!(receiver);
    while let Some(msg) = logs.next().await {
        debug!("Sending log msg {msg:#?}");
        let mut req = logger.write_request();
        let params = req.get();
        params.init_event().set_from(&msg)?;
        req.send().await?;
    }
    logger.end_request().send().promise.map_ok(|_| ()).await
}
async fn send_logs(receiver: UnboundedReceiver<LogMessage>, logger: logger::Client) {
    if let Err(err) = try_send_logs(receiver, logger).await {
        error!("Sending logs failed {err}");
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> logged_nix_daemon::Server for LocalLoggedCapnpServer<S>
where
    S: LocalUnloggedDaemonStore + Clone + 'static,
{
    async fn capture_logs(
        self: Rc<Self>,
        params: logged_nix_daemon::CaptureLogsParams,
        mut result: logged_nix_daemon::CaptureLogsResults,
    ) -> capnp::Result<()> {
        let mut store = self.store.clone();
        let daemon = if params.get()?.has_logger() {
            let logger = params.get()?.get_logger()?;
            let (sender, receiver) = futures::channel::mpsc::unbounded();
            spawn_local(send_logs(receiver, logger));
            let span = korio_debug_span!("capture_logs");
            span.capture(&Capture::new(LogMessageCapture::with_exporter(
                sender.clone(),
            )));
            span.capture(&Capture::new(CloseOnEnd::with_exporter(sender)));

            store
                .ping()
                .korio_instrument(span)
                .await
                .map_err(from_error)?;
            let client: nix_daemon::Client = new_client(LocalCapnpServer::without_shutdown(store));
            nix_daemon::Client::new(Box::new(WithDispatch::wrap_current(Box::new(
                WithSpan::wrap_current(client.into_client_hook()),
            )
                as Box<dyn ClientHook>)))
        } else {
            store.ping().await.map_err(from_error)?;
            new_client(LocalCapnpServer::without_shutdown(store))
        };

        result.get().set_daemon(daemon);
        Ok(())
    }
}

#[derive(Clone)]
pub struct LoggedCapnpServer<S> {
    store: S,
}

impl<S> LoggedCapnpServer<S> {
    pub fn new(store: S) -> Self {
        Self { store }
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> has_store_dir::Server for LoggedCapnpServer<S>
where
    S: HasStoreDir + 'static,
{
    async fn store_dir(
        self: Rc<Self>,
        _: has_store_dir::StoreDirParams,
        mut result: has_store_dir::StoreDirResults,
    ) -> capnp::Result<()> {
        result.get().set_store_dir(self.store.store_dir().to_str());
        Ok(())
    }
}

#[forbid(clippy::missing_trait_methods)]
impl<S> logged_nix_daemon::Server for LoggedCapnpServer<S>
where
    S: UnloggedDaemonStore + Clone + 'static,
{
    async fn capture_logs(
        self: Rc<Self>,
        params: logged_nix_daemon::CaptureLogsParams,
        mut result: logged_nix_daemon::CaptureLogsResults,
    ) -> capnp::Result<()> {
        let mut store = self.store.clone();
        let daemon = if params.get()?.has_logger() {
            let logger = params.get()?.get_logger()?;
            let (sender, receiver) = futures::channel::mpsc::unbounded();
            spawn_local(send_logs(receiver, logger));
            let span = korio_debug_span!("capture_logs");
            tracing::trace!(span.id=?span.id(), "Capturing logs");
            span.capture(&Capture::new(LogMessageCapture::with_exporter(
                sender.clone(),
            )));
            span.capture(&Capture::new(CloseOnEnd::with_exporter(sender)));

            store
                .ping()
                .korio_instrument(span.clone())
                .await
                .map_err(from_error)?;
            let client: nix_daemon::Client = new_client(CapnpServer::without_shutdown(store));
            nix_daemon::Client::new(Box::new(WithDispatch::wrap_current(
                Box::new(WithSpan::new(client.into_client_hook(), span))
                    as Box<capnp::capability::DynClientHook>,
            )))
        } else {
            store.ping().await.map_err(from_error)?;
            new_client(CapnpServer::without_shutdown(store))
        };

        result.get().set_daemon(daemon);
        Ok(())
    }
}
