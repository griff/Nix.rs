use std::path::Path;

use capnp_rpc::{RpcSystem, new_client, new_future_client};
use capnp_rpc_tokio::builder::RpcSystemExt as _;
use capnp_rpc_tokio::client::ClientBuilder;
use clap::Parser;
use korio_subscriber::util::SubscriberInitExt as _;
use nixrs::daemon::client::DaemonClient;
use nixrs::daemon::{DaemonError, DaemonResult, server};
use nixrs_capnp::capnp::nix_daemon_capnp::logged_nix_daemon;
use nixrs_capnp::nix_daemon::{LoggedCapnpServer, LoggedCapnpStore};
use nixrs_capnp::{DEFAULT_BUF_SIZE, from_error};
use taniwha_daemon_pool::DaemonClientBuilderExt as _;
use taniwha_daemon_unlogged::server::CaptureDaemonStore;
use tokio::io::{AsyncRead, AsyncWrite, duplex, split};
use tokio::task::LocalSet;
use tokio::try_join;
use tracing::info;
use tracing_subscriber::layer::SubscriberExt;

async fn make_server<S>(client_stream: S) -> DaemonResult<()>
where
    S: AsyncRead + AsyncWrite + 'static,
{
    let (reader, writer) = split(client_stream);
    let client = ClientBuilder::default()
        .connect_io::<logged_nix_daemon::Client, _, _>(reader, writer)
        .await
        .map_err(DaemonError::custom)?
        .into_client();

    let store = LoggedCapnpStore::load(client)
        .await
        .map_err(DaemonError::custom)?;
    let store = CaptureDaemonStore::force_capture(store);
    let b = server::Builder::new();
    info!("RPC client starting");
    let res = b
        .local_serve_connection(tokio::io::stdin(), tokio::io::stdout(), store)
        .await;
    info!("RPC client done {res:?}");
    res
}

async fn make_client<S, P>(server_stream: S, socket: P) -> DaemonResult<()>
where
    S: AsyncRead + AsyncWrite + 'static,
    P: AsRef<Path> + Send + 'static,
{
    let client: logged_nix_daemon::Client = new_future_client(async move {
        let store = DaemonClient::builder()
            .build_unix_pooled(socket)
            .map_err(from_error)?;

        let rpc_server = LoggedCapnpServer::new(store);
        let client: logged_nix_daemon::Client = new_client(rpc_server);
        Ok(client)
    });
    info!("RPC server starting");
    let (reader, writer) = split(server_stream);
    let res = RpcSystem::builder()
        .bootstrap(client)
        .serve_connection(reader, writer)
        .await
        .map_err(DaemonError::custom);
    info!("RPC server done {res:?}");
    res
}

pub fn init_logging(verbosity: Option<tracing::Level>) {
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::util::SubscriberInitExt as _;

    let layered = tracing_subscriber::fmt::layer()
        .with_file(false)
        .with_line_number(false)
        .with_writer(std::io::stderr);

    let layered = layered.with_filter({
        let b = tracing_subscriber::EnvFilter::builder()
            .with_default_directive(tracing_subscriber::filter::LevelFilter::INFO.into())
            .from_env()
            .expect("invalid RUST_LOG");
        if let Some(level) = verbosity {
            b.add_directive(level.into())
        } else {
            b
        }
    });

    tracing_subscriber::registry().with(layered).init();
    korio_capture::default_capture_dispatch().init();
}

async fn run_main() -> DaemonResult<()> {
    let (client_stream, server_stream) = duplex(DEFAULT_BUF_SIZE);

    let server_fut = make_server(client_stream);

    //let (server_fut, _server_disconnect) = make_server(client_stream);
    let socket = std::env::var_os("NIXRS_SOCKET").unwrap();
    let client_fut = make_client(server_stream, socket);
    try_join!(client_fut, server_fut)?;
    Ok(())
}

#[derive(Debug, Parser)]
#[command(version)]
struct Args {
    #[clap(flatten)]
    verbosity: clap_verbosity_flag::Verbosity<clap_verbosity_flag::InfoLevel>,
}

#[tokio::main(flavor = "current_thread")]
pub async fn main() {
    let args = Args::parse();
    init_logging(
        args.verbosity
            .is_present()
            .then_some(())
            .and_then(|_| args.verbosity.tracing_level()),
    );
    info!("Running test");
    let local = LocalSet::new();
    local.run_until(run_main()).await.unwrap();
}
