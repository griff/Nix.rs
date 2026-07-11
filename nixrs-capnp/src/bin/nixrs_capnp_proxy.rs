use std::{fs::Permissions, os::unix::fs::PermissionsExt as _, path::PathBuf};

use capnp_rpc::{new_client, new_future_client};
use capnp_rpc_tokio::builder::RpcSystemBuilder;
use capnp_rpc_tokio::serve::{make_client, serve};
use clap::Parser;
use nixrs::daemon::client::DaemonClient;
use nixrs_capnp::from_error;
use nixrs_capnp::nix_daemon::LoggedCapnpServer;
use taniwha_daemon_pool::DaemonClientBuilderExt as _;
use tokio::net::UnixListener;
use tokio::task::LocalSet;
use tracing::error;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

/// Proxy from Cap'n Proto to Nix Daemon protocol.
///
/// This will start a daemon with the Cap'n Proto interfaces and transform and
/// proxy them to a Nix Daemon protocol typically running on a unix socket.
///
/// It can also be run as a single connection variant where it reads and writes
/// cap'n proto on stdin and stdout.
#[derive(Parser, Debug)]
#[command(version)]
struct Args {
    /// Nix Daemon Store to connect to.
    ///
    /// The format of this is the same as for a Nix store but right now only `daemon` and
    /// `unix://` are supported.
    #[arg(short, long, default_value = "daemon")]
    store: String,

    /// Path to unix socket to listen on.
    #[arg(
        short,
        long,
        default_value = "/nix/var/nixrs-capnp/capnp-socket/socket"
    )]
    bind: PathBuf,

    /// Mode to set on socket path specified in `bind`.
    #[arg(short = 'm', long, default_value_t = 0o666)]
    bind_mode: u32,

    /// Don't setup a listener and instead use stdin and stdout to run a single
    /// cap'n proto connection on.
    #[arg(long, default_value_t = false)]
    stdio: bool,
}

#[tokio::main(flavor = "current_thread")]
pub async fn main() {
    // Start logging to console
    let env_filter = EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();
    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::Layer::default().compact())
        .init();

    let args = Args::parse();
    LocalSet::new().run_until(run_main(args)).await
}

async fn shutdown_signal() {
    // Wait for the CTRL+C signal
    tokio::signal::ctrl_c()
        .await
        .expect("failed to install CTRL+C signal handler");
}

async fn run_main(args: Args) {
    let socket = if args.store == "daemon" {
        "/nix/var/nix/daemon-socket/socket".to_string()
    } else if let Some(socket) = args.store.strip_prefix("unix://") {
        socket.into()
    } else {
        panic!("Unknown store '{}'", args.store);
    };

    let client: nixrs_capnp::capnp::nix_daemon_capnp::logged_nix_daemon::Client =
        new_future_client(async move {
            let store = DaemonClient::builder()
                .build_unix_pooled(socket)
                .map_err(from_error)?;

            let rpc_server = LoggedCapnpServer::new(store);
            let client: nixrs_capnp::capnp::nix_daemon_capnp::logged_nix_daemon::Client =
                new_client(rpc_server);
            Ok(client)
        });

    if args.stdio {
        RpcSystemBuilder::new()
            .bootstrap(client)
            .serve_connection(tokio::io::stdin(), tokio::io::stdout())
            .with_graceful_shutdown(shutdown_signal())
            .await;
    } else {
        if let Some(path) = args.bind.parent() {
            let _ = tokio::fs::create_dir_all(path).await;
        }
        let _ = tokio::fs::remove_file(&args.bind).await;
        let listener = UnixListener::bind(&args.bind)
            .map_err(|err| {
                capnp::Error::failed(format!("Could not bind unix socket {:?}: {err}", args.bind))
            })
            .unwrap();
        let perm = Permissions::from_mode(args.bind_mode);
        tokio::fs::set_permissions(&args.bind, perm)
            .await
            .map_err(|err| {
                capnp::Error::failed(format!(
                    "Could not set permissions on unix socket {:?}: {err}",
                    args.bind
                ))
            })
            .unwrap();

        let res = serve(listener, make_client(client))
            .with_graceful_shutdown(shutdown_signal())
            .await;
        if let Err(err) = res {
            error!("Failed to run RPC system: {err:#}");
        }
    }
}
