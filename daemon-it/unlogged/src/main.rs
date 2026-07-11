use clap::Parser;
use nixrs::daemon::client::DaemonClient;
use nixrs::daemon::server;
use taniwha_daemon_unlogged::client::DaemonClientBuilderExt as _;
use taniwha_daemon_unlogged::server::CaptureDaemonStore;
use tracing::info;
use tracing_subscriber::layer::SubscriberExt as _;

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

    let socket = std::env::var_os("NIXRS_SOCKET").unwrap();
    let store = DaemonClient::builder()
        .build_unix_unlogged(socket)
        .await
        .unwrap();
    let store = CaptureDaemonStore::force_capture(store);

    server::Builder::new()
        .serve_connection(tokio::io::stdin(), tokio::io::stdout(), store)
        .await
        .unwrap();
}
