#![recursion_limit = "256"]

use capnp_convert::{ReadInto as _, SetFrom as _};
use capnp_rpc::new_client;
use clap::Parser;
use korio_subscriber::{layer::SubscriberExt as _, util::SubscriberInitExt as _};
use nixrs::{
    daemon::{KeyedBuildResults, client::DaemonClientBuilder},
    derivation::OutputName,
    derived_path::{DerivedPath, OutputSpec, SingleDerivedPath},
    store_path::{FullStorePath, HasStoreDir},
};
use nixrs_capnp::{
    capnp::{nix_daemon_capnp::nix_daemon, nixrs_capnp::store_path_store},
    nix_daemon::CapnpServer,
    nixrs::{DaemonStorePathStore, RemoteStorePath},
};
use taniwha_daemon_pool::DaemonClientBuilderExt as _;
use tokio::{process::Command, task::LocalSet};
use tracing::{Level, info, level_filters::LevelFilter};
use tracing_subscriber::{
    EnvFilter, Layer, layer::SubscriberExt as _, util::SubscriberInitExt as _,
};

use crate::error::ThoplyResult;

pub(crate) mod error;

#[derive(Parser, Debug)]
#[command(version)]
struct Args {
    #[arg(help = "The store path to build")]
    drv_path: FullStorePath,
    #[clap(flatten)]
    verbosity: clap_verbosity_flag::Verbosity<clap_verbosity_flag::InfoLevel>,
}

pub fn init_logging(verbosity: Option<Level>) {
    let filter = tracing_subscriber::filter::Targets::new()
    //.with_target("nixrs", Level::TRACE)
    //.with_target("nixrs::archive", Level::INFO)
    //.with_target("nixrs::io", Level::INFO)
    //.with_target("nixrs::daemon::se", Level::INFO)
    //.with_target("nixrs::daemon::de", Level::INFO)
    .with_target("nixrs::daemon::wire::framed", Level::INFO)
    //.with_target("nixrs_archive", Level::INFO)
    //.with_target("nixrs_ssh_store", Level::TRACE)
    ;
    let layered = tracing_subscriber::fmt::layer()
        .with_file(false)
        .with_line_number(false)
        .with_ansi(clicolors_control::colors_enabled())
        .with_writer(std::io::stderr);

    let layered = layered
        .with_filter({
            let b = EnvFilter::builder()
                .with_default_directive(LevelFilter::INFO.into())
                .from_env()
                .expect("invalid RUST_LOG");
            if let Some(level) = verbosity {
                b.add_directive(level.into())
            } else {
                b
            }
        })
        .with_filter(filter);

    tracing_subscriber::registry().with(layered).init();

    korio_subscriber::Registry::default()
        .with(korio_format_koriosj::setup_output(tokio::io::stdout()))
        .init();
}

#[snafu::report]
#[tokio::main(flavor = "current_thread")]
pub async fn main() -> ThoplyResult<()> {
    let args = Args::parse();
    init_logging(
        args.verbosity
            .is_present()
            .then_some(())
            .and_then(|_| args.verbosity.tracing_level()),
    );
    let fut = run_main(args);
    LocalSet::new().run_until(fut).await
}

async fn run_main(args: Args) -> ThoplyResult<()> {
    let local_store = DaemonClientBuilder::new().build_daemon_pooled().await?;
    let local_store: nix_daemon::Client = new_client(CapnpServer::new(local_store));
    let local_path_access: store_path_store::Client =
        new_client(DaemonStorePathStore::new(local_store));

    let mut cmd = Command::new("ssh");
    cmd.arg("nix-ssh-ng@el.maven-group.org")
        .args([
            "-i",
            "~/Library/Application Support/org.maven-group.nix-builder-ui/id_ed25519",
        ])
        .args(["nix-daemon", "--stdio"]);
    let store = DaemonClientBuilder::new().build_process_pooled(cmd)?;
    let store: nix_daemon::Client = new_client(CapnpServer::new(store));
    let path_access: store_path_store::Client =
        new_client(DaemonStorePathStore::new(store.clone()));

    let mut req = local_path_access.lookup_request();
    req.get()
        .init_params()
        .init_by_store_path()
        .set_from(&args.drv_path)?;
    let lookup_response = req.send().promise.await?;
    if !lookup_response.get()?.has_path() {
        eprintln!("No such store path {}", args.drv_path);
        return Ok(());
    }
    let remote_store_path: RemoteStorePath = lookup_response.get()?.get_path()?.read_into()?;
    let output_name = "out".parse::<OutputName>()?;
    eprintln!("Realizing {}", remote_store_path.store_path);
    info!("Realizing {}", remote_store_path.store_path);

    // Copy derivation closure to store
    let mut a_req = path_access.add_request();
    a_req.get().init_path().set_from(&remote_store_path)?;
    a_req.send().promise.await?;

    // Call buildPathsWithResults
    eprintln!("Building {}", remote_store_path.store_path);
    info!("Building {}", remote_store_path.store_path);

    let drv = DerivedPath::Built {
        drv_path: SingleDerivedPath::Opaque((*remote_store_path.store_path).clone()),
        outputs: OutputSpec::single(output_name),
    };
    let mut req = store.build_paths_with_results_request();
    let b = req.get();
    b.init_drvs(1).get(0).set_from(&drv)?;
    let res = req.send().promise.await?;

    eprintln!("Getting build result for {}", remote_store_path.store_path);
    info!("Getting build result for {}", remote_store_path.store_path);
    let build_results: KeyedBuildResults = res.get()?.get_results()?.read_into()?;

    for result in build_results {
        eprintln!(
            "{} {:?}",
            args.drv_path.store_dir().display(&result.path),
            result.result
        );
    }

    Ok(())
}
