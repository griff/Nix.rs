use std::io::Cursor;

use bytes::Bytes;
use futures_util::stream::iter;
use futures_util::{FutureExt as _, StreamExt as _, TryFutureExt as _, TryStreamExt as _};
use nixrs::daemon::client::DaemonClient;
use nixrs::daemon::de::NixReader;
use nixrs::daemon::ser::NixWriter;
use nixrs::daemon::wire::{
    FramedReader, FramedWriter, parse_add_multiple_to_store, write_add_multiple_to_store_stream,
};
use nixrs::daemon::{
    AddToStoreItem, DaemonError, DaemonStore as _, ProtocolVersion, ValidPathInfo, server,
};
use nixrs::io::BytesReader;
use nixrs::test::archive::{test_data, write_nar};
use nixrs::test::daemon::{MockReporter, MockStore};
use tokio::io::{AsyncReadExt, DuplexStream, ReadHalf, WriteHalf, duplex, simplex, split};
use tokio::try_join;
use tracing::level_filters::LevelFilter;
use tracing::{Level, info, trace};
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{EnvFilter, Layer as _};

async fn run_client<T, F, E>(test: T, client_s: DuplexStream) -> Result<(), E>
where
    T: FnOnce(DaemonClient<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>) -> F + Send,
    F: Future<Output = Result<DaemonClient<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>, E>>
        + Send,
    E: From<DaemonError>,
{
    let (client_reader, client_writer) = split(client_s);
    let result = DaemonClient::builder().connect(client_reader, client_writer);
    let mut r = std::pin::pin!(result);
    trace!("Client handshake");
    let _logs: Vec<_> = r.by_ref().collect().await;
    let client = r.await?;
    trace!("Client Sending requests");
    let mut client = (test)(client).await?;
    trace!("Client done");
    client.shutdown().await?;
    trace!("Client closed");
    Ok(())
}

pub async fn run_store_test_version<R, T, F, E>(
    mock: MockStore<R>,
    version: ProtocolVersion,
    test: T,
) -> Result<(), E>
where
    R: MockReporter + Send + 'static,
    T: FnOnce(DaemonClient<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>) -> F + Send,
    F: Future<Output = Result<DaemonClient<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>, E>>
        + Send,
    E: From<DaemonError>,
{
    let (client_s, server_s) = duplex(10_000);
    let (server_reader, server_writer) = split(server_s);
    let mut b = server::Builder::new();
    let server = b
        .set_max_version(version)
        .serve_connection(server_reader, server_writer, mock)
        .map_err(From::from)
        .boxed();
    let client = run_client(test, client_s).boxed();
    try_join!(client, server).map(|_| ())
}

pub async fn run_store_test<R, T, F, E>(mock: MockStore<R>, test: T) -> Result<(), E>
where
    R: MockReporter + Send + 'static,
    T: FnOnce(DaemonClient<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>) -> F + Send,
    F: Future<Output = Result<DaemonClient<ReadHalf<DuplexStream>, WriteHalf<DuplexStream>>, E>>
        + Send,
    E: From<DaemonError>,
{
    run_store_test_version(mock, ProtocolVersion::default(), test).await
}

async fn read_write(infos: Vec<(ValidPathInfo, test_data::TestNarEvents)>) {
    let infos_content: Vec<_> = infos
        .iter()
        .map(|(info, events)| {
            let content = write_nar(events.iter());
            (info.clone(), content)
        })
        .collect();
    let infos_stream = iter(infos_content.clone().into_iter().map(|(info, content)| {
        Ok(AddToStoreItem {
            info: info.clone(),
            reader: Cursor::new(content.clone()),
        })
    }));

    let (reader, writer) = simplex(100_000_000);
    //let writer = NixWriter::new(writer);
    let writer = FramedWriter::new(writer);
    let writer = NixWriter::new(writer);
    let write_fut = write_add_multiple_to_store_stream(writer, infos_stream);
    let read_fut = async move {
        let reader = BytesReader::builder()
            .set_reserved_buf_size(100_000_000)
            .build(reader);
        //let reader = NixReader::builder().build(reader);
        let reader = FramedReader::new(reader);
        let reader = NixReader::builder().build(reader);
        let actual = parse_add_multiple_to_store(reader)
            .await?
            .and_then(|mut info| async move {
                let mut content = Vec::with_capacity(1000);
                info.reader.read_to_end(&mut content).await?;
                Ok((info.info, Bytes::from(content)))
            })
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(infos_content, actual);
        Ok(())
    };
    try_join!(write_fut, read_fut).unwrap();
}

pub fn init_logging(verbosity: Option<Level>) {
    let layered = tracing_subscriber::fmt::layer()
        .with_file(false)
        .with_line_number(false)
        .with_ansi(clicolors_control::colors_enabled())
        .with_writer(std::io::stderr);

    let layered = layered.with_filter({
        let b = EnvFilter::builder()
            .with_default_directive(LevelFilter::INFO.into())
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

#[tokio::main]
async fn main() {
    init_logging(None);
    info!("Running teest");

    let infos = serde_json::from_reader(
        std::fs::File::open("../../nixrs/test-data/AddMultipleToStoreArgs-timeout.json").unwrap(),
    )
    .unwrap();
    read_write(infos).await;
    /*
    add_multiple_to_store(
        false,
        false,
        infos,
        Ok(()),
        Ok(())
    ).await;
    */
}
