#![warn(rust_2018_idioms)]

//! Known bugs in `Mock`. Each test asserts the expected behavior, so it fails
//! until the bug is fixed. Run them with `cargo test --test io_bugs -- --ignored`.
//!
//! Time is paused, so a `timeout` expires as soon as nothing else can make
//! progress. That turns a deadlock into an immediate and deterministic failure.

use std::io;
use taniwha_test_io::Builder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::yield_now;
use tokio::time::{Duration, timeout};

const DEADLOCK: Duration = Duration::from_secs(60);

#[tokio::test(start_paused = true)]
//#[ignore = "poll_write returns Pending without registering a waker"]
async fn blocked_write_is_woken() {
    let mock = Builder::new()
        .read(b"a")
        .wait(Duration::from_secs(1))
        .write(b"b")
        .build();
    let (mut reader, mut writer) = tokio::io::split(mock);

    let write = tokio::spawn(async move { writer.write(b"b").await });
    yield_now().await;

    let mut buf = [0; 8];
    assert_eq!(1, reader.read(&mut buf).await.expect("read"));

    // Drive the wait from the read side.
    let _ = timeout(Duration::from_secs(2), reader.read(&mut buf)).await;

    let n = timeout(DEADLOCK, write).await.expect("write hung");

    assert_eq!(1, n.unwrap().expect("write"));
}

#[tokio::test(start_paused = true)]
//#[ignore = "reader and writer share one Sleep, which keeps only one waker"]
async fn reader_and_writer_can_both_wait() {
    let mock = Builder::new()
        .wait(Duration::from_secs(1))
        .read(b"a")
        .write(b"b")
        .build();
    let (mut reader, mut writer) = tokio::io::split(mock);

    let read = tokio::spawn(async move {
        let mut buf = [0; 8];
        reader.read(&mut buf).await
    });
    yield_now().await;
    let write = tokio::spawn(async move { writer.write(b"b").await });
    yield_now().await;

    let n = timeout(DEADLOCK, read).await.expect("read hung");
    assert_eq!(1, n.unwrap().expect("read"));
    assert_eq!(1, write.await.unwrap().expect("write"));
}

#[tokio::test(start_paused = true)]
//#[ignore = "poll_write replaces the reader's waker on the handle channel"]
async fn write_does_not_steal_reader_waker() {
    let (mock, mut handle) = Builder::new().build_with_handle();
    let (mut reader, mut writer) = tokio::io::split(mock);

    let read = tokio::spawn(async move {
        let mut buf = [0; 8];
        reader.read(&mut buf).await
    });
    yield_now().await;

    // Whatever this returns, it must not affect the pending read.
    let _ = timeout(Duration::from_secs(1), writer.write(b"x")).await;
    handle.read(b"hi");

    let n = timeout(DEADLOCK, read).await.expect("read hung");
    assert_eq!(2, n.unwrap().expect("read"));
}

#[tokio::test(start_paused = true)]
//#[ignore = "poll_read replaces the writer's waker on the handle channel"]
async fn read_does_not_steal_writer_waker() {
    let (mock, mut handle) = Builder::new().read(b"a").build_with_handle();
    let (mut reader, mut writer) = tokio::io::split(mock);
    let mut buf = [0; 8];
    assert_eq!(1, reader.read(&mut buf).await.expect("read"));

    let write = tokio::spawn(async move { writer.write(b"b").await });
    yield_now().await;
    let read = tokio::spawn(async move { reader.read(&mut buf).await });
    yield_now().await;

    handle.write(b"b");

    let n = timeout(DEADLOCK, write).await.expect("write hung");
    assert_eq!(1, n.unwrap().expect("write"));
    read.abort();
}

#[tokio::test(start_paused = true)]
//#[ignore = "an empty write never completes"]
async fn empty_write_completes() {
    let mut mock = Builder::new().write(b"a").build();

    let n = timeout(DEADLOCK, mock.write(b""))
        .await
        .expect("write hung");
    assert_eq!(0, n.expect("write"));

    assert_eq!(1, mock.write(b"a").await.expect("write"));
}

#[tokio::test(start_paused = true)]
//#[ignore = "an empty read waits for the handle"]
async fn empty_read_completes() {
    let (mut mock, _handle) = Builder::new().read(b"a").build_with_handle();

    let n = timeout(DEADLOCK, mock.read(&mut []))
        .await
        .expect("read hung");
    assert_eq!(0, n.expect("read"));

    let mut buf = [0; 8];
    assert_eq!(1, mock.read(&mut buf).await.expect("read"));
}

#[tokio::test]
//#[ignore = "panics if the Builder is still alive"]
async fn read_error_with_live_builder() {
    let mut mock = Builder::new().read_error(io::Error::other("cruel")).build();

    let mut buf = [0; 8];
    let err = mock.read(&mut buf).await.expect_err("scripted error");
    assert_eq!("cruel", err.to_string());
}

#[tokio::test]
//#[ignore = "panics if the Builder is still alive"]
async fn write_error_with_live_builder() {
    let mut mock = Builder::new()
        .write_error(io::Error::other("cruel"))
        .build();

    let err = mock.write(b"x").await.expect_err("scripted error");
    assert_eq!("cruel", err.to_string());
}

#[test]
//#[ignore = "drop does not check for unused errors"]
#[should_panic]
fn mock_panics_read_error_left() {
    Builder::new().read_error(io::Error::other("cruel")).build();
}

#[test]
//#[ignore = "drop does not check for unused errors"]
#[should_panic]
fn mock_panics_write_error_left() {
    Builder::new()
        .write_error(io::Error::other("cruel"))
        .build();
}

#[test]
//#[ignore = "drop does not check actions still in the handle channel"]
#[should_panic]
fn mock_panics_handle_data_left() {
    let (mock, mut handle) = Builder::new().build_with_handle();
    handle.read(b"read");
    drop(mock);
}
