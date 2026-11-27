#![warn(rust_2018_idioms)]

use std::io;
use taniwha_test_io::Builder;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::{Duration, Instant};

#[tokio::test]
async fn read() {
    let mut mock = Builder::new().read(b"hello ").read(b"world!").build();

    let mut buf = [0; 256];

    let n = mock.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"hello ");

    let n = mock.read(&mut buf).await.expect("read 2");
    assert_eq!(&buf[..n], b"world!");
}

#[tokio::test]
async fn read_error() {
    let error = io::Error::other("cruel");
    let mut mock = Builder::new()
        .read(b"hello ")
        .read_error(error)
        .read(b"world!")
        .build();
    let mut buf = [0; 256];

    let n = mock.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"hello ");

    match mock.read(&mut buf).await {
        Err(error) => {
            assert_eq!(error.kind(), io::ErrorKind::Other);
            assert_eq!("cruel", format!("{error}"));
        }
        Ok(_) => panic!("error not received"),
    }

    let n = mock.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"world!");
}

#[tokio::test]
async fn write() {
    let mut mock = Builder::new().write(b"hello ").write(b"world!").build();

    assert_eq!(6, mock.write(b"hello ").await.expect("write 1"));
    assert_eq!(6, mock.write(b"world!").await.expect("write 2"));
}

#[tokio::test]
#[ignore = "write no longer coalesces"]
async fn write_coalesce() {
    let mut mock = Builder::new().write(b"hello ").write(b"world!").build();

    assert_eq!(12, mock.write(b"hello world!").await.expect("write 1"));
}

#[tokio::test]
async fn write_with_handle() {
    let (mut mock, mut handle) = Builder::new().build_with_handle();
    handle.write(b"hello ");
    handle.write(b"world!");

    assert_eq!(6, mock.write(b"hello ").await.expect("write 1"));
    assert_eq!(6, mock.write(b"world!").await.expect("write 2"));
}

#[tokio::test]
#[ignore = "write no longer coalesces"]
async fn write_with_handle_does_not_coalesce() {
    let (mut mock, mut handle) = Builder::new().build_with_handle();
    handle.write(b"hello ");
    handle.write(b"world!");

    assert_eq!(6, mock.write(b"hello world!").await.expect("write 1"));
    assert_eq!(6, mock.write(b"world!").await.expect("write 2"));
}

#[tokio::test]
async fn read_with_handle() {
    let (mut mock, mut handle) = Builder::new().build_with_handle();
    handle.read(b"hello ");
    handle.read(b"world!");

    let mut buf = vec![0; 6];
    mock.read_exact(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..], b"hello ");
    mock.read_exact(&mut buf).await.expect("read 2");
    assert_eq!(&buf[..], b"world!");
}

#[tokio::test]
async fn write_error() {
    let error = io::Error::other("cruel");
    let mut mock = Builder::new()
        .write(b"hello ")
        .write_error(error)
        .write(b"world!")
        .build();
    assert_eq!(6, mock.write(b"hello ").await.expect("write 1"));

    match mock.write(b"whoa").await {
        Err(error) => {
            assert_eq!(error.kind(), io::ErrorKind::Other);
            assert_eq!("cruel", format!("{error}"));
        }
        Ok(_) => panic!("error not received"),
    }

    assert_eq!(6, mock.write(b"world!").await.expect("write 2"));
}

#[tokio::test]
#[should_panic]
async fn mock_panics_read_data_left() {
    Builder::new().read(b"read").build();
}

#[tokio::test]
#[should_panic]
async fn mock_panics_write_data_left() {
    Builder::new().write(b"write").build();
}

#[tokio::test(start_paused = true)]
async fn wait() {
    const FIRST_WAIT: Duration = Duration::from_secs(1);

    let mut mock = Builder::new()
        .wait(FIRST_WAIT)
        .read(b"hello ")
        .read(b"world!")
        .build();

    let mut buf = [0; 256];

    let start = Instant::now(); // record the time the read call takes
    //
    let n = mock.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"hello ");
    println!("time elapsed after first read {:?}", start.elapsed());

    let n = mock.read(&mut buf).await.expect("read 2");
    assert_eq!(&buf[..n], b"world!");
    println!("time elapsed after second read {:?}", start.elapsed());

    // make sure the .wait() instruction worked
    assert!(
        start.elapsed() >= FIRST_WAIT,
        "consuming the whole mock only took {}ms",
        start.elapsed().as_millis()
    );
}

#[tokio::test(start_paused = true)]
async fn multiple_wait() {
    const FIRST_WAIT: Duration = Duration::from_secs(1);
    const SECOND_WAIT: Duration = Duration::from_secs(1);

    let mut mock = Builder::new()
        .wait(FIRST_WAIT)
        .read(b"hello ")
        .wait(SECOND_WAIT)
        .read(b"world!")
        .build();

    let mut buf = [0; 256];

    let start = Instant::now(); // record the time it takes to consume the mock

    let n = mock.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"hello ");
    println!("time elapsed after first read {:?}", start.elapsed());

    // make sure the first .wait() instruction worked
    assert!(
        start.elapsed() >= FIRST_WAIT,
        "consuming the whole mock only took {}ms",
        start.elapsed().as_millis()
    );

    let n = mock.read(&mut buf).await.expect("read 2");
    assert_eq!(&buf[..n], b"world!");
    println!("time elapsed after second read {:?}", start.elapsed());

    // make sure the .wait() instruction worked
    assert!(
        start.elapsed() >= FIRST_WAIT + SECOND_WAIT,
        "consuming the whole mock only took {}ms",
        start.elapsed().as_millis()
    );
}

async fn poll_pending<F>(fut: F) -> Result<(), F::Output>
where
    F: std::future::IntoFuture,
{
    use std::future::{Future as _, poll_fn};
    use std::task::Poll;

    let mut pinned = std::pin::pin!(fut.into_future());
    poll_fn(|cx| match pinned.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(Ok(())),
        Poll::Ready(res) => Poll::Ready(Err(res)),
    })
    .await
}

#[tokio::test]
async fn read_waits_for_write() {
    let mock = Builder::new()
        .read(b"hello ")
        .write(b"hello ")
        .read(b"world!")
        .write(b"world!")
        .build();

    let (mut reader, mut writer) = tokio::io::split(mock);
    let mut buf = [0; 256];

    let n = reader.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"hello ");

    let mut read_fut = std::pin::pin!(reader.read(&mut buf));
    poll_pending(read_fut.as_mut()).await.expect("read 2");

    tokio::select! {
        res = read_fut.as_mut() => {
            panic!("Read finished before write {res:?}");
        },
        res = writer.write(b"hello ") => {
            match res {
                Ok(wrote) => assert_eq!(6, wrote),
                Err(err) => panic!("write 1 {err:?}"),
            }
        }
    }
    let n = read_fut.await.expect("read 2");
    assert_eq!(&buf[..n], b"world!");
    assert_eq!(6, writer.write(b"world!").await.expect("write 2"));
}

#[tokio::test]
//#[ignore = "this deadlocks"]
async fn read_deadlocks_when_wait_after_write() {
    let mock = Builder::new()
        .write(b"hello ")
        .wait(Duration::from_secs(1))
        .read(b"world!")
        .build();

    let (mut reader, mut writer) = tokio::io::split(mock);

    let read_fut = tokio::spawn(async move {
        let mut buf = [0; 256];
        eprintln!("Before read 1");
        let n = reader.read(&mut buf).await.expect("read 1");
        eprintln!("After read1");
        buf[..n].to_vec()
    });

    // Yield to give spawned reader a chance to run and wait
    tokio::task::yield_now().await;

    eprintln!("Before write 1");
    assert_eq!(6, writer.write(b"hello ").await.expect("write 1"));
    eprintln!("After write 1");

    eprintln!("Before read 2");
    let buf = read_fut.await.expect("read 2");
    assert_eq!(buf, b"world!");
    eprintln!("After read 2");
}

#[tokio::test]
#[ignore = "actions are now strictly ordered"]
async fn write_ignores_read_actions() {
    let mock = Builder::new()
        .read(b"hello ")
        .write(b"hello ")
        .read(b"world!")
        .write(b"world!")
        .build();

    let (mut reader, mut writer) = tokio::io::split(mock);
    let mut buf = [0; 256];

    assert_eq!(6, writer.write(b"hello ").await.expect("write 1"));
    assert_eq!(6, writer.write(b"world!").await.expect("write 2"));

    let n = reader.read(&mut buf).await.expect("read 1");
    assert_eq!(&buf[..n], b"hello ");

    let n = reader.read(&mut buf).await.expect("read 2");
    assert_eq!(&buf[..n], b"world!");
}
