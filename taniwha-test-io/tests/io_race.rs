#![warn(rust_2018_idioms)]

//! Reproduces the TOCTOU race in `Mock::poll_read` when a `wait` expires
//! between the `read()` call and the following `remaining_wait()` call.

use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::task::{Context, Waker};
use std::thread;
use taniwha_test_io::Builder;
use tokio::io::AsyncReadExt;
use tokio::runtime;
use tokio::time::{self, Duration};

/// Number of `wait` + `read` pairs, each of which is one chance to hit the race.
const ATTEMPTS: usize = 100_000;

/// Real (not tokio) time without a completed read before we call it hung.
const HANG_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// `poll_read` looks at the clock twice: once in `read()`, which arms the wait,
/// and again in `remaining_wait()`. If the wait expires in between, the `Wait`
/// action is popped, `remaining_wait()` returns `None`, and the reader parks its
/// waker in `read_wait` although the next action is a `Read`. Nothing ever
/// wakes it.
///
/// Preemption for longer than the wait is too rare to rely on, so the clock is
/// paused and a second thread keeps advancing it by the length of the wait. An
/// advance that lands between the two clock reads has the same effect as the
/// preemption.
#[test]
fn read_does_not_hang_when_wait_expires_early() {
    const WAIT: Duration = Duration::from_millis(1);

    let rt = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let advancer = thread::spawn({
        let handle = rt.handle().clone();
        let stop = stop.clone();
        move || {
            let _guard = handle.enter();
            let mut cx = Context::from_waker(Waker::noop());

            while !stop.load(Ordering::Relaxed) {
                // The first poll moves the clock. The rest of the future only
                // yields, so it can be dropped.
                let _ = pin!(time::advance(WAIT)).poll(&mut cx);
            }
        }
    });

    // The reader gets its own thread so that a hang fails the test instead of
    // blocking it forever. A tokio timeout can't be used for this, as the
    // advancer would make it expire at an arbitrary moment.
    let (progress_tx, progress_rx) = mpsc::channel();
    let reader = thread::spawn(move || {
        let mut builder = Builder::new();
        for _ in 0..ATTEMPTS {
            builder = builder.wait(WAIT).read(b"x");
        }
        let mut mock = builder.build();

        rt.block_on(async {
            let mut buf = [0; 1];
            for i in 0..ATTEMPTS {
                mock.read_exact(&mut buf).await.expect("read");
                progress_tx.send(i).unwrap();
            }
        });
    });

    let mut completed = 0;
    let result = loop {
        match progress_rx.recv_timeout(HANG_TIMEOUT) {
            Ok(_) => completed += 1,
            Err(err) => break err,
        }
    };

    stop.store(true, Ordering::Relaxed);
    advancer.join().unwrap();

    // On a hang the reader thread is deliberately leaked.
    assert!(
        result != mpsc::RecvTimeoutError::Timeout,
        "read {} of {ATTEMPTS} hung: its waker was never woken",
        completed + 1
    );
    reader.join().unwrap();
    assert_eq!(completed, ATTEMPTS);
}
