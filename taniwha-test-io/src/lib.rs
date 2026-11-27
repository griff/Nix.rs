//! A mock type implementing [`AsyncRead`] and [`AsyncWrite`].
//!
//!
//! # Overview
//!
//! Provides a type that implements [`AsyncRead`] + [`AsyncWrite`] that can be configured
//! to handle an arbitrary sequence of read and write operations. This is useful
//! for writing unit tests for networking services as using an actual network
//! type is fairly non deterministic.
//!
//! # Usage
//!
//! Attempting to write data that the mock isn't expecting will result in a
//! panic.
//!
//! [`AsyncRead`]: tokio::io::AsyncRead
//! [`AsyncWrite`]: tokio::io::AsyncWrite

use futures_util::task::AtomicWaker;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc;
use tokio::time::{self, Duration, Sleep};

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{self, Poll, Wake, Waker, ready};
use std::{cmp, io};

/// An I/O object that follows a predefined script.
///
/// This value is created by `Builder` and implements `AsyncRead` + `AsyncWrite`. It
/// follows the scenario described by the builder and panics otherwise.
#[derive(Debug)]
pub struct Mock {
    inner: Inner,
}

/// A handle to send additional actions to the related `Mock`.
#[derive(Debug)]
pub struct Handle {
    tx: mpsc::UnboundedSender<Action>,
}

/// Builds `Mock` instances.
#[derive(Debug, Default)]
pub struct Builder {
    // Sequence of actions for the Mock to take
    actions: VecDeque<Action>,
    name: String,
}

enum DataAction {
    Data(Vec<u8>),
    Pending(usize),
    Error(io::Error),
}

enum CurrentAction {
    Read(DataAction),
    Write(DataAction),
    Wait { sleep: Pin<Box<Sleep>> },
}

#[derive(Debug)]
enum Action {
    Read(Vec<u8>),
    ReadError(io::Error),
    BlockRead(usize),
    Write(Vec<u8>),
    WriteError(io::Error),
    BlockWrite(usize),
    Wait(Duration),
}

#[derive(Default)]
struct DualWaker {
    read: AtomicWaker,
    write: AtomicWaker,
}

struct Inner {
    actions: VecDeque<Action>,
    current: Option<CurrentAction>,
    wakers: Arc<DualWaker>,
    rx: mpsc::UnboundedReceiver<Action>,
    name: String,
}

// ===== impl Builder =====

impl Builder {
    /// Return a new, empty `Builder`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sequence a `read` operation.
    ///
    /// The next operation in the mock's script will be to expect a `read` call
    /// and return `buf`.
    pub fn read(mut self, buf: &[u8]) -> Self {
        self.actions.push_back(Action::Read(buf.into()));
        self
    }

    /// Sequence a `read` operation that produces an error.
    ///
    /// The next operation in the mock's script will be to expect a `read` call
    /// and return `error`.
    pub fn read_error(mut self, error: io::Error) -> Self {
        self.actions.push_back(Action::ReadError(error));
        self
    }

    /// Sequence a `read` operation that blocks `count` times.
    ///
    /// The next operation in the mock's script will be to expect a `read` call
    /// and return `Poll::Pending`.
    pub fn block_read(mut self, count: usize) -> Self {
        self.actions.push_back(Action::BlockRead(count));
        self
    }

    /// Sequence a `write` operation.
    ///
    /// The next operation in the mock's script will be to expect a `write`
    /// call.
    pub fn write(mut self, buf: &[u8]) -> Self {
        self.actions.push_back(Action::Write(buf.into()));
        self
    }

    /// Sequence a `write` operation that produces an error.
    ///
    /// The next operation in the mock's script will be to expect a `write`
    /// call that provides `error`.
    pub fn write_error(mut self, error: io::Error) -> Self {
        self.actions.push_back(Action::WriteError(error));
        self
    }

    /// Sequence a `write` operation that blocks `count` times.
    ///
    /// The next operation in the mock's script will be to expect a `write` call
    /// and return `Poll::Pending`.
    pub fn block_write(mut self, count: usize) -> Self {
        self.actions.push_back(Action::BlockWrite(count));
        self
    }

    /// Sequence a wait.
    ///
    /// The next operation in the mock's script will be to wait without doing so
    /// for `duration` amount of time.
    pub fn wait(mut self, duration: Duration) -> Self {
        assert!(duration >= Duration::from_millis(1));
        self.actions.push_back(Action::Wait(duration));
        self
    }

    /// Set name of the mock IO object to include in panic messages and debug output
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// Build a `Mock` value according to the defined script.
    pub fn build(self) -> Mock {
        let (mock, _) = self.build_with_handle();
        mock
    }

    /// Build a `Mock` value paired with a handle
    pub fn build_with_handle(self) -> (Mock, Handle) {
        let (inner, handle) = Inner::new(self.actions, self.name);

        let mock = Mock { inner };

        (mock, handle)
    }
}

// ===== impl Handle =====

impl Handle {
    /// Sequence a `read` operation.
    ///
    /// The next operation in the mock's script will be to expect a `read` call
    /// and return `buf`.
    pub fn read(&mut self, buf: &[u8]) -> &mut Self {
        self.tx.send(Action::Read(buf.into())).unwrap();
        self
    }

    /// Sequence a `read` operation error.
    ///
    /// The next operation in the mock's script will be to expect a `read` call
    /// and return `error`.
    pub fn read_error(&mut self, error: io::Error) -> &mut Self {
        self.tx.send(Action::ReadError(error)).unwrap();
        self
    }

    /// Sequence a `read` operation that blocks `count` times.
    ///
    /// The next operation in the mock's script will be to expect a `read` call
    /// and return `Poll::Pending`.
    pub fn block_read(&mut self, count: usize) -> &mut Self {
        self.tx.send(Action::BlockRead(count)).unwrap();
        self
    }

    /// Sequence a `write` operation.
    ///
    /// The next operation in the mock's script will be to expect a `write`
    /// call.
    pub fn write(&mut self, buf: &[u8]) -> &mut Self {
        self.tx.send(Action::Write(buf.into())).unwrap();
        self
    }

    /// Sequence a `write` operation error.
    ///
    /// The next operation in the mock's script will be to expect a `write`
    /// call error.
    pub fn write_error(&mut self, error: io::Error) -> &mut Self {
        self.tx.send(Action::WriteError(error)).unwrap();
        self
    }

    /// Sequence a `write` operation that blocks `count` times.
    ///
    /// The next operation in the mock's script will be to expect a `write` call
    /// and return `Poll::Pending`.
    pub fn block_write(&mut self, count: usize) -> &mut Self {
        self.tx.send(Action::BlockWrite(count)).unwrap();
        self
    }

    /// Sequence a wait.
    ///
    /// The next operation in the mock's script will be to wait without doing so
    /// for `duration` amount of time.
    pub fn wait(&mut self, duration: Duration) -> &mut Self {
        assert!(duration >= Duration::from_millis(1));
        self.tx.send(Action::Wait(duration)).unwrap();
        self
    }
}

// ===== impl Inner =====

impl Inner {
    fn new(actions: VecDeque<Action>, name: String) -> (Inner, Handle) {
        let (tx, rx) = mpsc::unbounded_channel();

        let wakers = Arc::new(DualWaker::default());
        let inner = Inner {
            actions,
            current: None,
            wakers,
            rx,
            name,
        };

        let handle = Handle { tx };

        (inner, handle)
    }

    fn len(&self) -> usize {
        self.actions.len() + self.rx.len()
    }

    fn is_empty(&self) -> bool {
        self.actions.is_empty() && self.rx.is_empty()
    }

    fn poll_action(&mut self, cx: &mut task::Context<'_>) -> Poll<Option<Action>> {
        if let Some(action) = self.actions.pop_front() {
            Poll::Ready(Some(action))
        } else {
            Pin::new(&mut self.rx).poll_recv(cx)
        }
    }

    fn poll_current_action(&mut self, cx: &mut task::Context<'_>) -> Poll<Option<CurrentAction>> {
        if let Some(current) = self.current.take() {
            return Poll::Ready(Some(current));
        }
        let Some(action) = ready!(self.poll_action(cx)) else {
            return Poll::Ready(None);
        };
        let current = match action {
            Action::Read(items) => CurrentAction::Read(DataAction::Data(items)),
            Action::ReadError(err) => CurrentAction::Read(DataAction::Error(err)),
            Action::BlockRead(count) => CurrentAction::Read(DataAction::Pending(count)),
            Action::Write(items) => CurrentAction::Write(DataAction::Data(items)),
            Action::WriteError(err) => CurrentAction::Write(DataAction::Error(err)),
            Action::BlockWrite(count) => CurrentAction::Write(DataAction::Pending(count)),
            Action::Wait(duration) => {
                let sleep = Box::pin(time::sleep(duration));
                CurrentAction::Wait { sleep }
            }
        };
        Poll::Ready(Some(current))
    }

    fn poll_current_read_action(&mut self, cx: &mut task::Context<'_>) -> Poll<Option<DataAction>> {
        self.wakers.read.register(cx.waker());
        let waker = Waker::from(self.wakers.clone());
        let mut tcx = task::Context::from_waker(&waker);
        while let Some(current) = ready!(self.poll_current_action(&mut tcx)) {
            match current {
                CurrentAction::Read(data_action) => {
                    return Poll::Ready(Some(data_action));
                }
                CurrentAction::Write(data_action) => {
                    self.current = Some(CurrentAction::Write(data_action));
                    return Poll::Pending;
                }
                CurrentAction::Wait { mut sleep } => {
                    if Pin::new(&mut sleep).poll(&mut tcx).is_pending() {
                        self.current = Some(CurrentAction::Wait { sleep });
                        return Poll::Pending;
                    }
                }
            }
        }
        Poll::Ready(None)
    }

    fn poll_current_write_action(
        &mut self,
        cx: &mut task::Context<'_>,
    ) -> Poll<Option<DataAction>> {
        self.wakers.write.register(cx.waker());
        let waker = Waker::from(self.wakers.clone());
        let mut tcx = task::Context::from_waker(&waker);
        while let Some(current) = ready!(self.poll_current_action(&mut tcx)) {
            match current {
                CurrentAction::Write(data_action) => return Poll::Ready(Some(data_action)),
                CurrentAction::Read(data_action) => {
                    self.current = Some(CurrentAction::Read(data_action));
                    return Poll::Pending;
                }
                CurrentAction::Wait { mut sleep } => {
                    if Pin::new(&mut sleep).poll(&mut tcx).is_pending() {
                        self.current = Some(CurrentAction::Wait { sleep });
                        return Poll::Pending;
                    }
                }
            }
        }
        Poll::Ready(None)
    }
}

// ===== impl DualWaker =====

impl Wake for DualWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.read.wake();
        self.write.wake();
    }
}

// ===== impl Mock =====

impl AsyncRead for Mock {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let Some(data_action) = ready!(self.inner.poll_current_read_action(cx)) else {
            return Poll::Ready(Ok(()));
        };
        let res = match data_action {
            DataAction::Data(mut data) => {
                // Figure out how much to copy
                let n = cmp::min(buf.remaining(), data.len());

                // Copy the data into the `buf` slice
                buf.put_slice(&data[..n]);

                // Drain the data from the source
                data.drain(..n);

                if !data.is_empty() {
                    // Still data left to read
                    self.inner.current = Some(CurrentAction::Read(DataAction::Data(data)));
                }

                Poll::Ready(Ok(()))
            }
            DataAction::Error(err) => Poll::Ready(Err(err)),
            DataAction::Pending(remaining) => {
                if remaining > 1 {
                    self.inner.current =
                        Some(CurrentAction::Read(DataAction::Pending(remaining - 1)));
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        };

        self.inner.wakers.wake_by_ref();
        res
    }
}

impl AsyncWrite for Mock {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut task::Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let Some(data_action) = ready!(self.inner.poll_current_write_action(cx)) else {
            panic!("unexpected write {}", self.pmsg());
        };

        let res = match data_action {
            DataAction::Data(mut expect) => {
                let n = cmp::min(buf.len(), expect.len());

                assert_eq!(&buf[..n], &expect[..n], "name={}", self.inner.name);

                // Drop data that was matched
                expect.drain(..n);

                if !expect.is_empty() {
                    // Still data left to write
                    self.inner.current = Some(CurrentAction::Write(DataAction::Data(expect)));
                }

                Poll::Ready(Ok(n))
            }
            DataAction::Error(err) => Poll::Ready(Err(err)),
            DataAction::Pending(remaining) => {
                if remaining > 1 {
                    self.inner.current =
                        Some(CurrentAction::Read(DataAction::Pending(remaining - 1)));
                }
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        };

        self.inner.wakers.wake_by_ref();
        res
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut task::Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut task::Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Ensures that Mock isn't dropped with data "inside".
impl Drop for Mock {
    fn drop(&mut self) {
        // Avoid double panicking, since makes debugging much harder.
        if std::thread::panicking() {
            return;
        }

        if !self.inner.is_empty() {
            panic!(
                "There are still operations left to process. {}",
                self.pmsg()
            );
        }
    }
}

impl fmt::Debug for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.name.is_empty() {
            write!(f, "Inner {{...}}")
        } else {
            write!(f, "Inner {{name={}, ...}}", self.name)
        }
    }
}

impl fmt::Display for Inner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.name.is_empty() {
            write!(f, "({} actions remain)", self.len())
        } else {
            write!(f, "(name {}, {} actions remain)", self.name, self.len())
        }
    }
}

impl Mock {
    fn pmsg(&self) -> impl fmt::Display {
        &self.inner
    }
}
