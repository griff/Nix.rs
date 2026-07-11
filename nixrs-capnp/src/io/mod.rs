use std::cell::Cell;

use capnp::capability::Rc;
use capnp_rpc_tokio::byte_stream_capnp::byte_stream;
use korio::{KorioInstrument, Span};
use taniwha_log_korio::attrs::ATTR_PROGRESS_DONE;
use tracing::Instrument as _;
use tracing_indicatif::span_ext::IndicatifSpanExt;

pub mod codec;
mod read;

pub use read::read_message_convert;

pub struct ReportingByteStream<F> {
    span: Span,
    copy_span: tracing::Span,
    done: Cell<u64>,
    client: byte_stream::Client,
    callback: F,
}

impl<F> ReportingByteStream<F>
where
    F: Fn(u64),
{
    pub fn new(
        client: byte_stream::Client,
        span: Span,
        copy_span: tracing::Span,
        done: u64,
        callback: F,
    ) -> Self {
        Self {
            span,
            copy_span,
            done: Cell::new(done),
            client,
            callback,
        }
    }
}

impl<F> byte_stream::Server for ReportingByteStream<F>
where
    F: Fn(u64) + 'static,
{
    async fn write(self: Rc<Self>, params: byte_stream::WriteParams) -> capnp::Result<()> {
        let req = {
            let _guard = self.span.enter();
            let data = params.get()?.get_bytes()?;
            let written = data.len() as u64;
            (self.callback)(written);
            self.done.update(|val| val + written);
            self.copy_span
                .record(ATTR_PROGRESS_DONE.as_str(), self.done.get());
            self.copy_span.pb_set_position(self.done.get());
            self.span.record(ATTR_PROGRESS_DONE, self.done.get());
            let mut req = self.client.write_request();
            req.get().set_bytes(data);
            req
        };
        req.send()
            .korio_instrument(self.span.clone())
            .instrument(self.copy_span.clone())
            .await
    }

    async fn end(
        self: Rc<Self>,
        _params: byte_stream::EndParams,
        _result: byte_stream::EndResults,
    ) -> capnp::Result<()> {
        self.span.end();
        self.client
            .end_request()
            .send()
            .promise
            .instrument(self.copy_span.clone())
            .await?;
        Ok(())
    }
}
