use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::rc::Rc;

use ::capnp::capability::Promise;
use capnp::Error as CapError;
use capnp_rpc::new_client;
use capnp_rpc_tokio::stream::ByteStreamWriter;
use futures::{SinkExt, StreamExt as _, TryFutureExt as _};
use nixrs::archive::NarWriter;
use tokio::try_join;

use crate::capnp::nixrs_capnp::{nar, nar_cache, node_access};
use crate::nixrs::nar_handler_channel;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShimMode {
    Detect,
    Proxy,
    Shim,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompatMode {
    Proxy,
    ShimContent,
    ShimWriteTo,
    Detect,
    DetectWriteTo,
    DetectContent,
}

struct InnerCompatNar {
    cache_item: Option<nar::Client>,
    write_to_mode: ShimMode,
    content_mode: ShimMode,
    stream_mode: ShimMode,
}

#[derive(Clone)]
pub struct CompatNar {
    client: nar::Client,
    mode: Rc<Cell<CompatMode>>,
    cache: nar_cache::Client,
    inner: Rc<RefCell<InnerCompatNar>>,
}

impl nar::Server for CompatNar {
    fn write_to(
        &mut self,
        params: nar::WriteToParams,
        mut result: nar::WriteToResults,
    ) -> Promise<(), CapError> {
        let me = self.clone();
        return Promise::from_future(async move {
            if ShimMode::Shim == me.inner.borrow().write_to_mode {
                let client: nar::Client = new_client(me);
                let (handler, receiver) = nar_handler_channel(10);
                let mut req = client.stream_request();
                req.get().set_handler(handler);
                let writer = ByteStreamWriter::new(params.get()?.get_stream()?);
                let fut = req.send().promise;
                let fut2 = async move {
                    let mut receiver = receiver.map(Ok);
                    let mut sink = NarWriter::new(writer);
                    sink.send_all(&mut receiver).await?;
                    sink.close().await?;
                    Ok(()) as capnp::Result<()>
                };
                try_join!(fut, fut2)?;
            }
            Ok(())
        });
        let mode = self.mode.clone();
        let mut write_to_req = self.client.write_to_request();
        let content_req = self.client.content_request();
        Promise::from_future(async move {
            if let CompatMode::ShimWriteTo = mode.get() {
                let content = content_req.send().pipeline.get_node();
                let stream = params.get()?.get_stream()?;

                Ok(())
            } else {
                write_to_req.set(params.get()?)?;
                match write_to_req.send().promise.await {
                    Ok(res) => {
                        result.set(res.get()?)?;
                        let new_mode = match mode.get() {
                            CompatMode::Proxy => CompatMode::Proxy,
                            CompatMode::ShimWriteTo => CompatMode::Proxy,
                            CompatMode::DetectWriteTo => CompatMode::Proxy,
                            CompatMode::Detect => CompatMode::DetectContent,
                            CompatMode::DetectContent => CompatMode::DetectContent,
                            CompatMode::ShimContent => CompatMode::ShimContent,
                        };
                        mode.replace(new_mode);
                        Ok(())
                    }
                    Err(err) if err.kind == capnp::ErrorKind::Unimplemented => {
                        let new_mode = match mode.get() {
                            CompatMode::ShimWriteTo => CompatMode::ShimWriteTo,
                            CompatMode::DetectWriteTo => CompatMode::ShimWriteTo,
                            CompatMode::Detect => CompatMode::ShimWriteTo,
                            CompatMode::Proxy => CompatMode::Proxy,
                            CompatMode::DetectContent => CompatMode::Proxy,
                            CompatMode::ShimContent => CompatMode::Proxy,
                        };
                        mode.replace(new_mode);
                        if new_mode == CompatMode::ShimWriteTo {
                            let content = content_req.send().pipeline.get_node();
                            let stream = params.get()?.get_stream()?;
                        }
                        Err(err)
                    }
                    Err(err) => Err(err),
                }
            }
        })
    }

    fn content(
        &mut self,
        _params: nar::ContentParams,
        _result: nar::ContentResults,
    ) -> Promise<(), CapError> {
        Promise::err(::capnp::Error::unimplemented(
            "method nar::Server::content not implemented".to_string(),
        ))
    }

    fn nar_hash(
        &mut self,
        _params: nar::NarHashParams,
        mut result: nar::NarHashResults,
    ) -> Promise<(), CapError> {
        let req = self.client.nar_hash_request();
        Promise::from_future(req.send().promise.and_then(|res| async move {
            result.set(res.get()?)?;
            Ok(())
        }))
    }

    fn nar_size(
        &mut self,
        _params: nar::NarSizeParams,
        mut result: nar::NarSizeResults,
    ) -> Promise<(), CapError> {
        let req = self.client.nar_size_request();
        Promise::from_future(req.send().promise.and_then(|res| async move {
            result.set(res.get()?)?;
            Ok(())
        }))
    }
}
