use capnp::message::ReaderOptions;
use capnp_convert::{ReadFrom, ReadInto};
use tokio::io::AsyncRead;

pub async fn read_message_convert<R, I, T>(reader: R, options: ReaderOptions) -> capnp::Result<I>
where
    R: AsyncRead + Unpin,
    T: capnp::traits::Owned,
    I: for<'r> ReadFrom<T::Reader<'r>>,
{
    let reader = tokio_util::compat::TokioAsyncReadCompatExt::compat(reader);
    let message = capnp_futures::serialize::read_message(reader, options).await?;
    message.into_typed::<T>().get()?.read_into()
}
