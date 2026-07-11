use std::{io, marker::PhantomData};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, BufMut, Bytes};
use capnp::message::{self, ReaderOptions, ReaderSegments, TypedBuilder};
use capnp_convert::{ReadInto as _, SetFrom as _};
use capnp_futures::serialize::AsOutputSegments;
use tokio_util::codec::{Decoder, Encoder};

#[derive(Default)]
pub struct CapnpCodec {
    reader_options: ReaderOptions,
    segment_lengths: Vec<u32>,
}

impl CapnpCodec {
    pub fn new(options: ReaderOptions) -> Self {
        Self {
            reader_options: options,
            segment_lengths: vec![0u32; 10],
        }
    }
}

pub enum BytesSegments {
    SingleSegment(Bytes),
    MultiSegment(Vec<Bytes>),
}

impl ReaderSegments for BytesSegments {
    fn get_segment(&self, idx: u32) -> Option<&[u8]> {
        match self {
            BytesSegments::SingleSegment(_) if idx > 0 => None,
            BytesSegments::SingleSegment(segment) => Some(segment),
            BytesSegments::MultiSegment(items) => items.get(idx as usize).map(|segment| &**segment),
        }
    }

    fn len(&self) -> usize {
        match self {
            BytesSegments::SingleSegment(_) => 1,
            BytesSegments::MultiSegment(items) => items.len(),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            BytesSegments::SingleSegment(_) => false,
            BytesSegments::MultiSegment(items) => items.is_empty(),
        }
    }
}

impl<M> Encoder<M> for CapnpCodec
where
    M: AsOutputSegments,
{
    type Error = io::Error;

    fn encode(&mut self, item: M, dst: &mut bytes::BytesMut) -> Result<(), Self::Error> {
        let segments = item.as_output_segments();
        let segment_count = segments.len();

        let header_bytes: usize = 4 + 4 * segment_count;
        let header_bytes_aligned = (header_bytes + 7) & !7;
        let bytes: usize = segments.iter().map(|s| s.len()).sum();
        dst.reserve(header_bytes_aligned + bytes);
        dst.put_u32_le((segments.len() - 1) as u32);
        segments
            .iter()
            .for_each(|segment| dst.put_u32_le(segment.len() as u32));
        if header_bytes_aligned > header_bytes {
            dst.put_u32(0);
        }
        segments.iter().for_each(|segment| {
            dst.put_slice(segment);
        });
        Ok(())
    }
}

impl Decoder for CapnpCodec {
    type Item = message::Reader<BytesSegments>;
    type Error = io::Error;

    fn decode(&mut self, src: &mut bytes::BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < 8 {
            // Not enough data to read segment count and first segment length.
            return Ok(None);
        }
        let mut segment_count_bytes = [0u8; 4];
        segment_count_bytes.copy_from_slice(&src[..4]);
        let segment_count = u32::from_le_bytes(segment_count_bytes) as usize + 1;
        if segment_count == 1 {
            let mut segment_length_bytes = [0u8; 4];
            segment_length_bytes.copy_from_slice(&src[4..8]);
            let segment_length = u32::from_le_bytes(segment_length_bytes) as usize;

            if src.len() < segment_length + 8 {
                // Ensure there is enough buffer for this message and next segment header
                src.reserve(segment_length + 16 - src.len());
                return Ok(None);
            }
            src.advance(8);
            let segment = src.split_to(segment_length).freeze();
            Ok(Some(message::Reader::new(
                BytesSegments::SingleSegment(segment),
                self.reader_options,
            )))
        } else {
            let header_bytes: usize = 4 + 4 * segment_count;
            let header_bytes_aligned = (header_bytes + 7) & !7;
            if src.len() < header_bytes_aligned {
                return Ok(None);
            }
            if self.segment_lengths.len() < segment_count {
                self.segment_lengths.resize(segment_count, 0);
            }
            LittleEndian::read_u32_into(
                &src[4..header_bytes],
                &mut self.segment_lengths[0..segment_count],
            );
            let bytes: usize = self.segment_lengths[0..segment_count]
                .iter()
                .map(|s| *s as usize)
                .sum();
            if src.len() < header_bytes_aligned + bytes {
                // Ensure there is enough buffer for this message and next segment header
                src.reserve(header_bytes_aligned + bytes + 8 - src.len());
                return Ok(None);
            }
            src.advance(header_bytes);
            if header_bytes < header_bytes_aligned && src.get_u32_le() != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid paddding in segment headeer",
                ));
            }
            let mut segments = Vec::with_capacity(segment_count);
            for segment_length in &self.segment_lengths[0..segment_count] {
                segments.push(src.split_to(*segment_length as usize).freeze());
            }

            Ok(Some(message::Reader::new(
                BytesSegments::MultiSegment(segments),
                self.reader_options,
            )))
        }
    }
}

pub struct CapnpConvertCodec<I, T> {
    codec: CapnpCodec,
    _phantom: PhantomData<(I, T)>,
}

impl<I, T> Default for CapnpConvertCodec<I, T> {
    fn default() -> Self {
        Self {
            codec: Default::default(),
            _phantom: Default::default(),
        }
    }
}

impl<I, T> CapnpConvertCodec<I, T> {
    pub fn new(options: ReaderOptions) -> Self {
        Self {
            codec: CapnpCodec::new(options),
            _phantom: Default::default(),
        }
    }
}

impl<I, T> Encoder<I> for CapnpConvertCodec<I, T>
where
    T: capnp::traits::Owned,
    for<'b> I: capnp_convert::SetInto<T::Builder<'b>>,
{
    type Error = capnp::Error;

    fn encode(&mut self, item: I, dst: &mut bytes::BytesMut) -> Result<(), Self::Error> {
        let mut builder = TypedBuilder::<T>::new_default();
        builder.init_root().set_from(&item)?;
        self.codec.encode(builder.into_inner(), dst)?;
        Ok(())
    }
}

impl<I, T> Decoder for CapnpConvertCodec<I, T>
where
    T: capnp::traits::Owned,
    I: for<'r> capnp_convert::ReadFrom<T::Reader<'r>>,
{
    type Item = I;
    type Error = capnp::Error;

    fn decode(&mut self, src: &mut bytes::BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if let Some(reader) = self.codec.decode(src)? {
            Ok(Some(reader.into_typed::<T>().get()?.read_into()?))
        } else {
            Ok(None)
        }
    }
}
