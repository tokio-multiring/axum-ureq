//! [`Transport`] over stock Tokio sockets: readiness-based I/O on heap buffers.

use std::io::{self, IoSlice};
use std::net::{Shutdown, SocketAddr};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};

use crate::transport::{IoBuf, Segment, Transport};

/// Serves connections as ordinary Tokio tasks, one accept loop per listener.
/// Has no zero-copy sends: its zero-copy operations copy.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioTransport;

/// A fixed-capacity buffer on the heap.
pub struct HeapBuf {
    data: Box<[u8]>,
    len: usize,
}

impl HeapBuf {
    pub fn new(capacity: usize) -> Self {
        Self {
            data: vec![0; capacity].into_boxed_slice(),
            len: 0,
        }
    }
}

impl Deref for HeapBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.data[..self.len]
    }
}

impl DerefMut for HeapBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.data[..self.len]
    }
}

impl IoBuf for HeapBuf {
    fn capacity(&self) -> usize {
        self.data.len()
    }

    fn spare_capacity_mut(&mut self) -> &mut [u8] {
        &mut self.data[self.len..]
    }

    fn grow(&mut self, count: usize) {
        assert!(count <= self.data.len() - self.len);
        self.len += count;
    }

    fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }
}

async fn read(stream: &TcpStream, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        stream.readable().await?;
        match stream.try_read(buf) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
            result => return result,
        }
    }
}

/// Writes all of `slices`, returning how much that was.
async fn write_all(stream: &TcpStream, mut slices: &mut [IoSlice<'_>]) -> io::Result<usize> {
    let mut written = 0;
    while !slices.is_empty() {
        stream.writable().await?;
        match stream.try_write_vectored(slices) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(count) => {
                written += count;
                IoSlice::advance_slices(&mut slices, count);
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => return Err(error),
        }
    }
    Ok(written)
}

async fn write_segments(
    stream: &TcpStream,
    bufs: &[HeapBuf],
    segments: &[Segment],
) -> io::Result<usize> {
    let mut slices: Vec<IoSlice<'_>> = segments
        .iter()
        .map(|segment| IoSlice::new(&bufs[segment.buf][segment.start..][..segment.len]))
        .collect();
    write_all(stream, &mut slices).await
}

impl Transport for TokioTransport {
    type Listener = TcpListener;
    type Stream = TcpStream;
    type Buf = HeapBuf;
    type Segment = Segment;
    type HeadPool = usize;
    type Reclaim = Vec<HeapBuf>;
    type Release = std::future::Ready<()>;

    const ZERO_COPY: bool = false;

    fn listener(&self, listener: std::net::TcpListener) -> io::Result<TcpListener> {
        listener.set_nonblocking(true)?;
        TcpListener::from_std(listener)
    }

    async fn accept(&self, listener: &Arc<TcpListener>) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, peer) = listener.accept().await?;
        if let Err(error) = stream.set_nodelay(true) {
            log::debug!("could not disable Nagle's algorithm: {error}");
        }
        Ok((stream, peer))
    }

    /// Buffers are allocated as needed; the pool only knows their size.
    fn head_pool(&self, buf_size: usize, _count: usize) -> io::Result<usize> {
        Ok(buf_size)
    }

    async fn acquire_head_buffers(&self, buf_size: &usize) -> (HeapBuf, HeapBuf) {
        (HeapBuf::new(*buf_size), HeapBuf::new(*buf_size))
    }

    async fn recv(
        &self,
        stream: &Arc<TcpStream>,
        mut buf: HeapBuf,
    ) -> (io::Result<usize>, HeapBuf) {
        let result = read(stream, buf.spare_capacity_mut()).await;
        if let Ok(count) = result {
            buf.grow(count);
        }
        (result, buf)
    }

    async fn recv_vectored(
        &self,
        stream: &Arc<TcpStream>,
        mut bufs: Vec<HeapBuf>,
        segments: &[Segment],
    ) -> (io::Result<usize>, Vec<HeapBuf>) {
        let mut received = 0;
        for segment in segments {
            let region = &mut bufs[segment.buf].data[segment.start..][..segment.len];
            let mut filled = 0;
            while filled < region.len() {
                match read(stream, &mut region[filled..]).await {
                    Ok(0) => return (Ok(received), bufs),
                    Ok(count) => {
                        filled += count;
                        received += count;
                    }
                    Err(error) => return (Err(error), bufs),
                }
            }
        }
        (Ok(received), bufs)
    }

    async fn send(
        &self,
        stream: &Arc<TcpStream>,
        buf: HeapBuf,
        start: usize,
    ) -> (io::Result<usize>, HeapBuf) {
        let result = write_all(stream, &mut [IoSlice::new(&buf[start..])]).await;
        (result, buf)
    }

    async fn send_vectored(
        &self,
        stream: &Arc<TcpStream>,
        bufs: Vec<HeapBuf>,
        segments: &[Segment],
    ) -> (io::Result<usize>, Vec<HeapBuf>) {
        let result = write_segments(stream, &bufs, segments).await;
        (result, bufs)
    }

    async fn send_zc_vectored(
        &self,
        stream: &Arc<TcpStream>,
        bufs: Vec<HeapBuf>,
        segments: &[Segment],
    ) -> (io::Result<usize>, Vec<HeapBuf>) {
        self.send_vectored(stream, bufs, segments).await
    }

    async fn send_bytes(&self, stream: &Arc<TcpStream>, bytes: Bytes) -> io::Result<usize> {
        write_all(stream, &mut [IoSlice::new(&bytes)]).await
    }

    async fn send_bytes_zc(
        &self,
        stream: &Arc<TcpStream>,
        bytes: Bytes,
    ) -> (io::Result<usize>, std::future::Ready<()>) {
        (self.send_bytes(stream, bytes).await, std::future::ready(()))
    }

    async fn shutdown(&self, stream: &Arc<TcpStream>, how: Shutdown) -> io::Result<()> {
        socket2::SockRef::from(&**stream).shutdown(how)
    }
}
