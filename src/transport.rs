//! What the server needs from the I/O layer underneath it.
//!
//! Operations take buffers by value and give them back with their result, so
//! the same interface fits completion-based I/O (`io_uring`), where the kernel
//! owns a buffer while an operation is in flight, and readiness-based I/O.

use std::future::Future;
use std::io;
use std::net::{Shutdown, SocketAddr};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use bytes::Bytes;

/// A region of one of the buffers given to a vectored operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Segment {
    /// Index of the buffer.
    pub buf: usize,
    /// Where in the buffer the region starts.
    pub start: usize,
    pub len: usize,
}

/// The total length of `segments`.
pub(crate) fn total_len<S: Copy + Into<Segment>>(segments: &[S]) -> usize {
    segments.iter().map(|&segment| segment.into().len).sum()
}

/// A fixed-capacity byte buffer with contents followed by spare capacity.
pub trait IoBuf: Deref<Target = [u8]> + DerefMut + Send + Sync + 'static {
    fn capacity(&self) -> usize;

    /// The bytes past the contents, for filling in place before a call to
    /// [`grow`](Self::grow).
    fn spare_capacity_mut(&mut self) -> &mut [u8];

    /// Extends the contents by the next `count` bytes of the spare capacity.
    ///
    /// # Panics
    ///
    /// Panics if that is more than the spare capacity.
    fn grow(&mut self, count: usize);

    /// Shortens the contents to at most `len` bytes.
    fn truncate(&mut self, len: usize);

    fn clear(&mut self) {
        self.truncate(0);
    }

    /// Appends as much of `bytes` as fits and returns how much that was.
    fn extend_from_slice(&mut self, bytes: &[u8]) -> usize {
        let spare = self.spare_capacity_mut();
        let count = bytes.len().min(spare.len());
        spare[..count].copy_from_slice(&bytes[..count]);
        self.grow(count);
        count
    }
}

/// The I/O layer a [`Server`](crate::Server) runs on.
///
/// Sends and vectored receives complete in full or fail: a short count means
/// the peer went away. A cancelled operation may have moved an unknown number
/// of bytes, and the server stops using the connection after one.
pub trait Transport: Clone + Send + Sync + 'static {
    type Listener: Send + Sync + 'static;
    type Stream: Send + Sync + 'static;
    type Buf: IoBuf;
    /// How the transport names a region of a buffer: [`Segment`], or a type
    /// of its own that converts to and from it.
    type Segment: Copy + From<Segment> + Into<Segment> + Send + Sync + 'static;
    /// Head buffers for connections, from [`head_pool`](Self::head_pool).
    type HeadPool: Send + Sync + 'static;
    /// Returned by [`send_zc_vectored`](Self::send_zc_vectored); resolves
    /// however the transport hands the buffers back once it is done with them.
    type Reclaim: Send + 'static;
    /// Returned by [`send_bytes_zc`](Self::send_bytes_zc); resolves once the
    /// transport no longer refers to the sent bytes.
    type Release: Future + Send + Sync + Unpin + 'static;

    /// Whether [`send_zc_vectored`](Self::send_zc_vectored) and
    /// [`send_bytes_zc`](Self::send_bytes_zc) avoid copying. When false, the
    /// server never asks for them and handlers are told zero-copy is off.
    const ZERO_COPY: bool;

    fn listener(&self, listener: std::net::TcpListener) -> io::Result<Self::Listener>;

    /// Starts the accept loops. The default runs one, as a task.
    fn spawn_acceptors<F, Fut>(&self, mut accept_loop: F)
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(accept_loop());
    }

    /// Starts serving an accepted connection. The default spawns a task.
    fn spawn_connection<Fut>(&self, connection: Fut)
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        tokio::spawn(connection);
    }

    /// Accepts a connection, with its peer's address.
    fn accept(
        &self,
        listener: &Arc<Self::Listener>,
    ) -> impl Future<Output = io::Result<(Self::Stream, SocketAddr)>> + Send;

    /// A pool of `count` buffers of `buf_size` bytes each.
    fn head_pool(&self, buf_size: usize, count: usize) -> io::Result<Self::HeadPool>;

    /// Two buffers from `pool`, taken together, for a connection's input and
    /// output. Waits while the pool is short.
    fn acquire_head_buffers(
        &self,
        pool: &Self::HeadPool,
    ) -> impl Future<Output = (Self::Buf, Self::Buf)> + Send;

    /// Receives into the spare capacity of `buf`, after its contents.
    fn recv(
        &self,
        stream: &Arc<Self::Stream>,
        buf: Self::Buf,
    ) -> impl Future<Output = (io::Result<usize>, Self::Buf)> + Send;

    /// Receives into `segments` of `bufs`, filling them one after the other,
    /// until they are full or the peer stops sending. The regions may lie
    /// anywhere within the buffers' capacity; the lengths of their contents
    /// are left as they are.
    fn recv_vectored(
        &self,
        stream: &Arc<Self::Stream>,
        bufs: Vec<Self::Buf>,
        segments: &[Self::Segment],
    ) -> impl Future<Output = (io::Result<usize>, Vec<Self::Buf>)> + Send;

    /// Sends the contents of `buf` from `start` on.
    fn send(
        &self,
        stream: &Arc<Self::Stream>,
        buf: Self::Buf,
        start: usize,
    ) -> impl Future<Output = (io::Result<usize>, Self::Buf)> + Send;

    /// Sends `segments` of the contents of `bufs`, one after the other.
    fn send_vectored(
        &self,
        stream: &Arc<Self::Stream>,
        bufs: Vec<Self::Buf>,
        segments: &[Self::Segment],
    ) -> impl Future<Output = (io::Result<usize>, Vec<Self::Buf>)> + Send;

    /// Like [`send_vectored`](Self::send_vectored), without copying.
    fn send_zc_vectored(
        &self,
        stream: &Arc<Self::Stream>,
        bufs: Vec<Self::Buf>,
        segments: &[Self::Segment],
    ) -> impl Future<Output = (io::Result<usize>, Self::Reclaim)> + Send;

    fn send_bytes(
        &self,
        stream: &Arc<Self::Stream>,
        bytes: Bytes,
    ) -> impl Future<Output = io::Result<usize>> + Send;

    /// Like [`send_bytes`](Self::send_bytes), without copying.
    fn send_bytes_zc(
        &self,
        stream: &Arc<Self::Stream>,
        bytes: Bytes,
    ) -> impl Future<Output = (io::Result<usize>, Self::Release)> + Send;

    fn shutdown(
        &self,
        stream: &Arc<Self::Stream>,
        how: Shutdown,
    ) -> impl Future<Output = io::Result<()>> + Send;
}
