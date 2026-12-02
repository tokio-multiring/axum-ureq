//! One client connection: buffered input and output over a [`Transport`].

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use crate::transport::{IoBuf, Segment, Transport};
use bytes::Bytes;

/// How long a connection being closed is kept open for the client to finish
/// sending.
const LINGER: Duration = Duration::from_secs(2);

/// Maximum unacknowledged zero-copy `Bytes` chunks in flight per connection.
const MAX_INFLIGHT_ZC: usize = 4;

/// What a call to [`Conn::fill`] found.
pub(crate) enum Filled {
    /// More input is pending.
    Data,
    /// The client has closed its side.
    Closed,
    /// The input buffer is full of bytes nobody has consumed.
    Full,
}

pub(crate) struct Conn<T: Transport> {
    transport: T,
    stream: Arc<T::Stream>,
    /// Bytes received. Those before `consumed` have been dealt with.
    input: Option<T::Buf>,
    consumed: usize,
    output: Option<T::Buf>,
    /// Whether downloads on this connection are sent without copying.
    zero_copy: bool,
    /// Unacknowledged zero-copy `Bytes` sends on this connection, bounded to
    /// [`MAX_INFLIGHT_ZC`] to keep pinned memory per connection small.
    in_flight_zc: VecDeque<T::Release>,
    /// A cancelled send may have written an unknown prefix. Never append to or
    /// reuse that HTTP byte stream, even if a producer catches cancellation.
    write_interrupted: bool,
}

/// Whether a zero-copy send has already let go of its bytes.
fn is_released<R: Future + Unpin>(release: &mut R) -> bool {
    Pin::new(release)
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_ready()
}

fn lost() -> io::Error {
    io::Error::other("an earlier operation on the connection was cut short")
}

impl<T: Transport> Conn<T> {
    /// Separates the input buffer from the output buffer. Both halves own a
    /// reference to the same socket, so reads and writes can progress together.
    pub(crate) fn split(mut self) -> (Conn<T>, Conn<T>) {
        let writer = Conn {
            transport: self.transport.clone(),
            stream: self.stream.clone(),
            input: None,
            consumed: 0,
            output: self.output.take(),
            zero_copy: self.zero_copy,
            in_flight_zc: std::mem::take(&mut self.in_flight_zc),
            write_interrupted: self.write_interrupted,
        };
        (self, writer)
    }

    pub(crate) fn reunite(&mut self, mut reader: Conn<T>) {
        assert!(Arc::ptr_eq(&self.stream, &reader.stream));
        assert!(self.input.is_none() && reader.output.is_none());
        self.input = reader.input.take();
        self.consumed = reader.consumed;
    }

    pub(crate) fn transport(&self) -> (T, Arc<T::Stream>) {
        (self.transport.clone(), self.stream.clone())
    }

    /// Stops both directions, including a request body retained by another task.
    pub(crate) async fn abort(&self) {
        let _ = self
            .transport
            .shutdown(&self.stream, std::net::Shutdown::Both)
            .await;
    }

    pub(crate) fn new(
        transport: T,
        stream: T::Stream,
        input: T::Buf,
        output: T::Buf,
        zero_copy: bool,
    ) -> Conn<T> {
        Conn {
            transport,
            stream: Arc::new(stream),
            input: Some(input),
            consumed: 0,
            output: Some(output),
            zero_copy,
            in_flight_zc: VecDeque::new(),
            write_interrupted: false,
        }
    }

    /// Whether downloads on this connection are sent without copying.
    pub(crate) fn zero_copy(&self) -> bool {
        self.zero_copy
    }

    /// Input that has been received and not consumed.
    pub(crate) fn pending(&self) -> &[u8] {
        self.input
            .as_deref()
            .map_or(&[], |input| &input[self.consumed..])
    }

    pub(crate) fn consume(&mut self, count: usize) {
        assert!(count <= self.pending().len());
        self.consumed += count;
    }

    /// Receives more input, after what is pending.
    pub(crate) async fn fill(&mut self) -> io::Result<Filled> {
        let mut input = self.input.take().ok_or_else(lost)?;
        if self.consumed > 0 {
            let pending = input.len() - self.consumed;
            input.copy_within(self.consumed.., 0);
            input.truncate(pending);
            self.consumed = 0;
        }
        if input.len() == input.capacity() {
            self.input = Some(input);
            return Ok(Filled::Full);
        }
        let (received, input) = self.transport.recv(&self.stream, input).await;
        self.input = Some(input);
        Ok(match received? {
            0 => Filled::Closed,
            _ => Filled::Data,
        })
    }

    /// Receives straight into `segments` of `bufs`, bypassing the input buffer,
    /// which must be empty.
    pub(crate) async fn recv_vectored(
        &mut self,
        bufs: Vec<T::Buf>,
        segments: &[Segment],
    ) -> (io::Result<usize>, Vec<T::Buf>) {
        assert!(self.pending().is_empty());
        self.transport
            .recv_vectored(&self.stream, bufs, segments)
            .await
    }

    fn check_output(&self) -> io::Result<()> {
        if self.write_interrupted {
            Err(lost())
        } else {
            Ok(())
        }
    }

    /// The output buffer, for appending to.
    pub(crate) fn output(&mut self) -> io::Result<&mut T::Buf> {
        self.check_output()?;
        self.output.as_mut().ok_or_else(lost)
    }

    /// Whether the output buffer currently has pending bytes.
    pub(crate) fn has_output(&self) -> bool {
        self.output.as_ref().is_some_and(|buf| !buf.is_empty())
    }

    /// Sends the output buffer and empties it.
    pub(crate) async fn flush(&mut self) -> io::Result<()> {
        self.check_output()?;
        let output = self.output.take().ok_or_else(lost)?;
        if output.is_empty() {
            self.output = Some(output);
            return Ok(());
        }
        let (sent, mut output) = self.send(output, 0).await;
        output.clear();
        self.output = Some(output);
        sent
    }

    /// Sends the contents of `buf` from `start` on.
    pub(crate) async fn send(&mut self, buf: T::Buf, start: usize) -> (io::Result<()>, T::Buf) {
        if let Err(error) = self.check_output() {
            return (Err(error), buf);
        }
        let expected = buf.len() - start;
        self.write_interrupted = true;
        let (sent, buf) = self.transport.send(&self.stream, buf, start).await;
        let result = match sent {
            Ok(sent) if sent == expected => Ok(()),
            Ok(_) => Err(io::ErrorKind::WriteZero.into()),
            Err(error) => Err(error),
        };
        self.write_interrupted = result.is_err();
        (result, buf)
    }

    /// Sends `segments` of `bufs`. If the output buffer still holds unflushed
    /// response headers, prepends them into the same vectored send so headers
    /// and body go out in one operation.
    pub(crate) async fn send_vectored(
        &mut self,
        mut bufs: Vec<T::Buf>,
        segments: &[Segment],
    ) -> (io::Result<()>, Vec<T::Buf>) {
        if let Err(error) = self.check_output() {
            return (Err(error), bufs);
        }
        self.write_interrupted = true;
        if self.has_output() {
            let Some(head) = self.output.take() else {
                return (Err(lost()), bufs);
            };
            let head_len = head.len();
            let head_index = bufs.len();
            bufs.push(head);
            let mut combined = Vec::with_capacity(segments.len() + 1);
            combined.push(Segment {
                buf: head_index,
                start: 0,
                len: head_len,
            });
            combined.extend_from_slice(segments);
            let expected: usize = combined.iter().map(|s| s.len).sum();
            let (sent, mut bufs) = self
                .transport
                .send_vectored(&self.stream, bufs, &combined)
                .await;
            let mut head = bufs.pop().expect("head buffer was pushed above");
            head.clear();
            self.output = Some(head);
            let result = match sent {
                Ok(sent) if sent == expected => Ok(()),
                Ok(_) => Err(io::ErrorKind::WriteZero.into()),
                Err(error) => Err(error),
            };
            self.write_interrupted = result.is_err();
            return (result, bufs);
        }

        let expected: usize = segments.iter().map(|segment| segment.len).sum();
        let (sent, bufs) = self
            .transport
            .send_vectored(&self.stream, bufs, segments)
            .await;
        let result = match sent {
            Ok(sent) if sent == expected => Ok(()),
            Ok(_) => Err(io::ErrorKind::WriteZero.into()),
            Err(error) => Err(error),
        };
        self.write_interrupted = result.is_err();
        (result, bufs)
    }

    /// Like [`send_vectored`](Self::send_vectored), without copying. The
    /// output buffer must be flushed first.
    pub(crate) async fn send_zero_copy(
        &mut self,
        bufs: Vec<T::Buf>,
        segments: &[Segment],
    ) -> (io::Result<()>, T::Reclaim) {
        debug_assert!(!self.has_output());
        debug_assert!(!self.write_interrupted);
        self.write_interrupted = true;
        let expected: usize = segments.iter().map(|segment| segment.len).sum();
        let (sent, reclaim) = self
            .transport
            .send_zc_vectored(&self.stream, bufs, segments)
            .await;
        let result = match sent {
            Ok(sent) if sent == expected => Ok(()),
            Ok(_) => Err(io::ErrorKind::WriteZero.into()),
            Err(error) => Err(error),
        };
        self.write_interrupted = result.is_err();
        (result, reclaim)
    }

    /// Sends `buf` directly, without copying it into the output buffer. The output buffer must be flushed first.
    pub(crate) async fn send_bytes(&mut self, buf: Bytes) -> io::Result<()> {
        debug_assert!(!self.has_output());
        self.check_output()?;
        self.write_interrupted = true;
        let expected = buf.len();
        let result = match self.transport.send_bytes(&self.stream, buf).await {
            Ok(sent) if sent == expected => Ok(()),
            Ok(_) => Err(io::ErrorKind::WriteZero.into()),
            Err(error) => Err(error),
        };
        self.write_interrupted = result.is_err();
        result
    }

    /// Sends `buf` without copying, bounding unacknowledged chunks in
    /// flight on this connection to [`MAX_INFLIGHT_ZC`]. The output buffer must
    /// be flushed first.
    pub(crate) async fn send_bytes_zc(&mut self, buf: Bytes) -> io::Result<()> {
        debug_assert!(!self.has_output());
        self.check_output()?;
        self.write_interrupted = true;
        while self.in_flight_zc.front_mut().is_some_and(is_released) {
            self.in_flight_zc.pop_front();
        }
        if self.in_flight_zc.len() >= MAX_INFLIGHT_ZC
            && let Some(oldest) = self.in_flight_zc.pop_front()
        {
            oldest.await;
        }
        let expected = buf.len();
        let (sent, release) = self.transport.send_bytes_zc(&self.stream, buf).await;
        self.in_flight_zc.push_back(release);
        let result = match sent {
            Ok(sent) if sent == expected => Ok(()),
            Ok(_) => Err(io::ErrorKind::WriteZero.into()),
            Err(error) => Err(error),
        };
        self.write_interrupted = result.is_err();
        result
    }

    /// Announces response EOF while leaving a retained request consumer able
    /// to read. This must precede waiting for that consumer on closing responses.
    pub(crate) async fn finish_output(&self) -> io::Result<()> {
        self.transport
            .shutdown(&self.stream, std::net::Shutdown::Write)
            .await
    }

    /// Closes the connection cleanly so the client can read the last response.
    pub(crate) async fn close(mut self) {
        let announced = self
            .transport
            .shutdown(&self.stream, std::net::Shutdown::Write);
        if announced.await.is_err() {
            return;
        }
        let drain = async {
            while let Some(mut input) = self.input.take() {
                input.clear();
                let (received, input) = self.transport.recv(&self.stream, input).await;
                if !matches!(received, Ok(1..)) {
                    break;
                }
                self.input = Some(input);
            }
        };
        let _ = tokio::time::timeout(LINGER, drain).await;
    }
}
