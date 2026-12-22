//! Bounded byte streams shared between a protocol owner and a relay.
//! The relay can transfer an in-order prefix as owned blocks.
use super::{Sender, upload::Upload, wire::Key};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};
#[cfg(feature = "tokio")]
use std::{io::IoSlice, pin::Pin};
#[cfg(feature = "tokio")]
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub(super) type Budget = Arc<AtomicUsize>;

/// A single circular allocation with an initialized writable tail. Grow only
/// when the current allocation cannot hold the next write. Account capacity
/// against the device budget, including free space retained for retransmits.
pub(super) struct Queue {
    data: Vec<u8>,
    start: usize,
    used: usize,
    budget: Budget,
}
impl Queue {
    fn new(budget: Budget) -> Self {
        Self {
            data: Vec::new(),
            start: 0,
            used: 0,
            budget,
        }
    }
    pub fn len(&self) -> usize {
        self.used
    }
    fn capacity_for(size: usize) -> usize {
        size.next_power_of_two().max(512)
    }
    pub fn reserve(&mut self, size: usize) -> io::Result<()> {
        if self.try_grow(size, 0)? {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::OutOfMemory,
            "TUN TCP byte budget exhausted",
        ))
    }
    // A competing stream can temporarily own the remaining device budget.
    // Distinguish that case from an actual allocator failure.
    fn try_grow(&mut self, size: usize, keep_free: usize) -> io::Result<bool> {
        if size <= self.data.len() {
            return Ok(true);
        }
        let capacity = Self::capacity_for(size);
        let charge = capacity - self.data.len();
        if self
            .budget
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |b| {
                b.checked_sub(charge).filter(|left| *left >= keep_free)
            })
            .is_err()
        {
            return Ok(false);
        }
        if self.data.try_reserve_exact(charge).is_err() {
            self.budget.fetch_add(charge, Ordering::Relaxed);
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        let old_capacity = self.data.len();
        self.data.resize(capacity, 0);
        // Capacity at least doubles, so the wrapped prefix fits entirely
        // in the new tail. The rest of the queue stays at its old offset.
        let wrapped = (self.start + self.used).saturating_sub(old_capacity);
        if wrapped != 0 {
            self.data.copy_within(..wrapped, old_capacity);
        }
        Ok(true)
    }
    pub fn release(&mut self) {
        let size = self.data.len();
        self.data = Vec::new();
        self.used = 0;
        self.start = 0;
        self.budget.fetch_add(size, Ordering::Relaxed);
    }
    pub fn truncate(&mut self, n: usize) {
        self.used = self.used.min(n);
    }
    pub fn discard(&mut self, n: usize) {
        debug_assert!(n <= self.used);
        self.used -= n;
        self.start = if self.used == 0 {
            0
        } else {
            (self.start + n) & (self.data.len() - 1)
        };
    }
    pub fn slices(&self, start: usize, len: usize) -> (&[u8], &[u8]) {
        debug_assert!(start + len <= self.used);
        if len == 0 {
            return (&[], &[]);
        }
        let first = (self.start + start) & (self.data.len() - 1);
        let count = (self.data.len() - first).min(len);
        (&self.data[first..first + count], &self.data[..len - count])
    }
    pub fn append(&mut self, bytes: &[u8]) {
        self.write_at(self.used, bytes);
    }

    /// Offsets are relative to the queue front. Receive tracks which gaps
    /// have been filled and only publishes the contiguous prefix to readers.
    pub fn write_at(&mut self, offset: usize, bytes: &[u8]) {
        debug_assert!(offset + bytes.len() <= self.data.len());
        debug_assert!(!bytes.is_empty());
        let start = (self.start + offset) & (self.data.len() - 1);
        let n = bytes.len().min(self.data.len() - start);
        self.data[start..start + n].copy_from_slice(&bytes[..n]);
        self.data[..bytes.len() - n].copy_from_slice(&bytes[n..]);
        self.used = self.used.max(offset + bytes.len());
    }
    // Use existing TX space first if the ring cannot grow. A full ring
    // already has data to ACK, so the stream can wait on its writer waker.
    fn writable(&mut self, requested: usize) -> io::Result<usize> {
        // A slow application can pin a full retransmit ring on every flow.
        // Keep the last 8 MiB of each device available for traffic in the
        // other direction and for the first 64 KiB of a short response.
        const SMALL: usize = 64 * 1024;
        const HEADROOM: usize = 8 * 1024 * 1024;
        let target = self.used + requested;
        let floor = if target > SMALL { HEADROOM } else { 0 };
        if !self.try_grow(target, floor)? {
            if target > SMALL && self.data.len() < SMALL {
                self.try_grow(SMALL, 0)?;
            }
            if self.data.is_empty() {
                // An empty new queue has no outstanding ACK to wake it.
                self.reserve(512)?;
            }
        }
        Ok(requested.min(self.data.len() - self.used))
    }
    fn spare(&mut self, limit: usize) -> io::Result<&mut [u8]> {
        let min = 8192.min(limit - self.used);
        if self.writable(min)? == 0 {
            return Ok(&mut []);
        }
        let offset = (self.start + self.used) & (self.data.len() - 1);
        let n = (self.data.len() - self.used)
            .min(self.data.len() - offset)
            .min(limit - self.used)
            .min(65536);
        Ok(&mut self.data[offset..offset + n])
    }
}
impl Drop for Queue {
    fn drop(&mut self) {
        self.budget.fetch_add(self.data.len(), Ordering::Relaxed);
    }
}

pub(super) struct Buffers {
    pub rx: Queue,
    pub(super) upload: Option<Box<Upload>>,
    /// Contiguous bytes in upload followed by the contiguous prefix of rx.
    /// Anything past this point in the ring can contain gaps.
    pub readable: usize,
    pub tx: Queue,
    pub rx_limit: usize,
    /// Fixed device limit, independent of how much other streams currently hold.
    memory_limit: usize,
    pub tx_limit: usize,
    pub eof: bool,
    pub shutdown: bool,
    pub dropped: bool,
    pub error: Option<io::ErrorKind>,
    pub reader: Option<Waker>,
    pub writer: Option<Waker>,
    pub notified: bool,
    pub notify_at: Option<usize>,
}
impl Buffers {
    pub fn new(rx_limit: usize, tx_limit: usize, budget: Budget, memory_limit: usize) -> Self {
        Self {
            rx: Queue::new(budget.clone()),
            upload: None,
            tx: Queue::new(budget),
            readable: 0,
            rx_limit,
            memory_limit,
            tx_limit,
            eof: false,
            shutdown: false,
            dropped: false,
            error: None,
            reader: None,
            writer: None,
            notified: false,
            notify_at: None,
        }
    }

    pub(super) fn ring_prefix(&self) -> usize {
        self.readable - self.upload.as_ref().map_or(0, |u| u.len())
    }
    /// Reopen a pressured receive window at a size this ring can hold.
    /// No reservation here: a racing allocation may still require a retry.
    pub(super) fn retry_limit(&self) -> usize {
        let bytes = self.rx.data.len() + self.rx.budget.load(Ordering::Relaxed);
        // An empty queue needs a nonzero opportunity to retransmit even
        // while all the memory is owned by a different connection.
        let floor = if self.rx.data.is_empty() {
            self.memory_limit.min(65536)
        } else {
            512
        };
        1usize << bytes.max(floor).ilog2()
    }

    pub(super) fn reserve_rx(&mut self, size: usize) -> io::Result<bool> {
        if self.rx.try_grow(size, 0)? {
            return Ok(true);
        }
        // The relay can drain the contiguous prefix and a neighbor can
        // release its allocation. Neither can make an oversized gap fit.
        // Leave recoverable segments unacknowledged in both upload modes.
        // Owned uploads already tolerate missing out-of-order input:
        // the ordered retry can bypass this ring via the block queue.
        if self.upload.is_none()
            && Queue::capacity_for(size - self.ring_prefix()) > self.memory_limit
        {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "TUN TCP receive span exceeds device budget",
            ));
        }
        Ok(false)
    }
    pub(super) fn append_rx(&mut self, data: &[u8]) -> io::Result<bool> {
        // A nonempty ring may contain an older prefix or a gap. Never
        // move subsequent data in front of it.
        if self.rx.len() == 0
            && let Some(u) = &mut self.upload
            && u.push(data)?
        {
            // The block queue took the new prefix. No holes or older bytes remain in
            // the ring, so it need not retain a second bulk allocation.
            if self.rx.data.len() >= super::upload::BLOCK {
                self.rx.release();
            }
            return Ok(true);
        }
        if !self.reserve_rx(self.rx.len() + data.len())? {
            return Ok(false);
        }
        self.rx.append(data);
        Ok(true)
    }

    pub fn wake_reader(&mut self) {
        if let Some(w) = self.reader.take() {
            w.wake();
        }
    }
    pub fn wake_writer(&mut self) {
        if let Some(w) = self.writer.take() {
            w.wake();
        }
    }
    pub fn fail(&mut self, err: io::ErrorKind) {
        self.error = Some(err);
        self.readable = 0;
        self.upload = None;
        self.rx.release();
        self.tx.release();
        self.wake_reader();
        self.wake_writer();
    }
}

pub(super) type Shared = Arc<Mutex<Buffers>>;
pub(super) type Wake = (Key, u64);

/// A passive TCP connection. Reads and writes are nonblocking. Dropping
/// an unfinished stream schedules a reset. Use [`Self::close_write`] for FIN.
/// With `tokio` enabled this also implements `AsyncRead` and `AsyncWrite`.
pub struct Stream {
    pub(super) buffers: Shared,
    pub(super) wake: Sender<Wake>,
    pub(super) id: Wake,
}
impl Stream {
    fn notify(&self, b: &mut Buffers) {
        // At most one outstanding notification per live stream. The generation
        // prevents a late wake from being applied to a reused 4-tuple.
        if !b.notified {
            b.notified = true;
            if self.wake.send(self.id).is_err() {
                b.fail(io::ErrorKind::ConnectionAborted);
            }
        }
    }

    fn consumed(&self, b: &mut Buffers, n: usize) {
        b.rx.discard(n);
        self.advance(b, n)
    }
    fn advance(&self, b: &mut Buffers, n: usize) {
        b.readable -= n;
        if b.eof && b.readable == 0 {
            b.upload = None;
            b.rx.release();
        }
        if b.notify_at.is_some_and(|target| b.readable <= target) {
            b.notify_at = None;
            self.notify(b);
        }
    }

    /// Try a read without registering an asynchronous waker. Returns zero
    /// on EOF or for an empty buffer, and WouldBlock when no data is ready.
    pub fn try_read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        nonblocking(self.read_into(None, dst.len(), |a, b| {
            dst[..a.len()].copy_from_slice(a);
            dst[a.len()..a.len() + b.len()].copy_from_slice(b);
        }))
    }

    /// Enqueue as much as fits. A full ring returns WouldBlock until ACKs
    /// free space. A short write leaves the unaccepted suffix with the caller.
    pub fn try_write(&mut self, src: &[u8]) -> io::Result<usize> {
        nonblocking(self.write_from(None, std::iter::once(src)))
    }

    /// Queue FIN after all bytes accepted so far. The read half stays open.
    pub fn close_write(&mut self) -> io::Result<()> {
        let mut b = self.buffers.lock().unwrap();
        if let Some(e) = b.error {
            return Err(e.into());
        }
        if !b.shutdown {
            b.shutdown = true;
            self.notify(&mut b);
        }
        Ok(())
    }

    /// Switch to a relay that can write directly out of the receive ring
    /// and fill the transmit ring without an intermediate buffer.
    pub fn into_relay(self, mode: UploadMode) -> Relay {
        if mode == UploadMode::Owned {
            let mut b = self.buffers.lock().unwrap();
            b.upload = Some(Box::new(Upload::new(b.rx.budget.clone())));
        }
        Relay(self)
    }

    fn read_into(
        &self,
        cx: Option<&Context<'_>>,
        capacity: usize,
        copy: impl FnOnce(&[u8], &[u8]),
    ) -> Poll<io::Result<usize>> {
        if capacity == 0 {
            return Poll::Ready(Ok(0));
        }
        let mut b = self.buffers.lock().unwrap();
        if let Some(e) = b.error {
            return Poll::Ready(Err(e.into()));
        }
        if b.readable == 0 {
            if b.eof {
                return Poll::Ready(Ok(0));
            }
            if let Some(cx) = cx {
                register(&mut b.reader, cx);
            }
            return Poll::Pending;
        }
        let n = capacity.min(b.readable);
        let (first, second) = b.rx.slices(0, n);
        copy(first, second);
        self.consumed(&mut b, n);
        Poll::Ready(Ok(n))
    }

    fn write_from<'a>(
        &self,
        cx: Option<&Context<'_>>,
        src: impl Iterator<Item = &'a [u8]>,
    ) -> Poll<io::Result<usize>> {
        let mut b = self.buffers.lock().unwrap();
        if let Some(err) = b.error {
            return Poll::Ready(Err(err.into()));
        }
        if b.shutdown {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let mut wrote = 0;
        for slice in src {
            if slice.is_empty() {
                continue;
            }
            let used = b.tx.len();
            let requested = slice.len().min(b.tx_limit - used);
            let n = match b.tx.writable(requested) {
                Ok(n) => n,
                Err(_) if wrote != 0 => break,
                Err(e) => {
                    b.fail(e.kind());
                    self.notify(&mut b);
                    return Poll::Ready(Err(e));
                }
            };
            if n == 0 {
                if wrote != 0 {
                    break;
                }
                if let Some(cx) = cx {
                    register(&mut b.writer, cx);
                }
                return Poll::Pending;
            }
            b.tx.append(&slice[..n]);
            wrote += n;
            if n < slice.len() {
                break;
            }
        }
        if wrote > 0 {
            self.notify(&mut b);
        }
        Poll::Ready(Ok(wrote))
    }
}
fn register(slot: &mut Option<Waker>, cx: &Context<'_>) {
    if !slot.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
        *slot = Some(cx.waker().clone());
    }
}

fn nonblocking(result: Poll<io::Result<usize>>) -> io::Result<usize> {
    match result {
        Poll::Ready(r) => r,
        Poll::Pending => Err(io::ErrorKind::WouldBlock.into()),
    }
}

#[cfg(feature = "tokio")]
impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.read_into(Some(cx), dst.remaining(), |first, second| {
            dst.put_slice(first);
            dst.put_slice(second);
        })
        .map_ok(|_| ())
    }
}
#[cfg(feature = "tokio")]
impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.write_from(Some(cx), std::iter::once(src))
    }
    fn is_write_vectored(&self) -> bool {
        true
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        src: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.write_from(Some(cx), src.iter().map(|b| &b[..]))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        // Bytes have already entered the bounded TCP send queue.
        Poll::Ready(
            self.buffers
                .lock()
                .unwrap()
                .error
                .map_or(Ok(()), |e| Err(e.into())),
        )
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.close_write())
    }
}
impl Drop for Stream {
    fn drop(&mut self) {
        let mut b = self.buffers.lock().unwrap();
        b.dropped = true;
        b.reader = None;
        b.writer = None;
        self.notify(&mut b);
    }
}

/// How a relay accepts bytes from the application.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UploadMode {
    /// Borrow each slice for one call.
    Borrowed,
    /// Also accept owned blocks when the receive queue and budget allow it.
    Owned,
}

/// Data offered to a nonblocking transport writer.
pub enum Chunk<'a> {
    /// Return the number of bytes accepted from this slice.
    Borrowed(&'a [u8]),
    /// Remove exactly the accepted prefix (for example with `split_to`)
    /// and return its length. Leave this unchanged on Pending or error.
    Owned(&'a mut bytes::Bytes),
}

/// Direct access to a stream's queues. Callbacks run synchronously under
/// the queue lock. They must not block, reenter the stream, or retain borrows.
pub struct Relay(Stream);

impl Relay {
    /// Hand a contiguous prefix to the transport. Return zero at application
    /// EOF. The unaccepted suffix stays in place on Pending or a short write.
    pub fn poll_upload(
        &mut self,
        cx: &mut Context<'_>,
        write: impl FnOnce(&mut Context<'_>, Chunk<'_>) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let mut b = self.0.buffers.lock().unwrap();
        if let Some(e) = b.error {
            return Poll::Ready(Err(e.into()));
        }
        if b.readable == 0 {
            if b.eof {
                return Poll::Ready(Ok(0));
            }
            register(&mut b.reader, cx);
            return Poll::Pending;
        }
        if let Some(upload) = &mut b.upload
            && upload.len() != 0
        {
            let n = match std::task::ready!(upload.write(|chunk| write(cx, Chunk::Owned(chunk)))) {
                Ok(n) => n,
                Err(e) => {
                    // A broken writer may already have consumed bytes. Do
                    // not expose a partially changed queue on a later poll.
                    b.fail(e.kind());
                    self.0.notify(&mut b);
                    return Poll::Ready(Err(e));
                }
            };
            self.0.advance(&mut b, n);
            return Poll::Ready(Ok(n));
        }
        let (data, _) = b.rx.slices(0, b.readable.min(32768));
        let n = std::task::ready!(write(cx, Chunk::Borrowed(data)))?;
        if n == 0 {
            return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
        }
        if n > data.len() {
            return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
        }
        self.0.consumed(&mut b, n);
        Poll::Ready(Ok(n))
    }

    /// Read directly into available space in the retransmission ring.
    /// A zero-length successful read signals EOF and queues FIN.
    pub fn poll_download(
        &mut self,
        cx: &mut Context<'_>,
        read: impl FnOnce(&mut Context<'_>, &mut [u8]) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let mut b = self.0.buffers.lock().unwrap();
        if let Some(e) = b.error {
            return Poll::Ready(Err(e.into()));
        }
        if b.shutdown {
            return Poll::Ready(Ok(0));
        }
        let limit = b.tx_limit;
        if b.tx.len() == limit {
            register(&mut b.writer, cx);
            return Poll::Pending;
        }
        let spare = b.tx.spare(limit)?;
        if spare.is_empty() {
            register(&mut b.writer, cx);
            return Poll::Pending;
        }
        let n = std::task::ready!(read(cx, spare))?;
        if n > spare.len() {
            return Poll::Ready(Err(io::ErrorKind::InvalidData.into()));
        }
        b.tx.used += n;
        if n == 0 {
            b.shutdown = true;
        }
        self.0.notify(&mut b);
        Poll::Ready(Ok(n))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocation_error_refunds_credit_and_is_not_reported_as_pressure() {
        // Vec cannot hold more than isize::MAX bytes, even with ample credit.
        let budget = Arc::new(AtomicUsize::new(usize::MAX));
        let mut b = Buffers::new(65535, 65535, budget.clone(), usize::MAX);
        let err = b.reserve_rx(isize::MAX as usize + 1).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::OutOfMemory);
        assert_eq!(budget.load(Ordering::Relaxed), usize::MAX);
        assert_eq!(b.rx.len(), 0);
    }
}
