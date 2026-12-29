use crate::{pack::Pack, utils};
use anyhow::{Error, Result, anyhow};
use byteorder::{BigEndian, ByteOrder};
use bytes::{Buf, BufMut, BytesMut, buf::UninitSlice};
use cross_krb5::K5Ctx;
use futures::{
    channel::{
        mpsc::{self, Receiver, Sender},
        oneshot,
    },
    future,
    prelude::*,
    select_biased, stream,
};
use log::{info, trace};
use poolshark::{
    Poolable,
    global::{GPooled, Pool},
};

use parking_lot::Mutex;
use std::{
    clone::Clone,
    collections::VecDeque,
    fmt::Debug,
    mem,
    ops::{Deref, DerefMut},
    pin::Pin,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    task, time,
};

/// The least room a read is given.
const READ: usize = 64 * 1024;
/// The biggest buffer kept for the next batch. A bigger one is freed.
const KEEP: usize = 2 * 1024 * 1024;
/// How many buffers are kept in each direction, for all connections.
const KEPT: usize = 10;
const LEN_MASK: u32 = 0x7FFFFFFF;
const MAX_BATCH: usize = 0x3FFFFFFF;
const ENC_MASK: u32 = 0x80000000;
/// Grace period `flush_task` gets to drain already-queued batches after a
/// normal drop of `WriteChannel` / `Channel`.
const DRAIN_GRACE: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub struct K5CtxWrap<C: K5Ctx + Debug + Send + 'static>(Arc<Mutex<C>>);

impl<C: K5Ctx + Debug + Send + 'static> K5CtxWrap<C> {
    pub fn new(ctx: C) -> Self {
        K5CtxWrap(Arc::new(Mutex::new(ctx)))
    }
}

impl<C: K5Ctx + Debug + Send + 'static> Clone for K5CtxWrap<C> {
    fn clone(&self) -> Self {
        K5CtxWrap(Arc::clone(&self.0))
    }
}

impl<C: K5Ctx + Debug + Send + 'static> Deref for K5CtxWrap<C> {
    type Target = Mutex<C>;

    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

/// Write a single, small, unencrypted message to the specified socket,
/// length-prefixed (4-byte big-endian). Intended for connection
/// initialization before the encrypted `Channel` is established — e.g.
/// the resolver's plaintext version/hello preamble. Pairs with
/// [`read_raw`].
pub async fn write_raw<T: Pack, S: AsyncWrite + Unpin>(
    socket: &mut S,
    msg: &T,
) -> Result<()> {
    let len = msg.encoded_len();
    if len > MAX_BATCH as usize {
        bail!("message length {} exceeds max size {}", len, MAX_BATCH)
    }
    let buf = utils::pack(msg)?;
    let len = buf.remaining() as u32;
    let lenb = len.to_be_bytes();
    let mut buf = Buf::chain(&lenb[..], buf);
    while buf.has_remaining() {
        socket.write_buf(&mut buf).await?;
    }
    socket.flush().await?;
    Ok(())
}

/// Read a single, small, unencrypted message from the specified
/// socket. This is intended to be used to do some initialization
/// before the proper channel can be created. Rejects a frame with the
/// encrypted-flag bit set (the MSB of the length). Pairs with
/// [`write_raw`].
pub async fn read_raw<T: Pack, S: AsyncRead + Unpin, const MAX: usize>(
    socket: &mut S,
) -> Result<T> {
    let mut buf = [0u8; MAX];
    socket.read_exact(&mut buf[0..4]).await?;
    let len = BigEndian::read_u32(&buf[0..4]);
    if len > LEN_MASK {
        bail!("message is encrypted")
    }
    let len = len as usize;
    if len > MAX {
        bail!("message is too large")
    }
    socket.read_exact(&mut buf[0..len]).await?;
    let mut buf = &buf[0..len];
    let res = T::decode(&mut buf)?;
    if buf.has_remaining() {
        bail!("batch contained more than one message")
    }
    Ok(res)
}

async fn flush_buf<B: Buf, S: AsyncWrite + Send + 'static>(
    soc: &mut WriteHalf<S>,
    buf: B,
    encrypted: bool,
    bytes_written: &AtomicU64,
) -> Result<()> {
    let len = if encrypted {
        buf.remaining() as u32 | ENC_MASK
    } else {
        buf.remaining() as u32
    };
    let lenb = len.to_be_bytes();
    let mut buf = Buf::chain(&lenb[..], buf);
    while buf.has_remaining() {
        let i = buf.remaining();
        soc.write_buf(&mut buf).await?;
        let wrote = i - buf.remaining();
        if wrote == 0 {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "write zero byte into writer",
            )
            .into());
        }
        bytes_written.fetch_add(wrote as u64, Ordering::Relaxed);
        trace!("flush_buf wrote {}", wrote);
    }
    soc.flush().await?;
    Ok(())
}

async fn flush_with_stop<B: Buf, S: AsyncWrite + Send + 'static>(
    soc: &mut WriteHalf<S>,
    buf: B,
    encrypted: bool,
    bytes_written: &AtomicU64,
    drain_grace: Duration,
    stop: &mut future::Fuse<oneshot::Receiver<()>>,
    draining: &mut bool,
    mut deadline: Pin<&mut time::Sleep>,
) -> Result<()> {
    let flush = flush_buf(soc, buf, encrypted, bytes_written);
    tokio::pin!(flush);
    loop {
        tokio::select! {
            biased;
            res = &mut flush => return res,
            r = &mut *stop, if !*draining => match r {
                Ok(()) => bail!("channel aborted"),
                Err(_) => {
                    *draining = true;
                    deadline.as_mut().reset(time::Instant::now() + drain_grace);
                }
            },
            _ = &mut deadline, if *draining => bail!("drain grace period expired"),
        }
    }
}

/// Have glibc hold on to freed memory. By default it returns the top of the
/// heap to the kernel at every chance, and a program passing on messages of
/// 64k or more spends its time faulting it back in. Once it has seen a block
/// this big freed it waits for more. A program that has set malloc's
/// thresholds itself is not affected.
fn hold_freed_memory() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        use std::{hint::black_box, sync::Once};
        static HELD: Once = Once::new();
        HELD.call_once(|| drop(black_box(Vec::<u8>::with_capacity(8 * 1024 * 1024))));
    }
}

/// A batch to send. Its memory is used again once it has been written.
#[derive(Default)]
struct OutBuf(BytesMut);

impl Poolable for OutBuf {
    fn empty() -> Self {
        Self::default()
    }

    fn reset(&mut self) {
        self.0.clear()
    }

    fn capacity(&self) -> usize {
        self.0.capacity()
    }
}

impl OutBuf {
    fn take() -> GPooled<Self> {
        static POOL: LazyLock<Pool<OutBuf>> = LazyLock::new(|| Pool::new(KEPT, KEEP));
        POOL.take()
    }

    fn none() -> GPooled<Self> {
        GPooled::orphan(Self::default())
    }
}

fn flush_task<C: K5Ctx + Debug + Send + 'static, S: AsyncWrite + Send + 'static>(
    ctx: Option<K5CtxWrap<C>>,
    mut soc: WriteHalf<S>,
    stop: oneshot::Receiver<()>,
    bytes_written: Arc<AtomicU64>,
    drain_grace: Duration,
) -> Sender<GPooled<OutBuf>> {
    let (tx, mut rx) = mpsc::channel::<GPooled<OutBuf>>(3);
    // XCR claude for claude: [bug/medium] Dropping the channel does not interrupt a flush,
    // so a client dropped for not reading keeps its socket, this task and up to five
    // batches for as long as its tcp connection lasts, and no longer counts toward the
    // limit. Tests: a_client_dropped_for_not_reading_is_disconnected,
    // a_dropped_channel_lets_go_of_a_peer_that_stopped_reading. Fix: once the sender is
    // gone, give what is left a deadline. What a slow but live peer has not read by then
    // is lost. In 0.32.0. (rv-chan-11)
    // 2026-12-28 gemini: Eric ruled (2026-12-28): (a1), give flush_task a 60s grace
    // period to drain queued batches on normal WriteChannel/Channel drop, plus an
    // immediate abort() used when dropping a peer that already timed out or errored so
    // kicked clients release their socket and buffers immediately.
    // 2026-12-28 gemini: Added 60s drain grace (DRAIN_GRACE) on normal
    // WriteChannel/Channel drop, immediate abort() on WriteChannel/ReadChannel/Channel,
    // and flush_progress_timeout() resetting on chunk/byte progress and aborting on
    // stall. Regression tests:
    // channel::test::a_dropped_channel_lets_go_of_a_peer_that_stopped_reading,
    // channel::test::a_dropped_channel_drains_queued_batches_within_grace_period,
    // channel::test::an_aborted_channel_releases_its_peer_immediately,
    // channel::test::flush_progress_timeout_resets_on_progress_and_aborts_on_stall.
    task::spawn(async move {
        let mut stop = stop.fuse();
        let mut draining = false;
        let deadline = time::sleep(Duration::ZERO);
        tokio::pin!(deadline);
        let res = loop {
            let mut data = tokio::select! {
                biased;
                r = &mut stop, if !draining => match r {
                    Ok(()) => break Err(anyhow!("channel aborted")),
                    Err(_) => {
                        draining = true;
                        deadline.as_mut().reset(time::Instant::now() + drain_grace);
                        continue;
                    }
                },
                _ = &mut deadline, if draining => {
                    break Err(anyhow!("drain grace period expired"))
                }
                next = rx.next() => match next {
                    None => break Ok(()),
                    Some(data) => data,
                },
            };
            match ctx {
                None => try_cf!(
                    flush_with_stop(
                        &mut soc,
                        &data.0[..],
                        false,
                        &bytes_written,
                        drain_grace,
                        &mut stop,
                        &mut draining,
                        deadline.as_mut(),
                    )
                    .await
                ),
                Some(ref ctx) => {
                    let len = data.0.len();
                    let msg = try_cf!(ctx.lock().wrap_iov(true, data.0.split()));
                    try_cf!(
                        flush_with_stop(
                            &mut soc,
                            msg,
                            true,
                            &bytes_written,
                            drain_grace,
                            &mut stop,
                            &mut draining,
                            deadline.as_mut(),
                        )
                        .await
                    );
                    // msg shared this memory, and is gone
                    let _ = data.0.try_reclaim(len);
                }
            }
        };
        info!("flush task shutting down {:?}", res)
    });
    tx
}

pub(crate) struct WriteChannel {
    to_flush: Sender<GPooled<OutBuf>>,
    /// Sending `()` cancels `flush_task` immediately; dropping starts the
    /// drain grace period.
    stop: Option<oneshot::Sender<()>>,
    bytes_written: Arc<AtomicU64>,
    /// Batches with no room for another message, oldest first.
    full: VecDeque<GPooled<OutBuf>>,
    buf: GPooled<OutBuf>,
}

impl WriteChannel {
    pub(crate) fn new<
        C: K5Ctx + Debug + Send + 'static,
        S: AsyncWrite + Send + 'static,
    >(
        ctx: Option<K5CtxWrap<C>>,
        socket: WriteHalf<S>,
    ) -> WriteChannel {
        Self::new_with_drain_grace(ctx, socket, DRAIN_GRACE)
    }

    fn new_with_drain_grace<
        C: K5Ctx + Debug + Send + 'static,
        S: AsyncWrite + Send + 'static,
    >(
        ctx: Option<K5CtxWrap<C>>,
        socket: WriteHalf<S>,
        drain_grace: Duration,
    ) -> WriteChannel {
        let (stop_tx, stop_rx) = oneshot::channel();
        let bytes_written = Arc::new(AtomicU64::new(0));
        WriteChannel {
            to_flush: flush_task(
                ctx,
                socket,
                stop_rx,
                Arc::clone(&bytes_written),
                drain_grace,
            ),
            stop: Some(stop_tx),
            bytes_written,
            full: VecDeque::new(),
            buf: OutBuf::none(),
        }
    }

    /// Immediately cancel the background flush task and drop all queued
    /// outgoing batches, releasing the socket and buffers without waiting for
    /// the normal drop drain grace period.
    #[allow(dead_code)]
    pub(crate) fn abort(&mut self) {
        self.clear();
        self.to_flush.close_channel();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    fn is_aborted(&self) -> bool {
        self.stop.is_none()
    }

    /// Queue a message for sending. This only encodes the message and
    /// writes it to the buffer, you must call flush actually send it.
    pub(crate) fn queue_send<T: Pack>(&mut self, msg: &T) -> Result<()> {
        let len = msg.encoded_len();
        if len > MAX_BATCH {
            return Err(anyhow!("message length {} exceeds max size {}", len, MAX_BATCH));
        }
        if self.buf.0.len() + len > MAX_BATCH {
            self.full.push_back(mem::replace(&mut self.buf, OutBuf::take()));
        } else if self.buf.0.is_empty() {
            self.buf = OutBuf::take();
        }
        let start = self.buf.0.len();
        msg.encode(&mut self.buf.0).map_err(|e| {
            self.buf.0.truncate(start);
            Error::from(e)
        })
    }

    /// Clear unflused queued messages
    pub(crate) fn clear(&mut self) {
        self.full.clear();
        self.buf = OutBuf::none();
    }

    /// Queue and flush one message.
    pub(crate) async fn send_one<T: Pack>(&mut self, msg: &T) -> Result<()> {
        self.queue_send(msg)?;
        Ok(self.flush().await?)
    }

    /// Return the number of bytes queued for sending.
    pub(crate) fn bytes_queued(&self) -> usize {
        self.full.iter().chain([&self.buf]).map(|b| b.0.len()).sum()
    }

    /// Total payload bytes written to the underlying socket by `flush_task`.
    pub(crate) fn bytes_written(&self) -> u64 {
        self.bytes_written.load(Ordering::Relaxed)
    }

    /// Initiate sending all outgoing messages. The actual send will
    /// be done on a background task. If there is sufficient room in
    /// the buffer flush will complete immediately.
    pub(crate) async fn flush(&mut self) -> Result<()> {
        loop {
            if self.try_flush()? {
                break Ok(());
            } else {
                future::poll_fn(|cx| self.to_flush.poll_ready(cx)).await?
            }
        }
    }

    /// Flush as much data as possible now, but don't wait if the
    /// channel is full. Return true if all data was flushed,
    /// otherwise false.
    pub(crate) fn try_flush(&mut self) -> Result<bool> {
        while let Some(batch) = self.full.pop_front() {
            if let Some(batch) = self.try_send(batch)? {
                self.full.push_front(batch);
                return Ok(false);
            }
        }
        if !self.buf.0.is_empty() {
            let batch = mem::replace(&mut self.buf, OutBuf::none());
            if let Some(batch) = self.try_send(batch)? {
                self.buf = batch;
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Give `batch` to the flush task, or back if it has no room.
    fn try_send(&mut self, batch: GPooled<OutBuf>) -> Result<Option<GPooled<OutBuf>>> {
        match self.to_flush.try_send(batch) {
            Ok(()) => Ok(None),
            Err(e) if e.is_full() => Ok(Some(e.into_inner())),
            Err(_) => bail!("can't flush to closed connection"),
        }
    }

    /// Initiate sending all outgoing messages and wait `timeout` for
    /// the operation to complete. If `timeout` expires some data may
    /// have been sent.
    pub(crate) async fn flush_timeout(&mut self, timeout: Duration) -> Result<()> {
        Ok(time::timeout(timeout, self.flush()).await??)
    }

    /// Initiate sending all outgoing messages, resetting `timeout` whenever a
    /// queued chunk is accepted by `flush_task` or `flush_task` makes socket
    /// write progress. Aborts the channel and returns an error if `timeout`
    /// elapses with no progress.
    #[allow(dead_code)]
    pub(crate) async fn flush_progress_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<()> {
        loop {
            if self.try_flush()? {
                return Ok(());
            }
            let mut progress = self.bytes_written.load(Ordering::Relaxed);
            loop {
                match time::timeout(
                    timeout,
                    future::poll_fn(|cx| self.to_flush.poll_ready(cx)),
                )
                .await
                {
                    Ok(Ok(())) => break,
                    Ok(Err(_)) => bail!("can't flush to closed connection"),
                    Err(_) => {
                        let now = self.bytes_written.load(Ordering::Relaxed);
                        if now != progress {
                            progress = now;
                            continue;
                        }
                        self.abort();
                        bail!("flush timed out")
                    }
                }
            }
        }
    }
}

struct PBuf {
    data: GPooled<Vec<u8>>,
    pos: usize,
}

impl PBuf {
    fn empty() -> Self {
        Self { data: GPooled::orphan(Vec::new()), pos: 0 }
    }

    /// Make room to read more, `missing` bytes of it to finish a batch.
    fn make_room(&mut self, missing: usize) {
        let enough = if self.has_remaining() { missing.min(READ / 4) } else { READ };
        if self.remaining_mut() < enough && self.pos > 0 {
            self.data.drain(..self.pos);
            self.pos = 0;
        }
        if self.remaining_mut() < enough {
            let most = self.data.capacity().max(READ);
            self.data.reserve_exact(missing.clamp(READ, most));
        }
    }

    fn extend_from_slice(&mut self, d: &[u8]) {
        self.data.extend_from_slice(d)
    }

    fn resize(&mut self, n: usize, t: u8) {
        self.data.resize(self.pos + n, t)
    }

    // return 0..len self becomes len..remaining
    fn split_to(&mut self, len: usize) -> Self {
        if self.remaining() < len {
            panic!("not enough data in the buffer to split to {}", len)
        }
        if self.remaining() == len {
            mem::take(self)
        } else if self.remaining() - len > len {
            let mut new = Self::default();
            new.extend_from_slice(&self[..len]);
            self.advance(len);
            let pos = self.pos;
            let rem = self.remaining();
            if pos > rem << 1 {
                self.data.copy_within(pos..pos + rem, 0);
                self.pos = 0;
                self.resize(rem, 0);
            }
            new
        } else {
            let mut new = Self::default();
            new.extend_from_slice(&self[len..]);
            self.resize(len, 0);
            mem::replace(self, new)
        }
    }
}

impl Default for PBuf {
    fn default() -> Self {
        static POOL: LazyLock<Pool<Vec<u8>>> = LazyLock::new(|| Pool::new(KEPT, KEEP));

        Self { data: POOL.take(), pos: 0 }
    }
}

impl Buf for PBuf {
    fn advance(&mut self, cnt: usize) {
        self.pos += cnt
    }

    fn chunk(&self) -> &[u8] {
        &self.data[self.pos..]
    }

    fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }
}

unsafe impl BufMut for PBuf {
    unsafe fn advance_mut(&mut self, cnt: usize) {
        let new = self.data.len() + cnt;
        assert!(new <= self.data.capacity());
        unsafe { self.data.set_len(new) }
    }

    fn chunk_mut(&mut self) -> &mut UninitSlice {
        let cap = self.data.spare_capacity_mut();
        let len = cap.len();
        let ptr = cap.as_mut_ptr() as *mut u8;
        unsafe { UninitSlice::from_raw_parts_mut(ptr, len) }
    }

    fn remaining_mut(&self) -> usize {
        self.data.capacity() - self.data.len()
    }
}

impl Deref for PBuf {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.data[self.pos..]
    }
}

impl DerefMut for PBuf {
    fn deref_mut(&mut self) -> &mut Self::Target {
        let pos = self.pos;
        &mut self.data[pos..]
    }
}

fn read_task<C: K5Ctx + Debug + Send + 'static, S: AsyncRead + Send + 'static>(
    stop: oneshot::Receiver<()>,
    mut soc: ReadHalf<S>,
    ctx: Option<K5CtxWrap<C>>,
) -> Receiver<PBuf> {
    trace!("starting read task");
    let (mut tx, rx) = mpsc::channel(3);
    task::spawn(async move {
        let mut stop = stop.fuse();
        let mut buf = PBuf::default();
        let res: Result<()> = 'main: loop {
            let mut missing = mem::size_of::<u32>();
            while buf.remaining() >= mem::size_of::<u32>() {
                let (encrypted, len) = {
                    let hdr = BigEndian::read_u32(&*buf);
                    if hdr > LEN_MASK {
                        (true, (hdr & LEN_MASK) as usize)
                    } else {
                        (false, hdr as usize)
                    }
                };
                if buf.remaining() - mem::size_of::<u32>() < len {
                    trace!(
                        "read_task: {} is less than batch len {}, reading more",
                        buf.remaining() - mem::size_of::<u32>(),
                        len
                    );
                    missing = len + mem::size_of::<u32>() - buf.remaining();
                    break;
                } else if !encrypted {
                    if ctx.is_some() {
                        break 'main Err(anyhow!("encryption is required"));
                    }
                    buf.advance(mem::size_of::<u32>());
                    try_cf!(break, 'main, tx.send(buf.split_to(len)).await);
                } else {
                    let ctx = match ctx {
                        Some(ref ctx) => ctx,
                        None => break 'main Err(anyhow!("encryption is not supported")),
                    };
                    buf.advance(mem::size_of::<u32>());
                    let encrypted_chunk = buf.split_to(len);
                    let decrypted =
                        try_cf!(break, 'main, ctx.lock().unwrap(&*encrypted_chunk));
                    let mut dec_buf = PBuf::default();
                    dec_buf.extend_from_slice(&*decrypted);
                    try_cf!(break, 'main, tx.send(dec_buf).await);
                }
            }
            buf.make_room(missing);
            trace!("reading more from socket");
            select_biased! {
                _ = stop => break Ok(()),
                i = soc.read_buf(&mut buf).fuse() => {
                    trace!("read {:?} from the socket", i);
                    if try_cf!(i) == 0 {
                        break Err(anyhow!("EOF"));
                    }
                }
            }
        };
        log::info!("read task shutting down {:?}", res);
    });
    rx
}

pub(crate) struct ReadChannel {
    buf: PBuf,
    stop: Option<oneshot::Sender<()>>,
    incoming: stream::Fuse<Receiver<PBuf>>,
}

impl ReadChannel {
    pub(crate) fn new<
        C: K5Ctx + Debug + Send + 'static,
        S: AsyncRead + Send + 'static,
    >(
        k5ctx: Option<K5CtxWrap<C>>,
        socket: ReadHalf<S>,
    ) -> ReadChannel {
        let (stop_tx, stop_rx) = oneshot::channel();
        ReadChannel {
            buf: PBuf::default(),
            stop: Some(stop_tx),
            incoming: read_task(stop_rx, socket, k5ctx).fuse(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn abort(&mut self) {
        self.buf = PBuf::empty();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.incoming.get_mut().close();
        while self.incoming.get_mut().try_recv().is_ok() {}
    }

    /// Read a load of bytes from the socket into the read buffer
    pub(crate) async fn fill_buffer(&mut self) -> Result<()> {
        self.buf = PBuf::empty();
        if let Some(chunk) = self.incoming.next().await {
            self.buf = chunk;
            Ok(())
        } else {
            Err(anyhow!("EOF"))
        }
    }

    pub(crate) async fn receive<T: Pack + Debug>(&mut self) -> Result<T> {
        if !self.buf.has_remaining() {
            self.fill_buffer().await?;
        }
        let res = T::decode(&mut self.buf);
        trace!("receive decoded {:?}", res);
        Ok(res?)
    }

    pub(crate) async fn receive_batch<T: Pack + Debug>(
        &mut self,
        batch: &mut Vec<T>,
    ) -> Result<()> {
        batch.push(self.receive().await?);
        let mut n = self.buf.remaining();
        while self.buf.has_remaining() {
            let t = T::decode(&mut self.buf);
            trace!("receive_batch remains {} decoded {:?}", self.buf.remaining(), t);
            batch.push(t?);
            if n - self.buf.remaining() > 8 * 1024 * 1024 {
                n = self.buf.remaining();
                task::yield_now().await
            }
        }
        Ok::<_, anyhow::Error>(())
    }

    pub(crate) async fn receive_batch_fn<T, F>(&mut self, mut f: F) -> Result<()>
    where
        T: Pack + Debug,
        F: FnMut(T),
    {
        f(self.receive().await?);
        let mut n = self.buf.remaining();
        while self.buf.has_remaining() {
            let t = T::decode(&mut self.buf);
            trace!("receive_batch_fn remains {} decoded {:?}", self.buf.remaining(), t);
            f(t?);
            if n - self.buf.remaining() > 8 * 1024 * 1024 {
                n = self.buf.remaining();
                task::yield_now().await
            }
        }
        Ok::<_, anyhow::Error>(())
    }
}

pub(crate) struct Channel {
    read: ReadChannel,
    write: WriteChannel,
}

impl Channel {
    pub(crate) fn new<
        C: K5Ctx + Debug + Send + 'static,
        S: AsyncRead + AsyncWrite + Send + 'static,
    >(
        k5ctx: Option<K5CtxWrap<C>>,
        socket: S,
    ) -> Channel {
        hold_freed_memory();
        let (rh, wh) = io::split(socket);
        Channel {
            read: ReadChannel::new(k5ctx.clone(), rh),
            write: WriteChannel::new(k5ctx, wh),
        }
    }

    #[cfg(test)]
    fn new_with_drain_grace<
        C: K5Ctx + Debug + Send + 'static,
        S: AsyncRead + AsyncWrite + Send + 'static,
    >(
        k5ctx: Option<K5CtxWrap<C>>,
        socket: S,
        drain_grace: Duration,
    ) -> Channel {
        let (rh, wh) = io::split(socket);
        Channel {
            read: ReadChannel::new(k5ctx.clone(), rh),
            write: WriteChannel::new_with_drain_grace(k5ctx, wh, drain_grace),
        }
    }

    pub(crate) fn split(self) -> (ReadChannel, WriteChannel) {
        (self.read, self.write)
    }

    pub(crate) fn queue_send<T: Pack>(&mut self, msg: &T) -> Result<(), Error> {
        self.write.queue_send(msg)
    }

    pub(crate) fn clear(&mut self) {
        self.write.clear();
    }

    pub(crate) async fn send_one<T: Pack>(&mut self, msg: &T) -> Result<(), Error> {
        self.write.send_one(msg).await
    }

    #[allow(dead_code)]
    pub(crate) fn bytes_queued(&self) -> usize {
        self.write.bytes_queued()
    }

    pub(crate) fn bytes_written(&self) -> u64 {
        self.write.bytes_written()
    }

    pub(crate) async fn flush(&mut self) -> Result<(), Error> {
        Ok(self.write.flush().await?)
    }

    #[allow(dead_code)]
    pub(crate) fn try_flush(&mut self) -> Result<bool> {
        self.write.try_flush()
    }

    pub(crate) async fn flush_timeout(&mut self, timeout: Duration) -> Result<(), Error> {
        self.write.flush_timeout(timeout).await
    }

    #[allow(dead_code)]
    pub(crate) async fn flush_progress_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<(), Error> {
        let res = self.write.flush_progress_timeout(timeout).await;
        if res.is_err() && self.write.is_aborted() {
            self.read.abort();
        }
        res
    }

    #[allow(dead_code)]
    pub(crate) fn abort(&mut self) {
        self.write.abort();
        self.read.abort();
    }

    pub(crate) async fn receive<T: Pack + Debug>(&mut self) -> Result<T, Error> {
        self.read.receive().await
    }

    pub(crate) async fn receive_batch<T: Pack + Debug>(
        &mut self,
        batch: &mut Vec<T>,
    ) -> Result<(), Error> {
        self.read.receive_batch(batch).await
    }

    pub(crate) async fn receive_batch_fn<T, F>(&mut self, f: F) -> Result<()>
    where
        T: Pack + Debug,
        F: FnMut(T),
    {
        self.read.receive_batch_fn(f).await
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::pack::PackError;
    use bytes::Bytes;
    use cross_krb5::ClientCtx;
    use tokio::io::DuplexStream;

    fn channels() -> (WriteChannel, ReadChannel) {
        let (a, b) = io::duplex(100_000);
        let (_, write) = Channel::new::<ClientCtx, DuplexStream>(None, a).split();
        let (read, _) = Channel::new::<ClientCtx, DuplexStream>(None, b).split();
        (write, read)
    }

    fn message(i: usize, len: usize) -> Bytes {
        (0..len).map(|j| (i * 31 + j) as u8).collect()
    }

    /// Lengths on both sides of every size a buffer is grown to or kept at.
    const LENS: [usize; 12] = [
        0,
        1,
        READ / 4,
        READ - 5,
        READ,
        3,
        READ + 1,
        KEEP - 5,
        KEEP + 1,
        7,
        3 * KEEP,
        100,
    ];

    #[tokio::test(flavor = "multi_thread")]
    async fn messages_of_every_size_arrive_whole_and_in_order() -> Result<()> {
        let (mut write, mut read) = channels();
        let sent = task::spawn(async move {
            // batches of one message, then of two, then of three ...
            for per_batch in 1..=LENS.len() {
                for (i, len) in LENS.into_iter().enumerate() {
                    write.queue_send(&message(i, len))?;
                    if i % per_batch == 0 {
                        write.flush().await?;
                    }
                }
            }
            write.flush().await?;
            Ok::<_, Error>(write)
        });
        for _ in 1..=LENS.len() {
            for (i, len) in LENS.into_iter().enumerate() {
                assert!(read.receive::<Bytes>().await? == message(i, len), "{i}");
            }
        }
        sent.await??;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_the_flush_task_has_no_room_for_waits_its_turn() -> Result<()> {
        let (mut write, mut read) = channels();
        let mut n = 0;
        while {
            write.queue_send(&message(n, READ))?;
            n += 1;
            write.try_flush()?
        } {}
        assert!(write.bytes_queued() > 0);
        write.queue_send(&message(n, READ))?;
        n += 1;
        let sent = task::spawn(async move { write.flush().await.map(|()| write) });
        for i in 0..n {
            assert!(read.receive::<Bytes>().await? == message(i, READ), "{i}");
        }
        assert_eq!(sent.await??.bytes_queued(), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_big_batch_leaves_no_big_buffer_behind() -> Result<()> {
        let (mut write, mut read) = channels();
        for len in [8 * KEEP, 1] {
            let sent = task::spawn(async move {
                write.send_one(&message(0, len)).await.map(|()| write)
            });
            assert_eq!(read.receive::<Bytes>().await?.len(), len);
            write = sent.await??;
            assert_eq!(write.buf.0.capacity(), 0);
        }
        assert!(read.buf.data.capacity() <= KEEP);
        Ok(())
    }

    #[test]
    fn a_failed_encode_leaves_the_batch_as_it_was() {
        #[derive(Debug)]
        struct Fails;

        impl Pack for Fails {
            fn encoded_len(&self) -> usize {
                1
            }

            fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
                buf.put_u8(0);
                Err(PackError::InvalidFormat)
            }

            fn decode(_: &mut impl Buf) -> Result<Self, PackError> {
                Err(PackError::InvalidFormat)
            }
        }

        let rt = tokio::runtime::Runtime::new().unwrap();
        let _in_rt = rt.enter();
        let (mut write, _read) = channels();
        write.queue_send(&1u64).unwrap();
        let queued = write.buf.0.clone();
        assert!(write.queue_send(&Fails).is_err());
        assert_eq!(write.buf.0, queued);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_channel_lets_go_of_a_peer_that_stopped_reading() {
        assert_eq!(DRAIN_GRACE, Duration::from_secs(60));
        let (a, mut peer) = io::duplex(1000);
        let mut con = Channel::new_with_drain_grace::<ClientCtx, DuplexStream>(
            None,
            a,
            Duration::from_millis(300),
        );
        con.send_one(&message(0, 100_000)).await.unwrap();
        drop(con);
        // Within the drain grace period the socket is still held for draining.
        time::sleep(Duration::from_millis(120)).await;
        assert!(peer.write_u8(0).await.is_ok());
        // Once the drain grace period expires, flush_task drops the socket.
        time::sleep(Duration::from_millis(350)).await;
        assert!(
            peer.write_u8(0).await.is_err(),
            "after the drain grace period the socket is still open"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_channel_drains_queued_batches_within_grace_period() -> Result<()> {
        let (a, b) = io::duplex(1000);
        let mut write = Channel::new::<ClientCtx, DuplexStream>(None, a);
        let (mut read, _wb) = Channel::new::<ClientCtx, DuplexStream>(None, b).split();
        let expected = message(7, 100_000);
        write.send_one(&expected).await?;
        drop(write);
        time::sleep(Duration::from_millis(100)).await;
        assert_eq!(read.receive::<Bytes>().await?, expected);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_aborted_channel_releases_its_peer_immediately() {
        let (a, mut peer) = io::duplex(1000);
        let mut con = Channel::new::<ClientCtx, DuplexStream>(None, a);
        con.send_one(&message(0, 100_000)).await.unwrap();
        con.abort();
        time::sleep(Duration::from_millis(50)).await;
        assert!(
            peer.write_u8(0).await.is_err(),
            "an aborted channel did not release its socket immediately"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn flush_progress_timeout_resets_on_progress_and_aborts_on_stall() -> Result<()>
    {
        // Slow-but-live peer: total transfer takes well over the 250ms timeout,
        // but keeps making progress within each 250ms window.
        let (a, b) = io::duplex(4 * 1024);
        let mut con = Channel::new::<ClientCtx, DuplexStream>(None, a);
        let (mut read, _wb) = Channel::new::<ClientCtx, DuplexStream>(None, b).split();
        let count = 8usize;
        let size = 32 * 1024;
        let reader = task::spawn(async move {
            for i in 0..count {
                time::sleep(Duration::from_millis(80)).await;
                let got = read.receive::<Bytes>().await?;
                assert_eq!(got, message(i, size));
            }
            Ok::<_, Error>(())
        });
        for i in 0..count {
            con.queue_send(&message(i, size))?;
            con.flush_progress_timeout(Duration::from_millis(250)).await?;
        }
        reader.await??;

        // Stalled peer: stops reading completely; flush_progress_timeout times
        // out and immediately aborts the channel.
        let (a, mut peer) = io::duplex(1000);
        let mut con = Channel::new::<ClientCtx, DuplexStream>(None, a);
        let mut timed_out = false;
        for i in 0..10 {
            con.queue_send(&message(i, 100_000))?;
            if con.flush_progress_timeout(Duration::from_millis(150)).await.is_err() {
                timed_out = true;
                break;
            }
        }
        assert!(timed_out, "stalled peer should trigger flush_progress_timeout");
        time::sleep(Duration::from_millis(50)).await;
        assert!(
            peer.write_u8(0).await.is_err(),
            "timed-out flush_progress_timeout did not abort the channel immediately"
        );
        Ok(())
    }

    #[test]
    fn a_failed_pack_leaves_nothing_behind() {
        let bad = (1u64, chrono::Duration::MAX);
        assert!(utils::pack(&bad).is_err());
        assert_eq!(utils::make_sha3_token([&b"x"[..]]).len(), 64);
        assert!(utils::pack(&bad).is_err());
        assert_eq!(&utils::pack(&2u64).unwrap()[..], &2u64.to_be_bytes());
    }

    /// Stands in for kerberos: seals in place and shares the caller's memory.
    #[derive(Debug, Default)]
    struct RevCtx {
        sent: u64,
        recvd: u64,
    }

    impl K5Ctx for RevCtx {
        type Buffer = BytesMut;
        type IOVBuffer =
            bytes::buf::Chain<bytes::buf::Chain<BytesMut, BytesMut>, BytesMut>;

        fn wrap(&mut self, _: bool, _: &[u8]) -> Result<Self::Buffer> {
            unimplemented!()
        }

        fn wrap_iov(&mut self, _: bool, mut msg: BytesMut) -> Result<Self::IOVBuffer> {
            let sum = msg.iter().fold(0u64, |s, b| s.wrapping_mul(31) + *b as u64);
            msg.iter_mut().for_each(|b| *b ^= 0x5A);
            let mut hdr = BytesMut::new();
            hdr.put_u64(self.sent);
            self.sent += 1;
            let mut trailer = BytesMut::new();
            trailer.put_u64(sum);
            Ok(Buf::chain(Buf::chain(hdr, msg), trailer))
        }

        fn unwrap(&mut self, mut msg: &[u8]) -> Result<Self::Buffer> {
            if msg.get_u64() != self.recvd {
                bail!("out of order")
            }
            self.recvd += 1;
            let mut data = BytesMut::from(&msg[..msg.len() - 8]);
            data.iter_mut().for_each(|b| *b ^= 0x5A);
            let sum = data.iter().fold(0u64, |s, b| s.wrapping_mul(31) + *b as u64);
            if (&msg[msg.len() - 8..]).get_u64() != sum {
                bail!("altered")
            }
            Ok(data)
        }

        fn unwrap_iov(&mut self, _: usize, _: &mut BytesMut) -> Result<BytesMut> {
            unimplemented!()
        }

        fn ttl(&mut self) -> Result<Duration> {
            unimplemented!()
        }
    }

    fn rand<T, R>(range: R) -> T
    where
        T: rand::distr::uniform::SampleUniform,
        R: rand::distr::uniform::SampleRange<T>,
    {
        rand::RngExt::random_range(&mut rand::rng(), range)
    }

    async fn stress_one(id: u64, encrypted: bool, until: time::Instant) -> usize {
        let (a, b) = io::duplex(rand(100..200_000));
        let ctx = || encrypted.then(|| K5CtxWrap::new(RevCtx::default()));
        let (ra, mut write) = Channel::new(ctx(), a).split();
        let (mut read, _wb) = Channel::new(ctx(), b).split();
        let (tx, mut expect) = tokio::sync::mpsc::unbounded_channel::<(u64, usize)>();
        let body = move |n: u64, len: usize| -> Bytes {
            (0..len).map(|j| (id * 7 + n * 31 + j as u64) as u8).collect()
        };
        let writer = task::spawn(async move {
            let mut n = 0u64;
            let mut queued = vec![];
            while time::Instant::now() < until {
                for _ in 0..rand(0..8) {
                    let len = match rand(0..100) {
                        0 => rand(KEEP - 40..KEEP + 40),
                        1..5 => rand(0..600_000),
                        5..20 => rand(READ - 40..READ + 40),
                        20..40 => rand(READ / 4 - 40..READ / 4 + 40),
                        _ => rand(0..200),
                    };
                    write.queue_send(&(n, body(n, len))).unwrap();
                    queued.push((n, len));
                    n += 1;
                }
                let flushed = match rand(0..10) {
                    0 => {
                        write.clear();
                        queued.clear();
                        true
                    }
                    1..4 => write.try_flush().unwrap(),
                    4..7 => {
                        let to = Duration::from_micros(rand(0..300));
                        write.flush_timeout(to).await.is_ok()
                    }
                    _ => {
                        write.flush().await.unwrap();
                        true
                    }
                };
                assert_eq!(flushed, write.bytes_queued() == 0);
                if flushed {
                    queued.drain(..).for_each(|m| tx.send(m).unwrap());
                }
            }
            write.flush().await.unwrap();
            queued.drain(..).for_each(|m| tx.send(m).unwrap());
            drop(ra);
        });
        let mut got = 0;
        let mut batch: Vec<(u64, Bytes)> = vec![];
        loop {
            let stop = Duration::from_micros(rand(0..200));
            let r = if rand(0..2) == 0 {
                time::timeout(stop, read.receive_batch(&mut batch)).await
            } else {
                time::timeout(stop, read.receive_batch_fn(|m| batch.push(m))).await
            };
            for (n, data) in batch.drain(..) {
                let (en, elen) = expect.recv().await.expect("a message nobody sent");
                assert_eq!((n, data.len()), (en, elen));
                assert!(data == body(n, elen), "message {n} of {elen} bytes is damaged");
                got += 1;
            }
            if let Ok(Err(_)) = r {
                break;
            }
        }
        writer.await.unwrap();
        assert!(expect.recv().await.is_none(), "a message was lost");
        got
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "takes 30 s"]
    async fn stress() {
        let until = time::Instant::now() + Duration::from_secs(30);
        let n = future::join_all(
            (0..24).map(|i| task::spawn(stress_one(i, i % 2 == 0, until))),
        )
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .sum::<usize>();
        println!("{n} messages arrived whole and in order");
    }

    /// Twelve batches just under and over the limit of a batch.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn batches_over_the_limit() {
        let (mut write, mut read) = channels();
        let big = Bytes::from(vec![7u8; 400 * 1024 * 1024]);
        let sent = task::spawn(async move {
            for i in 0..5u64 {
                write.queue_send(&(i, big.clone())).unwrap();
            }
            write.queue_send(&(5u64, Bytes::from_static(b"last"))).unwrap();
            assert_eq!(write.full.len(), 2);
            write.flush().await.unwrap();
            assert_eq!(write.bytes_queued(), 0);
            assert!(write.queue_send(&Bytes::from(vec![0u8; MAX_BATCH + 1])).is_err());
            write
        });
        for i in 0..6u64 {
            let (n, b) = read.receive::<(u64, Bytes)>().await.unwrap();
            assert_eq!(n, i);
            assert_eq!(b.len(), if i == 5 { 4 } else { 400 * 1024 * 1024 });
        }
        sent.await.unwrap();
    }
}
