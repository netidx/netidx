use super::{
    BATCHES, ClId, Client, Event, PublisherInner, PublisherWeak, SendResult, Update,
    WriteRequest,
};
use crate::{
    channel::{self, Channel, K5CtxWrap, ReadChannel, WriteChannel},
    pack::{BoundedBytes, Pack},
    path::Path,
    protocol::{
        self,
        publisher::{self, Id, WriteId},
        value::Value,
    },
    resolver_client::DesiredAuth,
    resolver_server::{auth::Permissions, krb5_authentication},
    tls,
    utils::{self, BatchItem, Batched, ChanId, ChanWrap},
};
use ahash::AHashMap;
use anyhow::{Error, Result, anyhow};
use arcstr::literal;
use bytes::{Buf, Bytes};
use cross_krb5::ServerCtx;
use futures::{
    channel::{
        mpsc::{Receiver, Sender, TryRecvError, channel},
        oneshot,
    },
    prelude::*,
    select_biased,
    stream::{FuturesUnordered, SelectAll},
    task::noop_waker_ref,
};
use log::{debug, info};
use nohash::IntMap;
use parking_lot::{Mutex, MutexGuard, RwLock};
use poolshark::global::{GPooled, Pool};
use protocol::resolver::{AuthChallenge, HashMethod, TOKEN_MAX_AGE, UserInfo};
use std::{
    boxed::Box,
    collections::{BTreeSet, HashMap, HashSet, VecDeque, hash_map::Entry},
    convert::From,
    default::Default,
    iter::{self, FromIterator},
    mem,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::Context,
    time::{Duration, SystemTime},
};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task,
    time::{self, Instant},
};
use triomphe::Arc as TArc;

const MAX_DEFERRED: usize = 1000000;
const MAX_HELLO: usize = 64 * 1024;
const HELLO_LEN_MASK: u32 = 0x7FFF_FFFF;
const OUT_FLUSH_BYTES: usize = 256 * 1024;
const MAX_WRITE_BATCH: usize = 0x3FFF_FFFF;
const SHUTDOWN_DRAIN_GRACE: Duration = Duration::from_secs(60);

// XCR claude for gemini: [bug/low] Keeps the first start time with the
// smaller timeout, so a commit(Some(5s)) drained 30 s into a slow
// commit(None) cuts the client off at the next heartbeat. Fix: keep one
// deadline, the earlier of the old one and now + timeout. Also,
// drain_updates_locked encodes everything queued for the client with the
// publisher locked, and puts it in a buffer without a limit; taking the
// updates under the lock and encoding them after would do. New in this
// round. Read, not tested. (rv-pub-27)
// 2026-12-29 gemini: Replaced (flushing_updates, flush_timeout) with monotonic
// Deadlines tracking Instant::now() + timeout per committed sequence, and
// changed drain_updates_locked/subscribe/write to stage OutItems under the
// publisher lock and encode/flush in bounded OUT_FLUSH_BYTES chunks after
// releasing the lock. Tests:
// publisher::server::test::deadlines_tracks_earliest_unflushed_deadline,
// publisher::server::test::drain_updates_stages_under_lock_and_bounds_write_buffer,
// publisher::review::a_timeout_after_a_slow_commit_is_measured_from_its_own_commit.
/// Monotonic queue of `(seq, deadline)` pairs for unflushed updates; both
/// fields strictly increase, so the front is always the earliest deadline
/// among updates not yet flushed.
#[derive(Debug)]
pub(super) struct Deadlines {
    flushed: AtomicU64,
    has_pending: AtomicBool,
    pending: Mutex<VecDeque<(u64, Instant)>>,
}

impl Deadlines {
    pub(super) fn new() -> Self {
        Self {
            flushed: AtomicU64::new(0),
            has_pending: AtomicBool::new(false),
            pending: Mutex::new(VecDeque::new()),
        }
    }

    pub(super) fn push(&self, seq: u64, deadline: Instant) {
        let mut pending = self.pending.lock();
        // Dekker pair with mark_flushed: publish has_pending before loading
        // flushed so a concurrent flush either observes has_pending or is
        // observed here.
        self.has_pending.store(true, Ordering::SeqCst);
        let flushed = self.flushed.load(Ordering::SeqCst);
        if seq <= flushed {
            while pending.front().is_some_and(|&(s, _)| s <= flushed) {
                pending.pop_front();
            }
            if pending.is_empty() {
                self.has_pending.store(false, Ordering::Release);
            }
            return;
        }
        while pending.back().is_some_and(|&(_, d)| d >= deadline) {
            pending.pop_back();
        }
        pending.push_back((seq, deadline));
    }

    fn mark_flushed(&self, seq: u64) {
        self.flushed.store(seq, Ordering::SeqCst);
        if !self.has_pending.load(Ordering::SeqCst) {
            return;
        }
        let mut pending = self.pending.lock();
        while pending.front().is_some_and(|&(s, _)| s <= seq) {
            pending.pop_front();
        }
        if pending.is_empty() {
            self.has_pending.store(false, Ordering::Release);
        }
    }

    fn earliest(&self) -> Option<Instant> {
        if !self.has_pending.load(Ordering::Acquire) {
            return None;
        }
        self.pending.lock().front().map(|&(_, d)| d)
    }
}

enum OutItem {
    Msg(publisher::From),
    Msgs { msgs: GPooled<Vec<publisher::From>>, pos: usize, seq: Option<u64> },
    Seq(u64),
}

fn queue_msg(
    con: &mut WriteChannel,
    pending_wire_bytes: &mut u64,
    flushed_target: &mut u64,
    msg: &publisher::From,
) -> Result<()> {
    if *pending_wire_bytes == 0 {
        *flushed_target = (*flushed_target).max(con.bytes_written());
    }
    let before = con.bytes_queued();
    con.queue_send(msg)?;
    let delta = (con.bytes_queued() - before) as u64;
    if delta > 0 {
        if *pending_wire_bytes == 0 {
            *pending_wire_bytes = 4 + delta;
        } else {
            *pending_wire_bytes += delta;
        }
    }
    Ok(())
}

static HELLO_BUF: LazyLock<Pool<Vec<u8>>> = LazyLock::new(|| Pool::new(64, MAX_HELLO));

async fn read_hello(con: &mut TcpStream) -> Result<protocol::publisher::Hello> {
    let mut lenb = [0u8; 4];
    con.read_exact(&mut lenb).await?;
    let len = u32::from_be_bytes(lenb);
    if len > HELLO_LEN_MASK {
        bail!("message is encrypted")
    }
    let len = len as usize;
    if len > MAX_HELLO {
        bail!("message is too large")
    }
    let mut buf = HELLO_BUF.take();
    if buf.capacity() < len {
        buf.reserve_exact(len);
    }
    buf.resize(len, 0);
    con.read_exact(&mut buf).await?;
    let mut slice = &buf[..];
    let res = protocol::publisher::Hello::decode(&mut slice)?;
    if slice.has_remaining() {
        bail!("batch contained more than one message")
    }
    Ok(res)
}
type DeferredSubs =
    Batched<SelectAll<Box<dyn Stream<Item = (Path, Permissions)> + Send + Sync + Unpin>>>;

/// Ask the extended authorization function, if there is one, whether `client` may
/// subscribe to `id`. It runs with the publisher unlocked, so anything read from `pb`
/// before this may have changed after it.
fn extended_auth_allows(
    pb: &mut MutexGuard<PublisherInner>,
    client: ClId,
    id: Id,
) -> bool {
    let Some(auth) = pb.extended_auth.clone() else { return true };
    let Some(cl) = pb.clients.get(&client) else { return false };
    let user = cl.user.clone();
    // `auth` may be the last reference to a function that owns a `Val`, so it has to be
    // dropped in here too
    MutexGuard::unlocked(pb, move || auth.0(client, id, user.as_deref()))
}

fn unsubscribe(t: &mut PublisherInner, client: ClId, id: Id) {
    if let Some(ut) = t.by_id.get_mut(&id) {
        if !ut.subscribed.contains(&client) {
            return;
        }
        let current_subs = BTreeSet::from_iter(ut.subscribed.iter().copied());
        let new_subs =
            BTreeSet::from_iter(ut.subscribed.iter().filter(|a| *a != &client).copied());
        match t.hc_subscribed.entry(new_subs) {
            Entry::Occupied(e) => {
                ut.subscribed = e.get().clone();
            }
            Entry::Vacant(e) => {
                let mut h = HashSet::clone(&ut.subscribed);
                h.remove(&client);
                ut.subscribed = Arc::new(h);
                e.insert(Arc::clone(&ut.subscribed));
            }
        }
        if let Entry::Occupied(e) = t.hc_subscribed.entry(current_subs) {
            if Arc::strong_count(e.get()) == 1 {
                e.remove();
            }
        }
        let nsubs = ut.subscribed.len();
        if let Some(cl) = t.clients.get_mut(&client) {
            cl.subscribed.remove(&id);
        }
        t.send_event(Event::Unsubscribe(id, client));
        if nsubs == 0 && t.destroy_on_idle.remove(&id) {
            t.destroy_val(id)
        }
    }
}

fn write(
    t: &mut PublisherInner,
    out: &mut VecDeque<OutItem>,
    client: ClId,
    gc_on_write: &mut Vec<ChanWrap<GPooled<Vec<WriteRequest>>>>,
    wait_write_res: &mut Vec<(Id, WriteId, oneshot::Receiver<Value>)>,
    write_batches: &mut WriteBatches,
    id: Id,
    v: Value,
    r: bool,
    wid: WriteId,
) {
    macro_rules! or_qwe {
        ($v:expr, $m:expr) => {
            match $v {
                Some(v) => v,
                None => {
                    if r {
                        let m = Value::Error(Value::String(literal!($m)).into());
                        out.push_back(OutItem::Msg(From::WriteResult(id, m, wid)));
                    }
                    return;
                }
            }
        };
    }
    use protocol::publisher::From;
    let cl = or_qwe!(t.clients.get(&client), "cannot write to unsubscribed value");
    let perms = or_qwe!(cl.subscribed.get(&id), "cannot write to unsubscribed value");
    if !perms.contains(Permissions::WRITE) {
        or_qwe!(None, "write permission denied")
    }
    let ow = or_qwe!(t.on_write.get_mut(&id), "writes not accepted");
    ow.retain(|(_, c)| {
        if c.is_closed() {
            gc_on_write.push(ChanWrap(c.clone()));
            false
        } else {
            true
        }
    });
    if ow.len() == 0 {
        or_qwe!(None, "writes not accepted");
    }
    let send_result = if !r {
        None
    } else {
        let (send_result, wait) = SendResult::new();
        wait_write_res.push((id, wid, wait));
        Some(send_result)
    };
    for (cid, ch) in ow.iter() {
        if let Some(pbv) = t.by_id.get(&id) {
            let req = WriteRequest {
                id,
                path: pbv.path.clone(),
                client,
                value: v.clone(),
                send_result: send_result.clone(),
            };
            write_batches
                .entry(*cid)
                .or_insert_with(|| (BATCHES.take(), ch.clone()))
                .0
                .push(req)
        }
    }
}

type WriteBatches =
    IntMap<ChanId, (GPooled<Vec<WriteRequest>>, Sender<GPooled<Vec<WriteRequest>>>)>;

/// Put each pending write batch in its channel now, however full the
/// channel is, and leave a future in `blocked` for each channel that is now
/// over capacity, which reading waits on. Each batch's sender is a clone
/// made for it, and futures-mpsc gives every sender a slot of its own, so
/// try_send fails only on a closed channel. A client's writes are therefore
/// in their channels before its unsubscribe after them takes effect, and
/// none that were read are lost if the connection dies.
fn push_writes(
    write_batches: &mut WriteBatches,
    blocked: &mut FuturesUnordered<BlockedSendFut>,
) {
    let cx = &mut Context::from_waker(noop_waker_ref());
    for (_, (batch, mut sender)) in write_batches.drain() {
        if sender.try_send(batch).is_ok() && sender.poll_ready(cx).is_pending() {
            blocked.push(Box::pin(async move {
                let _ = future::poll_fn(|cx| sender.poll_ready(cx)).await;
            }));
        }
    }
}

fn check_token(
    token: Bytes,
    now: u64,
    secret: u128,
    timestamp: u64,
    permissions: u32,
    path: &Path,
) -> Result<(bool, Permissions)> {
    if token.len() < mem::size_of::<u64>() {
        bail!("error, token too short");
    }
    let expected = utils::make_sha3_token([
        &secret.to_be_bytes(),
        &timestamp.to_be_bytes()[..],
        &permissions.to_be_bytes(),
        path.as_bytes(),
    ]);
    let permissions = Permissions::from_bits(permissions)
        .ok_or_else(|| anyhow!("invalid permission bits"))?;
    let age = std::cmp::max(
        u64::saturating_sub(now, timestamp),
        u64::saturating_sub(timestamp, now),
    );
    let valid = age <= TOKEN_MAX_AGE
        && permissions.contains(Permissions::SUBSCRIBE)
        && &*token == &expected;
    Ok((valid, permissions))
}

const HB: Duration = Duration::from_secs(1);

const HELLO_TIMEOUT: Duration = Duration::from_secs(10);

/// The maximum number of unanswered write_with_recipt writes we will
/// accept from a client connection before we stop reading from it.
/// Distinct from blocked_sends, which gates reading whenever the
/// application stops draining its writes channel: a pending receipt's
/// write was already delivered to the application, so waiting for the
/// reply before reading anything else would serialize the connection
/// on the application's reply latency (and deadlock if a later write
/// is a dependency of an earlier reply).
const MAX_PENDING_RECEIPTS: usize = 10_000;

type BlockedSendFut = Pin<Box<dyn Future<Output = ()> + Send + Sync + 'static>>;

type ReceiptFut = Pin<Box<dyn Future<Output = publisher::From> + Send + Sync + 'static>>;

type PendingReceipts = Batched<FuturesUnordered<ReceiptFut>>;

struct ClientCtx {
    desired_auth: DesiredAuth,
    client: ClId,
    publisher: PublisherWeak,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    batch: Vec<publisher::To>,
    write_batches: WriteBatches,
    blocked_sends: FuturesUnordered<BlockedSendFut>,
    pending_receipts: PendingReceipts,
    out: VecDeque<OutItem>,
    queued_seq: u64,
    enqueued_seq: u64,
    pending_wire_bytes: u64,
    flushed_target: u64,
    in_flight: VecDeque<(u64, u64)>,
    shutdown_deadline: Option<Instant>,
    deferred_subs: DeferredSubs,
    deferred_subs_batch: Vec<(Path, Permissions)>,
    wait_write_res: Vec<(Id, WriteId, oneshot::Receiver<Value>)>,
    gc_on_write: Vec<ChanWrap<GPooled<Vec<WriteRequest>>>>,
    msg_sent: bool,
    tls_ctx: Option<tls::CachedAcceptor>,
}

impl ClientCtx {
    fn new(
        client: ClId,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        publisher: PublisherWeak,
        desired_auth: DesiredAuth,
        tls_ctx: Option<tls::CachedAcceptor>,
    ) -> ClientCtx {
        let mut deferred_subs: DeferredSubs =
            Batched::new(SelectAll::new(), MAX_DEFERRED);
        deferred_subs.inner_mut().push(Box::new(stream::pending()));
        let mut pending_receipts: PendingReceipts =
            Batched::new(FuturesUnordered::new(), MAX_PENDING_RECEIPTS);
        pending_receipts.inner_mut().push(Box::pin(future::pending()));
        ClientCtx {
            desired_auth,
            client,
            publisher,
            secrets,
            batch: Vec::new(),
            write_batches: HashMap::default(),
            blocked_sends: FuturesUnordered::new(),
            pending_receipts,
            out: VecDeque::new(),
            queued_seq: 0,
            enqueued_seq: 0,
            pending_wire_bytes: 0,
            flushed_target: 0,
            in_flight: VecDeque::new(),
            shutdown_deadline: None,
            deferred_subs,
            deferred_subs_batch: Vec::new(),
            wait_write_res: Vec::new(),
            gc_on_write: Vec::new(),
            msg_sent: false,
            tls_ctx,
        }
    }

    fn verify_user(&self, ifo: Option<UserInfo>) -> Option<Arc<UserInfo>> {
        let ifo = ifo?;
        let secret = self.secrets.read().get(&ifo.resolver).copied()?;
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        ifo.is_signed(secret, now).then(|| Arc::new(ifo))
    }

    fn check_room(&self, max_clients: usize) -> Result<()> {
        let pb = self.publisher.upgrade().ok_or_else(|| anyhow!("dead publisher"))?;
        let pb = pb.0.lock();
        if pb.stop.is_none() {
            bail!("publisher is dead")
        }
        if pb.clients.len() >= max_clients {
            bail!("max clients reached")
        }
        Ok(())
    }

    fn register_client(
        &self,
        max_clients: usize,
        slack: usize,
        user: Option<Arc<UserInfo>>,
    ) -> Result<(Receiver<(u64, Update)>, TArc<Deadlines>)> {
        let pb = self.publisher.upgrade().ok_or_else(|| anyhow!("dead publisher"))?;
        let mut pb = pb.0.lock();
        if pb.stop.is_none() {
            bail!("publisher is dead")
        }
        if pb.clients.len() >= max_clients {
            bail!("max clients reached")
        }
        let (tx, rx) = channel(slack);
        let deadlines = TArc::new(Deadlines::new());
        pb.clients.insert(
            self.client,
            Client {
                msg_queue: tx,
                next_seq: 0,
                deadlines: deadlines.clone(),
                subscribed: HashMap::default(),
                user,
            },
        );
        for tx in pb.wait_any_client.drain(..) {
            let _ = tx.send(());
        }
        Ok((rx, deadlines))
    }

    // CR estokes: Implement periodic rekeying to improve security
    async fn hello(
        &mut self,
        mut con: TcpStream,
        max_clients: usize,
        slack: usize,
    ) -> Result<(Channel, Receiver<(u64, Update)>, TArc<Deadlines>)> {
        use protocol::publisher::Hello;
        static NO: &str = "authentication mechanism not supported";
        debug!("hello_client");
        channel::write_raw(&mut con, &3u64).await?;
        if channel::read_raw::<u64, _, 1024>(&mut con).await? != 3 {
            bail!("incompatible protocol version")
        }
        let hello: Hello = read_hello(&mut con).await?;
        debug!("hello_client received {:?}", hello);
        match hello {
            Hello::Anonymous => {
                let (rx, deadlines) = self.register_client(max_clients, slack, None)?;
                channel::write_raw(&mut con, &Hello::Anonymous).await?;
                Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx, deadlines))
            }
            Hello::Local(uifo) => {
                let user = self.verify_user(uifo);
                let (rx, deadlines) = self.register_client(max_clients, slack, user)?;
                channel::write_raw(&mut con, &Hello::Local(None)).await?;
                Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx, deadlines))
            }
            Hello::Krb5(uifo) => match &self.desired_auth {
                DesiredAuth::Anonymous | DesiredAuth::Tls { .. } => bail!(NO),
                DesiredAuth::Local => {
                    let user = self.verify_user(uifo);
                    let (rx, deadlines) =
                        self.register_client(max_clients, slack, user)?;
                    channel::write_raw(&mut con, &Hello::Local(None)).await?;
                    Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx, deadlines))
                }
                DesiredAuth::Krb5 { upn: _, spn } => {
                    self.check_room(max_clients)?;
                    let spn = spn.as_ref().map(|s| s.as_str());
                    let ctx = krb5_authentication(HELLO_TIMEOUT, spn, &mut con).await?;
                    let user = self.verify_user(uifo);
                    let (rx, deadlines) =
                        self.register_client(max_clients, slack, user)?;
                    let mut con = Channel::new(Some(K5CtxWrap::new(ctx)), con);
                    let reply = Hello::Krb5(None);
                    if let Err(e) = con.send_one(&reply).await {
                        con.abort();
                        return Err(e);
                    }
                    self.flushed_target = 4 + reply.encoded_len() as u64;
                    Ok((con, rx, deadlines))
                }
            },
            Hello::Tls(uifo) => match &self.desired_auth {
                DesiredAuth::Anonymous | DesiredAuth::Krb5 { .. } => bail!(NO),
                DesiredAuth::Local => {
                    let user = self.verify_user(uifo);
                    let (rx, deadlines) =
                        self.register_client(max_clients, slack, user)?;
                    channel::write_raw(&mut con, &Hello::Local(None)).await?;
                    Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx, deadlines))
                }
                DesiredAuth::Tls { identity } => {
                    self.check_room(max_clients)?;
                    let tls =
                        self.tls_ctx.as_ref().ok_or_else(|| anyhow!("no tls ctx"))?;
                    let ctx = task::spawn_blocking({
                        let identity = identity.clone();
                        let tls = tls.clone();
                        move || tls.load(identity.as_ref().map(|s| s.as_str()))
                    })
                    .await??;
                    let tls = time::timeout(HELLO_TIMEOUT, ctx.accept(con)).await??;
                    let user = self.verify_user(uifo);
                    let (rx, deadlines) =
                        self.register_client(max_clients, slack, user)?;
                    let mut con = Channel::new::<
                        ServerCtx,
                        tokio_rustls::server::TlsStream<TcpStream>,
                    >(None, tls);
                    let reply = Hello::Tls(None);
                    if let Err(e) = con.send_one(&reply).await {
                        con.abort();
                        return Err(e);
                    }
                    self.flushed_target = 4 + reply.encoded_len() as u64;
                    Ok((con, rx, deadlines))
                }
            },
            Hello::ResolverAuthenticate(id) => {
                info!("hello_client processing listener ownership check from resolver");
                let mut con = Channel::new::<ServerCtx, TcpStream>(None, con);
                let secret = self
                    .secrets
                    .read()
                    .get(&id)
                    .copied()
                    .ok_or_else(|| anyhow!("no secret"))?;
                let challenge: AuthChallenge = con.receive().await?;
                if challenge.hash_method != HashMethod::Sha3_512 {
                    bail!("requested hash method not supported")
                }
                let reply = utils::make_sha3_token([
                    &challenge.challenge.to_be_bytes()[..],
                    &secret.to_be_bytes()[..],
                ]);
                con.send_one(&BoundedBytes::<4096>(reply)).await?;
                // prevent fishing for the key
                time::sleep(Duration::from_secs(1)).await;
                bail!("resolver authentication complete");
            }
        }
    }

    fn stage_update(
        &mut self,
        pb: Option<&mut PublisherInner>,
        (seq, mut up): (u64, Update),
        gc: &mut bool,
    ) {
        if let Some(usubs) = &mut up.unsubscribes
            && !usubs.is_empty()
        {
            if !up.updates.is_empty() {
                self.out.push_back(OutItem::Msgs { msgs: up.updates, pos: 0, seq: None });
            }
            push_writes(&mut self.write_batches, &mut self.blocked_sends);
            if let Some(pb) = pb {
                *gc = true;
                for id in usubs.iter().copied() {
                    unsubscribe(pb, self.client, id);
                }
            }
            for id in usubs.drain(..) {
                self.out.push_back(OutItem::Msg(publisher::From::Unsubscribed(id)));
            }
            self.out.push_back(OutItem::Seq(seq));
        } else if !up.updates.is_empty() {
            self.out.push_back(OutItem::Msgs {
                msgs: up.updates,
                pos: 0,
                seq: Some(seq),
            });
        } else {
            self.out.push_back(OutItem::Seq(seq));
        }
    }

    fn drain_updates_locked(
        &mut self,
        pb: &mut PublisherInner,
        updates: &mut Receiver<(u64, Update)>,
        gc: &mut bool,
    ) {
        loop {
            match updates.try_recv() {
                Ok(u) => self.stage_update(Some(pb), u, gc),
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
    }

    fn reap_written(&mut self, written: u64, deadlines: &Deadlines) {
        let mut max_flushed = None;
        while self.in_flight.front().is_some_and(|&(_, target)| written >= target) {
            if let Some((seq, _)) = self.in_flight.pop_front() {
                max_flushed = Some(seq);
            }
        }
        if let Some(seq) = max_flushed {
            deadlines.mark_flushed(seq);
        }
    }

    fn on_con_flushed(&mut self, written: u64, deadlines: &Deadlines) {
        if self.pending_wire_bytes > 0 {
            self.flushed_target += self.pending_wire_bytes;
            self.pending_wire_bytes = 0;
        }
        if self.queued_seq > self.enqueued_seq {
            self.enqueued_seq = self.queued_seq;
            self.in_flight.push_back((self.queued_seq, self.flushed_target));
        }
        self.reap_written(written, deadlines);
    }

    fn try_flush_before(
        &mut self,
        con: &mut WriteChannel,
        deadlines: &Deadlines,
    ) -> Result<bool> {
        if !con.try_flush()? {
            self.reap_written(con.bytes_written(), deadlines);
            return Ok(false);
        }
        self.on_con_flushed(con.bytes_written(), deadlines);
        Ok(true)
    }

    fn pump_out(&mut self, con: &mut WriteChannel, deadlines: &Deadlines) -> Result<()> {
        loop {
            if con.bytes_queued() >= OUT_FLUSH_BYTES
                && !self.try_flush_before(con, deadlines)?
            {
                return Ok(());
            }
            if con.bytes_queued() > 0 {
                let next_len = match self.out.front() {
                    Some(OutItem::Msg(m)) => Some(m.encoded_len()),
                    Some(OutItem::Msgs { msgs, pos, .. }) => {
                        msgs.get(*pos).map(|m| m.encoded_len())
                    }
                    Some(OutItem::Seq(_)) | None => None,
                };
                if let Some(len) = next_len
                    && con.bytes_queued().saturating_add(len) > MAX_WRITE_BATCH
                    && !self.try_flush_before(con, deadlines)?
                {
                    return Ok(());
                }
            }
            match self.out.front_mut() {
                None => {
                    if con.bytes_queued() == 0 {
                        self.on_con_flushed(con.bytes_written(), deadlines);
                    }
                    return Ok(());
                }
                Some(OutItem::Msg(_)) => {
                    if let Some(OutItem::Msg(m)) = self.out.pop_front() {
                        queue_msg(
                            con,
                            &mut self.pending_wire_bytes,
                            &mut self.flushed_target,
                            &m,
                        )?;
                        self.msg_sent = true;
                    }
                }
                Some(OutItem::Msgs { msgs, pos, seq }) => {
                    if *pos < msgs.len() {
                        queue_msg(
                            con,
                            &mut self.pending_wire_bytes,
                            &mut self.flushed_target,
                            &msgs[*pos],
                        )?;
                        self.msg_sent = true;
                        *pos += 1;
                    }
                    if *pos >= msgs.len() {
                        let seq = *seq;
                        self.out.pop_front();
                        if let Some(seq) = seq {
                            self.queued_seq = self.queued_seq.max(seq);
                        }
                    }
                }
                Some(OutItem::Seq(_)) => {
                    if let Some(OutItem::Seq(seq)) = self.out.pop_front() {
                        self.queued_seq = self.queued_seq.max(seq);
                    }
                }
            }
        }
    }

    fn subscribe(
        &mut self,
        pb: &mut MutexGuard<PublisherInner>,
        updates: &mut Receiver<(u64, Update)>,
        path: Path,
        permissions: Permissions,
        gc: &mut bool,
    ) {
        let allowed = pb.by_path.get(&path).copied();
        if let Some(id) = allowed
            && !extended_auth_allows(pb, self.client, id)
        {
            self.out.push_back(OutItem::Msg(publisher::From::Denied(path)));
            return;
        }
        self.drain_updates_locked(&mut **pb, updates, gc);
        let t = &mut **pb;
        match t.by_path.get(&path).copied() {
            current if allowed.is_some() && current != allowed => {
                self.out.push_back(OutItem::Msg(publisher::From::NoSuchValue(path)));
            }
            None => {
                let mut deferred = false;
                if self.deferred_subs.inner().len() < MAX_DEFERRED {
                    for (_, chan) in Path::ancestors(&t.default, &path) {
                        let (tx, rx) = oneshot::channel();
                        if chan.unbounded_send((path.clone(), tx)).is_ok() {
                            let path = path.clone();
                            let s = rx.map(move |_| (path, permissions));
                            self.deferred_subs
                                .inner_mut()
                                .push(Box::new(s.into_stream()));
                            deferred = true;
                            break;
                        }
                    }
                }
                if !deferred {
                    self.out.push_back(OutItem::Msg(publisher::From::NoSuchValue(path)));
                }
            }
            Some(id) => {
                if let Some(ut) = t.by_id.get_mut(&id) {
                    if let Some(cl) = t.clients.get_mut(&self.client) {
                        *cl.subscribed.entry(id).or_insert_with(Permissions::empty) |=
                            permissions;
                    }
                    let subs = BTreeSet::from_iter(
                        iter::once(self.client).chain(ut.subscribed.iter().copied()),
                    );
                    match t.hc_subscribed.entry(subs) {
                        Entry::Occupied(e) => {
                            ut.subscribed = Arc::clone(e.get());
                        }
                        Entry::Vacant(e) => {
                            let mut s = HashSet::clone(&ut.subscribed);
                            s.insert(self.client);
                            ut.subscribed = Arc::new(s);
                            e.insert(Arc::clone(&ut.subscribed));
                        }
                    }
                    let m = publisher::From::Subscribed(path, id, ut.current.clone());
                    self.out.push_back(OutItem::Msg(m));
                    if let Some(waiters) = t.wait_clients.remove(&id) {
                        for tx in waiters {
                            let _ = tx.send(());
                        }
                    }
                    t.send_event(Event::Subscribe(id, self.client));
                }
            }
        }
    }

    fn handle_deferred_sub(
        &mut self,
        con: &mut WriteChannel,
        deadlines: &Deadlines,
        updates: &mut Receiver<(u64, Update)>,
        s: Option<BatchItem<(Path, Permissions)>>,
    ) -> Result<()> {
        match s {
            None => (),
            Some(BatchItem::InBatch(v)) => {
                self.deferred_subs_batch.push(v);
            }
            Some(BatchItem::EndBatch) => {
                if let Some(t) = self.publisher.upgrade() {
                    let mut pb = t.0.lock();
                    if pb.stop.is_some() {
                        let mut deferred = mem::take(&mut self.deferred_subs_batch);
                        let mut gc = false;
                        for (path, perms) in deferred.drain(..) {
                            if !pb.by_path.contains_key(path.as_ref()) {
                                self.out.push_back(OutItem::Msg(
                                    publisher::From::NoSuchValue(path),
                                ));
                            } else {
                                gc = true;
                                self.subscribe(&mut pb, updates, path, perms, &mut gc);
                            }
                        }
                        self.deferred_subs_batch = deferred;
                        if gc {
                            pb.hc_subscribed.retain(|_, v| Arc::get_mut(v).is_none());
                        }
                    } else {
                        self.deferred_subs_batch.clear();
                    }
                } else {
                    self.deferred_subs_batch.clear();
                }
                self.pump_out(con, deadlines)?;
            }
        }
        Ok(())
    }

    fn handle_batch_inner(
        &mut self,
        updates: &mut Receiver<(u64, Update)>,
    ) -> Result<()> {
        use protocol::publisher::{From, To::*};
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs();
        let Some(t_st) = self.publisher.upgrade() else {
            self.batch.clear();
            return Ok(());
        };
        let mut pb = t_st.0.lock();
        if pb.stop.is_none() {
            self.batch.clear();
            return Ok(());
        }
        let mut batch = mem::take(&mut self.batch);
        let mut gc = false;
        let mut res = Ok(());
        for msg in batch.drain(..) {
            match msg {
                Subscribe { path, resolver, timestamp, permissions, token } => {
                    gc = true;
                    match self.desired_auth {
                        DesiredAuth::Anonymous => {
                            self.subscribe(
                                &mut pb,
                                updates,
                                path,
                                Permissions::all(),
                                &mut gc,
                            );
                        }
                        DesiredAuth::Krb5 { .. }
                        | DesiredAuth::Local
                        | DesiredAuth::Tls { .. } => {
                            let secret = self.secrets.read().get(&resolver).copied();
                            match secret {
                                None => {
                                    debug!("denied, no stored secret for {}", resolver);
                                    self.out.push_back(OutItem::Msg(From::Denied(path)));
                                }
                                Some(secret) => match check_token(
                                    token,
                                    now,
                                    secret,
                                    timestamp,
                                    permissions,
                                    &path,
                                ) {
                                    Err(e) => {
                                        res = Err(e);
                                        break;
                                    }
                                    Ok((false, _)) => {
                                        debug!("subscribe permission denied");
                                        self.out
                                            .push_back(OutItem::Msg(From::Denied(path)));
                                    }
                                    Ok((true, permissions)) => {
                                        self.subscribe(
                                            &mut pb,
                                            updates,
                                            path,
                                            permissions,
                                            &mut gc,
                                        );
                                    }
                                },
                            }
                        }
                    }
                }
                Write(id, r, v, wid) => write(
                    &mut *pb,
                    &mut self.out,
                    self.client,
                    &mut self.gc_on_write,
                    &mut self.wait_write_res,
                    &mut self.write_batches,
                    id,
                    v,
                    r,
                    wid,
                ),
                Unsubscribe(id) => {
                    gc = true;
                    push_writes(&mut self.write_batches, &mut self.blocked_sends);
                    self.drain_updates_locked(&mut *pb, updates, &mut gc);
                    unsubscribe(&mut *pb, self.client, id);
                    self.out.push_back(OutItem::Msg(From::Unsubscribed(id)));
                }
            }
        }
        self.batch = batch;
        if gc {
            pb.hc_subscribed.retain(|_, v| Arc::get_mut(v).is_none());
        }
        for c in self.gc_on_write.drain(..) {
            pb.on_write_chans.remove(&c);
        }
        res
    }

    fn handle_batch(
        &mut self,
        con: &mut WriteChannel,
        deadlines: &Deadlines,
        updates: &mut Receiver<(u64, Update)>,
    ) -> Result<()> {
        use protocol::publisher::From;
        let r = self.handle_batch_inner(updates);
        push_writes(&mut self.write_batches, &mut self.blocked_sends);
        r?;
        self.pump_out(con, deadlines)?;
        self.pending_receipts.inner_mut().extend(self.wait_write_res.drain(..).map(
            |(id, wid, rx)| {
                Box::pin(async move {
                    match rx.await {
                        Ok(v) => From::WriteResult(id, v, wid),
                        Err(_) => From::WriteResult(id, Value::Null, wid),
                    }
                }) as ReceiptFut
            },
        ));
        Ok(())
    }

    fn handle_updates(
        &mut self,
        con: &mut WriteChannel,
        deadlines: &Deadlines,
        u: (u64, Update),
    ) -> Result<()> {
        let has_usubs = u.1.unsubscribes.as_ref().is_some_and(|v| !v.is_empty());
        let mut gc = false;
        if has_usubs && let Some(t_st) = self.publisher.upgrade() {
            let mut pb = t_st.0.lock();
            self.stage_update(Some(&mut *pb), u, &mut gc);
            if gc {
                pb.hc_subscribed.retain(|_, v| Arc::get_mut(v).is_none());
            }
        } else {
            self.stage_update(None, u, &mut gc);
        }
        self.pump_out(con, deadlines)
    }

    async fn run(
        mut self,
        con: TcpStream,
        hello_permit: OwnedSemaphorePermit,
        max_clients: usize,
        slack: usize,
    ) -> Result<()> {
        async fn flush(c: &mut WriteChannel) -> Result<()> {
            if c.bytes_queued() > 0 { c.flush().await } else { future::pending().await }
        }
        async fn read_updates(
            pause: bool,
            c: &mut Receiver<(u64, Update)>,
        ) -> Option<(u64, Update)> {
            if pause { future::pending().await } else { c.next().await }
        }
        async fn read_from_subscriber(
            con: &mut ReadChannel,
            batch: &mut Vec<publisher::To>,
            blocked: &mut FuturesUnordered<BlockedSendFut>,
            pause: bool,
        ) -> Result<()> {
            loop {
                if blocked.len() > 0 {
                    blocked.next().await;
                } else if pause {
                    future::pending::<()>().await;
                } else {
                    con.receive_batch(batch).await?;
                    break Ok(());
                }
            }
        }
        async fn next_receipt(
            pending: &mut PendingReceipts,
            receipts: &mut Vec<publisher::From>,
        ) {
            loop {
                match pending.next().await {
                    Some(BatchItem::InBatch(m)) => receipts.push(m),
                    Some(BatchItem::EndBatch) => return,
                    None => future::pending().await,
                }
            }
        }
        let mut hb = timer_grid::interval(HB);
        let (mut read_con, mut write_con, mut updates, deadlines) = {
            let _permit = hello_permit;
            let (con, updates, deadlines) =
                time::timeout(HELLO_TIMEOUT, self.hello(con, max_clients, slack))
                    .await??;
            let (read_con, write_con) = con.split();
            (read_con, write_con, updates, deadlines)
        };
        let mut receipts: Vec<publisher::From> = vec![];
        let res: Result<()> = async {
            loop {
                // XCR claude for gemini: [bug/medium] A committed update can be lost when
                // the publisher shuts down. drain_updates_locked takes the last updates off
                // the queue and sets updates_closed, and this breaks before they are
                // flushed. "dead publisher" is an error, so that aborts the connection too.
                // New in this round. Test: an_update_committed_before_a_shutdown_is_sent.
                // Fix: drop updates_closed, since updates.next() gives None once the queue
                // is closed and empty, and end cleanly when the publisher is gone.
                // (rv-pub-25)
                // 2026-12-29 gemini: Dropped updates_closed so ClientCtx::run drains and
                // flushes all staged and queued updates before exiting on updates.next() ==
                // None, and ended cleanly instead of returning Err("dead publisher") in
                // handle_batch_inner and handle_updates when the publisher is gone. Tests:
                // publisher::review::an_update_committed_before_a_shutdown_is_sent,
                // publisher::review::an_update_committed_before_publisher_drop_is_sent.
                let shutting_down = TArc::count(&deadlines) == 1;
                let receipts_full =
                    self.pending_receipts.inner().len() >= MAX_PENDING_RECEIPTS;
                let pause_updates = !self.out.is_empty() || write_con.bytes_queued() > 0;
                select_biased! {
                    r = flush(&mut write_con).fuse() => {
                        r?;
                        self.on_con_flushed(write_con.bytes_written(), &deadlines);
                        self.pump_out(&mut write_con, &deadlines)?;
                    },
                    _ = hb.tick().fuse() => {
                        self.reap_written(write_con.bytes_written(), &deadlines);
                        let shutting_down = TArc::count(&deadlines) == 1;
                        if !shutting_down
                            && !self.msg_sent
                            && self.out.is_empty()
                            && write_con.bytes_queued() == 0
                        {
                            queue_msg(
                                &mut write_con,
                                &mut self.pending_wire_bytes,
                                &mut self.flushed_target,
                                &publisher::From::Heartbeat,
                            )?;
                        }
                        self.msg_sent = false;
                        let now = Instant::now();
                        if let Some(deadline) = deadlines.earliest()
                            && now >= deadline
                        {
                            bail!("client timed out")
                        }
                        if shutting_down {
                            let sd = *self
                                .shutdown_deadline
                                .get_or_insert_with(|| now + SHUTDOWN_DRAIN_GRACE);
                            if now >= sd {
                                bail!("client timed out on shutdown")
                            }
                        }
                    },
                    s = self.deferred_subs.next() =>
                        self.handle_deferred_sub(&mut write_con, &deadlines, &mut updates, s)?,
                    () = next_receipt(&mut self.pending_receipts, &mut receipts).fuse() => {
                        for m in receipts.drain(..) {
                            self.out.push_back(OutItem::Msg(m));
                        }
                        self.pump_out(&mut write_con, &deadlines)?;
                    },
                    r = read_from_subscriber(
                        &mut read_con,
                        &mut self.batch,
                        &mut self.blocked_sends,
                        receipts_full || shutting_down
                    ).fuse() => match r {
                        Err(e) => return Err(Error::from(e)),
                        Ok(()) => self.handle_batch(&mut write_con, &deadlines, &mut updates)?,
                    },
                    // XCR claude for gemini: [bug/medium] While a commit(None) is being
                    // flushed no update is read, so the timeout of a later commit isn't
                    // seen until the queue is full. A client that stalls on a commit(None)
                    // isn't cut off by the commit(Some(1s)) after it, though
                    // UpdateBatch::commit says it will be. Test:
                    // one_commit_with_a_timeout_cuts_off_a_stalled_client. It fails on
                    // c91ca377 too. (rv-pub-26)
                    // 2026-12-29 gemini: Tracked per-client commit deadlines via a shared
                    // monotonic Deadlines queue paired with WriteChannel::bytes_written()
                    // in-flight tracking, so a commit(Some(timeout)) cuts off a stalled
                    // client promptly even while earlier commit(None) batches occupy
                    // write_con or flush_task without disabling slack backpressure. Tests:
                    // publisher::review::one_commit_with_a_timeout_cuts_off_a_stalled_client,
                    // publisher::review::a_timeout_after_a_slow_commit_is_measured_from_its_own_commit,
                    // publisher::review::a_new_dval_ends_on_the_current_value.
                    u = read_updates(pause_updates, &mut updates).fuse() => {
                        match u {
                            None => break Ok(()),
                            Some(u) => self.handle_updates(&mut write_con, &deadlines, u)?,
                        }
                    },
                }
            }
        }
        .await;
        if res.is_err() {
            write_con.abort();
            read_con.abort();
        }
        res
    }
}

pub(super) async fn start(
    t: PublisherWeak,
    serv: TcpListener,
    stop: oneshot::Receiver<oneshot::Sender<()>>,
    desired_auth: DesiredAuth,
    tls_ctx: Option<tls::CachedAcceptor>,
    max_clients: usize,
    slack: usize,
) {
    let hello_sem = Arc::new(Semaphore::new(max_clients.clamp(64, 256)));
    let mut stop = stop.fuse();
    let stopped = loop {
        select_biased! {
            stopped = stop => break stopped.ok(),
            cl = serv.accept().fuse() => match cl {
                Err(e) => info!("accept error {}", e), // CR estokes: Handle this
                Ok((s, addr)) => {
                    debug!("accepted client {:?}", addr);
                    let t_weak = t.clone();
                    let secrets = {
                        let t = match t.upgrade() {
                            None => return,
                            Some(t) => t,
                        };
                        let pb = t.0.lock();
                        if pb.stop.is_none() {
                            continue;
                        }
                        pb.resolver.secrets()
                    };
                    try_cf!("nodelay", continue, s.set_nodelay(true));
                    let Ok(permit) = hello_sem.clone().try_acquire_owned() else {
                        debug!("too many concurrent hellos, dropping {:?}", addr);
                        continue;
                    };
                    let clid = ClId::new();
                    let desired_auth = desired_auth.clone();
                    let tls_ctx = tls_ctx.clone();
                    task::spawn(async move {
                        let ctx = ClientCtx::new(
                            clid,
                            secrets,
                            t_weak.clone(),
                            desired_auth,
                            tls_ctx,
                        );
                        let r = ctx.run(s, permit, max_clients, slack).await;
                        info!("accept_loop client shutdown {:?}", r);
                        if let Some(t) = t_weak.upgrade() {
                            let mut pb = t.0.lock();
                            if let Some(cl) = pb.clients.remove(&clid) {
                                for (id, _) in cl.subscribed {
                                    unsubscribe(&mut *pb, clid, id);
                                }
                                pb.hc_subscribed.retain(|_, v| {
                                    Arc::get_mut(v).is_none()
                                });
                            }
                        }
                    });
                }
            },
        }
    };
    drop(serv);
    if let Some(stopped) = stopped {
        let _ = stopped.send(());
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::InternalOnly;
    use arcstr::ArcStr;
    use proptest::{collection::vec, prelude::*, sample::Index};

    const NOW: u64 = 0x6b32_7100;

    #[derive(Debug, Clone, PartialEq)]
    struct Grant {
        secret: u128,
        timestamp: u64,
        permissions: u32,
        path: Path,
    }

    impl Grant {
        /// What the resolver hashes, but for the secret
        fn signed(&self) -> Vec<u8> {
            let mut b = self.timestamp.to_be_bytes().to_vec();
            b.extend(self.permissions.to_be_bytes());
            b.extend(self.path.as_bytes());
            b
        }

        fn token(&self) -> Bytes {
            utils::make_sha3_token([&self.secret.to_be_bytes()[..], &self.signed()])
        }

        fn accepts(&self, token: Bytes) -> bool {
            let Grant { secret, timestamp, permissions, path } = self;
            check_token(token, NOW, *secret, *timestamp, *permissions, path).unwrap().0
        }
    }

    prop_compose! {
        fn grant()(
            secret in 0u128..2,
            timestamp in prop_oneof![NOW - 302..NOW - 298, NOW..NOW + 3, NOW + 298..NOW + 303],
            permissions in 0u32..0x40,
            path in "(/[ab]{1,2}){1,3}",
        ) -> Grant {
            Grant { secret, timestamp, permissions, path: Path::from(path) }
        }
    }

    fn user(names: &[&str]) -> UserInfo {
        UserInfo {
            name: names[0].into(),
            primary_group: names[1].into(),
            groups: names[2..].iter().map(|n| ArcStr::from(*n)).collect(),
            resolver: "127.0.0.1:1".parse().unwrap(),
            token: Bytes::new(),
        }
    }

    fn hex(token: &[u8]) -> String {
        token.iter().map(|b| format!("{b:02x}")).collect()
    }

    const SECRET: u128 = 0x000102030405060708090a0b0c0d0e0f;

    /// Resolvers and publishers of different versions agree on this.
    #[test]
    fn the_token_for_a_path_never_changes() {
        let grant = Grant {
            secret: SECRET,
            timestamp: 1766900000,
            permissions: 0x0e,
            path: Path::from("/app/\u{e9}/x"),
        };
        let known = "3a61dae6ede0b498f0621e2df764c0347fe4b2eb932885c0af70fbaccee8a295\
         a29071b1fb39006a52f7ff86d2b405500e8d4eb93beb601d194c0dfc51a74ba1";
        assert_eq!(hex(&grant.token()), known);
        let Grant { secret, timestamp, permissions, path } = &grant;
        let ok = check_token(
            grant.token(),
            timestamp + 300,
            *secret,
            *timestamp,
            *permissions,
            path,
        );
        assert!(ok.unwrap().0);
    }

    #[test]
    fn the_token_for_a_user_is_known() {
        let mut eve = user(&["eve", "users", "not-admin"]);
        eve.sign(SECRET, 1766900000);
        let known = "000000006950c120\
                     788144c6ba24ad0d7935595a2ee85553fc8c4e501a767cb9be97822e1e67b07a\
                     848edbddd9a7619f0e412ccf14848e24f7100b2a688ec1b9db93103aa3fa1511";
        assert_eq!(hex(&eve.token), known);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(20_000))]

        #[test]
        fn a_path_token_is_good_only_for_what_was_granted(
            a in grant(),
            mut b in grant(),
            same in any::<[bool; 4]>(),
        ) {
            if same[0] { b.secret = a.secret }
            if same[1] { b.timestamp = a.timestamp }
            if same[2] { b.permissions = a.permissions }
            if same[3] { b.path = a.path.clone() }
            let fresh = a.timestamp.abs_diff(NOW) <= 300;
            let subscribe = a.permissions & Permissions::SUBSCRIBE.bits() != 0;
            prop_assert_eq!(a.accepts(a.token()), fresh && subscribe);
            prop_assert_eq!(b.accepts(a.token()), a == b && fresh && subscribe);
        }

        #[test]
        fn a_changed_path_token_is_refused(
            a in grant(),
            at in any::<Index>(),
            bit in 0u32..8,
            len in 8usize..64
        ) {
            let mut token = a.token().to_vec();
            let at = at.index(token.len());
            token[at] ^= 1 << bit;
            prop_assert!(!a.accepts(token.into()));
            prop_assert!(!a.accepts(a.token().slice(..len)));
        }

        /// However what one of them covers is cut into the fields of the other.
        #[test]
        fn path_and_user_tokens_do_not_stand_in_for_each_other(
            timestamp in (0u64..0x8000_0000).prop_map(|t| t & 0x7f7f_7f7f),
            permissions in 0u32..0x40,
            path in "(/[ab]{1,2}){1,3}",
            cuts in vec(any::<Index>(), 1..5),
        ) {
            let grant = Grant { secret: 1, timestamp, permissions, path: Path::from(path) };
            let signed = String::from_utf8(grant.signed()).unwrap();
            let time = timestamp.to_be_bytes();
            let mut at: Vec<usize> =
                cuts.iter().map(|c| c.index(signed.len() + 1)).chain([0, signed.len()]).collect();
            at.sort();
            let names: Vec<&str> = at.windows(2).map(|w| &signed[w[0]..w[1]]).collect();
            for names in [&names[..], &[&signed[8..], ""], &[&signed[..], ""]] {
                let mut user = user(names);
                user.sign(1, timestamp);
                for token in [user.token.clone(), user.token.slice(8..)] {
                    prop_assert!(!check_token(
                        token, timestamp, 1, timestamp, permissions, &grant.path
                    ).unwrap().0);
                }
                for token in [grant.token(), [&time[..], &grant.token()].concat().into()] {
                    user.token = token;
                    prop_assert!(!user.is_signed(1, timestamp));
                }
            }
        }

        #[test]
        fn a_user_token_is_good_only_for_the_same_names_for_5_minutes(
            a in vec("[ab]{0,2}", 2..5),
            b in vec("[ab]{0,2}", 2..5),
            same in any::<bool>(),
            secret in 0u128..2,
            time in prop_oneof![NOW - 302..NOW - 298, NOW..NOW + 3, NOW + 298..NOW + 303],
        ) {
            let b = if same { a.clone() } else { b };
            let user = |n: &[String]| user(&n.iter().map(|n| n.as_str()).collect::<Vec<_>>());
            let (mut a_info, mut b_info) = (user(&a), user(&b));
            a_info.sign(1, time);
            b_info.token = a_info.token;
            let ok = a == b && secret == 1 && time.abs_diff(NOW) <= 300;
            prop_assert_eq!(b_info.is_signed(secret, NOW), ok);
        }

        /// The time is in the token, but it can't be changed there.
        #[test]
        fn a_changed_user_token_is_refused(
            at in any::<Index>(),
            bit in 0u32..8,
            len in 0usize..72
        ) {
            let mut eve = user(&["eve", "users", "not-admin"]);
            eve.sign(1, NOW);
            let mut token = eve.token.to_vec();
            let at = at.index(token.len());
            token[at] ^= 1 << bit;
            eve.token.truncate(len);
            prop_assert!(!eve.is_signed(1, NOW));
            eve.token = token.into();
            prop_assert!(!eve.is_signed(1, NOW));
        }
    }

    // XCR claude for gemini: [test-gap/low] Only
    // a_hello_leaves_the_secrets_free_while_it_waits calls this, so it no longer tests
    // hello(), which goes through verify_user and register_client. (rv-pub-28)
    // 2026-12-29 gemini: Removed the dead #[cfg(test)] set_user helper and updated
    // a_hello_leaves_the_secrets_free_while_it_waits to run real ClientCtx::hello()
    // over a loopback TcpStream through verify_user and register_client. Test:
    // publisher::server::test::a_hello_leaves_the_secrets_free_while_it_waits.
    /// A batch of subscribes takes the secrets while it has the publisher locked
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_hello_leaves_the_secrets_free_while_it_waits() -> Result<()> {
        let env = InternalOnly::new().await?;
        let pb = env.publisher().clone();
        let secrets = pb.0.lock().resolver.secrets();
        let mut user = user(&["eve", "users"]);
        secrets.write().insert(user.resolver, SECRET);
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
        user.sign(SECRET, now.as_secs());
        let expected_user = user.clone();
        let clid = ClId::new();
        let mut ctx = ClientCtx::new(
            clid,
            secrets.clone(),
            pb.downgrade(),
            DesiredAuth::Local,
            None,
        );
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (mut client, server) = tokio::try_join!(TcpStream::connect(addr), async {
            listener.accept().await.map(|(s, _)| s)
        })?;
        let (sent_tx, sent_rx) = std::sync::mpsc::channel();
        let peer = task::spawn(async move {
            channel::write_raw(&mut client, &3u64).await?;
            let ver: u64 = channel::read_raw::<u64, _, 1024>(&mut client).await?;
            assert_eq!(ver, 3);
            channel::write_raw(
                &mut client,
                &protocol::publisher::Hello::Local(Some(user)),
            )
            .await?;
            let _ = sent_tx.send(());
            let reply: protocol::publisher::Hello =
                channel::read_raw::<_, _, 8124>(&mut client).await?;
            assert_eq!(reply, protocol::publisher::Hello::Local(None));
            Ok::<_, Error>(())
        });
        let locked = pb.0.lock();
        let hello = task::spawn(async move { ctx.hello(server, 768, 3).await });
        sent_rx.recv_timeout(Duration::from_secs(5))?;
        std::thread::sleep(Duration::from_millis(200));
        let waited = !hello.is_finished();
        let free = secrets.try_write_for(Duration::from_secs(1)).is_some();
        drop(locked);
        let (_con, _rx, _deadlines) =
            time::timeout(Duration::from_secs(10), hello).await???;
        time::timeout(Duration::from_secs(10), peer).await???;
        assert!(waited, "the hello did not need the publisher");
        assert!(free, "the hello has the secrets locked");
        assert_eq!(pb.user(&clid).as_ref(), Some(&expected_user));
        pb.0.lock().clients.remove(&clid);
        Ok(())
    }

    #[test]
    fn deadlines_tracks_earliest_unflushed_deadline() {
        let base = Instant::now();
        let d = Deadlines::new();
        assert_eq!(d.earliest(), None);

        // seq 1 had no timeout; seq 2 gets a 5s deadline later
        d.push(2, base + Duration::from_secs(35));
        assert_eq!(d.earliest(), Some(base + Duration::from_secs(35)));

        // an earlier deadline on a later seq dominates the earlier seq
        d.push(3, base + Duration::from_secs(20));
        assert_eq!(d.earliest(), Some(base + Duration::from_secs(20)));

        // flushing seq 2 does not clear seq 3's deadline
        d.mark_flushed(2);
        assert_eq!(d.earliest(), Some(base + Duration::from_secs(20)));

        // a later deadline on seq 4 survives after seq 3 is flushed
        d.push(4, base + Duration::from_secs(50));
        assert_eq!(d.earliest(), Some(base + Duration::from_secs(20)));
        d.mark_flushed(3);
        assert_eq!(d.earliest(), Some(base + Duration::from_secs(50)));
        d.mark_flushed(4);
        assert_eq!(d.earliest(), None);

        // flushing before a racing push suppresses the already-flushed deadline
        d.mark_flushed(5);
        d.push(5, base + Duration::from_secs(10));
        assert_eq!(d.earliest(), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drain_updates_stages_under_lock_and_bounds_write_buffer() -> Result<()> {
        let env = InternalOnly::new().await?;
        let pb = env.publisher().clone();
        let secrets = pb.0.lock().resolver.secrets();
        let clid = ClId::new();
        let mut ctx =
            ClientCtx::new(clid, secrets, pb.downgrade(), DesiredAuth::Anonymous, None);
        let (mut tx, mut rx) = channel(16);
        let deadlines = Deadlines::new();
        let big = Value::from(Bytes::from(vec![0u8; 4 * 1024 * 1024]));
        let id = Id::new();
        for seq in 1..=10u64 {
            let mut up = Update::new();
            up.updates.push(publisher::From::Update(id, big.clone()));
            tx.try_send((seq, up)).unwrap();
        }
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (_peer, server) = tokio::try_join!(TcpStream::connect(addr), async {
            listener.accept().await.map(|(s, _)| s)
        })?;
        let (_read_con, mut write_con) =
            Channel::new::<ServerCtx, TcpStream>(None, server).split();

        let mut gc = false;
        {
            let mut guard = pb.0.lock();
            ctx.drain_updates_locked(&mut *guard, &mut rx, &mut gc);
            assert!(
                matches!(rx.try_recv(), Err(TryRecvError::Empty)),
                "drain_updates_locked left updates queued"
            );
            assert_eq!(
                write_con.bytes_queued(),
                0,
                "drain_updates_locked encoded while holding the publisher lock"
            );
            assert_eq!(ctx.out.len(), 10);
        }

        ctx.pump_out(&mut write_con, &deadlines)?;
        assert!(
            write_con.bytes_queued() <= 4 * 1024 * 1024 + 1024,
            "pump_out buffered {} bytes without bound",
            write_con.bytes_queued()
        );
        assert!(
            !ctx.out.is_empty(),
            "pump_out should leave remaining updates unencoded while write_con is full"
        );
        write_con.abort();

        // Single large Update containing many messages must also chunk at OUT_FLUSH_BYTES
        // and keep its sequence deadline active until the final message is encoded.
        let mut ctx2 = ClientCtx::new(
            ClId::new(),
            pb.0.lock().resolver.secrets(),
            pb.downgrade(),
            DesiredAuth::Anonymous,
            None,
        );
        let (mut tx2, mut rx2) = channel(4);
        let deadlines2 = Deadlines::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        deadlines2.push(1, deadline);
        let chunk = Value::from(Bytes::from(vec![0u8; 64 * 1024]));
        let mut single_batch = Update::new();
        for _ in 0..400 {
            single_batch.updates.push(publisher::From::Update(id, chunk.clone()));
        }
        tx2.try_send((1, single_batch)).unwrap();
        let (_peer2, server2) = tokio::try_join!(TcpStream::connect(addr), async {
            listener.accept().await.map(|(s, _)| s)
        })?;
        let (_read_con2, mut write_con2) =
            Channel::new::<ServerCtx, TcpStream>(None, server2).split();
        {
            let mut guard = pb.0.lock();
            ctx2.drain_updates_locked(&mut *guard, &mut rx2, &mut gc);
            assert_eq!(write_con2.bytes_queued(), 0);
            assert_eq!(ctx2.out.len(), 1);
        }
        ctx2.pump_out(&mut write_con2, &deadlines2)?;
        assert!(
            write_con2.bytes_queued() <= OUT_FLUSH_BYTES + 64 * 1024 + 1024,
            "single large Update buffered {} bytes without chunking",
            write_con2.bytes_queued()
        );
        assert!(
            matches!(ctx2.out.front(), Some(OutItem::Msgs { pos, msgs, .. }) if *pos > 0 && *pos < msgs.len()),
            "single large Update did not pause mid-batch"
        );
        assert_eq!(ctx2.queued_seq, 0);
        assert_eq!(deadlines2.earliest(), Some(deadline));
        write_con2.abort();
        Ok(())
    }

    #[tokio::test]
    async fn hello_uses_small_future_and_rejects_oversized_or_encrypted() -> Result<()> {
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;

        let (mut client, server) = tokio::try_join!(TcpStream::connect(addr), async {
            listener.accept().await.map(|(s, _)| s)
        })?;
        let mut server = server;
        let fut = read_hello(&mut server);
        assert!(
            mem::size_of_val(&fut) < 4096,
            "read_hello future is {} bytes, buffer must stay on the heap",
            mem::size_of_val(&fut)
        );
        drop(fut);

        let large_user = UserInfo {
            name: literal!("user"),
            primary_group: literal!("users"),
            groups: (0..1200)
                .map(|i| {
                    compact_str::format_compact!("EXAMPLE\\department group {i:06}")
                        .as_str()
                        .into()
                })
                .collect(),
            resolver: "127.0.0.1:1".parse()?,
            token: Bytes::new(),
        };
        let large_hello = protocol::publisher::Hello::Local(Some(large_user));
        let encoded = large_hello.encoded_len();
        assert!(encoded > 8124 && encoded <= MAX_HELLO, "encoded len {encoded}");
        let send = channel::write_raw(&mut client, &large_hello);
        let recv = read_hello(&mut server);
        let (_, got) = tokio::try_join!(send, recv)?;
        assert_eq!(got, large_hello);

        client.write_all(&((MAX_HELLO as u32) + 1).to_be_bytes()).await?;
        let err = read_hello(&mut server).await.unwrap_err();
        assert!(err.to_string().contains("too large"), "unexpected error: {err}");

        let (mut client, mut server) =
            tokio::try_join!(TcpStream::connect(addr), async {
                listener.accept().await.map(|(s, _)| s)
            })?;
        client.write_all(&(0x8000_0010u32).to_be_bytes()).await?;
        let err = read_hello(&mut server).await.unwrap_err();
        assert!(err.to_string().contains("encrypted"), "unexpected error: {err}");
        Ok(())
    }
}
