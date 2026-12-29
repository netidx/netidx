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
use parking_lot::{MutexGuard, RwLock};
use poolshark::global::{GPooled, Pool};
use protocol::resolver::{AuthChallenge, HashMethod, TOKEN_MAX_AGE, UserInfo};
use std::{
    boxed::Box,
    collections::{BTreeSet, HashMap, HashSet, hash_map::Entry},
    convert::From,
    default::Default,
    iter::{self, FromIterator},
    mem,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, LazyLock},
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

const MAX_DEFERRED: usize = 1000000;
const MAX_HELLO: usize = 64 * 1024;
const HELLO_LEN_MASK: u32 = 0x7FFF_FFFF;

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
    con: &mut WriteChannel,
    client: ClId,
    gc_on_write: &mut Vec<ChanWrap<GPooled<Vec<WriteRequest>>>>,
    wait_write_res: &mut Vec<(Id, WriteId, oneshot::Receiver<Value>)>,
    write_batches: &mut WriteBatches,
    id: Id,
    v: Value,
    r: bool,
    wid: WriteId,
) -> Result<()> {
    macro_rules! or_qwe {
        ($v:expr, $m:expr) => {
            match $v {
                Some(v) => v,
                None => {
                    if r {
                        let m = Value::Error(Value::String(literal!($m)).into());
                        con.queue_send(&From::WriteResult(id, m, wid))?
                    }
                    return Ok(());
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
    Ok(())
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
    flushing_updates: Option<Instant>,
    flush_timeout: Option<Duration>,
    deferred_subs: DeferredSubs,
    deferred_subs_batch: Vec<(Path, Permissions)>,
    wait_write_res: Vec<(Id, WriteId, oneshot::Receiver<Value>)>,
    gc_on_write: Vec<ChanWrap<GPooled<Vec<WriteRequest>>>>,
    msg_sent: bool,
    updates_closed: bool,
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
            flushing_updates: None,
            flush_timeout: None,
            deferred_subs,
            deferred_subs_batch: Vec::new(),
            wait_write_res: Vec::new(),
            gc_on_write: Vec::new(),
            msg_sent: false,
            updates_closed: false,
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

    // CR claude for gemini: [test-gap/low] Only
    // a_hello_leaves_the_secrets_free_while_it_waits calls this, so it no longer tests
    // hello(), which goes through verify_user and register_client. (rv-pub-28)
    #[cfg(test)]
    fn set_user(&mut self, ifo: Option<UserInfo>) {
        if let Some(ifo) = self.verify_user(ifo) {
            if let Some(pb) = self.publisher.upgrade() {
                let mut t = pb.0.lock();
                if let Some(ci) = t.clients.get_mut(&self.client) {
                    ci.user = Some(ifo);
                }
            }
        }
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
    ) -> Result<Receiver<(Option<Duration>, Update)>> {
        let pb = self.publisher.upgrade().ok_or_else(|| anyhow!("dead publisher"))?;
        let mut pb = pb.0.lock();
        if pb.stop.is_none() {
            bail!("publisher is dead")
        }
        if pb.clients.len() >= max_clients {
            bail!("max clients reached")
        }
        let (tx, rx) = channel(slack);
        pb.clients.insert(
            self.client,
            Client { msg_queue: tx, subscribed: HashMap::default(), user },
        );
        for tx in pb.wait_any_client.drain(..) {
            let _ = tx.send(());
        }
        Ok(rx)
    }

    // CR estokes: Implement periodic rekeying to improve security
    async fn hello(
        &mut self,
        mut con: TcpStream,
        max_clients: usize,
        slack: usize,
    ) -> Result<(Channel, Receiver<(Option<Duration>, Update)>)> {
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
                let rx = self.register_client(max_clients, slack, None)?;
                channel::write_raw(&mut con, &Hello::Anonymous).await?;
                Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx))
            }
            Hello::Local(uifo) => {
                let user = self.verify_user(uifo);
                let rx = self.register_client(max_clients, slack, user)?;
                channel::write_raw(&mut con, &Hello::Local(None)).await?;
                Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx))
            }
            Hello::Krb5(uifo) => match &self.desired_auth {
                DesiredAuth::Anonymous | DesiredAuth::Tls { .. } => bail!(NO),
                DesiredAuth::Local => {
                    let user = self.verify_user(uifo);
                    let rx = self.register_client(max_clients, slack, user)?;
                    channel::write_raw(&mut con, &Hello::Local(None)).await?;
                    Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx))
                }
                DesiredAuth::Krb5 { upn: _, spn } => {
                    self.check_room(max_clients)?;
                    let spn = spn.as_ref().map(|s| s.as_str());
                    let ctx = krb5_authentication(HELLO_TIMEOUT, spn, &mut con).await?;
                    let user = self.verify_user(uifo);
                    let rx = self.register_client(max_clients, slack, user)?;
                    let mut con = Channel::new(Some(K5CtxWrap::new(ctx)), con);
                    if let Err(e) = con.send_one(&Hello::Krb5(None)).await {
                        con.abort();
                        return Err(e);
                    }
                    Ok((con, rx))
                }
            },
            Hello::Tls(uifo) => match &self.desired_auth {
                DesiredAuth::Anonymous | DesiredAuth::Krb5 { .. } => bail!(NO),
                DesiredAuth::Local => {
                    let user = self.verify_user(uifo);
                    let rx = self.register_client(max_clients, slack, user)?;
                    channel::write_raw(&mut con, &Hello::Local(None)).await?;
                    Ok((Channel::new::<ServerCtx, TcpStream>(None, con), rx))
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
                    let rx = self.register_client(max_clients, slack, user)?;
                    let mut con = Channel::new::<
                        ServerCtx,
                        tokio_rustls::server::TlsStream<TcpStream>,
                    >(None, tls);
                    if let Err(e) = con.send_one(&Hello::Tls(None)).await {
                        con.abort();
                        return Err(e);
                    }
                    Ok((con, rx))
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

    fn record_queued(
        &mut self,
        con: &WriteChannel,
        flush_first: bool,
        timeout: Option<Duration>,
    ) {
        if con.bytes_queued() > 0 {
            self.msg_sent = true;
            if flush_first {
                // CR claude for gemini: [bug/low] Keeps the first start time with the
                // smaller timeout, so a commit(Some(5s)) drained 30 s into a slow
                // commit(None) cuts the client off at the next heartbeat. Fix: keep one
                // deadline, the earlier of the old one and now + timeout. Also,
                // drain_updates_locked encodes everything queued for the client with the
                // publisher locked, and puts it in a buffer without a limit; taking the
                // updates under the lock and encoding them after would do. New in this
                // round. Read, not tested. (rv-pub-27)
                self.flush_timeout = match (self.flush_timeout, timeout) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                if self.flushing_updates.is_none() {
                    self.flushing_updates = Some(Instant::now());
                }
            }
        }
    }

    fn drain_updates_locked(
        &mut self,
        pb: &mut PublisherInner,
        con: &mut WriteChannel,
        updates: &mut Receiver<(Option<Duration>, Update)>,
        gc: &mut bool,
    ) -> Result<()> {
        if self.updates_closed {
            return Ok(());
        }
        loop {
            match updates.try_recv() {
                Ok((timeout, mut up)) => {
                    let flush_first = timeout.is_some() || !up.updates.is_empty();
                    for m in up.updates.drain(..) {
                        con.queue_send(&m)?;
                    }
                    if let Some(usubs) = &mut up.unsubscribes {
                        for id in usubs.drain(..) {
                            *gc = true;
                            push_writes(&mut self.write_batches, &mut self.blocked_sends);
                            unsubscribe(pb, self.client, id);
                            con.queue_send(&publisher::From::Unsubscribed(id))?;
                        }
                    }
                    self.record_queued(con, flush_first, timeout);
                }
                Err(TryRecvError::Closed) => {
                    self.updates_closed = true;
                    break;
                }
                Err(TryRecvError::Empty) => break,
            }
        }
        Ok(())
    }

    fn subscribe(
        &mut self,
        pb: &mut MutexGuard<PublisherInner>,
        con: &mut WriteChannel,
        updates: &mut Receiver<(Option<Duration>, Update)>,
        path: Path,
        permissions: Permissions,
        gc: &mut bool,
    ) -> Result<()> {
        let allowed = pb.by_path.get(&path).copied();
        if let Some(id) = allowed
            && !extended_auth_allows(pb, self.client, id)
        {
            con.queue_send(&publisher::From::Denied(path))?;
            return Ok(());
        }
        self.drain_updates_locked(&mut **pb, con, updates, gc)?;
        let t = &mut **pb;
        match t.by_path.get(&path).copied() {
            current if allowed.is_some() && current != allowed => {
                con.queue_send(&publisher::From::NoSuchValue(path))?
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
                    con.queue_send(&publisher::From::NoSuchValue(path))?;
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
                    con.queue_send(&m)?;
                    if let Some(waiters) = t.wait_clients.remove(&id) {
                        for tx in waiters {
                            let _ = tx.send(());
                        }
                    }
                    t.send_event(Event::Subscribe(id, self.client));
                }
            }
        }
        Ok(())
    }

    fn handle_deferred_sub(
        &mut self,
        con: &mut WriteChannel,
        updates: &mut Receiver<(Option<Duration>, Update)>,
        s: Option<BatchItem<(Path, Permissions)>>,
    ) -> Result<()> {
        match s {
            None => (),
            Some(BatchItem::InBatch(v)) => {
                self.deferred_subs_batch.push(v);
            }
            Some(BatchItem::EndBatch) => match self.publisher.upgrade() {
                None => {
                    self.deferred_subs_batch.clear();
                }
                Some(t) => {
                    let mut pb = t.0.lock();
                    let mut deferred = mem::take(&mut self.deferred_subs_batch);
                    let mut gc = false;
                    let mut res = Ok(());
                    for (path, perms) in deferred.drain(..) {
                        if !pb.by_path.contains_key(path.as_ref()) {
                            let m = publisher::From::NoSuchValue(path);
                            if let Err(e) = con.queue_send(&m) {
                                res = Err(e);
                                break;
                            }
                        } else {
                            gc = true;
                            if let Err(e) = self
                                .subscribe(&mut pb, con, updates, path, perms, &mut gc)
                            {
                                res = Err(e);
                                break;
                            }
                        }
                    }
                    self.deferred_subs_batch = deferred;
                    if gc {
                        pb.hc_subscribed.retain(|_, v| Arc::get_mut(v).is_none());
                    }
                    res?;
                }
            },
        }
        Ok(())
    }

    fn handle_batch_inner(
        &mut self,
        con: &mut WriteChannel,
        updates: &mut Receiver<(Option<Duration>, Update)>,
    ) -> Result<()> {
        use protocol::publisher::{From, To::*};
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs();
        let t_st = self.publisher.upgrade().ok_or_else(|| anyhow!("dead publisher"))?;
        let mut pb = t_st.0.lock();
        let mut batch = mem::take(&mut self.batch);
        let mut gc = false;
        let mut res = Ok(());
        for msg in batch.drain(..) {
            let step = match msg {
                Subscribe { path, resolver, timestamp, permissions, token } => {
                    gc = true;
                    match self.desired_auth {
                        DesiredAuth::Anonymous => self.subscribe(
                            &mut pb,
                            con,
                            updates,
                            path,
                            Permissions::all(),
                            &mut gc,
                        ),
                        DesiredAuth::Krb5 { .. }
                        | DesiredAuth::Local
                        | DesiredAuth::Tls { .. } => {
                            let secret = self.secrets.read().get(&resolver).copied();
                            match secret {
                                None => {
                                    debug!("denied, no stored secret for {}", resolver);
                                    con.queue_send(&From::Denied(path))
                                }
                                Some(secret) => match check_token(
                                    token,
                                    now,
                                    secret,
                                    timestamp,
                                    permissions,
                                    &path,
                                ) {
                                    Err(e) => Err(e),
                                    Ok((false, _)) => {
                                        debug!("subscribe permission denied");
                                        con.queue_send(&From::Denied(path))
                                    }
                                    Ok((true, permissions)) => self.subscribe(
                                        &mut pb,
                                        con,
                                        updates,
                                        path,
                                        permissions,
                                        &mut gc,
                                    ),
                                },
                            }
                        }
                    }
                }
                Write(id, r, v, wid) => write(
                    &mut *pb,
                    con,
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
                    self.drain_updates_locked(&mut *pb, con, updates, &mut gc).and_then(
                        |()| {
                            unsubscribe(&mut *pb, self.client, id);
                            con.queue_send(&From::Unsubscribed(id))
                        },
                    )
                }
            };
            if let Err(e) = step {
                res = Err(e);
                break;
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
        updates: &mut Receiver<(Option<Duration>, Update)>,
    ) -> Result<()> {
        use protocol::publisher::From;
        let r = self.handle_batch_inner(con, updates);
        push_writes(&mut self.write_batches, &mut self.blocked_sends);
        r?;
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
        (timeout, mut up): (Option<Duration>, Update),
    ) -> Result<()> {
        let flush_first = timeout.is_some() || !up.updates.is_empty();
        for m in up.updates.drain(..) {
            con.queue_send(&m)?
        }
        if let Some(usubs) = &mut up.unsubscribes
            && !usubs.is_empty()
        {
            let t_st =
                self.publisher.upgrade().ok_or_else(|| anyhow!("dead publisher"))?;
            let mut pb = t_st.0.lock();
            push_writes(&mut self.write_batches, &mut self.blocked_sends);
            for id in usubs.drain(..) {
                unsubscribe(&mut *pb, self.client, id);
                con.queue_send(&publisher::From::Unsubscribed(id))?;
            }
            pb.hc_subscribed.retain(|_, v| Arc::get_mut(v).is_none());
        }
        self.record_queued(con, flush_first, timeout);
        Ok(())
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
            flushing: bool,
            c: &mut Receiver<(Option<Duration>, Update)>,
        ) -> Option<(Option<Duration>, Update)> {
            if flushing { future::pending().await } else { c.next().await }
        }
        async fn read_from_subscriber(
            con: &mut ReadChannel,
            batch: &mut Vec<publisher::To>,
            blocked: &mut FuturesUnordered<BlockedSendFut>,
            receipts_full: bool,
        ) -> Result<()> {
            loop {
                if blocked.len() > 0 {
                    blocked.next().await;
                } else if receipts_full {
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
        let (mut read_con, mut write_con, mut updates) = {
            let _permit = hello_permit;
            let (con, updates) =
                time::timeout(HELLO_TIMEOUT, self.hello(con, max_clients, slack))
                    .await??;
            let (read_con, write_con) = con.split();
            (read_con, write_con, updates)
        };
        let mut receipts: Vec<publisher::From> = vec![];
        let res: Result<()> = async {
            loop {
                // CR claude for gemini: [bug/medium] A committed update can be lost when
                // the publisher shuts down. drain_updates_locked takes the last updates off
                // the queue and sets updates_closed, and this breaks before they are
                // flushed. "dead publisher" is an error, so that aborts the connection too.
                // New in this round. Test: an_update_committed_before_a_shutdown_is_sent.
                // Fix: drop updates_closed, since updates.next() gives None once the queue
                // is closed and empty, and end cleanly when the publisher is gone.
                // (rv-pub-25)
                if self.updates_closed {
                    break Ok(());
                }
                let receipts_full =
                    self.pending_receipts.inner().len() >= MAX_PENDING_RECEIPTS;
                select_biased! {
                    r = flush(&mut write_con).fuse() => {
                        r?;
                        self.flushing_updates = None;
                        self.flush_timeout = None;
                    },
                    _ = hb.tick().fuse() => {
                        if !self.msg_sent {
                            write_con.queue_send(&publisher::From::Heartbeat)?;
                        }
                        self.msg_sent = false;
                        if let (Some(ts), Some(timeout)) = (self.flushing_updates, self.flush_timeout) {
                            if ts.elapsed() > timeout {
                                bail!("client timed out")
                            }
                        }
                    },
                    s = self.deferred_subs.next() =>
                        self.handle_deferred_sub(&mut write_con, &mut updates, s)?,
                    () = next_receipt(&mut self.pending_receipts, &mut receipts).fuse() => {
                        for m in receipts.drain(..) {
                            write_con.queue_send(&m)?;
                            self.msg_sent = true;
                        }
                    },
                    r = read_from_subscriber(
                        &mut read_con,
                        &mut self.batch,
                        &mut self.blocked_sends,
                        receipts_full
                    ).fuse() => match r {
                        Err(e) => return Err(Error::from(e)),
                        Ok(()) => self.handle_batch(&mut write_con, &mut updates)?,
                    },
                    // CR claude for gemini: [bug/medium] While a commit(None) is being
                    // flushed no update is read, so the timeout of a later commit isn't
                    // seen until the queue is full. A client that stalls on a commit(None)
                    // isn't cut off by the commit(Some(1s)) after it, though
                    // UpdateBatch::commit says it will be. Test:
                    // one_commit_with_a_timeout_cuts_off_a_stalled_client. It fails on
                    // c91ca377 too. (rv-pub-26)
                    u = read_updates(self.flushing_updates.is_some(), &mut updates).fuse() => {
                        match u {
                            None => break Ok(()),
                            Some(u) => self.handle_updates(&mut write_con, u)?,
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

    /// A batch of subscribes takes the secrets while it has the publisher locked
    #[tokio::test(flavor = "multi_thread")]
    async fn a_hello_leaves_the_secrets_free_while_it_waits() -> Result<()> {
        let env = InternalOnly::new().await?;
        let pb = env.publisher().clone();
        let secrets = pb.0.lock().resolver.secrets();
        let mut user = user(&["eve", "users"]);
        secrets.write().insert(user.resolver, SECRET);
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?;
        user.sign(SECRET, now.as_secs());
        let mut ctx = ClientCtx::new(
            ClId::new(),
            secrets.clone(),
            pb.downgrade(),
            DesiredAuth::Local,
            None,
        );
        let locked = pb.0.lock();
        let hello = std::thread::spawn(move || ctx.set_user(Some(user)));
        std::thread::sleep(Duration::from_millis(300));
        let waited = !hello.is_finished();
        let free = secrets.try_write_for(Duration::from_secs(1)).is_some();
        drop(locked);
        hello.join().unwrap();
        assert!(waited, "the hello did not need the publisher");
        assert!(free, "the hello has the secrets locked");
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
