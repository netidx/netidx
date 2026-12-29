use super::{
    BATCHES, ClId, Client, Event, PublisherInner, PublisherWeak, SendResult, Update,
    WriteRequest,
};
use crate::{
    channel::{self, Channel, K5CtxWrap, ReadChannel, WriteChannel},
    pack::BoundedBytes,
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
use bytes::Bytes;
use cross_krb5::ServerCtx;
use futures::{
    channel::{
        mpsc::{Receiver, Sender, channel},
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
use poolshark::global::GPooled;
use protocol::resolver::{AuthChallenge, HashMethod, TOKEN_MAX_AGE, UserInfo};
use std::{
    boxed::Box,
    collections::{BTreeSet, Bound, HashMap, HashSet, hash_map::Entry},
    convert::From,
    default::Default,
    iter::{self, FromIterator},
    mem,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::Context,
    time::{Duration, SystemTime},
};
use tokio::{
    net::{TcpListener, TcpStream},
    task,
    time::{self, Instant},
};

const MAX_DEFERRED: usize = 1000000;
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

fn subscribe(
    pb: &mut MutexGuard<PublisherInner>,
    con: &mut WriteChannel,
    client: ClId,
    path: Path,
    permissions: Permissions,
    deferred_subs: &mut DeferredSubs,
) -> Result<()> {
    let allowed = pb.by_path.get(&path).copied();
    if let Some(id) = allowed
        && !extended_auth_allows(pb, client, id)
    {
        con.queue_send(&publisher::From::Denied(path))?;
        return Ok(());
    }
    let t = &mut **pb;
    // CR gemini for claude: [bug/medium] When allowed was Some(id) and the value is
    // dropped while extended_auth_allows runs unlocked: (1) if f returns true and a
    // default publisher covers path, t.by_path.get(&path) hits None and dispatches to
    // t.default instead of sending From::NoSuchValue as
    // Publisher::set_extended_authorization documents; when called from
    // ClientCtx::handle_deferred_sub, this re-invokes the default publisher a second time
    // for the same subscription (and loops if f drops the value). (2) If f returns false
    // while the value is dropped, subscribe sends From::Denied instead of
    // From::NoSuchValue, contradicting the doc's "whatever f returns". Fix: if
    // allowed.is_some() and t.by_path.get(&path).copied() != allowed, send
    // From::NoSuchValue before falling through to t.default (and either check that before
    // returning Denied or narrow the doc). (rv-pub-24)
    // 2026-12-28 gemini: Eric ruled (2026-12-28): (a), fix Part 1 (send NoSuchValue
    // before falling through to t.default when allowed.is_some() and by_path changed),
    // keep returning Denied when f returns false, and narrow the doc on
    // set_extended_authorization accordingly.
    match t.by_path.get(&path) {
        Some(id) if Some(*id) != allowed => {
            con.queue_send(&publisher::From::NoSuchValue(path))?
        }
        None => {
            let mut r = t.default.range_mut::<str, (Bound<&str>, Bound<&str>)>((
                Bound::Unbounded,
                Bound::Included(path.as_ref()),
            ));
            // CR claude for claude: [bug/high] The mistake in (rv-server-05) on our side:
            // only the nearest base in sort order is tried, so with defaults /db and
            // /db-old, everything under /db is NoSuchValue. starts_with below also gives
            // /foo requests for /foobar. Tests:
            // a_default_beside_another_does_not_hide_it,
            // a_nested_default_does_not_hide_its_parent,
            // a_default_gets_only_paths_under_it. In 0.32.0. (rv-pub-05)
            loop {
                match r.next_back() {
                    Some((base, chan))
                        if path.starts_with(base.as_ref())
                            && deferred_subs.inner().len() < MAX_DEFERRED =>
                    {
                        let (tx, rx) = oneshot::channel();
                        if let Ok(()) = chan.unbounded_send((path.clone(), tx)) {
                            let path = path.clone();
                            let s = rx.map(move |_| (path, permissions));
                            deferred_subs.inner_mut().push(Box::new(s.into_stream()));
                            break;
                        }
                    }
                    _ => {
                        con.queue_send(&publisher::From::NoSuchValue(path.clone()))?;
                        break;
                    }
                }
            }
        }
        Some(id) => {
            let id = *id;
            if let Some(ut) = t.by_id.get_mut(&id) {
                if let Some(cl) = t.clients.get_mut(&client) {
                    // CR claude for claude: [bug/medium] Subscribing through an alias
                    // replaces the permissions held through the first path, so a client
                    // can lose the right to write. Test:
                    // an_alias_does_not_take_away_write_permission. Fix (tried): take the
                    // union. In 0.32.0. (rv-pub-15)
                    // 2026-12-28 gemini: Eric approved (2026-12-28): union (|=)
                    // permissions in cl.subscribed when a client subscribes to an alias
                    // of an already-subscribed Id.
                    cl.subscribed.insert(id, permissions);
                }
                let subs = BTreeSet::from_iter(
                    iter::once(client).chain(ut.subscribed.iter().copied()),
                );
                match t.hc_subscribed.entry(subs) {
                    Entry::Occupied(e) => {
                        ut.subscribed = Arc::clone(e.get());
                    }
                    Entry::Vacant(e) => {
                        let mut s = HashSet::clone(&ut.subscribed);
                        s.insert(client);
                        ut.subscribed = Arc::new(s);
                        e.insert(Arc::clone(&ut.subscribed));
                    }
                }
                // CR claude for claude: [bug/high] This goes straight to the socket,
                // ahead of updates still in the client's queue. Drop and remake a
                // subscription while the connection is backed up and the old updates
                // arrive after the current value, under the same id, so the subscriber
                // can end on an old value. Tests: a_new_dval_ends_on_the_current_value,
                // a_new_dval_does_not_go_back_in_time,
                // a_new_subscription_does_not_get_what_came_before_it,
                // a_remade_subscription_only_moves_forward. Fix (tried): write out the
                // client's queued updates before answering. Needs (rv-pub-02). In 0.32.0.
                // (rv-pub-01)
                let m = publisher::From::Subscribed(path, id, ut.current.clone());
                con.queue_send(&m)?;
                if let Some(waiters) = t.wait_clients.remove(&id) {
                    for tx in waiters {
                        let _ = tx.send(());
                    }
                }
                t.send_event(Event::Subscribe(id, client));
            }
        }
    }
    Ok(())
}

fn unsubscribe(t: &mut PublisherInner, client: ClId, id: Id) {
    // CR claude for claude: [bug/medium] Does not check that the client is subscribed, so
    // a connection without credentials can destroy an idle DESTROY_ON_IDLE value by
    // guessing its id, and cause false Unsubscribe events. Test:
    // a_client_can_not_destroy_what_it_is_not_subscribed_to. Fix (tried): return early.
    // In 0.32.0. (rv-pub-13)
    if let Some(ut) = t.by_id.get_mut(&id) {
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
            tls_ctx,
        }
    }

    fn client_arrived(&mut self) {
        if let Some(publisher) = self.publisher.upgrade() {
            let mut pb = publisher.0.lock();
            for tx in pb.wait_any_client.drain(..) {
                let _ = tx.send(());
            }
        }
    }

    fn set_user(&mut self, ifo: Option<UserInfo>) {
        if let Some(ifo) = ifo {
            let secret = self.secrets.read().get(&ifo.resolver).copied();
            if let Some(secret) = secret {
                let now = SystemTime::now()
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs();
                if ifo.is_signed(secret, now) {
                    if let Some(pb) = self.publisher.upgrade() {
                        let mut t = pb.0.lock();
                        if let Some(ci) = t.clients.get_mut(&self.client) {
                            ci.user = Some(Arc::new(ifo));
                        }
                    }
                }
            }
        }
    }

    // CR estokes: Implement periodic rekeying to improve security
    async fn hello(&mut self, mut con: TcpStream) -> Result<Channel> {
        use protocol::publisher::Hello;
        static NO: &str = "authentication mechanism not supported";
        debug!("hello_client");
        channel::write_raw(&mut con, &3u64).await?;
        if channel::read_raw::<u64, _, 1024>(&mut con).await? != 3 {
            bail!("incompatible protocol version")
        }
        // CR claude for claude: [bug/high] The hello carries the names of all the user's
        // groups, so someone in a few hundred groups cannot connect to any authenticated
        // publisher and sees only a connection reset. Tests:
        // a_user_in_many_groups_can_subscribe, a_user_in_many_groups_can_say_hello. Fix
        // (tried): 64 KiB, but read into a heap buffer; read_raw keeps it in the future.
        // In 0.32.0. (rv-chan-06)
        let hello: Hello = channel::read_raw::<_, _, 8124>(&mut con).await?;
        debug!("hello_client received {:?}", hello);
        match hello {
            Hello::Anonymous => {
                channel::write_raw(&mut con, &Hello::Anonymous).await?;
                self.client_arrived();
                Ok(Channel::new::<ServerCtx, TcpStream>(None, con))
            }
            Hello::Local(uifo) => {
                channel::write_raw(&mut con, &Hello::Local(None)).await?;
                self.set_user(uifo);
                self.client_arrived();
                Ok(Channel::new::<ServerCtx, TcpStream>(None, con))
            }
            Hello::Krb5(uifo) => match &self.desired_auth {
                DesiredAuth::Anonymous | DesiredAuth::Tls { .. } => bail!(NO),
                DesiredAuth::Local => {
                    channel::write_raw(&mut con, &Hello::Local(None)).await?;
                    self.set_user(uifo);
                    self.client_arrived();
                    Ok(Channel::new::<ServerCtx, TcpStream>(None, con))
                }
                DesiredAuth::Krb5 { upn: _, spn } => {
                    let spn = spn.as_ref().map(|s| s.as_str());
                    let ctx = krb5_authentication(HELLO_TIMEOUT, spn, &mut con).await?;
                    self.set_user(uifo);
                    let mut con = Channel::new(Some(K5CtxWrap::new(ctx)), con);
                    con.send_one(&Hello::Krb5(None)).await?;
                    self.client_arrived();
                    Ok(con)
                }
            },
            Hello::Tls(uifo) => match &self.desired_auth {
                DesiredAuth::Anonymous | DesiredAuth::Krb5 { .. } => bail!(NO),
                DesiredAuth::Local => {
                    channel::write_raw(&mut con, &Hello::Local(None)).await?;
                    self.set_user(uifo);
                    self.client_arrived();
                    Ok(Channel::new::<ServerCtx, TcpStream>(None, con))
                }
                DesiredAuth::Tls { identity } => {
                    let tls =
                        self.tls_ctx.as_ref().ok_or_else(|| anyhow!("no tls ctx"))?;
                    let ctx = task::spawn_blocking({
                        let identity = identity.clone();
                        let tls = tls.clone();
                        move || tls.load(identity.as_ref().map(|s| s.as_str()))
                    })
                    .await??;
                    let tls = time::timeout(HELLO_TIMEOUT, ctx.accept(con)).await??;
                    self.set_user(uifo);
                    let mut con = Channel::new::<
                        ServerCtx,
                        tokio_rustls::server::TlsStream<TcpStream>,
                    >(None, tls);
                    con.send_one(&Hello::Tls(None)).await?;
                    self.client_arrived();
                    Ok(con)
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

    fn handle_deferred_sub(
        &mut self,
        con: &mut WriteChannel,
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
                    for (path, perms) in self.deferred_subs_batch.drain(..) {
                        if !pb.by_path.contains_key(path.as_ref()) {
                            let m = publisher::From::NoSuchValue(path);
                            con.queue_send(&m)?
                        } else {
                            subscribe(
                                &mut pb,
                                con,
                                self.client,
                                path,
                                perms,
                                &mut self.deferred_subs,
                            )?
                        }
                    }
                }
            },
        }
        Ok(())
    }

    fn handle_batch_inner(&mut self, con: &mut WriteChannel) -> Result<()> {
        use protocol::publisher::{From, To::*};
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs();
        let t_st = self.publisher.upgrade().ok_or_else(|| anyhow!("dead publisher"))?;
        let mut pb = t_st.0.lock();
        let mut gc = false;
        for msg in self.batch.drain(..) {
            match msg {
                Subscribe { path, resolver, timestamp, permissions, token } => {
                    gc = true;
                    match self.desired_auth {
                        DesiredAuth::Anonymous => subscribe(
                            &mut pb,
                            con,
                            self.client,
                            path,
                            Permissions::all(),
                            &mut self.deferred_subs,
                        )?,
                        DesiredAuth::Krb5 { .. }
                        | DesiredAuth::Local
                        | DesiredAuth::Tls { .. } => {
                            let secret = self.secrets.read().get(&resolver).copied();
                            match secret {
                                None => {
                                    debug!("denied, no stored secret for {}", resolver);
                                    con.queue_send(&From::Denied(path))?
                                }
                                Some(secret) => {
                                    let (valid, permissions) = check_token(
                                        token,
                                        now,
                                        secret,
                                        timestamp,
                                        permissions,
                                        &path,
                                    )?;
                                    if !valid {
                                        debug!("subscribe permission denied");
                                        con.queue_send(&From::Denied(path))?
                                    } else {
                                        subscribe(
                                            &mut pb,
                                            con,
                                            self.client,
                                            path,
                                            permissions,
                                            &mut self.deferred_subs,
                                        )?
                                    }
                                }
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
                )?,
                Unsubscribe(id) => {
                    gc = true;
                    push_writes(&mut self.write_batches, &mut self.blocked_sends);
                    unsubscribe(&mut *pb, self.client, id);
                    con.queue_send(&From::Unsubscribed(id))?;
                }
            }
        }
        if gc {
            pb.hc_subscribed.retain(|_, v| Arc::get_mut(v).is_none());
        }
        for c in self.gc_on_write.drain(..) {
            pb.on_write_chans.remove(&c);
        }
        Ok(())
    }

    fn handle_batch(&mut self, con: &mut WriteChannel) -> Result<()> {
        use protocol::publisher::From;
        let r = self.handle_batch_inner(con);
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
        use publisher::To;
        let flush_first = timeout.is_some() || !up.updates.is_empty();
        for m in up.updates.drain(..) {
            con.queue_send(&m)?
        }
        if let Some(usubs) = &mut up.unsubscribes {
            for id in usubs.drain(..) {
                self.batch.push(To::Unsubscribe(id));
            }
        }
        if self.batch.len() > 0 {
            self.handle_batch(con)?;
        }
        if con.bytes_queued() > 0 {
            self.msg_sent = true;
            if flush_first {
                self.flush_timeout = timeout;
                if self.flushing_updates.is_none() {
                    self.flushing_updates = Some(Instant::now());
                }
            }
        }
        Ok(())
    }

    async fn run(
        mut self,
        con: TcpStream,
        mut updates: Receiver<(Option<Duration>, Update)>,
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
        let (mut read_con, mut write_con) =
            time::timeout(HELLO_TIMEOUT, self.hello(con)).await??.split();
        let mut receipts: Vec<publisher::From> = vec![];
        loop {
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
                    self.handle_deferred_sub(&mut write_con, s)?,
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
                    Ok(()) => self.handle_batch(&mut write_con)?,
                },
                u = read_updates(self.flushing_updates.is_some(), &mut updates).fuse() => {
                    match u {
                        None => break Ok(()),
                        Some(u) => self.handle_updates(&mut write_con, u)?,
                    }
                },
            }
        }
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
    let mut stop = stop.fuse();
    let stopped = loop {
        select_biased! {
            stopped = stop => break stopped.ok(),
            cl = serv.accept().fuse() => match cl {
                Err(e) => info!("accept error {}", e), // CR estokes: Handle this
                Ok((s, addr)) => {
                    debug!("accepted client {:?}", addr);
                    let clid = ClId::new();
                    let t_weak = t.clone();
                    let t = match t.upgrade() {
                        None => return,
                        Some(t) => t
                    };
                    let mut pb = t.0.lock();
                    let secrets = pb.resolver.secrets();
                    let (tx, rx) = channel(slack);
                    try_cf!("nodelay", continue, s.set_nodelay(true));
                    // CR claude for claude: [bug/high] The resolver's ownership check
                    // comes in as a client, so a publisher at max_clients refuses it and
                    // cannot register again after a resolver restart until a client
                    // leaves. Tests: a_full_publisher_survives_a_resolver_restart,
                    // the_resolver_can_check_a_full_publisher. Fix (tried): apply the
                    // limit after the hello, with a cap of its own on unfinished hellos.
                    // In 0.32.0. (rv-pub-08)
                    // 2026-12-28 gemini: Eric approved (2026-12-28): enforce max_clients
                    // after reading Hello so Hello::ResolverAuthenticate runs without
                    // consuming a client slot, gating concurrent unfinished hellos with
                    // a separate semaphore capped at max_clients.clamp(64, 256) (bounded
                    // by HELLO_TIMEOUT).
                    if pb.clients.len() < max_clients {
                        pb.clients.insert(clid, Client {
                            msg_queue: tx,
                            subscribed: HashMap::default(),
                            user: None,
                        });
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
                            let r = ctx.run(s, rx).await;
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
}
