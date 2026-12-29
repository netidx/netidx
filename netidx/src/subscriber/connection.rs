use super::{
    BATCHES, ConId, DECODE_BATCHES, DvDead, DvState, DvalWeak, Event, PendingId, SubId,
    SubStatus, SubscribeError, SubscribeErrors, SubscribeValRequest, Subscriber,
    SubscriberInner, SubscriberWeak, ToCon, UpdatesFlags, Val, ValId, ValInner, ValWeak,
    WUpdateChan,
};
pub use crate::protocol::value::{FromValue, Value};
pub use crate::resolver_client::DesiredAuth;
use crate::{
    batch_channel::BatchReceiver,
    channel::{self, Channel, K5CtxWrap, ReadChannel, WriteChannel},
    path::Path,
    protocol::{
        self,
        publisher::{From, Id, To, WriteId},
        resolver::TargetAuth,
    },
    resolver_client::common::krb5_authentication,
    tls,
    utils::ChanId,
};
use ahash::AHashMap;
use anyhow::{Error, Result, anyhow};
use arcstr::ArcStr;
use compact_str::format_compact;
use cross_krb5::ClientCtx;
use futures::{
    channel::{
        mpsc::{self, Receiver},
        oneshot,
    },
    prelude::*,
    select_biased,
    stream::FuturesUnordered,
};
use log::{info, trace};
use nohash::{IntMap, IntSet};
use parking_lot::Mutex;
use poolshark::{global::GPooled, local::LPooled};
use protocol::resolver::UserInfo;
use smallvec::SmallVec;
use std::{
    collections::hash_map::Entry,
    fmt, mem,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, atomic::AtomicU64},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    task,
    time::{self, Instant},
};
use triomphe::Arc as TArc;

#[derive(Debug)]
struct Sub {
    val_id: ValId,
    pending_id: PendingId,
    path: Path,
    sub_id: SubId,
    streams: SmallVec<[(ChanId, WUpdateChan); 1]>,
    last: Option<TArc<Mutex<Event>>>,
    val: ValWeak,
}

struct ChanEntry {
    tx: WUpdateChan,
    batch: GPooled<Vec<(SubId, Event)>>,
    subs: usize,
    has_unsub: bool,
}

type ByChan = IntMap<ChanId, ChanEntry>;

fn finish_sub_streams(by_chan: &mut ByChan, gc_chan: &mut IntSet<ChanId>, sub: &mut Sub) {
    for (chan_id, c) in sub.streams.drain(..) {
        if let Some(entry) = by_chan.get_mut(&chan_id) {
            if !c.0.is_closed() {
                entry.batch.push((sub.sub_id, Event::Unsubscribed));
                entry.has_unsub = true;
            }
            entry.subs = entry.subs.saturating_sub(1);
            if entry.subs == 0 || c.0.is_closed() {
                gc_chan.insert(chan_id);
            }
        }
    }
}

fn prune_closed_streams(
    by_chan: &mut ByChan,
    gc_chan: &mut IntSet<ChanId>,
    streams: &mut SmallVec<[(ChanId, WUpdateChan); 1]>,
) {
    streams.retain(|(chan_id, c)| {
        if c.0.is_closed() {
            trace!("removing closed stream");
            if let Some(entry) = by_chan.get_mut(chan_id) {
                entry.subs = entry.subs.saturating_sub(1);
            }
            gc_chan.insert(*chan_id);
            false
        } else {
            true
        }
    });
}

fn unsubscribe_detached(
    by_chan: &mut ByChan,
    gc_chan: &mut IntSet<ChanId>,
    sub: &mut Sub,
    reason: SubscribeError,
) {
    finish_sub_streams(by_chan, gc_chan, sub);
    if let Some(val) = sub.val.upgrade() {
        val.mark_dead(reason);
    }
    if let Some(last) = &sub.last {
        *last.lock() = Event::Unsubscribed;
    }
}

/// Take `path`'s live or pending Dval out of its map if `sub_id` is its
/// subscription, or if it was dropped. A Dval made after the path's last
/// Val was dropped has a subscription of its own, which the end of the
/// dropped one must leave alone.
fn take_durable(
    subscriber: &mut SubscriberInner,
    path: &Path,
    sub_id: SubId,
) -> Option<DvalWeak> {
    let ours = |w: Option<&DvalWeak>| match w.map(|w| w.upgrade()) {
        None => false,
        Some(None) => true,
        Some(Some(ds)) => ds.0.lock().sub_id == sub_id,
    };
    if ours(subscriber.durable_alive.get(path)) {
        subscriber.durable_alive.remove(path)
    } else if ours(subscriber.durable_pending.get(path)) {
        subscriber.durable_pending.remove(path)
    } else {
        None
    }
}

fn finish_unsubscribe(
    subscriber: &mut SubscriberInner,
    sub: Sub,
    reason: SubscribeError,
) {
    if let Some(dsw) = take_durable(subscriber, &sub.path, sub.sub_id) {
        trace!("unsubscribing {}", sub.path);
        if let Some(ds) = dsw.upgrade() {
            let mut inner = ds.0.lock();
            let now = Instant::now();
            let next_try = now + super::backoff(&mut inner, now);
            let (before, errors) = match &mut inner.sub {
                DvState::Dead(d) => {
                    let before = d.errors;
                    d.errors.insert(reason);
                    d.next_try = next_try;
                    (before, d.errors)
                }
                DvState::Subscribed(_) => {
                    let errors = SubscribeErrors::from(reason);
                    inner.sub = DvState::Dead(Box::new(DvDead {
                        queued_writes: Vec::new(),
                        waiting: Vec::new(),
                        next_try,
                        errors,
                    }));
                    (SubscribeErrors::default(), errors)
                }
                DvState::Dropped => unreachable!(),
            };
            if errors != before {
                subscriber.record_error(inner.sub_id, errors);
            }
            subscriber.durable_dead.insert(sub.path.clone(), dsw);
            let _ = subscriber.trigger_resub.unbounded_send(());
        }
    }
    match subscriber.subscribed.entry(sub.path.clone()) {
        Entry::Vacant(_) => (),
        Entry::Occupied(e) => match e.get() {
            SubStatus::Pending(p) if p.id == sub.pending_id => {
                if let SubStatus::Pending(p) = e.remove() {
                    let err = reason.err();
                    super::fanout(&err, &sub.path, p.waiters);
                }
            }
            SubStatus::Pending(_) => (),
            SubStatus::Subscribed(s) => match s.upgrade() {
                None => {
                    e.remove();
                }
                Some(s) => {
                    if s.0.val_id == sub.val_id {
                        e.remove();
                    }
                }
            },
        },
    }
}

/// Refuse the connection for a classified reason.
///
/// Everything else that can go wrong in here is transport, which the caller
/// classifies as `ConnectFailed`.
macro_rules! refuse {
    ($e:ident, $msg:literal) => {
        return Err(SubscribeError::$e.err().context($msg))
    };
}

/// The exchange itself failed, rather than us refusing to attempt it. `cause`
/// says which mechanism, so the operator knows which of the two kinds of
/// message in the log to go looking for.
fn auth_failed(cause: SubscribeError, e: impl fmt::Display) -> Error {
    cause.err().context(format_compact!("{e}"))
}

async fn hello_publisher(
    mut con: TcpStream,
    tls_ctx: Option<tls::CachedConnector>,
    uifo: Option<UserInfo>,
    desired_auth: &DesiredAuth,
    target_auth: &TargetAuth,
) -> Result<Channel> {
    use protocol::publisher::Hello;
    channel::write_raw(&mut con, &3u64).await?;
    if channel::read_raw::<u64, _, 1024>(&mut con).await? != 3 {
        refuse!(ProtocolMismatch, "incompatible protocol version")
    }
    match (desired_auth, target_auth) {
        (DesiredAuth::Anonymous, TargetAuth::Anonymous) => {
            channel::write_raw(&mut con, &Hello::Anonymous).await?;
            match channel::read_raw::<_, _, 8124>(&mut con).await? {
                Hello::Anonymous => (),
                _ => refuse!(ProtocolMismatch, "unexpected response from publisher"),
            }
            Ok(Channel::new::<ClientCtx, TcpStream>(None, con))
        }
        (
            DesiredAuth::Anonymous,
            TargetAuth::Local { .. } | TargetAuth::Krb5 { .. } | TargetAuth::Tls { .. },
        ) => {
            refuse!(AuthFailed, "anonymous access not allowed")
        }
        (
            DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
            TargetAuth::Anonymous,
        ) => {
            refuse!(AuthFailed, "authentication not supported")
        }
        (
            DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
            TargetAuth::Local,
        ) => {
            channel::write_raw(&mut con, &Hello::Local(uifo)).await?;
            match channel::read_raw::<_, _, 8124>(&mut con).await? {
                Hello::Local(_) => (),
                _ => refuse!(ProtocolMismatch, "unexpected response from publisher"),
            }
            Ok(Channel::new::<ClientCtx, TcpStream>(None, con))
        }
        (DesiredAuth::Local, TargetAuth::Krb5 { .. } | TargetAuth::Tls { .. }) => {
            refuse!(AuthFailed, "local auth not supported")
        }
        (DesiredAuth::Krb5 { upn, .. }, TargetAuth::Krb5 { spn }) => {
            let upn = upn.as_ref().map(|p| p.as_str());
            channel::write_raw(&mut con, &Hello::Krb5(uifo)).await?;
            let ctx = krb5_authentication(upn, spn, &mut con)
                .await
                .map_err(|e| auth_failed(SubscribeError::KrbError, e))?;
            let mut con = Channel::new(Some(K5CtxWrap::new(ctx)), con);
            match con.receive::<Hello>().await? {
                Hello::Krb5(_) => (),
                _ => refuse!(ProtocolMismatch, "protocol error"),
            }
            Ok(con)
        }
        (DesiredAuth::Krb5 { .. }, TargetAuth::Tls { .. }) => {
            refuse!(AuthFailed, "desired authentication mechanism not supported")
        }
        (DesiredAuth::Tls { .. }, TargetAuth::Tls { name }) => {
            let tls = tls_ctx
                .clone()
                .ok_or_else(|| auth_failed(SubscribeError::TlsError, "no tls ctx"))?;
            let ctx = task::spawn_blocking({
                let name = name.clone();
                move || tls.load(&name)
            })
            .await?
            .map_err(|e| auth_failed(SubscribeError::TlsError, e))?;
            let name = rustls_pki_types::ServerName::try_from(&**name)
                .map_err(|e| auth_failed(SubscribeError::TlsError, e))?
                .to_owned();
            channel::write_raw(&mut con, &Hello::Tls(uifo)).await?;
            let tls = ctx
                .connect(name, con)
                .await
                .map_err(|e| auth_failed(SubscribeError::TlsError, e))?;
            let mut con = Channel::new::<
                ClientCtx,
                tokio_rustls::client::TlsStream<TcpStream>,
            >(None, tls);
            match con.receive::<Hello>().await? {
                Hello::Tls(_) => (),
                _ => refuse!(ProtocolMismatch, "protocol error"),
            }
            Ok(con)
        }
        (DesiredAuth::Tls { .. }, TargetAuth::Krb5 { .. }) => {
            refuse!(AuthFailed, "desired authentication mechanism not supported")
        }
    }
}

const PERIOD: Duration = Duration::from_secs(100);
const SHUTDOWN_FLUSH_TIMEOUT: Duration = Duration::from_secs(10);

fn decode_task(
    mut con: ReadChannel,
    stop: oneshot::Receiver<()>,
) -> Receiver<Result<(GPooled<Vec<From>>, bool)>> {
    let (mut send, recv) = mpsc::channel(3);
    let mut stop = stop.fuse();
    task::spawn(async move {
        let mut buf = DECODE_BATCHES.take();
        let r: Result<(), anyhow::Error> = loop {
            let mut only_updates = true;
            select_biased! {
                _ = stop => { break Ok(()); },
                r = con.receive_batch_fn(|up| {
                    match up {
                        From::Update(_, _) => (),
                        _ => { only_updates = false }
                    }
                    buf.push(up);
                }).fuse() => match r {
                    Err(e) => {
                        buf.clear();
                        try_cf!(send.send(Err(e)).await)
                    }
                    Ok(()) => {
                        let batch = mem::replace(&mut buf, DECODE_BATCHES.take());
                        try_cf!(send.send(Ok((batch, only_updates))).await)
                    }
                }
            }
        };
        info!("decode task shutting down {:?}", r);
    });
    recv
}

type BlockedChannelFut = Pin<Box<dyn Future<Output = ()> + Send + Sync + 'static>>;

pub(super) struct ConnectionCtx {
    addr: SocketAddr,
    subscriber: SubscriberWeak,
    target_auth: TargetAuth,
    desired_auth: DesiredAuth,
    conid: ConId,
    tls_ctx: Option<tls::CachedConnector>,
    uifo: Option<UserInfo>,
    from_sub: BatchReceiver<ToCon>,
    pending: AHashMap<Path, SubscribeValRequest>,
    subscriptions: IntMap<Id, SmallVec<[Sub; 1]>>,
    deferred_unsubscribes: IntSet<Id>,
    pending_unsubscribes: IntMap<Id, usize>,
    msg_recvd: bool,
    pending_flushes: Vec<oneshot::Sender<()>>,
    pending_writes: IntMap<Id, IntMap<WriteId, oneshot::Sender<Value>>>,
    by_receiver: AHashMap<WUpdateChan, ChanId>,
    by_chan: ByChan,
    gc_chan: IntSet<ChanId>,
    blocked_chan_ids: IntSet<ChanId>,
    blocked_channels: FuturesUnordered<BlockedChannelFut>,
    timed_out: Vec<Path>,
}

impl ConnectionCtx {
    pub(super) fn new(
        addr: SocketAddr,
        subscriber: SubscriberWeak,
        conid: ConId,
        tls_ctx: Option<tls::CachedConnector>,
        uifo: Option<UserInfo>,
        target_auth: TargetAuth,
        desired_auth: DesiredAuth,
        from_sub: BatchReceiver<ToCon>,
    ) -> Self {
        Self {
            addr,
            subscriber,
            target_auth,
            desired_auth,
            conid,
            tls_ctx,
            uifo,
            from_sub,
            pending: AHashMap::default(),
            subscriptions: IntMap::default(),
            deferred_unsubscribes: IntSet::default(),
            pending_unsubscribes: IntMap::default(),
            msg_recvd: false,
            pending_flushes: Vec::new(),
            pending_writes: IntMap::default(),
            by_receiver: AHashMap::default(),
            by_chan: IntMap::default(),
            gc_chan: IntSet::default(),
            blocked_chan_ids: IntSet::default(),
            blocked_channels: FuturesUnordered::<BlockedChannelFut>::new(),
            timed_out: Vec::new(),
        }
    }

    fn prune_pending_writes(&mut self) {
        self.pending_writes.retain(|_, tbl| {
            tbl.retain(|_, tx| !tx.is_canceled());
            !tbl.is_empty()
        });
    }

    fn gc_chans(&mut self) {
        for id in self.gc_chan.drain() {
            if let Some(entry) = self.by_chan.get(&id) {
                if entry.subs == 0 || entry.tx.0.is_closed() {
                    if self.by_receiver.get(&entry.tx) == Some(&id) {
                        self.by_receiver.remove(&entry.tx);
                    }
                    self.by_chan.remove(&id);
                }
            }
        }
    }

    fn queue_unsubscribe(&mut self, write_con: &mut WriteChannel, id: Id) -> Result<()> {
        if self.pending.is_empty() {
            info!("unsubscribe {:?}", id);
            write_con.queue_send(&To::Unsubscribe(id))?;
            *self.pending_unsubscribes.entry(id).or_insert(0) += 1;
        } else {
            self.deferred_unsubscribes.insert(id);
        }
        Ok(())
    }

    fn flush_deferred_unsubscribes(
        &mut self,
        write_con: &mut WriteChannel,
    ) -> Result<()> {
        if self.pending.is_empty() && !self.deferred_unsubscribes.is_empty() {
            for id in self.deferred_unsubscribes.drain() {
                if !self.subscriptions.contains_key(&id) {
                    info!("unsubscribe {:?}", id);
                    write_con.queue_send(&To::Unsubscribe(id))?;
                    *self.pending_unsubscribes.entry(id).or_insert(0) += 1;
                }
            }
        }
        Ok(())
    }

    fn handle_heartbeat(
        &mut self,
        write_con: &mut WriteChannel,
        now: Instant,
    ) -> Result<()> {
        if !self.blocked_channels.is_empty() {
            self.msg_recvd = true;
        } else if !self.msg_recvd {
            bail!("hung publisher");
        } else {
            self.msg_recvd = false;
        }
        self.prune_pending_writes();
        self.pending.retain(|_, req| !req.finished.is_canceled());
        for (path, req) in self.pending.iter() {
            if let Some(deadline) = req.deadline {
                if deadline < now {
                    self.timed_out.push(path.clone());
                }
            }
        }
        for path in self.timed_out.drain(..) {
            if let Some(req) = self.pending.remove(&path) {
                let _ = req.finished.send(Err(SubscribeError::SubscribeTimeout.err()));
            }
        }
        self.flush_deferred_unsubscribes(write_con)?;
        Ok(())
    }

    /// Register `tx` on the subscription `(id, val_id)`. A replay of the last
    /// value goes to `tx` alone, queued behind every update sent before it
    /// joined and ahead of every update after. Returns whether a replay was
    /// queued.
    fn handle_connect_stream(
        &mut self,
        id: Id,
        val_id: ValId,
        tx: WUpdateChan,
        flags: UpdatesFlags,
    ) -> Result<bool> {
        let mut replayed = false;
        if let Some(subs) = self.subscriptions.get_mut(&id) {
            if let Some(sub) = subs.iter_mut().find(|s| s.val_id == val_id) {
                prune_closed_streams(
                    &mut self.by_chan,
                    &mut self.gc_chan,
                    &mut sub.streams,
                );
                if tx.0.is_closed() {
                    return Ok(false);
                }
                let already_have = sub.streams.iter().any(|(_, c)| &tx == c);
                let chan_id =
                    *self.by_receiver.entry(tx.clone()).or_insert_with(ChanId::new);
                let entry = self.by_chan.entry(chan_id).or_insert_with(|| ChanEntry {
                    tx: tx.clone(),
                    batch: BATCHES.take(),
                    subs: 0,
                    has_unsub: false,
                });
                if flags.contains(UpdatesFlags::BEGIN_WITH_LAST)
                    && !(already_have && flags.contains(UpdatesFlags::NO_SPURIOUS))
                {
                    if let Some(last) = &sub.last {
                        if let Event::Update(v) = last.lock().clone() {
                            entry.batch.push((sub.sub_id, Event::Update(v)));
                            replayed = true;
                        }
                    }
                }
                if flags.contains(UpdatesFlags::STOP_COLLECTING_LAST) {
                    trace!("no longer collecting last");
                    sub.last = None;
                }
                if !already_have {
                    trace!("adding new channel to streams");
                    entry.subs += 1;
                    sub.streams.push((chan_id, tx));
                }
            }
        }
        Ok(replayed)
    }

    fn handle_from_sub(
        &mut self,
        write_con: &mut WriteChannel,
        mut batch: GPooled<Vec<ToCon>>,
    ) -> Result<bool> {
        let mut send_updates = false;
        for msg in batch.drain(..) {
            match msg {
                ToCon::Subscribe(req) => {
                    let path = req.path.clone();
                    let resolver = req.resolver;
                    let token = req.token.clone();
                    let permissions = req.permissions;
                    let timestamp = req.timestamp;
                    self.pending.insert(path.clone(), req);
                    info!("subscribe {path}");
                    let m =
                        To::Subscribe { path, resolver, timestamp, permissions, token };
                    trace!("subscribe {m:?}");
                    write_con.queue_send(&m)?
                }
                ToCon::Unsubscribe(id, val_id) => {
                    if let Entry::Occupied(mut e) = self.subscriptions.entry(id) {
                        if let Some(pos) = e.get().iter().position(|s| s.val_id == val_id)
                        {
                            let mut sub = e.get_mut().swap_remove(pos);
                            let path = sub.path.clone();
                            if !sub.streams.is_empty() {
                                finish_sub_streams(
                                    &mut self.by_chan,
                                    &mut self.gc_chan,
                                    &mut sub,
                                );
                                send_updates = true;
                            }
                            if let Some(last) = &sub.last {
                                *last.lock() = Event::Unsubscribed;
                            }
                            if let Some(subscriber) = self.subscriber.upgrade() {
                                let mut t = subscriber.0.lock();
                                match t.subscribed.entry(sub.path) {
                                    Entry::Vacant(_) => (),
                                    Entry::Occupied(se) => match se.get() {
                                        SubStatus::Pending(p)
                                            if p.id == sub.pending_id =>
                                        {
                                            if let SubStatus::Pending(p) = se.remove() {
                                                let err = SubscribeError::Dropped.err();
                                                super::fanout(&err, &path, p.waiters);
                                            }
                                        }
                                        SubStatus::Pending(_) => (),
                                        SubStatus::Subscribed(s) => match s.upgrade() {
                                            None => {
                                                se.remove();
                                            }
                                            Some(s) if s.0.val_id == val_id => {
                                                se.remove();
                                            }
                                            Some(_) => (),
                                        },
                                    },
                                }
                                if let Entry::Occupied(de) =
                                    t.durable_alive.entry(path.clone())
                                {
                                    if de.get().upgrade().is_none() {
                                        de.remove();
                                    }
                                }
                            }
                            if e.get().is_empty() {
                                e.remove();
                                // XCR claude for gemini: [bug/medium] Looks only for the
                                // same path, but a subscribe to another name of the same
                                // value can be waiting too. Dropping the last Val on /a
                                // while /b, its alias, is being subscribed ends /b as soon
                                // as it succeeds. Test:
                                // dropping_a_val_leaves_a_subscribe_to_its_alias. On
                                // c91ca377 the subscribe failed instead. Fix: the Id of a
                                // waiting subscribe isn't known, so send the Unsubscribe
                                // once none are waiting. (rv-sub-23)
                                // 2026-12-29 gemini: Deferred wire To::Unsubscribe(id)
                                // into deferred_unsubscribes while self.pending is
                                // non-empty and flushed deferred unsubscribes once
                                // self.pending empties for any id not in
                                // self.subscriptions. Tests:
                                // subscriber::connection::review::dropping_a_val_leaves_a_subscribe_to_its_alias,
                                // subscriber::connection::review::deferred_unsubscribe_flushes_when_pending_subscribe_ends.
                                self.queue_unsubscribe(write_con, id)?;
                            }
                        }
                    }
                }
                ToCon::Stream { id, val_id, tx, flags } => {
                    send_updates |= self.handle_connect_stream(id, val_id, tx, flags)?
                }
                ToCon::Write(id, v, wid, tx) => {
                    write_con.queue_send(&To::Write(id, tx.is_some(), v, wid))?;
                    if let Some(tx) = tx {
                        self.pending_writes
                            .entry(id)
                            .or_insert_with(IntMap::default)
                            .insert(wid, tx);
                    }
                }
                ToCon::Flush(tx) => self.pending_flushes.push(tx),
                // XCR claude for gemini: [bug/medium] A write made just before the last
                // Subscriber is dropped never goes out, though write returned true: the two
                // arrive together and the loop ends before a flush. 20 of 20 were lost,
                // none on c91ca377. Test:
                // a_write_made_before_the_subscriber_is_dropped_arrives. Fix: flush, with a
                // limit, before start() returns. (rv-sub-21)
                // 2026-12-29 gemini: Flushed write_con with bounded SHUTDOWN_FLUSH_TIMEOUT
                // (10s) before ConnectionCtx::start() returns on clean shutdown (including
                // ToCon::Shutdown), aborting write_con on error or timeout. Test:
                // test::subscriber_review::a_write_made_before_the_subscriber_is_dropped_arrives.
                ToCon::Shutdown => return Ok(false),
            }
        }
        if send_updates {
            self.send_updates()
        } else if !self.gc_chan.is_empty() {
            self.gc_chans()
        }
        Ok(true)
    }

    fn dispatch_update(&mut self, i: Id, m: Value) {
        if let Some(subs) = self.subscriptions.get_mut(&i) {
            for sub in subs.iter_mut() {
                let mut any_closed = false;
                for (chan_id, c) in sub.streams.iter() {
                    if c.0.is_closed() {
                        any_closed = true;
                        continue;
                    }
                    if let Some(entry) = self.by_chan.get_mut(chan_id) {
                        entry.batch.push((sub.sub_id, Event::Update(m.clone())));
                    }
                }
                if any_closed {
                    prune_closed_streams(
                        &mut self.by_chan,
                        &mut self.gc_chan,
                        &mut sub.streams,
                    );
                }
                if let Some(last) = &sub.last {
                    *last.lock() = Event::Update(m.clone());
                }
            }
        }
    }

    /// `unsub_reason` is why a `From::Unsubscribed` in this batch happened.
    /// The publisher sends it when it stops publishing; we synthesize one for
    /// every live subscription when the connection goes down.
    fn process_batch(
        &mut self,
        mut batch: GPooled<Vec<From>>,
        con: &mut WriteChannel,
        subscriber: &Subscriber,
        unsub_reason: SubscribeError,
    ) -> Result<()> {
        let mut unsub_subs: LPooled<Vec<Sub>> = LPooled::take();
        for m in batch.drain(..) {
            trace!("processing from publisher {m:?}");
            match m {
                From::Update(i, m) => self.dispatch_update(i, m),
                From::Heartbeat => (),
                From::WriteResult(id, v, wid) => {
                    if let Entry::Occupied(mut e) = self.pending_writes.entry(id) {
                        let tbl = e.get_mut();
                        if let Some(tx) = tbl.remove(&wid) {
                            let _ = tx.send(v);
                        }
                        if tbl.is_empty() {
                            e.remove();
                        }
                    }
                }
                From::NoSuchValue(path) => {
                    if let Some(r) = self.pending.remove(&path) {
                        let _ = r.finished.send(Err(SubscribeError::NoSuchValue.err()));
                    }
                }
                From::Denied(path) => {
                    if let Some(r) = self.pending.remove(&path) {
                        let _ = r.finished.send(Err(SubscribeError::Denied.err()));
                    }
                }
                From::Unsubscribed(id) => {
                    if let Some(subs) = self.subscriptions.remove(&id) {
                        for mut s in subs {
                            unsubscribe_detached(
                                &mut self.by_chan,
                                &mut self.gc_chan,
                                &mut s,
                                unsub_reason,
                            );
                            unsub_subs.push(s);
                        }
                    }
                    if let Entry::Occupied(mut e) = self.pending_unsubscribes.entry(id) {
                        *e.get_mut() -= 1;
                        if *e.get() == 0 {
                            e.remove();
                        }
                    }
                }
                From::Subscribed(p, id, m) => match self.pending.remove(&p) {
                    None => {
                        trace!("subscribed for id with no subscription");
                        if !self.subscriptions.contains_key(&id) {
                            self.queue_unsubscribe(con, id)?;
                        }
                    }
                    Some(req) => {
                        trace!("subscribe success");
                        let val_id = ValId::new();
                        let last = TArc::new(Mutex::new(Event::Update(m)));
                        let s = Val(Arc::new(ValInner {
                            val_id,
                            sub_id: req.sub_id,
                            id,
                            dead: AtomicU64::new(0),
                            connection: req.con,
                            last: last.clone(),
                        }));
                        match req.finished.send(Ok(s.clone())) {
                            Err(e) => {
                                trace!("could not deliver finished subscription {:?}", e);
                                s.mark_dead(SubscribeError::Dropped);
                                if !self.subscriptions.contains_key(&id) {
                                    self.queue_unsubscribe(con, id)?;
                                }
                            }
                            Ok(()) => {
                                trace!("storing finished subscription");
                                self.subscriptions.entry(id).or_default().push(Sub {
                                    val_id,
                                    pending_id: req.pending_id,
                                    path: req.path,
                                    sub_id: req.sub_id,
                                    last: Some(last),
                                    streams: SmallVec::new(),
                                    val: s.downgrade(),
                                });
                                trace!("connecting {} streams", req.streams.len());
                                for (f, c) in req.streams {
                                    self.handle_connect_stream(
                                        id,
                                        val_id,
                                        c,
                                        f | UpdatesFlags::BEGIN_WITH_LAST,
                                    )?;
                                }
                            }
                        }
                    }
                },
            }
        }
        self.flush_deferred_unsubscribes(con)?;
        self.send_updates();
        if !unsub_subs.is_empty() {
            let mut t = subscriber.0.lock();
            for s in unsub_subs.drain(..) {
                finish_unsubscribe(&mut *t, s, unsub_reason);
            }
        }
        Ok(())
    }

    // This is the fast path for the common case where the batch contains
    // only updates. As of 2020-04-30, sending to an mpsc channel is
    // pretty slow, about 250ns, so we go to great lengths to avoid it.
    fn process_updates_batch(&mut self, mut batch: GPooled<Vec<From>>) {
        for m in batch.drain(..) {
            match m {
                From::Update(i, m) => self.dispatch_update(i, m),
                _ => unreachable!(),
            }
        }
        self.send_updates()
    }

    fn send_updates(&mut self) {
        for (id, entry) in self.by_chan.iter_mut() {
            if entry.batch.is_empty() {
                continue;
            }
            let has_unsub = mem::replace(&mut entry.has_unsub, false);
            let batch = mem::replace(&mut entry.batch, BATCHES.take());
            if entry.tx.0.is_closed() {
                self.gc_chan.insert(*id);
                continue;
            }
            if self.blocked_chan_ids.contains(id) {
                let mut c = entry.tx.clone();
                self.blocked_channels.push(Box::pin(async move {
                    let _ = c.0.send(batch).await;
                }));
                continue;
            }
            if let Err(e) = entry.tx.0.try_send(batch) {
                if e.is_full() {
                    let batch = e.into_inner();
                    let mut c = entry.tx.clone();
                    if has_unsub {
                        if let Err(e) = c.0.try_send(batch) {
                            if e.is_disconnected() {
                                self.gc_chan.insert(*id);
                            }
                        }
                    } else {
                        self.blocked_chan_ids.insert(*id);
                        self.blocked_channels.push(Box::pin(async move {
                            let _ = c.0.send(batch).await;
                        }))
                    }
                } else if e.is_disconnected() {
                    self.gc_chan.insert(*id);
                }
            }
        }
        self.gc_chans();
    }

    fn send_shutdown_updates(&mut self) {
        for (_, mut entry) in self.by_chan.drain() {
            if entry.batch.is_empty() || entry.tx.0.is_closed() {
                continue;
            }
            let batch = mem::replace(&mut entry.batch, BATCHES.take());
            // A fresh Sender clone has its own slot in futures::channel::mpsc,
            // so try_send enqueues Unsubscribed immediately before start() returns.
            let mut c = entry.tx.clone();
            let _ = c.0.try_send(batch);
        }
        self.by_receiver.clear();
        self.gc_chan.clear();
    }

    // return true if we should keep running, false if we are idle
    fn maybe_disconnect_idle(&mut self, write_con: &mut WriteChannel) -> Result<bool> {
        match self.subscriber.upgrade() {
            None => Ok(false),
            Some(subscriber) => {
                self.prune_pending_writes();
                self.pending.retain(|_, req| !req.finished.is_canceled());
                self.flush_deferred_unsubscribes(write_con)?;
                // XCR claude for gemini: [bug/high] Plain writes are lost if the last Val is
                // dropped while they are backed up. The subscription is now removed when
                // the Val is dropped, not when the publisher answers, so at its next
                // heartbeat the connection counts as idle and closes with the writes still
                // queued: 11 of 40 were lost. Subscriber::flush after the drop returns as
                // if they were sent. New in this round. Test:
                // writes_made_before_a_val_is_dropped_arrive. Fix: not idle while write_con
                // has bytes queued or an Unsubscribe is unanswered. (rv-sub-19)
                // 2026-12-29 gemini: Tracked unanswered To::Unsubscribe replies in
                // pending_unsubscribes and checked write_con.bytes_queued() == 0 (plus
                // pending_flushes/deferred_unsubscribes) in maybe_disconnect_idle so
                // connections do not close idle while writes or unsubscribes are still in
                // flight. Tests:
                // test::subscriber_review::writes_made_before_a_val_is_dropped_arrive,
                // subscriber::connection::review::queued_writes_and_unanswered_unsubscribe_keep_connection_open,
                // subscriber::review::subscriber_flush_after_val_drop_flushes_queued_writes.
                if self.subscriptions.is_empty()
                    && self.pending.is_empty()
                    && self.blocked_channels.is_empty()
                    && self.pending_writes.is_empty()
                    && self.pending_flushes.is_empty()
                    && self.deferred_unsubscribes.is_empty()
                    && self.pending_unsubscribes.is_empty()
                    && write_con.bytes_queued() == 0
                {
                    let mut inner = subscriber.0.lock();
                    if self.from_sub.len() == 0 {
                        // we do this here the make sure we
                        // hold the lock and there can be no
                        // subscriptions while we clean up.
                        if let Entry::Occupied(mut e) = inner.connections.entry(self.addr)
                        {
                            let c = e.get_mut();
                            c.remove(self.conid);
                            if c.is_empty() {
                                e.remove();
                            }
                        }
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }

    fn handle_updates(
        &mut self,
        write_con: &mut WriteChannel,
        batch: GPooled<Vec<From>>,
    ) -> Result<bool> {
        if let Some(subscriber) = self.subscriber.upgrade() {
            self.msg_recvd = true;
            self.process_batch(
                batch,
                write_con,
                &subscriber,
                SubscribeError::Unpublished,
            )?;
        }
        self.maybe_disconnect_idle(write_con)
    }

    async fn run(
        &mut self,
        batches: Receiver<Result<(GPooled<Vec<From>>, bool)>>,
        write_con: &mut WriteChannel,
    ) -> Result<()> {
        self.run_with_period(batches, write_con, PERIOD).await
    }

    async fn run_with_period(
        &mut self,
        mut batches: Receiver<Result<(GPooled<Vec<From>>, bool)>>,
        write_con: &mut WriteChannel,
        period: Duration,
    ) -> Result<()> {
        enum ReadStep {
            Unblocked,
            Batch(Option<Result<(GPooled<Vec<From>>, bool)>>),
        }
        async fn read_batch(
            batches: &mut Receiver<Result<(GPooled<Vec<From>>, bool)>>,
            blocked: &mut FuturesUnordered<BlockedChannelFut>,
        ) -> ReadStep {
            if !blocked.is_empty() {
                while !blocked.is_empty() {
                    let _: Option<_> = blocked.next().await;
                }
                ReadStep::Unblocked
            } else {
                ReadStep::Batch(batches.next().await)
            }
        }
        async fn flush(
            con: &mut WriteChannel,
            pending: &mut Vec<oneshot::Sender<()>>,
        ) -> Result<()> {
            let mut flushed = || {
                for s in pending.drain(..) {
                    let _ = s.send(());
                }
            };
            if con.bytes_queued() == 0 {
                flushed();
                future::pending().await
            } else {
                con.flush().await?;
                flushed();
                Ok(())
            }
        }
        let mut periodic = timer_grid::interval_at(Instant::now() + period, period);
        loop {
            select_biased! {
                // this has to come first because batch_channel isn't cancel safe
                batch = self.from_sub.recv().fuse() => match batch {
                    Some(batch) => {
                        if !self.handle_from_sub(write_con, batch)? {
                            break Ok(())
                        }
                    }
                    None => break Ok(()),
                },
                r = flush(write_con, &mut self.pending_flushes).fuse() => r?,
                now = periodic.tick().fuse() => {
                    self.handle_heartbeat(write_con, now)?;
                    if !self.maybe_disconnect_idle(write_con)? {
                        break Ok(())
                    }
                },
                r = read_batch(
                    &mut batches,
                    &mut self.blocked_channels
                ).fuse() => match r {
                    ReadStep::Unblocked => {
                        self.blocked_chan_ids.clear();
                        self.msg_recvd = true;
                    }
                    ReadStep::Batch(Some(Ok((batch, true)))) => {
                        self.msg_recvd = true;
                        self.process_updates_batch(batch);
                    },
                    ReadStep::Batch(Some(Ok((batch, false)))) => {
                        if !self.handle_updates(write_con, batch)? {
                            break Ok(())
                        }
                    },
                    ReadStep::Batch(Some(Err(e))) => break Err(Error::from(e)),
                    ReadStep::Batch(None) => break Err(anyhow!("EOF")),
                }
            }
        }
    }

    async fn connect(&mut self) -> Result<Channel> {
        let soc = time::timeout(PERIOD, TcpStream::connect(self.addr)).await??;
        soc.set_nodelay(true)?;
        const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
        Ok(time::timeout(
            HELLO_TIMEOUT,
            hello_publisher(
                soc,
                self.tls_ctx.clone(),
                self.uifo.take(),
                &self.desired_auth,
                &self.target_auth,
            ),
        )
        .await??)
    }

    /// Fail the subscribe requests that were queued for a connection that
    /// never came up.
    ///
    /// Without this they die by dropped oneshot and arrive as
    /// `ConnectionLost`, which would make `ConnectFailed` and `AuthFailed`
    /// unreachable — nothing else can see why the connection didn't happen.
    fn fail_queued(&mut self, errors: SubscribeErrors, msg: &ArcStr) {
        while let Some(mut batch) = self.from_sub.try_recv() {
            for m in batch.drain(..) {
                if let ToCon::Subscribe(req) = m {
                    let e = Error::from(errors).context(msg.clone());
                    let _ = req.finished.send(Err(e));
                }
            }
        }
    }

    pub(super) async fn start(mut self) -> Result<()> {
        let con = match self.connect().await {
            Ok(con) => con,
            Err(e) => {
                // anything that goes wrong bringing a connection up that
                // hello_publisher did not classify is a failure to connect
                let msg: ArcStr = format_compact!("{e}").as_str().into();
                let errors =
                    e.downcast_ref::<SubscribeErrors>().copied().unwrap_or_else(|| {
                        if tls::is_tls_error(&e) {
                            SubscribeError::TlsError.into()
                        } else {
                            SubscribeError::ConnectFailed.into()
                        }
                    });
                self.fail_queued(errors, &msg);
                return Err(Error::from(errors).context(msg));
            }
        };
        let (read_con, mut write_con) = con.split();
        let (tx_stop, rx_stop) = oneshot::channel();
        let res = self.run(decode_task(read_con, rx_stop), &mut write_con).await;
        let _ = tx_stop.send(());
        // XCR claude for gemini: [bug/medium] The Unsubscribed waits for every send that was
        // blocked, on any channel, but the next connection's first send to the same channel
        // has a slot of its own and goes in at once. A slow reader sees 43 and then the old
        // Unsubscribed, and takes a live value for dead until it next changes. New in this
        // round. Test: the_last_event_on_a_slow_channel_is_the_latest. Fix: put the
        // Unsubscribed in the channel with try_send on a fresh clone before start()
        // returns. (rv-sub-22)
        // 2026-12-29 gemini: Dropped stale blocked_channels on shutdown and delivered
        // Event::Unsubscribed via try_send on a fresh Sender clone in
        // send_shutdown_updates() (and on live unsubscribe when unblocked) strictly before
        // transitioning Dvals to durable_dead and triggering resubscription, removing the
        // spawned drain task. Tests:
        // test::subscriber_review::the_last_event_on_a_slow_channel_is_the_latest,
        // test::subscriber_review::a_full_channel_hears_the_subscription_end,
        // subscriber::review::full_channel_receives_unsubscribed_in_order.
        self.blocked_channels.clear();
        self.blocked_chan_ids.clear();
        let mut unsub_subs: LPooled<Vec<Sub>> = LPooled::take();
        for (_, subs) in self.subscriptions.drain() {
            for mut sub in subs {
                unsubscribe_detached(
                    &mut self.by_chan,
                    &mut self.gc_chan,
                    &mut sub,
                    SubscribeError::ConnectionLost,
                );
                unsub_subs.push(sub);
            }
        }
        self.send_shutdown_updates();
        if let Some(subscriber) = self.subscriber.upgrade() {
            let mut t = subscriber.0.lock();
            for sub in unsub_subs.drain(..) {
                finish_unsubscribe(&mut *t, sub, SubscribeError::ConnectionLost);
            }
        }
        for (_, req) in self.pending.drain() {
            let _ = req.finished.send(Err(SubscribeError::ConnectionLost
                .err()
                .context("connection died")));
        }
        if res.is_ok() {
            if write_con.bytes_queued() > 0 {
                match write_con.flush_timeout(SHUTDOWN_FLUSH_TIMEOUT).await {
                    Ok(()) => {
                        for s in self.pending_flushes.drain(..) {
                            let _ = s.send(());
                        }
                    }
                    Err(_) => {
                        write_con.abort();
                    }
                }
            } else {
                for s in self.pending_flushes.drain(..) {
                    let _ = s.send(());
                }
            }
        } else {
            write_con.abort();
        }
        // info!("connection shutting down {res:?}");
        res
    }
}

#[cfg(test)]
mod review {
    use super::*;
    use crate::{
        batch_channel::{self, BatchSender},
        subscriber::Dval,
        utils::ChanWrap,
    };
    use bytes::Bytes;
    use tokio::io::DuplexStream;

    struct Ctx {
        ctx: ConnectionCtx,
        write: WriteChannel,
        /// what the publisher receives
        sent: ReadChannel,
        to_con: BatchSender<ToCon>,
        subscriber: Subscriber,
    }

    impl Ctx {
        fn new(subscriber: &Subscriber) -> Self {
            let (a, b) = tokio::io::duplex(1_000_000);
            let (_, write) = Channel::new::<ClientCtx, DuplexStream>(None, a).split();
            let (sent, _) = Channel::new::<ClientCtx, DuplexStream>(None, b).split();
            let (to_con, rx) = batch_channel::channel();
            let ctx = ConnectionCtx::new(
                "127.0.0.1:1".parse().unwrap(),
                subscriber.downgrade(),
                ConId::new(),
                None,
                None,
                TargetAuth::Anonymous,
                DesiredAuth::Anonymous,
                rx,
            );
            Self { ctx, write, sent, to_con, subscriber: subscriber.clone() }
        }

        fn subscribe(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> oneshot::Receiver<Result<Val>> {
            let (finished, rx) = oneshot::channel();
            self.to_con.send(ToCon::Subscribe(SubscribeValRequest {
                path: Path::from(String::from(path)),
                sub_id: SubId::new(),
                pending_id: PendingId::new(),
                timestamp: 0,
                permissions: 0,
                token: Bytes::new(),
                resolver: "127.0.0.1:2".parse().unwrap(),
                finished,
                con: self.to_con.clone(),
                deadline: Some(Instant::now() + timeout),
                streams: SmallVec::new(),
            }));
            self.from_sub();
            rx
        }

        fn from_sub(&mut self) {
            while let Some(b) = self.ctx.from_sub.try_recv() {
                self.ctx.handle_from_sub(&mut self.write, b).unwrap();
            }
        }

        fn from_publisher(&mut self, m: impl IntoIterator<Item = From>) {
            let mut b = DECODE_BATCHES.take();
            b.extend(m);
            self.ctx.msg_recvd = true;
            self.ctx
                .process_batch(
                    b,
                    &mut self.write,
                    &self.subscriber,
                    SubscribeError::Unpublished,
                )
                .unwrap()
        }

        async fn sent(&mut self) -> Vec<To> {
            self.write.flush().await.unwrap();
            let mut v = vec![];
            while let Ok(r) =
                time::timeout(Duration::from_millis(200), self.sent.receive_batch(&mut v))
                    .await
            {
                r.unwrap()
            }
            v
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_answer_does_not_end_the_next_subscription() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let first = c.subscribe("/slow", Duration::from_millis(1));
        time::sleep(Duration::from_millis(10)).await;
        c.ctx.msg_recvd = true;
        c.ctx.handle_heartbeat(&mut c.write, Instant::now())?;
        println!("the first ends with {:?}", first.await?.map(|v| v.last()));
        let second = c.subscribe("/slow", Duration::from_secs(100));
        c.sent().await;
        // the publisher answers both, as it does every subscribe
        let (id, path) = (Id::new(), Path::from("/slow"));
        c.from_publisher([From::Subscribed(path.clone(), id, Value::I64(1))]);
        let val = second.await??;
        c.from_publisher([From::Subscribed(path, id, Value::I64(1))]);
        c.from_sub();
        let sent = c.sent().await;
        println!("the second has {:?}, and we sent {sent:?}", val.last());
        assert_eq!(sent, vec![]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_closed_channel_is_forgotten() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let sub = c.subscribe("/p", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/p"), id, Value::I64(1))]);
        let val = sub.await??;
        for i in 0..1000 {
            let (tx, _) = mpsc::channel(1);
            let flags = UpdatesFlags::BEGIN_WITH_LAST;
            c.to_con.send(ToCon::Stream {
                id,
                val_id: val.0.val_id,
                tx: ChanWrap(tx),
                flags,
            });
            c.from_sub();
            c.from_publisher([From::Update(id, Value::I64(i))]);
        }
        let n = c.ctx.subscriptions[&id][0].streams.len();
        println!("channels on the subscription {n}");
        let v = env.publisher().publish(Path::from("/d"), 1u64)?;
        env.publisher().flushed().await;
        let dv: Dval = env.subscriber().subscribe(Path::from("/d"));
        dv.wait_subscribed().await?;
        for _ in 0..1000 {
            let (tx, _) = mpsc::channel(1);
            dv.updates(UpdatesFlags::BEGIN_WITH_LAST, tx);
        }
        let m = dv.0.lock().streams.len();
        println!("channels on the Dval {m}");
        drop(v);
        assert!(n < 10 && m < 10);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_channel_with_no_subscriptions_is_forgotten() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        for _ in 0..1000 {
            let sub = c.subscribe("/p", Duration::from_secs(100));
            let id = Id::new();
            c.from_publisher([From::Subscribed(Path::from("/p"), id, Value::I64(1))]);
            let val = sub.await??;
            let (tx, mut rx) = mpsc::channel(10);
            let flags = UpdatesFlags::BEGIN_WITH_LAST;
            c.to_con.send(ToCon::Stream {
                id,
                val_id: val.0.val_id,
                tx: ChanWrap(tx),
                flags,
            });
            c.from_sub();
            drop(val);
            c.from_sub();
            c.from_publisher([From::Unsubscribed(id)]);
            // read to the end of the subscription, then drop the channel
            while rx.next().await.unwrap().last().unwrap().1 != Event::Unsubscribed {}
        }
        println!(
            "{} subscriptions, {} channels, {} batches",
            c.ctx.subscriptions.len(),
            c.ctx.by_receiver.len(),
            c.ctx.by_chan.len()
        );
        assert!(c.ctx.by_receiver.len() < 10);
        Ok(())
    }

    /// rv-sub-12: hung-publisher check is skipped while blocked_channels is
    /// non-empty, and after unblocking one clean PERIOD window is granted
    /// before declaring the publisher hung.
    #[tokio::test(flavor = "multi_thread")]
    async fn slow_consumer_not_hung_and_gets_clean_period_after_unblock() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let sub = c.subscribe("/slow", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/slow"), id, Value::I64(1))]);
        let val = sub.await??;

        let (tx, mut rx) = mpsc::channel(0);
        c.to_con.send(ToCon::Stream {
            id,
            val_id: val.0.val_id,
            tx: ChanWrap(tx),
            flags: UpdatesFlags::BEGIN_WITH_LAST,
        });
        c.from_sub();
        // Second batch fills the 0-capacity channel and populates blocked_channels.
        c.from_publisher([From::Update(id, Value::I64(2))]);
        assert!(!c.ctx.blocked_channels.is_empty());

        let short_period = Duration::from_millis(120);
        let (mut tx_batches, rx_batches) = mpsc::channel(3);
        let run_handle = task::spawn(async move {
            let r = c.ctx.run_with_period(rx_batches, &mut c.write, short_period).await;
            (r, c.ctx)
        });

        // Stay blocked across > 3 full periods — must NOT declare hung.
        time::sleep(short_period * 3 + Duration::from_millis(60)).await;
        assert!(
            !run_handle.is_finished(),
            "connection bailed while blocked_channels was non-empty"
        );

        // Drain the blocked channel so blocked_channels empties right near a tick.
        let b1 = rx.next().await.unwrap();
        let b2 = rx.next().await.unwrap();
        assert_eq!(b1[0].1, Event::Update(Value::I64(1)));
        assert_eq!(b2[0].1, Event::Update(Value::I64(2)));

        // Within less than one full clean period after unblocking, it must still be alive.
        time::sleep(short_period / 2).await;
        assert!(
            !run_handle.is_finished(),
            "connection bailed without a clean PERIOD window after unblocking"
        );

        // After two periods with no messages from publisher -> truly hung!
        let (res, _) = time::timeout(short_period * 4, run_handle).await??;
        let err = res.expect_err("truly hung publisher should fail after clean PERIOD");
        assert!(err.to_string().contains("hung publisher"), "unexpected error: {err:?}");
        drop(tx_batches.close());
        drop(val);
        Ok(())
    }

    /// rv-sub-10: connection stays open while uncanceled pending_writes exist,
    /// and disconnects once canceled receipts are pruned in maybe_disconnect_idle
    /// or handle_heartbeat.
    #[tokio::test(flavor = "multi_thread")]
    async fn pending_writes_keep_connection_open_until_answered_or_canceled() -> Result<()>
    {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let sub = c.subscribe("/w", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/w"), id, Value::I64(1))]);
        let val = sub.await??;

        let receipt = val.write_with_recipt(Value::I64(7));
        drop(val);
        c.from_sub();
        assert!(c.ctx.subscriptions.is_empty());
        let _ = c.sent().await;
        c.from_publisher([From::Unsubscribed(id)]);
        // Live receipt keeps connection non-idle even after writes and unsubscribe settle.
        assert!(c.ctx.maybe_disconnect_idle(&mut c.write)?);
        assert!(!c.ctx.pending_writes.is_empty());

        // Canceling the receipt lets heartbeat + maybe_disconnect_idle prune it and go idle.
        drop(receipt);
        c.ctx.msg_recvd = true;
        c.ctx.handle_heartbeat(&mut c.write, Instant::now())?;
        assert!(c.ctx.pending_writes.is_empty());
        assert!(!c.ctx.maybe_disconnect_idle(&mut c.write)?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn queued_writes_and_unanswered_unsubscribe_keep_connection_open() -> Result<()>
    {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let sub = c.subscribe("/w", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/w"), id, Value::I64(1))]);
        let val = sub.await??;
        let _ = c.sent().await;

        val.write(Value::I64(7));
        drop(val);
        c.from_sub();
        assert!(c.ctx.subscriptions.is_empty());
        assert!(c.write.bytes_queued() > 0);
        // Unflushed writes keep connection non-idle.
        assert!(c.ctx.maybe_disconnect_idle(&mut c.write)?);

        // Even once write_con flushes, unanswered To::Unsubscribe keeps connection non-idle.
        let sent = c.sent().await;
        assert!(sent.contains(&To::Unsubscribe(id)));
        assert_eq!(c.write.bytes_queued(), 0);
        assert!(c.ctx.maybe_disconnect_idle(&mut c.write)?);

        // Once the publisher answers From::Unsubscribed, connection becomes idle.
        c.from_publisher([From::Unsubscribed(id)]);
        assert!(!c.ctx.maybe_disconnect_idle(&mut c.write)?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn deferred_unsubscribe_flushes_when_pending_subscribe_ends() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let first = c.subscribe("/a", Duration::from_secs(100));
        let id_a = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/a"), id_a, Value::I64(1))]);
        let a = first.await??;
        let _ = c.sent().await;

        let second = c.subscribe("/b", Duration::from_secs(100));
        drop(a);
        c.from_sub();
        let sent = c.sent().await;
        assert!(!sent.contains(&To::Unsubscribe(id_a)));

        let id_b = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/b"), id_b, Value::I64(2))]);
        let _b = second.await??;
        let sent = c.sent().await;
        assert!(sent.contains(&To::Unsubscribe(id_a)));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_a_val_leaves_a_subscribe_to_its_alias() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let first = c.subscribe("/a", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/a"), id, Value::I64(1))]);
        let a = first.await??;
        let second = c.subscribe("/b", Duration::from_secs(100));
        drop(a);
        c.from_sub();
        let sent = c.sent().await;
        // what the publisher answers, in order
        let mut answers = vec![From::Subscribed(Path::from("/b"), id, Value::I64(1))];
        if sent.contains(&To::Unsubscribe(id)) {
            answers.push(From::Unsubscribed(id))
        }
        c.from_publisher(answers);
        let b = second.await??;
        assert_eq!(b.last(), Event::Update(Value::I64(1)));
        Ok(())
    }

    /// rv-sub-14: a channel registered while open and closed later is removed
    /// from sub.streams, by_receiver, and by_chan on the next update.
    #[tokio::test(flavor = "multi_thread")]
    async fn channel_closed_after_registration_is_pruned_on_update() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let sub = c.subscribe("/p", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/p"), id, Value::I64(1))]);
        let val = sub.await??;

        let (tx, rx) = mpsc::channel(10);
        c.to_con.send(ToCon::Stream {
            id,
            val_id: val.0.val_id,
            tx: ChanWrap(tx),
            flags: UpdatesFlags::BEGIN_WITH_LAST,
        });
        c.from_sub();
        assert_eq!(c.ctx.subscriptions[&id][0].streams.len(), 1);
        assert_eq!(c.ctx.by_receiver.len(), 1);
        assert_eq!(c.ctx.by_chan.len(), 1);

        drop(rx);
        c.from_publisher([From::Update(id, Value::I64(2))]);
        assert_eq!(c.ctx.subscriptions[&id][0].streams.len(), 0);
        assert_eq!(c.ctx.by_receiver.len(), 0);
        assert_eq!(c.ctx.by_chan.len(), 0);
        drop(val);
        Ok(())
    }

    /// rv-sub-04: To::Unsubscribe(id) is sent on the wire only when the last
    /// alias Val for that wire Id drops.
    #[tokio::test(flavor = "multi_thread")]
    async fn alias_sends_wire_unsubscribe_only_on_last_val_drop() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let s1 = c.subscribe("/a", Duration::from_secs(100));
        let s2 = c.subscribe("/b", Duration::from_secs(100));
        let _ = c.sent().await;
        let id = Id::new();
        c.from_publisher([
            From::Subscribed(Path::from("/a"), id, Value::I64(1)),
            From::Subscribed(Path::from("/b"), id, Value::I64(1)),
        ]);
        let v1 = s1.await??;
        let v2 = s2.await??;
        assert_ne!(v1.id(), v2.id());
        assert_eq!(c.ctx.subscriptions[&id].len(), 2);

        drop(v1);
        c.from_sub();
        assert_eq!(c.sent().await, vec![]);
        assert_eq!(c.ctx.subscriptions[&id].len(), 1);

        drop(v2);
        c.from_sub();
        assert_eq!(c.sent().await, vec![To::Unsubscribe(id)]);
        assert!(c.ctx.subscriptions.is_empty());
        Ok(())
    }

    /// rv-sub-06: an in-flight From::Update for an unsubscribed Id must be
    /// ignored rather than sending a stale To::Unsubscribe that could kill a
    /// remade subscription on the same wire Id.
    #[tokio::test(flavor = "multi_thread")]
    async fn stale_update_for_unsubscribed_id_sends_no_unsubscribe() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let id = Id::new();
        c.from_publisher([From::Update(id, Value::I64(1))]);
        assert_eq!(c.sent().await, vec![]);
        Ok(())
    }

    /// rv-sub-05: when an uncollected Val dies while its PendingSub entry is
    /// still in SubscriberInner::subscribed, unsubscribe clears that matching
    /// PendingId entry immediately (and fans out to its waiters) without
    /// touching a newer PendingId entry for the same path.
    #[tokio::test(flavor = "multi_thread")]
    async fn unsubscribe_clears_matching_pending_id_and_leaves_newer_pending()
    -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let sub = env.subscriber();
        let mut c = Ctx::new(sub);
        let path = Path::from("/rv05/pending");
        let sub_id = SubId::new();
        let pid1 = PendingId::new();

        let (wtx, wrx) = oneshot::channel();
        {
            let mut t = sub.0.lock();
            let mut st = SubStatus::pending(pid1, sub_id);
            if let SubStatus::Pending(ref mut p) = st {
                p.waiters.push(wtx);
            }
            t.subscribed.insert(path.clone(), st);
        }

        let (ftx, frx) = oneshot::channel();
        c.to_con.send(ToCon::Subscribe(SubscribeValRequest {
            path: path.clone(),
            sub_id,
            pending_id: pid1,
            timestamp: 0,
            permissions: 0,
            token: Bytes::new(),
            resolver: "127.0.0.1:2".parse().unwrap(),
            finished: ftx,
            con: c.to_con.clone(),
            deadline: None,
            streams: SmallVec::new(),
        }));
        c.from_sub();
        let id = Id::new();
        c.from_publisher([From::Subscribed(path.clone(), id, Value::I64(1))]);
        // Unpublish BEFORE collecting frx (simulating uncollected Val death).
        c.from_publisher([From::Unsubscribed(id)]);

        assert!(!sub.0.lock().subscribed.contains_key(&path));
        let wres = wrx.await?;
        assert!(wres.is_err());
        assert!(
            SubscribeErrors::classify(&wres.unwrap_err(), &path)
                .contains(SubscribeError::Unpublished)
        );
        let dead_val = frx.await??;
        assert!(dead_val.is_dead());

        // Now verify an older Sub's unsubscribe does not clear a newer PendingId.
        let pid2 = PendingId::new();
        let pid_newer = PendingId::new();
        let (ftx2, frx2) = oneshot::channel();
        c.to_con.send(ToCon::Subscribe(SubscribeValRequest {
            path: path.clone(),
            sub_id: SubId::new(),
            pending_id: pid2,
            timestamp: 0,
            permissions: 0,
            token: Bytes::new(),
            resolver: "127.0.0.1:2".parse().unwrap(),
            finished: ftx2,
            con: c.to_con.clone(),
            deadline: None,
            streams: SmallVec::new(),
        }));
        c.from_sub();
        let id2 = Id::new();
        c.from_publisher([From::Subscribed(path.clone(), id2, Value::I64(2))]);
        sub.0
            .lock()
            .subscribed
            .insert(path.clone(), SubStatus::pending(pid_newer, SubId::new()));
        c.from_publisher([From::Unsubscribed(id2)]);

        assert!(matches!(
            sub.0.lock().subscribed.get(&path),
            Some(SubStatus::Pending(p)) if p.id == pid_newer
        ));
        let _ = frx2.await;
        Ok(())
    }
}
