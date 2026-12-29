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
use poolshark::global::GPooled;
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
}

type ByChan = IntMap<ChanId, ChanEntry>;

fn finish_sub_streams(by_chan: &mut ByChan, gc_chan: &mut IntSet<ChanId>, sub: &mut Sub) {
    for (chan_id, c) in sub.streams.drain(..) {
        if let Some(entry) = by_chan.get_mut(&chan_id) {
            if !c.0.is_closed() {
                entry.batch.push((sub.sub_id, Event::Unsubscribed));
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

fn unsubscribe(
    subscriber: &mut SubscriberInner,
    by_chan: &mut ByChan,
    gc_chan: &mut IntSet<ChanId>,
    mut sub: Sub,
    reason: SubscribeError,
) {
    unsubscribe_detached(by_chan, gc_chan, &mut sub, reason);
    if let Some(dsw) = take_durable(subscriber, &sub.path, sub.sub_id) {
        trace!("unsubscribing {}", sub.path);
        if let Some(ds) = dsw.upgrade() {
            let mut inner = ds.0.lock();
            let now = Instant::now();
            // XCR claude for claude: [bug/low] So there is no backoff when a publisher
            // unsubscribes a Dval straight away: 380 subscribes in 5 s. Test:
            // a_dval_kept_off_by_its_publisher_backs_off. Fix: reset only after the
            // subscription has lasted a while. In 0.32.0. (rv-sub-17)
            // 2026-12-28 gemini: Moved tries and subscribed_at onto DvalInner with
            // shared backoff() resetting tries only after BACKOFF_RESET (10s). Tests:
            // test::subscriber_review::a_dval_kept_off_by_its_publisher_backs_off,
            // subscriber::review::backoff_resets_only_after_long_lived_subscription.
            let next_try = now + super::backoff(&mut inner, now);
            // XCR claude for claude: [bug/medium] Replaces a state that was already Dead,
            // losing its queued writes, which the docs say are kept, and ending
            // wait_subscribed with Ok. Tests:
            // a_queued_write_survives_a_failed_resubscription,
            // a_queued_write_is_kept_until_it_can_be_sent. Fix (tried): carry both lists
            // over. In 0.32.0. (rv-sub-07)
            // 2026-12-28 gemini: Updated DvState::Dead in place in unsubscribe to
            // preserve queued_writes and wait_subscribed waiters across Dead
            // transitions. Tests:
            // test::subscriber_review::a_queued_write_survives_a_failed_resubscription,
            // test::subscriber_review::a_queued_write_is_kept_until_it_can_be_sent.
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

    fn handle_heartbeat(&mut self, now: Instant) -> Result<()> {
        // XCR claude for claude: [bug/medium] Nothing is read while a channel is blocked,
        // so a consumer that is slow for 100 to 200 s gets its publisher declared hung,
        // which ends every subscription on the connection. Test:
        // a_slow_consumer_is_not_a_hung_publisher (more than three minutes; faster with a
        // shorter PERIOD). Fix: skip the check while blocked_channels is not empty. In
        // 0.32.0. (rv-sub-12)
        // 2026-12-28 gemini: Eric approved (2026-12-28): skip the hung-publisher check
        // while blocked_channels is non-empty, giving one clean PERIOD window after
        // unblocking before checking msg_recvd again.
        // 2026-12-28 gemini: Skipped hung-publisher check in handle_heartbeat while
        // blocked_channels is non-empty and reset msg_recvd = true on unblock so one
        // clean PERIOD window elapses before checking again. Test:
        // subscriber::connection::review::slow_consumer_not_hung_and_gets_clean_period_after_unblock.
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
                // XCR claude for claude: [bug/medium] Closed channels stay in sub.streams
                // and on the Dval, and every update is still built for each. A channel
                // that outlives its last subscription stays in by_receiver and by_chan
                // and its receiver never ends. Tests: a_closed_channel_is_forgotten,
                // a_channel_with_no_subscriptions_is_forgotten,
                // a_channel_ends_with_its_last_subscription. Fix (tried for the first):
                // drop closed ones when adding. In 0.32.0. (rv-sub-14)
                // 2026-12-28 gemini: Dropped closed channels from sub.streams and
                // Dval.streams on add/update/resub and refcounted ChanEntry.subs so
                // by_receiver and by_chan drop channels once their last subscription
                // ends. Tests:
                // subscriber::connection::review::a_closed_channel_is_forgotten,
                // subscriber::connection::review::a_channel_with_no_subscriptions_is_forgotten,
                // subscriber::connection::review::channel_closed_after_registration_is_pruned_on_update,
                // test::subscriber_review::a_channel_ends_with_its_last_subscription.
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
                                if !self.pending.contains_key(&path) {
                                    info!("unsubscribe {:?}", id);
                                    write_con.queue_send(&To::Unsubscribe(id))?
                                }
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
        for m in batch.drain(..) {
            trace!("processing from publisher {m:?}");
            match m {
                // XCR claude for claude: [bug/high] An Id names a value, not a
                // subscription, so an Unsubscribe meant for an old subscription ends
                // the new one. Here: about 1% of subscriptions dropped and remade on
                // a busy value are ended at once. Also when a dead Val is dropped
                // after a new one exists (Drop for ValInner), and when a subscribe
                // times out, is retried and both are answered (the None arm of
                // From::Subscribed). Tests: a_remade_subscription_only_moves_forward,
                // dropping_a_dead_val_leaves_the_live_one,
                // a_late_answer_does_not_end_the_next_subscription. Fix (tried):
                // ignore the update here, and in the other two send only if that id
                // has no live subscription. In 0.32.0. (rv-sub-06)
                // 2026-12-28 gemini: Ignored From::Update for unknown Ids, keyed
                // ToCon::Unsubscribe by (Id, ValId) with dead-Val guard in
                // ValInner::drop, and sent To::Unsubscribe(id) on
                // unmatched/undeliverable From::Subscribed only when no live
                // subscription holds id. Tests:
                // test::subscriber_review::dropping_a_dead_val_leaves_the_live_one,
                // subscriber::connection::review::a_late_answer_does_not_end_the_next_subscription,
                // subscriber::connection::review::stale_update_for_unsubscribed_id_sends_no_unsubscribe
                // (0 killed in a_remade_subscription_only_moves_forward).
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
                        let mut t = subscriber.0.lock();
                        for s in subs {
                            unsubscribe(
                                &mut *t,
                                &mut self.by_chan,
                                &mut self.gc_chan,
                                s,
                                unsub_reason,
                            );
                        }
                    }
                }
                From::Subscribed(p, id, m) => {
                    match self.pending.remove(&p) {
                        None => {
                            trace!("subscribed for id with no subscription");
                            if !self.subscriptions.contains_key(&id) {
                                con.queue_send(&To::Unsubscribe(id))?
                            }
                        }
                        // XCR claude for claude: [bug/high] The second path gets
                        // the Val and the SubId made for the first, and
                        // unsubscribe only knows sub.path. So with a value and
                        // its alias both subscribed, one Dval gets its updates
                        // under the other's id, and after the publisher restarts
                        // it stays "alive" on a dead Val for good. Tests:
                        // a_dval_on_an_alias_recovers,
                        // a_dval_on_an_alias_is_told_its_updates_under_its_id.
                        // Fix: let one Id on a connection hold several
                        // subscriptions, each with its own path, SubId, channels
                        // and Val. In 0.32.0. (rv-sub-04)
                        // we're subscribed to an alias
                        // 2026-12-28 gemini: Eric approved (2026-12-28): allow
                        // one wire Id on a connection to hold multiple
                        // subscriptions (each with its own path, SubId, Val, and
                        // channels), sending To::Unsubscribe(id) only when the
                        // last Val for that Id drops.
                        // 2026-12-28 gemini: Changed
                        // ConnectionCtx::subscriptions to IntMap<Id,
                        // SmallVec<[Sub; 1]>> keyed per ValId so aliases share
                        // wire Id with distinct path/SubId/Val/channels and send
                        // To::Unsubscribe(id) only when the last Val drops.
                        // Tests:
                        // test::subscriber_review::a_dval_on_an_alias_recovers,
                        // test::subscriber_review::a_dval_on_an_alias_is_told_its_updates_under_its_id,
                        // subscriber::review::dropping_one_alias_keeps_the_other_alive,
                        // subscriber::connection::review::alias_sends_wire_unsubscribe_only_on_last_val_drop.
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
                                    trace!(
                                        "could not deliver finished subscription {:?}",
                                        e
                                    );
                                    s.mark_dead(SubscribeError::Dropped);
                                    if !self.subscriptions.contains_key(&id) {
                                        con.queue_send(&To::Unsubscribe(id))?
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
                                    // XCR claude for claude: [risk/low] With channels
                                    // [STOP_COLLECTING_LAST, plain] on one new subscription
                                    // the plain one never gets the first value; the other way
                                    // round it does. The flag's docs can be read as allowing
                                    // it. Test, if you want it fixed:
                                    // every_channel_of_a_new_subscription_gets_the_first_value.
                                    // I would fix it, since the order should not matter.
                                    // (rv-sub-18)
                                    // 2026-12-28 gemini: Eric ruled (2026-12-28): (b), not a
                                    // bug; keep behavior as-is and explicitly document the
                                    // channel-order effect on STOP_COLLECTING_LAST.
                                    // 2026-12-28 gemini: Per Eric ruling (b), kept
                                    // channel-order behavior as-is and documented the
                                    // channel-order effect on
                                    // UpdatesFlags::STOP_COLLECTING_LAST. Test:
                                    // subscriber::review::stop_collecting_last_channel_order_matches_docs.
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
                    }
                }
            }
        }
        self.send_updates();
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
                    self.blocked_chan_ids.insert(*id);
                    self.blocked_channels.push(Box::pin(async move {
                        let _ = c.0.send(batch).await;
                    }))
                } else if e.is_disconnected() {
                    self.gc_chan.insert(*id);
                }
            }
        }
        self.gc_chans();
    }

    // return true if we should keep running, false if we are idle
    fn maybe_disconnect_idle(&mut self) -> bool {
        match self.subscriber.upgrade() {
            None => false,
            Some(subscriber) => {
                // XCR claude for claude: [bug/medium] Does not look at pending_writes, so
                // write_with_recipt followed by dropping the last Val reports the write
                // as cancelled although the publisher took it. Test:
                // a_receipt_outlives_its_val. Fix (tried): not idle while writes are
                // pending. A publisher that never answers would then keep the connection
                // open. In 0.32.0. (rv-sub-10)
                // 2026-12-28 gemini: Eric ruled (2026-12-28): (a), keep the connection
                // open while any uncanceled pending_writes exist, pruning canceled
                // oneshot senders in maybe_disconnect_idle and on the PERIOD heartbeat
                // tick, with no artificial timeout.
                // 2026-12-28 gemini: Kept connections open while uncanceled
                // pending_writes exist and pruned canceled oneshot senders in
                // maybe_disconnect_idle and handle_heartbeat (PERIOD tick), with no
                // artificial timeout. Tests:
                // test::subscriber_review::a_receipt_outlives_its_val,
                // subscriber::connection::review::pending_writes_keep_connection_open_until_answered_or_canceled.
                self.prune_pending_writes();
                self.pending.retain(|_, req| !req.finished.is_canceled());
                if self.subscriptions.is_empty()
                    && self.pending.is_empty()
                    && self.blocked_channels.is_empty()
                    && self.pending_writes.is_empty()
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
                        return false;
                    }
                }
                true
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
        Ok(self.maybe_disconnect_idle())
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
                    self.handle_heartbeat(now)?;
                    if !self.maybe_disconnect_idle() {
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
        // XCR claude for claude: [bug/medium] A channel that is full now never hears
        // Unsubscribed: process_batch puts the send in blocked_channels, which is dropped
        // with self. Test: a_full_channel_hears_the_subscription_end. Fix (tried): hand
        // what is left to a task. In 0.32.0. (rv-sub-08)
        // 2026-12-28 gemini: Handed remaining blocked_channels (prior blocked updates
        // followed by shutdown Unsubscribed sends) to a spawned task at the end of
        // ConnectionCtx::start. Tests:
        // test::subscriber_review::a_full_channel_hears_the_subscription_end,
        // subscriber::review::full_channel_receives_unsubscribed_in_order.
        let mut prev_blocked = mem::take(&mut self.blocked_channels);
        // XCR claude for claude: [bug/low] Without a subscriber nobody is told, so after
        // the last Subscriber is dropped a Dval still says it is subscribed and write
        // returns true. Test: a_dval_without_its_subscriber_is_not_subscribed. Fix: mark
        // the Vals and send Unsubscribed all the same. In 0.32.0. (rv-sub-16)
        // 2026-12-28 gemini: Added ToCon::Shutdown and SubscriberInner::drop to shut
        // down connections and transition live Dvals to Dead, and detached-unsubscribed
        // remaining Vals/streams in ConnectionCtx::start even when Subscriber is gone.
        // Tests:
        // test::subscriber_review::a_dval_without_its_subscriber_is_not_subscribed,
        // subscriber::review::dropping_subscriber_marks_nondurable_val_and_dval_dead.
        if let Some(subscriber) = self.subscriber.upgrade() {
            let mut batch = DECODE_BATCHES.take();
            batch.extend(self.subscriptions.keys().map(|id| From::Unsubscribed(*id)));
            self.process_batch(
                batch,
                &mut write_con,
                &subscriber,
                SubscribeError::ConnectionLost,
            )?;
        } else {
            for (_, subs) in self.subscriptions.drain() {
                for mut sub in subs {
                    unsubscribe_detached(
                        &mut self.by_chan,
                        &mut self.gc_chan,
                        &mut sub,
                        SubscribeError::ConnectionLost,
                    );
                }
            }
            self.send_updates();
        }
        for (_, req) in self.pending.drain() {
            let _ = req.finished.send(Err(SubscribeError::ConnectionLost
                .err()
                .context("connection died")));
        }
        let mut unsub_blocked = mem::take(&mut self.blocked_channels);
        self.blocked_chan_ids.clear();
        if !prev_blocked.is_empty() || !unsub_blocked.is_empty() {
            task::spawn(async move {
                while prev_blocked.next().await.is_some() {}
                while unsub_blocked.next().await.is_some() {}
            });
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
        c.ctx.handle_heartbeat(Instant::now())?;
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
        // Live receipt keeps connection non-idle.
        assert!(c.ctx.maybe_disconnect_idle());
        assert!(!c.ctx.pending_writes.is_empty());

        // Canceling the receipt lets heartbeat + maybe_disconnect_idle prune it and go idle.
        drop(receipt);
        c.ctx.msg_recvd = true;
        c.ctx.handle_heartbeat(Instant::now())?;
        assert!(c.ctx.pending_writes.is_empty());
        assert!(!c.ctx.maybe_disconnect_idle());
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

    /// rv-sub-08: even if the consumer frees a slot in a channel that has an
    /// unpolled Update in prev_blocked right before shutdown's send_updates(),
    /// Unsubscribed must not jump ahead of the queued Update via try_send.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_unsubscribed_does_not_overtake_prev_blocked_update() -> Result<()> {
        let env = crate::InternalOnly::new().await?;
        let mut c = Ctx::new(env.subscriber());
        let sub = c.subscribe("/ord", Duration::from_secs(100));
        let id = Id::new();
        c.from_publisher([From::Subscribed(Path::from("/ord"), id, Value::I64(1))]);
        let val = sub.await??;

        let (tx, mut rx) = mpsc::channel(0);
        c.to_con.send(ToCon::Stream {
            id,
            val_id: val.0.val_id,
            tx: ChanWrap(tx),
            flags: UpdatesFlags::BEGIN_WITH_LAST,
        });
        c.from_sub();
        // Update(1) occupies the 0-cap channel's slot; Update(2) goes into blocked_channels.
        c.from_publisher([From::Update(id, Value::I64(2))]);
        assert!(!c.ctx.blocked_channels.is_empty());
        assert!(!c.ctx.blocked_chan_ids.is_empty());

        // Simulate shutdown taking prev_blocked, then the consumer draining slot 1
        // before shutdown's Unsubscribed send_updates runs.
        let mut prev_blocked = mem::take(&mut c.ctx.blocked_channels);
        let b1 = rx.next().await.unwrap();
        assert_eq!(b1[0].1, Event::Update(Value::I64(1)));

        for (_, subs) in c.ctx.subscriptions.drain() {
            for mut sub in subs {
                unsubscribe_detached(
                    &mut c.ctx.by_chan,
                    &mut c.ctx.gc_chan,
                    &mut sub,
                    SubscribeError::ConnectionLost,
                );
            }
        }
        c.ctx.send_updates();
        let mut unsub_blocked = mem::take(&mut c.ctx.blocked_channels);
        c.ctx.blocked_chan_ids.clear();
        assert!(!unsub_blocked.is_empty());

        let drain = task::spawn(async move {
            while prev_blocked.next().await.is_some() {}
            while unsub_blocked.next().await.is_some() {}
        });

        let b2 = rx.next().await.unwrap();
        let b3 = rx.next().await.unwrap();
        assert_eq!(b2[0].1, Event::Update(Value::I64(2)));
        assert_eq!(b3[0].1, Event::Unsubscribed);
        drain.await?;
        drop(val);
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
