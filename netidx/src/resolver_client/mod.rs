//! Client for querying the resolver server.
pub(crate) mod common;
mod read_client;
mod write_client;

pub use crate::protocol::{
    glob::{Glob, GlobSet},
    resolver::{Resolved, Table},
};
use crate::{
    config::Config,
    pack::Z64,
    path::Path,
    protocol::resolver::{
        FromRead, FromWrite, Publisher, PublisherId, Referral, ToRead, ToWrite,
    },
    tls,
};
use ahash::{AHashMap, AHashSet};
use anyhow::{Error, Result};
use arcstr::ArcStr;
pub use common::DesiredAuth;
use common::{
    FROMREADPOOL, LISTPOOL, PATHPOOL, PUBLISHERPOOL, RAWFROMREADPOOL, RAWTOREADPOOL,
    RAWTOWRITEPOOL, RESOLVED_PATH_POOL, RESOLVEDPOOL, ResponseChan, TOREADPOOL,
};
use compact_str::format_compact;
use enumflags2::{BitFlags, bitflags};
use futures::{
    Stream,
    channel::{mpsc::UnboundedReceiver, oneshot},
    future,
};
use log::warn;
use netidx_netproto::resolver::PublisherPriority;
use parking_lot::{Mutex, RwLock};
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
pub(crate) use read_client::MAX_REQUEST;
use read_client::ReadClient;
use std::{
    collections::{
        BTreeMap,
        Bound::{self, Included, Unbounded},
        hash_map::Entry,
    },
    error, fmt,
    future::Future,
    iter::IntoIterator,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
use write_client::WriteClient;
pub(crate) use write_client::WriteEvent;

const MAX_REFERRALS: usize = 128;

/// Why a resolver request failed.
///
/// Attached to the `anyhow::Error` of a failed request, so that callers who
/// need to act on the reason can recover it with `downcast_ref` instead of
/// matching on message text. Whatever detail does not fit one of these
/// classifications — the text of a `FromRead::Error`, which server said it —
/// stays in the error message and in the log.
#[bitflags]
#[repr(u64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolverError {
    /// The resolver refused the request.
    Denied,
    /// The resolver answered with an error.
    Error,
    /// No member of the resolver cluster could be reached.
    Unreachable,
    /// The kerberos exchange with a member failed. The gssapi error is in
    /// the log.
    KrbError,
    /// The tls session with a member failed. The rustls error is in the log.
    TlsError,
    /// The referral chain was longer than `MAX_REFERRALS`.
    ReferralLimit,
    /// The resolver's reply did not answer the request.
    Unexpected,
}

impl ResolverError {
    /// An `anyhow::Error` carrying this classification, which
    /// `ResolverErrors::classify` can recover.
    pub(crate) fn err(self) -> Error {
        Error::from(ResolverErrors::from(self))
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Denied => "permission denied",
            Self::Error => "the resolver returned an error",
            Self::Unreachable => "no resolver server could be reached",
            Self::KrbError => "kerberos error",
            Self::TlsError => "tls error",
            Self::ReferralLimit => "maximum referral depth reached",
            Self::Unexpected => "unexpected response from the resolver",
        }
    }
}

impl fmt::Display for ResolverError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl error::Error for ResolverError {}

/// The set of reasons a resolver request failed.
///
/// A cluster is asked as a whole, so a request can fail for more than one
/// reason at once: a member we refuse to speak tls to and a member that is
/// down are two different problems, and hearing only one of them sends you
/// to fix the wrong thing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ResolverErrors(pub BitFlags<ResolverError>);

impl ResolverErrors {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn contains(&self, e: ResolverError) -> bool {
        self.0.contains(e)
    }

    pub fn iter(&self) -> impl Iterator<Item = ResolverError> {
        self.0.iter()
    }

    pub fn insert(&mut self, e: impl Into<BitFlags<ResolverError>>) {
        self.0 |= e.into();
    }
}

impl From<ResolverError> for ResolverErrors {
    fn from(e: ResolverError) -> Self {
        Self(e.into())
    }
}

impl fmt::Display for ResolverErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return write!(f, "no errors");
        }
        for (i, e) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?
            }
            write!(f, "{}", e.name())?
        }
        Ok(())
    }
}

impl error::Error for ResolverErrors {}

/// The identity of a publisher record returned by a resolver.
///
/// [`PublisherId`] values are allocated independently by each resolver process,
/// so the resolver address is part of the identifier whenever publisher tables
/// from multiple referrals are combined.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PublisherKey {
    pub resolver: SocketAddr,
    pub id: PublisherId,
}

impl PublisherKey {
    pub fn new(resolver: SocketAddr, id: PublisherId) -> Self {
        Self { resolver, id }
    }
}

impl From<&Publisher> for PublisherKey {
    fn from(publisher: &Publisher) -> Self {
        Self::new(publisher.resolver, publisher.id)
    }
}

/// Publisher records returned by resolver read operations, keyed by the
/// resolver process that allocated the publisher ID.
pub type PublisherTable = AHashMap<PublisherKey, Publisher>;

fn insert_publisher(table: &mut PublisherTable, publisher: Publisher) {
    table.insert(PublisherKey::from(&publisher), publisher);
}

fn read_path(msg: &ToRead) -> Option<&Path> {
    match msg {
        ToRead::List(p) | ToRead::Table(p) | ToRead::Resolve(p) => Some(p),
        ToRead::ListMatching(_) | ToRead::GetChangeNr(_) => None,
    }
}

#[derive(Debug, Clone)]
pub(super) struct Router {
    cached: BTreeMap<Path, (Option<Instant>, Arc<Referral>)>,
}

impl Router {
    pub(super) fn new() -> Self {
        Router { cached: BTreeMap::new() }
    }

    #[cfg(test)]
    pub(super) fn entries(&self) -> &BTreeMap<Path, (Option<Instant>, Arc<Referral>)> {
        &self.cached
    }

    pub(super) fn lookup_path(
        &self,
        now: Instant,
        path: &Path,
        gc: &mut LPooled<Vec<(Path, Arc<Referral>)>>,
    ) -> Option<Arc<Referral>> {
        let mut r = self.cached.range::<str, (Bound<&str>, Bound<&str>)>((
            Unbounded,
            Included(path.as_ref()),
        ));
        loop {
            match r.next_back() {
                None => return None,
                Some((p, (exp, r))) => {
                    if !Path::is_parent(p, path) {
                        continue;
                    } else if exp.is_none() || now < exp.unwrap() {
                        return Some(r.clone());
                    } else {
                        gc.push((p.clone(), r.clone()));
                    }
                }
            }
        }
    }

    pub(super) fn remove_expired(&mut self, gc: &[(Path, Arc<Referral>)]) {
        for (p, _) in gc {
            self.cached.remove(p.as_ref());
        }
    }

    fn route_indexed(
        &mut self,
        pool: &Pool<Vec<(usize, ToRead)>>,
        batch: &[(usize, ToRead)],
    ) -> LPooled<Vec<(Option<Arc<Referral>>, GPooled<Vec<(usize, ToRead)>>)>> {
        let now = Instant::now();
        let mut batches: LPooled<
            AHashMap<Option<Arc<Referral>>, GPooled<Vec<(usize, ToRead)>>>,
        > = LPooled::take();
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        for (id, v) in batch.iter() {
            let target = match read_path(v) {
                None => None,
                Some(path) => self.lookup_path(now, path, &mut gc),
            };
            batches.entry(target).or_insert_with(|| pool.take()).push((*id, v.clone()));
        }
        self.remove_expired(&gc);
        batches.drain().collect()
    }

    pub(super) fn remove_path(&mut self, path: &Path) {
        self.cached.remove(path.as_ref());
    }

    pub(super) fn prune_expired(&mut self, now: Instant) {
        self.cached.retain(|_, (exp, _)| exp.is_none_or(|e| now < e));
    }

    fn route_paths(
        &mut self,
        batch: impl IntoIterator<Item = Path>,
    ) -> LPooled<Vec<(Option<Arc<Referral>>, LPooled<Vec<Path>>)>> {
        let now = Instant::now();
        let mut batches: LPooled<AHashMap<Option<Arc<Referral>>, LPooled<Vec<Path>>>> =
            LPooled::take();
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        for path in batch {
            let target = self.lookup_path(now, &path, &mut gc);
            batches.entry(target).or_insert_with(LPooled::take).push(path);
        }
        self.remove_expired(&gc);
        batches.drain().collect()
    }

    pub(super) fn live_entries(
        &self,
        now: Instant,
    ) -> impl Iterator<Item = (&Path, &Arc<Referral>)> {
        self.cached
            .iter()
            .filter(move |(_, (exp, _))| exp.is_none() || now < exp.unwrap())
            .map(|(p, (_, r))| (p, r))
    }

    pub(super) fn set_default(&mut self, r: Arc<Referral>) {
        self.cached.insert(r.path.clone(), (None, r));
    }

    pub(super) fn next_expiry(&self) -> Option<Instant> {
        self.cached.values().filter_map(|(exp, _)| *exp).min()
    }

    pub(super) fn take_expired(
        &mut self,
        now: Instant,
        out: &mut LPooled<Vec<(Path, Arc<Referral>)>>,
    ) {
        for (p, (exp, r)) in self.cached.iter() {
            if exp.is_some_and(|e| e <= now) {
                out.push((p.clone(), r.clone()));
            }
        }
        for (p, _) in out.iter() {
            self.cached.remove(p.as_ref());
        }
    }

    pub(super) fn add_referral(
        &mut self,
        now: Instant,
        default_path: &Path,
        from_default: bool,
        r: Arc<Referral>,
    ) -> Arc<Referral> {
        if r.path == *default_path || (&*r.path == "/" && !from_default) {
            return r;
        }
        let exp = r.ttl.map(|ttl| now + Duration::from_secs(ttl as u64));
        let key = r.path.clone();
        self.cached.insert(key, (exp, r.clone()));
        r
    }
}

/// A server is a member of one cluster, so two referrals that share a member
/// are to the same one. Their paths don't tell: a server refers to its parent
/// as `/` whichever cluster that is, and a cluster is `/` to its children and
/// its mount point to its parent.
fn same_cluster(a: &Referral, b: &Referral) -> bool {
    a.addrs.iter().any(|(a, _)| b.addrs.iter().any(|(b, _)| a == b))
}

fn same_addr_set(a: &Referral, b: &Referral) -> bool {
    a.addrs.iter().all(|(addr, _)| b.addrs.iter().any(|(o, _)| o == addr))
        && b.addrs.iter().all(|(addr, _)| a.addrs.iter().any(|(o, _)| o == addr))
}

#[derive(Debug)]
struct ResolverReadInner {
    router: Router,
    desired_auth: DesiredAuth,
    default: watch::Receiver<Arc<Referral>>,
    default_con: Option<ReadClient>,
    referred: Vec<(watch::Sender<Arc<Referral>>, ReadClient)>,
    tls: Option<tls::CachedConnector>,
}

impl ResolverReadInner {
    fn refresh_default(&mut self) -> Arc<Referral> {
        if self.default.has_changed().unwrap_or(false) {
            let old_path = self.default.borrow().path.clone();
            let referral = self.default.borrow_and_update().clone();
            if old_path != referral.path {
                self.router.remove_path(&old_path);
            }
            self.router.set_default(referral.clone());
            referral
        } else {
            self.default.borrow().clone()
        }
    }

    fn send_to_server(
        &mut self,
        deadline: Instant,
        default: &Arc<Referral>,
        server: Option<Arc<Referral>>,
        batch: GPooled<Vec<(usize, ToRead)>>,
    ) -> ResponseChan<FromRead> {
        let r = match server {
            None => None,
            Some(r) if Arc::ptr_eq(&r, default) => None,
            Some(r) => Some(r),
        };
        let con = match r {
            None => self.default_con.get_or_insert_with(|| {
                ReadClient::new(
                    self.default.clone(),
                    self.desired_auth.clone(),
                    self.tls.clone(),
                )
            }),
            Some(r) => {
                let idx = match self
                    .referred
                    .iter()
                    .position(|(known, _)| same_cluster(&known.borrow(), &r))
                {
                    Some(idx) => {
                        let referral = &self.referred[idx].0;
                        if **referral.borrow() != *r {
                            referral.send_replace(r);
                        }
                        idx
                    }
                    None => {
                        if self.referred.len() >= MAX_REFERRALS {
                            self.referred.clear()
                        }
                        let (referral, rx) = watch::channel(r);
                        let con = ReadClient::new(
                            rx,
                            self.desired_auth.clone(),
                            self.tls.clone(),
                        );
                        self.referred.push((referral, con));
                        self.referred.len() - 1
                    }
                };
                &mut self.referred[idx].1
            }
        };
        con.send(deadline, batch)
    }
}

/// Track changes in the resolver cluster.
///
/// Used with `ResolverRead::check_changed()` to efficiently detect when
/// publishers register or unregister under a path without repeatedly listing.
#[derive(Debug, Clone)]
pub struct ChangeTracker {
    path: Path,
    by_resolver: AHashMap<SocketAddr, Z64>,
}

impl ChangeTracker {
    pub fn new(path: Path) -> Self {
        ChangeTracker { path, by_resolver: AHashMap::default() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn from_read_to_resolved(path: &str, reply: FromRead) -> Result<Resolved> {
    match reply {
        FromRead::Resolved(r) => Ok(r),
        FromRead::Denied => Err(ResolverError::Denied.err()),
        FromRead::Error(e) => {
            warn!("resolving {path} failed: {e}");
            Err(ResolverError::Error.err().context(e))
        }
        m => {
            warn!("unexpected resolve response for {path}: {m:?}");
            Err(ResolverError::Unexpected.err())
        }
    }
}

struct ResolveWaiter {
    from_default: bool,
    hops: usize,
    paths: LPooled<Vec<Path>>,
    rx: ResponseChan<FromRead>,
}

/// Stream of per-cluster resolve answers yielded as each cluster replies.
///
/// Returned by [`ResolverRead::resolve_stream`]. A failure on one cluster
/// fails only the paths routed to that cluster and does not delay answers from
/// healthy clusters.
pub(crate) struct ResolveStream {
    reader: ResolverRead,
    deadline: Instant,
    waiters: LPooled<Vec<ResolveWaiter>>,
}

impl ResolveStream {
    fn handle_waiter_ready(
        &mut self,
        mut waiter: ResolveWaiter,
        res: std::result::Result<
            std::result::Result<common::Response<FromRead>, ResolverErrors>,
            oneshot::Canceled,
        >,
    ) -> Option<(GPooled<PublisherTable>, GPooled<Vec<(Path, Result<Resolved>)>>)> {
        let (_addr, publishers, mut replies) = match res {
            Err(_) => {
                let mut out = RESOLVED_PATH_POOL.take();
                out.extend(
                    waiter
                        .paths
                        .drain(..)
                        .map(|p| (p, Err(ResolverError::Unreachable.err()))),
                );
                return Some((PUBLISHERPOOL.take(), out));
            }
            Ok(Err(e)) => {
                let mut out = RESOLVED_PATH_POOL.take();
                out.extend(waiter.paths.drain(..).map(|p| (p, Err(Error::from(e)))));
                return Some((PUBLISHERPOOL.take(), out));
            }
            Ok(Ok(v)) => v,
        };
        if replies.len() != waiter.paths.len() {
            let got = replies.len();
            let expected = waiter.paths.len();
            let mut out = RESOLVED_PATH_POOL.take();
            out.extend(waiter.paths.drain(..).map(|p| {
                (
                    p,
                    Err(ResolverError::Unexpected.err().context(format_compact!(
                        "unexpected number of resolve results {got} expected {expected}"
                    ))),
                )
            }));
            return Some((PUBLISHERPOOL.take(), out));
        }
        let mut out = RESOLVED_PATH_POOL.take();
        let mut batch_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        let mut referred: LPooled<AHashMap<Arc<Referral>, LPooled<Vec<Path>>>> =
            LPooled::take();
        let next_hops = waiter.hops + 1;
        for (path, (_, reply)) in waiter.paths.drain(..).zip(replies.drain(..)) {
            match reply {
                FromRead::Referral(r) => {
                    if next_hops > MAX_REFERRALS {
                        out.push((
                            path,
                            Err(ResolverError::ReferralLimit.err().context(
                                format_compact!("giving up after {MAX_REFERRALS}"),
                            )),
                        ));
                    } else {
                        let r = match batch_refs.iter().find(|prev| ***prev == r) {
                            Some(prev) => prev.clone(),
                            None => {
                                let r = Arc::new(r);
                                batch_refs.push(r.clone());
                                r
                            }
                        };
                        referred.entry(r).or_insert_with(LPooled::take).push(path);
                    }
                }
                m => {
                    let res = from_read_to_resolved(&path, m);
                    out.push((path, res));
                }
            }
        }
        if !batch_refs.is_empty() {
            let now = Instant::now();
            let mut inner = self.reader.0.lock();
            let inner = &mut *inner;
            let default = inner.refresh_default();
            for r in batch_refs.drain(..) {
                inner.router.add_referral(now, &default.path, waiter.from_default, r);
            }
            for (r, paths) in referred.drain() {
                let from_default = Arc::ptr_eq(&r, &default);
                let mut to = TOREADPOOL.take();
                to.extend(
                    paths
                        .iter()
                        .enumerate()
                        .map(|(i, p)| (i, ToRead::Resolve(p.clone()))),
                );
                let rx = inner.send_to_server(self.deadline, &default, Some(r), to);
                self.waiters.push(ResolveWaiter {
                    from_default,
                    hops: next_hops,
                    paths,
                    rx,
                });
            }
        }
        if out.is_empty() { None } else { Some((publishers, out)) }
    }
}

impl Stream for ResolveStream {
    type Item = (GPooled<PublisherTable>, GPooled<Vec<(Path, Result<Resolved>)>>);

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        loop {
            if self.waiters.is_empty() {
                return Poll::Ready(None);
            }
            let mut ready = None;
            for (i, w) in self.waiters.iter_mut().enumerate() {
                if let Poll::Ready(res) = Pin::new(&mut w.rx).poll(cx) {
                    ready = Some((i, res));
                    break;
                }
            }
            let Some((idx, res)) = ready else {
                return Poll::Pending;
            };
            let waiter = self.waiters.swap_remove(idx);
            if let Some(item) = self.handle_waiter_ready(waiter, res) {
                return Poll::Ready(Some(item));
            }
        }
    }
}

/// Client for querying the resolver server (read operations).
///
/// Used by subscribers to resolve paths to publisher addresses, list published
/// paths, and query the namespace structure. Handles referrals and cluster
/// topology automatically.
#[derive(Debug, Clone)]
pub struct ResolverRead(Arc<Mutex<ResolverReadInner>>);

impl ResolverRead {
    pub fn new(default: Config, desired_auth: DesiredAuth) -> Self {
        let tls = default.tls.clone().map(tls::CachedConnector::new);
        let mut router = Router::new();
        let referral = Arc::new(default.clone().to_referral());
        router.set_default(referral.clone());
        let (tx, rx) = watch::channel(referral);
        // Dropped immediately for a config that has no origin, which leaves
        // `rx` frozen on the value it was created with.
        crate::config::watch::follow(&default, tx);
        ResolverRead(Arc::new(Mutex::new(ResolverReadInner {
            router,
            desired_auth,
            default: rx,
            default_con: None,
            referred: Vec::new(),
            tls,
        })))
    }

    /// Send the specified messages to the resolver and return answers in send order.
    pub async fn send(
        &self,
        batch: &GPooled<Vec<ToRead>>,
    ) -> Result<(GPooled<PublisherTable>, GPooled<Vec<FromRead>>)> {
        // one budget for the walk, not one per hop
        let deadline = Instant::now() + MAX_REQUEST;
        let mut pending: LPooled<Vec<(usize, ToRead)>> =
            batch.iter().cloned().enumerate().collect();
        let mut finished = FROMREADPOOL.take();
        let mut waiters: LPooled<Vec<Option<(bool, ResponseChan<FromRead>)>>> =
            LPooled::take();
        let mut referred: LPooled<Vec<(usize, Arc<Referral>)>> = LPooled::take();
        let mut next_targets: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        let mut publishers: Option<GPooled<PublisherTable>> = None;
        let mut hops = 0;
        loop {
            {
                let mut inner = self.0.lock();
                let inner = &mut *inner;
                let default = inner.refresh_default();
                let mut routed = if next_targets.is_empty() {
                    inner.router.route_indexed(&TOREADPOOL, &pending)
                } else {
                    let mut batches: LPooled<
                        AHashMap<Arc<Referral>, GPooled<Vec<(usize, ToRead)>>>,
                    > = LPooled::take();
                    for ((id, item), target) in pending.iter().zip(next_targets.drain(..))
                    {
                        batches
                            .entry(target)
                            .or_insert_with(|| TOREADPOOL.take())
                            .push((*id, item.clone()));
                    }
                    batches.drain().map(|(r, b)| (Some(r), b)).collect()
                };
                for (r, batch) in routed.drain(..) {
                    let from_default =
                        r.as_ref().is_none_or(|r| Arc::ptr_eq(r, &default));
                    waiters.push(Some((
                        from_default,
                        inner.send_to_server(deadline, &default, r, batch),
                    )));
                }
            }
            while let Some((from_default, res)) = future::poll_fn(|cx| {
                let mut any = false;
                for slot in waiters.iter_mut() {
                    if let Some((from_default, rx)) = slot.as_mut() {
                        any = true;
                        if let Poll::Ready(r) = Pin::new(rx).poll(cx) {
                            let from_default = *from_default;
                            *slot = None;
                            return Poll::Ready(Some((from_default, r)));
                        }
                    }
                }
                if any { Poll::Pending } else { Poll::Ready(None) }
            })
            .await
            {
                // a task that gave up says why; one that died says nothing,
                // and there is nothing to say about it but that it is gone
                let (_addr, mut p, mut r) = match res {
                    Err(_) => return Err(ResolverError::Unreachable.err()),
                    Ok(Err(e)) => return Err(Error::from(e)),
                    Ok(Ok(v)) => v,
                };
                match publishers.as_mut() {
                    None => publishers = Some(p),
                    Some(publishers) => publishers.extend(p.drain()),
                };
                let mut batch_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
                for (id, reply) in r.drain(..) {
                    match reply {
                        FromRead::Referral(r) => {
                            let r = Arc::new(r);
                            if !batch_refs.iter().any(|prev| *prev == r) {
                                batch_refs.push(r.clone());
                            }
                            referred.push((id, r));
                        }
                        m => finished.push((id, m)),
                    }
                }
                if !batch_refs.is_empty() {
                    let now = Instant::now();
                    let mut inner = self.0.lock();
                    let default_path = inner.default.borrow().path.clone();
                    for r in batch_refs.drain(..) {
                        inner.router.add_referral(now, &default_path, from_default, r);
                    }
                }
            }
            waiters.clear();
            if referred.is_empty() {
                finished.sort_by_key(|(id, _)| *id);
                let mut res = RAWFROMREADPOOL.take();
                res.extend(finished.drain(..).map(|(_, m)| m));
                let publishers = publishers.unwrap_or_else(|| PUBLISHERPOOL.take());
                break Ok((publishers, res));
            }
            referred.sort_unstable_by_key(|(id, _)| *id);
            let mut next_pending: LPooled<Vec<(usize, ToRead)>> = LPooled::take();
            for (id, target) in referred.drain(..) {
                if let Ok(idx) = pending.binary_search_by_key(&id, |(i, _)| *i) {
                    next_pending.push((id, pending[idx].1.clone()));
                    next_targets.push(target);
                }
            }
            pending = next_pending;
            hops += 1;
            if hops > MAX_REFERRALS {
                return Err(ResolverError::ReferralLimit
                    .err()
                    .context(format_compact!("giving up after {MAX_REFERRALS}")));
            }
        }
    }

    /// Resolve the specified paths to publisher addresses.
    ///
    /// Results are in send order, one per path. A path the resolver refuses
    /// fails only itself; the rest of the batch is unaffected. Each failure
    /// carries a [`ResolverError`], recoverable with `downcast_ref`.
    ///
    /// Each [`PublisherRef`](crate::protocol::resolver::PublisherRef) in a
    /// result addresses the returned [`PublisherTable`] with a
    /// [`PublisherKey`] constructed from `Resolved::resolver` and
    /// `PublisherRef::id`.
    pub async fn resolve<I>(
        &self,
        batch: I,
    ) -> Result<(GPooled<PublisherTable>, GPooled<Vec<Result<Resolved>>>)>
    where
        I: IntoIterator<Item = Path>,
    {
        let mut to = RAWTOREADPOOL.take();
        to.extend(batch.into_iter().map(ToRead::Resolve));
        let (publishers, mut result) = self.send(&to).await?;
        if result.len() != to.len() {
            return Err(ResolverError::Unexpected.err().context(format_compact!(
                "unexpected number of resolve results {} expected {}",
                result.len(),
                to.len()
            )));
        }
        let mut out = RESOLVEDPOOL.take();
        out.extend(result.drain(..).zip(to.iter()).map(|(r, t)| {
            let path = read_path(t).map(|p| &**p).unwrap_or("");
            from_read_to_resolved(path, r)
        }));
        Ok((publishers, out))
    }

    /// Resolve `batch` across clusters with per-cluster error isolation,
    /// yielding each cluster's answers as soon as that cluster replies.
    ///
    /// Every input path is yielded once if the stream is polled to completion.
    /// A failed cluster fails only the paths routed to it and does not delay
    /// answers from healthy clusters. Referrals are followed immediately per
    /// cluster without waiting on other in-flight clusters.
    pub(crate) fn resolve_stream<I>(&self, batch: I) -> ResolveStream
    where
        I: IntoIterator<Item = Path>,
    {
        let deadline = Instant::now() + MAX_REQUEST;
        let mut waiters: LPooled<Vec<ResolveWaiter>> = LPooled::take();
        {
            let mut inner = self.0.lock();
            let inner = &mut *inner;
            let default = inner.refresh_default();
            let mut routed = inner.router.route_paths(batch);
            for (r, paths) in routed.drain(..) {
                let from_default = r.as_ref().is_none_or(|r| Arc::ptr_eq(r, &default));
                let mut to = TOREADPOOL.take();
                to.extend(
                    paths
                        .iter()
                        .enumerate()
                        .map(|(i, p)| (i, ToRead::Resolve(p.clone()))),
                );
                let rx = inner.send_to_server(deadline, &default, r, to);
                waiters.push(ResolveWaiter { from_default, hops: 0, paths, rx });
            }
        }
        ResolveStream { reader: self.clone(), deadline, waiters }
    }

    /// List immediate children of the specified path.
    ///
    /// Order is unspecified.
    pub async fn list(&self, path: Path) -> Result<GPooled<Vec<Path>>> {
        let mut to = RAWTOREADPOOL.take();
        to.push(ToRead::List(path.clone()));
        let (_, mut result) = self.send(&to).await?;
        if result.len() != 1 {
            bail!("expected 1 result from list got {}", result.len());
        } else {
            let mut from_server = match result.pop().unwrap() {
                FromRead::List(paths) => paths,
                m => bail!("unexpected result from list {:?}", m),
            };
            from_server.sort();
            let now = Instant::now();
            let mut inner = self.0.lock();
            inner.router.prune_expired(now);
            for (p, _) in inner.router.live_entries(now) {
                if Path::is_immediate_parent(&path, p) {
                    if let Err(i) = from_server.binary_search(p) {
                        from_server.insert(i, p.clone())
                    }
                }
            }
            Ok(from_server)
        }
    }

    async fn send_and_aggregate<F: FnMut(FromRead) -> Result<GPooled<Vec<Referral>>>>(
        &self,
        message: ToRead,
        mut process_reply: F,
    ) -> Result<()> {
        // one budget for the walk, not one per hop
        let deadline = Instant::now() + MAX_REQUEST;
        let mut pending: LPooled<Vec<Option<(bool, Arc<Referral>)>>> = LPooled::take();
        pending.push(None);
        let mut asked: LPooled<AHashSet<SocketAddr>> = LPooled::take();
        let mut referral_cycles = 0;
        while pending.len() > 0 {
            let mut in_flight: LPooled<Vec<Arc<Referral>>> = LPooled::take();
            let mut waiters = Vec::new();
            {
                let mut inner = self.0.lock();
                let default = inner.refresh_default();
                for item in pending.drain(..) {
                    let (from_default, referral) = match item {
                        None => (true, default.clone()),
                        Some((fd, r)) => (fd, r),
                    };
                    if referral.addrs.iter().any(|(a, _)| asked.contains(a))
                        || in_flight.iter().any(|d| same_addr_set(d, &referral))
                    {
                        continue;
                    }
                    in_flight.push(referral.clone());
                    let is_default = Arc::ptr_eq(&referral, &default);
                    let referral = if is_default {
                        referral
                    } else {
                        inner.router.add_referral(
                            Instant::now(),
                            &default.path,
                            from_default,
                            referral,
                        )
                    };
                    let mut to = TOREADPOOL.take();
                    to.push((0, message.clone()));
                    waiters.push((
                        is_default,
                        inner.send_to_server(deadline, &default, Some(referral), to),
                    ));
                }
            }
            for (is_default, fut) in waiters {
                let (addr, _, mut r) = match fut.await {
                    Err(_) => return Err(ResolverError::Unreachable.err()),
                    Ok(r) => r.map_err(Error::from)?,
                };
                asked.insert(addr);
                for (_, reply) in r.drain(..) {
                    let mut referrals = process_reply(reply)?;
                    for r in referrals.drain(..) {
                        pending.push(Some((is_default, Arc::new(r.into()))));
                    }
                }
            }
            referral_cycles += 1;
            if referral_cycles > MAX_REFERRALS {
                bail!("max referrals reached")
            }
        }
        Ok(())
    }

    /// List all paths in the cluster matching the specified globset.
    ///
    /// Returns a list of batches of paths. If your
    /// globset is configured to match only published paths, then the
    /// batches should be disjoint, otherwise there may be some
    /// duplicate structural elements.
    pub async fn list_matching(
        &self,
        globset: &GlobSet,
    ) -> Result<GPooled<Vec<GPooled<Vec<Path>>>>> {
        let mut results = LISTPOOL.take();
        let mut seen: LPooled<AHashSet<Path>> = LPooled::take();
        let mut responses = 0usize;
        let m = ToRead::ListMatching(globset.clone());
        self.send_and_aggregate(m, |reply| match reply {
            FromRead::ListMatching(mut lm) => {
                responses += 1;
                if responses == 1 {
                    results.extend(lm.matched.drain(..));
                } else {
                    if responses == 2 {
                        for b in results.iter() {
                            seen.extend(b.iter().cloned());
                        }
                    }
                    for mut b in lm.matched.drain(..) {
                        b.retain(|p| seen.insert(p.clone()));
                        if !b.is_empty() {
                            results.push(b);
                        }
                    }
                }
                Ok(lm.referrals)
            }
            m => bail!("unexpected list_matching response {:?}", m),
        })
        .await?;
        if !globset.published_only() {
            let mut refs = PATHPOOL.take();
            let now = Instant::now();
            let mut inner = self.0.lock();
            inner.router.prune_expired(now);
            for (p, _) in inner.router.live_entries(now) {
                if globset.is_match(p) && (responses < 2 || seen.insert(p.clone())) {
                    refs.push(p.clone());
                }
            }
            if refs.len() > 0 {
                results.push(refs);
            }
        }
        Ok(results)
    }

    /// Check whether there have been any changes under the specified path.
    ///
    /// This checks all servers in the resolver cluster. A change in this context consists of:
    ///
    /// * A new publisher publishing an existing path
    /// * A publisher publishing a new path
    /// * A publisher no longer publishing a path
    ///
    /// Changes to the value of already published paths is not a
    /// change in this context.
    ///
    /// This method is meant to be used as a light alternative to
    /// list, or list_matching in order to discover when structural
    /// changes are made by publishers that result in the need to
    /// adjust subscriptions. It is much cheaper and faster to call
    /// this method than `list` or `list_matching`.
    ///
    /// The first call with a new `ChangeTracker` will always result
    /// in `true`. If `true` is returned at any point it is not a
    /// guarantee that there were changes, but it is a strong
    /// possibility. If `false` is returned it is guaranteed that
    /// there was no change.
    pub async fn check_changed(&self, tracker: &mut ChangeTracker) -> Result<bool> {
        let m = ToRead::GetChangeNr(tracker.path.clone());
        let mut res = false;
        self.send_and_aggregate(m, |reply| match reply {
            FromRead::GetChangeNr(cn) => match tracker.by_resolver.entry(cn.resolver) {
                Entry::Vacant(e) => {
                    res = true;
                    e.insert(cn.change_number);
                    Ok(cn.referrals)
                }
                Entry::Occupied(mut e) => {
                    let n = e.get_mut();
                    if **n != *cn.change_number {
                        res = true;
                    }
                    *n = cn.change_number;
                    Ok(cn.referrals)
                }
            },
            m => bail!("unexpected response to GetChangeNr, {:?}", m),
        })
        .await?;
        Ok(res)
    }

    /// Interpret `path` as a table and return it's description.
    ///
    /// The contents of the resolver server is a tree, however a
    /// tree's structure can describe a table if at a single level
    /// multiple paths are published that share common children. Then
    /// each level 1 path is a row, and the common children are the
    /// columns.
    ///
    /// # Example
    ///
    /// ```ignore
    /// /table/a/1
    /// /table/a/2
    /// /table/b/1
    /// /table/b/2
    /// ```
    ///
    /// is a table with two rows, a and b, and two columns 1 and 2.
    ///
    /// It is an error if you may not list every row.
    pub async fn table(&self, path: Path) -> Result<Table> {
        let mut to = RAWTOREADPOOL.take();
        to.push(ToRead::Table(path.clone()));
        let (_, mut result) = self.send(&to).await?;
        if result.len() != 1 {
            bail!("expected 1 result from table got {}", result.len());
        } else {
            match result.pop().unwrap() {
                FromRead::Table(mut table) => {
                    let skip = Path::levels(&path) + 1;
                    table.rows.sort();
                    let now = Instant::now();
                    let mut inner = self.0.lock();
                    inner.router.prune_expired(now);
                    for (p, _) in inner.router.live_entries(now) {
                        if Path::is_immediate_parent(&path, p) {
                            if let Some(part) = Path::dirnames(p).skip(skip).next() {
                                let part = Path::from(ArcStr::from(part));
                                if let Err(i) = table.rows.binary_search(&part) {
                                    table.rows.insert(i, part);
                                }
                            }
                        }
                    }
                    Ok(table)
                }
                m => bail!("unexpected result from table {:?}", m),
            }
        }
    }
}

/// Client for updating the resolver server (write operations).
///
/// Used by publishers to register and unregister published paths, including
/// default publishers. Handles authentication and referrals automatically.
#[derive(Debug, Clone)]
pub struct ResolverWrite {
    inner: WriteClient,
    /// taken once, by the publisher
    events: Arc<Mutex<Option<UnboundedReceiver<GPooled<Vec<WriteEvent>>>>>>,
}

impl ResolverWrite {
    pub fn new(
        default: Config,
        desired_auth: DesiredAuth,
        writer_addr: SocketAddr,
        priority: PublisherPriority,
    ) -> Result<Self> {
        match &desired_auth {
            DesiredAuth::Local
            | DesiredAuth::Anonymous
            | DesiredAuth::Krb5 { .. }
            | DesiredAuth::Tls { identity: None } => (),
            DesiredAuth::Tls { identity: Some(id) } => match &default.tls {
                None => bail!("tls auth selected an no tls config"),
                Some(tls) => {
                    if tls.get_identity(id).is_none() {
                        bail!("specified identity is invalid")
                    }
                }
            },
        }
        let (inner, events_rx) =
            WriteClient::new(default, desired_auth, writer_addr, priority);
        Ok(ResolverWrite { inner, events: Arc::new(Mutex::new(Some(events_rx))) })
    }

    /// The stream of changes in what the resolver cluster is doing with the
    /// paths we publish.
    ///
    /// There is exactly one consumer — the publisher, which turns this into
    /// `Publisher::errors` — so this yields the receiver and then `None`.
    pub(crate) fn events(&self) -> Option<UnboundedReceiver<GPooled<Vec<WriteEvent>>>> {
        self.events.lock().take()
    }

    /// Send the specified messages to the resolver and return responses.
    pub async fn send(
        &self,
        batch: &GPooled<Vec<ToWrite>>,
    ) -> Result<GPooled<Vec<FromWrite>>> {
        self.inner.send(batch).await
    }

    async fn send_expect<V, F, I>(
        &self,
        batch: I,
        expected: FromWrite,
        f: F,
    ) -> Result<()>
    where
        F: Fn(V) -> ToWrite,
        I: IntoIterator<Item = V>,
    {
        let mut to = RAWTOWRITEPOOL.take();
        to.extend(batch.into_iter().map(f));
        let len = to.len();
        let mut from = self.send(&to).await?;
        if from.len() != len {
            bail!("unexpected number of responses {} vs expected {}", from.len(), len);
        }
        for (i, reply) in from.drain(..).enumerate() {
            if reply != expected {
                bail!("unexpected response to {:?}, {:?}", &to[i], reply)
            }
        }
        Ok(())
    }

    /// Publish a batch of paths to the resolver.
    pub async fn publish<I: IntoIterator<Item = Path>>(&self, batch: I) -> Result<()> {
        self.send_expect(batch, FromWrite::Published, ToWrite::Publish).await
    }

    /// Publish a batch of paths with optional flags.
    pub async fn publish_with_flags<I: IntoIterator<Item = (Path, Option<u32>)>>(
        &self,
        batch: I,
    ) -> Result<()> {
        self.send_expect(batch, FromWrite::Published, |(path, flags)| match flags {
            Some(flags) => ToWrite::PublishWithFlags(path, flags),
            None => ToWrite::Publish(path),
        })
        .await
    }

    /// Publish a batch of default publisher paths to the resolver.
    pub async fn publish_default<I: IntoIterator<Item = Path>>(
        &self,
        batch: I,
    ) -> Result<()> {
        self.send_expect(batch, FromWrite::Published, ToWrite::PublishDefault).await
    }

    /// Publish a batch of default publisher paths with optional flags.
    pub async fn publish_default_with_flags<
        I: IntoIterator<Item = (Path, Option<u32>)>,
    >(
        &self,
        batch: I,
    ) -> Result<()> {
        self.send_expect(batch, FromWrite::Published, |(path, flags)| match flags {
            Some(flags) => ToWrite::PublishDefaultWithFlags(path, flags),
            None => ToWrite::PublishDefault(path),
        })
        .await
    }

    /// Unpublish a batch of paths from the resolver.
    pub async fn unpublish<I: IntoIterator<Item = Path>>(&self, batch: I) -> Result<()> {
        self.send_expect(batch, FromWrite::Unpublished, ToWrite::Unpublish).await
    }

    /// Unpublish a batch of default publisher paths from the resolver.
    pub async fn unpublish_default<I: IntoIterator<Item = Path>>(
        &self,
        batch: I,
    ) -> Result<()> {
        self.send_expect(batch, FromWrite::Unpublished, ToWrite::UnpublishDefault).await
    }

    /// Clear all published paths from this publisher.
    pub async fn clear(&self) -> Result<()> {
        self.inner.clear().await
    }

    pub(crate) fn secrets(&self) -> Arc<RwLock<AHashMap<SocketAddr, u128>>> {
        self.inner.secrets()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{DefaultAuthMech, file as cfile},
        protocol::resolver::Auth,
        resolver_server::{
            Server,
            config::{Config as ServerConfig, file as sfile},
        },
        testing::free_port,
    };
    use arcstr::literal;
    use futures::StreamExt;
    use std::{
        iter,
        net::{IpAddr, Ipv4Addr},
    };
    use tokio::time;

    fn local_addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    fn server_cfg(
        ports: &[u16],
        parent: Option<sfile::Referral>,
        children: Vec<sfile::Referral>,
    ) -> ServerConfig {
        let members = ports
            .iter()
            .map(|port| {
                sfile::MemberServerBuilder::default()
                    .addr(local_addr(*port))
                    .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
                    .auth(sfile::Auth::Anonymous)
                    .writer_ttl(120)
                    .build()
                    .unwrap()
            })
            .collect();
        let mut b = sfile::ConfigBuilder::default();
        b.member_servers(members).children(children);
        if let Some(parent) = parent {
            b.parent(parent);
        }
        let file = b.build().unwrap();
        ServerConfig::from_file(file).unwrap()
    }

    fn ref_to(path: &str, ports: &[u16], ttl: Option<u16>) -> sfile::Referral {
        sfile::Referral {
            path: ArcStr::from(path),
            ttl,
            addrs: ports
                .iter()
                .map(|port| (local_addr(*port), sfile::RefAuth::Anonymous))
                .collect(),
        }
    }

    fn client_cfg(base: &str, addrs: &[SocketAddr]) -> Config {
        let file = cfile::ConfigBuilder::default()
            .base(base)
            .addrs(addrs.iter().map(|a| (*a, cfile::Auth::Anonymous)).collect::<Vec<_>>())
            .default_auth(DefaultAuthMech::Anonymous)
            .build()
            .unwrap();
        Config::from_file(file).unwrap()
    }

    /// Wait until every member in `addrs` has `path` published, since
    /// `ResolverWrite::publish` returns once the first member accepts.
    async fn wait_published_on_all(base: &str, addrs: &[SocketAddr], path: &Path) {
        let deadline = Instant::now() + Duration::from_secs(20);
        for &addr in addrs {
            let r = ResolverRead::new(client_cfg(base, &[addr]), DesiredAuth::Anonymous);
            loop {
                let (_, res) = r.resolve([path.clone()]).await.unwrap();
                if res[0].as_ref().is_ok_and(|res| !res.publishers.is_empty()) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{addr} did not receive publish for {path}"
                );
                time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn expired_referrals_are_skipped_in_list_list_matching_and_table() {
        let port = free_port();
        let _server =
            Server::new(server_cfg(&[port], None, vec![]), false, 0).await.unwrap();
        let addr = local_addr(port);
        let w = ResolverWrite::new(
            client_cfg("/", &[addr]),
            DesiredAuth::Anonymous,
            local_addr(1),
            PublisherPriority::Normal,
        )
        .unwrap();
        w.publish([Path::from("/row_a/c1"), Path::from("/row_a/c2")]).await.unwrap();

        let r = ResolverRead::new(client_cfg("/", &[addr]), DesiredAuth::Anonymous);
        let expired_ref = Arc::new(Referral {
            path: Path::from("/expired_child"),
            ttl: Some(1),
            addrs: GPooled::orphan(vec![(local_addr(2), Auth::Anonymous)]),
        });
        let live_ref = Arc::new(Referral {
            path: Path::from("/live_child"),
            ttl: Some(3600),
            addrs: GPooled::orphan(vec![(local_addr(3), Auth::Anonymous)]),
        });
        let seed_router = |r: &ResolverRead| {
            let now = Instant::now();
            let past = now - Duration::from_secs(10);
            let mut inner = r.0.lock();
            let def_path = inner.default.borrow().path.clone();
            inner.router.add_referral(past, &def_path, true, expired_ref.clone());
            inner.router.add_referral(now, &def_path, true, live_ref.clone());
        };

        // 1. list()
        seed_router(&r);
        let listed = r.list(Path::from("/")).await.unwrap();
        assert!(listed.contains(&Path::from("/live_child")));
        assert!(!listed.contains(&Path::from("/expired_child")));

        // 2. list_matching() with published_only = false
        seed_router(&r);
        let glob = Glob::new(literal!("/**")).unwrap();
        let set = GlobSet::new(false, iter::once(glob)).unwrap();
        let mut matched = r.list_matching(&set).await.unwrap();
        let all: Vec<Path> =
            matched.drain(..).flat_map(|mut b| b.drain(..).collect::<Vec<_>>()).collect();
        assert!(all.contains(&Path::from("/live_child")));
        assert!(!all.contains(&Path::from("/expired_child")));

        // 3. table()
        seed_router(&r);
        let tbl = r.table(Path::from("/")).await.unwrap();
        assert!(tbl.rows.contains(&Path::from("/live_child")));
        assert!(!tbl.rows.contains(&Path::from("/expired_child")));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_matching_dedups_same_cluster_with_reordered_addrs() {
        let (root, eu0, eu1) = (free_port(), free_port(), free_port());
        let _root = Server::new(
            server_cfg(&[root], None, vec![ref_to("/eu", &[eu1, eu0], Some(3600))]),
            false,
            0,
        )
        .await
        .unwrap();
        let eu_cfg =
            server_cfg(&[eu0, eu1], Some(ref_to("/eu", &[root], Some(3600))), vec![]);
        let _e0 = Server::new(eu_cfg.clone(), false, 0).await.unwrap();
        let _e1 = Server::new(eu_cfg, false, 1).await.unwrap();

        let eu_addrs = [local_addr(eu0), local_addr(eu1)];
        let w = ResolverWrite::new(
            client_cfg("/eu", &eu_addrs),
            DesiredAuth::Anonymous,
            local_addr(1),
            PublisherPriority::Normal,
        )
        .unwrap();
        let path = Path::from("/eu/x");
        w.publish([path.clone()]).await.unwrap();
        wait_published_on_all("/eu", &eu_addrs, &path).await;

        let r = ResolverRead::new(client_cfg("/eu", &eu_addrs), DesiredAuth::Anonymous);
        let all =
            GlobSet::new(true, iter::once(Glob::new(literal!("/**")).unwrap())).unwrap();
        let mut batches = r.list_matching(&all).await.unwrap();
        let found: Vec<Path> =
            batches.drain(..).flat_map(|mut b| b.drain(..).collect::<Vec<_>>()).collect();
        assert_eq!(found, vec![Path::from("/eu/x")]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resolve_stream_isolates_dead_cluster_and_delivers_healthy_immediately() {
        let (root, healthy, mid, leaf, dead) =
            (free_port(), free_port(), free_port(), free_port(), free_port());
        let _root = Server::new(
            server_cfg(
                &[root],
                None,
                vec![
                    ref_to("/healthy", &[healthy], Some(3600)),
                    ref_to("/deep", &[mid], Some(3600)),
                    ref_to("/dead", &[dead], Some(3600)),
                ],
            ),
            false,
            0,
        )
        .await
        .unwrap();
        let _healthy = Server::new(
            server_cfg(&[healthy], Some(ref_to("/healthy", &[root], Some(3600))), vec![]),
            false,
            0,
        )
        .await
        .unwrap();
        let _mid = Server::new(
            server_cfg(
                &[mid],
                Some(ref_to("/deep", &[root], Some(3600))),
                vec![ref_to("/deep/leaf", &[leaf], Some(3600))],
            ),
            false,
            0,
        )
        .await
        .unwrap();
        let _leaf = Server::new(
            server_cfg(&[leaf], Some(ref_to("/deep/leaf", &[mid], Some(3600))), vec![]),
            false,
            0,
        )
        .await
        .unwrap();

        let pub_addr = local_addr(4444);
        let w = ResolverWrite::new(
            client_cfg("/", &[local_addr(root)]),
            DesiredAuth::Anonymous,
            pub_addr,
            PublisherPriority::Normal,
        )
        .unwrap();
        let p_healthy = Path::from("/healthy/x");
        let p_deep = Path::from("/deep/leaf/z");
        let p_dead = Path::from("/dead/y");
        w.publish([p_healthy.clone(), p_deep.clone()]).await.unwrap();

        // Hold dead port open and silent (blackholed) so it stalls until deadline.
        let dead_listener =
            tokio::net::TcpListener::bind(local_addr(dead)).await.unwrap();
        let dead_accept = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = dead_listener.accept().await {
                held.push(s);
            }
        });

        let r = ResolverRead::new(
            client_cfg("/", &[local_addr(root)]),
            DesiredAuth::Anonymous,
        );

        // Cold cache: healthy path must arrive immediately without waiting on dead cluster.
        let mut stream = r.resolve_stream([p_healthy.clone(), p_dead.clone()]);
        let (pubs, mut first) = time::timeout(Duration::from_secs(3), stream.next())
            .await
            .expect("healthy cluster must not wait on dead cluster")
            .expect("stream must yield healthy batch");
        assert_eq!(first.len(), 1);
        let (got_path, got_res) = first.pop().unwrap();
        assert_eq!(got_path, p_healthy);
        let resolved = got_res.expect("healthy path must resolve");
        assert_eq!(resolved.publishers.len(), 1);
        assert_eq!(
            pubs[&PublisherKey::new(resolved.resolver, resolved.publishers[0].id)].addr,
            pub_addr
        );
        // Dropping the stream cancels waiting on dead cluster cleanly.
        drop(stream);

        // Warm cache for /dead + uncached 2-hop /deep/leaf/z: multi-hop referral
        // must still finish immediately without waiting on the cached dead waiter.
        let mut stream2 = r.resolve_stream([p_deep.clone(), p_dead.clone()]);
        let (pubs2, mut first2) = time::timeout(Duration::from_secs(3), stream2.next())
            .await
            .expect("multi-hop healthy cluster must not wait on cached dead cluster")
            .expect("stream must yield multi-hop healthy batch");
        assert_eq!(first2.len(), 1);
        let (got_path2, got_res2) = first2.pop().unwrap();
        assert_eq!(got_path2, p_deep);
        let resolved2 = got_res2.expect("deep path must resolve");
        assert_eq!(resolved2.publishers.len(), 1);
        assert_eq!(
            pubs2[&PublisherKey::new(resolved2.resolver, resolved2.publishers[0].id)]
                .addr,
            pub_addr
        );
        drop(stream2);

        // Now abort the blackhole listener so dead cluster fails with ECONNREFUSED,
        // and verify full stream completion isolates the error to /dead/y only.
        dead_accept.abort();
        let _ = dead_accept.await;
        let r_err = ResolverRead::new(
            client_cfg("/", &[local_addr(root)]),
            DesiredAuth::Anonymous,
        );
        let mut stream3 = r_err.resolve_stream([p_healthy.clone(), p_dead.clone()]);
        let mut got_healthy = false;
        let mut got_dead_err = false;
        while let Some((_pubs, mut chunk)) = stream3.next().await {
            for (path, res) in chunk.drain(..) {
                if path == p_healthy {
                    assert!(res.is_ok());
                    got_healthy = true;
                } else if path == p_dead {
                    let err = res.expect_err("dead cluster path must error");
                    let errs = err
                        .downcast_ref::<ResolverErrors>()
                        .expect("error must carry ResolverErrors");
                    assert!(errs.contains(ResolverError::Unreachable));
                    got_dead_err = true;
                } else {
                    panic!("unexpected path {path}");
                }
            }
        }
        assert!(got_healthy && got_dead_err);
    }

    #[tokio::test]
    async fn resolver_write_new_validates_forward_tls_identity_key() {
        use crate::config::{Tls, TlsIdentity};
        use std::collections::BTreeMap;

        let mut cfg = client_cfg("/", &[local_addr(12345)]);
        let mut identities = BTreeMap::new();
        identities.insert(
            "com.example.".into(),
            TlsIdentity {
                name: "pub.example.com".into(),
                trusted: "/nonexistent/ca.pem".into(),
                certificate: "/nonexistent/cert.pem".into(),
                private_key: "/nonexistent/key.pem".into(),
            },
        );
        cfg.tls = Some(Tls {
            default_identity: "com.example.".into(),
            identities,
            askpass: None,
        });

        assert!(
            ResolverWrite::new(
                cfg.clone(),
                DesiredAuth::Tls { identity: Some("example.com".into()) },
                local_addr(1),
                PublisherPriority::Normal,
            )
            .is_ok(),
            "forward config key must be accepted"
        );
        assert!(
            ResolverWrite::new(
                cfg.clone(),
                DesiredAuth::Tls { identity: Some("com.example.".into()) },
                local_addr(1),
                PublisherPriority::Normal,
            )
            .is_err(),
            "internal reversed key must be rejected"
        );
        assert!(
            ResolverWrite::new(
                cfg,
                DesiredAuth::Tls { identity: Some("other.example.com".into()) },
                local_addr(1),
                PublisherPriority::Normal,
            )
            .is_err(),
            "unknown key must be rejected"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_matching_reaches_moved_members_without_duplicates() {
        // 2-member split: stale default lists [eu0, eu1], while eu1 moved to /eu/sub.
        {
            let (root, eu0, eu1) = (free_port(), free_port(), free_port());
            let _root = Server::new(
                server_cfg(&[root], None, vec![ref_to("/eu", &[eu0], Some(3600))]),
                false,
                0,
            )
            .await
            .unwrap();
            let _e0 = Server::new(
                server_cfg(
                    &[eu0],
                    Some(ref_to("/eu", &[root], Some(3600))),
                    vec![ref_to("/eu/sub", &[eu1], Some(3600))],
                ),
                false,
                0,
            )
            .await
            .unwrap();
            let _e1 = Server::new(
                server_cfg(&[eu1], Some(ref_to("/eu/sub", &[eu0], Some(3600))), vec![]),
                false,
                0,
            )
            .await
            .unwrap();

            let mut expected = vec![Path::from("/eu/a"), Path::from("/eu/sub/x")];
            expected.sort();
            let w = ResolverWrite::new(
                client_cfg("/eu", &[local_addr(eu0)]),
                DesiredAuth::Anonymous,
                local_addr(1),
                PublisherPriority::Normal,
            )
            .unwrap();
            w.publish(expected.iter().cloned()).await.unwrap();

            let all = Glob::new(literal!("/eu/**")).unwrap();
            let all = GlobSet::new(true, std::iter::once(all)).unwrap();
            let stale_addrs = [local_addr(eu0), local_addr(eu1)];
            for _ in 0..20 {
                let r = ResolverRead::new(
                    client_cfg("/eu", &stale_addrs),
                    DesiredAuth::Anonymous,
                );
                let mut batches = r.list_matching(&all).await.unwrap();
                let mut found: Vec<Path> = batches
                    .drain(..)
                    .flat_map(|mut b| b.drain(..).collect::<Vec<_>>())
                    .collect();
                found.sort();
                assert_eq!(found, expected, "every path must appear exactly once");
            }
        }

        // 3-member split: stale default lists [eu0, eu1, eu2], while eu1 serves
        // /eu/sub1 and eu2 serves /eu/sub2. Regardless of which member answers Hop 0,
        // all three clusters must be visited exactly once with no duplicate paths.
        {
            let (root, eu0, eu1, eu2) =
                (free_port(), free_port(), free_port(), free_port());
            let _root = Server::new(
                server_cfg(&[root], None, vec![ref_to("/eu", &[eu0], Some(3600))]),
                false,
                0,
            )
            .await
            .unwrap();
            let _e0 = Server::new(
                server_cfg(
                    &[eu0],
                    Some(ref_to("/eu", &[root], Some(3600))),
                    vec![
                        ref_to("/eu/sub1", &[eu1], Some(3600)),
                        ref_to("/eu/sub2", &[eu2], Some(3600)),
                    ],
                ),
                false,
                0,
            )
            .await
            .unwrap();
            let _e1 = Server::new(
                server_cfg(&[eu1], Some(ref_to("/eu/sub1", &[eu0], Some(3600))), vec![]),
                false,
                0,
            )
            .await
            .unwrap();
            let _e2 = Server::new(
                server_cfg(&[eu2], Some(ref_to("/eu/sub2", &[eu0], Some(3600))), vec![]),
                false,
                0,
            )
            .await
            .unwrap();

            let mut expected = vec![
                Path::from("/eu/a"),
                Path::from("/eu/sub1/x"),
                Path::from("/eu/sub2/y"),
            ];
            expected.sort();
            let w = ResolverWrite::new(
                client_cfg("/eu", &[local_addr(eu0)]),
                DesiredAuth::Anonymous,
                local_addr(1),
                PublisherPriority::Normal,
            )
            .unwrap();
            w.publish(expected.iter().cloned()).await.unwrap();

            let all = Glob::new(literal!("/eu/**")).unwrap();
            let all = GlobSet::new(true, std::iter::once(all)).unwrap();
            let stale_addrs = [local_addr(eu0), local_addr(eu1), local_addr(eu2)];
            for _ in 0..24 {
                let r = ResolverRead::new(
                    client_cfg("/eu", &stale_addrs),
                    DesiredAuth::Anonymous,
                );
                let mut batches = r.list_matching(&all).await.unwrap();
                let mut found: Vec<Path> = batches
                    .drain(..)
                    .flat_map(|mut b| b.drain(..).collect::<Vec<_>>())
                    .collect();
                found.sort();
                assert_eq!(found, expected, "every path must appear exactly once");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_matching_dedups_when_configs_disagree_on_cluster_members() {
        let (root, eu0, eu1) = (free_port(), free_port(), free_port());
        // root knows /eu only as [eu0], while client's default config knows /eu only as [eu1].
        // Asking eu1 returns /eu/x + referral to root; asking root returns /root/y + referral
        // to [eu0]; asking eu0 returns /eu/x again. list_matching must emit each path once.
        let _root = Server::new(
            server_cfg(&[root], None, vec![ref_to("/eu", &[eu0], Some(3600))]),
            false,
            0,
        )
        .await
        .unwrap();
        let eu_cfg =
            server_cfg(&[eu0, eu1], Some(ref_to("/eu", &[root], Some(3600))), vec![]);
        let _e0 = Server::new(eu_cfg.clone(), false, 0).await.unwrap();
        let _e1 = Server::new(eu_cfg, false, 1).await.unwrap();

        let w_root = ResolverWrite::new(
            client_cfg("/", &[local_addr(root)]),
            DesiredAuth::Anonymous,
            local_addr(1),
            PublisherPriority::Normal,
        )
        .unwrap();
        w_root.publish([Path::from("/root/y")]).await.unwrap();

        let eu_addrs = [local_addr(eu0), local_addr(eu1)];
        let w_eu = ResolverWrite::new(
            client_cfg("/eu", &eu_addrs),
            DesiredAuth::Anonymous,
            local_addr(2),
            PublisherPriority::Normal,
        )
        .unwrap();
        let eu_path = Path::from("/eu/x");
        w_eu.publish([eu_path.clone()]).await.unwrap();
        wait_published_on_all("/eu", &eu_addrs, &eu_path).await;

        let r = ResolverRead::new(
            client_cfg("/eu", &[local_addr(eu1)]),
            DesiredAuth::Anonymous,
        );
        let all =
            GlobSet::new(true, iter::once(Glob::new(literal!("/**")).unwrap())).unwrap();
        let mut batches = r.list_matching(&all).await.unwrap();
        let mut found: Vec<Path> =
            batches.drain(..).flat_map(|mut b| b.drain(..).collect::<Vec<_>>()).collect();
        found.sort();
        assert_eq!(found, vec![Path::from("/eu/x"), Path::from("/root/y")]);
    }
}
