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
    publisher::{PublishError, PublishErrors},
    tls,
};
use ahash::{AHashMap, AHashSet};
use anyhow::{Error, Result};
use arcstr::ArcStr;
pub use common::DesiredAuth;
use common::{
    FROMREADPOOL, FROMWRITEPOOL, LISTPOOL, PATHPOOL, PUBLISHERPOOL, RAWFROMREADPOOL,
    RAWFROMWRITEPOOL, RAWTOREADPOOL, RAWTOWRITEPOOL, RESOLVEDPOOL, ResponseChan,
    TOREADPOOL, TOWRITEPOOL,
};
use compact_str::format_compact;
use enumflags2::{BitFlags, bitflags};
use futures::{
    channel::mpsc::{self, UnboundedReceiver, UnboundedSender},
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
    marker::PhantomData,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    pin::Pin,
    result,
    sync::{Arc, Weak},
    task::Poll,
    time::Duration,
};
use tokio::{sync::watch, time::Instant};
pub(crate) use write_client::WriteEvent;
use write_client::{PubKey, WriteClient};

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

trait ToPath {
    fn path(&self) -> Option<&Path>;

    fn as_publish(&self) -> Option<(PubKey, u64, ToWrite)> {
        None
    }
}

impl ToPath for ToRead {
    fn path(&self) -> Option<&Path> {
        match self {
            ToRead::List(p) | ToRead::Table(p) | ToRead::Resolve(p) => Some(p),
            ToRead::ListMatching(_) | ToRead::GetChangeNr(_) => None,
        }
    }
}

impl ToPath for ToWrite {
    fn path(&self) -> Option<&Path> {
        match self {
            ToWrite::Clear | ToWrite::Heartbeat => None,
            ToWrite::Publish(p)
            | ToWrite::Unpublish(p)
            | ToWrite::UnpublishDefault(p)
            | ToWrite::PublishDefault(p)
            | ToWrite::PublishWithFlags(p, _)
            | ToWrite::PublishDefaultWithFlags(p, _) => Some(p),
        }
    }
}

impl ToPath for (u64, ToWrite) {
    fn path(&self) -> Option<&Path> {
        self.1.path()
    }

    fn as_publish(&self) -> Option<(PubKey, u64, ToWrite)> {
        if PubKey::is_publish(&self.1) {
            Some((PubKey::from_write(&self.1)?, self.0, self.1.clone()))
        } else {
            None
        }
    }
}

#[derive(Debug)]
struct Router {
    cached: BTreeMap<Path, (Option<Instant>, Arc<Referral>)>,
}

impl Router {
    fn new() -> Self {
        Router { cached: BTreeMap::new() }
    }

    fn lookup_path(
        &self,
        now: Instant,
        path: &Path,
        gc: &mut LPooled<Vec<Path>>,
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
                        gc.push(p.clone());
                        return None;
                    }
                }
            }
        }
    }

    fn route_indexed<T>(
        &mut self,
        pool: &Pool<Vec<(usize, T)>>,
        batch: &[(usize, T)],
    ) -> LPooled<Vec<(Option<Arc<Referral>>, GPooled<Vec<(usize, T)>>)>>
    where
        T: ToPath + Clone + Send + Sync + 'static,
    {
        let now = Instant::now();
        let mut batches: LPooled<
            AHashMap<Option<Arc<Referral>>, GPooled<Vec<(usize, T)>>>,
        > = LPooled::take();
        let mut gc: LPooled<Vec<Path>> = LPooled::take();
        for (id, v) in batch.iter() {
            let target = match v.path() {
                None => None,
                Some(path) => self.lookup_path(now, path, &mut gc),
            };
            batches.entry(target).or_insert_with(|| pool.take()).push((*id, v.clone()));
        }
        for p in gc.drain(..) {
            self.cached.remove(p.as_ref());
        }
        batches.drain().collect()
    }

    fn add_referral(&mut self, r: Arc<Referral>) -> Arc<Referral> {
        let exp = r.ttl.map(|ttl| Instant::now() + Duration::from_secs(ttl as u64));
        let key = r.path.clone();
        self.cached.insert(key, (exp, r.clone()));
        r
    }

    fn add_referral_checked(&mut self, default: &Arc<Referral>, r: Referral) {
        if !same_cluster(&r, default) || r.path != default.path {
            self.add_referral(Arc::new(r));
        }
    }
}

trait ToReferral: Sized {
    fn referral(self) -> result::Result<Referral, Self>;
}

impl ToReferral for FromRead {
    fn referral(self) -> result::Result<Referral, Self> {
        match self {
            FromRead::Referral(r) => Ok(r),
            m => Err(m),
        }
    }
}

impl ToReferral for FromWrite {
    fn referral(self) -> result::Result<Referral, Self> {
        match self {
            FromWrite::Referral(r) => Ok(r.into()),
            m => Err(m),
        }
    }
}

#[derive(Clone)]
struct Rerouter(Weak<Mutex<ResolverWrapInner<WriteClient, (u64, ToWrite), FromWrite>>>);

impl fmt::Debug for Rerouter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rerouter")
    }
}

impl Rerouter {
    fn reroute(
        &self,
        source: &Referral,
        entries: &mut LPooled<Vec<(PubKey, u64, ToWrite, Referral)>>,
        hops: usize,
    ) {
        let Some(wrap) = self.0.upgrade() else { return };
        let mut inner = wrap.lock();
        if hops > MAX_REFERRALS {
            warn!(
                "dropping {} referred publishes after {MAX_REFERRALS} hops",
                entries.len()
            );
            inner.record_hop_errors(entries.drain(..).map(|(key, seq, _, _)| (key, seq)));
            return;
        }
        let default = inner.refresh_default();
        let mut by_target: LPooled<
            Vec<(Arc<Referral>, GPooled<Vec<(usize, (u64, ToWrite))>>)>,
        > = LPooled::take();
        for (key, seq, msg, r) in entries.drain(..) {
            if inner.desired.get(&key) != Some(&seq) {
                continue;
            }
            if same_cluster(&r, source) {
                warn!("resolver referred {} back to its own cluster, dropping", key.path);
                continue;
            }
            let batch = match by_target.iter_mut().find(|(t, _)| same_cluster(t, &r)) {
                Some((t, batch)) => {
                    if t.path != r.path {
                        inner.router.add_referral_checked(&default, r);
                    }
                    batch
                }
                None => {
                    let r = Arc::new(r);
                    if !same_cluster(&r, &default) || r.path != default.path {
                        inner.router.add_referral(r.clone());
                    }
                    let batch = inner.ti_pool.take();
                    by_target.push((r, batch));
                    &mut by_target.last_mut().unwrap().1
                }
            };
            let idx = batch.len();
            batch.push((idx, (seq, msg)));
        }
        for (r, batch) in by_target.drain(..) {
            let _ = inner.get_server_con(&default, Some(r)).send_with_hops(batch, hops);
        }
    }
}

/// A referral that will never change. The channel is created, the value
/// published, and the sender dropped: `borrow` keeps working forever and
/// `changed` never fires, so a connection to a referral learned at runtime
/// needs no special case.
trait Connection<T, F>
where
    T: ToPath + Send + Sync + 'static,
    F: ToReferral + Send + Sync + 'static,
{
    fn new(
        resolver: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        writer_addr: SocketAddr,
        priority: PublisherPriority,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        tls: Option<tls::CachedConnector>,
        events: Option<UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        rerouter: Option<Rerouter>,
    ) -> Self;
    /// True if dropping the connection loses nothing. A write connection
    /// holds what was published through it, so it is never dropped.
    const STATELESS: bool;
    /// `deadline` is the budget for the whole request, referrals included.
    fn send(
        &mut self,
        deadline: Instant,
        batch: GPooled<Vec<(usize, T)>>,
    ) -> ResponseChan<F>;
}

impl Connection<ToRead, FromRead> for ReadClient {
    const STATELESS: bool = true;

    fn new(
        resolver: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        _writer_addr: SocketAddr,
        _priority: PublisherPriority,
        _secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        tls: Option<tls::CachedConnector>,
        _events: Option<UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        _rerouter: Option<Rerouter>,
    ) -> Self {
        ReadClient::new(resolver, desired_auth, tls)
    }

    fn send(
        &mut self,
        deadline: Instant,
        batch: GPooled<Vec<(usize, ToRead)>>,
    ) -> ResponseChan<FromRead> {
        ReadClient::send(self, deadline, batch)
    }
}

impl Connection<(u64, ToWrite), FromWrite> for WriteClient {
    const STATELESS: bool = false;

    fn new(
        resolver: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        writer_addr: SocketAddr,
        priority: PublisherPriority,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        tls: Option<tls::CachedConnector>,
        events: Option<UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        rerouter: Option<Rerouter>,
    ) -> Self {
        WriteClient::new(
            resolver,
            desired_auth,
            writer_addr,
            priority,
            secrets,
            tls,
            events,
            rerouter,
        )
    }

    /// The write side has no request budget; every step it takes is bounded
    /// on its own.
    fn send(
        &mut self,
        _deadline: Instant,
        batch: GPooled<Vec<(usize, (u64, ToWrite))>>,
    ) -> ResponseChan<FromWrite> {
        WriteClient::send(self, batch)
    }
}

/// A server is a member of one cluster, so two referrals that share a member
/// are to the same one. Their paths don't tell: a server refers to its parent
/// as `/` whichever cluster that is, and a cluster is `/` to its children and
/// its mount point to its parent.
fn same_cluster(a: &Referral, b: &Referral) -> bool {
    a.addrs.iter().any(|(a, _)| b.addrs.iter().any(|(b, _)| a == b))
}

#[derive(Debug)]
struct ResolverWrapInner<C, T, F>
where
    T: Send + Sync + 'static,
    F: Send + Sync + 'static,
{
    router: Router,
    desired_auth: DesiredAuth,
    /// The local cluster, which can change under us as members are added and
    /// removed. Its members come from the config, through this watch, so its
    /// connection is kept apart from `referred`.
    default: watch::Receiver<Arc<Referral>>,
    default_con: Option<C>,
    /// The clusters referrals have led to, see `same_cluster`. When one names
    /// other members its connection hears of it through the watch, so the
    /// connection follows the cluster and keeps what it holds.
    referred: Vec<(watch::Sender<Arc<Referral>>, C)>,
    writer_addr: SocketAddr,
    priority: PublisherPriority,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    tls: Option<tls::CachedConnector>,
    /// where write connections report what the cluster is doing with our
    /// paths, handed to every connection as it is created
    events: Option<UnboundedSender<GPooled<Vec<WriteEvent>>>>,
    rerouter: Option<Rerouter>,
    next_seq: u64,
    /// latest publish generation for each `(Path, PubKind)` that this writer
    /// still wants published; guards background referral reroutes against
    /// racing unpublishes, clears, or flag updates
    desired: AHashMap<PubKey, u64>,
    /// publishes for which a hop-limit `WriteEvent` was emitted; cleared on the
    /// next publish, unpublish, or clear of the same key
    hop_errors: AHashSet<PubKey>,
    phantom: PhantomData<(T, F)>,
    f_pool: Pool<Vec<F>>,
    fi_pool: Pool<Vec<(usize, F)>>,
    ti_pool: Pool<Vec<(usize, T)>>,
}

impl<C, T, F> ResolverWrapInner<C, T, F>
where
    C: Connection<T, F> + Clone + 'static,
    T: ToPath + Clone + Send + Sync + 'static,
    F: ToReferral + Clone + Send + Sync + 'static,
{
    /// Pick up an address change before routing anything. The router caches
    /// the default referral by path, so a new one has to replace it there too
    /// or batches would keep routing to the copy it already has.
    fn refresh_default(&mut self) -> Arc<Referral> {
        if self.default.has_changed().unwrap_or(false) {
            let referral = self.default.borrow_and_update().clone();
            self.router.add_referral(referral.clone());
            referral
        } else {
            self.default.borrow().clone()
        }
    }

    fn record_hop_errors(&mut self, keys: impl IntoIterator<Item = (PubKey, u64)>) {
        let mut batch = write_client::WRITE_EVENTS.take();
        let mut errors = PublishErrors::default();
        errors.insert(PublishError::ResolverError);
        errors.insert(PublishError::NotPublished);
        for (key, seq) in keys {
            if self.desired.get(&key) == Some(&seq) && self.hop_errors.insert(key.clone())
            {
                batch.push(WriteEvent { path: key.path, errors });
            }
        }
        if !batch.is_empty()
            && let Some(events) = &self.events
        {
            let _ = events.unbounded_send(batch);
        }
    }

    fn clear_hop_error(&mut self, key: &PubKey, batch: &mut GPooled<Vec<WriteEvent>>) {
        if self.hop_errors.remove(key) {
            let other = PubKey {
                path: key.path.clone(),
                kind: match key.kind {
                    write_client::PubKind::Val => write_client::PubKind::Default,
                    write_client::PubKind::Default => write_client::PubKind::Val,
                },
            };
            if !self.hop_errors.contains(&other) {
                batch.push(WriteEvent {
                    path: key.path.clone(),
                    errors: PublishErrors::default(),
                });
            }
        }
    }

    fn clear_all_hop_errors(&mut self) {
        if self.hop_errors.is_empty() {
            return;
        }
        let mut batch = write_client::WRITE_EVENTS.take();
        let mut seen: LPooled<AHashSet<Path>> = LPooled::take();
        for key in self.hop_errors.drain() {
            if seen.insert(key.path.clone()) {
                batch.push(WriteEvent {
                    path: key.path,
                    errors: PublishErrors::default(),
                });
            }
        }
        if !batch.is_empty()
            && let Some(events) = &self.events
        {
            let _ = events.unbounded_send(batch);
        }
    }

    fn get_server_con(
        &mut self,
        default: &Arc<Referral>,
        server: Option<Arc<Referral>>,
    ) -> &mut C {
        let r = match server {
            None => None,
            Some(r)
                if Arc::ptr_eq(&r, default)
                    || (!C::STATELESS && same_cluster(&r, default)) =>
            {
                None
            }
            Some(r) => Some(r),
        };
        match r {
            None => {
                if self.default_con.is_none() {
                    self.default_con = Some(C::new(
                        self.default.clone(),
                        self.desired_auth.clone(),
                        self.writer_addr,
                        self.priority,
                        self.secrets.clone(),
                        self.tls.clone(),
                        self.events.clone(),
                        self.rerouter.clone(),
                    ));
                }
                self.default_con.as_mut().unwrap()
            }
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
                            if C::STATELESS {
                                self.referred.clear()
                            } else {
                                warn!(
                                    "a writer referred to more than {MAX_REFERRALS} clusters; \
                                     is the resolver hierarchy misconfigured?"
                                )
                            }
                        }
                        let (referral, rx) = watch::channel(r);
                        let con = C::new(
                            rx,
                            self.desired_auth.clone(),
                            self.writer_addr,
                            self.priority,
                            self.secrets.clone(),
                            self.tls.clone(),
                            self.events.clone(),
                            self.rerouter.clone(),
                        );
                        self.referred.push((referral, con));
                        self.referred.len() - 1
                    }
                };
                &mut self.referred[idx].1
            }
        }
    }

    fn send_to_server(
        &mut self,
        deadline: Instant,
        default: &Arc<Referral>,
        server: Option<Arc<Referral>>,
        batch: GPooled<Vec<(usize, T)>>,
    ) -> ResponseChan<F> {
        self.get_server_con(default, server).send(deadline, batch)
    }
}

struct SendGuard<T: ToPath, F: ToReferral> {
    rerouter: Option<Rerouter>,
    hops: usize,
    pending: LPooled<Vec<(usize, T)>>,
    waiters: LPooled<Vec<(Arc<Referral>, Option<ResponseChan<F>>)>>,
    referred: LPooled<Vec<(usize, Arc<Referral>, Referral)>>,
}

impl<T: ToPath, F: ToReferral> Drop for SendGuard<T, F> {
    fn drop(&mut self) {
        let Some(rerouter) = self.rerouter.take() else { return };
        // Close every unfinished ResponseChan before draining: anything sent
        // before close() is caught by try_recv() here, anything sent after sees
        // Err in write_mgr and reroutes there.
        for (source, slot) in self.waiters.drain(..) {
            let Some(mut rx) = slot else { continue };
            rx.close();
            if let Ok(Some(Ok((_, mut replies)))) = rx.try_recv() {
                for (id, reply) in replies.drain(..) {
                    if let Ok(r) = reply.referral()
                        && !same_cluster(&r, &source)
                    {
                        self.referred.push((id, source.clone(), r));
                    }
                }
            }
        }
        if self.referred.is_empty() {
            return;
        }
        let mut by_source: LPooled<
            Vec<(Arc<Referral>, LPooled<Vec<(PubKey, u64, ToWrite, Referral)>>)>,
        > = LPooled::take();
        for (id, source, target) in self.referred.drain(..) {
            let Ok(idx) = self.pending.binary_search_by_key(&id, |(i, _)| *i) else {
                continue;
            };
            let item = &self.pending[idx].1;
            let Some((key, seq, msg)) = item.as_publish() else { continue };
            let list = match by_source.iter_mut().find(|(s, _)| same_cluster(s, &source))
            {
                Some((_, list)) => list,
                None => {
                    by_source.push((source, LPooled::take()));
                    &mut by_source.last_mut().unwrap().1
                }
            };
            list.push((key, seq, msg, target));
        }
        for (source, mut entries) in by_source.drain(..) {
            rerouter.reroute(&source, &mut entries, self.hops + 1);
        }
    }
}

#[derive(Debug, Clone)]
struct ResolverWrap<C, T, F>(Arc<Mutex<ResolverWrapInner<C, T, F>>>)
where
    T: Send + Sync + 'static,
    F: Send + Sync + 'static;

impl<C, T, F> ResolverWrap<C, T, F>
where
    C: Connection<T, F> + Clone + 'static,
    T: ToPath + Clone + Send + Sync + 'static,
    F: ToReferral + Clone + Send + Sync + 'static,
{
    fn new(
        default: Config,
        desired_auth: DesiredAuth,
        writer_addr: SocketAddr,
        priority: PublisherPriority,
        events: Option<UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        f_pool: Pool<Vec<F>>,
        fi_pool: Pool<Vec<(usize, F)>>,
        ti_pool: Pool<Vec<(usize, T)>>,
    ) -> ResolverWrap<C, T, F> {
        let secrets = Arc::new(RwLock::new(AHashMap::default()));
        let tls = default.tls.clone().map(tls::CachedConnector::new);
        let mut router = Router::new();
        let referral: Arc<Referral> = Arc::new(default.clone().to_referral());
        router.add_referral(referral.clone());
        let (tx, rx) = watch::channel(referral);
        // Dropped immediately for a config that has no origin, which leaves
        // `rx` frozen on the value it was created with.
        crate::config::watch::follow(&default, tx);
        ResolverWrap(Arc::new(Mutex::new(ResolverWrapInner {
            router,
            desired_auth,
            default: rx,
            default_con: None,
            referred: Vec::new(),
            writer_addr,
            priority,
            secrets,
            tls,
            events,
            rerouter: None,
            next_seq: 0,
            desired: AHashMap::default(),
            hop_errors: AHashSet::default(),
            f_pool,
            fi_pool,
            ti_pool,
            phantom: PhantomData,
        })))
    }

    fn secrets(&self) -> Arc<RwLock<AHashMap<SocketAddr, u128>>> {
        Arc::clone(&self.0.lock().secrets)
    }

    /// Send `msg`, which names no path, to the default cluster and to every
    /// cluster a referral has led this client to, and return each one's
    /// replies.
    async fn send_everywhere(&self, msg: T) -> Result<LPooled<Vec<F>>> {
        let deadline = Instant::now() + MAX_REQUEST;
        let mut waiters: LPooled<Vec<ResponseChan<F>>> = LPooled::take();
        {
            let mut guard = self.0.lock();
            let inner = &mut *guard;
            let default = inner.refresh_default();
            let mut batch = inner.ti_pool.take();
            batch.push((0, msg.clone()));
            waiters.push(inner.send_to_server(deadline, &default, None, batch));
            for (_, con) in inner.referred.iter_mut() {
                let mut batch = inner.ti_pool.take();
                batch.push((0, msg.clone()));
                waiters.push(con.send(deadline, batch));
            }
        }
        let mut replies: LPooled<Vec<F>> = LPooled::take();
        for r in future::join_all(waiters.drain(..)).await {
            let (_, mut r) = match r {
                Err(_) => return Err(ResolverError::Unreachable.err()),
                Ok(r) => r.map_err(Error::from)?,
            };
            replies.extend(r.drain(..).map(|(_, m)| m));
        }
        Ok(replies)
    }

    async fn send(
        &self,
        batch: &GPooled<Vec<T>>,
    ) -> Result<(GPooled<PublisherTable>, GPooled<Vec<F>>)> {
        let pending: LPooled<Vec<(usize, T)>> =
            batch.iter().cloned().enumerate().collect();
        self.send_indexed(pending).await
    }

    async fn send_indexed(
        &self,
        pending: LPooled<Vec<(usize, T)>>,
    ) -> Result<(GPooled<PublisherTable>, GPooled<Vec<F>>)> {
        // one budget for the walk, not one per hop
        let deadline = Instant::now() + MAX_REQUEST;
        let (mut finished, rerouter) = {
            let inner = self.0.lock();
            (inner.fi_pool.take(), inner.rerouter.clone())
        };
        let mut guard = SendGuard {
            rerouter,
            hops: 0,
            pending,
            waiters: LPooled::take(),
            referred: LPooled::take(),
        };
        let mut publishers: Option<GPooled<PublisherTable>> = None;
        let mut first_err: Option<Error> = None;
        loop {
            {
                let mut inner = self.0.lock();
                let inner = &mut *inner;
                let default = inner.refresh_default();
                // CR claude for gemini: [bug/medium] After a referral the path is routed
                // again by the cache, not sent where the referral says, and the entry for
                // our own cluster wins if its path is longer. When a member has left /eu
                // for a child and a reader's config still lists it in /eu, a reader that
                // picks that member is referred to `/` for /eu/a, routes it to /eu, and
                // asks the same member again until it reaches the referral limit. 7 to 12
                // of 20 readers do not find the path. A writer is not affected, since it
                // sends to every member. Not new: it is the same on 811bce7b, and in
                // 0.32.0 from reading it. Test:
                // a_reader_on_a_member_that_moved_finds_its_old_cluster. Fix (tried): for
                // a reader, send each referred item to the cluster its referral names.
                // (rv-client-26)
                let mut routed =
                    inner.router.route_indexed(&inner.ti_pool, &guard.pending);
                for (r, batch) in routed.drain(..) {
                    let source = match &r {
                        None => default.clone(),
                        Some(r)
                            if Arc::ptr_eq(r, &default)
                                || (!C::STATELESS && same_cluster(r, &default)) =>
                        {
                            default.clone()
                        }
                        Some(r) => r.clone(),
                    };
                    let chan = inner.send_to_server(deadline, &default, r, batch);
                    guard.waiters.push((source, Some(chan)));
                }
            }
            while let Some((idx, res)) = future::poll_fn(|cx| {
                let mut any = false;
                for (i, (_, slot)) in guard.waiters.iter_mut().enumerate() {
                    if let Some(rx) = slot.as_mut() {
                        any = true;
                        if let Poll::Ready(r) = Pin::new(rx).poll(cx) {
                            *slot = None;
                            return Poll::Ready(Some((i, r)));
                        }
                    }
                }
                if any { Poll::Pending } else { Poll::Ready(None) }
            })
            .await
            {
                let source = guard.waiters[idx].0.clone();
                // a task that gave up says why; one that died says nothing,
                // and there is nothing to say about it but that it is gone
                let (mut p, mut r) = match res {
                    Err(_) => {
                        if first_err.is_none() {
                            first_err = Some(ResolverError::Unreachable.err());
                        }
                        continue;
                    }
                    Ok(Err(e)) => {
                        if first_err.is_none() {
                            first_err = Some(Error::from(e));
                        }
                        continue;
                    }
                    Ok(Ok(v)) => v,
                };
                match publishers.as_mut() {
                    None => publishers = Some(p),
                    Some(publishers) => publishers.extend(p.drain()),
                };
                for (id, reply) in r.drain(..) {
                    match reply.referral() {
                        Err(m) => finished.push((id, m)),
                        Ok(r) => {
                            if !C::STATELESS && same_cluster(&r, &source) {
                                if first_err.is_none() {
                                    first_err = Some(ResolverError::Unreachable.err());
                                }
                                continue;
                            }
                            let mut inner = self.0.lock();
                            if C::STATELESS {
                                inner.router.add_referral(Arc::new(r.clone()));
                            } else {
                                let default = inner.default.borrow().clone();
                                inner.router.add_referral_checked(&default, r.clone());
                            }
                            guard.referred.push((id, source.clone(), r));
                        }
                    }
                }
            }
            guard.waiters.clear();
            if guard.referred.is_empty() {
                if let Some(e) = first_err {
                    return Err(e);
                }
                finished.sort_by_key(|(id, _)| *id);
                let mut res = self.0.lock().f_pool.take();
                res.extend(finished.drain(..).map(|(_, m)| m));
                let publishers = publishers.unwrap_or_else(|| PUBLISHERPOOL.take());
                break Ok((publishers, res));
            }
            if C::STATELESS
                && let Some(e) = first_err
            {
                return Err(e);
            }
            let mut referred_ids: LPooled<AHashSet<usize>> = LPooled::take();
            for (id, _, _) in guard.referred.drain(..) {
                referred_ids.insert(id);
            }
            guard.pending.retain(|(id, _)| referred_ids.contains(id));
            guard.hops += 1;
            if guard.hops > MAX_REFERRALS {
                if !C::STATELESS {
                    let mut inner = self.0.lock();
                    inner.record_hop_errors(
                        guard
                            .pending
                            .iter()
                            .filter_map(|(_, item)| item.as_publish())
                            .map(|(key, seq, _)| (key, seq)),
                    );
                }
                return Err(ResolverError::ReferralLimit
                    .err()
                    .context(format_compact!("giving up after {MAX_REFERRALS}")));
            }
        }
    }
}

impl ResolverWrap<WriteClient, (u64, ToWrite), FromWrite> {
    fn prepare_write_batch(
        &self,
        batch: &GPooled<Vec<ToWrite>>,
    ) -> LPooled<Vec<(usize, (u64, ToWrite))>> {
        let mut inner = self.0.lock();
        let mut indexed: LPooled<Vec<(usize, (u64, ToWrite))>> = LPooled::take();
        let mut unpublishes: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        let mut clear_hop_events = write_client::WRITE_EVENTS.take();
        let had_hop_errors = !inner.hop_errors.is_empty();
        for (idx, msg) in batch.iter().enumerate() {
            inner.next_seq += 1;
            let seq = inner.next_seq;
            match msg {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if had_hop_errors {
                        inner.clear_hop_error(&key, &mut clear_hop_events);
                    }
                    inner.desired.insert(key, seq);
                }
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if had_hop_errors {
                        inner.clear_hop_error(&key, &mut clear_hop_events);
                    }
                    inner.desired.remove(&key);
                    if !inner.referred.is_empty() {
                        unpublishes.push((key, seq, msg.clone()));
                    }
                }
                ToWrite::Clear => {
                    inner.desired.clear();
                    inner.clear_all_hop_errors();
                }
                ToWrite::Heartbeat => (),
            }
            indexed.push((idx, (seq, msg.clone())));
        }
        if !clear_hop_events.is_empty()
            && let Some(events) = &inner.events
        {
            let _ = events.unbounded_send(clear_hop_events);
        }
        if !unpublishes.is_empty() {
            let default = inner.refresh_default();
            let now = Instant::now();
            let mut gc: LPooled<Vec<Path>> = LPooled::take();
            let mut extra_default: Option<GPooled<Vec<(usize, (u64, ToWrite))>>> = None;
            let mut extra_referred: LPooled<
                Vec<(usize, GPooled<Vec<(usize, (u64, ToWrite))>>)>,
            > = LPooled::take();
            for (key, seq, msg) in unpublishes.drain(..) {
                let target = inner.router.lookup_path(now, &key.path, &mut gc);
                let is_default = match &target {
                    None => true,
                    Some(r) => Arc::ptr_eq(r, &default) || same_cluster(r, &default),
                };
                if !is_default
                    && inner
                        .default_con
                        .as_ref()
                        .is_some_and(|c| c.has_published(&key, seq))
                {
                    let b = extra_default.get_or_insert_with(|| inner.ti_pool.take());
                    let i = b.len();
                    b.push((i, (seq, msg.clone())));
                }
                for (r_idx, (r_tx, con)) in inner.referred.iter().enumerate() {
                    let is_target = !is_default
                        && target
                            .as_ref()
                            .is_some_and(|t| same_cluster(&r_tx.borrow(), t));
                    if !is_target && con.has_published(&key, seq) {
                        let b = match extra_referred.iter_mut().find(|(i, _)| *i == r_idx)
                        {
                            Some((_, b)) => b,
                            None => {
                                extra_referred.push((r_idx, inner.ti_pool.take()));
                                &mut extra_referred.last_mut().unwrap().1
                            }
                        };
                        let i = b.len();
                        b.push((i, (seq, msg.clone())));
                    }
                }
            }
            for p in gc.drain(..) {
                inner.router.cached.remove(p.as_ref());
            }
            if let Some(b) = extra_default
                && let Some(con) = &mut inner.default_con
            {
                let _ = con.send_with_hops(b, 0);
            }
            for (r_idx, b) in extra_referred.drain(..) {
                let _ = inner.referred[r_idx].1.send_with_hops(b, 0);
            }
        }
        indexed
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

/// Client for querying the resolver server (read operations).
///
/// Used by subscribers to resolve paths to publisher addresses, list published
/// paths, and query the namespace structure. Handles referrals and cluster
/// topology automatically.
#[derive(Debug, Clone)]
pub struct ResolverRead(ResolverWrap<ReadClient, ToRead, FromRead>);

impl ResolverRead {
    pub fn new(default: Config, desired_auth: DesiredAuth) -> Self {
        ResolverRead(ResolverWrap::new(
            default,
            desired_auth,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0),
            PublisherPriority::Normal,
            None,
            RAWFROMREADPOOL.clone(),
            FROMREADPOOL.clone(),
            TOREADPOOL.clone(),
        ))
    }

    /// Send the specified messages to the resolver and return answers in send order.
    pub async fn send(
        &self,
        batch: &GPooled<Vec<ToRead>>,
    ) -> Result<(GPooled<PublisherTable>, GPooled<Vec<FromRead>>)> {
        self.0.send(batch).await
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
            let path = t.path().map(|p| &**p).unwrap_or("");
            match r {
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
        }));
        Ok((publishers, out))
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
            // CR claude for claude: [bug/low] Includes referrals whose ttl has passed,
            // which are only dropped when something under them is asked for, so a child
            // cluster that was removed can stay in list and table. Read, not tested. Fix:
            // skip the expired ones here, in list_matching and in table. (rv-client-12)
            for p in (self.0).0.lock().router.cached.keys() {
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
        let mut pending: LPooled<Vec<Option<Arc<Referral>>>> = LPooled::take();
        pending.push(None);
        // CR claude for claude: [bug/medium] Two referrals to one cluster are equal here
        // only if they list the same members in the same order with the same auth, so
        // list_matching asks our own cluster twice and returns its paths twice. Test:
        // list_matching_names_each_path_once. Fix (tried): same_cluster. In 0.32.0.
        // (rv-client-10)
        let mut done: LPooled<AHashSet<Arc<Referral>>> = LPooled::take();
        let mut referral_cycles = 0;
        while pending.len() > 0 {
            let mut waiters = Vec::new();
            {
                let mut inner = self.0.0.lock();
                let default = inner.refresh_default();
                for referral in pending.drain(..) {
                    let referral = referral.unwrap_or_else(|| default.clone());
                    if !done.contains(&referral) {
                        done.insert(referral.clone());
                        let referral = inner.router.add_referral(referral);
                        let mut to = TOREADPOOL.take();
                        to.push((0, message.clone()));
                        waiters.push(inner.send_to_server(
                            deadline,
                            &default,
                            Some(referral),
                            to,
                        ));
                    }
                }
            }
            for r in future::join_all(waiters).await {
                let (_, mut r) = match r {
                    Err(_) => return Err(ResolverError::Unreachable.err()),
                    Ok(r) => r.map_err(Error::from)?,
                };
                for (_, reply) in r.drain(..) {
                    let mut referrals = process_reply(reply)?;
                    for r in referrals.drain(..) {
                        pending.push(Some(Arc::new(r.into())));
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
        let m = ToRead::ListMatching(globset.clone());
        self.send_and_aggregate(m, |reply| match reply {
            FromRead::ListMatching(mut lm) => {
                results.extend(lm.matched.drain(..));
                Ok(lm.referrals)
            }
            m => bail!("unexpected list_matching response {:?}", m),
        })
        .await?;
        if !globset.published_only() {
            let mut refs = PATHPOOL.take();
            for p in (self.0).0.lock().router.cached.keys() {
                if globset.is_match(p) {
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
                    for p in (self.0).0.lock().router.cached.keys() {
                        if Path::is_immediate_parent(&path, p) {
                            if let Some(part) = Path::dirnames(p).skip(skip).next() {
                                let part = Path::from(ArcStr::from(part));
                                if let Err(i) = table.rows.binary_search(&part) {
                                    table.rows.insert(i, Path::from(part));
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
    inner: ResolverWrap<WriteClient, (u64, ToWrite), FromWrite>,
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
                    if !tls.identities.contains_key(id) {
                        // CR claude for claude: [bug/medium] No spelling of
                        // DesiredAuth::Tls { identity: Some(..) } works for publishing.
                        // Identities are stored reversed, so example.com fails here;
                        // com.example. passes here and publisher/server.rs reverses it
                        // again, so every subscriber's handshake fails. Test:
                        // a_publisher_may_name_its_tls_identity. Fix: turn the name into
                        // an identity once, exactly, in one place. In 0.32.0.
                        // (rv-chan-09)
                        bail!("specified identity is invalid")
                    }
                }
            },
        }
        let (events_tx, events_rx) = mpsc::unbounded();
        let inner = ResolverWrap::new(
            default,
            desired_auth,
            writer_addr,
            priority,
            Some(events_tx),
            RAWFROMWRITEPOOL.clone(),
            FROMWRITEPOOL.clone(),
            TOWRITEPOOL.clone(),
        );
        inner.0.lock().rerouter = Some(Rerouter(Arc::downgrade(&inner.0)));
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
        let pending = self.inner.prepare_write_batch(batch);
        let (_, r) = self.inner.send_indexed(pending).await?;
        Ok(r)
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
        let seq = {
            let mut inner = self.inner.0.lock();
            inner.next_seq += 1;
            inner.desired.clear();
            inner.clear_all_hop_errors();
            inner.next_seq
        };
        for m in self.inner.send_everywhere((seq, ToWrite::Clear)).await?.drain(..) {
            match m {
                FromWrite::Unpublished => (),
                m => bail!("unexpected response to clear command {:?}", m),
            }
        }
        Ok(())
    }

    pub(crate) fn secrets(&self) -> Arc<RwLock<AHashMap<SocketAddr, u128>>> {
        self.inner.secrets()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::{DefaultAuthMech, file},
        protocol::resolver::Auth,
        resolver_client::write_client::{PubKey, PubKind},
    };

    fn test_config(addr: SocketAddr) -> Config {
        let cfg = file::ConfigBuilder::default()
            .addrs(vec![(addr, file::Auth::Anonymous)])
            .default_auth(DefaultAuthMech::Anonymous)
            .build()
            .unwrap();
        Config::from_file(cfg).unwrap()
    }

    fn test_referral(path: &str, port: u16) -> Referral {
        Referral {
            path: Path::from(path.to_string()),
            ttl: Some(60),
            addrs: GPooled::orphan(vec![(
                SocketAddr::from(([127, 0, 0, 1], port)),
                Auth::Anonymous,
            )]),
        }
    }

    #[tokio::test]
    async fn reroute_ignores_stale_unpublished_self_and_over_hop_entries() {
        let source_addr = SocketAddr::from(([127, 0, 0, 1], 19001));
        let w = ResolverWrite::new(
            test_config(source_addr),
            DesiredAuth::Anonymous,
            SocketAddr::from(([127, 0, 0, 1], 1)),
            PublisherPriority::Normal,
        )
        .unwrap();
        let mut events = w.events().unwrap();
        let rerouter = w.inner.0.lock().rerouter.clone().unwrap();
        let source = test_referral("/", 19001);
        let target = test_referral("/other", 19002);

        let p_gone = Path::from("/other/gone");
        let p_stale = Path::from("/other/stale");
        let p_self = Path::from("/other/self");
        let p_hops = Path::from("/other/hops");
        {
            let mut inner = w.inner.0.lock();
            inner.desired.insert(PubKey { path: p_stale.clone(), kind: PubKind::Val }, 2);
            inner.desired.insert(PubKey { path: p_self.clone(), kind: PubKind::Val }, 3);
            inner.desired.insert(PubKey { path: p_hops.clone(), kind: PubKind::Val }, 4);
        }

        let mut entries: LPooled<Vec<(PubKey, u64, ToWrite, Referral)>> = LPooled::take();
        // unpublished: absent from desired
        entries.push((
            PubKey { path: p_gone.clone(), kind: PubKind::Val },
            1,
            ToWrite::Publish(p_gone),
            target.clone(),
        ));
        // stale seq: desired is at seq 2, entry is at seq 1
        entries.push((
            PubKey { path: p_stale.clone(), kind: PubKind::Val },
            1,
            ToWrite::Publish(p_stale),
            target.clone(),
        ));
        // self-referral: target shares member with source
        entries.push((
            PubKey { path: p_self.clone(), kind: PubKind::Val },
            3,
            ToWrite::Publish(p_self),
            source.clone(),
        ));
        rerouter.reroute(&source, &mut entries, 1);
        {
            let inner = w.inner.0.lock();
            assert!(
                inner.default_con.is_none() && inner.referred.is_empty(),
                "stale, unpublished, and self-referred entries must not open any cluster"
            );
        }

        // over MAX_REFERRALS hops
        let mut over: LPooled<Vec<(PubKey, u64, ToWrite, Referral)>> = LPooled::take();
        over.push((
            PubKey { path: p_hops.clone(), kind: PubKind::Val },
            4,
            ToWrite::Publish(p_hops.clone()),
            target,
        ));
        rerouter.reroute(&source, &mut over, MAX_REFERRALS + 1);
        {
            let inner = w.inner.0.lock();
            assert!(
                inner.default_con.is_none() && inner.referred.is_empty(),
                "entries past MAX_REFERRALS must be dropped"
            );
        }
        let evs = events.try_recv().expect("hop limit must report a WriteEvent");
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].path, p_hops);
        assert!(evs[0].errors.contains(PublishError::ResolverError));
        assert!(evs[0].errors.contains(PublishError::NotPublished));
    }
}
