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
    RAWTOWRITEPOOL, RESOLVEDPOOL, ResponseChan, TOREADPOOL,
};
use compact_str::format_compact;
use enumflags2::{BitFlags, bitflags};
use futures::{channel::mpsc::UnboundedReceiver, future};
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
    task::Poll,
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
    #[allow(dead_code)]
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
                let (mut p, mut r) = match res {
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
            for p in self.0.lock().router.cached.keys() {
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
                let mut inner = self.0.lock();
                let default = inner.refresh_default();
                for item in pending.drain(..) {
                    let (from_default, referral) = match item {
                        None => (true, default.clone()),
                        Some((fd, r)) => (fd, r),
                    };
                    if !done.contains(&referral) {
                        done.insert(referral.clone());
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
            }
            for (is_default, fut) in waiters {
                let (_, mut r) = match fut.await {
                    Err(_) => return Err(ResolverError::Unreachable.err()),
                    Ok(r) => r.map_err(Error::from)?,
                };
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
            for p in self.0.lock().router.cached.keys() {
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
                    for p in self.0.lock().router.cached.keys() {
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
                    if !tls.identities.contains_key(id) {
                        // CR claude for claude: [bug/medium] No spelling of
                        // DesiredAuth::Tls { identity: Some(..) } works for publishing.
                        // Identities are stored reversed, so example.com fails here;
                        // com.example. passes here and publisher/server.rs reverses it
                        // again, so every subscriber's handshake fails. Test:
                        // a_publisher_may_name_its_tls_identity. Fix: turn the name into
                        // an identity once, exactly, in one place. In 0.32.0.
                        // (rv-chan-09)
                        // 2026-12-28 gemini: Eric approved (2026-12-28):
                        // DesiredAuth::Tls { identity: Some(..) } takes the forward
                        // config key as written in client.json (e.g. 'example.com'),
                        // normalized/reversed in one lookup helper across
                        // ResolverWrite::new, write_client/driver.rs, and
                        // CachedAcceptor::load (exact key lookup for explicit identity).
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
