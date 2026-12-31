mod driver;
mod member;
mod refused;
mod routing;
#[cfg(test)]
mod sim;
#[cfg(test)]
mod tests;
mod wave;

pub(crate) use driver::WriteClient;

use super::{
    MAX_REFERRALS, ResolverError, Router,
    common::{
        FROMWRITEPOOL, RAWFROMWRITEPOOL, RAWTOWRITEPOOL, TOWRITEPOOL, addrs_changed,
    },
};
use crate::{
    path::Path,
    protocol::resolver::{Auth, FromWrite, Referral, ToWrite},
    publisher::{PublishError, PublishErrors},
};
use ahash::{AHashMap, AHashSet, AHasher};
use anyhow::{Error, Result};
use arcstr::{ArcStr, literal};
use compact_str::format_compact;
use futures::channel::oneshot;
use indexmap::IndexMap;
use log::{debug, info, warn};
use netidx_netproto::resolver::PublisherPriority;
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
use refused::RefusedRetry;
use smallvec::SmallVec;
use std::{
    cmp::max,
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt::Debug,
    hash::BuildHasherDefault,
    iter, mem,
    net::SocketAddr,
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::time::Instant;

const TTL: u64 = 120;
const DEFAULT_MAX_QUEUE: usize = 100;

#[cfg(test)]
const RETRY_DELAY: Duration = Duration::from_secs(1);
#[cfg(not(test))]
const RETRY_DELAY: Duration = Duration::from_secs(2);

#[cfg(test)]
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(4);
#[cfg(not(test))]
const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(60);

atomic_id!(ConId);
atomic_id!(GroupId);
atomic_id!(ReqId);
atomic_id!(WaveId);

/// How many events go in one batch, and equally the pool's bound: a batch that
/// grows past it is dropped instead of cached, so the two must agree.
const EVENT_CHUNK: usize = 10_000;

/// Maximum concurrent reclaim probe waves with a pending request to any one member,
/// keeping the member's 100-slot batch queue open for live publishes.
const MAX_ACTIVE_RECLAIM_PROBES: usize = 32;

/// Maximum reaped servers whose last-known referrals are retained for cut-off routing.
const LAST_REFERRALS_CAP: usize = 256;

/// Non-root path prefixes of `path` from most specific to least specific.
/// For `"/a/b/c"`, yields `"/a/b/c"`, `"/a/b"`, `"/a"`. For `"/"`, yields nothing.
fn path_ancestors(path: &str) -> impl Iterator<Item = &str> {
    iter::successors((path != "/").then_some(path), |p| Path::dirname(*p))
}

#[derive(Clone, Debug)]
struct RefEntry {
    target: MemberSet,
    exp: Option<Instant>,
    stale: bool,
}

/// Referrals reported by one member since its last (re)connect, ordered by path.
/// A `"/"` entry is a parent referral and applies only to paths outside `mount`.
#[derive(Default, Clone)]
struct MemberReferrals {
    children: BTreeMap<Path, RefEntry>,
    parent: Option<RefEntry>,
}

impl MemberReferrals {
    fn is_empty(&self) -> bool {
        self.children.is_empty() && self.parent.is_none()
    }

    fn clear(&mut self) {
        self.children.clear();
        self.parent = None;
    }

    fn clear_incompatible_for_mount(&mut self, mount: &Path, mount_changed: bool) {
        if &**mount == "/" || mount_changed {
            self.parent = None;
        }
        if &**mount != "/" {
            self.children.retain(|p, _| Path::is_parent(mount, p) && *p != *mount);
        }
    }

    fn mark_all_stale(&mut self) {
        if let Some(e) = &mut self.parent {
            e.stale = true;
            e.exp = None;
        }
        for e in self.children.values_mut() {
            e.stale = true;
            e.exp = None;
        }
    }

    fn clear_all_stale(&mut self) {
        if self.parent.as_ref().is_some_and(|e| e.stale) {
            self.parent = None;
        }
        self.children.retain(|_, e| !e.stale);
    }

    fn insert(
        &mut self,
        prefix: Path,
        target: MemberSet,
        exp: Option<Instant>,
    ) -> Option<MemberSet> {
        let entry = RefEntry { target, exp, stale: false };
        if &*prefix == "/" {
            self.children.retain(|_, e| !e.stale);
            self.parent.replace(entry).map(|e| e.target)
        } else {
            self.children
                .retain(|p, e| !e.stale || *p == prefix || !Path::is_parent(&prefix, p));
            self.children.insert(prefix, entry).map(|e| e.target)
        }
    }

    fn insert_stale_if_absent(&mut self, prefix: Path, target: MemberSet) {
        let entry = RefEntry { target, exp: None, stale: true };
        if &*prefix == "/" {
            if self.parent.is_none() {
                self.parent = Some(entry);
            }
        } else {
            self.children.entry(prefix).or_insert(entry);
        }
    }

    fn remove_if_stale(&mut self, prefix: &Path) -> bool {
        if &**prefix == "/" {
            if self.parent.as_ref().is_some_and(|e| e.stale) {
                self.parent = None;
                return true;
            }
            false
        } else if self.children.get(prefix).is_some_and(|e| e.stale) {
            self.children.remove(prefix);
            true
        } else {
            false
        }
    }

    fn has_stale(&self, prefix: &Path) -> bool {
        if &**prefix == "/" {
            self.parent.as_ref().is_some_and(|e| e.stale)
        } else {
            self.children.get(prefix).is_some_and(|e| e.stale)
        }
    }

    fn lookup_inner<const CONFIRMED_ONLY: bool>(
        &self,
        now: Option<Instant>,
        mount: &Path,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        if !self.children.is_empty() {
            for anc in path_ancestors(path) {
                if let Some((k, e)) = self.children.get_key_value(anc)
                    && (!CONFIRMED_ONLY || !e.stale)
                    && now.is_none_or(|now| e.exp.is_none_or(|t| t > now))
                {
                    return Some((&**k, &e.target));
                }
            }
        }
        if let Some(e) = &self.parent
            && (!CONFIRMED_ONLY || !e.stale)
            && now.is_none_or(|now| e.exp.is_none_or(|t| t > now))
            && (&**mount == "/" || !Path::is_parent(mount, path))
        {
            return Some(("/", &e.target));
        }
        None
    }

    fn lookup(
        &self,
        now: Instant,
        mount: &Path,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        self.lookup_inner::<false>(Some(now), mount, path)
    }

    fn lookup_any(&self, mount: &Path, path: &Path) -> Option<(&str, &MemberSet)> {
        self.lookup_inner::<false>(None, mount, path)
    }

    fn lookup_confirmed(
        &self,
        now: Instant,
        mount: &Path,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        self.lookup_inner::<true>(Some(now), mount, path)
    }

    fn matches_exact_confirmed(
        &self,
        now: Instant,
        prefix: &Path,
        target: &MemberSet,
    ) -> bool {
        if &**prefix == "/" {
            self.parent.as_ref().is_some_and(|e| {
                !e.stale && e.target == *target && e.exp.is_none_or(|t| t > now)
            })
        } else {
            self.children.get(prefix).is_some_and(|e| {
                !e.stale && e.target == *target && e.exp.is_none_or(|t| t > now)
            })
        }
    }

    fn clear_path_inner<const STALE_ONLY: bool>(
        &mut self,
        mount: &Path,
        path: &Path,
        cleared: &mut LPooled<Vec<Path>>,
    ) {
        if !self.children.is_empty() {
            let mut to_rm: LPooled<Vec<Path>> = LPooled::take();
            for anc in path_ancestors(path) {
                if let Some((k, e)) = self.children.get_key_value(anc)
                    && (!STALE_ONLY || e.stale)
                {
                    to_rm.push(k.clone());
                }
            }
            for k in to_rm.drain(..) {
                self.children.remove(&k);
                if !cleared.contains(&k) {
                    cleared.push(k);
                }
            }
        }
        if self.parent.as_ref().is_some_and(|e| !STALE_ONLY || e.stale)
            && (&**mount == "/" || !Path::is_parent(mount, path))
        {
            self.parent = None;
            let root = Path::from(literal!("/"));
            if !cleared.contains(&root) {
                cleared.push(root);
            }
        }
    }

    fn clear_for_path(
        &mut self,
        mount: &Path,
        path: &Path,
        cleared: &mut LPooled<Vec<Path>>,
    ) {
        self.clear_path_inner::<false>(mount, path, cleared);
    }

    fn clear_stale_for_path(
        &mut self,
        mount: &Path,
        path: &Path,
        cleared: &mut LPooled<Vec<Path>>,
    ) {
        self.clear_path_inner::<true>(mount, path, cleared);
    }

    fn next_expiry(&self) -> Option<Instant> {
        let parent_exp = self.parent.as_ref().and_then(|e| e.exp);
        let child_exp = self.children.values().filter_map(|e| e.exp).min();
        match (parent_exp, child_exp) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn mark_expired_stale(
        &mut self,
        now: Instant,
        out: &mut LPooled<Vec<(Path, MemberSet)>>,
    ) {
        if let Some(e) = &mut self.parent
            && e.exp.is_some_and(|t| t <= now)
        {
            e.stale = true;
            e.exp = None;
            out.push((Path::from(literal!("/")), e.target.clone()));
        }
        for (p, e) in self.children.iter_mut() {
            if e.exp.is_some_and(|t| t <= now) {
                e.stale = true;
                e.exp = None;
                out.push((p.clone(), e.target.clone()));
            }
        }
    }

    fn stale_prefixes(&self, out: &mut LPooled<Vec<Path>>) {
        if self.parent.as_ref().is_some_and(|e| e.stale) {
            let root = Path::from(literal!("/"));
            if !out.contains(&root) {
                out.push(root);
            }
        }
        for (p, e) in self.children.iter() {
            if e.stale && !out.contains(p) {
                out.push(p.clone());
            }
        }
    }

    fn live_entries(&self, now: Instant) -> impl Iterator<Item = (Path, &MemberSet)> {
        let parent = self
            .parent
            .as_ref()
            .filter(|e| e.exp.is_none_or(|t| t > now))
            .map(|e| (Path::from(literal!("/")), &e.target));
        let children = self
            .children
            .iter()
            .filter(move |(_, e)| e.exp.is_none_or(|t| t > now))
            .map(|(p, e)| (p.clone(), &e.target));
        parent.into_iter().chain(children)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum PubKind {
    Val,
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct PubKey {
    pub(super) path: Path,
    pub(super) kind: PubKind,
}

impl PubKey {
    pub(super) fn from_write(msg: &ToWrite) -> Option<Self> {
        match msg {
            ToWrite::Publish(p)
            | ToWrite::PublishWithFlags(p, _)
            | ToWrite::Unpublish(p) => Some(Self { path: p.clone(), kind: PubKind::Val }),
            ToWrite::PublishDefault(p)
            | ToWrite::PublishDefaultWithFlags(p, _)
            | ToWrite::UnpublishDefault(p) => {
                Some(Self { path: p.clone(), kind: PubKind::Default })
            }
            ToWrite::Clear | ToWrite::Heartbeat => None,
        }
    }

    pub(super) fn is_publish(msg: &ToWrite) -> bool {
        matches!(
            msg,
            ToWrite::Publish(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishDefaultWithFlags(_, _)
        )
    }

    fn is_unpublish(msg: &ToWrite) -> bool {
        matches!(msg, ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_))
    }

    fn unpublish_msg(&self) -> ToWrite {
        match self.kind {
            PubKind::Val => ToWrite::Unpublish(self.path.clone()),
            PubKind::Default => ToWrite::UnpublishDefault(self.path.clone()),
        }
    }
}

fn write_path(msg: &ToWrite) -> Option<&Path> {
    match msg {
        ToWrite::Clear | ToWrite::Heartbeat => None,
        ToWrite::Publish(p)
        | ToWrite::Unpublish(p)
        | ToWrite::UnpublishDefault(p)
        | ToWrite::PublishDefault(p)
        | ToWrite::PublishWithFlags(p, _)
        | ToWrite::PublishDefaultWithFlags(p, _) => Some(p),
    }
}

pub(super) static WRITE_EVENTS: LazyLock<Pool<Vec<WriteEvent>>> =
    LazyLock::new(|| Pool::new(64, EVENT_CHUNK));
static REFERRED: LazyLock<Pool<Vec<(PubKey, u64, Referral)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));
pub(super) static REPUBLISH_REPLIES: LazyLock<Pool<Vec<(PubKey, u64, FromWrite)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));
pub(super) static REPUBLISH_ENTRIES: LazyLock<Pool<Vec<(PubKey, u64, ToWrite)>>> =
    LazyLock::new(|| Pool::new(16, 65536));

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct MemberSet(Arc<[SocketAddr]>);

impl MemberSet {
    fn from_referral(r: &Referral) -> Self {
        let mut addrs: LPooled<Vec<SocketAddr>> =
            r.addrs.iter().map(|(addr, _)| *addr).collect();
        addrs.sort_unstable();
        addrs.dedup();
        MemberSet(Arc::from_iter(addrs.drain(..)))
    }

    fn from_slice(members: &[SocketAddr]) -> Self {
        let mut addrs: LPooled<Vec<SocketAddr>> = members.iter().copied().collect();
        addrs.sort_unstable();
        addrs.dedup();
        MemberSet(Arc::from_iter(addrs.drain(..)))
    }

    fn without_addrs(&self, excluded: &[SocketAddr]) -> Self {
        let mut addrs: LPooled<Vec<SocketAddr>> =
            self.0.iter().filter(|a| !excluded.contains(a)).copied().collect();
        MemberSet(Arc::from_iter(addrs.drain(..)))
    }

    fn contains(&self, addr: &SocketAddr) -> bool {
        self.0.binary_search(addr).is_ok()
    }

    fn shares_member(&self, other: &MemberSet) -> bool {
        self.0.iter().any(|a| other.contains(a))
    }

    fn iter(&self) -> std::slice::Iter<'_, SocketAddr> {
        self.0.iter()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Target {
    Default,
    Cluster(MemberSet),
    Stranded,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum RetryJitter {
    Rng(u64),
    #[cfg(test)]
    Pinned(u64),
}

impl RetryJitter {
    fn next_secs(&mut self) -> u64 {
        match self {
            #[cfg(test)]
            Self::Pinned(secs) => *secs,
            Self::Rng(_) => 1 + self.next() % 11,
        }
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn next(&mut self) -> u64 {
        match self {
            #[cfg(test)]
            Self::Pinned(secs) => *secs,
            Self::Rng(state) => {
                *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = *state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^ (z >> 31)
            }
        }
    }
}

pub(super) enum Input {
    Default(Arc<Referral>),
    Send {
        req: ReqId,
        batch: GPooled<Vec<ToWrite>>,
    },
    Clear {
        req: ReqId,
    },
    Connected {
        con: ConId,
        ttl: u64,
        ttl_expired: bool,
        mount: Option<Path>,
    },
    Replies {
        con: ConId,
        op: WaveId,
        replies: GPooled<Vec<FromWrite>>,
    },
    RepublishReplies {
        con: ConId,
        op: WaveId,
        prefix_replies: GPooled<Vec<FromWrite>>,
        replies: GPooled<Vec<(PubKey, u64, FromWrite)>>,
        accepted: bool,
        complete: bool,
    },
    Lost {
        con: ConId,
        reason: PublishError,
    },
    Tick,
}

pub(super) enum Output {
    Open {
        con: ConId,
        addr: SocketAddr,
        auth: Auth,
    },
    Close {
        con: ConId,
    },
    Send {
        con: ConId,
        op: WaveId,
        batch: Arc<GPooled<Vec<(u64, ToWrite)>>>,
    },
    Republish {
        con: ConId,
        op: WaveId,
        prefix: GPooled<Vec<ToWrite>>,
        entries: GPooled<Vec<(PubKey, u64, ToWrite)>>,
    },
    FinishSend {
        req: ReqId,
        result: Result<GPooled<Vec<FromWrite>>>,
    },
    FinishClear {
        req: ReqId,
        result: Result<()>,
    },
    Report(GPooled<Vec<WriteEvent>>),
}

enum ConCmd {
    Send {
        op: WaveId,
        batch: Arc<GPooled<Vec<(u64, ToWrite)>>>,
    },
    Republish {
        op: WaveId,
        prefix: GPooled<Vec<ToWrite>>,
        entries: GPooled<Vec<(PubKey, u64, ToWrite)>>,
    },
}

enum Command {
    Send {
        batch: GPooled<Vec<ToWrite>>,
        reply: oneshot::Sender<Result<GPooled<Vec<FromWrite>>>>,
    },
    Clear {
        reply: oneshot::Sender<Result<()>>,
    },
}

/// A change in what the cluster is doing with a path. What is true of every
/// path is expanded here, one event per path.
#[derive(Debug, Clone)]
pub(crate) struct WriteEvent {
    pub(crate) path: Path,
    pub(crate) errors: PublishErrors,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unavailable {
    Pending,
    Failed(PublishError),
}

/// Classify what a resolver said about a path it would not publish.
///
/// `FromWrite::Error` is free form text, so anything unrecognised collapses to
/// `ResolverError`. Log the text first or it is lost.
fn refusal(addr: SocketAddr, path: &Path, reply: &FromWrite) -> Option<PublishError> {
    match reply {
        FromWrite::Published | FromWrite::Referral(_) => None,
        FromWrite::Denied => Some(PublishError::Denied),
        FromWrite::Error(e) if &**e == "absolute paths required" => {
            Some(PublishError::InvalidPath)
        }
        FromWrite::Error(e) => {
            warn!("resolver {addr:?} refused {path}: {e}");
            Some(PublishError::ResolverError)
        }
        FromWrite::Unpublished => {
            warn!("resolver {addr:?} answered publish {path} with unpublished");
            Some(PublishError::ResolverError)
        }
    }
}

const HB: Duration = Duration::from_secs(TTL / 2);
const LINGER: Duration = Duration::from_secs(TTL / 10);

type PublishedMap = IndexMap<PubKey, (u64, ToWrite), BuildHasherDefault<AHasher>>;
type RefusedMap = IndexMap<PubKey, PublishError, BuildHasherDefault<AHasher>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnState {
    Idle,
    Opening(ConId),
    Republishing { con: ConId, op: WaveId, ttl: u64, n_prefix: usize, sent_clear: bool },
    Ready(ConId),
}

impl ConnState {
    fn active_con(&self) -> Option<ConId> {
        match *self {
            Self::Idle => None,
            Self::Opening(con) | Self::Republishing { con, .. } | Self::Ready(con) => {
                Some(con)
            }
        }
    }
}

struct QueuedOp {
    op: WaveId,
    is_wave: bool,
    report_referred: bool,
    record_outcomes: bool,
    batch: Arc<GPooled<Vec<(u64, ToWrite)>>>,
}

enum InFlightOp {
    Batch(QueuedOp),
    Heartbeat { op: WaveId },
}

const SENT_KEYS_EXACT_CAP: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum SentKeys {
    Empty,
    Exact(BTreeSet<PubKey>),
    Many,
}

impl SentKeys {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    fn may_contain(&self, key: &PubKey) -> bool {
        match self {
            Self::Empty => false,
            Self::Exact(s) => s.contains(key),
            Self::Many => true,
        }
    }

    fn insert(&mut self, key: PubKey) {
        match self {
            Self::Empty => {
                let mut s = BTreeSet::new();
                s.insert(key);
                *self = Self::Exact(s);
            }
            Self::Exact(s) => {
                s.insert(key);
                if s.len() > SENT_KEYS_EXACT_CAP {
                    *self = Self::Many;
                }
            }
            Self::Many => (),
        }
    }

    fn remove(&mut self, key: &PubKey) {
        if let Self::Exact(s) = self {
            s.remove(key);
            if s.is_empty() {
                *self = Self::Empty;
            }
        }
    }

    fn clear(&mut self) {
        *self = Self::Empty;
    }

    fn merge(&mut self, other: Self) {
        match (&mut *self, other) {
            (_, Self::Empty) | (Self::Many, _) => (),
            (Self::Empty, o) => *self = o,
            (_, Self::Many) => *self = Self::Many,
            (Self::Exact(a), Self::Exact(b)) => {
                a.extend(b);
                if a.len() > SENT_KEYS_EXACT_CAP {
                    *self = Self::Many;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum PendingCleanup {
    None,
    Deferred(Instant),
    Since(Instant),
}

struct MemberCon {
    auth: Auth,
    mount: Option<Path>,
    groups: Vec<GroupId>,
    holding: PublishedMap,
    state: ConnState,
    /// A `Clear` that failed to reach *this* member, to retry on reconnect.
    pending_clear: bool,
    /// Unpublishes that failed to reach *this* member. They are already gone
    /// from `published`, so nothing else would ever remove them there.
    pending_unpublish: BTreeMap<PubKey, ToWrite>,
    degraded: bool,
    active: bool,
    hb_interval: Duration,
    linger_interval: Duration,
    heartbeat_at: Instant,
    disconnect_at: Option<Instant>,
    retry_attempts: u8,
    retry_at: Option<Instant>,
    lagged: bool,
    queued: VecDeque<QueuedOp>,
    in_flight_op: Option<InFlightOp>,
    unavailable: Option<Unavailable>,
    reconnecting: bool,
    refused: RefusedMap,
    refused_retry: RefusedRetry,
    referred: MemberReferrals,
    in_flight: usize,
    sent_keys: SentKeys,
    repub_sent_keys: SentKeys,
    repub_unpub_keys: Vec<PubKey>,
    pending_cleanup: PendingCleanup,
}

impl MemberCon {
    fn has_possible_publish(&self) -> bool {
        !self.sent_keys.is_empty() || !self.repub_sent_keys.is_empty()
    }

    fn pending_cleanup_since(&self) -> Option<Instant> {
        match self.pending_cleanup {
            PendingCleanup::Since(t) => Some(t),
            PendingCleanup::None | PendingCleanup::Deferred(_) => None,
        }
    }

    fn arm_cleanup(&mut self, now: Instant, pub_empty: bool) {
        if !self.has_possible_publish() {
            return;
        }
        let since = match self.pending_cleanup {
            PendingCleanup::None => now,
            PendingCleanup::Deferred(t) | PendingCleanup::Since(t) => t,
        };
        self.pending_cleanup = if pub_empty {
            PendingCleanup::Since(since)
        } else {
            PendingCleanup::Deferred(since)
        };
    }

    fn refresh_cleanup(&mut self, now: Instant) {
        match &mut self.pending_cleanup {
            PendingCleanup::None => (),
            PendingCleanup::Deferred(t) | PendingCleanup::Since(t) => *t = now,
        }
    }

    fn mark_pending_clear(&mut self, now: Instant, pub_empty: bool) {
        if self.has_possible_publish() {
            self.pending_clear = true;
            self.pending_unpublish.clear();
            self.arm_cleanup(now, pub_empty);
        }
    }

    /// How long the resolver keeps our paths after it last hears from us.
    /// The server expires publishers on a two-phase activity clock, so paths can
    /// survive up to two full `writer_ttl` intervals (`4 * hb_interval`).
    fn ttl(&self) -> Duration {
        self.hb_interval * 4
    }

    fn may_have_key(&self, key: &PubKey) -> bool {
        self.sent_keys.may_contain(key) || self.repub_sent_keys.may_contain(key)
    }

    fn next_timer(&self) -> Option<Instant> {
        if matches!(self.state, ConnState::Opening(_) | ConnState::Republishing { .. })
            || self.in_flight_op.is_some()
        {
            return None;
        }
        let disc = if matches!(self.state, ConnState::Ready(_)) {
            self.disconnect_at
        } else {
            None
        };
        let retry =
            if matches!(self.state, ConnState::Idle) { self.retry_at } else { None };
        [Some(self.heartbeat_at), disc, retry].into_iter().flatten().min()
    }
}

struct TargetGroup {
    id: GroupId,
    target: Target,
    published: PublishedMap,
    /// Common path ancestor of keys inserted into `published` since it was last empty,
    /// or `None` when unknown/root (meaning every prefix may match).
    path_lcp: Option<Path>,
    retry_at: Option<Instant>,
    retry_backoff: Duration,
}

impl TargetGroup {
    fn insert_published(&mut self, key: PubKey, val: (u64, ToWrite)) {
        if self.published.is_empty() {
            self.path_lcp = Path::is_absolute(&*key.path).then(|| key.path.clone());
        } else if let Some(lcp) = &self.path_lcp
            && !Path::is_parent(lcp, &key.path)
        {
            let next = path_ancestors(lcp)
                .find(|anc| Path::is_parent(anc, &key.path))
                .map(|anc| Path::from(ArcStr::from(anc)));
            self.path_lcp = next;
        }
        self.published.insert(key, val);
    }

    fn remove_published(&mut self, key: &PubKey) -> Option<(u64, ToWrite)> {
        let removed = self.published.swap_remove(key);
        if self.published.is_empty() {
            self.path_lcp = None;
        }
        removed
    }

    fn clear_published(&mut self) {
        self.published.clear();
        self.path_lcp = None;
    }

    fn may_match_prefix(&self, prefix: &Path) -> bool {
        if &**prefix == "/" {
            return true;
        }
        match &self.path_lcp {
            None => true,
            Some(lcp) => Path::is_parent(prefix, lcp) || Path::is_parent(lcp, prefix),
        }
    }

    fn clear_retry(&mut self) {
        self.retry_at = None;
        self.retry_backoff = RETRY_DELAY;
    }

    fn schedule_retry(&mut self, now: Instant) {
        let delay = self.retry_backoff;
        self.retry_backoff = (delay * 2).min(MAX_RETRY_BACKOFF);
        self.retry_at = Some(now + delay);
    }
}

#[derive(Clone, Copy)]
struct DesiredMeta {
    group: GroupId,
    hop_gen: u64,
}

struct ClientReq {
    finished: GPooled<Vec<(usize, FromWrite)>>,
    remaining: usize,
    first_err: Option<Error>,
    /// the index and sequence number of each failed publish of a key
    failed_pubs: LPooled<AHashMap<PubKey, SmallVec<[(usize, u64); 1]>>>,
    has_non_pub_err: bool,
}

impl ClientReq {
    /// `key` was accepted as it was at `seq`.
    fn settle_failed(&mut self, key: &PubKey, seq: u64) {
        let Some(failed) = self.failed_pubs.get_mut(key) else { return };
        failed.retain(|&mut (idx, s)| {
            if s <= seq {
                self.finished.push((idx, FromWrite::Published))
            }
            s > seq
        });
        if failed.is_empty() {
            self.failed_pubs.remove(key);
        }
        if self.failed_pubs.is_empty() && !self.has_non_pub_err {
            self.first_err = None;
        }
    }
}

struct ClearReq {
    remaining: usize,
    first_err: Option<Error>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ReqSlot {
    Send(ReqId, usize),
    Clear(ReqId),
}

struct ReclaimState {
    from_group: GroupId,
    prefix: Path,
    served: bool,
    replied_members: LPooled<Vec<SocketAddr>>,
    accepted_by: LPooled<Vec<SocketAddr>>,
    referred_to: LPooled<Vec<Arc<Referral>>>,
    changed_prefixes: LPooled<Vec<Path>>,
}

struct PendingReclaimProbe {
    from_group: GroupId,
    sample_key: PubKey,
    prefix: Path,
    probe_target: Target,
    trigger: Option<SocketAddr>,
}

struct WaveItem {
    req: Option<ReqSlot>,
    seq: u64,
    msg: ToWrite,
    key: Option<PubKey>,
    hop_gen: u64,
    settled_for_caller: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireState {
    Published { seq: u64, op: u64 },
    Rejected { op: u64 },
    Unpublished,
}

struct KeyFlight {
    active_waves: usize,
    last_counted_op: u64,
    wire: SmallVec<[(SocketAddr, WireState); 2]>,
    accepted: SmallVec<[(SocketAddr, u64); 2]>,
    waves: SmallVec<[(WaveId, usize); 2]>,
}

struct Wave {
    target: Target,
    hops: usize,
    wire_op: u64,
    excluded: LPooled<Vec<SocketAddr>>,
    items: LPooled<Vec<WaveItem>>,
    pending_members: LPooled<Vec<SocketAddr>>,
    reclaim: Option<ReclaimState>,
}

pub(super) struct Core {
    router: Router,
    default_ref: Arc<Referral>,
    default_set: MemberSet,
    known_auth: AHashMap<SocketAddr, Auth>,
    retry_jitter: RetryJitter,
    max_queue: usize,
    next_seq: u64,
    next_hop_gen: u64,
    next_wire_op: u64,
    default_group: GroupId,
    stranded_group: GroupId,
    groups: AHashMap<GroupId, TargetGroup>,
    target_to_group: BTreeMap<Target, GroupId>,
    desired: AHashMap<PubKey, DesiredMeta>,
    /// Sparse make-before-break index: `addr ∈ migrating[key]` iff `key ∈ members[addr].holding`.
    migrating: AHashMap<PubKey, LPooled<Vec<SocketAddr>>>,
    /// Sparse per-key wire tracking while waves are in flight; empty in steady state.
    in_flight_keys: AHashMap<PubKey, KeyFlight>,
    /// Per-member count of `WireState::Published` entries in `in_flight_keys`.
    in_flight_wire_pubs: AHashMap<SocketAddr, usize>,
    members: BTreeMap<SocketAddr, MemberCon>,
    con_to_member: AHashMap<ConId, SocketAddr>,
    last_reported: AHashMap<Path, PublishErrors>,
    /// Prefixes each member has referred away (excluding `default_ref.path`).
    referred_by: BTreeMap<SocketAddr, LPooled<Vec<Path>>>,
    /// Last-known referrals of reaped servers, used only for `behind_cut_off` walks
    /// until the server connects again.
    last_referrals: BTreeMap<SocketAddr, (Option<Path>, MemberReferrals)>,
    /// Consecutive referral-driven moves per key without a non-referral reply; sparse.
    referral_hops: AHashMap<PubKey, u16>,
    send_reqs: AHashMap<ReqId, ClientReq>,
    /// Tracks a `ReqSlot::Send` cloned across a split wave (e.g. a sibling stays
    /// pending while another sibling's referral launches a hop wave): `(live_refs, settled)`.
    split_slots: AHashMap<(ReqId, usize), (usize, bool)>,
    clear_reqs: AHashMap<ReqId, ClearReq>,
    waves: AHashMap<WaveId, Wave>,
    pending_reclaim_probes: VecDeque<PendingReclaimProbe>,
    member_ops: AHashMap<WaveId, (SocketAddr, bool)>,
}

fn referral_same(a: &Referral, b: &Referral) -> bool {
    a.path == b.path && a.ttl == b.ttl && *a.addrs == *b.addrs
}

impl Core {
    pub(super) fn new(
        default_ref: Arc<Referral>,
        retry_jitter: RetryJitter,
        max_queue: usize,
    ) -> Self {
        let default_set = MemberSet::from_referral(&default_ref);
        let mut known_auth = AHashMap::default();
        for (addr, auth) in default_ref.addrs.iter() {
            known_auth.insert(*addr, auth.clone());
        }
        let mut router = Router::new();
        router.set_default(default_ref.clone());
        let default_group = GroupId::new();
        let stranded_group = GroupId::new();
        let mut groups = AHashMap::default();
        let mut target_to_group = BTreeMap::new();
        groups.insert(
            default_group,
            TargetGroup {
                id: default_group,
                target: Target::Default,
                published: PublishedMap::default(),
                path_lcp: None,
                retry_at: None,
                retry_backoff: RETRY_DELAY,
            },
        );
        target_to_group.insert(Target::Default, default_group);
        groups.insert(
            stranded_group,
            TargetGroup {
                id: stranded_group,
                target: Target::Stranded,
                published: PublishedMap::default(),
                path_lcp: None,
                retry_at: None,
                retry_backoff: RETRY_DELAY,
            },
        );
        target_to_group.insert(Target::Stranded, stranded_group);
        Self {
            router,
            default_ref,
            default_set,
            known_auth,
            retry_jitter,
            max_queue,
            next_seq: 0,
            next_hop_gen: 0,
            next_wire_op: 0,
            default_group,
            stranded_group,
            groups,
            target_to_group,
            desired: AHashMap::default(),
            migrating: AHashMap::default(),
            in_flight_keys: AHashMap::default(),
            in_flight_wire_pubs: AHashMap::default(),
            members: BTreeMap::new(),
            con_to_member: AHashMap::default(),
            last_reported: AHashMap::default(),
            referred_by: BTreeMap::new(),
            last_referrals: BTreeMap::new(),
            referral_hops: AHashMap::default(),
            send_reqs: AHashMap::default(),
            split_slots: AHashMap::default(),
            clear_reqs: AHashMap::default(),
            waves: AHashMap::default(),
            pending_reclaim_probes: VecDeque::new(),
            member_ops: AHashMap::default(),
        }
    }

    fn ordered_groups(&self) -> impl Iterator<Item = &TargetGroup> + '_ {
        self.target_to_group.values().map(|gid| &self.groups[gid])
    }

    fn target_members(&self, target: &Target) -> MemberSet {
        match target {
            Target::Default => self.default_set.clone(),
            Target::Cluster(set) => set.clone(),
            Target::Stranded => MemberSet(Arc::from([])),
        }
    }

    fn target_for_set(&self, set: MemberSet) -> Target {
        if set == self.default_set { Target::Default } else { Target::Cluster(set) }
    }

    fn target_for_referral(&self, r: &Referral) -> Target {
        self.target_for_set(MemberSet::from_referral(r))
    }

    fn group_contains(&self, gid: GroupId, addr: SocketAddr) -> bool {
        self.groups.get(&gid).is_some_and(|g| match &g.target {
            Target::Default => self.default_set.contains(&addr),
            Target::Cluster(set) => set.contains(&addr),
            Target::Stranded => false,
        })
    }

    fn desired_seq_msg(&self, key: &PubKey) -> Option<(GroupId, u64, u64, ToWrite)> {
        let meta = self.desired.get(key)?;
        let g = self.groups.get(&meta.group)?;
        let (seq, msg) = g.published.get(key)?;
        Some((meta.group, meta.hop_gen, *seq, msg.clone()))
    }

    fn desired_seq(&self, key: &PubKey) -> Option<u64> {
        let meta = self.desired.get(key)?;
        self.groups.get(&meta.group)?.published.get(key).map(|(seq, _)| *seq)
    }

    fn member_published_is_empty(&self, addr: SocketAddr) -> bool {
        let Some(con) = self.members.get(&addr) else { return true };
        con.holding.is_empty()
            && con
                .groups
                .iter()
                .all(|gid| self.groups.get(gid).is_none_or(|g| g.published.is_empty()))
    }

    fn collect_member_republish(
        &self,
        addr: SocketAddr,
    ) -> GPooled<Vec<(PubKey, u64, ToWrite)>> {
        let mut entries = REPUBLISH_ENTRIES.take();
        let Some(con) = self.members.get(&addr) else { return entries };
        for (key, (seq, msg)) in con.holding.iter() {
            entries.push((key.clone(), *seq, msg.clone()));
        }
        for gid in con.groups.iter() {
            if let Some(g) = self.groups.get(gid) {
                for (key, (seq, msg)) in g.published.iter() {
                    entries.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        entries
    }

    fn ensure_group(&mut self, target: Target) -> GroupId {
        if let Some(&gid) = self.target_to_group.get(&target) {
            return gid;
        }
        let gid = GroupId::new();
        let members = self.target_members(&target);
        for &addr in members.iter() {
            if let Some(con) = self.members.get_mut(&addr)
                && !con.groups.contains(&gid)
            {
                con.groups.push(gid);
            }
        }
        self.groups.insert(
            gid,
            TargetGroup {
                id: gid,
                target: target.clone(),
                published: PublishedMap::default(),
                path_lcp: None,
                retry_at: None,
                retry_backoff: RETRY_DELAY,
            },
        );
        self.target_to_group.insert(target, gid);
        gid
    }

    fn attach_group_to_member(&mut self, addr: SocketAddr, gid: GroupId) {
        if let Some(con) = self.members.get_mut(&addr)
            && !con.groups.contains(&gid)
        {
            con.groups.push(gid);
        }
    }

    fn detach_group_from_member(&mut self, addr: SocketAddr, gid: GroupId) {
        if let Some(con) = self.members.get_mut(&addr) {
            con.groups.retain(|g| *g != gid);
        }
    }

    pub(super) fn step(&mut self, now: Instant, input: Input, out: &mut Vec<Output>) {
        match input {
            Input::Default(new_ref) => self.handle_default_changed(now, new_ref, out),
            Input::Send { req, batch } => self.handle_send_cmd(now, req, batch, out),
            Input::Clear { req } => self.handle_clear_cmd(now, req, out),
            Input::Connected { con, ttl, ttl_expired, mount } => {
                self.handle_connected(now, con, ttl, ttl_expired, mount, out);
            }
            Input::Replies { con, op, replies } => {
                self.handle_replies(now, con, op, replies, out);
            }
            Input::RepublishReplies {
                con,
                op,
                prefix_replies,
                replies,
                accepted,
                complete,
            } => {
                self.handle_republish_replies(
                    now,
                    con,
                    op,
                    prefix_replies,
                    replies,
                    accepted,
                    complete,
                    out,
                );
            }
            Input::Lost { con, reason } => self.handle_lost(now, con, reason, out),
            Input::Tick => self.handle_wakeup_tick(now, out),
        }
    }
}
