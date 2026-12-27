mod driver;
mod member;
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
use parking_lot::RwLock;
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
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

/// Non-root path prefixes of `path` from most specific to least specific.
/// For `"/a/b/c"`, yields `"/a/b/c"`, `"/a/b"`, `"/a"`. For `"/"`, yields nothing.
fn path_ancestors(path: &str) -> impl Iterator<Item = &str> {
    iter::successors((path != "/").then_some(path), |p| Path::dirname(*p))
}

/// Referrals reported by one member since its last (re)connect, ordered by path.
/// A `"/"` entry is a parent referral and applies only to paths outside `default_path`.
#[derive(Default)]
struct MemberReferrals {
    children: BTreeMap<Path, (MemberSet, Option<Instant>)>,
    parent: Option<(MemberSet, Option<Instant>)>,
}

impl MemberReferrals {
    fn clear(&mut self) {
        self.children.clear();
        self.parent = None;
    }

    fn insert(
        &mut self,
        prefix: Path,
        target: MemberSet,
        exp: Option<Instant>,
    ) -> Option<MemberSet> {
        if &*prefix == "/" {
            self.parent.replace((target, exp)).map(|(s, _)| s)
        } else {
            self.children.insert(prefix, (target, exp)).map(|(s, _)| s)
        }
    }

    fn lookup(
        &self,
        now: Instant,
        mount: &Path,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        if !self.children.is_empty() {
            for anc in path_ancestors(path) {
                if let Some((k, (set, exp))) = self.children.get_key_value(anc)
                    && exp.is_none_or(|t| t > now)
                {
                    return Some((&**k, set));
                }
            }
        }
        if let Some((set, exp)) = &self.parent
            && exp.is_none_or(|t| t > now)
            && !Path::is_parent(mount, path)
        {
            return Some(("/", set));
        }
        None
    }

    fn matches_exact(&self, now: Instant, prefix: &Path, target: &MemberSet) -> bool {
        if &**prefix == "/" {
            self.parent
                .as_ref()
                .is_some_and(|(s, e)| s == target && e.is_none_or(|t| t > now))
        } else {
            self.children
                .get(prefix)
                .is_some_and(|(s, e)| s == target && e.is_none_or(|t| t > now))
        }
    }

    fn clear_for_path(&mut self, mount: &Path, path: &Path) {
        if !self.children.is_empty() {
            for anc in path_ancestors(path) {
                if self.children.contains_key(anc) {
                    self.children.remove(anc);
                }
            }
        }
        if self.parent.is_some() && !Path::is_parent(mount, path) {
            self.parent = None;
        }
    }

    fn next_expiry(&self) -> Option<Instant> {
        let parent_exp = self.parent.as_ref().and_then(|(_, e)| *e);
        let child_exp = self.children.values().filter_map(|(_, e)| *e).min();
        match (parent_exp, child_exp) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn take_expired(&mut self, now: Instant, out: &mut LPooled<Vec<(Path, MemberSet)>>) {
        if self.parent.as_ref().is_some_and(|(_, e)| e.is_some_and(|t| t <= now))
            && let Some((set, _)) = self.parent.take()
        {
            out.push((Path::from(literal!("/")), set));
        }
        if !self.children.is_empty() {
            let mut expired_keys: LPooled<Vec<Path>> = LPooled::take();
            for (p, (_, exp)) in self.children.iter() {
                if exp.is_some_and(|t| t <= now) {
                    expired_keys.push(p.clone());
                }
            }
            for p in expired_keys.drain(..) {
                if let Some((set, _)) = self.children.remove(&p) {
                    out.push((p, set));
                }
            }
        }
    }

    fn live_entries(&self, now: Instant) -> impl Iterator<Item = (Path, &MemberSet)> {
        let parent = self
            .parent
            .as_ref()
            .filter(|(_, e)| e.is_none_or(|t| t > now))
            .map(|(s, _)| (Path::from(literal!("/")), s));
        let children = self
            .children
            .iter()
            .filter(move |(_, (_, e))| e.is_none_or(|t| t > now))
            .map(|(p, (s, _))| (p.clone(), s));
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
            Self::Rng(state) => {
                *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = *state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^= z >> 31;
                1 + (z % 11)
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
        published: MemberPublishedHandle,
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
        published: MemberPublishedHandle,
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

/// Shared publish set for one target cluster.
/// `Core` is the only writer; connection tasks only read it.
pub(super) type Published = Arc<RwLock<PublishedMap>>;

/// Everything a single member connection must republish on reconnect:
/// the shared `Published` map(s) of its active `TargetGroup`(s) plus a sparse
/// `holding` map for paths currently in make-before-break migration.
#[derive(Default)]
pub(super) struct MemberPublished {
    pub(super) groups: Vec<Published>,
    pub(super) holding: PublishedMap,
}

pub(super) type MemberPublishedHandle = Arc<RwLock<MemberPublished>>;

fn member_published_is_empty(handle: &MemberPublishedHandle) -> bool {
    let mut groups: LPooled<Vec<Published>> = LPooled::take();
    {
        let mp = handle.read();
        if !mp.holding.is_empty() {
            return false;
        }
        groups.extend(mp.groups.iter().cloned());
    }
    groups.drain(..).all(|g| g.read().is_empty())
}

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

    fn insert_member_published(&mut self, handle: &MemberPublishedHandle) {
        if matches!(self, Self::Many) {
            return;
        }
        let mut groups: LPooled<Vec<Published>> = LPooled::take();
        let mut holding_keys: LPooled<Vec<PubKey>> = LPooled::take();
        {
            let mp = handle.read();
            if mp.holding.len() > SENT_KEYS_EXACT_CAP {
                *self = Self::Many;
                return;
            }
            holding_keys.extend(mp.holding.keys().cloned());
            groups.extend(mp.groups.iter().cloned());
        }
        for k in holding_keys.drain(..) {
            self.insert(k);
            if matches!(self, Self::Many) {
                return;
            }
        }
        for g in groups.drain(..) {
            let guard = g.read();
            if guard.len() > SENT_KEYS_EXACT_CAP {
                *self = Self::Many;
                return;
            }
            for k in guard.keys() {
                self.insert(k.clone());
                if matches!(self, Self::Many) {
                    return;
                }
            }
        }
    }
}

struct MemberCon {
    auth: Auth,
    mount: Option<Path>,
    published: MemberPublishedHandle,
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
    refused: BTreeMap<PubKey, PublishError>,
    referred: MemberReferrals,
    parent_referred: Option<(MemberSet, Option<Instant>)>,
    in_flight: usize,
    sent_keys: SentKeys,
    repub_sent_keys: SentKeys,
    pending_cleanup_since: Option<Instant>,
}

impl MemberCon {
    fn has_possible_publish(&self) -> bool {
        !self.sent_keys.is_empty() || !self.repub_sent_keys.is_empty()
    }

    /// How long the resolver keeps our paths after it last hears from us.
    fn ttl(&self) -> Duration {
        self.hb_interval * 2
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
    published: Published,
    retry_at: Option<Instant>,
    retry_backoff: Duration,
}

impl TargetGroup {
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
    failed_pubs: LPooled<Vec<(usize, PubKey, u64)>>,
    has_non_pub_err: bool,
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

#[derive(Debug, Clone, PartialEq, Eq)]
enum ProbeKind {
    None,
    Shrink { old_set: MemberSet, remove: MemberSet },
    Grow { old_set: MemberSet },
    Reclaim { from_group: GroupId, prefix: Path },
}

struct ReclaimState {
    from_group: GroupId,
    prefix: Path,
    origin_set: MemberSet,
    any_reply: bool,
    still_owned: bool,
    keep_from: bool,
    served: bool,
    served_by: LPooled<Vec<SocketAddr>>,
    accepted_by: LPooled<Vec<SocketAddr>>,
    kept_in_from: LPooled<Vec<SocketAddr>>,
    extra_keepers: LPooled<Vec<SocketAddr>>,
    referred_to: LPooled<Vec<Arc<Referral>>>,
}

struct PendingReclaimProbe {
    from_group: GroupId,
    sample_key: PubKey,
    origin_set: MemberSet,
    prefix: Path,
    probe_target: Target,
    full_target: Option<Target>,
    trigger: Option<SocketAddr>,
}

struct WaveItem {
    req: Option<ReqSlot>,
    seq: u64,
    msg: ToWrite,
    key: Option<PubKey>,
    hop_gen: u64,
    settled_for_caller: bool,
    probe: ProbeKind,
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
    members: BTreeMap<SocketAddr, MemberCon>,
    con_to_member: AHashMap<ConId, SocketAddr>,
    last_reported: AHashMap<Path, PublishErrors>,
    expired_referrals: LPooled<Vec<(Path, MemberSet)>>,
    /// Prefixes each member has referred away (excluding `default_ref.path`).
    referred_by: BTreeMap<SocketAddr, LPooled<Vec<Path>>>,
    /// Cluster sets that left a member out while it was still up, for `check_shrink_on_down`.
    pending_shrinks: AHashMap<SocketAddr, LPooled<Vec<(Path, MemberSet)>>>,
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
                published: Arc::new(RwLock::new(IndexMap::default())),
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
                published: Arc::new(RwLock::new(IndexMap::default())),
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
            members: BTreeMap::new(),
            con_to_member: AHashMap::default(),
            last_reported: AHashMap::default(),
            expired_referrals: LPooled::take(),
            referred_by: BTreeMap::new(),
            pending_shrinks: AHashMap::default(),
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
        let pub_map = g.published.read();
        let (seq, msg) = pub_map.get(key)?;
        Some((meta.group, meta.hop_gen, *seq, msg.clone()))
    }

    fn desired_seq(&self, key: &PubKey) -> Option<u64> {
        let meta = self.desired.get(key)?;
        self.groups.get(&meta.group)?.published.read().get(key).map(|(seq, _)| *seq)
    }

    fn ensure_group(&mut self, target: Target) -> GroupId {
        if let Some(&gid) = self.target_to_group.get(&target) {
            return gid;
        }
        let gid = GroupId::new();
        let published: Published = Arc::new(RwLock::new(IndexMap::default()));
        let members = self.target_members(&target);
        for &addr in members.iter() {
            if let Some(con) = self.members.get(&addr) {
                let mut mp = con.published.write();
                if !mp.groups.iter().any(|g| Arc::ptr_eq(g, &published)) {
                    mp.groups.push(published.clone());
                }
            }
        }
        self.groups.insert(
            gid,
            TargetGroup {
                id: gid,
                target: target.clone(),
                published,
                retry_at: None,
                retry_backoff: RETRY_DELAY,
            },
        );
        self.target_to_group.insert(target, gid);
        gid
    }

    fn attach_group_to_member(&mut self, addr: SocketAddr, published: &Published) {
        if let Some(con) = self.members.get_mut(&addr) {
            let added = {
                let mut mp = con.published.write();
                if !mp.groups.iter().any(|g| Arc::ptr_eq(g, published)) {
                    mp.groups.push(published.clone());
                    true
                } else {
                    false
                }
            };
            if added && matches!(con.state, ConnState::Republishing { .. }) {
                con.repub_sent_keys.insert_member_published(&con.published);
            }
        }
    }

    fn detach_group_from_member(&self, addr: SocketAddr, published: &Published) {
        if let Some(con) = self.members.get(&addr) {
            con.published.write().groups.retain(|g| !Arc::ptr_eq(g, published));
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
