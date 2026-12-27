use super::{
    MAX_REFERRALS, ResolverError, Router,
    common::{
        DesiredAuth, FROMWRITEPOOL, HELLO_TO, RAWFROMWRITEPOOL, RAWTOWRITEPOOL,
        TOWRITEPOOL, addrs_changed, krb5_authentication,
    },
};
use crate::{
    channel::{self, Channel, K5CtxWrap},
    config::Config,
    os::local_auth::AuthClient,
    path::Path,
    protocol::resolver::{
        Auth, AuthChallenge, AuthWrite, ClientHello, ClientHelloWrite, FromWrite,
        HashMethod, ReadyForOwnershipCheck, Referral, Secret, ServerHelloWrite, ToWrite,
    },
    publisher::{PublishError, PublishErrors},
    tls, utils,
};
use ahash::{AHashMap, AHashSet, AHasher};
use anyhow::{Error, Result};
use arcstr::{ArcStr, literal};
use compact_str::format_compact;
use cross_krb5::{ClientCtx, K5Ctx};
use futures::{
    channel::{mpsc, oneshot},
    prelude::*,
    select_biased,
};
use indexmap::IndexMap;
use log::{debug, info, warn};
use netidx_netproto::resolver::PublisherPriority;
use parking_lot::{Mutex, RwLock};
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
use rand::{RngExt, rng};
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
use tokio::{
    net::TcpStream,
    sync::watch,
    task,
    time::{self, Instant},
};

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

macro_rules! wt {
    ($loc:expr, $e:expr) => {{
        let r = time::timeout(HELLO_TO, $e).await;
        match r {
            Err(_) => {
                warn!("timeout while attempting {}", $loc);
            }
            Ok(_) => (),
        }
        r
    }};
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

async fn connect_channel(
    resolver_addr: SocketAddr,
    resolver_auth: &Auth,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    desired_auth: &DesiredAuth,
    secrets: &Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    krb5_ctxs: &Arc<Mutex<AHashMap<SocketAddr, K5CtxWrap<ClientCtx>>>>,
    tls: &Option<tls::CachedConnector>,
) -> Result<(Channel, ServerHelloWrite)> {
    async fn auth_challenge(con: &mut Channel, secret: u128) -> Result<()> {
        let c: AuthChallenge = con.receive().await?;
        if c.hash_method != HashMethod::Sha3_512 {
            bail!("hash method not supported")
        }
        let answer = utils::make_sha3_token([
            &c.challenge.to_be_bytes()[..],
            &secret.to_be_bytes(),
        ]);
        Ok(con.send_one(&answer).await?)
    }
    info!("write_con connecting to resolver {:?}", resolver_addr);
    let mut con = wt!("connect", TcpStream::connect(&resolver_addr))??;
    debug!("setting no delay = true");
    con.set_nodelay(true)?;
    debug!("writing protocol version 3");
    wt!("write version", channel::write_raw(&mut con, &3u64))??;
    debug!("reading protocol version");
    if wt!("read version", channel::read_raw::<u64, _, 1024>(&mut con))?? != 3 {
        bail!("incompatible protocol version")
    }
    let sec = Duration::from_secs(1);
    let hello = |auth| {
        let h = ClientHello::WriteOnly(ClientHelloWrite { auth, write_addr, priority });
        debug!("write_con connection established hello {:?}", h);
        h
    };
    let (mut con, r, ownership_check) = match (desired_auth, resolver_auth) {
        (DesiredAuth::Anonymous, _) => {
            debug!("sending anymous auth hello");
            wt!(
                "write anonymous",
                channel::write_raw(&mut con, &hello(AuthWrite::Anonymous))
            )??;
            let r = wt!(
                "read anonymous",
                channel::read_raw::<ServerHelloWrite, _, 1024>(&mut con)
            )??;
            (Channel::new::<ClientCtx, TcpStream>(None, con), r, false)
        }
        (
            DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. } | DesiredAuth::Local,
            Auth::Anonymous,
        ) => {
            bail!("authentication not supported")
        }
        (
            DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
            Auth::Local { path },
        ) => {
            debug!("local authentication selected");
            let secret = secrets.read().get(&resolver_addr).copied();
            let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
            match secret {
                Some(secret) => {
                    debug!("reusing existing session");
                    wt!("write local reuse", con.send_one(&hello(AuthWrite::Reuse)))??;
                    wt!("auth challenge", auth_challenge(&mut con, secret))??;
                    let r = wt!("recv local hello", con.receive::<ServerHelloWrite>())??;
                    (con, r, false)
                }
                None => {
                    debug!("starting a new local auth session");
                    let tok = wt!("get local token", AuthClient::token(&*path))??;
                    wt!("send local hello", con.send_one(&hello(AuthWrite::Local)))??;
                    wt!("send local token", con.send_one(&tok))??;
                    let r = wt!("recv local hello", con.receive::<ServerHelloWrite>())??;
                    (con, r, true)
                }
            }
        }
        (DesiredAuth::Local, Auth::Krb5 { .. } | Auth::Tls { .. }) => {
            bail!("local auth not supported")
        }
        (DesiredAuth::Krb5 { .. }, Auth::Tls { .. }) => {
            bail!("krb5 auth is not supported")
        }
        (DesiredAuth::Krb5 { upn, spn }, Auth::Krb5 { spn: target_spn }) => {
            debug!("krb5 auth selected");
            let secret = secrets.read().get(&resolver_addr).copied();
            let existing_ctx = krb5_ctxs.lock().get(&resolver_addr).cloned();
            match (existing_ctx, secret) {
                (Some(ctx), Some(secret)) if ctx.lock().ttl().unwrap_or(sec) > sec => {
                    debug!("reusing existing session");
                    wt!(
                        "write krb5 reuse",
                        channel::write_raw(&mut con, &hello(AuthWrite::Reuse))
                    )??;
                    let mut con = Channel::new(Some(ctx), con);
                    wt!("krb5 auth challenge", auth_challenge(&mut con, secret))??;
                    let r: ServerHelloWrite = wt!("recv krb5 hello", con.receive())??;
                    (con, r, false)
                }
                (None | Some(_), _) => {
                    debug!("starting a new krb5 session");
                    let upn = upn.as_ref().map(|s| s.as_str());
                    let spn = ArcStr::from(spn.clone().ok_or_else(|| {
                        PublishError::KrbError.err("spn is required for writers")
                    })?);
                    wt!(
                        "write krb5 hello",
                        channel::write_raw(&mut con, &hello(AuthWrite::Krb5 { spn }))
                    )??;
                    let ctx = krb5_authentication(upn, &*target_spn, &mut con)
                        .await
                        .map_err(|e| PublishError::KrbError.err(e))?;
                    let ctx = K5CtxWrap::new(ctx);
                    let mut con = Channel::new(Some(ctx.clone()), con);
                    let r: ServerHelloWrite = wt!("recv krb5 hello", con.receive())??;
                    krb5_ctxs.lock().insert(resolver_addr, ctx);
                    (con, r, true)
                }
            }
        }
        (DesiredAuth::Tls { .. }, Auth::Krb5 { .. }) => {
            bail!("tls auth not supported")
        }
        (DesiredAuth::Tls { identity }, Auth::Tls { name }) => {
            debug!("tls auth selected");
            let tls =
                tls.as_ref().ok_or_else(|| PublishError::TlsError.err("no tls ctx"))?;
            let ctx = task::spawn_blocking({
                let tls = tls.clone();
                let name = name.clone();
                move || tls.load(&name)
            })
            .await?
            .map_err(|e| PublishError::TlsError.err(e))?;
            let secret = secrets.read().get(&resolver_addr).copied();
            let name = rustls_pki_types::ServerName::try_from(&**name)
                .map_err(|e| PublishError::TlsError.err(e))?
                .to_owned();
            match secret {
                Some(secret) => {
                    debug!("reusing existing tls session");
                    wt!(
                        "write tls hello reuse",
                        channel::write_raw(&mut con, &hello(AuthWrite::Reuse))
                    )??;
                    let tls = ctx
                        .connect(name, con)
                        .await
                        .map_err(|e| PublishError::TlsError.err(e))?;
                    let mut con = Channel::new::<
                        ClientCtx,
                        tokio_rustls::client::TlsStream<TcpStream>,
                    >(None, tls);
                    wt!("tls auth challenge", auth_challenge(&mut con, secret))??;
                    let r: ServerHelloWrite = wt!("recv tls hello", con.receive())??;
                    (con, r, false)
                }
                None => {
                    let publisher_name = ArcStr::from(match identity {
                        None => tls.default_identity().name.clone(),
                        Some(id) => match tls.get_identity(id) {
                            None => {
                                return Err(
                                    PublishError::TlsError.err("identity not found")
                                );
                            }
                            Some(id) => id.name.clone(),
                        },
                    });
                    debug!("starting a new tls session for {}", publisher_name);
                    let h = hello(AuthWrite::Tls { name: publisher_name });
                    wt!("write tls hello", channel::write_raw(&mut con, &h))??;
                    let tls = ctx
                        .connect(name, con)
                        .await
                        .map_err(|e| PublishError::TlsError.err(e))?;
                    let mut con = Channel::new::<
                        ClientCtx,
                        tokio_rustls::client::TlsStream<TcpStream>,
                    >(None, tls);
                    let r: ServerHelloWrite = wt!("recv tls hello", con.receive())??;
                    (con, r, true)
                }
            }
        }
    };
    debug!("write_con resolver hello {:?}", r);
    if let Some(refused) = r.refused {
        let e = PublishError::from(refused);
        warn!("resolver {:?} refused this publisher: {e}", resolver_addr);
        return Err(Error::from(e));
    }
    if ownership_check {
        let secret: Secret = wt!("recv secret", con.receive())??;
        {
            let mut secrets = secrets.write();
            secrets.insert(resolver_addr, secret.0);
            secrets.insert(r.resolver_id, secret.0);
        }
        wt!("send ready for ownership check", con.send_one(&ReadyForOwnershipCheck))??;
    }
    Ok((con, r))
}

async fn run_republish(
    con: &mut Channel,
    resolver_addr: SocketAddr,
    prefix: &[ToWrite],
    published: &MemberPublishedHandle,
) -> std::result::Result<
    (GPooled<Vec<FromWrite>>, GPooled<Vec<(PubKey, u64, FromWrite)>>, bool),
    (Error, GPooled<Vec<FromWrite>>, GPooled<Vec<(PubKey, u64, FromWrite)>>, bool),
> {
    // CR claude for claude: [bug/high] Nothing here has a timeout, nor do the two tls
    // connects in connect() or the send in send_heartbeat. A resolver that accepts
    // and then goes quiet holds this connection for good, and if it is the only
    // member flushed() never returns. Test:
    // a_resolver_that_stops_answering_is_given_up_on. Fix (tried for republish): a
    // timeout that grows with the number of paths. In 0.32.0. (rv-client-09)
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    let mut replies = REPUBLISH_REPLIES.take();
    for msg in prefix.iter() {
        if let Err(e) = con.queue_send(msg) {
            return Err((e, prefix_replies, replies, false));
        }
    }
    let mut sent: LPooled<Vec<(PubKey, u64)>> = LPooled::take();
    // CR claude for gemini: [bug/high] A path that moves between two groups while this
    // reads them is never sent. This runs on the connection's task and locks one group
    // at a time, while Core goes on moving paths on the manager's. If a path moves from
    // a group not read yet to one already read, or made since, it isn't in sent, but
    // note_repub_key has recorded it as sent, so nobody sends it later. The server
    // doesn't list the path until something else makes the client ask. The simulator
    // can't find this, because step_read_republish_handle reads the whole list in one
    // step. When I made it read a group at a time, failures in 0..80000 went from about
    // 50 to 1014. Test, with this function and real sockets:
    // paths_that_move_during_a_republish_are_still_sent. Fix, tried: hold mp.read() and
    // all the group locks until everything is queued, which awaits nothing. The test
    // then passes. move_desired_to_group also has to insert into the new group before
    // it removes from the old one, which I haven't tried. Or Core could build the list
    // and put it in Output::Republish, and then the simulator would be exact.
    // (rv-client-68)
    let mut groups: LPooled<Vec<Published>> = LPooled::take();
    {
        let mp = published.read();
        groups.extend(mp.groups.iter().cloned());
        for (key, (seq, msg)) in mp.holding.iter() {
            if let Err(e) = con.queue_send(msg) {
                return Err((e, prefix_replies, replies, false));
            }
            sent.push((key.clone(), *seq));
        }
    }
    for group in groups.iter() {
        let published = group.read();
        for (key, (seq, msg)) in published.iter() {
            if let Err(e) = con.queue_send(msg) {
                return Err((e, prefix_replies, replies, false));
            }
            sent.push((key.clone(), *seq));
        }
    }
    let len = prefix.len() + sent.len();
    if len == 0 {
        info!("connected to resolver {:?} for write", resolver_addr);
        return Ok((prefix_replies, replies, false));
    }
    info!("write_con republishing: {} to {:?}", len, resolver_addr);
    if let Err(e) = con.flush().await {
        return Err((e, prefix_replies, replies, false));
    }
    for _ in 0..prefix.len() {
        match con.receive().await {
            Ok(r) => prefix_replies.push(r),
            Err(e) => return Err((e, prefix_replies, replies, false)),
        }
    }
    let mut accepted = false;
    for (key, seq) in sent.drain(..) {
        match con.receive::<FromWrite>().await {
            Ok(FromWrite::Published) => accepted = true,
            Ok(r) => replies.push((key, seq, r)),
            Err(e) => return Err((e, prefix_replies, replies, accepted)),
        }
    }
    Ok((prefix_replies, replies, accepted))
}

async fn run_send(
    con: &mut Channel,
    batch: &[(u64, ToWrite)],
) -> Result<GPooled<Vec<FromWrite>>> {
    let timeout = max(HELLO_TO, Duration::from_micros(batch.len() as u64 * 100));
    for (_, m) in batch.iter() {
        con.queue_send(m)?;
    }
    con.flush_timeout(timeout).await?;
    let expected = batch.iter().filter(|(_, m)| !matches!(m, ToWrite::Heartbeat)).count();
    let mut rx_batch = RAWFROMWRITEPOOL.take();
    while rx_batch.len() < expected {
        time::timeout(timeout, con.receive_batch(&mut *rx_batch)).await??;
    }
    Ok(rx_batch)
}

async fn run_connection_task(
    id: ConId,
    addr: SocketAddr,
    auth: Auth,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    desired_auth: DesiredAuth,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    krb5_ctxs: Arc<Mutex<AHashMap<SocketAddr, K5CtxWrap<ClientCtx>>>>,
    tls: Option<tls::CachedConnector>,
    mut cmd_rx: mpsc::UnboundedReceiver<ConCmd>,
    in_tx: mpsc::UnboundedSender<Input>,
    stop: oneshot::Receiver<()>,
) {
    let mut stop = stop.fuse();
    let mut channel = {
        let connect = connect_channel(
            addr,
            &auth,
            write_addr,
            priority,
            &desired_auth,
            &secrets,
            &krb5_ctxs,
            &tls,
        )
        .fuse();
        futures::pin_mut!(connect);
        select_biased! {
            _ = stop => {
                info!("write_con {:?} closed while connecting", addr);
                return;
            }
            res = connect => match res {
                Ok((channel, hello)) => {
                    let _ = in_tx.unbounded_send(Input::Connected {
                        con: id,
                        ttl: hello.ttl,
                        ttl_expired: hello.ttl_expired,
                        mount: hello.mount,
                    });
                    channel
                }
                Err(e) => {
                    krb5_ctxs.lock().remove(&addr);
                    secrets.write().remove(&addr);
                    warn!("write connection {:?} failed {}", addr, e);
                    let reason =
                        e.downcast_ref::<PublishError>().copied().unwrap_or_else(|| {
                            if tls::is_tls_error(&e) {
                                PublishError::TlsError
                            } else {
                                PublishError::ResolverUnreachable
                            }
                        });
                    let _ = in_tx.unbounded_send(Input::Lost { con: id, reason });
                    return;
                }
            }
        }
    };
    loop {
        select_biased! {
            _ = stop => {
                info!("write_con {:?} closed", addr);
                break;
            }
            cmd = cmd_rx.next().fuse() => match cmd {
                None => break,
                Some(ConCmd::Republish { op, prefix, published }) => {
                    let fut = run_republish(&mut channel, addr, &prefix, &published).fuse();
                    futures::pin_mut!(fut);
                    select_biased! {
                        _ = stop => {
                            info!("write_con {:?} closed during republish", addr);
                            break;
                        }
                        res = fut => match res {
                            Ok((prefix_replies, replies, accepted)) => {
                                let _ = in_tx.unbounded_send(Input::RepublishReplies {
                                    con: id,
                                    op,
                                    prefix_replies,
                                    replies,
                                    accepted,
                                    complete: true,
                                });
                            }
                            Err((e, prefix_replies, replies, accepted)) => {
                                if !prefix_replies.is_empty()
                                    || !replies.is_empty()
                                    || accepted
                                {
                                    let _ = in_tx.unbounded_send(Input::RepublishReplies {
                                        con: id,
                                        op,
                                        prefix_replies,
                                        replies,
                                        accepted,
                                        complete: false,
                                    });
                                }
                                krb5_ctxs.lock().remove(&addr);
                                secrets.write().remove(&addr);
                                warn!("write connection {:?} republish failed {}", addr, e);
                                let _ = in_tx.unbounded_send(Input::Lost {
                                    con: id,
                                    reason: PublishError::ResolverUnreachable,
                                });
                                break;
                            }
                        }
                    }
                }
                Some(ConCmd::Send { op, batch }) => {
                    let fut = run_send(&mut channel, &batch).fuse();
                    futures::pin_mut!(fut);
                    select_biased! {
                        _ = stop => {
                            info!("write_con {:?} closed during send", addr);
                            break;
                        }
                        res = fut => match res {
                            Ok(replies) => {
                                let _ = in_tx.unbounded_send(Input::Replies {
                                    con: id,
                                    op,
                                    replies,
                                });
                            }
                            Err(e) => {
                                warn!("write batch failed {}", e);
                                let _ = in_tx.unbounded_send(Input::Lost {
                                    con: id,
                                    reason: PublishError::ResolverUnreachable,
                                });
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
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

    fn record_referral_auth(
        &mut self,
        now: Instant,
        r: &Referral,
        out: &mut Vec<Output>,
    ) {
        let mut to_replace: LPooled<Vec<(SocketAddr, Auth)>> = LPooled::take();
        for (addr, auth) in r.addrs.iter() {
            if self.default_set.contains(addr) {
                self.known_auth.entry(*addr).or_insert_with(|| auth.clone());
                continue;
            }
            match self.members.get(addr) {
                None => {
                    self.known_auth.insert(*addr, auth.clone());
                }
                Some(con) => {
                    if con.auth != *auth
                        && matches!(con.unavailable, Some(Unavailable::Failed(_)))
                    {
                        self.known_auth.insert(*addr, auth.clone());
                        to_replace.push((*addr, auth.clone()));
                    }
                }
            }
        }
        for (addr, new_auth) in to_replace.drain(..) {
            self.replace_member_auth(now, addr, new_auth, out);
        }
    }

    fn open_member(&mut self, addr: SocketAddr, out: &mut Vec<Output>) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        if !matches!(con.state, ConnState::Idle) {
            return;
        }
        let id = ConId::new();
        con.state = ConnState::Opening(id);
        con.disconnect_at = None;
        let auth = con.auth.clone();
        self.con_to_member.insert(id, addr);
        out.push(Output::Open { con: id, addr, auth });
    }

    fn close_socket(&mut self, addr: SocketAddr, con_id: ConId, out: &mut Vec<Output>) {
        self.con_to_member.remove(&con_id);
        if let Some(con) = self.members.get_mut(&addr)
            && con.state.active_con() == Some(con_id)
        {
            con.state = ConnState::Idle;
            con.disconnect_at = None;
        }
        out.push(Output::Close { con: con_id });
    }

    fn schedule_member_retry(&mut self, now: Instant, addr: SocketAddr) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.retry_attempts < 2 {
            con.retry_attempts += 1;
            let wait = self.retry_jitter.next_secs();
            con.retry_at = Some(now + Duration::from_secs(wait).min(MAX_RETRY_BACKOFF));
        } else if con.pending_clear || !con.pending_unpublish.is_empty() {
            con.retry_at = Some(now + RETRY_DELAY);
        } else if !member_published_is_empty(&con.published) {
            con.retry_at = Some(now + MAX_RETRY_BACKOFF);
        } else {
            con.retry_attempts = 0;
            con.retry_at = None;
        }
    }

    fn record_failed_removals(con: &mut MemberCon, batch: &[(u64, ToWrite)]) {
        if !con.has_possible_publish() {
            return;
        }
        for (_, tx) in batch.iter() {
            match tx {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _)
                | ToWrite::Heartbeat => (),
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    if !con.pending_clear {
                        let key = PubKey::from_write(tx).unwrap();
                        if con.may_have_key(&key) {
                            con.pending_unpublish.insert(key, tx.clone());
                        }
                    }
                }
                ToWrite::Clear => {
                    con.pending_clear = true;
                    con.pending_unpublish.clear();
                }
            }
        }
    }

    fn send_member_heartbeat(&mut self, addr: SocketAddr, out: &mut Vec<Output>) {
        let state = match self.members.get(&addr) {
            Some(con) => con.state,
            None => return,
        };
        match state {
            ConnState::Ready(con_id) => {
                let op = WaveId::new();
                let mut batch = TOWRITEPOOL.take();
                batch.push((0, ToWrite::Heartbeat));
                let batch = Arc::new(batch);
                let con = self.members.get_mut(&addr).unwrap();
                con.in_flight_op = Some(InFlightOp::Heartbeat { op });
                out.push(Output::Send { con: con_id, op, batch });
            }
            ConnState::Idle => {
                self.open_member(addr, out);
            }
            ConnState::Opening(_) | ConnState::Republishing { .. } => (),
        }
    }

    fn drive_member(&mut self, now: Instant, addr: SocketAddr, out: &mut Vec<Output>) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.in_flight_op.is_some()
            || matches!(con.state, ConnState::Opening(_) | ConnState::Republishing { .. })
        {
            return;
        }
        if con.lagged {
            con.lagged = false;
            con.degraded = true;
            if con.has_possible_publish() {
                con.pending_clear = true;
                con.pending_unpublish.clear();
            }
            let active_con = con.state.active_con();
            let mut dropped: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
            while let Some(q) = con.queued.pop_front() {
                dropped.push((q.op, q.is_wave));
            }
            if let Some(con_id) = active_con {
                self.close_socket(addr, con_id, out);
            }
            for (op, is_wave) in dropped.drain(..) {
                self.handle_batch_reply(now, addr, op, is_wave, Err(()), out);
            }
            if let Some(con) = self.members.get(&addr)
                && matches!(con.state, ConnState::Idle)
                && (!con.queued.is_empty() || con.degraded)
            {
                self.open_member(addr, out);
            }
            return;
        }
        if con.queued.is_empty() {
            return;
        }
        match con.state {
            ConnState::Ready(con_id) => {
                let next = con.queued.pop_front().unwrap();
                let op = next.op;
                let batch = next.batch.clone();
                for (_, msg) in batch.iter() {
                    if PubKey::is_publish(msg)
                        && let Some(k) = PubKey::from_write(msg)
                    {
                        con.sent_keys.insert(k);
                    }
                }
                con.active = true;
                con.in_flight_op = Some(InFlightOp::Batch(next));
                out.push(Output::Send { con: con_id, op, batch });
            }
            ConnState::Idle => {
                self.open_member(addr, out);
            }
            ConnState::Opening(_) | ConnState::Republishing { .. } => (),
        }
    }

    fn spawn_member_con(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        auth: Auth,
        published: MemberPublishedHandle,
        connect_now: bool,
        out: &mut Vec<Output>,
    ) {
        let should_open = connect_now && !member_published_is_empty(&published);
        self.members.insert(
            addr,
            MemberCon {
                auth,
                mount: None,
                published,
                state: ConnState::Idle,
                pending_clear: true,
                pending_unpublish: BTreeMap::new(),
                degraded: true,
                active: false,
                hb_interval: HB,
                linger_interval: LINGER,
                heartbeat_at: now + HB,
                disconnect_at: None,
                retry_attempts: 0,
                retry_at: None,
                lagged: false,
                queued: VecDeque::new(),
                in_flight_op: None,
                unavailable: Some(Unavailable::Pending),
                refused: BTreeMap::new(),
                referred: MemberReferrals::default(),
                parent_referred: None,
                in_flight: 0,
                sent_keys: SentKeys::Empty,
                repub_sent_keys: SentKeys::Empty,
                pending_cleanup_since: None,
            },
        );
        // a member added to a cluster that is already publishing has to be
        // brought up to date now; the next heartbeat is half a ttl away
        if should_open {
            self.open_member(addr, out);
        }
    }

    fn ensure_member(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        connect_now: bool,
        out: &mut Vec<Output>,
    ) -> &mut MemberCon {
        if !self.members.contains_key(&addr) {
            let auth = self.known_auth.get(&addr).cloned().unwrap_or(Auth::Anonymous);
            let mut mp = MemberPublished::default();
            for g in self.ordered_groups() {
                let in_group = match &g.target {
                    Target::Default => self.default_set.contains(&addr),
                    Target::Cluster(set) => set.contains(&addr),
                    Target::Stranded => false,
                };
                if in_group {
                    mp.groups.push(g.published.clone());
                }
            }
            let published = Arc::new(RwLock::new(mp));
            self.spawn_member_con(now, addr, auth, published, connect_now, out);
        }
        self.members.get_mut(&addr).unwrap()
    }

    fn replace_member_auth(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        new_auth: Auth,
        out: &mut Vec<Output>,
    ) {
        let Some(mut old) = self.members.remove(&addr) else { return };
        if let Some(con_id) = old.state.active_con() {
            self.con_to_member.remove(&con_id);
            out.push(Output::Close { con: con_id });
        }
        let mut abandoned: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
        if let Some(InFlightOp::Batch(q)) = old.in_flight_op.take() {
            abandoned.push((q.op, q.is_wave));
        }
        while let Some(q) = old.queued.pop_front() {
            abandoned.push((q.op, q.is_wave));
        }
        old.sent_keys.merge(old.repub_sent_keys);
        let old_sent_keys = old.sent_keys;
        let published = old.published;
        let connect_now = !member_published_is_empty(&published);
        self.spawn_member_con(now, addr, new_auth, published, connect_now, out);
        if let Some(con) = self.members.get_mut(&addr) {
            con.sent_keys = old_sent_keys;
        }
        for (op, is_wave) in abandoned.drain(..) {
            self.handle_batch_reply(now, addr, op, is_wave, Err(()), out);
        }
    }

    fn note_repub_key(&mut self, gid: GroupId, key: &PubKey) {
        let members = self.target_members(&self.groups[&gid].target);
        for &m in members.iter() {
            if let Some(con) = self.members.get_mut(&m)
                && matches!(con.state, ConnState::Republishing { .. })
            {
                con.repub_sent_keys.insert(key.clone());
            }
        }
    }

    fn remove_from_holding(&mut self, addr: SocketAddr, key: &PubKey) -> bool {
        let mut removed = false;
        let in_group =
            self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
        if let Some(con) = self.members.get_mut(&addr) {
            if con.published.write().holding.swap_remove(key).is_some() {
                removed = true;
            }
            if !in_group {
                con.refused.remove(key);
            }
        }
        if let Some(holders) = self.migrating.get_mut(key) {
            let before = holders.len();
            holders.retain(|a| *a != addr);
            if holders.len() != before {
                removed = true;
            }
            if holders.is_empty() {
                self.migrating.remove(key);
            }
        }
        removed
    }

    fn release_migrating(
        &mut self,
        key: &PubKey,
        seq: u64,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        if self.migrating.is_empty() {
            return;
        }
        let Some(mut holders) = self.migrating.remove(key) else { return };
        for addr in holders.drain(..) {
            let in_group =
                self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
            if let Some(con) = self.members.get_mut(&addr) {
                con.published.write().holding.swap_remove(key);
                if !in_group {
                    con.refused.remove(key);
                    extra_unpubs.push((addr, key.clone(), seq));
                }
            }
        }
    }

    /// Move `key` from its current `TargetGroup` to `new_group`, keeping any
    /// old target members (except `exclude_from_holding` and members already in
    /// `new_group`) in sparse make-before-break `holding`/`migrating`.
    fn move_desired_to_group(
        &mut self,
        key: &PubKey,
        new_group: GroupId,
        override_entry: Option<(u64, ToWrite)>,
        exclude_from_holding: Option<SocketAddr>,
    ) {
        let Some(old_group) = self.desired.get(key).map(|m| m.group) else { return };
        let Some((seq, msg)) = (if old_group == new_group {
            if let Some(pair) = override_entry {
                self.groups
                    .get(&new_group)
                    .unwrap()
                    .published
                    .write()
                    .insert(key.clone(), pair.clone());
                Some(pair)
            } else {
                None
            }
        } else {
            let removed =
                self.groups.get(&old_group).unwrap().published.write().swap_remove(key);
            let pair = override_entry.or(removed);
            if let Some((s, m)) = &pair {
                self.groups
                    .get(&new_group)
                    .unwrap()
                    .published
                    .write()
                    .insert(key.clone(), (*s, m.clone()));
                self.desired.get_mut(key).unwrap().group = new_group;
            }
            pair
        }) else {
            return;
        };

        let new_members = self.target_members(&self.groups[&new_group].target);
        self.note_repub_key(new_group, key);
        if let Some(holders) = self.migrating.get_mut(key) {
            let mut moved_back: LPooled<Vec<SocketAddr>> = LPooled::take();
            holders.retain(|a| {
                if new_members.contains(a) {
                    moved_back.push(*a);
                    false
                } else {
                    true
                }
            });
            let empty = holders.is_empty();
            for addr in moved_back.drain(..) {
                if let Some(con) = self.members.get(&addr) {
                    con.published.write().holding.swap_remove(key);
                }
            }
            if empty {
                self.migrating.remove(key);
            } else if let Some(holders) = self.migrating.get(key) {
                for &addr in holders.iter() {
                    if let Some(con) = self.members.get(&addr) {
                        con.published
                            .write()
                            .holding
                            .insert(key.clone(), (seq, msg.clone()));
                    }
                }
            }
        }
        if old_group == new_group {
            return;
        }
        let old_members = self.target_members(&self.groups[&old_group].target);
        for &old_addr in old_members.iter() {
            if new_members.contains(&old_addr) {
                continue;
            }
            if let Some(con) = self.members.get_mut(&old_addr) {
                if Some(old_addr) == exclude_from_holding || !con.may_have_key(key) {
                    con.refused.remove(key);
                    continue;
                }
                con.published.write().holding.insert(key.clone(), (seq, msg.clone()));
                if matches!(con.state, ConnState::Republishing { .. }) {
                    con.repub_sent_keys.insert(key.clone());
                }
                let holders =
                    self.migrating.entry(key.clone()).or_insert_with(LPooled::take);
                if !holders.contains(&old_addr) {
                    holders.push(old_addr);
                }
            }
        }
    }

    fn send_events(&mut self, batch: GPooled<Vec<WriteEvent>>, out: &mut Vec<Output>) {
        if !batch.is_empty() {
            out.push(Output::Report(batch));
        }
    }

    fn emit_event(
        &mut self,
        batch: &mut GPooled<Vec<WriteEvent>>,
        ev: WriteEvent,
        out: &mut Vec<Output>,
    ) {
        if batch.len() >= EVENT_CHUNK {
            let full = mem::replace(batch, WRITE_EVENTS.take());
            self.send_events(full, out);
        }
        batch.push(ev);
    }

    fn condition_for_key(&self, key: &PubKey) -> Option<PublishErrors> {
        let meta = self.desired.get(key)?;
        let target = &self.groups.get(&meta.group)?.target;
        let mut errors = PublishErrors::default();
        if *target == Target::Stranded {
            errors.insert(PublishError::ResolverError);
            errors.insert(PublishError::NotPublished);
            return Some(errors);
        }
        let target_members = self.target_members(target);
        if target_members.is_empty() {
            errors.insert(PublishError::NotPublished);
            return Some(errors);
        }
        let mut accepted = false;
        for m in target_members.iter() {
            match self.members.get(m) {
                None => (),
                Some(con) => {
                    if let Some(Unavailable::Failed(e)) = con.unavailable {
                        errors.insert(e);
                    }
                    let refused = con.refused.get(key).copied();
                    if let Some(e) = refused {
                        errors.insert(e);
                    }
                    if con.unavailable.is_none() && refused.is_none() {
                        accepted = true;
                    }
                }
            }
        }
        if !accepted && let Some(holders) = self.migrating.get(key) {
            for m in holders.iter() {
                if let Some(con) = self.members.get(m)
                    && con.unavailable.is_none()
                    && !con.refused.contains_key(key)
                {
                    accepted = true;
                    break;
                }
            }
        }
        if !accepted {
            errors.insert(PublishError::NotPublished);
        }
        Some(errors)
    }

    fn condition_for_path(&self, path: &Path) -> PublishErrors {
        let mut errors = PublishErrors::default();
        for kind in [PubKind::Val, PubKind::Default] {
            let key = PubKey { path: path.clone(), kind };
            if let Some(e) = self.condition_for_key(&key) {
                errors.insert(e.0);
            }
        }
        errors
    }

    fn sync_path_error(
        &mut self,
        path: &Path,
        batch: &mut GPooled<Vec<WriteEvent>>,
        out: &mut Vec<Output>,
    ) {
        let now = self.condition_for_path(path);
        let prev = self.last_reported.get(path).copied().unwrap_or_default();
        if now == PublishError::NotPublished.into()
            && !prev.contains(PublishError::NotPublished)
        {
            return;
        }
        if now != prev {
            if now.is_empty() {
                self.last_reported.remove(path);
            } else {
                self.last_reported.insert(path.clone(), now);
            }
            self.emit_event(batch, WriteEvent { path: path.clone(), errors: now }, out);
        }
    }

    fn sync_paths_errors(
        &mut self,
        paths: impl IntoIterator<Item = Path>,
        out: &mut Vec<Output>,
    ) {
        let mut batch = WRITE_EVENTS.take();
        let mut seen: LPooled<AHashSet<Path>> = LPooled::take();
        for path in paths {
            if seen.insert(path.clone()) {
                self.sync_path_error(&path, &mut batch, out);
            }
        }
        self.send_events(batch, out);
    }

    fn sync_member_paths(&mut self, addr: SocketAddr, out: &mut Vec<Output>) {
        let mut paths: LPooled<Vec<Path>> = LPooled::take();
        if let Some(con) = self.members.get(&addr) {
            for key in con.published.read().holding.keys() {
                paths.push(key.path.clone());
            }
        }
        for g in self.ordered_groups() {
            let in_target = match &g.target {
                Target::Default => self.default_set.contains(&addr),
                Target::Cluster(set) => set.contains(&addr),
                Target::Stranded => false,
            };
            if in_target {
                for key in g.published.read().keys() {
                    paths.push(key.path.clone());
                }
            }
        }
        if !paths.is_empty() {
            self.sync_paths_errors(paths.drain(..), out);
        }
    }

    fn target_all_failed(&self, target: &Target) -> bool {
        let members = self.target_members(target);
        !members.is_empty()
            && members.iter().all(|m| {
                self.members.get(m).is_some_and(|c| {
                    matches!(c.unavailable, Some(Unavailable::Failed(_)))
                })
            })
    }

    pub(super) fn next_wakeup(&self) -> Option<Instant> {
        let retry = self.groups.values().filter_map(|g| g.retry_at).min();
        let router_expiry = self.router.next_expiry();
        let member_expiry =
            self.members.values().filter_map(|c| c.referred.next_expiry()).min();
        let parent_expiry = self
            .members
            .values()
            .filter_map(|c| c.parent_referred.as_ref().and_then(|(_, exp)| *exp))
            .min();
        let member_timer = self.members.values().filter_map(|c| c.next_timer()).min();
        let cleanup_expiry = self
            .members
            .values()
            .filter_map(|c| c.pending_cleanup_since.map(|s| s + c.ttl()))
            .min();
        [retry, router_expiry, member_expiry, parent_expiry, member_timer, cleanup_expiry]
            .into_iter()
            .flatten()
            .min()
    }

    fn schedule_down_retries_for(&mut self, now: Instant, addr: SocketAddr) {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && set.contains(&addr)
                && g.retry_at.is_none()
                && !g.published.read().is_empty()
                && self.target_all_failed(&g.target)
            {
                gids.push(g.id);
            }
        }
        for gid in gids.drain(..) {
            if let Some(g) = self.groups.get_mut(&gid) {
                g.schedule_retry(now);
            }
        }
    }

    fn on_member_up(&mut self, now: Instant, addr: SocketAddr, out: &mut Vec<Output>) {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            let in_group = match &g.target {
                Target::Default => self.default_set.contains(&addr),
                Target::Cluster(set) => set.contains(&addr),
                Target::Stranded => false,
            };
            if in_group {
                gids.push(g.id);
            }
        }
        for &gid in gids.iter() {
            if let Some(g) = self.groups.get_mut(&gid) {
                g.clear_retry();
            }
        }
        if self.migrating.is_empty() {
            return;
        }
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut keys: LPooled<Vec<(PubKey, u64)>> = LPooled::take();
        for key in self.migrating.keys() {
            if let Some(meta) = self.desired.get(key)
                && gids.contains(&meta.group)
                && let Some((seq, _)) = self.groups[&meta.group].published.read().get(key)
            {
                keys.push((key.clone(), *seq));
            }
        }
        keys.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (key, seq) in keys.drain(..) {
            self.release_migrating(&key, seq, &mut extra_unpubs);
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
    }

    fn set_wire_state(kf: &mut KeyFlight, addr: SocketAddr, state: WireState) {
        if let Some((_, existing)) = kf.wire.iter_mut().find(|(a, _)| *a == addr) {
            *existing = state;
        } else {
            kf.wire.push((addr, state));
        }
    }

    fn mark_wire_rejected(&mut self, key: &PubKey, addr: SocketAddr, wave_op: u64) {
        if let Some(kf) = self.in_flight_keys.get_mut(key)
            && let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
            && matches!(*state, WireState::Published { op, .. } if op == wave_op)
        {
            *state = WireState::Rejected { op: wave_op };
        }
    }

    fn record_fire_and_forget_wire(
        &mut self,
        addr: SocketAddr,
        items: &[(u64, ToWrite)],
        op: u64,
    ) {
        if self.in_flight_keys.is_empty() {
            return;
        }
        for (seq, msg) in items {
            if matches!(msg, ToWrite::Clear) {
                for kf in self.in_flight_keys.values_mut() {
                    if let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
                    {
                        *state = WireState::Unpublished;
                    }
                }
            } else if let Some(key) = PubKey::from_write(msg)
                && let Some(kf) = self.in_flight_keys.get_mut(&key)
            {
                if PubKey::is_publish(msg) {
                    Self::set_wire_state(
                        kf,
                        addr,
                        WireState::Published { seq: *seq, op },
                    );
                } else if PubKey::is_unpublish(msg) {
                    Self::set_wire_state(kf, addr, WireState::Unpublished);
                }
            }
        }
    }

    fn finish_wave_key(
        &mut self,
        key: &PubKey,
        finish_op: u64,
        resend_pubs: &mut LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        let done = match self.in_flight_keys.get_mut(key) {
            Some(kf) => {
                if kf.last_counted_op == finish_op {
                    return;
                }
                kf.last_counted_op = finish_op;
                kf.active_waves = kf.active_waves.saturating_sub(1);
                kf.active_waves == 0
            }
            None => false,
        };
        if !done {
            return;
        }
        let Some(mut kf) = self.in_flight_keys.remove(key) else { return };
        match self.desired_seq_msg(key) {
            Some((cur_gid, _, cur_seq, cur_msg)) => {
                let group_members = self.target_members(&self.groups[&cur_gid].target);
                for (addr, state) in kf.wire.drain(..) {
                    if group_members.contains(&addr) {
                        let needs_pub = match state {
                            WireState::Unpublished => true,
                            WireState::Published { seq, .. } => seq != cur_seq,
                            WireState::Rejected { .. } => false,
                        };
                        if needs_pub && self.members.contains_key(&addr) {
                            resend_pubs
                                .entry(addr)
                                .or_insert_with(|| TOWRITEPOOL.take())
                                .push((cur_seq, cur_msg.clone()));
                        }
                    } else {
                        let is_migrating =
                            self.migrating.get(key).is_some_and(|h| h.contains(&addr));
                        if !is_migrating && let WireState::Published { seq, .. } = state {
                            extra_unpubs.push((addr, key.clone(), seq));
                        }
                    }
                }
            }
            None => {
                for (addr, state) in kf.wire.drain(..) {
                    if let WireState::Published { seq, .. } = state {
                        extra_unpubs.push((addr, key.clone(), seq));
                    }
                }
            }
        }
    }

    fn finish_wave_keys<'a>(
        &mut self,
        now: Instant,
        wave_op: u64,
        keys: impl IntoIterator<Item = &'a PubKey>,
        out: &mut Vec<Output>,
    ) {
        if wave_op == 0 || self.in_flight_keys.is_empty() {
            return;
        }
        self.next_wire_op += 1;
        let finish_op = self.next_wire_op;
        let mut resend_pubs: LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>> =
            LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        for key in keys {
            self.finish_wave_key(key, finish_op, &mut resend_pubs, &mut extra_unpubs);
        }
        if self.in_flight_keys.is_empty() && self.in_flight_keys.capacity() > 1024 {
            self.in_flight_keys.shrink_to(1024);
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
        self.send_fire_and_forget_by_member(now, resend_pubs, out);
    }

    fn finish_wave_items(
        &mut self,
        now: Instant,
        wave_op: u64,
        items: &[WaveItem],
        out: &mut Vec<Output>,
    ) {
        if wave_op == 0 || items.is_empty() || self.in_flight_keys.is_empty() {
            return;
        }
        self.finish_wave_keys(
            now,
            wave_op,
            items.iter().filter_map(|item| {
                (PubKey::is_publish(&item.msg) || PubKey::is_unpublish(&item.msg))
                    .then_some(item.key.as_ref())
                    .flatten()
            }),
            out,
        );
    }

    fn send_fire_and_forget(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        items: GPooled<Vec<(u64, ToWrite)>>,
        out: &mut Vec<Output>,
    ) {
        if items.is_empty() {
            return;
        }
        let has_removal = items
            .iter()
            .any(|(_, msg)| PubKey::is_unpublish(msg) || matches!(msg, ToWrite::Clear));
        let op_id = WaveId::new();
        let wire = Arc::new(items);
        let enqueued = {
            let Some(con) = self.members.get_mut(&addr) else { return };
            if con.lagged || con.queued.len() >= self.max_queue {
                con.lagged = true;
                if con.has_possible_publish() {
                    con.pending_clear = true;
                    con.pending_unpublish.clear();
                    if has_removal && con.pending_cleanup_since.is_none() {
                        con.pending_cleanup_since = Some(now);
                    }
                }
                false
            } else {
                con.in_flight += 1;
                con.queued.push_back(QueuedOp {
                    op: op_id,
                    is_wave: false,
                    report_referred: true,
                    record_outcomes: true,
                    batch: wire.clone(),
                });
                true
            }
        };
        if enqueued {
            self.member_ops.insert(op_id, (addr, has_removal));
            self.next_wire_op += 1;
            let op = self.next_wire_op;
            self.record_fire_and_forget_wire(addr, &wire, op);
        }
        self.drive_member(now, addr, out);
    }

    fn send_fire_and_forget_by_member(
        &mut self,
        now: Instant,
        mut by_member: LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>>,
        out: &mut Vec<Output>,
    ) {
        if by_member.is_empty() {
            return;
        }
        let mut sorted: LPooled<Vec<(SocketAddr, GPooled<Vec<(u64, ToWrite)>>)>> =
            LPooled::take();
        sorted.extend(by_member.drain());
        sorted.sort_unstable_by_key(|(addr, _)| *addr);
        for (addr, batch) in sorted.drain(..) {
            self.send_fire_and_forget(now, addr, batch, out);
        }
    }

    fn unpublish_batch(
        &mut self,
        now: Instant,
        unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        out: &mut Vec<Output>,
    ) {
        if unpubs.is_empty() {
            return;
        }
        let mut by_member: LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>> =
            LPooled::take();
        for (addr, key, seq) in unpubs.drain(..) {
            if self.members.contains_key(&addr) {
                by_member
                    .entry(addr)
                    .or_insert_with(|| TOWRITEPOOL.take())
                    .push((seq, key.unpublish_msg()));
            }
        }
        self.send_fire_and_forget_by_member(now, by_member, out);
    }

    fn member_needed_for_grow(&self, now: Instant, addr: SocketAddr) -> bool {
        let needs_grow_for = |p: &Path, set: &MemberSet, referrer: Option<SocketAddr>| {
            if !set.contains(&addr) {
                return false;
            }
            self.groups.values().any(|g| {
                matches!(
                    &g.target,
                    Target::Cluster(old)
                        if !old.contains(&addr) && old.shares_member(set)
                ) && g.published.read().keys().any(|k| {
                    self.referral_prefix_matches_path(p, &k.path)
                        && !self.any_live_referral_prefers_other_prefix(now, &k.path, p)
                        && referrer.is_none_or(|r| {
                            self.member_reachable_for_path(now, r, &k.path)
                        })
                })
            })
        };
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            let set = MemberSet::from_referral(r);
            if needs_grow_for(p, &set, None) {
                return true;
            }
        }
        for (&other, con) in self.members.iter() {
            if other == addr || matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (p, set) in con.referred.live_entries(now) {
                if needs_grow_for(&p, set, Some(other)) {
                    return true;
                }
            }
        }
        false
    }

    fn reap_empty_groups(&mut self) {
        let mut empty_gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.groups.values() {
            if g.id == self.default_group || g.id == self.stranded_group {
                continue;
            }
            if !g.published.read().is_empty() {
                continue;
            }
            let in_wave = self.waves.values().any(|w| {
                w.target == g.target
                    || w.reclaim.as_ref().is_some_and(|rc| rc.from_group == g.id)
            });
            if !in_wave {
                empty_gids.push(g.id);
            }
        }
        for gid in empty_gids.drain(..) {
            if let Some(g) = self.groups.remove(&gid) {
                self.target_to_group.remove(&g.target);
                let members = self.target_members(&g.target);
                for &addr in members.iter() {
                    self.detach_group_from_member(addr, &g.published);
                }
            }
        }
    }

    fn has_reclaim_prefixes_for(&self, probe_target: &Target) -> bool {
        self.target_members(probe_target)
            .iter()
            .any(|m| self.referred_by.get(m).is_some_and(|ps| !ps.is_empty()))
    }

    fn member_mount(&self, addr: SocketAddr) -> &Path {
        self.members
            .get(&addr)
            .and_then(|c| c.mount.as_ref())
            .unwrap_or(&self.default_ref.path)
    }

    fn referral_prefix_matches_path(&self, prefix: &Path, path: &Path) -> bool {
        if &**prefix == "/" {
            self.default_set.iter().any(|&m| !Path::is_parent(self.member_mount(m), path))
        } else {
            Path::is_parent(prefix, path)
        }
    }

    fn member_reachable_for_path(
        &self,
        now: Instant,
        target: SocketAddr,
        path: &Path,
    ) -> bool {
        if self.default_set.contains(&target) {
            return true;
        }
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            if !visited.contains(&m) {
                visited.push(m);
                queue.push_back(m);
            }
        }
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        if let Some(r) = self.router.lookup_path(now, path, &mut gc)
            && r.path != self.default_ref.path
        {
            for (m, _) in r.addrs.iter() {
                if !visited.contains(m) {
                    visited.push(*m);
                    queue.push_back(*m);
                }
            }
        }
        while let Some(u) = queue.pop_front() {
            if u == target {
                return true;
            }
            if let Some((_, next_set)) = self.member_live_referral(now, u, path) {
                for &m in next_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
            }
        }
        false
    }

    fn member_referred_for_path(
        &self,
        now: Instant,
        target: SocketAddr,
        path: &Path,
    ) -> bool {
        let default_down = self.target_all_failed(&Target::Default);
        let in_live = self.members.keys().any(|&addr| {
            (default_down || self.member_reachable_for_path(now, addr, path))
                && self.member_live_referral(now, addr, path).is_some_and(|(p, set)| {
                    set.contains(&target)
                        && !self.any_live_referral_prefers_other_prefix(now, path, p)
                })
        });
        in_live
            || self.expired_referrals.iter().any(|(p, set)| {
                set.contains(&target)
                    && self.referral_prefix_matches_path(p, path)
                    && !self.any_live_referral_prefers_other_prefix(now, path, p)
            })
    }

    /// Prefixes for which a path can still reach `addr` from `default_set`
    /// through live router entries, expired referrals, or live member referrals.
    fn incoming_prefixes_for(
        &self,
        now: Instant,
        addr: SocketAddr,
        include_expired: bool,
    ) -> LPooled<Vec<Path>> {
        let mut scopes: LPooled<AHashMap<SocketAddr, LPooled<Vec<Path>>>> =
            LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        let add_scope =
            |scopes: &mut LPooled<AHashMap<SocketAddr, LPooled<Vec<Path>>>>,
             queue: &mut LPooled<VecDeque<SocketAddr>>,
             target: SocketAddr,
             prefix: Path| {
                let entry = scopes.entry(target).or_insert_with(LPooled::take);
                if !entry.contains(&prefix) {
                    entry.push(prefix);
                    queue.push_back(target);
                }
            };
        for &m in self.default_set.iter() {
            add_scope(&mut scopes, &mut queue, m, Path::from("/"));
        }
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            for (a, _) in r.addrs.iter() {
                add_scope(&mut scopes, &mut queue, *a, p.clone());
            }
        }
        if include_expired {
            for (p, set) in self.expired_referrals.iter() {
                if *p == self.default_ref.path {
                    continue;
                }
                for &a in set.iter() {
                    add_scope(&mut scopes, &mut queue, a, p.clone());
                }
            }
        }
        while let Some(u) = queue.pop_front() {
            let Some(con) = self.members.get(&u) else { continue };
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            let u_scopes: LPooled<Vec<Path>> =
                scopes.get(&u).map(|v| v.iter().cloned().collect()).unwrap_or_default();
            for (p, set) in con.referred.live_entries(now) {
                if u_scopes.iter().any(|s| {
                    &**s == "/" || Path::is_parent(s, &p) || Path::is_parent(&p, s)
                }) {
                    for &next in set.iter() {
                        add_scope(&mut scopes, &mut queue, next, p.clone());
                    }
                }
            }
            if let Some((parent_set, exp)) = &con.parent_referred
                && exp.is_none_or(|e| now < e)
            {
                for &next in parent_set.iter() {
                    for s in u_scopes.iter() {
                        add_scope(&mut scopes, &mut queue, next, s.clone());
                    }
                }
            }
        }
        scopes.remove(&addr).unwrap_or_else(LPooled::take)
    }

    fn member_needed_for_reclaim(&self, now: Instant, addr: SocketAddr) -> bool {
        if !self.groups.values().any(|g| {
            matches!(g.target, Target::Cluster(_)) && !g.published.read().is_empty()
        }) {
            return false;
        }
        let incoming = self.incoming_prefixes_for(now, addr, true);
        if incoming.is_empty() {
            return false;
        }
        let incoming_matches_path = |path: &Path| {
            incoming.iter().any(|ip| self.referral_prefix_matches_path(ip, path))
        };
        let probe_target = self.probe_target_for_member(now, addr);
        let probe_members = self.target_members(&probe_target);
        let referral_reaches_set =
            |ref_set: &MemberSet, target_set: &MemberSet, path: &Path| {
                let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
                let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
                for &m in ref_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
                while let Some(u) = queue.pop_front() {
                    if target_set.contains(&u) {
                        return true;
                    }
                    if let Some((_, next_set)) = self.member_live_referral(now, u, path) {
                        for &m in next_set.iter() {
                            if !visited.contains(&m) {
                                visited.push(m);
                                queue.push_back(m);
                            }
                        }
                    }
                }
                false
            };
        if let Some(con) = self.members.get(&addr)
            && !matches!(con.unavailable, Some(Unavailable::Failed(_)))
        {
            for (p, ref_set) in con.referred.live_entries(now) {
                for g in self.groups.values() {
                    let Target::Cluster(set) = &g.target else { continue };
                    let direct = set.shares_member(ref_set);
                    if g.published.read().keys().any(|k| {
                        self.referral_prefix_matches_path(&p, &k.path)
                            && incoming_matches_path(&k.path)
                            && self.probe_reaches_path(now, set, &probe_members, &k.path)
                            && (direct || referral_reaches_set(ref_set, set, &k.path))
                    }) {
                        return true;
                    }
                }
            }
        }
        let mut prefixes: LPooled<Vec<Path>> = LPooled::take();
        if let Some(ps) = self.referred_by.get(&addr) {
            prefixes.extend(ps.iter().cloned());
        }
        let in_live_referral = self
            .router
            .live_entries(now)
            .any(|(_, r)| r.addrs.iter().any(|(a, _)| *a == addr))
            || self.members.iter().any(|(&other, con)| {
                other != addr
                    && !matches!(con.unavailable, Some(Unavailable::Failed(_)))
                    && con.referred.live_entries(now).any(|(_, set)| set.contains(&addr))
            });
        if in_live_referral {
            for &m in probe_members.iter() {
                if m != addr
                    && let Some(ps) = self.referred_by.get(&m)
                {
                    for p in ps.iter() {
                        if !prefixes.contains(p) {
                            prefixes.push(p.clone());
                        }
                    }
                }
            }
        }
        let is_down = self
            .members
            .get(&addr)
            .is_some_and(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
        if is_down && !in_live_referral {
            prefixes.retain(|p| {
                !self.referred_by.iter().any(|(&other, ps)| {
                    other != addr
                        && self
                            .members
                            .get(&other)
                            .is_some_and(|c| c.unavailable.is_none())
                        && ps.contains(p)
                })
            });
        }
        if prefixes.is_empty() {
            return false;
        }
        let has_root = prefixes.iter().any(|p| &**p == "/");
        let incoming_has_root = incoming.iter().any(|ip| &**ip == "/");
        for g in self.groups.values() {
            let Target::Cluster(set) = &g.target else { continue };
            if set.contains(&addr) || *set == probe_members {
                continue;
            }
            let pub_map = g.published.read();
            if pub_map.is_empty() {
                continue;
            }
            if has_root && incoming_has_root {
                if pub_map.keys().any(|k| {
                    incoming_matches_path(&k.path)
                        && self.probe_reaches_path(now, set, &probe_members, &k.path)
                }) {
                    return true;
                }
                continue;
            }
            let mut covered: LPooled<Vec<SocketAddr>> = LPooled::take();
            let mut need_key_scan = false;
            let mut check_ref = |rp: &Path, ref_set: &MemberSet| -> bool {
                if !ref_set.shares_member(set) {
                    return false;
                }
                for &m in set.iter() {
                    if ref_set.contains(&m) && !covered.contains(&m) {
                        covered.push(m);
                    }
                }
                let out_ok = has_root || prefixes.iter().any(|p| Path::is_parent(p, rp));
                if !out_ok {
                    return false;
                }
                if incoming_matches_path(rp)
                    && self.probe_reaches_path(now, set, &probe_members, rp)
                {
                    return true;
                }
                if incoming.iter().any(|ip| Path::is_parent(rp, ip)) {
                    need_key_scan = true;
                }
                false
            };
            for (rp, r) in self.router.live_entries(now) {
                if *rp == self.default_ref.path {
                    continue;
                }
                if check_ref(rp, &MemberSet::from_referral(r)) {
                    return true;
                }
            }
            for (rp, s) in self.expired_referrals.iter() {
                if *rp == self.default_ref.path {
                    continue;
                }
                if check_ref(rp, s) {
                    return true;
                }
            }
            for con in self.members.values() {
                if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                    continue;
                }
                for (rp, s) in con.referred.live_entries(now) {
                    if rp == self.default_ref.path {
                        continue;
                    }
                    if check_ref(&rp, s) {
                        return true;
                    }
                }
            }
            let all_covered = covered.len() == set.0.len();
            if (!all_covered || need_key_scan)
                && pub_map.keys().any(|k| {
                    incoming_matches_path(&k.path)
                        && (has_root
                            || prefixes.iter().any(|p| Path::is_parent(p, &k.path)))
                        && self.probe_reaches_path(now, set, &probe_members, &k.path)
                })
            {
                return true;
            }
        }
        false
    }

    fn cluster_groups_sharing(&self, exp_set: &MemberSet) -> LPooled<Vec<GroupId>> {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && set.shares_member(exp_set)
                && !g.published.read().is_empty()
            {
                gids.push(g.id);
            }
        }
        gids
    }

    fn cluster_groups_for_expired_prefix(
        &self,
        exp_path: &Path,
        exp_set: &MemberSet,
    ) -> LPooled<Vec<GroupId>> {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            let Target::Cluster(set) = &g.target else { continue };
            let pub_map = g.published.read();
            if pub_map.is_empty() {
                continue;
            }
            if set.shares_member(exp_set)
                || pub_map
                    .keys()
                    .any(|k| self.referral_prefix_matches_path(exp_path, &k.path))
            {
                gids.push(g.id);
            }
        }
        gids
    }

    fn has_cluster_group_sharing(&self, exp_set: &MemberSet) -> bool {
        self.groups.values().any(|g| {
            matches!(&g.target, Target::Cluster(set) if set.shares_member(exp_set))
                && !g.published.read().is_empty()
        })
    }

    fn reap_idle_members(&mut self, now: Instant, out: &mut Vec<Output>) {
        self.reap_empty_groups();
        for con in self.members.values_mut() {
            if !con.has_possible_publish()
                || con.pending_cleanup_since.is_some_and(|since| {
                    now.saturating_duration_since(since) >= con.ttl()
                })
            {
                con.pending_cleanup_since = None;
            }
        }
        let mut to_remove: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&addr, con) in self.members.iter() {
            if self.default_set.contains(&addr) || con.in_flight > 0 {
                continue;
            }
            if !member_published_is_empty(&con.published) {
                continue;
            }
            if con.pending_cleanup_since.is_some() {
                continue;
            }
            if con.unavailable.is_some() && self.member_needed_for_grow(now, addr) {
                continue;
            }
            // CR claude for gemini: [bug/medium] A server whose referral is in use is
            // dropped, and its referral with it, so the next retry asks it again, for
            // ever and without a pause. It takes a parent whose servers disagree and a
            // child that is down: one refers the path to the child, the other accepts
            // it. The simulator stops after 20000 steps with no time passed. On real
            // sockets I only saw about one attempt a second, so I can't say that it
            // spins there. member_needed_for_reclaim doesn't keep the server, because
            // incoming_prefixes_for finds nothing that leads to it. Test:
            // sim_hammer_plans_and_disagreeing_starts, seed 21354. Fix, tried: also
            // continue here if con isn't Failed and has a live entry in referred whose
            // servers share a member with a Cluster group that has a path under it. It
            // must not keep a Failed server, or
            // a_server_that_is_gone_is_not_tried_for_good fails. That clears the seed
            // and adds no failure in 0..42000. (rv-client-67)
            if self.member_needed_for_reclaim(now, addr) {
                continue;
            }
            if self.waves.values().any(|w| self.target_members(&w.target).contains(&addr))
            {
                continue;
            }
            if self
                .pending_reclaim_probes
                .iter()
                .any(|p| self.target_members(&p.probe_target).contains(&addr))
            {
                continue;
            }
            to_remove.push(addr);
        }
        for addr in to_remove.drain(..) {
            if let Some(con) = self.members.remove(&addr)
                && let Some(con_id) = con.state.active_con()
            {
                self.con_to_member.remove(&con_id);
                out.push(Output::Close { con: con_id });
            }
            self.pending_shrinks.remove(&addr);
            if let Some(prefixes) = self.referred_by.remove(&addr) {
                for p in prefixes.iter() {
                    if *p != self.default_ref.path {
                        let still_watched = self.members.values().any(|c| {
                            !matches!(c.unavailable, Some(Unavailable::Failed(_)))
                                && c.referred.live_entries(now).any(|(cp, _)| cp == *p)
                        });
                        if !still_watched {
                            self.router.remove_path(p);
                        }
                    }
                }
            }
        }
        if !self.expired_referrals.is_empty() {
            let mut keep: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            let mut expired = mem::replace(&mut self.expired_referrals, LPooled::take());
            for (exp_path, exp_set) in expired.drain(..) {
                if self.has_cluster_group_sharing(&exp_set) {
                    keep.push((exp_path, exp_set));
                }
            }
            self.expired_referrals = keep;
        }
    }

    fn record_expired_gc(&mut self, gc: &[(Path, Arc<Referral>)]) {
        self.router.remove_expired(gc);
        for (exp_path, exp_ref) in gc {
            let exp_set = MemberSet::from_referral(exp_ref);
            let has_entries = self.has_cluster_group_sharing(&exp_set);
            if has_entries
                && !self
                    .expired_referrals
                    .iter()
                    .any(|(p, s)| p == exp_path && *s == exp_set)
            {
                self.expired_referrals.push((exp_path.clone(), exp_set));
            }
        }
    }

    fn route_path(&mut self, now: Instant, path: &Path) -> Target {
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        let found = self.router.lookup_path(now, path, &mut gc);
        if !gc.is_empty() {
            self.record_expired_gc(&gc);
        }
        match found {
            None => Target::Default,
            Some(r) => self.target_for_referral(&r),
        }
    }

    fn split_send_slot(&mut self, req_id: ReqId, idx: usize) -> ReqSlot {
        let entry = self.split_slots.entry((req_id, idx)).or_insert((1, false));
        entry.0 += 1;
        ReqSlot::Send(req_id, idx)
    }

    fn finish_slot(&mut self, slot: ReqSlot, reply: FromWrite, out: &mut Vec<Output>) {
        match slot {
            ReqSlot::Send(req_id, idx) => {
                if let Some(entry) = self.split_slots.get_mut(&(req_id, idx)) {
                    entry.0 -= 1;
                    let first = !entry.1;
                    entry.1 = true;
                    if entry.0 == 0 {
                        self.split_slots.remove(&(req_id, idx));
                    }
                    if !first {
                        return;
                    }
                }
                let done = if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    req.finished.push((idx, reply));
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_send_req(req_id, out);
                }
            }
            ReqSlot::Clear(req_id) => {
                let done = if let Some(req) = self.clear_reqs.get_mut(&req_id) {
                    if reply != FromWrite::Unpublished && req.first_err.is_none() {
                        req.first_err = Some(anyhow!(
                            "unexpected response to clear command {:?}",
                            reply
                        ));
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_clear_req(req_id, out);
                }
            }
        }
    }

    fn fail_slot(
        &mut self,
        slot: ReqSlot,
        err: Error,
        pub_info: Option<(&PubKey, u64)>,
        out: &mut Vec<Output>,
    ) {
        match slot {
            ReqSlot::Send(req_id, idx) => {
                if let Some(entry) = self.split_slots.get_mut(&(req_id, idx)) {
                    entry.0 -= 1;
                    let done = entry.0 == 0;
                    let settled = entry.1;
                    if done {
                        self.split_slots.remove(&(req_id, idx));
                    }
                    if !done || settled {
                        return;
                    }
                }
                let done = if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    if req.first_err.is_none() {
                        req.first_err = Some(err);
                    }
                    match pub_info {
                        Some((key, seq)) => req.failed_pubs.push((idx, key.clone(), seq)),
                        None => req.has_non_pub_err = true,
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_send_req(req_id, out);
                }
            }
            ReqSlot::Clear(req_id) => {
                let done = if let Some(req) = self.clear_reqs.get_mut(&req_id) {
                    if req.first_err.is_none() {
                        req.first_err = Some(err);
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_clear_req(req_id, out);
                }
            }
        }
    }

    fn complete_send_req(&mut self, req_id: ReqId, out: &mut Vec<Output>) {
        let Some(mut req) = self.send_reqs.remove(&req_id) else { return };
        if req.first_err.is_some()
            && !req.has_non_pub_err
            && !req.failed_pubs.is_empty()
            && req
                .failed_pubs
                .iter()
                .all(|(_, key, seq)| self.key_accepted_by_live_member(key, *seq))
        {
            req.first_err = None;
            for (idx, _, _) in req.failed_pubs.drain(..) {
                req.finished.push((idx, FromWrite::Published));
            }
        }
        let result = match req.first_err {
            Some(err) => Err(err),
            None => {
                req.finished.sort_by_key(|(idx, _)| *idx);
                let mut res = RAWFROMWRITEPOOL.take();
                res.extend(req.finished.drain(..).map(|(_, m)| m));
                Ok(res)
            }
        };
        out.push(Output::FinishSend { req: req_id, result });
    }

    fn complete_clear_req(&mut self, req_id: ReqId, out: &mut Vec<Output>) {
        let Some(req) = self.clear_reqs.remove(&req_id) else { return };
        let result = match req.first_err {
            Some(err) => Err(err),
            None => Ok(()),
        };
        out.push(Output::FinishClear { req: req_id, result });
    }

    fn launch_wave(
        &mut self,
        now: Instant,
        target: Target,
        hops: usize,
        excluded: LPooled<Vec<SocketAddr>>,
        mut items: LPooled<Vec<WaveItem>>,
        reclaim: Option<ReclaimState>,
        out: &mut Vec<Output>,
    ) {
        if items.is_empty() {
            return;
        }
        let target_members = self.target_members(&target);
        if target_members.is_empty() {
            for mut item in items.drain(..) {
                if let Some(slot) = item.req.take() {
                    let pub_info = PubKey::is_publish(&item.msg)
                        .then(|| item.key.as_ref().map(|k| (k, item.seq)))
                        .flatten();
                    self.fail_slot(slot, ResolverError::Unreachable.err(), pub_info, out);
                }
            }
            return;
        }
        let has_removal = items
            .iter()
            .any(|it| PubKey::is_unpublish(&it.msg) || matches!(it.msg, ToWrite::Clear));
        let mut wire = TOWRITEPOOL.take();
        for item in items.iter() {
            wire.push((item.seq, item.msg.clone()));
        }
        let wire = Arc::new(wire);
        let wave_id = WaveId::new();
        let record_outcomes = reclaim.is_none();
        let mut pending_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut lagged_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &addr in target_members.iter() {
            self.ensure_member(now, addr, false, out);
            let con = self.members.get_mut(&addr).unwrap();
            if con.lagged || con.queued.len() >= self.max_queue {
                con.lagged = true;
                if con.has_possible_publish() {
                    con.pending_clear = true;
                    con.pending_unpublish.clear();
                    if has_removal && con.pending_cleanup_since.is_none() {
                        con.pending_cleanup_since = Some(now);
                    }
                }
                lagged_members.push(addr);
            } else {
                con.in_flight += 1;
                con.queued.push_back(QueuedOp {
                    op: wave_id,
                    is_wave: true,
                    report_referred: false,
                    record_outcomes,
                    batch: wire.clone(),
                });
                pending_members.push(addr);
            }
        }
        if pending_members.is_empty() {
            let wave = Wave {
                target,
                hops,
                wire_op: 0,
                excluded,
                items,
                pending_members,
                reclaim,
            };
            self.handle_wave_err(now, wave, out);
            for addr in lagged_members.drain(..) {
                self.drive_member(now, addr, out);
            }
            return;
        }
        self.next_wire_op += 1;
        let wire_op = self.next_wire_op;
        for item in items.iter() {
            if matches!(item.msg, ToWrite::Clear) {
                for kf in self.in_flight_keys.values_mut() {
                    for &addr in pending_members.iter() {
                        if let Some((_, state)) =
                            kf.wire.iter_mut().find(|(a, _)| *a == addr)
                        {
                            *state = WireState::Unpublished;
                        }
                    }
                }
            } else if (PubKey::is_publish(&item.msg) || PubKey::is_unpublish(&item.msg))
                && let Some(key) = &item.key
            {
                let kf =
                    self.in_flight_keys.entry(key.clone()).or_insert_with(|| KeyFlight {
                        active_waves: 0,
                        last_counted_op: 0,
                        wire: SmallVec::new(),
                    });
                if kf.last_counted_op != wire_op {
                    kf.last_counted_op = wire_op;
                    kf.active_waves += 1;
                }
                let state = if PubKey::is_publish(&item.msg) {
                    WireState::Published { seq: item.seq, op: wire_op }
                } else {
                    WireState::Unpublished
                };
                for &addr in pending_members.iter() {
                    Self::set_wire_state(kf, addr, state);
                }
            }
        }
        let mut to_drive: LPooled<Vec<SocketAddr>> = LPooled::take();
        to_drive.extend_from_slice(&pending_members);
        to_drive.extend_from_slice(&lagged_members);
        self.waves.insert(
            wave_id,
            Wave { target, hops, wire_op, excluded, items, pending_members, reclaim },
        );
        for addr in to_drive.drain(..) {
            self.drive_member(now, addr, out);
        }
    }

    fn launch_waves_by_target(
        &mut self,
        now: Instant,
        mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>>,
        hops: usize,
        excluded: &[SocketAddr],
        out: &mut Vec<Output>,
    ) {
        if by_target.is_empty() {
            return;
        }
        let mut sorted: LPooled<Vec<(Target, LPooled<Vec<WaveItem>>)>> = LPooled::take();
        sorted.extend(by_target.drain());
        sorted.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (target, items) in sorted.drain(..) {
            let mut ex: LPooled<Vec<SocketAddr>> = LPooled::take();
            ex.extend_from_slice(excluded);
            self.launch_wave(now, target, hops, ex, items, None, out);
        }
    }

    fn has_active_shrink_probe(&self, from: &MemberSet, to: &Target) -> bool {
        self.waves.values().any(|w| {
            w.target == *to
                && w.items.iter().any(|it| {
                    matches!(&it.probe, ProbeKind::Shrink { old_set, .. } if old_set == from)
                })
        })
    }

    fn has_pending_grow_probe(&self, from: &MemberSet, member: SocketAddr) -> bool {
        self.waves.values().any(|w| {
            w.pending_members.contains(&member)
                && w.items.iter().any(|it| {
                    matches!(&it.probe, ProbeKind::Grow { old_set } if old_set == from)
                })
        })
    }

    fn has_pending_grow_probe_for_key(
        &self,
        from: &MemberSet,
        member: SocketAddr,
        key: &PubKey,
    ) -> bool {
        self.waves.values().any(|w| {
            w.pending_members.contains(&member) && w.items.iter().any(|it| {
                it.key.as_ref() == Some(key)
                    && matches!(&it.probe, ProbeKind::Grow { old_set } if old_set == from)
            })
        })
    }

    fn has_active_reclaim_probe(
        &self,
        from_group: GroupId,
        prefix: &Path,
        target: &Target,
        trigger: Option<SocketAddr>,
    ) -> bool {
        let in_waves = self.waves.values().any(|w| {
            w.target == *target
                && trigger.is_none_or(|a| w.pending_members.contains(&a))
                && w.reclaim
                    .as_ref()
                    .is_some_and(|rc| rc.from_group == from_group && rc.prefix == *prefix)
        });
        in_waves
            || self.pending_reclaim_probes.iter().any(|p| {
                p.from_group == from_group
                    && p.prefix == *prefix
                    && p.probe_target == *target
                    && trigger.is_none_or(|a| p.trigger == Some(a) || p.trigger.is_none())
            })
    }

    fn reclaim_target_busy(&self, probe_target: &Target) -> bool {
        let max_reclaim = MAX_ACTIVE_RECLAIM_PROBES.min((self.max_queue / 2).max(1));
        let max_queued = (self.max_queue / 2).max(1);
        let members = self.target_members(probe_target);
        members.iter().any(|m| {
            let member_busy = self.members.get(m).is_some_and(|c| {
                c.lagged || c.queued.len() >= max_queued || c.in_flight >= max_reclaim * 2
            });
            member_busy
                || self
                    .waves
                    .values()
                    .filter(|w| w.reclaim.is_some() && w.pending_members.contains(m))
                    .count()
                    >= max_reclaim
        })
    }

    fn drain_pending_reclaim_probes(&mut self, now: Instant, out: &mut Vec<Output>) {
        let mut remaining = self.pending_reclaim_probes.len();
        let mut i = 0;
        while remaining > 0 && i < self.pending_reclaim_probes.len() {
            remaining -= 1;
            if !self.reclaim_target_busy(&self.pending_reclaim_probes[i].probe_target) {
                let p = self.pending_reclaim_probes.remove(i).unwrap();
                let still_has = self
                    .groups
                    .get(&p.from_group)
                    .is_some_and(|g| !g.published.read().is_empty());
                if still_has {
                    self.launch_reclaim_probe_for(
                        now,
                        p.from_group,
                        p.prefix,
                        p.probe_target,
                        p.full_target.as_ref(),
                        p.trigger,
                        out,
                    );
                } else if let Some(cur_gid) =
                    self.desired.get(&p.sample_key).map(|m| m.group)
                {
                    let shares = self.groups.get(&cur_gid).is_some_and(|g| {
                        matches!(
                            &g.target,
                            Target::Cluster(s) if s.shares_member(&p.origin_set)
                        )
                    });
                    if shares {
                        self.launch_reclaim_probe_for(
                            now,
                            cur_gid,
                            p.prefix,
                            p.probe_target,
                            p.full_target.as_ref(),
                            p.trigger,
                            out,
                        );
                    }
                } else {
                    let mut gids = self.cluster_groups_sharing(&p.origin_set);
                    for gid in gids.drain(..) {
                        self.launch_reclaim_probe_for(
                            now,
                            gid,
                            p.prefix.clone(),
                            p.probe_target.clone(),
                            p.full_target.as_ref(),
                            p.trigger,
                            out,
                        );
                    }
                }
            } else {
                i += 1;
            }
        }
    }

    fn member_live_referral(
        &self,
        now: Instant,
        addr: SocketAddr,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        let con = self.members.get(&addr)?;
        if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
            return None;
        }
        let mount = con.mount.as_ref().unwrap_or(&self.default_ref.path);
        if let Some(found) = con.referred.lookup(now, mount, path) {
            return Some(found);
        }
        if let Some((set, exp)) = &con.parent_referred
            && exp.is_none_or(|t| t > now)
            && con.mount.as_ref().is_some_and(|m| !Path::is_parent(m, path))
        {
            return Some(("/", set));
        }
        None
    }

    fn resolve_live_referral_targets(
        &self,
        now: Instant,
        start: SocketAddr,
        path: &Path,
        excluded: &[SocketAddr],
        out: &mut LPooled<Vec<SocketAddr>>,
    ) {
        if self.member_live_referral(now, start, path).is_none() {
            if !excluded.contains(&start) && !out.contains(&start) {
                out.push(start);
            }
            return;
        }
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        visited.push(start);
        queue.push_back(start);
        while let Some(u) = queue.pop_front() {
            let Some((_, target)) = self.member_live_referral(now, u, path) else {
                continue;
            };
            for &t in target.iter() {
                if visited.contains(&t) {
                    continue;
                }
                if self.member_live_referral(now, t, path).is_some() {
                    visited.push(t);
                    queue.push_back(t);
                } else if !excluded.contains(&t) && !out.contains(&t) {
                    visited.push(t);
                    out.push(t);
                }
            }
        }
    }

    fn router_prefers_other_prefix(
        &self,
        now: Instant,
        path: &Path,
        r_path: &str,
    ) -> bool {
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        if let Some(found) = self.router.lookup_path(now, path, &mut gc) {
            found.path != self.default_ref.path
                && Path::levels(&found.path) > Path::levels(r_path)
        } else {
            false
        }
    }

    // CR claude for eric: [structure/high] Which servers should hold a path is decided
    // separately in finish_reclaim_wave, apply_member_referral, apply_shrink_accept,
    // collect_independent_reclaim_keepers and reconcile_cluster_membership, each from
    // part of what the client knows. Most of the bugs from (rv-client-27) on are two of
    // them disagreeing, and so are the lost paths that are left with (rv-client-66) and
    // (rv-client-67) fixed: NETIDX_SIM_HAMMER seeds 13935, 24704, 24854, 28645 and
    // 39908. Seed 76622 leaves an unpublished path on a server whose link was cut, and
    // I haven't found why. I would replace the five with one function that starts at
    // the client's own servers and follows the answer that each server last gave, as
    // walk_referrals does in the simulator, and then moves the path to that set. It is
    // a rewrite of the centre of this file, but the simulator can now check it in
    // seconds. The alternative is to go on fixing them one at a time.
    // finish_reclaim_wave is also about 475 deeply nested lines, as (rv-client-37) was.
    // (rv-client-70)
    fn any_live_referral_prefers_other_prefix(
        &self,
        now: Instant,
        path: &Path,
        r_path: &str,
    ) -> bool {
        if self.router_prefers_other_prefix(now, path, r_path) {
            return true;
        }
        let min_levels = Path::levels(r_path);
        self.members.keys().any(|&addr| {
            self.member_live_referral(now, addr, path)
                .is_some_and(|(p, _)| Path::levels(p) > min_levels)
                && self.member_reachable_for_path(now, addr, path)
        })
    }

    fn clear_member_referred(&mut self, addr: SocketAddr, path: &Path) {
        let default_path = &self.default_ref.path;
        if let Some(con) = self.members.get_mut(&addr) {
            let mount = con.mount.as_ref().unwrap_or(default_path);
            con.referred.clear_for_path(mount, path);
            // CR claude for gemini: [test-gap/low] Nothing fails without this, nor
            // without unpublish_stray in finish_reclaim_wave: not the unit tests, the
            // exhaustive scenarios, the socket tests or 7000 seeds. Either find a case
            // that needs each and test it, or remove them. (rv-client-71)
            if con.parent_referred.is_some()
                && con.mount.as_ref().is_some_and(|m| !Path::is_parent(m, path))
            {
                con.parent_referred = None;
            }
        }
    }

    fn remove_router_subtree(&mut self, now: Instant, prefix: &Path) {
        let mut stale: LPooled<Vec<Path>> = LPooled::take();
        for (p, _) in self.router.live_entries(now) {
            if *p != self.default_ref.path && Path::is_parent(prefix, p) {
                stale.push(p.clone());
            }
        }
        for p in stale.drain(..) {
            self.router.remove_path(&p);
        }
    }

    fn invalidate_reclaimed_router_prefix(
        &mut self,
        now: Instant,
        prefix: &Path,
        origin_set: &MemberSet,
    ) {
        let mut stale: LPooled<Vec<Path>> = LPooled::take();
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            if Path::is_parent(prefix, p)
                && (p != prefix || MemberSet::from_referral(r).shares_member(origin_set))
            {
                stale.push(p.clone());
            }
        }
        for p in stale.drain(..) {
            self.router.remove_path(&p);
        }
    }

    fn add_reclaim_keepers(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: &Path,
        skip_prefix: Option<&Path>,
        added: &[SocketAddr],
        origin_set: &MemberSet,
        out: &mut Vec<Output>,
    ) -> GroupId {
        let Some(from_set) =
            self.groups.get(&from_group).map(|g| self.target_members(&g.target))
        else {
            return from_group;
        };
        let mut new_only: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in added {
            if !from_set.contains(&m) && !new_only.contains(&m) {
                new_only.push(m);
            }
        }
        if new_only.is_empty() {
            return from_group;
        }
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                if Path::is_parent(prefix, &key.path)
                    && !skip_prefix.is_some_and(|sp| Path::is_parent(sp, &key.path))
                {
                    keys.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        if keys.is_empty() {
            return from_group;
        }
        let mut grouped: LPooled<
            AHashMap<MemberSet, LPooled<Vec<(PubKey, u64, ToWrite)>>>,
        > = LPooled::take();
        let mut eligible: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (key, seq, msg) in keys.drain(..) {
            eligible.clear();
            for &m in new_only.iter() {
                resolved.clear();
                self.resolve_live_referral_targets(now, m, &key.path, &[], &mut resolved);
                for &t in resolved.iter() {
                    if !from_set.contains(&t) && !eligible.contains(&t) {
                        eligible.push(t);
                    }
                }
            }
            if !eligible.is_empty() {
                let send_set = MemberSet::from_slice(&eligible);
                grouped
                    .entry(send_set)
                    .or_insert_with(LPooled::take)
                    .push((key, seq, msg));
            }
        }
        if grouped.is_empty() {
            return from_group;
        }
        let mut send_sets: LPooled<
            Vec<(MemberSet, LPooled<Vec<(PubKey, u64, ToWrite)>>)>,
        > = grouped.drain().collect();
        send_sets.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut last_group = from_group;
        let mut failed_from: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in from_set.iter() {
            if !self.default_set.contains(&m)
                && self
                    .members
                    .get(&m)
                    .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))))
            {
                failed_from.push(m);
            }
        }
        let mut combined: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (send_set, mut entries) in send_sets.drain(..) {
            combined.clear();
            combined.extend(from_set.iter().copied());
            combined.extend(send_set.iter().copied());
            let combined_set = MemberSet::from_slice(&combined);
            let to_target = self.target_for_set(combined_set.clone());
            if self.target_to_group.get(&to_target) == Some(&from_group) {
                continue;
            }
            let probe =
                if !failed_from.is_empty() && matches!(to_target, Target::Cluster(_)) {
                    ProbeKind::Shrink {
                        old_set: combined_set,
                        remove: MemberSet::from_slice(&failed_from),
                    }
                } else {
                    ProbeKind::None
                };
            let to_group = self.ensure_group(to_target);
            last_group = to_group;
            for &m in combined.iter() {
                if !origin_set.contains(&m) {
                    let entries =
                        self.pending_shrinks.entry(m).or_insert_with(LPooled::take);
                    if !entries.iter().any(|(p, s)| p == prefix && s == origin_set) {
                        entries.push((prefix.clone(), origin_set.clone()));
                    }
                }
            }
            let send_target = self.target_for_set(send_set);
            let wave_items = by_target.entry(send_target).or_insert_with(LPooled::take);
            for (key, seq, msg) in entries.drain(..) {
                self.next_hop_gen += 1;
                let hop_gen = self.next_hop_gen;
                if let Some(meta) = self.desired.get_mut(&key) {
                    meta.hop_gen = hop_gen;
                }
                self.move_desired_to_group(&key, to_group, None, None);
                dirty.push(key.path.clone());
                wave_items.push(WaveItem {
                    req: None,
                    seq,
                    msg,
                    key: Some(key),
                    hop_gen,
                    settled_for_caller: true,
                    probe: probe.clone(),
                });
            }
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_waves_by_target(now, by_target, 0, &[], out);
        if self.groups.get(&from_group).is_some_and(|g| !g.published.read().is_empty()) {
            from_group
        } else {
            last_group
        }
    }

    fn record_referred_prefix(&mut self, referrer: SocketAddr, r: &Referral) {
        if r.path == self.default_ref.path
            && MemberSet::from_referral(r).shares_member(&self.default_set)
        {
            return;
        }
        let prefixes = self.referred_by.entry(referrer).or_insert_with(LPooled::take);
        if !prefixes.contains(&r.path) {
            prefixes.push(r.path.clone());
        }
    }

    fn collect_independent_reclaim_keepers(
        &self,
        now: Instant,
        from_set: &MemberSet,
        accepted_set: &MemberSet,
        extra_keepers: &[SocketAddr],
        path: &Path,
        out: &mut LPooled<Vec<SocketAddr>>,
    ) {
        for &m in from_set.iter() {
            if accepted_set.contains(&m) || extra_keepers.contains(&m) || out.contains(&m)
            {
                continue;
            }
            let Some(con) = self.members.get(&m) else { continue };
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            if self.member_live_referral(now, m, path).is_some() {
                continue;
            }
            let default_keeper = self.default_set.contains(&m)
                && (Path::is_parent(self.member_mount(m), path)
                    || con
                        .parent_referred
                        .as_ref()
                        .is_none_or(|(_, exp)| exp.is_some_and(|e| now >= e)));
            // CR claude for gemini: [bug/high] A path is taken off a server that still
            // accepts it, because another server refers it further down. Say a middle
            // cluster of s3 and s4 is half restarted: s3 refers /a/b to s5 and s4 keeps
            // it. finish_reclaim_wave asks this which servers of the old set to keep.
            // The root still refers /a to s4, but
            // any_live_referral_prefers_other_prefix sees the longer /a/b that s3 gave,
            // and drops s4. Subscribers that ask s4 are told that the path doesn't
            // exist. A longer referral only overrides a shorter one given by the same
            // server, and member_live_referral has already chosen the longest of
            // ref_addr's. Test: sim_hammer_plans_and_disagreeing_starts, seeds 17078,
            // 17723, 18310, 19817 and 21661. Fix, tried: take the
            // any_live_referral_prefers_other_prefix test out of externally_referred.
            // That clears those five and adds no failure in 0..42000, and the unit
            // tests, the socket tests and eight of the exhaustive scenarios pass with
            // it. (rv-client-66)
            let externally_referred = !default_keeper
                && self.members.keys().any(|&ref_addr| {
                    !from_set.contains(&ref_addr)
                        && self.member_reachable_for_path(now, ref_addr, path)
                        && self.member_live_referral(now, ref_addr, path).is_some_and(
                            |(p, set)| {
                                set.contains(&m)
                                    && !self.any_live_referral_prefers_other_prefix(
                                        now, path, p,
                                    )
                            },
                        )
                });
            if default_keeper || externally_referred {
                out.push(m);
            }
        }
    }

    fn reclaim_group_prefix(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: &Path,
        accepted_target: &Target,
        extra_keepers: &[SocketAddr],
        excluded: &[SocketAddr],
        out: &mut Vec<Output>,
    ) {
        let Some((from_target, from_set)) = self
            .groups
            .get(&from_group)
            .map(|g| (g.target.clone(), self.target_members(&g.target)))
        else {
            return;
        };
        let accepted_set = self.target_members(accepted_target);
        let mut stale_paths: LPooled<Vec<Path>> = LPooled::take();
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            let r_set = MemberSet::from_referral(r);
            let remove_self = p == prefix
                && r_set.shares_member(&from_set)
                && (!r_set.shares_member(&accepted_set)
                    || r_set.iter().all(|m| from_set.contains(m)));
            let remove_descendant = p != prefix
                && Path::is_parent(prefix, p)
                && !r_set.shares_member(&accepted_set);
            let remove_ancestor = p != prefix
                && Path::is_parent(p, prefix)
                && !r_set.shares_member(&accepted_set)
                && !r_set.iter().any(|m| excluded.contains(m));
            if remove_self || remove_descendant || remove_ancestor {
                stale_paths.push(p.clone());
            }
        }
        for p in stale_paths.drain(..) {
            self.router.remove_path(&p);
        }
        if *prefix != self.default_ref.path {
            self.expired_referrals
                .retain(|(p, s)| !(p == prefix && s.shares_member(&from_set)));
        }
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                if Path::is_parent(prefix, &key.path) {
                    keys.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        if keys.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut indep: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (key, seq, msg) in keys.drain(..) {
            indep.clear();
            self.collect_independent_reclaim_keepers(
                now,
                &from_set,
                &accepted_set,
                extra_keepers,
                &key.path,
                &mut indep,
            );
            let routed = if extra_keepers.is_empty() && indep.is_empty() {
                self.route_path(now, &key.path)
            } else {
                let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                members.extend(accepted_set.iter().copied());
                members.extend_from_slice(extra_keepers);
                members.extend_from_slice(&indep);
                self.target_for_set(MemberSet::from_slice(&members))
            };
            if routed == from_target {
                continue;
            }
            let to_group = self.ensure_group(routed.clone());
            self.next_hop_gen += 1;
            let hop_gen = self.next_hop_gen;
            if let Some(meta) = self.desired.get_mut(&key) {
                meta.hop_gen = hop_gen;
            }
            self.move_desired_to_group(&key, to_group, None, None);
            dirty.push(key.path.clone());
            by_target.entry(routed).or_insert_with(LPooled::take).push(WaveItem {
                req: None,
                seq,
                msg,
                key: Some(key),
                hop_gen,
                settled_for_caller: true,
                probe: ProbeKind::None,
            });
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_waves_by_target(now, by_target, 0, &[], out);
    }

    fn replace_set_in_group_target(
        &self,
        from_group: GroupId,
        replaced: &MemberSet,
        with: &Target,
    ) -> Target {
        let Some(g) = self.groups.get(&from_group) else { return with.clone() };
        let from_set = self.target_members(&g.target);
        let with_set = self.target_members(with);
        let mut combined: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut kept_outside = false;
        for &m in from_set.iter() {
            if !replaced.contains(&m) {
                combined.push(m);
                if !with_set.contains(&m) {
                    kept_outside = true;
                }
            }
        }
        if !kept_outside {
            return with.clone();
        }
        for &m in with_set.iter() {
            if !combined.contains(&m) {
                combined.push(m);
            }
        }
        self.target_for_set(MemberSet::from_slice(&combined))
    }

    fn migrate_group_prefix(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: &Path,
        to_target: Target,
        respect_router: bool,
        out: &mut Vec<Output>,
    ) {
        if self.target_to_group.get(&to_target) == Some(&from_group) {
            return;
        }
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        let has_non_root_default =
            self.default_set.iter().any(|&m| &**self.member_mount(m) != "/");
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                let matches = if &**prefix == "/" && has_non_root_default {
                    self.referral_prefix_matches_path(prefix, &key.path)
                } else {
                    Path::is_parent(prefix, &key.path)
                };
                if matches
                    && (!respect_router
                        || !self.router_prefers_other_prefix(now, &key.path, prefix))
                {
                    keys.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        if keys.is_empty() {
            return;
        }
        let to_group = self.ensure_group(to_target.clone());
        let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        for (key, seq, msg) in keys.drain(..) {
            self.next_hop_gen += 1;
            let hop_gen = self.next_hop_gen;
            if let Some(meta) = self.desired.get_mut(&key) {
                meta.hop_gen = hop_gen;
            }
            self.move_desired_to_group(&key, to_group, None, None);
            dirty.push(key.path.clone());
            items.push(WaveItem {
                req: None,
                seq,
                msg,
                key: Some(key),
                hop_gen,
                settled_for_caller: true,
                probe: ProbeKind::None,
            });
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_wave(now, to_target, 0, LPooled::take(), items, None, out);
    }

    fn record_referral(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        r: &Arc<Referral>,
        out: &mut Vec<Output>,
    ) {
        self.record_referral_with_reconcile(now, referrer, r, true, None, out);
    }

    fn record_referral_with_reconcile(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        r: &Arc<Referral>,
        reconcile: bool,
        skip_reclaim_group: Option<GroupId>,
        out: &mut Vec<Output>,
    ) {
        let from_default = self.default_set.contains(&referrer);
        if !from_default
            && !self
                .groups
                .values()
                .any(|g| self.target_members(&g.target).contains(&referrer))
            && self.incoming_prefixes_for(now, referrer, true).is_empty()
        {
            return;
        }
        self.record_referral_auth(now, r, out);
        self.record_referred_prefix(referrer, r);
        let new_set = MemberSet::from_referral(r);
        let referrer_mount = self.member_mount(referrer).clone();
        let cacheable = r.path != referrer_mount && (&*r.path != "/" || from_default);
        let mut parent_target = None;
        let mut all_agree = true;
        let mut prev_set = None;
        let exp = r.ttl.map(|ttl| now + Duration::from_secs(ttl as u64));
        if cacheable {
            if let Some(con) = self.members.get_mut(&referrer) {
                prev_set = con.referred.insert(r.path.clone(), new_set.clone(), exp);
            }
            let pt = self.probe_target_for_member(now, referrer);
            let parent_members = self.target_members(&pt);
            all_agree = parent_members.iter().all(|&m| {
                if m == referrer {
                    return true;
                }
                match self.members.get(&m) {
                    Some(con)
                        if matches!(con.unavailable, Some(Unavailable::Failed(_))) =>
                    {
                        true
                    }
                    Some(con) if con.unavailable.is_none() => {
                        let same_mount = &*r.path != "/"
                            || con.mount.as_ref().unwrap_or(&self.default_ref.path)
                                == &referrer_mount;
                        same_mount && con.referred.matches_exact(now, &r.path, &new_set)
                    }
                    _ => false,
                }
            });
            parent_target = Some(pt);
            let parent_in_router = from_default
                || self.router.live_entries(now).any(|(p, rr)| {
                    *p != self.default_ref.path
                        && self.referral_prefix_matches_path(p, &r.path)
                        && rr.addrs.iter().any(|(a, _)| *a == referrer)
                });
            let router_mount_matches =
                &*r.path != "/" || referrer_mount == self.default_ref.path;
            if all_agree && parent_in_router && router_mount_matches {
                self.router.add_referral(
                    now,
                    &self.default_ref.path,
                    from_default,
                    r.clone(),
                );
            } else {
                self.remove_router_subtree(now, &r.path);
            }
        } else if &*r.path == "/"
            && let Some(con) = self.members.get_mut(&referrer)
        {
            con.parent_referred = Some((new_set.clone(), exp));
        }
        let new_target = self.target_for_set(new_set.clone());

        let mut unreferred_failed: LPooled<Vec<SocketAddr>> = LPooled::take();
        if let Some(old_set) = &prev_set {
            for &m in old_set.iter() {
                if !new_set.contains(&m)
                    && self.pending_shrinks.contains_key(&m)
                    && self.members.get(&m).is_some_and(|c| {
                        matches!(c.unavailable, Some(Unavailable::Failed(_)))
                    })
                {
                    unreferred_failed.push(m);
                }
            }
        }
        let referral_changed = prev_set.as_ref() != Some(&new_set);
        let mut replaced_sets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        if let Some(old_set) = prev_set
            && old_set != new_set
            && !old_set.shares_member(&new_set)
        {
            replaced_sets.push((r.path.clone(), old_set));
        }
        if !self.expired_referrals.is_empty() {
            self.expired_referrals.retain(|(exp_path, exp_set)| {
                if *exp_path == r.path {
                    if (!all_agree
                        || (*exp_set != new_set && !exp_set.shares_member(&new_set)))
                        && !replaced_sets
                            .iter()
                            .any(|(p, s)| p == exp_path && s == exp_set)
                    {
                        replaced_sets.push((exp_path.clone(), exp_set.clone()));
                    }
                    false
                } else {
                    true
                }
            });
        }
        for (exp_path, exp_set) in replaced_sets.drain(..) {
            let mut gids = self.cluster_groups_for_expired_prefix(&exp_path, &exp_set);
            for exp_gid in gids.drain(..) {
                let shares = self.groups.get(&exp_gid).is_some_and(|g| {
                    matches!(&g.target, Target::Cluster(s) if s.shares_member(&exp_set))
                });
                if all_agree {
                    if shares {
                        let dest = self.replace_set_in_group_target(
                            exp_gid,
                            &exp_set,
                            &new_target,
                        );
                        self.migrate_group_prefix(
                            now, exp_gid, &exp_path, dest, false, out,
                        );
                    } else {
                        self.launch_reclaim_probe(
                            now,
                            exp_gid,
                            exp_path.clone(),
                            new_target.clone(),
                            None,
                            out,
                        );
                    }
                } else if let Some(pt) = &parent_target {
                    self.launch_reclaim_probe(
                        now,
                        exp_gid,
                        exp_path.clone(),
                        pt.clone(),
                        Some(referrer),
                        out,
                    );
                }
            }
        }

        if cacheable && let Some(pt) = &parent_target {
            let parent_members = self.target_members(pt);
            let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
            for g in self.ordered_groups() {
                if let Target::Cluster(set) = &g.target
                    && skip_reclaim_group != Some(g.id)
                    && !self.has_active_reclaim_probe(g.id, &r.path, pt, Some(referrer))
                    && !set.contains(&referrer)
                    && !g.published.read().is_empty()
                    && (if all_agree {
                        set.iter().all(|m| parent_members.contains(m))
                    } else {
                        set.shares_member(&parent_members)
                    })
                {
                    gids.push(g.id);
                }
            }
            if !gids.is_empty() {
                if all_agree {
                    for gid in gids.drain(..) {
                        let all_failed = self
                            .groups
                            .get(&gid)
                            .is_some_and(|g| self.target_all_failed(&g.target));
                        if all_failed {
                            self.migrate_group_prefix(
                                now,
                                gid,
                                &r.path,
                                new_target.clone(),
                                false,
                                out,
                            );
                        }
                    }
                } else {
                    let added: LPooled<Vec<SocketAddr>> =
                        new_set.iter().copied().collect();
                    let skip = (&*r.path == "/").then(|| referrer_mount.clone());
                    for gid in gids.drain(..) {
                        self.add_reclaim_keepers(
                            now,
                            gid,
                            &r.path,
                            skip.as_ref(),
                            &added,
                            &new_set,
                            out,
                        );
                    }
                }
            }
        }

        if reconcile && cacheable && referral_changed {
            let parent_members = parent_target.as_ref().map(|pt| self.target_members(pt));
            let mut probes: LPooled<
                Vec<(GroupId, MemberSet, Target, PubKey, u64, ToWrite)>,
            > = LPooled::take();
            let mut probe_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            for g in self.ordered_groups() {
                let Target::Cluster(set) = &g.target else { continue };
                if *set == new_set
                    || set.contains(&referrer)
                    || parent_members.as_ref().is_some_and(|pm| set.shares_member(pm))
                {
                    continue;
                }
                let pub_map = g.published.read();
                if pub_map.is_empty() {
                    continue;
                }
                let found = pub_map.iter().find_map(|(k, (seq, msg))| {
                    if !self.referral_prefix_matches_path(&r.path, &k.path)
                        || (&*r.path == "/" && Path::is_parent(&referrer_mount, &k.path))
                        || !self.member_reachable_for_path(now, referrer, &k.path)
                    {
                        return None;
                    }
                    probe_members.clear();
                    for &m in new_set.iter() {
                        if set.contains(&m)
                            || self.has_pending_grow_probe_for_key(set, m, k)
                            || self.members.get(&m).is_some_and(|c| {
                                matches!(c.unavailable, Some(Unavailable::Failed(_)))
                            })
                            || self.member_live_referral(now, m, &k.path).is_some()
                        {
                            continue;
                        }
                        probe_members.push(m);
                    }
                    if probe_members.is_empty() {
                        return None;
                    }
                    let probe_target =
                        self.target_for_set(MemberSet::from_slice(&probe_members));
                    if self.has_active_reclaim_probe(g.id, &r.path, &probe_target, None) {
                        return None;
                    }
                    let origin = set.without_addrs(&probe_members);
                    let origin_set = if origin.is_empty() { set.clone() } else { origin };
                    Some((g.id, origin_set, probe_target, k.clone(), *seq, msg.clone()))
                });
                if let Some(p) = found {
                    probes.push(p);
                }
            }
            for (gid, origin_set, probe_target, key, seq, msg) in probes.drain(..) {
                self.dispatch_reclaim_probe(
                    now,
                    gid,
                    r.path.clone(),
                    origin_set,
                    probe_target,
                    None,
                    None,
                    key,
                    seq,
                    msg,
                    out,
                );
            }
        }

        if reconcile {
            self.reconcile_cluster_membership(now, &r.path, &new_set, out);
            for m in unreferred_failed.drain(..) {
                self.check_shrink_on_down(now, m, out);
            }
        }
    }

    fn reconcile_cluster_membership(
        &mut self,
        now: Instant,
        scope_path: &Path,
        new_set: &MemberSet,
        out: &mut Vec<Output>,
    ) {
        // Clear any pending shrink record for members that appear in `new_set`.
        for &m in new_set.iter() {
            if let Some(entries) = self.pending_shrinks.get_mut(&m) {
                entries.retain(|(p, s)| !(p == scope_path && s.shares_member(new_set)));
                if entries.is_empty() {
                    self.pending_shrinks.remove(&m);
                }
            }
        }
        // Reconcile existing referred clusters that share members with `new_set`:
        // - Added members (new_set \ old_set): probe them before growing `entry.target`.
        // - Removed members (old_set \ new_set): probe the surviving intersection so
        //   accepted paths drop failed members while split paths follow referrals.
        let mut matching: LPooled<Vec<(GroupId, MemberSet)>> = LPooled::take();
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && *set != *new_set
                && set.shares_member(new_set)
                && !g.published.read().is_empty()
            {
                matching.push((g.id, set.clone()));
            }
        }
        for (gid, old_set) in matching.drain(..) {
            let mut added_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            let mut pending_grow: LPooled<
                AHashMap<SocketAddr, LPooled<AHashSet<PubKey>>>,
            > = LPooled::take();
            for &m in new_set.iter() {
                if !old_set.contains(&m) {
                    added_members.push(m);
                    if self.has_pending_grow_probe(&old_set, m) {
                        let ks = pending_grow.entry(m).or_insert_with(LPooled::take);
                        for w in self.waves.values() {
                            if !w.pending_members.contains(&m) {
                                continue;
                            }
                            for it in w.items.iter() {
                                if let ProbeKind::Grow { old_set: w_old } = &it.probe
                                    && *w_old == old_set
                                    && let Some(k) = &it.key
                                {
                                    ks.insert(k.clone());
                                }
                            }
                        }
                    }
                }
            }
            let mut removed_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            let mut kept_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            for &m in old_set.iter() {
                if new_set.contains(&m) {
                    kept_members.push(m);
                } else {
                    removed_members.push(m);
                }
            }
            for &m in removed_members.iter() {
                let entries = self.pending_shrinks.entry(m).or_insert_with(LPooled::take);
                if !entries.iter().any(|(p, s)| p == scope_path && s == new_set) {
                    entries.push((scope_path.clone(), new_set.clone()));
                }
            }
            let added_target = (!added_members.is_empty())
                .then(|| Target::Cluster(MemberSet::from_slice(&added_members)));
            let kept_target = (!removed_members.is_empty())
                .then(|| self.target_for_set(MemberSet::from_slice(&kept_members)));
            let removed_set = (!removed_members.is_empty())
                .then(|| MemberSet::from_slice(&removed_members));

            let send_grow = added_target.is_some();
            let has_failed_removed = removed_members.iter().any(|m| {
                self.members
                    .get(m)
                    .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))))
            });
            let send_shrink = has_failed_removed
                && kept_target
                    .as_ref()
                    .is_some_and(|t| !self.has_active_shrink_probe(&old_set, t));
            if !send_grow && !send_shrink {
                continue;
            }

            let mut grow_by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
                LPooled::take();
            let mut shrink_items: LPooled<Vec<WaveItem>> = LPooled::take();
            let mut entries: LPooled<Vec<(PubKey, u64, ToWrite, u64)>> = LPooled::take();
            if let Some(g) = self.groups.get(&gid) {
                for (key, (seq, msg)) in g.published.read().iter() {
                    if Path::is_parent(scope_path, &key.path)
                        && !self.any_live_referral_prefers_other_prefix(
                            now, &key.path, scope_path,
                        )
                        && let Some(meta) = self.desired.get(key)
                    {
                        entries.push((key.clone(), *seq, msg.clone(), meta.hop_gen));
                    }
                }
            }
            for (key, seq, msg, hop_gen) in entries.drain(..) {
                if send_grow {
                    let mut eligible: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in added_members.iter() {
                        if self.member_live_referral(now, m, &key.path).is_none()
                            && !pending_grow.get(&m).is_some_and(|ks| ks.contains(&key))
                        {
                            eligible.push(m);
                        }
                    }
                    if !eligible.is_empty() {
                        let t = if eligible.len() == added_members.len() {
                            added_target.as_ref().unwrap().clone()
                        } else {
                            Target::Cluster(MemberSet::from_slice(&eligible))
                        };
                        grow_by_target.entry(t).or_insert_with(LPooled::take).push(
                            WaveItem {
                                req: None,
                                seq,
                                msg: msg.clone(),
                                key: Some(key.clone()),
                                hop_gen,
                                settled_for_caller: true,
                                probe: ProbeKind::Grow { old_set: old_set.clone() },
                            },
                        );
                    }
                }
                if send_shrink {
                    shrink_items.push(WaveItem {
                        req: None,
                        seq,
                        msg,
                        key: Some(key),
                        hop_gen,
                        settled_for_caller: true,
                        probe: ProbeKind::Shrink {
                            old_set: old_set.clone(),
                            remove: removed_set.as_ref().unwrap().clone(),
                        },
                    });
                }
            }
            self.launch_waves_by_target(now, grow_by_target, 0, &[], out);
            if let Some(t) = kept_target
                && !shrink_items.is_empty()
            {
                self.launch_wave(now, t, 0, LPooled::take(), shrink_items, None, out);
            }
        }
    }

    fn check_grow_on_up(&mut self, now: Instant, up: SocketAddr, out: &mut Vec<Output>) {
        let mut sets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        if self.default_set.contains(&up) {
            sets.push((Path::from("/"), self.default_set.clone()));
        }
        for (p, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if set.contains(&up) && !sets.iter().any(|(sp, ss)| sp == p && *ss == set) {
                sets.push((p.clone(), set));
            }
        }
        for (&addr, con) in self.members.iter() {
            if addr == up || matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (p, set) in con.referred.live_entries(now) {
                if set.contains(&up) && !sets.iter().any(|(sp, ss)| *sp == p && ss == set)
                {
                    sets.push((p, set.clone()));
                }
            }
        }
        for (scope_path, set) in sets.drain(..) {
            self.reconcile_cluster_membership(now, &scope_path, &set, out);
        }
    }

    // CR claude for gemini: [bug/medium] A server that is down and that nothing refers
    // to any more can stay in a path's group. The publisher then goes on being told
    // "resolver unreachable" for a path that every server lists (Told), or the client
    // goes on trying a server that it doesn't need (Quiet). One way there: the root
    // refuses the one path that is asked about when its child is removed, so the
    // child's servers are never dropped. Test: sim_hammer_plans_and_disagreeing_starts,
    // seeds 4628, 8479, 10805 and 23489 for Quiet and 11217 for Told, and past the
    // default range 30235, 30634 and 33119. No path is lost. I haven't tried a fix.
    // (rv-client-69)
    fn check_shrink_on_down(
        &mut self,
        now: Instant,
        down: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let mut subsets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        if !self.default_set.contains(&down) {
            subsets.push((Path::from("/"), self.default_set.clone()));
        }
        for (p, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if !set.contains(&down)
                && !subsets.iter().any(|(sp, ss)| sp == p && *ss == set)
            {
                subsets.push((p.clone(), set));
            }
        }
        for (&addr, con) in self.members.iter() {
            if addr == down || matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (p, set) in con.referred.live_entries(now) {
                if !set.contains(&down)
                    && !subsets.iter().any(|(sp, ss)| *sp == p && ss == set)
                {
                    subsets.push((p, set.clone()));
                }
            }
        }
        if let Some(pending) = self.pending_shrinks.get(&down) {
            for (p, set) in pending.iter() {
                if !set.contains(&down)
                    && !subsets.iter().any(|(sp, ss)| sp == p && ss == set)
                {
                    subsets.push((p.clone(), set.clone()));
                }
            }
        }
        for (scope_path, set) in subsets.drain(..) {
            self.reconcile_cluster_membership(now, &scope_path, &set, out);
        }
    }

    fn probe_target_for_member(&self, now: Instant, addr: SocketAddr) -> Target {
        if self.default_set.contains(&addr) {
            return Target::Default;
        }
        for (_, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if set.contains(&addr) {
                return self.target_for_set(set);
            }
        }
        for con in self.members.values() {
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (_, set) in con.referred.live_entries(now) {
                if set.contains(&addr) {
                    return self.target_for_set(set.clone());
                }
            }
            if let Some((set, exp)) = &con.parent_referred
                && exp.is_none_or(|e| now < e)
                && set.contains(&addr)
            {
                return self.target_for_set(set.clone());
            }
        }
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && set.contains(&addr)
            {
                return g.target.clone();
            }
        }
        Target::Cluster(MemberSet::from_slice(&[addr]))
    }

    fn launch_reclaim_probe(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        self.launch_reclaim_probe_for(
            now,
            from_group,
            prefix,
            probe_target,
            None,
            trigger,
            out,
        );
    }

    fn probe_reaches_path(
        &self,
        now: Instant,
        from_set: &MemberSet,
        probe_members: &MemberSet,
        path: &Path,
    ) -> bool {
        if probe_members.iter().any(|m| self.default_set.contains(m)) {
            return true;
        }
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            if !visited.contains(&m) {
                visited.push(m);
                queue.push_back(m);
            }
        }
        while let Some(u) = queue.pop_front() {
            if probe_members.contains(&u) {
                return true;
            }
            let Some(con) = self.members.get(&u) else { continue };
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            if let Some((_, next_set)) = self.member_live_referral(now, u, path) {
                for &m in next_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
                continue;
            }
            if from_set.contains(&u) && con.unavailable.is_none() {
                continue;
            }
            if let Some((parent_set, exp)) = &con.parent_referred
                && exp.is_none_or(|e| now < e)
            {
                for &m in parent_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
            }
            if self.default_set.contains(&u) {
                let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
                if let Some(r) = self.router.lookup_path(now, path, &mut gc)
                    && r.path != self.default_ref.path
                {
                    for (m, _) in r.addrs.iter() {
                        if !visited.contains(m) {
                            visited.push(*m);
                            queue.push_back(*m);
                        }
                    }
                }
            }
        }
        false
    }

    fn launch_reclaim_probe_for(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
        full_target: Option<&Target>,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        if self.target_to_group.get(&probe_target) == Some(&from_group)
            || self.has_active_reclaim_probe(from_group, &prefix, &probe_target, trigger)
        {
            return;
        }
        let from_set = match self.groups.get(&from_group) {
            Some(g) => self.target_members(&g.target),
            None => return,
        };
        let probe_members = self.target_members(&probe_target);
        let full_members = self.target_members(full_target.unwrap_or(&probe_target));
        let outside_full: LPooled<Vec<SocketAddr>> =
            from_set.iter().copied().filter(|m| !full_members.contains(m)).collect();
        if outside_full.is_empty() && probe_members.iter().all(|m| from_set.contains(m)) {
            return;
        }
        let origin_set = if outside_full.is_empty() {
            from_set.clone()
        } else {
            MemberSet::from_slice(&outside_full)
        };
        let sample = self.groups.get(&from_group).and_then(|g| {
            let map = g.published.read();
            let mut router_fallback = None;
            let mut fallback = None;
            for (key, (seq, msg)) in map.iter() {
                if self.referral_prefix_matches_path(&prefix, &key.path)
                    && self.probe_reaches_path(now, &from_set, &probe_members, &key.path)
                {
                    if !self
                        .any_live_referral_prefers_other_prefix(now, &key.path, &prefix)
                    {
                        return Some((key.clone(), *seq, msg.clone()));
                    }
                    if router_fallback.is_none()
                        && !self.router_prefers_other_prefix(now, &key.path, &prefix)
                    {
                        router_fallback = Some((key.clone(), *seq, msg.clone()));
                    }
                    if fallback.is_none() {
                        fallback = Some((key.clone(), *seq, msg.clone()));
                    }
                }
            }
            router_fallback.or(fallback)
        });
        let Some((key, seq, msg)) = sample else { return };
        self.dispatch_reclaim_probe(
            now,
            from_group,
            prefix,
            origin_set,
            probe_target,
            full_target,
            trigger,
            key,
            seq,
            msg,
            out,
        );
    }

    fn dispatch_reclaim_probe(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        origin_set: MemberSet,
        probe_target: Target,
        full_target: Option<&Target>,
        trigger: Option<SocketAddr>,
        key: PubKey,
        seq: u64,
        msg: ToWrite,
        out: &mut Vec<Output>,
    ) {
        if self.reclaim_target_busy(&probe_target) {
            if !self.pending_reclaim_probes.iter().any(|p| {
                p.from_group == from_group
                    && p.prefix == prefix
                    && p.probe_target == probe_target
                    && p.full_target.as_ref() == full_target
                    && trigger.is_none_or(|a| p.trigger == Some(a) || p.trigger.is_none())
            }) {
                self.pending_reclaim_probes.push_back(PendingReclaimProbe {
                    from_group,
                    sample_key: key,
                    origin_set,
                    prefix,
                    probe_target,
                    full_target: full_target.cloned(),
                    trigger,
                });
            }
            return;
        }
        let hop_gen = self.desired.get(&key).map(|m| m.hop_gen).unwrap_or(0);
        let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
        items.push(WaveItem {
            req: None,
            seq,
            msg,
            key: Some(key),
            hop_gen,
            settled_for_caller: true,
            probe: ProbeKind::Reclaim { from_group, prefix: prefix.clone() },
        });
        let reclaim = ReclaimState {
            from_group,
            prefix,
            origin_set,
            any_reply: false,
            still_owned: false,
            keep_from: false,
            served: false,
            served_by: LPooled::take(),
            accepted_by: LPooled::take(),
            kept_in_from: LPooled::take(),
            extra_keepers: LPooled::take(),
            referred_to: LPooled::take(),
        };
        self.launch_wave(
            now,
            probe_target,
            0,
            LPooled::take(),
            items,
            Some(reclaim),
            out,
        );
    }

    fn reclaim_prefixes_for(
        &self,
        now: Instant,
        probe_target: &Target,
    ) -> LPooled<Vec<Path>> {
        let mut base: LPooled<Vec<Path>> = LPooled::take();
        for &m in self.target_members(probe_target).iter() {
            if let Some(ps) = self.referred_by.get(&m) {
                for p in ps.iter() {
                    if !base.contains(p) {
                        base.push(p.clone());
                    }
                }
            }
        }
        if base.is_empty() {
            return base;
        }
        let mut all: LPooled<Vec<Path>> = LPooled::take();
        all.extend(base.iter().cloned());
        if *probe_target == Target::Default
            && &*self.default_ref.path != "/"
            && !all.contains(&self.default_ref.path)
            && base.iter().any(|bp| Path::is_parent(bp, &self.default_ref.path))
        {
            all.push(self.default_ref.path.clone());
        }
        for &m in self.target_members(probe_target).iter() {
            if let Some(mount) = self.members.get(&m).and_then(|c| c.mount.as_ref())
                && &**mount != "/"
                && !all.contains(mount)
                && base.iter().any(|bp| Path::is_parent(bp, mount))
            {
                all.push(mount.clone());
            }
        }
        for (p, _) in self.router.live_entries(now) {
            if *p != self.default_ref.path
                && !all.contains(p)
                && base.iter().any(|bp| Path::is_parent(bp, p))
            {
                all.push(p.clone());
            }
        }
        all
    }

    fn probe_reclaim_prefixes(
        &mut self,
        now: Instant,
        prefixes: &[Path],
        probe_target: Target,
        full_target: Option<&Target>,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        if prefixes.is_empty() {
            return;
        }
        let probe_members = self.target_members(&probe_target);
        let full_members = self.target_members(full_target.unwrap_or(&probe_target));
        let mut root_idx: Option<usize> = None;
        let mut prefix_map: LPooled<AHashMap<&str, usize>> = LPooled::take();
        for (idx, p) in prefixes.iter().enumerate() {
            if &**p == "/" {
                root_idx = Some(idx);
            } else {
                prefix_map.insert(&**p, idx);
            }
        }
        let mut matches: LPooled<Vec<(GroupId, usize, MemberSet, PubKey, u64, ToWrite)>> =
            LPooled::take();
        let mut group_best: LPooled<AHashMap<usize, (bool, PubKey, u64, ToWrite)>> =
            LPooled::take();
        for g in self.ordered_groups() {
            let Target::Cluster(from_set) = &g.target else { continue };
            if self.target_to_group.get(&probe_target) == Some(&g.id) {
                continue;
            }
            let outside_full: LPooled<Vec<SocketAddr>> =
                from_set.iter().copied().filter(|m| !full_members.contains(m)).collect();
            if outside_full.is_empty()
                && probe_members.iter().all(|m| from_set.contains(m))
            {
                continue;
            }
            let pub_map = g.published.read();
            if pub_map.is_empty() {
                continue;
            }
            let origin_set = if outside_full.is_empty() {
                from_set.clone()
            } else {
                MemberSet::from_slice(&outside_full)
            };
            group_best.clear();
            let mut unshadowed_count = 0_usize;
            let mut consider = |idx: usize,
                                key: &PubKey,
                                seq: u64,
                                msg: &ToWrite|
             -> bool {
                if group_best.get(&idx).is_some_and(|(unsh, _, _, _)| *unsh) {
                    return false;
                }
                if !self.router_prefers_other_prefix(now, &key.path, &prefixes[idx])
                    && self.probe_reaches_path(now, from_set, &probe_members, &key.path)
                {
                    let unsh = !self.any_live_referral_prefers_other_prefix(
                        now,
                        &key.path,
                        &prefixes[idx],
                    );
                    if unsh || !group_best.contains_key(&idx) {
                        group_best.insert(idx, (unsh, key.clone(), seq, msg.clone()));
                        return unsh;
                    }
                }
                false
            };
            for (key, (seq, msg)) in pub_map.iter() {
                if !prefix_map.is_empty() {
                    for anc in path_ancestors(&key.path) {
                        if let Some(&idx) = prefix_map.get(anc)
                            && consider(idx, key, *seq, msg)
                        {
                            unshadowed_count += 1;
                        }
                    }
                }
                if let Some(idx) = root_idx
                    && consider(idx, key, *seq, msg)
                {
                    unshadowed_count += 1;
                }
                if unshadowed_count == prefixes.len() {
                    break;
                }
            }
            let mut picked: LPooled<Vec<(usize, PubKey, u64, ToWrite)>> = group_best
                .drain()
                .map(|(idx, (_, key, seq, msg))| (idx, key, seq, msg))
                .collect();
            picked.sort_unstable_by_key(|(idx, _, _, _)| *idx);
            for (idx, key, seq, msg) in picked.drain(..) {
                matches.push((g.id, idx, origin_set.clone(), key, seq, msg));
            }
        }
        for (gid, idx, origin_set, key, seq, msg) in matches.drain(..) {
            let prefix = prefixes[idx].clone();
            if self.has_active_reclaim_probe(gid, &prefix, &probe_target, trigger) {
                continue;
            }
            self.dispatch_reclaim_probe(
                now,
                gid,
                prefix,
                origin_set,
                probe_target.clone(),
                full_target,
                trigger,
                key,
                seq,
                msg,
                out,
            );
        }
    }

    fn probe_reclaim_target(
        &mut self,
        now: Instant,
        probe_target: Target,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        let prefixes = self.reclaim_prefixes_for(now, &probe_target);
        self.probe_reclaim_prefixes(now, &prefixes, probe_target, None, trigger, out);
    }

    fn check_reclaim_on_up(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        probe_target: &Target,
        drop_from_router: bool,
        out: &mut Vec<Output>,
    ) {
        let prefixes = self.reclaim_prefixes_for(now, probe_target);
        self.probe_reclaim_prefixes(
            now,
            &prefixes,
            probe_target.clone(),
            None,
            Some(addr),
            out,
        );
        if drop_from_router {
            for prefix in prefixes.iter() {
                if *prefix != self.default_ref.path {
                    self.router.remove_path(prefix);
                }
            }
        }
        if self.default_set.contains(&addr) && !self.expired_referrals.is_empty() {
            let mut expired: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            expired.extend(self.expired_referrals.iter().cloned());
            for (exp_path, exp_set) in expired.drain(..) {
                let mut gids = self.cluster_groups_sharing(&exp_set);
                for gid in gids.drain(..) {
                    self.launch_reclaim_probe(
                        now,
                        gid,
                        exp_path.clone(),
                        Target::Default,
                        Some(addr),
                        out,
                    );
                }
            }
        }
    }

    fn probe_expired_referrals(
        &mut self,
        now: Instant,
        gc: &[(Path, Arc<Referral>)],
        out: &mut Vec<Output>,
    ) {
        for (exp_path, exp_ref) in gc {
            if *exp_path == self.default_ref.path {
                continue;
            }
            let exp_set = MemberSet::from_referral(exp_ref);
            if exp_set == self.default_set {
                continue;
            }
            let mut gids = self.cluster_groups_for_expired_prefix(exp_path, &exp_set);
            for gid in gids.drain(..) {
                self.launch_reclaim_probe(
                    now,
                    gid,
                    exp_path.clone(),
                    Target::Default,
                    None,
                    out,
                );
            }
        }
    }

    fn check_expired_referrals_on_accept(
        &mut self,
        now: Instant,
        accepted_target: &Target,
        path: &Path,
        out: &mut Vec<Output>,
    ) {
        if self.expired_referrals.is_empty() {
            return;
        }
        let accepted_set = self.target_members(accepted_target);
        let mut matched: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        let default_path = self.default_ref.path.clone();
        let mut keep_expired: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        let mut expired = mem::replace(&mut self.expired_referrals, LPooled::take());
        for (exp_path, exp_set) in expired.drain(..) {
            let under_child = exp_path != default_path
                && Path::is_parent(&exp_path, path)
                && !self.router_prefers_other_prefix(now, path, &exp_path);
            if under_child && exp_set != accepted_set {
                matched.push((exp_path, exp_set));
            } else {
                keep_expired.push((exp_path, exp_set));
            }
        }
        self.expired_referrals = keep_expired;
        for (exp_path, exp_set) in matched.drain(..) {
            let still_referred = self.members.keys().any(|&addr| {
                self.member_reachable_for_path(now, addr, path)
                    && self.member_live_referral(now, addr, path).is_some_and(
                        |(p, set)| p == &*exp_path && set.shares_member(&exp_set),
                    )
            });
            let mut gids = self.cluster_groups_sharing(&exp_set);
            for exp_gid in gids.drain(..) {
                if still_referred {
                    let added: LPooled<Vec<SocketAddr>> =
                        accepted_set.iter().copied().collect();
                    self.add_reclaim_keepers(
                        now, exp_gid, &exp_path, None, &added, &exp_set, out,
                    );
                } else if *accepted_target == Target::Default
                    && self.default_set.0.len() <= 1
                {
                    let dest = self.replace_set_in_group_target(
                        exp_gid,
                        &exp_set,
                        accepted_target,
                    );
                    self.migrate_group_prefix(now, exp_gid, &exp_path, dest, true, out);
                } else {
                    self.launch_reclaim_probe(
                        now,
                        exp_gid,
                        exp_path.clone(),
                        Target::Default,
                        None,
                        out,
                    );
                }
            }
        }
    }

    fn handle_default_changed(
        &mut self,
        now: Instant,
        new_ref: Arc<Referral>,
        out: &mut Vec<Output>,
    ) {
        let old_ref = self.default_ref.clone();
        let old_set = self.default_set.clone();
        let new_set = MemberSet::from_referral(&new_ref);
        let mut auth_changed: LPooled<Vec<(SocketAddr, Auth)>> = LPooled::take();
        for (addr, auth) in new_ref.addrs.iter() {
            self.known_auth.insert(*addr, auth.clone());
            if let Some(con) = self.members.get(addr)
                && con.auth != *auth
            {
                auth_changed.push((*addr, auth.clone()));
            }
        }
        self.default_ref = new_ref.clone();
        self.default_set = new_set.clone();
        if old_ref.path != new_ref.path {
            self.remove_router_subtree(now, &Path::from("/"));
            self.router.remove_path(&old_ref.path);
        }
        self.router.set_default(new_ref);
        for (addr, new_auth) in auth_changed.drain(..) {
            self.replace_member_auth(now, addr, new_auth, out);
        }
        if old_set == new_set {
            return;
        }

        let default_pub = self.groups[&self.default_group].published.clone();
        let has_removed = old_set.iter().any(|m| !new_set.contains(m));

        // Normalize any Cluster(new_default) back into `default_group` so it follows
        // future config reloads.
        if let Some(old_gid) =
            self.target_to_group.remove(&Target::Cluster(new_set.clone()))
            && let Some(old_g) = self.groups.remove(&old_gid)
        {
            for &addr in new_set.iter() {
                self.detach_group_from_member(addr, &old_g.published);
            }
            let mut moved: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
            for (k, (s, m)) in old_g.published.write().drain(..) {
                moved.push((k, s, m));
            }
            {
                let mut def_map = default_pub.write();
                for (k, s, m) in moved.drain(..) {
                    if let Some(meta) = self.desired.get_mut(&k)
                        && meta.group == old_gid
                    {
                        meta.group = self.default_group;
                        def_map.insert(k, (s, m));
                    }
                }
            }
            for &addr in new_set.iter() {
                if let Some(con) = self.members.get_mut(&addr)
                    && matches!(con.state, ConnState::Republishing { .. })
                {
                    con.repub_sent_keys.insert_member_published(&con.published);
                }
            }
        }

        // Snapshot default entries once for removed unpublishes, existing added members,
        // reprobe, and dirty error sync.
        let mut default_entries: LPooled<Vec<(PubKey, u64, ToWrite, u64)>> =
            LPooled::take();
        {
            let def_map = default_pub.read();
            for (key, (seq, msg)) in def_map.iter() {
                let hop_gen = self.desired.get(key).map(|m| m.hop_gen).unwrap_or(0);
                default_entries.push((key.clone(), *seq, msg.clone(), hop_gen));
            }
        }

        if !self.migrating.is_empty() {
            for (key, _, _, _) in default_entries.iter() {
                if let Some(holders) = self.migrating.get_mut(key) {
                    let mut joined: LPooled<Vec<SocketAddr>> = LPooled::take();
                    holders.retain(|a| {
                        if new_set.contains(a) {
                            joined.push(*a);
                            false
                        } else {
                            true
                        }
                    });
                    let empty = holders.is_empty();
                    for addr in joined.drain(..) {
                        if let Some(con) = self.members.get(&addr) {
                            con.published.write().holding.swap_remove(key);
                        }
                    }
                    if empty {
                        self.migrating.remove(key);
                    }
                }
            }
        }

        let mut removed_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        for &m in old_set.iter() {
            if !new_set.contains(&m) {
                self.detach_group_from_member(m, &default_pub);
                if let Some(con) = self.members.get_mut(&m) {
                    for (key, seq, _, _) in default_entries.iter() {
                        con.refused.remove(key);
                        removed_unpubs.push((m, key.clone(), *seq));
                    }
                }
            }
        }

        let mut existing_added: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in new_set.iter() {
            if !old_set.contains(&m) {
                let existed = self.members.contains_key(&m);
                if existed {
                    self.attach_group_to_member(m, &default_pub);
                    if !has_removed && !default_entries.is_empty() {
                        existing_added.push(m);
                    }
                } else {
                    self.ensure_member(now, m, !has_removed, out);
                }
            }
        }

        self.unpublish_batch(now, &mut removed_unpubs, out);

        for m in existing_added.drain(..) {
            let mut batch = TOWRITEPOOL.take();
            for (_, seq, msg, _) in default_entries.iter() {
                batch.push((*seq, msg.clone()));
            }
            self.send_fire_and_forget(now, m, batch, out);
        }

        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut reprobe: LPooled<Vec<WaveItem>> = LPooled::take();
        for (key, seq, msg, hop_gen) in default_entries.drain(..) {
            dirty.push(key.path.clone());
            if has_removed {
                reprobe.push(WaveItem {
                    req: None,
                    seq,
                    msg,
                    key: Some(key),
                    hop_gen,
                    settled_for_caller: true,
                    probe: ProbeKind::None,
                });
            }
        }
        if !reprobe.is_empty() {
            self.launch_wave(
                now,
                Target::Default,
                0,
                LPooled::take(),
                reprobe,
                None,
                out,
            );
        }
        let mut inherited: LPooled<Vec<Path>> = LPooled::take();
        for &m in old_set.iter() {
            if let Some(ps) = self.referred_by.get(&m) {
                for p in ps.iter() {
                    if !inherited.contains(p) {
                        inherited.push(p.clone());
                    }
                }
            }
            if !new_set.contains(&m) {
                self.referred_by.remove(&m);
                self.clear_all_member_referrals(now, m, out);
            }
        }
        self.reconcile_cluster_membership(now, &Path::from("/"), &new_set, out);
        if has_removed {
            let mut live_refs: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            for (p, r) in self.router.live_entries(now) {
                if *p != self.default_ref.path {
                    let set = MemberSet::from_referral(r);
                    if !live_refs.iter().any(|(lp, ls)| lp == p && *ls == set) {
                        live_refs.push((p.clone(), set));
                    }
                }
            }
            for &m in new_set.iter() {
                if let Some(con) = self.members.get(&m)
                    && !matches!(con.unavailable, Some(Unavailable::Failed(_)))
                {
                    for (p, set) in con.referred.live_entries(now) {
                        if !live_refs.iter().any(|(lp, ls)| *lp == p && ls == set) {
                            live_refs.push((p, set.clone()));
                        }
                    }
                }
            }
            for (p, set) in live_refs.drain(..) {
                self.reconcile_cluster_membership(now, &p, &set, out);
            }
        }
        if !inherited.is_empty() {
            for &m in new_set.iter() {
                let ps = self.referred_by.entry(m).or_insert_with(LPooled::take);
                for p in inherited.iter() {
                    if !ps.contains(p) {
                        ps.push(p.clone());
                    }
                }
            }
            self.probe_reclaim_target(now, Target::Default, None, out);
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.reap_idle_members(now, out);
    }

    fn member_holds_key(&self, addr: SocketAddr, key: &PubKey) -> bool {
        self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr))
            || self.migrating.get(key).is_some_and(|h| h.contains(&addr))
    }

    fn note_member_reply(
        &mut self,
        addr: SocketAddr,
        key: &PubKey,
        reply: &FromWrite,
        dirty: &mut LPooled<Vec<Path>>,
    ) -> bool {
        let holds = self.member_holds_key(addr, key);
        match refusal(addr, &key.path, reply) {
            Some(e) => {
                if holds {
                    if let Some(con) = self.members.get_mut(&addr)
                        && con.refused.insert(key.clone(), e) != Some(e)
                    {
                        dirty.push(key.path.clone());
                    }
                    if e == PublishError::Denied {
                        self.clear_member_referred(addr, &key.path);
                    }
                } else if let Some(con) = self.members.get_mut(&addr) {
                    con.refused.remove(key);
                }
                !matches!(e, PublishError::Denied | PublishError::InvalidPath)
            }
            None => {
                if let Some(con) = self.members.get_mut(&addr)
                    && con.refused.remove(key).is_some()
                {
                    dirty.push(key.path.clone());
                }
                if holds {
                    self.clear_member_referred(addr, &key.path);
                }
                false
            }
        }
    }

    fn clear_all_member_referrals(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let mut dropped: LPooled<Vec<SocketAddr>> = LPooled::take();
        if let Some(con) = self.members.get_mut(&addr) {
            for (_, set) in con.referred.live_entries(now) {
                for &m in set.iter() {
                    if !dropped.contains(&m) {
                        dropped.push(m);
                    }
                }
            }
            if let Some((set, _)) = &con.parent_referred {
                for &m in set.iter() {
                    if !dropped.contains(&m) {
                        dropped.push(m);
                    }
                }
            }
            con.referred.clear();
            con.parent_referred = None;
        }
        for m in dropped.drain(..) {
            if self.pending_shrinks.contains_key(&m)
                && self.members.get(&m).is_some_and(|c| {
                    matches!(c.unavailable, Some(Unavailable::Failed(_)))
                })
            {
                self.check_shrink_on_down(now, m, out);
            }
        }
    }

    fn on_member_ready(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        republished: bool,
        out: &mut Vec<Output>,
    ) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        let prev = con.unavailable.take();
        let was_failed = matches!(prev, Some(Unavailable::Failed(_)));
        con.pending_cleanup_since = None;
        if prev.is_some() || republished {
            let reconnected = !matches!(prev, Some(Unavailable::Pending));
            if !republished && (reconnected || was_failed) {
                self.clear_all_member_referrals(now, addr, out);
            }
            self.on_member_up(now, addr, out);
            self.check_grow_on_up(now, addr, out);
            let probe_target = self.probe_target_for_member(now, addr);
            if reconnected
                || was_failed
                || self.has_reclaim_prefixes_for(&probe_target)
                || !self.expired_referrals.is_empty()
            {
                self.check_reclaim_on_up(
                    now,
                    addr,
                    &probe_target,
                    reconnected || was_failed,
                    out,
                );
            }
            self.sync_member_paths(addr, out);
            self.drain_pending_reclaim_probes(now, out);
            self.reap_idle_members(now, out);
        }
        if self.members.contains_key(&addr) {
            self.drive_member(now, addr, out);
        }
    }

    fn on_member_down(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        reason: PublishError,
        out: &mut Vec<Output>,
    ) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.unavailable == Some(Unavailable::Failed(reason)) {
            return;
        }
        let was_down = matches!(con.unavailable, Some(Unavailable::Failed(_)));
        con.unavailable = Some(Unavailable::Failed(reason));
        self.schedule_down_retries_for(now, addr);
        self.check_shrink_on_down(now, addr, out);
        if !was_down {
            let full_target = self.probe_target_for_member(now, addr);
            let mut live: LPooled<Vec<SocketAddr>> = LPooled::take();
            for &m in self.target_members(&full_target).iter() {
                let failed = self.members.get(&m).is_some_and(|c| {
                    matches!(c.unavailable, Some(Unavailable::Failed(_)))
                });
                if !failed {
                    live.push(m);
                }
            }
            if !live.is_empty() {
                let prefixes = self.reclaim_prefixes_for(now, &full_target);
                let ask_target = self.target_for_set(MemberSet::from_slice(&live));
                self.probe_reclaim_prefixes(
                    now,
                    &prefixes,
                    ask_target,
                    Some(&full_target),
                    None,
                    out,
                );
            }
        }
        self.sync_member_paths(addr, out);
        self.reap_idle_members(now, out);
    }

    fn handle_connected(
        &mut self,
        now: Instant,
        con_id: ConId,
        ttl: u64,
        ttl_expired: bool,
        mount: Option<Path>,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.get(&con_id).copied() else { return };
        let mount_mismatches_default = {
            let Some(con) = self.members.get_mut(&addr) else { return };
            if con.state != ConnState::Opening(con_id) {
                return;
            }
            if mount.is_some() {
                con.mount = mount;
            }
            self.default_set.contains(&addr)
                && con.mount.as_ref().is_some_and(|m| *m != self.default_ref.path)
        };
        if mount_mismatches_default
            && let Some(m) = self.members.get(&addr).and_then(|c| c.mount.clone())
        {
            let mut stale: LPooled<Vec<Path>> = LPooled::take();
            for (p, _) in self.router.live_entries(now) {
                if *p != self.default_ref.path && Path::is_parent(p, &m) {
                    stale.push(p.clone());
                }
            }
            for p in stale.drain(..) {
                self.router.remove_path(&p);
            }
        }
        let Some(con) = self.members.get_mut(&addr) else { return };
        if ttl_expired {
            con.sent_keys.clear();
        }
        let republished = ttl_expired || con.degraded;
        if !republished {
            info!("connected to resolver {:?} for write", addr);
            con.state = ConnState::Ready(con_id);
            con.hb_interval = Duration::from_secs(max(1, ttl / 2));
            con.linger_interval = Duration::from_secs(max(1, ttl / 10));
            con.heartbeat_at = now + con.hb_interval;
            con.disconnect_at = Some(now + con.linger_interval);
            con.retry_attempts = 0;
            con.retry_at = None;
            self.on_member_ready(now, addr, false, out);
            return;
        }
        if !matches!(con.unavailable, Some(Unavailable::Pending)) {
            self.clear_all_member_referrals(now, addr, out);
        }
        let Some(con) = self.members.get_mut(&addr) else { return };
        let mut prefix = RAWTOWRITEPOOL.take();
        let has_pending_clear = con.pending_clear;
        if has_pending_clear {
            prefix.push(ToWrite::Clear);
        }
        for msg in con.pending_unpublish.values() {
            prefix.push(msg.clone());
        }
        let n_retry = prefix.len();
        let pub_empty = member_published_is_empty(&con.published);
        if n_retry == 0 && pub_empty {
            if con.degraded {
                prefix.push(ToWrite::Clear);
                let op = WaveId::new();
                let published = con.published.clone();
                con.repub_sent_keys.clear();
                con.state = ConnState::Republishing {
                    con: con_id,
                    op,
                    ttl,
                    n_prefix: 1,
                    sent_clear: true,
                };
                out.push(Output::Republish { con: con_id, op, prefix, published });
            } else {
                info!("connected to resolver {:?} for write", addr);
                con.state = ConnState::Ready(con_id);
                con.hb_interval = Duration::from_secs(max(1, ttl / 2));
                con.linger_interval = Duration::from_secs(max(1, ttl / 10));
                con.heartbeat_at = now + con.hb_interval;
                con.disconnect_at = Some(now + con.linger_interval);
                con.retry_attempts = 0;
                con.retry_at = None;
                self.on_member_ready(now, addr, true, out);
            }
            return;
        }
        let op = WaveId::new();
        let published = con.published.clone();
        con.repub_sent_keys.clear();
        con.repub_sent_keys.insert_member_published(&published);
        con.state = ConnState::Republishing {
            con: con_id,
            op,
            ttl,
            n_prefix: n_retry,
            sent_clear: has_pending_clear,
        };
        out.push(Output::Republish { con: con_id, op, prefix, published });
    }

    fn handle_republish_replies(
        &mut self,
        now: Instant,
        con_id: ConId,
        op: WaveId,
        prefix_replies: GPooled<Vec<FromWrite>>,
        mut replies: GPooled<Vec<(PubKey, u64, FromWrite)>>,
        accepted: bool,
        complete: bool,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.get(&con_id).copied() else { return };
        let (ttl, n_prefix, sent_clear) = match self.members.get(&addr) {
            Some(con) => match con.state {
                ConnState::Republishing {
                    con: c,
                    op: expected,
                    ttl,
                    n_prefix,
                    sent_clear,
                } if c == con_id && expected == op => (ttl, n_prefix, sent_clear),
                _ => return,
            },
            None => return,
        };
        let mut settled_prefix = 0_usize;
        let mut prefix_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        for r in prefix_replies.iter() {
            match r {
                FromWrite::Unpublished => settled_prefix += 1,
                FromWrite::Referral(raw) => {
                    settled_prefix += 1;
                    if !raw.addrs.iter().any(|(a, _)| *a == addr) {
                        let r_val = Referral::from(raw.clone());
                        if !prefix_refs.iter().any(|prev| referral_same(prev, &r_val)) {
                            prefix_refs.push(Arc::new(r_val));
                        }
                    }
                }
                other => warn!(
                    "republish unexpected response to retry {:?} from resolver {:?}",
                    other, addr
                ),
            }
        }
        let all_prefix_settled = settled_prefix == n_prefix;
        let cleared_on_server = all_prefix_settled && sent_clear;
        if all_prefix_settled
            && n_prefix > 0
            && let Some(con) = self.members.get_mut(&addr)
            && !con.lagged
        {
            if sent_clear {
                con.pending_clear = false;
                con.pending_unpublish.clear();
            } else {
                let mut done: LPooled<Vec<PubKey>> = LPooled::take();
                done.extend(con.pending_unpublish.keys().cloned());
                for k in done.drain(..) {
                    con.sent_keys.remove(&k);
                }
                con.pending_unpublish.clear();
            }
        }

        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut referred = REFERRED.take();
        let mut seen_refused: LPooled<AHashSet<PubKey>> = LPooled::take();
        let mut rejected_keys: LPooled<Vec<PubKey>> = LPooled::take();
        let mut all_pub_settled = true;
        let mut pub_accepted = accepted;

        for (key, seq, reply) in replies.drain(..) {
            if let FromWrite::Referral(r) = reply {
                rejected_keys.push(key.clone());
                if let Some(con) = self.members.get_mut(&addr)
                    && con.refused.remove(&key).is_some()
                {
                    dirty.push(key.path.clone());
                }
                referred.push((key, seq, Referral::from(r)));
            } else {
                if reply == FromWrite::Denied {
                    rejected_keys.push(key.clone());
                } else {
                    pub_accepted = true;
                }
                let unsettled = self.note_member_reply(addr, &key, &reply, &mut dirty);
                if unsettled {
                    all_pub_settled = false;
                }
                if self.members.get(&addr).is_some_and(|c| c.refused.contains_key(&key)) {
                    seen_refused.insert(key);
                }
            }
        }

        if complete {
            if let Some(con) = self.members.get_mut(&addr) {
                if !con.refused.is_empty() {
                    let mut cleared: LPooled<Vec<PubKey>> = LPooled::take();
                    for k in con.refused.keys() {
                        if !seen_refused.contains(k) {
                            cleared.push(k.clone());
                        }
                    }
                    for k in cleared.drain(..) {
                        con.refused.remove(&k);
                        dirty.push(k.path);
                    }
                }
                con.degraded = !(all_prefix_settled && all_pub_settled);
                con.state = ConnState::Ready(con_id);
                con.hb_interval = Duration::from_secs(max(1, ttl / 2));
                con.linger_interval = Duration::from_secs(max(1, ttl / 10));
                con.heartbeat_at = now + con.hb_interval;
                con.disconnect_at = Some(now + con.linger_interval);
                con.retry_attempts = 0;
                con.retry_at = None;
                let repub = mem::replace(&mut con.repub_sent_keys, SentKeys::Empty);
                if cleared_on_server {
                    con.sent_keys = if pub_accepted { repub } else { SentKeys::Empty };
                } else if pub_accepted {
                    con.sent_keys.merge(repub);
                }
                for k in rejected_keys.iter() {
                    con.sent_keys.remove(k);
                }
                if !con.has_possible_publish() {
                    con.pending_clear = false;
                    con.pending_unpublish.clear();
                }
                info!(
                    "connected to resolver {:?} for write degraded: {}",
                    addr, con.degraded
                );
            }
        } else if let Some(con) = self.members.get_mut(&addr) {
            con.degraded = true;
            let repub = mem::replace(&mut con.repub_sent_keys, SentKeys::Empty);
            if pub_accepted || !repub.is_empty() {
                con.sent_keys.merge(repub);
            }
            for k in rejected_keys.iter() {
                con.sent_keys.remove(k);
            }
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        for r in prefix_refs.drain(..) {
            self.record_referral(now, addr, &r, out);
        }
        if !referred.is_empty() {
            self.handle_member_referred(now, addr, referred, out);
        }
        if complete {
            self.on_member_ready(now, addr, true, out);
        }
    }

    fn handle_replies(
        &mut self,
        now: Instant,
        con_id: ConId,
        op: WaveId,
        replies: GPooled<Vec<FromWrite>>,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.get(&con_id).copied() else { return };
        let queued = {
            let Some(con) = self.members.get_mut(&addr) else { return };
            if con.state != ConnState::Ready(con_id) {
                return;
            }
            match con.in_flight_op.take() {
                Some(InFlightOp::Heartbeat { op: hb_op }) if hb_op == op => {
                    con.retry_attempts = 0;
                    con.retry_at = None;
                    self.drive_member(now, addr, out);
                    return;
                }
                Some(InFlightOp::Batch(q)) if q.op == op => {
                    con.retry_attempts = 0;
                    con.retry_at = None;
                    q
                }
                other => {
                    con.in_flight_op = other;
                    return;
                }
            }
        };

        let mut confirmed_unpubs: LPooled<Vec<PubKey>> = LPooled::take();
        let mut unpub_holding_check: LPooled<Vec<(usize, PubKey)>> = LPooled::take();
        let mut clear_holding_check: Option<usize> = None;
        if let Some(con) = self.members.get_mut(&addr) {
            for (idx, ((_, msg), rx)) in
                queued.batch.iter().zip(replies.iter()).enumerate()
            {
                match msg {
                    ToWrite::Clear if *rx == FromWrite::Unpublished => {
                        con.sent_keys.clear();
                        clear_holding_check = Some(idx);
                    }
                    _ if PubKey::is_publish(msg) => {
                        if let Some(k) = PubKey::from_write(msg) {
                            if matches!(rx, FromWrite::Referral(_) | FromWrite::Denied) {
                                con.sent_keys.remove(&k);
                            } else {
                                con.sent_keys.insert(k);
                            }
                        }
                    }
                    _ if PubKey::is_unpublish(msg)
                        && matches!(
                            rx,
                            FromWrite::Unpublished | FromWrite::Referral(_)
                        ) =>
                    {
                        if let Some(k) = PubKey::from_write(msg) {
                            con.sent_keys.remove(&k);
                            confirmed_unpubs.push(k.clone());
                            unpub_holding_check.push((idx, k));
                        }
                    }
                    _ => (),
                }
            }
        }
        if clear_holding_check.is_some() || !unpub_holding_check.is_empty() {
            let mut holding_dirty: LPooled<Vec<Path>> = LPooled::take();
            let has_later_pub = |this: &Self, after_idx: usize, k: &PubKey| {
                queued.batch[after_idx + 1..].iter().any(|(_, m)| {
                    PubKey::is_publish(m) && PubKey::from_write(m).as_ref() == Some(k)
                }) || this.members.get(&addr).is_some_and(|con| {
                    con.queued.iter().any(|q| {
                        q.batch.iter().any(|(_, m)| {
                            PubKey::is_publish(m)
                                && PubKey::from_write(m).as_ref() == Some(k)
                        })
                    })
                })
            };
            if let Some(clear_idx) = clear_holding_check {
                let held_keys: LPooled<Vec<PubKey>> = self
                    .members
                    .get(&addr)
                    .map(|c| c.published.read().holding.keys().cloned().collect())
                    .unwrap_or_else(LPooled::take);
                for k in held_keys.iter() {
                    if !has_later_pub(self, clear_idx, k)
                        && self.remove_from_holding(addr, k)
                    {
                        holding_dirty.push(k.path.clone());
                    }
                }
            }
            for (idx, k) in unpub_holding_check.drain(..) {
                if !has_later_pub(self, idx, &k) && self.remove_from_holding(addr, &k) {
                    holding_dirty.push(k.path);
                }
            }
            if !holding_dirty.is_empty() {
                self.sync_paths_errors(holding_dirty.drain(..), out);
            }
        }
        if queued.record_outcomes {
            let mut dirty: LPooled<Vec<Path>> = LPooled::take();
            let mut referred =
                if queued.report_referred { Some(REFERRED.take()) } else { None };
            let mut unpub_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
            let mut became_degraded = false;
            for ((seq, msg), rx) in queued.batch.iter().zip(replies.iter()) {
                match msg {
                    ToWrite::Publish(_)
                    | ToWrite::PublishDefault(_)
                    | ToWrite::PublishWithFlags(_, _)
                    | ToWrite::PublishDefaultWithFlags(_, _) => {
                        let key = PubKey::from_write(msg).unwrap();
                        if let FromWrite::Referral(r) = rx {
                            if let Some(con) = self.members.get_mut(&addr)
                                && con.refused.remove(&key).is_some()
                            {
                                dirty.push(key.path.clone());
                            }
                            if let Some(referred) = referred.as_mut() {
                                referred.push((key, *seq, Referral::from(r.clone())));
                            }
                        } else if self.note_member_reply(addr, &key, rx, &mut dirty) {
                            became_degraded = true;
                        }
                    }
                    ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                        let key = PubKey::from_write(msg).unwrap();
                        if let Some(con) = self.members.get_mut(&addr)
                            && con.refused.remove(&key).is_some()
                        {
                            dirty.push(key.path);
                        }
                        if queued.report_referred
                            && let FromWrite::Referral(r) = rx
                            && !r.addrs.iter().any(|(a, _)| *a == addr)
                        {
                            let r_val = Referral::from(r.clone());
                            if !unpub_refs.iter().any(|prev| referral_same(prev, &r_val))
                            {
                                unpub_refs.push(Arc::new(r_val));
                            }
                        }
                    }
                    ToWrite::Clear => {
                        if let Some(con) = self.members.get_mut(&addr) {
                            for (key, _) in mem::take(&mut con.refused) {
                                dirty.push(key.path);
                            }
                        }
                    }
                    ToWrite::Heartbeat => (),
                }
            }
            if became_degraded && let Some(con) = self.members.get_mut(&addr) {
                con.degraded = true;
            }
            if !dirty.is_empty() {
                self.sync_paths_errors(dirty.drain(..), out);
            }
            for r in unpub_refs.drain(..) {
                self.record_referral(now, addr, &r, out);
            }
            if let Some(referred) = referred
                && !referred.is_empty()
            {
                self.handle_member_referred(now, addr, referred, out);
            }
        }

        self.handle_batch_reply(now, addr, queued.op, queued.is_wave, Ok(replies), out);
        if let Some(con) = self.members.get_mut(&addr)
            && con.in_flight_op.is_none()
            && member_published_is_empty(&con.published)
            && !con.degraded
            && !con.pending_clear
            && con.pending_unpublish.is_empty()
            && con.queued.iter().all(|q| {
                q.batch.iter().all(|(_, msg)| {
                    matches!(msg, ToWrite::Heartbeat)
                        || (PubKey::is_unpublish(msg)
                            && PubKey::from_write(msg)
                                .is_some_and(|k| confirmed_unpubs.contains(&k)))
                })
            })
        {
            con.sent_keys.clear();
        }
        if self.members.contains_key(&addr) {
            self.drive_member(now, addr, out);
        }
    }

    fn handle_lost(
        &mut self,
        now: Instant,
        con_id: ConId,
        reason: PublishError,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.remove(&con_id) else { return };
        let prev_state = match self.members.get(&addr) {
            Some(con) if con.state.active_con() == Some(con_id) => con.state,
            _ => return,
        };
        match prev_state {
            ConnState::Opening(_) | ConnState::Republishing { .. } => {
                if let Some(con) = self.members.get_mut(&addr) {
                    if matches!(prev_state, ConnState::Republishing { .. }) {
                        let repub =
                            mem::replace(&mut con.repub_sent_keys, SentKeys::Empty);
                        con.sent_keys.merge(repub);
                        if member_published_is_empty(&con.published)
                            && con.has_possible_publish()
                            && !con.pending_clear
                            && con.pending_unpublish.is_empty()
                        {
                            con.pending_clear = true;
                            if con.pending_cleanup_since.is_none() {
                                con.pending_cleanup_since = Some(now);
                            }
                        }
                    }
                    con.state = ConnState::Idle;
                    con.disconnect_at = None;
                    con.degraded = true;
                    if con.heartbeat_at <= now {
                        con.heartbeat_at = now + con.hb_interval;
                    }
                }
                self.on_member_down(now, addr, reason, out);
                let mut failed_ops: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
                if let Some(con) = self.members.get_mut(&addr) {
                    if con.lagged {
                        con.lagged = false;
                        con.degraded = true;
                        if con.has_possible_publish() {
                            con.pending_clear = true;
                            con.pending_unpublish.clear();
                        }
                    }
                    while let Some(q) = con.queued.pop_front() {
                        con.degraded = true;
                        Self::record_failed_removals(con, &q.batch);
                        failed_ops.push((q.op, q.is_wave));
                    }
                    if con.retry_at.is_none() {
                        if con.pending_clear || !con.pending_unpublish.is_empty() {
                            con.retry_at = Some(now + RETRY_DELAY);
                        } else {
                            self.schedule_member_retry(now, addr);
                        }
                    }
                }
                for (op, is_wave) in failed_ops.drain(..) {
                    self.handle_batch_reply(now, addr, op, is_wave, Err(()), out);
                }
                self.reap_idle_members(now, out);
            }
            ConnState::Ready(_) => {
                let in_flight = {
                    let con = self.members.get_mut(&addr).unwrap();
                    con.state = ConnState::Idle;
                    con.disconnect_at = None;
                    con.in_flight_op.take()
                };
                match in_flight {
                    Some(InFlightOp::Heartbeat { .. }) => {
                        self.open_member(addr, out);
                    }
                    Some(InFlightOp::Batch(failed_op)) => {
                        let mut stray_pubs: LPooled<Vec<PubKey>> = LPooled::take();
                        for (_, m) in failed_op.batch.iter() {
                            if PubKey::is_publish(m)
                                && let Some(k) = PubKey::from_write(m)
                                && !self.member_holds_key(addr, &k)
                            {
                                stray_pubs.push(k);
                            }
                        }
                        if let Some(con) = self.members.get_mut(&addr) {
                            for (_, m) in failed_op.batch.iter() {
                                if PubKey::is_publish(m)
                                    && let Some(k) = PubKey::from_write(m)
                                {
                                    con.sent_keys.insert(k);
                                }
                            }
                            con.degraded = true;
                            Self::record_failed_removals(con, &failed_op.batch);
                            if !stray_pubs.is_empty() {
                                for k in stray_pubs.drain(..) {
                                    if !con.pending_clear {
                                        let msg = k.unpublish_msg();
                                        con.pending_unpublish.insert(k, msg);
                                    }
                                }
                                if con.pending_cleanup_since.is_none() {
                                    con.pending_cleanup_since = Some(now);
                                }
                            }
                            if con.heartbeat_at <= now {
                                con.heartbeat_at = now + con.hb_interval;
                            }
                            if con.retry_at.is_none() {
                                if con.pending_clear || !con.pending_unpublish.is_empty()
                                {
                                    con.retry_at = Some(now + RETRY_DELAY);
                                } else {
                                    self.schedule_member_retry(now, addr);
                                }
                            }
                        }
                        self.handle_batch_reply(
                            now,
                            addr,
                            failed_op.op,
                            failed_op.is_wave,
                            Err(()),
                            out,
                        );
                        if self.members.contains_key(&addr) {
                            self.drive_member(now, addr, out);
                        }
                    }
                    None => {
                        if let Some(con) = self.members.get_mut(&addr) {
                            con.degraded = true;
                            if con.heartbeat_at <= now {
                                con.heartbeat_at = now + con.hb_interval;
                            }
                            if con.retry_at.is_none() {
                                self.schedule_member_retry(now, addr);
                            }
                        }
                        self.reap_idle_members(now, out);
                        if self.members.contains_key(&addr) {
                            self.drive_member(now, addr, out);
                        }
                    }
                }
            }
            ConnState::Idle => (),
        }
    }

    /// Apply a referral from `referrer` for a key currently in `meta.group` (where
    /// `referrer` is a member of `meta.group`): drop `referrer` and any failed sibling,
    /// keep live siblings that still keep `key`, add newly referred targets, and return
    /// `(hop_target, stranded)` where `hop_target` is `Some` only for newly added members
    /// that do not yet have `key`.
    fn apply_member_referral(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        key: &PubKey,
        seq: u64,
        r: &Referral,
        excluded: &[SocketAddr],
        allow_hop: bool,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) -> (Option<Target>, bool) {
        let cur_gid = self.desired[key].group;
        let cur_members = self.target_members(&self.groups[&cur_gid].target);
        let mut surviving: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in cur_members.iter() {
            if m == referrer {
                continue;
            }
            let failed = self
                .members
                .get(&m)
                .is_some_and(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
            if !failed {
                surviving.push(m);
            }
        }
        let filtered = if allow_hop {
            MemberSet::from_referral(r).without_addrs(excluded)
        } else {
            MemberSet(Arc::from([]))
        };
        let mut next_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        next_members.extend_from_slice(&surviving);
        let mut added_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in filtered.iter() {
            self.resolve_live_referral_targets(
                now,
                m,
                &key.path,
                excluded,
                &mut resolved,
            );
        }
        for &m in resolved.iter() {
            if m == referrer {
                continue;
            }
            if !next_members.contains(&m) {
                next_members.push(m);
            }
            if !cur_members.contains(&m) {
                added_members.push(m);
            }
        }

        self.next_hop_gen += 1;
        let hop_gen = self.next_hop_gen;
        self.desired.get_mut(key).unwrap().hop_gen = hop_gen;

        if next_members.is_empty() {
            self.move_desired_to_group(key, self.stranded_group, None, Some(referrer));
            self.release_migrating(key, seq, extra_unpubs);
            self.groups
                .get_mut(&self.stranded_group)
                .unwrap()
                .retry_at
                .get_or_insert(now + RETRY_DELAY);
            return (None, true);
        }

        let new_target = self.target_for_set(MemberSet::from_slice(&next_members));
        let new_gid = self.ensure_group(new_target.clone());
        self.move_desired_to_group(key, new_gid, None, Some(referrer));
        if !filtered.is_empty() {
            for &s in surviving.iter() {
                if !filtered.contains(&s) {
                    let entries =
                        self.pending_shrinks.entry(s).or_insert_with(LPooled::take);
                    if !entries.iter().any(|(p, set)| p == &r.path && set == &filtered) {
                        entries.push((r.path.clone(), filtered.clone()));
                    }
                }
            }
        }
        if added_members.is_empty() {
            if matches!(new_target, Target::Cluster(_))
                && self.target_all_failed(&new_target)
            {
                let g = self.groups.get_mut(&new_gid).unwrap();
                if g.retry_at.is_none() {
                    g.schedule_retry(now);
                }
            }
            (None, false)
        } else {
            let hop_target = self.target_for_set(MemberSet::from_slice(&added_members));
            (Some(hop_target), false)
        }
    }

    fn handle_member_referred(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        mut referred: GPooled<Vec<(PubKey, u64, Referral)>>,
        out: &mut Vec<Output>,
    ) {
        if !self.members.contains_key(&addr) {
            return;
        }
        let mut seen_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        let mut grouped_hops: LPooled<
            Vec<(Target, usize, LPooled<Vec<SocketAddr>>, LPooled<Vec<WaveItem>>)>,
        > = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();

        for (key, seq, r) in referred.drain(..) {
            if r.addrs.iter().any(|(a, _)| *a == addr) {
                continue;
            }
            let r = match seen_refs.iter().find(|prev| referral_same(prev, &r)) {
                Some(existing) => existing.clone(),
                None => {
                    let arc = Arc::new(r);
                    self.record_referral(now, addr, &arc, out);
                    seen_refs.push(arc.clone());
                    arc
                }
            };
            if self.remove_from_holding(addr, &key) {
                dirty.push(key.path.clone());
            }
            let pending_on_addr = self.waves.values().any(|w| {
                w.pending_members.contains(&addr)
                    && w.items.iter().any(|it| {
                        PubKey::is_publish(&it.msg) && it.key.as_ref() == Some(&key)
                    })
            });
            if !pending_on_addr
                && let Some(kf) = self.in_flight_keys.get_mut(&key)
                && let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
                && matches!(*state, WireState::Published { seq: s, .. } if s == seq)
            {
                *state = WireState::Unpublished;
            }
            let Some((cur_gid, _, cur_seq, cur_msg)) = self.desired_seq_msg(&key) else {
                continue;
            };
            if cur_seq != seq {
                continue;
            }
            dirty.push(key.path.clone());
            if !self.group_contains(cur_gid, addr) {
                continue;
            }
            let mut key_excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
            key_excluded.push(addr);
            let mut key_hops = 1_usize;
            for w in self.waves.values() {
                if w.pending_members.contains(&addr)
                    && w.items.iter().any(|it| it.key.as_ref() == Some(&key))
                {
                    key_hops = key_hops.max(w.hops + 1);
                    for &ex in w.excluded.iter() {
                        if !key_excluded.contains(&ex) {
                            key_excluded.push(ex);
                        }
                    }
                }
            }
            key_excluded.sort_unstable();
            let allow_hop = key_hops <= MAX_REFERRALS;
            let (hop_target, _) = self.apply_member_referral(
                now,
                addr,
                &key,
                seq,
                &r,
                &key_excluded,
                allow_hop,
                &mut extra_unpubs,
            );
            if let Some(target) = hop_target {
                let hop_gen = self.desired[&key].hop_gen;
                let item = WaveItem {
                    req: None,
                    seq,
                    msg: cur_msg,
                    key: Some(key),
                    hop_gen,
                    settled_for_caller: true,
                    probe: ProbeKind::None,
                };
                if let Some((_, _, _, items)) =
                    grouped_hops.iter_mut().find(|(t, h, ex, _)| {
                        *t == target && *h == key_hops && **ex == *key_excluded
                    })
                {
                    items.push(item);
                } else {
                    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                    items.push(item);
                    grouped_hops.push((target, key_hops, key_excluded, items));
                }
            }
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
        grouped_hops.sort_unstable_by(|a, b| {
            a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2))
        });
        for (target, hop_num, excluded, items) in grouped_hops.drain(..) {
            self.launch_wave(now, target, hop_num, excluded, items, None, out);
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.reap_idle_members(now, out);
    }

    fn dispatch_referred_hops(
        &mut self,
        now: Instant,
        mut hops: LPooled<Vec<(Target, WaveItem)>>,
        hop_num: usize,
        excluded: &[SocketAddr],
        out: &mut Vec<Output>,
    ) {
        if hops.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        for (target, item) in hops.drain(..) {
            by_target.entry(target).or_insert_with(LPooled::take).push(item);
        }
        self.launch_waves_by_target(now, by_target, hop_num, excluded, out);
    }

    fn settle_pending_publish_for_key(
        &mut self,
        key: &PubKey,
        seq: u64,
        out: &mut Vec<Output>,
    ) {
        if self.send_reqs.is_empty() || self.waves.is_empty() {
            return;
        }
        let mut slots: LPooled<Vec<ReqSlot>> = LPooled::take();
        for wave in self.waves.values_mut() {
            for it in wave.items.iter_mut() {
                if !it.settled_for_caller
                    && PubKey::is_publish(&it.msg)
                    && it.key.as_ref() == Some(key)
                    && it.seq <= seq
                {
                    it.settled_for_caller = true;
                    if let Some(slot) = it.req.take() {
                        slots.push(slot);
                    }
                }
            }
        }
        slots.sort_unstable();
        for slot in slots.drain(..) {
            self.finish_slot(slot, FromWrite::Published, out);
        }
    }

    fn key_accepted_by_live_member(&self, key: &PubKey, seq: u64) -> bool {
        if !self.desired_seq(key).is_some_and(|s| s >= seq) {
            return false;
        }
        let Some(meta) = self.desired.get(key) else { return false };
        let Some(g) = self.groups.get(&meta.group) else { return false };
        let member_live = |m: &SocketAddr| {
            self.members.get(m).is_some_and(|c| {
                matches!(c.state, ConnState::Ready(_) | ConnState::Idle)
                    && c.unavailable.is_none()
                    && !c.degraded
                    && !c.lagged
                    && !c.refused.contains_key(key)
            })
        };
        if self.target_members(&g.target).iter().any(member_live) {
            return true;
        }
        if self.migrating.get(key).is_some_and(|holders| {
            holders.iter().any(|m| {
                member_live(m)
                    && self.members[m]
                        .published
                        .read()
                        .holding
                        .get(key)
                        .is_some_and(|(s, _)| *s >= seq)
            })
        }) {
            return true;
        }
        self.waves.values().any(|w| {
            w.reclaim.as_ref().is_some_and(|rc| {
                w.items
                    .first()
                    .is_some_and(|it| it.key.as_ref() == Some(key) && it.seq >= seq)
                    && rc.accepted_by.iter().any(member_live)
            })
        })
    }

    fn handle_wave_err(&mut self, now: Instant, mut wave: Wave, out: &mut Vec<Output>) {
        if wave.reclaim.is_some() {
            self.finish_reclaim_wave(now, wave, out);
            return;
        }
        let mut check_groups: LPooled<Vec<GroupId>> = LPooled::take();
        for item in wave.items.iter_mut() {
            if !item.settled_for_caller {
                item.settled_for_caller = true;
                if let Some(slot) = item.req.take() {
                    if PubKey::is_publish(&item.msg)
                        && let Some(key) = &item.key
                        && self.key_accepted_by_live_member(key, item.seq)
                    {
                        self.finish_slot(slot, FromWrite::Published, out);
                    } else {
                        let pub_info = PubKey::is_publish(&item.msg)
                            .then(|| item.key.as_ref().map(|k| (k, item.seq)))
                            .flatten();
                        self.fail_slot(
                            slot,
                            ResolverError::Unreachable.err(),
                            pub_info,
                            out,
                        );
                    }
                }
            }
            if PubKey::is_publish(&item.msg)
                && let Some(key) = &item.key
                && let Some(meta) = self.desired.get(key)
                && !check_groups.contains(&meta.group)
            {
                check_groups.push(meta.group);
            }
        }
        let has_plain_publish = wave
            .items
            .iter()
            .any(|it| PubKey::is_publish(&it.msg) && matches!(it.probe, ProbeKind::None));
        let mut shrink_candidates: LPooled<Vec<SocketAddr>> = LPooled::take();
        for gid in check_groups.drain(..) {
            let all_failed = self.groups.get(&gid).is_some_and(|g| {
                matches!(g.target, Target::Cluster(_))
                    && !g.published.read().is_empty()
                    && self.target_all_failed(&g.target)
            });
            if all_failed {
                let g = self.groups.get_mut(&gid).unwrap();
                if g.retry_at.is_none() {
                    g.schedule_retry(now);
                }
            } else if has_plain_publish {
                for &m in self.target_members(&wave.target).iter() {
                    if self.group_contains(gid, m)
                        && self.members.get(&m).is_some_and(|c| {
                            matches!(c.unavailable, Some(Unavailable::Failed(_)))
                        })
                        && !shrink_candidates.contains(&m)
                    {
                        shrink_candidates.push(m);
                    }
                }
            }
        }
        self.finish_wave_items(now, wave.wire_op, &wave.items, out);
        for m in shrink_candidates.drain(..) {
            self.check_shrink_on_down(now, m, out);
        }
        self.drain_pending_reclaim_probes(now, out);
        self.reap_idle_members(now, out);
    }

    fn handle_reclaim_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave: &mut Wave,
        replies: &mut GPooled<Vec<FromWrite>>,
        out: &mut Vec<Output>,
    ) {
        wave.reclaim.as_mut().unwrap().any_reply = true;
        let Some(reply) = replies.drain(..).next() else { return };
        let sample_key = wave.items.first().and_then(|it| it.key.clone());
        let wave_op = wave.wire_op;
        let from_group = wave.reclaim.as_ref().unwrap().from_group;
        let from_set =
            self.groups.get(&from_group).map(|g| self.target_members(&g.target));
        let in_from = from_set.as_ref().is_some_and(|fs| fs.contains(&member_addr));
        match reply {
            FromWrite::Referral(raw) => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                }
                if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                    return;
                }
                let r = Arc::new(Referral::from(raw));
                self.record_referral_with_reconcile(
                    now,
                    member_addr,
                    &r,
                    true,
                    Some(from_group),
                    out,
                );
                let ref_set = MemberSet::from_referral(&r);
                let rc = wave.reclaim.as_mut().unwrap();
                let owned = ref_set.shares_member(&rc.origin_set)
                    && (r.path == rc.prefix
                        || (Path::is_parent(&rc.prefix, &r.path)
                            && ref_set.iter().all(|m| rc.origin_set.contains(m))));
                if owned {
                    rc.still_owned = true;
                } else if !rc.referred_to.iter().any(|prev| **prev == *r) {
                    rc.referred_to.push(r);
                }
            }
            FromWrite::Published => {
                if let Some(key) = &sample_key {
                    self.clear_member_referred(member_addr, &key.path);
                    if let Some(seq) = wave.items.first().map(|it| it.seq) {
                        self.settle_pending_publish_for_key(key, seq, out);
                    }
                }
                let rc = wave.reclaim.as_mut().unwrap();
                rc.served = true;
                if in_from {
                    if !rc.kept_in_from.contains(&member_addr) {
                        rc.kept_in_from.push(member_addr);
                    }
                } else {
                    if !rc.served_by.contains(&member_addr) {
                        rc.served_by.push(member_addr);
                    }
                    rc.accepted_by.push(member_addr);
                }
            }
            FromWrite::Denied => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                    self.clear_member_referred(member_addr, &key.path);
                }
                let rc = wave.reclaim.as_mut().unwrap();
                rc.served = true;
                if in_from {
                    if !rc.kept_in_from.contains(&member_addr) {
                        rc.kept_in_from.push(member_addr);
                    }
                } else if !rc.served_by.contains(&member_addr) {
                    rc.served_by.push(member_addr);
                }
            }
            _ => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                }
            }
        }
    }

    fn finish_reclaim_wave(
        &mut self,
        now: Instant,
        mut wave: Wave,
        out: &mut Vec<Output>,
    ) {
        let Some(mut rc) = wave.reclaim.take() else {
            self.finish_wave_items(now, wave.wire_op, &wave.items, out);
            return;
        };
        let Some(item) = wave.items.drain(..).next() else {
            self.drain_pending_reclaim_probes(now, out);
            return;
        };
        let sample_key = item.key;
        let finish_key = sample_key.clone();
        let still_exists = self
            .groups
            .get(&rc.from_group)
            .is_some_and(|g| !g.published.read().is_empty());

        let unpublish_stray = |this: &mut Self,
                               accepted: &mut LPooled<Vec<SocketAddr>>,
                               out: &mut Vec<Output>| {
            if let Some(key) = &sample_key {
                let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
                for addr in accepted.drain(..) {
                    let holds = this
                        .desired
                        .get(key)
                        .is_some_and(|m| this.group_contains(m.group, addr))
                        || this.migrating.get(key).is_some_and(|h| h.contains(&addr));
                    if !holds {
                        unpubs.push((addr, key.clone(), item.seq));
                    }
                }
                this.unpublish_batch(now, &mut unpubs, out);
            }
        };

        let origin_referred_outside = |this: &Self, skip: Option<&MemberSet>| {
            sample_key.as_ref().is_some_and(|key| {
                this.members.keys().any(|&addr| {
                    !rc.origin_set.contains(&addr)
                        && !skip.is_some_and(|s| s.contains(&addr))
                        && this.member_reachable_for_path(now, addr, &key.path)
                        && this.member_live_referral(now, addr, &key.path).is_some_and(
                            |(p, set)| {
                                set.shares_member(&rc.origin_set)
                                    && !this.any_live_referral_prefers_other_prefix(
                                        now, &key.path, p,
                                    )
                            },
                        )
                })
            })
        };
        let origin_still_referred = origin_referred_outside(self, None);
        let keep_from = rc.keep_from || rc.still_owned || origin_still_referred;
        let effective_from = if still_exists {
            Some(rc.from_group)
        } else {
            sample_key.as_ref().and_then(|key| {
                let gid = self.desired.get(key)?.group;
                let g = self.groups.get(&gid)?;
                match &g.target {
                    Target::Cluster(set)
                        if set.shares_member(&rc.origin_set)
                            && !g.published.read().is_empty() =>
                    {
                        Some(gid)
                    }
                    _ => None,
                }
            })
        };
        let mut all_served: LPooled<Vec<SocketAddr>> = LPooled::take();
        all_served.extend(rc.served_by.iter().copied());
        for &m in rc.kept_in_from.iter() {
            if !all_served.contains(&m) {
                all_served.push(m);
            }
        }
        let collect_other_prefix_groups = |this: &Self, skip_gid: Option<GroupId>| {
            let mut other_gids: LPooled<Vec<GroupId>> = LPooled::take();
            if &*rc.prefix != "/" {
                for g in this.ordered_groups() {
                    if Some(g.id) == skip_gid {
                        continue;
                    }
                    let Target::Cluster(set) = &g.target else { continue };
                    if !all_served.is_empty()
                        && all_served.iter().all(|m| set.contains(m))
                    {
                        continue;
                    }
                    if g.published
                        .read()
                        .keys()
                        .any(|k| Path::is_parent(&rc.prefix, &k.path))
                    {
                        other_gids.push(g.id);
                    }
                }
            }
            other_gids
        };
        let Some(mut cur_from_group) = effective_from else {
            if rc.served {
                self.invalidate_reclaimed_router_prefix(now, &rc.prefix, &rc.origin_set);
                let mut other_gids = collect_other_prefix_groups(self, None);
                if !keep_from && rc.referred_to.is_empty() {
                    for gid in other_gids.drain(..) {
                        self.reclaim_group_prefix(
                            now,
                            gid,
                            &rc.prefix,
                            &wave.target,
                            &rc.extra_keepers,
                            &wave.excluded,
                            out,
                        );
                    }
                } else if !all_served.is_empty() {
                    for gid in other_gids.drain(..) {
                        self.add_reclaim_keepers(
                            now,
                            gid,
                            &rc.prefix,
                            None,
                            &all_served,
                            &rc.origin_set,
                            out,
                        );
                    }
                }
            }
            unpublish_stray(self, &mut rc.accepted_by, out);
            self.finish_wave_keys(now, wave.wire_op, finish_key.as_ref(), out);
            self.drain_pending_reclaim_probes(now, out);
            self.reap_idle_members(now, out);
            return;
        };
        let mut extra_keepers = rc.extra_keepers;
        if rc.served {
            let mut other_gids = collect_other_prefix_groups(self, Some(cur_from_group));
            if !keep_from && rc.referred_to.is_empty() {
                self.reclaim_group_prefix(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    &wave.target,
                    &extra_keepers,
                    &wave.excluded,
                    out,
                );
                for gid in other_gids.drain(..) {
                    self.reclaim_group_prefix(
                        now,
                        gid,
                        &rc.prefix,
                        &wave.target,
                        &extra_keepers,
                        &wave.excluded,
                        out,
                    );
                }
                unpublish_stray(self, &mut rc.accepted_by, out);
                self.finish_wave_keys(now, wave.wire_op, finish_key.as_ref(), out);
                self.drain_pending_reclaim_probes(now, out);
                self.reap_idle_members(now, out);
                return;
            }
            if !rc.served_by.is_empty() {
                cur_from_group = self.add_reclaim_keepers(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    None,
                    &rc.served_by,
                    &rc.origin_set,
                    out,
                );
                for &m in rc.served_by.iter() {
                    if !extra_keepers.contains(&m) {
                        extra_keepers.push(m);
                    }
                }
            }
            if !all_served.is_empty() {
                for gid in other_gids.drain(..) {
                    self.add_reclaim_keepers(
                        now,
                        gid,
                        &rc.prefix,
                        None,
                        &all_served,
                        &rc.origin_set,
                        out,
                    );
                }
            }
            for &m in rc.kept_in_from.iter() {
                if !extra_keepers.contains(&m) {
                    extra_keepers.push(m);
                }
            }
            self.invalidate_reclaimed_router_prefix(now, &rc.prefix, &rc.origin_set);
        }
        if !rc.referred_to.is_empty() && wave.hops + 1 <= MAX_REFERRALS {
            let mut next_excluded = wave.excluded;
            for &m in self.target_members(&wave.target).iter() {
                if !next_excluded.contains(&m) {
                    next_excluded.push(m);
                }
            }
            let from_set =
                self.groups.get(&cur_from_group).map(|g| self.target_members(&g.target));
            let mut valid_refs: LPooled<Vec<(Arc<Referral>, MemberSet)>> =
                LPooled::take();
            for next_ref in rc.referred_to.drain(..) {
                let filtered =
                    MemberSet::from_referral(&next_ref).without_addrs(&next_excluded);
                if filtered.is_empty()
                    || (Path::is_parent(&rc.prefix, &next_ref.path)
                        && from_set.as_ref().is_some_and(|fs| {
                            filtered.iter().all(|m| fs.contains(m))
                                && !fs.iter().any(|m| {
                                    !filtered.contains(m)
                                        && !extra_keepers.contains(m)
                                        && !self.default_set.contains(m)
                                        && self.members.get(m).is_none_or(|c| {
                                            matches!(
                                                c.unavailable,
                                                Some(Unavailable::Failed(_))
                                            )
                                        })
                                        && sample_key.as_ref().is_some_and(|sk| {
                                            !self.member_referred_for_path(
                                                now, *m, &sk.path,
                                            )
                                        })
                                })
                        }))
                {
                    continue;
                }
                let next_target = self.target_for_set(filtered.clone());
                if self.target_to_group.get(&next_target) == Some(&cur_from_group) {
                    continue;
                }
                valid_refs.push((next_ref, filtered));
            }
            let multi_branch = valid_refs.len() > 1;
            let branch_keep = keep_from || multi_branch;
            for (next_ref, filtered) in valid_refs.drain(..) {
                let next_target = self.target_for_set(filtered.clone());
                if &*next_ref.path == "/" {
                    // Parent referrals always carry path "/" regardless of the parent's
                    // actual mount, so a single sample can miss keys that the new parent
                    // keeps while referring sibling prefixes further up.
                    let advances = self.groups.get(&cur_from_group).is_some_and(|g| {
                        let cur_set = self.target_members(&g.target);
                        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
                        g.published.read().keys().any(|k| {
                            if !Path::is_parent(&rc.prefix, &k.path) {
                                return false;
                            }
                            filtered.iter().any(|&m| {
                                resolved.clear();
                                self.resolve_live_referral_targets(
                                    now,
                                    m,
                                    &k.path,
                                    &next_excluded,
                                    &mut resolved,
                                );
                                resolved.iter().any(|t| !cur_set.contains(t))
                            })
                        })
                    });
                    if !advances {
                        continue;
                    }
                    if branch_keep || !extra_keepers.is_empty() {
                        let added: LPooled<Vec<SocketAddr>> =
                            filtered.iter().copied().collect();
                        cur_from_group = self.add_reclaim_keepers(
                            now,
                            cur_from_group,
                            &rc.prefix,
                            None,
                            &added,
                            &rc.origin_set,
                            out,
                        );
                    } else {
                        self.migrate_group_prefix(
                            now,
                            cur_from_group,
                            &rc.prefix,
                            next_target,
                            false,
                            out,
                        );
                    }
                    continue;
                }
                let mut hop_excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
                hop_excluded.extend_from_slice(&next_excluded);
                let mut hop_extra: LPooled<Vec<SocketAddr>> = LPooled::take();
                hop_extra.extend_from_slice(&extra_keepers);
                let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                items.push(WaveItem {
                    req: None,
                    seq: item.seq,
                    msg: item.msg.clone(),
                    key: sample_key.clone(),
                    hop_gen: item.hop_gen,
                    settled_for_caller: true,
                    probe: ProbeKind::Reclaim {
                        from_group: cur_from_group,
                        prefix: rc.prefix.clone(),
                    },
                });
                let hop_keep = rc.keep_from
                    || rc.still_owned
                    || multi_branch
                    || origin_referred_outside(self, Some(&filtered));
                let next_rc = ReclaimState {
                    from_group: cur_from_group,
                    prefix: rc.prefix.clone(),
                    origin_set: rc.origin_set.clone(),
                    any_reply: false,
                    still_owned: false,
                    keep_from: hop_keep,
                    served: false,
                    served_by: LPooled::take(),
                    accepted_by: LPooled::take(),
                    kept_in_from: LPooled::take(),
                    extra_keepers: hop_extra,
                    referred_to: LPooled::take(),
                };
                self.launch_wave(
                    now,
                    next_target,
                    wave.hops + 1,
                    hop_excluded,
                    items,
                    Some(next_rc),
                    out,
                );
            }
        } else if !rc.any_reply && wave.hops > 0 {
            if keep_from {
                let target_members = self.target_members(&wave.target);
                let added: LPooled<Vec<SocketAddr>> =
                    target_members.iter().copied().collect();
                let _ = self.add_reclaim_keepers(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    None,
                    &added,
                    &rc.origin_set,
                    out,
                );
            } else {
                let mut indep: LPooled<Vec<SocketAddr>> = LPooled::take();
                if let Some(key) = &sample_key
                    && let Some(g) = self.groups.get(&cur_from_group)
                {
                    let from_set = self.target_members(&g.target);
                    let target_set = self.target_members(&wave.target);
                    self.collect_independent_reclaim_keepers(
                        now,
                        &from_set,
                        &target_set,
                        &extra_keepers,
                        &key.path,
                        &mut indep,
                    );
                }
                let to_target = if extra_keepers.is_empty() && indep.is_empty() {
                    wave.target.clone()
                } else {
                    let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                    members.extend(self.target_members(&wave.target).iter().copied());
                    members.extend_from_slice(&extra_keepers);
                    members.extend_from_slice(&indep);
                    self.target_for_set(MemberSet::from_slice(&members))
                };
                self.invalidate_reclaimed_router_prefix(now, &rc.prefix, &rc.origin_set);
                self.migrate_group_prefix(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    to_target,
                    false,
                    out,
                );
            }
        }
        if !rc.served
            && rc.any_reply
            && let Some(sample) = &sample_key
        {
            let probe_members = self.target_members(&wave.target);
            let mut reprobe_prefix = rc.prefix.clone();
            if wave.hops > 0
                && let Some(&first) = probe_members.0.first()
                && let Some(first_mount) =
                    self.members.get(&first).and_then(|c| c.mount.as_ref())
                && Path::is_parent(&rc.prefix, first_mount)
                && probe_members.iter().all(|m| {
                    self.members.get(m).and_then(|c| c.mount.as_ref())
                        == Some(first_mount)
                })
            {
                reprobe_prefix = first_mount.clone();
            }
            if !self.has_active_reclaim_probe(
                cur_from_group,
                &reprobe_prefix,
                &wave.target,
                None,
            ) && probe_members
                .iter()
                .any(|&m| self.member_live_referral(now, m, &sample.path).is_some())
            {
                let next_sample = self.groups.get(&cur_from_group).and_then(|g| {
                    let from_set = self.target_members(&g.target);
                    g.published.read().iter().find_map(|(k, (seq, msg))| {
                        if self.referral_prefix_matches_path(&reprobe_prefix, &k.path)
                            && probe_members.iter().any(|&m| {
                                self.member_live_referral(now, m, &sample.path).is_some()
                                    && self
                                        .member_live_referral(now, m, &k.path)
                                        .is_none()
                            })
                            && self.probe_reaches_path(
                                now,
                                &from_set,
                                &probe_members,
                                &k.path,
                            )
                        {
                            Some((k.clone(), *seq, msg.clone()))
                        } else {
                            None
                        }
                    })
                });
                if let Some((next_key, next_seq, next_msg)) = next_sample {
                    self.dispatch_reclaim_probe(
                        now,
                        cur_from_group,
                        reprobe_prefix,
                        rc.origin_set.clone(),
                        wave.target.clone(),
                        None,
                        None,
                        next_key,
                        next_seq,
                        next_msg,
                        out,
                    );
                }
            }
        }
        unpublish_stray(self, &mut rc.accepted_by, out);
        self.finish_wave_keys(now, wave.wire_op, finish_key.as_ref(), out);
        self.drain_pending_reclaim_probes(now, out);
        self.reap_idle_members(now, out);
    }

    fn take_or_split_slot(
        &mut self,
        item: &mut WaveItem,
        last_member: bool,
    ) -> Option<ReqSlot> {
        if item.settled_for_caller {
            return None;
        }
        if last_member {
            item.settled_for_caller = true;
            item.req.take()
        } else {
            match item.req {
                Some(ReqSlot::Send(req_id, idx)) => {
                    Some(self.split_send_slot(req_id, idx))
                }
                _ => None,
            }
        }
    }

    fn handle_referred_publish(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave_hops: usize,
        last_member: bool,
        next_excluded: &[SocketAddr],
        item: &mut WaveItem,
        r: &Arc<Referral>,
        next_hops: &mut LPooled<Vec<(Target, WaveItem)>>,
        dirty_paths: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        out: &mut Vec<Output>,
    ) {
        let key = item.key.as_ref().unwrap().clone();
        if self.remove_from_holding(member_addr, &key) {
            dirty_paths.push(key.path.clone());
        }
        let is_current = self.desired_seq(&key) == Some(item.seq);
        if !is_current {
            if !item.settled_for_caller {
                item.settled_for_caller = true;
                if let Some(slot) = item.req.take() {
                    let reply = if self.desired.contains_key(&key) {
                        FromWrite::Published
                    } else {
                        FromWrite::Unpublished
                    };
                    self.finish_slot(slot, reply, out);
                }
            }
            return;
        }
        dirty_paths.push(key.path.clone());
        if matches!(item.probe, ProbeKind::Grow { .. }) {
            return;
        }
        let meta = *self.desired.get(&key).unwrap();
        let in_group = self.group_contains(meta.group, member_addr);
        if in_group {
            let allow_hop = wave_hops + 1 <= MAX_REFERRALS;
            let (hop_target, stranded) = self.apply_member_referral(
                now,
                member_addr,
                &key,
                item.seq,
                r,
                next_excluded,
                allow_hop,
                extra_unpubs,
            );
            if stranded {
                warn!(
                    "deferring referred publish {} after referral cycle/limit",
                    key.path
                );
                if !item.settled_for_caller && last_member {
                    item.settled_for_caller = true;
                    if let Some(slot) = item.req.take() {
                        self.fail_slot(
                            slot,
                            ResolverError::ReferralLimit.err().context(format_compact!(
                                "giving up after {MAX_REFERRALS}"
                            )),
                            Some((&key, item.seq)),
                            out,
                        );
                    }
                }
            } else if let Some(target) = hop_target {
                let hop_gen = self.desired[&key].hop_gen;
                let req = self.take_or_split_slot(item, last_member);
                next_hops.push((
                    target,
                    WaveItem {
                        settled_for_caller: req.is_none(),
                        req,
                        seq: item.seq,
                        msg: item.msg.clone(),
                        key: Some(key),
                        hop_gen,
                        probe: ProbeKind::None,
                    },
                ));
            } else if !item.settled_for_caller {
                if !allow_hop {
                    if last_member {
                        item.settled_for_caller = true;
                        if let Some(slot) = item.req.take() {
                            self.fail_slot(
                                slot,
                                ResolverError::ReferralLimit.err().context(
                                    format_compact!("giving up after {MAX_REFERRALS}"),
                                ),
                                Some((&key, item.seq)),
                                out,
                            );
                        }
                    }
                } else if self.key_accepted_by_live_member(&key, item.seq) {
                    item.settled_for_caller = true;
                    if let Some(slot) = item.req.take() {
                        self.finish_slot(slot, FromWrite::Published, out);
                    }
                } else {
                    let filtered =
                        MemberSet::from_referral(r).without_addrs(next_excluded);
                    if !filtered.is_empty() {
                        if let Some(slot) = self.take_or_split_slot(item, last_member) {
                            let hop_gen = self.desired[&key].hop_gen;
                            next_hops.push((
                                self.target_for_set(filtered),
                                WaveItem {
                                    req: Some(slot),
                                    seq: item.seq,
                                    msg: item.msg.clone(),
                                    key: Some(key),
                                    hop_gen,
                                    settled_for_caller: false,
                                    probe: ProbeKind::None,
                                },
                            ));
                        }
                    } else if last_member {
                        item.settled_for_caller = true;
                        if let Some(slot) = item.req.take() {
                            self.fail_slot(
                                slot,
                                ResolverError::Unreachable.err(),
                                Some((&key, item.seq)),
                                out,
                            );
                        }
                    }
                }
            }
        } else if !item.settled_for_caller {
            let cur_target = self.groups[&meta.group].target.clone();
            let filtered = MemberSet::from_referral(r).without_addrs(next_excluded);
            if cur_target == Target::Stranded || wave_hops + 1 > MAX_REFERRALS {
                if last_member {
                    item.settled_for_caller = true;
                    if let Some(slot) = item.req.take() {
                        self.fail_slot(
                            slot,
                            ResolverError::ReferralLimit.err(),
                            Some((&key, item.seq)),
                            out,
                        );
                    }
                }
            } else if self.key_accepted_by_live_member(&key, item.seq) {
                item.settled_for_caller = true;
                if let Some(slot) = item.req.take() {
                    self.finish_slot(slot, FromWrite::Published, out);
                }
            } else {
                let next_target = if filtered.is_empty() {
                    cur_target
                } else {
                    self.target_for_set(filtered)
                };
                if let Some(slot) = self.take_or_split_slot(item, last_member) {
                    next_hops.push((
                        next_target,
                        WaveItem {
                            req: Some(slot),
                            seq: item.seq,
                            msg: item.msg.clone(),
                            key: Some(key),
                            hop_gen: meta.hop_gen,
                            settled_for_caller: false,
                            probe: ProbeKind::None,
                        },
                    ));
                }
            }
        }
    }

    fn handle_referred_unpublish(
        &mut self,
        wave_hops: usize,
        item: &mut WaveItem,
        r: &Arc<Referral>,
        next_hops: &mut LPooled<Vec<(Target, WaveItem)>>,
        out: &mut Vec<Output>,
    ) {
        let key = item.key.as_ref().unwrap();
        let overtaken = self.desired_seq(key).is_some_and(|s| s > item.seq);
        if item.settled_for_caller {
            return;
        }
        item.settled_for_caller = true;
        if overtaken {
            if let Some(slot) = item.req.take() {
                self.finish_slot(slot, FromWrite::Unpublished, out);
            }
        } else if wave_hops + 1 > MAX_REFERRALS {
            if let Some(slot) = item.req.take() {
                self.fail_slot(
                    slot,
                    ResolverError::ReferralLimit
                        .err()
                        .context(format_compact!("giving up after {MAX_REFERRALS}")),
                    None,
                    out,
                );
            }
        } else {
            let next_target = self.target_for_referral(r);
            next_hops.push((
                next_target,
                WaveItem {
                    req: item.req.take(),
                    seq: item.seq,
                    msg: item.msg.clone(),
                    key: item.key.clone(),
                    hop_gen: 0,
                    settled_for_caller: false,
                    probe: ProbeKind::None,
                },
            ));
        }
    }

    fn member_wanted_for_cluster(
        &self,
        now: Instant,
        path: &Path,
        cur_set: &MemberSet,
        member_addr: SocketAddr,
    ) -> bool {
        if self.default_set.contains(&member_addr)
            && self.default_set.shares_member(cur_set)
        {
            return true;
        }
        if self.router.live_entries(now).any(|(p, r)| {
            Path::is_parent(p, path)
                && !self.router_prefers_other_prefix(now, path, p)
                && {
                    let set = MemberSet::from_referral(r);
                    set.contains(&member_addr) && set.shares_member(cur_set)
                }
        }) {
            return true;
        }
        self.members.keys().any(|&addr| {
            self.member_reachable_for_path(now, addr, path)
                && self.member_live_referral(now, addr, path).is_some_and(|(p, set)| {
                    !self.any_live_referral_prefers_other_prefix(now, path, p)
                        && set.contains(&member_addr)
                        && set.shares_member(cur_set)
                })
        })
    }

    fn apply_grow_accept(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        old_set: &MemberSet,
        key: &PubKey,
        same_gen: bool,
        dirty_paths: &mut LPooled<Vec<Path>>,
    ) {
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let should_add = match &cur_target {
            Target::Cluster(cur_set) if !cur_set.contains(&member_addr) => {
                same_gen
                    || (cur_set.shares_member(old_set)
                        && self.member_wanted_for_cluster(
                            now,
                            &key.path,
                            cur_set,
                            member_addr,
                        ))
            }
            _ => false,
        };
        let already_targeted = self.target_members(&cur_target).contains(&member_addr);
        if should_add || already_targeted {
            if should_add && let Target::Cluster(cur_set) = cur_target {
                let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                members.extend(cur_set.iter().copied());
                members.push(member_addr);
                let next_target = self.target_for_set(MemberSet::from_slice(&members));
                let next_gid = self.ensure_group(next_target);
                self.move_desired_to_group(key, next_gid, None, None);
            }
            dirty_paths.push(key.path.clone());
        }
    }

    fn apply_shrink_accept(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        key: &PubKey,
        old_set: &MemberSet,
        remove: &MemberSet,
        same_gen: bool,
    ) {
        let cur_gid = self.desired[key].group;
        let Target::Cluster(cur_set) = &self.groups[&cur_gid].target else { return };
        if !same_gen
            && !(cur_set.contains(&member_addr) && cur_set.shares_member(old_set))
        {
            return;
        }
        let mut next_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut dropped_any = false;
        for &m in cur_set.iter() {
            let is_failed = self
                .members
                .get(&m)
                .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
            if remove.contains(&m)
                && is_failed
                && !self.member_referred_for_path(now, m, &key.path)
            {
                dropped_any = true;
            } else {
                next_members.push(m);
            }
        }
        if dropped_any && !next_members.is_empty() {
            let shrunk_target = self.target_for_set(MemberSet::from_slice(&next_members));
            let shrunk_gid = self.ensure_group(shrunk_target);
            self.move_desired_to_group(key, shrunk_gid, None, None);
        }
    }

    fn handle_published_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave_target: &Target,
        item: &WaveItem,
        accepted_paths: &mut LPooled<Vec<(Target, Path)>>,
        dirty_paths: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        let Some(key) = &item.key else { return };
        let is_cur = self.desired_seq(key) == Some(item.seq);
        if !is_cur {
            if let ProbeKind::Shrink { old_set, remove } = &item.probe
                && self.desired.contains_key(key)
            {
                self.apply_shrink_accept(now, member_addr, key, old_set, remove, false);
                dirty_paths.push(key.path.clone());
            }
            if !self.member_holds_key(member_addr, key) {
                extra_unpubs.push((member_addr, key.clone(), item.seq));
            }
            return;
        }
        let same_gen = self.desired[key].hop_gen == item.hop_gen;
        match &item.probe {
            ProbeKind::Grow { old_set } => {
                self.apply_grow_accept(
                    now,
                    member_addr,
                    old_set,
                    key,
                    same_gen,
                    dirty_paths,
                );
            }
            ProbeKind::Shrink { old_set, remove } => {
                self.apply_shrink_accept(
                    now,
                    member_addr,
                    key,
                    old_set,
                    remove,
                    same_gen,
                );
            }
            ProbeKind::None => {
                let cur_gid = self.desired[key].group;
                if !self.group_contains(cur_gid, member_addr)
                    && self.member_reachable_for_path(now, member_addr, &key.path)
                {
                    let mut next_members: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in self.target_members(&self.groups[&cur_gid].target).iter() {
                        let dead_unreferred = !self.default_set.contains(&m)
                            && self.members.get(&m).is_none_or(|c| {
                                matches!(c.unavailable, Some(Unavailable::Failed(_)))
                            })
                            && !self.member_referred_for_path(now, m, &key.path);
                        if !dead_unreferred {
                            next_members.push(m);
                        }
                    }
                    if !next_members.contains(&member_addr) {
                        next_members.push(member_addr);
                    }
                    let grown_target =
                        self.target_for_set(MemberSet::from_slice(&next_members));
                    let grown_gid = self.ensure_group(grown_target);
                    self.move_desired_to_group(key, grown_gid, None, None);
                    dirty_paths.push(key.path.clone());
                }
            }
            ProbeKind::Reclaim { .. } => {}
        }
        if !self.member_holds_key(member_addr, key) {
            extra_unpubs.push((member_addr, key.clone(), item.seq));
            return;
        }
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let target_matches = cur_target == *wave_target
            || (same_gen && self.group_contains(cur_gid, member_addr));
        if target_matches {
            if !self.expired_referrals.is_empty() {
                let accept_target =
                    if *wave_target == self.probe_target_for_member(now, member_addr) {
                        wave_target.clone()
                    } else {
                        cur_target
                    };
                accepted_paths.push((accept_target, key.path.clone()));
            }
            if let Some(g) = self.groups.get_mut(&cur_gid) {
                g.clear_retry();
            }
            self.release_migrating(key, item.seq, extra_unpubs);
            dirty_paths.push(key.path.clone());
        }
    }

    fn handle_batch_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave_id: WaveId,
        is_wave: bool,
        res: std::result::Result<GPooled<Vec<FromWrite>>, ()>,
        out: &mut Vec<Output>,
    ) {
        if !is_wave {
            if let Some((expected_addr, has_removal)) = self.member_ops.remove(&wave_id)
                && expected_addr == member_addr
                && let Some(con) = self.members.get_mut(&member_addr)
            {
                con.in_flight = con.in_flight.saturating_sub(1);
                if res.is_err()
                    && has_removal
                    && con.has_possible_publish()
                    && con.pending_cleanup_since.is_none()
                {
                    con.pending_cleanup_since = Some(now);
                }
            }
            self.drain_pending_reclaim_probes(now, out);
            self.reap_idle_members(now, out);
            return;
        }
        let Some(wave) = self.waves.get_mut(&wave_id) else { return };
        let Some(pos) = wave.pending_members.iter().position(|a| *a == member_addr)
        else {
            return;
        };
        wave.pending_members.swap_remove(pos);
        let wave_has_removal = wave
            .items
            .iter()
            .any(|it| PubKey::is_unpublish(&it.msg) || matches!(it.msg, ToWrite::Clear));
        if let Some(con) = self.members.get_mut(&member_addr) {
            con.in_flight = con.in_flight.saturating_sub(1);
            if res.is_err()
                && wave_has_removal
                && con.has_possible_publish()
                && con.pending_cleanup_since.is_none()
            {
                con.pending_cleanup_since = Some(now);
            }
        }
        let last_member = wave.pending_members.is_empty();

        match res {
            Err(()) => {
                if !last_member {
                    return;
                }
                let wave = self.waves.remove(&wave_id).unwrap();
                self.handle_wave_err(now, wave, out);
            }
            Ok(mut replies) => {
                let mut wave = self.waves.remove(&wave_id).unwrap();
                if wave.reclaim.is_some() {
                    self.handle_reclaim_reply(
                        now,
                        member_addr,
                        &mut wave,
                        &mut replies,
                        out,
                    );
                    if last_member {
                        self.finish_reclaim_wave(now, wave, out);
                    } else {
                        self.waves.insert(wave_id, wave);
                    }
                    return;
                }

                let wave_target = wave.target.clone();
                let wave_hops = wave.hops;
                let wave_op = wave.wire_op;
                let mut next_excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
                next_excluded.extend_from_slice(&wave.excluded);
                if !next_excluded.contains(&member_addr) {
                    next_excluded.push(member_addr);
                }

                // Deduplicate referrals across the batch so `record_referral` runs once
                // per unique referral instead of once per path.
                let mut seen_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
                let mut next_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
                let mut accepted_paths: LPooled<Vec<(Target, Path)>> = LPooled::take();
                let mut dirty_paths: LPooled<Vec<Path>> = LPooled::take();
                let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                    LPooled::take();

                let is_grow_wave = wave
                    .items
                    .iter()
                    .all(|it| matches!(it.probe, ProbeKind::Grow { .. }));
                for (item, reply) in wave.items.iter_mut().zip(replies.drain(..)) {
                    match reply {
                        FromWrite::Referral(raw) => {
                            if PubKey::is_publish(&item.msg)
                                && let Some(key) = &item.key
                            {
                                self.mark_wire_rejected(key, member_addr, wave_op);
                            }
                            if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                                if last_member && !item.settled_for_caller {
                                    item.settled_for_caller = true;
                                    if let Some(slot) = item.req.take() {
                                        let pub_info = PubKey::is_publish(&item.msg)
                                            .then(|| {
                                                item.key.as_ref().map(|k| (k, item.seq))
                                            })
                                            .flatten();
                                        self.fail_slot(
                                            slot,
                                            ResolverError::Unreachable.err(),
                                            pub_info,
                                            out,
                                        );
                                    }
                                }
                                continue;
                            }
                            let r_val = Referral::from(raw);
                            let r = match seen_refs
                                .iter()
                                .find(|prev| referral_same(prev, &r_val))
                            {
                                Some(existing) => existing.clone(),
                                None => {
                                    let arc = Arc::new(r_val);
                                    self.record_referral_with_reconcile(
                                        now,
                                        member_addr,
                                        &arc,
                                        !is_grow_wave,
                                        None,
                                        out,
                                    );
                                    seen_refs.push(arc.clone());
                                    arc
                                }
                            };
                            if PubKey::is_publish(&item.msg) {
                                self.handle_referred_publish(
                                    now,
                                    member_addr,
                                    wave_hops,
                                    last_member,
                                    &next_excluded,
                                    item,
                                    &r,
                                    &mut next_hops,
                                    &mut dirty_paths,
                                    &mut extra_unpubs,
                                    out,
                                );
                            } else if PubKey::is_unpublish(&item.msg) {
                                self.handle_referred_unpublish(
                                    wave_hops,
                                    item,
                                    &r,
                                    &mut next_hops,
                                    out,
                                );
                            } else if !item.settled_for_caller {
                                item.settled_for_caller = true;
                                if let Some(slot) = item.req.take() {
                                    self.finish_slot(slot, FromWrite::Unpublished, out);
                                }
                            }
                        }
                        other => {
                            if !item.settled_for_caller {
                                item.settled_for_caller = true;
                                if let Some(slot) = item.req.take() {
                                    self.finish_slot(slot, other.clone(), out);
                                }
                            }
                            if other == FromWrite::Published
                                && PubKey::is_publish(&item.msg)
                            {
                                if let Some(key) = &item.key {
                                    self.clear_member_referred(member_addr, &key.path);
                                    self.settle_pending_publish_for_key(
                                        key, item.seq, out,
                                    );
                                }
                                self.handle_published_reply(
                                    now,
                                    member_addr,
                                    &wave_target,
                                    item,
                                    &mut accepted_paths,
                                    &mut dirty_paths,
                                    &mut extra_unpubs,
                                );
                            } else if PubKey::is_publish(&item.msg)
                                && let Some(key) = &item.key
                            {
                                if other == FromWrite::Denied {
                                    self.clear_member_referred(member_addr, &key.path);
                                }
                                self.mark_wire_rejected(key, member_addr, wave_op);
                            }
                        }
                    }
                }

                let finished_wave = if last_member {
                    Some(wave)
                } else {
                    self.waves.insert(wave_id, wave);
                    None
                };
                self.unpublish_batch(now, &mut extra_unpubs, out);
                self.dispatch_referred_hops(
                    now,
                    next_hops,
                    wave_hops + 1,
                    &next_excluded,
                    out,
                );
                for (target, path) in accepted_paths.drain(..) {
                    self.check_expired_referrals_on_accept(now, &target, &path, out);
                }
                if let Some(wave) = finished_wave {
                    self.finish_wave_items(now, wave.wire_op, &wave.items, out);
                }
                if !dirty_paths.is_empty() {
                    self.sync_paths_errors(dirty_paths.drain(..), out);
                }
                self.drain_pending_reclaim_probes(now, out);
                self.reap_idle_members(now, out);
            }
        }
    }

    fn clear_all_state(&mut self) {
        self.desired.clear();
        self.migrating.clear();
        self.expired_referrals.clear();
        self.pending_shrinks.clear();
        self.pending_reclaim_probes.clear();
        for g in self.groups.values_mut() {
            g.published.write().clear();
            g.clear_retry();
        }
        for con in self.members.values_mut() {
            con.published.write().holding.clear();
            con.refused.clear();
        }
    }

    fn handle_clear_cmd(&mut self, now: Instant, req_id: ReqId, out: &mut Vec<Output>) {
        self.next_seq += 1;
        let seq = self.next_seq;
        // Gather every cluster that needs Clear before emptying state.
        let mut targets: LPooled<Vec<Target>> = LPooled::take();
        targets.push(Target::Default);
        let mut covered: LPooled<AHashSet<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            covered.insert(m);
        }
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && !g.published.read().is_empty()
                && !targets.contains(&g.target)
            {
                targets.push(g.target.clone());
                for &m in set.iter() {
                    covered.insert(m);
                }
            }
        }
        let mut extra_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&m, con) in self.members.iter() {
            if covered.contains(&m) {
                continue;
            }
            let needs_clear = !member_published_is_empty(&con.published)
                || con.degraded
                || con.pending_clear
                || !con.pending_unpublish.is_empty()
                || matches!(con.state, ConnState::Republishing { .. })
                || matches!(
                    &con.in_flight_op,
                    Some(InFlightOp::Batch(q))
                        if q.batch.iter().any(|(_, msg)| PubKey::is_publish(msg))
                )
                || con
                    .queued
                    .iter()
                    .any(|q| q.batch.iter().any(|(_, msg)| PubKey::is_publish(msg)));
            if needs_clear {
                extra_members.push(m);
            }
        }
        for m in extra_members.drain(..) {
            targets.push(Target::Cluster(MemberSet::from_slice(&[m])));
        }

        self.clear_all_state();
        let mut clear_events = WRITE_EVENTS.take();
        let mut reported_paths: LPooled<Vec<Path>> = LPooled::take();
        reported_paths.extend(self.last_reported.drain().map(|(p, _)| p));
        reported_paths.sort_unstable();
        for path in reported_paths.drain(..) {
            self.emit_event(
                &mut clear_events,
                WriteEvent { path, errors: PublishErrors::default() },
                out,
            );
        }
        self.send_events(clear_events, out);

        self.clear_reqs
            .insert(req_id, ClearReq { remaining: targets.len(), first_err: None });
        for target in targets.drain(..) {
            let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
            items.push(WaveItem {
                req: Some(ReqSlot::Clear(req_id)),
                seq,
                msg: ToWrite::Clear,
                key: None,
                hop_gen: 0,
                settled_for_caller: false,
                probe: ProbeKind::None,
            });
            self.launch_wave(now, target, 0, LPooled::take(), items, None, out);
        }
    }

    fn handle_send_cmd(
        &mut self,
        now: Instant,
        req_id: ReqId,
        batch: GPooled<Vec<ToWrite>>,
        out: &mut Vec<Output>,
    ) {
        if batch.is_empty() {
            out.push(Output::FinishSend {
                req: req_id,
                result: Ok(RAWFROMWRITEPOOL.take()),
            });
            return;
        }
        self.send_reqs.insert(
            req_id,
            ClientReq {
                finished: FROMWRITEPOOL.take(),
                remaining: batch.len(),
                first_err: None,
                failed_pubs: LPooled::take(),
                has_non_pub_err: false,
            },
        );

        // Pre-scan for the last operation affecting each PubKey and last Clear inside
        // this batch so superseded earlier ops in the same batch don't hit the wire out
        // of order.
        let mut last_clear: Option<usize> = None;
        let mut last_for_key: LPooled<AHashMap<PubKey, (usize, bool)>> = LPooled::take();
        for (idx, msg) in batch.iter().enumerate() {
            if matches!(msg, ToWrite::Clear) {
                last_clear = Some(idx);
                last_for_key.clear();
            } else if let Some(key) = PubKey::from_write(msg) {
                last_for_key.insert(key, (idx, PubKey::is_publish(msg)));
            }
        }

        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();

        for (idx, msg) in batch.iter().enumerate() {
            self.next_seq += 1;
            let seq = self.next_seq;
            if let Some(c) = last_clear
                && idx < c
            {
                self.finish_slot(ReqSlot::Send(req_id, idx), FromWrite::Unpublished, out);
                continue;
            }
            match msg {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if let Some(&(last_idx, last_is_pub)) = last_for_key.get(&key)
                        && idx < last_idx
                    {
                        let r = if last_is_pub {
                            FromWrite::Published
                        } else {
                            FromWrite::Unpublished
                        };
                        self.finish_slot(ReqSlot::Send(req_id, idx), r, out);
                        continue;
                    }
                    let mut target = self.route_path(now, &key.path);
                    if let Some(meta) = self.desired.get(&key) {
                        let cur_target = &self.groups[&meta.group].target;
                        if *cur_target != Target::Stranded
                            && *cur_target != target
                            && let Target::Cluster(cur_set) = cur_target
                        {
                            let routed_members = self.target_members(&target);
                            let split_active = routed_members.iter().any(|m| {
                                self.member_live_referral(now, *m, &key.path).is_some_and(
                                    |(_, r_set)| {
                                        r_set.shares_member(cur_set)
                                            || (!cur_set.contains(m)
                                                && cur_set.shares_member(&routed_members))
                                    },
                                )
                            });
                            if split_active {
                                target = cur_target.clone();
                            }
                        }
                    }
                    let gid = self.ensure_group(target.clone());
                    self.next_hop_gen += 1;
                    let hop_gen = self.next_hop_gen;
                    if let Some(meta) = self.desired.get_mut(&key) {
                        meta.hop_gen = hop_gen;
                        self.move_desired_to_group(
                            &key,
                            gid,
                            Some((seq, msg.clone())),
                            None,
                        );
                    } else {
                        self.desired
                            .insert(key.clone(), DesiredMeta { group: gid, hop_gen });
                        self.groups
                            .get(&gid)
                            .unwrap()
                            .published
                            .write()
                            .insert(key.clone(), (seq, msg.clone()));
                        self.note_repub_key(gid, &key);
                    }
                    dirty.push(key.path.clone());
                    by_target.entry(target).or_insert_with(LPooled::take).push(
                        WaveItem {
                            req: Some(ReqSlot::Send(req_id, idx)),
                            seq,
                            msg: msg.clone(),
                            key: Some(key),
                            hop_gen,
                            settled_for_caller: false,
                            probe: ProbeKind::None,
                        },
                    );
                }
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if let Some(&(last_idx, last_is_pub)) = last_for_key.get(&key)
                        && idx < last_idx
                    {
                        if last_is_pub && let Some(meta) = self.desired.remove(&key) {
                            let old_members =
                                self.target_members(&self.groups[&meta.group].target);
                            self.groups[&meta.group].published.write().swap_remove(&key);
                            for &m in old_members.iter() {
                                if let Some(con) = self.members.get_mut(&m) {
                                    con.refused.remove(&key);
                                }
                                extra_unpubs.push((m, key.clone(), seq));
                            }
                            self.release_migrating(&key, seq, &mut extra_unpubs);
                            dirty.push(key.path.clone());
                        }
                        self.finish_slot(
                            ReqSlot::Send(req_id, idx),
                            FromWrite::Unpublished,
                            out,
                        );
                        continue;
                    }
                    let removed = self.desired.remove(&key);
                    dirty.push(key.path.clone());
                    match removed {
                        Some(meta) => {
                            let old_target = self.groups[&meta.group].target.clone();
                            self.groups[&meta.group].published.write().swap_remove(&key);
                            for &m in self.target_members(&old_target).iter() {
                                if let Some(con) = self.members.get_mut(&m) {
                                    con.refused.remove(&key);
                                }
                            }
                            let mut held = self.migrating.remove(&key);
                            if let Some(holders) = held.as_ref() {
                                for &m in holders.iter() {
                                    if let Some(con) = self.members.get_mut(&m) {
                                        con.published.write().holding.swap_remove(&key);
                                        con.refused.remove(&key);
                                    }
                                }
                            }
                            let primary = match old_target {
                                Target::Stranded => match held.as_ref() {
                                    Some(h) if !h.is_empty() => {
                                        Some(Target::Cluster(MemberSet::from_slice(h)))
                                    }
                                    _ => None,
                                },
                                t => Some(t),
                            };
                            let primary_members = primary
                                .as_ref()
                                .map(|t| self.target_members(t))
                                .unwrap_or_else(|| MemberSet(Arc::from([])));
                            if let Some(mut holders) = held.take() {
                                for m in holders.drain(..) {
                                    if !primary_members.contains(&m) {
                                        extra_unpubs.push((m, key.clone(), seq));
                                    }
                                }
                            }
                            match primary {
                                Some(t) => {
                                    by_target
                                        .entry(t)
                                        .or_insert_with(LPooled::take)
                                        .push(WaveItem {
                                            req: Some(ReqSlot::Send(req_id, idx)),
                                            seq,
                                            msg: msg.clone(),
                                            key: Some(key),
                                            hop_gen: 0,
                                            settled_for_caller: false,
                                            probe: ProbeKind::None,
                                        });
                                }
                                None => {
                                    self.finish_slot(
                                        ReqSlot::Send(req_id, idx),
                                        FromWrite::Unpublished,
                                        out,
                                    );
                                }
                            }
                        }
                        None => {
                            let target = self.route_path(now, &key.path);
                            by_target.entry(target).or_insert_with(LPooled::take).push(
                                WaveItem {
                                    req: Some(ReqSlot::Send(req_id, idx)),
                                    seq,
                                    msg: msg.clone(),
                                    key: Some(key),
                                    hop_gen: 0,
                                    settled_for_caller: false,
                                    probe: ProbeKind::None,
                                },
                            );
                        }
                    }
                }
                ToWrite::Clear => {
                    self.clear_all_state();
                    let mut reported: LPooled<Vec<Path>> =
                        self.last_reported.keys().cloned().collect();
                    reported.sort_unstable();
                    dirty.extend(reported.drain(..));
                    let mut other_members: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in self.members.keys() {
                        if !self.default_set.contains(&m) {
                            other_members.push(m);
                        }
                    }
                    for m in other_members.drain(..) {
                        let mut b = TOWRITEPOOL.take();
                        b.push((seq, ToWrite::Clear));
                        self.send_fire_and_forget(now, m, b, out);
                    }
                    by_target.entry(Target::Default).or_insert_with(LPooled::take).push(
                        WaveItem {
                            req: Some(ReqSlot::Send(req_id, idx)),
                            seq,
                            msg: ToWrite::Clear,
                            key: None,
                            hop_gen: 0,
                            settled_for_caller: false,
                            probe: ProbeKind::None,
                        },
                    );
                }
                ToWrite::Heartbeat => {
                    let target = match write_path(msg) {
                        None => Target::Default,
                        Some(p) => self.route_path(now, p),
                    };
                    by_target.entry(target).or_insert_with(LPooled::take).push(
                        WaveItem {
                            req: Some(ReqSlot::Send(req_id, idx)),
                            seq,
                            msg: ToWrite::Heartbeat,
                            key: None,
                            hop_gen: 0,
                            settled_for_caller: false,
                            probe: ProbeKind::None,
                        },
                    );
                }
            }
        }

        self.unpublish_batch(now, &mut extra_unpubs, out);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_waves_by_target(now, by_target, 0, &[], out);
    }

    fn handle_wakeup_tick(&mut self, now: Instant, out: &mut Vec<Output>) {
        let mut expired: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        self.router.take_expired(now, &mut expired);
        if !expired.is_empty() {
            self.record_expired_gc(&expired);
            self.probe_expired_referrals(now, &expired, out);
        }
        let mut member_expired: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        let mut parent_expired: LPooled<Vec<(SocketAddr, MemberSet)>> = LPooled::take();
        for (&addr, con) in self.members.iter_mut() {
            con.referred.take_expired(now, &mut member_expired);
            if let Some((_, Some(exp))) = &con.parent_referred
                && *exp <= now
            {
                let (set, _) = con.parent_referred.take().unwrap();
                parent_expired.push((addr, set));
            }
        }
        for (exp_path, exp_set) in member_expired.drain(..) {
            if exp_path == self.default_ref.path || exp_set == self.default_set {
                continue;
            }
            if self.has_cluster_group_sharing(&exp_set)
                && !self
                    .expired_referrals
                    .iter()
                    .any(|(p, s)| *p == exp_path && *s == exp_set)
            {
                self.expired_referrals.push((exp_path.clone(), exp_set.clone()));
            }
            let mut gids = self.cluster_groups_for_expired_prefix(&exp_path, &exp_set);
            for gid in gids.drain(..) {
                self.launch_reclaim_probe(
                    now,
                    gid,
                    exp_path.clone(),
                    Target::Default,
                    None,
                    out,
                );
            }
        }
        for (addr, exp_set) in parent_expired.drain(..) {
            let probe_target = self.probe_target_for_member(now, addr);
            let root = Path::from("/");
            let mut gids = self.cluster_groups_for_expired_prefix(&root, &exp_set);
            for gid in gids.drain(..) {
                self.launch_reclaim_probe(
                    now,
                    gid,
                    root.clone(),
                    probe_target.clone(),
                    Some(addr),
                    out,
                );
            }
        }

        let mut due_gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            if g.retry_at.is_some_and(|at| at <= now) {
                due_gids.push(g.id);
            }
        }
        if !due_gids.is_empty() {
            let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
                LPooled::take();
            let mut dirty: LPooled<Vec<Path>> = LPooled::take();
            for gid in due_gids.drain(..) {
                let Some(cur_target) = self.groups.get(&gid).map(|g| g.target.clone())
                else {
                    continue;
                };
                match cur_target {
                    Target::Stranded => {
                        self.groups.get_mut(&gid).unwrap().retry_at = None;
                        let mut entries: LPooled<Vec<(PubKey, u64, ToWrite)>> =
                            LPooled::take();
                        for (key, (seq, msg)) in self.groups[&gid].published.read().iter()
                        {
                            entries.push((key.clone(), *seq, msg.clone()));
                        }
                        for (key, seq, msg) in entries.drain(..) {
                            self.next_hop_gen += 1;
                            let hop_gen = self.next_hop_gen;
                            if let Some(meta) = self.desired.get_mut(&key) {
                                meta.hop_gen = hop_gen;
                            }
                            self.move_desired_to_group(
                                &key,
                                self.default_group,
                                None,
                                None,
                            );
                            dirty.push(key.path.clone());
                            by_target
                                .entry(Target::Default)
                                .or_insert_with(LPooled::take)
                                .push(WaveItem {
                                    req: None,
                                    seq,
                                    msg,
                                    key: Some(key),
                                    hop_gen,
                                    settled_for_caller: true,
                                    probe: ProbeKind::None,
                                });
                        }
                    }
                    Target::Cluster(old_set) => {
                        let old_target = Target::Cluster(old_set.clone());
                        if !self.target_all_failed(&old_target) {
                            self.groups.get_mut(&gid).unwrap().clear_retry();
                            continue;
                        }
                        let mut entries: LPooled<Vec<(PubKey, u64, ToWrite)>> =
                            LPooled::take();
                        for (key, (seq, msg)) in self.groups[&gid].published.read().iter()
                        {
                            entries.push((key.clone(), *seq, msg.clone()));
                        }
                        for (key, seq, msg) in entries.drain(..) {
                            let routed = self.route_path(now, &key.path);
                            if routed == old_target {
                                continue;
                            }
                            self.next_hop_gen += 1;
                            let hop_gen = self.next_hop_gen;
                            if let Some(meta) = self.desired.get_mut(&key) {
                                meta.hop_gen = hop_gen;
                            }
                            let new_gid = self.ensure_group(routed.clone());
                            self.move_desired_to_group(&key, new_gid, None, None);
                            dirty.push(key.path.clone());
                            by_target.entry(routed).or_insert_with(LPooled::take).push(
                                WaveItem {
                                    req: None,
                                    seq,
                                    msg,
                                    key: Some(key),
                                    hop_gen,
                                    settled_for_caller: true,
                                    probe: ProbeKind::None,
                                },
                            );
                        }
                        let still_has = !self.groups[&gid].published.read().is_empty();
                        if still_has {
                            let mut prefixes: LPooled<Vec<Path>> = LPooled::take();
                            for (p, r) in self.router.live_entries(now) {
                                if *p != self.default_ref.path
                                    && MemberSet::from_referral(r).shares_member(&old_set)
                                    && !prefixes.contains(p)
                                {
                                    prefixes.push(p.clone());
                                }
                            }
                            for con in self.members.values() {
                                if matches!(con.unavailable, Some(Unavailable::Failed(_)))
                                {
                                    continue;
                                }
                                for (p, r_set) in con.referred.live_entries(now) {
                                    if p != self.default_ref.path
                                        && r_set.shares_member(&old_set)
                                        && !prefixes.contains(&p)
                                    {
                                        prefixes.push(p);
                                    }
                                }
                            }
                            for prefix in prefixes.drain(..) {
                                self.launch_reclaim_probe(
                                    now,
                                    gid,
                                    prefix,
                                    Target::Default,
                                    None,
                                    out,
                                );
                            }
                            self.groups.get_mut(&gid).unwrap().schedule_retry(now);
                        } else {
                            self.groups.get_mut(&gid).unwrap().clear_retry();
                        }
                    }
                    Target::Default => {
                        self.groups.get_mut(&gid).unwrap().clear_retry();
                    }
                }
            }
            if !dirty.is_empty() {
                self.sync_paths_errors(dirty.drain(..), out);
            }
            self.launch_waves_by_target(now, by_target, 0, &[], out);
        }

        let mut due_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&addr, con) in self.members.iter() {
            if con.next_timer().is_some_and(|at| at <= now) {
                due_members.push(addr);
            }
        }
        for addr in due_members.drain(..) {
            let Some(con) = self.members.get_mut(&addr) else { continue };
            if con.in_flight_op.is_some()
                || matches!(
                    con.state,
                    ConnState::Opening(_) | ConnState::Republishing { .. }
                )
            {
                continue;
            }
            if let ConnState::Ready(con_id) = con.state
                && con.disconnect_at.is_some_and(|at| at <= now)
            {
                if con.active {
                    con.active = false;
                    con.disconnect_at = Some(now + con.linger_interval);
                } else {
                    info!("write_con dropping inactive connection");
                    self.close_socket(addr, con_id, out);
                }
            }
            let Some(con) = self.members.get_mut(&addr) else { continue };
            if con.in_flight_op.is_some()
                || matches!(
                    con.state,
                    ConnState::Opening(_) | ConnState::Republishing { .. }
                )
            {
                continue;
            }
            if con.heartbeat_at <= now {
                con.heartbeat_at = now + con.hb_interval;
                if con.active && !con.degraded {
                    con.active = false;
                } else {
                    con.retry_attempts = 0;
                    con.retry_at = None;
                    self.send_member_heartbeat(addr, out);
                }
                continue;
            }
            if matches!(con.state, ConnState::Idle)
                && con.retry_at.is_some_and(|at| at <= now)
            {
                con.retry_at = None;
                self.open_member(addr, out);
            }
        }
        self.reap_idle_members(now, out);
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

struct DriverCon {
    tx: mpsc::UnboundedSender<ConCmd>,
    _stop: oneshot::Sender<()>,
}

struct WriteDriver {
    core: Core,
    default_rx: watch::Receiver<Arc<Referral>>,
    desired_auth: DesiredAuth,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    krb5_ctxs: Arc<Mutex<AHashMap<SocketAddr, K5CtxWrap<ClientCtx>>>>,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    tls: Option<tls::CachedConnector>,
    events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
    in_tx: mpsc::UnboundedSender<Input>,
    cons: AHashMap<ConId, DriverCon>,
    send_waiters: AHashMap<ReqId, oneshot::Sender<Result<GPooled<Vec<FromWrite>>>>>,
    clear_waiters: AHashMap<ReqId, oneshot::Sender<Result<()>>>,
}

impl WriteDriver {
    fn new(
        default_rx: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        write_addr: SocketAddr,
        priority: PublisherPriority,
        tls: Option<tls::CachedConnector>,
        events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        in_tx: mpsc::UnboundedSender<Input>,
    ) -> Self {
        let default_ref = default_rx.borrow().clone();
        let seed: u64 = rng().random();
        Self {
            core: Core::new(default_ref, RetryJitter::Rng(seed), DEFAULT_MAX_QUEUE),
            default_rx,
            desired_auth,
            secrets,
            krb5_ctxs: Arc::new(Mutex::new(AHashMap::default())),
            write_addr,
            priority,
            tls,
            events,
            in_tx,
            cons: AHashMap::default(),
            send_waiters: AHashMap::default(),
            clear_waiters: AHashMap::default(),
        }
    }

    fn drive_step(&mut self, now: Instant, input: Input) {
        let mut out: LPooled<Vec<Output>> = LPooled::take();
        self.core.step(now, input, &mut out);
        self.apply_outputs(&mut out);
    }

    fn apply_outputs(&mut self, out: &mut LPooled<Vec<Output>>) {
        for action in out.drain(..) {
            match action {
                Output::Open { con, addr, auth } => {
                    let (tx, rx) = mpsc::unbounded();
                    let (stop_tx, stop_rx) = oneshot::channel();
                    let desired_auth = self.desired_auth.clone();
                    let secrets = self.secrets.clone();
                    let krb5_ctxs = self.krb5_ctxs.clone();
                    let tls = self.tls.clone();
                    let write_addr = self.write_addr;
                    let priority = self.priority;
                    let in_tx = self.in_tx.clone();
                    task::spawn(async move {
                        run_connection_task(
                            con,
                            addr,
                            auth,
                            write_addr,
                            priority,
                            desired_auth,
                            secrets,
                            krb5_ctxs,
                            tls,
                            rx,
                            in_tx,
                            stop_rx,
                        )
                        .await;
                        info!("write task for {:?} exited", addr);
                    });
                    self.cons.insert(con, DriverCon { tx, _stop: stop_tx });
                }
                Output::Close { con } => {
                    self.cons.remove(&con);
                }
                Output::Send { con, op, batch } => {
                    if let Some(dc) = self.cons.get(&con) {
                        let _ = dc.tx.unbounded_send(ConCmd::Send { op, batch });
                    }
                }
                Output::Republish { con, op, prefix, published } => {
                    if let Some(dc) = self.cons.get(&con) {
                        let _ = dc.tx.unbounded_send(ConCmd::Republish {
                            op,
                            prefix,
                            published,
                        });
                    }
                }
                Output::FinishSend { req, result } => {
                    if let Some(tx) = self.send_waiters.remove(&req) {
                        let _ = tx.send(result);
                    }
                }
                Output::FinishClear { req, result } => {
                    if let Some(tx) = self.clear_waiters.remove(&req) {
                        let _ = tx.send(result);
                    }
                }
                Output::Report(batch) => {
                    if !batch.is_empty()
                        && let Some(events) = &self.events
                        && events.unbounded_send(batch).is_err()
                    {
                        self.events = None;
                    }
                }
            }
        }
    }

    async fn run(
        mut self,
        mut cmd_rx: mpsc::UnboundedReceiver<Command>,
        mut in_rx: mpsc::UnboundedReceiver<Input>,
    ) {
        loop {
            let next_wakeup = self.core.next_wakeup();
            select_biased! {
                () = addrs_changed(&mut self.default_rx).fuse() => {
                    let new_ref = self.default_rx.borrow_and_update().clone();
                    self.drive_step(Instant::now(), Input::Default(new_ref));
                },
                ev = in_rx.next().fuse() => match ev {
                    None => break,
                    Some(ev) => self.drive_step(Instant::now(), ev),
                },
                cmd = cmd_rx.next().fuse() => match cmd {
                    None => break,
                    Some(Command::Send { batch, reply }) => {
                        let req = ReqId::new();
                        self.send_waiters.insert(req, reply);
                        self.drive_step(Instant::now(), Input::Send { req, batch });
                    }
                    Some(Command::Clear { reply }) => {
                        let req = ReqId::new();
                        self.clear_waiters.insert(req, reply);
                        self.drive_step(Instant::now(), Input::Clear { req });
                    }
                },
                _ = async {
                    match next_wakeup {
                        Some(at) => time::sleep_until(at).await,
                        None => future::pending::<()>().await,
                    }
                }.fuse() => {
                    self.drive_step(Instant::now(), Input::Tick);
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WriteClient {
    tx: mpsc::UnboundedSender<Command>,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
}

impl WriteClient {
    pub(crate) fn new(
        default: Config,
        desired_auth: DesiredAuth,
        write_addr: SocketAddr,
        priority: PublisherPriority,
    ) -> (Self, mpsc::UnboundedReceiver<GPooled<Vec<WriteEvent>>>) {
        let secrets = Arc::new(RwLock::new(AHashMap::default()));
        let tls = default.tls.clone().map(tls::CachedConnector::new);
        let referral = Arc::new(default.clone().to_referral());
        let (default_tx, default_rx) = watch::channel(referral);
        // Dropped immediately for a config that has no origin, which leaves
        // `rx` frozen on the value it was created with.
        crate::config::watch::follow(&default, default_tx);
        let (events_tx, events_rx) = mpsc::unbounded();
        let (cmd_tx, cmd_rx) = mpsc::unbounded();
        let (in_tx, in_rx) = mpsc::unbounded();
        let driver = WriteDriver::new(
            default_rx,
            desired_auth,
            secrets.clone(),
            write_addr,
            priority,
            tls,
            Some(events_tx),
            in_tx,
        );
        task::spawn(async move {
            driver.run(cmd_rx, in_rx).await;
            info!("write manager exited");
        });
        (Self { tx: cmd_tx, secrets }, events_rx)
    }

    pub(crate) async fn send(
        &self,
        batch: &GPooled<Vec<ToWrite>>,
    ) -> Result<GPooled<Vec<FromWrite>>> {
        let mut owned = RAWTOWRITEPOOL.take();
        owned.extend(batch.iter().cloned());
        let (tx, rx) = oneshot::channel();
        self.tx
            .unbounded_send(Command::Send { batch: owned, reply: tx })
            .map_err(|_| ResolverError::Unreachable.err())?;
        rx.await.map_err(|_| ResolverError::Unreachable.err())?
    }

    pub(crate) async fn clear(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .unbounded_send(Command::Clear { reply: tx })
            .map_err(|_| ResolverError::Unreachable.err())?;
        rx.await.map_err(|_| ResolverError::Unreachable.err())?
    }

    pub(crate) fn secrets(&self) -> Arc<RwLock<AHashMap<SocketAddr, u128>>> {
        Arc::clone(&self.secrets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    struct CoreHarness {
        core: Core,
        now: Instant,
        events: Vec<WriteEvent>,
        outputs: Vec<Output>,
        path: Path,
    }

    struct DriverHarness {
        driver: WriteDriver,
        now: Instant,
        in_rx: mpsc::UnboundedReceiver<Input>,
        path: Path,
    }

    fn referral_with_auth(addrs: &[(SocketAddr, Auth)]) -> Arc<Referral> {
        Arc::new(Referral {
            path: Path::from("/"),
            ttl: None,
            addrs: GPooled::orphan(addrs.iter().cloned().collect()),
        })
    }

    fn referral(addrs: &[SocketAddr]) -> Arc<Referral> {
        Arc::new(Referral {
            path: Path::from("/"),
            ttl: None,
            addrs: GPooled::orphan(
                addrs.iter().map(|addr| (*addr, Auth::Anonymous)).collect(),
            ),
        })
    }

    impl CoreHarness {
        fn new(initial: &[SocketAddr]) -> Self {
            let path = Path::from("/test");
            let now = Instant::now();
            let mut core =
                Core::new(referral(initial), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            let def_gid = core.default_group;
            core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
            core.groups
                .get(&def_gid)
                .unwrap()
                .published
                .write()
                .insert(key, (0, ToWrite::Publish(path.clone())));
            let mut out = Vec::new();
            for &a in initial {
                core.ensure_member(now, a, true, &mut out);
            }
            let mut h = Self { core, now, events: Vec::new(), outputs: Vec::new(), path };
            h.collect(out);
            h
        }

        fn collect(&mut self, mut out: Vec<Output>) {
            for ev in out.drain(..) {
                if let Output::Report(mut batch) = ev {
                    self.events.extend(batch.drain(..));
                } else {
                    self.outputs.push(ev);
                }
            }
        }

        fn core(&self) -> &Core {
            &self.core
        }

        fn core_mut(&mut self) -> &mut Core {
            &mut self.core
        }

        fn run(&mut self, f: impl FnOnce(&mut Core, Instant, &mut Vec<Output>)) {
            let mut out = Vec::new();
            f(&mut self.core, self.now, &mut out);
            self.collect(out);
        }

        fn step(&mut self, input: Input) {
            let mut out = Vec::new();
            self.core.step(self.now, input, &mut out);
            self.collect(out);
        }

        fn reconcile(&mut self, addrs: &[SocketAddr]) {
            self.step(Input::Default(referral(addrs)));
        }

        fn publish(&mut self, path: &str, target: &[SocketAddr]) {
            let path = Path::from(ArcStr::from(path));
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            let group =
                self.core.ensure_group(Target::Cluster(MemberSet::from_slice(target)));
            self.core.desired.insert(key.clone(), DesiredMeta { group, hop_gen: 0 });
            let published = &self.core.groups[&group].published;
            published.write().insert(key, (1, ToWrite::Publish(path)));
        }

        fn refer(&mut self, from: SocketAddr, path: &str, to: SocketAddr) {
            let r = Arc::new(Referral {
                path: Path::from(ArcStr::from(path)),
                ttl: Some(60),
                addrs: GPooled::orphan(vec![(to, Auth::Anonymous)]),
            });
            self.run(|core, now, out| core.record_referral(now, from, &r, out));
        }

        fn con_id_of(&self, a: SocketAddr) -> ConId {
            self.core.members[&a].state.active_con().expect("active con")
        }

        fn bring_up(
            &mut self,
            a: SocketAddr,
            ttl_expired: bool,
            repub_replies: Vec<(PubKey, u64, FromWrite)>,
        ) -> ConId {
            if matches!(self.core.members[&a].state, ConnState::Idle) {
                self.run(|core, _, out| core.open_member(a, out));
            }
            let con = self.con_id_of(a);
            if matches!(self.core.members[&a].state, ConnState::Opening(_)) {
                self.step(Input::Connected { con, ttl: TTL, ttl_expired, mount: None });
            }
            if let ConnState::Republishing { con: rc, op, n_prefix, .. } =
                self.core.members[&a].state
            {
                let mut prefix_replies = RAWFROMWRITEPOOL.take();
                for _ in 0..n_prefix {
                    prefix_replies.push(FromWrite::Unpublished);
                }
                let mut replies = REPUBLISH_REPLIES.take();
                replies.extend(repub_replies);
                let total_pub = {
                    let mp = self.core.members[&a].published.read();
                    mp.holding.len()
                        + mp.groups.iter().map(|g| g.read().len()).sum::<usize>()
                };
                let accepted = total_pub > replies.len();
                self.step(Input::RepublishReplies {
                    con: rc,
                    op,
                    prefix_replies,
                    replies,
                    accepted,
                    complete: true,
                });
            }
            con
        }

        fn fail(&mut self, a: SocketAddr, reason: PublishError) {
            if matches!(self.core.members[&a].state, ConnState::Idle) {
                self.run(|core, _, out| core.open_member(a, out));
            }
            let con = self.con_id_of(a);
            self.step(Input::Lost { con, reason });
        }

        fn errors(&self) -> PublishErrors {
            self.core.condition_for_path(&self.path)
        }
    }

    impl DriverHarness {
        fn new(initial: &[SocketAddr]) -> Self {
            let path = Path::from("/test");
            let now = Instant::now();
            let (_default_tx, default_rx) = watch::channel(referral(initial));
            let (in_tx, in_rx) = mpsc::unbounded();
            let mut driver = WriteDriver::new(
                default_rx,
                DesiredAuth::Anonymous,
                Arc::new(RwLock::new(AHashMap::default())),
                addr(0),
                PublisherPriority::Normal,
                None,
                None,
                in_tx,
            );
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            let def_gid = driver.core.default_group;
            driver
                .core
                .desired
                .insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
            driver
                .core
                .groups
                .get(&def_gid)
                .unwrap()
                .published
                .write()
                .insert(key, (0, ToWrite::Publish(path.clone())));
            let mut out: LPooled<Vec<Output>> = LPooled::take();
            for &a in initial {
                driver.core.ensure_member(now, a, true, &mut out);
            }
            driver.apply_outputs(&mut out);
            Self { driver, now, in_rx, path }
        }

        fn core(&self) -> &Core {
            &self.driver.core
        }

        fn core_mut(&mut self) -> &mut Core {
            &mut self.driver.core
        }

        fn run_core(&mut self, f: impl FnOnce(&mut Core, Instant, &mut Vec<Output>)) {
            let mut out: LPooled<Vec<Output>> = LPooled::take();
            f(&mut self.driver.core, self.now, &mut out);
            self.driver.apply_outputs(&mut out);
        }

        fn reconcile(&mut self, addrs: &[SocketAddr]) {
            self.driver.drive_step(self.now, Input::Default(referral(addrs)));
        }

        fn step(&mut self, input: Input) {
            self.driver.drive_step(self.now, input);
        }

        fn errors(&self) -> PublishErrors {
            self.driver.core.condition_for_path(&self.path)
        }
    }

    fn addr(member: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], member))
    }

    #[tokio::test]
    async fn settled_states_match_acceptance() {
        for live in 0..=7_usize {
            let addrs: Vec<SocketAddr> = (1..=live as u16).map(addr).collect();
            let mut h = CoreHarness::new(&addrs);
            let path = h.path.clone();
            for mut state in 0..4_usize.pow(live as u32) {
                let mut accepted = false;
                for &a in &addrs {
                    let outcome = state % 4;
                    state /= 4;
                    let con = h.core_mut().members.get_mut(&a).unwrap();
                    con.unavailable = if outcome >= 2 {
                        Some(Unavailable::Failed(PublishError::ResolverUnreachable))
                    } else {
                        None
                    };
                    con.refused.clear();
                    if outcome % 2 == 1 {
                        con.refused.insert(
                            PubKey { path: path.clone(), kind: PubKind::Val },
                            PublishError::Denied,
                        );
                    }
                    accepted |= outcome == 0;
                }
                let errors = h.errors();
                assert_eq!(errors.contains(PublishError::NotPublished), !accepted);
            }
        }
    }

    #[tokio::test]
    async fn adding_a_member_waits_for_its_publish_outcome() {
        let mut h = CoreHarness::new(&[addr(1)]);
        let key = PubKey { path: h.path.clone(), kind: PubKind::Val };
        h.bring_up(addr(1), false, vec![(key, 0, FromWrite::Denied)]);
        let refused = h.errors();
        assert!(refused.contains(PublishError::NotPublished));

        h.reconcile(&[addr(1), addr(2)]);
        assert_eq!(h.errors(), refused);
        let added = h.con_id_of(addr(2));
        h.step(Input::Connected {
            con: added,
            ttl: TTL,
            ttl_expired: false,
            mount: None,
        });
        assert_eq!(h.errors(), refused);
        let ConnState::Republishing { op, n_prefix, .. } =
            h.core().members[&addr(2)].state
        else {
            panic!("expected republishing");
        };
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        for _ in 0..n_prefix {
            prefix_replies.push(FromWrite::Unpublished);
        }
        h.step(Input::RepublishReplies {
            con: added,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: true,
            complete: true,
        });
        assert_eq!(h.errors(), PublishError::Denied.into());
    }

    #[tokio::test]
    async fn refusing_members_never_report_acceptance_on_recovery() {
        let mut h = CoreHarness::new(&[addr(1), addr(2)]);
        let key = PubKey { path: h.path.clone(), kind: PubKind::Val };
        h.bring_up(addr(1), false, vec![(key.clone(), 0, FromWrite::Denied)]);
        for unavailable in
            [Unavailable::Pending, Unavailable::Failed(PublishError::ResolverUnreachable)]
        {
            {
                let m2 = h.core_mut().members.get_mut(&addr(2)).unwrap();
                if let Some(old) = m2.state.active_con() {
                    h.core_mut().con_to_member.remove(&old);
                }
                let m2 = h.core_mut().members.get_mut(&addr(2)).unwrap();
                m2.state = ConnState::Idle;
                m2.degraded = true;
                m2.unavailable = Some(unavailable);
            }
            assert!(h.errors().contains(PublishError::NotPublished));
            h.bring_up(addr(2), true, vec![(key.clone(), 0, FromWrite::Denied)]);
            assert!(h.errors().contains(PublishError::NotPublished));
            assert!(h.errors().contains(PublishError::Denied));
            assert!(!h.errors().contains(PublishError::ResolverUnreachable));
        }
    }

    #[tokio::test]
    async fn retired_connection_events_cannot_affect_its_replacement() {
        let mut h = CoreHarness::new(&[addr(1), addr(2)]);
        h.bring_up(addr(1), false, vec![]);
        let retired = h.bring_up(addr(2), false, vec![]);
        h.reconcile(&[addr(1)]);
        if let Some(c) = h.core_mut().members.get_mut(&addr(2)) {
            c.in_flight = 0;
            c.in_flight_op = None;
            c.queued.clear();
            c.pending_cleanup_since = None;
        }
        h.run(|core, now, out| core.reap_idle_members(now, out));
        h.reconcile(&[addr(1), addr(2)]);
        let replacement = h.con_id_of(addr(2));
        assert_ne!(replacement, retired);
        for input in [
            Input::Lost { con: retired, reason: PublishError::ResolverUnreachable },
            Input::Connected { con: retired, ttl: TTL, ttl_expired: true, mount: None },
            Input::RepublishReplies {
                con: retired,
                op: WaveId::new(),
                prefix_replies: RAWFROMWRITEPOOL.take(),
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete: true,
            },
        ] {
            h.step(input);
            assert!(h.errors().is_empty());
            assert_eq!(
                h.core().members[&addr(2)].unavailable,
                Some(Unavailable::Pending)
            );
        }
    }

    #[tokio::test]
    async fn config_auth_change_replaces_connection() {
        let mut h = CoreHarness::new(&[addr(1)]);
        let before = h.bring_up(addr(1), false, vec![]);
        let new_auth = Auth::Tls { name: arcstr::literal!("resolver.example.com") };
        h.step(Input::Default(referral_with_auth(&[(addr(1), new_auth.clone())])));
        let after = h.con_id_of(addr(1));
        assert_ne!(before, after);
        assert_eq!(h.core().members[&addr(1)].auth, new_auth);
        assert_eq!(h.core().members[&addr(1)].unavailable, Some(Unavailable::Pending));
        h.step(Input::Lost { con: before, reason: PublishError::ResolverUnreachable });
        assert_eq!(h.core().members[&addr(1)].unavailable, Some(Unavailable::Pending));
    }

    async fn accept(listener: &TcpListener) -> Result<Channel> {
        let (mut stream, _) = listener.accept().await?;
        assert_eq!(channel::read_raw::<u64, _, 1024>(&mut stream).await?, 3);
        channel::write_raw(&mut stream, &3u64).await?;
        let hello = channel::read_raw::<ClientHello, _, 1024>(&mut stream).await?;
        assert!(matches!(hello, ClientHello::WriteOnly(_)));
        channel::write_raw(
            &mut stream,
            &ServerHelloWrite {
                ttl: TTL,
                ttl_expired: false,
                auth: AuthWrite::Anonymous,
                resolver_id: listener.local_addr()?,
                refused: None,
                mount: None,
            },
        )
        .await?;
        Ok(Channel::new::<ClientCtx, _>(None, stream))
    }

    #[tokio::test]
    async fn a_new_connection_reports_up_only_after_republish() -> Result<()> {
        time::timeout(Duration::from_secs(5), async {
            for reply in [FromWrite::Published, FromWrite::Denied] {
                let listener = TcpListener::bind(addr(0)).await?;
                let a = listener.local_addr()?;
                let mut h = DriverHarness::new(&[a]);
                let mut con = accept(&listener).await?;
                let connected = h.in_rx.next().await.unwrap();
                assert!(matches!(connected, Input::Connected { .. }));
                h.step(connected);
                assert!(h.errors().contains(PublishError::NotPublished));
                assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
                assert_eq!(
                    con.receive::<ToWrite>().await?,
                    ToWrite::Publish(h.path.clone())
                );
                assert!(h.in_rx.try_recv().is_err());
                assert!(h.errors().contains(PublishError::NotPublished));
                con.send_one(&FromWrite::Unpublished).await?;
                con.send_one(&reply).await?;
                let repub = h.in_rx.next().await.unwrap();
                assert!(matches!(repub, Input::RepublishReplies { complete: true, .. }));
                h.step(repub);
                assert!(matches!(h.core().members[&a].state, ConnState::Ready(_)));
                assert_eq!(
                    h.errors().contains(PublishError::NotPublished),
                    reply == FromWrite::Denied
                );
            }
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn interrupted_republish_reports_the_replies_it_received() -> Result<()> {
        time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind(addr(0)).await?;
            let a = listener.local_addr()?;
            let mut h = DriverHarness::new(&[]);
            let second = Path::from("/second");
            let def_gid = h.core().default_group;
            let second_key = PubKey { path: second.clone(), kind: PubKind::Val };
            h.core_mut()
                .desired
                .insert(second_key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
            h.core_mut()
                .groups
                .get(&def_gid)
                .unwrap()
                .published
                .write()
                .insert(second_key, (1, ToWrite::Publish(second)));
            h.reconcile(&[a]);
            let mut con = accept(&listener).await?;
            let connected = h.in_rx.next().await.unwrap();
            assert!(matches!(connected, Input::Connected { .. }));
            h.step(connected);
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
            let ToWrite::Publish(denied) = con.receive().await? else {
                bail!("expected a publish")
            };
            let _: ToWrite = con.receive().await?;
            con.send_one(&FromWrite::Unpublished).await?;
            con.send_one(&FromWrite::Denied).await?;
            drop(con);
            let event = h.in_rx.next().await.unwrap();
            assert!(matches!(event, Input::RepublishReplies { complete: false, .. }));
            h.step(event);
            let errors = h.core().condition_for_path(&denied);
            assert!(errors.contains(PublishError::Denied));
            assert!(errors.contains(PublishError::NotPublished));
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn val_and_default_errors_are_tracked_separately() {
        let mut h = CoreHarness::new(&[addr(1)]);
        let val_key = PubKey { path: h.path.clone(), kind: PubKind::Val };
        let def_key = PubKey { path: h.path.clone(), kind: PubKind::Default };
        let def_gid = h.core().default_group;
        let path = h.path.clone();
        h.core_mut()
            .desired
            .insert(def_key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        h.core_mut()
            .groups
            .get(&def_gid)
            .unwrap()
            .published
            .write()
            .insert(def_key.clone(), (1, ToWrite::PublishDefault(path.clone())));
        h.bring_up(addr(1), false, vec![(val_key.clone(), 0, FromWrite::Denied)]);
        assert!(h.errors().contains(PublishError::Denied));
        assert!(h.errors().contains(PublishError::NotPublished));
        h.events.clear();

        h.core_mut().desired.remove(&val_key);
        h.core_mut().groups[&def_gid].published.write().swap_remove(&val_key);
        h.core_mut().members.get_mut(&addr(1)).unwrap().refused.remove(&val_key);
        h.run(|core, _, out| core.sync_paths_errors([path.clone()], out));
        assert!(h.core().groups[&def_gid].published.read().contains_key(&def_key));
        assert!(h.errors().is_empty());
        assert_eq!(h.events.len(), 1);
        assert_eq!(h.events[0].path, h.path);
        assert!(h.events[0].errors.is_empty());
    }

    #[tokio::test]
    async fn down_cluster_retry_backs_off_and_resets_on_recovery() {
        let mut h = CoreHarness::new(&[addr(1)]);
        h.bring_up(addr(1), false, vec![]);
        let child_ref = Arc::new(Referral {
            path: Path::from("/a"),
            ttl: None,
            addrs: GPooled::orphan(vec![(addr(2), Auth::Anonymous)]),
        });
        h.run(|core, now, out| core.record_referral(now, addr(1), &child_ref, out));
        let child_target = Target::Cluster(MemberSet::from_slice(&[addr(2)]));
        let child_gid = h.core_mut().ensure_group(child_target);
        let child_path = Path::from("/a/0");
        let child_key = PubKey { path: child_path.clone(), kind: PubKind::Val };
        h.core_mut()
            .desired
            .insert(child_key.clone(), DesiredMeta { group: child_gid, hop_gen: 0 });
        h.core_mut().groups[&child_gid]
            .published
            .write()
            .insert(child_key, (1, ToWrite::Publish(child_path)));
        h.run(|core, now, out| {
            core.ensure_member(now, addr(2), false, out);
        });

        h.fail(addr(2), PublishError::ResolverUnreachable);
        assert!(h.core().groups[&child_gid].retry_at.is_some());
        assert_eq!(
            h.core().groups[&child_gid].retry_backoff,
            (RETRY_DELAY * 2).min(MAX_RETRY_BACKOFF)
        );

        h.now = h.core().groups[&child_gid].retry_at.unwrap();
        h.step(Input::Tick);
        assert!(h.core().waves.values().any(|w| {
            w.target == Target::Default
                && w.reclaim
                    .as_ref()
                    .is_some_and(|rc| rc.from_group == child_gid && &*rc.prefix == "/a")
        }));
        assert_eq!(
            h.core().groups[&child_gid].retry_backoff,
            (RETRY_DELAY * 4).min(MAX_RETRY_BACKOFF)
        );

        for _ in 0..8 {
            h.now = h.core().groups[&child_gid].retry_at.unwrap();
            h.step(Input::Tick);
        }
        assert_eq!(h.core().groups[&child_gid].retry_backoff, MAX_RETRY_BACKOFF);

        h.bring_up(addr(2), true, vec![]);
        assert!(h.core().groups[&child_gid].retry_at.is_none());
        assert_eq!(h.core().groups[&child_gid].retry_backoff, RETRY_DELAY);
    }

    #[tokio::test]
    async fn reclaim_probe_denied_still_reports_denied_after_migration() -> Result<()> {
        time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind(addr(0)).await?;
            let root = listener.local_addr()?;
            let mut h = DriverHarness::new(&[root]);
            let mut con = accept(&listener).await?;
            let connected = h.in_rx.next().await.unwrap();
            h.step(connected);
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(h.path.clone()));
            con.send_one(&FromWrite::Unpublished).await?;
            con.send_one(&FromWrite::Published).await?;
            let repub = h.in_rx.next().await.unwrap();
            h.step(repub);
            assert!(matches!(h.core().members[&root].state, ConnState::Ready(_)));

            let child_ref = Arc::new(Referral {
                path: Path::from("/a"),
                ttl: None,
                addrs: GPooled::orphan(vec![(addr(2), Auth::Anonymous)]),
            });
            h.run_core(|core, now, out| core.record_referral(now, root, &child_ref, out));
            let child_target = Target::Cluster(MemberSet::from_slice(&[addr(2)]));
            let child_gid = h.core_mut().ensure_group(child_target);
            let denied_path = Path::from("/a/0");
            let denied_key = PubKey { path: denied_path.clone(), kind: PubKind::Val };
            h.core_mut()
                .desired
                .insert(denied_key.clone(), DesiredMeta { group: child_gid, hop_gen: 0 });
            h.core_mut().groups[&child_gid]
                .published
                .write()
                .insert(denied_key.clone(), (1, ToWrite::Publish(denied_path.clone())));

            h.run_core(|core, now, out| {
                core.launch_reclaim_probe(
                    now,
                    child_gid,
                    Path::from("/a"),
                    Target::Default,
                    None,
                    out,
                );
            });
            assert_eq!(
                con.receive::<ToWrite>().await?,
                ToWrite::Publish(denied_path.clone())
            );
            con.send_one(&FromWrite::Denied).await?;
            while h.core().desired[&denied_key].group != h.core().default_group {
                let ev = h.in_rx.next().await.unwrap();
                h.step(ev);
            }

            assert_eq!(
                con.receive::<ToWrite>().await?,
                ToWrite::Publish(denied_path.clone())
            );
            con.send_one(&FromWrite::Denied).await?;
            while !h
                .core()
                .condition_for_path(&denied_path)
                .contains(PublishError::Denied)
            {
                let ev = h.in_rx.next().await.unwrap();
                h.step(ev);
            }
            assert!(
                h.core()
                    .condition_for_path(&denied_path)
                    .contains(PublishError::NotPublished)
            );
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn grow_accept_after_interleaved_unpublish_republishes_and_drains_in_flight()
    -> Result<()> {
        time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind(addr(0)).await?;
            let m2 = listener.local_addr()?;
            let m1 = addr(1);
            let mut h = DriverHarness::new(&[m1, m2]);
            let mut con = accept(&listener).await?;
            loop {
                let ev = h.in_rx.next().await.unwrap();
                let is_m2_connected = matches!(
                    ev,
                    Input::Connected { con: id, .. }
                        if h.core().con_to_member.get(&id) == Some(&m2)
                );
                h.step(ev);
                if is_m2_connected {
                    break;
                }
            }
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(h.path.clone()));
            con.send_one(&FromWrite::Unpublished).await?;
            con.send_one(&FromWrite::Published).await?;
            while !matches!(h.core().members[&m2].state, ConnState::Ready(_)) {
                let ev = h.in_rx.next().await.unwrap();
                h.step(ev);
            }

            let path = Path::from("/t/0");
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            let old_set = MemberSet::from_slice(&[m1]);
            let old_gid = h.core_mut().ensure_group(Target::Cluster(old_set.clone()));
            h.core_mut()
                .desired
                .insert(key.clone(), DesiredMeta { group: old_gid, hop_gen: 1 });
            h.core_mut().groups[&old_gid]
                .published
                .write()
                .insert(key.clone(), (1, ToWrite::Publish(path.clone())));

            h.run_core(|core, now, out| {
                core.reconcile_cluster_membership(
                    now,
                    &Path::from("/"),
                    &MemberSet::from_slice(&[m1, m2]),
                    out,
                );
            });
            assert!(h.core().in_flight_keys.contains_key(&key));

            let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
            unpubs.push((m2, key.clone(), 1));
            h.run_core(|core, now, out| core.unpublish_batch(now, &mut unpubs, out));

            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(path.clone()));
            con.send_one(&FromWrite::Published).await?;
            while !matches!(
                &h.core().members[&m2].in_flight_op,
                Some(InFlightOp::Batch(q)) if !q.is_wave
            ) {
                let ev = h.in_rx.next().await.unwrap();
                h.step(ev);
            }
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Unpublish(path.clone()));
            con.send_one(&FromWrite::Unpublished).await?;

            while !h.core().in_flight_keys.is_empty()
                || !h.core().members[&m2].queued.is_empty()
            {
                let ev = h.in_rx.next().await.unwrap();
                h.step(ev);
            }
            assert!(h.core().group_contains(h.core().desired[&key].group, m2));
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(path.clone()));
            con.send_one(&FromWrite::Published).await?;
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn failed_member_in_multi_member_grow_wave_is_reprobed_on_up() {
        let m1 = addr(1);
        let m2 = addr(2);
        let m3 = addr(3);
        let mut h = CoreHarness::new(&[m1, m2, m3]);
        let path = Path::from("/t/0");
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let old_set = MemberSet::from_slice(&[m1]);
        let old_gid = h.core_mut().ensure_group(Target::Cluster(old_set.clone()));
        h.core_mut()
            .desired
            .insert(key.clone(), DesiredMeta { group: old_gid, hop_gen: 1 });
        h.core_mut().groups[&old_gid]
            .published
            .write()
            .insert(key, (1, ToWrite::Publish(path)));

        h.run(|core, now, out| {
            core.reconcile_cluster_membership(
                now,
                &Path::from("/"),
                &MemberSet::from_slice(&[m1, m2, m3]),
                out,
            );
        });
        let first_wave = *h.core().waves.keys().next().expect("grow wave launched");
        h.fail(m2, PublishError::ResolverUnreachable);
        assert!(h.core().waves.contains_key(&first_wave));
        assert!(!h.core().has_pending_grow_probe(&old_set, m2));
        assert!(h.core().has_pending_grow_probe(&old_set, m3));

        h.bring_up(m2, true, vec![]);
        assert!(h.core().has_pending_grow_probe(&old_set, m2));
    }

    #[tokio::test]
    async fn in_flight_keys_shrinks_after_large_batch() {
        let m1 = addr(1);
        let mut h = CoreHarness::new(&[m1]);
        let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
        for i in 0..4096_usize {
            let path = Path::from(ArcStr::from(format_compact!("/bulk/{i}").as_str()));
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            items.push(WaveItem {
                req: None,
                seq: i as u64 + 1,
                msg: ToWrite::Publish(path),
                key: Some(key),
                hop_gen: 0,
                settled_for_caller: true,
                probe: ProbeKind::None,
            });
        }
        h.run(|core, now, out| {
            core.launch_wave(now, Target::Default, 0, LPooled::take(), items, None, out);
        });
        assert_eq!(h.core().in_flight_keys.len(), 4096);
        assert!(h.core().in_flight_keys.capacity() >= 4096);

        h.fail(m1, PublishError::ResolverUnreachable);
        assert!(h.core().in_flight_keys.is_empty());
        assert!(h.core().in_flight_keys.capacity() <= 2048);
    }

    #[tokio::test]
    async fn rolling_add_keeps_sibling_until_it_refers_and_caches_only_on_agreement() {
        let r0 = addr(1);
        let r1 = addr(2);
        let child = addr(3);
        let mut h = CoreHarness::new(&[r0, r1]);
        h.bring_up(r0, false, vec![]);
        h.bring_up(r1, false, vec![]);

        let path = Path::from("/a/x");
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let def_gid = h.core().default_group;
        h.core_mut()
            .desired
            .insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        h.core_mut().groups[&def_gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(path.clone())));

        let r = Referral {
            path: Path::from("/a"),
            ttl: Some(60),
            addrs: GPooled::orphan(vec![(child, Auth::Anonymous)]),
        };
        let mut referred = REFERRED.take();
        referred.push((key.clone(), 1, r.clone()));
        h.run(|core, now, out| core.handle_member_referred(now, r0, referred, out));

        let gid = h.core().desired[&key].group;
        assert!(h.core().group_contains(gid, r1));
        assert!(h.core().group_contains(gid, child));
        assert!(!h.core().group_contains(gid, r0));
        assert!(h.core().migrating.is_empty());
        let now = h.now;
        assert_eq!(h.core_mut().route_path(now, &path), Target::Default);

        let mut referred2 = REFERRED.take();
        referred2.push((key.clone(), 1, r));
        h.run(|core, now, out| core.handle_member_referred(now, r1, referred2, out));

        let gid2 = h.core().desired[&key].group;
        assert!(!h.core().group_contains(gid2, r1));
        assert!(h.core().group_contains(gid2, child));
        assert_eq!(
            h.core_mut().route_path(now, &path),
            Target::Cluster(MemberSet::from_slice(&[child]))
        );
    }

    #[tokio::test]
    async fn rolling_remove_adds_restarted_parent_while_keeping_child() {
        let r0 = addr(1);
        let r1 = addr(2);
        let child = addr(3);
        let mut h = CoreHarness::new(&[r0, r1]);
        let con0 = h.bring_up(r0, false, vec![]);
        let con1 = h.bring_up(r1, false, vec![]);

        let child_ref = Arc::new(Referral {
            path: Path::from("/a"),
            ttl: Some(60),
            addrs: GPooled::orphan(vec![(child, Auth::Anonymous)]),
        });
        h.run(|core, now, out| {
            core.record_referral(now, r0, &child_ref, out);
            core.record_referral(now, r1, &child_ref, out);
        });
        let now = h.now;
        assert_eq!(
            h.core_mut().route_path(now, &Path::from("/a/x")),
            Target::Cluster(MemberSet::from_slice(&[child]))
        );

        let path = Path::from("/a/x");
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let child_gid =
            h.core_mut().ensure_group(Target::Cluster(MemberSet::from_slice(&[child])));
        h.core_mut()
            .desired
            .insert(key.clone(), DesiredMeta { group: child_gid, hop_gen: 0 });
        h.core_mut().groups[&child_gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(path.clone())));
        h.run(|core, now, out| {
            core.ensure_member(now, child, false, out);
        });
        h.bring_up(child, true, vec![]);

        // r0 restarts without /a while r1 still refers /a -> child.
        h.step(Input::Lost { con: con0, reason: PublishError::ResolverUnreachable });
        let con0 = h.bring_up(r0, true, vec![]);
        let wave_id = *h
            .core()
            .waves
            .keys()
            .find(|wid| h.core().waves[wid].reclaim.is_some())
            .unwrap();
        let mut pub_rep = RAWFROMWRITEPOOL.take();
        pub_rep.push(FromWrite::Published);
        h.step(Input::Replies { con: con0, op: wave_id, replies: pub_rep });
        let mut ref_rep = RAWFROMWRITEPOOL.take();
        ref_rep.push(FromWrite::Referral((*child_ref).clone()));
        h.step(Input::Replies { con: con1, op: wave_id, replies: ref_rep });

        let mid_gid = h.core().desired[&key].group;
        assert!(h.core().group_contains(mid_gid, r0));
        assert!(h.core().group_contains(mid_gid, child));
        assert!(!h.core().group_contains(mid_gid, r1));
        assert_eq!(h.core_mut().route_path(now, &path), Target::Default);

        // Drain the follow-up wave launched to r0 by add_reclaim_keepers before restarting r1.
        if let Some(InFlightOp::Batch(q)) = &h.core().members[&r0].in_flight_op {
            let op = q.op;
            let mut rep = RAWFROMWRITEPOOL.take();
            rep.push(FromWrite::Published);
            h.step(Input::Replies { con: con0, op, replies: rep });
        }

        // Now r1 restarts without /a too; child moves to migrating and Default takes over.
        h.step(Input::Lost { con: con1, reason: PublishError::ResolverUnreachable });
        let con1 = h.bring_up(r1, true, vec![]);
        let wave_id2 = *h
            .core()
            .waves
            .keys()
            .find(|wid| h.core().waves[wid].reclaim.is_some())
            .unwrap();
        // Answer any grow probe queued ahead of wave_id2 on r1.
        while let Some(InFlightOp::Batch(q)) = &h.core().members[&r1].in_flight_op
            && q.op != wave_id2
        {
            let op = q.op;
            let mut rep = RAWFROMWRITEPOOL.take();
            rep.push(FromWrite::Published);
            h.step(Input::Replies { con: con1, op, replies: rep });
        }
        let mut rep0 = RAWFROMWRITEPOOL.take();
        rep0.push(FromWrite::Published);
        h.step(Input::Replies { con: con0, op: wave_id2, replies: rep0 });
        let mut rep1 = RAWFROMWRITEPOOL.take();
        rep1.push(FromWrite::Published);
        h.step(Input::Replies { con: con1, op: wave_id2, replies: rep1 });

        assert_eq!(h.core().desired[&key].group, h.core().default_group);
        assert!(h.core().migrating.get(&key).is_some_and(|hs| hs.contains(&child)));
    }

    #[tokio::test]
    async fn a_publish_while_parents_disagree_does_not_send_the_others_again() {
        let (r0, r1, child) = (addr(1), addr(2), addr(3));
        let mut h = CoreHarness::new(&[r0, r1]);
        for r in [r0, r1] {
            h.bring_up(r, false, vec![]);
        }
        h.publish("/a/x", &[r1, child]);
        h.refer(r0, "/a", child);
        let sent = h.core().waves.values().flat_map(|w| w.items.iter()).count();
        assert_eq!(
            sent, 0,
            "r0 referred /a again, and what r1 and the child have was sent"
        )
    }

    #[tokio::test]
    async fn asking_about_many_children_does_not_overflow_the_queue() {
        let root = addr(1);
        let mut h = CoreHarness::new(&[root]);
        let con = h.bring_up(root, false, vec![]);
        for i in 0..200 {
            h.publish(&format!("/s{i}/x"), &[addr(100 + i)]);
            h.refer(root, &format!("/s{i}"), addr(100 + i));
        }
        h.step(Input::Lost { con, reason: PublishError::ResolverUnreachable });
        h.bring_up(root, true, vec![]);
        assert!(!h.core().members[&root].lagged);
    }

    #[tokio::test]
    async fn pending_reclaim_probes_drain_all_children() {
        let root = addr(1);
        let mut h = CoreHarness::new(&[root]);
        let con = h.bring_up(root, false, vec![]);
        for i in 0..200_u16 {
            h.publish(&format!("/s{i}/x"), &[addr(100 + i)]);
            h.refer(root, &format!("/s{i}"), addr(100 + i));
        }
        h.step(Input::Lost { con, reason: PublishError::ResolverUnreachable });
        let con = h.bring_up(root, true, vec![]);
        assert_eq!(h.core().waves.len(), MAX_ACTIVE_RECLAIM_PROBES);
        assert_eq!(
            h.core().pending_reclaim_probes.len(),
            200 - MAX_ACTIVE_RECLAIM_PROBES
        );
        let mut answered = 0_usize;
        while let Some(InFlightOp::Batch(q)) = &h.core().members[&root].in_flight_op {
            assert!(h.core().waves.len() <= MAX_ACTIVE_RECLAIM_PROBES);
            let wave_id = q.op;
            let rc = h.core().waves[&wave_id].reclaim.as_ref().unwrap();
            let prefix = rc.prefix.clone();
            let target = *rc.origin_set.iter().next().unwrap();
            let mut rep = RAWFROMWRITEPOOL.take();
            rep.push(FromWrite::Referral(Referral {
                path: prefix,
                ttl: Some(60),
                addrs: GPooled::orphan(vec![(target, Auth::Anonymous)]),
            }));
            h.step(Input::Replies { con, op: wave_id, replies: rep });
            answered += 1;
        }
        assert_eq!(answered, 200);
        assert!(h.core().waves.is_empty());
        assert!(h.core().pending_reclaim_probes.is_empty());
        assert!(!h.core().members[&root].lagged);
    }

    #[test]
    fn outputs_are_deterministic_across_runs() {
        fn run_trace(now: Instant) -> Vec<String> {
            let r0 = addr(1);
            let r1 = addr(2);
            let mut core =
                Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
            let mut out = Vec::new();
            let mut trace = Vec::new();
            let mut record = |core: &Core, out: &mut Vec<Output>| {
                for ev in out.drain(..) {
                    match ev {
                        Output::Open { addr, .. } => {
                            trace.push(format!("open {addr}"));
                        }
                        Output::Close { con } => {
                            let addr = core.con_to_member.get(&con).copied();
                            trace.push(format!("close {addr:?}"));
                        }
                        Output::Send { con, batch, .. } => {
                            let addr = core.con_to_member[&con];
                            let msgs: Vec<_> =
                                batch.iter().map(|(_, m)| m.clone()).collect();
                            trace.push(format!("send {addr} {msgs:?}"));
                        }
                        Output::Republish { con, prefix, .. } => {
                            let addr = core.con_to_member[&con];
                            trace.push(format!("republish {addr} {prefix:?}"));
                        }
                        Output::FinishSend { result, .. } => {
                            trace.push(format!("finish_send {:?}", result.is_ok()));
                        }
                        Output::FinishClear { result, .. } => {
                            trace.push(format!("finish_clear {:?}", result.is_ok()));
                        }
                        Output::Report(evs) => {
                            let pairs: Vec<_> =
                                evs.iter().map(|e| (e.path.clone(), e.errors)).collect();
                            trace.push(format!("report {pairs:?}"));
                        }
                    }
                }
            };

            let req = ReqId::new();
            let mut batch = GPooled::orphan(vec![]);
            for i in (0..12).rev() {
                batch.push(ToWrite::Publish(Path::from(ArcStr::from(
                    format_compact!("/c{i}/x").as_str(),
                ))));
            }
            core.step(now, Input::Send { req, batch }, &mut out);
            record(&core, &mut out);

            for r in [r0, r1] {
                let con = core.members[&r].state.active_con().unwrap();
                core.step(
                    now,
                    Input::Connected { con, ttl: TTL, ttl_expired: false, mount: None },
                    &mut out,
                );
                record(&core, &mut out);
                if let ConnState::Republishing { op, n_prefix, .. } =
                    core.members[&r].state
                {
                    let mut prefix_replies = RAWFROMWRITEPOOL.take();
                    for _ in 0..n_prefix {
                        prefix_replies.push(FromWrite::Unpublished);
                    }
                    core.step(
                        now,
                        Input::RepublishReplies {
                            con,
                            op,
                            prefix_replies,
                            replies: REPUBLISH_REPLIES.take(),
                            accepted: !member_published_is_empty(
                                &core.members[&r].published,
                            ),
                            complete: true,
                        },
                        &mut out,
                    );
                    record(&core, &mut out);
                }
            }

            for i in (0..12_u16).rev() {
                let r = Arc::new(Referral {
                    path: Path::from(ArcStr::from(format_compact!("/c{i}").as_str())),
                    ttl: Some(10),
                    addrs: GPooled::orphan(vec![(addr(100 + i), Auth::Anonymous)]),
                });
                core.record_referral(now, r0, &r, &mut out);
                core.record_referral(now, r1, &r, &mut out);
                record(&core, &mut out);
                let gid =
                    core.ensure_group(Target::Cluster(MemberSet::from_slice(&[addr(
                        100 + i,
                    )])));
                let p = Path::from(ArcStr::from(format_compact!("/c{i}/x").as_str()));
                let key = PubKey { path: p, kind: PubKind::Val };
                core.move_desired_to_group(&key, gid, None, None);
            }
            let con0 = core.members[&r0].state.active_con().unwrap();
            core.step(
                now,
                Input::Lost { con: con0, reason: PublishError::ResolverUnreachable },
                &mut out,
            );
            record(&core, &mut out);
            let next = core.next_wakeup().unwrap();
            core.step(next, Input::Tick, &mut out);
            record(&core, &mut out);

            let clear_req = ReqId::new();
            core.step(next, Input::Clear { req: clear_req }, &mut out);
            record(&core, &mut out);
            trace
        }

        let t0 = Instant::now();
        let baseline = run_trace(t0);
        for _ in 0..16 {
            assert_eq!(run_trace(t0), baseline);
        }
    }

    #[test]
    fn multi_member_down_child_reclaim_wave_still_migrates() {
        let root = addr(1);
        let old1 = addr(2);
        let old2 = addr(3);
        let new1 = addr(4);
        let new2 = addr(5);
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[root]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let path = Path::from("/a/b/v");
        let key = PubKey { path: path.clone(), kind: PubKind::Val };

        let old_ref = Arc::new(Referral {
            path: Path::from("/a/b"),
            ttl: Some(60),
            addrs: GPooled::orphan(vec![
                (old1, Auth::Anonymous),
                (old2, Auth::Anonymous),
            ]),
        });
        core.record_referral(now, root, &old_ref, &mut out);

        let req = ReqId::new();
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(path.clone()));
        core.step(now, Input::Send { req, batch }, &mut out);
        let con_old1 = core.members[&old1].state.active_con().unwrap();
        let con_old2 = core.members[&old2].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con: con_old1, ttl: TTL, ttl_expired: false, mount: None },
            &mut out,
        );
        if let ConnState::Republishing { op, n_prefix, .. } = core.members[&old1].state {
            let mut prefix_replies = RAWFROMWRITEPOOL.take();
            for _ in 0..n_prefix {
                prefix_replies.push(FromWrite::Unpublished);
            }
            core.step(
                now,
                Input::RepublishReplies {
                    con: con_old1,
                    op,
                    prefix_replies,
                    replies: REPUBLISH_REPLIES.take(),
                    accepted: true,
                    complete: true,
                },
                &mut out,
            );
        }
        let pub_wave = *core.waves.keys().next().unwrap();
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Published);
        core.step(
            now,
            Input::Replies { con: con_old1, op: pub_wave, replies: rep },
            &mut out,
        );
        core.step(
            now,
            Input::Lost { con: con_old2, reason: PublishError::ResolverUnreachable },
            &mut out,
        );

        // Root restarts and now refers /a/b to [new1, new2], both down.
        core.ensure_member(now, root, false, &mut out);
        core.open_member(root, &mut out);
        let con_root = core.members[&root].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con: con_root, ttl: TTL, ttl_expired: true, mount: None },
            &mut out,
        );
        if let ConnState::Republishing { op, n_prefix, .. } = core.members[&root].state {
            let mut pr = RAWFROMWRITEPOOL.take();
            for _ in 0..n_prefix {
                pr.push(FromWrite::Unpublished);
            }
            core.step(
                now,
                Input::RepublishReplies {
                    con: con_root,
                    op,
                    prefix_replies: pr,
                    replies: REPUBLISH_REPLIES.take(),
                    accepted: false,
                    complete: true,
                },
                &mut out,
            );
        }
        let hop0 = *core
            .waves
            .keys()
            .find(|wid| core.waves[wid].reclaim.is_some())
            .expect("hop 0 reclaim probe launched");
        let new_ref = Referral {
            path: Path::from("/a/b"),
            ttl: Some(1),
            addrs: GPooled::orphan(vec![
                (new1, Auth::Anonymous),
                (new2, Auth::Anonymous),
            ]),
        };
        let mut ref_rep = RAWFROMWRITEPOOL.take();
        ref_rep.push(FromWrite::Referral(new_ref));
        core.step(
            now,
            Input::Replies { con: con_root, op: hop0, replies: ref_rep },
            &mut out,
        );

        assert!(core.waves.values().any(|w| w.reclaim.is_some() && w.hops == 1));
        let con_new1 = core.members[&new1].state.active_con().unwrap();
        let con_new2 = core.members[&new2].state.active_con().unwrap();

        // new1 fails first, then new2 fails (calling on_member_down -> reap_idle_members
        // before completing hop1). new1 must not be reaped mid-wave and hop1 must migrate
        // the group to [new1, new2].
        core.step(
            now,
            Input::Lost { con: con_new1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert!(core.members.contains_key(&new1));
        core.step(
            now,
            Input::Lost { con: con_new2, reason: PublishError::ResolverUnreachable },
            &mut out,
        );

        let gid = core.desired[&key].group;
        assert_eq!(
            core.groups[&gid].target,
            Target::Cluster(MemberSet::from_slice(&[new1, new2]))
        );
    }

    #[test]
    fn lagged_member_republishes_with_clear() {
        let r0 = addr(1);
        let now = Instant::now();
        let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 2);
        let mut out = Vec::new();

        // Publish /t/keep and /t/drop and bring r0 Ready.
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(Path::from("/t/keep")));
        batch.push(ToWrite::Publish(Path::from("/t/drop")));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
        let con0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con: con0, ttl: TTL, ttl_expired: false, mount: None },
            &mut out,
        );
        let ConnState::Republishing { op, n_prefix, .. } = core.members[&r0].state else {
            panic!("expected republishing");
        };
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        for _ in 0..n_prefix {
            prefix_replies.push(FromWrite::Unpublished);
        }
        core.step(
            now,
            Input::RepublishReplies {
                con: con0,
                op,
                prefix_replies,
                replies: REPUBLISH_REPLIES.take(),
                accepted: true,
                complete: true,
            },
            &mut out,
        );
        let Some(InFlightOp::Batch(q)) = &core.members[&r0].in_flight_op else {
            panic!("expected initial batch in flight");
        };
        let init_op = q.op;
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Published);
        rep.push(FromWrite::Published);
        core.step(now, Input::Replies { con: con0, op: init_op, replies: rep }, &mut out);
        assert!(!core.members[&r0].degraded);

        // Stall r0 with /t/stall, then unpublish /t/drop and overflow max_queue=2.
        let mut stall = GPooled::orphan(vec![]);
        stall.push(ToWrite::Publish(Path::from("/t/stall")));
        core.step(now, Input::Send { req: ReqId::new(), batch: stall }, &mut out);
        let mut unpub = GPooled::orphan(vec![]);
        unpub.push(ToWrite::Unpublish(Path::from("/t/drop")));
        core.step(now, Input::Send { req: ReqId::new(), batch: unpub }, &mut out);
        for i in 0..4 {
            let mut b = GPooled::orphan(vec![]);
            b.push(ToWrite::Publish(Path::from(ArcStr::from(
                format_compact!("/t/m/{i}").as_str(),
            ))));
            core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);
        }
        assert!(core.members[&r0].lagged);
        assert!(core.members[&r0].pending_clear);

        // Link drops and reconnects: Republish must carry ToWrite::Clear in prefix.
        out.clear();
        core.step(
            now,
            Input::Lost { con: con0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        let con1 = core.members[&r0].state.active_con().expect("reopened");
        assert_ne!(con1, con0);
        out.clear();
        core.step(
            now,
            Input::Connected { con: con1, ttl: TTL, ttl_expired: false, mount: None },
            &mut out,
        );
        let has_clear_prefix = out.iter().any(|ev| {
            matches!(ev, Output::Republish { prefix, .. } if prefix.as_slice() == [ToWrite::Clear])
        });
        assert!(has_clear_prefix, "expected Republish prefix to begin with Clear");
    }

    fn republished(con: ConId, op: WaveId, n_prefix: usize) -> Input {
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        prefix_replies.extend((0..n_prefix).map(|_| FromWrite::Unpublished));
        Input::RepublishReplies {
            con,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: true,
            complete: true,
        }
    }

    /// Every resolver is up and accepts everything.
    fn answer_all(core: &mut Core, now: Instant, out: &mut Vec<Output>) {
        while !out.is_empty() {
            for o in mem::take(out) {
                let answer = match o {
                    Output::Open { con, .. } => {
                        Input::Connected { con, ttl: 120, ttl_expired: true, mount: None }
                    }
                    Output::Republish { con, op, prefix, .. } => {
                        republished(con, op, prefix.len())
                    }
                    Output::Send { con, op, batch } => {
                        let mut replies = RAWFROMWRITEPOOL.take();
                        replies.extend(batch.iter().map(|_| FromWrite::Published));
                        Input::Replies { con, op, replies }
                    }
                    _ => continue,
                };
                core.step(now, answer, out)
            }
        }
    }

    /// run_republish reads one group at a time while Core goes on moving paths.
    #[tokio::test(flavor = "multi_thread")]
    async fn paths_that_move_during_a_republish_are_still_sent() {
        let [r0, r1, a, b] = [1, 2, 3, 4].map(addr);
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let moving = || (0..4).map(|i| ToWrite::Publish(format!("/moves/{i}").into()));
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(Path::from("/held")));
        batch.extend(moving());
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
        answer_all(&mut core, now, &mut out);
        let move_to = |core: &mut Core, set: &[SocketAddr]| {
            let group = core.ensure_group(Target::Cluster(MemberSet::from_slice(set)));
            for m in moving() {
                let key = PubKey::from_write(&m).unwrap();
                core.move_desired_to_group(&key, group, None, None)
            }
        };
        for m in [r1, a, b] {
            core.ensure_member(now, m, true, &mut out);
        }
        let held = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1])));
        let held = core.groups[&held].published.clone();
        move_to(&mut core, &[r1, a]);
        core.open_member(r1, &mut out);
        let con = core.members[&r1].state.active_con().unwrap();
        out.clear();
        let up = Input::Connected { con, ttl: 120, ttl_expired: true, mount: None };
        core.step(now, up, &mut out);
        let (op, prefix, handle) = out
            .drain(..)
            .find_map(|o| match o {
                Output::Republish { con: c, op, prefix, published } if c == con => {
                    Some((op, prefix, published))
                }
                _ => None,
            })
            .unwrap();
        let n_prefix = prefix.len();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(to), listener.accept());
        let server = tokio::spawn(async move {
            let mut con = Channel::new::<ClientCtx, TcpStream>(None, server.unwrap().0);
            let mut got = vec![];
            while let Ok(m) = con.receive::<ToWrite>().await {
                got.push(m);
                con.send_one(&FromWrite::Published).await.unwrap();
            }
            got
        });
        let busy = held.write();
        let republish = tokio::spawn(async move {
            let mut con = Channel::new::<ClientCtx, TcpStream>(None, client.unwrap());
            run_republish(&mut con, r1, &prefix, &handle).await.is_ok()
        });
        std::thread::sleep(Duration::from_millis(200));
        std::thread::scope(|s| {
            s.spawn(|| move_to(&mut core, &[r1, b]));
            std::thread::sleep(Duration::from_millis(200));
            drop(busy);
        });
        assert!(republish.await.unwrap());
        let sent = server.await.unwrap();
        core.step(now, republished(con, op, n_prefix), &mut out);
        let mut got: Vec<ToWrite> = sent;
        for o in out {
            if let Output::Send { con: c, batch, .. } = o
                && c == con
            {
                got.extend(batch.iter().map(|(_, m)| m.clone()))
            }
        }
        let missed: Vec<_> = moving().filter(|m| !got.contains(m)).collect();
        assert!(missed.is_empty(), "r1 was never sent {missed:?}");
    }

    #[test]
    fn failed_connect_marks_member_degraded_for_republish() {
        let r0 = addr(1);
        let mut now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();

        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(Path::from("/x")));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
        let con0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con: con0, ttl: 14, ttl_expired: true, mount: None },
            &mut out,
        );
        let ConnState::Republishing { op, n_prefix, .. } = core.members[&r0].state else {
            panic!("expected republishing");
        };
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        for _ in 0..n_prefix {
            prefix_replies.push(FromWrite::Unpublished);
        }
        core.step(
            now,
            Input::RepublishReplies {
                con: con0,
                op,
                prefix_replies,
                replies: REPUBLISH_REPLIES.take(),
                accepted: true,
                complete: true,
            },
            &mut out,
        );
        let Some(InFlightOp::Batch(q)) = &core.members[&r0].in_flight_op else {
            panic!("expected batch in flight");
        };
        let init_op = q.op;
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Published);
        core.step(now, Input::Replies { con: con0, op: init_op, replies: rep }, &mut out);
        assert!(!core.members[&r0].degraded);

        // Idle linger closes the socket, then heartbeat opens a new one whose hello is lost.
        while matches!(core.members[&r0].state, ConnState::Ready(_)) {
            now = core.next_wakeup().unwrap();
            core.step(now, Input::Tick, &mut out);
        }
        assert!(matches!(core.members[&r0].state, ConnState::Idle));
        now = core.next_wakeup().unwrap();
        core.step(now, Input::Tick, &mut out);
        let con1 = core.members[&r0].state.active_con().expect("opening for heartbeat");
        core.step(
            now,
            Input::Lost { con: con1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert!(core.members[&r0].degraded);

        // Next retry gets ttl_expired: false, yet Core must still emit Output::Republish.
        now = core.next_wakeup().unwrap();
        core.step(now, Input::Tick, &mut out);
        let con2 = core.members[&r0].state.active_con().expect("reopening");
        out.clear();
        core.step(
            now,
            Input::Connected { con: con2, ttl: 14, ttl_expired: false, mount: None },
            &mut out,
        );
        assert!(out.iter().any(|ev| matches!(ev, Output::Republish { .. })));
    }

    fn raw_referral(path: &str, addrs: &[SocketAddr]) -> Referral {
        Referral {
            path: Path::from(path.to_owned()),
            ttl: None,
            addrs: GPooled::orphan(
                addrs.iter().map(|addr| (*addr, Auth::Anonymous)).collect(),
            ),
        }
    }

    fn connect_empty(
        core: &mut Core,
        now: Instant,
        a: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let con = core.members[&a].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con, ttl: 120, ttl_expired: true, mount: None },
            out,
        );
        if let ConnState::Republishing { op, n_prefix, .. } = core.members[&a].state {
            let mut prefix_replies = RAWFROMWRITEPOOL.take();
            for _ in 0..n_prefix {
                prefix_replies.push(FromWrite::Unpublished);
            }
            core.step(
                now,
                Input::RepublishReplies {
                    con,
                    op,
                    prefix_replies,
                    replies: REPUBLISH_REPLIES.take(),
                    accepted: !member_published_is_empty(&core.members[&a].published),
                    complete: true,
                },
                out,
            );
        }
    }

    #[test]
    fn reclaim_wave_with_excluded_sibling_referral_replaces_dead_child() {
        let (r0, r1, c0, c1, n0, n1) =
            (addr(1), addr(2), addr(3), addr(4), addr(5), addr(6));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);

        // r0 refers /a/b to [c0, c1] while r1 is down.
        connect_empty(&mut core, now, r0, &mut out);
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_r1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        let op_r0 = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r0 batch"),
        };
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Referral(raw_referral("/a/b", &[c0, c1])));
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

        for c in [c0, c1] {
            connect_empty(&mut core, now, c, &mut out);
            if let Some(InFlightOp::Batch(q)) = &core.members[&c].in_flight_op {
                let op = q.op;
                let con = core.members[&c].state.active_con().unwrap();
                let mut r = RAWFROMWRITEPOOL.take();
                r.push(FromWrite::Published);
                core.step(now, Input::Replies { con, op, replies: r }, &mut out);
            }
        }
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[c0, c1]))
        );

        // Now c0, c1 die, r0 restarts referring /a/b -> [n0, n1], and r1 comes up referring / -> [r0].
        for c in [c0, c1] {
            let con = core.members[&c].state.active_con().unwrap();
            core.step(
                now,
                Input::Lost { con, reason: PublishError::ResolverUnreachable },
                &mut out,
            );
        }
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        let now = now + Duration::from_secs(2);
        core.step(now, Input::Tick, &mut out);
        // r0 reconnects and launches a reclaim probe to [r0, r1].
        connect_empty(&mut core, now, r0, &mut out);
        let op_r0 = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected reclaim probe on r0"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Referral(raw_referral("/a/b", &[n0, n1])));
        core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

        // r1 reconnects and replies to the same reclaim probe with "/" -> [r0] (excluded).
        connect_empty(&mut core, now, r1, &mut out);
        let op_r1 = match &core.members[&r1].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected reclaim probe on r1"),
        };
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Referral(raw_referral("/", &[r0])));
        core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: rep }, &mut out);

        // Drain the hop wave on [n0, n1] and any follow-up waves on [r0, r1] and [n0, n1].
        for _ in 0..8 {
            let mut progressed = false;
            for a in [n0, n1, r0, r1] {
                if let Some(con) = core.members.get(&a).and_then(|c| c.state.active_con())
                {
                    if matches!(core.members[&a].state, ConnState::Opening(_)) {
                        connect_empty(&mut core, now, a, &mut out);
                        progressed = true;
                        continue;
                    }
                    if let Some(InFlightOp::Batch(q)) = &core.members[&a].in_flight_op {
                        let op = q.op;
                        let n = q.batch.len();
                        let mut r = RAWFROMWRITEPOOL.take();
                        for _ in 0..n {
                            if a == r0 {
                                r.push(FromWrite::Referral(raw_referral(
                                    "/a/b",
                                    &[n0, n1],
                                )));
                            } else if a == r1 {
                                r.push(FromWrite::Referral(raw_referral("/", &[r0])));
                            } else {
                                r.push(FromWrite::Published);
                            }
                        }
                        core.step(now, Input::Replies { con, op, replies: r }, &mut out);
                        progressed = true;
                    }
                }
            }
            if !progressed {
                break;
            }
        }
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[n0, n1])),
            "dead child members must not stay merged into the replacement cluster"
        );
        assert!(core.condition_for_path(&key.path).is_empty());
    }

    #[test]
    fn reclaim_wave_invalidates_router_when_group_empties_under_disagreement() {
        let (r0, r1, c0) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/d/tmp"), kind: PubKind::Val };
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);

        // r0 fails while r1 refers /d -> [c0], so router caches /d -> [c0].
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        connect_empty(&mut core, now, r1, &mut out);
        let op_r1 = match &core.members[&r1].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r1 batch"),
        };
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Referral(raw_referral("/d", &[c0])));
        core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: rep }, &mut out);
        connect_empty(&mut core, now, c0, &mut out);
        if let Some(InFlightOp::Batch(q)) = &core.members[&c0].in_flight_op {
            let op = q.op;
            let con = core.members[&c0].state.active_con().unwrap();
            let mut r = RAWFROMWRITEPOOL.take();
            r.push(FromWrite::Published);
            core.step(now, Input::Replies { con, op, replies: r }, &mut out);
        }
        assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/d"));

        // r0 comes back, launching a reclaim probe on [r0, r1].
        let now = now + Duration::from_secs(2);
        core.step(now, Input::Tick, &mut out);
        connect_empty(&mut core, now, r0, &mut out);

        // Before the reclaim probe finishes, /d/tmp is unpublished so [c0] empties.
        let mut unpub = GPooled::orphan(vec![]);
        unpub.push(ToWrite::Unpublish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch: unpub }, &mut out);

        // r0 accepts the reclaim probe (still keeps /d) while r1 still refers /d -> [c0].
        let op_r0 = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r0 reclaim probe"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: r }, &mut out);

        let op_r1 = match &core.members[&r1].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r1 reclaim probe"),
        };
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(raw_referral("/d", &[c0])));
        core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: r }, &mut out);

        assert!(
            !core.router.live_entries(now).any(|(p, _)| &**p == "/d"),
            "disagreeing parent reclaim must invalidate cached /d even when group emptied"
        );
    }

    #[test]
    fn expired_referral_under_disagreeing_parents_reprobes_parent() {
        let (r0, r1, c0) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/d/v"), kind: PubKind::Val };
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);

        // r0 is down while r1 caches /d -> [c0] with a 1s TTL.
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        connect_empty(&mut core, now, r1, &mut out);
        let op_r1 = match &core.members[&r1].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r1 batch"),
        };
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        let mut short_ref = raw_referral("/d", &[c0]);
        short_ref.ttl = Some(1);
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(short_ref.clone()));
        core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: r }, &mut out);
        connect_empty(&mut core, now, c0, &mut out);
        if let Some(InFlightOp::Batch(q)) = &core.members[&c0].in_flight_op {
            let op = q.op;
            let con = core.members[&c0].state.active_con().unwrap();
            let mut r = RAWFROMWRITEPOOL.take();
            r.push(FromWrite::Published);
            core.step(now, Input::Replies { con, op, replies: r }, &mut out);
        }

        // Simulate r0 already up while /d is expired in route_path by a new publish,
        // and r1 answering Referral(/d -> [c0]) before r0 answers Published.
        core.members.get_mut(&r0).unwrap().unavailable = None;
        core.members.get_mut(&r0).unwrap().retry_at = None;
        core.members.get_mut(&r0).unwrap().degraded = false;
        let now = now + Duration::from_secs(2);
        let mut b2 = GPooled::orphan(vec![]);
        b2.push(ToWrite::Publish(Path::from("/d/nudge")));
        core.step(now, Input::Send { req: ReqId::new(), batch: b2 }, &mut out);
        assert!(core.expired_referrals.iter().any(|(p, _)| &**p == "/d"));

        let op_r1 = match &core.members[&r1].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r1 batch"),
        };
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(short_ref));
        core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: r }, &mut out);

        assert!(
            core.waves
                .values()
                .any(|w| { w.reclaim.as_ref().is_some_and(|rc| &*rc.prefix == "/d") }),
            "disagreeing referral consuming expired_referrals must still reprobe parent"
        );
    }

    #[test]
    fn republish_without_clear_preserves_mid_republish_lagged_pending_clear() {
        let r0 = addr(1);
        let now = Instant::now();
        let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        let op = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected publish wave"),
        };
        let con = core.members[&r0].state.active_con().unwrap();
        let mut replies = RAWFROMWRITEPOOL.take();
        replies.push(FromWrite::Published);
        core.step(now, Input::Replies { con, op, replies }, &mut out);
        assert!(core.members[&r0].has_possible_publish());

        // Drop connection and reconnect with ttl_expired=false and no pending_clear
        // so Republish starts with n_prefix == 0 and sent_clear == false.
        core.step(
            now,
            Input::Lost { con, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        let now = now + Duration::from_secs(2);
        core.step(now, Input::Tick, &mut out);
        let con2 = core.members[&r0].state.active_con().unwrap();
        out.clear();
        core.step(
            now,
            Input::Connected {
                con: con2,
                ttl: 120,
                ttl_expired: false,
                mount: Some(Path::from("/")),
            },
            &mut out,
        );
        let repub_op = match core.members[&r0].state {
            ConnState::Republishing { op, n_prefix, sent_clear, .. } => {
                assert_eq!(n_prefix, 0);
                assert!(!sent_clear);
                op
            }
            other => panic!("expected Republishing, got {other:?}"),
        };

        // Overflow queue mid-republish with two Clears -> lagged sets pending_clear.
        core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
        core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
        assert!(core.members[&r0].lagged);
        assert!(core.members[&r0].pending_clear);

        // Complete the old 0-prefix Republish: it must NOT clear pending_clear or sent_keys.
        out.clear();
        core.step(
            now,
            Input::RepublishReplies {
                con: con2,
                op: repub_op,
                prefix_replies: RAWFROMWRITEPOOL.take(),
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete: true,
            },
            &mut out,
        );
        assert!(core.members[&r0].pending_clear);
        assert!(core.members[&r0].has_possible_publish());
    }

    #[test]
    fn republish_with_clear_and_no_accepts_clears_sent_keys() {
        let r0 = addr(1);
        let now = Instant::now();
        let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        core.open_member(r0, &mut out);
        let con = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected {
                con,
                ttl: 120,
                ttl_expired: true,
                mount: Some(Path::from("/")),
            },
            &mut out,
        );
        let repub_op = match core.members[&r0].state {
            ConnState::Republishing { op, sent_clear, .. } => {
                assert!(sent_clear);
                op
            }
            other => panic!("expected Republishing, got {other:?}"),
        };
        let mut b1 = GPooled::orphan(vec![]);
        b1.push(ToWrite::Publish(Path::from("/a/1")));
        core.step(now, Input::Send { req: ReqId::new(), batch: b1 }, &mut out);
        let mut b2 = GPooled::orphan(vec![]);
        b2.push(ToWrite::Publish(Path::from("/a/2")));
        core.step(now, Input::Send { req: ReqId::new(), batch: b2 }, &mut out);
        assert!(core.members[&r0].lagged);

        let mut pr = RAWFROMWRITEPOOL.take();
        pr.push(FromWrite::Unpublished);
        core.step(
            now,
            Input::RepublishReplies {
                con,
                op: repub_op,
                prefix_replies: pr,
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete: true,
            },
            &mut out,
        );
        assert!(!core.members[&r0].has_possible_publish());
        assert!(!core.members[&r0].pending_clear);
    }

    #[test]
    fn confirmed_unpublish_evicts_migrating_holder_and_reports_not_published() {
        let (r0, r1) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
        let mut b = GPooled::orphan(vec![]);
        b.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        let op = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected publish wave"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        core.step(now, Input::Replies { con: con_r0, op, replies: r }, &mut out);

        // Migrate key to a failed r1 while keeping r0 in holding/migrating.
        core.ensure_member(now, r1, false, &mut out);
        core.members.get_mut(&r1).unwrap().unavailable =
            Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        let g1 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1])));
        core.move_desired_to_group(&key, g1, None, None);
        assert!(core.migrating.get(&key).is_some_and(|h| h.contains(&r0)));
        assert!(!core.condition_for_path(&key.path).contains(PublishError::NotPublished));

        // Send an unpublish directly to r0 and confirm it; holding must clear and
        // NotPublished must now be reported.
        let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        unpubs.push((r0, key.clone(), 1));
        core.unpublish_batch(now, &mut unpubs, &mut out);
        let unpub_op = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected unpublish op"),
        };
        let mut ur = RAWFROMWRITEPOOL.take();
        ur.push(FromWrite::Unpublished);
        out.clear();
        core.step(
            now,
            Input::Replies { con: con_r0, op: unpub_op, replies: ur },
            &mut out,
        );
        assert!(!core.migrating.contains_key(&key));
        assert!(!core.members[&r0].published.read().holding.contains_key(&key));
        assert!(core.condition_for_path(&key.path).contains(PublishError::NotPublished));
    }

    #[test]
    fn repurposed_default_member_mount_invalidates_ancestor_router_entry() {
        let (r0, c0) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        core.open_member(r0, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        let r = Arc::new(Referral::from(raw_referral("/a", &[c0])));
        core.router.add_referral(now, &Path::from("/"), true, r);
        assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/a"));

        // r0 drops and restarts repurposed to mount /a/b.
        let con = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        let now = now + Duration::from_secs(2);
        core.step(now, Input::Tick, &mut out);
        let con2 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected {
                con: con2,
                ttl: 120,
                ttl_expired: true,
                mount: Some(Path::from("/a/b")),
            },
            &mut out,
        );
        assert_eq!(core.members[&r0].mount, Some(Path::from("/a/b")));
        assert!(
            !core.router.live_entries(now).any(|(p, _)| &**p == "/a"),
            "ancestor /a router entry must be invalidated when default member mounts /a/b"
        );
    }

    #[test]
    fn resolve_live_referral_targets_terminates_on_cycle_with_failed_siblings() {
        let (r0, r1, m0, m1, c0, c1) =
            (addr(1), addr(2), addr(3), addr(4), addr(5), addr(6));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        for &a in &[r0, r1, m0, m1, c0, c1] {
            core.ensure_member(now, a, false, &mut out);
            core.members.get_mut(&a).unwrap().unavailable = None;
        }
        core.members.get_mut(&m1).unwrap().unavailable =
            Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        core.members.get_mut(&c1).unwrap().unavailable =
            Some(Unavailable::Failed(PublishError::ResolverUnreachable));

        let exp = Some(now + Duration::from_secs(60));
        core.members.get_mut(&r1).unwrap().mount = Some(Path::from("/a/b/c"));
        core.members.get_mut(&r1).unwrap().parent_referred =
            Some((MemberSet::from_slice(&[c0, c1]), exp));
        core.members.get_mut(&c0).unwrap().mount = Some(Path::from("/a/b"));
        core.members.get_mut(&c0).unwrap().parent_referred =
            Some((MemberSet::from_slice(&[m0, m1]), exp));
        core.members.get_mut(&m0).unwrap().mount = Some(Path::from("/a"));
        core.members.get_mut(&m0).unwrap().parent_referred =
            Some((MemberSet::from_slice(&[r0, r1]), exp));

        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
        core.resolve_live_referral_targets(
            now,
            r1,
            &Path::from("/t/v"),
            &[],
            &mut resolved,
        );
        resolved.sort_unstable();
        let mut expected = vec![r0, m1, c1];
        expected.sort_unstable();
        assert_eq!(&*resolved, &expected);
    }

    #[test]
    fn plain_published_reply_from_reachable_default_member_readds_keeper() {
        let (r0, r1, c0) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/b/1"), kind: PubKind::Val };
        let mut b = GPooled::orphan(vec![]);
        b.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);

        // r1 is initially failed when r0 refers /a/b/1 to c0, so key moves to Cluster([c0]).
        let con_r1 = core.members[&r1].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_r1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        connect_empty(&mut core, now, r0, &mut out);
        let op_r0 = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r0 wave"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(raw_referral("/a", &[c0])));
        core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: r }, &mut out);
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[c0]))
        );

        // If r1 (still in default_set) replies Published for the current (key, seq)
        // on a plain wave, r1 must be added to the key's group rather than unpublished.
        let cur_seq = core.desired_seq(&key).unwrap();
        core.members.get_mut(&r1).unwrap().unavailable = None;
        let item = WaveItem {
            req: None,
            seq: cur_seq,
            msg: ToWrite::Publish(key.path.clone()),
            key: Some(key.clone()),
            hop_gen: 0,
            settled_for_caller: true,
            probe: ProbeKind::None,
        };
        let mut acc: LPooled<Vec<(Target, Path)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        core.handle_published_reply(
            now,
            r1,
            &Target::Default,
            &item,
            &mut acc,
            &mut dirty,
            &mut unpubs,
        );
        assert!(unpubs.is_empty());
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[r1, c0]))
        );
    }

    #[test]
    fn reconcile_cluster_membership_grows_new_key_while_earlier_grow_pending() {
        let (m1, m2, m3) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[addr(9)]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let old_set = MemberSet::from_slice(&[m1, m2]);
        let gid = core.ensure_group(Target::Cluster(old_set.clone()));
        let k1 = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
        let k2 = PubKey { path: Path::from("/a/2"), kind: PubKind::Val };
        core.desired.insert(k1.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups[&gid]
            .published
            .write()
            .insert(k1.clone(), (1, ToWrite::Publish(k1.path.clone())));

        let grown = MemberSet::from_slice(&[m1, m2, m3]);
        core.reconcile_cluster_membership(now, &Path::from("/a"), &grown, &mut out);
        assert!(core.has_pending_grow_probe_for_key(&old_set, m3, &k1));
        assert!(!core.has_pending_grow_probe_for_key(&old_set, m3, &k2));

        // Add k2 to the same group while k1's grow wave to m3 is still in flight.
        core.desired.insert(k2.clone(), DesiredMeta { group: gid, hop_gen: 2 });
        core.groups[&gid]
            .published
            .write()
            .insert(k2.clone(), (2, ToWrite::Publish(k2.path.clone())));

        core.reconcile_cluster_membership(now, &Path::from("/a"), &grown, &mut out);
        assert!(
            core.has_pending_grow_probe_for_key(&old_set, m3, &k2),
            "reconcile_cluster_membership must launch a grow probe for k2 even when k1 already has one"
        );
    }

    #[test]
    fn reap_idle_members_drops_dead_member_without_sent_keys() {
        let (r0, c0) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, c0, true, &mut out);
        core.open_member(c0, &mut out);
        core.members.get_mut(&c0).unwrap().pending_cleanup_since = Some(now);
        let con_c0 = core.members[&c0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        core.reap_idle_members(now, &mut out);
        assert!(
            !core.members.contains_key(&c0),
            "dead member with no sent_keys must clear pending_cleanup_since and be reaped"
        );
    }

    #[test]
    fn migration_wave_acceptance_settles_pending_caller_send() {
        let (r0, c0, c1) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/b/1"), kind: PubKind::Val };
        let req = ReqId::new();
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(key.path.clone()));
        core.step(now, Input::Send { req, batch }, &mut out);

        // r0 refers /a/b -> [c0]; c0 stays connecting so caller's req waits on c0.
        connect_empty(&mut core, now, r0, &mut out);
        let op_r0 = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected r0 wave"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(raw_referral("/a/b", &[c0])));
        core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: r }, &mut out);
        assert!(core.send_reqs.contains_key(&req));

        // Migrate /a/b/1 to [c0, c1], launching a req-less wave on c1.
        let from_gid = core.desired[&key].group;
        core.migrate_group_prefix(
            now,
            from_gid,
            &Path::from("/a/b"),
            Target::Cluster(MemberSet::from_slice(&[c0, c1])),
            false,
            &mut out,
        );
        connect_empty(&mut core, now, c1, &mut out);
        let op_c1 = match &core.members[&c1].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected migration wave on c1"),
        };
        let con_c1 = core.members[&c1].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        out.clear();
        core.step(now, Input::Replies { con: con_c1, op: op_c1, replies: r }, &mut out);
        assert!(
            out.iter().any(|ev| matches!(ev, Output::FinishSend { req: r_id, result: Ok(_) } if *r_id == req)),
            "acceptance on migration wave must settle pending caller send immediately"
        );

        // Even if c1 then drops and c0 fails, the caller already succeeded.
        core.step(
            now,
            Input::Lost { con: con_c1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        let con_c0 = core.members[&c0].state.active_con().unwrap();
        out.clear();
        core.step(
            now,
            Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert!(
            !out.iter().any(|ev| matches!(ev, Output::FinishSend { .. })),
            "already-settled send must not be answered again on dead peer failure"
        );
    }

    #[test]
    fn referral_dropping_failed_member_retriggers_deferred_shrink() {
        let (r0, h0, h1, h2) = (addr(1), addr(2), addr(3), addr(4));
        let now = Instant::now();
        let mut core = Core::new(
            Arc::new(Referral::from(raw_referral("/a/b/c", &[r0]))),
            RetryJitter::Pinned(1),
            DEFAULT_MAX_QUEUE,
        );
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        core.open_member(r0, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        // r0 (mounted at /a/b/c) initially refers "/" -> [h1, h2], pinning failed h1.
        let old_ref = Arc::new(Referral::from(raw_referral("/", &[h1, h2])));
        core.record_referral_with_reconcile(now, r0, &old_ref, false, None, &mut out);
        let key = PubKey { path: Path::from("/d/v"), kind: PubKind::Val };
        let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h0, h1])));
        core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups[&gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
        core.ensure_member(now, h0, false, &mut out);
        core.open_member(h0, &mut out);
        connect_empty(&mut core, now, h0, &mut out);
        core.ensure_member(now, h1, false, &mut out);
        core.members.get_mut(&h1).unwrap().unavailable =
            Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        core.pending_shrinks
            .entry(h1)
            .or_insert_with(LPooled::take)
            .push((Path::from("/"), MemberSet::from_slice(&[h0])));

        // Shrink attempt while r0 still refers h1 must preserve h1.
        core.apply_shrink_accept(
            now,
            h0,
            &key,
            &MemberSet::from_slice(&[h0, h1]),
            &MemberSet::from_slice(&[h1]),
            true,
        );
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[h0, h1]))
        );

        // When r0 replaces "/" -> [h2] (dropping h1), deferred shrink on [h0] runs.
        let new_ref = Arc::new(Referral::from(raw_referral("/", &[h2])));
        core.record_referral_with_reconcile(now, r0, &new_ref, true, None, &mut out);
        let op_h0 = match &core.members[&h0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected re-triggered shrink probe on h0"),
        };
        let con_h0 = core.members[&h0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        core.step(now, Input::Replies { con: con_h0, op: op_h0, replies: r }, &mut out);
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[h0]))
        );
    }

    #[test]
    fn stale_hop_publish_acceptance_unpublishes_untracked_member() {
        let (r0, r1) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        core.ensure_member(now, r1, false, &mut out);
        let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
        let gid = core.default_group;
        core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 2 });
        core.groups[&gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

        let item = WaveItem {
            req: None,
            seq: 1,
            msg: ToWrite::Publish(key.path.clone()),
            key: Some(key.clone()),
            hop_gen: 1,
            settled_for_caller: true,
            probe: ProbeKind::None,
        };
        let mut acc: LPooled<Vec<(Target, Path)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        core.handle_published_reply(
            now,
            r1,
            &Target::Default,
            &item,
            &mut acc,
            &mut dirty,
            &mut unpubs,
        );
        assert_eq!(
            unpubs.as_slice(),
            &[(r1, key, 1)],
            "stale hop acceptance from non-holding member must queue an unpublish"
        );
    }

    #[test]
    fn plain_published_reply_drops_dead_unreferred_child_on_replace() {
        let (r0, r1, h2, h3) = (addr(1), addr(2), addr(3), addr(4));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        for m in [r0, r1, h2, h3] {
            core.ensure_member(now, m, false, &mut out);
        }
        let r_new = Arc::new(Referral::from(raw_referral("/a", &[h3])));
        core.record_referral_with_reconcile(now, r0, &r_new, false, None, &mut out);
        core.members.get_mut(&h2).unwrap().unavailable =
            Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
        let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1, h2])));
        core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups[&gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

        let item = WaveItem {
            req: None,
            seq: 1,
            msg: ToWrite::Publish(key.path.clone()),
            key: Some(key.clone()),
            hop_gen: 1,
            settled_for_caller: true,
            probe: ProbeKind::None,
        };
        let mut acc: LPooled<Vec<(Target, Path)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        core.handle_published_reply(
            now,
            h3,
            &Target::Cluster(MemberSet::from_slice(&[h3])),
            &item,
            &mut acc,
            &mut dirty,
            &mut unpubs,
        );
        assert_eq!(
            core.groups[&core.desired[&key].group].target,
            Target::Cluster(MemberSet::from_slice(&[r1, h3])),
            "dead unreferred non-default member h2 must be dropped when h3 accepts"
        );
    }

    #[test]
    fn lagged_partial_republish_preserves_pending_clear_across_lost() {
        let r0 = addr(1);
        let now = Instant::now();
        let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
        let mut out = Vec::new();
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(Path::from("/a/1")));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        let op = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected publish wave"),
        };
        let con1 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        core.step(now, Input::Replies { con: con1, op, replies: r }, &mut out);

        // Drop connection and enter a Republish with sent_clear = true.
        core.step(
            now,
            Input::Lost { con: con1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        core.members.get_mut(&r0).unwrap().pending_clear = true;
        core.open_member(r0, &mut out);
        let con2 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con: con2, ttl: 10, ttl_expired: false, mount: None },
            &mut out,
        );
        let rep_op = match core.members[&r0].state {
            ConnState::Republishing { op, sent_clear: true, .. } => op,
            other => panic!("expected Republishing with sent_clear, got {other:?}"),
        };

        // Overflow the queue while Republishing so lagged + pending_clear are set.
        core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
        core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
        assert!(core.members[&r0].lagged);
        assert!(core.members[&r0].pending_clear);

        // Partial republish reply followed by Lost must preserve pending_clear.
        let mut pr = RAWFROMWRITEPOOL.take();
        pr.push(FromWrite::Unpublished);
        core.step(
            now,
            Input::RepublishReplies {
                con: con2,
                op: rep_op,
                prefix_replies: pr,
                replies: REPUBLISH_REPLIES.take(),
                accepted: true,
                complete: false,
            },
            &mut out,
        );
        assert!(core.members[&r0].pending_clear);
        core.step(
            now,
            Input::Lost { con: con2, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert!(
            core.members[&r0].pending_clear,
            "pending_clear must stay set after lagged Republish is lost"
        );
    }

    #[test]
    fn reload_replaced_referral_launches_reclaim_even_when_stale_wave_pending() {
        let (r0, r1, h2, h3) = (addr(1), addr(2), addr(3), addr(4));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        for m in [r0, r1, h2, h3] {
            core.ensure_member(now, m, false, &mut out);
            core.open_member(m, &mut out);
            connect_empty(&mut core, now, m, &mut out);
        }
        let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
        let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1, h2])));
        core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups[&gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

        let old_ref = Arc::new(Referral::from(raw_referral("/a", &[h2])));
        core.record_referral_with_reconcile(now, r0, &old_ref, false, None, &mut out);

        // Simulate an in-flight reclaim wave targeting Default that r0 already answered
        // with pre-reload data (only r1 remains in pending_members).
        core.launch_reclaim_probe(
            now,
            gid,
            Path::from("/a"),
            Target::Default,
            None,
            &mut out,
        );
        let old_wave_id = *core.waves.keys().next().unwrap();
        core.waves.get_mut(&old_wave_id).unwrap().pending_members.retain(|a| *a != r0);
        assert!(!core.waves[&old_wave_id].pending_members.contains(&r0));

        // r0 now reports a reloaded referral /a -> [h3]; a fresh reclaim probe must launch
        // (or queue as pending) rather than being suppressed by the stale wave.
        let new_ref = Arc::new(Referral::from(raw_referral("/a", &[h3])));
        core.record_referral_with_reconcile(now, r0, &new_ref, true, None, &mut out);
        assert!(
            core.waves.len() > 1 || !core.pending_reclaim_probes.is_empty(),
            "replaced referral from r0 must launch or enqueue a fresh reclaim probe"
        );
    }

    #[test]
    fn fire_and_forget_unpublish_referral_records_and_grows_cluster() {
        let (r0, h1, h2) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        core.open_member(r0, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        core.ensure_member(now, h1, false, &mut out);
        let old_ref = Arc::new(Referral::from(raw_referral("/a", &[h1])));
        core.record_referral_with_reconcile(now, r0, &old_ref, false, None, &mut out);

        let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
        let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h1])));
        core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups[&gid]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

        let mut unpub = TOWRITEPOOL.take();
        unpub.push((1, ToWrite::Unpublish(Path::from("/a/y"))));
        core.send_fire_and_forget(now, r0, unpub, &mut out);
        let op = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected fire-and-forget unpublish in flight"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(raw_referral("/a", &[h1, h2])));
        core.step(now, Input::Replies { con: con_r0, op, replies: r }, &mut out);

        assert!(
            core.has_pending_grow_probe_for_key(&MemberSet::from_slice(&[h1]), h2, &key),
            "referral reply to fire-and-forget Unpublish must record new referral and grow cluster"
        );
    }

    #[test]
    fn seen_refs_distinguishes_different_paths_with_same_addrs() {
        let (r0, h1) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(Path::from("/a/x")));
        batch.push(ToWrite::Publish(Path::from("/b/x")));
        core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
        connect_empty(&mut core, now, r0, &mut out);
        let op = match &core.members[&r0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected wave on r0"),
        };
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Referral(raw_referral("/a", &[h1])));
        r.push(FromWrite::Referral(raw_referral("/b", &[h1])));
        core.step(now, Input::Replies { con: con_r0, op, replies: r }, &mut out);

        let refs: Vec<Path> = core.members[&r0]
            .referred
            .live_entries(now)
            .map(|(p, _)| p.clone())
            .collect();
        assert!(refs.contains(&Path::from("/a")));
        assert!(
            refs.contains(&Path::from("/b")),
            "batch referrals with identical addrs but distinct paths must both be recorded"
        );
    }

    #[test]
    fn lost_in_flight_publish_for_unheld_key_queues_pending_unpublish() {
        let (r0, h1, h2) = (addr(1), addr(2), addr(3));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
        let gid2 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h2])));
        core.desired.insert(key.clone(), DesiredMeta { group: gid2, hop_gen: 1 });
        core.groups[&gid2]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
        core.ensure_member(now, h1, false, &mut out);
        core.ensure_member(now, h2, false, &mut out);
        core.open_member(h2, &mut out);
        connect_empty(&mut core, now, h2, &mut out);

        // Move /a/b/x to h1 while sending a publish wave on h2, then drop h2 before reply.
        let gid1 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h1])));
        core.groups[&gid2].published.write().swap_remove(&key);
        core.desired.insert(key.clone(), DesiredMeta { group: gid1, hop_gen: 2 });
        core.groups[&gid1]
            .published
            .write()
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

        let mut b = TOWRITEPOOL.take();
        b.push((1, ToWrite::Publish(key.path.clone())));
        core.send_fire_and_forget(now, h2, b, &mut out);
        let con_h2 = core.members[&h2].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_h2, reason: PublishError::ResolverUnreachable },
            &mut out,
        );

        let con = core.members.get(&h2).expect(
            "member with lost in-flight unheld publish must not be reaped before cleanup",
        );
        assert!(con.pending_unpublish.contains_key(&key));
        assert!(con.pending_cleanup_since.is_some());
    }

    #[test]
    fn lost_partial_republish_reaps_idle_member_without_sent_keys() {
        let (r0, h1) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, h1, false, &mut out);
        let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
        {
            let con = core.members.get_mut(&h1).unwrap();
            con.pending_unpublish.insert(key.clone(), key.unpublish_msg());
            con.pending_cleanup_since = Some(now);
            con.degraded = true;
        }
        core.open_member(h1, &mut out);
        let con_h1 = core.members[&h1].state.active_con().unwrap();
        // Server restarted (ttl_expired = true), clearing sent_keys, and runs the prefix
        // unpublish; a partial republish reply followed by Lost must reap h1.
        core.step(
            now,
            Input::Connected { con: con_h1, ttl: 10, ttl_expired: true, mount: None },
            &mut out,
        );
        let rep_op = match core.members[&h1].state {
            ConnState::Republishing { op, .. } => op,
            other => panic!("expected Republishing, got {other:?}"),
        };
        let mut pr = RAWFROMWRITEPOOL.take();
        pr.push(FromWrite::Unpublished);
        core.step(
            now,
            Input::RepublishReplies {
                con: con_h1,
                op: rep_op,
                prefix_replies: pr,
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete: false,
            },
            &mut out,
        );
        core.step(
            now,
            Input::Lost { con: con_h1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert!(
            !core.members.contains_key(&h1),
            "member with empty sent_keys and published must be reaped after lost partial republish"
        );
    }

    #[test]
    fn batch_publish_succeeds_when_failed_slot_recovers_before_completion() {
        let (r0, c0) = (addr(1), addr(2));
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        core.open_member(r0, &mut out);
        connect_empty(&mut core, now, r0, &mut out);

        // Teach router /d -> [c0] while leaving c0 still opening.
        let r_d = Arc::new(Referral::from(raw_referral("/d", &[c0])));
        core.record_referral_with_reconcile(now, r0, &r_d, false, None, &mut out);
        core.ensure_member(now, c0, false, &mut out);

        // Send a two-item batch: /a/1 goes to r0, /d/1 goes to c0.
        let req = ReqId::new();
        let mut batch = GPooled::orphan(vec![]);
        batch.push(ToWrite::Publish(Path::from("/a/1")));
        batch.push(ToWrite::Publish(Path::from("/d/1")));
        core.step(now, Input::Send { req, batch }, &mut out);

        // r0 drops before replying to /a/1, recording a transient failure for slot 0
        // while slot 1 (/d/1) is still waiting on c0.
        let con_r0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert!(core.send_reqs.contains_key(&req));

        // r0 reconnects and republishes /a/1 cleanly before c0 replies to /d/1.
        core.open_member(r0, &mut out);
        let con_r0_2 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con: con_r0_2, ttl: 10, ttl_expired: true, mount: None },
            &mut out,
        );
        let rep_op = match core.members[&r0].state {
            ConnState::Republishing { op, .. } => op,
            other => panic!("expected Republishing on r0, got {other:?}"),
        };
        let mut rr = REPUBLISH_REPLIES.take();
        rr.push((
            PubKey { path: Path::from("/a/1"), kind: PubKind::Val },
            1,
            FromWrite::Published,
        ));
        core.step(
            now,
            Input::RepublishReplies {
                con: con_r0_2,
                op: rep_op,
                prefix_replies: RAWFROMWRITEPOOL.take(),
                replies: rr,
                accepted: true,
                complete: true,
            },
            &mut out,
        );

        // Now c0 connects and accepts /d/1: both items were accepted before FinishSend.
        connect_empty(&mut core, now, c0, &mut out);
        let op_c0 = match &core.members[&c0].in_flight_op {
            Some(InFlightOp::Batch(q)) => q.op,
            _ => panic!("expected wave on c0"),
        };
        let con_c0 = core.members[&c0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        out.clear();
        core.step(now, Input::Replies { con: con_c0, op: op_c0, replies: r }, &mut out);
        assert!(
            out.iter().any(|ev| matches!(
                ev,
                Output::FinishSend { req: id, result: Ok(v) }
                    if *id == req && v.as_slice() == [FromWrite::Published, FromWrite::Published]
            )),
            "batch must succeed when transiently failed publish slot recovered before completion"
        );
    }
}

#[cfg(test)]
#[path = "write_client_sim.rs"]
mod sim;
