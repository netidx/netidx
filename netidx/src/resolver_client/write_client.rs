use super::{
    MAX_REFERRALS, ResolverError, Router,
    common::{
        DesiredAuth, FROMWRITEPOOL, HELLO_TO, RAWFROMWRITEPOOL, TOWRITEPOOL,
        addrs_changed, krb5_authentication,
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
use arcstr::ArcStr;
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
use parking_lot::RwLock;
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
use rand::{RngExt, rng};
use std::{
    cmp::max,
    fmt::Debug,
    hash::BuildHasherDefault,
    mem,
    net::SocketAddr,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, Ordering as AtomicOrdering},
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::watch,
    task,
    time::{self, Instant, Interval},
};

const TTL: u64 = 120;

#[cfg(test)]
const RETRY_DELAY: Duration = Duration::from_secs(1);
#[cfg(not(test))]
const RETRY_DELAY: Duration = Duration::from_secs(2);

atomic_id!(ConId);
atomic_id!(GroupId);
atomic_id!(ReqId);
atomic_id!(WaveId);

/// How many events go in one batch, and equally the pool's bound: a batch that
/// grows past it is dropped instead of cached, so the two must agree.
const EVENT_CHUNK: usize = 10_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum PubKind {
    Val,
    Default,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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
static OUTCOMES: LazyLock<Pool<Vec<(PubKey, Option<PublishError>)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));
static REFERRED: LazyLock<Pool<Vec<(PubKey, u64, Referral)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Target {
    Default,
    Cluster(MemberSet),
    Stranded,
}

struct ConBatch {
    op_id: Option<WaveId>,
    report_referred: bool,
    batch: Arc<GPooled<Vec<(u64, ToWrite)>>>,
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

/// What one member is doing, reported up to `WriteMgr`.
enum ConEvent {
    /// this member answered for these paths; `None` means it accepted
    Outcome(ConId, GPooled<Vec<(PubKey, Option<PublishError>)>>),
    /// this member referred these publishes during republish or a fire-and-forget batch
    Referred(ConId, GPooled<Vec<(PubKey, u64, Referral)>>),
    /// this member finished (or failed) a tracked batch
    BatchReply {
        id: ConId,
        op_id: WaveId,
        res: std::result::Result<GPooled<Vec<FromWrite>>, ()>,
    },
    /// this member is not usable
    Down(ConId, PublishError),
    /// this member is connected and taking writes (`reconnected` is true on recovery/restart)
    Up(ConId, bool),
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
/// `WriteMgr` is the only writer; `Connection` tasks only read it.
type Published = Arc<RwLock<PublishedMap>>;

/// Everything a single member connection must republish on reconnect:
/// the shared `Published` map(s) of its active `TargetGroup`(s) plus a sparse
/// `holding` map for paths currently in make-before-break migration.
#[derive(Default)]
struct MemberPublished {
    groups: Vec<Published>,
    holding: PublishedMap,
}

type MemberPublishedHandle = Arc<RwLock<MemberPublished>>;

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

struct Connection {
    id: ConId,
    con: Option<Channel>,
    resolver_addr: SocketAddr,
    resolver_auth: Auth,
    write_addr: SocketAddr,
    published: MemberPublishedHandle,
    /// A `Clear` that failed to reach *this* member, to retry on reconnect.
    pending_clear: bool,
    /// Unpublishes that failed to reach *this* member. They are already gone
    /// from `published`, so nothing else would ever remove them there.
    pending_unpublish: AHashMap<PubKey, ToWrite>,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    security_context: Option<K5CtxWrap<ClientCtx>>,
    tls: Option<tls::CachedConnector>,
    desired_auth: DesiredAuth,
    degraded: bool,
    active: bool,
    heartbeat: Interval,
    disconnect: Interval,
    retry_attempts: u8,
    retry_at: Option<Instant>,
    priority: PublisherPriority,
    events: mpsc::UnboundedSender<ConEvent>,
    /// what this member has refused, so that only changes are reported
    refused: AHashMap<PubKey, PublishError>,
    /// what we last told `WriteMgr` about this member. `None` is usable.
    reported_down: Option<Unavailable>,
}

impl Connection {
    /// Note what this member said about a path, and report it if it differs
    /// from what we last said about it.
    ///
    /// Returns true if the member may not have heard us. A definitive refusal
    /// is not that: it heard us and said no.
    fn note(
        &mut self,
        outcomes: &mut GPooled<Vec<(PubKey, Option<PublishError>)>>,
        key: &PubKey,
        reply: &FromWrite,
    ) -> bool {
        match refusal(self.resolver_addr, &key.path, reply) {
            Some(e) => {
                if self.refused.insert(key.clone(), e) != Some(e) {
                    outcomes.push((key.clone(), Some(e)))
                }
                !matches!(e, PublishError::Denied | PublishError::InvalidPath)
            }
            None => {
                if self.refused.remove(key).is_some() {
                    outcomes.push((key.clone(), None))
                }
                false
            }
        }
    }

    fn record_publish_reply(
        &mut self,
        outcomes: &mut GPooled<Vec<(PubKey, Option<PublishError>)>>,
        referred: Option<&mut GPooled<Vec<(PubKey, u64, Referral)>>>,
        key: &PubKey,
        seq: u64,
        reply: &FromWrite,
    ) -> bool {
        if let FromWrite::Referral(r) = reply {
            if self.refused.remove(key).is_some() {
                outcomes.push((key.clone(), None));
            }
            if let Some(referred) = referred {
                referred.push((key.clone(), seq, Referral::from(r.clone())));
            }
            false
        } else {
            self.note(outcomes, key, reply)
        }
    }

    fn report(&self, outcomes: GPooled<Vec<(PubKey, Option<PublishError>)>>) {
        if !outcomes.is_empty() {
            let _ = self.events.unbounded_send(ConEvent::Outcome(self.id, outcomes));
        }
    }

    fn report_referred(&self, referred: GPooled<Vec<(PubKey, u64, Referral)>>) {
        if !referred.is_empty() {
            let _ = self.events.unbounded_send(ConEvent::Referred(self.id, referred));
        }
    }

    fn report_up(&mut self, republished: bool) {
        let prev = self.reported_down.take();
        if prev.is_some() || republished {
            let reconnected = !matches!(prev, Some(Unavailable::Pending));
            let _ = self.events.unbounded_send(ConEvent::Up(self.id, reconnected));
        }
    }

    fn report_down(&mut self, reason: PublishError) {
        if self.reported_down != Some(Unavailable::Failed(reason)) {
            self.reported_down = Some(Unavailable::Failed(reason));
            let _ = self.events.unbounded_send(ConEvent::Down(self.id, reason));
        }
    }

    fn report_batch_reply(
        &self,
        op_id: Option<WaveId>,
        res: std::result::Result<GPooled<Vec<FromWrite>>, ()>,
    ) {
        if let Some(op_id) = op_id {
            let _ = self.events.unbounded_send(ConEvent::BatchReply {
                id: self.id,
                op_id,
                res,
            });
        }
    }

    fn set_ttl(&mut self, ttl: u64) {
        let linger = Duration::from_secs(max(1, ttl / 10));
        let heartbeat = Duration::from_secs(max(1, ttl / 2));
        let now = Instant::now();
        self.heartbeat = timer_grid::interval_at(now + heartbeat, heartbeat);
        self.disconnect = timer_grid::interval_at(now + linger, linger);
    }

    /// Bring this member back in line with what the publisher believes.
    ///
    /// Retries first, then the desired state: a pending `Clear` has to precede
    /// the republish it would otherwise wipe out.
    async fn republish(&mut self, con: &mut Channel, ttl_expired: bool) -> Result<()> {
        // CR claude for claude: [bug/high] Nothing here has a timeout, nor do the two tls
        // connects in connect() or the send in send_heartbeat. A resolver that accepts
        // and then goes quiet holds this connection for good, and if it is the only
        // member flushed() never returns. Test:
        // a_resolver_that_stops_answering_is_given_up_on. Fix (tried for republish): a
        // timeout that grows with the number of paths. In 0.32.0. (rv-client-09)
        let mut nretry = 0;
        if self.pending_clear {
            con.queue_send(&ToWrite::Clear)?;
            nretry += 1;
        }
        for msg in self.pending_unpublish.values() {
            con.queue_send(msg)?;
            nretry += 1;
        }
        // in send order, so each reply can be attributed
        let mut sent: LPooled<Vec<(PubKey, u64)>> = LPooled::take();
        let mut groups: LPooled<Vec<Published>> = LPooled::take();
        {
            let mp = self.published.read();
            groups.extend(mp.groups.iter().cloned());
            for (key, (seq, msg)) in mp.holding.iter() {
                con.queue_send(msg)?;
                sent.push((key.clone(), *seq));
            }
        }
        for group in groups.iter() {
            let published = group.read();
            for (key, (seq, msg)) in published.iter() {
                con.queue_send(msg)?;
                sent.push((key.clone(), *seq));
            }
        }
        if !self.refused.is_empty() {
            let mut still_refused: LPooled<AHashSet<PubKey>> = LPooled::take();
            for (key, _) in sent.iter() {
                if self.refused.contains_key(key) {
                    still_refused.insert(key.clone());
                }
            }
            self.refused.retain(|k, _| still_refused.contains(k));
        }
        let npub = sent.len();
        let len = nretry + npub;
        if len == 0 {
            info!("connected to resolver {:?} for write", self.resolver_addr);
            if self.degraded {
                con.send_one(&ToWrite::Clear).await?;
                match con.receive().await? {
                    FromWrite::Unpublished | FromWrite::Referral(_) => {
                        self.degraded = false;
                    }
                    m => warn!("unexpected response to clear {:?}", m),
                }
            }
            return Ok(());
        }
        info!(
            "write_con ttl_expired: {} degraded: {} republishing: {}",
            ttl_expired, self.degraded, len
        );
        con.flush().await?;
        let mut settled = 0;
        for _ in 0..nretry {
            match con.receive().await? {
                FromWrite::Unpublished | FromWrite::Referral(_) => settled += 1,
                r => warn!(
                    "republish unexpected response to retry {:?} from resolver {:?}",
                    r, self.resolver_addr
                ),
            }
        }
        if settled == nretry {
            self.pending_clear = false;
            self.pending_unpublish.clear();
        }
        let mut outcomes = OUTCOMES.take();
        let mut referred = REFERRED.take();
        for (key, seq) in sent.drain(..) {
            let r: FromWrite = match con.receive().await {
                Ok(r) => r,
                Err(e) => {
                    self.report(outcomes);
                    self.report_referred(referred);
                    return Err(e);
                }
            };
            if !self.record_publish_reply(
                &mut outcomes,
                Some(&mut referred),
                &key,
                seq,
                &r,
            ) {
                settled += 1
            }
        }
        self.report(outcomes);
        self.report_referred(referred);
        self.degraded = settled != len;
        info!(
            "connected to resolver {:?} for write (settled {}) degraded: {}",
            self.resolver_addr, settled, self.degraded
        );
        Ok(())
    }

    async fn connect(&mut self) -> Result<()> {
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
        info!("write_con connecting to resolver {:?}", self.resolver_addr);
        let mut con = wt!("connect", TcpStream::connect(&self.resolver_addr))??;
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
            let h = ClientHello::WriteOnly(ClientHelloWrite {
                auth,
                write_addr: self.write_addr,
                priority: self.priority,
            });
            debug!("write_con connection established hello {:?}", h);
            h
        };
        let (mut con, r, ownership_check) =
            match (&self.desired_auth, &self.resolver_auth) {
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
                    DesiredAuth::Krb5 { .. }
                    | DesiredAuth::Tls { .. }
                    | DesiredAuth::Local,
                    Auth::Anonymous,
                ) => {
                    bail!("authentication not supported")
                }
                (
                    DesiredAuth::Local
                    | DesiredAuth::Krb5 { .. }
                    | DesiredAuth::Tls { .. },
                    Auth::Local { path },
                ) => {
                    debug!("local authentication selected");
                    let secret = self.secrets.read().get(&self.resolver_addr).map(|u| *u);
                    let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
                    match secret {
                        Some(secret) => {
                            debug!("reusing existing session");
                            wt!(
                                "write local reuse",
                                con.send_one(&hello(AuthWrite::Reuse))
                            )??;
                            wt!("auth challenge", auth_challenge(&mut con, secret))??;
                            let r = wt!(
                                "recv local hello",
                                con.receive::<ServerHelloWrite>()
                            )??;
                            (con, r, false)
                        }
                        None => {
                            debug!("starting a new local auth session");
                            let tok = wt!("get local token", AuthClient::token(&*path))??;
                            wt!(
                                "send local hello",
                                con.send_one(&hello(AuthWrite::Local))
                            )??;
                            wt!("send local token", con.send_one(&tok))??;
                            let r = wt!(
                                "recv local hello",
                                con.receive::<ServerHelloWrite>()
                            )??;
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
                    let secret = self.secrets.read().get(&self.resolver_addr).map(|u| *u);
                    match (&self.security_context, secret) {
                        (Some(ctx), Some(secret))
                            if ctx.lock().ttl().unwrap_or(sec) > sec =>
                        {
                            debug!("reusing existing session");
                            wt!(
                                "write krb5 reuse",
                                channel::write_raw(&mut con, &hello(AuthWrite::Reuse))
                            )??;
                            let mut con = Channel::new(Some(ctx.clone()), con);
                            wt!(
                                "krb5 auth challenge",
                                auth_challenge(&mut con, secret)
                            )??;
                            let r: ServerHelloWrite =
                                wt!("recv krb5 hello", con.receive())??;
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
                                channel::write_raw(
                                    &mut con,
                                    &hello(AuthWrite::Krb5 { spn })
                                )
                            )??;
                            let ctx = krb5_authentication(upn, &*target_spn, &mut con)
                                .await
                                .map_err(|e| PublishError::KrbError.err(e))?;
                            let ctx = K5CtxWrap::new(ctx);
                            let mut con = Channel::new(Some(ctx.clone()), con);
                            let r: ServerHelloWrite =
                                wt!("recv krb5 hello", con.receive())??;
                            self.security_context = Some(ctx);
                            (con, r, true)
                        }
                    }
                }
                (DesiredAuth::Tls { .. }, Auth::Krb5 { .. }) => {
                    bail!("tls auth not supported")
                }
                (DesiredAuth::Tls { identity }, Auth::Tls { name }) => {
                    debug!("tls auth selected");
                    let tls = self
                        .tls
                        .as_ref()
                        .ok_or_else(|| PublishError::TlsError.err("no tls ctx"))?;
                    let ctx = task::spawn_blocking({
                        let tls = tls.clone();
                        let name = name.clone();
                        move || tls.load(&name)
                    })
                    .await?
                    .map_err(|e| PublishError::TlsError.err(e))?;
                    let secret = self.secrets.read().get(&self.resolver_addr).map(|u| *u);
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
                            let r: ServerHelloWrite =
                                wt!("recv tls hello", con.receive())??;
                            (con, r, false)
                        }
                        None => {
                            let publisher_name = ArcStr::from(match identity {
                                None => tls.default_identity().name.clone(),
                                Some(id) => match tls.get_identity(id) {
                                    None => {
                                        return Err(PublishError::TlsError
                                            .err("identity not found"));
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
                            let r: ServerHelloWrite =
                                wt!("recv tls hello", con.receive())??;
                            (con, r, true)
                        }
                    }
                }
            };
        debug!("write_con resolver hello {:?}", r);
        if let Some(refused) = r.refused {
            let e = PublishError::from(refused);
            warn!("resolver {:?} refused this publisher: {e}", self.resolver_addr);
            return Err(Error::from(e));
        }
        if ownership_check {
            let secret: Secret = wt!("recv secret", con.receive())??;
            {
                let mut secrets = self.secrets.write();
                secrets.insert(self.resolver_addr, secret.0);
                secrets.insert(r.resolver_id, secret.0);
            }
            wt!(
                "send ready for ownership check",
                con.send_one(&ReadyForOwnershipCheck)
            )??;
        }
        // CR claude for claude: [bug/high] An anonymous publisher that is killed and
        // restarted at the same address within the ttl is told ttl_expired: false, so the
        // old process's paths stay listed for as long as the new one runs. A member taken
        // out of a config and put back within the ttl looks the same. Test:
        // a_restarted_publisher_does_not_keep_the_old_ones_paths. Fix (tried): a new
        // Connection starts with pending_clear set. See (rv-server-06) for the opposite
        // case. In 0.32.0. (rv-client-08)
        let republished = r.ttl_expired || self.degraded;
        if !republished {
            info!("connected to resolver {:?} for write", self.resolver_addr);
        } else {
            self.republish(&mut con, r.ttl_expired).await?;
        }
        self.report_up(republished);
        self.con = Some(con);
        Ok(self.set_ttl(r.ttl))
    }

    fn handle_failed_connect(&mut self, e: anyhow::Error) {
        // CR claude for claude: [bug/high] If a resolver restarts and the hello or the
        // republish is then lost, the retry is told ttl_expired: false, and degraded is
        // still false because only a finished republish sets it. So nothing is
        // republished, and heartbeats keep the empty registration alive for good.
        // Anonymous publishers only. Test: a_publisher_that_loses_the_hello_republishes.
        // Fix (tried): set degraded here. In 0.32.0. (rv-server-06)
        self.security_context = None;
        self.secrets.write().remove(&self.resolver_addr);
        warn!("write connection {:?} failed {}", self.resolver_addr, e);
        let reason = e.downcast_ref::<PublishError>().copied().unwrap_or_else(|| {
            if tls::is_tls_error(&e) {
                PublishError::TlsError
            } else {
                PublishError::ResolverUnreachable
            }
        });
        self.report_down(reason);
    }

    fn schedule_retry(&mut self) {
        if self.retry_attempts < 2 {
            self.retry_attempts += 1;
            let wait = rng().random_range(1..12);
            self.retry_at = Some(Instant::now() + Duration::from_secs(wait));
        } else if self.pending_clear || !self.pending_unpublish.is_empty() {
            self.retry_at = Some(Instant::now() + RETRY_DELAY);
        } else {
            self.retry_attempts = 0;
            self.retry_at = None;
        }
    }

    async fn send_heartbeat(&mut self) {
        if let Some(ref mut c) = self.con {
            match c.send_one(&ToWrite::Heartbeat).await {
                Ok(()) => {
                    self.retry_attempts = 0;
                    self.retry_at = None;
                    return;
                }
                Err(e) => {
                    info!("write_con heartbeat send error {}", e);
                    self.con = None;
                }
            }
        }
        match self.connect().await {
            Ok(()) => {
                self.retry_attempts = 0;
                self.retry_at = None;
            }
            Err(e) => {
                self.handle_failed_connect(e);
                self.schedule_retry();
            }
        }
    }

    async fn process_batch(&mut self, tx: &ConBatch) -> Result<GPooled<Vec<FromWrite>>> {
        self.active = true;
        let c = match self.con {
            Some(ref mut c) => c,
            None => match self.connect().await {
                Ok(()) => self.con.as_mut().unwrap(),
                Err(e) => {
                    let err = format!("connection failed {}", e);
                    self.handle_failed_connect(e);
                    bail!(err)
                }
            },
        };
        let timeout = max(HELLO_TO, Duration::from_micros(tx.batch.len() as u64 * 100));
        for (_, m) in tx.batch.iter() {
            c.queue_send(m)?;
        }
        c.flush_timeout(timeout).await?;
        let mut rx_batch = RAWFROMWRITEPOOL.take();
        while rx_batch.len() < tx.batch.len() {
            time::timeout(timeout, c.receive_batch(&mut *rx_batch)).await??
        }
        let mut outcomes = OUTCOMES.take();
        let mut referred = if tx.report_referred { Some(REFERRED.take()) } else { None };
        for ((seq, msg), rx) in tx.batch.iter().zip(rx_batch.iter()) {
            match msg {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if self.record_publish_reply(
                        &mut outcomes,
                        referred.as_mut(),
                        &key,
                        *seq,
                        rx,
                    ) {
                        self.degraded = true
                    }
                }
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if self.refused.remove(&key).is_some() {
                        outcomes.push((key, None))
                    }
                }
                ToWrite::Clear => {
                    for (key, _) in self.refused.drain() {
                        outcomes.push((key, None))
                    }
                }
                ToWrite::Heartbeat => (),
            }
        }
        self.report(outcomes);
        if let Some(referred) = referred {
            self.report_referred(referred);
        }
        Ok(rx_batch)
    }

    async fn start(
        id: ConId,
        mut receiver: mpsc::Receiver<ConBatch>,
        lagged: Arc<AtomicBool>,
        connect_now: bool,
        resolver_addr: SocketAddr,
        resolver_auth: Auth,
        write_addr: SocketAddr,
        priority: PublisherPriority,
        desired_auth: DesiredAuth,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        tls: Option<tls::CachedConnector>,
        published: MemberPublishedHandle,
        events: mpsc::UnboundedSender<ConEvent>,
        stop: oneshot::Receiver<()>,
    ) {
        let mut stop = stop.fuse();
        let now = Instant::now();
        let mut t = Self {
            id,
            resolver_addr,
            resolver_auth,
            write_addr,
            priority,
            published,
            pending_clear: false,
            pending_unpublish: AHashMap::default(),
            secrets,
            desired_auth,
            security_context: None,
            tls,
            con: None,
            degraded: true,
            active: false,
            heartbeat: timer_grid::interval_at(now + HB, HB),
            disconnect: timer_grid::interval_at(now + LINGER, LINGER),
            retry_attempts: 0,
            retry_at: None,
            events,
            refused: AHashMap::default(),
            reported_down: Some(Unavailable::Pending),
        };
        // a member added to a cluster that is already publishing has to be
        // brought up to date now; the next heartbeat is half a ttl away
        if connect_now && !member_published_is_empty(&t.published) {
            t.send_heartbeat().await;
        }
        loop {
            let retry_at = t.retry_at;
            select_biased! {
                _ = stop => {
                    // stop heartbeating and let the resolver expire our records
                    info!("write_con {:?} left the cluster", t.resolver_addr);
                    break
                },
                _ = t.disconnect.tick().fuse() => {
                    if t.active {
                        t.active = false;
                    } else if t.con.is_some() {
                        info!("write_con dropping inactive connection");
                        t.con = None;
                    }
                },
                _ = t.heartbeat.tick().fuse() => {
                    if t.active && !t.degraded {
                        t.active = false;
                    } else {
                        t.retry_attempts = 0;
                        t.retry_at = None;
                        t.send_heartbeat().await;
                    }
                },
                _ = async {
                    match retry_at {
                        Some(at) => time::sleep_until(at).await,
                        None => future::pending::<()>().await,
                    }
                }.fuse() => {
                    t.retry_at = None;
                    t.send_heartbeat().await;
                },
                batch = receiver.next().fuse() => match batch {
                    None => break,
                    Some(batch) => {
                        let batch = if lagged.swap(false, AtomicOrdering::AcqRel) {
                            // CR claude for claude: [bug/high] A member that falls behind
                            // republishes what we hold but is never told of the unpublishes
                            // and clears it missed. Its heartbeats then keep the stale paths
                            // listed for good. Test:
                            // a_connection_that_falls_behind_hears_of_unpublishes. Fix
                            // (tried): set pending_clear as well. In 0.32.0. (rv-client-07)
                            t.con = None;
                            t.degraded = true;
                            let mut last = batch;
                            while let Ok(next) = receiver.try_recv() {
                                t.report_batch_reply(last.op_id, Err(()));
                                last = next;
                            }
                            last
                        } else {
                            batch
                        };
                        match t.process_batch(&batch).await {
                            Ok(rx_batch) => {
                                t.retry_attempts = 0;
                                t.retry_at = None;
                                t.report_batch_reply(batch.op_id, Ok(rx_batch));
                            }
                            Err(e) => {
                                t.con = None;
                                t.degraded = true;
                                // removals are already gone from `published`, so
                                // only this connection remembers them
                                for (_, tx) in batch.batch.iter() {
                                    match tx {
                                        ToWrite::Publish(_)
                                        | ToWrite::PublishDefault(_)
                                        | ToWrite::PublishWithFlags(_, _)
                                        | ToWrite::PublishDefaultWithFlags(_, _) => (),
                                        ToWrite::Unpublish(_)
                                        | ToWrite::UnpublishDefault(_) => {
                                            let key = PubKey::from_write(tx).unwrap();
                                            t.pending_unpublish.insert(key, tx.clone());
                                        }
                                        ToWrite::Clear => t.pending_clear = true,
                                        ToWrite::Heartbeat => (),
                                    }
                                }
                                if t.retry_at.is_none() {
                                    if t.pending_clear || !t.pending_unpublish.is_empty()
                                    {
                                        t.retry_at = Some(Instant::now() + RETRY_DELAY);
                                    } else {
                                        t.schedule_retry();
                                    }
                                }
                                t.report_batch_reply(batch.op_id, Err(()));
                                warn!("write batch failed {}", e)
                            }
                        }
                    }
                }
            }
        }
    }
}

struct MemberCon {
    id: ConId,
    auth: Auth,
    published: MemberPublishedHandle,
    tx: mpsc::Sender<ConBatch>,
    lagged: Arc<AtomicBool>,
    _stop: oneshot::Sender<()>,
    unavailable: Option<Unavailable>,
    refused: AHashMap<PubKey, PublishError>,
    in_flight: usize,
    pending_cleanup_since: Option<Instant>,
}

struct TargetGroup {
    id: GroupId,
    target: Target,
    published: Published,
    retry_at: Option<Instant>,
    /// Members that referred paths into this group, paired with the referral prefix.
    referred_by: LPooled<Vec<(SocketAddr, Path)>>,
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
    reply: oneshot::Sender<Result<GPooled<Vec<FromWrite>>>>,
}

struct ClearReq {
    remaining: usize,
    first_err: Option<Error>,
    reply: oneshot::Sender<Result<()>>,
}

enum ReqSlot {
    Send(ReqId, usize),
    Clear(ReqId),
}

#[derive(Clone, PartialEq, Eq)]
enum ProbeKind {
    None,
    Shrink { old_set: MemberSet, remove: MemberSet },
    Grow { old_set: MemberSet },
    Reclaim { from_group: GroupId, prefix: Path },
}

struct ReclaimState {
    from_group: GroupId,
    prefix: Path,
    still_owned: bool,
    accepted_by: LPooled<Vec<SocketAddr>>,
    referred_to: Option<Arc<Referral>>,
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

struct Wave {
    target: Target,
    hops: usize,
    excluded: LPooled<Vec<SocketAddr>>,
    items: LPooled<Vec<WaveItem>>,
    pending_members: LPooled<Vec<(ConId, SocketAddr)>>,
    reclaim: Option<ReclaimState>,
}

struct WriteMgr {
    router: Router,
    default_rx: watch::Receiver<Arc<Referral>>,
    default_ref: Arc<Referral>,
    default_set: MemberSet,
    known_auth: AHashMap<SocketAddr, Auth>,
    desired_auth: DesiredAuth,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    tls: Option<tls::CachedConnector>,
    events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
    con_events_tx: mpsc::UnboundedSender<ConEvent>,
    next_seq: u64,
    next_hop_gen: u64,
    default_group: GroupId,
    stranded_group: GroupId,
    groups: AHashMap<GroupId, TargetGroup>,
    target_to_group: AHashMap<Target, GroupId>,
    desired: AHashMap<PubKey, DesiredMeta>,
    /// Sparse make-before-break index: `addr ∈ migrating[key]` iff `key ∈ members[addr].holding`.
    migrating: AHashMap<PubKey, LPooled<Vec<SocketAddr>>>,
    members: AHashMap<SocketAddr, MemberCon>,
    con_to_member: AHashMap<ConId, SocketAddr>,
    last_reported: AHashMap<Path, PublishErrors>,
    expired_referrals: LPooled<Vec<(Path, MemberSet)>>,
    send_reqs: AHashMap<ReqId, ClientReq>,
    clear_reqs: AHashMap<ReqId, ClearReq>,
    waves: AHashMap<WaveId, Wave>,
    member_ops: AHashMap<WaveId, (ConId, SocketAddr, bool)>,
}

impl WriteMgr {
    fn new(
        default_rx: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        write_addr: SocketAddr,
        priority: PublisherPriority,
        tls: Option<tls::CachedConnector>,
        events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        con_events_tx: mpsc::UnboundedSender<ConEvent>,
    ) -> Self {
        let default_ref = default_rx.borrow().clone();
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
        let mut target_to_group = AHashMap::default();
        groups.insert(
            default_group,
            TargetGroup {
                id: default_group,
                target: Target::Default,
                published: Arc::new(RwLock::new(IndexMap::default())),
                retry_at: None,
                referred_by: LPooled::take(),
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
                referred_by: LPooled::take(),
            },
        );
        target_to_group.insert(Target::Stranded, stranded_group);
        Self {
            router,
            default_rx,
            default_ref,
            default_set,
            known_auth,
            desired_auth,
            secrets,
            write_addr,
            priority,
            tls,
            events,
            con_events_tx,
            next_seq: 0,
            next_hop_gen: 0,
            default_group,
            stranded_group,
            groups,
            target_to_group,
            desired: AHashMap::default(),
            migrating: AHashMap::default(),
            members: AHashMap::default(),
            con_to_member: AHashMap::default(),
            last_reported: AHashMap::default(),
            expired_referrals: LPooled::take(),
            send_reqs: AHashMap::default(),
            clear_reqs: AHashMap::default(),
            waves: AHashMap::default(),
            member_ops: AHashMap::default(),
        }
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
                referred_by: LPooled::take(),
            },
        );
        self.target_to_group.insert(target, gid);
        gid
    }

    fn attach_group_to_member(&self, addr: SocketAddr, published: &Published) {
        if let Some(con) = self.members.get(&addr) {
            let mut mp = con.published.write();
            if !mp.groups.iter().any(|g| Arc::ptr_eq(g, published)) {
                mp.groups.push(published.clone());
            }
        }
    }

    fn detach_group_from_member(&self, addr: SocketAddr, published: &Published) {
        if let Some(con) = self.members.get(&addr) {
            con.published.write().groups.retain(|g| !Arc::ptr_eq(g, published));
        }
    }

    // CR claude for gemini: [bug/medium] A referral with a new auth for a member we
    // already have a connection to is ignored. If the tls name, spn or kind of auth of
    // a child is corrected or changed in its parent's config, the connection goes on
    // failing with the old one, and the publisher reaches the child only once it is
    // restarted. Test: a_child_whose_tls_name_is_corrected_is_published_to. f51efebf
    // and 811bce7b fail it too. Fix (tried): if the member is not in the default
    // cluster and its connection has failed, call replace_member_auth. While it works
    // the old one should stay: the client's config and a referral may name one server
    // differently, and two connections to it would fight. (rv-client-42)
    fn record_referral_auth(&mut self, r: &Referral) {
        for (addr, auth) in r.addrs.iter() {
            if !self.default_set.contains(addr) && !self.members.contains_key(addr) {
                self.known_auth.insert(*addr, auth.clone());
            } else {
                self.known_auth.entry(*addr).or_insert_with(|| auth.clone());
            }
        }
    }

    fn spawn_member_con(
        &mut self,
        addr: SocketAddr,
        auth: Auth,
        published: MemberPublishedHandle,
        connect_now: bool,
    ) {
        let (tx, rx) = mpsc::channel(100);
        let (stop_tx, stop_rx) = oneshot::channel();
        let id = ConId::new();
        let lagged = Arc::new(AtomicBool::new(false));
        let desired_auth = self.desired_auth.clone();
        let secrets = self.secrets.clone();
        let tls = self.tls.clone();
        let write_addr = self.write_addr;
        let priority = self.priority;
        let con_events_tx = self.con_events_tx.clone();
        let published_clone = published.clone();
        let lagged_clone = lagged.clone();
        let auth_clone = auth.clone();
        task::spawn(async move {
            Connection::start(
                id,
                rx,
                lagged_clone,
                connect_now,
                addr,
                auth_clone,
                write_addr,
                priority,
                desired_auth,
                secrets,
                tls,
                published_clone,
                con_events_tx,
                stop_rx,
            )
            .await;
            info!("write task for {:?} exited", addr);
        });
        self.con_to_member.insert(id, addr);
        self.members.insert(
            addr,
            MemberCon {
                id,
                auth,
                published,
                tx,
                lagged,
                _stop: stop_tx,
                unavailable: Some(Unavailable::Pending),
                refused: AHashMap::default(),
                in_flight: 0,
                pending_cleanup_since: None,
            },
        );
    }

    fn ensure_member(&mut self, addr: SocketAddr, connect_now: bool) -> &mut MemberCon {
        if !self.members.contains_key(&addr) {
            let auth = self.known_auth.get(&addr).cloned().unwrap_or(Auth::Anonymous);
            let mut mp = MemberPublished::default();
            for g in self.groups.values() {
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
            self.spawn_member_con(addr, auth, published, connect_now);
        }
        self.members.get_mut(&addr).unwrap()
    }

    fn replace_member_auth(&mut self, addr: SocketAddr, new_auth: Auth) {
        let Some(old) = self.members.remove(&addr) else { return };
        self.con_to_member.remove(&old.id);
        let published = old.published;
        drop(old._stop);
        let connect_now = !member_published_is_empty(&published);
        self.spawn_member_con(addr, new_auth, published, connect_now);
    }

    fn remove_from_holding(&mut self, addr: SocketAddr, key: &PubKey) {
        let in_group =
            self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
        if let Some(con) = self.members.get_mut(&addr) {
            con.published.write().holding.swap_remove(key);
            if !in_group {
                con.refused.remove(key);
            }
        }
        if let Some(holders) = self.migrating.get_mut(key) {
            holders.retain(|a| *a != addr);
            if holders.is_empty() {
                self.migrating.remove(key);
            }
        }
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
            if Some(old_addr) == exclude_from_holding {
                if let Some(con) = self.members.get_mut(&old_addr) {
                    con.refused.remove(key);
                }
                continue;
            }
            if let Some(con) = self.members.get(&old_addr) {
                con.published.write().holding.insert(key.clone(), (seq, msg.clone()));
                let holders =
                    self.migrating.entry(key.clone()).or_insert_with(LPooled::take);
                if !holders.contains(&old_addr) {
                    holders.push(old_addr);
                }
            }
        }
    }

    fn send_events(&mut self, batch: GPooled<Vec<WriteEvent>>) {
        if !batch.is_empty()
            && let Some(events) = &self.events
            && events.unbounded_send(batch).is_err()
        {
            self.events = None
        }
    }

    fn emit_event(&mut self, batch: &mut GPooled<Vec<WriteEvent>>, ev: WriteEvent) {
        if batch.len() >= EVENT_CHUNK {
            let full = mem::replace(batch, WRITE_EVENTS.take());
            self.send_events(full);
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

    fn sync_path_error(&mut self, path: &Path, batch: &mut GPooled<Vec<WriteEvent>>) {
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
            self.emit_event(batch, WriteEvent { path: path.clone(), errors: now });
        }
    }

    fn sync_paths_errors(&mut self, paths: impl IntoIterator<Item = Path>) {
        let mut batch = WRITE_EVENTS.take();
        let mut seen: LPooled<AHashSet<Path>> = LPooled::take();
        for path in paths {
            if seen.insert(path.clone()) {
                self.sync_path_error(&path, &mut batch);
            }
        }
        self.send_events(batch);
    }

    fn sync_member_paths(&mut self, addr: SocketAddr) {
        let mut paths: LPooled<Vec<Path>> = LPooled::take();
        for g in self.groups.values() {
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
            self.sync_paths_errors(paths.drain(..));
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

    fn next_wakeup_instant(&self) -> Option<Instant> {
        let retry = self.groups.values().filter_map(|g| g.retry_at).min();
        let expiry = self.router.next_expiry();
        match (retry, expiry) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn schedule_down_retries_for(&mut self, addr: SocketAddr) {
        let now = Instant::now();
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.groups.values() {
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
                g.retry_at = Some(now + RETRY_DELAY);
            }
        }
    }

    fn on_member_up(&mut self, addr: SocketAddr) {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.groups.values() {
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
                g.retry_at = None;
            }
        }
        if self.migrating.is_empty() {
            return;
        }
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut keys: LPooled<Vec<(PubKey, u64)>> = LPooled::take();
        for (key, meta) in self.desired.iter() {
            if self.migrating.contains_key(key) && gids.contains(&meta.group) {
                if let Some((seq, _)) = self.groups[&meta.group].published.read().get(key)
                {
                    keys.push((key.clone(), *seq));
                }
            }
        }
        for (key, seq) in keys.drain(..) {
            self.release_migrating(&key, seq, &mut extra_unpubs);
        }
        self.unpublish_batch(&mut extra_unpubs);
    }

    fn send_fire_and_forget(
        &mut self,
        addr: SocketAddr,
        items: GPooled<Vec<(u64, ToWrite)>>,
    ) {
        if items.is_empty() {
            return;
        }
        let has_removal = items
            .iter()
            .any(|(_, msg)| PubKey::is_unpublish(msg) || matches!(msg, ToWrite::Clear));
        let Some(con) = self.members.get_mut(&addr) else { return };
        let op_id = WaveId::new();
        let batch = ConBatch {
            op_id: Some(op_id),
            report_referred: true,
            batch: Arc::new(items),
        };
        match con.tx.try_send(batch) {
            Ok(()) => {
                con.in_flight += 1;
                self.member_ops.insert(op_id, (con.id, addr, has_removal));
            }
            Err(e) => {
                if e.is_full() {
                    con.lagged.store(true, AtomicOrdering::Release);
                }
                if has_removal && con.pending_cleanup_since.is_none() {
                    con.pending_cleanup_since = Some(Instant::now());
                }
            }
        }
    }

    fn unpublish_batch(&mut self, unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>) {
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
        for (addr, batch) in by_member.drain() {
            self.send_fire_and_forget(addr, batch);
        }
    }

    fn member_needed_for_grow(&self, now: Instant, addr: SocketAddr) -> bool {
        for (_, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if !set.contains(&addr) {
                continue;
            }
            let matches_cluster = self.groups.values().any(|g| {
                matches!(
                    &g.target,
                    Target::Cluster(old) if !old.contains(&addr) && old.shares_member(&set)
                ) && !g.published.read().is_empty()
            });
            if matches_cluster {
                return true;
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

    fn reap_idle_members(&mut self) {
        self.reap_empty_groups();
        let now = Instant::now();
        let ttl = Duration::from_secs(TTL);
        let mut to_remove: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&addr, con) in self.members.iter() {
            if self.default_set.contains(&addr) || con.in_flight > 0 {
                continue;
            }
            if !member_published_is_empty(&con.published) {
                continue;
            }
            let cleanup_pending = con
                .pending_cleanup_since
                .is_some_and(|since| now.saturating_duration_since(since) < ttl);
            if cleanup_pending {
                continue;
            }
            if con.unavailable.is_some() && self.member_needed_for_grow(now, addr) {
                continue;
            }
            to_remove.push(addr);
        }
        for addr in to_remove.drain(..) {
            if let Some(con) = self.members.remove(&addr) {
                self.con_to_member.remove(&con.id);
            }
        }
        if !self.expired_referrals.is_empty() {
            self.expired_referrals.retain(|(_, exp_set)| {
                self.target_to_group
                    .get(&Target::Cluster(exp_set.clone()))
                    .and_then(|gid| self.groups.get(gid))
                    .is_some_and(|g| !g.published.read().is_empty())
            });
        }
    }

    fn record_expired_gc(&mut self, gc: &[(Path, Arc<Referral>)]) {
        self.router.remove_expired(gc);
        for (exp_path, exp_ref) in gc {
            let exp_set = MemberSet::from_referral(exp_ref);
            let has_entries = self
                .target_to_group
                .get(&Target::Cluster(exp_set.clone()))
                .and_then(|gid| self.groups.get(gid))
                .is_some_and(|g| !g.published.read().is_empty());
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

    fn finish_slot(&mut self, slot: ReqSlot, reply: FromWrite) {
        match slot {
            ReqSlot::Send(req_id, idx) => {
                let done = if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    req.finished.push((idx, reply));
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_send_req(req_id);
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
                    self.complete_clear_req(req_id);
                }
            }
        }
    }

    fn fail_slot(&mut self, slot: ReqSlot, err: Error) {
        match slot {
            ReqSlot::Send(req_id, _) => {
                let done = if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    if req.first_err.is_none() {
                        req.first_err = Some(err);
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_send_req(req_id);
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
                    self.complete_clear_req(req_id);
                }
            }
        }
    }

    fn complete_send_req(&mut self, req_id: ReqId) {
        let Some(mut req) = self.send_reqs.remove(&req_id) else { return };
        if let Some(err) = req.first_err {
            let _ = req.reply.send(Err(err));
            return;
        }
        req.finished.sort_by_key(|(idx, _)| *idx);
        let mut res = RAWFROMWRITEPOOL.take();
        res.extend(req.finished.drain(..).map(|(_, m)| m));
        let _ = req.reply.send(Ok(res));
    }

    fn complete_clear_req(&mut self, req_id: ReqId) {
        let Some(req) = self.clear_reqs.remove(&req_id) else { return };
        match req.first_err {
            Some(err) => {
                let _ = req.reply.send(Err(err));
            }
            None => {
                let _ = req.reply.send(Ok(()));
            }
        }
    }

    fn launch_wave(
        &mut self,
        target: Target,
        hops: usize,
        excluded: LPooled<Vec<SocketAddr>>,
        mut items: LPooled<Vec<WaveItem>>,
        reclaim: Option<ReclaimState>,
    ) {
        if items.is_empty() {
            return;
        }
        let target_members = self.target_members(&target);
        if target_members.is_empty() {
            for mut item in items.drain(..) {
                if let Some(slot) = item.req.take() {
                    self.fail_slot(slot, ResolverError::Unreachable.err());
                }
            }
            return;
        }
        let mut wire = TOWRITEPOOL.take();
        for item in items.iter() {
            wire.push((item.seq, item.msg.clone()));
        }
        let wire = Arc::new(wire);
        let has_removal = items
            .iter()
            .any(|it| PubKey::is_unpublish(&it.msg) || matches!(it.msg, ToWrite::Clear));
        let wave_id = WaveId::new();
        let mut pending_members: LPooled<Vec<(ConId, SocketAddr)>> = LPooled::take();
        for &addr in target_members.iter() {
            // Ensure member exists (no proactive connect_now because we send ConBatch right away).
            self.ensure_member(addr, false);
            let con = self.members.get_mut(&addr).unwrap();
            let batch = ConBatch {
                op_id: Some(wave_id),
                report_referred: false,
                batch: wire.clone(),
            };
            match con.tx.try_send(batch) {
                Ok(()) => {
                    con.in_flight += 1;
                    pending_members.push((con.id, addr));
                }
                Err(e) => {
                    if e.is_full() {
                        con.lagged.store(true, AtomicOrdering::Release);
                    }
                    if has_removal && con.pending_cleanup_since.is_none() {
                        con.pending_cleanup_since = Some(Instant::now());
                    }
                }
            }
        }
        if pending_members.is_empty() {
            for mut item in items.drain(..) {
                if let Some(slot) = item.req.take() {
                    self.fail_slot(slot, ResolverError::Unreachable.err());
                }
            }
        } else {
            self.waves.insert(
                wave_id,
                Wave { target, hops, excluded, items, pending_members, reclaim },
            );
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

    fn has_active_grow_probe(&self, from: &MemberSet, to: &Target) -> bool {
        self.waves.values().any(|w| {
            w.target == *to
                && w.items.iter().any(|it| {
                    matches!(&it.probe, ProbeKind::Grow { old_set } if old_set == from)
                })
        })
    }

    fn has_active_reclaim_probe(&self, from_group: GroupId, prefix: &Path) -> bool {
        self.waves.values().any(|w| {
            w.reclaim
                .as_ref()
                .is_some_and(|rc| rc.from_group == from_group && rc.prefix == *prefix)
        })
    }

    fn router_prefers_other_prefix(
        &self,
        now: Instant,
        path: &Path,
        r_path: &Path,
    ) -> bool {
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        if let Some(found) = self.router.lookup_path(now, path, &mut gc) {
            Path::levels(&found.path) > Path::levels(r_path)
        } else {
            false
        }
    }

    // CR claude for gemini: [bug/medium] What a member referred is kept on the group,
    // and is lost with it. A group is dropped when nothing is published in it for a
    // moment, and replaced when its cluster grows or shrinks, and the new one starts
    // empty; a path sent straight to the child by the cached referral adds nothing
    // either. If the child is then removed but still runs, check_reclaim_on_up asks
    // nothing when the parent restarts, and the parent doesn't list the paths until
    // the referral expires: an hour, as the admin tool sets it, and never if it has no
    // ttl. Tests: a_removed_child_that_was_empty_once_gives_its_paths_back,
    // a_removed_child_that_grew_gives_its_paths_back. f51efebf and 811bce7b fail them
    // too. Fix (tried): keep the prefixes each member has referred in WriteMgr, noted
    // wherever record_referral is called, and on Up ask for each of them in every
    // group. (rv-client-39)
    fn record_referred_by(&mut self, gid: GroupId, referrer: SocketAddr, prefix: &Path) {
        if *prefix == self.default_ref.path || self.group_contains(gid, referrer) {
            return;
        }
        if let Some(g) = self.groups.get_mut(&gid)
            && matches!(g.target, Target::Cluster(_))
            && !g.referred_by.iter().any(|(a, p)| *a == referrer && p == prefix)
        {
            g.referred_by.push((referrer, prefix.clone()));
        }
    }

    fn migrate_group_prefix(
        &mut self,
        from_group: GroupId,
        prefix: &Path,
        to_target: Target,
        respect_router: bool,
    ) {
        if self.target_to_group.get(&to_target) == Some(&from_group) {
            return;
        }
        let now = Instant::now();
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                if Path::is_parent(prefix, &key.path)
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
            self.sync_paths_errors(dirty.drain(..));
        }
        self.launch_wave(to_target, 0, LPooled::take(), items, None);
    }

    fn record_referral(&mut self, from_default: bool, r: &Arc<Referral>) {
        self.record_referral_auth(r);
        let new_set = MemberSet::from_referral(r);
        self.router.add_referral(&self.default_ref.path, from_default, r.clone());
        let new_target = self.target_for_set(new_set.clone());

        if !self.expired_referrals.is_empty() {
            let mut replaced_sets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            self.expired_referrals.retain(|(exp_path, exp_set)| {
                if *exp_path == r.path {
                    if *exp_set != new_set && !exp_set.shares_member(&new_set) {
                        replaced_sets.push((exp_path.clone(), exp_set.clone()));
                    }
                    false
                } else {
                    true
                }
            });
            for (exp_path, exp_set) in replaced_sets.drain(..) {
                if let Some(&exp_gid) =
                    self.target_to_group.get(&Target::Cluster(exp_set))
                {
                    self.migrate_group_prefix(
                        exp_gid,
                        &exp_path,
                        new_target.clone(),
                        false,
                    );
                }
            }
        }

        self.reconcile_cluster_membership(&r.path, &new_set);
    }

    fn reconcile_cluster_membership(&mut self, scope_path: &Path, new_set: &MemberSet) {
        let now = Instant::now();
        // Reconcile existing referred clusters that share members with `new_set`:
        // - Added members (new_set \ old_set): probe them before growing `entry.target`.
        // - Removed members (old_set \ new_set): probe the surviving intersection so
        //   accepted paths drop failed members while split paths follow referrals.
        let mut matching: LPooled<Vec<(GroupId, MemberSet)>> = LPooled::take();
        for g in self.groups.values() {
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
            for &m in new_set.iter() {
                if !old_set.contains(&m) {
                    added_members.push(m);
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
            let added_target = (!added_members.is_empty())
                .then(|| Target::Cluster(MemberSet::from_slice(&added_members)));
            let kept_target = (!removed_members.is_empty())
                .then(|| self.target_for_set(MemberSet::from_slice(&kept_members)));
            let removed_set = (!removed_members.is_empty())
                .then(|| MemberSet::from_slice(&removed_members));

            let send_grow = added_target
                .as_ref()
                .is_some_and(|t| !self.has_active_grow_probe(&old_set, t));
            let send_shrink = kept_target
                .as_ref()
                .is_some_and(|t| !self.has_active_shrink_probe(&old_set, t));
            if !send_grow && !send_shrink {
                continue;
            }

            let mut grow_items: LPooled<Vec<WaveItem>> = LPooled::take();
            let mut shrink_items: LPooled<Vec<WaveItem>> = LPooled::take();
            let mut entries: LPooled<Vec<(PubKey, u64, ToWrite, u64)>> = LPooled::take();
            if let Some(g) = self.groups.get(&gid) {
                for (key, (seq, msg)) in g.published.read().iter() {
                    if Path::is_parent(scope_path, &key.path)
                        && !self.router_prefers_other_prefix(now, &key.path, scope_path)
                        && let Some(meta) = self.desired.get(key)
                    {
                        entries.push((key.clone(), *seq, msg.clone(), meta.hop_gen));
                    }
                }
            }
            for (key, seq, msg, hop_gen) in entries.drain(..) {
                if send_grow {
                    grow_items.push(WaveItem {
                        req: None,
                        seq,
                        msg: msg.clone(),
                        key: Some(key.clone()),
                        hop_gen,
                        settled_for_caller: true,
                        probe: ProbeKind::Grow { old_set: old_set.clone() },
                    });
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
            if let Some(t) = added_target
                && !grow_items.is_empty()
            {
                self.launch_wave(t, 0, LPooled::take(), grow_items, None);
            }
            if let Some(t) = kept_target
                && !shrink_items.is_empty()
            {
                self.launch_wave(t, 0, LPooled::take(), shrink_items, None);
            }
        }
    }

    fn check_grow_on_up(&mut self, up: SocketAddr) {
        let now = Instant::now();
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
        for (scope_path, set) in sets.drain(..) {
            self.reconcile_cluster_membership(&scope_path, &set);
        }
    }

    // CR claude for gemini: [bug/medium] A member that leaves a cluster is dropped
    // only if its connection has already failed (apply_shrink_accept). If it fails
    // later, this looks for who is left in the router, but a referral to `/` from a
    // server outside the default cluster is no longer kept there, so nothing is found.
    // The publisher is then told `resolver unreachable` of paths that are published,
    // until something else is published by way of the same server. New since f51efebf:
    // it comes of the guard in Router::add_referral. Tests:
    // a_member_that_left_a_cluster_above_is_not_an_error, and hammer plan 10403, which
    // fails 23 times in 24. Fix (tried): when reconcile_cluster_membership finds a
    // member left out, keep the set that left it out, and use that here.
    // (rv-client-43)
    fn check_shrink_on_down(&mut self, down: SocketAddr) {
        let now = Instant::now();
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
        for (scope_path, set) in subsets.drain(..) {
            self.reconcile_cluster_membership(&scope_path, &set);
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
        for g in self.groups.values() {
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
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
    ) {
        if prefix == self.default_ref.path
            || self.target_to_group.get(&probe_target) == Some(&from_group)
            || self.has_active_reclaim_probe(from_group, &prefix)
        {
            return;
        }
        let from_set = match self.groups.get(&from_group) {
            Some(g) => self.target_members(&g.target),
            None => return,
        };
        if self.target_members(&probe_target).shares_member(&from_set) {
            return;
        }
        let now = Instant::now();
        let sample = self.groups.get(&from_group).and_then(|g| {
            g.published.read().iter().find_map(|(key, (seq, msg))| {
                if Path::is_parent(&prefix, &key.path)
                    && !self.router_prefers_other_prefix(now, &key.path, &prefix)
                {
                    Some((key.clone(), *seq, msg.clone()))
                } else {
                    None
                }
            })
        });
        let Some((key, seq, msg)) = sample else { return };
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
            still_owned: false,
            accepted_by: LPooled::take(),
            referred_to: None,
        };
        self.launch_wave(probe_target, 0, LPooled::take(), items, Some(reclaim));
    }

    fn check_reclaim_on_up(&mut self, addr: SocketAddr) {
        let now = Instant::now();
        let probe_target = self.probe_target_for_member(now, addr);
        let mut candidates: LPooled<Vec<(GroupId, Path)>> = LPooled::take();
        for g in self.groups.values() {
            if !matches!(g.target, Target::Cluster(_)) || g.published.read().is_empty() {
                continue;
            }
            for (ref_addr, prefix) in g.referred_by.iter() {
                if *ref_addr == addr
                    && !candidates.iter().any(|(gid, p)| *gid == g.id && p == prefix)
                {
                    candidates.push((g.id, prefix.clone()));
                }
            }
        }
        for (gid, prefix) in candidates.drain(..) {
            self.launch_reclaim_probe(gid, prefix, probe_target.clone());
        }
        if self.default_set.contains(&addr) && !self.expired_referrals.is_empty() {
            let mut expired: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            expired.extend(self.expired_referrals.iter().cloned());
            for (exp_path, exp_set) in expired.drain(..) {
                if let Some(&gid) = self.target_to_group.get(&Target::Cluster(exp_set)) {
                    self.launch_reclaim_probe(gid, exp_path, Target::Default);
                }
            }
        }
    }

    fn probe_expired_referrals(&mut self, gc: &[(Path, Arc<Referral>)]) {
        for (exp_path, exp_ref) in gc {
            if *exp_path == self.default_ref.path {
                continue;
            }
            let exp_set = MemberSet::from_referral(exp_ref);
            if exp_set == self.default_set {
                continue;
            }
            if let Some(&gid) = self.target_to_group.get(&Target::Cluster(exp_set)) {
                self.launch_reclaim_probe(gid, exp_path.clone(), Target::Default);
            }
        }
    }

    fn check_expired_referrals_on_accept(
        &mut self,
        accepted_target: &Target,
        path: &Path,
    ) {
        if self.expired_referrals.is_empty() {
            return;
        }
        let now = Instant::now();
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
            if let Some(&exp_gid) = self.target_to_group.get(&Target::Cluster(exp_set)) {
                self.migrate_group_prefix(
                    exp_gid,
                    &exp_path,
                    accepted_target.clone(),
                    true,
                );
            }
        }
    }

    fn handle_default_changed(&mut self) {
        let old_ref = self.default_ref.clone();
        let new_ref = self.default_rx.borrow_and_update().clone();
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
            self.router.remove_path(&old_ref.path);
        }
        self.router.set_default(new_ref);
        for (addr, new_auth) in auth_changed.drain(..) {
            self.replace_member_auth(addr, new_auth);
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
                    self.ensure_member(m, !has_removed);
                }
            }
        }

        self.unpublish_batch(&mut removed_unpubs);

        for m in existing_added.drain(..) {
            let mut batch = TOWRITEPOOL.take();
            for (_, seq, msg, _) in default_entries.iter() {
                batch.push((*seq, msg.clone()));
            }
            self.send_fire_and_forget(m, batch);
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
            self.launch_wave(Target::Default, 0, LPooled::take(), reprobe, None);
        }
        self.reconcile_cluster_membership(&Path::from("/"), &new_set);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..));
        }
        self.reap_idle_members();
    }

    fn handle_con_event(&mut self, ev: ConEvent) {
        match ev {
            ConEvent::BatchReply { id, op_id, res } => {
                self.handle_batch_reply(id, op_id, res);
            }
            ConEvent::Up(id, reconnected) => {
                let Some(addr) = self.con_to_member.get(&id).copied() else { return };
                let was_failed = match self.members.get_mut(&addr) {
                    Some(con) if con.id == id => {
                        let wf = matches!(con.unavailable, Some(Unavailable::Failed(_)));
                        con.unavailable = None;
                        con.pending_cleanup_since = None;
                        wf
                    }
                    _ => return,
                };
                self.on_member_up(addr);
                self.check_grow_on_up(addr);
                if reconnected || was_failed || !self.expired_referrals.is_empty() {
                    self.check_reclaim_on_up(addr);
                }
                self.sync_member_paths(addr);
                self.reap_idle_members();
            }
            ConEvent::Down(id, reason) => {
                let Some(addr) = self.con_to_member.get(&id).copied() else { return };
                if let Some(con) = self.members.get_mut(&addr) {
                    if con.id != id {
                        return;
                    }
                    con.unavailable = Some(Unavailable::Failed(reason));
                }
                self.schedule_down_retries_for(addr);
                self.check_shrink_on_down(addr);
                self.sync_member_paths(addr);
            }
            ConEvent::Outcome(id, mut outcomes) => {
                let Some(addr) = self.con_to_member.get(&id).copied() else { return };
                if self.members.get(&addr).map(|c| c.id) != Some(id) {
                    return;
                }
                let mut dirty: LPooled<Vec<Path>> = LPooled::take();
                for (key, outcome) in outcomes.drain(..) {
                    let holds = self
                        .desired
                        .get(&key)
                        .is_some_and(|m| self.group_contains(m.group, addr))
                        || self.migrating.get(&key).is_some_and(|h| h.contains(&addr));
                    let con = self.members.get_mut(&addr).unwrap();
                    if !holds {
                        con.refused.remove(&key);
                        continue;
                    }
                    match outcome {
                        Some(e) => {
                            con.refused.insert(key.clone(), e);
                        }
                        None => {
                            con.refused.remove(&key);
                        }
                    }
                    dirty.push(key.path);
                }
                if !dirty.is_empty() {
                    self.sync_paths_errors(dirty.drain(..));
                }
            }
            ConEvent::Referred(id, referred) => {
                self.handle_con_referred(id, referred);
            }
        }
    }

    fn handle_con_referred(
        &mut self,
        id: ConId,
        mut referred: GPooled<Vec<(PubKey, u64, Referral)>>,
    ) {
        let Some(addr) = self.con_to_member.get(&id).copied() else { return };
        if self.members.get(&addr).map(|c| c.id) != Some(id) {
            return;
        }
        let from_default = self.default_set.contains(&addr);
        let mut seen_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        let mut hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
        excluded.push(addr);

        for (key, seq, r) in referred.drain(..) {
            if r.addrs.iter().any(|(a, _)| *a == addr) {
                continue;
            }
            let r = match seen_refs.iter().find(|prev| ***prev == r) {
                Some(existing) => existing.clone(),
                None => {
                    let arc = Arc::new(r);
                    self.record_referral(from_default, &arc);
                    seen_refs.push(arc.clone());
                    arc
                }
            };
            self.remove_from_holding(addr, &key);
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
            let filtered = MemberSet::from_referral(&r).without_addrs(&excluded);
            self.next_hop_gen += 1;
            let hop_gen = self.next_hop_gen;
            self.desired.get_mut(&key).unwrap().hop_gen = hop_gen;
            if filtered.is_empty() {
                self.move_desired_to_group(&key, self.stranded_group, None, Some(addr));
                self.release_migrating(&key, seq, &mut extra_unpubs);
                self.groups
                    .get_mut(&self.stranded_group)
                    .unwrap()
                    .retry_at
                    .get_or_insert(Instant::now() + RETRY_DELAY);
            } else {
                let new_target = self.target_for_set(filtered);
                let new_gid = self.ensure_group(new_target.clone());
                self.record_referred_by(new_gid, addr, &r.path);
                self.move_desired_to_group(&key, new_gid, None, Some(addr));
                hops.push((
                    new_target,
                    WaveItem {
                        req: None,
                        seq,
                        msg: cur_msg,
                        key: Some(key),
                        hop_gen,
                        settled_for_caller: true,
                        probe: ProbeKind::None,
                    },
                ));
            }
        }
        self.unpublish_batch(&mut extra_unpubs);
        self.dispatch_referred_hops(hops, 1, &excluded);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..));
        }
        self.reap_idle_members();
    }

    fn dispatch_referred_hops(
        &mut self,
        mut hops: LPooled<Vec<(Target, WaveItem)>>,
        hop_num: usize,
        excluded: &[SocketAddr],
    ) {
        if hops.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        for (target, item) in hops.drain(..) {
            by_target.entry(target).or_insert_with(LPooled::take).push(item);
        }
        for (target, items) in by_target.drain() {
            let mut ex: LPooled<Vec<SocketAddr>> = LPooled::take();
            ex.extend_from_slice(excluded);
            self.launch_wave(target, hop_num, ex, items, None);
        }
    }

    fn handle_wave_err(&mut self, mut wave: Wave) {
        if wave.reclaim.is_some() {
            self.finish_reclaim_wave(wave);
            return;
        }
        let mut check_groups: LPooled<Vec<GroupId>> = LPooled::take();
        for mut item in wave.items.drain(..) {
            if !item.settled_for_caller {
                item.settled_for_caller = true;
                if let Some(slot) = item.req.take() {
                    self.fail_slot(slot, ResolverError::Unreachable.err());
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
        let now = Instant::now();
        for gid in check_groups.drain(..) {
            let should_retry = self.groups.get(&gid).is_some_and(|g| {
                g.retry_at.is_none()
                    && matches!(g.target, Target::Cluster(_))
                    && !g.published.read().is_empty()
                    && self.target_all_failed(&g.target)
            });
            if should_retry {
                self.groups.get_mut(&gid).unwrap().retry_at = Some(now + RETRY_DELAY);
            }
        }
        self.reap_idle_members();
    }

    fn handle_reclaim_reply(
        &mut self,
        member_addr: SocketAddr,
        wave: &mut Wave,
        replies: &mut GPooled<Vec<FromWrite>>,
    ) {
        let Some(reply) = replies.drain(..).next() else { return };
        let from_default = self.default_set.contains(&member_addr);
        let from_group = wave.reclaim.as_ref().unwrap().from_group;
        let from_set =
            self.groups.get(&from_group).map(|g| self.target_members(&g.target));
        match reply {
            FromWrite::Referral(raw) => {
                if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                    return;
                }
                let r = Arc::new(Referral::from(raw));
                self.record_referral(from_default, &r);
                let ref_set = MemberSet::from_referral(&r);
                let rc = wave.reclaim.as_mut().unwrap();
                if from_set.as_ref().is_some_and(|fs| ref_set.shares_member(fs)) {
                    rc.still_owned = true;
                } else if rc.referred_to.is_none() {
                    rc.referred_to = Some(r);
                }
            }
            FromWrite::Published => {
                wave.reclaim.as_mut().unwrap().accepted_by.push(member_addr);
            }
            _ => (),
        }
    }

    // CR claude for gemini: [bug/medium] One path speaks for all under the prefix. If
    // /a was removed and /a/b, which it served, now has a cluster of its own, a path
    // in /a/b is referred there and accepted, and then everything under /a is offered
    // to that cluster but what is in /a/b: respect_router leaves out exactly those.
    // They stay with the old servers for as long as those run, though the parent
    // refers readers to the new ones. Test:
    // a_child_replaced_by_one_below_it_hands_its_paths_on. f51efebf and 811bce7b fail
    // it too. Fix (tried): once a path is accepted elsewhere, forget the referral for
    // the prefix and send each path under it where route_path says. (rv-client-40)
    fn finish_reclaim_wave(&mut self, mut wave: Wave) {
        let Some(mut rc) = wave.reclaim.take() else { return };
        let Some(item) = wave.items.drain(..).next() else { return };
        let sample_key = item.key;
        let still_exists = self
            .groups
            .get(&rc.from_group)
            .is_some_and(|g| !g.published.read().is_empty());

        let unpublish_stray =
            |this: &mut Self, accepted: &mut LPooled<Vec<SocketAddr>>| {
                if let Some(key) = &sample_key {
                    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                        LPooled::take();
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
                    this.unpublish_batch(&mut unpubs);
                }
            };

        if !still_exists || rc.still_owned {
            unpublish_stray(self, &mut rc.accepted_by);
            self.reap_idle_members();
            return;
        }
        if let Some(next_ref) = rc.referred_to.take() {
            unpublish_stray(self, &mut rc.accepted_by);
            if wave.hops + 1 <= MAX_REFERRALS {
                let mut next_excluded = wave.excluded;
                for &m in self.target_members(&wave.target).iter() {
                    if !next_excluded.contains(&m) {
                        next_excluded.push(m);
                    }
                }
                let filtered =
                    MemberSet::from_referral(&next_ref).without_addrs(&next_excluded);
                let from_set = self
                    .groups
                    .get(&rc.from_group)
                    .map(|g| self.target_members(&g.target));
                if !filtered.is_empty()
                    && !from_set.as_ref().is_some_and(|fs| filtered.shares_member(fs))
                {
                    let next_target = self.target_for_set(filtered);
                    if self.target_to_group.get(&next_target) != Some(&rc.from_group) {
                        let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                        items.push(WaveItem {
                            req: None,
                            seq: item.seq,
                            msg: item.msg,
                            key: sample_key,
                            hop_gen: item.hop_gen,
                            settled_for_caller: true,
                            probe: ProbeKind::Reclaim {
                                from_group: rc.from_group,
                                prefix: rc.prefix.clone(),
                            },
                        });
                        let next_rc = ReclaimState {
                            from_group: rc.from_group,
                            prefix: rc.prefix,
                            still_owned: false,
                            accepted_by: LPooled::take(),
                            referred_to: None,
                        };
                        self.launch_wave(
                            next_target,
                            wave.hops + 1,
                            next_excluded,
                            items,
                            Some(next_rc),
                        );
                    }
                }
            }
            self.reap_idle_members();
            return;
        }
        // CR claude for gemini: [bug/low] If the path that was asked about is
        // unpublished before the answer comes, the unpublish goes only to the group
        // that holds the path. Then it is accepted here, the others are moved, and
        // nobody unpublishes it: it stays listed for as long as the publisher runs.
        // The wave waits for every member, so one slow member makes the window long.
        // Test: a_path_unpublished_while_its_parent_is_asked_for_it_is_gone. Fix
        // (tried): call unpublish_stray here too, after the move. (rv-client-41)
        if !rc.accepted_by.is_empty() {
            let overlaps = self.groups.get(&rc.from_group).is_some_and(|g| {
                self.target_members(&wave.target)
                    .shares_member(&self.target_members(&g.target))
            });
            if overlaps {
                unpublish_stray(self, &mut rc.accepted_by);
            } else {
                self.migrate_group_prefix(rc.from_group, &rc.prefix, wave.target, true);
            }
        }
        self.reap_idle_members();
    }

    fn handle_referred_publish(
        &mut self,
        member_addr: SocketAddr,
        wave_hops: usize,
        next_excluded: &[SocketAddr],
        item: &mut WaveItem,
        r: &Arc<Referral>,
        next_hops: &mut LPooled<Vec<(Target, WaveItem)>>,
        dirty_paths: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        let key = item.key.as_ref().unwrap().clone();
        self.remove_from_holding(member_addr, &key);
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
                    self.finish_slot(slot, reply);
                }
            }
            return;
        }
        dirty_paths.push(key.path.clone());
        if matches!(item.probe, ProbeKind::Grow { .. }) {
            return;
        }
        let meta = *self.desired.get(&key).unwrap();
        let same_gen = item.hop_gen == meta.hop_gen;
        let filtered = MemberSet::from_referral(r).without_addrs(next_excluded);
        if same_gen {
            self.next_hop_gen += 1;
            let hop_gen = self.next_hop_gen;
            self.desired.get_mut(&key).unwrap().hop_gen = hop_gen;
            if filtered.is_empty() || wave_hops + 1 > MAX_REFERRALS {
                warn!(
                    "deferring referred publish {} after referral cycle/limit",
                    key.path
                );
                self.move_desired_to_group(
                    &key,
                    self.stranded_group,
                    None,
                    Some(member_addr),
                );
                self.release_migrating(&key, item.seq, extra_unpubs);
                self.groups
                    .get_mut(&self.stranded_group)
                    .unwrap()
                    .retry_at
                    .get_or_insert(Instant::now() + RETRY_DELAY);
                if !item.settled_for_caller {
                    item.settled_for_caller = true;
                    if let Some(slot) = item.req.take() {
                        self.fail_slot(
                            slot,
                            ResolverError::ReferralLimit.err().context(format_compact!(
                                "giving up after {MAX_REFERRALS}"
                            )),
                        );
                    }
                }
            } else {
                let new_target = self.target_for_set(filtered);
                let new_gid = self.ensure_group(new_target.clone());
                self.record_referred_by(new_gid, member_addr, &r.path);
                self.move_desired_to_group(&key, new_gid, None, Some(member_addr));
                let req = if !item.settled_for_caller {
                    item.settled_for_caller = true;
                    item.req.take()
                } else {
                    None
                };
                next_hops.push((
                    new_target,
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
            }
        } else if !item.settled_for_caller {
            item.settled_for_caller = true;
            if let Some(slot) = item.req.take() {
                let cur_target = self.groups[&meta.group].target.clone();
                if cur_target == Target::Stranded || wave_hops + 1 > MAX_REFERRALS {
                    self.fail_slot(slot, ResolverError::ReferralLimit.err());
                } else {
                    let next_target = if filtered.is_empty() {
                        cur_target
                    } else {
                        self.target_for_set(filtered)
                    };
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
    ) {
        let key = item.key.as_ref().unwrap();
        let overtaken = self.desired_seq(key).is_some_and(|s| s > item.seq);
        if item.settled_for_caller {
            return;
        }
        item.settled_for_caller = true;
        if overtaken {
            if let Some(slot) = item.req.take() {
                self.finish_slot(slot, FromWrite::Unpublished);
            }
        } else if wave_hops + 1 > MAX_REFERRALS {
            if let Some(slot) = item.req.take() {
                self.fail_slot(
                    slot,
                    ResolverError::ReferralLimit
                        .err()
                        .context(format_compact!("giving up after {MAX_REFERRALS}")),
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

    fn apply_grow_accept(
        &mut self,
        member_addr: SocketAddr,
        key: &PubKey,
        item: &WaveItem,
        same_gen: bool,
        dirty_paths: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let should_add = same_gen && matches!(cur_target, Target::Cluster(_));
        let already_targeted = self.target_members(&cur_target).contains(&member_addr);
        if should_add || already_targeted {
            if let Target::Cluster(cur_set) = cur_target
                && !cur_set.contains(&member_addr)
            {
                let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                members.extend(cur_set.iter().copied());
                members.push(member_addr);
                let next_target = self.target_for_set(MemberSet::from_slice(&members));
                let next_gid = self.ensure_group(next_target);
                self.move_desired_to_group(key, next_gid, None, None);
            }
            dirty_paths.push(key.path.clone());
        } else {
            extra_unpubs.push((member_addr, key.clone(), item.seq));
        }
    }

    fn apply_shrink_accept(&mut self, key: &PubKey, remove: &MemberSet, same_gen: bool) {
        if !same_gen {
            return;
        }
        let cur_gid = self.desired[key].group;
        let Target::Cluster(cur_set) = &self.groups[&cur_gid].target else { return };
        let mut next_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut dropped_any = false;
        for &m in cur_set.iter() {
            let is_failed = self
                .members
                .get(&m)
                .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
            if remove.contains(&m) && is_failed {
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
            if matches!(item.probe, ProbeKind::Grow { .. }) {
                let still_targeted = self
                    .desired
                    .get(key)
                    .is_some_and(|m| self.group_contains(m.group, member_addr));
                if !still_targeted {
                    extra_unpubs.push((member_addr, key.clone(), item.seq));
                }
            }
            return;
        }
        let same_gen = self.desired[key].hop_gen == item.hop_gen;
        match &item.probe {
            ProbeKind::Grow { .. } => {
                self.apply_grow_accept(
                    member_addr,
                    key,
                    item,
                    same_gen,
                    dirty_paths,
                    extra_unpubs,
                );
            }
            ProbeKind::Shrink { remove, .. } => {
                self.apply_shrink_accept(key, remove, same_gen);
            }
            ProbeKind::None | ProbeKind::Reclaim { .. } => {}
        }
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let target_matches = cur_target == *wave_target
            || (same_gen && self.group_contains(cur_gid, member_addr));
        if target_matches {
            if !self.expired_referrals.is_empty() {
                accepted_paths.push((cur_target, key.path.clone()));
            }
            if let Some(g) = self.groups.get_mut(&cur_gid) {
                g.retry_at = None;
            }
            self.release_migrating(key, item.seq, extra_unpubs);
            dirty_paths.push(key.path.clone());
        }
    }

    fn handle_batch_reply(
        &mut self,
        con_id: ConId,
        wave_id: WaveId,
        res: std::result::Result<GPooled<Vec<FromWrite>>, ()>,
    ) {
        if let Some((expected_id, member_addr, has_removal)) =
            self.member_ops.remove(&wave_id)
        {
            if expected_id == con_id
                && let Some(con) = self.members.get_mut(&member_addr)
                && con.id == con_id
            {
                con.in_flight = con.in_flight.saturating_sub(1);
                if res.is_err() && has_removal && con.pending_cleanup_since.is_none() {
                    con.pending_cleanup_since = Some(Instant::now());
                }
            }
            self.reap_idle_members();
            return;
        }
        let Some(wave) = self.waves.get_mut(&wave_id) else { return };
        let Some(pos) = wave.pending_members.iter().position(|(id, _)| *id == con_id)
        else {
            return;
        };
        let (_, member_addr) = wave.pending_members.swap_remove(pos);
        let wave_has_removal = wave
            .items
            .iter()
            .any(|it| PubKey::is_unpublish(&it.msg) || matches!(it.msg, ToWrite::Clear));
        if let Some(con) = self.members.get_mut(&member_addr)
            && con.id == con_id
        {
            con.in_flight = con.in_flight.saturating_sub(1);
            if res.is_err() && wave_has_removal && con.pending_cleanup_since.is_none() {
                con.pending_cleanup_since = Some(Instant::now());
            }
        }
        let last_member = wave.pending_members.is_empty();

        match res {
            Err(()) => {
                if !last_member {
                    return;
                }
                let wave = self.waves.remove(&wave_id).unwrap();
                self.handle_wave_err(wave);
            }
            Ok(mut replies) => {
                let mut wave = self.waves.remove(&wave_id).unwrap();
                if wave.reclaim.is_some() {
                    self.handle_reclaim_reply(member_addr, &mut wave, &mut replies);
                    if last_member {
                        self.finish_reclaim_wave(wave);
                    } else {
                        self.waves.insert(wave_id, wave);
                    }
                    return;
                }

                let wave_target = wave.target.clone();
                let wave_hops = wave.hops;
                let from_default = self.default_set.contains(&member_addr);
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

                for (item, reply) in wave.items.iter_mut().zip(replies.drain(..)) {
                    match reply {
                        FromWrite::Referral(raw) => {
                            if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                                if last_member && !item.settled_for_caller {
                                    item.settled_for_caller = true;
                                    if let Some(slot) = item.req.take() {
                                        self.fail_slot(
                                            slot,
                                            ResolverError::Unreachable.err(),
                                        );
                                    }
                                }
                                continue;
                            }
                            let r_val = Referral::from(raw);
                            let r = match seen_refs.iter().find(|prev| ***prev == r_val) {
                                Some(existing) => existing.clone(),
                                None => {
                                    let arc = Arc::new(r_val);
                                    self.record_referral(from_default, &arc);
                                    seen_refs.push(arc.clone());
                                    arc
                                }
                            };
                            if PubKey::is_publish(&item.msg) {
                                self.handle_referred_publish(
                                    member_addr,
                                    wave_hops,
                                    &next_excluded,
                                    item,
                                    &r,
                                    &mut next_hops,
                                    &mut dirty_paths,
                                    &mut extra_unpubs,
                                );
                            } else if PubKey::is_unpublish(&item.msg) {
                                self.handle_referred_unpublish(
                                    wave_hops,
                                    item,
                                    &r,
                                    &mut next_hops,
                                );
                            } else if !item.settled_for_caller {
                                item.settled_for_caller = true;
                                if let Some(slot) = item.req.take() {
                                    self.finish_slot(slot, FromWrite::Unpublished);
                                }
                            }
                        }
                        other => {
                            if !item.settled_for_caller {
                                item.settled_for_caller = true;
                                if let Some(slot) = item.req.take() {
                                    self.finish_slot(slot, other.clone());
                                }
                            }
                            if other == FromWrite::Published
                                && PubKey::is_publish(&item.msg)
                            {
                                self.handle_published_reply(
                                    member_addr,
                                    &wave_target,
                                    item,
                                    &mut accepted_paths,
                                    &mut dirty_paths,
                                    &mut extra_unpubs,
                                );
                            }
                        }
                    }
                }

                if !last_member {
                    self.waves.insert(wave_id, wave);
                }
                self.unpublish_batch(&mut extra_unpubs);
                self.dispatch_referred_hops(next_hops, wave_hops + 1, &next_excluded);
                for (target, path) in accepted_paths.drain(..) {
                    self.check_expired_referrals_on_accept(&target, &path);
                }
                if !dirty_paths.is_empty() {
                    self.sync_paths_errors(dirty_paths.drain(..));
                }
                self.reap_idle_members();
            }
        }
    }

    fn clear_all_state(&mut self) {
        self.desired.clear();
        self.migrating.clear();
        self.expired_referrals.clear();
        for g in self.groups.values_mut() {
            g.published.write().clear();
            g.retry_at = None;
            g.referred_by.clear();
        }
        for con in self.members.values_mut() {
            con.published.write().holding.clear();
            con.refused.clear();
        }
    }

    fn handle_clear_cmd(&mut self, reply: oneshot::Sender<Result<()>>) {
        self.next_seq += 1;
        let seq = self.next_seq;
        // Gather every cluster that needs Clear before emptying state.
        let mut targets: LPooled<Vec<Target>> = LPooled::take();
        targets.push(Target::Default);
        let mut covered: LPooled<AHashSet<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            covered.insert(m);
        }
        for g in self.groups.values() {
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
        for &m in self.members.keys() {
            if !covered.contains(&m) {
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
        for path in reported_paths.drain(..) {
            self.emit_event(
                &mut clear_events,
                WriteEvent { path, errors: PublishErrors::default() },
            );
        }
        self.send_events(clear_events);

        let req_id = ReqId::new();
        self.clear_reqs.insert(
            req_id,
            ClearReq { remaining: targets.len(), first_err: None, reply },
        );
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
            self.launch_wave(target, 0, LPooled::take(), items, None);
        }
    }

    fn handle_send_cmd(
        &mut self,
        batch: GPooled<Vec<ToWrite>>,
        reply: oneshot::Sender<Result<GPooled<Vec<FromWrite>>>>,
    ) {
        if batch.is_empty() {
            let _ = reply.send(Ok(RAWFROMWRITEPOOL.take()));
            return;
        }
        let now = Instant::now();
        let req_id = ReqId::new();
        self.send_reqs.insert(
            req_id,
            ClientReq {
                finished: FROMWRITEPOOL.take(),
                remaining: batch.len(),
                first_err: None,
                reply,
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
                self.finish_slot(ReqSlot::Send(req_id, idx), FromWrite::Unpublished);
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
                        self.finish_slot(ReqSlot::Send(req_id, idx), r);
                        continue;
                    }
                    let target = self.route_path(now, &key.path);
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
                    dirty.extend(self.last_reported.keys().cloned());
                    let mut other_members: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in self.members.keys() {
                        if !self.default_set.contains(&m) {
                            other_members.push(m);
                        }
                    }
                    for m in other_members.drain(..) {
                        let mut b = TOWRITEPOOL.take();
                        b.push((seq, ToWrite::Clear));
                        self.send_fire_and_forget(m, b);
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

        self.unpublish_batch(&mut extra_unpubs);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..));
        }
        for (target, items) in by_target.drain() {
            self.launch_wave(target, 0, LPooled::take(), items, None);
        }
    }

    fn handle_wakeup_tick(&mut self) {
        let now = Instant::now();
        let mut expired: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        self.router.take_expired(now, &mut expired);
        if !expired.is_empty() {
            self.record_expired_gc(&expired);
            self.probe_expired_referrals(&expired);
        }

        let mut due_gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.groups.values() {
            if g.retry_at.is_some_and(|at| at <= now) {
                due_gids.push(g.id);
            }
        }
        if due_gids.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        for gid in due_gids.drain(..) {
            let Some(cur_target) = self.groups.get(&gid).map(|g| g.target.clone()) else {
                continue;
            };
            match cur_target {
                Target::Stranded => {
                    self.groups.get_mut(&gid).unwrap().retry_at = None;
                    let mut entries: LPooled<Vec<(PubKey, u64, ToWrite)>> =
                        LPooled::take();
                    for (key, (seq, msg)) in self.groups[&gid].published.read().iter() {
                        entries.push((key.clone(), *seq, msg.clone()));
                    }
                    for (key, seq, msg) in entries.drain(..) {
                        self.next_hop_gen += 1;
                        let hop_gen = self.next_hop_gen;
                        if let Some(meta) = self.desired.get_mut(&key) {
                            meta.hop_gen = hop_gen;
                        }
                        self.move_desired_to_group(&key, self.default_group, None, None);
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
                    let old_target = Target::Cluster(old_set);
                    if !self.target_all_failed(&old_target) {
                        self.groups.get_mut(&gid).unwrap().retry_at = None;
                        continue;
                    }
                    let mut entries: LPooled<Vec<(PubKey, u64, ToWrite)>> =
                        LPooled::take();
                    for (key, (seq, msg)) in self.groups[&gid].published.read().iter() {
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
                    self.groups.get_mut(&gid).unwrap().retry_at =
                        still_has.then_some(now + RETRY_DELAY);
                }
                Target::Default => {
                    self.groups.get_mut(&gid).unwrap().retry_at = None;
                }
            }
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..));
        }
        for (target, items) in by_target.drain() {
            self.launch_wave(target, 0, LPooled::take(), items, None);
        }
    }

    async fn run(
        mut self,
        mut cmd_rx: mpsc::UnboundedReceiver<Command>,
        mut con_events_rx: mpsc::UnboundedReceiver<ConEvent>,
    ) {
        loop {
            let next_wakeup = self.next_wakeup_instant();
            select_biased! {
                () = addrs_changed(&mut self.default_rx).fuse() => {
                    self.handle_default_changed();
                },
                ev = con_events_rx.next().fuse() => match ev {
                    None => break,
                    Some(ev) => self.handle_con_event(ev),
                },
                cmd = cmd_rx.next().fuse() => match cmd {
                    None => break,
                    Some(Command::Send { batch, reply }) => {
                        self.handle_send_cmd(batch, reply);
                    }
                    Some(Command::Clear { reply }) => {
                        self.handle_clear_cmd(reply);
                    }
                },
                _ = async {
                    match next_wakeup {
                        Some(at) => time::sleep_until(at).await,
                        None => future::pending::<()>().await,
                    }
                }.fuse() => {
                    self.handle_wakeup_tick();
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
        let (con_events_tx, con_events_rx) = mpsc::unbounded();
        let mgr = WriteMgr::new(
            default_rx,
            desired_auth,
            secrets.clone(),
            write_addr,
            priority,
            tls,
            Some(events_tx),
            con_events_tx,
        );
        task::spawn(async move {
            mgr.run(cmd_rx, con_events_rx).await;
            info!("write manager exited");
        });
        (Self { tx: cmd_tx, secrets }, events_rx)
    }

    pub(crate) async fn send(
        &self,
        batch: &GPooled<Vec<ToWrite>>,
    ) -> Result<GPooled<Vec<FromWrite>>> {
        let mut owned = super::common::RAWTOWRITEPOOL.take();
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

    struct Harness {
        mgr: WriteMgr,
        default_tx: watch::Sender<Arc<Referral>>,
        con_events_rx: mpsc::UnboundedReceiver<ConEvent>,
        events_rx: mpsc::UnboundedReceiver<GPooled<Vec<WriteEvent>>>,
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

    impl Harness {
        fn new(initial: &[SocketAddr]) -> Self {
            let path = Path::from("/test");
            let (default_tx, default_rx) = watch::channel(referral(initial));
            let (events_tx, events_rx) = mpsc::unbounded();
            let (con_events_tx, con_events_rx) = mpsc::unbounded();
            let mut mgr = WriteMgr::new(
                default_rx,
                DesiredAuth::Anonymous,
                Arc::new(RwLock::new(AHashMap::default())),
                addr(0),
                PublisherPriority::Normal,
                None,
                Some(events_tx),
                con_events_tx,
            );
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            let def_gid = mgr.default_group;
            mgr.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
            mgr.groups
                .get(&def_gid)
                .unwrap()
                .published
                .write()
                .insert(key, (0, ToWrite::Publish(path.clone())));
            for &a in initial {
                mgr.ensure_member(a, true);
            }
            Self { mgr, default_tx, con_events_rx, events_rx, path }
        }

        fn reconcile(&mut self, addrs: &[SocketAddr]) {
            self.default_tx.send_replace(referral(addrs));
            self.mgr.handle_default_changed();
        }

        fn id_of(&self, a: SocketAddr) -> ConId {
            self.mgr.members[&a].id
        }

        fn handle(&mut self, event: ConEvent) {
            self.mgr.handle_con_event(event);
        }

        fn outcome(&self, id: ConId, error: Option<PublishError>) -> ConEvent {
            let mut outcomes = OUTCOMES.take();
            outcomes
                .push((PubKey { path: self.path.clone(), kind: PubKind::Val }, error));
            ConEvent::Outcome(id, outcomes)
        }

        fn errors(&self) -> PublishErrors {
            self.mgr.condition_for_path(&self.path)
        }
    }

    fn addr(member: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], member))
    }

    #[tokio::test]
    async fn settled_states_match_acceptance() {
        for live in 0..=7_usize {
            let addrs: Vec<SocketAddr> = (1..=live as u16).map(addr).collect();
            let mut h = Harness::new(&addrs);
            for mut state in 0..4_usize.pow(live as u32) {
                let mut accepted = false;
                for &a in &addrs {
                    let outcome = state % 4;
                    state /= 4;
                    let con = h.mgr.members.get_mut(&a).unwrap();
                    con.unavailable = if outcome >= 2 {
                        Some(Unavailable::Failed(PublishError::ResolverUnreachable))
                    } else {
                        None
                    };
                    con.refused.clear();
                    if outcome % 2 == 1 {
                        con.refused.insert(
                            PubKey { path: h.path.clone(), kind: PubKind::Val },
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
        let mut h = Harness::new(&[addr(1)]);
        let first = h.id_of(addr(1));
        h.handle(h.outcome(first, Some(PublishError::Denied)));
        h.handle(ConEvent::Up(first, false));
        let refused = h.errors();
        assert!(refused.contains(PublishError::NotPublished));

        h.reconcile(&[addr(1), addr(2)]);
        assert_eq!(h.errors(), refused);
        let added = h.id_of(addr(2));
        h.handle(h.outcome(added, None));
        assert_eq!(h.errors(), refused);
        h.handle(ConEvent::Up(added, false));
        assert_eq!(h.errors(), PublishError::Denied.into());
    }

    #[tokio::test]
    async fn refusing_members_never_report_acceptance_on_recovery() {
        let mut h = Harness::new(&[addr(1), addr(2)]);
        let first = h.id_of(addr(1));
        let second = h.id_of(addr(2));
        h.handle(h.outcome(first, Some(PublishError::Denied)));
        h.handle(ConEvent::Up(first, false));
        for unavailable in
            [Unavailable::Pending, Unavailable::Failed(PublishError::ResolverUnreachable)]
        {
            h.mgr.members.get_mut(&addr(2)).unwrap().unavailable = Some(unavailable);
            assert!(h.errors().contains(PublishError::NotPublished));
            h.handle(h.outcome(second, Some(PublishError::Denied)));
            assert!(h.errors().contains(PublishError::NotPublished));
            h.handle(ConEvent::Up(second, false));
            assert!(h.errors().contains(PublishError::NotPublished));
            assert!(h.errors().contains(PublishError::Denied));
            assert!(!h.errors().contains(PublishError::ResolverUnreachable));
        }
    }

    #[tokio::test]
    async fn retired_connection_events_cannot_affect_its_replacement() {
        let mut h = Harness::new(&[addr(1), addr(2)]);
        let first = h.id_of(addr(1));
        let retired = h.id_of(addr(2));
        h.handle(ConEvent::Up(first, false));
        h.handle(ConEvent::Up(retired, false));
        h.reconcile(&[addr(1)]);
        // Clear in-flight cleanup so member 2 is reaped cleanly in this sync test.
        if let Some(c) = h.mgr.members.get_mut(&addr(2)) {
            c.in_flight = 0;
            c.pending_cleanup_since = None;
        }
        h.mgr.reap_idle_members();
        h.reconcile(&[addr(1), addr(2)]);
        let replacement = h.id_of(addr(2));
        assert_ne!(replacement, retired);
        for event in [
            h.outcome(retired, Some(PublishError::Denied)),
            ConEvent::Down(retired, PublishError::ResolverUnreachable),
            ConEvent::Up(retired, true),
            h.outcome(retired, None),
        ] {
            h.handle(event);
            assert!(h.errors().is_empty());
            assert_eq!(h.mgr.members[&addr(2)].unavailable, Some(Unavailable::Pending));
        }
    }

    #[tokio::test]
    async fn config_auth_change_replaces_connection() {
        let mut h = Harness::new(&[addr(1)]);
        let before = h.id_of(addr(1));
        h.handle(ConEvent::Up(before, false));
        let new_auth = Auth::Tls { name: arcstr::literal!("resolver.example.com") };
        h.default_tx.send_replace(referral_with_auth(&[(addr(1), new_auth.clone())]));
        h.mgr.handle_default_changed();
        let after = h.id_of(addr(1));
        assert_ne!(before, after);
        assert_eq!(h.mgr.members[&addr(1)].auth, new_auth);
        assert_eq!(h.mgr.members[&addr(1)].unavailable, Some(Unavailable::Pending));
        h.handle(ConEvent::Down(before, PublishError::ResolverUnreachable));
        assert_eq!(h.mgr.members[&addr(1)].unavailable, Some(Unavailable::Pending));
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
                let mut h = Harness::new(&[listener.local_addr()?]);
                let mut con = accept(&listener).await?;
                assert_eq!(
                    con.receive::<ToWrite>().await?,
                    ToWrite::Publish(h.path.clone())
                );
                assert!(h.con_events_rx.try_recv().is_err());
                assert!(h.errors().contains(PublishError::NotPublished));
                con.send_one(&reply).await?;
                loop {
                    let event = h.con_events_rx.next().await.unwrap();
                    let up = matches!(event, ConEvent::Up(_, _));
                    h.handle(event);
                    if up {
                        break;
                    }
                    assert!(h.errors().contains(PublishError::NotPublished));
                }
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
            let mut h = Harness::new(&[]);
            let second = Path::from("/second");
            let def_gid = h.mgr.default_group;
            let second_key = PubKey { path: second.clone(), kind: PubKind::Val };
            h.mgr
                .desired
                .insert(second_key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
            h.mgr
                .groups
                .get(&def_gid)
                .unwrap()
                .published
                .write()
                .insert(second_key, (1, ToWrite::Publish(second)));
            h.reconcile(&[a]);
            let mut con = accept(&listener).await?;
            let ToWrite::Publish(denied) = con.receive().await? else {
                bail!("expected a publish")
            };
            let _: ToWrite = con.receive().await?;
            con.send_one(&FromWrite::Denied).await?;
            drop(con);
            let event = h.con_events_rx.next().await.unwrap();
            assert!(matches!(event, ConEvent::Outcome(_, _)));
            h.handle(event);
            let errors = h.mgr.condition_for_path(&denied);
            assert!(errors.contains(PublishError::Denied));
            assert!(errors.contains(PublishError::NotPublished));
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn val_and_default_errors_are_tracked_separately() {
        let mut h = Harness::new(&[addr(1)]);
        let val_key = PubKey { path: h.path.clone(), kind: PubKind::Val };
        let def_key = PubKey { path: h.path.clone(), kind: PubKind::Default };
        let def_gid = h.mgr.default_group;
        h.mgr.desired.insert(def_key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        h.mgr
            .groups
            .get(&def_gid)
            .unwrap()
            .published
            .write()
            .insert(def_key.clone(), (1, ToWrite::PublishDefault(h.path.clone())));
        let id = h.id_of(addr(1));
        h.handle(ConEvent::Up(id, false));
        h.handle(h.outcome(id, Some(PublishError::Denied)));
        assert!(h.errors().contains(PublishError::Denied));
        assert!(h.errors().contains(PublishError::NotPublished));
        // Drain initial event
        while h.events_rx.try_recv().is_ok() {}

        h.mgr.desired.remove(&val_key);
        h.mgr.groups[&def_gid].published.write().swap_remove(&val_key);
        h.mgr.members.get_mut(&addr(1)).unwrap().refused.remove(&val_key);
        h.mgr.sync_paths_errors([h.path.clone()]);
        assert!(h.mgr.groups[&def_gid].published.read().contains_key(&def_key));
        assert!(h.errors().is_empty());
        let batch = h.events_rx.try_recv().expect("clearing val error emits event");
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].path, h.path);
        assert!(batch[0].errors.is_empty());
    }
}
