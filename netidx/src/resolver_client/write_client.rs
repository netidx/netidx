use super::{
    Rerouter,
    common::{
        DesiredAuth, FROMWRITEPOOL, HELLO_TO, PUBLISHERPOOL, RAWFROMWRITEPOOL, Response,
        ResponseChan, TOWRITEPOOL, addrs_changed, krb5_authentication,
    },
    same_cluster,
};
use crate::{
    channel::{self, Channel, K5CtxWrap},
    os::local_auth::AuthClient,
    path::Path,
    protocol::resolver::{
        Auth, AuthChallenge, AuthWrite, ClientHello, ClientHelloWrite, FromWrite,
        HashMethod, ReadyForOwnershipCheck, Referral, Secret, ServerHelloWrite, ToWrite,
    },
    publisher::{PublishError, PublishErrors},
    resolver_client::{ResolverError, ResolverErrors},
    tls, utils,
};
use ahash::{AHashMap, AHasher};
use anyhow::{Error, Result};
use arcstr::ArcStr;
use cross_krb5::{ClientCtx, K5Ctx};
use futures::{
    channel::{mpsc, oneshot},
    future::select_ok,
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
use std::{
    cmp::max,
    fmt::Debug,
    hash::BuildHasherDefault,
    mem,
    net::SocketAddr,
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{
        broadcast::{self, error::RecvError},
        watch,
    },
    task,
    time::{self, Instant, Interval},
};

const TTL: u64 = 120;

atomic_id!(ConId);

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
}

pub(super) static WRITE_EVENTS: LazyLock<Pool<Vec<WriteEvent>>> =
    LazyLock::new(|| Pool::new(64, EVENT_CHUNK));
static OUTCOMES: LazyLock<Pool<Vec<(PubKey, Option<PublishError>)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));
static REFERRED: LazyLock<Pool<Vec<(PubKey, u64, Referral)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));

struct WriteBatch {
    batch: GPooled<Vec<(usize, (u64, ToWrite))>>,
    hops: usize,
    reply: oneshot::Sender<std::result::Result<Response<FromWrite>, ResolverErrors>>,
}

struct ToCon {
    batch: Arc<GPooled<Vec<(usize, (u64, ToWrite))>>>,
    replies: Mutex<Vec<oneshot::Sender<Response<FromWrite>>>>,
}

/// A change in what the cluster is doing with a path. What is true of every
/// path is expanded here, one event per path.
#[derive(Debug, Clone)]
pub(crate) struct WriteEvent {
    pub(crate) path: Path,
    pub(crate) errors: PublishErrors,
}

/// What one member of the cluster is doing, reported up to `write_mgr`, which
/// is the only place that knows the whole member set.
enum ConEvent {
    /// this member answered for these paths; `None` means it accepted
    Outcome(ConId, GPooled<Vec<(PubKey, Option<PublishError>)>>),
    /// this member referred these publishes to another cluster
    Referred(ConId, GPooled<Vec<(PubKey, u64, Referral)>>),
    /// this member is not usable
    Down(ConId, PublishError),
    /// this member is connected and taking writes
    Up(ConId),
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

/// What every member of this referral's cluster should be holding for us.
/// `write_mgr` is the only writer; connections only read it.
type Published = Arc<RwLock<PublishedMap>>;

struct Connection {
    id: ConId,
    con: Option<Channel>,
    resolver_addr: SocketAddr,
    resolver_auth: Auth,
    write_addr: SocketAddr,
    published: Published,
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
    priority: PublisherPriority,
    events: mpsc::UnboundedSender<ConEvent>,
    /// what this member has refused, so that only changes are reported
    refused: AHashMap<PubKey, PublishError>,
    /// what we last told `write_mgr` about this member. `None` is usable.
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
        referred: &mut GPooled<Vec<(PubKey, u64, Referral)>>,
        key: &PubKey,
        seq: u64,
        reply: &FromWrite,
    ) -> bool {
        if let FromWrite::Referral(r) = reply {
            if self.refused.remove(key).is_some() {
                outcomes.push((key.clone(), None));
            }
            referred.push((key.clone(), seq, Referral::from(r.clone())));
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

    fn report_up(&mut self) {
        if self.reported_down.take().is_some() {
            let _ = self.events.unbounded_send(ConEvent::Up(self.id));
        }
    }

    fn report_down(&mut self, reason: PublishError) {
        if self.reported_down != Some(Unavailable::Failed(reason)) {
            self.reported_down = Some(Unavailable::Failed(reason));
            let _ = self.events.unbounded_send(ConEvent::Down(self.id, reason));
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
        {
            let published = self.published.read();
            for (key, (seq, msg)) in published.iter() {
                con.queue_send(msg)?;
                sent.push((key.clone(), *seq));
            }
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
            if !self.record_publish_reply(&mut outcomes, &mut referred, &key, seq, &r) {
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
        if !r.ttl_expired && !self.degraded {
            info!("connected to resolver {:?} for write", self.resolver_addr);
        } else {
            self.republish(&mut con, r.ttl_expired).await?;
        }
        self.report_up();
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

    async fn send_heartbeat(&mut self) {
        for _ in 0..3 {
            match self.con {
                Some(ref mut c) => match c.send_one(&ToWrite::Heartbeat).await {
                    Ok(()) => break,
                    Err(e) => {
                        info!("write_con heartbeat send error {}", e);
                        self.con = None;
                    }
                },
                None => match self.connect().await {
                    Ok(()) => break,
                    Err(e) => {
                        self.handle_failed_connect(e);
                        let wait = rng().random_range(1..12);
                        time::sleep(Duration::from_secs(wait)).await;
                    }
                },
            }
        }
    }

    async fn process_batch(&mut self, tx: Arc<ToCon>) -> Result<()> {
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
        for (_, (_, m)) in tx.batch.iter() {
            c.queue_send(m)?;
        }
        c.flush_timeout(timeout).await?;
        let mut rx_batch = RAWFROMWRITEPOOL.take();
        while rx_batch.len() < tx.batch.len() {
            time::timeout(timeout, c.receive_batch(&mut *rx_batch)).await??
        }
        let mut outcomes = OUTCOMES.take();
        let mut referred = REFERRED.take();
        for ((_, (seq, tx)), rx) in tx.batch.iter().zip(rx_batch.iter()) {
            match tx {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _) => {
                    let key = PubKey::from_write(tx).unwrap();
                    if self.record_publish_reply(
                        &mut outcomes,
                        &mut referred,
                        &key,
                        *seq,
                        rx,
                    ) {
                        self.degraded = true
                    }
                }
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    let key = PubKey::from_write(tx).unwrap();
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
        self.report_referred(referred);
        let mut result = FROMWRITEPOOL.take();
        // not relevant for writes
        let publishers = PUBLISHERPOOL.take();
        for (i, m) in rx_batch.drain(..).enumerate() {
            result.push((tx.batch[i].0, m))
        }
        if let Some(reply) = tx.replies.lock().pop() {
            let _ = reply.send((publishers, result));
        }
        Ok(())
    }

    async fn start(
        id: ConId,
        mut receiver: broadcast::Receiver<Arc<ToCon>>,
        resolver_addr: SocketAddr,
        resolver_auth: Auth,
        write_addr: SocketAddr,
        priority: PublisherPriority,
        desired_auth: DesiredAuth,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        tls: Option<tls::CachedConnector>,
        published: Published,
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
            events,
            refused: AHashMap::default(),
            reported_down: Some(Unavailable::Pending),
        };
        // a member added to a cluster that is already publishing has to be
        // brought up to date now; the next heartbeat is half a ttl away
        if !t.published.read().is_empty() {
            t.send_heartbeat().await;
        }
        loop {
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
                        t.send_heartbeat().await;
                    }
                },
                batch = receiver.recv().fuse() => match batch {
                    Err(RecvError::Closed) => break,
                    Err(RecvError::Lagged(_)) => {
                        // CR claude for claude: [bug/high] A member that falls behind
                        // republishes what we hold but is never told of the unpublishes
                        // and clears it missed. Its heartbeats then keep the stale paths
                        // listed for good. Test:
                        // a_connection_that_falls_behind_hears_of_unpublishes. Fix
                        // (tried): set pending_clear as well. In 0.32.0. (rv-client-07)
                        t.con = None;
                        t.degraded = true;
                    }
                    Ok(batch) => match t.process_batch(batch.clone()).await {
                        Ok(()) => (),
                        Err(e) => {
                            t.con = None;
                            t.degraded = true;
                            // removals are already gone from `published`, so
                            // only this connection remembers them
                            for (_, (_, tx)) in batch.batch.iter() {
                                match tx {
                                    ToWrite::Publish(_)
                                    | ToWrite::PublishDefault(_)
                                    | ToWrite::PublishWithFlags(_, _)
                                    | ToWrite::PublishDefaultWithFlags(_, _) => (),
                                    ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                                        let key = PubKey::from_write(tx).unwrap();
                                        t.pending_unpublish.insert(key, tx.clone());
                                    }
                                    ToWrite::Clear => t.pending_clear = true,
                                    ToWrite::Heartbeat => (),
                                }
                            }
                            warn!("write batch failed {}", e)
                        },
                    }
                }
            }
        }
    }
}

/// One live write connection. Dropping the stop sender ends the task.
struct Live {
    id: ConId,
    addr: SocketAddr,
    auth: Auth,
    _stop: oneshot::Sender<()>,
}

/// Start a connection to every member of `referral` we don't already have one
/// for, and retire the ones that are no longer in it.
fn reconcile(
    live: &mut LPooled<Vec<Live>>,
    referral: &Referral,
    sender: &broadcast::Sender<Arc<ToCon>>,
    published: &Published,
    desired_auth: &DesiredAuth,
    secrets: &Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    tls: &Option<tls::CachedConnector>,
    con_events: &mpsc::UnboundedSender<ConEvent>,
    agg: &mut Aggregate,
) {
    live.retain(|l| {
        let keep = referral.addrs.iter().any(|(a, auth)| *a == l.addr && *auth == l.auth);
        if !keep {
            agg.member_left(l.id);
        }
        keep
    });
    for (addr, auth) in referral.addrs.iter() {
        if live.iter().any(|l| l.addr == *addr && l.auth == *auth) {
            continue;
        }
        let (stop, stop_rx) = oneshot::channel();
        let id = ConId::new();
        live.push(Live { id, addr: *addr, auth: auth.clone(), _stop: stop });
        let addr = *addr;
        agg.unavailable.insert(id, Unavailable::Pending);
        let auth = auth.clone();
        let desired_auth = desired_auth.clone();
        let secrets = secrets.clone();
        let tls = tls.clone();
        let receiver = sender.subscribe();
        let published = published.clone();
        let con_events = con_events.clone();
        task::spawn(async move {
            Connection::start(
                id,
                receiver,
                addr,
                auth,
                write_addr,
                priority,
                desired_auth,
                secrets,
                tls,
                published,
                con_events,
                stop_rx,
            )
            .await;
            info!("write task for {:?} exited", addr);
        });
    }
}

/// What the cluster is collectively doing with the paths we publish. One
/// member accepting is enough for a path to be in netidx, so nothing here can
/// be decided by a single connection.
struct Aggregate {
    /// members that are not usable, and why. Absent means usable.
    unavailable: AHashMap<ConId, Unavailable>,
    /// paths some member refused, and which members refused them. Empty in
    /// the healthy case.
    refused: AHashMap<PubKey, AHashMap<ConId, PublishError>>,
    /// the global condition as of the last report. When this moves, every
    /// path's condition moves with it.
    last_global: PublishErrors,
    /// the paths this connection asserts, which is what "everything" means
    published: Published,
    events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
}

impl Aggregate {
    /// What refused `key`, plus `NotPublished` if nobody who could have
    /// accepted it did.
    fn refusals(&self, key: &PubKey, live: usize) -> PublishErrors {
        let mut errors = PublishErrors::default();
        let refused = match self.refused.get(key) {
            None => return errors,
            Some(r) => r,
        };
        let mut usable_refusals = 0;
        for (id, e) in refused.iter() {
            errors.insert(*e);
            if !self.unavailable.contains_key(id) {
                usable_refusals += 1
            }
        }
        if usable_refusals >= live.saturating_sub(self.unavailable.len()) {
            errors.insert(PublishError::NotPublished)
        }
        errors
    }

    /// True of every published path: the union of why members are unusable,
    /// plus `NotPublished` if none of them is left.
    fn global(&self, live: usize) -> PublishErrors {
        let mut errors = PublishErrors::default();
        for state in self.unavailable.values() {
            if let Unavailable::Failed(e) = state {
                errors.insert(*e)
            }
        }
        if self.unavailable.len() >= live {
            errors.insert(PublishError::NotPublished)
        }
        errors
    }

    /// Forget a member that has left the cluster, refusals included: only a
    /// current member can be one that could have accepted a path.
    fn member_left(&mut self, id: ConId) {
        self.unavailable.remove(&id);
        self.refused.retain(|_, by| {
            by.remove(&id);
            !by.is_empty()
        });
    }

    /// Everything true of `path` across the kinds currently in `published`:
    /// what refused them, and what is true of everything.
    fn condition_for_path(
        &self,
        published: &PublishedMap,
        path: &Path,
        live: usize,
        global: PublishErrors,
    ) -> PublishErrors {
        let mut errors = PublishErrors::default();
        let mut present = false;
        for kind in [PubKind::Val, PubKind::Default] {
            let key = PubKey { path: path.clone(), kind };
            if published.contains_key(&key) {
                present = true;
                errors.insert(self.refusals(&key, live).0);
            }
        }
        if present {
            errors.insert(global.0);
        }
        errors
    }

    fn send(&mut self, batch: GPooled<Vec<WriteEvent>>) {
        if !batch.is_empty()
            && let Some(events) = &self.events
            && events.unbounded_send(batch).is_err()
        {
            self.events = None
        }
    }

    /// Add to `batch`, sending it on whenever it fills.
    fn emit(&mut self, batch: &mut GPooled<Vec<WriteEvent>>, ev: WriteEvent) {
        if batch.len() >= EVENT_CHUNK {
            let full = mem::replace(batch, WRITE_EVENTS.take());
            self.send(full)
        }
        batch.push(ev)
    }

    /// Remove `key` from `published` and `refused`, recording an update in
    /// `batch` if the reported condition for `key.path` changed.
    fn remove_key_into(
        &mut self,
        published: &mut PublishedMap,
        key: &PubKey,
        live: usize,
        global: PublishErrors,
        batch: &mut GPooled<Vec<WriteEvent>>,
    ) -> Option<(u64, ToWrite)> {
        let before = self.condition_for_path(published, &key.path, live, global);
        let removed = published.swap_remove(key);
        self.refused.remove(key);
        let after = self.condition_for_path(published, &key.path, live, global);
        if after != before {
            self.emit(batch, WriteEvent { path: key.path.clone(), errors: after })
        }
        removed
    }

    fn clear_published_into(
        &mut self,
        published: &mut PublishedMap,
        seq: u64,
        live: usize,
        global: PublishErrors,
        batch: &mut GPooled<Vec<WriteEvent>>,
    ) {
        let mut to_remove: LPooled<Vec<PubKey>> = LPooled::take();
        for (k, (s, _)) in published.iter() {
            if *s < seq {
                to_remove.push(k.clone());
            }
        }
        for key in to_remove.drain(..) {
            self.remove_key_into(published, &key, live, global, batch);
        }
    }

    /// Say what every published path's condition is.
    fn emit_all(&mut self, live: usize, global: PublishErrors) {
        let mut batch = WRITE_EVENTS.take();
        let published = self.published.clone();
        let published = published.read();
        for key in published.keys() {
            if key.kind == PubKind::Default
                && published
                    .contains_key(&PubKey { path: key.path.clone(), kind: PubKind::Val })
            {
                continue;
            }
            let errors = self.condition_for_path(&published, &key.path, live, global);
            self.emit(&mut batch, WriteEvent { path: key.path.clone(), errors })
        }
        if batch.len() > 0 {
            self.send(batch)
        }
    }

    /// The condition of every refused path, to compare `settle` against.
    fn snapshot(&self, live: usize) -> LPooled<Vec<(Path, PublishErrors)>> {
        let global = self.global(live);
        let published = self.published.read();
        let mut out: LPooled<Vec<(Path, PublishErrors)>> = LPooled::take();
        for key in self.refused.keys() {
            if key.kind == PubKind::Default
                && self
                    .refused
                    .contains_key(&PubKey { path: key.path.clone(), kind: PubKind::Val })
            {
                continue;
            }
            out.push((
                key.path.clone(),
                self.condition_for_path(&published, &key.path, live, global),
            ));
        }
        out
    }

    /// Report what changed since `before`, or every path if what changed was
    /// the global condition. Nothing a member does can add a path to
    /// `refused`, so `before` covers everything else that could have moved.
    fn settle(&mut self, before: LPooled<Vec<(Path, PublishErrors)>>, live: usize) {
        let global = self.global(live);
        if global != self.last_global {
            self.last_global = global;
            return self.emit_all(live, global);
        }
        let published = self.published.clone();
        let published = published.read();
        let mut batch = WRITE_EVENTS.take();
        for (path, was) in before.iter() {
            let now = self.condition_for_path(&published, path, live, global);
            if now != *was {
                self.emit(&mut batch, WriteEvent { path: path.clone(), errors: now })
            }
        }
        self.send(batch)
    }

    /// Give paths we have just been asked to publish the condition they are
    /// born into. Nothing else would tell them.
    fn note_published(&mut self, paths: &mut LPooled<Vec<Path>>, live: usize) {
        let global = self.global(live);
        let published = self.published.clone();
        let published = published.read();
        let mut batch = WRITE_EVENTS.take();
        for path in paths.drain(..) {
            let errors = self.condition_for_path(&published, &path, live, global);
            if !errors.is_empty() {
                self.emit(&mut batch, WriteEvent { path, errors })
            }
        }
        self.send(batch)
    }

    fn handle(&mut self, ev: ConEvent, live: &[Live]) {
        let id = match &ev {
            ConEvent::Up(id)
            | ConEvent::Down(id, _)
            | ConEvent::Outcome(id, _)
            | ConEvent::Referred(id, _) => *id,
        };
        if !live.iter().any(|l| l.id == id) {
            return;
        }
        let live = live.len();
        match ev {
            ConEvent::Up(id) => {
                let before = self.snapshot(live);
                self.unavailable.remove(&id);
                self.settle(before, live)
            }
            ConEvent::Down(id, reason) => {
                let before = self.snapshot(live);
                self.unavailable.insert(id, Unavailable::Failed(reason));
                self.settle(before, live)
            }
            ConEvent::Outcome(id, mut outcomes) => {
                let global = self.global(live);
                let mut batch = WRITE_EVENTS.take();
                let published = self.published.clone();
                let published = published.read();
                for (key, outcome) in outcomes.drain(..) {
                    // an unpublished path has no condition, and keeping one
                    // would leave an entry nothing can clear
                    if !published.contains_key(&key) {
                        self.refused.remove(&key);
                        continue;
                    }
                    let before =
                        self.condition_for_path(&published, &key.path, live, global);
                    match outcome {
                        Some(e) => {
                            self.refused
                                .entry(key.clone())
                                .or_insert_with(AHashMap::default)
                                .insert(id, e);
                        }
                        None => {
                            if let Some(r) = self.refused.get_mut(&key) {
                                r.remove(&id);
                                if r.is_empty() {
                                    self.refused.remove(&key);
                                }
                            }
                        }
                    }
                    let after =
                        self.condition_for_path(&published, &key.path, live, global);
                    if after != before {
                        self.emit(
                            &mut batch,
                            WriteEvent { path: key.path, errors: after },
                        )
                    }
                }
                self.send(batch)
            }
            ConEvent::Referred(_, _) => (),
        }
    }
}

fn broadcast_unpublish(
    sender: &broadcast::Sender<Arc<ToCon>>,
    handed_off: &[(PubKey, u64, ToWrite, Referral)],
) {
    let mut unpubs = TOWRITEPOOL.take();
    for (idx, (key, seq, _, _)) in handed_off.iter().enumerate() {
        let msg = match key.kind {
            PubKind::Val => ToWrite::Unpublish(key.path.clone()),
            PubKind::Default => ToWrite::UnpublishDefault(key.path.clone()),
        };
        unpubs.push((idx, (*seq, msg)));
    }
    let _ = sender.send(Arc::new(ToCon {
        batch: Arc::new(unpubs),
        replies: Mutex::new(Vec::new()),
    }));
}

async fn write_mgr(
    mut receiver: mpsc::UnboundedReceiver<WriteBatch>,
    mut resolver: watch::Receiver<Arc<Referral>>,
    desired_auth: DesiredAuth,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    tls: Option<tls::CachedConnector>,
    events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
    published: Published,
    rerouter: Option<Rerouter>,
) -> Result<()> {
    let (sender, _) = broadcast::channel(100);
    let (con_events, mut con_events_rx) = mpsc::unbounded();
    let mut agg = Aggregate {
        unavailable: AHashMap::default(),
        refused: AHashMap::default(),
        last_global: PublishErrors::default(),
        published: published.clone(),
        events,
    };
    let mut live: LPooled<Vec<Live>> = LPooled::take();
    let reconcile_now =
        |live: &mut LPooled<Vec<Live>>, agg: &mut Aggregate, referral: &Referral| {
            reconcile(
                live,
                referral,
                &sender,
                &published,
                &desired_auth,
                &secrets,
                write_addr,
                priority,
                &tls,
                &con_events,
                agg,
            )
        };
    let referral = resolver.borrow_and_update().clone();
    reconcile_now(&mut live, &mut agg, &referral);
    loop {
        let WriteBatch { batch, hops, reply } = select_biased! {
            () = addrs_changed(&mut resolver).fuse() => {
                let referral = resolver.borrow_and_update().clone();
                let before = agg.snapshot(live.len());
                reconcile_now(&mut live, &mut agg, &referral);
                agg.settle(before, live.len());
                continue
            },
            ev = con_events_rx.next().fuse() => match ev {
                None => break,
                Some(ConEvent::Referred(id, mut referred)) => {
                    if !live.iter().any(|l| l.id == id) {
                        continue;
                    }
                    let source = resolver.borrow().clone();
                    let mut to_reroute: LPooled<Vec<(PubKey, u64, ToWrite, Referral)>> =
                        LPooled::take();
                    let mut clear_events = WRITE_EVENTS.take();
                    {
                        let mut published = published.write();
                        let global = agg.last_global;
                        for (key, seq, r) in referred.drain(..) {
                            if same_cluster(&r, &source) {
                                continue;
                            }
                            if published.get(&key).is_some_and(|(s, _)| *s == seq) {
                                if let Some((_, msg)) = agg.remove_key_into(
                                    &mut published,
                                    &key,
                                    live.len(),
                                    global,
                                    &mut clear_events,
                                ) {
                                    to_reroute.push((key, seq, msg, r));
                                }
                            }
                        }
                    }
                    agg.send(clear_events);
                    if !to_reroute.is_empty() {
                        if live.len() > 1 {
                            broadcast_unpublish(&sender, &to_reroute);
                        }
                        if let Some(rerouter) = &rerouter {
                            rerouter.reroute(&source, &mut to_reroute, 1);
                        }
                    }
                    continue
                }
                Some(ev) => {
                    agg.handle(ev, &live);
                    continue
                }
            },
            batch = receiver.next().fuse() => match batch {
                None => break,
                Some(b) => b,
            },
        };
        // record what the publisher wants before broadcasting it: a
        // connection that misses this batch finds it here when it connects
        let mut fresh: LPooled<Vec<Path>> = LPooled::take();
        let mut clear_events = WRITE_EVENTS.take();
        let note = !agg.last_global.is_empty();
        {
            let mut published = published.write();
            let global = agg.last_global;
            for (_, (seq, m)) in batch.iter() {
                match m {
                    ToWrite::Publish(p)
                    | ToWrite::PublishDefault(p)
                    | ToWrite::PublishWithFlags(p, _)
                    | ToWrite::PublishDefaultWithFlags(p, _) => {
                        let key = PubKey::from_write(m).unwrap();
                        if published.get(&key).map(|(s, _)| *seq >= *s).unwrap_or(true) {
                            published.insert(key, (*seq, m.clone()));
                            if note {
                                fresh.push(p.clone())
                            }
                        }
                    }
                    ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                        let key = PubKey::from_write(m).unwrap();
                        if published.get(&key).is_some_and(|(s, _)| *s < *seq) {
                            agg.remove_key_into(
                                &mut published,
                                &key,
                                live.len(),
                                global,
                                &mut clear_events,
                            );
                        }
                    }
                    ToWrite::Clear => agg.clear_published_into(
                        &mut published,
                        *seq,
                        live.len(),
                        global,
                        &mut clear_events,
                    ),
                    ToWrite::Heartbeat => (),
                }
            }
        }
        agg.send(clear_events);
        agg.note_published(&mut fresh, live.len());
        let mut replies = vec![];
        let mut waiters = vec![];
        for _ in live.iter() {
            let (tx, rx) = oneshot::channel();
            replies.push(tx);
            waiters.push(rx);
        }
        let batch = Arc::new(batch);
        let tx_batch =
            Arc::new(ToCon { batch: batch.clone(), replies: Mutex::new(replies) });
        let _ = sender.send(tx_batch);
        let source = resolver.borrow().clone();
        let mut merged: Option<Response<FromWrite>> = None;
        let mut remaining = waiters;
        let winner = loop {
            match select_ok(remaining).await {
                Err(e) => match merged {
                    Some(rx) => break Ok(rx),
                    None => break Err(e),
                },
                Ok((mut rx_batch, rest)) => {
                    match &mut merged {
                        None => merged = Some(rx_batch),
                        Some(cur) => {
                            for ((_, dst), (_, src)) in
                                cur.1.iter_mut().zip(rx_batch.1.drain(..))
                            {
                                if matches!(
                                    dst,
                                    FromWrite::Referral(r) if same_cluster(r, &source)
                                ) && !matches!(
                                    &src,
                                    FromWrite::Referral(r) if same_cluster(r, &source)
                                ) {
                                    *dst = src;
                                }
                            }
                        }
                    }
                    let has_self_ref =
                        merged.as_ref().unwrap().1.iter().any(|(_, rx)| {
                            matches!(
                                rx,
                                FromWrite::Referral(r) if same_cluster(r, &source)
                            )
                        });
                    if has_self_ref && !rest.is_empty() {
                        remaining = rest;
                        continue;
                    }
                    break Ok(merged.unwrap());
                }
            }
        };
        match winner {
            Err(e) => {
                warn!("write_mgr: write failed on all writers {}", e);
                let _ = reply.send(Err(ResolverError::Unreachable.into()));
            }
            Ok(rx_batch) => {
                let mut to_reroute: LPooled<Vec<(PubKey, u64, ToWrite, Referral)>> =
                    LPooled::take();
                let mut clear_events = WRITE_EVENTS.take();
                {
                    let mut published = published.write();
                    let global = agg.last_global;
                    for ((_, (seq, msg)), (_, rx)) in batch.iter().zip(rx_batch.1.iter())
                    {
                        if let FromWrite::Referral(r) = rx
                            && PubKey::is_publish(msg)
                            && !same_cluster(r, &source)
                        {
                            let key = PubKey::from_write(msg).unwrap();
                            if published.get(&key).is_some_and(|(s, _)| *s == *seq) {
                                agg.remove_key_into(
                                    &mut published,
                                    &key,
                                    live.len(),
                                    global,
                                    &mut clear_events,
                                );
                                to_reroute.push((
                                    key,
                                    *seq,
                                    msg.clone(),
                                    Referral::from(r.clone()),
                                ));
                            }
                        }
                    }
                }
                agg.send(clear_events);
                if !to_reroute.is_empty() && live.len() > 1 {
                    broadcast_unpublish(&sender, &to_reroute);
                }
                if reply.send(Ok(rx_batch)).is_err()
                    && !to_reroute.is_empty()
                    && let Some(rerouter) = &rerouter
                {
                    rerouter.reroute(&source, &mut to_reroute, hops + 1);
                }
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct WriteClient {
    tx: mpsc::UnboundedSender<WriteBatch>,
    published: Published,
}

impl WriteClient {
    pub(crate) fn new(
        resolver: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        write_addr: SocketAddr,
        priority: PublisherPriority,
        secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
        tls: Option<tls::CachedConnector>,
        events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
        rerouter: Option<Rerouter>,
    ) -> Self {
        let (to_tx, to_rx) = mpsc::unbounded();
        let published: Published = Arc::new(RwLock::new(IndexMap::default()));
        task::spawn({
            let published = published.clone();
            async move {
                let r = write_mgr(
                    to_rx,
                    resolver,
                    desired_auth,
                    secrets,
                    write_addr,
                    priority,
                    tls,
                    events,
                    published,
                    rerouter,
                )
                .await;
                info!("write manager exited {:?}", r);
            }
        });
        Self { tx: to_tx, published }
    }

    pub(crate) fn send(
        &mut self,
        batch: GPooled<Vec<(usize, (u64, ToWrite))>>,
    ) -> ResponseChan<FromWrite> {
        self.send_with_hops(batch, 0)
    }

    pub(crate) fn send_with_hops(
        &mut self,
        batch: GPooled<Vec<(usize, (u64, ToWrite))>>,
        hops: usize,
    ) -> ResponseChan<FromWrite> {
        let (tx, rx) = oneshot::channel();
        let _ = self.tx.unbounded_send(WriteBatch { batch, hops, reply: tx });
        rx
    }

    pub(crate) fn has_published(&self, key: &PubKey, before_seq: u64) -> bool {
        self.published.read().get(key).is_some_and(|(s, _)| *s < before_seq)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    struct Cluster {
        agg: Aggregate,
        live: LPooled<Vec<Live>>,
        sender: broadcast::Sender<Arc<ToCon>>,
        con_events: mpsc::UnboundedSender<ConEvent>,
        con_events_rx: mpsc::UnboundedReceiver<ConEvent>,
        path: Path,
    }

    impl Cluster {
        fn new() -> Self {
            let path = Path::from("/test");
            let published: Published = Arc::new(RwLock::new(IndexMap::default()));
            published.write().insert(
                PubKey { path: path.clone(), kind: PubKind::Val },
                (0, ToWrite::Publish(path.clone())),
            );
            let (sender, _) = broadcast::channel(10);
            let (con_events, con_events_rx) = mpsc::unbounded();
            Self {
                agg: Aggregate {
                    unavailable: AHashMap::default(),
                    refused: AHashMap::default(),
                    last_global: PublishErrors::default(),
                    published,
                    events: None,
                },
                live: LPooled::take(),
                sender,
                con_events,
                con_events_rx,
                path,
            }
        }

        fn reconcile(&mut self, addrs: &[SocketAddr]) {
            let before = self.agg.snapshot(self.live.len());
            let referral = Referral {
                path: Path::from("/"),
                ttl: None,
                addrs: GPooled::orphan(
                    addrs.iter().map(|addr| (*addr, Auth::Anonymous)).collect(),
                ),
            };
            let published = self.agg.published.clone();
            reconcile(
                &mut self.live,
                &referral,
                &self.sender,
                &published,
                &DesiredAuth::Anonymous,
                &Arc::new(RwLock::new(AHashMap::default())),
                addr(0),
                PublisherPriority::Normal,
                &None,
                &self.con_events,
                &mut self.agg,
            );
            self.agg.settle(before, self.live.len());
        }

        fn handle(&mut self, event: ConEvent) {
            self.agg.handle(event, &self.live)
        }

        fn outcome(&self, id: ConId, error: Option<PublishError>) -> ConEvent {
            let mut outcomes = OUTCOMES.take();
            outcomes
                .push((PubKey { path: self.path.clone(), kind: PubKind::Val }, error));
            ConEvent::Outcome(id, outcomes)
        }

        fn errors(&self) -> PublishErrors {
            let live = self.live.len();
            let published = self.agg.published.read();
            self.agg.condition_for_path(
                &published,
                &self.path,
                live,
                self.agg.global(live),
            )
        }
    }

    fn addr(member: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], member))
    }

    #[test]
    fn settled_states_match_acceptance() {
        let mut cluster = Cluster::new();
        let ids = [(); 7].map(|_| ConId::new());
        for live in 0..=ids.len() {
            for mut state in 0..4_usize.pow(live as u32) {
                cluster.agg.unavailable.clear();
                cluster.agg.refused.clear();
                let mut accepted = false;
                for id in ids.iter().take(live) {
                    let outcome = state % 4;
                    state /= 4;
                    if outcome >= 2 {
                        cluster.agg.unavailable.insert(
                            *id,
                            Unavailable::Failed(PublishError::ResolverUnreachable),
                        );
                    }
                    if outcome % 2 == 1 {
                        cluster
                            .agg
                            .refused
                            .entry(PubKey {
                                path: cluster.path.clone(),
                                kind: PubKind::Val,
                            })
                            .or_default()
                            .insert(*id, PublishError::Denied);
                    }
                    accepted |= outcome == 0;
                }
                let errors = cluster.agg.condition_for_path(
                    &cluster.agg.published.read(),
                    &cluster.path,
                    live,
                    cluster.agg.global(live),
                );
                assert_eq!(errors.contains(PublishError::NotPublished), !accepted);
            }
        }
    }

    #[tokio::test]
    async fn adding_a_member_waits_for_its_publish_outcome() {
        let mut cluster = Cluster::new();
        cluster.reconcile(&[addr(1)]);
        let first = cluster.live[0].id;
        cluster.handle(cluster.outcome(first, Some(PublishError::Denied)));
        cluster.handle(ConEvent::Up(first));
        let refused = cluster.errors();
        assert!(refused.contains(PublishError::NotPublished));

        cluster.reconcile(&[addr(1), addr(2)]);
        assert_eq!(cluster.errors(), refused);
        let added = cluster.live[1].id;
        cluster.handle(cluster.outcome(added, None));
        assert_eq!(cluster.errors(), refused);
        cluster.handle(ConEvent::Up(added));
        assert_eq!(cluster.errors(), PublishError::Denied.into());
    }

    #[tokio::test]
    async fn refusing_members_never_report_acceptance_on_recovery() {
        let mut cluster = Cluster::new();
        cluster.reconcile(&[addr(1), addr(2)]);
        let first = cluster.live[0].id;
        let second = cluster.live[1].id;
        cluster.handle(cluster.outcome(first, Some(PublishError::Denied)));
        cluster.handle(ConEvent::Up(first));
        for unavailable in
            [Unavailable::Pending, Unavailable::Failed(PublishError::ResolverUnreachable)]
        {
            cluster.agg.unavailable.insert(second, unavailable);
            assert!(cluster.errors().contains(PublishError::NotPublished));
            cluster.handle(cluster.outcome(second, Some(PublishError::Denied)));
            assert!(cluster.errors().contains(PublishError::NotPublished));
            cluster.handle(ConEvent::Up(second));
            assert!(cluster.errors().contains(PublishError::NotPublished));
            assert!(cluster.errors().contains(PublishError::Denied));
            assert!(!cluster.errors().contains(PublishError::ResolverUnreachable));
        }
    }

    #[tokio::test]
    async fn retired_connection_events_cannot_affect_its_replacement() {
        let mut cluster = Cluster::new();
        cluster.reconcile(&[addr(1), addr(2)]);
        let first = cluster.live[0].id;
        let retired = cluster.live[1].id;
        cluster.handle(ConEvent::Up(first));
        cluster.handle(ConEvent::Up(retired));
        cluster.reconcile(&[addr(1)]);
        cluster.reconcile(&[addr(1), addr(2)]);
        let replacement = cluster.live[1].id;
        assert_ne!(replacement, retired);
        for event in [
            cluster.outcome(retired, Some(PublishError::Denied)),
            ConEvent::Down(retired, PublishError::ResolverUnreachable),
            ConEvent::Up(retired),
            cluster.outcome(retired, None),
        ] {
            cluster.handle(event);
            assert!(cluster.errors().is_empty());
            assert_eq!(cluster.agg.unavailable.len(), 1);
            assert_eq!(cluster.agg.unavailable[&replacement], Unavailable::Pending);
        }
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
                let mut cluster = Cluster::new();
                cluster.reconcile(&[listener.local_addr()?]);
                let mut con = accept(&listener).await?;
                assert_eq!(
                    con.receive::<ToWrite>().await?,
                    ToWrite::Publish(cluster.path.clone())
                );
                assert!(cluster.con_events_rx.try_recv().is_err());
                assert!(cluster.errors().contains(PublishError::NotPublished));
                con.send_one(&reply).await?;
                loop {
                    let event = cluster.con_events_rx.next().await.unwrap();
                    let up = matches!(event, ConEvent::Up(_));
                    cluster.handle(event);
                    if up {
                        break;
                    }
                    assert!(cluster.errors().contains(PublishError::NotPublished));
                }
                assert_eq!(
                    cluster.errors().contains(PublishError::NotPublished),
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
            let mut cluster = Cluster::new();
            let second = Path::from("/second");
            cluster.agg.published.write().insert(
                PubKey { path: second.clone(), kind: PubKind::Val },
                (0, ToWrite::Publish(second)),
            );
            cluster.reconcile(&[listener.local_addr()?]);
            let mut con = accept(&listener).await?;
            assert_eq!(
                con.receive::<ToWrite>().await?,
                ToWrite::Publish(cluster.path.clone())
            );
            let _: ToWrite = con.receive().await?;
            con.send_one(&FromWrite::Denied).await?;
            drop(con);
            let event = cluster.con_events_rx.next().await.unwrap();
            assert!(matches!(event, ConEvent::Outcome(_, _)));
            cluster.handle(event);
            assert!(cluster.errors().contains(PublishError::Denied));
            assert!(cluster.errors().contains(PublishError::NotPublished));
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn val_and_default_errors_are_tracked_separately() {
        let mut cluster = Cluster::new();
        let val_key = PubKey { path: cluster.path.clone(), kind: PubKind::Val };
        let def_key = PubKey { path: cluster.path.clone(), kind: PubKind::Default };
        cluster
            .agg
            .published
            .write()
            .insert(def_key.clone(), (1, ToWrite::PublishDefault(cluster.path.clone())));
        cluster.reconcile(&[addr(1)]);
        let id = cluster.live[0].id;
        cluster.handle(ConEvent::Up(id));
        cluster.handle(cluster.outcome(id, Some(PublishError::Denied)));
        assert!(cluster.errors().contains(PublishError::Denied));
        assert!(cluster.errors().contains(PublishError::NotPublished));

        let mut batch = WRITE_EVENTS.take();
        {
            let published_arc = cluster.agg.published.clone();
            let mut published = published_arc.write();
            let global = cluster.agg.last_global;
            cluster.agg.remove_key_into(
                &mut published,
                &val_key,
                cluster.live.len(),
                global,
                &mut batch,
            );
        }
        assert!(cluster.agg.published.read().contains_key(&def_key));
        assert!(cluster.errors().is_empty());
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].path, cluster.path);
        assert!(batch[0].errors.is_empty());
    }
}
