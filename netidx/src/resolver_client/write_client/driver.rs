use super::*;
use crate::{
    channel::{self, Channel, K5CtxWrap},
    config::Config,
    os::local_auth::AuthClient,
    protocol::resolver::{
        AuthChallenge, AuthWrite, ClientHello, ClientHelloWrite, HashMethod,
        ReadyForOwnershipCheck, Secret, ServerHelloWrite,
    },
    resolver_client::common::{DesiredAuth, HELLO_TO, krb5_authentication},
    tls, utils,
};
use cross_krb5::{ClientCtx, K5Ctx};
use futures::{
    channel::{mpsc, oneshot},
    prelude::*,
    select_biased,
};
use parking_lot::Mutex;
use rand::{RngExt, rng};
use tokio::{net::TcpStream, sync::watch, task, time};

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

pub(super) async fn run_republish(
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

pub(super) struct DriverCon {
    pub(super) tx: mpsc::UnboundedSender<ConCmd>,
    _stop: oneshot::Sender<()>,
}

pub(super) struct WriteDriver {
    pub(super) core: Core,
    default_rx: watch::Receiver<Arc<Referral>>,
    desired_auth: DesiredAuth,
    secrets: Arc<RwLock<AHashMap<SocketAddr, u128>>>,
    krb5_ctxs: Arc<Mutex<AHashMap<SocketAddr, K5CtxWrap<ClientCtx>>>>,
    write_addr: SocketAddr,
    priority: PublisherPriority,
    tls: Option<tls::CachedConnector>,
    events: Option<mpsc::UnboundedSender<GPooled<Vec<WriteEvent>>>>,
    in_tx: mpsc::UnboundedSender<Input>,
    pub(super) cons: AHashMap<ConId, DriverCon>,
    pub(super) send_waiters:
        AHashMap<ReqId, oneshot::Sender<Result<GPooled<Vec<FromWrite>>>>>,
    pub(super) clear_waiters: AHashMap<ReqId, oneshot::Sender<Result<()>>>,
}

impl WriteDriver {
    pub(super) fn new(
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

    pub(super) fn drive_step(&mut self, now: Instant, input: Input) {
        let mut out: LPooled<Vec<Output>> = LPooled::take();
        self.core.step(now, input, &mut out);
        self.apply_outputs(&mut out);
    }

    pub(super) fn apply_outputs(&mut self, out: &mut LPooled<Vec<Output>>) {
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
