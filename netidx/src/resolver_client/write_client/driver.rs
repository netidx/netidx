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
use parking_lot::{Mutex, RwLock};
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

macro_rules! wt_con {
    ($loc:expr, $con:expr, $e:expr) => {{
        match wt!($loc, $e) {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => {
                $con.abort();
                return Err(e.into());
            }
            Err(e) => {
                $con.abort();
                return Err(e.into());
            }
        }
    }};
}

/// Chunk size for republish and send batches so huge batches never deadlock
/// full-duplex TCP buffers while still amortizing round-trips.
const WIRE_CHUNK: usize = 8192;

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
                    wt_con!(
                        "write local reuse",
                        con,
                        con.send_one(&hello(AuthWrite::Reuse))
                    );
                    wt_con!("auth challenge", con, auth_challenge(&mut con, secret));
                    let r = wt_con!(
                        "recv local hello",
                        con,
                        con.receive::<ServerHelloWrite>()
                    );
                    (con, r, false)
                }
                None => {
                    debug!("starting a new local auth session");
                    let tok = wt!("get local token", AuthClient::token(&*path))??;
                    wt_con!(
                        "send local hello",
                        con,
                        con.send_one(&hello(AuthWrite::Local))
                    );
                    wt_con!("send local token", con, con.send_one(&tok));
                    let r = wt_con!(
                        "recv local hello",
                        con,
                        con.receive::<ServerHelloWrite>()
                    );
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
                    wt_con!("krb5 auth challenge", con, auth_challenge(&mut con, secret));
                    let r: ServerHelloWrite =
                        wt_con!("recv krb5 hello", con, con.receive());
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
                    let r: ServerHelloWrite =
                        wt_con!("recv krb5 hello", con, con.receive());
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
                    let tls = wt!("tls handshake reuse", ctx.connect(name, con))?
                        .map_err(|e| PublishError::TlsError.err(e))?;
                    let mut con = Channel::new::<
                        ClientCtx,
                        tokio_rustls::client::TlsStream<TcpStream>,
                    >(None, tls);
                    wt_con!("tls auth challenge", con, auth_challenge(&mut con, secret));
                    let r: ServerHelloWrite =
                        wt_con!("recv tls hello", con, con.receive());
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
                    let tls = wt!("tls handshake", ctx.connect(name, con))?
                        .map_err(|e| PublishError::TlsError.err(e))?;
                    let mut con = Channel::new::<
                        ClientCtx,
                        tokio_rustls::client::TlsStream<TcpStream>,
                    >(None, tls);
                    let r: ServerHelloWrite =
                        wt_con!("recv tls hello", con, con.receive());
                    (con, r, true)
                }
            }
        }
    };
    debug!("write_con resolver hello {:?}", r);
    if let Some(refused) = r.refused {
        let e = PublishError::from(refused);
        warn!("resolver {:?} refused this publisher: {e}", resolver_addr);
        con.abort();
        return Err(Error::from(e));
    }
    if ownership_check {
        let secret: Secret = wt_con!("recv secret", con, con.receive());
        {
            let mut secrets = secrets.write();
            secrets.insert(resolver_addr, secret.0);
            secrets.insert(r.resolver_id, secret.0);
        }
        wt_con!(
            "send ready for ownership check",
            con,
            con.send_one(&ReadyForOwnershipCheck)
        );
    }
    Ok((con, r))
}

pub(super) async fn run_republish(
    con: &mut Channel,
    resolver_addr: SocketAddr,
    prefix: &[ToWrite],
    entries: &[(PubKey, u64, ToWrite)],
) -> std::result::Result<
    (GPooled<Vec<FromWrite>>, GPooled<Vec<(PubKey, u64, FromWrite)>>, bool),
    (Error, GPooled<Vec<FromWrite>>, GPooled<Vec<(PubKey, u64, FromWrite)>>, bool),
> {
    // XCR claude for claude: [bug/high] Nothing here has a timeout, nor do the two tls
    // connects in connect() or the send in send_heartbeat. A resolver that accepts
    // and then goes quiet holds this connection for good, and if it is the only
    // member flushed() never returns. Test:
    // a_resolver_that_stops_answering_is_given_up_on. Fix (tried for republish): a
    // timeout that grows with the number of paths. In 0.32.0. (rv-client-09)
    // 2026-12-28 gemini: Eric approved (2026-12-28): wrap the two TLS handshakes and
    // heartbeat send in HELLO_TO (15s), and in run_republish use progress timeouts
    // (resetting HELLO_TO per 1 MiB chunk flushed and per reply batch received,
    // rather than one whole-republish deadline) so huge republishes making progress
    // never time out while a quiet resolver times out in 15s (aborting the channel on
    // timeout).
    // 2026-12-28 gemini: Wrapped both TLS handshakes in connect_channel with HELLO_TO
    // (15s), bounded run_republish and run_send (including ToWrite::Heartbeat
    // flushes) with chunked Channel::flush_progress_timeout(HELLO_TO) and per-batch
    // HELLO_TO reply timeouts, aborted the channel on timeout/error/stop across
    // write_client/driver.rs and read_client.rs, and kept ResolverWrite alive across
    // retries in a_resolver_that_stops_answering_is_given_up_on. Regression tests:
    // test::republish::a_resolver_that_stops_answering_is_given_up_on,
    // resolver_client::write_client::driver::tests::run_republish_progress_timeout_allows_slow_multi_batch_republish,
    // resolver_client::write_client::driver::tests::run_republish_times_out_and_aborts_on_silent_resolver,
    // resolver_client::write_client::driver::tests::run_send_times_out_and_aborts_on_stalled_peer.
    run_republish_with_timeout(con, resolver_addr, prefix, entries, HELLO_TO).await
}

async fn run_republish_with_timeout(
    con: &mut Channel,
    resolver_addr: SocketAddr,
    prefix: &[ToWrite],
    entries: &[(PubKey, u64, ToWrite)],
    timeout: Duration,
) -> std::result::Result<
    (GPooled<Vec<FromWrite>>, GPooled<Vec<(PubKey, u64, FromWrite)>>, bool),
    (Error, GPooled<Vec<FromWrite>>, GPooled<Vec<(PubKey, u64, FromWrite)>>, bool),
> {
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    let mut replies = REPUBLISH_REPLIES.take();
    let total = prefix.len() + entries.len();
    if total == 0 {
        info!("connected to resolver {:?} for write", resolver_addr);
        return Ok((prefix_replies, replies, false));
    }
    info!("write_con republishing: {} to {:?}", total, resolver_addr);
    let mut accepted = false;
    let mut sent = 0usize;
    let mut received = 0usize;
    while sent < total {
        let chunk_end = (sent + WIRE_CHUNK).min(total);
        for idx in sent..chunk_end {
            let msg = if idx < prefix.len() {
                &prefix[idx]
            } else {
                &entries[idx - prefix.len()].2
            };
            if let Err(e) = con.queue_send(msg) {
                con.abort();
                return Err((e, prefix_replies, replies, accepted));
            }
        }
        if let Err(e) = con.flush_progress_timeout(timeout).await {
            con.abort();
            return Err((e, prefix_replies, replies, accepted));
        }
        let mut overflow = false;
        while received < chunk_end {
            let res = time::timeout(
                timeout,
                con.receive_batch_fn(|r: FromWrite| {
                    if received < prefix.len() {
                        prefix_replies.push(r);
                        received += 1;
                    } else if received < chunk_end {
                        let (key, seq, _) = &entries[received - prefix.len()];
                        match r {
                            FromWrite::Published => accepted = true,
                            r => replies.push((key.clone(), *seq, r)),
                        }
                        received += 1;
                    } else {
                        overflow = true;
                    }
                }),
            )
            .await;
            match res {
                Ok(Ok(())) => {
                    if overflow {
                        con.abort();
                        return Err((
                            anyhow!("unexpected extra replies during republish"),
                            prefix_replies,
                            replies,
                            accepted,
                        ));
                    }
                }
                Ok(Err(e)) => {
                    con.abort();
                    return Err((e, prefix_replies, replies, accepted));
                }
                Err(_) => {
                    warn!(
                        "timeout while receiving republish replies from {resolver_addr:?}"
                    );
                    con.abort();
                    return Err((
                        anyhow!("republish timed out"),
                        prefix_replies,
                        replies,
                        accepted,
                    ));
                }
            }
        }
        sent = chunk_end;
    }
    Ok((prefix_replies, replies, accepted))
}

async fn run_send(
    con: &mut Channel,
    batch: &[(u64, ToWrite)],
) -> Result<GPooled<Vec<FromWrite>>> {
    run_send_with_timeout(con, batch, HELLO_TO).await
}

async fn run_send_with_timeout(
    con: &mut Channel,
    batch: &[(u64, ToWrite)],
    timeout: Duration,
) -> Result<GPooled<Vec<FromWrite>>> {
    let mut rx_batch = RAWFROMWRITEPOOL.take();
    for chunk in batch.chunks(WIRE_CHUNK) {
        let mut chunk_expected = 0usize;
        for (_, m) in chunk.iter() {
            if let Err(e) = con.queue_send(m) {
                con.abort();
                return Err(e);
            }
            if !matches!(m, ToWrite::Heartbeat) {
                chunk_expected += 1;
            }
        }
        if let Err(e) = con.flush_progress_timeout(timeout).await {
            con.abort();
            return Err(e);
        }
        let target_len = rx_batch.len() + chunk_expected;
        while rx_batch.len() < target_len {
            match time::timeout(timeout, con.receive_batch(&mut *rx_batch)).await {
                Ok(Ok(())) => (),
                Ok(Err(e)) => {
                    con.abort();
                    return Err(e);
                }
                Err(_) => {
                    con.abort();
                    bail!("write batch timed out");
                }
            }
        }
        if rx_batch.len() > target_len {
            con.abort();
            bail!("unexpected extra replies during write batch");
        }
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
                Some(ConCmd::Republish { op, prefix, entries }) => {
                    let res = {
                        let fut =
                            run_republish(&mut channel, addr, &prefix, &entries).fuse();
                        futures::pin_mut!(fut);
                        select_biased! {
                            _ = stop => None,
                            res = fut => Some(res),
                        }
                    };
                    let Some(res) = res else {
                        info!("write_con {:?} closed during republish", addr);
                        channel.abort();
                        break;
                    };
                    match res {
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
                Some(ConCmd::Send { op, batch }) => {
                    let res = {
                        let fut = run_send(&mut channel, &batch).fuse();
                        futures::pin_mut!(fut);
                        select_biased! {
                            _ = stop => None,
                            res = fut => Some(res),
                        }
                    };
                    let Some(res) = res else {
                        info!("write_con {:?} closed during send", addr);
                        channel.abort();
                        break;
                    };
                    match res {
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
                Output::Republish { con, op, prefix, entries } => {
                    if let Some(dc) = self.cons.get(&con) {
                        let _ = dc.tx.unbounded_send(ConCmd::Republish {
                            op,
                            prefix,
                            entries,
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
    use std::net::{IpAddr, Ipv4Addr};
    use tokio::io::{self, AsyncReadExt};

    fn test_addr() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9999)
    }

    #[tokio::test]
    async fn run_republish_progress_timeout_allows_slow_multi_batch_republish() {
        let timeout = Duration::from_millis(200);

        // Case 1: Slow multi-batch replies exceed single timeout in total, but each
        // batch arrives within `timeout`, resetting the progress timer.
        {
            let (client_io, server_io) = io::duplex(64 * 1024);
            let mut client = Channel::new::<ClientCtx, _>(None, client_io);
            let mut server = Channel::new::<ClientCtx, _>(None, server_io);
            let prefix = vec![ToWrite::Clear];
            let entries: Vec<(PubKey, u64, ToWrite)> = (0..60u64)
                .map(|i| {
                    let path =
                        Path::from(ArcStr::from(format_compact!("/app/p/{i}").as_str()));
                    let key = PubKey { path: path.clone(), kind: PubKind::Val };
                    (key, i + 1, ToWrite::Publish(path))
                })
                .collect();

            let srv = task::spawn(async move {
                let mut got: Vec<ToWrite> = Vec::new();
                while got.len() < 61 {
                    server.receive_batch(&mut got).await.unwrap();
                }
                // Reply in 6 batches spaced 80ms apart (~480ms total > 200ms timeout).
                time::sleep(Duration::from_millis(80)).await;
                server.queue_send(&FromWrite::Unpublished).unwrap();
                for _ in 0..10 {
                    server.queue_send(&FromWrite::Published).unwrap();
                }
                server.flush().await.unwrap();
                for _ in 0..5 {
                    time::sleep(Duration::from_millis(80)).await;
                    for _ in 0..10 {
                        server.queue_send(&FromWrite::Published).unwrap();
                    }
                    server.flush().await.unwrap();
                }
            });

            let (prefix_replies, replies, accepted) = run_republish_with_timeout(
                &mut client,
                test_addr(),
                &prefix,
                &entries,
                timeout,
            )
            .await
            .expect("slow but progressing multi-batch republish must succeed");
            assert_eq!(&*prefix_replies, &[FromWrite::Unpublished]);
            assert!(replies.is_empty());
            assert!(accepted);
            srv.await.unwrap();
        }

        // Case 2: Multi-chunk (> 1 MiB) flush through a tight buffer with a slow reader
        // exceeds `timeout` overall but makes steady progress on every chunk.
        {
            let (client_io, server_io) = io::duplex(16 * 1024);
            let mut client = Channel::new::<ClientCtx, _>(None, client_io);
            let mut server = Channel::new::<ClientCtx, _>(None, server_io);
            let pad = "a".repeat(320);
            let entries: Vec<(PubKey, u64, ToWrite)> = (0..4500u64)
                .map(|i| {
                    let path = Path::from(ArcStr::from(
                        format_compact!("/big/{pad}/{i}").as_str(),
                    ));
                    let key = PubKey { path: path.clone(), kind: PubKind::Val };
                    (key, i + 1, ToWrite::Publish(path))
                })
                .collect();
            let total = entries.len();

            let srv = task::spawn(async move {
                let mut buf: Vec<ToWrite> = Vec::new();
                let mut seen = 0usize;
                while seen < total {
                    time::sleep(Duration::from_millis(80)).await;
                    buf.clear();
                    server.receive_batch(&mut buf).await.unwrap();
                    seen += buf.len();
                }
                for _ in 0..total {
                    server.queue_send(&FromWrite::Published).unwrap();
                }
                server.flush().await.unwrap();
            });

            let (_, replies, accepted) = run_republish_with_timeout(
                &mut client,
                test_addr(),
                &[],
                &entries,
                timeout,
            )
            .await
            .expect("slow but progressing multi-chunk flush must succeed");
            assert!(replies.is_empty());
            assert!(accepted);
            srv.await.unwrap();
        }
    }

    #[tokio::test]
    async fn run_republish_times_out_and_aborts_on_silent_resolver() {
        let timeout = Duration::from_millis(150);
        let (client_io, server_io) = io::duplex(64 * 1024);
        let mut client = Channel::new::<ClientCtx, _>(None, client_io);
        let mut server = Channel::new::<ClientCtx, _>(None, server_io);
        let prefix = vec![ToWrite::Clear];
        let entries: Vec<(PubKey, u64, ToWrite)> = (0..4u64)
            .map(|i| {
                let path =
                    Path::from(ArcStr::from(format_compact!("/silent/{i}").as_str()));
                let key = PubKey { path: path.clone(), kind: PubKind::Val };
                (key, i + 1, ToWrite::Publish(path))
            })
            .collect();

        let srv = task::spawn(async move {
            let mut got: Vec<ToWrite> = Vec::new();
            while got.len() < 5 {
                server.receive_batch(&mut got).await.unwrap();
            }
            // Answer Clear and first publish, then go quiet until client aborts.
            server.queue_send(&FromWrite::Unpublished).unwrap();
            server.queue_send(&FromWrite::Published).unwrap();
            server.flush().await.unwrap();
            // Client must abort the channel immediately on timeout, causing EOF here.
            time::timeout(Duration::from_secs(2), server.receive::<ToWrite>())
                .await
                .expect("client must abort channel promptly on republish timeout")
                .expect_err("peer must see EOF after abort");
        });

        let start = Instant::now();
        let err = run_republish_with_timeout(
            &mut client,
            test_addr(),
            &prefix,
            &entries,
            timeout,
        )
        .await
        .expect_err("silent resolver must time out");
        assert!(start.elapsed() < Duration::from_secs(2));
        let (_e, prefix_replies, replies, accepted) = err;
        assert_eq!(&*prefix_replies, &[FromWrite::Unpublished]);
        assert!(replies.is_empty());
        assert!(accepted);
        drop(client);
        srv.await.unwrap();
    }

    #[tokio::test]
    async fn run_send_times_out_and_aborts_on_stalled_peer() {
        let timeout = Duration::from_millis(150);
        let (client_io, mut server_io) = io::duplex(4 * 1024);
        let mut client = Channel::new::<ClientCtx, _>(None, client_io);
        // Exceed MAX_BATCH * 4 so flush_progress_timeout blocks on the unread 4 KiB pipe.
        let pad = "x".repeat(1024);
        let mut batch: Vec<(u64, ToWrite)> = (0..5000u64)
            .map(|i| {
                let path =
                    Path::from(ArcStr::from(format_compact!("/s/{pad}/{i}").as_str()));
                (i, ToWrite::Publish(path))
            })
            .collect();
        batch.push((5000, ToWrite::Heartbeat));

        let start = Instant::now();
        let res = run_send_with_timeout(&mut client, &batch, timeout).await;
        assert!(res.is_err(), "stalled peer must time out during flush");
        assert!(start.elapsed() < Duration::from_secs(2));
        drop(client);

        // Drain whatever fit in the pipe; because the channel was aborted, EOF must
        // arrive immediately rather than waiting for DRAIN_GRACE.
        let mut sink = Vec::new();
        time::timeout(Duration::from_secs(2), server_io.read_to_end(&mut sink))
            .await
            .expect("aborted channel must close socket immediately")
            .unwrap();
    }
}
