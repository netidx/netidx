use super::common::{
    DesiredAuth, FROMREADPOOL, HELLO_TO, PUBLISHERPOOL, RAWFROMREADPOOL, Response,
    ResponseChan, addrs_changed, krb5_authentication,
};
use super::{ResolverError, ResolverErrors, insert_publisher};
use crate::{
    channel::{self, Channel, K5CtxWrap},
    os::local_auth::AuthClient,
    protocol::resolver::{
        Auth, AuthRead, ClientHello, FromRead, Publisher, Referral, ToRead,
    },
    tls,
    utils::Either,
};
use ahash::AHashSet;
use anyhow::{Context, Error, Result};
use cross_krb5::ClientCtx;
use futures::{
    channel::{mpsc, oneshot},
    prelude::*,
    select_biased,
};
use log::{info, warn};
use poolshark::{global::GPooled, local::LPooled};
use rand::{RngExt, rng, seq::SliceRandom};
use std::{
    cmp::{max, min},
    fmt::Debug,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::watch,
    task,
    time::{self, Instant},
};

/// The budget for a whole request, referrals included. Callers waiting on a
/// request derive their wait from this rather than picking a number.
#[cfg(not(test))]
pub(crate) const MAX_REQUEST: Duration = Duration::from_secs(180);

/// Must stay longer than `HELLO_TO`.
#[cfg(test)]
pub(crate) const MAX_REQUEST: Duration = Duration::from_secs(20);

/// How long to wait before trying the cluster again. Randomized, or a cluster
/// coming back takes every client's retry in the same instant.
fn backoff() -> Duration {
    #[cfg(not(test))]
    const MAX: u64 = 12;
    #[cfg(test)]
    const MAX: u64 = 2;
    Duration::from_secs(rng().random_range(1..MAX))
}

/// Try a step of the hello exchange with `addr`, moving on to the next member
/// if it fails or times out.
macro_rules! cwt {
    ($step:expr, $addr:expr, $errors:expr, $why:expr, $e:expr) => {{
        let step = $step;
        let addr = $addr;
        match time::timeout(HELLO_TO, $e).await {
            Err(_) => {
                warn!("resolver server {addr} timed out during {step}");
                $errors.insert($why);
                continue;
            }
            Ok(Err(e)) => {
                warn!("resolver server {addr} failed during {step}: {e}");
                $errors.insert($why);
                continue;
            }
            Ok(Ok(r)) => r,
        }
    }};
}

/// Connect to any one member of `resolver`, returning which one it turned out
/// to be.
async fn connect(
    bad_addrs: &mut AHashSet<SocketAddr>,
    resolver: &Referral,
    desired_auth: &DesiredAuth,
    tls: &Option<tls::CachedConnector>,
    errors: &mut ResolverErrors,
    deadline: Instant,
) -> Result<(SocketAddr, Channel)> {
    use ResolverError::{KrbError, TlsError, Unreachable};
    let mut addrs = resolver.addrs.clone();
    addrs.as_mut_slice().shuffle(&mut rng());
    let mut n = 0;
    loop {
        let (addr, auth) = &addrs[n % addrs.len()];
        let addr = *addr;
        let tries = n / addrs.len();
        if tries >= 3 {
            bail!("can't connect to any resolver servers");
        }
        if Instant::now() >= deadline {
            bail!("ran out of time to connect to a resolver server");
        }
        if tries == 0 && bad_addrs.contains(&addr) {
            n += 1;
            continue;
        } else {
            bad_addrs.clear()
        }
        if n % addrs.len() == 0 && tries > 0 {
            time::sleep_until(min(deadline, Instant::now() + backoff())).await;
        }
        n += 1;
        let mut con = match time::timeout(HELLO_TO, TcpStream::connect(&addr)).await {
            Ok(Ok(con)) => con,
            Err(_) => {
                warn!(
                    "failed to connect to resolver server {} connection timed out",
                    addr
                );
                errors.insert(Unreachable);
                bad_addrs.insert(addr);
                continue;
            }
            Ok(Err(e)) => {
                warn!("failed to connect to resolver server {} error: {}", addr, e);
                errors.insert(Unreachable);
                bad_addrs.insert(addr);
                continue;
            }
        };
        try_cf!("no delay", con.set_nodelay(true));
        cwt!(
            "send version",
            addr,
            errors,
            Unreachable,
            channel::write_raw(&mut con, &3u64)
        );
        if cwt!(
            "recv version",
            addr,
            errors,
            Unreachable,
            channel::read_raw::<u64, _, 1024>(&mut con)
        ) != 3
        {
            continue;
        }
        let con = match (desired_auth, auth) {
            (DesiredAuth::Anonymous, _) => {
                let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
                cwt!(
                    "hello",
                    addr,
                    errors,
                    Unreachable,
                    con.send_one(&ClientHello::ReadOnly(AuthRead::Anonymous))
                );
                match cwt!("reply", addr, errors, Unreachable, con.receive::<AuthRead>())
                {
                    AuthRead::Anonymous => (),
                    AuthRead::Local | AuthRead::Krb5 | AuthRead::Tls => {
                        bail!("protocol error")
                    }
                }
                con
            }
            (
                DesiredAuth::Krb5 { .. } | DesiredAuth::Local | DesiredAuth::Tls { .. },
                Auth::Anonymous,
            ) => {
                bail!("requested authentication mechanism not supported")
            }
            (
                DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
                Auth::Local { path },
            ) => {
                let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
                let tok = cwt!(
                    "local token",
                    addr,
                    errors,
                    Unreachable,
                    AuthClient::token(&*path)
                );
                cwt!(
                    "hello",
                    addr,
                    errors,
                    Unreachable,
                    con.send_one(&ClientHello::ReadOnly(AuthRead::Local))
                );
                cwt!("token", addr, errors, Unreachable, con.send_one(&tok));
                match cwt!("reply", addr, errors, Unreachable, con.receive::<AuthRead>())
                {
                    AuthRead::Local => (),
                    AuthRead::Krb5 | AuthRead::Anonymous | AuthRead::Tls => {
                        bail!("protocol error")
                    }
                }
                con
            }
            (DesiredAuth::Local, Auth::Krb5 { .. } | Auth::Tls { .. }) => {
                bail!("local auth not supported")
            }
            (DesiredAuth::Krb5 { .. }, Auth::Tls { .. }) => {
                // CR claude for claude: [bug/low] Ends the whole attempt when the first
                // member picked has an auth we cannot use, instead of going on to the
                // next member, so a cluster whose members differ in auth fails at random.
                // The other two auth mismatches here do the same. Read, not tested. Fix:
                // record the error and continue. (rv-client-11)
                bail!("krb5 authentication is not supported")
            }
            (DesiredAuth::Krb5 { upn, .. }, Auth::Krb5 { spn }) => {
                let upn = upn.as_ref().map(|s| s.as_str());
                let hello = ClientHello::ReadOnly(AuthRead::Krb5);
                cwt!(
                    "hello",
                    addr,
                    errors,
                    Unreachable,
                    channel::write_raw(&mut con, &hello)
                );
                let ctx = cwt!(
                    "k5auth",
                    addr,
                    errors,
                    KrbError,
                    krb5_authentication(upn, &*spn, &mut con)
                );
                match cwt!(
                    "reply",
                    addr,
                    errors,
                    KrbError,
                    channel::read_raw::<AuthRead, _, 1024>(&mut con)
                ) {
                    AuthRead::Krb5 => Channel::new(Some(K5CtxWrap::new(ctx)), con),
                    AuthRead::Local | AuthRead::Anonymous | AuthRead::Tls => {
                        bail!("protocol error")
                    }
                }
            }
            (DesiredAuth::Tls { .. }, Auth::Krb5 { .. }) => {
                bail!("tls authentication is not supported")
            }
            (DesiredAuth::Tls { .. }, Auth::Tls { name }) => {
                let tls = tls.as_ref().ok_or_else(|| anyhow!("no tls cache"))?;
                let ctx = match task::spawn_blocking({
                    let tls = tls.clone();
                    let name = name.clone();
                    move || tls.load(&name)
                })
                .await
                .context("joining tls connector load")
                .and_then(|r| r)
                {
                    Ok(ctx) => ctx,
                    Err(e) => {
                        warn!("loading the tls connector for {addr} failed: {e}");
                        errors.insert(TlsError);
                        continue;
                    }
                };
                let hello = ClientHello::ReadOnly(AuthRead::Tls);
                cwt!(
                    "hello",
                    addr,
                    errors,
                    Unreachable,
                    channel::write_raw(&mut con, &hello)
                );
                let name = match rustls_pki_types::ServerName::try_from(&**name) {
                    Ok(n) => n.to_owned(),
                    Err(e) => {
                        warn!("resolver server {addr} has an unusable name: {e}");
                        errors.insert(TlsError);
                        continue;
                    }
                };
                let tls =
                    cwt!("tls handshake", addr, errors, TlsError, ctx.connect(name, con));
                let mut con = Channel::new::<
                    ClientCtx,
                    tokio_rustls::client::TlsStream<TcpStream>,
                >(None, tls);
                match cwt!("reply", addr, errors, TlsError, con.receive::<AuthRead>()) {
                    AuthRead::Tls => con,
                    AuthRead::Local | AuthRead::Anonymous | AuthRead::Krb5 { .. } => {
                        bail!("protocol error")
                    }
                }
            }
        };
        break Ok((addr, con));
    }
}

type Batch = (
    Instant,
    GPooled<Vec<(usize, ToRead)>>,
    oneshot::Sender<std::result::Result<Response<FromRead>, ResolverErrors>>,
);

fn partition_publishers(m: FromRead) -> Either<FromRead, Publisher> {
    match m {
        FromRead::Publisher(p) => Either::Right(p),
        FromRead::Denied
        | FromRead::Error(_)
        | FromRead::GetChangeNr(_)
        | FromRead::List(_)
        | FromRead::ListMatching(_)
        | FromRead::Referral(_)
        | FromRead::Resolved(_)
        | FromRead::Table(_) => Either::Left(m),
    }
}

async fn connection(
    mut receiver: mpsc::UnboundedReceiver<Batch>,
    mut resolver: watch::Receiver<Arc<Referral>>,
    desired_auth: DesiredAuth,
    tls: Option<tls::CachedConnector>,
) {
    let mut con: Option<(SocketAddr, Channel)> = None;
    let mut bad_addrs: LPooled<AHashSet<SocketAddr>> = LPooled::take();
    'main: loop {
        let batch = select_biased! {
            () = addrs_changed(&mut resolver).fuse() => {
                if let Some((addr, _)) = con.as_ref()
                    && !resolver.borrow().addrs.iter().any(|(a, _)| a == addr)
                {
                    info!("read_con {addr} left the cluster, disconnecting");
                    con = None;
                }
                continue 'main;
            },
            batch = receiver.next().fuse() => batch,
        };
        match batch {
            None => break,
            Some((deadline, tx_batch, reply)) => {
                let mut tries: usize = 0;
                let mut errors = ResolverErrors::default();
                let answer = 'batch: loop {
                    if tries > 3 || Instant::now() >= deadline {
                        if errors.is_empty() {
                            errors.insert(ResolverError::Unreachable);
                        }
                        break Err(errors);
                    }
                    if tries > 1 {
                        time::sleep_until(min(deadline, Instant::now() + backoff())).await
                    }
                    tries += 1;
                    let c = match con {
                        Some((_, ref mut c)) => c,
                        None => {
                            let current = resolver.borrow_and_update().clone();
                            let r = time::timeout_at(
                                deadline,
                                connect(
                                    &mut *bad_addrs,
                                    &current,
                                    &desired_auth,
                                    &tls,
                                    &mut errors,
                                    deadline,
                                ),
                            )
                            .await;
                            match r {
                                Ok(Ok(c)) => {
                                    con = Some(c);
                                    &mut con.as_mut().unwrap().1
                                }
                                Err(_) => {
                                    con = None;
                                    errors.insert(ResolverError::Unreachable);
                                    warn!("connect_read ran out of time");
                                    continue;
                                }
                                Ok(Err(e)) => {
                                    con = None;
                                    warn!(
                                        "connect_read failed: {}, {}",
                                        e,
                                        e.root_cause()
                                    );
                                    continue;
                                }
                            }
                        }
                    };
                    let mut timeout =
                        max(HELLO_TO, Duration::from_micros(tx_batch.len() as u64 * 50));
                    for (_, m) in &*tx_batch {
                        match m {
                            ToRead::List(_) | ToRead::ListMatching(_) => {
                                timeout += HELLO_TO;
                            }
                            _ => (),
                        }
                        match c.queue_send(m) {
                            Ok(()) => (),
                            Err(e) => {
                                warn!("failed to encode {:?}", e);
                                c.clear();
                                continue 'main;
                            }
                        }
                    }
                    match c.flush_timeout(timeout).await {
                        Err(e) => {
                            warn!("read connection send error: {}", e);
                            con = None;
                        }
                        Ok(()) => {
                            let mut rx_batch = RAWFROMREADPOOL.take();
                            let mut publishers = PUBLISHERPOOL.take();
                            while rx_batch.len() < tx_batch.len() {
                                let f =
                                    c.receive_batch_fn(|m| {
                                        match partition_publishers(m) {
                                            Either::Left(m) => rx_batch.push(m),
                                            Either::Right(p) => {
                                                insert_publisher(&mut publishers, p);
                                            }
                                        }
                                    });
                                let until = min(deadline, Instant::now() + timeout);
                                match time::timeout_at(until, f).await {
                                    Ok(Ok(())) => (),
                                    Ok(Err(e)) => {
                                        warn!("read connection failed {}", e);
                                        con = None;
                                        continue 'batch;
                                    }
                                    Err(e) => {
                                        warn!("read connection timeout: {}", e);
                                        con = None;
                                        continue 'batch;
                                    }
                                }
                            }
                            let mut result = FROMREADPOOL.take();
                            result.extend(
                                rx_batch
                                    .drain(..)
                                    .enumerate()
                                    .map(|(i, m)| (tx_batch[i].0, m)),
                            );
                            break Ok((publishers, result));
                        }
                    }
                };
                let _ = reply.send(answer);
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct ReadClient(mpsc::UnboundedSender<Batch>);

impl ReadClient {
    pub(super) fn new(
        resolver: watch::Receiver<Arc<Referral>>,
        desired_auth: DesiredAuth,
        tls: Option<tls::CachedConnector>,
    ) -> Self {
        let (to_tx, to_rx) = mpsc::unbounded();
        task::spawn(async move {
            connection(to_rx, resolver, desired_auth, tls).await;
            info!("read task shutting down")
        });
        Self(to_tx)
    }

    pub(crate) fn send(
        &mut self,
        deadline: Instant,
        batch: GPooled<Vec<(usize, ToRead)>>,
    ) -> ResponseChan<FromRead> {
        let (tx, rx) = oneshot::channel();
        let _ = self.0.unbounded_send((deadline, batch, tx));
        rx
    }
}
