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

enum SelectedAuth<'a> {
    Anonymous,
    Local(&'a str),
    Krb5 { upn: Option<&'a str>, spn: &'a str },
    Tls { tls: &'a tls::CachedConnector, name: &'a str },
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
    if addrs.is_empty() {
        bail!("no resolver servers");
    }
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
        // CR claude for gemini: [bug/low] When no member has an auth we can use, this now
        // goes round three times with a backoff, and connection() does that four times,
        // although nothing can change in between. Resolving with Krb5 against an anonymous
        // cluster fails after 10 s in the tests, where backoff() is 1 s, and took 2 s on
        // c91ca377; outside them the backoff is up to 11 s. Fix: give up at once when every
        // member was skipped for its auth. (rv-client-91)
        let selected_auth = match (desired_auth, auth) {
            (DesiredAuth::Anonymous, _) => SelectedAuth::Anonymous,
            (
                DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
                Auth::Local { path },
            ) => SelectedAuth::Local(path),
            (DesiredAuth::Krb5 { upn, .. }, Auth::Krb5 { spn }) => {
                SelectedAuth::Krb5 { upn: upn.as_deref(), spn }
            }
            (DesiredAuth::Tls { .. }, Auth::Tls { name }) => match tls.as_ref() {
                Some(tls) => SelectedAuth::Tls { tls, name },
                None => {
                    warn!(
                        "resolver server {addr} requires tls but no tls cache is configured"
                    );
                    errors.insert(TlsError);
                    bad_addrs.insert(addr);
                    continue;
                }
            },
            (DesiredAuth::Krb5 { .. }, Auth::Anonymous | Auth::Tls { .. }) => {
                warn!("resolver server {addr} does not support krb5 authentication");
                errors.insert(KrbError);
                bad_addrs.insert(addr);
                continue;
            }
            (DesiredAuth::Tls { .. }, Auth::Anonymous | Auth::Krb5 { .. }) => {
                warn!("resolver server {addr} does not support tls authentication");
                errors.insert(TlsError);
                bad_addrs.insert(addr);
                continue;
            }
            (
                DesiredAuth::Local,
                Auth::Anonymous | Auth::Krb5 { .. } | Auth::Tls { .. },
            ) => {
                warn!("resolver server {addr} does not support local authentication");
                errors.insert(Unreachable);
                bad_addrs.insert(addr);
                continue;
            }
        };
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
        let con = match selected_auth {
            SelectedAuth::Anonymous => {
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
            SelectedAuth::Local(path) => {
                let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
                let tok = cwt!(
                    "local token",
                    addr,
                    errors,
                    Unreachable,
                    AuthClient::token(path)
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
            SelectedAuth::Krb5 { upn, spn } => {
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
                    krb5_authentication(upn, spn, &mut con)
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
            SelectedAuth::Tls { tls, name } => {
                let ctx = match task::spawn_blocking({
                    let tls = tls.clone();
                    let name = name.to_owned();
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
                let name = match rustls_pki_types::ServerName::try_from(name) {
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
                if reply.is_canceled() {
                    continue 'main;
                }
                let mut tries: usize = 0;
                let mut errors = ResolverErrors::default();
                let answer = 'batch: loop {
                    if reply.is_canceled() {
                        continue 'main;
                    }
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
                    let (addr, c) = match con {
                        Some((addr, ref mut c)) => (addr, c),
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
                                    let (addr, c) = con.as_mut().unwrap();
                                    (*addr, c)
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
                            c.abort();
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
                                        c.abort();
                                        con = None;
                                        continue 'batch;
                                    }
                                    Err(e) => {
                                        warn!("read connection timeout: {}", e);
                                        c.abort();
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
                                    // CR claude for gemini: [bug/low] Panics if the
                                    // resolver sends more replies than we asked for, since
                                    // receive_batch_fn takes whatever is there. That ends
                                    // the connection task, and every later resolve on this
                                    // client fails. Read, not tested. In 0.32.0. Fix: treat
                                    // it as a failed connection. (rv-client-92)
                                    .map(|(i, m)| (tx_batch[i].0, m)),
                            );
                            break Ok((addr, publishers, result));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path::Path;
    use arcstr::literal;
    use std::net::{IpAddr, Ipv4Addr};

    fn fake_addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    fn make_referral(addrs: Vec<(SocketAddr, Auth)>) -> Referral {
        Referral {
            path: Path::from(literal!("/")),
            ttl: None,
            addrs: GPooled::orphan(addrs),
        }
    }

    #[tokio::test]
    async fn connect_records_auth_mismatch_errors_instead_of_aborting() {
        let cases: &[(DesiredAuth, Vec<(SocketAddr, Auth)>, ResolverError)] = &[
            (
                DesiredAuth::Krb5 { upn: None, spn: None },
                vec![
                    (fake_addr(1), Auth::Tls { name: literal!("a.example") }),
                    (fake_addr(2), Auth::Anonymous),
                ],
                ResolverError::KrbError,
            ),
            (
                DesiredAuth::Tls { identity: None },
                vec![
                    (fake_addr(3), Auth::Krb5 { spn: literal!("netidx/a") }),
                    (fake_addr(4), Auth::Anonymous),
                ],
                ResolverError::TlsError,
            ),
            (
                DesiredAuth::Tls { identity: None },
                vec![(fake_addr(5), Auth::Tls { name: literal!("a.example") })],
                ResolverError::TlsError,
            ),
            (
                DesiredAuth::Local,
                vec![
                    (fake_addr(6), Auth::Krb5 { spn: literal!("netidx/a") }),
                    (fake_addr(7), Auth::Tls { name: literal!("a.example") }),
                    (fake_addr(8), Auth::Anonymous),
                ],
                ResolverError::Unreachable,
            ),
        ];

        for (desired, addrs, expected_err) in cases {
            let r = make_referral(addrs.clone());
            let mut bad = AHashSet::default();
            let mut errors = ResolverErrors::default();
            let deadline = Instant::now() + Duration::from_millis(50);
            let res = connect(&mut bad, &r, desired, &None, &mut errors, deadline).await;
            assert!(res.is_err());
            assert!(
                errors.contains(*expected_err),
                "expected {expected_err:?} for {desired:?}, got {errors:?}"
            );
        }

        // Mixed cluster: mismatched auth + unreachable compatible member must
        // visit both and record both reasons instead of aborting on the mismatch.
        let closed = crate::testing::free_port();
        for (desired, mismatch, compat, mismatch_err) in [
            (
                DesiredAuth::Krb5 { upn: None, spn: None },
                Auth::Tls { name: literal!("a.example") },
                Auth::Krb5 { spn: literal!("netidx/a") },
                ResolverError::KrbError,
            ),
            (
                DesiredAuth::Tls { identity: None },
                Auth::Krb5 { spn: literal!("netidx/a") },
                Auth::Tls { name: literal!("a.example") },
                ResolverError::TlsError,
            ),
        ] {
            let mut addrs = Vec::new();
            for i in 0..8u16 {
                addrs.push((fake_addr(100 + i), mismatch.clone()));
            }
            addrs.push((fake_addr(closed), compat));
            let r = make_referral(addrs);
            for _ in 0..5 {
                let mut bad = AHashSet::default();
                let mut errors = ResolverErrors::default();
                let deadline = Instant::now() + Duration::from_millis(200);
                let res =
                    connect(&mut bad, &r, &desired, &None, &mut errors, deadline).await;
                assert!(res.is_err());
                assert!(errors.contains(mismatch_err));
                // Krb5 compatible member hits TCP ECONNREFUSED (Unreachable);
                // Tls with tls=None records TlsError for both.
                if matches!(desired, DesiredAuth::Krb5 { .. }) {
                    assert!(
                        errors.contains(ResolverError::Unreachable),
                        "must continue past auth mismatch to try compatible member: {errors:?}"
                    );
                }
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn connect_skips_auth_mismatches_to_reach_compatible_member() {
        use crate::resolver_server::{Server, config::Config as ServerConfig};
        use std::net::TcpListener;

        let dir = tempfile::tempdir().unwrap();
        let auth_socket = dir.path().join("auth.sock");
        let auth_path = arcstr::ArcStr::from(auth_socket.to_str().unwrap());
        let deadline_bind = std::time::Instant::now() + Duration::from_secs(10);
        let (local_addr, _server) = loop {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);
            let cfg = ServerConfig::parse(&format!(
                r#"{{
                "parent": null,
                "children": [],
                "member_servers": [{{
                    "addr": "{addr}",
                    "bind_addr": "127.0.0.1",
                    "auth": {{"Local": "{auth_path}"}}
                }}],
                "perms": {{}}
            }}"#
            ))
            .unwrap();
            match Server::new(cfg, false, 0).await {
                Ok(server) => break (addr, server),
                Err(e) => assert!(
                    std::time::Instant::now() < deadline_bind,
                    "could not start local resolver server: {e}"
                ),
            }
        };

        let mut addrs = Vec::new();
        for i in 0..5u16 {
            addrs.push((fake_addr(10 + i), Auth::Anonymous));
            addrs.push((fake_addr(20 + i), Auth::Krb5 { spn: literal!("netidx/a") }));
            addrs.push((fake_addr(30 + i), Auth::Tls { name: literal!("a.example") }));
        }
        addrs.push((local_addr, Auth::Local { path: auth_path }));
        let r = make_referral(addrs);

        for desired in [
            DesiredAuth::Local,
            DesiredAuth::Krb5 { upn: None, spn: None },
            DesiredAuth::Tls { identity: None },
        ] {
            for _ in 0..10 {
                let mut bad = AHashSet::default();
                let mut errors = ResolverErrors::default();
                let deadline = Instant::now() + Duration::from_secs(5);
                let (connected, _ch) =
                    connect(&mut bad, &r, &desired, &None, &mut errors, deadline)
                        .await
                        .unwrap_or_else(|e| {
                            panic!("connect failed for {desired:?}: {e} ({errors:?})")
                        });
                assert_eq!(connected, local_addr);
            }
        }
    }
}
