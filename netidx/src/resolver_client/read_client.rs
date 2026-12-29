use super::common::{
    DesiredAuth, FROMREADPOOL, HELLO_TO, PUBLISHERPOOL, RAWFROMREADPOOL, Response,
    ResponseChan, addrs_changed, krb5_authentication,
};
use super::{PublisherKey, ResolverError, ResolverErrors, insert_publisher};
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
use anyhow::{Context, Error, anyhow};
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

enum ConnectError {
    IncompatibleAuth,
    Other(Error),
}

impl From<Error> for ConnectError {
    fn from(e: Error) -> Self {
        Self::Other(e)
    }
}

fn select_auth<'a>(
    addr: SocketAddr,
    desired_auth: &'a DesiredAuth,
    auth: &'a Auth,
    tls: &'a Option<tls::CachedConnector>,
    errors: &mut ResolverErrors,
) -> Option<SelectedAuth<'a>> {
    use ResolverError::{KrbError, TlsError, Unreachable};
    match (desired_auth, auth) {
        (DesiredAuth::Anonymous, _) => Some(SelectedAuth::Anonymous),
        (
            DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
            Auth::Local { path },
        ) => Some(SelectedAuth::Local(path)),
        (DesiredAuth::Krb5 { upn, .. }, Auth::Krb5 { spn }) => {
            Some(SelectedAuth::Krb5 { upn: upn.as_deref(), spn })
        }
        (DesiredAuth::Tls { .. }, Auth::Tls { name }) => match tls.as_ref() {
            Some(tls) => Some(SelectedAuth::Tls { tls, name }),
            None => {
                warn!(
                    "resolver server {addr} requires tls but no tls cache is configured"
                );
                errors.insert(TlsError);
                None
            }
        },
        (DesiredAuth::Krb5 { .. }, Auth::Anonymous | Auth::Tls { .. }) => {
            warn!("resolver server {addr} does not support krb5 authentication");
            errors.insert(KrbError);
            None
        }
        (DesiredAuth::Tls { .. }, Auth::Anonymous | Auth::Krb5 { .. }) => {
            warn!("resolver server {addr} does not support tls authentication");
            errors.insert(TlsError);
            None
        }
        (DesiredAuth::Local, Auth::Anonymous | Auth::Krb5 { .. } | Auth::Tls { .. }) => {
            warn!("resolver server {addr} does not support local authentication");
            errors.insert(Unreachable);
            None
        }
    }
}

fn auth_compatible(desired_auth: &DesiredAuth, auth: &Auth, has_tls: bool) -> bool {
    match (desired_auth, auth) {
        (DesiredAuth::Anonymous, _) => true,
        (
            DesiredAuth::Local | DesiredAuth::Krb5 { .. } | DesiredAuth::Tls { .. },
            Auth::Local { .. },
        ) => true,
        (DesiredAuth::Krb5 { .. }, Auth::Krb5 { .. }) => true,
        (DesiredAuth::Tls { .. }, Auth::Tls { .. }) => has_tls,
        _ => false,
    }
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
) -> std::result::Result<(SocketAddr, Channel), ConnectError> {
    use ResolverError::{KrbError, TlsError, Unreachable};
    let mut addrs = resolver.addrs.clone();
    if addrs.is_empty() {
        return Err(ConnectError::Other(anyhow!("no resolver servers")));
    }
    // XCR claude for gemini: [bug/low] When no member has an auth we can use, this now
    // goes round three times with a backoff, and connection() does that four times,
    // although nothing can change in between. Resolving with Krb5 against an anonymous
    // cluster fails after 10 s in the tests, where backoff() is 1 s, and took 2 s on
    // c91ca377; outside them the backoff is up to 11 s. Fix: give up at once when every
    // member was skipped for its auth. (rv-client-91)
    // 2026-12-29 gemini: Checked auth compatibility across all members in
    // read_client::connect() up front and returned ConnectError::IncompatibleAuth
    // immediately when every member is auth-incompatible, causing connection() to fail
    // the batch at once with no retries or backoffs. Test:
    // resolver_client::read_client::tests::incompatible_auth_cluster_fails_immediately_without_backoff.
    if !addrs.iter().any(|(_, auth)| auth_compatible(desired_auth, auth, tls.is_some())) {
        for (addr, auth) in addrs.iter() {
            let _ = select_auth(*addr, desired_auth, auth, tls, errors);
        }
        return Err(ConnectError::IncompatibleAuth);
    }
    addrs.as_mut_slice().shuffle(&mut rng());
    let mut n = 0;
    loop {
        let (addr, auth) = &addrs[n % addrs.len()];
        let addr = *addr;
        let tries = n / addrs.len();
        if tries >= 3 {
            return Err(ConnectError::Other(anyhow!(
                "can't connect to any resolver servers"
            )));
        }
        if Instant::now() >= deadline {
            return Err(ConnectError::Other(anyhow!(
                "ran out of time to connect to a resolver server"
            )));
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
        let Some(selected_auth) = select_auth(addr, desired_auth, auth, tls, errors)
        else {
            bad_addrs.insert(addr);
            continue;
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
        if let Err(e) = con.set_nodelay(true) {
            info!("no delay: {e}");
            return Err(ConnectError::Other(e.into()));
        }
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
                        return Err(ConnectError::Other(anyhow!("protocol error")));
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
                        return Err(ConnectError::Other(anyhow!("protocol error")));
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
                        return Err(ConnectError::Other(anyhow!("protocol error")));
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
                        return Err(ConnectError::Other(anyhow!("protocol error")));
                    }
                }
            }
        };
        break Ok((addr, con));
    }
}

type ReplyTx = oneshot::Sender<std::result::Result<Response<FromRead>, ResolverErrors>>;

type Batch = (Instant, GPooled<Vec<(usize, ToRead)>>, ReplyTx);

const MAX_MERGED_BATCH: usize = 100_000;

struct PendingBatch {
    deadline: Instant,
    tx: GPooled<Vec<(usize, ToRead)>>,
    reply: Option<ReplyTx>,
}

fn effective_errors(errors: &ResolverErrors) -> ResolverErrors {
    if errors.is_empty() {
        ResolverErrors::from(ResolverError::Unreachable)
    } else {
        *errors
    }
}

fn fail_all(batches: &mut Vec<PendingBatch>, errors: &ResolverErrors) {
    let err = effective_errors(errors);
    for mut b in batches.drain(..) {
        if let Some(reply) = b.reply.take() {
            let _ = reply.send(Err(err));
        }
    }
}

fn next_deadline(batches: &[PendingBatch]) -> Option<Instant> {
    batches
        .iter()
        .filter(|b| b.reply.as_ref().is_some_and(|r| !r.is_canceled()))
        .map(|b| b.deadline)
        .min()
}

fn max_deadline(batches: &[PendingBatch]) -> Option<Instant> {
    batches
        .iter()
        .filter(|b| b.reply.as_ref().is_some_and(|r| !r.is_canceled()))
        .map(|b| b.deadline)
        .max()
}

/// Remove canceled or expired batches before a wire send, sending errors to
/// expired ones. Returns true if at least one live batch remains.
fn prune_before_send(
    batches: &mut Vec<PendingBatch>,
    now: Instant,
    errors: &ResolverErrors,
) -> bool {
    let err = effective_errors(errors);
    batches.retain_mut(|b| match b.reply.as_ref() {
        None => false,
        Some(r) if r.is_canceled() => false,
        Some(_) if now >= b.deadline => {
            if let Some(r) = b.reply.take() {
                let _ = r.send(Err(err));
            }
            false
        }
        Some(_) => true,
    });
    !batches.is_empty()
}

/// Expire dead or canceled callers while keeping their wire slots intact so
/// incoming replies remain framed for live siblings. Returns true if any live
/// caller remains.
fn expire_in_flight(
    batches: &mut [PendingBatch],
    now: Instant,
    errors: &ResolverErrors,
) -> bool {
    let err = effective_errors(errors);
    let mut any_live = false;
    for b in batches.iter_mut() {
        match b.reply.as_ref() {
            None => (),
            Some(r) if r.is_canceled() => {
                b.reply = None;
            }
            Some(_) if now >= b.deadline => {
                if let Some(r) = b.reply.take() {
                    let _ = r.send(Err(err));
                }
            }
            Some(_) => any_live = true,
        }
    }
    any_live
}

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
    let mut batches: LPooled<Vec<PendingBatch>> = LPooled::take();
    'main: loop {
        batches.clear();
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
        let Some((deadline, tx_batch, reply)) = batch else { break };
        if reply.is_canceled() {
            continue 'main;
        }
        let now = Instant::now();
        if now >= deadline {
            let _ = reply.send(Err(ResolverErrors::from(ResolverError::Unreachable)));
            continue 'main;
        }
        let mut total_len = tx_batch.len();
        batches.push(PendingBatch { deadline, tx: tx_batch, reply: Some(reply) });
        while total_len < MAX_MERGED_BATCH {
            match receiver.try_recv() {
                Ok((d, tx, r)) => {
                    if r.is_canceled() {
                        continue;
                    }
                    if now >= d {
                        let _ =
                            r.send(Err(ResolverErrors::from(ResolverError::Unreachable)));
                        continue;
                    }
                    total_len += tx.len();
                    batches.push(PendingBatch { deadline: d, tx, reply: Some(r) });
                }
                Err(_) => break,
            }
        }
        let mut tries: usize = 0;
        let mut errors = ResolverErrors::default();
        'batch: loop {
            let now = Instant::now();
            if !prune_before_send(&mut batches, now, &errors) {
                continue 'main;
            }
            if tries > 3 {
                fail_all(&mut batches, &errors);
                continue 'main;
            }
            if tries > 1 {
                let wake = now + backoff();
                loop {
                    let Some(earliest) = next_deadline(&batches) else {
                        continue 'main;
                    };
                    let until = min(earliest, wake);
                    time::sleep_until(until).await;
                    let now = Instant::now();
                    if !prune_before_send(&mut batches, now, &errors) {
                        continue 'main;
                    }
                    if now >= wake {
                        break;
                    }
                }
            }
            tries += 1;
            let (addr, c) = match con {
                Some((addr, ref mut c)) => (addr, c),
                None => {
                    let current = resolver.borrow_and_update().clone();
                    let Some(latest) = max_deadline(&batches) else {
                        continue 'main;
                    };
                    let mut attempt_errors = ResolverErrors::default();
                    let mut expired: LPooled<Vec<ReplyTx>> = LPooled::take();
                    let r = {
                        let connect_fut = connect(
                            &mut *bad_addrs,
                            &current,
                            &desired_auth,
                            &tls,
                            &mut attempt_errors,
                            latest,
                        );
                        tokio::pin!(connect_fut);
                        loop {
                            let Some(earliest) = next_deadline(&batches) else {
                                break None;
                            };
                            select_biased! {
                                r = (&mut connect_fut).fuse() => break Some(r),
                                _ = time::sleep_until(earliest).fuse() => {
                                    let now = Instant::now();
                                    batches.retain_mut(|b| match b.reply.as_ref() {
                                        None => false,
                                        Some(r) if r.is_canceled() => false,
                                        Some(_) if now >= b.deadline => {
                                            if let Some(r) = b.reply.take() {
                                                expired.push(r);
                                            }
                                            false
                                        }
                                        Some(_) => true,
                                    });
                                    if batches.is_empty() {
                                        break None;
                                    }
                                    let err = effective_errors(&errors);
                                    for r in expired.drain(..) {
                                        let _ = r.send(Err(err));
                                    }
                                }
                            }
                        }
                    };
                    errors.insert(attempt_errors.0);
                    if !expired.is_empty() {
                        let err = effective_errors(&errors);
                        for r in expired.drain(..) {
                            let _ = r.send(Err(err));
                        }
                    }
                    let Some(r) = r else {
                        continue 'main;
                    };
                    match r {
                        Ok(c) => {
                            con = Some(c);
                            let (addr, c) = con.as_mut().unwrap();
                            (*addr, c)
                        }
                        Err(ConnectError::IncompatibleAuth) => {
                            con = None;
                            fail_all(&mut batches, &errors);
                            continue 'main;
                        }
                        Err(ConnectError::Other(e)) => {
                            con = None;
                            warn!("connect_read failed: {}, {}", e, e.root_cause());
                            continue 'batch;
                        }
                    }
                }
            };
            if !prune_before_send(&mut batches, Instant::now(), &errors) {
                continue 'main;
            }
            let total_reqs: usize = batches.iter().map(|b| b.tx.len()).sum();
            let mut timeout =
                max(HELLO_TO, Duration::from_micros(total_reqs as u64 * 50));
            let mut bad_idx = None;
            'encode: for (idx, b) in batches.iter().enumerate() {
                for (_, m) in &*b.tx {
                    match m {
                        ToRead::List(_) | ToRead::ListMatching(_) => {
                            timeout += HELLO_TO;
                        }
                        _ => (),
                    }
                    if let Err(e) = c.queue_send(m) {
                        warn!("failed to encode {:?}", e);
                        bad_idx = Some(idx);
                        break 'encode;
                    }
                }
            }
            if let Some(idx) = bad_idx {
                c.clear();
                batches.remove(idx);
                tries -= 1;
                continue 'batch;
            }
            let flush_res = {
                let flush_fut = c.flush_timeout(timeout);
                tokio::pin!(flush_fut);
                loop {
                    let Some(earliest) = next_deadline(&batches) else {
                        break Err(anyhow!("all callers expired or canceled"));
                    };
                    select_biased! {
                        r = (&mut flush_fut).fuse() => break r,
                        _ = time::sleep_until(earliest).fuse() => {
                            if !expire_in_flight(&mut batches, Instant::now(), &errors) {
                                break Err(anyhow!("all callers expired or canceled"));
                            }
                        }
                    }
                }
            };
            if let Err(e) = flush_res {
                warn!("read connection send error: {}", e);
                c.abort();
                con = None;
                continue 'batch;
            }
            let mut rx_batch = RAWFROMREADPOOL.take();
            let mut publishers = PUBLISHERPOOL.take();
            let mut recv_ok = true;
            while rx_batch.len() < total_reqs {
                let step_deadline = Instant::now() + timeout;
                let step_res = {
                    let f = c.receive_batch_fn(|m| match partition_publishers(m) {
                        Either::Left(m) => rx_batch.push(m),
                        Either::Right(p) => insert_publisher(&mut publishers, p),
                    });
                    tokio::pin!(f);
                    loop {
                        let Some(earliest) = next_deadline(&batches) else {
                            break Err(anyhow!("all callers expired or canceled"));
                        };
                        let until = min(earliest, step_deadline);
                        select_biased! {
                            r = (&mut f).fuse() => break r,
                            _ = time::sleep_until(until).fuse() => {
                                let now = Instant::now();
                                if !expire_in_flight(&mut batches, now, &errors) {
                                    break Err(anyhow!(
                                        "all callers expired or canceled"
                                    ));
                                }
                                if now >= step_deadline {
                                    break Err(anyhow!("read connection timeout"));
                                }
                            }
                        }
                    }
                };
                if let Err(e) = step_res {
                    warn!("read connection failed: {}", e);
                    recv_ok = false;
                    break;
                }
            }
            if !recv_ok {
                c.abort();
                con = None;
                continue 'batch;
            }
            // XCR claude for gemini: [bug/low] Panics if the
            // resolver sends more replies than we asked for, since
            // receive_batch_fn takes whatever is there. That ends
            // the connection task, and every later resolve on this
            // client fails. Read, not tested. In 0.32.0. Fix: treat
            // it as a failed connection. (rv-client-92)
            // 2026-12-29 gemini: Checked rx_batch.len() != total_reqs in
            // read_client::connection() after receiving replies, logging a
            // protocol error, recording ResolverError::Unexpected, aborting the
            // connection, and retrying instead of panicking. Test:
            // resolver_client::read_client::tests::extra_replies_from_resolver_abort_connection_without_panicking.
            if rx_batch.len() != total_reqs {
                warn!(
                    "read connection protocol error: expected {} replies, got {}",
                    total_reqs,
                    rx_batch.len()
                );
                errors.insert(ResolverError::Unexpected);
                c.abort();
                con = None;
                continue 'batch;
            }
            let live = batches
                .iter()
                .filter(|b| b.reply.as_ref().is_some_and(|r| !r.is_canceled()))
                .count();
            let mut rx_iter = rx_batch.drain(..);
            if live == 1 {
                for mut b in batches.drain(..) {
                    let n = b.tx.len();
                    match b.reply.take() {
                        Some(reply) if !reply.is_canceled() => {
                            let mut result = FROMREADPOOL.take();
                            result.extend(
                                b.tx.iter()
                                    .zip(rx_iter.by_ref().take(n))
                                    .map(|((id, _), m)| (*id, m)),
                            );
                            let _ = reply.send(Ok((addr, publishers, result)));
                            break;
                        }
                        _ => {
                            for _ in 0..n {
                                let _ = rx_iter.next();
                            }
                        }
                    }
                }
            } else if live > 1 {
                for mut b in batches.drain(..) {
                    let n = b.tx.len();
                    match b.reply.take() {
                        Some(reply) if !reply.is_canceled() => {
                            let mut result = FROMREADPOOL.take();
                            let mut pubs = PUBLISHERPOOL.take();
                            for ((id, _), m) in b.tx.iter().zip(rx_iter.by_ref().take(n))
                            {
                                if let FromRead::Resolved(r) = &m {
                                    for pref in &*r.publishers {
                                        let key = PublisherKey::new(r.resolver, pref.id);
                                        if !pubs.contains_key(&key)
                                            && let Some(p) = publishers.get(&key)
                                        {
                                            pubs.insert(key, p.clone());
                                        }
                                    }
                                }
                                result.push((*id, m));
                            }
                            let _ = reply.send(Ok((addr, pubs, result)));
                        }
                        _ => {
                            for _ in 0..n {
                                let _ = rx_iter.next();
                            }
                        }
                    }
                }
            }
            continue 'main;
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
                        .unwrap_or_else(|e| match e {
                            ConnectError::IncompatibleAuth => {
                                panic!("incompatible auth for {desired:?} ({errors:?})")
                            }
                            ConnectError::Other(e) => {
                                panic!("connect failed for {desired:?}: {e} ({errors:?})")
                            }
                        });
                assert_eq!(connected, local_addr);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn incompatible_auth_cluster_fails_immediately_without_backoff() {
        use super::super::common::TOREADPOOL;

        let cases: &[(DesiredAuth, Vec<(SocketAddr, Auth)>, ResolverError)] = &[
            (
                DesiredAuth::Krb5 { upn: None, spn: None },
                vec![
                    (fake_addr(11), Auth::Anonymous),
                    (fake_addr(12), Auth::Tls { name: literal!("a.example") }),
                ],
                ResolverError::KrbError,
            ),
            (
                DesiredAuth::Tls { identity: None },
                vec![(fake_addr(13), Auth::Tls { name: literal!("a.example") })],
                ResolverError::TlsError,
            ),
            (
                DesiredAuth::Local,
                vec![(fake_addr(14), Auth::Anonymous)],
                ResolverError::Unreachable,
            ),
        ];

        for (desired, addrs, expected_err) in cases {
            let (_tx, rx) = watch::channel(Arc::new(make_referral(addrs.clone())));
            let mut client = ReadClient::new(rx, desired.clone(), None);
            let mut batch = TOREADPOOL.take();
            batch.push((0, ToRead::Resolve(Path::from(literal!("/a")))));
            let start = Instant::now();
            let res = client.send(start + Duration::from_secs(20), batch).await.unwrap();
            let elapsed = start.elapsed();
            let err = res.expect_err("incompatible auth must fail");
            assert!(
                err.contains(*expected_err),
                "expected {expected_err:?} for {desired:?}, got {err:?}"
            );
            assert!(
                elapsed < Duration::from_millis(500),
                "incompatible auth took {elapsed:?} for {desired:?}"
            );
        }
    }

    async fn accept_anon_channel(
        listener: &tokio::net::TcpListener,
    ) -> anyhow::Result<Channel> {
        let (mut soc, _) = listener.accept().await?;
        let _ = soc.set_nodelay(true);
        let ver: u64 = channel::read_raw::<u64, _, 1024>(&mut soc).await?;
        assert_eq!(ver, 3);
        channel::write_raw(&mut soc, &3u64).await?;
        let mut ch = Channel::new::<ClientCtx, TcpStream>(None, soc);
        match ch.receive::<ClientHello>().await? {
            ClientHello::ReadOnly(AuthRead::Anonymous) => {
                ch.send_one(&AuthRead::Anonymous).await?;
                Ok(ch)
            }
            other => bail!("unexpected hello: {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn extra_replies_from_resolver_abort_connection_without_panicking() {
        use super::super::common::TOREADPOOL;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let conns = Arc::new(AtomicUsize::new(0));
        let server = task::spawn({
            let conns = conns.clone();
            async move {
                // First connection sends 2 replies for 1 request.
                let mut ch1 = accept_anon_channel(&listener).await.unwrap();
                conns.fetch_add(1, Ordering::SeqCst);
                let mut reqs: Vec<ToRead> = Vec::new();
                ch1.receive_batch(&mut reqs).await.unwrap();
                assert_eq!(reqs.len(), 1);
                ch1.queue_send(&FromRead::Denied).unwrap();
                ch1.queue_send(&FromRead::Denied).unwrap();
                ch1.flush().await.unwrap();
                // Second connection behaves normally for two requests.
                let mut ch2 = accept_anon_channel(&listener).await.unwrap();
                conns.fetch_add(1, Ordering::SeqCst);
                for _ in 0..2 {
                    reqs.clear();
                    ch2.receive_batch(&mut reqs).await.unwrap();
                    for _ in 0..reqs.len() {
                        ch2.queue_send(&FromRead::Denied).unwrap();
                    }
                    ch2.flush().await.unwrap();
                }
            }
        });

        let (_tx, rx) =
            watch::channel(Arc::new(make_referral(vec![(addr, Auth::Anonymous)])));
        let mut client = ReadClient::new(rx, DesiredAuth::Anonymous, None);

        for _ in 0..2 {
            let mut batch = TOREADPOOL.take();
            batch.push((7, ToRead::Resolve(Path::from(literal!("/p")))));
            let res = time::timeout(
                Duration::from_secs(10),
                client.send(Instant::now() + Duration::from_secs(10), batch),
            )
            .await
            .unwrap()
            .expect("connection task must not panic");
            let (_, _, replies) = res.expect("retry after protocol error should succeed");
            assert_eq!(replies.len(), 1);
            assert_eq!(replies[0].0, 7);
            assert!(matches!(replies[0].1, FromRead::Denied));
        }
        assert_eq!(conns.load(Ordering::SeqCst), 2);
        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn waiting_batches_merge_and_preserve_per_batch_deadlines() {
        use super::super::common::TOREADPOOL;
        use crate::protocol::resolver::{
            PublisherId, PublisherRef, Resolved, TargetAuth,
        };
        use bytes::Bytes;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let wire_batches = Arc::new(AtomicUsize::new(0));
        let server = task::spawn({
            let wire_batches = wire_batches.clone();
            async move {
                let mut ch = accept_anon_channel(&listener).await.unwrap();
                let mut reqs: Vec<ToRead> = Vec::new();
                // First request: hold 100ms so subsequent callers queue up.
                ch.receive_batch(&mut reqs).await.unwrap();
                wire_batches.fetch_add(1, Ordering::SeqCst);
                assert_eq!(reqs.len(), 1);
                time::sleep(Duration::from_millis(100)).await;
                ch.send_one(&FromRead::Denied).await.unwrap();

                // Second wire batch: must contain all merged live batches at once.
                reqs.clear();
                ch.receive_batch(&mut reqs).await.unwrap();
                wire_batches.fetch_add(1, Ordering::SeqCst);
                assert_eq!(
                    reqs.len(),
                    3,
                    "expected 3 merged requests, got {}",
                    reqs.len()
                );
                let p1 = Publisher {
                    resolver: addr,
                    id: PublisherId::new(),
                    addr: fake_addr(5001),
                    hash_method: crate::protocol::resolver::HashMethod::Sha3_512,
                    target_auth: TargetAuth::Anonymous,
                    user_info: None,
                    priority: crate::protocol::resolver::PublisherPriority::Normal,
                };
                let p2 = Publisher {
                    resolver: addr,
                    id: PublisherId::new(),
                    addr: fake_addr(5002),
                    hash_method: crate::protocol::resolver::HashMethod::Sha3_512,
                    target_auth: TargetAuth::Anonymous,
                    user_info: None,
                    priority: crate::protocol::resolver::PublisherPriority::Normal,
                };
                ch.queue_send(&FromRead::Publisher(p1.clone())).unwrap();
                ch.queue_send(&FromRead::Publisher(p2.clone())).unwrap();
                let r1 = Resolved {
                    resolver: addr,
                    publishers: GPooled::orphan(vec![PublisherRef {
                        id: p1.id,
                        token: Bytes::new(),
                    }]),
                    timestamp: 1,
                    flags: 0,
                    permissions: 0,
                };
                let r2 = Resolved {
                    resolver: addr,
                    publishers: GPooled::orphan(vec![PublisherRef {
                        id: p2.id,
                        token: Bytes::new(),
                    }]),
                    timestamp: 2,
                    flags: 0,
                    permissions: 0,
                };
                ch.queue_send(&FromRead::Resolved(r1)).unwrap();
                ch.queue_send(&FromRead::Denied).unwrap();
                ch.queue_send(&FromRead::Resolved(r2)).unwrap();
                ch.flush().await.unwrap();
            }
        });

        let (_tx, rx) =
            watch::channel(Arc::new(make_referral(vec![(addr, Auth::Anonymous)])));
        let mut client = ReadClient::new(rx, DesiredAuth::Anonymous, None);
        let now = Instant::now();

        // Trigger the first request so the connection task is busy for 100ms.
        let mut b0 = TOREADPOOL.take();
        b0.push((0, ToRead::Resolve(Path::from(literal!("/0")))));
        let r0 = client.send(now + Duration::from_secs(10), b0);

        // Give connection() a moment to pull b0 and enter the server wait.
        time::sleep(Duration::from_millis(20)).await;

        // Queue 3 live batches + 1 canceled batch while b0 is in flight.
        let mut b1 = TOREADPOOL.take();
        b1.push((10, ToRead::Resolve(Path::from(literal!("/1")))));
        let r1 = client.send(now + Duration::from_secs(10), b1);

        let mut bc = TOREADPOOL.take();
        bc.push((99, ToRead::Resolve(Path::from(literal!("/canceled")))));
        let rc = client.send(now + Duration::from_secs(10), bc);
        drop(rc);

        let mut b2 = TOREADPOOL.take();
        b2.push((20, ToRead::Resolve(Path::from(literal!("/2")))));
        let r2 = client.send(now + Duration::from_secs(10), b2);

        let mut b3 = TOREADPOOL.take();
        b3.push((30, ToRead::Resolve(Path::from(literal!("/3")))));
        let r3 = client.send(now + Duration::from_secs(10), b3);

        assert!(r0.await.unwrap().is_ok());
        let (_, pubs1, rep1) = r1.await.unwrap().unwrap();
        let (_, pubs2, rep2) = r2.await.unwrap().unwrap();
        let (_, pubs3, rep3) = r3.await.unwrap().unwrap();
        assert_eq!(rep1.len(), 1);
        assert_eq!(rep1[0].0, 10);
        assert_eq!(pubs1.len(), 1);
        assert_eq!(rep2.len(), 1);
        assert_eq!(rep2[0].0, 20);
        assert!(matches!(rep2[0].1, FromRead::Denied));
        assert!(pubs2.is_empty());
        assert_eq!(rep3.len(), 1);
        assert_eq!(rep3[0].0, 30);
        assert_eq!(pubs3.len(), 1);
        assert_eq!(wire_batches.load(Ordering::SeqCst), 2);
        server.await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn earlier_merged_batch_expires_without_aborting_later_sibling() {
        use super::super::common::TOREADPOOL;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = task::spawn(async move {
            let mut ch = accept_anon_channel(&listener).await.unwrap();
            let mut reqs: Vec<ToRead> = Vec::new();
            // First request holds briefly so b_short and b_long merge.
            ch.receive_batch(&mut reqs).await.unwrap();
            time::sleep(Duration::from_millis(50)).await;
            ch.send_one(&FromRead::Denied).await.unwrap();

            // Merged request: delay 300ms so b_short expires while b_long succeeds.
            reqs.clear();
            ch.receive_batch(&mut reqs).await.unwrap();
            assert_eq!(reqs.len(), 2);
            time::sleep(Duration::from_millis(300)).await;
            ch.queue_send(&FromRead::Denied).unwrap();
            ch.queue_send(&FromRead::Denied).unwrap();
            ch.flush().await.unwrap();
        });

        let (_tx, rx) =
            watch::channel(Arc::new(make_referral(vec![(addr, Auth::Anonymous)])));
        let mut client = ReadClient::new(rx, DesiredAuth::Anonymous, None);
        let now = Instant::now();

        let mut b0 = TOREADPOOL.take();
        b0.push((0, ToRead::Resolve(Path::from(literal!("/0")))));
        let r0 = client.send(now + Duration::from_secs(10), b0);
        time::sleep(Duration::from_millis(15)).await;

        let mut b_short = TOREADPOOL.take();
        b_short.push((1, ToRead::Resolve(Path::from(literal!("/short")))));
        let r_short = client.send(now + Duration::from_millis(150), b_short);

        let mut b_long = TOREADPOOL.take();
        b_long.push((2, ToRead::Resolve(Path::from(literal!("/long")))));
        let r_long = client.send(now + Duration::from_secs(10), b_long);

        assert!(r0.await.unwrap().is_ok());
        let short_start = Instant::now();
        let short_res = r_short.await.unwrap();
        assert!(short_res.is_err(), "short-deadline batch must expire");
        assert!(
            short_start.elapsed() < Duration::from_millis(250),
            "short batch waited for long sibling"
        );
        let (_, _, rep_long) = r_long.await.unwrap().expect("long sibling must succeed");
        assert_eq!(rep_long.len(), 1);
        assert_eq!(rep_long[0].0, 2);
        server.await.unwrap();
    }
}
