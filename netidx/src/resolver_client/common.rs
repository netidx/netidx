use super::{PublisherTable, ResolverErrors};
use crate::{
    channel,
    path::Path,
    protocol::resolver::{FromRead, FromWrite, Referral, Resolved, ToRead, ToWrite},
    utils,
};
use anyhow::Result;
use cross_krb5::{ClientCtx, InitiateFlags, Step};
use futures::channel::oneshot;
use netidx_core::pack::BoundedBytes;
use poolshark::global::{GPooled, Pool};
use std::{
    fmt::Debug, net::SocketAddr, result, str::FromStr, sync::LazyLock, time::Duration,
};
use tokio::{net::TcpStream, task, time};

pub(super) const HELLO_TO: Duration = Duration::from_secs(15);

pub(super) static PUBLISHERPOOL: LazyLock<Pool<PublisherTable>> =
    LazyLock::new(|| Pool::new(1000, 100));
pub(super) static RAWTOREADPOOL: LazyLock<Pool<Vec<ToRead>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static RAWFROMREADPOOL: LazyLock<Pool<Vec<FromRead>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static TOREADPOOL: LazyLock<Pool<Vec<(usize, ToRead)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static FROMREADPOOL: LazyLock<Pool<Vec<(usize, FromRead)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static RAWTOWRITEPOOL: LazyLock<Pool<Vec<ToWrite>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static RAWFROMWRITEPOOL: LazyLock<Pool<Vec<FromWrite>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static TOWRITEPOOL: LazyLock<Pool<Vec<(u64, ToWrite)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static FROMWRITEPOOL: LazyLock<Pool<Vec<(usize, FromWrite)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static RESOLVEDPOOL: LazyLock<Pool<Vec<Result<Resolved>>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static RESOLVED_PATH_POOL: LazyLock<Pool<Vec<(Path, Result<Resolved>)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static LISTPOOL: LazyLock<Pool<Vec<GPooled<Vec<Path>>>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static PATHPOOL: LazyLock<Pool<Vec<Path>>> =
    LazyLock::new(|| Pool::new(100, 100));

/// Tell publishers and subscribers what auth mechanism to try.
///
/// To use the default specified in the configuration you
/// can call `Config::default_auth`
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DesiredAuth {
    /// Don't use any authentication, authorization, or encryption.
    Anonymous,
    /// Use Kerberos for authentication and encryption. upn is the user principal
    /// name you wish to use to talk to the resolver server and the publishers
    /// (in the case of a subscriber). You should have a TGT for this user. If
    /// upn is `None` then the current user will be used.
    ///
    /// spn is required for publishers and ignored for subscribers. It is the
    /// service principal name that the publisher will publish as. The resolver
    /// will tell clients of the publisher to obtain a service ticket for
    /// the spn you specify here. Make sure you have a keytab for it available.
    Krb5 { upn: Option<String>, spn: Option<String> },
    /// Use local authentication. Your bind address must be `local` in order
    /// to use this mechanism.
    Local,
    /// Use Transport Layer Security for authentication and encryption.
    /// You must have one or more identities configured in your client
    /// configuration. If identity is `None` the default identity will be
    /// used. Otherwise identity should be the name of an identity in
    /// the configuration.
    Tls { identity: Option<String> },
}

impl FromStr for DesiredAuth {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> std::result::Result<DesiredAuth, Self::Err> {
        match s {
            "anonymous" => Ok(DesiredAuth::Anonymous),
            "local" => Ok(DesiredAuth::Local),
            "krb5" => Ok(DesiredAuth::Krb5 { upn: None, spn: None }),
            "tls" => Ok(DesiredAuth::Tls { identity: None }),
            _ => bail!("expected, anonymous, local, krb5, or tls"),
        }
    }
}

/// Wait for a cluster's address list to change.
///
/// A closed channel means it never will — the ordinary case for a referral
/// learned at runtime, or a config that isn't backed by a file — so park
/// rather than report a change that isn't coming.
pub(super) async fn addrs_changed(
    resolver: &mut tokio::sync::watch::Receiver<std::sync::Arc<Referral>>,
) {
    use futures::future;
    if resolver.changed().await.is_err() {
        future::pending::<()>().await
    }
}

pub(super) type Response<F> =
    (SocketAddr, GPooled<PublisherTable>, GPooled<Vec<(usize, F)>>);

/// A batch's reply, or why the connection that would have answered it never
/// came up. A dropped sender means the same thing without a reason, which is
/// what a task that dies rather than gives up leaves behind.
pub(super) type ResponseChan<F> =
    oneshot::Receiver<result::Result<Response<F>, ResolverErrors>>;

pub(crate) async fn krb5_authentication(
    principal: Option<&str>,
    target_principal: &str,
    con: &mut TcpStream,
) -> Result<ClientCtx> {
    async fn send(con: &mut TcpStream, token: &[u8]) -> Result<()> {
        let token = BoundedBytes::<L>(utils::bytes(&*token));
        Ok(time::timeout(HELLO_TO, channel::write_raw(con, &token)).await??)
    }
    const L: usize = 1 * 1024 * 1024;
    let (mut ctx, token) = task::spawn_blocking({
        let principal = principal.map(String::from);
        let target_principal = String::from(target_principal);
        move || {
            ClientCtx::new(
                InitiateFlags::empty(),
                principal.as_ref().map(|s| s.as_str()),
                &target_principal,
                None,
            )
        }
    })
    .await??;
    send(con, &*token).await?;
    loop {
        let token: BoundedBytes<L> =
            time::timeout(HELLO_TO, channel::read_raw::<_, _, 1024>(con)).await??;
        match task::spawn_blocking(move || ctx.step(&*token)).await?? {
            Step::Continue((nctx, token)) => {
                ctx = nctx;
                send(con, &*token).await?
            }
            Step::Finished((ctx, token)) => {
                if let Some(token) = token {
                    send(con, &*token).await?
                }
                break Ok(ctx);
            }
        }
    }
}
