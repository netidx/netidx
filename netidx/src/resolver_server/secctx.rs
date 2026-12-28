use super::{
    auth::{ANONYMOUS, PMap, UserDb, UserInfo},
    config::{self, Auth, Config, MemberServer},
};
use crate::{
    channel::K5CtxWrap,
    os::{
        Mapper,
        local_auth::{AuthServer, Credential},
    },
    path::Path,
    protocol::resolver::{PublisherId, Referral},
    tls,
};
use anyhow::{Result, bail};
use arcstr::ArcStr;
use cross_krb5::{K5Ctx, ServerCtx};
use log::debug;
use netidx_core::pack::Pack;
use nohash::IntMap;
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::Arc,
};
use tokio::sync::{RwLock, RwLockReadGuard};

pub(super) struct LocalAuth(AuthServer);

impl LocalAuth {
    pub(super) async fn new(
        socket_path: &str,
        cfg: &Config,
        member: &MemberServer,
    ) -> Result<Self> {
        Ok(Self(AuthServer::start(socket_path, cfg, member).await?))
    }

    pub(super) fn authenticate(&self, mut token: &[u8]) -> Result<Credential> {
        if token.len() < 10 {
            bail!("token short")
        }
        let cred = <Credential as Pack>::decode(&mut token)?;
        if !self.0.validate(&cred) {
            bail!("invalid token")
        }
        Ok(cred)
    }
}

pub(super) trait SecDataCommon {
    fn secret(&self) -> u128;
}

/// How clients prove who they are, who is in which group, and what is known about the
/// publishers that did.
pub(super) struct AuthCtx<A, S: 'static> {
    pub(super) auth: A,
    pub(super) users: UserDb,
    pub(super) data: RwLock<SecCtxData<S>>,
}

pub(super) type LocalCtx = AuthCtx<LocalAuth, LocalSecData>;
pub(super) type Krb5Ctx = AuthCtx<ArcStr, K5SecData>;
pub(super) type TlsCtx = AuthCtx<tls::CrlWatchingAcceptor, TlsSecData>;

impl<A, S: 'static + SecDataCommon> AuthCtx<A, S> {
    async fn new(auth: A, cfg: &Config, member: &MemberServer) -> Result<Self> {
        let users = UserDb::new(
            member.id_map_timeout,
            member.hello_timeout,
            Mapper::new(cfg, member).await?,
        );
        let data = RwLock::new(SecCtxData {
            pmap: PMap::from_file(&cfg.perms, &users, cfg.root(), &cfg.children)?,
            root: Path::from(ArcStr::from(cfg.root())),
            children: cfg.children.clone(),
            data: HashMap::default(),
        });
        Ok(Self { auth, users, data })
    }

    async fn reload_pmap(&self, new_perms: &config::PMap) -> Result<()> {
        let mut data = self.data.write().await;
        data.pmap = PMap::from_file(new_perms, &self.users, &*data.root, &data.children)?;
        Ok(())
    }

    // CR gemini for claude: [bug/high] Store::resolve_and_sign checks publish permissions
    // against SecCtxData's cached PublisherData::user, which is only refreshed when that
    // publisher sends a write batch/heartbeat or succeeds at AuthWrite::Reuse. Two gaps
    // follow: (1) WriteClient closes its socket after linger_interval (writer_ttl / 10,
    // default 12s) and stays idle until hb_interval (writer_ttl / 2, default 60s), so
    // SecCtx::flush_user_cache leaves an idle publisher's PublisherData::user stale for
    // up to writer_ttl / 2 even after UserDb has already fetched the user's new groups
    // (a_publisher_that_left_a_group_is_not_served missed this because its
    // connected = false case explicitly called reuse() before resolving). (2) When
    // SecCtx::current fails in client_loop_write (where act = true is already set before
    // current() runs) or authorized() fails in write_client_reuse_*, PublisherData::user
    // is never cleared or revoked, so an account removed from the id map keeps having its
    // published paths resolved and signed with its old groups for up to 2 * writer_ttl.
    // Fix: refresh or invalidate PublisherData::user on cache flush/expiry (or check
    // UserDb freshness on resolve), move act = true after current() succeeds, and revoke
    // PublisherData::user (distinct from ANONYMOUS so anonymous grants don't apply) when
    // re-authorization fails. (rv-server-40)
    /// `user` is who `id` is from now on. The groups of a publisher rarely change, so
    /// the write lock, which stops every request, is only taken if they did.
    async fn set_user(&self, id: &PublisherId, user: &Arc<UserInfo>) {
        let stale = |d: &PublisherData<S>| !Arc::ptr_eq(&d.user, user);
        let stale = self.data.read().await.data.get(id).is_some_and(stale);
        if stale && let Some(d) = self.data.write().await.data.get_mut(id) {
            d.user = user.clone()
        }
    }
}

pub(super) struct SecCtxData<S: 'static> {
    pub(super) pmap: PMap,
    /// Cluster root path captured at construction. Used as the
    /// `root` argument to `PMap::from_file` on perms reload so the
    /// reload validates against the running structure rather than a
    /// possibly-edited parent/children section the operator has
    /// changed without restarting.
    pub(super) root: Path,
    /// Cluster children captured at construction; same rationale as
    /// `root`.
    pub(super) children: BTreeMap<Path, Referral>,
    data: IntMap<PublisherId, PublisherData<S>>,
}

struct PublisherData<S> {
    auth: S,
    user: Arc<UserInfo>,
}

impl<S: 'static + SecDataCommon> SecCtxData<S> {
    pub(super) fn remove(&mut self, id: &PublisherId) {
        self.data.remove(&id);
    }

    pub(super) fn insert(&mut self, id: PublisherId, auth: S, user: Arc<UserInfo>) {
        self.data.insert(id, PublisherData { auth, user });
    }

    fn publisher(&self, id: &PublisherId) -> (Option<u128>, &UserInfo) {
        match self.data.get(id) {
            Some(d) => (Some(d.auth.secret()), &d.user),
            None => (None, &ANONYMOUS),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct K5SecData {
    pub(super) secret: u128,
    pub(super) ctx: K5CtxWrap<ServerCtx>,
}

impl SecDataCommon for K5SecData {
    fn secret(&self) -> u128 {
        self.secret
    }
}

impl SecCtxData<K5SecData> {
    pub(super) fn get(&self, id: &PublisherId) -> Option<&K5SecData> {
        self.data.get(id).and_then(|r| match r.auth.ctx.lock().ttl() {
            Ok(ttl) if ttl.as_secs() > 0 => Some(&r.auth),
            _ => None,
        })
    }
}

#[derive(Debug, Clone)]
pub(super) struct LocalSecData {
    pub(super) user: ArcStr,
    pub(super) secret: u128,
}

impl SecDataCommon for LocalSecData {
    fn secret(&self) -> u128 {
        self.secret
    }
}

impl SecCtxData<LocalSecData> {
    pub(super) fn get(&self, id: &PublisherId) -> Option<&LocalSecData> {
        self.data.get(id).map(|d| &d.auth)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct TlsSecData(pub(super) u128);

impl SecDataCommon for TlsSecData {
    fn secret(&self) -> u128 {
        self.0
    }
}

impl SecCtxData<TlsSecData> {
    pub(super) fn get(&self, id: &PublisherId) -> Option<&TlsSecData> {
        self.data.get(id).map(|d| &d.auth)
    }
}

pub(super) enum SecCtxDataReadGuard<'a> {
    Anonymous,
    Krb5(RwLockReadGuard<'a, SecCtxData<K5SecData>>),
    Local(RwLockReadGuard<'a, SecCtxData<LocalSecData>>),
    Tls(RwLockReadGuard<'a, SecCtxData<TlsSecData>>),
}

impl<'a> SecCtxDataReadGuard<'a> {
    pub(super) fn pmap(&'a self) -> Option<&'a PMap> {
        match self {
            SecCtxDataReadGuard::Anonymous => None,
            SecCtxDataReadGuard::Krb5(r) => Some(&r.pmap),
            SecCtxDataReadGuard::Local(r) => Some(&r.pmap),
            SecCtxDataReadGuard::Tls(r) => Some(&r.pmap),
        }
    }

    /// The secret shared with a publisher, if it has one, and who it is.
    pub(super) fn publisher(&self, id: &PublisherId) -> (Option<u128>, &UserInfo) {
        match self {
            SecCtxDataReadGuard::Anonymous => (None, &ANONYMOUS),
            SecCtxDataReadGuard::Krb5(r) => r.publisher(id),
            SecCtxDataReadGuard::Local(r) => r.publisher(id),
            SecCtxDataReadGuard::Tls(r) => r.publisher(id),
        }
    }
}

#[derive(Clone)]
pub(super) enum SecCtx {
    Anonymous,
    Krb5(Arc<Krb5Ctx>),
    Local(Arc<LocalCtx>),
    Tls(Arc<TlsCtx>),
}

impl SecCtx {
    /// Replace the in-memory `PMap` with one rebuilt from `new_perms`.
    pub(crate) async fn reload_pmap(&self, new_perms: &config::PMap) -> Result<()> {
        match self {
            SecCtx::Anonymous => Ok(()),
            SecCtx::Krb5(a) => a.reload_pmap(new_perms).await,
            SecCtx::Local(a) => a.reload_pmap(new_perms).await,
            SecCtx::Tls(a) => a.reload_pmap(new_perms).await,
        }
    }

    /// Forget every cached identity → groups lookup.
    ///
    /// Called when the id-map daemon says its map has changed. Until then the
    /// cache is only expired by its timeout, which means a group an
    /// administrator has revoked keeps being honoured until the entry ages
    /// out — the change having reached the daemon says nothing about the
    /// resolver having noticed.
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn flush_user_cache(&self) {
        if let Some(users) = self.users() {
            users.flush()
        }
    }

    fn users(&self) -> Option<&UserDb> {
        match self {
            SecCtx::Anonymous => None,
            SecCtx::Krb5(a) => Some(&a.users),
            SecCtx::Local(a) => Some(&a.users),
            SecCtx::Tls(a) => Some(&a.users),
        }
    }

    /// `user` with the groups they are in now, see [`UserDb::ifo`].
    pub(super) async fn current(
        &self,
        resolver: SocketAddr,
        user: &UserInfo,
    ) -> Result<Arc<UserInfo>> {
        match self.users() {
            None => Ok(ANONYMOUS.clone()),
            Some(users) => {
                let name = user.user_info.as_ref().map(|u| u.name.as_str());
                users.ifo(resolver, name).await
            }
        }
    }

    pub(super) async fn new(cfg: &Config, member: &MemberServer) -> Result<Self> {
        let t = match &member.auth {
            Auth::Anonymous => SecCtx::Anonymous,
            Auth::Local { path } => {
                debug!("starting local authenticator process");
                let auth = LocalAuth::new(&path, cfg, member).await?;
                SecCtx::Local(Arc::new(AuthCtx::new(auth, cfg, member).await?))
            }
            Auth::Krb5 { spn } => {
                debug!("creating kerberos context with spn {}", spn);
                SecCtx::Krb5(Arc::new(AuthCtx::new(spn.clone(), cfg, member).await?))
            }
            Auth::Tls { name: _, trusted, certificate, private_key } => {
                debug!("creating tls acceptor");
                // CRL-watching: a `crl.pem` dropped beside the trusted
                // bundle (by the conf plane) takes effect on the next
                // accept — the resolver is the revocation choke point.
                let auth = tls::CrlWatchingAcceptor::new(
                    None,
                    trusted,
                    certificate,
                    private_key,
                )?;
                SecCtx::Tls(Arc::new(AuthCtx::new(auth, cfg, member).await?))
            }
        };
        Ok(t)
    }

    pub(super) async fn read<'a>(&'a self) -> SecCtxDataReadGuard<'a> {
        match self {
            SecCtx::Anonymous => SecCtxDataReadGuard::Anonymous,
            SecCtx::Krb5(a) => SecCtxDataReadGuard::Krb5(a.data.read().await),
            SecCtx::Local(a) => SecCtxDataReadGuard::Local(a.data.read().await),
            SecCtx::Tls(a) => SecCtxDataReadGuard::Tls(a.data.read().await),
        }
    }

    /// See [`AuthCtx::set_user`].
    pub(super) async fn set_user(&self, id: &PublisherId, user: &Arc<UserInfo>) {
        match self {
            SecCtx::Krb5(a) => a.set_user(id, user).await,
            SecCtx::Local(a) => a.set_user(id, user).await,
            SecCtx::Tls(a) => a.set_user(id, user).await,
            SecCtx::Anonymous => (),
        }
    }

    pub(super) async fn remove(&self, id: &PublisherId) {
        match self {
            SecCtx::Krb5(a) => a.data.write().await.remove(id),
            SecCtx::Local(a) => a.data.write().await.remove(id),
            SecCtx::Tls(a) => a.data.write().await.remove(id),
            SecCtx::Anonymous => (),
        }
    }
}
