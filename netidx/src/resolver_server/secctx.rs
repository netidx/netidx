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

pub(super) struct SecCtxData<S: 'static> {
    users: Arc<UserDb>,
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
    data: IntMap<PublisherId, S>,
}

impl<S: 'static + SecDataCommon> SecCtxData<S> {
    pub(super) async fn new(cfg: &Config, member: &MemberServer) -> Result<Self> {
        let users = UserDb::new(
            member.id_map_timeout,
            member.hello_timeout,
            Mapper::new(cfg, member).await?,
        );
        let pmap = PMap::from_file(&cfg.perms, &users, cfg.root(), &cfg.children)?;
        Ok(Self {
            users: Arc::new(users),
            pmap,
            root: Path::from(ArcStr::from(cfg.root())),
            children: cfg.children.clone(),
            data: HashMap::default(),
        })
    }

    pub(super) fn remove(&mut self, id: &PublisherId) {
        self.data.remove(&id);
    }

    pub(super) fn insert(&mut self, id: PublisherId, data: S) {
        self.remove(&id);
        self.data.insert(id, data);
    }

    pub(super) fn secret(&self, id: &PublisherId) -> Option<u128> {
        self.data.get(id).map(|d| d.secret())
    }
}

/// See [`UserDb::ifo`]. The lock is released before the mapper is asked, since every
/// request takes it.
pub(super) async fn user_info<S: 'static>(
    store: &RwLock<SecCtxData<S>>,
    resolver: SocketAddr,
    user: Option<&str>,
) -> Result<Arc<UserInfo>> {
    let users = store.read().await.users.clone();
    users.ifo(resolver, user).await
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
        self.data.get(id).and_then(|r| match r.ctx.lock().ttl() {
            Ok(ttl) if ttl.as_secs() > 0 => Some(r),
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
        self.data.get(id)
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
        self.data.get(id)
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
}

#[derive(Clone)]
pub(super) enum SecCtx {
    Anonymous,
    Krb5(Arc<(ArcStr, RwLock<SecCtxData<K5SecData>>)>),
    Local(Arc<(LocalAuth, RwLock<SecCtxData<LocalSecData>>)>),
    Tls(Arc<(tls::CrlWatchingAcceptor, RwLock<SecCtxData<TlsSecData>>)>),
}

impl SecCtx {
    /// Replace the in-memory `PMap` with one rebuilt from `new_perms`.
    pub(crate) async fn reload_pmap(&self, new_perms: &config::PMap) -> Result<()> {
        async fn swap_one<S: 'static>(
            store: &RwLock<SecCtxData<S>>,
            new_perms: &config::PMap,
        ) -> Result<()> {
            let mut w = store.write().await;
            let SecCtxData { users, root, children, .. } = &mut *w;
            let rebuilt = PMap::from_file(new_perms, users, &*root, children)?;
            w.pmap = rebuilt;
            Ok(())
        }
        match self {
            SecCtx::Anonymous => Ok(()),
            SecCtx::Krb5(a) => swap_one(&a.1, new_perms).await,
            SecCtx::Local(a) => swap_one(&a.1, new_perms).await,
            SecCtx::Tls(a) => swap_one(&a.1, new_perms).await,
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
    pub(crate) async fn flush_user_cache(&self) {
        if let Some(users) = self.users().await {
            users.flush()
        }
    }

    // CR gemini for claude: [perf/low] SecCtx::current acquires the SecCtxData RwLock
    // read guard on every read and write batch just to clone `Arc<UserDb>`, even though
    // `users` never changes after startup (reload_pmap swaps only `pmap`). Fix: keep
    // `Arc<UserDb>` beside the RwLock in SecCtx, or hand it to client_loop_read and
    // client_loop_write once at hello. (rv-server-38)
    async fn users(&self) -> Option<Arc<UserDb>> {
        match self {
            SecCtx::Anonymous => None,
            SecCtx::Krb5(a) => Some(a.1.read().await.users.clone()),
            SecCtx::Local(a) => Some(a.1.read().await.users.clone()),
            SecCtx::Tls(a) => Some(a.1.read().await.users.clone()),
        }
    }

    /// `user` with the groups they are in now, see [`UserDb::ifo`].
    pub(super) async fn current(
        &self,
        resolver: SocketAddr,
        user: &UserInfo,
    ) -> Result<Arc<UserInfo>> {
        match self.users().await {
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
                let store = RwLock::new(SecCtxData::new(cfg, member).await?);
                SecCtx::Local(Arc::new((auth, store)))
            }
            Auth::Krb5 { spn } => {
                debug!("creating kerberos context with spn {}", spn);
                let store = RwLock::new(SecCtxData::new(cfg, member).await?);
                SecCtx::Krb5(Arc::new((spn.clone(), store)))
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
                let store = RwLock::new(SecCtxData::new(cfg, member).await?);
                SecCtx::Tls(Arc::new((auth, store)))
            }
        };
        Ok(t)
    }

    pub(super) async fn read<'a>(&'a self) -> SecCtxDataReadGuard<'a> {
        match self {
            SecCtx::Anonymous => SecCtxDataReadGuard::Anonymous,
            SecCtx::Krb5(a) => SecCtxDataReadGuard::Krb5(a.1.read().await),
            SecCtx::Local(a) => SecCtxDataReadGuard::Local(a.1.read().await),
            SecCtx::Tls(a) => SecCtxDataReadGuard::Tls(a.1.read().await),
        }
    }

    pub(super) async fn remove(&self, id: &PublisherId) {
        match self {
            SecCtx::Krb5(a) => a.1.write().await.remove(id),
            SecCtx::Local(a) => a.1.write().await.remove(id),
            SecCtx::Tls(a) => a.1.write().await.remove(id),
            SecCtx::Anonymous => (),
        }
    }
}
