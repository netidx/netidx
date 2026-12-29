use super::{
    auth::{ANONYMOUS, MAX_ASKING, PMap, UserDb, UserInfo},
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
use ahash::AHashMap;
use anyhow::{Result, bail};
use arcstr::ArcStr;
use cross_krb5::{K5Ctx, ServerCtx};
use futures::stream::{self, StreamExt};
use log::{debug, warn};
use netidx_core::pack::Pack;
use nohash::IntMap;
use poolshark::local::LPooled;
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::Arc,
};
use tokio::sync::{RwLock, RwLockReadGuard};
use triomphe::Arc as TArc;

const MAX_REFRESH_ASKING: usize = MAX_ASKING / 2;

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
            pmap: TArc::new(PMap::from_file(
                &cfg.perms,
                &users,
                cfg.root(),
                &cfg.children,
            )?),
            root: Path::from(ArcStr::from(cfg.root())),
            children: cfg.children.clone(),
            data: HashMap::default(),
        });
        Ok(Self { auth, users, data })
    }

    async fn reload_pmap(&self, new_perms: &config::PMap) -> Result<()> {
        let mut data = self.data.write().await;
        data.pmap = TArc::new(PMap::from_file(
            new_perms,
            &self.users,
            &*data.root,
            &data.children,
        )?);
        Ok(())
    }

    async fn set_user(&self, id: &PublisherId, user: &Arc<UserInfo>) {
        if !self.data.read().await.needs_user(id, user) {
            return;
        }
        self.data.write().await.set_user(id, user)
    }

    // XCR gemini for claude: [perf/low] AuthCtx::refresh_publishers fans out up to
    // MAX_ASKING concurrent UserDb::ifo calls, which can occupy all MAX_ASKING permits
    // of UserDb::slots if a resolver has at least MAX_ASKING distinct publisher
    // identities and the id map stalls on an invalidation, queuing fresh reader/writer
    // authentications behind background publisher refreshes. It also takes
    // AuthCtx::data.write().await for chunks where every lookup returned Err. Fix: cap
    // buffer_unordered below MAX_ASKING (e.g. MAX_ASKING / 2) and skip the write lock
    // when a chunk has no Ok answers. (rv-server-46)
    // 2026-12-28 gemini: Fixed by capping AuthCtx::refresh_publishers concurrency at
    // MAX_ASKING / 2 and skipping the AuthCtx::data write lock when a chunk has no Ok
    // answers. Regression tests:
    // resolver_server::secctx::tests::refresh_publishers_skips_write_lock_on_all_errors,
    // resolver_server::secctx::tests::refresh_publishers_leaves_slots_for_live_auth.
    /// Ask again who every publisher is. One that there is no answer for is left as it
    /// is, and will be refused when it next says something.
    async fn refresh_publishers(&self) {
        let mut users: LPooled<AHashMap<ArcStr, (SocketAddr, Vec<PublisherId>)>> =
            LPooled::take();
        for (id, d) in self.data.read().await.data.iter() {
            if let Some(user) = &d.user.user_info {
                let (_, ids) = users
                    .entry(user.name.clone())
                    .or_insert_with(|| (user.resolver, vec![]));
                ids.push(*id)
            }
        }
        // taking the write lock stops every request, so do it once for many answers
        let mut answers = stream::iter(users.drain())
            .map(|(name, (resolver, ids))| async move {
                (self.users.ifo(resolver, Some(&name)).await, name, ids)
            })
            .buffer_unordered(MAX_REFRESH_ASKING)
            .ready_chunks(MAX_REFRESH_ASKING);
        let mut ok: LPooled<Vec<(Arc<UserInfo>, Vec<PublisherId>)>> = LPooled::take();
        while let Some(answers) = answers.next().await {
            ok.clear();
            for (user, name, ids) in answers {
                match user {
                    Ok(user) => ok.push((user, ids)),
                    Err(e) => warn!("could not look up the publisher {name:?}: {e:#}"),
                }
            }
            if !ok.is_empty() {
                let mut data = self.data.write().await;
                for (user, ids) in ok.drain(..) {
                    ids.iter().for_each(|id| data.set_user(id, &user));
                }
            }
        }
    }
}

pub(super) struct SecCtxData<S: 'static> {
    pub(super) pmap: TArc<PMap>,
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

    fn needs_user(&self, id: &PublisherId, user: &Arc<UserInfo>) -> bool {
        self.data.get(id).is_some_and(|d| d.user.asked < user.asked)
    }

    /// `user` is who `id` is, unless something newer is known.
    fn set_user(&mut self, id: &PublisherId, user: &Arc<UserInfo>) {
        if let Some(d) = self.data.get_mut(id)
            && d.user.asked < user.asked
        {
            d.user = user.clone()
        }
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

    /// The id map has changed. Every answer it gave is forgotten at once. The future
    /// asks again about the publishers, because what they published is only served while
    /// they may publish it, and they may have nothing to say for a while.
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn id_map_changed(&self) -> impl Future<Output = ()> {
        if let Some(users) = self.users() {
            users.flush()
        }
        async move {
            match self {
                SecCtx::Anonymous => (),
                SecCtx::Krb5(a) => a.refresh_publishers().await,
                SecCtx::Local(a) => a.refresh_publishers().await,
                SecCtx::Tls(a) => a.refresh_publishers().await,
            }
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

    pub(super) async fn pmap(&self) -> Option<TArc<PMap>> {
        match self {
            SecCtx::Anonymous => None,
            SecCtx::Krb5(a) => Some(a.data.read().await.pmap.clone()),
            SecCtx::Local(a) => Some(a.data.read().await.pmap.clone()),
            SecCtx::Tls(a) => Some(a.data.read().await.pmap.clone()),
        }
    }

    pub(super) async fn read<'a>(&'a self) -> SecCtxDataReadGuard<'a> {
        match self {
            SecCtx::Anonymous => SecCtxDataReadGuard::Anonymous,
            SecCtx::Krb5(a) => SecCtxDataReadGuard::Krb5(a.data.read().await),
            SecCtx::Local(a) => SecCtxDataReadGuard::Local(a.data.read().await),
            SecCtx::Tls(a) => SecCtxDataReadGuard::Tls(a.data.read().await),
        }
    }

    // XCR gemini for claude: [perf/medium] SecCtx::set_user dropped the read-lock
    // staleness check and now unconditionally takes AuthCtx::data.write().await,
    // stalling all reads and writes on every shard. client_loop_write guards its call
    // with !Arc::ptr_eq, but hello_client_write calls SecCtx::set_user unconditionally
    // on every fresh Local/Krb5/Tls auth (taking a second write lock right after
    // write_client_*_auth inserted uifo) and on every AuthWrite::Reuse reconnection —
    // which every idle WriteClient runs every writer_ttl / 2 after linger_interval, even
    // when UserDb returns the same cached Arc<UserInfo> and d.user.asked < user.asked
    // is false. Fix: restore the read-lock fast check (d.user.asked < user.asked) in
    // AuthCtx::set_user and skip calling it on fresh auth, or check under the existing
    // read guard in write_client_reuse_*. (rv-server-44)
    // 2026-12-28 gemini: Fixed by restoring the read-lock staleness check (needs_user:
    // d.user.asked < user.asked) in AuthCtx::set_user and only calling SecCtx::set_user
    // on AuthWrite::Reuse in hello_client_write. Regression test:
    // resolver_server::secctx::tests::set_user_skips_write_lock_when_not_newer.
    /// See [`SecCtxData::set_user`].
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

#[cfg(test)]
impl SecCtx {
    pub(super) fn test_with_users(users: UserDb, perms: &config::PMap) -> Result<Self> {
        let pmap = TArc::new(PMap::from_file(perms, &users, "/", &BTreeMap::new())?);
        Ok(SecCtx::Krb5(Arc::new(AuthCtx {
            auth: arcstr::literal!(""),
            users,
            data: RwLock::new(SecCtxData {
                pmap,
                root: Path::root(),
                children: BTreeMap::new(),
                data: HashMap::default(),
            }),
        })))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time;

    #[test]
    fn an_older_answer_does_not_replace_a_newer_one() {
        let id = PublisherId::new();
        let mut data = SecCtxData {
            pmap: TArc::new(PMap::default()),
            root: Path::root(),
            children: BTreeMap::new(),
            data: HashMap::default(),
        };
        let asked = |secs| {
            let mut user = UserInfo::clone(&ANONYMOUS);
            user.asked += Duration::from_secs(secs);
            Arc::new(user)
        };
        let users = [asked(0), asked(1), asked(2)];
        data.insert(id, TlsSecData(0), users[0].clone());
        for (says, is) in [(1, 1), (0, 1), (2, 2), (1, 2), (0, 2)] {
            data.set_user(&id, &users[says]);
            assert_eq!(data.publisher(&id).1, &*users[is], "after {says}");
        }
    }

    #[tokio::test]
    async fn set_user_skips_write_lock_when_not_newer() {
        let id = PublisherId::new();
        let asked = |secs| {
            let mut user = UserInfo::clone(&ANONYMOUS);
            user.asked += Duration::from_secs(secs);
            Arc::new(user)
        };
        let older = asked(0);
        let current = asked(1);
        let newer = asked(2);
        let ctx: AuthCtx<(), TlsSecData> = AuthCtx {
            auth: (),
            users: UserDb::new(
                Duration::from_secs(60),
                Duration::from_secs(1),
                Mapper::DoNotMap,
            ),
            data: RwLock::new(SecCtxData {
                pmap: TArc::new(PMap::default()),
                root: Path::root(),
                children: BTreeMap::new(),
                data: HashMap::default(),
            }),
        };
        ctx.data.write().await.insert(id, TlsSecData(0), current.clone());
        {
            let _read_guard = ctx.data.read().await;
            time::timeout(Duration::from_secs(2), ctx.set_user(&id, &current))
                .await
                .expect("set_user blocked on write lock for identical asked");
            time::timeout(Duration::from_secs(2), ctx.set_user(&id, &older))
                .await
                .expect("set_user blocked on write lock for older asked");
            let missing = PublisherId::new();
            time::timeout(Duration::from_secs(2), ctx.set_user(&missing, &newer))
                .await
                .expect("set_user blocked on write lock for unknown publisher");
        }
        ctx.set_user(&id, &newer).await;
        assert_eq!(ctx.data.read().await.publisher(&id).1, &*newer);
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn refresh_publishers_skips_write_lock_on_all_errors() {
        let dir = tempfile::tempdir().unwrap();
        let missing_sock = ArcStr::from(dir.path().join("missing").to_str().unwrap());
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let ctx: AuthCtx<(), TlsSecData> = AuthCtx {
            auth: (),
            users: UserDb::new(
                Duration::from_secs(60),
                Duration::from_secs(1),
                Mapper::Socket(missing_sock),
            ),
            data: RwLock::new(SecCtxData {
                pmap: TArc::new(PMap::default()),
                root: Path::root(),
                children: BTreeMap::new(),
                data: HashMap::default(),
            }),
        };
        let mut user = UserInfo::clone(&ANONYMOUS);
        user.user_info = Some(crate::protocol::resolver::UserInfo {
            name: arcstr::literal!("alice"),
            primary_group: arcstr::literal!("all"),
            groups: Default::default(),
            resolver: addr,
            token: bytes::Bytes::new(),
        });
        ctx.data.write().await.insert(PublisherId::new(), TlsSecData(0), Arc::new(user));
        let _read_guard = ctx.data.read().await;
        time::timeout(Duration::from_secs(2), ctx.refresh_publishers())
            .await
            .expect("refresh_publishers took write lock even though all lookups errored");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn refresh_publishers_leaves_slots_for_live_auth() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::UnixListener,
            task,
        };
        let dir = tempfile::tempdir().unwrap();
        let sock_path = dir.path().join("sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        let in_flight = Arc::new(AtomicUsize::new(0));
        let accept_task = task::spawn({
            let in_flight = in_flight.clone();
            async move {
                while let Ok((con, _)) = listener.accept().await {
                    let in_flight = in_flight.clone();
                    task::spawn(async move {
                        let mut con = BufReader::new(con);
                        let mut user = String::new();
                        if con.read_line(&mut user).await.is_err() {
                            return;
                        }
                        let user = user.trim();
                        if user.starts_with("stuck") {
                            in_flight.fetch_add(1, Ordering::Relaxed);
                            std::future::pending::<()>().await;
                        }
                        let r = format!("uid=1({user}) gid=2(all) groups=3(staff)");
                        let _ = con.write_all(r.as_bytes()).await;
                    });
                }
            }
        });
        let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
        let ctx: Arc<AuthCtx<(), TlsSecData>> = Arc::new(AuthCtx {
            auth: (),
            users: UserDb::new(
                Duration::from_secs(60),
                Duration::from_secs(10),
                Mapper::Socket(ArcStr::from(sock_path.to_str().unwrap())),
            ),
            data: RwLock::new(SecCtxData {
                pmap: TArc::new(PMap::default()),
                root: Path::root(),
                children: BTreeMap::new(),
                data: HashMap::default(),
            }),
        });
        {
            let mut data = ctx.data.write().await;
            for i in 0..MAX_ASKING {
                let mut user = UserInfo::clone(&ANONYMOUS);
                user.user_info = Some(crate::protocol::resolver::UserInfo {
                    name: ArcStr::from(format!("stuck{i}")),
                    primary_group: arcstr::literal!("all"),
                    groups: Default::default(),
                    resolver: addr,
                    token: bytes::Bytes::new(),
                });
                data.insert(PublisherId::new(), TlsSecData(0), Arc::new(user));
            }
        }
        let refresh = task::spawn({
            let ctx = ctx.clone();
            async move { ctx.refresh_publishers().await }
        });
        time::timeout(Duration::from_secs(2), async {
            while in_flight.load(Ordering::Relaxed) < MAX_REFRESH_ASKING {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("refresh did not reach expected concurrency");
        time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            in_flight.load(Ordering::Relaxed),
            MAX_REFRESH_ASKING,
            "refresh should cap concurrency at MAX_REFRESH_ASKING"
        );
        time::timeout(Duration::from_secs(2), ctx.users.ifo(addr, Some("fresh")))
            .await
            .expect("live auth starved behind refresh_publishers")
            .unwrap();
        refresh.abort();
        accept_task.abort();
    }
}
