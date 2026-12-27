use crate::{
    config::Config as ClientConfig,
    path::Path,
    protocol::glob::{Glob, GlobSet},
    publisher::PublishFlags,
    resolver_client::{
        ChangeTracker, DesiredAuth, PublisherKey, ResolverRead, ResolverWrite,
    },
    resolver_server::{Server, config::Config as ServerConfig},
};
use arcstr::literal;
use futures::future;
use netidx_netproto::resolver::{PublisherPriority, TargetAuth};
use rand::{RngExt, rng};
use std::{iter, net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, time};

fn p(p: &'static str) -> Path {
    Path::from(p)
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn duplicate_local_server_does_not_replace_live_auth_socket() {
    use crate::{os::local_auth::AuthClient, resolver_server::config::Config};
    use std::net::TcpListener;

    let dir = tempfile::tempdir().unwrap();
    let auth_socket = dir.path().join("auth.sock");
    // The server has to be started twice on one address, so it can't bind
    // port 0. Reserving a port by binding and dropping it races with
    // everything else in the suite doing the same, so take the first one
    // the server can actually claim. The bind happens before the auth
    // socket is created, so a lost race leaves nothing behind.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let (cfg, server) = loop {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let cfg = Config::parse(&format!(
            r#"{{
            "parent": null,
            "children": [],
            "member_servers": [{{
                "addr": "{addr}",
                "bind_addr": "127.0.0.1",
                "auth": {{"Local": "{}"}}
            }}],
            "perms": {{}}
        }}"#,
            auth_socket.display()
        ))
        .unwrap();
        match Server::new(cfg.clone(), false, 0).await {
            Ok(server) => break (cfg, server),
            Err(e) => assert!(
                std::time::Instant::now() < deadline,
                "could not start the first server: {e}"
            ),
        }
    };

    AuthClient::token(auth_socket.to_str().unwrap()).await.unwrap();
    assert!(Server::new(cfg, false, 0).await.is_err());
    AuthClient::token(auth_socket.to_str().unwrap()).await.unwrap();

    drop(server);
}

#[tokio::test(flavor = "multi_thread")]
async fn publish_resolve_simple() {
    let _ = env_logger::try_init();
    let server_cfg = ServerConfig::load("../cfg/simple-server.json")
        .expect("load simple server config");
    let mut client_cfg = ClientConfig::load("../cfg/simple-client.json")
        .expect("load simple client config");
    let server = Server::new(server_cfg, false, 0).await.expect("start server");
    client_cfg.addrs[0].0 = *server.local_addr();
    client_cfg.detach();
    let paddr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let w = ResolverWrite::new(
        client_cfg.clone(),
        DesiredAuth::Anonymous,
        paddr,
        PublisherPriority::Normal,
    )
    .unwrap();
    let r = ResolverRead::new(client_cfg, DesiredAuth::Anonymous);
    let paths = vec![p("/foo/bar"), p("/foo/baz"), p("/app/v0"), p("/app/v1")];
    let flags = Some(PublishFlags::USE_EXISTING.bits());
    w.publish_with_flags(paths.iter().map(|p| (p.clone(), flags))).await.unwrap();
    let (publishers, mut resolved) = r.resolve(paths.clone()).await.unwrap();
    for r in resolved.drain(..) {
        let r = r.unwrap();
        assert_eq!(r.publishers.len(), 1);
        let key = PublisherKey::new(r.resolver, r.publishers[0].id);
        let pb = publishers.get(&key).unwrap();
        assert_eq!(pb.addr, paddr);
    }
    let mut l = r.list(p("/")).await.unwrap();
    l.sort();
    assert_eq!(&**l, &[p("/app"), p("/foo")]);
    let mut l = r.list(p("/foo")).await.unwrap();
    l.sort();
    assert_eq!(&**l, &[p("/foo/bar"), p("/foo/baz")]);
    let mut l = r.list(p("/app")).await.unwrap();
    l.sort();
    assert_eq!(&**l, &[p("/app/v0"), p("/app/v1")]);
    drop(server)
}

#[tokio::test(flavor = "multi_thread")]
async fn publish_default() {
    let _ = env_logger::try_init();
    let server_cfg = ServerConfig::load("../cfg/simple-server.json")
        .expect("load simple server config");
    let mut client_cfg = ClientConfig::load("../cfg/simple-client.json")
        .expect("load simple client config");
    let server = Server::new(server_cfg, false, 0).await.expect("start server");
    client_cfg.addrs[0].0 = *server.local_addr();
    client_cfg.detach();
    let paddr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let w = ResolverWrite::new(
        client_cfg.clone(),
        DesiredAuth::Anonymous,
        paddr,
        PublisherPriority::Normal,
    )
    .unwrap();
    let r = ResolverRead::new(client_cfg, DesiredAuth::Anonymous);
    let defaults = [
        p("/default"),
        p("/default0"),
        p("/default1"),
        p("/default2"),
        p("/default3"),
        p("/default4"),
        p("/default5"),
        p("/default6"),
        p("/default7"),
        p("/default8"),
    ];
    w.publish_default(defaults.iter().cloned()).await.unwrap();
    let paths = vec![p("/default/foo/bar"), p("/default/foo/baz")];
    let (publishers, mut resolved) = r.resolve(paths.clone()).await.unwrap();
    for r in resolved.drain(..) {
        let r = r.unwrap();
        assert_eq!(r.publishers.len(), 1);
        let key = PublisherKey::new(r.resolver, r.publishers[0].id);
        let pb = publishers.get(&key).unwrap();
        assert_eq!(pb.addr, paddr);
    }
    let l = r.list(p("/")).await.unwrap();
    assert_eq!(&**l, &defaults);
    w.clear().await.unwrap();
    let (_, mut resolved) = r.resolve(paths.clone()).await.unwrap();
    for r in resolved.drain(..) {
        assert_eq!(r.unwrap().publishers.len(), 0);
    }
    let l = r.list(p("/")).await.unwrap();
    assert_eq!(&**l, &[]);
    drop(server)
}

/// The clusters in `../cfg/complex-*.json`.
struct Ctx {
    _servers: Vec<Server>,
    cfg_local: ClientConfig,
    cfg_root: ClientConfig,
    cfg_huge0: ClientConfig,
    cfg_huge1: ClientConfig,
    cfg_huge1_sub: ClientConfig,
}

impl Ctx {
    fn random_server(&self) -> ClientConfig {
        match rng().random_range(0. ..=1.) {
            n if n >= 0. && n <= 0.20 => self.cfg_root.clone(),
            n if n > 0.20 && n <= 0.40 => self.cfg_huge0.clone(),
            n if n > 0.40 && n <= 0.60 => self.cfg_huge1.clone(),
            n if n > 0.60 && n <= 0.80 => self.cfg_huge1_sub.clone(),
            _ => self.cfg_local.clone(),
        }
    }

    async fn new() -> Ctx {
        Self::with_writer_ttl(120).await
    }

    /// The servers forget a publisher they have not heard from in `ttl`
    /// seconds.
    async fn with_writer_ttl(ttl: u64) -> Ctx {
        const CLUSTERS: [&str; 5] = ["local", "root", "huge0", "huge1", "huge1-sub"];
        let read = |cluster: &str, side: &str| {
            std::fs::read_to_string(format!("../cfg/complex-{cluster}-{side}.json"))
                .unwrap()
        };
        // each address the files give a server, and the free one it gets
        let mut listeners = vec![];
        for cluster in CLUSTERS {
            let cfg = ClientConfig::parse(&read(cluster, "client")).unwrap();
            for (addr, _) in cfg.addrs {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                listeners.push((addr, listener));
            }
        }
        let read = |cluster: &str, side: &str| {
            listeners.iter().fold(read(cluster, side), |cfg, (addr, listener)| {
                let free = listener.local_addr().unwrap();
                cfg.replace(&format!("\"{addr}\""), &format!("\"{free}\""))
            })
        };
        let servers = CLUSTERS.map(|c| {
            let ttl = format!("\"writer_ttl\": {ttl}");
            let cfg = read(c, "server").replace("\"writer_ttl\": 120", &ttl);
            assert!(cfg.contains(&ttl));
            ServerConfig::parse(&cfg).unwrap()
        });
        let [cfg_local, cfg_root, cfg_huge0, cfg_huge1, cfg_huge1_sub] =
            CLUSTERS.map(|c| ClientConfig::parse(&read(c, "client")).unwrap());
        let mut listeners = listeners.into_iter().map(|(_, listener)| listener);
        let mut _servers = vec![];
        for cfg in servers {
            for id in 0..cfg.member_servers.len() {
                let listener = listeners.next();
                _servers
                    .push(Server::start(cfg.clone(), false, id, listener).await.unwrap());
            }
        }
        Ctx { _servers, cfg_local, cfg_root, cfg_huge0, cfg_huge1, cfg_huge1_sub }
    }

    /// Wait until every server that holds one of `paths` has it published
    /// by exactly `addrs`. Publishing returns once one of them has it.
    async fn settled(&self, paths: &[Path], addrs: &[SocketAddr]) {
        let deadline = time::Instant::now() + Duration::from_secs(20);
        for path in paths {
            let cluster = [
                &self.cfg_local,
                &self.cfg_root,
                &self.cfg_huge0,
                &self.cfg_huge1,
                &self.cfg_huge1_sub,
            ]
            .into_iter()
            .filter(|c| Path::is_parent(&c.base, path))
            .max_by_key(|c| c.base.len())
            .unwrap();
            for member in &cluster.addrs {
                let mut cfg = cluster.clone();
                cfg.addrs = vec![member.clone()];
                let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
                loop {
                    let (publishers, res) = r.resolve([path.clone()]).await.unwrap();
                    let res = res[0].as_ref().unwrap();
                    let mut have = res
                        .publishers
                        .iter()
                        .map(|p| publishers[&PublisherKey::new(res.resolver, p.id)].addr)
                        .collect::<Vec<_>>();
                    have.sort();
                    if have == addrs {
                        break;
                    }
                    if time::Instant::now() >= deadline {
                        panic!("{} has {path} at {have:?}, not {addrs:?}", member.0)
                    }
                    time::sleep(Duration::from_millis(5)).await
                }
            }
        }
    }
}

async fn check_list(local: bool, r: &ResolverRead) {
    let mut l = r.list(p("/")).await.unwrap();
    l.sort();
    if local {
        assert_eq!(&*l, &[p("/app"), p("/local"), p("/tmp")]);
    } else {
        assert_eq!(&*l, &[p("/app"), p("/tmp")]);
    }
    if local {
        let mut l = r.list(p("/local")).await.unwrap();
        l.sort();
        assert_eq!(&*l, &[p("/local/bar"), p("/local/foo")])
    }
    let mut l = r.list(p("/tmp")).await.unwrap();
    l.sort();
    assert_eq!(&*l, &[p("/tmp/x"), p("/tmp/y"), p("/tmp/z")]);
    let mut l = r.list(p("/app")).await.unwrap();
    l.sort();
    assert_eq!(&*l, &[p("/app/huge0"), p("/app/huge1")]);
    let mut l = r.list(p("/app/huge0")).await.unwrap();
    l.sort();
    assert_eq!(&*l, &[p("/app/huge0/x"), p("/app/huge0/y"), p("/app/huge0/z")]);
    let mut l = r.list(p("/app/huge1")).await.unwrap();
    l.sort();
    assert_eq!(
        &*l,
        &[p("/app/huge1/sub"), p("/app/huge1/x"), p("/app/huge1/y"), p("/app/huge1/z")]
    );
    let mut l = r.list(p("/app/huge1/sub")).await.unwrap();
    l.sort();
    assert_eq!(
        &*l,
        &[p("/app/huge1/sub/x"), p("/app/huge1/sub/y"), p("/app/huge1/sub/z")]
    );
    let pat = Glob::new(literal!("/app/huge*/*")).unwrap();
    let pset = GlobSet::new(true, iter::once(pat)).unwrap();
    let mut l = Vec::new();
    for mut b in r.list_matching(&pset).await.unwrap().drain(..) {
        l.extend(b.drain(..));
    }
    l.sort();
    assert_eq!(
        &*l,
        &[
            p("/app/huge0/x"),
            p("/app/huge0/y"),
            p("/app/huge0/z"),
            p("/app/huge1/x"),
            p("/app/huge1/y"),
            p("/app/huge1/z")
        ]
    );
}

async fn check_resolve(
    ctx: &Ctx,
    r: &ResolverRead,
    paths: &[Path],
    addrs: &[SocketAddr],
) {
    let (publishers, mut answer) = r.resolve(paths.iter().cloned()).await.unwrap();
    let mut i = 0;
    for (p, r) in paths.iter().zip(answer.drain(..)) {
        let r = r.unwrap();
        let mut r_addrs = r
            .publishers
            .iter()
            .map(|pr| publishers[&PublisherKey::new(r.resolver, pr.id)].addr)
            .collect::<Vec<_>>();
        r_addrs.sort();
        assert_eq!(r_addrs.len(), addrs.len());
        assert_eq!(r_addrs, addrs);
        assert!(publishers.values().all(|p| p.target_auth == TargetAuth::Anonymous));
        match p.as_ref() {
            "/tmp/x" | "/tmp/y" | "/tmp/z" => assert!(
                r.resolver == ctx.cfg_root.addrs[0].0
                    || r.resolver == ctx.cfg_root.addrs[1].0
            ),
            "/app/huge0/x" | "/app/huge0/y" | "/app/huge0/z" => assert!(
                r.resolver == ctx.cfg_huge0.addrs[0].0
                    || r.resolver == ctx.cfg_huge0.addrs[1].0
            ),
            "/app/huge1/x" | "/app/huge1/y" | "/app/huge1/z" => assert!(
                r.resolver == ctx.cfg_huge1.addrs[0].0
                    || r.resolver == ctx.cfg_huge1.addrs[1].0
            ),
            "/app/huge1/sub/x" | "/app/huge1/sub/y" | "/app/huge1/sub/z" => assert!(
                r.resolver == ctx.cfg_huge1_sub.addrs[0].0
                    || r.resolver == ctx.cfg_huge1_sub.addrs[1].0
            ),
            "/local/foo" | "/local/bar" => {
                assert_eq!(r.resolver, ctx.cfg_local.addrs[0].0)
            }
            p => unreachable!("unexpected path {}", p),
        }
        i += 1
    }
    assert_eq!(i, paths.len());
}

/// `/local` is below `/app/huge1/sub`, which is below `/app/huge1`, which
/// is below the root, and each refers to the one above it as `/`.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_several_levels_down_asks_every_cluster_above_it() {
    let _ = env_logger::try_init();
    let ctx = Ctx::new().await;
    let addrs = ["127.0.0.1:5543".parse().unwrap()];
    let paths = [p("/app/huge0/x"), p("/app/huge1/x"), p("/tmp/x")];
    let w = ResolverWrite::new(
        ctx.cfg_root.clone(),
        DesiredAuth::Anonymous,
        addrs[0],
        PublisherPriority::Normal,
    )
    .unwrap();
    w.publish(paths.iter().cloned()).await.unwrap();
    ctx.settled(&paths, &addrs).await;
    let r = ResolverRead::new(ctx.cfg_local.clone(), DesiredAuth::Anonymous);
    let all = Glob::new(literal!("/**")).unwrap();
    let all = GlobSet::new(true, iter::once(all)).unwrap();
    for _ in 0..50 {
        for found in future::join_all((0..8).map(|_| r.list_matching(&all))).await {
            let mut found = found.unwrap();
            let mut found = found
                .drain(..)
                .flat_map(|mut b| b.drain(..).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            found.sort();
            assert_eq!(found, paths);
        }
    }
}

/// Asked for changes, a reader has to hear from every cluster above it,
/// or it says nothing changed when something did.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_several_levels_down_hears_of_changes_in_every_cluster_above_it() {
    let _ = env_logger::try_init();
    let ctx = Ctx::new().await;
    let addrs = ["127.0.0.1:5543".parse().unwrap()];
    let w = ResolverWrite::new(
        ctx.cfg_root.clone(),
        DesiredAuth::Anonymous,
        addrs[0],
        PublisherPriority::Normal,
    )
    .unwrap();
    let r = ResolverRead::new(ctx.cfg_local.clone(), DesiredAuth::Anonymous);
    let mut trackers = [(); 8].map(|()| ChangeTracker::new(p("/")));
    for i in 0..20 {
        let path = Path::from(format!("/tmp/{i}"));
        w.publish([path.clone()]).await.unwrap();
        ctx.settled(&[path], &addrs).await;
        let checks = trackers.iter_mut().map(|t| r.check_changed(t));
        for changed in future::join_all(checks).await {
            assert!(changed.unwrap());
        }
    }
}

/// Publishing something higher up must not cost a writer what it holds on
/// the clusters it passes on the way.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_several_levels_down_keeps_what_it_published_on_the_way_up() {
    const TTL: u64 = 2;
    let _ = env_logger::try_init();
    let ctx = Ctx::with_writer_ttl(TTL).await;
    let addrs = ["127.0.0.1:5543".parse().unwrap()];
    let paths = [p("/app/huge1/sub/x"), p("/app/huge1/x"), p("/tmp/x")];
    let w = ResolverWrite::new(
        ctx.cfg_local.clone(),
        DesiredAuth::Anonymous,
        addrs[0],
        PublisherPriority::Normal,
    )
    .unwrap();
    for path in &paths {
        w.publish([path.clone()]).await.unwrap();
        ctx.settled(&[path.clone()], &addrs).await;
    }
    time::sleep(Duration::from_secs(3 * TTL)).await;
    ctx.settled(&paths, &addrs).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publish_resolve_complex() {
    let _ = env_logger::try_init();
    let ctx = Ctx::new().await;
    let waddrs =
        vec!["127.0.0.1:5543".parse().unwrap(), "127.0.0.1:5544".parse().unwrap()];
    let paths = [
        "/tmp/x",
        "/tmp/y",
        "/tmp/z",
        "/app/huge0/x",
        "/app/huge0/y",
        "/app/huge0/z",
        "/app/huge1/x",
        "/app/huge1/y",
        "/app/huge1/z",
        "/app/huge1/sub/x",
        "/app/huge1/sub/y",
        "/app/huge1/sub/z",
    ]
    .iter()
    .map(|r| Path::from(*r))
    .collect::<Vec<_>>();
    let local_paths =
        ["/local/foo", "/local/bar"].iter().map(|r| Path::from(*r)).collect::<Vec<_>>();
    let mut ct_root = ChangeTracker::new(Path::from("/"));
    let mut ct_app = ChangeTracker::new(Path::from("/app"));
    let r_root = ResolverRead::new(ctx.cfg_root.clone(), DesiredAuth::Anonymous);
    assert!(r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(r_root.check_changed(&mut ct_app).await.unwrap());
    let w0 = ResolverWrite::new(
        ctx.random_server(),
        DesiredAuth::Anonymous,
        waddrs[0],
        PublisherPriority::Normal,
    )
    .unwrap();
    let w1 = ResolverWrite::new(
        ctx.random_server(),
        DesiredAuth::Anonymous,
        waddrs[1],
        PublisherPriority::Normal,
    )
    .unwrap();
    w0.publish(paths.iter().cloned()).await.unwrap();
    let wl = ResolverWrite::new(
        ctx.cfg_local.clone(),
        DesiredAuth::Anonymous,
        waddrs[0],
        PublisherPriority::Normal,
    )
    .unwrap();
    wl.publish(local_paths.iter().cloned()).await.unwrap();
    ctx.settled(&paths, &waddrs[..1]).await;
    ctx.settled(&local_paths, &waddrs[..1]).await;
    assert!(r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(r_root.check_changed(&mut ct_app).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_app).await.unwrap());
    check_list(false, &r_root).await;
    check_resolve(&ctx, &r_root, &paths, &[waddrs[0]][..]).await;
    w1.publish(paths.iter().cloned()).await.unwrap();
    ctx.settled(&paths, &waddrs).await;
    assert!(r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(r_root.check_changed(&mut ct_app).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_app).await.unwrap());
    check_list(false, &r_root).await;
    check_resolve(&ctx, &r_root, &paths, &waddrs).await;
    let r_local = ResolverRead::new(ctx.cfg_local.clone(), DesiredAuth::Anonymous);
    check_list(true, &r_local).await;
    check_resolve(&ctx, &r_local, &paths, &waddrs).await;
    check_resolve(&ctx, &r_local, &local_paths, &[waddrs[0]]).await;
    let r_huge0 = ResolverRead::new(ctx.cfg_huge0.clone(), DesiredAuth::Anonymous);
    check_list(false, &r_huge0).await;
    check_resolve(&ctx, &r_huge0, &paths, &waddrs).await;
    let r_huge1 = ResolverRead::new(ctx.cfg_huge1.clone(), DesiredAuth::Anonymous);
    check_list(false, &r_huge1).await;
    check_resolve(&ctx, &r_huge1, &paths, &waddrs).await;
    let r_huge1_sub =
        ResolverRead::new(ctx.cfg_huge1_sub.clone(), DesiredAuth::Anonymous);
    check_list(false, &r_huge1_sub).await;
    check_resolve(&ctx, &r_huge1_sub, &paths, &waddrs).await;
    assert!(!r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_app).await.unwrap());
    w0.unpublish(paths.iter().cloned()).await.unwrap();
    ctx.settled(&paths, &waddrs[1..]).await;
    assert!(r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_root).await.unwrap());
    assert!(r_root.check_changed(&mut ct_app).await.unwrap());
    assert!(!r_root.check_changed(&mut ct_app).await.unwrap());
    check_list(false, &r_root).await;
    check_resolve(&ctx, &r_root, &paths, &[waddrs[1]][..]).await;
    check_list(false, &r_huge1_sub).await;
    check_resolve(&ctx, &r_huge1_sub, &paths, &[waddrs[1]][..]).await;
    check_list(false, &r_huge1).await;
    check_resolve(&ctx, &r_huge1, &paths, &[waddrs[1]][..]).await;
    check_list(false, &r_huge0).await;
    check_resolve(&ctx, &r_huge0, &paths, &[waddrs[1]][..]).await;
}
