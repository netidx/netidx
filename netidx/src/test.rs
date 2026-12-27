#[cfg(unix)]
mod kdc;

/// Run a test again in a process of its own, for one that reads or changes what
/// the whole process shares, or can hang it. `before` is shell that sets that
/// process up. True in that process, false in this one once it has passed there.
#[cfg(unix)]
pub(crate) fn alone(test: &str, before: &str) -> bool {
    const ALONE: &str = "NETIDX_TEST_ALONE";
    if std::env::var_os(ALONE).is_some_and(|t| t == test) {
        return true;
    }
    let out = std::process::Command::new("sh")
        .arg("-c")
        .arg(format!("{before} exec \"$0\" \"$@\""))
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(ALONE, test)
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && said.contains("1 passed"),
        "{said}{}",
        String::from_utf8_lossy(&out.stderr)
    );
    false
}

mod resolver {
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
                    _servers.push(
                        Server::start(cfg.clone(), false, id, listener).await.unwrap(),
                    );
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
                            .map(|p| {
                                publishers[&PublisherKey::new(res.resolver, p.id)].addr
                            })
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
            &[
                p("/app/huge1/sub"),
                p("/app/huge1/x"),
                p("/app/huge1/y"),
                p("/app/huge1/z")
            ]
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
        let local_paths = ["/local/foo", "/local/bar"]
            .iter()
            .map(|r| Path::from(*r))
            .collect::<Vec<_>>();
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
}

/// What a publisher owes each member of its resolver cluster, and what it
/// must do to make good on that after one of them has been out of touch.
///
/// A resolver holds a publisher's records only as long as the publisher keeps
/// talking to it, and it is the *publisher* that knows the truth. So every
/// write connection has to be able to reconstruct the whole picture on
/// reconnect. These tests pin that contract.
pub(crate) mod republish {
    pub(crate) mod hammer;

    use crate::{
        config::{
            Config as ClientConfig, DefaultAuthMech, file as cfile, watch::POLL_INTERVAL,
        },
        path::Path,
        publisher::{BindCfg, Publisher, PublisherBuilder},
        resolver_client::{DesiredAuth, ResolverRead, ResolverWrite},
        resolver_server::{
            Server,
            config::{Config as ServerConfig, PMap, ReadGate, file as sfile},
        },
        testing::free_port,
    };
    use arcstr::{ArcStr, literal};
    use netidx_netproto::resolver::PublisherPriority;
    use std::{
        collections::{BTreeSet, HashMap},
        iter,
        net::{IpAddr, Ipv4Addr, SocketAddr},
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::Duration,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{
            TcpListener, TcpStream,
            tcp::{OwnedReadHalf, OwnedWriteHalf},
        },
        sync::watch,
        task, time,
    };

    fn p(s: &str) -> Path {
        Path::from(String::from(s))
    }

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    fn members(ports: &[u16], writer_ttl: u64) -> Vec<sfile::MemberServer> {
        ports
            .iter()
            .map(|port| {
                sfile::MemberServerBuilder::default()
                    .addr(addr(*port))
                    .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
                    .auth(sfile::Auth::Anonymous)
                    .writer_ttl(writer_ttl)
                    .build()
                    .unwrap()
            })
            .collect()
    }

    fn server_cfg_file(ports: &[u16], writer_ttl: u64) -> sfile::Config {
        sfile::ConfigBuilder::default()
            .member_servers(members(ports, writer_ttl))
            .build()
            .unwrap()
    }

    /// The same cluster, with the *second* member's read gate set.
    fn gated_cfg_file(ports: &[u16], gate: ReadGate) -> sfile::Config {
        let mut members = members(ports, 120);
        members[1].read_gated = gate;
        sfile::ConfigBuilder::default().member_servers(members).build().unwrap()
    }

    /// A resolver at `/` that refers everything under `/eu` to `eu`. The ttl
    /// is what makes an edit reach a client that has already been told where
    /// `/eu` lives — without one, referrals are cached forever.
    fn root_cfg_file(root: u16, eu: &[u16]) -> sfile::Config {
        sfile::ConfigBuilder::default()
            .member_servers(members(&[root], 120))
            .children(vec![sfile::Referral {
                path: arcstr::ArcStr::from("/eu"),
                ttl: Some(1),
                addrs: eu
                    .iter()
                    .map(|port| (addr(*port), sfile::RefAuth::Anonymous))
                    .collect(),
            }])
            .build()
            .unwrap()
    }

    fn client_cfg_file(addrs: &[SocketAddr]) -> cfile::Config {
        cfile::ConfigBuilder::default()
            .addrs(addrs.iter().map(|a| (*a, cfile::Auth::Anonymous)).collect::<Vec<_>>())
            .default_auth(DefaultAuthMech::Anonymous)
            .build()
            .unwrap()
    }

    fn client_cfg(addrs: &[SocketAddr]) -> ClientConfig {
        ClientConfig::from_file(client_cfg_file(addrs)).unwrap()
    }

    /// Write a client config the way the admin agent does — to a temporary
    /// file, then renamed into place — so a reader can never see a partial
    /// one.
    /// Replace the client config as every netidx writer does: by rename,
    /// settling past the coarse clock that stamps the file, so the next
    /// write's modification time differs (`crate::config_file`).
    fn write_client_cfg(path: &std::path::Path, addrs: &[SocketAddr]) {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_string(&client_cfg_file(addrs)).unwrap())
            .unwrap();
        std::fs::rename(&tmp, path).unwrap();
        std::thread::sleep(netidx_core::utils::FS_TIMESTAMP_SETTLE);
    }

    /// Start member `id`, retrying while a previous incarnation's listener is
    /// still winding down: `Server`'s stop is signalled from `Drop` and
    /// completes on another task.
    async fn start(cfg: sfile::Config, id: usize) -> Server {
        start_with(cfg, false, id).await
    }

    async fn start_with(cfg: sfile::Config, delay_reads: bool, id: usize) -> Server {
        let cfg = ServerConfig::from_file(cfg).unwrap();
        let deadline = time::Instant::now() + Duration::from_secs(10);
        loop {
            match Server::new(cfg.clone(), delay_reads, id).await {
                Ok(s) => break s,
                Err(e) => {
                    if time::Instant::now() >= deadline {
                        panic!("member {id} would not start: {e}")
                    }
                    time::sleep(Duration::from_millis(50)).await
                }
            }
        }
    }

    async fn start_member(ports: &[u16], writer_ttl: u64, id: usize) -> Server {
        start(server_cfg_file(ports, writer_ttl), id).await
    }

    fn writer(addrs: &[SocketAddr]) -> ResolverWrite {
        ResolverWrite::new(
            client_cfg(addrs),
            DesiredAuth::Anonymous,
            "127.0.0.1:1".parse().unwrap(),
            PublisherPriority::Normal,
        )
        .unwrap()
    }

    /// A reader pointed at exactly one member, so a test can ask what that
    /// member individually believes rather than what the cluster answers.
    fn reader(addr: SocketAddr) -> ResolverRead {
        ResolverRead::new(client_cfg(&[addr]), DesiredAuth::Anonymous)
    }

    async fn published(r: &ResolverRead, paths: &[Path]) -> BTreeSet<Path> {
        match r.resolve(paths.iter().cloned()).await {
            Err(_) => BTreeSet::new(),
            Ok((_, mut res)) => paths
                .iter()
                .cloned()
                .zip(res.drain(..))
                .filter(|(_, r)| {
                    r.as_ref().map(|r| r.publishers.len() > 0).unwrap_or(false)
                })
                .map(|(p, _)| p)
                .collect(),
        }
    }

    /// Wait until `r` reports exactly `want` among `probe`, then return. The
    /// set is compared exactly in both directions so a stale record left
    /// behind fails as loudly as a missing one.
    async fn converges_to(who: &str, r: &ResolverRead, probe: &[Path], want: &[Path]) {
        let want = want.iter().cloned().collect::<BTreeSet<Path>>();
        let deadline = time::Instant::now() + Duration::from_secs(20);
        loop {
            let have = published(r, probe).await;
            if have == want {
                return;
            }
            if time::Instant::now() >= deadline {
                let missing = want.difference(&have).collect::<Vec<_>>();
                let stale = have.difference(&want).collect::<Vec<_>>();
                panic!("{who} never converged; missing {missing:?}, stale {stale:?}")
            }
            time::sleep(Duration::from_millis(100)).await
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Link {
        Up,
        /// New connections are refused and live ones are killed, but the
        /// resolver behind the proxy keeps everything it knows about us.
        Cut,
        /// Connections are accepted and then ignored, so the client stalls in
        /// its handshake for a hello timeout instead of failing fast — long
        /// enough to fall behind everything else the publisher is doing.
        BlackHole,
        /// `BlackHole`, and live connections stay open and carry nothing.
        Frozen,
    }

    /// A pass-through TCP proxy in front of one member. Dropping a `Server`
    /// also drops everything it knows; this cuts the *link* instead, which is
    /// the only way to reach the reconnect paths that have to reconcile
    /// against a resolver still holding our old records.
    struct Proxy {
        addr: SocketAddr,
        link: watch::Sender<Link>,
        /// how late everything arrives, in milliseconds
        delay: Arc<AtomicU64>,
        /// Held by every forwarding task, so `set` can tell when they are all
        /// gone. Without this a test that cuts the link and immediately sends
        /// something can have it arrive anyway, through a connection that has
        /// been told to die but hasn't yet.
        forwarding: Arc<()>,
    }

    async fn forward(
        mut from: OwnedReadHalf,
        mut to: OwnedWriteHalf,
        mut link: watch::Receiver<Link>,
        delay: &AtomicU64,
    ) -> std::io::Result<()> {
        let mut buf = vec![0; 64 * 1024];
        loop {
            let n = from.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }
            let ms = delay.load(Ordering::Relaxed);
            if ms > 0 {
                time::sleep(Duration::from_millis(ms)).await
            }
            let Ok(state) = link.wait_for(|l| *l != Link::Frozen).await.map(|s| *s)
            else {
                return Ok(());
            };
            if state != Link::Up {
                return Ok(());
            }
            to.write_all(&buf[..n]).await?
        }
    }

    impl Proxy {
        async fn new(target: SocketAddr) -> Proxy {
            Self::at(addr(free_port()), target).await
        }

        async fn at(at: SocketAddr, target: SocketAddr) -> Proxy {
            let listener = TcpListener::bind(at).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = watch::channel(Link::Up);
            let forwarding = Arc::new(());
            let delay = Arc::new(AtomicU64::new(0));
            let late = delay.clone();
            // Weak, so the only strong references are the `Proxy` itself and
            // the tasks actually carrying traffic. Otherwise the accept loop's
            // own clone would keep the count above one forever.
            let token = Arc::downgrade(&forwarding);
            task::spawn(async move {
                let mut proxy = rx.clone();
                loop {
                    let client = tokio::select! {
                        _ = proxy.wait_for(|_| false) => break,
                        client = listener.accept() => client,
                    };
                    let Ok((client, _)) = client else { break };
                    let mut link = rx.clone();
                    let state = *link.borrow_and_update();
                    match state {
                        Link::Cut => (),
                        Link::BlackHole | Link::Frozen => {
                            task::spawn(async move {
                                let _client = client;
                                let _ = link.wait_for(|l| *l != state).await;
                            });
                        }
                        Link::Up => {
                            let Some(token) = token.upgrade() else { break };
                            let late = late.clone();
                            task::spawn(async move {
                                let _token = token;
                                let Ok(server) = TcpStream::connect(target).await else {
                                    return;
                                };
                                let (cr, cw) = client.into_split();
                                let (sr, sw) = server.into_split();
                                let dead = |l: &Link| match l {
                                    Link::Up | Link::Frozen => false,
                                    Link::Cut | Link::BlackHole => true,
                                };
                                tokio::select! {
                                    _ = forward(cr, sw, link.clone(), &late) => (),
                                    _ = forward(sr, cw, link.clone(), &late) => (),
                                    _ = link.wait_for(dead) => (),
                                }
                            });
                        }
                    }
                }
            });
            Proxy { addr, link: tx, delay, forwarding }
        }

        fn delay(&self, ms: u64) {
            self.delay.store(ms, Ordering::Relaxed)
        }

        /// Change the link state and, when that means "stop carrying traffic",
        /// wait until it really has stopped. New connections in `Cut` are
        /// dropped and in `BlackHole` never forward, so neither can keep this
        /// waiting.
        async fn set(&self, link: Link) {
            self.link.send_replace(link);
            if link == Link::Cut || link == Link::BlackHole {
                while Arc::strong_count(&self.forwarding) > 1 {
                    time::sleep(Duration::from_millis(10)).await
                }
            }
        }
    }

    /// Everything the publisher has must end up on a member that comes back,
    /// including paths published while it was unreachable. A member that
    /// missed an update has no other way to learn about it — the publisher
    /// sends deltas and nothing replays them.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_returning_member_gets_the_whole_publish_set() {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let b = start_member(&ports, 120, 1).await;
        let w = writer(&[addr(ports[0]), addr(ports[1])]);
        let rb = reader(addr(ports[1]));
        let before = vec![p("/t/one"), p("/t/two"), p("/t/three")];
        w.publish(before.iter().cloned()).await.unwrap();
        converges_to("b", &rb, &before, &before).await;
        drop(b);
        // The first of these is attempted while b's connection is still
        // nominally alive, the second after it has been marked dead. Those are
        // different paths through the write connection, and both have to end
        // with the path on b once it is back.
        let during = vec![p("/t/four"), p("/t/five")];
        for path in during.iter() {
            let _ = w.publish(iter::once(path.clone())).await;
        }
        let _b = start_member(&ports, 120, 1).await;
        // Give b's connection a reason to reconnect.
        let _ = w.publish(iter::once(p("/t/six"))).await;
        let all = before
            .iter()
            .chain(during.iter())
            .cloned()
            .chain(iter::once(p("/t/six")))
            .collect::<Vec<_>>();
        converges_to("b", &rb, &all, &all).await;
    }

    /// A connection that falls far enough behind the publisher to be dropped
    /// from the broadcast has to recover the batches it never saw. It is the
    /// same requirement as the test above, reached by a different route: one
    /// slow member must not end up permanently missing paths.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_connection_that_falls_behind_recovers_what_it_missed() {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let _b = start_member(&ports, 120, 1).await;
        let proxy = Proxy::new(addr(ports[1])).await;
        let w = writer(&[addr(ports[0]), proxy.addr]);
        let rb = reader(addr(ports[1]));
        let first = vec![p("/t/first")];
        w.publish(first.iter().cloned()).await.unwrap();
        converges_to("b", &rb, &first, &first).await;
        // Stall b's connection in a handshake, then run far enough ahead of it
        // that the broadcast drops what it hasn't consumed.
        proxy.set(Link::BlackHole).await;
        let many = (0..150).map(|i| p(&format!("/t/many/{i}"))).collect::<Vec<_>>();
        for path in many.iter() {
            let _ = w.publish(iter::once(path.clone())).await;
        }
        proxy.set(Link::Up).await;
        let _ = w.publish(iter::once(p("/t/last"))).await;
        let all = first
            .iter()
            .chain(many.iter())
            .cloned()
            .chain(iter::once(p("/t/last")))
            .collect::<Vec<_>>();
        converges_to("b", &rb, &all, &all).await;
    }

    /// A publisher must start using a member added to its config, with
    /// everything it already has, and without being restarted. This is what
    /// the whole config-following change is for.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_publisher_takes_up_a_member_added_to_its_config() {
        let _ = env_logger::try_init();
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("client.json");
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let _b = start_member(&ports, 120, 1).await;
        write_client_cfg(&cfg_path, &[addr(ports[0])]);
        let w = ResolverWrite::new(
            ClientConfig::load(&cfg_path).unwrap(),
            DesiredAuth::Anonymous,
            "127.0.0.1:1".parse().unwrap(),
            PublisherPriority::Normal,
        )
        .unwrap();
        let ra = reader(addr(ports[0]));
        let rb = reader(addr(ports[1]));
        let paths = vec![p("/t/one"), p("/t/two"), p("/t/three")];
        w.publish(paths.iter().cloned()).await.unwrap();
        converges_to("a", &ra, &paths, &paths).await;
        // b is in the cluster but not in this publisher's config, so it must
        // have nothing — otherwise the assertion below proves nothing.
        assert!(published(&rb, &paths).await.is_empty());
        write_client_cfg(&cfg_path, &[addr(ports[0]), addr(ports[1])]);
        converges_to("b", &rb, &paths, &paths).await;
    }

    /// A subscriber must likewise start using a member added to its config,
    /// which is what lets it survive losing the one it had.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_subscriber_takes_up_a_member_added_to_its_config() {
        let _ = env_logger::try_init();
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("client.json");
        let ports = [free_port(), free_port()];
        let a = start_member(&ports, 120, 0).await;
        let _b = start_member(&ports, 120, 1).await;
        write_client_cfg(&cfg_path, &[addr(ports[0])]);
        // Publishes to both members; only the subscriber's view is under test.
        let w = writer(&[addr(ports[0]), addr(ports[1])]);
        let paths = vec![p("/t/one"), p("/t/two")];
        w.publish(paths.iter().cloned()).await.unwrap();
        let r = ResolverRead::new(
            ClientConfig::load(&cfg_path).unwrap(),
            DesiredAuth::Anonymous,
        );
        converges_to("the subscriber", &r, &paths, &paths).await;
        write_client_cfg(&cfg_path, &[addr(ports[0]), addr(ports[1])]);
        // Wait long enough for the change to have been picked up, then take
        // away the only resolver the subscriber was started with.
        time::sleep(POLL_INTERVAL * 5).await;
        drop(a);
        converges_to("the subscriber", &r, &paths, &paths).await;
    }

    /// A resolver must pick up an edited referral from its own config. This
    /// is the other half of the same problem: the administrative plane
    /// rewrites `parent` and `children` when a neighbouring cluster changes,
    /// and until now nothing read them back.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_resolver_picks_up_an_edited_child_referral() {
        let _ = env_logger::try_init();
        let root_port = free_port();
        let eu_ports = [free_port(), free_port()];
        let root = start(root_cfg_file(root_port, &[eu_ports[0]]), 0).await;
        let _eu0 = start_member(&eu_ports, 120, 0).await;
        let _eu1 = start_member(&eu_ports, 120, 1).await;
        // Published only to the member root does *not* refer to yet.
        let w = writer(&[addr(eu_ports[1])]);
        let paths = vec![p("/eu/x")];
        w.publish(paths.iter().cloned()).await.unwrap();
        let r = ResolverRead::new(client_cfg(&[addr(root_port)]), DesiredAuth::Anonymous);
        assert!(published(&r, &paths).await.is_empty());
        let not_applied = root.reload(&root_cfg_file(root_port, &[eu_ports[1]])).await;
        assert_eq!(not_applied.unwrap(), Default::default());
        converges_to("the subscriber", &r, &paths, &paths).await;
    }

    /// Where a child attaches is fixed when the store is built, so a reload
    /// has to say so rather than appear to have worked.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_added_child_is_reported_as_not_applied() {
        let _ = env_logger::try_init();
        let root_port = free_port();
        let eu_port = free_port();
        let root = start(server_cfg_file(&[root_port], 120), 0).await;
        let not_applied =
            root.reload(&root_cfg_file(root_port, &[eu_port])).await.unwrap();
        assert_eq!(not_applied.children_added, vec![p("/eu")]);
        assert!(not_applied.children_removed.is_empty());
        // ...and the other way round.
        let with_child = start(root_cfg_file(free_port(), &[eu_port]), 0).await;
        let not_applied = with_child
            .reload(&server_cfg_file(&[*with_child.local_addr()].map(|a| a.port()), 120))
            .await
            .unwrap();
        assert_eq!(not_applied.children_removed, vec![p("/eu")]);
        assert!(not_applied.children_added.is_empty());
    }

    /// A gated member keeps taking writes and stops answering reads, and
    /// clients fail over to a member that will. This is what lets a replica
    /// be filled before anyone is pointed at it, and a decommissioned one be
    /// taken out of service without being stopped.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_gated_member_takes_writes_but_not_reads() {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let gated = start(gated_cfg_file(&ports, ReadGate::Yes), 1).await;
        assert!(!gated.reads_allowed());
        // The publisher talks to both, including the gated one.
        let w = writer(&[addr(ports[0]), addr(ports[1])]);
        let paths = vec![p("/t/one"), p("/t/two")];
        w.publish(paths.iter().cloned()).await.unwrap();
        // The ungated member answers.
        converges_to("a", &reader(addr(ports[0])), &paths, &paths).await;
        // The gated one took the writes but refuses to talk about them, and a
        // subscriber that knows about both still gets its answer.
        let both = ResolverRead::new(
            client_cfg(&[addr(ports[0]), addr(ports[1])]),
            DesiredAuth::Anonymous,
        );
        converges_to("a subscriber", &both, &paths, &paths).await;
        // Open the gate and the same member starts answering — with the paths
        // it has been quietly accepting all along.
        gated.reload(&gated_cfg_file(&ports, ReadGate::No)).await.unwrap();
        assert!(gated.reads_allowed());
        converges_to("the gated member", &reader(addr(ports[1])), &paths, &paths).await;
    }

    #[test]
    fn a_gate_opens_when_its_deadline_passes() {
        use chrono::{Duration as CDuration, Utc};
        assert!(ReadGate::No.is_open());
        assert!(!ReadGate::Yes.is_open());
        assert!(!ReadGate::Until(Utc::now() + CDuration::seconds(60)).is_open());
        assert!(ReadGate::Until(Utc::now() - CDuration::seconds(1)).is_open());
    }

    /// The running server keeps its gate as the millisecond scale `opens_at`
    /// collapses it to, so the sentinels standing in for `No` and `Yes` have
    /// to stay out of the range a real deadline can reach. chrono's own limits
    /// are the ones that decide it.
    #[test]
    fn no_deadline_can_be_mistaken_for_a_constant_gate() {
        use chrono::{DateTime, Utc};
        assert!(DateTime::<Utc>::MAX_UTC.timestamp_millis() < i64::MAX);
        assert!(DateTime::<Utc>::MIN_UTC.timestamp_millis() > i64::MIN);
    }

    /// A host reports one gate but may hold several member blocks. Whichever
    /// of them refuses reads for longest is the one that can turn a subscriber
    /// away, so that is the one worth reporting.
    #[test]
    fn the_strictest_gate_is_the_one_that_refuses_longest() {
        use chrono::{Duration as CDuration, Utc};
        let soon = ReadGate::Until(Utc::now() + CDuration::seconds(60));
        let later = ReadGate::Until(Utc::now() + CDuration::seconds(600));
        for (a, b, want) in [
            (ReadGate::No, ReadGate::No, ReadGate::No),
            (ReadGate::No, ReadGate::Yes, ReadGate::Yes),
            (ReadGate::No, soon, soon),
            (soon, ReadGate::Yes, ReadGate::Yes),
            (soon, later, later),
        ] {
            assert_eq!(a.strictest(b), want, "{a:?} vs {b:?}");
            assert_eq!(b.strictest(a), want, "{b:?} vs {a:?} (must commute)");
        }
    }

    /// An unpublish that could not be delivered has to be retried, not
    /// forgotten. The member still holds the record — nothing else will ever
    /// remove it before the writer ttl expires.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_undelivered_unpublish_is_retried() {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let _b = start_member(&ports, 120, 1).await;
        let proxy = Proxy::new(addr(ports[1])).await;
        let w = writer(&[addr(ports[0]), proxy.addr]);
        let rb = reader(addr(ports[1]));
        let paths = vec![p("/t/one"), p("/t/two"), p("/t/three")];
        w.publish(paths.iter().cloned()).await.unwrap();
        converges_to("b", &rb, &paths, &paths).await;
        proxy.set(Link::Cut).await;
        let _ = w.unpublish(iter::once(p("/t/two"))).await;
        // Let b's write connection notice the break, and confirm the unpublish
        // really did not land — otherwise the assertion below proves nothing.
        time::sleep(Duration::from_secs(1)).await;
        assert!(published(&rb, &paths).await.contains(&p("/t/two")));
        proxy.set(Link::Up).await;
        let _ = w.publish(iter::once(p("/t/four"))).await;
        converges_to("b", &rb, &paths, &[p("/t/one"), p("/t/three")]).await;
    }

    /// Same contract for `clear`: a member that missed it must not be left
    /// holding the paths the publisher has disowned.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_undelivered_clear_is_retried() {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let _b = start_member(&ports, 120, 1).await;
        let proxy = Proxy::new(addr(ports[1])).await;
        let w = writer(&[addr(ports[0]), proxy.addr]);
        let rb = reader(addr(ports[1]));
        let paths = vec![p("/t/one"), p("/t/two"), p("/t/three")];
        w.publish(paths.iter().cloned()).await.unwrap();
        converges_to("b", &rb, &paths, &paths).await;
        proxy.set(Link::Cut).await;
        let _ = w.clear().await;
        time::sleep(Duration::from_secs(1)).await;
        assert_eq!(published(&rb, &paths).await.len(), paths.len());
        proxy.set(Link::Up).await;
        let _ = w.publish(iter::once(p("/t/four"))).await;
        converges_to("b", &rb, &paths, &[]).await;
    }

    /// A member added to a referred cluster gets what the writer published
    /// there before it joined, as a member added to the writer's own cluster
    /// does.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_member_added_to_a_referred_cluster_gets_what_was_published_there() {
        let _ = env_logger::try_init();
        let root_port = free_port();
        let eu_ports = [free_port(), free_port()];
        let root = start(root_cfg_file(root_port, &[eu_ports[0]]), 0).await;
        let _eu0 = start_member(&eu_ports, 120, 0).await;
        let _eu1 = start_member(&eu_ports, 120, 1).await;
        let w = writer(&[addr(root_port)]);
        let before = p("/eu/before");
        w.publish(iter::once(before.clone())).await.unwrap();
        let eu0 = reader(addr(eu_ports[0]));
        converges_to("eu0", &eu0, &[before.clone()], &[before.clone()]).await;
        let not_applied = root.reload(&root_cfg_file(root_port, &eu_ports)).await;
        assert_eq!(not_applied.unwrap(), Default::default());
        // past the referral's ttl, so the next publish asks root again
        time::sleep(Duration::from_secs(2)).await;
        let after = p("/eu/after");
        w.publish(iter::once(after.clone())).await.unwrap();
        let both = [before, after];
        converges_to("eu1", &reader(addr(eu_ports[1])), &both, &both).await;
    }

    /// A writer publishes under a referral on the cluster the referral names,
    /// so a clear has to reach that cluster as well as the configured one.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_clear_reaches_the_clusters_referrals_led_to() {
        let _ = env_logger::try_init();
        let root_port = free_port();
        let eu_port = free_port();
        let _root = start(root_cfg_file(root_port, &[eu_port]), 0).await;
        let _eu = start_member(&[eu_port], 120, 0).await;
        let w = writer(&[addr(root_port)]);
        let (eu_paths, root_paths) = (vec![p("/eu/x"), p("/eu/y")], vec![p("/t/x")]);
        w.publish(eu_paths.iter().chain(root_paths.iter()).cloned()).await.unwrap();
        let (eu, root) = (reader(addr(eu_port)), reader(addr(root_port)));
        converges_to("eu", &eu, &eu_paths, &eu_paths).await;
        converges_to("root", &root, &root_paths, &root_paths).await;
        w.clear().await.unwrap();
        assert_eq!(published(&eu, &eu_paths).await, BTreeSet::new());
        assert_eq!(published(&root, &root_paths).await, BTreeSet::new());
    }
    // ---- review: suspected bugs, each test fails if the bug is there ----

    fn child(path: &str, port: u16) -> sfile::Referral {
        sfile::Referral {
            path: ArcStr::from(path),
            ttl: Some(3600),
            addrs: vec![(addr(port), sfile::RefAuth::Anonymous)],
        }
    }

    fn cfg_with(
        ports: &[u16],
        ttl: u64,
        parent: Option<sfile::Referral>,
        children: Vec<sfile::Referral>,
    ) -> sfile::Config {
        let mut b = sfile::ConfigBuilder::default();
        b.member_servers(members(ports, ttl)).children(children);
        if let Some(parent) = parent {
            b.parent(parent);
        }
        b.build().unwrap()
    }

    /// `/` was [root, moved]; now `moved` serves /a/b, below a new cluster at /a.
    /// The writer's config is from before.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_below_a_member_that_moved_two_levels_down_is_published() {
        let _ = env_logger::try_init();
        let (root, a, moved) = (free_port(), free_port(), free_port());
        let _servers = [
            start(cfg_with(&[root], 120, None, vec![child("/a", a)]), 0).await,
            start(
                cfg_with(&[a], 120, Some(child("/a", root)), vec![child("/a/b", moved)]),
                0,
            )
            .await,
            start(cfg_with(&[moved], 120, Some(child("/a/b", a)), vec![]), 0).await,
        ];
        let path = [p("/a/b/0")];
        let w = writer(&[addr(root), addr(moved)]);
        w.publish(path.clone()).await.unwrap();
        let r = reader(addr(moved));
        converges_to("moved", &r, &path, &path).await;
        let mut gone = 0;
        for _ in 0..100 {
            gone += published(&r, &path).await.is_empty() as usize;
            time::sleep(Duration::from_millis(20)).await
        }
        assert_eq!(gone, 0, "it was gone {gone} of 100 times")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_publish_overtaken_by_a_clear_is_not_followed_to_another_cluster() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let _servers = [
            start(cfg_with(&[root], 120, None, vec![child("/sub", sub)]), 0).await,
            start(cfg_with(&[sub], 120, Some(child("/sub", root)), vec![]), 0).await,
        ];
        let slow = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_addr = slow.local_addr().unwrap();
        task::spawn(async move {
            while let Ok((mut client, _)) = slow.accept().await {
                task::spawn(async move {
                    time::sleep(Duration::from_millis(300)).await;
                    let mut server = TcpStream::connect(addr(sub)).await?;
                    tokio::io::copy_bidirectional(&mut client, &mut server).await
                });
            }
        });
        let path = [p("/t/x")];
        let w = writer(&[slow_addr]);
        let mut publish = Box::pin(w.publish(path.clone()));
        assert!(futures::poll!(&mut publish).is_pending());
        let (_, cleared) = futures::future::join(publish, w.clear()).await;
        cleared.unwrap();
        time::sleep(Duration::from_millis(300)).await;
        assert_eq!(published(&reader(addr(root)), &path).await, BTreeSet::new());
    }

    /// /sub is served by its own cluster and then, for good, by `/` again.
    #[tokio::test(flavor = "multi_thread")]
    async fn paths_under_a_child_that_was_removed_go_back_to_its_parent() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let mut below = child("/sub", sub);
        below.ttl = Some(1);
        let mut above = child("/sub", root);
        above.ttl = Some(1);
        let with_child = start(cfg_with(&[root], 120, None, vec![below]), 0).await;
        let child = start(cfg_with(&[sub], 120, Some(above), vec![]), 0).await;
        let path = [p("/sub/x")];
        let w = writer(&[addr(root)]);
        w.publish(path.clone()).await.unwrap();
        converges_to("the child", &reader(addr(sub)), &path, &path).await;
        drop(with_child);
        drop(child);
        let _root = start(cfg_with(&[root], 120, None, vec![]), 0).await;
        time::sleep(Duration::from_secs(1)).await;
        for _ in 0..3 {
            let nudge = w.publish([p("/t/x"), p("/sub/y")]);
            let _ = time::timeout(Duration::from_secs(1), nudge).await;
        }
        converges_to("root", &reader(addr(root)), &path, &path).await;
    }

    /// /d is split off `/`: the member that will serve it is restarted last, and
    /// accepts a path under /d while it still serves `/`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_kept_by_a_member_that_then_leaves_follows_it() {
        let _ = env_logger::try_init();
        let (root, moved, sub) = (free_port(), free_port(), free_port());
        let sub_with = |parent: sfile::Referral| {
            start(cfg_with(&[sub], 120, Some(parent), vec![]), 0)
        };
        let mut both = child("/sub", root);
        both.addrs.push((addr(moved), sfile::RefAuth::Anonymous));
        both.ttl = Some(1);
        let old_sub = sub_with(both).await;
        let old_moved =
            start(cfg_with(&[root, moved], 120, None, vec![child("/sub", sub)]), 1).await;
        let children = vec![child("/sub", sub), child("/d", moved)];
        let _root = start(cfg_with(&[root], 120, None, children), 0).await;
        let path = [p("/d/x")];
        let w = writer(&[addr(sub)]);
        w.publish(path.clone()).await.unwrap();
        converges_to("before", &reader(addr(moved)), &path, &path).await;
        let nudge = || async {
            for _ in 0..3 {
                let nudge = w.publish([p("/t/x"), p("/d/y")]);
                let _ = time::timeout(Duration::from_secs(1), nudge).await;
            }
        };
        drop(old_sub);
        let _sub = sub_with(child("/sub", root)).await;
        time::sleep(Duration::from_secs(1)).await;
        nudge().await;
        drop(old_moved);
        let _moved =
            start(cfg_with(&[moved], 120, Some(child("/d", root)), vec![]), 0).await;
        nudge().await;
        converges_to("after", &reader(addr(moved)), &path, &path).await;
    }

    /// The parent is restarted before the child that is to serve /a/b, so for a
    /// while each refers /a/b/x to the other.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_referred_in_circles_during_a_restart_is_published_after_it() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let _root =
            start(cfg_with(&[root], 120, None, vec![child("/a/b", sub)]), 0).await;
        let old =
            start(cfg_with(&[sub], 120, Some(child("/a/b/c", root)), vec![]), 0).await;
        let path = [p("/a/b/x")];
        let w = writer(&[addr(root)]);
        let _ = time::timeout(Duration::from_secs(5), w.publish(path.clone())).await;
        drop(old);
        let _sub =
            start(cfg_with(&[sub], 120, Some(child("/a/b", root)), vec![]), 0).await;
        for _ in 0..3 {
            let nudge = w.publish([p("/t/x"), p("/a/b/y")]);
            let _ = time::timeout(Duration::from_secs(1), nudge).await;
        }
        converges_to("the child", &reader(addr(sub)), &path, &path).await;
    }

    /// 8 clusters, each with a member that is down and one that restarts.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_member_that_is_down_does_not_hold_up_the_others() {
        let _ = env_logger::try_init();
        let late = futures::future::join_all((0..8).map(|_| async {
            let (down, up) = (free_port(), free_port());
            let cfg = || cfg_with(&[down, up], 120, None, vec![]);
            let server = start(cfg(), 1).await;
            let path = [p("/a")];
            let w = writer(&[addr(down), addr(up)]);
            w.publish(path.clone()).await.unwrap();
            drop(server);
            let _server = start(cfg(), 1).await;
            let r = reader(addr(up));
            let back = async {
                while published(&r, &path).await.is_empty() {
                    let nudge = w.publish([p("/b")]);
                    let _ = time::timeout(Duration::from_millis(500), nudge).await;
                }
            };
            time::timeout(Duration::from_secs(4), back).await.is_err()
        }))
        .await;
        let late = late.iter().filter(|l| **l).count();
        assert_eq!(late, 0, "{late} of 8 were not published again within 4 s");
    }

    async fn poke(w: &ResolverWrite) {
        for _ in 0..3 {
            let _ = time::timeout(Duration::from_secs(1), w.publish([p("/t/x")])).await;
        }
    }

    /// More paths than a connection's queue has room for leave a removed child.
    #[tokio::test(flavor = "multi_thread")]
    async fn many_paths_that_move_at_once_all_leave_the_old_member() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let old = start(cfg_with(&[root], 120, None, vec![child("/s", sub)]), 0).await;
        let _sub = start(cfg_with(&[sub], 120, Some(child("/s", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let paths = (0..300).map(|i| p(&format!("/s/{i}"))).collect::<Vec<_>>();
        w.publish(paths.iter().cloned().chain([p("/keep")])).await.unwrap();
        converges_to("before", &reader(addr(sub)), &paths, &paths).await;
        drop(old);
        let _root = start(cfg_with(&[root], 120, None, vec![]), 0).await;
        poke(&w).await;
        converges_to("root", &reader(addr(root)), &paths, &paths).await;
        converges_to("the old child", &reader(addr(sub)), &paths, &[]).await;
    }

    fn child_for_a_second(path: &str, port: u16) -> sfile::Referral {
        sfile::Referral { ttl: Some(1), ..child(path, port) }
    }

    /// The parent serves /a itself again, and the old child is still up.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_that_still_runs_gives_its_paths_back() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let children = vec![child_for_a_second("/a", sub)];
        let old = start(cfg_with(&[root], 120, None, children), 0).await;
        let _sub = start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let path = [p("/a/x")];
        w.publish(path.clone()).await.unwrap();
        drop(old);
        let _root = start_member(&[root], 120, 0).await;
        time::sleep(Duration::from_secs(2)).await;
        poke(&w).await;
        converges_to("root", &reader(addr(root)), &path, &path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_joins_its_parent_shares_its_paths() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let children = vec![child_for_a_second("/a", sub)];
        let old_root = start(cfg_with(&[root], 120, None, children), 0).await;
        let old_sub =
            start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let path = [p("/a/x")];
        w.publish(path.clone()).await.unwrap();
        drop((old_root, old_sub));
        let _root = start_member(&[root, sub], 120, 0).await;
        let _sub = start_member(&[root, sub], 120, 1).await;
        time::sleep(Duration::from_secs(2)).await;
        poke(&w).await;
        converges_to("root", &reader(addr(root)), &path, &path).await;
    }

    /// The client's config and a referral give one server a different auth.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_known_by_two_names_keeps_its_paths() {
        let _ = env_logger::try_init();
        let lost = futures::future::join_all((0..8).map(|_| async {
            let (root, sub) = (free_port(), free_port());
            let mut mount = child("/a", sub);
            mount.addrs = vec![(addr(sub), sfile::RefAuth::Local("/none".into()))];
            let _root = start(cfg_with(&[root], 120, None, vec![mount]), 0).await;
            let _sub =
                start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
            let w = writer(&[addr(root), addr(sub)]);
            let path = [p("/a/x")];
            for _ in 0..3 {
                let publish = w.publish(path.clone());
                let _ = time::timeout(Duration::from_secs(1), publish).await;
            }
            time::sleep(Duration::from_secs(2)).await;
            published(&reader(addr(sub)), &path).await.is_empty()
        }))
        .await;
        let lost = lost.iter().filter(|l| **l).count();
        assert_eq!(lost, 0, "{lost} of 8 are not listed");
    }

    async fn fastest(mut f: impl AsyncFnMut() -> Duration) -> Duration {
        let mut best = Duration::MAX;
        for _ in 0..3 {
            best = best.min(f().await)
        }
        best
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn publishing_to_a_child_takes_time_in_proportion() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let _root = start(cfg_with(&[root], 120, None, vec![child("/a", sub)]), 0).await;
        let _sub = start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
        let time_of = |n: usize| {
            fastest(async move || {
                let w = writer(&[addr(root)]);
                let paths = (0..n).map(|i| p(&format!("/a/{i}"))).collect::<Vec<_>>();
                let start = time::Instant::now();
                w.publish(paths).await.unwrap();
                start.elapsed()
            })
        };
        let (few, many) = (time_of(1_000).await, time_of(8_000).await);
        assert!(many < few * 24, "1000 paths took {few:?}, 8000 took {many:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_publish_does_not_cost_more_the_more_is_published() {
        let _ = env_logger::try_init();
        let port = free_port();
        let _s = start_member(&[port], 120, 0).await;
        let w = writer(&[addr(port)]);
        let a_hundred = || {
            fastest(async || {
                let start = time::Instant::now();
                for i in 0..100 {
                    w.publish([p(&format!("/one/{i}"))]).await.unwrap()
                }
                start.elapsed()
            })
        };
        let few = a_hundred().await;
        w.publish((0..100_000).map(|i| p(&format!("/held/{i}")))).await.unwrap();
        let many = a_hundred().await;
        assert!(many < few * 4, "took {few:?}, and {many:?} with 100000 published");
    }

    #[cfg(target_os = "linux")]
    fn rss_kib() -> Option<usize> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        status.lines().find_map(|line| {
            let rest = line.strip_prefix("VmRSS:")?;
            rest.split_whitespace().next()?.parse::<usize>().ok()
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn rss_kib() -> Option<usize> {
        None
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn bench_write_client_400k_paths() {
        let _ = env_logger::try_init();
        let port = free_port();
        let _s = start_member(&[port], 120, 0).await;
        let w = writer(&[addr(port)]);
        let batches: Vec<Vec<Path>> = (0..40)
            .map(|b| (0..10_000).map(|i| p(&format!("/held/{b}/{i}"))).collect())
            .collect();
        let t0 = time::Instant::now();
        for batch in batches {
            w.publish(batch).await.unwrap();
        }
        let bulk = t0.elapsed();
        let rss_mb = rss_kib().map(|kb| kb as f64 / 1024.0);
        let one_hundred = fastest(async || {
            let start = time::Instant::now();
            for i in 0..100 {
                w.publish([p(&format!("/one/{i}"))]).await.unwrap();
            }
            start.elapsed()
        })
        .await;
        eprintln!(
            "BENCH 400k paths (10k/batch): bulk={bulk:?}, rss={rss_mb:?} MB, 1-publish={:.4} ms",
            one_hundred.as_secs_f64() * 1000.0 / 100.0
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn bench_write_client_200_children() {
        let _ = env_logger::try_init();
        let root_port = free_port();
        let mut child_ports = Vec::with_capacity(200);
        let mut children_cfg = Vec::with_capacity(200);
        for i in 0..200 {
            let cp = free_port();
            child_ports.push(cp);
            children_cfg.push(child(&format!("/c{i}"), cp));
        }
        let _root = start(cfg_with(&[root_port], 120, None, children_cfg), 0).await;
        let mut child_servers = Vec::with_capacity(200);
        for (i, &cp) in child_ports.iter().enumerate() {
            child_servers.push(
                start(
                    cfg_with(
                        &[cp],
                        120,
                        Some(child(&format!("/c{i}"), root_port)),
                        vec![],
                    ),
                    0,
                )
                .await,
            );
        }
        let w = writer(&[addr(root_port)]);
        for i in 0..200 {
            w.publish((0..2_000).map(|j| p(&format!("/c{i}/{j}")))).await.unwrap();
        }
        let one_hundred = fastest(async || {
            let start = time::Instant::now();
            for i in 0..100 {
                w.publish([p(&format!("/c{}/probe/{i}", i % 200))]).await.unwrap();
            }
            start.elapsed()
        })
        .await;
        eprintln!(
            "BENCH 200 children x 2000 paths: 1-publish={:.4} ms",
            one_hundred.as_secs_f64() * 1000.0 / 100.0
        );
    }

    /// root, /a below it, and a server below /a that serves only /a/b/c, though
    /// /a sends all of /a/b to it. It refers the rest to its parent, as `/`.
    async fn a_server_that_refers_back_up() -> ([Server; 3], SocketAddr) {
        let (root, mid, leaf) = (free_port(), free_port(), free_port());
        let root_cfg = cfg_with(&[root], 120, None, vec![child("/a", mid)]);
        let mid_cfg =
            cfg_with(&[mid], 120, Some(child("/a", root)), vec![child("/a/b", leaf)]);
        let leaf_cfg = cfg_with(&[leaf], 120, Some(child("/a/b/c", mid)), vec![]);
        let servers =
            [start(root_cfg, 0).await, start(mid_cfg, 0).await, start(leaf_cfg, 0).await];
        (servers, addr(root))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_referral_to_a_parent_does_not_replace_a_writers_root() {
        let _ = env_logger::try_init();
        let ([_root, mid, _leaf], root) = a_server_that_refers_back_up().await;
        let w = writer(&[root]);
        let _ = time::timeout(Duration::from_secs(2), w.publish([p("/a/b/x")])).await;
        drop(mid);
        let path = [p("/t/y")];
        let _ = time::timeout(Duration::from_secs(5), w.publish(path.clone())).await;
        converges_to("root", &reader(root), &path, &path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_referral_to_a_parent_does_not_replace_a_readers_root() {
        let _ = env_logger::try_init();
        let ([_root, mid, _leaf], root) = a_server_that_refers_back_up().await;
        let path = [p("/t/y")];
        writer(&[root]).publish(path.clone()).await.unwrap();
        let r = reader(root);
        let _ = time::timeout(Duration::from_secs(2), r.resolve([p("/a/b/x")])).await;
        drop(mid);
        converges_to("the reader", &r, &path, &path).await;
    }

    /// /a is gone, and /a/b, which it served, has a cluster of its own. The old
    /// servers of /a still run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_replaced_by_one_below_it_hands_its_paths_on() {
        let _ = env_logger::try_init();
        let (root, old, new) = (free_port(), free_port(), free_port());
        let children = vec![child_for_a_second("/a", old)];
        let before = start(cfg_with(&[root], 120, None, children), 0).await;
        let _old = start(cfg_with(&[old], 120, Some(child("/a", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let paths = [p("/a/b/0"), p("/a/b/1"), p("/a/c")];
        w.publish(paths.clone()).await.unwrap();
        drop(before);
        let _new =
            start(cfg_with(&[new], 120, Some(child("/a/b", root)), vec![]), 0).await;
        let children = vec![child("/a/b", new)];
        let _root = start(cfg_with(&[root], 120, None, children), 0).await;
        time::sleep(Duration::from_secs(2)).await;
        poke(&w).await;
        let r = reader(addr(root));
        converges_to("root", &r, &paths, &paths).await;
        w.unpublish([paths[0].clone()]).await.unwrap();
        converges_to("root", &r, &paths, &paths[1..]).await;
    }

    /// Nothing is published under /a for a moment before it is removed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_that_was_empty_once_gives_its_paths_back() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let before = start(cfg_with(&[root], 120, None, vec![child("/a", sub)]), 0).await;
        let _sub = start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        w.publish([p("/a/x")]).await.unwrap();
        w.unpublish([p("/a/x")]).await.unwrap();
        let path = [p("/a/y")];
        w.publish(path.clone()).await.unwrap();
        drop(before);
        let _root = start_member(&[root], 120, 0).await;
        poke(&w).await;
        converges_to("root", &reader(addr(root)), &path, &path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_that_grew_gives_its_paths_back() {
        let _ = env_logger::try_init();
        let (root, a, b) = (free_port(), free_port(), free_port());
        let of = |ports: &[u16]| sfile::Referral {
            addrs: ports.iter().map(|p| (addr(*p), sfile::RefAuth::Anonymous)).collect(),
            ..child("/a", a)
        };
        let root_with = |children| start(cfg_with(&[root], 120, None, children), 0);
        let up = || Some(child("/a", root));
        let one = root_with(vec![of(&[a])]).await;
        let _a = start(cfg_with(&[a, b], 120, up(), vec![]), 0).await;
        let _b = start(cfg_with(&[a, b], 120, up(), vec![]), 1).await;
        let w = writer(&[addr(root)]);
        let path = [p("/a/x")];
        w.publish(path.clone()).await.unwrap();
        drop(one);
        let two = root_with(vec![of(&[a, b])]).await;
        poke(&w).await;
        converges_to("b", &reader(addr(b)), &path, &path).await;
        drop(two);
        let _root = root_with(vec![]).await;
        poke(&w).await;
        converges_to("root", &reader(addr(root)), &path, &path).await;
    }

    /// The parent is asked whether it serves the path itself again, and the path is
    /// unpublished before it answers.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_unpublished_while_its_parent_is_asked_for_it_is_gone() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let before = start(cfg_with(&[root], 120, None, vec![child("/a", sub)]), 0).await;
        let _sub = start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
        let proxy = Proxy::new(addr(root)).await;
        let w = writer(&[proxy.addr]);
        let paths = [p("/a/0"), p("/a/1"), p("/a/2")];
        w.publish(paths.clone()).await.unwrap();
        drop(before);
        proxy.delay(400);
        let _root = start_member(&[root], 120, 0).await;
        let r = reader(addr(root));
        let poked = async {
            loop {
                let _ =
                    time::timeout(Duration::from_secs(5), w.publish([p("/t/x")])).await;
                time::sleep(Duration::from_millis(100)).await
            }
        };
        let asked = async {
            loop {
                let have = published(&r, &paths).await;
                if let Some(path) = have.into_iter().next() {
                    break path;
                }
                time::sleep(Duration::from_millis(10)).await
            }
        };
        let asked = tokio::select! {
            path = asked => path,
            () = poked => unreachable!(),
            () = time::sleep(Duration::from_secs(30)) => panic!("root was never asked"),
        };
        w.unpublish([asked.clone()]).await.unwrap();
        proxy.delay(0);
        let want: Vec<_> = paths.iter().filter(|p| **p != asked).cloned().collect();
        converges_to("root", &r, &paths, &want).await;
    }

    fn tls_child(path: &str, port: u16, name: &str) -> sfile::Referral {
        sfile::Referral {
            path: ArcStr::from(path),
            ttl: Some(1),
            addrs: vec![(addr(port), sfile::RefAuth::Tls(ArcStr::from(name)))],
        }
    }

    /// A resolver that lets the test publisher do anything below `allow`.
    fn tls_cfg(
        port: u16,
        parent: Option<sfile::Referral>,
        children: Vec<sfile::Referral>,
        allow: &[&str],
    ) -> sfile::Config {
        let m = sfile::MemberServerBuilder::default()
            .auth(sfile::Auth::Tls {
                name: literal!("resolver.example.com"),
                trusted: literal!("../cfg/tls/ca/certificate"),
                certificate: literal!("../cfg/tls/resolver/certificate"),
                private_key: literal!("../cfg/tls/resolver/private.key"),
            })
            .addr(addr(port))
            .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .id_map_command(literal!("../cfg/tls/id"))
            .build()
            .unwrap();
        let perms = allow.iter().map(|at| {
            let all = [(literal!("user"), literal!("swlpd"))];
            (ArcStr::from(*at), HashMap::from_iter(all))
        });
        let mut b = sfile::ConfigBuilder::default();
        b.member_servers(vec![m]).children(children).perms(PMap(perms.collect()));
        if let Some(parent) = parent {
            b.parent(parent);
        }
        b.build().unwrap()
    }

    const TLS: DesiredAuth = DesiredAuth::Tls { identity: None };

    fn tls_client(port: u16) -> ClientConfig {
        let mut c = ClientConfig::load("../cfg/tls/publisher/client.json").unwrap();
        c.addrs[0].0 = addr(port);
        c.detach();
        c
    }

    async fn tls_publisher(port: u16) -> Publisher {
        PublisherBuilder::new(tls_client(port))
            .desired_auth(TLS)
            .bind_cfg(Some(BindCfg::Local))
            .build()
            .await
            .unwrap()
    }

    /// The parent's config had the wrong tls name for the child, and is corrected.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_whose_tls_name_is_corrected_is_published_to() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let good = "resolver.example.com";
        let root_cfg =
            |name| tls_cfg(root, None, vec![tls_child("/a", sub, name)], &["/"]);
        let before = start(root_cfg("wrong.example.com"), 0).await;
        let parent = Some(tls_child("/a", root, good));
        let _sub = start(tls_cfg(sub, parent, vec![], &["/a"]), 0).await;
        let publisher = tls_publisher(root).await;
        let path = [p("/a/x")];
        let _val = publisher.publish(path[0].clone(), 0).unwrap();
        time::sleep(Duration::from_secs(2)).await;
        drop(before);
        let _root = start(root_cfg(good), 0).await;
        time::sleep(Duration::from_secs(2)).await;
        let _other = publisher.publish(p("/t/x"), 0).unwrap();
        let r = ResolverRead::new(tls_client(sub), TLS);
        converges_to("the child", &r, &path, &path).await;
    }

    /// The root doesn't let the publisher have the path it is asked about.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_path_does_not_keep_the_others_from_the_parent() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let at = |port| tls_child("/a", port, "resolver.example.com");
        let before = start(tls_cfg(root, None, vec![at(sub)], &["/"]), 0).await;
        let _sub = start(tls_cfg(sub, Some(at(root)), vec![], &["/a"]), 0).await;
        let publisher = tls_publisher(root).await;
        let paths = [p("/a/0"), p("/a/1"), p("/a/2")];
        let mut vals = vec![];
        for path in &paths {
            vals.push(publisher.publish(path.clone(), 0).unwrap());
            publisher.flushed().await;
        }
        drop(before);
        let allow = ["/a/1", "/a/2", "/t"];
        let _root = start(tls_cfg(root, None, vec![], &allow), 0).await;
        time::sleep(Duration::from_secs(2)).await;
        let _other = publisher.publish(p("/t/x"), 0).unwrap();
        let r = ResolverRead::new(tls_client(root), TLS);
        converges_to("the root", &r, &paths[1..], &paths[1..]).await;
    }

    /// Both /a and /a/b are removed, and their servers still run.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_removed_with_the_one_below_it_gives_its_paths_back() {
        let paths = [p("/a/x"), p("/a/b/0"), p("/a/b/1")];
        removed_with_the_one_below(&paths).await
    }

    /// The same, with nothing in /a itself.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_below_a_removed_one_gives_its_paths_back() {
        removed_with_the_one_below(&[p("/a/b/0"), p("/a/b/1")]).await
    }

    async fn removed_with_the_one_below(paths: &[Path]) {
        let _ = env_logger::try_init();
        let (root, a, b) = (free_port(), free_port(), free_port());
        let children = vec![child("/a", a)];
        let before = start(cfg_with(&[root], 120, None, children), 0).await;
        let children = vec![child("/a/b", b)];
        let _a = start(cfg_with(&[a], 120, Some(child("/a", root)), children), 0).await;
        let _b = start(cfg_with(&[b], 120, Some(child("/a/b", a)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        w.publish(paths.to_vec()).await.unwrap();
        drop(before);
        let _root = start(cfg_with(&[root], 120, None, vec![]), 0).await;
        poke(&w).await;
        converges_to("root", &reader(addr(root)), paths, paths).await;
    }

    /// The writer's own cluster is /d, so it has nothing in the root until later.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_gives_its_paths_back_to_a_writer_beside_it() {
        removed_beside(true).await
    }

    /// The same, but it never does anything else.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_gives_its_paths_back_to_a_quiet_writer() {
        removed_beside(false).await
    }

    async fn removed_beside(then_publishes: bool) {
        let _ = env_logger::try_init();
        let (root, d, a) = (free_port(), free_port(), free_port());
        let cfg = |port, parent, children| cfg_with(&[port], 4, parent, children);
        let children = vec![child("/d", d), child("/a", a)];
        let before = start(cfg(root, None, children), 0).await;
        let _d = start(cfg(d, Some(child("/d", root)), vec![]), 0).await;
        let _a = start(cfg(a, Some(child("/a", root)), vec![]), 0).await;
        let w = writer_at("/d", &[addr(d)], "127.0.0.1:1");
        let paths = [p("/a/0"), p("/a/1")];
        w.publish(paths.clone()).await.unwrap();
        time::sleep(Duration::from_secs(1)).await;
        drop(before);
        let _root = start(cfg(root, None, vec![child("/d", d)]), 0).await;
        if then_publishes {
            poke(&w).await
        }
        converges_to("root", &reader(addr(root)), &paths, &paths).await;
    }

    /// The writer's config has a member of the root that is now a cluster of its own.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_gives_its_paths_back_to_a_writer_from_before_a_split() {
        let _ = env_logger::try_init();
        let (r0, r1, a) = (free_port(), free_port(), free_port());
        let root = cfg_with(&[r0, r1], 120, None, vec![child("/a", a)]);
        let before = (start(root.clone(), 0).await, start(root, 1).await);
        let _a = start(cfg_with(&[a], 120, Some(child("/a", r0)), vec![]), 0).await;
        let w = writer(&[addr(r0), addr(r1)]);
        let paths = [p("/a/0"), p("/a/1")];
        w.publish(paths.clone()).await.unwrap();
        drop(before);
        let _r1 = start(cfg_with(&[r1], 120, Some(child("/b", r0)), vec![]), 0).await;
        let _r0 = start(cfg_with(&[r0], 120, None, vec![child("/b", r1)]), 0).await;
        poke(&w).await;
        converges_to("root", &reader(addr(r0)), &paths, &paths).await;
    }

    /// The member that referred the writer to /a doesn't come back, but another does.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_gives_its_paths_back_through_another_member() {
        let _ = env_logger::try_init();
        let (r0, r1, a) = (free_port(), free_port(), free_port());
        let root = cfg_with(&[r0, r1], 120, None, vec![child("/a", a)]);
        let before = start(root, 1).await;
        let _a = start(cfg_with(&[a], 120, Some(child("/a", r1)), vec![]), 0).await;
        let w = writer(&[addr(r0), addr(r1)]);
        let paths = [p("/a/0"), p("/a/1")];
        w.publish(paths.clone()).await.unwrap();
        drop(before);
        let _r0 = start(cfg_with(&[r0], 120, None, vec![]), 0).await;
        poke(&w).await;
        converges_to("root", &reader(addr(r0)), &paths, &paths).await;
    }

    /// The writer's own resolver is given another parent by a reload.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cluster_that_is_gone_is_asked_about_again() {
        let _ = env_logger::try_init();
        let (root, a, b) = (free_port(), free_port(), free_port());
        let old_root = start(cfg_with(&[root], 4, None, vec![child("/a", a)]), 0).await;
        let mid = cfg_with(&[a], 4, Some(child("/a", root)), vec![child("/a/b", b)]);
        let old_a = start(mid, 0).await;
        let below = |up| cfg_with(&[b], 4, Some(child("/a/b", up)), vec![]);
        let own = start(below(a), 0).await;
        let w = writer_at("/a/b", &[addr(b)], "127.0.0.1:1");
        let paths = [p("/a/0"), p("/a/1")];
        w.publish(paths.clone()).await.unwrap();
        drop((old_root, old_a));
        let _root = start(cfg_with(&[root], 4, None, vec![child("/a/b", b)]), 0).await;
        own.reload(&below(root)).await.unwrap();
        poke(&w).await;
        converges_to("root", &reader(addr(root)), &paths, &paths).await;
    }

    /// The writer's own cluster is /a/b/c, and it publishes in the root by way of /a.
    /// One member of the root leaves, and the writer hears of that before it notices
    /// that the member is gone.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_member_that_left_a_cluster_above_is_not_an_error() {
        let _ = env_logger::try_init();
        let (r0, r1, a, c) = (free_port(), free_port(), free_port(), free_port());
        let above = |path: &str, ports: &[u16]| sfile::Referral {
            addrs: ports.iter().map(|p| (addr(*p), sfile::RefAuth::Anonymous)).collect(),
            ..child(path, a)
        };
        let root = cfg_with(&[r0, r1], 120, None, vec![child("/a", a)]);
        let mid = |up: &[u16]| {
            cfg_with(&[a], 120, Some(above("/a", up)), vec![child("/a/b/c", c)])
        };
        let _r0 = start(root.clone(), 0).await;
        let gone = start(root, 1).await;
        let before = start(mid(&[r0, r1]), 0).await;
        let _c = start(cfg_with(&[c], 120, Some(above("/a/b/c", &[a])), vec![]), 0).await;
        let w = writer_at("/a/b/c", &[addr(c)], "127.0.0.1:1");
        let mut events = w.events().unwrap();
        let paths = [p("/t/u"), p("/t/v")];
        w.publish(paths.clone()).await.unwrap();
        for port in [r0, r1] {
            converges_to("the root", &reader(addr(port)), &paths, &paths).await;
        }
        drop(before);
        let _mid = start(mid(&[r0]), 0).await;
        for _ in 0..3 {
            let _ = time::timeout(Duration::from_secs(1), w.publish([p("/t/w")])).await;
        }
        drop(gone);
        w.unpublish([paths[0].clone()]).await.unwrap();
        time::sleep(Duration::from_secs(15)).await;
        let mut told = crate::publisher::PublishErrors::default();
        while let Ok(batch) = events.try_recv() {
            for ev in batch.iter().filter(|ev| ev.path == paths[1]) {
                told = ev.errors
            }
        }
        assert!(told.is_empty(), "the last we were told of {} is {told}", paths[1]);
    }

    /// The child joins the root, for a writer whose own cluster is another child.
    /// `own_first` is whether the writer's own resolver is the first to hear of it.
    async fn joined_beside(own_first: bool) {
        let _ = env_logger::try_init();
        let (root, d, a) = (free_port(), free_port(), free_port());
        let children = vec![child("/d", d), child("/a", a)];
        let before = [
            start(cfg_with(&[root], 4, None, children), 0).await,
            start(cfg_with(&[d], 4, Some(child("/d", root)), vec![]), 0).await,
            start(cfg_with(&[a], 4, Some(child("/a", root)), vec![]), 0).await,
        ];
        let w = writer_at("/d", &[addr(d)], "127.0.0.1:1");
        let paths = [p("/a/0"), p("/a/1")];
        w.publish(paths.clone()).await.unwrap();
        time::sleep(Duration::from_secs(1)).await;
        drop(before);
        let addrs = [root, a].map(|p| (addr(p), sfile::RefAuth::Anonymous)).to_vec();
        let own =
            cfg_with(&[d], 4, Some(sfile::Referral { addrs, ..child("/d", d) }), vec![]);
        let both = cfg_with(&[root, a], 4, None, vec![child("/d", d)]);
        let mut after = vec![];
        if own_first {
            after.push(start(own.clone(), 0).await);
            time::sleep(Duration::from_secs(8)).await
        }
        after.push(start(both.clone(), 1).await);
        after.push(start(both, 0).await);
        if !own_first {
            after.push(start(own, 0).await)
        }
        for (who, port) in [("root", root), ("a", a)] {
            converges_to(who, &reader(addr(port)), &paths, &paths).await
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_joins_its_parent_shares_its_paths_from_beside_it() {
        joined_beside(false).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_joins_its_parent_later_shares_its_paths_from_beside_it() {
        joined_beside(true).await
    }

    /// /a sent the writer to /a/b, is gone, and the root now does so itself.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_server_that_is_gone_is_not_tried_for_good() {
        let _ = env_logger::try_init();
        let (root, a, b) = (free_port(), free_port(), free_port());
        let cfg = |port, parent, children| cfg_with(&[port], 4, parent, children);
        let before = [
            start(cfg(root, None, vec![child("/a", a)]), 0).await,
            start(cfg(a, Some(child("/a", root)), vec![child("/a/b", b)]), 0).await,
        ];
        let _b = start(cfg(b, Some(child("/a/b", a)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let path = [p("/a/b/0")];
        w.publish(path.clone()).await.unwrap();
        drop(before);
        let _root = start(cfg(root, None, vec![child("/a/b", b)]), 0).await;
        poke(&w).await;
        converges_to("b", &reader(addr(b)), &path, &path).await;
        let gone = loop {
            match TcpListener::bind(addr(a)).await {
                Ok(l) => break l,
                Err(_) => time::sleep(Duration::from_millis(100)).await,
            }
        };
        let deadline = time::Instant::now() + Duration::from_secs(40);
        while time::timeout(Duration::from_secs(10), gone.accept()).await.is_ok() {
            assert!(time::Instant::now() < deadline, "it is still being tried")
        }
    }

    /// The writer was moved to the root's servers, but its base is still /a.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_removed_child_gives_its_paths_back_to_a_writer_based_there() {
        let _ = env_logger::try_init();
        let (root, a) = (free_port(), free_port());
        let cfg = |port, parent, children| cfg_with(&[port], 4, parent, children);
        let before = start(cfg(root, None, vec![child("/a", a)]), 0).await;
        let _a = start(cfg(a, Some(child("/a", root)), vec![]), 0).await;
        let w = writer_at("/a", &[addr(root)], "127.0.0.1:1");
        let path = [p("/a/0")];
        w.publish(path.clone()).await.unwrap();
        time::sleep(Duration::from_secs(1)).await;
        drop(before);
        let _root = start(cfg(root, None, vec![]), 0).await;
        converges_to("root", &reader(addr(root)), &path, &path).await;
    }

    fn cluster_at(path: &str, ports: &[u16], ttl: Option<u16>) -> sfile::Referral {
        let addrs = ports.iter().map(|p| (addr(*p), sfile::RefAuth::Anonymous)).collect();
        sfile::Referral { addrs, ttl, ..child(path, ports[0]) }
    }

    /// r0 has the child and r1 has yet to restart. Nothing is published after the
    /// child grows.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_grows_while_its_parents_disagree_gets_the_paths() {
        let _ = env_logger::try_init();
        let (r0, r1, a, b) = (free_port(), free_port(), free_port(), free_port());
        let root = |children| cfg_with(&[r0, r1], 120, None, children);
        let below = |port| {
            let parent = cluster_at("/a", &[r0, r1], None);
            start(cfg_with(&[port], 120, Some(parent), vec![]), 0)
        };
        let _child = (below(a).await, below(b).await);
        let first = start(root(vec![cluster_at("/a", &[a], Some(1))]), 0).await;
        let _second = start(root(vec![]), 1).await;
        let w = writer(&[addr(r0), addr(r1)]);
        let path = [p("/a/x")];
        w.publish(path.clone()).await.unwrap();
        converges_to("the child", &reader(addr(a)), &path, &path).await;
        let grown = root(vec![cluster_at("/a", &[a, b], Some(1))]);
        first.reload(&grown).await.unwrap();
        converges_to("the new member", &reader(addr(b)), &path, &path).await;
    }

    /// r0 replaces the child cluster at /a with a disjoint server while r1 still keeps /a.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_replaced_while_its_parents_disagree_gets_the_paths() {
        let _ = env_logger::try_init();
        let (r0, r1, a, b) = (free_port(), free_port(), free_port(), free_port());
        let root = |children| cfg_with(&[r0, r1], 120, None, children);
        let below = |port| {
            let parent = cluster_at("/a", &[r0, r1], None);
            start(cfg_with(&[port], 120, Some(parent), vec![]), 0)
        };
        let _child = (below(a).await, below(b).await);
        let first = start(root(vec![cluster_at("/a", &[a], Some(3600))]), 0).await;
        let _second = start(root(vec![]), 1).await;
        let w = writer(&[addr(r0), addr(r1)]);
        let path = [p("/a/x")];
        w.publish(path.clone()).await.unwrap();
        converges_to("old child", &reader(addr(a)), &path, &path).await;
        first.reload(&root(vec![cluster_at("/a", &[b], Some(3600))])).await.unwrap();
        w.publish([p("/a/y")]).await.unwrap();
        converges_to("replacement child", &reader(addr(b)), &path, &path).await;
        converges_to("old child cleared", &reader(addr(a)), &path, &[]).await;
        converges_to("r1 still keeps it", &reader(addr(r1)), &path, &path).await;
    }

    /// The publisher's root refers /a to a0 and a1. a0 is restarted to add or remove a
    /// child at /a/b, and then either a1 is too, or a0 is restarted as it was. The child
    /// is gone from both at the end. Nothing is published after the first path.
    async fn a_middle_cluster_loses_a_child(only_a0_had_it: bool) {
        let _ = env_logger::try_init();
        let (r, a0, a1, b) = (free_port(), free_port(), free_port(), free_port());
        let mid = |child: bool| {
            let up = cluster_at("/a", &[r], None);
            let children = child.then(|| cluster_at("/a/b", &[b], Some(3600)));
            cfg_with(&[a0, a1], 4, Some(up), children.into_iter().collect())
        };
        let below_root = vec![cluster_at("/a", &[a0, a1], Some(3600))];
        let _root = start(cfg_with(&[r], 4, None, below_root), 0).await;
        let up = cluster_at("/a/b", &[a0, a1], None);
        let _b = start(cfg_with(&[b], 4, Some(up), vec![]), 0).await;
        let mut first = Some(start(mid(!only_a0_had_it), 0).await);
        let mut second = Some(start(mid(!only_a0_had_it), 1).await);
        let w = writer(&[addr(r)]);
        let path = [p("/a/b/x")];
        w.publish(path.clone()).await.unwrap();
        time::sleep(Duration::from_secs(3)).await;
        first.take();
        first = Some(start(mid(only_a0_had_it), 0).await);
        converges_to("the child", &reader(addr(b)), &path, &path).await;
        time::sleep(Duration::from_secs(8)).await;
        if only_a0_had_it {
            first.take();
            first = Some(start(mid(false), 0).await);
        } else {
            second.take();
            second = Some(start(mid(false), 1).await);
        }
        converges_to("a0", &reader(addr(a0)), &path, &path).await;
        converges_to("a1", &reader(addr(a1)), &path, &path).await;
        drop((first, second))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_of_a_middle_cluster_removed_one_server_at_a_time_goes_back() {
        a_middle_cluster_loses_a_child(false).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_of_one_server_of_a_middle_cluster_goes_back() {
        a_middle_cluster_loses_a_child(true).await
    }

    /// a0 has the child and a1 has yet to restart, and the child grows.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_of_a_middle_cluster_that_grows_gets_the_paths() {
        let _ = env_logger::try_init();
        let (r, a0, a1) = (free_port(), free_port(), free_port());
        let (b, c) = (free_port(), free_port());
        let mid = |children| {
            cfg_with(&[a0, a1], 120, Some(cluster_at("/a", &[r], None)), children)
        };
        let below = |port| {
            let up = cluster_at("/a/b", &[a0, a1], None);
            start(cfg_with(&[port], 120, Some(up), vec![]), 0)
        };
        let below_root = vec![cluster_at("/a", &[a0, a1], Some(3600))];
        let _root = start(cfg_with(&[r], 120, None, below_root), 0).await;
        let _child = (below(b).await, below(c).await);
        let first = start(mid(vec![cluster_at("/a/b", &[b], Some(1))]), 0).await;
        let _second = start(mid(vec![]), 1).await;
        let w = writer(&[addr(r)]);
        let path = [p("/a/b/x")];
        w.publish(path.clone()).await.unwrap();
        converges_to("the child", &reader(addr(b)), &path, &path).await;
        first.reload(&mid(vec![cluster_at("/a/b", &[b, c], Some(1))])).await.unwrap();
        converges_to("the new member", &reader(addr(c)), &path, &path).await;
    }

    /// r0 refers /a to a child that isn't running yet, and r1 has yet to restart.
    async fn a_child_starts_late(published_while_r0_is_down: bool) {
        let _ = env_logger::try_init();
        let (r0, r1, a) = (free_port(), free_port(), free_port());
        let root = |children| cfg_with(&[r0, r1], 4, None, children);
        let first = start(root(vec![]), 0).await;
        let _second = start(root(vec![]), 1).await;
        let w = writer(&[addr(r0), addr(r1)]);
        poke(&w).await;
        let path = [p("/a/x")];
        if published_while_r0_is_down {
            drop(first);
            w.publish(path.clone()).await.unwrap();
        } else {
            w.publish(path.clone()).await.unwrap();
            drop(first);
        }
        let _first = start(root(vec![cluster_at("/a", &[a], Some(1))]), 0).await;
        time::sleep(Duration::from_secs(5)).await;
        let up = cluster_at("/a", &[r0, r1], None);
        let _child = start(cfg_with(&[a], 4, Some(up), vec![]), 0).await;
        converges_to("the child", &reader(addr(a)), &path, &path).await;
        converges_to("r1", &reader(addr(r1)), &path, &path).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_starts_after_its_parent_gets_the_paths() {
        a_child_starts_late(false).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_starts_late_gets_what_was_published_meanwhile() {
        a_child_starts_late(true).await
    }

    /// The root's child at /a/b is replaced with one at /a, which starts later. The old
    /// child goes on running, and nothing else is published.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_wider_child_that_starts_late_gets_the_paths() {
        let _ = env_logger::try_init();
        let (r, b, a) = (free_port(), free_port(), free_port());
        let root = |child| cfg_with(&[r], 4, None, vec![child]);
        let below = |path, port| {
            let up = cluster_at(path, &[r], None);
            start(cfg_with(&[port], 4, Some(up), vec![]), 0)
        };
        let first = start(root(cluster_at("/a/b", &[b], Some(3600))), 0).await;
        let _old = below("/a/b", b).await;
        let w = writer(&[addr(r)]);
        let path = [p("/a/b/x")];
        w.publish([p("/a/b/x"), p("/t/x")]).await.unwrap();
        converges_to("the old child", &reader(addr(b)), &path, &path).await;
        drop(first);
        let _root = start(root(cluster_at("/a", &[a], Some(3600))), 0).await;
        time::sleep(Duration::from_secs(5)).await;
        let _new = below("/a", a).await;
        converges_to("the new child", &reader(addr(a)), &path, &path).await;
    }

    async fn a_child_removed_while_empty(both: bool) {
        let _ = env_logger::try_init();
        let (r0, r1, a) = (free_port(), free_port(), free_port());
        let root = |children| cfg_with(&[r0, r1], 120, None, children);
        let with_child = || root(vec![cluster_at("/a", &[a], Some(3600))]);
        let parent = cluster_at("/a", &[r0, r1], None);
        let _a = start(cfg_with(&[a], 120, Some(parent), vec![]), 0).await;
        let first = start(with_child(), 0).await;
        let mut second = start(with_child(), 1).await;
        let w = writer(&[addr(r0), addr(r1)]);
        let old = [p("/a/x")];
        w.publish(old.clone()).await.unwrap();
        converges_to("the child", &reader(addr(a)), &old, &old).await;
        w.unpublish(old.clone()).await.unwrap();
        drop(first);
        let _first = start(root(vec![]), 0).await;
        if both {
            drop(second);
            second = start(root(vec![]), 1).await;
        }
        poke(&w).await;
        let back = [p("/t/x")];
        converges_to("r0, restarted", &reader(addr(r0)), &back, &back).await;
        converges_to("r1, restarted", &reader(addr(r1)), &back, &back).await;
        let new = [p("/a/y")];
        w.publish(new.clone()).await.unwrap();
        converges_to("r0", &reader(addr(r0)), &new, &new).await;
        converges_to("r1", &reader(addr(r1)), &new, &new).await;
        drop(second)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_under_a_child_removed_while_empty_is_found() {
        a_child_removed_while_empty(true).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_under_a_child_half_removed_while_empty_is_found() {
        a_child_removed_while_empty(false).await
    }

    /// Whether the resolver at `addr` leads to a publisher of `path`, or `None` if it
    /// won't say.
    async fn finds(addr: SocketAddr, path: &Path) -> Option<bool> {
        let r = reader(addr);
        let ask = time::timeout(Duration::from_secs(1), r.resolve([path.clone()]));
        let (_, mut found) = ask.await.ok()?.ok()?;
        Some(!found.drain(..).next()?.ok()?.publishers.is_empty())
    }

    /// Ask both of `root` for `path` until a delayed start is well over, and describe
    /// every one that said there is no such path.
    async fn hidden(root: [SocketAddr; 2], path: &Path, when: &str) -> Vec<String> {
        let until = time::Instant::now() + Duration::from_secs(7);
        let (mut looks, mut hidden) = (0, [0; 2]);
        while time::Instant::now() < until {
            let (r0, r1) = tokio::join!(finds(root[0], path), finds(root[1], path));
            looks += 1;
            for (n, found) in hidden.iter_mut().zip([r0, r1]) {
                *n += (found == Some(false)) as usize
            }
            time::sleep(Duration::from_millis(100)).await
        }
        let hid = hidden.iter().enumerate().filter(|(_, n)| **n > 0);
        hid.map(|(i, n)| format!("r{i} hid it in {n} of {looks} looks after {when}"))
            .collect()
    }

    /// The root is r0 and r1, and it gains or loses a child at /a. They are restarted
    /// `together` or one after the other, and refuse reads for a ttl after they start.
    async fn a_restart_hides_nothing(adding: bool, together: bool) {
        let _ = env_logger::try_init();
        let (r0, r1, a) = (free_port(), free_port(), free_port());
        let boot = |has_child: bool, id| {
            let children = has_child.then(|| child("/a", a)).into_iter().collect();
            start_with(cfg_with(&[r0, r1], 4, None, children), true, id)
        };
        let root = [addr(r0), addr(r1)];
        let addrs = root.map(|a| (a, sfile::RefAuth::Anonymous)).to_vec();
        let parent = sfile::Referral { addrs, ..child("/a", r0) };
        let _a = start(cfg_with(&[a], 4, Some(parent), vec![]), 0).await;
        let first = boot(!adding, 0).await;
        let second = boot(!adding, 1).await;
        let w = writer(&root);
        let path = p("/a/x");
        w.publish([path.clone()]).await.unwrap();
        let paths = [path.clone()];
        converges_to("r0", &reader(root[0]), &paths, &paths).await;
        converges_to("r1", &reader(root[1]), &paths, &paths).await;
        drop(first);
        let (_servers, wrong) = if together {
            drop(second);
            let servers = tokio::join!(boot(adding, 0), boot(adding, 1));
            (servers, hidden(root, &path, "both were restarted").await)
        } else {
            let r0 = boot(adding, 0).await;
            let mut wrong = hidden(root, &path, "r0 was restarted").await;
            drop(second);
            let r1 = boot(adding, 1).await;
            wrong.extend(hidden(root, &path, "r1 was restarted").await);
            ((r0, r1), wrong)
        };
        assert_eq!(wrong, Vec::<String>::new());
        converges_to("r0", &reader(root[0]), &paths, &paths).await;
        converges_to("r1", &reader(root[1]), &paths, &paths).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_added_one_server_at_a_time_hides_nothing() {
        a_restart_hides_nothing(true, false).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_removed_one_server_at_a_time_hides_nothing() {
        a_restart_hides_nothing(false, false).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_added_by_restarting_the_whole_root_hides_nothing() {
        a_restart_hides_nothing(true, true).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_removed_by_restarting_the_whole_root_hides_nothing() {
        a_restart_hides_nothing(false, true).await
    }

    /// The root has two members and stops having /a. One is restarted without it, and
    /// then the other is gone for good. The servers of /a go on running.
    async fn half_of_the_parent_is_lost(beside: bool) {
        let _ = env_logger::try_init();
        let (r0, r1, d, a) = (free_port(), free_port(), free_port(), free_port());
        let root = |children| cfg_with(&[r0, r1], 4, None, children);
        let below = |port, mount| {
            let addrs = [r0, r1].map(|p| (addr(p), sfile::RefAuth::Anonymous)).to_vec();
            let parent = sfile::Referral { addrs, ..child(mount, r0) };
            cfg_with(&[port], 4, Some(parent), vec![])
        };
        let before = root(vec![child("/d", d), child("/a", a)]);
        let first = start(before.clone(), 0).await;
        let second = start(before, 1).await;
        let _d = start(below(d, "/d"), 0).await;
        let _a = start(below(a, "/a"), 0).await;
        let w = match beside {
            true => writer_at("/d", &[addr(d)], "127.0.0.1:1"),
            false => writer(&[addr(r0), addr(r1)]),
        };
        let paths = [p("/a/0"), p("/a/1")];
        w.publish(paths.clone()).await.unwrap();
        time::sleep(Duration::from_secs(3)).await;
        drop(first);
        let _r0 = start(root(vec![child("/d", d)]), 0).await;
        time::sleep(Duration::from_secs(5)).await;
        drop(second);
        converges_to("root", &reader(addr(r0)), &paths, &paths).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_goes_back_to_what_is_left_of_its_parent() {
        half_of_the_parent_is_lost(false).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_goes_back_to_what_is_left_of_its_parent_from_beside_it() {
        half_of_the_parent_is_lost(true).await
    }

    fn writer_at(base: &str, addrs: &[SocketAddr], us: &str) -> ResolverWrite {
        let mut cfg = client_cfg(addrs);
        cfg.base = p(base);
        ResolverWrite::new(
            cfg,
            DesiredAuth::Anonymous,
            us.parse().unwrap(),
            PublisherPriority::Normal,
        )
        .unwrap()
    }

    /// The reader may pick the member that moved, which refers it to /eu.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_on_a_member_that_moved_finds_its_old_cluster() {
        let _ = env_logger::try_init();
        let (_servers, addrs) = a_member_moved_to_a_child().await;
        let a = [p("/eu/a")];
        let w = writer(&addrs[..1]);
        w.publish(a.iter().cloned()).await.unwrap();
        let mut failed = 0;
        for _ in 0..20 {
            if published(&reader_at("/eu", &addrs), &a).await.is_empty() {
                failed += 1
            }
        }
        assert_eq!(failed, 0, "{failed} of 20 readers did not find it");
    }

    /// A cached child referral with a long TTL must not override a parent
    /// referral returned when that child shrinks its mount point.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_writer_follows_a_parent_referral_past_a_stale_child_cache() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let root_srv =
            start(cfg_with(&[root], 120, None, vec![child("/eu/sub", sub)]), 0).await;
        let sub_srv =
            start(cfg_with(&[sub], 120, Some(child("/eu/sub", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        w.publish([p("/eu/sub/a")]).await.unwrap();
        converges_to(
            "sub-before",
            &reader(addr(sub)),
            &[p("/eu/sub/a")],
            &[p("/eu/sub/a")],
        )
        .await;
        // Shrink sub to /eu/sub/deep while w still caches /eu/sub -> sub (TTL 3600s).
        drop(root_srv);
        drop(sub_srv);
        let _root =
            start(cfg_with(&[root], 120, None, vec![child("/eu/sub/deep", sub)]), 0)
                .await;
        let _sub =
            start(cfg_with(&[sub], 120, Some(child("/eu/sub/deep", root)), vec![]), 0)
                .await;
        // Reconnect both write connections after the server restarts without
        // disturbing w's cached /eu/sub -> sub referral.
        let _ = w.publish([p("/t/probe")]).await;
        w.publish([p("/t/probe")]).await.unwrap();
        let _ = w.publish([p("/eu/sub/deep/probe")]).await;
        w.publish([p("/eu/sub/deep/probe")]).await.unwrap();
        w.publish([p("/eu/sub/b")]).await.unwrap();
        converges_to(
            "root-after",
            &reader(addr(root)),
            &[p("/eu/sub/b")],
            &[p("/eu/sub/b")],
        )
        .await;
    }

    /// `/us-east` sorts between `/us` and `/us/x`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_beside_a_longer_name_is_still_referred() {
        let _ = env_logger::try_init();
        let (root, us, east) = (free_port(), free_port(), free_port());
        let children = vec![child("/us", us), child("/us-east", east)];
        let _root = start(cfg_with(&[root], 120, None, children), 0).await;
        let _us = start_member(&[us], 120, 0).await;
        let _east = start_member(&[east], 120, 0).await;
        let w = writer(&[addr(root)]);
        let paths = [p("/us/x"), p("/us-east/x")];
        w.publish(paths.iter().cloned()).await.unwrap();
        converges_to("us", &reader(addr(us)), &paths, &paths[..1]).await;
        converges_to("east", &reader(addr(east)), &paths, &paths[1..]).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_default_beside_a_longer_name_still_answers() {
        let _ = env_logger::try_init();
        let port = free_port();
        let _s = start_member(&[port], 120, 0).await;
        let w = writer(&[addr(port)]);
        w.publish_default([p("/app"), p("/app-two")]).await.unwrap();
        let probe = [p("/app/foo"), p("/app-two/foo")];
        converges_to("it", &reader(addr(port)), &probe, &probe).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_default_holding_another_default_still_answers() {
        let _ = env_logger::try_init();
        let port = free_port();
        let _s = start_member(&[port], 120, 0).await;
        let w = writer(&[addr(port)]);
        w.publish_default([p("/app"), p("/app/a")]).await.unwrap();
        let probe = [p("/app/a/x"), p("/app/b/x")];
        converges_to("it", &reader(addr(port)), &probe, &probe).await;
    }

    /// The parent names the same members in another order.
    #[tokio::test(flavor = "multi_thread")]
    async fn list_matching_names_each_path_once() {
        let _ = env_logger::try_init();
        let (root, eu) = (free_port(), [free_port(), free_port()]);
        let mut to_eu = child("/eu", eu[1]);
        to_eu.addrs.push((addr(eu[0]), sfile::RefAuth::Anonymous));
        let mut to_root = child("/eu", root);
        to_root.ttl = Some(3600);
        let _root = start(cfg_with(&[root], 120, None, vec![to_eu]), 0).await;
        let cfg = cfg_with(&eu, 120, Some(to_root), vec![]);
        let _e0 = start(cfg.clone(), 0).await;
        let _e1 = start(cfg, 1).await;
        let addrs = [addr(eu[0]), addr(eu[1])];
        let w = writer_at("/eu", &addrs, "127.0.0.1:1");
        let paths = [p("/eu/x")];
        w.publish(paths.iter().cloned()).await.unwrap();
        for a in addrs {
            converges_to("eu", &reader(a), &paths, &paths).await;
        }
        let mut cfg = client_cfg(&addrs);
        cfg.base = p("/eu");
        let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
        let all = crate::resolver_client::Glob::new(literal!("/**")).unwrap();
        let all = crate::resolver_client::GlobSet::new(true, iter::once(all)).unwrap();
        let mut found = r.list_matching(&all).await.unwrap();
        let found: Vec<Path> =
            found.drain(..).flat_map(|mut b| b.drain(..).collect::<Vec<_>>()).collect();
        assert_eq!(found, paths);
    }

    /// The publisher starts before its own cluster does, as at boot.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_sent_while_our_cluster_was_down_reaches_its_own_cluster() {
        let _ = env_logger::try_init();
        let (root, eu) = (free_port(), free_port());
        let _root = start(cfg_with(&[root], 120, None, vec![child("/eu", eu)]), 0).await;
        let w = writer_at("/eu", &[addr(eu)], "127.0.0.1:1");
        assert!(w.publish([p("/t/early")]).await.is_err());
        let _eu = start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
        w.publish([p("/eu/x"), p("/t/late")]).await.unwrap();
        let paths = [p("/t/early"), p("/t/late")];
        converges_to("root", &reader(addr(root)), &paths, &paths).await;
    }

    /// A cluster is restarted with a new child over paths already published.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_under_a_new_child_moves_to_it() {
        let _ = env_logger::try_init();
        let (root, eu) = (free_port(), free_port());
        let r = start(cfg_with(&[root], 120, None, vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let paths = [p("/eu/x")];
        w.publish(paths.iter().cloned()).await.unwrap();
        converges_to("root", &reader(addr(root)), &paths, &paths).await;
        drop(r);
        let _eu = start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
        let _r = start(cfg_with(&[root], 120, None, vec![child("/eu", eu)]), 0).await;
        // a reason to reconnect; the first may find the old connection dead
        let _ = w.publish([p("/t/y")]).await;
        let _ = w.publish([p("/t/z")]).await;
        converges_to("root", &reader(addr(root)), &[p("/t/z")], &[p("/t/z")]).await;
        converges_to("eu", &reader(addr(eu)), &paths, &paths).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_value_and_a_default_at_one_path_both_come_back() {
        let _ = env_logger::try_init();
        let port = free_port();
        let s = start_member(&[port], 120, 0).await;
        let w = writer(&[addr(port)]);
        w.publish_default([p("/app")]).await.unwrap();
        w.publish([p("/app")]).await.unwrap();
        let probe = [p("/app"), p("/app/child")];
        converges_to("before", &reader(addr(port)), &probe, &probe).await;
        drop(s);
        let _s = start_member(&[port], 120, 0).await;
        let _ = w.publish([p("/t/y")]).await;
        let _ = w.publish([p("/t/z")]).await;
        converges_to("after", &reader(addr(port)), &probe, &probe).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_connection_that_falls_behind_hears_of_unpublishes() {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let _a = start_member(&ports, 120, 0).await;
        let _b = start_member(&ports, 120, 1).await;
        let proxy = Proxy::new(addr(ports[1])).await;
        let w = writer(&[addr(ports[0]), proxy.addr]);
        let rb = reader(addr(ports[1]));
        let first = [p("/t/keep"), p("/t/drop")];
        w.publish(first.iter().cloned()).await.unwrap();
        converges_to("b", &rb, &first, &first).await;
        proxy.set(Link::BlackHole).await;
        // the first of these stalls b's connection
        let _ = w.publish([p("/t/stall")]).await;
        let _ = w.publish([p("/t/stall2")]).await;
        w.unpublish([p("/t/drop")]).await.unwrap();
        for i in 0..150 {
            let _ = w.publish([p(&format!("/t/many/{i}"))]).await;
        }
        proxy.set(Link::Up).await;
        let _ = w.publish([p("/t/last")]).await;
        converges_to("b", &rb, &[p("/t/last")], &[p("/t/last")]).await;
        converges_to("b", &rb, &first, &first[..1]).await;
    }

    /// Accepts writers, then never answers what they send.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_resolver_that_stops_answering_is_given_up_on() {
        use crate::{
            channel,
            protocol::resolver::{AuthWrite, ClientHello, ServerHelloWrite},
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        let _ = env_logger::try_init();
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = l.local_addr().unwrap();
        let seen = Arc::new(AtomicUsize::new(0));
        let n = seen.clone();
        task::spawn(async move {
            while let Ok((mut con, _)) = l.accept().await {
                n.fetch_add(1, Ordering::SeqCst);
                task::spawn(async move {
                    let _: u64 =
                        channel::read_raw::<u64, _, 1024>(&mut con).await.unwrap();
                    channel::write_raw(&mut con, &3u64).await.unwrap();
                    let _ = channel::read_raw::<ClientHello, _, 1024>(&mut con).await;
                    let h = ServerHelloWrite {
                        ttl: 120,
                        ttl_expired: true,
                        resolver_id: a,
                        auth: AuthWrite::Anonymous,
                        refused: None,
                        mount: None,
                    };
                    channel::write_raw(&mut con, &h).await.unwrap();
                    time::sleep(Duration::from_secs(3600)).await;
                });
            }
        });
        let w = writer(&[a]);
        let publish = task::spawn(async move { w.publish([p("/t/x")]).await });
        time::sleep(Duration::from_secs(35)).await;
        publish.abort();
        let made = seen.load(Ordering::SeqCst);
        assert!(made > 1, "35 seconds without an answer and {made} connection made");
    }

    /// A publisher killed and started again takes the same port.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_restarted_publisher_does_not_keep_the_old_ones_paths() {
        let _ = env_logger::try_init();
        let port = free_port();
        let _s = start_member(&[port], 3, 0).await;
        let r = reader(addr(port));
        let paths = [p("/t/old"), p("/t/both")];
        let old = writer(&[addr(port)]);
        old.publish(paths.iter().cloned()).await.unwrap();
        converges_to("it", &r, &paths, &paths).await;
        drop(old);
        let new = writer(&[addr(port)]);
        new.publish([p("/t/both")]).await.unwrap();
        // several writer ttls
        time::sleep(Duration::from_secs(10)).await;
        assert_eq!(
            published(&r, &paths).await.into_iter().collect::<Vec<_>>(),
            [p("/t/both")]
        );
    }

    /// Our own cluster going down says nothing of a path another one holds.
    #[tokio::test(flavor = "multi_thread")]
    async fn our_cluster_down_is_not_an_error_for_paths_elsewhere() {
        use futures::StreamExt;
        let _ = env_logger::try_init();
        let (root, eu) = (free_port(), free_port());
        let _root = start(cfg_with(&[root], 120, None, vec![child("/eu", eu)]), 0).await;
        let e = start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
        let w = writer_at("/eu", &[addr(eu)], "127.0.0.1:1");
        let mut events = w.events().unwrap();
        let paths = [p("/t/x")];
        w.publish(paths.iter().cloned()).await.unwrap();
        converges_to("root", &reader(addr(root)), &paths, &paths).await;
        drop(e);
        let _ = w.publish([p("/eu/y")]).await;
        let _ = w.publish([p("/eu/z")]).await;
        let mut said = vec![];
        while let Ok(Some(mut b)) =
            time::timeout(Duration::from_secs(3), events.next()).await
        {
            said.extend(b.drain(..).filter(|e| e.path == paths[0]).map(|e| e.errors));
        }
        assert_eq!(published(&reader(addr(root)), &paths).await.len(), 1);
        assert!(said.is_empty(), "told {said:?} of a path root still has");
    }

    /// As above, seen by a subscriber: the publisher starts first.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_value_published_before_our_resolver_started_can_be_subscribed_to() {
        use crate::{publisher::PublisherBuilder, subscriber::Subscriber};
        let _ = env_logger::try_init();
        let (root, eu) = (free_port(), free_port());
        let _root = start(cfg_with(&[root], 120, None, vec![child("/eu", eu)]), 0).await;
        let mut cfg = client_cfg(&[addr(eu)]);
        cfg.base = p("/eu");
        let publisher = PublisherBuilder::new(cfg.clone())
            .desired_auth(DesiredAuth::Anonymous)
            .bind_cfg(Some("local".parse().unwrap()))
            .build()
            .await
            .unwrap();
        let _early = publisher.publish(p("/t/early"), 1i64).unwrap();
        publisher.flushed().await;
        let _eu = start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
        let _here = publisher.publish(p("/eu/x"), 2i64).unwrap();
        let _late = publisher.publish(p("/t/late"), 3i64).unwrap();
        publisher.flushed().await;
        let subscriber = Subscriber::new(cfg, DesiredAuth::Anonymous).unwrap();
        let to = Some(Duration::from_secs(10));
        for path in ["/eu/x", "/t/late", "/t/early"] {
            let r = subscriber.subscribe_nondurable_one(p(path), to).await;
            assert!(r.is_ok(), "{path}: {:?}", r.err());
        }
    }

    /// Unpublishing a path on a referred cluster reaches that cluster even
    /// after its referral TTL expires while the default cluster is down.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unpublish_reaches_a_referred_cluster_after_its_ttl_expires() {
        let _ = env_logger::try_init();
        let (root, eu) = (free_port(), free_port());
        let root_srv = start(root_cfg_file(root, &[eu]), 0).await;
        let _eu = start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let paths = [p("/eu/x")];
        w.publish(paths.iter().cloned()).await.unwrap();
        let eu_r = reader(addr(eu));
        converges_to("eu-before", &eu_r, &paths, &paths).await;
        // root_cfg_file sets /eu's referral TTL to 1 s; let it expire and take root down.
        time::sleep(Duration::from_secs(2)).await;
        drop(root_srv);
        let _ = w.unpublish(paths.iter().cloned()).await;
        converges_to("eu-after", &eu_r, &paths, &[]).await;
    }

    /// A path published with flags before our cluster started moves across two
    /// referral hops (/eu/west -> /eu -> root) and preserves its flags.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_referred_across_two_hops_keeps_its_flags() {
        let _ = env_logger::try_init();
        let (root, eu, west) = (free_port(), free_port(), free_port());
        let _root = start(cfg_with(&[root], 120, None, vec![child("/eu", eu)]), 0).await;
        let _eu = start(
            cfg_with(&[eu], 120, Some(child("/eu", root)), vec![child("/eu/west", west)]),
            0,
        )
        .await;
        let w = writer_at("/eu/west", &[addr(west)], "127.0.0.1:1");
        let flags = 0x5u32;
        assert!(w.publish_with_flags([(p("/t/deep"), Some(flags))]).await.is_err());
        let _west =
            start(cfg_with(&[west], 120, Some(child("/eu/west", eu)), vec![]), 0).await;
        w.publish([p("/eu/west/x")]).await.unwrap();
        let r = reader(addr(root));
        converges_to("root", &r, &[p("/t/deep")], &[p("/t/deep")]).await;
        let (_, res) = r.resolve([p("/t/deep")]).await.unwrap();
        assert_eq!(res[0].as_ref().unwrap().flags, flags);
    }

    /// When a path moves off a degraded cluster via referral onto a healthy one,
    /// its error condition clears even while the original cluster stays degraded.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_referred_path_clears_errors_from_a_degraded_cluster() {
        use crate::publisher::{PublishError, PublishErrors};
        use futures::StreamExt;
        let _ = env_logger::try_init();
        let (root, eu0, eu1) = (free_port(), free_port(), free_port());
        let mut to_eu = child("/eu", eu0);
        to_eu.addrs.push((addr(eu1), sfile::RefAuth::Anonymous));
        let _root = start(cfg_with(&[root], 120, None, vec![to_eu]), 0).await;
        let w = writer_at("/eu", &[addr(eu0), addr(eu1)], "127.0.0.1:1");
        let mut events = w.events().unwrap();
        assert!(w.publish([p("/t/early")]).await.is_err());
        // Bring up only eu0 (leaving eu1 down, so /eu remains degraded).
        let eu_cfg = cfg_with(&[eu0, eu1], 120, Some(child("/eu", root)), vec![]);
        let _eu0 = start(eu_cfg, 0).await;
        w.publish([p("/eu/local")]).await.unwrap();
        converges_to("root", &reader(addr(root)), &[p("/t/early")], &[p("/t/early")])
            .await;
        let mut last: std::collections::HashMap<Path, PublishErrors> =
            std::collections::HashMap::new();
        while let Ok(Some(mut b)) =
            time::timeout(Duration::from_secs(2), events.next()).await
        {
            for ev in b.drain(..) {
                last.insert(ev.path, ev.errors);
            }
        }
        assert_eq!(
            last.get(&p("/t/early")).copied().unwrap_or_default(),
            PublishErrors::default(),
            "/t/early error should clear after moving to healthy root: {last:?}"
        );
        assert!(
            last.get(&p("/eu/local"))
                .copied()
                .unwrap_or_default()
                .contains(PublishError::ResolverUnreachable),
            "/eu/local should still reflect eu1 being down: {last:?}"
        );
    }

    /// eu1 has left /eu to serve /eu/sub. The addresses are what a client that
    /// has not heard of it still lists for /eu.
    async fn a_member_moved_to_a_child() -> ([Server; 3], [SocketAddr; 2]) {
        let (root, eu0, eu1) = (free_port(), free_port(), free_port());
        let r = start(cfg_with(&[root], 120, None, vec![child("/eu", eu0)]), 0).await;
        let eu =
            cfg_with(&[eu0], 120, Some(child("/eu", root)), vec![child("/eu/sub", eu1)]);
        let e0 = start(eu, 0).await;
        let sub = cfg_with(&[eu1], 120, Some(child("/eu/sub", eu0)), vec![]);
        let e1 = start(sub, 0).await;
        ([r, e0, e1], [addr(eu0), addr(eu1)])
    }

    fn reader_at(base: &str, addrs: &[SocketAddr]) -> ResolverRead {
        let mut cfg = client_cfg(addrs);
        cfg.base = p(base);
        ResolverRead::new(cfg, DesiredAuth::Anonymous)
    }

    /// A reader asks one member, picked at random, so ask with many.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_follows_a_referral_to_a_member_it_still_lists() {
        let _ = env_logger::try_init();
        let (_servers, addrs) = a_member_moved_to_a_child().await;
        let x = [p("/eu/sub/x")];
        let w = writer(&addrs[1..]);
        w.publish(x.iter().cloned()).await.unwrap();
        let mut failed = 0;
        for _ in 0..20 {
            if published(&reader_at("/eu", &addrs), &x).await.is_empty() {
                failed += 1
            }
        }
        assert_eq!(failed, 0, "{failed} of 20 readers did not find it");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn list_matching_reaches_a_member_it_still_lists() {
        let _ = env_logger::try_init();
        let (_servers, addrs) = a_member_moved_to_a_child().await;
        let paths = BTreeSet::from([p("/eu/a"), p("/eu/sub/x")]);
        let w = writer(&addrs[..1]);
        w.publish(paths.iter().cloned()).await.unwrap();
        let all = crate::resolver_client::Glob::new(literal!("/eu/**")).unwrap();
        let all = crate::resolver_client::GlobSet::new(true, iter::once(all)).unwrap();
        let mut wrong = 0;
        for _ in 0..20 {
            let found = reader_at("/eu", &addrs).list_matching(&all).await;
            let found: BTreeSet<Path> = found
                .iter()
                .flat_map(|batches| batches.iter())
                .flat_map(|batch| batch.iter().cloned())
                .collect();
            if found != paths {
                wrong += 1
            }
        }
        assert_eq!(wrong, 0, "{wrong} of 20 lists were incomplete");
    }

    /// Each member holds one of the paths and refers the other.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_two_members_accept_between_them_is_not_an_error() {
        let _ = env_logger::try_init();
        let (_servers, addrs) = a_member_moved_to_a_child().await;
        let w = writer_at("/eu", &addrs, "127.0.0.1:1");
        let (a, x) = ([p("/eu/a")], [p("/eu/sub/x")]);
        let r = w.publish(a.iter().chain(x.iter()).cloned()).await;
        converges_to("eu0", &reader(addrs[0]), &a, &a).await;
        converges_to("eu1", &reader(addrs[1]), &x, &x).await;
        assert!(r.is_ok(), "{r:?}");
    }

    /// The root mounts the child at /a, and the child thinks it is at /a/z, so
    /// they refer /a/p to each other until the child's config is fixed.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_error_from_too_many_referrals_clears_once_the_path_is_published() {
        let _ = env_logger::try_init();
        let (root, sub) = (free_port(), free_port());
        let bad = cfg_with(&[sub], 120, Some(child("/a/z", root)), vec![]);
        let good = cfg_with(&[sub], 120, Some(child("/a", root)), vec![]);
        let s = start(bad, 0).await;
        let w = writer(&[addr(root)]);
        let mut events = w.events().unwrap();
        let path = [p("/a/p")];
        assert!(w.publish(path.iter().cloned()).await.is_err());
        let _root = start(cfg_with(&[root], 120, None, vec![child("/a", sub)]), 0).await;
        w.publish([p("/t/x")]).await.unwrap();
        time::sleep(Duration::from_secs(2)).await;
        drop(s);
        let _s = start(good, 0).await;
        // the first may find the old connection dead
        let _ = w.publish([p("/a/y")]).await;
        w.publish(path.iter().cloned()).await.unwrap();
        converges_to("sub", &reader(addr(sub)), &path, &path).await;
        time::sleep(Duration::from_millis(500)).await;
        let mut last = crate::publisher::PublishErrors::default();
        while let Ok(mut batch) = events.try_recv() {
            for ev in batch.drain(..).filter(|ev| ev.path == path[0]) {
                last = ev.errors
            }
        }
        assert!(last.is_empty(), "it is published, and we are told {last:?}");
    }

    /// One cluster of a batch is down; another path of it is referred.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_referral_is_followed_when_another_cluster_is_down() {
        let _ = env_logger::try_init();
        let (root, eu, us) = (free_port(), free_port(), free_port());
        let children = vec![child("/eu", eu), child("/us", us)];
        let _root = start(cfg_with(&[root], 120, None, children), 0).await;
        let eu_srv =
            start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
        let _us = start(cfg_with(&[us], 120, Some(child("/us", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        w.publish([p("/eu/known")]).await.unwrap();
        drop(eu_srv);
        // the first may find the old connection dead
        let _ = w.publish([p("/eu/a")]).await;
        assert!(w.publish([p("/eu/b"), p("/us/x")]).await.is_err());
        converges_to("us", &reader(addr(us)), &[p("/us/x")], &[p("/us/x")]).await;
    }

    /// The writer still lists eu1 as a member of /eu; it now serves /eu/sub.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_on_a_member_moved_to_a_child_survives_its_restart() {
        let _ = env_logger::try_init();
        let (eu0, eu1) = (free_port(), free_port());
        let root = free_port();
        let _e0 = start(
            cfg_with(&[eu0], 120, Some(child("/eu", root)), vec![child("/eu/sub", eu1)]),
            0,
        )
        .await;
        let sub_cfg = cfg_with(&[eu1], 120, Some(child("/eu/sub", eu0)), vec![]);
        let e1 = start(sub_cfg.clone(), 0).await;
        let w = writer_at("/eu", &[addr(eu0), addr(eu1)], "127.0.0.1:1");
        let x = [p("/eu/sub/x")];
        w.publish(x.iter().cloned()).await.unwrap();
        converges_to("before", &reader(addr(eu1)), &x, &x).await;
        drop(e1);
        let _e1 = start(sub_cfg, 0).await;
        for i in 0..4 {
            let _ = w.publish([p(&format!("/eu/sub/tick{i}"))]).await;
            time::sleep(Duration::from_millis(300)).await;
        }
        converges_to("after", &reader(addr(eu1)), &x, &x).await;
    }

    /// Half way through a rolling restart that adds a child.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unpublish_reaches_a_member_that_still_holds_the_path() {
        let _ = env_logger::try_init();
        let (eu, sub, root) = ([free_port(), free_port()], free_port(), free_port());
        let old = cfg_with(&eu, 120, Some(child("/eu", root)), vec![]);
        let new =
            cfg_with(&eu, 120, Some(child("/eu", root)), vec![child("/eu/sub", sub)]);
        let e0 = start(old.clone(), 0).await;
        let _e1 = start(old, 1).await;
        let _sub =
            start(cfg_with(&[sub], 120, Some(child("/eu/sub", eu[0])), vec![]), 0).await;
        let w = writer_at("/eu", &[addr(eu[0]), addr(eu[1])], "127.0.0.1:1");
        let x = [p("/eu/sub/x")];
        w.publish(x.iter().cloned()).await.unwrap();
        converges_to("e0", &reader(addr(eu[0])), &x, &x).await;
        converges_to("e1", &reader(addr(eu[1])), &x, &x).await;
        drop(e0);
        let _e0 = start(new, 0).await;
        for i in 0..4 {
            let _ = w.publish([p(&format!("/eu/tick{i}"))]).await;
            time::sleep(Duration::from_millis(300)).await;
        }
        w.unpublish(x.iter().cloned()).await.unwrap();
        time::sleep(Duration::from_millis(500)).await;
        converges_to("e1 after", &reader(addr(eu[1])), &x, &[]).await;
    }

    /// The caller gives up while it waits for a cluster that does not answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_publish_still_follows_its_referral() {
        let _ = env_logger::try_init();
        let (root, us) = (free_port(), free_port());
        // accepts and says nothing
        let deaf = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let eu = deaf.local_addr().unwrap().port();
        let children = vec![child("/eu", eu), child("/us", us)];
        let _root = start(cfg_with(&[root], 120, None, children), 0).await;
        let _us = start(cfg_with(&[us], 120, Some(child("/us", root)), vec![]), 0).await;
        let w = writer(&[addr(root)]);
        let short = Duration::from_secs(1);
        let _ = time::timeout(short, w.publish([p("/eu/known")])).await;
        let r = time::timeout(short, w.publish([p("/eu/b"), p("/us/x")])).await;
        assert!(r.is_err());
        converges_to("us", &reader(addr(us)), &[p("/us/x")], &[p("/us/x")]).await;
    }
}

mod publisher {
    use crate::{
        config::Config as ClientConfig,
        publisher::{
            BindCfg, DesiredAuth, Event as PEvent, PublishFlags, Publisher,
            PublisherBuilder, Val,
        },
        resolver_client::ResolverRead,
        resolver_server::{Server, config::Config as ServerConfig},
        subscriber::{Event, SubId, Subscriber, SubscriberBuilder, UpdatesFlags, Value},
    };
    use anyhow::Result;
    use arcstr::literal;
    use futures::{channel::mpsc, channel::oneshot, prelude::*, select_biased};
    use log::debug;
    use netidx_core::path::Path;
    use netidx_netproto::resolver::PublisherPriority;
    use parking_lot::Mutex;
    use poolshark::global::GPooled;
    use std::{
        iter,
        net::{IpAddr, SocketAddr},
        sync::Arc,
        time::Duration,
    };
    use tokio::{
        task::{self, JoinHandle},
        time::{self, Instant},
    };

    #[test]
    fn bindcfg() {
        let _ = env_logger::try_init();
        let addr: IpAddr = "192.168.0.0".parse().unwrap();
        let netmask: IpAddr = "255.255.0.0".parse().unwrap();
        assert_eq!(BindCfg::Match { addr, netmask }, "192.168.0.0/16".parse().unwrap());
        let addr: IpAddr = "ffff:1c00:2700:3c00::".parse().unwrap();
        let netmask: IpAddr = "ffff:ffff:ffff:ffff::".parse().unwrap();
        let bc: BindCfg = "ffff:1c00:2700:3c00::/64".parse().unwrap();
        assert_eq!(BindCfg::Match { addr, netmask }, bc);
        let addr: SocketAddr = "127.0.0.1:1234".parse().unwrap();
        assert_eq!(BindCfg::Exact(addr), "127.0.0.1:1234".parse().unwrap());
        let addr: SocketAddr = "[ffff:1c00:2700:3c00::]:1234".parse().unwrap();
        assert_eq!(BindCfg::Exact(addr), "[ffff:1c00:2700:3c00::]:1234".parse().unwrap());
        assert!("192.168.0.1".parse::<BindCfg>().is_err());
        assert!("192.168.0.1:12345/16".parse::<BindCfg>().is_err());
        assert!("192.168.0.1/8/foo".parse::<BindCfg>().is_err());
        assert!("ffff:1c00:2700:3c00::".parse::<BindCfg>().is_err());
    }

    async fn run_publisher(
        cfg: ClientConfig,
        default_destroyed: Arc<Mutex<bool>>,
        tx: oneshot::Sender<()>,
        auth: DesiredAuth,
    ) {
        let check_user = match &auth {
            DesiredAuth::Tls { .. } => true,
            _ => false,
        };
        let publisher = Publisher::new(
            cfg,
            auth,
            "127.0.0.1/32".parse().unwrap(),
            PublisherPriority::Normal,
            768,
            3,
        )
        .await
        .unwrap();
        let vp = publisher.publish("/app/v0".into(), Value::U64(0)).unwrap();
        publisher.alias(vp.id(), "/app/v1".into()).unwrap();
        let mut dfp: Option<Val> = None;
        let mut _adv: Option<Val> = None;
        let mut df = publisher.publish_default("/app/q".into()).unwrap();
        df.advertise("/app/q/adv".into()).unwrap();
        publisher.flushed().await;
        tx.send(()).unwrap();
        let (tx, mut rx) = mpsc::channel(10);
        let (tx_ev, mut rx_ev) = mpsc::unbounded();
        publisher.events(tx_ev);
        publisher.writes(vp.id(), tx);
        loop {
            select_biased! {
                e = rx_ev.select_next_some() => match e {
                    PEvent::Subscribe(_, _) | PEvent::Unsubscribe(_, _) => (),
                    PEvent::Destroyed(id) => {
                        assert!(id == dfp.unwrap().id());
                        dfp = None;
                        *default_destroyed.lock() = true;
                    }
                },
                (p, reply) = df.select_next_some() => {
                    assert!(p.starts_with("/app/q"));
                    if &*p == "/app/q/foo" {
                        let f = PublishFlags::DESTROY_ON_IDLE;
                        let p =
                            publisher.publish_with_flags(f, p, Value::Bool(true)).unwrap();
                        dfp = Some(p);
                        let _ = reply.send(());
                    } else if &*p == "/app/q/adv" {
                        _adv = Some(publisher.publish(p, Value::Bool(false)).unwrap());
                        let _ = reply.send(());
                    } else {
                        panic!("unexpected default subscription {}", p);
                    }
                },
                mut batch = rx.select_next_some() => {
                    let mut ub = publisher.start_batch();
                    for req in batch.drain(..) {
                        if check_user {
                            assert!(publisher.user(&req.client).is_some())
                        }
                        vp.update(&mut ub, req.value);
                    }
                    ub.commit(None).await;
                }
            }
        }
    }

    async fn run_subscriber(
        cfg: ClientConfig,
        default_destroyed: Arc<Mutex<bool>>,
        auth: DesiredAuth,
    ) {
        let subscriber = Subscriber::new(cfg, auth).unwrap();
        let vs =
            subscriber.subscribe_nondurable_one("/app/v0".into(), None).await.unwrap();
        // we should be able to subscribe to an alias and it should
        // behave as if we just cloned the existing
        // subscription. E.G. no extra values in the channel.
        let va =
            subscriber.subscribe_nondurable_one("/app/v1".into(), None).await.unwrap();
        let q =
            subscriber.subscribe_nondurable_one("/app/q/foo".into(), None).await.unwrap();
        assert_eq!(q.last(), Event::Update(Value::Bool(true)));
        let (_, res) =
            subscriber.resolver().resolve(iter::once("/app/q/adv".into())).await.unwrap();
        assert_eq!(res.len(), 1);
        let a =
            subscriber.subscribe_nondurable_one("/app/q/adv".into(), None).await.unwrap();
        assert_eq!(a.last(), Event::Update(Value::Bool(false)));
        drop(q);
        drop(a);
        let mut c: u64 = 0;
        let (tx, mut rx) = mpsc::channel(10);
        let flags = UpdatesFlags::BEGIN_WITH_LAST | UpdatesFlags::NO_SPURIOUS;
        vs.updates(flags, tx.clone());
        va.updates(flags, tx);
        loop {
            match rx.next().await {
                None => panic!("publisher died"),
                Some(mut batch) => {
                    for (_, v) in batch.drain(..) {
                        match v {
                            Event::Update(Value::U64(v)) => {
                                assert_eq!(c, v);
                                c += 1;
                                vs.write(Value::U64(c));
                            }
                            v => panic!("unexpected value from publisher {:?}", v),
                        }
                    }
                }
            }
            if c == 100 {
                break;
            }
        }
        if !*default_destroyed.lock() {
            panic!("default publisher value was not destroyed on idle")
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn publish_subscribe() {
        let _ = env_logger::try_init();
        let server_cfg = ServerConfig::load("../cfg/simple-server.json")
            .expect("load simple server config");
        let mut client_cfg = ClientConfig::load("../cfg/simple-client.json")
            .expect("load simple client config");
        let server = Server::new(server_cfg, false, 0).await.expect("start server");
        client_cfg.addrs[0].0 = *server.local_addr();
        client_cfg.detach();
        let default_destroyed = Arc::new(Mutex::new(false));
        let (tx, ready) = oneshot::channel();
        task::spawn(run_publisher(
            client_cfg.clone(),
            default_destroyed.clone(),
            tx,
            DesiredAuth::Anonymous,
        ));
        time::timeout(Duration::from_secs(1), ready).await.unwrap().unwrap();
        run_subscriber(client_cfg, default_destroyed, DesiredAuth::Anonymous).await;
        drop(server);
    }

    /// A channel joining a busy subscription gets the last value first and
    /// every later update after it, in order, and a channel already on the
    /// subscription gets no replay.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_joining_channel_gets_its_replay_alone_in_order() -> Result<()> {
        const N: u64 = 3000;
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let v = env.publisher().publish(Path::from("/busy"), 0u64)?;
        let pb = env.publisher().clone();
        let dv = env.subscriber().subscribe(Path::from("/busy"));
        dv.wait_subscribed().await?;
        // every reader drains on its own: a full channel holds the
        // connection back
        let reader = |r: usize| {
            let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
            dv.updates(UpdatesFlags::BEGIN_WITH_LAST, tx);
            task::spawn(async move {
                let mut seen = None;
                while seen != Some(N) {
                    let batch = time::timeout(Duration::from_secs(10), rx.next())
                        .await
                        .expect("no update")
                        .expect("the subscription ended");
                    for (_, ev) in batch.iter() {
                        let Event::Update(Value::U64(i)) = ev else { panic!("{ev:?}") };
                        if let Some(prev) = seen {
                            assert_eq!(prev + 1, *i, "reader {r} out of order");
                        }
                        seen = Some(*i);
                    }
                }
            })
        };
        let mut readers = vec![reader(0)];
        let publish = task::spawn(async move {
            for i in 1..=N {
                let mut b = pb.start_batch();
                v.update(&mut b, i);
                b.commit(None).await;
                if i % 64 == 0 {
                    task::yield_now().await;
                }
            }
            v
        });
        for r in 1..4u64 {
            while !matches!(dv.last(), Event::Update(Value::U64(i)) if i >= 500 * r) {
                time::sleep(Duration::from_millis(1)).await;
            }
            readers.push(reader(r as usize));
        }
        let _v = publish.await?;
        for r in readers {
            r.await?;
        }
        Ok(())
    }

    /// A durable subscription to a path whose previous one was dropped while
    /// its subscribe was in flight is told its updates under its own id.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_replacing_one_dropped_mid_subscribe_gets_its_updates() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let mut df = pb.publish_default(Path::from("/held"))?;
        pb.flushed().await;
        let path = Path::from("/held/x");
        let d1 = sub.subscribe(path.clone());
        // the publisher holds d1's subscribe until it is answered
        let (asked, reply) = df.next().await.expect("the default publisher ended");
        assert_eq!(asked, path);
        drop(d1);
        let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
        let d2 =
            sub.subscribe_updates(path.clone(), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
        // d2 leaves the dead set when the resubscription task takes it up,
        // which then joins it to d1's subscribe before polling that again
        while sub.durable_stats().dead > 0 {
            time::sleep(Duration::from_millis(1)).await;
        }
        let v = pb.publish(path.clone(), 42u64)?;
        let _ = reply.send(());
        d2.wait_subscribed().await?;
        let mut b = pb.start_batch();
        v.update(&mut b, 43u64);
        b.commit(None).await;
        let mut seen = vec![];
        let deadline = Instant::now() + Duration::from_secs(30);
        while !seen.contains(&(d2.id(), Event::Update(Value::U64(43)))) {
            match time::timeout_at(deadline, rx.next()).await {
                Ok(Some(mut batch)) => seen.extend(batch.drain(..)),
                _ => panic!("d2 {:?} saw {seen:?}", d2.id()),
            }
        }
        assert_eq!(seen[0], (d2.id(), Event::Update(Value::U64(42))), "{seen:?}");
        Ok(())
    }

    /// A durable subscription made beside a live non-durable one of its
    /// path holds that one's `Val`, and is told its events under its id.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_beside_a_live_val_gets_its_updates() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/shared");
        let _v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let val = sub.subscribe_nondurable_one(path.clone(), None).await?;
        let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
        let dv = sub.subscribe_updates(path, [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
        dv.wait_subscribed().await?;
        let batch = time::timeout(Duration::from_secs(30), rx.next())
            .await?
            .expect("the subscription ended");
        assert_eq!(batch[0], (dv.id(), Event::Update(Value::U64(42))), "{batch:?}");
        assert_eq!(dv.id(), val.id());
        Ok(())
    }

    /// A Dval made just after its path's only Val was dropped subscribes on
    /// its own, so the dropped Val's unsubscribe is none of its business.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_after_a_dropped_val_is_not_unsubscribed_by_it() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/shared");
        let _v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        drop(sub.subscribe_nondurable_one(path.clone(), None).await?);
        let dv = sub.subscribe(path);
        time::timeout(Duration::from_secs(30), dv.wait_subscribed()).await??;
        assert_eq!(dv.last(), Event::Update(Value::U64(42)));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn tls_publish_subscribe() {
        let _ = env_logger::try_init();
        // CR claude for claude: [test-gap/medium] The client, publisher and resolver
        // certificates in cfg/tls expire on 2027-02-03, and every test that uses them
        // fails after that. Fix: make them when the tests run, or issue ones that last as
        // long as the CA (2045). (rv-test-01)
        #[cfg(unix)]
        let server_cfg = ServerConfig::load("../cfg/tls/resolver/resolver.json")
            .expect("load tls server config");
        #[cfg(windows)]
        let server_cfg = ServerConfig::load("../cfg/tls/resolver/resolver-win.json")
            .expect("load tls server config");
        let mut pub_cfg = ClientConfig::load("../cfg/tls/publisher/client.json")
            .expect("failed to load tls publisher config");
        let mut sub_cfg = ClientConfig::load("../cfg/tls/client/client.json")
            .expect("failed to load subscriber cfg");
        let default_destroyed = Arc::new(Mutex::new(false));
        let (tx, ready) = oneshot::channel();
        let server = Server::new(server_cfg, false, 0).await.expect("start server");
        pub_cfg.addrs[0].0 = *server.local_addr();
        pub_cfg.detach();
        sub_cfg.addrs[0].0 = *server.local_addr();
        sub_cfg.detach();
        task::spawn(run_publisher(
            pub_cfg.clone(),
            default_destroyed.clone(),
            tx,
            DesiredAuth::Tls { identity: None },
        ));
        time::timeout(Duration::from_secs(1), ready).await.unwrap().unwrap();
        run_subscriber(pub_cfg, default_destroyed, DesiredAuth::Tls { identity: None })
            .await;
        drop(server)
    }

    // Soak harness for cold one-shot subscribes: a fresh Subscriber (new
    // resolver read connection + new publisher connection + new TLS handshake +
    // new token each time) subscribes once to /app/v0 and is dropped. Hammered
    // in a loop, counting failures. Ignored by default (it is a soak, ~50s);
    // run with `cargo test -p netidx cold_subscribe_churn -- --ignored
    // --nocapture`. The cold path is the one that broke under renewal: every
    // fresh Subscriber builds its own empty-cache `CachedConnector`, unlike a
    // persistent (durable) subscriber that builds its connector once.
    async fn cold_subscribe_churn(
        server_cfg: ServerConfig,
        cfg: ClientConfig,
        auth: DesiredAuth,
        iters: usize,
    ) {
        let server = Server::new(server_cfg, false, 0).await.expect("start server");
        let mut cfg = cfg;
        cfg.addrs[0].0 = *server.local_addr();
        cfg.detach();
        let default_destroyed = Arc::new(Mutex::new(false));
        let (tx, ready) = oneshot::channel();
        task::spawn(run_publisher(cfg.clone(), default_destroyed, tx, auth.clone()));
        time::timeout(Duration::from_secs(5), ready).await.unwrap().unwrap();
        let mut ok = 0usize;
        let mut fail = 0usize;
        for i in 0..iters {
            let sub = Subscriber::new(cfg.clone(), auth.clone()).unwrap();
            let start = Instant::now();
            let r = sub
                .subscribe_nondurable_one("/app/v0".into(), Some(Duration::from_secs(5)))
                .await;
            match r {
                Ok(_) => ok += 1,
                Err(e) => {
                    fail += 1;
                    println!("FAIL iter={i} elapsed={:?} err={e}", start.elapsed());
                }
            }
            drop(sub);
            time::sleep(Duration::from_millis(250)).await;
        }
        println!("cold_subscribe_churn: ok={ok} fail={fail}");
        drop(server);
        assert_eq!(fail, 0, "cold subscribe stalled {fail} / {iters} times");
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn cold_subscribe_churn_anon() {
        let _ = env_logger::try_init();
        let server_cfg = ServerConfig::load("../cfg/simple-server.json").unwrap();
        let cfg = ClientConfig::load("../cfg/simple-client.json").unwrap();
        cold_subscribe_churn(server_cfg, cfg, DesiredAuth::Anonymous, 200).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn cold_subscribe_churn_tls() {
        let _ = env_logger::try_init();
        #[cfg(unix)]
        let server_cfg = ServerConfig::load("../cfg/tls/resolver/resolver.json").unwrap();
        #[cfg(windows)]
        let server_cfg =
            ServerConfig::load("../cfg/tls/resolver/resolver-win.json").unwrap();
        let cfg = ClientConfig::load("../cfg/tls/client/client.json").unwrap();
        cold_subscribe_churn(server_cfg, cfg, DesiredAuth::Tls { identity: None }, 200)
            .await;
    }

    // Mint a self-contained renewal lab in a tempdir: NGEN fresh CA-signed
    // (cert, key) generations per identity plus initial "live" files, all
    // chained to the repo's checked-in test CA, with server/client/publisher
    // configs pointing at the live files. Returns None (test skips) if openssl
    // or the CA material isn't available. The CA is copied into the tempdir so
    // signing's serial file doesn't touch the source tree.
    #[cfg(unix)]
    fn mint_renew_lab() -> Option<std::path::PathBuf> {
        use std::{path::Path, process::Command};
        const NGEN: usize = 4;
        let ca_src = Path::new("../cfg/tls/ca");
        if !ca_src.join("certificate").exists()
            || !Command::new("openssl")
                .arg("version")
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false)
        {
            return None;
        }
        let dir =
            std::env::temp_dir().join(format!("netidx-renewlab-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).ok()?;
        std::fs::copy(ca_src.join("certificate"), dir.join("ca.pem")).ok()?;
        std::fs::copy(ca_src.join("private.key"), dir.join("ca.key")).ok()?;
        let ca = dir.join("ca.pem");
        let cak = dir.join("ca.key");
        let run = |args: &[&str]| {
            Command::new("openssl")
                .args(args)
                .output()
                .map(|o| o.status.success())
                .unwrap_or(false)
        };
        let s = |p: &Path| p.to_str().unwrap().to_string();
        let mint = |id: &str, san: &str| -> bool {
            let d = dir.join(id);
            std::fs::create_dir_all(&d).ok();
            let ext = d.join("ext.cnf");
            std::fs::write(
                &ext,
                format!(
                    "basicConstraints=critical,CA:FALSE\n\
                     keyUsage=nonRepudiation,digitalSignature,keyEncipherment\n\
                     subjectAltName=DNS:{san}\n"
                ),
            )
            .ok();
            for g in 0..NGEN {
                let key = s(&d.join(format!("key{g}.pem")));
                let req = s(&d.join(format!("req{g}")));
                let cert = s(&d.join(format!("cert{g}.pem")));
                let subj = format!("/CN={san}/C=US/ST=State/L=City/O=example");
                let ok = run(&["genrsa", "-out", &key, "2048"])
                    && run(&[
                        "req", "-new", "-key", &key, "-sha512", "-out", &req, "-subj",
                        &subj,
                    ])
                    && run(&[
                        "x509",
                        "-req",
                        "-in",
                        &req,
                        "-CA",
                        &s(&ca),
                        "-CAkey",
                        &s(&cak),
                        "-CAcreateserial",
                        "-out",
                        &cert,
                        "-days",
                        "730",
                        "-sha512",
                        "-extfile",
                        &s(&ext),
                    ]);
                if !ok {
                    return false;
                }
            }
            std::fs::copy(d.join("cert0.pem"), d.join("certificate.pem")).is_ok()
                && std::fs::copy(d.join("key0.pem"), d.join("private.key")).is_ok()
        };
        if !(mint("resolver", "resolver.example.com")
            && mint("publisher", "publisher.example.com")
            && mint("client", "client.example.com"))
        {
            return None;
        }
        let live = |id: &str, f: &str| s(&dir.join(id).join(f));
        let server = format!(
            r#"{{"parent":null,"children":[],"member_servers":[{{"pid_file":"",
            "id_map_command":"../cfg/tls/id","addr":"127.0.0.1:0","max_connections":768,
            "hello_timeout":10,"reader_ttl":60,"writer_ttl":120,
            "auth":{{"Tls":{{"name":"resolver.example.com","trusted":"{ca}",
            "certificate":"{cert}","private_key":"{key}"}}}}}}],
            "perms":{{"/":{{"user":"swlpd"}}}}}}"#,
            ca = s(&ca),
            cert = live("resolver", "certificate.pem"),
            key = live("resolver", "private.key"),
        );
        let client = |id: &str| {
            format!(
                r#"{{"addrs":[["127.0.0.1:0",{{"Tls":"resolver.example.com"}}]],
                "base":"/","default_auth":"Tls","tls":{{"identities":{{"example.com":{{
                "trusted":"{ca}","certificate":"{cert}","private_key":"{key}"}}}}}}}}"#,
                ca = s(&ca),
                cert = live(id, "certificate.pem"),
                key = live(id, "private.key"),
            )
        };
        std::fs::write(dir.join("server.json"), server).ok()?;
        std::fs::write(dir.join("client.json"), client("client")).ok()?;
        std::fs::write(dir.join("publisher.json"), client("publisher")).ok()?;
        Some(dir)
    }

    // Regression test for the cold-subscribe-under-renewal failure: cold
    // subscribers churn while a background "renewer" rotates the resolver,
    // publisher, AND client certs through fresh CA-signed generations — cert
    // first, then (after a deliberately exaggerated skew window) key, exactly as
    // `renewd` installs them as two separate files. Before the `Cached::load`
    // retry fix a fresh Subscriber that built its connector during that window
    // hit a rustls KeyMismatch with nothing cached to fall back to and failed
    // the resolve outright (~6% here); persistent subscribers were immune. Must
    // hold at 0 failures.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn cold_subscribe_under_renewal() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let _ = env_logger::try_init();
        let lab = match mint_renew_lab() {
            Some(d) => d,
            None => {
                println!("skipping: openssl or test CA unavailable");
                return;
            }
        };
        let labs = lab.to_str().unwrap().to_string();
        let server_cfg = ServerConfig::load(lab.join("server.json")).unwrap();
        let mut pub_cfg = ClientConfig::load(lab.join("publisher.json")).unwrap();
        let mut sub_cfg = ClientConfig::load(lab.join("client.json")).unwrap();
        let server = Server::new(server_cfg, false, 0).await.expect("start server");
        pub_cfg.addrs[0].0 = *server.local_addr();
        pub_cfg.detach();
        sub_cfg.addrs[0].0 = *server.local_addr();
        sub_cfg.detach();
        let default_destroyed = Arc::new(Mutex::new(false));
        let (tx, ready) = oneshot::channel();
        task::spawn(run_publisher(
            pub_cfg,
            default_destroyed,
            tx,
            DesiredAuth::Tls { identity: None },
        ));
        time::timeout(Duration::from_secs(5), ready).await.unwrap().unwrap();
        // Rotate each identity's cert then key as separate atomic renames, with
        // a skew window in between, so a reader can momentarily see new-cert /
        // old-key. The 40ms window is exaggerated (real renewd is sub-ms) to make
        // the race reliably reproducible.
        let stop = Arc::new(AtomicBool::new(false));
        let renewer = task::spawn({
            let stop = stop.clone();
            async move {
                let ids = ["resolver", "publisher", "client"];
                let mut g = 1usize;
                let mut n = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    let dir = format!("{labs}/{}", ids[n % ids.len()]);
                    let swap = |src: String, live: String| {
                        let tmp = format!("{live}.tmp");
                        if std::fs::copy(&src, &tmp).is_ok() {
                            let _ = std::fs::rename(&tmp, &live);
                        }
                    };
                    swap(format!("{dir}/cert{g}.pem"), format!("{dir}/certificate.pem"));
                    time::sleep(Duration::from_millis(40)).await;
                    swap(format!("{dir}/key{g}.pem"), format!("{dir}/private.key"));
                    n += 1;
                    if n % ids.len() == 0 {
                        g = (g + 1) % 4;
                    }
                    time::sleep(Duration::from_millis(250)).await;
                }
            }
        });
        let mut ok = 0usize;
        let mut fail = 0usize;
        for i in 0..200 {
            let sub =
                Subscriber::new(sub_cfg.clone(), DesiredAuth::Tls { identity: None })
                    .unwrap();
            let start = Instant::now();
            let r = sub
                .subscribe_nondurable_one("/app/v0".into(), Some(Duration::from_secs(5)))
                .await;
            match r {
                Ok(_) => ok += 1,
                Err(e) => {
                    fail += 1;
                    println!("FAIL iter={i} elapsed={:?} err={e}", start.elapsed());
                }
            }
            drop(sub);
            time::sleep(Duration::from_millis(150)).await;
        }
        stop.store(true, Ordering::Relaxed);
        let _ = renewer.await;
        println!("cold_subscribe_under_renewal: ok={ok} fail={fail}");
        drop(server);
        let _ = std::fs::remove_dir_all(&lab);
        assert_eq!(fail, 0, "cold subscribe failed {fail}/200 under active renewal");
    }

    /// Kerberos end-to-end test against an in-process KDC. Mirrors
    /// `tls_publish_subscribe` but uses real GSSAPI handshakes between
    /// resolver/publisher/subscriber. Held by `_env` for the duration to
    /// keep `KRB5_CONFIG`/`KRB5CCNAME`/`KRB5_KTNAME` pointed at this
    /// fixture's tempdir; the guard serializes against other krb5 tests
    /// that share the same process-wide env.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn krb5_publish_subscribe() {
        use super::kdc::TestKdc;
        use crate::config::{self as cconfig, DefaultAuthMech, file as cfile};
        use crate::resolver_server::config::{self as sconfig, PMap, file as sfile};
        use arcstr::ArcStr;
        use std::collections::HashMap;

        let _ = env_logger::try_init();

        const RESOLVER_SPN: &str = "netidx/test.example.com@EXAMPLE.COM";
        const PUBLISHER_SPN: &str = "publisher/test.example.com@EXAMPLE.COM";
        const USER_UPN: &str = "testuser@EXAMPLE.COM";
        const USER_PASS: &str = "testpass";

        // Bring up the KDC and provision principals/keytabs/ccache. All of
        // this is blocking (spawning kdb5_util, krb5kdc, kadmin.local,
        // kinit), so push it onto the blocking pool to keep the runtime
        // unblocked.
        let kdc = task::spawn_blocking(|| {
            let kdc = TestKdc::new();
            kdc.add_principal_with_password("testuser", USER_PASS);
            kdc.add_principal_random_key(RESOLVER_SPN);
            kdc.add_principal_random_key(PUBLISHER_SPN);
            kdc.export_keytab(RESOLVER_SPN);
            kdc.export_keytab(PUBLISHER_SPN);
            kdc.kinit("testuser", USER_PASS);
            kdc
        })
        .await
        .expect("kdc setup");
        let _env = kdc.apply_env().await;

        // Resolver server config: Krb5 auth, DoNotMap so the principal name
        // is used verbatim as the entity (skips id-mapping which would try
        // to resolve testuser@EXAMPLE.COM to a unix user via /bin/id), and
        // perms granting swlpd on / to testuser.
        let mut entity_perms = HashMap::new();
        entity_perms.insert(ArcStr::from(USER_UPN), ArcStr::from("swlpd"));
        let mut paths = HashMap::new();
        paths.insert(ArcStr::from("/"), entity_perms);
        let server_cfg = sfile::ConfigBuilder::default()
            .member_servers(vec![
                sfile::MemberServerBuilder::default()
                    .auth(sfile::Auth::Krb5(ArcStr::from(RESOLVER_SPN)))
                    .addr("127.0.0.1:0".parse().unwrap())
                    .bind_addr("127.0.0.1".parse().unwrap())
                    .id_map_type(sfile::IdMapType::DoNotMap)
                    .build()
                    .unwrap(),
            ])
            .perms(PMap(paths))
            .build()
            .unwrap();
        let server_cfg = sconfig::Config::from_file(server_cfg).expect("from_file");
        let server = Server::new(server_cfg, false, 0).await.expect("start server");
        let addr = *server.local_addr();

        // Client (resolver-side) config: same SPN as the resolver, used
        // when subscribers/publishers obtain a service ticket for the
        // resolver.
        let client_cfg = cfile::ConfigBuilder::default()
            .addrs(vec![(addr, cfile::Auth::Krb5(ArcStr::from(RESOLVER_SPN)))])
            .default_auth(DefaultAuthMech::Krb5)
            .default_bind_config("local")
            .build()
            .unwrap();
        let client_cfg = cconfig::Config::from_file(client_cfg).expect("from_file");

        let default_destroyed = Arc::new(Mutex::new(false));
        let (tx, ready) = oneshot::channel();
        let pub_auth = DesiredAuth::Krb5 {
            upn: Some(USER_UPN.to_string()),
            spn: Some(PUBLISHER_SPN.to_string()),
        };
        let sub_auth = DesiredAuth::Krb5 { upn: Some(USER_UPN.to_string()), spn: None };
        task::spawn(run_publisher(
            client_cfg.clone(),
            default_destroyed.clone(),
            tx,
            pub_auth,
        ));
        time::timeout(Duration::from_secs(5), ready).await.unwrap().unwrap();
        run_subscriber(client_cfg, default_destroyed, sub_auth).await;
        drop(server);
        drop(_env);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn slow_consumer() -> Result<()> {
        let _ = env_logger::try_init();
        let resolver = {
            use crate::resolver_server::config::{self, file};
            let cfg = file::ConfigBuilder::default()
                .member_servers(vec![
                    file::MemberServerBuilder::default()
                        .auth(file::Auth::Anonymous)
                        .addr("127.0.0.1:0".parse()?)
                        .bind_addr("127.0.0.1".parse()?)
                        .build()?,
                ])
                .build()?;
            let cfg = config::Config::from_file(cfg)?;
            crate::resolver_server::Server::new(cfg, false, 0).await?
        };
        let addr = *resolver.local_addr();
        let cfg = {
            use crate::config::{self, DefaultAuthMech, file};
            let cfg = file::ConfigBuilder::default()
                .addrs(vec![(addr, file::Auth::Anonymous)])
                .default_auth(DefaultAuthMech::Anonymous)
                .default_bind_config("local")
                .build()?;
            config::Config::from_file(cfg)?
        };
        let timeout = Duration::from_secs(10);
        let _cfg = cfg.clone();
        let pb: JoinHandle<Result<()>> = task::spawn(async move {
            let publisher = PublisherBuilder::new(_cfg).slack(3).build().await?;
            let v = publisher.publish(Path::from("/local/foo"), Value::from(42))?;
            loop {
                let mut batch = publisher.start_batch();
                for i in 0..1000 {
                    v.update(&mut batch, Value::from(i));
                }
                batch.commit(Some(timeout)).await;
                time::sleep(Duration::from_millis(10)).await;
                print!(".");
            }
        });
        let _cfg = cfg.clone();
        let slow_sub: JoinHandle<Result<()>> = task::spawn(async move {
            use futures::channel::mpsc;
            let subscriber = SubscriberBuilder::new(_cfg).build()?;
            let s = subscriber.subscribe(Path::from("/local/foo"));
            let (tx, rx) = mpsc::channel(3);
            s.updates(UpdatesFlags::empty(), tx);
            future::pending::<()>().await;
            drop(rx);
            Ok(())
        });
        let start = Instant::now();
        let mut last_update = Instant::now();
        let subscriber = SubscriberBuilder::new(cfg).build()?;
        let s = subscriber.subscribe(Path::from("/local/foo"));
        let mut hb = time::interval(Duration::from_secs(1));
        let (tx, mut rx) = mpsc::channel(3);
        s.updates(UpdatesFlags::empty(), tx);
        loop {
            tokio::select! {
                _ = hb.tick() => {
                    if dbg!(last_update.elapsed()) > timeout + Duration::from_secs(1) {
                        bail!("updates stopped for longer than timeout!")
                    }
                    if start.elapsed() > timeout * 5 {
                        break
                    }
                },
                _ = rx.select_next_some() => {
                    last_update = Instant::now();
                    print!("-");
                }
            }
        }
        slow_sub.abort();
        pb.abort();
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn write_receipts() -> Result<()> {
        let _ = env_logger::try_init();
        let resolver = {
            use crate::resolver_server::config::{self, file};
            let cfg = file::ConfigBuilder::default()
                .member_servers(vec![
                    file::MemberServerBuilder::default()
                        .auth(file::Auth::Anonymous)
                        .addr("127.0.0.1:0".parse()?)
                        .bind_addr("127.0.0.1".parse()?)
                        .build()?,
                ])
                .build()?;
            let cfg = config::Config::from_file(cfg)?;
            crate::resolver_server::Server::new(cfg, false, 0).await?
        };
        let addr = *resolver.local_addr();
        let cfg = {
            use crate::config::{self, DefaultAuthMech, file};
            let cfg = file::ConfigBuilder::default()
                .addrs(vec![(addr, file::Auth::Anonymous)])
                .default_auth(DefaultAuthMech::Anonymous)
                .default_bind_config("local")
                .build()?;
            config::Config::from_file(cfg)?
        };
        let _cfg = cfg.clone();
        let (ready, is_ready) = oneshot::channel();
        let pb: JoinHandle<Result<()>> = task::spawn(async move {
            let publisher = PublisherBuilder::new(_cfg).build().await?;
            let v = publisher.publish(Path::from("/local/foo"), Value::from(0u64))?;
            let (tx, mut rx) = mpsc::channel(64);
            publisher.writes(v.id(), tx);
            publisher.flushed().await;
            let _ = ready.send(());
            while let Some(mut batch) = rx.next().await {
                for mut req in batch.drain(..) {
                    match req.send_result.take() {
                        Some(r) => r.send(req.value),
                        None => bail!("write receipt was not requested"),
                    }
                }
            }
            Ok(())
        });
        let timeout = Duration::from_secs(30);
        time::timeout(timeout, is_ready).await??;
        let subscriber = SubscriberBuilder::new(cfg).build()?;
        let s =
            subscriber.subscribe_nondurable_one(Path::from("/local/foo"), None).await?;
        for i in 0..10u64 {
            let rx = s.write_with_recipt(Value::from(i));
            assert_eq!(time::timeout(timeout, rx).await??, Value::from(i));
        }
        let receipts = (0..10_000u64)
            .map(|i| s.write_with_recipt(Value::from(i)))
            .collect::<Vec<_>>();
        for (i, rx) in receipts.into_iter().enumerate() {
            assert_eq!(time::timeout(timeout, rx).await??, Value::from(i as u64));
        }
        pb.abort();
        drop(resolver);
        Ok(())
    }

    /// A client writes to a value and unsubscribes from it while the value's
    /// write channel is full. When the unsubscribe takes effect the write must
    /// already be in the channel, so a handler that drains after it sees the
    /// client go still gets it. A late write would leave only a short window,
    /// so the test looks many times.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_is_in_its_channel_before_the_unsubscribe_after_it() -> Result<()> {
        use super::errors::{anon_server, publisher, subscriber};
        const TO: Duration = Duration::from_secs(10);
        let _ = env_logger::try_init();
        let (_server, cfg) = anon_server().await?;
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let sub = subscriber(&cfg, DesiredAuth::Anonymous)?;
        for round in 0..50 {
            let path = Path::from(format!("/local/foo{round}"));
            let v = pb.publish(path.clone(), Value::from(0u64))?;
            // no room: the first write fills it
            let (tx, mut writes) = mpsc::channel(0);
            pb.writes(v.id(), tx);
            let (tx, mut events) = mpsc::unbounded();
            pb.events_for_id(v.id(), tx);
            pb.flushed().await;
            let s = sub.subscribe_nondurable_one(path, Some(TO)).await?;
            s.write(Value::from(1u64));
            s.flush().await?;
            s.write(Value::from(2u64));
            drop(s);
            let mut read = Vec::new();
            time::timeout(TO, async {
                loop {
                    select_biased! {
                        e = events.select_next_some() => if let PEvent::Unsubscribe(..) = e {
                            if let Ok(mut batch) = writes.try_recv() {
                                read.extend(batch.drain(..).map(|req| req.value));
                            }
                            break;
                        },
                        mut batch = writes.select_next_some() => {
                            read.extend(batch.drain(..).map(|req| req.value))
                        },
                    }
                }
            })
            .await?;
            assert_eq!(read, [Value::from(1u64), Value::from(2u64)], "round {round}");
        }
        Ok(())
    }

    struct PTestPub(mpsc::UnboundedSender<(bool, oneshot::Sender<()>)>);

    impl PTestPub {
        fn new(
            priority: PublisherPriority,
            cfg: crate::config::Config,
            v: Value,
        ) -> Self {
            let (tx, mut rx) = mpsc::unbounded();
            let t = Self(tx);
            task::spawn(async move {
                let mut publisher: Option<Publisher> = None;
                let mut _val: Option<Val> = None;
                let mut status = false;
                while let Some((up, reply)) = rx.next().await {
                    if up && !status {
                        let p = PublisherBuilder::new(cfg.clone())
                            .priority(priority)
                            .build()
                            .await?;
                        _val = Some(p.publish(Path::from("/local/foo"), v.clone())?);
                        p.flushed().await;
                        publisher = Some(p);
                        status = true
                    } else if status {
                        _val = None;
                        if let Some(p) = publisher.take() {
                            p.shutdown().await
                        }
                        status = false;
                    }
                    let _ = reply.send(());
                }
                Ok::<(), anyhow::Error>(())
            });
            t
        }

        async fn set_status(&mut self, up: bool) -> Result<()> {
            let (tx, rx) = oneshot::channel();
            self.0.unbounded_send((up, tx))?;
            Ok(rx.await?)
        }
    }

    async fn wait_val(rx: &mut mpsc::Receiver<GPooled<Vec<(SubId, Event)>>>) -> Value {
        while let Some(mut events) = rx.next().await {
            for (_, ev) in events.drain(..) {
                match ev {
                    Event::Unsubscribed => (),
                    Event::Update(v) => return v,
                }
            }
        }
        unreachable!()
    }

    async fn check_resolver(rclient: &ResolverRead) -> Result<()> {
        let (pubs, res) = rclient.resolve([Path::from(literal!("/local/foo"))]).await?;
        debug!("published {pubs:?}, resolved: {res:?}");
        assert_eq!(pubs.len(), 3);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].as_ref().unwrap().publishers.len(), 3);
        let mut saw_high = false;
        let mut saw_normal = false;
        let mut saw_low = false;
        for (_, pb) in pubs.iter() {
            match pb.priority {
                PublisherPriority::High => saw_high = true,
                PublisherPriority::Normal => saw_normal = true,
                PublisherPriority::Low => saw_low = true,
            }
        }
        assert!(saw_high);
        assert!(saw_normal);
        assert!(saw_low);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn priority() -> Result<()> {
        let _ = env_logger::try_init();
        let resolver = {
            use crate::resolver_server::config::{self, file};
            let cfg = file::ConfigBuilder::default()
                .member_servers(vec![
                    file::MemberServerBuilder::default()
                        .auth(file::Auth::Anonymous)
                        .addr("127.0.0.1:0".parse()?)
                        .bind_addr("127.0.0.1".parse()?)
                        .build()?,
                ])
                .build()?;
            let cfg = config::Config::from_file(cfg)?;
            crate::resolver_server::Server::new(cfg, false, 0).await?
        };
        let addr = *resolver.local_addr();
        let cfg = {
            use crate::config::{self, DefaultAuthMech, file};
            let cfg = file::ConfigBuilder::default()
                .addrs(vec![(addr, file::Auth::Anonymous)])
                .default_auth(DefaultAuthMech::Anonymous)
                .default_bind_config("local")
                .build()?;
            config::Config::from_file(cfg)?
        };
        let rclient = ResolverRead::new(cfg.clone(), DesiredAuth::Anonymous);
        let mut high =
            PTestPub::new(PublisherPriority::High, cfg.clone(), Value::I64(42));
        let mut normal =
            PTestPub::new(PublisherPriority::Normal, cfg.clone(), Value::I64(21));
        let mut low = PTestPub::new(PublisherPriority::Low, cfg.clone(), Value::I64(10));
        low.set_status(true).await?;
        for i in 0..1000 {
            debug!("loop iter {i}");
            debug!("turning on high");
            high.set_status(true).await?;
            debug!("turning on normal");
            normal.set_status(true).await?;
            check_resolver(&rclient).await?;
            let subscriber = SubscriberBuilder::new(cfg.clone()).build()?;
            let (tx, mut rx) = mpsc::channel(10);
            debug!("subscribing");
            let s = subscriber.subscribe_updates(
                Path::from("/local/foo"),
                [(UpdatesFlags::empty(), tx)],
            );
            assert_eq!(wait_val(&mut rx).await, Value::I64(42));
            debug!("turning off high");
            high.set_status(false).await?;
            debug!("waiting resub to normal");
            assert_eq!(wait_val(&mut rx).await, Value::I64(21)); // tweeeeenywon
            debug!("turning off normal");
            normal.set_status(false).await?;
            debug!("waiting resub to low");
            assert_eq!(wait_val(&mut rx).await, Value::I64(10));
            debug!("loop finished, dropping subscriber");
            drop(s)
        }
        Ok(())
    }
}

/// Surfacing why a durable subscription isn't subscribed.
mod errors {
    use crate::{
        config::Config as ClientConfig,
        protocol::resolver::Auth,
        publisher::{
            BindCfg, DesiredAuth, PublishError, PublishErrors, Publisher,
            PublisherBuilder,
        },
        resolver_client::{MAX_REQUEST, ResolverError, ResolverErrors, ResolverRead},
        resolver_server::{
            Server,
            config::{Config as ServerConfig, PMap, file as sfile},
        },
        subscriber::{
            SubId, SubscribeError, SubscribeErrors, Subscriber, SubscriberBuilder,
        },
        testing::free_port,
    };
    use anyhow::Result;
    use arcstr::{ArcStr, literal};
    use futures::{channel::mpsc, prelude::*};
    use netidx_core::path::Path;
    use poolshark::global::GPooled;
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::fmt::Debug;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;
    use tokio::time;

    const TO: Duration = Duration::from_secs(30);
    /// long enough for many retries of a subscription that keeps failing
    const QUIET: Duration = Duration::from_secs(2);

    /// A path only `test`, in this process, publishes. The port of a publisher
    /// that shuts down may go to another test's, which must not have what the
    /// first one's subscribers come back for.
    fn own_path(test: &str) -> Path {
        Path::from(format!("/app/{test}-{}", std::process::id()))
    }

    fn errs(es: &[SubscribeError]) -> SubscribeErrors {
        let mut r = SubscribeErrors::default();
        for e in es {
            r.insert(*e)
        }
        r
    }

    fn perrs(es: &[PublishError]) -> PublishErrors {
        let mut r = PublishErrors::default();
        for e in es {
            r.insert(*e)
        }
        r
    }

    fn rerrs(es: &[ResolverError]) -> ResolverErrors {
        let mut r = ResolverErrors::default();
        for e in es {
            r.insert(*e)
        }
        r
    }

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    pub(super) fn pmap(entries: &[(&str, &str)]) -> PMap {
        let mut m = HashMap::new();
        for (path, bits) in entries {
            let mut tbl = HashMap::new();
            tbl.insert(ArcStr::from("user"), ArcStr::from(*bits));
            m.insert(ArcStr::from(*path), tbl);
        }
        PMap(m)
    }

    fn anon_member(port: u16, writer_ttl: u64) -> sfile::MemberServer {
        sfile::MemberServerBuilder::default()
            .addr(addr(port))
            .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .auth(sfile::Auth::Anonymous)
            .writer_ttl(writer_ttl)
            .build()
            .unwrap()
    }

    fn tls_member(port: u16) -> sfile::MemberServer {
        tls_member_id_map(port, literal!("../cfg/tls/id"))
    }

    pub(super) fn tls_member_id_map(port: u16, id_map: ArcStr) -> sfile::MemberServer {
        sfile::MemberServerBuilder::default()
            .addr(addr(port))
            .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .auth(sfile::Auth::Tls {
                name: literal!("resolver.example.com"),
                trusted: literal!("../cfg/tls/ca/certificate"),
                certificate: literal!("../cfg/tls/resolver/certificate"),
                private_key: literal!("../cfg/tls/resolver/private.key"),
            })
            .id_map_command(id_map)
            .build()
            .unwrap()
    }

    /// Every member of the cluster, but only this one's permissions. Members
    /// are started from separate configs so that a test can make one of them
    /// disagree with the others about a path.
    pub(super) fn tls_cluster(ports: &[u16], perms: &[(&str, &str)]) -> sfile::Config {
        sfile::ConfigBuilder::default()
            .member_servers(ports.iter().map(|p| tls_member(*p)).collect::<Vec<_>>())
            .perms(pmap(perms))
            .build()
            .unwrap()
    }

    /// Start member `id`, waiting out a previous incarnation's listener.
    async fn start(cfg: sfile::Config, id: usize) -> Server {
        let cfg = ServerConfig::from_file(cfg).unwrap();
        let deadline = time::Instant::now() + Duration::from_secs(10);
        loop {
            match Server::new(cfg.clone(), false, id).await {
                Ok(s) => break s,
                Err(e) => {
                    if time::Instant::now() >= deadline {
                        panic!("member {id} would not start: {e}")
                    }
                    time::sleep(Duration::from_millis(50)).await
                }
            }
        }
    }

    /// The tls client config, pointed at a cluster on known ports.
    pub(super) fn tls_client(ports: &[u16]) -> Result<ClientConfig> {
        let mut cfg = ClientConfig::load("../cfg/tls/publisher/client.json")?;
        let auth = cfg.addrs[0].1.clone();
        cfg.addrs = ports.iter().map(|p| (addr(*p), auth.clone())).collect();
        cfg.detach();
        Ok(cfg)
    }

    /// The same config as a file the client will keep following. The tls paths
    /// inside it are relative to the working directory, not to the config, so
    /// writing it to a tempdir changes nothing but the addresses.
    fn write_tls_client_cfg(path: &std::path::Path, ports: &[u16]) {
        let src = std::fs::read_to_string("../cfg/tls/publisher/client.json").unwrap();
        let mut cfg: serde_json::Value = serde_json::from_str(&src).unwrap();
        let auth = cfg["addrs"][0][1].clone();
        cfg["addrs"] = ports
            .iter()
            .map(|p| serde_json::json!([addr(*p).to_string(), auth]))
            .collect();
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_string(&cfg).unwrap()).unwrap();
        std::fs::rename(&tmp, path).unwrap();
    }

    fn anon_client(ports: &[u16]) -> Result<ClientConfig> {
        let mut cfg = ClientConfig::load("../cfg/simple-client.json")?;
        let auth = cfg.addrs[0].1.clone();
        cfg.addrs = ports.iter().map(|p| (addr(*p), auth.clone())).collect();
        cfg.detach();
        Ok(cfg)
    }

    fn bind() -> BindCfg {
        "127.0.0.1/32".parse().unwrap()
    }

    pub(super) async fn anon_server() -> Result<(Server, ClientConfig)> {
        let server_cfg = ServerConfig::load("../cfg/simple-server.json")?;
        let mut cfg = ClientConfig::load("../cfg/simple-client.json")?;
        let server = Server::new(server_cfg, false, 0).await?;
        cfg.addrs[0].0 = *server.local_addr();
        cfg.detach();
        Ok((server, cfg))
    }

    pub(super) async fn tls_server() -> Result<(Server, ClientConfig)> {
        #[cfg(unix)]
        let server_cfg = ServerConfig::load("../cfg/tls/resolver/resolver.json")?;
        #[cfg(windows)]
        let server_cfg = ServerConfig::load("../cfg/tls/resolver/resolver-win.json")?;
        let mut cfg = ClientConfig::load("../cfg/tls/publisher/client.json")?;
        let server = Server::new(server_cfg, false, 0).await?;
        cfg.addrs[0].0 = *server.local_addr();
        cfg.detach();
        Ok((server, cfg))
    }

    pub(super) async fn publisher(
        cfg: &ClientConfig,
        auth: DesiredAuth,
    ) -> Result<Publisher> {
        PublisherBuilder::new(cfg.clone())
            .desired_auth(auth)
            .bind_cfg(Some(bind()))
            .build()
            .await
    }

    pub(super) fn subscriber(
        cfg: &ClientConfig,
        auth: DesiredAuth,
    ) -> Result<Subscriber> {
        SubscriberBuilder::new(cfg.clone()).desired_auth(auth).build()
    }

    fn sub_errors(subscriber: &Subscriber) -> Errors<(SubId, SubscribeErrors)> {
        let (tx, rx) = mpsc::channel(10);
        subscriber.errors(tx);
        Errors::new(rx)
    }

    fn pub_errors(publisher: &Publisher) -> Errors<(Path, PublishErrors)> {
        let (tx, rx) = mpsc::channel(10);
        publisher.errors(tx);
        Errors::new(rx)
    }

    /// An errors channel, flattened back into single items so a test can say
    /// what it expects to happen next.
    struct Errors<T: Send + Sync + 'static> {
        rx: mpsc::Receiver<GPooled<Vec<T>>>,
        buf: VecDeque<T>,
    }

    impl<T: Debug + Send + Sync + 'static> Errors<T> {
        fn new(rx: mpsc::Receiver<GPooled<Vec<T>>>) -> Self {
            Self { rx, buf: VecDeque::new() }
        }

        async fn next(&mut self, wait: Duration) -> Option<T> {
            loop {
                if let Some(i) = self.buf.pop_front() {
                    break Some(i);
                }
                match time::timeout(wait, self.rx.next()).await {
                    Err(_) | Ok(None) => break None,
                    Ok(Some(mut b)) => self.buf.extend(b.drain(..)),
                }
            }
        }

        /// Assert nothing more is said. Something that keeps failing for the
        /// same reason it already reported must go quiet.
        async fn expect_quiet(&mut self) {
            if let Some(i) = self.next(QUIET).await {
                panic!("expected silence, got {i:?}")
            }
        }
    }

    /// A consumer that arrives after the failure still hears about it. Nothing
    /// restates a condition that has stopped changing, and a publisher built
    /// against a resolver that is already down fails before its caller can
    /// reach `errors`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_listener_hears_what_already_failed() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port()];
        let server = start(
            tls_cluster(&ports, &[("/", "swlpd"), ("/nopub", "!p"), ("/nosub", "!s")]),
            0,
        )
        .await;
        let cfg = tls_client(&ports)?;
        let auth = DesiredAuth::Tls { identity: None };
        let pb = publisher(&cfg, auth.clone()).await?;
        let path = Path::from("/nopub/v0");
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let want = perrs(&[PublishError::NotPublished, PublishError::Denied]);
        let deadline = time::Instant::now() + TO;
        while pb.publish_errors(v.id()) != want {
            if time::Instant::now() >= deadline {
                panic!("never refused it, said {}", pb.publish_errors(v.id()))
            }
            time::sleep(Duration::from_millis(50)).await
        }
        // only now does anyone ask
        let mut e = pub_errors(&pb);
        assert_eq!(e.next(TO).await, Some((path, want)));
        let sub = subscriber(&cfg, auth)?;
        let dv = sub.subscribe(Path::from("/nosub/v0"));
        let denied = errs(&[SubscribeError::ResolverDenied]);
        let deadline = time::Instant::now() + TO;
        while dv.last_error() != Some(denied) {
            if time::Instant::now() >= deadline {
                panic!("the subscription never reported, said {:?}", dv.last_error())
            }
            time::sleep(Duration::from_millis(50)).await
        }
        let mut e = sub_errors(&sub);
        assert_eq!(e.next(TO).await, Some((dv.id(), denied)));
        drop(server);
        Ok(())
    }

    /// A consumer that arrives is told what is already wrong. Everyone who
    /// was already listening has heard it and must not hear it again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_listener_does_not_restate_to_the_old_ones() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port()];
        let server = start(
            tls_cluster(&ports, &[("/", "swlpd"), ("/nopub", "!p"), ("/nosub", "!s")]),
            0,
        )
        .await;
        let cfg = tls_client(&ports)?;
        let auth = DesiredAuth::Tls { identity: None };
        let pb = publisher(&cfg, auth.clone()).await?;
        let path = Path::from("/nopub/v0");
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let want = perrs(&[PublishError::NotPublished, PublishError::Denied]);
        let mut first = pub_errors(&pb);
        let deadline = time::Instant::now() + TO;
        while pb.publish_errors(v.id()) != want {
            if time::Instant::now() >= deadline {
                panic!("never refused it, said {}", pb.publish_errors(v.id()))
            }
            time::sleep(Duration::from_millis(50)).await
        }
        loop {
            match first.next(TO).await {
                Some(e) if e == (path.clone(), want) => break,
                Some(_) => (),
                None => panic!("the listener that was already there never heard it"),
            }
        }
        let mut second = pub_errors(&pb);
        assert_eq!(second.next(TO).await, Some((path, want)));
        first.expect_quiet().await;
        let sub = subscriber(&cfg, auth)?;
        let dv = sub.subscribe(Path::from("/nosub/v0"));
        let denied = errs(&[SubscribeError::ResolverDenied]);
        let mut first = sub_errors(&sub);
        let deadline = time::Instant::now() + TO;
        while dv.last_error() != Some(denied) {
            if time::Instant::now() >= deadline {
                panic!("the subscription never reported, said {:?}", dv.last_error())
            }
            time::sleep(Duration::from_millis(50)).await
        }
        loop {
            match first.next(TO).await {
                Some(e) if e == (dv.id(), denied) => break,
                Some(_) => (),
                None => panic!("the listener that was already there never heard it"),
            }
        }
        let mut second = sub_errors(&sub);
        assert_eq!(second.next(TO).await, Some((dv.id(), denied)));
        first.expect_quiet().await;
        drop(server);
        Ok(())
    }

    /// One denied path used to fail every path in the batch with it, and
    /// `do_resub` batches up to 100,000 of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_denied_path_does_not_fail_the_batch() -> Result<()> {
        let _ = env_logger::try_init();
        let (server, cfg) = tls_server().await?;
        let auth = DesiredAuth::Tls { identity: None };
        let pb = publisher(&cfg, auth.clone()).await?;
        let _v0 = pb.publish(Path::from("/app/v0"), 42i64)?;
        let _v1 = pb.publish(Path::from("/denied/x"), 42i64)?;
        pb.flushed().await;
        let subscriber = subscriber(&cfg, auth)?;
        let paths = vec![Path::from("/app/v0"), Path::from("/denied/x")];
        let (publishers, res) =
            time::timeout(TO, subscriber.resolver().resolve(paths)).await??;
        assert_eq!(res.len(), 2);
        assert_eq!(res[0].as_ref().unwrap().publishers.len(), 1);
        assert!(!publishers.is_empty());
        let e = res[1].as_ref().unwrap_err();
        let denied = ResolverErrors::from(ResolverError::Denied);
        assert_eq!(e.downcast_ref::<ResolverErrors>(), Some(&denied));
        drop(server);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_denied_subscription_reports_resolver_denied() -> Result<()> {
        let _ = env_logger::try_init();
        let (server, cfg) = tls_server().await?;
        let auth = DesiredAuth::Tls { identity: None };
        let pb = publisher(&cfg, auth.clone()).await?;
        let _v0 = pb.publish(Path::from("/app/v0"), 42i64)?;
        let _v1 = pb.publish(Path::from("/denied/x"), 42i64)?;
        pb.flushed().await;
        let subscriber = subscriber(&cfg, auth)?;
        let mut e = sub_errors(&subscriber);
        let denied = subscriber.subscribe(Path::from("/denied/x"));
        let allowed = subscriber.subscribe(Path::from("/app/v0"));
        time::timeout(TO, allowed.wait_subscribed()).await??;
        loop {
            match e.next(TO).await {
                None => panic!("the denied subscription never reported"),
                Some((id, errors)) if id == denied.id() => {
                    assert_eq!(errors, errs(&[SubscribeError::ResolverDenied]));
                    break;
                }
                Some((id, errors)) => {
                    assert_eq!(id, allowed.id());
                    assert!(!errors.is_empty(), "a healthy sub said nothing was wrong")
                }
            }
        }
        // the path it could see is subscribed and has nothing to report
        assert_eq!(allowed.last_error(), None);
        assert_eq!(denied.last_error(), Some(errs(&[SubscribeError::ResolverDenied])));
        drop(server);
        Ok(())
    }

    /// Every new reason is reported once, and a subscription that has run out
    /// of new things to say goes quiet rather than restating itself on every
    /// retry.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_publisher_reports_each_reason_once() -> Result<()> {
        let _ = env_logger::try_init();
        let (server, cfg) = anon_server().await?;
        let path = own_path("dead");
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let subscriber = subscriber(&cfg, DesiredAuth::Anonymous)?;
        let d = subscriber.subscribe(path);
        time::timeout(TO, d.wait_subscribed()).await??;
        assert_eq!(d.last_error(), None);
        let mut e = sub_errors(&subscriber);
        // the publisher goes away without unpublishing: had we dropped `v`
        // first that would be an unpublish, which is a different thing
        pb.shutdown().await;
        // a report is everything known when it is sent, so a retry may already
        // have added to it
        let (id, mut last) = e.next(TO).await.unwrap();
        assert_eq!(id, d.id());
        assert!(last.contains(SubscribeError::ConnectionLost));
        drop(v);
        // the union grows as the retries discover more, and every new reason
        // is reported exactly once — the set never repeats itself
        while !last.contains(SubscribeError::NotFound) {
            match e.next(TO).await {
                None => panic!("the publisher is gone and it never said so: {last}"),
                Some((id, errors)) => {
                    assert_eq!(id, d.id());
                    assert!(errors.0.contains(last.0), "{last} is not kept by {errors}");
                    assert_ne!(errors, last);
                    last = errors;
                }
            }
        }
        e.expect_quiet().await;
        assert_eq!(d.last_error(), Some(last));
        drop(server);
        Ok(())
    }

    /// A publisher that stops publishing something is not a publisher that
    /// died, and a subscriber has always had to guess which it was.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unpublished_value_is_not_a_lost_connection() -> Result<()> {
        let _ = env_logger::try_init();
        let (server, cfg) = anon_server().await?;
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let v = pb.publish(Path::from("/app/v0"), 42i64)?;
        pb.flushed().await;
        let subscriber = subscriber(&cfg, DesiredAuth::Anonymous)?;
        let d = subscriber.subscribe(Path::from("/app/v0"));
        time::timeout(TO, d.wait_subscribed()).await??;
        let mut e = sub_errors(&subscriber);
        // the publisher stays up, it just stops publishing this
        drop(v);
        pb.flushed().await;
        let (id, errors) = e.next(TO).await.unwrap();
        assert_eq!(id, d.id());
        // the first retry may have failed too by the time anyone is told
        assert!(errors.contains(SubscribeError::Unpublished), "{errors}");
        assert!(!errors.contains(SubscribeError::ConnectionLost), "{errors}");
        drop((pb, server));
        Ok(())
    }

    /// Recovery is on the same channel, so a consumer watching only errors
    /// isn't left thinking a subscription is still dead.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_recovered_subscription_reports_the_empty_set() -> Result<()> {
        let _ = env_logger::try_init();
        let (server, cfg) = anon_server().await?;
        let path = own_path("recovered");
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let subscriber = subscriber(&cfg, DesiredAuth::Anonymous)?;
        let d = subscriber.subscribe(path.clone());
        time::timeout(TO, d.wait_subscribed()).await??;
        let mut e = sub_errors(&subscriber);
        pb.shutdown().await;
        let (id, errors) = e.next(TO).await.unwrap();
        assert_eq!(id, d.id());
        assert!(errors.contains(SubscribeError::ConnectionLost));
        drop(v);
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let _v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        time::timeout(TO, d.wait_subscribed()).await??;
        loop {
            match e.next(TO).await {
                None => panic!("recovery was never reported"),
                Some((id, errors)) => {
                    assert_eq!(id, d.id());
                    if errors.is_empty() {
                        break;
                    }
                }
            }
        }
        assert_eq!(d.last_error(), None);
        // and it says it once, not once per resubscription
        e.expect_quiet().await;
        drop(server);
        Ok(())
    }

    /// The publisher's side of the same question: is my thing published?
    #[tokio::test(flavor = "multi_thread")]
    async fn a_denied_publish_reports_not_published() -> Result<()> {
        const N: usize = 20;
        let _ = env_logger::try_init();
        let port = free_port();
        let server =
            start(tls_cluster(&[port], &[("/", "swlpd"), ("/nopub", "!p")]), 0).await;
        let cfg = tls_client(&[port])?;
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let mut denied = Vec::new();
        let mut allowed = Vec::new();
        for i in 0..N {
            denied.push(pb.publish(Path::from(format!("/nopub/v{i}")), 42i64)?);
            allowed.push(pb.publish(Path::from(format!("/app/v{i}")), 42i64)?);
        }
        pb.flushed().await;
        let gone = perrs(&[PublishError::NotPublished, PublishError::Denied]);
        let mut seen = HashSet::new();
        while seen.len() < N {
            match e.next(TO).await {
                None => panic!("only {} of {N} denied paths reported", seen.len()),
                Some((path, errors)) => {
                    assert_eq!(errors, gone);
                    assert!(seen.insert(path.clone()), "{path} reported twice");
                }
            }
        }
        let want: HashSet<Path> =
            denied.iter().map(|v| pb.path(v.id()).unwrap()).collect();
        assert_eq!(seen, want);
        for v in denied.iter() {
            assert_eq!(pb.publish_errors(v.id()), gone);
            assert_eq!(pb.publish_errors_for_path(pb.path(v.id()).unwrap()), gone);
        }
        // the paths it could publish have nothing to say, and neither does
        // anything else once every reason has been given
        for v in allowed.iter() {
            assert_eq!(pb.publish_errors(v.id()), PublishErrors::default());
        }
        e.expect_quiet().await;
        drop(server);
        Ok(())
    }

    /// One member accepting is enough, so a path a single member refuses is
    /// degraded, not gone — and it really is still resolvable through the
    /// member that took it.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_member_refusing_is_degraded_not_unpublished() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let takes_it = start(tls_cluster(&ports, &[("/", "swlpd")]), 0).await;
        let refuses_it =
            start(tls_cluster(&ports, &[("/", "swlpd"), ("/nopub", "!p")]), 1).await;
        let cfg = tls_client(&ports)?;
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let v = pb.publish(Path::from("/nopub/v0"), 42i64)?;
        pb.flushed().await;
        // one member refused it and the other took it, so it is degraded and
        // nothing more — in particular not NotPublished
        let degraded = perrs(&[PublishError::Denied]);
        loop {
            match e.next(TO).await {
                None => panic!("never settled on {degraded}"),
                Some((_, errors)) if errors == degraded => break,
                Some(_) => (),
            }
        }
        assert_eq!(pb.publish_errors(v.id()), degraded);
        // ask the member that took it, not whichever the cluster picks. A
        // publish is answered by whichever member answers first, so the one
        // that took it may not have finished storing it yet.
        let r = ResolverRead::new(
            tls_client(&ports[..1])?,
            DesiredAuth::Tls { identity: None },
        );
        let deadline = time::Instant::now() + TO;
        loop {
            let (_, res) =
                time::timeout(TO, r.resolve([Path::from("/nopub/v0")])).await??;
            if res[0].as_ref().unwrap().publishers.len() == 1 {
                break;
            }
            if time::Instant::now() >= deadline {
                panic!("the member that took it never published it")
            }
            time::sleep(Duration::from_millis(50)).await
        }
        e.expect_quiet().await;
        drop((takes_it, refuses_it));
        Ok(())
    }

    /// And when that member leaves the cluster its refusal goes with it: a
    /// resolver nobody publishes to any more is not one that could have
    /// accepted the path.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_departed_member_takes_its_refusal_with_it() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let takes_it = start(tls_cluster(&ports, &[("/", "swlpd")]), 0).await;
        let refuses_it =
            start(tls_cluster(&ports, &[("/", "swlpd"), ("/nopub", "!p")]), 1).await;
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("client.json");
        write_tls_client_cfg(&cfg_path, &ports);
        let cfg = ClientConfig::load(&cfg_path)?;
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let path = Path::from("/nopub/v0");
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let degraded = perrs(&[PublishError::Denied]);
        let deadline = time::Instant::now() + TO;
        while pb.publish_errors(v.id()) != degraded {
            if time::Instant::now() >= deadline {
                panic!("never refused it, said {}", pb.publish_errors(v.id()))
            }
            time::sleep(Duration::from_millis(50)).await
        }
        write_tls_client_cfg(&cfg_path, &ports[..1]);
        let deadline = time::Instant::now() + TO;
        while !pb.publish_errors(v.id()).is_empty() {
            if time::Instant::now() >= deadline {
                panic!(
                    "the member that refused it left and it still says {}",
                    pb.publish_errors(v.id())
                )
            }
            time::sleep(Duration::from_millis(50)).await
        }
        drop((takes_it, refuses_it));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cluster_that_all_refuses_is_not_published() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let cfg = tls_cluster(&ports, &[("/", "swlpd"), ("/nopub", "!p")]);
        let m0 = start(cfg.clone(), 0).await;
        let m1 = start(cfg, 1).await;
        let client = tls_client(&ports)?;
        let pb = publisher(&client, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let v = pb.publish(Path::from("/nopub/v0"), 42i64)?;
        pb.flushed().await;
        let gone = perrs(&[PublishError::NotPublished, PublishError::Denied]);
        loop {
            match e.next(TO).await {
                None => panic!("never reported {gone}"),
                Some((path, errors)) => {
                    assert_eq!(path, pb.path(v.id()).unwrap());
                    if errors == gone {
                        break;
                    }
                    // the first member to answer leaves it merely degraded
                    assert_eq!(errors, perrs(&[PublishError::Denied]));
                }
            }
        }
        drop((m0, m1));
        Ok(())
    }

    /// The case per-reason partial/total flags get wrong: one member denies
    /// while the other is unreachable. Every reason is individually partial,
    /// yet the path is published nowhere.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_denied_path_with_the_rest_unreachable_is_not_published() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        // only member 0 is ever started
        let refuses_it =
            start(tls_cluster(&ports, &[("/", "swlpd"), ("/nopub", "!p")]), 0).await;
        let cfg = tls_client(&ports)?;
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let v = pb.publish(Path::from("/nopub/v0"), 42i64)?;
        pb.flushed().await;
        let want = perrs(&[
            PublishError::NotPublished,
            PublishError::Denied,
            PublishError::ResolverUnreachable,
        ]);
        loop {
            match e.next(TO).await {
                None => panic!("never reported {want}"),
                Some(_) if pb.publish_errors(v.id()) == want => break,
                Some(_) => (),
            }
        }
        // bring the missing member up: the global condition clears, and the
        // path's own Denied is still standing under it
        let takes_it = start(tls_cluster(&ports, &[("/", "swlpd")]), 1).await;
        let degraded = perrs(&[PublishError::Denied]);
        loop {
            match e.next(TO).await {
                None => panic!("the recovered member was never noticed"),
                Some(_) if pb.publish_errors(v.id()) == degraded => break,
                Some(_) => (),
            }
        }
        drop((refuses_it, takes_it));
        Ok(())
    }

    /// The read side of `a_rejected_certificate_is_not_an_unreachable_resolver`.
    /// A one member cluster can only fail one way, so anything else the report
    /// names is invented.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_rejected_certificate_is_not_an_unreachable_cluster() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port()];
        let server = start(tls_cluster(&ports, &[("/", "swlpd")]), 0).await;
        let mut cfg = tls_client(&ports)?;
        cfg.addrs[0].1 = Auth::Tls { name: literal!("wrong.example.com") };
        let r = ResolverRead::new(cfg, DesiredAuth::Tls { identity: None });
        let e = r.resolve([Path::from("/app/v0")]).await.unwrap_err();
        let want = rerrs(&[ResolverError::TlsError]);
        assert_eq!(e.downcast_ref::<ResolverErrors>(), Some(&want));
        drop(server);
        Ok(())
    }

    /// A cluster can be broken in more than one way at a time, and each way
    /// has a different fix. Reporting whichever member we happened to try
    /// last would send the operator to fix one of two problems, at random.
    #[tokio::test(flavor = "multi_thread")]
    async fn every_reason_the_cluster_failed_is_reported() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        // member 1 is never started, so it is simply unreachable
        let server = start(tls_cluster(&ports, &[("/", "swlpd")]), 0).await;
        let mut cfg = tls_client(&ports)?;
        // and member 0's certificate does not say this, so we refuse it
        cfg.addrs[0].1 = Auth::Tls { name: literal!("wrong.example.com") };
        let r = ResolverRead::new(cfg, DesiredAuth::Tls { identity: None });
        let e = r.resolve([Path::from("/app/v0")]).await.unwrap_err();
        let want = rerrs(&[ResolverError::Unreachable, ResolverError::TlsError]);
        assert_eq!(e.downcast_ref::<ResolverErrors>(), Some(&want));
        drop(server);
        Ok(())
    }

    /// A member that accepts and then says nothing cannot carry the request
    /// past `MAX_REQUEST`. Every handshake step carries its own `HELLO_TO`, so
    /// a deadline checked only between steps lets one start just under it and
    /// finish well past. A member that is merely down cannot catch this: it
    /// refuses instantly, so no step runs long enough to overshoot.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalling_resolver_cannot_overrun_the_request_bound() -> Result<()> {
        let _ = env_logger::try_init();
        let addr = black_hole().await?;
        let mut cfg = anon_client(&[0])?;
        cfg.addrs = vec![(addr, Auth::Anonymous)];
        cfg.detach();
        let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
        let start = time::Instant::now();
        let e = r.resolve([Path::from("/app/v0")]).await.unwrap_err();
        let elapsed = start.elapsed();
        assert_eq!(
            e.downcast_ref::<ResolverErrors>(),
            Some(&rerrs(&[ResolverError::Unreachable]))
        );
        assert!(
            elapsed < MAX_REQUEST + Duration::from_secs(5),
            "the request took {elapsed:?}, past its own bound of {MAX_REQUEST:?}"
        );
        Ok(())
    }

    /// Accept every connection and answer none of them, as a resolver behind a
    /// dropping firewall does.
    async fn black_hole() -> Result<SocketAddr> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        tokio::task::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = listener.accept().await {
                held.push(s)
            }
        });
        Ok(addr)
    }

    /// An anonymous resolver that answers every request with a referral to
    /// `child`, `delay` after being asked. A hop that is slow and successful is
    /// the only shape in which a per-hop budget shows as an overrun, and
    /// nothing real is slow on loopback.
    async fn slow_referrer(delay: Duration, child: SocketAddr) -> Result<SocketAddr> {
        use crate::{
            channel::Channel,
            protocol::resolver::{AuthRead, ClientHello, FromRead, Referral, ToRead},
        };
        use cross_krb5::ClientCtx;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let me = listener.local_addr()?;
        tokio::task::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
                tokio::task::spawn(async move {
                    let r: Result<()> = async {
                        crate::channel::write_raw(&mut s, &3u64).await?;
                        let v = crate::channel::read_raw::<u64, _, 1024>(&mut s).await?;
                        anyhow::ensure!(v == 3, "version");
                        let h = crate::channel::read_raw::<ClientHello, _, 1024>(&mut s)
                            .await?;
                        anyhow::ensure!(
                            matches!(h, ClientHello::ReadOnly(AuthRead::Anonymous)),
                            "anonymous only"
                        );
                        crate::channel::write_raw(&mut s, &AuthRead::Anonymous).await?;
                        let mut con = Channel::new::<ClientCtx, _>(None, s);
                        let mut batch: Vec<ToRead> = Vec::new();
                        loop {
                            con.receive_batch(&mut batch).await?;
                            for _ in batch.drain(..) {
                                time::sleep(delay).await;
                                con.queue_send(&FromRead::Referral(Referral {
                                    path: Path::from("/eu"),
                                    ttl: Some(1),
                                    addrs: GPooled::orphan(vec![(
                                        child,
                                        Auth::Anonymous,
                                    )]),
                                }))?;
                            }
                            con.flush().await?
                        }
                    }
                    .await;
                    if let Err(e) = r {
                        log::info!("slow referrer connection ended: {e}")
                    }
                });
            }
        });
        Ok(me)
    }

    /// The bound covers the referral walk, not each hop of it: a per-hop
    /// budget lets a request take `MAX_REFERRALS` times `MAX_REQUEST`, past
    /// the wait its caller derived from that figure.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalling_child_cannot_overrun_the_request_bound() -> Result<()> {
        let _ = env_logger::try_init();
        let child = black_hole().await?;
        let slow = MAX_REQUEST / 2;
        let root = slow_referrer(slow, child).await?;
        let mut cfg = anon_client(&[0])?;
        cfg.addrs = vec![(root, Auth::Anonymous)];
        cfg.detach();
        let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
        let start = time::Instant::now();
        let e = r.resolve([Path::from("/eu/app/v0")]).await.unwrap_err();
        let elapsed = start.elapsed();
        assert_eq!(
            e.downcast_ref::<ResolverErrors>(),
            Some(&rerrs(&[ResolverError::Unreachable]))
        );
        assert!(
            elapsed < MAX_REQUEST + Duration::from_secs(5),
            "the walk took {elapsed:?}, past its own bound of {MAX_REQUEST:?}"
        );
        Ok(())
    }

    /// And a subscription hears all of it. The subscriber has to outwait the
    /// resolver client, or it answers its own question with `ResolveTimeout`
    /// before the resolver client has said anything.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_subscription_hears_the_reasons_not_a_timeout() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port(), free_port()];
        let server = start(tls_cluster(&ports, &[("/", "swlpd")]), 0).await;
        let mut cfg = tls_client(&ports)?;
        cfg.addrs[0].1 = Auth::Tls { name: literal!("wrong.example.com") };
        let sub = subscriber(&cfg, DesiredAuth::Tls { identity: None })?;
        let mut e = sub_errors(&sub);
        let dv = sub.subscribe(Path::from("/app/v0"));
        let want = errs(&[SubscribeError::ResolverUnreachable, SubscribeError::TlsError]);
        match e.next(TO * 8).await {
            None => panic!("never reported {want}, said {:?}", dv.last_error()),
            Some((_, errors)) => assert_eq!(errors, want),
        }
        drop(server);
        Ok(())
    }

    /// A resolver we refuse to speak to is not a resolver that is down. The
    /// distinction is the whole point: retrying will never fix this one, and
    /// an operator told "unreachable" goes and checks the network.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_rejected_certificate_is_not_an_unreachable_resolver() -> Result<()> {
        let _ = env_logger::try_init();
        let ports = [free_port()];
        let server = start(tls_cluster(&ports, &[("/", "swlpd")]), 0).await;
        let mut cfg = tls_client(&ports)?;
        for (_, auth) in cfg.addrs.iter_mut() {
            *auth = Auth::Tls { name: literal!("wrong.example.com") };
        }
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let v = pb.publish(Path::from("/app/v0"), 42i64)?;
        // a publish issued while no resolver is usable waits out the batch
        // itself, which is HELLO_TO, before anything is said about it
        let deadline = time::Instant::now() + TO * 2;
        while !pb.publish_errors(v.id()).contains(PublishError::TlsError) {
            if time::Instant::now() >= deadline {
                panic!("never blamed tls, said {}", pb.publish_errors(v.id()))
            }
            time::sleep(Duration::from_millis(50)).await
        }
        assert!(!pb.publish_errors(v.id()).contains(PublishError::ResolverUnreachable));
        drop(server);
        Ok(())
    }

    /// A resolver that cannot work out what a publisher may do used to drop
    /// the socket after a clean handshake, which is indistinguishable from the
    /// resolver going away, which is not what happened and not what to fix.
    ///
    /// Unix only for want of an id map that fails: windows has no `/bin/false`,
    /// and the config rejects a command that isn't there before the server
    /// starts.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_publisher_the_resolver_cannot_authorize_is_told_so() -> Result<()> {
        let _ = env_logger::try_init();
        let port = free_port();
        // an id map that answers every identity with failure, which is what a
        // resolver whose sssd is down looks like
        let member = tls_member_id_map(port, literal!("/bin/false"));
        let cfg = sfile::ConfigBuilder::default()
            .member_servers(vec![member])
            .perms(pmap(&[("/", "swlpd")]))
            .build()
            .unwrap();
        let server = start(cfg, 0).await;
        let client = tls_client(&[port])?;
        let pb = publisher(&client, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let path = Path::from("/app/v0");
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let want = perrs(&[PublishError::NotPublished, PublishError::Unauthorized]);
        assert_eq!(e.next(TO).await, Some((path, want)));
        assert_eq!(pb.publish_errors(v.id()), want);
        // in particular it is not the network, and does not say it is
        assert!(!pb.publish_errors(v.id()).contains(PublishError::ResolverUnreachable));
        drop(server);
        Ok(())
    }

    /// A `publish_default` base has no id — it is a claim on a subtree, not a
    /// published value — so an id-keyed report would leave the one kind of
    /// publisher that claims the most unable to hear that it was refused.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_denied_default_publish_is_reported() -> Result<()> {
        let _ = env_logger::try_init();
        let port = free_port();
        let server =
            start(tls_cluster(&[port], &[("/", "swlpd"), ("/nopub", "!pd")]), 0).await;
        let cfg = tls_client(&[port])?;
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let base = Path::from("/nopub");
        let handle = pb.publish_default(base.clone())?;
        pb.flushed().await;
        let gone = perrs(&[PublishError::NotPublished, PublishError::Denied]);
        assert_eq!(e.next(TO).await, Some((base.clone(), gone)));
        assert_eq!(pb.publish_errors_for_path(&base), gone);
        // and dropping the claim drops the condition with it, or it would be
        // held against a base nobody is publishing
        drop(handle);
        assert_eq!(e.next(TO).await, Some((base.clone(), PublishErrors::default())));
        assert_eq!(pb.publish_errors_for_path(&base), PublishErrors::default());
        drop(server);
        Ok(())
    }

    /// One value can be published under several names, and the resolver can
    /// treat them differently. An id has one slot for what may be two
    /// different answers.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_alias_is_reported_against_the_alias() -> Result<()> {
        let _ = env_logger::try_init();
        let port = free_port();
        let server =
            start(tls_cluster(&[port], &[("/", "swlpd"), ("/nopub", "!p")]), 0).await;
        let cfg = tls_client(&[port])?;
        let pb = publisher(&cfg, DesiredAuth::Tls { identity: None }).await?;
        let mut e = pub_errors(&pb);
        let path = Path::from("/app/v0");
        let alias = Path::from("/nopub/v0");
        let v = pb.publish(path.clone(), 42i64)?;
        pb.alias(v.id(), alias.clone())?;
        pb.flushed().await;
        let gone = perrs(&[PublishError::NotPublished, PublishError::Denied]);
        assert_eq!(e.next(TO).await, Some((alias.clone(), gone)));
        // the name that was refused is refused; the one that was not is not
        assert_eq!(pb.publish_errors_for_path(&alias), gone);
        assert_eq!(pb.publish_errors_for_path(&path), PublishErrors::default());
        // and the value as a whole is degraded, because one of its names is
        assert_eq!(pb.publish_errors(v.id()), gone);
        e.expect_quiet().await;
        drop(server);
        Ok(())
    }

    /// A resolver nobody can reach is a fact about every path that resolver
    /// was holding, and each one is named. Which of a publisher's paths a
    /// given resolver holds is a property of the delegation hierarchy, so a
    /// report about "everything" is one only the resolver client can decode.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_unreachable_resolver_is_reported_for_every_path() -> Result<()> {
        const N: usize = 20;
        let _ = env_logger::try_init();
        let port = free_port();
        let cfg = sfile::ConfigBuilder::default()
            .member_servers(vec![anon_member(port, 4)])
            .build()
            .unwrap();
        let server = start(cfg.clone(), 0).await;
        let client = anon_client(&[port])?;
        let pb = publisher(&client, DesiredAuth::Anonymous).await?;
        let mut vals = Vec::new();
        let mut published = HashSet::new();
        for i in 0..N {
            let path = Path::from(format!("/app/v{i}"));
            vals.push(pb.publish(path.clone(), 42i64)?);
            published.insert(path);
        }
        pb.flushed().await;
        let mut e = pub_errors(&pb);
        drop(server);
        let gone =
            perrs(&[PublishError::NotPublished, PublishError::ResolverUnreachable]);
        let mut seen = HashSet::new();
        while seen.len() < N {
            match e.next(TO).await {
                None => panic!("only {} of {N} paths reported", seen.len()),
                Some((path, errors)) => {
                    assert_eq!(errors, gone);
                    assert!(seen.insert(path.clone()), "{path} reported twice");
                }
            }
        }
        assert_eq!(seen, published);
        for v in vals.iter() {
            assert_eq!(pb.publish_errors(v.id()), gone);
        }
        // a value published while nothing is reaching the resolver is born
        // into that condition, and is told so by name — nothing else would
        // tell it, because the member that would have answered is the one
        // that is down
        let late = Path::from("/app/late");
        let late_val = pb.publish(late.clone(), 42i64)?;
        assert_eq!(e.next(TO).await, Some((late.clone(), gone)));
        assert_eq!(pb.publish_errors(late_val.id()), gone);
        assert_eq!(pb.publish_errors_for_path(&late), gone);
        e.expect_quiet().await;
        let server = start(cfg, 0).await;
        published.insert(late);
        let mut seen = HashSet::new();
        while seen.len() < N + 1 {
            match e.next(TO).await {
                None => {
                    panic!("only {} of {} recoveries reported", seen.len(), N + 1)
                }
                Some((path, errors)) => {
                    assert_eq!(errors, PublishErrors::default());
                    assert!(seen.insert(path.clone()), "{path} reported twice");
                }
            }
        }
        assert_eq!(seen, published);
        for v in vals.iter() {
            assert_eq!(pb.publish_errors(v.id()), PublishErrors::default());
        }
        drop(server);
        Ok(())
    }

    /// A resolver that refuses a publisher's address used to drop the socket
    /// and say nothing, leaving the publisher to retry on a silent loop.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_publisher_is_told_why() -> Result<()> {
        let _ = env_logger::try_init();
        let port = free_port();
        // binds loopback, but tells the world it is somewhere else, so a
        // publisher on loopback is not reachable through the address it would
        // be published under
        let member = sfile::MemberServerBuilder::default()
            .addr(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)), port))
            .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .auth(sfile::Auth::Anonymous)
            .writer_ttl(4)
            .build()
            .unwrap();
        let server = start(
            sfile::ConfigBuilder::default().member_servers(vec![member]).build().unwrap(),
            0,
        )
        .await;
        let cfg = anon_client(&[port])?;
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let mut e = pub_errors(&pb);
        let v = pb.publish(Path::from("/app/v0"), 42i64)?;
        pb.flushed().await;
        let want = perrs(&[PublishError::NotPublished, PublishError::LoopbackAddr]);
        assert_eq!(e.next(TO).await, Some((Path::from("/app/v0"), want)));
        assert_eq!(pb.publish_errors(v.id()), want);
        assert_eq!(pb.publish_errors_for_path("/app/v0"), want);
        drop(server);
        Ok(())
    }

    /// The failure everyone actually hits: a resolver or a publisher goes
    /// away and takes every subscription with it.
    #[tokio::test(flavor = "multi_thread")]
    async fn mass_failure_reports_each_subscription_once() -> Result<()> {
        const N: usize = 50;
        let _ = env_logger::try_init();
        let (server, cfg) = anon_server().await?;
        let base = own_path("mass");
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let mut vals = Vec::new();
        for i in 0..N {
            vals.push(pb.publish(base.append(&format!("v{i}")), 42i64)?);
        }
        pb.flushed().await;
        let subscriber = subscriber(&cfg, DesiredAuth::Anonymous)?;
        let dvals = (0..N)
            .map(|i| subscriber.subscribe(base.append(&format!("v{i}"))))
            .collect::<Vec<_>>();
        for d in dvals.iter() {
            time::timeout(TO, d.wait_subscribed()).await??;
        }
        let mut e = sub_errors(&subscriber);
        pb.shutdown().await;
        let mut lost: HashSet<SubId> = HashSet::new();
        while lost.len() < N {
            match e.next(TO).await {
                None => panic!("only {} of {N} subscriptions reported", lost.len()),
                Some((id, errors)) => {
                    // a retry may have found more by now
                    assert!(errors.contains(SubscribeError::ConnectionLost));
                    lost.insert(id);
                }
            }
        }
        assert_eq!(lost, dvals.iter().map(|d| d.id()).collect::<HashSet<_>>());
        drop(vals);
        drop(server);
        Ok(())
    }

    #[cfg(unix)]
    fn id_script(path: &std::path::Path, groups: usize) -> ArcStr {
        use std::os::unix::fs::PermissionsExt;
        let mut out = String::from("uid=1000(user) gid=1000(user) groups=1000(user)");
        for i in 0..groups {
            out.push_str(&format!(",{i}(corp-app-department-{i:03}-readers)"));
        }
        std::fs::write(path, format!("#! /bin/sh\necho '{out}'\n")).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
        ArcStr::from(path.to_str().unwrap())
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_in_many_groups_can_subscribe() -> Result<()> {
        let _ = env_logger::try_init();
        let dir = tempfile::tempdir()?;
        for n in [5, 400] {
            let port = free_port();
            let id = id_script(&dir.path().join(format!("id{n}")), n);
            let cfg = sfile::ConfigBuilder::default()
                .member_servers(vec![tls_member_id_map(port, id)])
                .perms(pmap(&[("/", "swlpd")]))
                .build()?;
            let server = start(cfg, 0).await;
            let cfg = tls_client(&[port])?;
            let auth = DesiredAuth::Tls { identity: None };
            let pb = publisher(&cfg, auth.clone()).await?;
            let _v = pb.publish(own_path("groups"), 42i64)?;
            pb.flushed().await;
            let sub = subscriber(&cfg, auth)?;
            let r = sub
                .subscribe_nondurable_one(
                    own_path("groups"),
                    Some(Duration::from_secs(10)),
                )
                .await;
            if let Err(e) = r {
                panic!("in {n} groups: {e:#}")
            }
            drop(server);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_info_token_is_good_only_for_its_user() -> Result<()> {
        use crate::{
            channel::{Channel, read_raw, write_raw},
            protocol::publisher::{From, Hello, To},
            publisher::Event,
        };
        use cross_krb5::ClientCtx;
        use tokio::net::TcpStream;
        let (server, cfg) = tls_server().await?;
        let auth = DesiredAuth::Tls { identity: None };
        let pb = publisher(&cfg, auth.clone()).await?;
        let path = own_path("forged");
        let _v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let (tx, mut events) = mpsc::unbounded();
        pb.events(tx);
        // what the resolver tells this user, publisher.example.com
        let resolver = ResolverRead::new(cfg.clone(), auth);
        let (publishers, mut r) = resolver.resolve([path.clone()]).await?;
        let r = r.pop().unwrap()?;
        let p = publishers.values().next().unwrap();
        let mut me = p.user_info.clone().unwrap();
        assert_eq!(&me.name, "publisher.example.com");
        // the token covers the names run together, so cut them elsewhere
        me.name = literal!("publisher");
        me.primary_group = ArcStr::from(format!(".example.com{}", me.primary_group));
        let mut con = TcpStream::connect(pb.addr()).await?;
        write_raw(&mut con, &3u64).await?;
        assert_eq!(read_raw::<u64, _, 1024>(&mut con).await?, 3);
        write_raw(&mut con, &Hello::Local(Some(me))).await?;
        read_raw::<Hello, _, 1024>(&mut con).await?;
        let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
        con.send_one(&To::Subscribe {
            path,
            resolver: r.resolver,
            timestamp: r.timestamp,
            permissions: r.permissions,
            token: r.publishers[0].token.clone(),
        })
        .await?;
        let reply: From = time::timeout(TO, con.receive()).await??;
        println!("the publisher said {reply:?}");
        while let Some(e) = time::timeout(TO, events.next()).await? {
            if let Event::Subscribe(_, client) = e {
                let user = pb.user(&client).map(|u| u.name);
                assert_ne!(user, Some(literal!("publisher")), "taken for another user");
                break;
            }
        }
        drop(server);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_stalled_in_the_tls_handshake_is_dropped() -> Result<()> {
        use crate::{
            channel::{read_raw, write_raw},
            protocol::resolver::{AuthRead, ClientHello},
        };
        use tokio::{io::AsyncReadExt, net::TcpStream};
        let port = free_port();
        let mut member = tls_member(port);
        member.hello_timeout = 1;
        member.max_connections = 2;
        let cfg = sfile::ConfigBuilder::default()
            .member_servers(vec![member])
            .perms(pmap(&[("/", "swlpd")]))
            .build()?;
        let server = start(cfg, 0).await;
        let mut stalled = vec![];
        for _ in 0..3 {
            let mut con = TcpStream::connect(addr(port)).await?;
            write_raw(&mut con, &3u64).await?;
            read_raw::<u64, _, 1024>(&mut con).await?;
            write_raw(&mut con, &ClientHello::ReadOnly(AuthRead::Tls)).await?;
            stalled.push(con);
        }
        // well past the hello timeout
        time::sleep(Duration::from_secs(5)).await;
        let cfg = tls_client(&[port])?;
        let resolver = ResolverRead::new(cfg, DesiredAuth::Tls { identity: None });
        let r =
            time::timeout(Duration::from_secs(20), resolver.list(Path::from("/"))).await;
        let open = {
            let mut b = [0u8; 1];
            let read = stalled[0].read(&mut b);
            time::timeout(Duration::from_millis(100), read).await.is_err()
        };
        assert!(!open, "stalled client is still connected; an honest one got {r:?}");
        drop(server);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_publisher_may_name_its_tls_identity() -> Result<()> {
        let (server, cfg) = tls_server().await?;
        println!("identities: {:?}", cfg.tls.as_ref().unwrap().identities.keys());
        let mut failed = vec![];
        // as in the config file, and as it is kept
        for id in ["example.com", "com.example."] {
            let auth = DesiredAuth::Tls { identity: Some(id.into()) };
            let pb = match publisher(&cfg, auth).await {
                Ok(pb) => pb,
                Err(e) => {
                    failed.push(format!("{id}: build: {e:#}"));
                    continue;
                }
            };
            let _v = pb.publish(own_path("identity"), 42i64)?;
            pb.flushed().await;
            let sub = subscriber(&cfg, DesiredAuth::Tls { identity: None })?;
            let r = sub
                .subscribe_nondurable_one(
                    own_path("identity"),
                    Some(Duration::from_secs(5)),
                )
                .await;
            if let Err(e) = r {
                failed.push(format!("{id}: subscribe: {e:#}"));
            }
            pb.shutdown().await;
        }
        assert!(failed.len() < 2, "no name works: {failed:#?}");
        drop(server);
        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_dropped_for_not_reading_is_disconnected() -> Result<()> {
        use crate::{
            channel::{read_raw, write_raw},
            protocol::publisher::{Hello, To},
        };
        use bytes::Bytes;
        use tokio::net::TcpStream;
        let (server, cfg) = anon_server().await?;
        let pb = publisher(&cfg, DesiredAuth::Anonymous).await?;
        let path = own_path("stuck");
        let v = pb.publish(path.clone(), 42i64)?;
        pb.flushed().await;
        let mut con = TcpStream::connect(pb.addr()).await?;
        let peer = con.local_addr()?;
        write_raw(&mut con, &3u64).await?;
        read_raw::<u64, _, 1024>(&mut con).await?;
        write_raw(&mut con, &Hello::Anonymous).await?;
        read_raw::<Hello, _, 1024>(&mut con).await?;
        let sub = To::Subscribe {
            path,
            resolver: *server.local_addr(),
            timestamp: 0,
            permissions: 0,
            token: Bytes::new(),
        };
        write_raw(&mut con, &sub).await?;
        time::timeout(TO, pb.wait_client(v.id())).await?;
        // from here the peer reads nothing
        let big = Bytes::from(vec![0u8; 8 * 1024 * 1024]);
        let gone = time::Instant::now() + Duration::from_secs(30);
        while pb.clients() > 0 {
            assert!(time::Instant::now() < gone, "the client was never dropped");
            let mut batch = pb.start_batch();
            v.update(&mut batch, big.clone());
            let commit = batch.commit(Some(Duration::from_millis(100)));
            let _ = time::timeout(Duration::from_secs(1), commit).await;
        }
        println!("the publisher dropped the client");
        time::sleep(Duration::from_secs(10)).await;
        // our end of the publisher's socket, 01 is established
        let hex = |a: SocketAddr| match a.ip() {
            IpAddr::V4(ip) => {
                format!("{:08X}:{:04X}", u32::from_ne_bytes(ip.octets()), a.port())
            }
            IpAddr::V6(_) => unreachable!(),
        };
        let (local, remote) = (hex(pb.addr()), hex(peer));
        let tcp = std::fs::read_to_string("/proc/net/tcp")?;
        let state = tcp.lines().find_map(|l| {
            let mut f = l.split_whitespace().skip(1);
            (f.next()? == local && f.next()? == remote).then(|| f.next().unwrap())
        });
        assert_ne!(state, Some("01"), "10 s after that it is still connected");
        drop((con, server));
        Ok(())
    }
}

mod server_review {
    use super::errors::{anon_server, tls_client, tls_cluster};
    #[cfg(unix)]
    use super::errors::{pmap, tls_member_id_map};
    use crate::{
        channel::{self, Channel},
        config::{Config as ClientConfig, DefaultAuthMech, file as cfile},
        path::Path,
        protocol::{
            glob::{Glob, GlobSet},
            resolver::{
                AuthRead, AuthWrite, ClientHello, ClientHelloWrite, FromRead,
                PublisherPriority, ServerHelloWrite, ToRead, ToWrite,
            },
        },
        resolver_client::{ChangeTracker, DesiredAuth, ResolverRead, ResolverWrite},
        resolver_server::{
            Server,
            config::{Config as ServerConfig, ReadGate, file as sfile},
        },
        testing::free_port,
    };
    use anyhow::Result;
    use arcstr::{ArcStr, literal};
    use cross_krb5::ClientCtx;
    use std::{
        iter,
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::{
        net::{TcpListener, TcpStream},
        task, time,
    };

    fn p(s: &str) -> Path {
        Path::from(String::from(s))
    }

    fn addr(port: u16) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], port))
    }

    fn member(port: u16, auth: sfile::Auth) -> sfile::MemberServer {
        sfile::MemberServerBuilder::default()
            .addr(addr(port))
            .bind_addr("127.0.0.1".parse().unwrap())
            .auth(auth)
            .writer_ttl(120)
            .build()
            .unwrap()
    }

    fn cluster(members: Vec<sfile::MemberServer>) -> sfile::Config {
        sfile::ConfigBuilder::default().member_servers(members).build().unwrap()
    }

    async fn start(cfg: sfile::Config) -> Server {
        Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0).await.unwrap()
    }

    fn client(addrs: &[SocketAddr]) -> ClientConfig {
        ClientConfig::from_file(
            cfile::ConfigBuilder::default()
                .addrs(
                    addrs
                        .iter()
                        .map(|a| (*a, cfile::Auth::Anonymous))
                        .collect::<Vec<_>>(),
                )
                .default_auth(DefaultAuthMech::Anonymous)
                .build()
                .unwrap(),
        )
        .unwrap()
    }

    fn writer(cfg: ClientConfig, port: u16) -> ResolverWrite {
        ResolverWrite::new(
            cfg,
            DesiredAuth::Anonymous,
            addr(port),
            PublisherPriority::Normal,
        )
        .unwrap()
    }

    /// Connect as a client would, up to and including the hello.
    async fn connect(server: SocketAddr, hello: &ClientHello) -> Result<TcpStream> {
        let mut con = TcpStream::connect(server).await?;
        channel::write_raw(&mut con, &3u64).await?;
        assert_eq!(channel::read_raw::<u64, _, 1024>(&mut con).await?, 3);
        channel::write_raw(&mut con, hello).await?;
        Ok(con)
    }

    async fn connect_write(server: SocketAddr, port: u16) -> Result<(Channel, bool)> {
        let hello = ClientHello::WriteOnly(ClientHelloWrite {
            write_addr: addr(port),
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        });
        let mut con = connect(server, &hello).await?;
        let r = channel::read_raw::<ServerHelloWrite, _, 1024>(&mut con).await?;
        Ok((Channel::new::<ClientCtx, _>(None, con), r.ttl_expired))
    }

    async fn connect_read(server: SocketAddr) -> Result<Channel> {
        let mut con =
            connect(server, &ClientHello::ReadOnly(AuthRead::Anonymous)).await?;
        channel::read_raw::<AuthRead, _, 1024>(&mut con).await?;
        Ok(Channel::new::<ClientCtx, _>(None, con))
    }

    const TO: Duration = Duration::from_secs(20);

    /// A batch of nothing but heartbeats, as many as the server takes at once.
    #[tokio::test(flavor = "multi_thread")]
    async fn many_heartbeats_do_not_stop_the_writes() -> Result<()> {
        time::timeout(TO, async {
            let (server, cfg) = anon_server().await?;
            let bystander = writer(cfg.clone(), 1);
            bystander.publish([p("/before")]).await?;
            let (mut con, _) = connect_write(*server.local_addr(), 2).await?;
            for _ in 0..100_000 {
                con.queue_send(&ToWrite::Heartbeat)?
            }
            con.flush().await?;
            time::sleep(Duration::from_secs(1)).await;
            time::timeout(Duration::from_secs(5), bystander.publish([p("/after")]))
                .await
                .expect("the server no longer takes writes")
        })
        .await?
    }

    /// Unpublishing a default leaves what others publish under it listed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_default_going_away_leaves_the_paths_under_it_listed() -> Result<()> {
        time::timeout(TO, async {
            let (_server, cfg) = anon_server().await?;
            let w = writer(cfg.clone(), 1);
            let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
            w.publish((0..100).map(|i| p(&format!("/app/{i}")))).await?;
            w.publish_default([p("/app")]).await?;
            assert_eq!(&**r.list(p("/")).await?, &[p("/app")]);
            w.unpublish_default([p("/app")]).await?;
            assert_eq!(r.list(p("/app")).await?.len(), 100);
            assert_eq!(&**r.list(p("/")).await?, &[p("/app")]);
            Ok(())
        })
        .await?
    }

    /// `false` from `check_changed` is a promise that nothing changed.
    #[tokio::test(flavor = "multi_thread")]
    async fn check_changed_hears_of_a_replaced_path() -> Result<()> {
        time::timeout(TO, async {
            let (_server, cfg) = anon_server().await?;
            let r = ResolverRead::new(cfg.clone(), DesiredAuth::Anonymous);
            let mut tracker = ChangeTracker::new(p("/table"));
            let w = writer(cfg.clone(), 1);
            w.publish([p("/table/row0"), p("/table/row1")]).await?;
            assert!(r.check_changed(&mut tracker).await?);
            assert!(!r.check_changed(&mut tracker).await?);
            let before = r.list(p("/table")).await?;
            // the publisher restarts with other rows
            w.clear().await?;
            let w = writer(cfg, 2);
            w.publish([p("/table/row2"), p("/table/row3")]).await?;
            let after = r.list(p("/table")).await?;
            let changed = r.check_changed(&mut tracker).await?;
            assert!(changed, "said nothing changed from {before:?} to {after:?}");
            Ok(())
        })
        .await?
    }

    /// A root with children `/app` and `/app-dev`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_publisher_at_the_root_reaches_both_similar_children() -> Result<()> {
        time::timeout(TO, async {
            let ports = [free_port(), free_port(), free_port()];
            let mut root = cluster(vec![member(ports[0], sfile::Auth::Anonymous)]);
            let paths = ["/app", "/app-dev"];
            for (path, port) in paths.iter().zip(&ports[1..]) {
                root.children.push(sfile::Referral {
                    path: ArcStr::from(*path),
                    ttl: None,
                    addrs: vec![(addr(*port), sfile::RefAuth::Anonymous)],
                });
            }
            let _root = start(root).await;
            let mut children = vec![];
            for (path, port) in paths.iter().zip(&ports[1..]) {
                let mut cfg = cluster(vec![member(*port, sfile::Auth::Anonymous)]);
                cfg.parent = Some(sfile::Referral {
                    path: ArcStr::from(*path),
                    ttl: None,
                    addrs: vec![(addr(ports[0]), sfile::RefAuth::Anonymous)],
                });
                children.push(start(cfg).await);
            }
            let w = writer(client(&[addr(ports[0])]), 1);
            w.publish([p("/app-dev/x"), p("/app/x")]).await?;
            for (path, port) in paths.iter().zip(&ports[1..]) {
                let mut cfg = client(&[addr(*port)]);
                cfg.base = p(path);
                let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
                let path = p(path).append("x");
                let (_, res) = r.resolve([path.clone()]).await?;
                let n = res[0].as_ref().unwrap().publishers.len();
                assert_eq!(n, 1, "the child has no {path}");
            }
            Ok(())
        })
        .await?
    }

    /// Reads that every shard answers, while the config is reloaded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn reads_survive_a_reload() -> Result<()> {
        time::timeout(Duration::from_secs(40), async {
            let port = free_port();
            let cfg = |child: u16| {
                let mut cfg = cluster(vec![member(port, sfile::Auth::Anonymous)]);
                cfg.children.push(sfile::Referral {
                    path: literal!("/eu"),
                    ttl: Some(1),
                    addrs: vec![(addr(child), sfile::RefAuth::Anonymous)],
                });
                cfg
            };
            let server = start(cfg(1)).await;
            let lost = Arc::new(AtomicUsize::new(0));
            for _ in 0..8 {
                let mut con = connect_read(addr(port)).await?;
                let lost = lost.clone();
                task::spawn(async move {
                    loop {
                        con.queue_send(&ToRead::List(p("/eu/x")))?;
                        con.flush().await?;
                        if let Err(e) = con.receive::<FromRead>().await {
                            lost.fetch_add(1, Ordering::Relaxed);
                            return Err::<(), _>(e);
                        }
                    }
                });
            }
            let start = time::Instant::now();
            let mut reloads = 0usize;
            while start.elapsed() < Duration::from_secs(5) {
                server.reload(&cfg(1 + (reloads % 2) as u16)).await?;
                reloads += 1;
                let lost = lost.load(Ordering::Relaxed);
                assert_eq!(lost, 0, "connections lost of 8 after {reloads} reloads");
                time::sleep(Duration::from_millis(1)).await
            }
            Ok(())
        })
        .await?
    }

    /// The link dies between the resolver's hello and the end of the
    /// republish it asked for.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_publisher_that_loses_the_hello_republishes() -> Result<()> {
        time::timeout(Duration::from_secs(60), async {
            // longer than a client waits before it tries again, as in real use
            const TTL: u64 = 14;
            let port = free_port();
            let cfg = || {
                let mut m = member(port, sfile::Auth::Anonymous);
                m.writer_ttl = TTL;
                cluster(vec![m])
            };
            let server = start(cfg()).await;
            // a link that can be told to lose what the server says next
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let link = listener.local_addr()?;
            let lose = Arc::new(AtomicUsize::new(0));
            let lost = Arc::new(AtomicUsize::new(0));
            task::spawn({
                let (lose, lost) = (lose.clone(), lost.clone());
                async move {
                    while let Ok((mut client, _)) = listener.accept().await {
                        let (lose, lost) = (lose.clone(), lost.clone());
                        task::spawn(async move {
                            let mut server = TcpStream::connect(addr(port)).await?;
                            if lose.load(Ordering::Relaxed) > 0 {
                                lose.fetch_sub(1, Ordering::Relaxed);
                                // pass the version and the client's hello on,
                                // then lose the server's
                                let v: u64 =
                                    channel::read_raw::<_, _, 1024>(&mut client).await?;
                                channel::write_raw(&mut server, &v).await?;
                                let v: u64 =
                                    channel::read_raw::<_, _, 1024>(&mut server).await?;
                                channel::write_raw(&mut client, &v).await?;
                                let h: ClientHello =
                                    channel::read_raw::<_, _, 1024>(&mut client).await?;
                                channel::write_raw(&mut server, &h).await?;
                                let r: ServerHelloWrite =
                                    channel::read_raw::<_, _, 1024>(&mut server).await?;
                                assert!(r.ttl_expired);
                                lost.fetch_add(1, Ordering::Relaxed);
                                return Ok(());
                            }
                            tokio::io::copy_bidirectional(&mut client, &mut server)
                                .await?;
                            Ok::<_, anyhow::Error>(())
                        });
                    }
                }
            });
            let w = writer(client(&[link]), 1);
            let r = ResolverRead::new(client(&[addr(port)]), DesiredAuth::Anonymous);
            w.publish([p("/x")]).await?;
            assert_eq!(
                r.resolve([p("/x")]).await?.1[0].as_ref().unwrap().publishers.len(),
                1
            );
            // the resolver restarts
            lose.store(1, Ordering::Relaxed);
            drop(server);
            let _server = loop {
                let cfg = ServerConfig::from_file(cfg())?;
                match Server::new(cfg, false, 0).await {
                    Ok(s) => break s,
                    Err(_) => time::sleep(Duration::from_millis(50)).await,
                }
            };
            let deadline = time::Instant::now() + Duration::from_secs(3 * TTL);
            loop {
                time::sleep(Duration::from_millis(500)).await;
                let res = r.resolve([p("/x")]).await.map(|(_, mut r)| r.pop());
                let n = match &res {
                    Ok(Some(Ok(r))) => r.publishers.len(),
                    _ => 0,
                };
                if n == 1 {
                    assert_eq!(lost.load(Ordering::Relaxed), 1);
                    return Ok(());
                }
                assert!(
                    time::Instant::now() < deadline,
                    "3 ttls later the server says {res:?} (hellos lost: {})",
                    lost.load(Ordering::Relaxed)
                );
            }
        })
        .await?
    }

    const TLS: DesiredAuth = DesiredAuth::Tls { identity: None };

    /// Answer the resolver's ownership check for a publisher at a free port.
    async fn owned_writer(cfg: &ClientConfig) -> Result<ResolverWrite> {
        use crate::protocol::{publisher::Hello, resolver::AuthChallenge};
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let w = ResolverWrite::new(
            cfg.clone(),
            TLS,
            listener.local_addr()?,
            PublisherPriority::Normal,
        )?;
        let secrets = w.secrets();
        task::spawn(async move {
            while let Ok((con, _)) = listener.accept().await {
                let mut con = Channel::new::<ClientCtx, _>(None, con);
                let v: u64 = con.receive().await?;
                con.send_one(&v).await?;
                let Hello::ResolverAuthenticate(id) = con.receive().await? else {
                    continue;
                };
                let c: AuthChallenge = con.receive().await?;
                let secret = secrets.read()[&id];
                let answer = crate::utils::make_sha3_token([
                    &c.challenge.to_be_bytes()[..],
                    &secret.to_be_bytes()[..],
                ]);
                con.send_one(&answer).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        Ok(w)
    }

    /// One reader, who need not even be anyone, asks for a path in another
    /// alphabet.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_in_another_alphabet_does_not_stop_the_resolver() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let _server = start(tls_cluster(&[port], &[("/", "swlpd")])).await;
            let r = ResolverRead::new(tls_client(&[port])?, TLS);
            r.list(p("/")).await?;
            let mut con = connect_read(addr(port)).await?;
            con.send_one(&ToRead::Resolve(p("/é/x"))).await?;
            let _ = con.receive::<FromRead>().await;
            time::timeout(Duration::from_secs(5), r.list(p("/")))
                .await
                .expect("the resolver no longer answers anyone")?;
            Ok(())
        })
        .await?
    }

    /// An id map whose answer is the contents of a file, and which first
    /// sleeps for as long as another says.
    #[cfg(unix)]
    struct IdMap(tempfile::TempDir);

    #[cfg(unix)]
    impl IdMap {
        fn new(groups: &str) -> IdMap {
            use std::os::unix::fs::PermissionsExt;
            let t = IdMap(tempfile::tempdir().unwrap());
            t.set(groups);
            t.delay("0");
            let dir = t.0.path().display();
            let cmd = t.0.path().join("id");
            let script = format!("#! /bin/sh\nsleep `cat {dir}/delay`\ncat {dir}/out\n");
            std::fs::write(&cmd, script).unwrap();
            std::fs::set_permissions(&cmd, std::fs::Permissions::from_mode(0o755))
                .unwrap();
            t
        }

        fn set(&self, groups: &str) {
            let out =
                format!("uid=1000(user) gid=1000(user) groups=1000(user){groups}\n");
            std::fs::write(self.0.path().join("out"), out).unwrap();
        }

        fn delay(&self, secs: &str) {
            std::fs::write(self.0.path().join("delay"), secs).unwrap();
        }

        fn cmd(&self) -> ArcStr {
            ArcStr::from(self.0.path().join("id").to_str().unwrap())
        }
    }

    #[cfg(unix)]
    fn staff_cfg(port: u16, map: &IdMap, timeout: u64) -> sfile::Config {
        let mut m = tls_member_id_map(port, map.cmd());
        m.id_map_timeout = Some(timeout);
        let mut cfg = cluster(vec![m]);
        cfg.perms = pmap(&[]);
        cfg.perms
            .0
            .entry(literal!("/"))
            .or_default()
            .insert(literal!("staff"), literal!("swlpd"));
        cfg
    }

    /// Someone taken out of a group, who stays connected.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_revoked_group_is_revoked_for_who_is_connected() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let map = IdMap::new(",50(staff)");
            let _server = start(staff_cfg(port, &map, 1)).await;
            let cfg = tls_client(&[port])?;
            let r = ResolverRead::new(cfg.clone(), TLS);
            let w = owned_writer(&cfg).await?;
            w.publish([p("/before")]).await?;
            assert!(r.resolve([p("/x")]).await?.1[0].is_ok());
            map.set("");
            // three times as long as an answer may be cached
            for _ in 0..6 {
                time::sleep(Duration::from_millis(500)).await;
                r.resolve([p("/x")]).await?;
                w.publish([p("/before")]).await.ok();
            }
            let fresh = ResolverRead::new(cfg, TLS);
            assert!(fresh.resolve([p("/x")]).await?.1[0].is_err());
            let read = r.resolve([p("/x")]).await?.1[0].is_ok();
            let write = w.publish([p("/after")]).await.is_ok();
            assert_eq!((read, write), (false, false), "may still (read, write)");
            Ok(())
        })
        .await?
    }

    /// Everyone waits while the resolver looks one user up.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_id_map_holds_up_only_the_one_it_is_asked_for() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let map = IdMap::new(",50(staff)");
            let _server = start(staff_cfg(port, &map, 3600)).await;
            let r = ResolverRead::new(tls_client(&[port])?, TLS);
            assert!(r.resolve([p("/x")]).await?.1[0].is_ok());
            map.delay("5");
            let mut other = ClientConfig::load("../cfg/tls/client/client.json")?;
            other.addrs[0].0 = addr(port);
            other.detach();
            let other = ResolverRead::new(other, TLS);
            let other =
                task::spawn(async move { other.resolve([p("/x")]).await.is_ok() });
            time::sleep(Duration::from_millis(500)).await;
            let start = time::Instant::now();
            assert!(r.resolve([p("/x")]).await?.1[0].is_ok());
            let took = start.elapsed();
            assert!(other.await?);
            assert!(took < Duration::from_secs(1), "a known user waited {took:?}");
            Ok(())
        })
        .await?
    }

    /// Listing what one may not list, with a sibling whose name sorts first.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_denied_subtree_is_not_listed_by_a_glob() -> Result<()> {
        time::timeout(TO, async {
            let base = [("/app", "swlp"), ("/app/secret", "!sl")];
            let sibling = [("/app", "swlp"), ("/app/secret", "!sl"), ("/app-dev", "s")];
            let mut found = vec![];
            for perms in [&base[..], &sibling[..]] {
                let port = free_port();
                let _server = start(tls_cluster(&[port], perms)).await;
                let cfg = tls_client(&[port])?;
                let w = owned_writer(&cfg).await?;
                w.publish([p("/app/x"), p("/app/secret/y")]).await?;
                let r = ResolverRead::new(cfg, TLS);
                assert!(r.list(p("/app/secret")).await.is_err());
                let all = Glob::new(literal!("/app/**"))?;
                let all = GlobSet::new(true, iter::once(all))?;
                let mut got = r.list_matching(&all).await?;
                let mut got = got
                    .drain(..)
                    .flat_map(|mut b| b.drain(..).collect::<Vec<_>>())
                    .collect::<Vec<_>>();
                got.sort();
                found.push(got);
            }
            assert!(!found[0].contains(&p("/app/secret/y")));
            assert!(!found[1].contains(&p("/app/secret/y")), "listed {:?}", found[1]);
            Ok(())
        })
        .await?
    }

    /// A gate shut under a reader that is connected.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shut_gate_stops_answers_to_who_is_connected() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let cfg = |gate| {
                let mut m = member(port, sfile::Auth::Anonymous);
                m.read_gated = gate;
                cluster(vec![m])
            };
            let server = start(cfg(ReadGate::No)).await;
            let mut con = connect_read(addr(port)).await?;
            con.send_one(&ToRead::List(p("/"))).await?;
            con.receive::<FromRead>().await?;
            server.reload(&cfg(ReadGate::Yes)).await?;
            assert!(!server.reads_allowed());
            assert!(connect_read(addr(port)).await.is_err());
            for _ in 0..10 {
                time::sleep(Duration::from_millis(200)).await;
                con.send_one(&ToRead::List(p("/"))).await?;
                if con.receive::<FromRead>().await.is_err() {
                    return Ok(());
                }
            }
            panic!("still answering 2 seconds after the gate was shut")
        })
        .await?
    }

    /// Peers that say hello and then nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_tls_handshake_times_out() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let mut cfg = tls_cluster(&[port], &[("/", "swlpd")]);
            cfg.member_servers[0].hello_timeout = 1;
            cfg.member_servers[0].max_connections = 2;
            let _server = start(cfg).await;
            let mut stalled = vec![];
            for _ in 0..3 {
                stalled.push(
                    connect(addr(port), &ClientHello::ReadOnly(AuthRead::Tls)).await?,
                );
            }
            time::sleep(Duration::from_secs(5)).await;
            time::timeout(Duration::from_secs(5), connect_read(addr(port)))
                .await
                .expect("5 hello timeouts later nobody can connect")?;
            Ok(())
        })
        .await?
    }

    /// A server that is full is dropped.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_server_stops() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            for full in [false, true] {
                let mut m = member(port, sfile::Auth::Anonymous);
                m.max_connections = if full { 1 } else { 10 };
                let server = start(cluster(vec![m])).await;
                let mut a = connect_read(addr(port)).await?;
                let mut b = connect_read(addr(port)).await?;
                time::sleep(Duration::from_millis(200)).await;
                drop(server);
                for con in [&mut a, &mut b] {
                    let _ =
                        time::timeout(Duration::from_secs(3), con.receive::<FromRead>())
                            .await
                            .unwrap_or_else(|_| panic!("full: {full}, still running"));
                }
                time::sleep(Duration::from_millis(200)).await;
            }
            Ok(())
        })
        .await?
    }

    /// Rows replaced one at a time, between two checks.
    #[tokio::test(flavor = "multi_thread")]
    async fn check_changed_hears_of_every_replaced_row() -> Result<()> {
        time::timeout(TO, async {
            let (_server, cfg) = anon_server().await?;
            let r = ResolverRead::new(cfg.clone(), DesiredAuth::Anonymous);
            let mut tracker = ChangeTracker::new(p("/table"));
            let w = writer(cfg.clone(), 1);
            w.publish((0..3).map(|i| p(&format!("/table/row{i}")))).await?;
            r.check_changed(&mut tracker).await?;
            let mut missed = 0;
            for i in 0..100 {
                w.unpublish([p(&format!("/table/row{i}"))]).await?;
                w.publish([p(&format!("/table/row{}", i + 3))]).await?;
                if !r.check_changed(&mut tracker).await? {
                    missed += 1
                }
            }
            assert_eq!(missed, 0, "replacements of 100 not noticed");
            Ok(())
        })
        .await?
    }

    /// Memory held for connections that are gone.
    #[cfg(all(unix, target_env = "gnu"))]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_closed_connection_leaves_nothing_behind() -> Result<()> {
        if !crate::test::alone(
            "test::server_review::a_closed_connection_leaves_nothing_behind",
            "",
        ) {
            return Ok(());
        }
        const N: usize = 5_000;
        let port = free_port();
        let mut m = member(port, sfile::Auth::Anonymous);
        m.bind_addr = "0.0.0.0".parse()?;
        let _server = start(cluster(vec![m])).await;
        // glibc's `struct mallinfo2`, whose eighth field is the bytes in use
        #[repr(C)]
        struct Mallinfo2([usize; 10]);
        unsafe extern "C" {
            fn mallinfo2() -> Mallinfo2;
        }
        let used = || unsafe { mallinfo2().0[7] };
        let mut all = vec![];
        for round in 0..4u8 {
            for i in 0..N {
                let to =
                    SocketAddr::from(([127, 0, 1 + round, (i % 200) as u8 + 1], port));
                drop(connect_read(to).await?);
            }
            time::sleep(Duration::from_secs(1)).await;
            all.push(used());
        }
        let per = all.windows(2).map(|w| (w[1] as i64 - w[0] as i64) / N as i64);
        let mut per = per.collect::<Vec<_>>();
        per.sort();
        assert!(per[1] < 20, "bytes kept per closed connection: {per:?}");
        Ok(())
    }

    /// Connections whose glob is in another alphabet, on an anonymous server.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_connection_that_panics_gives_its_slot_back() -> Result<()> {
        use crate::pack::Pack;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        time::timeout(TO, async {
            let port = free_port();
            let mut m = member(port, sfile::Auth::Anonymous);
            m.max_connections = 2;
            let _server = start(cluster(vec![m])).await;
            // `Glob::new` panics here too, so make it from another of the same length
            let glob = GlobSet::new(true, iter::once(Glob::new(literal!("/xx/*"))?))?;
            let msg = ToRead::ListMatching(glob);
            let mut raw = (msg.encoded_len() as u32).to_be_bytes().to_vec();
            msg.encode(&mut raw)?;
            let at = raw.windows(2).position(|w| w == b"xx").unwrap();
            raw[at..at + 2].copy_from_slice("é".as_bytes());
            for _ in 0..3 {
                let hello = ClientHello::ReadOnly(AuthRead::Anonymous);
                let mut con = connect(addr(port), &hello).await?;
                channel::read_raw::<AuthRead, _, 1024>(&mut con).await?;
                con.write_all(&raw).await?;
                // an answer, or the end
                let _ = con.read(&mut [0; 16]).await;
            }
            time::timeout(Duration::from_secs(5), connect_read(addr(port)))
                .await
                .expect("nobody is connected, and nobody can connect")?;
            Ok(())
        })
        .await?
    }

    /// A publisher that may no longer publish what it has.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "undecided, rv-server-28"]
    async fn a_path_that_may_no_longer_be_published_is_not_served() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let server = start(tls_cluster(&[port], &[("/", "swlpd")])).await;
            let cfg = tls_client(&[port])?;
            let w = owned_writer(&cfg).await?;
            w.publish([p("/x")]).await?;
            server.reload(&tls_cluster(&[port], &[("/", "swl")])).await?;
            time::sleep(Duration::from_secs(1)).await;
            assert!(w.publish([p("/y")]).await.is_err());
            let r = ResolverRead::new(cfg, TLS);
            let n = r.resolve([p("/x")]).await?.1[0].as_ref().unwrap().publishers.len();
            assert_eq!(n, 0, "publishers of /x, who may not publish it");
            Ok(())
        })
        .await?
    }

    /// A reader that asks and never reads the answers.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_that_stops_reading_times_out() -> Result<()> {
        time::timeout(TO, async {
            let port = free_port();
            let mut m = member(port, sfile::Auth::Anonymous);
            m.reader_ttl = 1;
            m.max_connections = 2;
            let _server = start(cluster(vec![m])).await;
            let (mut w, _) = connect_write(addr(port), 1).await?;
            for i in 0..50_000 {
                let path = format!("/t/{i}-{}", "x".repeat(100));
                w.queue_send(&ToWrite::Publish(p(&path)))?;
            }
            w.flush().await?;
            for _ in 0..50_000 {
                w.receive::<crate::protocol::resolver::FromWrite>().await?;
            }
            drop(w);
            for full in [false, true] {
                let mut held = vec![];
                for _ in 0..3 {
                    let mut con =
                        connect(addr(port), &ClientHello::ReadOnly(AuthRead::Anonymous))
                            .await?;
                    channel::read_raw::<AuthRead, _, 1024>(&mut con).await?;
                    if full {
                        for _ in 0..20 {
                            channel::write_raw(&mut con, &ToRead::List(p("/t"))).await?;
                        }
                    }
                    held.push(con)
                }
                time::sleep(Duration::from_secs(4)).await;
                time::timeout(Duration::from_secs(2), connect_read(addr(port)))
                    .await
                    .unwrap_or_else(|_| {
                        panic!("asked: {full}, 4 ttls later still held")
                    })?;
            }
            Ok(())
        })
        .await?
    }

    /// What a server started is gone once it is dropped.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_server_leaves_no_tasks() -> Result<()> {
        let tasks = || tokio::runtime::Handle::current().metrics().num_alive_tasks();
        let before = tasks();
        for _ in 0..10 {
            let (server, _) = anon_server().await?;
            drop(server);
        }
        time::sleep(Duration::from_secs(1)).await;
        assert_eq!(tasks(), before, "tasks alive after 10 servers");
        Ok(())
    }

    /// A connection the server has no file descriptor for.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread")]
    async fn out_of_files_is_not_a_busy_loop() -> Result<()> {
        if !crate::test::alone(
            "test::server_review::out_of_files_is_not_a_busy_loop",
            "ulimit -n 100;",
        ) {
            return Ok(());
        }
        let cpu = || {
            let s = std::fs::read_to_string("/proc/self/stat").unwrap();
            let f = s.rsplit(')').next().unwrap().split_whitespace().collect::<Vec<_>>();
            // in 1/100 s
            f[11].parse::<u64>().unwrap() + f[12].parse::<u64>().unwrap()
        };
        let (server, _) = anon_server().await?;
        let keep = std::fs::File::open("/dev/null")?;
        let mut files = vec![];
        let before = cpu();
        time::sleep(Duration::from_secs(1)).await;
        let idle = cpu() - before;
        let stat = std::fs::File::open("/proc/self/stat")?;
        while let Ok(f) = std::fs::File::open("/dev/null") {
            files.push(f)
        }
        drop(keep);
        let _con = std::net::TcpStream::connect(server.local_addr())?;
        time::sleep(Duration::from_secs(2)).await;
        drop(files);
        drop(stat);
        let busy = cpu() - before - idle;
        assert!(busy < 50, "{busy} hundredths of a second of cpu in 2 s, {idle} idle");
        Ok(())
    }
}

mod subscriber_review {
    use crate::{
        path::Path,
        protocol::publisher::Id,
        publisher::{Publisher, PublisherBuilder, WriteRequest},
        subscriber::{
            Dval, Event, SubId, Subscriber, SubscriberBuilder, UpdateChan, UpdatesFlags,
            Value,
        },
    };
    use anyhow::Result;
    use futures::{channel::mpsc, prelude::*};
    use poolshark::global::GPooled;
    use std::time::Duration;
    use tokio::time::{self, Instant};

    const TO: Duration = Duration::from_secs(10);
    const SETTLE: Duration = Duration::from_millis(300);

    type Batch = GPooled<Vec<(SubId, Event)>>;

    fn u(i: u64) -> Event {
        Event::Update(Value::U64(i))
    }

    async fn update(pb: &Publisher, v: &crate::publisher::Val, i: u64) {
        let mut b = pb.start_batch();
        v.update(&mut b, i);
        b.commit(None).await;
    }

    async fn publisher(env: &crate::InternalOnly) -> Result<Publisher> {
        PublisherBuilder::new(env.cfg()).build().await
    }

    /// Wait for `dv` to have `want`, and say whether it did
    async fn reaches(dv: &Dval, want: Event, wait: Duration) -> bool {
        let deadline = Instant::now() + wait;
        while Instant::now() < deadline {
            if dv.last() == want {
                return true;
            }
            time::sleep(Duration::from_millis(20)).await
        }
        false
    }

    async fn collect(
        rx: &mut mpsc::Receiver<Batch>,
        wait: Duration,
    ) -> Vec<(SubId, Event)> {
        let mut seen = vec![];
        let deadline = Instant::now() + wait;
        while let Ok(Some(mut b)) = time::timeout_at(deadline, rx.next()).await {
            seen.extend(b.drain(..))
        }
        seen
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_cancelled_subscribe_leaves_the_path_usable() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/held/x");
        let mut df = pb.publish_default(Path::from("/held"))?;
        pb.flushed().await;
        // what the documentation of subscribe_nondurable says to do
        let r = time::timeout(
            Duration::from_millis(500),
            sub.subscribe_nondurable_one(path.clone(), None),
        )
        .await;
        assert!(r.is_err());
        let (_, reply) = df.next().await.expect("the default publisher ended");
        let _v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let _ = reply.send(());
        time::sleep(SETTLE).await;
        let other = SubscriberBuilder::new(env.cfg()).build()?;
        let r = time::timeout(TO, other.subscribe_nondurable_one(path.clone(), None));
        println!("another subscriber: {:?}", r.await.map(|r| r.map(|v| v.last())));
        let r = time::timeout(
            TO,
            sub.subscribe_nondurable_one(path.clone(), Some(Duration::from_secs(2))),
        )
        .await
        .map(|r| r.map(|v| v.last()));
        println!("the same subscriber: {r:?}");
        let dv = sub.subscribe(path);
        let d = reaches(&dv, u(42), TO).await;
        println!("a Dval: subscribed {d}, {:?}", sub.durable_stats());
        assert!(r.is_ok() && d);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_path_twice_in_one_batch_subscribes() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/twice");
        let _v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let r = time::timeout(TO, async {
            sub.subscribe_nondurable(
                [path.clone(), path.clone()].into_iter(),
                Some(Duration::from_secs(2)),
            )
            .await
            .collect::<Vec<_>>()
            .await
        })
        .await;
        println!("batch of two: {:?}", r.as_ref().map(|r| r.len()));
        let dv = sub.subscribe(path);
        let d = reaches(&dv, u(42), TO).await;
        println!("a later Dval: subscribed {d}, {:?}", sub.durable_stats());
        assert!(r.is_ok() && d);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_on_an_alias_is_told_its_updates_under_its_id() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let v = pb.publish(Path::from("/a"), 42u64)?;
        pb.alias(v.id(), Path::from("/b"))?;
        pb.flushed().await;
        let da = sub.subscribe(Path::from("/a"));
        time::timeout(TO, da.wait_subscribed()).await??;
        let (tx, mut rx) = mpsc::channel::<Batch>(10);
        let db = sub
            .subscribe_updates(Path::from("/b"), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
        time::timeout(TO, db.wait_subscribed()).await??;
        update(pb, &v, 43).await;
        let seen = collect(&mut rx, Duration::from_secs(1)).await;
        println!("/a is {:?}, /b is {:?}, /b's channel saw {seen:?}", da.id(), db.id());
        assert_eq!(seen, vec![(db.id(), u(42)), (db.id(), u(43))]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_on_an_alias_recovers() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let sub = env.subscriber();
        let (a, b) = (Path::from("/a"), Path::from("/b"));
        let p1 = publisher(&env).await?;
        let v = p1.publish(a.clone(), 42u64)?;
        p1.alias(v.id(), b.clone())?;
        p1.flushed().await;
        let da = sub.subscribe(a.clone());
        time::timeout(TO, da.wait_subscribed()).await??;
        let db = sub.subscribe(b.clone());
        time::timeout(TO, db.wait_subscribed()).await??;
        assert_eq!((da.last(), db.last()), (u(42), u(42)));
        drop(v);
        p1.shutdown().await;
        let p2 = publisher(&env).await?;
        let _va = p2.publish(a, 43u64)?;
        let _vb = p2.publish(b, 43u64)?;
        p2.flushed().await;
        let ra = reaches(&da, u(43), TO).await;
        let rb = reaches(&db, u(43), TO).await;
        println!(
            "/a recovered {ra}, /b recovered {rb}: last {:?} last_error {:?} write sent {} {:?}",
            db.last(),
            db.last_error(),
            db.write(Value::U64(1)),
            sub.durable_stats()
        );
        assert!(ra && rb);
        Ok(())
    }

    /// Subscribe to a value that is unpublished before the caller collects
    /// the result, publish it again as 43, and return what the caller got
    async fn died_uncollected(
        env: &crate::InternalOnly,
        path: &Path,
        updates: Vec<(UpdatesFlags, UpdateChan)>,
    ) -> Result<(Option<crate::subscriber::Val>, crate::publisher::Val)> {
        let (pb, sub) = (env.publisher(), env.subscriber());
        let v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let mut futs =
            sub.subscribe_nondurable_updates([(path.clone(), updates)], None).await;
        pb.wait_client(v.id()).await;
        time::sleep(SETTLE).await;
        drop(v);
        pb.flushed().await;
        time::sleep(SETTLE).await;
        let v = pb.publish(path.clone(), 43u64)?;
        pb.flushed().await;
        let val = futs.next().await.unwrap().1.ok();
        println!("the caller got a Val that says {:?}", val.as_ref().map(|v| v.last()));
        Ok((val, v))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_val_that_died_uncollected_does_not_hold_its_path() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let sub = env.subscriber();
        let path = Path::from("/p");
        let (_val, _v) = died_uncollected(&env, &path, vec![]).await?;
        let again = time::timeout(TO, sub.subscribe_nondurable_one(path.clone(), None))
            .await??
            .last();
        let dv = sub.subscribe(path);
        let d = reaches(&dv, u(43), TO).await;
        println!(
            "subscribing again: {again:?}, a Dval: {d} {:?} {:?}",
            dv.last_error(),
            sub.durable_stats()
        );
        assert!(again == u(43) && d);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_val_that_died_uncollected_is_not_a_live_dval() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let sub = env.subscriber();
        let path = Path::from("/p");
        let (tx, _rx) = mpsc::channel(10);
        let (val, v) =
            died_uncollected(&env, &path, vec![(UpdatesFlags::STOP_COLLECTING_LAST, tx)])
                .await?;
        let dv = sub.subscribe(path);
        time::timeout(TO, dv.wait_subscribed()).await??;
        drop(val);
        update(env.publisher(), &v, 44).await;
        let d = reaches(&dv, u(44), TO).await;
        println!(
            "published 44, the Dval says {:?}, error {:?}, {:?}, publisher has {} clients",
            dv.last(),
            dv.last_error(),
            sub.durable_stats(),
            env.publisher().subscribed_len(&v.id())
        );
        assert!(d);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_joining_a_pending_subscribe_gets_the_first_value() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let mut res = vec![];
        for join in [false, true] {
            let path = Path::from(format!("/p/{join}"));
            let _v = pb.publish(path.clone(), 42u64)?;
            pb.flushed().await;
            let mut futs = sub
                .subscribe_nondurable(join.then(|| path.clone()).into_iter(), None)
                .await;
            let (tx, mut rx) = mpsc::channel::<Batch>(10);
            let dv = sub.subscribe_updates(path, [(UpdatesFlags::empty(), tx)]);
            time::sleep(SETTLE).await;
            let _val = futs.next().await.map(|(_, r)| r).transpose()?;
            time::timeout(TO, dv.wait_subscribed()).await??;
            let seen = collect(&mut rx, Duration::from_secs(2)).await;
            println!("joined {join}: last {:?} channel saw {seen:?}", dv.last());
            res.push(seen.len());
        }
        assert_eq!(res, vec![1, 1]);
        Ok(())
    }

    async fn next_write(
        rx: &mut mpsc::Receiver<GPooled<Vec<WriteRequest>>>,
        wait: Duration,
    ) -> Option<WriteRequest> {
        time::timeout(wait, rx.next()).await.ok().flatten().and_then(|mut b| b.pop())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_queued_write_survives_a_failed_resubscription() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/w");
        let v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let mut futs = sub.subscribe_nondurable([path.clone()].into_iter(), None).await;
        pb.wait_client(v.id()).await;
        time::sleep(SETTLE).await;
        let dv = sub.subscribe(path.clone());
        time::sleep(SETTLE).await;
        let sent = dv.write(Value::U64(7));
        println!("sent at once {sent}, queued {}", dv.queued_writes());
        let waited = tokio::spawn({
            let dv = dv.clone();
            async move { (dv.wait_subscribed().await, dv.last()) }
        });
        time::sleep(SETTLE).await;
        drop(v);
        pb.flushed().await;
        time::sleep(SETTLE).await;
        println!("after the unpublish, queued {}", dv.queued_writes());
        println!(
            "wait_subscribed finished {} with {:?}",
            waited.is_finished(),
            time::timeout(Duration::from_millis(1), waited).await
        );
        let v = pb.publish(path, 43u64)?;
        let (tx, mut rx) = mpsc::channel(10);
        pb.writes(v.id(), tx);
        pb.flushed().await;
        let _ = futs.next().await;
        assert!(reaches(&dv, u(43), TO).await);
        let w = next_write(&mut rx, Duration::from_secs(2)).await;
        println!("the publisher got {w:?}");
        assert!(w.is_some());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_receipt_outlives_its_val() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/w");
        let v = pb.publish(path.clone(), 42u64)?;
        let _other = pb.publish(Path::from("/other"), 42u64)?;
        let (tx, mut rx) = mpsc::channel(10);
        pb.writes(v.id(), tx);
        pb.flushed().await;
        let mut res = vec![];
        for other in [true, false] {
            let _other = if other {
                Some(sub.subscribe_nondurable_one(Path::from("/other"), None).await?)
            } else {
                time::sleep(SETTLE).await;
                None
            };
            let val = sub.subscribe_nondurable_one(path.clone(), None).await?;
            let receipt = val.write_with_recipt(Value::U64(7));
            drop(val);
            let w = next_write(&mut rx, TO).await.expect("no write");
            time::sleep(SETTLE).await;
            w.send_result.expect("no receipt wanted").send(Value::U64(8));
            let r = time::timeout(TO, receipt).await;
            println!("another subscription on the connection {other}: {r:?}");
            res.push(matches!(r, Ok(Ok(Value::U64(8)))));
        }
        assert_eq!(res, vec![true, true]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_full_channel_hears_the_subscription_end() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let sub = env.subscriber();
        let mut res = vec![];
        for (i, full) in [false, true].into_iter().enumerate() {
            let path = Path::from(format!("/p/{i}"));
            let pb = publisher(&env).await?;
            let v = pb.publish(path.clone(), 42u64)?;
            pb.flushed().await;
            let (tx, mut rx) = mpsc::channel::<Batch>(if full { 0 } else { 3 });
            let val = sub
                .subscribe_nondurable_one_updates(
                    path,
                    [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
                    None,
                )
                .await?;
            time::sleep(SETTLE).await;
            pb.shutdown().await;
            drop(v);
            time::sleep(Duration::from_secs(1)).await;
            let seen = collect(&mut rx, Duration::from_secs(3)).await;
            println!("full {full}: last {:?} channel saw {seen:?}", val.last());
            res.push(seen.iter().filter(|(_, e)| e == &Event::Unsubscribed).count());
        }
        assert_eq!(res, vec![1, 1]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn dropping_a_dead_val_leaves_the_live_one() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let path = Path::from("/p");
        let v = pb.publish(path.clone(), 42u64)?;
        let _other = pb.publish(Path::from("/other"), 42u64)?;
        pb.flushed().await;
        let _other = sub.subscribe_nondurable_one(Path::from("/other"), None).await?;
        let v1 = sub.subscribe_nondurable_one(path.clone(), None).await?;
        let mut b = pb.start_batch();
        for cl in pb.subscribed(&v.id()) {
            v.unsubscribe(&mut b, cl);
        }
        b.commit(None).await;
        time::sleep(SETTLE).await;
        assert_eq!(v1.last(), Event::Unsubscribed);
        let v2 = sub.subscribe_nondurable_one(path.clone(), None).await?;
        update(pb, &v, 43).await;
        time::sleep(SETTLE).await;
        println!("before the drop {:?}", v2.last());
        drop(v1);
        time::sleep(SETTLE).await;
        update(pb, &v, 44).await;
        time::sleep(SETTLE).await;
        println!("after the drop {:?}", v2.last());
        assert_eq!(v2.last(), u(44));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_subscribe_ends_when_its_timeout_does() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let _df = pb.publish_default(Path::from("/held"))?;
        pb.flushed().await;
        let start = Instant::now();
        let r = time::timeout(
            Duration::from_secs(15),
            sub.subscribe_nondurable_one(
                Path::from("/held/x"),
                Some(Duration::from_secs(1)),
            ),
        )
        .await;
        println!("asked for 1s, after {:?} it was {:?}", start.elapsed(), r.is_ok());
        assert!(r.is_ok());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_without_its_subscriber_is_not_subscribed() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let pb = env.publisher();
        let sub: Subscriber = SubscriberBuilder::new(env.cfg()).build()?;
        let path = Path::from("/p");
        let v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let (tx, mut rx) = mpsc::channel::<Batch>(10);
        let dv = sub.subscribe_updates(path, [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
        time::timeout(TO, dv.wait_subscribed()).await??;
        drop(sub);
        time::sleep(Duration::from_secs(3)).await;
        update(pb, &v, 43).await;
        let seen = collect(&mut rx, Duration::from_secs(2)).await;
        println!(
            "published 43 to {} clients; the Dval says {:?}, write sent {}, saw {seen:?}",
            pb.subscribed_len(&v.id()),
            dv.last(),
            dv.write(Value::U64(1)),
        );
        assert_ne!(dv.last(), u(42));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "undecided, rv-sub-18"]
    async fn every_channel_of_a_new_subscription_gets_the_first_value() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let _v = pb.publish(Path::from("/p"), 42u64)?;
        pb.flushed().await;
        let (tx0, mut rx0) = mpsc::channel::<Batch>(10);
        let (tx1, mut rx1) = mpsc::channel::<Batch>(10);
        let _dv = sub.subscribe_updates(
            Path::from("/p"),
            [
                (UpdatesFlags::STOP_COLLECTING_LAST, tx0),
                (UpdatesFlags::BEGIN_WITH_LAST, tx1),
            ],
        );
        let s0 = collect(&mut rx0, Duration::from_secs(1)).await;
        let s1 = collect(&mut rx1, Duration::from_secs(1)).await;
        println!("first {s0:?} second {s1:?}");
        assert_eq!((s0.len(), s1.len()), (1, 1));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_channel_ends_with_its_last_subscription() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let _v = pb.publish(Path::from("/p"), 42u64)?;
        let _o = pb.publish(Path::from("/other"), 42u64)?;
        pb.flushed().await;
        let _other = sub.subscribe_nondurable_one(Path::from("/other"), None).await?;
        let (tx, mut rx) = mpsc::channel::<Batch>(10);
        let dv = sub
            .subscribe_updates(Path::from("/p"), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
        time::timeout(TO, dv.wait_subscribed()).await??;
        drop(dv);
        let mut seen = vec![];
        let ended = time::timeout(TO, async {
            while let Some(mut b) = rx.next().await {
                seen.extend(b.drain(..))
            }
        })
        .await
        .is_ok();
        println!("saw {seen:?}, ended {ended}");
        assert!(ended);
        Ok(())
    }

    /// A resolver at `/` that refers `/eu` to a cluster that is down, and a
    /// client of it
    async fn root_of_a_dead_child()
    -> Result<(crate::resolver_server::Server, crate::config::Config)> {
        use crate::{
            config::{Config, DefaultAuthMech, file as cfile},
            resolver_server::{
                Server,
                config::{Config as ServerConfig, file as sfile},
            },
            testing::free_port,
        };
        let eu = ([127, 0, 0, 1], free_port()).into();
        let server = sfile::ConfigBuilder::default()
            .member_servers(vec![
                sfile::MemberServerBuilder::default()
                    .addr("127.0.0.1:0".parse()?)
                    .bind_addr("127.0.0.1".parse()?)
                    .auth(sfile::Auth::Anonymous)
                    .build()?,
            ])
            .children(vec![sfile::Referral {
                path: arcstr::ArcStr::from("/eu"),
                ttl: None,
                addrs: vec![(eu, sfile::RefAuth::Anonymous)],
            }])
            .build()?;
        let server = Server::new(ServerConfig::from_file(server)?, false, 0).await?;
        let client = cfile::ConfigBuilder::default()
            .addrs(vec![(*server.local_addr(), cfile::Auth::Anonymous)])
            .default_auth(DefaultAuthMech::Anonymous)
            .default_bind_config("local")
            .build()?;
        Ok((server, Config::from_file(client)?))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_cluster_does_not_fail_paths_in_another() -> Result<()> {
        let _ = env_logger::try_init();
        let (_server, cfg) = root_of_a_dead_child().await?;
        let pb = PublisherBuilder::new(cfg.clone()).build().await?;
        let _v = pb.publish(Path::from("/app/x"), 42u64)?;
        pb.flushed().await;
        let sub = SubscriberBuilder::new(cfg).build()?;
        let start = Instant::now();
        let r = sub
            .subscribe_nondurable(
                [Path::from("/eu/x"), Path::from("/app/x")].into_iter(),
                None,
            )
            .await
            .collect::<Vec<_>>()
            .await;
        println!("after {:?}", start.elapsed());
        for (p, r) in &r {
            println!("{p}: {:?}", r.as_ref().map(|v| v.last()))
        }
        assert!(r.iter().any(|(p, r)| &**p == "/app/x" && r.is_ok()));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_cluster_does_not_hold_up_a_new_dval() -> Result<()> {
        let _ = env_logger::try_init();
        let (_server, cfg) = root_of_a_dead_child().await?;
        let pb = PublisherBuilder::new(cfg.clone()).build().await?;
        let _v = pb.publish(Path::from("/app/x"), 42u64)?;
        let _w = pb.publish(Path::from("/app/y"), 42u64)?;
        pb.flushed().await;
        let sub = SubscriberBuilder::new(cfg).build()?;
        let start = Instant::now();
        let x = sub.subscribe(Path::from("/app/x"));
        assert!(reaches(&x, u(42), TO).await);
        println!("with every cluster up: {:?}", start.elapsed());
        let _eu = sub.subscribe(Path::from("/eu/x"));
        time::sleep(SETTLE).await;
        let start = Instant::now();
        let y = sub.subscribe(Path::from("/app/y"));
        let _ = reaches(&y, u(42), TO * 5).await;
        let took = start.elapsed();
        println!("with /eu down: {took:?}");
        assert!(took < Duration::from_secs(5));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_cluster_does_not_stop_dvals_in_another_recovering() -> Result<()> {
        let _ = env_logger::try_init();
        let (_server, cfg) = root_of_a_dead_child().await?;
        let mut took = vec![];
        for n in [0, 200] {
            let path = Path::from(format!("/app/{n}"));
            let p1 = PublisherBuilder::new(cfg.clone()).build().await?;
            let v = p1.publish(path.clone(), 42u64)?;
            p1.flushed().await;
            let sub = SubscriberBuilder::new(cfg.clone()).build()?;
            let x = sub.subscribe(path.clone());
            assert!(reaches(&x, u(42), TO).await);
            let _eu = (0..n)
                .map(|i| sub.subscribe(Path::from(format!("/eu/{i}"))))
                .collect::<Vec<_>>();
            time::sleep(SETTLE).await;
            drop(v);
            p1.shutdown().await;
            time::sleep(Duration::from_secs(2)).await;
            let p2 = PublisherBuilder::new(cfg.clone()).build().await?;
            let _v = p2.publish(path, 43u64)?;
            p2.flushed().await;
            let start = Instant::now();
            let ok = reaches(&x, u(43), Duration::from_secs(10)).await;
            println!(
                "{n} dvals in /eu: recovered {ok} after {:?}, {:?}",
                start.elapsed(),
                x.last_error()
            );
            took.push(ok);
        }
        assert_eq!(took, vec![true, true]);
        Ok(())
    }

    /// With the subscriber's PERIOD of 100s this takes more than three minutes
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "takes more than three minutes"]
    async fn a_slow_consumer_is_not_a_hung_publisher() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let slow = pb.publish(Path::from("/slow"), 0u64)?;
        let _ok = pb.publish(Path::from("/ok"), 42u64)?;
        pb.flushed().await;
        let ok = sub.subscribe_nondurable_one(Path::from("/ok"), None).await?;
        let (tx, mut rx) = mpsc::channel::<Batch>(0);
        let _slow = sub
            .subscribe_nondurable_one_updates(
                Path::from("/slow"),
                [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
                None,
            )
            .await?;
        for i in 1..5 {
            update(pb, &slow, i).await;
            time::sleep(Duration::from_millis(100)).await;
        }
        let start = Instant::now();
        while ok.last() == u(42) && start.elapsed() < Duration::from_secs(250) {
            time::sleep(Duration::from_millis(100)).await
        }
        let seen = collect(&mut rx, Duration::from_secs(2)).await;
        println!(
            "/ok is {:?} after {:?}, /slow's channel saw {seen:?}",
            ok.last(),
            start.elapsed()
        );
        assert_eq!(ok.last(), u(42));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_kept_off_by_its_publisher_backs_off() -> Result<()> {
        use crate::publisher::Event as PEvent;
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher(), env.subscriber());
        let (tx, mut events) = mpsc::unbounded();
        pb.events(tx);
        let v = pb.publish(Path::from("/p"), 42u64)?;
        pb.flushed().await;
        let _dv = sub.subscribe(Path::from("/p"));
        let stop = Instant::now() + Duration::from_secs(5);
        let mut n = 0;
        while let Ok(Some(e)) = time::timeout_at(stop, events.next()).await {
            if let PEvent::Subscribe(_, cl) = e {
                n += 1;
                let mut b = pb.start_batch();
                v.unsubscribe(&mut b, cl);
                b.commit(None).await;
            }
        }
        println!("subscribed {n} times in 5s");
        assert!(n < 200);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_in_many_groups_can_say_hello() -> Result<()> {
        use crate::{
            channel::{read_raw, write_raw},
            protocol::{publisher::Hello, resolver::UserInfo},
        };
        let env = crate::InternalOnly::new().await?;
        let mut res = vec![];
        for n in [100, 300] {
            let mut s = tokio::net::TcpStream::connect(env.publisher().addr()).await?;
            write_raw(&mut s, &3u64).await?;
            let _: u64 = read_raw::<_, _, 1024>(&mut s).await?;
            let user = UserInfo {
                name: "user".into(),
                primary_group: "users".into(),
                groups: (0..n)
                    .map(|i| format!("EXAMPLE\\department group {i:06}").as_str().into())
                    .collect(),
                resolver: "127.0.0.1:1".parse()?,
                token: Default::default(),
            };
            let hello = Hello::Local(Some(user));
            let len = crate::pack::Pack::encoded_len(&hello);
            write_raw(&mut s, &hello).await?;
            let r = time::timeout(TO, read_raw::<Hello, _, 8124>(&mut s)).await?;
            println!("{n} groups, {len} bytes: {r:?}");
            res.push(r.is_ok());
        }
        assert_eq!(res, vec![true, true]);
        Ok(())
    }

    /// A value a Dval is subscribing to is replaced by another while the
    /// resubscription task waits on a dead cluster for a different Dval.
    /// Returns whether the Dval got to the new value, and how many of the
    /// writes queued on it were still queued after the old one went.
    async fn replaced_while_resub_waits(flags: UpdatesFlags) -> Result<(bool, usize)> {
        let (_server, cfg) = root_of_a_dead_child().await?;
        let pb = PublisherBuilder::new(cfg.clone()).build().await?;
        let mut df = pb.publish_default(Path::from("/held"))?;
        pb.flushed().await;
        let sub = SubscriberBuilder::new(cfg).build()?;
        let path = Path::from("/held/x");
        let (tx, mut rx) = mpsc::channel::<Batch>(10);
        let dv = sub.subscribe_updates(path.clone(), [(flags, tx)]);
        let (_, reply) = df.next().await.expect("the default publisher ended");
        let _eu = sub.subscribe(Path::from("/eu/x"));
        time::sleep(SETTLE).await;
        let v = pb.publish(path.clone(), 42u64)?;
        let _ = reply.send(());
        pb.wait_client(v.id()).await;
        time::sleep(SETTLE).await;
        dv.write(Value::U64(7));
        println!("queued {}", dv.queued_writes());
        drop(v);
        time::sleep(SETTLE).await;
        let queued = dv.queued_writes();
        println!("after the unpublish, queued {queued}");
        let v = pb.publish(path, 43u64)?;
        pb.flushed().await;
        // two of the dead cluster's request budgets
        time::sleep(Duration::from_secs(25)).await;
        update(&pb, &v, 44).await;
        let up = reaches(&dv, u(44), TO).await || pb.subscribed_len(&v.id()) > 0;
        println!(
            "{flags:?}: published 44 to {} clients, the Dval says {:?} error {:?} {:?}",
            pb.subscribed_len(&v.id()),
            dv.last(),
            dv.last_error(),
            sub.durable_stats()
        );
        println!("its channel saw {:?}", collect(&mut rx, Duration::from_secs(1)).await);
        Ok((up, queued))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dval_is_not_left_on_a_val_that_died() -> Result<()> {
        let _ = env_logger::try_init();
        let (up, _) =
            replaced_while_resub_waits(UpdatesFlags::STOP_COLLECTING_LAST).await?;
        assert!(up);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_queued_write_is_kept_until_it_can_be_sent() -> Result<()> {
        let _ = env_logger::try_init();
        let (_, queued) = replaced_while_resub_waits(UpdatesFlags::empty()).await?;
        assert_eq!(queued, 1);
        Ok(())
    }

    /// Drop and remake a subscription to a busy value. The replies to the old
    /// one must not end the new one, nor its updates follow the new one's.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_remade_subscription_only_moves_forward() -> Result<()> {
        let _ = env_logger::try_init();
        let env = crate::InternalOnly::new().await?;
        let (pb, sub) = (env.publisher().clone(), env.subscriber());
        let v = pb.publish(Path::from("/p"), 0u64)?;
        let _o = pb.publish(Path::from("/other"), 42u64)?;
        pb.flushed().await;
        let _other = sub.subscribe_nondurable_one(Path::from("/other"), None).await?;
        let id: Id = v.id();
        let stop = Instant::now() + Duration::from_secs(20);
        let busy = tokio::spawn(async move {
            let mut i = 0u64;
            while Instant::now() < stop {
                i += 1;
                update(&pb, &v, i).await;
            }
            time::sleep(Duration::from_secs(1)).await;
            i
        });
        let (mut rounds, mut back, mut killed) = (0, 0, 0);
        while Instant::now() < stop {
            let (tx, mut rx) = mpsc::channel::<Batch>(100);
            let Ok(val) = sub
                .subscribe_nondurable_one_updates(
                    Path::from("/p"),
                    [(UpdatesFlags::BEGIN_WITH_LAST, tx)],
                    None,
                )
                .await
            else {
                break;
            };
            rounds += 1;
            let mut last = 0;
            let mut n = 0;
            while n < 200 {
                let Ok(Some(b)) = time::timeout(TO, rx.next()).await else { break };
                for (_, e) in b.iter() {
                    match e {
                        Event::Update(Value::U64(i)) => {
                            if *i <= last {
                                back += 1;
                                if back < 4 {
                                    println!("after {last} came {i}: {b:?}")
                                }
                            }
                            last = *i;
                        }
                        // the value itself goes away after `stop`
                        _ => {
                            killed += (Instant::now() < stop) as u32;
                            n = 200
                        }
                    }
                    n += 1;
                }
            }
            drop(val);
        }
        let n = busy.await?;
        println!("{id:?} {n} updates {rounds} rounds {back} backwards {killed} killed");
        assert_eq!((back, killed), (0, 0));
        Ok(())
    }
}
