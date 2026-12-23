use super::store::Store;
use crate::{
    pack::Z64,
    path::Path,
    protocol::resolver::{HashMethod, Publisher, PublisherId, PublisherRef, TargetAuth},
};
use ahash::AHashMap;
use bytes::Bytes;
use netidx_netproto::resolver::PublisherPriority;
use rand::{self, RngExt, rng};
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::Arc,
};

#[test]
fn test_resolver_store() {
    let mut publishers: AHashMap<SocketAddr, Arc<Publisher>> = AHashMap::default();
    let mut default = vec![];
    let mut hm = HashMap::new();
    hm.insert(Path::from("foo"), 0);
    assert_eq!(hm.get(&Path::from("foo")).copied(), Some(0));
    let apps = vec![
        (vec!["/app/test/app0/v0", "/app/test/app0/v1"], "127.0.0.1:100"),
        (vec!["/app/test/app0/v0", "/app/test/app0/v1"], "127.0.0.1:101"),
        (
            vec!["/app/test/app1/v2", "/app/test/app1/v3", "/app/test/app1/v4"],
            "127.0.0.1:105",
        ),
    ];
    let mut store = Store::new(None, BTreeMap::new());
    for (paths, addr) in &apps {
        let parsed = paths.iter().map(|p| Path::from(*p)).collect::<Vec<_>>();
        let addr = addr.parse::<SocketAddr>().unwrap();
        let publisher = Arc::new(Publisher {
            id: PublisherId::new(),
            addr,
            hash_method: HashMethod::Sha3_512,
            resolver: addr,
            target_auth: TargetAuth::Anonymous,
            user_info: None,
            priority: PublisherPriority::Normal,
        });
        if rng().random() {
            let path = Path::from(String::from(Path::dirname(&parsed[0]).unwrap()));
            default.push((path.clone(), publisher.clone()));
            store.publish(path, &publisher, true, None);
        }
        publishers.insert(addr, publisher.clone());
        for path in parsed.clone() {
            store.publish(path.clone(), &publisher, false, None);
            if !store
                .resolve(&mut HashMap::default(), &path)
                .1
                .contains(&PublisherRef { id: publisher.id, token: Bytes::new() })
            {
                panic!()
            }
            if rng().random() {
                // check that this is idempotent
                store.publish(path.clone(), &publisher, false, None);
            }
        }
    }
    let paths = store.list(&Path::from("/"));
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].as_ref(), "/app");
    let cols = store.columns(&Path::from("/"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app"));
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].as_ref(), "/app/test");
    let cols = store.columns(&Path::from("/app"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app/test"));
    assert_eq!(paths.len(), 2);
    assert_eq!(paths[0].as_ref(), "/app/test/app0");
    assert_eq!(paths[1].as_ref(), "/app/test/app1");
    let mut cols = store.columns(&Path::from("/app/test"));
    cols.sort();
    assert_eq!(cols.len(), 5);
    assert_eq!(cols[0].0.as_ref(), "v0");
    assert_eq!(cols[0].1, Z64(2));
    assert_eq!(cols[1].0.as_ref(), "v1");
    assert_eq!(cols[1].1, Z64(2));
    assert_eq!(cols[2].0.as_ref(), "v2");
    assert_eq!(cols[2].1, Z64(1));
    assert_eq!(cols[3].0.as_ref(), "v3");
    assert_eq!(cols[3].1, Z64(1));
    assert_eq!(cols[4].0.as_ref(), "v4");
    assert_eq!(cols[4].1, Z64(1));
    let paths = store.list(&Path::from("/app/test/app0"));
    assert_eq!(paths.len(), 2);
    assert_eq!(paths[0].as_ref(), "/app/test/app0/v0");
    assert_eq!(paths[1].as_ref(), "/app/test/app0/v1");
    let cols = store.columns(&Path::from("/app/test/app0"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app/test/app1"));
    assert_eq!(paths.len(), 3);
    assert_eq!(paths[0].as_ref(), "/app/test/app1/v2");
    assert_eq!(paths[1].as_ref(), "/app/test/app1/v3");
    assert_eq!(paths[2].as_ref(), "/app/test/app1/v4");
    let cols = store.columns(&Path::from("/app/test/app1"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app/test/"));
    assert_eq!(paths.len(), 2);
    assert_eq!(paths[0].as_ref(), "/app/test/app0");
    assert_eq!(paths[1].as_ref(), "/app/test/app1");
    let (ref paths, ref addr) = apps[2];
    let addr = addr.parse::<SocketAddr>().unwrap();
    let parsed = paths.iter().map(|p| Path::from(*p)).collect::<Vec<_>>();
    for (path, publisher) in &default {
        if parsed.iter().any(|p| Path::is_parent(&path, p)) {
            store.unpublish(publisher, true, path.clone());
        }
    }
    for path in parsed.clone() {
        let publisher = &publishers[&addr];
        store.unpublish(publisher, false, path.clone());
        if store
            .resolve(&mut HashMap::default(), &path)
            .1
            .contains(&PublisherRef { id: publisher.id, token: Bytes::new() })
        {
            panic!()
        }
        if rand::rng().random_bool(0.5) {
            // check that this is idempotent
            store.unpublish(&publisher, false, path.clone());
        }
    }
    let paths = store.list(&Path::from("/"));
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].as_ref(), "/app");
    let cols = store.columns(&Path::from("/"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app"));
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].as_ref(), "/app/test");
    let cols = store.columns(&Path::from("/app"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app/test"));
    assert_eq!(paths.len(), 1);
    assert_eq!(paths[0].as_ref(), "/app/test/app0");
    let mut cols = store.columns(&Path::from("/app/test"));
    cols.sort();
    assert_eq!(cols.len(), 2);
    assert_eq!(cols[0].0.as_ref(), "v0");
    assert_eq!(cols[0].1, Z64(2));
    assert_eq!(cols[1].0.as_ref(), "v1");
    assert_eq!(cols[1].1, Z64(2));
    let paths = store.list(&Path::from("/app/test/app1"));
    assert_eq!(paths.len(), 0);
    let cols = store.columns(&Path::from("/app/test/app1"));
    assert_eq!(cols.len(), 0);
    let paths = store.list(&Path::from("/app/test/app0"));
    assert_eq!(paths.len(), 2);
    assert_eq!(paths[0].as_ref(), "/app/test/app0/v0");
    assert_eq!(paths[1].as_ref(), "/app/test/app0/v1");
    let cols = store.columns(&Path::from("/app/test/app0"));
    assert_eq!(cols.len(), 0);
    for (path, publisher) in &default {
        store.unpublish(publisher, true, path.clone());
    }
    for (paths, addr) in &apps {
        let parsed = paths.iter().map(|p| Path::from(*p)).collect::<Vec<_>>();
        let addr = addr.parse::<SocketAddr>().unwrap();
        let publisher = &publishers[&addr];
        for path in parsed.clone() {
            store.unpublish(publisher, false, path.clone());
            if store
                .resolve(&mut HashMap::default(), &path)
                .1
                .contains(&PublisherRef { id: publisher.id, token: Bytes::new() })
            {
                panic!()
            }
        }
    }
    let paths = store.list(&Path::from("/"));
    assert_eq!(paths.len(), 0);
    let cols = store.columns(&Path::from("/app/test"));
    assert_eq!(cols.len(), 0);
}

mod review {
    use super::super::{
        CTracker, Clinfos, Ctx, Gate,
        auth::{PMap, Permissions, UserDb},
        config::{self, ReadGate, file as sfile},
        secctx::SecCtx,
        shard_store,
        store::Store,
    };
    use crate::{
        os::Mapper,
        path::Path,
        protocol::{
            glob::{Glob, GlobSet, Scope},
            resolver::{
                AuthWrite, ClientHelloWrite, HashMethod, Publisher, PublisherId,
                PublisherPriority, Referral, TargetAuth, ToWrite,
            },
        },
    };
    use anyhow::Result;
    use arcstr::ArcStr;
    use poolshark::global::GPooled;
    use std::{
        collections::{BTreeMap, HashMap},
        net::SocketAddr,
        sync::Arc,
        time::Duration,
    };

    fn p(s: &str) -> Path {
        Path::from(String::from(s))
    }

    fn publisher(port: u16) -> Arc<Publisher> {
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        Arc::new(Publisher {
            id: PublisherId::new(),
            addr,
            hash_method: HashMethod::Sha3_512,
            resolver: addr,
            target_auth: TargetAuth::Anonymous,
            user_info: None,
            priority: PublisherPriority::Normal,
        })
    }

    fn referral(path: &str) -> Referral {
        Referral {
            path: p(path),
            ttl: None,
            addrs: GPooled::orphan(vec![(
                "127.0.0.1:9".parse().unwrap(),
                crate::protocol::resolver::Auth::Anonymous,
            )]),
        }
    }

    fn children(paths: &[&str]) -> BTreeMap<Path, Referral> {
        paths.iter().map(|c| (p(c), referral(c))).collect()
    }

    fn list(store: &Store, path: &str) -> Vec<Path> {
        let mut l = store.list(&p(path)).drain(..).collect::<Vec<_>>();
        l.sort();
        l
    }

    /// Unpublishing a path that others are published under must leave it in
    /// the tree.
    #[test]
    #[ignore = "rv-server-09"]
    fn unpublishing_a_parent_keeps_it_listed_while_it_has_children() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        store.publish(p("/a"), &pb, false, None);
        store.publish(p("/a/b"), &pb, false, None);
        assert_eq!(list(&store, "/"), vec![p("/a")]);
        store.unpublish(&pb, false, p("/a"));
        assert_eq!(list(&store, "/a"), vec![p("/a/b")]);
        assert_eq!(list(&store, "/"), vec![p("/a")]);
    }

    /// Two children whose names share a prefix.
    #[test]
    #[ignore = "rv-server-05"]
    fn a_path_under_a_child_is_referred_whatever_its_sibling_is_called() {
        let one = Store::new(None, children(&["/app"]));
        assert!(one.check_referral(&p("/app/x")).is_some());
        let two = Store::new(None, children(&["/app", "/app-dev"]));
        assert!(two.check_referral(&p("/app-dev/x")).is_some());
        assert!(two.check_referral(&p("/app/x")).is_some());
    }

    /// The config check has the same blind spot.
    #[test]
    #[ignore = "rv-server-22"]
    fn a_child_nested_in_another_is_refused_whatever_its_sibling_is_called() {
        let file = |path: &str| sfile::Referral {
            path: ArcStr::from(path),
            ttl: None,
            addrs: vec![("127.0.0.1:9".parse().unwrap(), sfile::RefAuth::Anonymous)],
        };
        let check = |paths: &[&str]| {
            config::check_referrals(None, paths.iter().map(|p| file(p)).collect(), &[])
        };
        assert!(check(&["/app", "/app/x"]).is_err());
        assert!(check(&["/app", "/app-dev", "/app/x"]).is_err());
    }

    /// A default publisher answers for everything under its path, also beside
    /// another default nested in it.
    #[test]
    #[ignore = "rv-server-08"]
    fn a_default_publisher_answers_beside_a_nested_one() {
        let mut store = Store::new(None, BTreeMap::new());
        let (outer, inner) = (publisher(1), publisher(2));
        store.publish(p("/a"), &outer, true, None);
        let resolve = |store: &Store, path: &str| {
            let (_, r) = store.resolve(&mut HashMap::default(), &p(path));
            r.iter().map(|r| r.id).collect::<Vec<_>>()
        };
        assert_eq!(resolve(&store, "/a/c"), vec![outer.id]);
        store.publish(p("/a/b"), &inner, true, None);
        assert_eq!(resolve(&store, "/a/b/x"), vec![inner.id]);
        assert_eq!(resolve(&store, "/a/c"), vec![outer.id]);
    }

    #[test]
    #[ignore = "rv-server-19"]
    fn the_root_lists_every_name() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        let paths = ["/$x/a", "/-x/a", "/.x/a", "/x/a"];
        for path in paths {
            store.publish(p(path), &pb, false, None)
        }
        for path in paths {
            assert_eq!(list(&store, Path::dirname(path).unwrap()), vec![p(path)]);
        }
        assert_eq!(list(&store, "/"), vec![p("/$x"), p("/-x"), p("/.x"), p("/x")]);
    }

    fn matching(store: &Store, globs: &[&str]) -> Vec<Path> {
        let globs = globs.iter().map(|g| Glob::new(ArcStr::from(*g)).unwrap());
        let set = GlobSet::new(true, globs).unwrap();
        let mut l = store.list_matching(&set).drain(..).collect::<Vec<_>>();
        l.sort();
        l
    }

    /// What a set matches is what its globs match one by one.
    #[test]
    #[ignore = "rv-server-17"]
    fn a_glob_set_matches_what_its_globs_do() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/a/x", "/a/b/c/y", "/b/z"] {
            store.publish(p(path), &pb, false, None)
        }
        assert_eq!(matching(&store, &["/a/*"]), vec![p("/a/x")]);
        assert_eq!(matching(&store, &["/a/b/c/*"]), vec![p("/a/b/c/y")]);
        assert_eq!(
            matching(&store, &["/a/*", "/a/b/c/*"]),
            vec![p("/a/b/c/y"), p("/a/x")]
        );
    }

    #[test]
    #[ignore = "rv-server-17"]
    fn a_glob_set_with_one_base_matches_what_its_globs_do() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/a/x", "/a/b/temp"] {
            store.publish(p(path), &pb, false, None)
        }
        assert_eq!(
            matching(&store, &["/a/*", "/a/*/temp"]),
            vec![p("/a/b/temp"), p("/a/x")]
        );
    }

    #[test]
    #[ignore = "rv-server-17"]
    fn a_glob_set_gives_each_path_once() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/a/x", "/b/z"] {
            store.publish(p(path), &pb, false, None)
        }
        assert_eq!(
            matching(&store, &["/**", "/a/**", "/b/**"]),
            vec![p("/a/x"), p("/b/z")]
        );
    }

    /// `*` matches zero or more characters, but not the path separator.
    #[test]
    #[ignore = "rv-server-18"]
    fn a_star_does_not_match_the_separator() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/a/b/x/1", "/a/b/c/x/1"] {
            store.publish(p(path), &pb, false, None)
        }
        assert_eq!(matching(&store, &["/a/*/x/**"]), vec![p("/a/b/x/1")]);
    }

    /// `check_changed` promises that `false` means nothing changed.
    #[test]
    #[ignore = "rv-server-07"]
    fn a_change_number_is_not_used_again() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        store.publish(p("/t/one"), &pb, false, None);
        let before = (store.get_change_nr(&p("/t")), list(&store, "/t"));
        store.unpublish(&pb, false, p("/t/one"));
        store.publish(p("/t/two"), &pb, false, None);
        let after = (store.get_change_nr(&p("/t")), list(&store, "/t"));
        assert_ne!(before.1, after.1);
        assert_ne!(before.0, after.0, "{before:?} and {after:?}");
    }

    async fn pmap(
        entries: &[(&str, &str, &str)],
        user: &str,
    ) -> (PMap, Arc<super::super::auth::UserInfo>) {
        let mut file = config::PMap::default();
        for (path, who, perms) in entries {
            file.0
                .entry(ArcStr::from(*path))
                .or_default()
                .insert(ArcStr::from(*who), ArcStr::from(*perms));
        }
        let mut db = UserDb::new(chrono::Duration::seconds(60), Mapper::DoNotMap);
        let pmap = PMap::from_file(&file, &mut db, "/", &BTreeMap::new()).unwrap();
        let ifo = db.ifo("127.0.0.1:9".parse().unwrap(), Some(user)).await.unwrap();
        (pmap, ifo)
    }

    /// A deny under a listed path refuses the whole listing, wherever it sorts.
    #[tokio::test]
    #[ignore = "rv-server-03"]
    async fn a_denied_path_is_not_listed_whatever_is_beside_it() {
        let deny = [("/app", "eric", "sl"), ("/app/secret", "eric", "!l")];
        let (map, eric) = pmap(&deny, "eric").await;
        let allowed = |map: &PMap, scope| {
            map.allowed_in_scope("/app", &scope, Permissions::LIST, &eric)
        };
        assert!(!allowed(&map, Scope::Subtree));
        let mut deny = deny.to_vec();
        deny.push(("/app-b", "eric", "sl"));
        let (map, _) = pmap(&deny, "eric").await;
        assert!(!map.allowed("/app/secret", Permissions::LIST, &eric));
        assert!(!allowed(&map, Scope::Subtree), "with a sibling /a-b");
    }

    #[tokio::test]
    #[ignore = "rv-server-03"]
    async fn a_denied_path_is_not_listed_behind_a_deeper_one() {
        let deny = [
            ("/app", "eric", "sl"),
            ("/app/b/c", "eric", "s"),
            ("/app/secret", "eric", "!l"),
        ];
        let (map, eric) = pmap(&deny, "eric").await;
        assert!(!map.allowed_in_scope(
            "/app",
            &Scope::Finite(2),
            Permissions::LIST,
            &eric
        ));
    }

    #[tokio::test]
    #[ignore = "rv-server-03"]
    async fn a_denied_user_dynamic_path_is_not_listed() {
        let deny = [("/home", "eric", "sl"), ("/home/$[user]", "$[user]", "!l")];
        let (map, eric) = pmap(&deny, "eric").await;
        assert!(!map.allowed("/home/eric", Permissions::LIST, &eric));
        assert!(!map.allowed_in_scope(
            "/home",
            &Scope::Subtree,
            Permissions::LIST,
            &eric
        ));
    }

    #[tokio::test]
    #[ignore = "rv-server-01"]
    async fn permissions_of_a_path_in_another_alphabet() {
        let (map, eric) = pmap(&[("/", "eric", "sl")], "eric").await;
        assert!(map.allowed("/x/é", Permissions::LIST, &eric));
        assert!(map.allowed("/é/x", Permissions::LIST, &eric));
    }

    /// `/` first, then every path down to the whole one.
    #[test]
    #[ignore = "rv-server-01"]
    fn dirnames_of_short_names() {
        let names = |p: &'static str| Path::dirnames(p).collect::<Vec<_>>();
        assert_eq!(names("/ab"), vec!["/", "/ab"]);
        assert_eq!(names("/a/b"), vec!["/", "/a", "/a/b"]);
        assert_eq!(names("/a"), vec!["/", "/a"]);
    }

    /// The same, seen from the permissions.
    #[tokio::test]
    #[ignore = "rv-server-01"]
    async fn a_deny_on_a_one_letter_path_holds() {
        let (map, eric) = pmap(
            &[("/", "eric", "slp"), ("/ab", "eric", "!p"), ("/a", "eric", "!p")],
            "eric",
        )
        .await;
        assert!(!map.allowed("/ab", Permissions::PUBLISH, &eric));
        assert!(!map.allowed("/a/x", Permissions::PUBLISH, &eric));
        assert!(!map.allowed("/a", Permissions::PUBLISH, &eric));
    }

    #[tokio::test]
    #[ignore = "rv-server-27"]
    async fn a_user_dynamic_entry_at_the_root() {
        let (map, eric) = pmap(&[("/$[user]", "$[user]", "sl")], "eric").await;
        assert!(map.allowed("/eric/x", Permissions::LIST, &eric));
    }

    async fn ctx() -> Arc<Ctx> {
        let member = sfile::MemberServerBuilder::default()
            .addr("127.0.0.1:9".parse().unwrap())
            .bind_addr("127.0.0.1".parse().unwrap())
            .auth(sfile::Auth::Anonymous)
            .build()
            .unwrap();
        let cfg =
            sfile::ConfigBuilder::default().member_servers(vec![member]).build().unwrap();
        let cfg = config::Config::from_file(cfg).unwrap();
        let member = cfg.member_servers[0].clone();
        let secctx = SecCtx::new(&cfg, &member).await.unwrap();
        let id = member.addr;
        Arc::new(Ctx {
            clinfos: Clinfos::new(),
            ctracker: CTracker::new(),
            store: shard_store::Store::new(None, BTreeMap::new(), secctx.clone(), id),
            secctx,
            cfg: member,
            id,
            delay_reads: None,
            read_gate: Arc::new(Gate::new(ReadGate::No)),
        })
    }

    /// The writer that timed out waits its turn for the lock behind the same
    /// publisher coming back.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "rv-server-21"]
    async fn a_late_timeout_removes_only_its_own_publisher() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(20), async {
            let ctx = ctx().await;
            let anon = &*super::super::auth::ANONYMOUS;
            let mut hello = ClientHelloWrite {
                write_addr: "127.0.0.1:1".parse()?,
                auth: AuthWrite::Anonymous,
                priority: PublisherPriority::Normal,
            };
            let (old, _, _stop0) =
                ctx.clinfos.lock().await.insert(&ctx, anon, &hello).await?;
            // comes back with a new identity
            hello.priority = PublisherPriority::High;
            let (new, expired, _stop1) =
                ctx.clinfos.lock().await.insert(&ctx, anon, &hello).await?;
            assert!(expired);
            assert_ne!(old.id, new.id);
            let publish = GPooled::orphan(vec![ToWrite::Publish(p("/a"))]);
            ctx.store
                .handle_batch_write(None, anon.clone(), new.clone(), publish)
                .await?;
            // what client_loop_write does when the ttl runs out
            ctx.clinfos.lock().await.remove(&ctx, &old, anon).await?;
            let known = ctx.clinfos.lock().await.id(&hello.write_addr);
            assert_eq!(known, Some(new.id), "the server forgot the new publisher");
            Ok(())
        })
        .await?
    }

    /// If one group is denied what another is granted, the deny wins.
    #[tokio::test]
    #[ignore = "rv-server-04"]
    async fn a_dynamic_deny_wins_every_time() {
        let mut allowed = 0;
        for _ in 0..200 {
            let mut file = config::PMap::default();
            let entry = file.0.entry(ArcStr::from("/team/$[group]")).or_default();
            entry.insert(ArcStr::from("$[group]"), ArcStr::from("sw"));
            entry.insert(ArcStr::from("$[group]-readers"), ArcStr::from("!w"));
            let mut db = UserDb::new(chrono::Duration::seconds(60), Mapper::DoNotMap);
            let map = PMap::from_file(&file, &mut db, "/", &BTreeMap::new()).unwrap();
            let ifo = db.ifo("127.0.0.1:9".parse().unwrap(), Some("eric")).await.unwrap();
            let mut ifo = (*ifo).clone();
            ifo.user_info.as_mut().unwrap().groups =
                ["ops", "ops-readers"].into_iter().map(ArcStr::from).collect();
            if map.allowed("/team/ops", Permissions::WRITE, &ifo) {
                allowed += 1
            }
        }
        assert_eq!(allowed, 0, "times of 200 that the write was allowed");
    }

    /// The table at `/` is made of its rows' columns, as any other is.
    #[test]
    #[ignore = "rv-server-20"]
    fn a_table_at_the_root_has_columns() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/r0/c", "/r1/c", "/t/r0/c", "/t/r1/c"] {
            store.publish(p(path), &pb, false, None)
        }
        let cols = |path: &str| store.columns(&p(path)).len();
        assert_eq!(cols("/t"), 1);
        assert_eq!(cols("/"), 1);
    }

    /// The store against the plainest thing that could do its job.
    #[test]
    #[ignore = "rv-server-05, rv-server-07, rv-server-08, rv-server-09, rv-server-19"]
    fn the_store_agrees_with_a_model() {
        use crate::pack::Z64;
        use rand::{RngExt, SeedableRng, rngs::StdRng};
        use std::collections::BTreeSet;
        let names = ["aa", "aa-b", "bb"];
        let mut paths = vec![];
        for a in names {
            paths.push(p(&format!("/{a}")));
            for b in names {
                paths.push(p(&format!("/{a}/{b}")));
                for c in names {
                    paths.push(p(&format!("/{a}/{b}/{c}")));
                }
            }
        }
        let pubs = [publisher(1), publisher(2), publisher(3)];
        let mut bad: BTreeMap<&str, (usize, String)> = BTreeMap::new();
        let mut note = |what: &'static str, seed: u64, s: String| {
            let e = bad.entry(what).or_insert_with(|| (0, format!("seed {seed}: {s}")));
            e.0 += 1;
        };
        for seed in 0..200u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut store = Store::new(None, BTreeMap::new());
            let mut model: BTreeSet<(Path, bool, usize)> = BTreeSet::new();
            let mut seen: HashMap<Path, (Z64, BTreeSet<(Path, bool, usize)>)> =
                HashMap::new();
            for step in 0..60 {
                let i = rng.random_range(0..pubs.len());
                let path = paths[rng.random_range(0..paths.len())].clone();
                let default = rng.random_bool(0.2);
                match rng.random_range(0..10) {
                    0..5 => {
                        store.publish(path.clone(), &pubs[i], default, None);
                        model.insert((path, default, i));
                    }
                    5..9 => {
                        store.unpublish(&pubs[i], default, path.clone());
                        model.remove(&(path, default, i));
                    }
                    _ => {
                        store.clear(&pubs[i]);
                        model.retain(|(_, _, j)| *j != i);
                    }
                }
                for q in paths.iter().chain([&p("/")]) {
                    let want = model
                        .iter()
                        .flat_map(|(p, _, _)| Path::dirnames(p))
                        .filter(|d| Path::is_immediate_parent(q, d))
                        .map(p)
                        .collect::<BTreeSet<_>>();
                    let have = store.list(q).drain(..).collect::<BTreeSet<_>>();
                    if want != have {
                        note("list", seed, format!("{step} {q} {want:?} {have:?}"))
                    }
                    let base = Path::dirnames(q)
                        .filter(|d| model.iter().any(|(p, def, _)| *def && &**p == *d))
                        .last();
                    let want = model
                        .iter()
                        .filter(
                            |(p, def, _)| {
                                if *def { Some(&**p) == base } else { p == q }
                            },
                        )
                        .map(|(_, _, i)| pubs[*i].id)
                        .collect::<BTreeSet<_>>();
                    let (_, mut r) = store.resolve(&mut HashMap::default(), q);
                    let have = r.drain(..).map(|r| r.id).collect::<BTreeSet<_>>();
                    if want != have {
                        note("resolve", seed, format!("{step} {q} {want:?} {have:?}"))
                    }
                    let mut want = BTreeMap::new();
                    for (p, def, _) in &model {
                        let root = Path::dirname(p).and_then(Path::dirname);
                        if !def && root == Some(&**q) {
                            *want
                                .entry(Path::basename(p).unwrap().to_string())
                                .or_insert(0) += 1
                        }
                    }
                    let have = store
                        .columns(q)
                        .drain(..)
                        .map(|(p, n)| (p.to_string(), *n))
                        .collect::<BTreeMap<_, _>>();
                    if want != have {
                        note("columns", seed, format!("{step} {q} {want:?} {have:?}"))
                    }
                    let nr = store.get_change_nr(q);
                    let under = model
                        .iter()
                        .filter(|(p, _, _)| Path::is_parent(q, p))
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    // ask only now and then, as a client would
                    if rng.random_bool(0.3) {
                        if let Some((was, had)) =
                            seen.insert(q.clone(), (nr, under.clone()))
                            && was == nr
                            && had != under
                        {
                            note(
                                "change nr",
                                seed,
                                format!("{step} {q} {had:?} {under:?}"),
                            )
                        }
                    }
                }
            }
            for i in 0..pubs.len() {
                store.clear(&pubs[i])
            }
            let left = format!("{store:?}");
            if !store.list(&p("/")).is_empty() || left.contains("Publisher {") {
                note("left behind", seed, left)
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
    }
}
