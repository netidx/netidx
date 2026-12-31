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
        CId, CTracker, Clinfos, Ctx, Gate,
        auth::{PMap, Permissions, UserDb, UserInfo},
        config::{self, ReadGate, file as sfile},
        secctx::{SecCtx, SecCtxDataReadGuard},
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
    fn a_path_under_a_child_is_referred_whatever_its_sibling_is_called() {
        let one = Store::new(None, children(&["/app"]));
        assert!(one.check_referral(&p("/app/x")).is_some());
        let two = Store::new(None, children(&["/app", "/app-dev"]));
        assert!(two.check_referral(&p("/app-dev/x")).is_some());
        assert!(two.check_referral(&p("/app/x")).is_some());
    }

    /// The config check has the same blind spot.
    #[test]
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

    /// What a publisher may no longer publish is as good as absent, whether it is a
    /// value or a default, and comes back with the right to publish it.
    #[tokio::test]
    async fn only_what_may_be_published_is_found() {
        let mut store = Store::new(None, BTreeMap::new());
        let (outer, inner, value) = (publisher(1), publisher(2), publisher(3));
        store.publish(p("/a"), &outer, true, Some(1));
        store.publish(p("/a/b"), &inner, true, Some(2));
        store.publish(p("/a/b/x"), &value, false, Some(4));
        store.publish(p("/a/b/x"), &inner, false, Some(4));
        let check = async |denied: &[(&str, &str)], path: &str, found: &[_], flags| {
            let mut entries = vec![("/", "", "swlpd")];
            entries.extend(denied.iter().map(|(path, perms)| (*path, "", *perms)));
            let (pmap, _) = pmap(&entries, "eric").await;
            let mut publishers = HashMap::default();
            let (f, r) = store.resolve_and_sign(
                &mut publishers,
                &SecCtxDataReadGuard::Anonymous,
                &pmap,
                &super::super::auth::ANONYMOUS,
                0,
                Permissions::SUBSCRIBE,
                &p(path),
            );
            let mut ids = r.iter().map(|r| r.id).collect::<Vec<_>>();
            ids.sort();
            let mut found =
                found.iter().map(|p: &&Arc<Publisher>| p.id).collect::<Vec<_>>();
            found.sort();
            assert_eq!((&ids, f), (&found, flags), "{path} with {denied:?}");
            let mut described = publishers.keys().copied().collect::<Vec<_>>();
            described.sort();
            assert_eq!(described, found, "{path} with {denied:?}");
        };
        check(&[], "/a/b/x", &[&inner, &value], 4).await;
        check(&[("/a/b/x", "!p")], "/a/b/x", &[&inner], 2).await;
        check(&[("/a/b", "!d")], "/a/b/x", &[&outer, &inner, &value], 4).await;
        check(&[("/a/b", "!d"), ("/a/b/x", "!p")], "/a/b/x", &[&outer], 1).await;
        check(&[("/a", "!d")], "/a/b/x", &[&inner, &value], 4).await;
        check(&[("/a", "!pd")], "/a/b/x", &[], 0).await;
        check(&[], "/a/b/y", &[&inner], 2).await;
        check(&[("/a/b", "!d")], "/a/b/y", &[&outer], 1).await;
        // it is where the default is that counts
        check(&[("/a/b/y", "!pd")], "/a/b/y", &[&inner], 2).await;
        check(&[], "/a/c", &[&outer], 1).await;
        check(&[("/a", "!d")], "/a/c", &[], 0).await;
        check(&[], "/b", &[], 0).await;
    }

    #[test]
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

    #[test]
    fn a_glob_set_reads_each_name_once() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for i in 0..20_000 {
            store.publish(p(&format!("/a/{i}")), &pb, false, None)
        }
        let time = |globs: &[&str]| {
            let start = std::time::Instant::now();
            assert_eq!(matching(&store, globs).len(), 20_000);
            start.elapsed()
        };
        time(&["/a/**"]);
        let (one, many) = (time(&["/a/**"]), time(&["/a/**"; 64]));
        assert!(many < one * 16, "one glob took {one:?}, 64 copies of it {many:?}");
    }

    #[test]
    fn a_glob_set_with_overlapping_and_sibling_bases_matches_once() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in [
            "/a/x",
            "/a/b/c",
            "/a/b/c/d",
            "/a/b/c/d/e",
            "/a/b/foo",
            "/a/d/bar",
            "/a-b/x",
            "/a-b/c/foo",
            "/a$/x",
            "/a0/x",
            r"/a\/b/x",
            "/b/foo",
            "/b/bar",
        ] {
            store.publish(p(path), &pb, false, None);
        }
        let cases: &[&[&str]] = &[
            &["/a/*", "/a/b/c/*"],
            &["/a/**", "/a/b/*"],
            &["/a/**", "/a-b/**", "/a/b/**"],
            &["/a/*/*/*", "/a-b/*", "/a/b/**"],
            &["/a/**", "/a$/**", "/a/b/c/**"],
            &["/a/**", r"/a\/b/*"],
            &["/a/*", "/a/*/*", "/a/**"],
            &["/a/**", "/a/*/*", "/a/*"],
            &["/a/b", "/a/b/*"],
            &["/**/foo", "/**/bar"],
            &["/**", "/a/**", "/a-b/*", "/b/**"],
            &["/a/b/*", "/a/b/*/*", "/a/d/*"],
        ];
        for published_only in [true, false] {
            for &globs in cases {
                let set = GlobSet::new(
                    published_only,
                    globs.iter().map(|g| Glob::new(ArcStr::from(*g)).unwrap()),
                )
                .unwrap();
                let mut got = store.list_matching(&set).drain(..).collect::<Vec<_>>();
                let mut expected = Vec::new();
                for g in globs {
                    let single = GlobSet::new(
                        published_only,
                        [Glob::new(ArcStr::from(*g)).unwrap()],
                    )
                    .unwrap();
                    expected.extend(store.list_matching(&single).drain(..));
                }
                expected.sort();
                expected.dedup();
                got.sort();
                let mut deduped = got.clone();
                deduped.dedup();
                assert_eq!(
                    got.len(),
                    deduped.len(),
                    "duplicate paths for {globs:?} (published_only={published_only}): {got:?}"
                );
                assert_eq!(
                    got, expected,
                    "mismatch for {globs:?} (published_only={published_only})"
                );
            }
        }
    }

    /// `*` matches zero or more characters, but not the path separator.
    #[test]
    fn a_star_does_not_match_the_separator() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/a/b/x/1", "/a/b/c/x/1"] {
            store.publish(p(path), &pb, false, None)
        }
        assert_eq!(matching(&store, &["/a/*/x/**"]), vec![p("/a/b/x/1")]);
    }

    #[test]
    fn a_glob_lists_names_with_separators_in_them() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        let (host, ad) = (r"/users/root\/srv@R", r"/users/AD\\eric");
        let paths = [host, ad].map(|user| p(&format!("{user}/x")));
        for path in &paths {
            store.publish(path.clone(), &pb, false, None)
        }
        let [host, ad] = [host, ad].map(|user| matching(&store, &[&format!("{user}/*")]));
        assert_eq!((host, ad), (vec![paths[0].clone()], vec![paths[1].clone()]));
        let mut all = paths.to_vec();
        all.sort();
        assert_eq!(matching(&store, &["/users/*/x"]), all);
        assert_eq!(matching(&store, &["/users/*"]), vec![]);
    }

    /// `check_changed` promises that `false` means nothing changed.
    #[test]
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

    fn user_db(timeout: u64, mapper: Mapper) -> UserDb {
        UserDb::new(Duration::from_secs(timeout), Duration::from_secs(1), mapper)
    }

    async fn pmap(entries: &[(&str, &str, &str)], user: &str) -> (PMap, Arc<UserInfo>) {
        let mut file = config::PMap::default();
        for (path, who, perms) in entries {
            file.0
                .entry(ArcStr::from(*path))
                .or_default()
                .insert(ArcStr::from(*who), ArcStr::from(*perms));
        }
        let db = user_db(60, Mapper::DoNotMap);
        let pmap = PMap::from_file(&file, &db, "/", &BTreeMap::new()).unwrap();
        let ifo = db.ifo("127.0.0.1:9".parse().unwrap(), Some(user)).await.unwrap();
        (pmap, ifo)
    }

    fn in_groups(user: &UserInfo, groups: &[&str]) -> UserInfo {
        let mut user = user.clone();
        user.user_info.as_mut().unwrap().groups =
            groups.iter().map(|g| ArcStr::from(*g)).collect();
        user
    }

    /// A deny under a listed path refuses the whole listing, wherever it sorts.
    #[tokio::test]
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
    async fn permissions_of_a_path_in_another_alphabet() {
        let (map, eric) = pmap(&[("/", "eric", "sl")], "eric").await;
        assert!(map.allowed("/x/é", Permissions::LIST, &eric));
        assert!(map.allowed("/é/x", Permissions::LIST, &eric));
    }

    /// `/` first, then every path down to the whole one.
    #[test]
    fn dirnames_of_short_names() {
        let names = |p: &'static str| Path::dirnames(p).collect::<Vec<_>>();
        assert_eq!(names("/ab"), vec!["/", "/ab"]);
        assert_eq!(names("/a/b"), vec!["/", "/a", "/a/b"]);
        assert_eq!(names("/a"), vec!["/", "/a"]);
    }

    /// The same, seen from the permissions.
    #[tokio::test]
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
    async fn a_user_dynamic_entry_at_the_root() {
        let entries = [("/$[user]", "$[user]", "sl"), ("/g-$[group]", "$[group]", "l")];
        let (map, eric) = pmap(&entries, "eric").await;
        let eric = in_groups(&eric, &["ops"]);
        for (path, lists) in [
            ("/eric", true),
            ("/eric/x", true),
            ("/g-ops/x", true),
            ("/", false),
            ("/ops", false),
            ("/x/eric", false),
        ] {
            assert_eq!(map.allowed(path, Permissions::LIST, &eric), lists, "{path}");
        }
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
        let (store, _handles) =
            shard_store::Store::new(None, BTreeMap::new(), secctx.clone(), id);
        Arc::new(Ctx {
            clinfos: Clinfos::new(),
            ctracker: CTracker::new(),
            store,
            secctx,
            cfg: member,
            id,
            mount: Path::from("/"),
            read_gate: Arc::new(Gate::new(ReadGate::No)),
        })
    }

    /// The writer that timed out waits its turn for the lock behind the same
    /// publisher coming back.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_timeout_removes_only_its_own_publisher() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(20), async {
            let ctx = ctx().await;
            let anon = &*super::super::auth::ANONYMOUS;
            let mut hello = ClientHelloWrite {
                write_addr: "127.0.0.1:1".parse()?,
                auth: AuthWrite::Anonymous,
                priority: PublisherPriority::Normal,
            };
            let cid0 = CId::new();
            let (old, _, _stop0) =
                ctx.clinfos.lock().await.insert(&ctx, cid0, anon, &hello).await?;
            // comes back with a new identity
            hello.priority = PublisherPriority::High;
            let cid1 = CId::new();
            let (new, expired, _stop1) =
                ctx.clinfos.lock().await.insert(&ctx, cid1, anon, &hello).await?;
            assert!(expired);
            assert_ne!(old.id, new.id);
            let publish = GPooled::orphan(vec![ToWrite::Publish(p("/a"))]);
            ctx.store
                .handle_batch_write(None, anon.clone(), new.clone(), publish)
                .await?;
            // what client_loop_write does when the ttl runs out
            ctx.clinfos.lock().await.remove(&ctx, cid0, &old, anon).await?;
            let known = ctx.clinfos.lock().await.id(&hello.write_addr);
            assert_eq!(known, Some(new.id), "the server forgot the new publisher");
            // comes back reusing the same identity
            let cid2 = CId::new();
            let (reused, expired, _stop2) =
                ctx.clinfos.lock().await.insert(&ctx, cid2, anon, &hello).await?;
            assert!(!expired);
            assert_eq!(reused.id, new.id);
            ctx.clinfos.lock().await.remove(&ctx, cid1, &new, anon).await?;
            let known = ctx.clinfos.lock().await.id(&hello.write_addr);
            assert_eq!(
                known,
                Some(reused.id),
                "stale connection removed reused publisher"
            );
            Ok(())
        })
        .await?
    }

    /// The old connection times out while the same publisher, coming back, is ahead of
    /// it in the queue for the lock.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_timeout_does_not_remove_a_publisher_that_came_back() -> Result<()> {
        use super::super::client_loop_write;
        use crate::channel::Channel;
        use cross_krb5::ServerCtx;
        use futures::channel::oneshot;
        use tokio::{task, time};

        let member = sfile::MemberServerBuilder::default()
            .addr("127.0.0.1:9".parse()?)
            .bind_addr("127.0.0.1".parse()?)
            .auth(sfile::Auth::Anonymous)
            .build()?;
        let cfg = sfile::ConfigBuilder::default().member_servers(vec![member]).build()?;
        let mut cfg = config::Config::from_file(cfg)?;
        cfg.member_servers[0].writer_ttl = Duration::from_millis(500);
        let member = cfg.member_servers[0].clone();
        let secctx = SecCtx::new(&cfg, &member).await?;
        let id = member.addr;
        let (store, _handles) =
            shard_store::Store::new(None, BTreeMap::new(), secctx.clone(), id);
        let ctx = Arc::new(Ctx {
            clinfos: Clinfos::new(),
            ctracker: CTracker::new(),
            store,
            secctx,
            cfg: member,
            id,
            mount: Path::from("/"),
            read_gate: Arc::new(Gate::new(ReadGate::No)),
        });
        let anon = super::super::auth::ANONYMOUS.clone();
        let hello = ClientHelloWrite {
            write_addr: "127.0.0.1:1".parse()?,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        };
        let old_cid = ctx.ctracker.open().id();
        let (publisher, _, rx_stop) =
            ctx.clinfos.lock().await.insert(&ctx, old_cid, &anon, &hello).await?;
        let (_client, server) = tokio::io::duplex(1024);
        let (_stop, server_stop) = oneshot::channel();
        let old = task::spawn(client_loop_write(
            ctx.clone(),
            old_cid,
            Channel::new::<ServerCtx, _>(None, server),
            server_stop,
            rx_stop,
            anon.clone(),
            publisher.clone(),
        ));
        let held = ctx.clinfos.lock().await;
        let back = task::spawn({
            let (ctx, anon, hello) = (ctx.clone(), anon.clone(), hello.clone());
            async move {
                ctx.clinfos.lock().await.insert(&ctx, CId::new(), &anon, &hello).await
            }
        });
        time::sleep(Duration::from_millis(1200)).await;
        drop(held);
        let (_, expired, _stop1) = back.await??;
        assert!(!expired, "it was told to publish again");
        let _ = time::timeout(Duration::from_secs(5), old).await?;
        let known = ctx.clinfos.lock().await.id(&hello.write_addr);
        assert_eq!(known, Some(publisher.id), "the server forgot the publisher");
        Ok(())
    }

    /// If one group is denied what another is granted, the deny wins.
    #[tokio::test]
    async fn a_dynamic_deny_wins_every_time() {
        let mut allowed = 0;
        for _ in 0..200 {
            let mut file = config::PMap::default();
            let entry = file.0.entry(ArcStr::from("/team/$[group]")).or_default();
            entry.insert(ArcStr::from("$[group]"), ArcStr::from("sw"));
            entry.insert(ArcStr::from("$[group]-readers"), ArcStr::from("!w"));
            let db = user_db(60, Mapper::DoNotMap);
            let map = PMap::from_file(&file, &db, "/", &BTreeMap::new()).unwrap();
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

    /// Whichever kind of entry grants or denies, a deny on the same path wins.
    #[tokio::test]
    async fn a_deny_wins_over_every_grant_beside_it() {
        let entries = [
            ("/team/ops", "ops"),
            ("/team/$[user]", "$[user]"),
            ("/team/$[group]", "$[group]"),
            ("/team/$[group]", "$[group]-readers"),
        ];
        for (i, (deny, denied)) in entries.iter().enumerate() {
            for (j, (grant, granted)) in entries.iter().enumerate() {
                if i != j {
                    let perms = [(*deny, *denied, "!w"), (*grant, *granted, "swl")];
                    let (map, ops) = pmap(&perms, "ops").await;
                    let ops = in_groups(&ops, &["ops", "ops-readers"]);
                    let rights = map.permissions("/team/ops/x", &ops);
                    let left = Permissions::SUBSCRIBE | Permissions::LIST;
                    assert_eq!(rights, left, "{perms:?}");
                }
            }
        }
    }

    /// What stands around the variable is part of the path.
    #[tokio::test]
    async fn a_template_applies_to_the_path_it_is_written_for() {
        let perms = [
            ("/team/$[group]", "$[group]", "s"),
            ("/team/x-$[group]", "$[group]", "l"),
            ("/team/$[group]-x", "AD-$[group]", "w"),
            ("/team/$[group].$[group]", "$[group]", "p"),
            ("/u/x-$[user]", "$[user]", "l"),
            ("/u/$[user]-x", "$[user]", "w"),
        ];
        let (map, eric) = pmap(&perms, "eric").await;
        let eric = in_groups(&eric, &["ops", "AD-dev", "x-hr"]);
        for (path, rights) in [
            ("/team/ops", "s"),
            ("/team/x-ops", "l"),
            ("/team/x-ops/deeper", "l"),
            ("/team/ops-x", ""),
            ("/team/dev-x", "w"),
            ("/team/dev", ""),
            ("/team/x-dev", ""),
            ("/team/x-hr", "s"),
            ("/team/x-x-hr", "l"),
            ("/team/ops.ops", "p"),
            ("/team/ops.dev", ""),
            ("/team/x-", ""),
            ("/team/$[group]-x", ""),
            ("/u/eric", ""),
            ("/u/x-eric", "l"),
            ("/u/eric-x", "w"),
            ("/u/x-ops", ""),
        ] {
            let rights = Permissions::try_from(rights).unwrap();
            assert_eq!(map.permissions(path, &eric), rights, "{path}");
        }
    }

    /// `/team/x-ops` is for the group `ops` by one entry, and for `x-ops` by the other.
    #[tokio::test]
    async fn a_deny_wins_when_two_templates_give_one_path() {
        let perms = [
            ("/team/$[group]", "$[group]", "sl"),
            ("/team/x-$[group]", "$[group]", "!l"),
        ];
        let (map, eric) = pmap(&perms, "eric").await;
        for (groups, rights) in
            [(&["x-ops"][..], "sl"), (&["ops"], ""), (&["ops", "x-ops"], "s")]
        {
            let eric = in_groups(&eric, groups);
            let rights = Permissions::try_from(rights).unwrap();
            assert_eq!(map.permissions("/team/x-ops", &eric), rights, "{groups:?}");
        }
    }

    /// A variable may be anywhere in the path, more than once, and beside the other. Every
    /// `$[group]` is the same group.
    #[tokio::test]
    async fn a_variable_may_be_anywhere_in_a_path() {
        let perms = [
            ("/team/$[group]/$[user]", "$[group]", "swlpd"),
            ("/pair/$[group]/x/$[group]", "$[group]", "l"),
            ("/$[group]/log", "AD-$[group]", "s"),
            ("/$[user]/$[user]-$[group]", "$[group]", "w"),
            ("/$[user]/in", "$[user]", "w"),
            ("/team/$[group]/$[user]/ro", "$[group]", "!wpd"),
        ];
        let (map, eric) = pmap(&perms, "eric").await;
        let eric = in_groups(&eric, &["ops", "AD-dev"]);
        for (path, rights) in [
            ("/", ""),
            ("/team/ops", ""),
            ("/team/ops/eric", "swlpd"),
            ("/team/ops/eric/x/y", "swlpd"),
            ("/team/ops/eric/ro", "sl"),
            ("/team/ops/eric/ro/x", "sl"),
            ("/team/AD-dev/eric", "swlpd"),
            ("/team/dev/eric", ""),
            ("/team/ops/bob", ""),
            ("/team/eric/ops", ""),
            ("/team/x/ops/eric", ""),
            ("/pair/ops/x/ops", "l"),
            ("/pair/ops/x/AD-dev", ""),
            ("/pair/ops/x", ""),
            ("/dev/log", "s"),
            ("/ops/log", ""),
            ("/eric/eric-ops", "w"),
            ("/eric/in/x", "w"),
            ("/eric", ""),
            ("/ops/in", ""),
        ] {
            let rights = Permissions::try_from(rights).unwrap();
            assert_eq!(map.permissions(path, &eric), rights, "{path}");
        }
    }

    /// A name is one part of the path, whatever is in it.
    #[tokio::test]
    async fn a_name_is_escaped_in_a_path() {
        let perms = [
            ("/u/$[user]", "$[user]", "swl"),
            ("/u/$[user]/ro", "$[user]", "!w"),
            ("/team/$[group]/x", "$[group]", "l"),
            ("/short/$[group]", r"AD\$[group]", "l"),
        ];
        for name in ["root/server@R", r"AD\eric", r"\", "/", "a//b", r"a\/b", "x/"] {
            let (map, user) = pmap(&perms, name).await;
            let user = in_groups(&user, &[name]);
            let part = Path::escape(name);
            for (path, rights) in [
                (format!("/u/{part}"), "swl"),
                (format!("/u/{part}/x"), "swl"),
                (format!("/u/{part}/ro"), "sl"),
                (format!("/u/{name}"), ""),
                (format!("/team/{part}/x"), "l"),
                (format!("/team/{part}"), ""),
                (String::from("/u"), ""),
                (String::from("/short/eric"), if name == r"AD\eric" { "l" } else { "" }),
            ] {
                let rights = Permissions::try_from(rights).unwrap();
                assert_eq!(map.permissions(&path, &user), rights, "{name}: {path}");
            }
        }
    }

    /// `/$[group]` is not an entry for `/` for whoever is in a group with no name.
    #[tokio::test]
    async fn an_empty_name_gives_no_path() {
        let perms = [
            ("/$[group]", "$[group]", "swlpd"),
            ("/$[user]", "$[user]", "swlpd"),
            ("/team/x-$[group]", "$[group]", "swlpd"),
            ("/team/$[group]/x", "AD-$[group]", "swlpd"),
            ("/u/x-$[user]", "$[user]", "swlpd"),
        ];
        let (map, eric) = pmap(&perms, "eric").await;
        let mut nobody = in_groups(&eric, &["", "AD-"]);
        nobody.user_info.as_mut().unwrap().name = "".into();
        nobody.user_info.as_mut().unwrap().primary_group = "".into();
        for path in ["/", "/a", "/team", "/team/x-", "/team/x", "/u/x-"] {
            assert_eq!(map.permissions(path, &nobody), Permissions::empty(), "{path}");
        }
        assert!(map.allowed("/eric", Permissions::all() & !Permissions::DENY, &eric));
    }

    #[tokio::test]
    async fn a_template_that_can_not_work_is_refused() {
        let db = user_db(60, Mapper::DoNotMap);
        for (path, who) in [
            ("/u/$[user]", "eric"),
            ("/u/$[user]", "x-$[user]"),
            ("/u/$[user]", "$[group]"),
            ("/u/$[user]", ""),
            ("/team/$[group]", "ops"),
            ("/team/$[group]", "$[user]"),
            ("/team/$[group]/$[user]", "$[user]"),
            ("/team/$[group]/$[user]", "$[group]-$[user]"),
            (r"/team/x\$[group]", "$[group]"),
            (r"/team/$[group]/x\\\$[user]", "$[group]"),
            (r"/u/\$[user]", "$[user]"),
        ] {
            let mut file = config::PMap::default();
            let entry = file.0.entry(ArcStr::from(path)).or_default();
            entry.insert(ArcStr::from(who), "l".into());
            assert!(
                PMap::from_file(&file, &db, "/", &BTreeMap::new()).is_err(),
                "{path} for {who}"
            );
        }
    }

    #[tokio::test]
    async fn a_group_template_may_name_the_group_twice() {
        let perms = [("/team/$[group]", "x-$[group].$[group]-y", "l")];
        let (map, eric) = pmap(&perms, "eric").await;
        let lists = |name: &str, group: &str| {
            let eric = in_groups(&eric, &[group]);
            map.allowed(name, Permissions::LIST, &eric)
        };
        assert!(lists("/team/ab", "x-ab.ab-y"));
        assert!(lists("/team/é", "x-é.é-y"));
        for group in ["x-ab.ac-y", "x-ab.abc-y", "ab", "x-.-y", "x-é.e-y", "x-y", ""] {
            assert!(!lists("/team/ab", group), "{group}");
        }
    }

    #[tokio::test]
    async fn a_group_entry_applies_to_the_primary_group() {
        let perms = [
            ("/team", "eric", "sl"),
            ("/team/$[group]", "$[group]", "!l"),
            ("/play/$[group]", "$[group]", "l"),
        ];
        let (map, eric) = pmap(&perms, "eric").await;
        let mut eric = in_groups(&eric, &["dev"]);
        eric.user_info.as_mut().unwrap().primary_group = "ops".into();
        let lists = |path: &str| map.allowed(path, Permissions::LIST, &eric);
        assert!(lists("/team/other") && !lists("/team/dev") && !lists("/team/ops"));
        assert!(!lists("/play/other") && lists("/play/dev") && lists("/play/ops"));
        let eric = &mut in_groups(&eric, &[]);
        let rows = |user: &UserInfo| {
            map.allowed_in_scope("/team", &Scope::Finite(2), Permissions::LIST, user)
        };
        assert!(!rows(eric));
        eric.user_info.as_mut().unwrap().primary_group = "".into();
        assert!(rows(eric));
    }

    /// A variable that isn't in the path need not have a name.
    #[tokio::test]
    async fn a_user_with_no_name_has_groups() {
        let entries =
            [("/team/$[group]", "$[group]", "l"), ("/u/$[user]", "$[user]", "l")];
        let (map, user) = pmap(&entries, "").await;
        let user = in_groups(&user, &["ops"]);
        assert_eq!(map.permissions("/team/ops", &user), Permissions::LIST);
        for path in ["/team", "/u", "/u/x"] {
            assert_eq!(map.permissions(path, &user), Permissions::empty(), "{path}");
        }
    }

    /// The escaped `\` before a variable stays one, whatever the name starts with.
    #[tokio::test]
    async fn a_variable_may_follow_an_escaped_backslash() {
        for (name, path) in [("eric", r"/u/AD\\eric"), ("/eric", r"/u/AD\\\/eric")] {
            let (map, user) = pmap(&[(r"/u/AD\\$[user]", "$[user]", "l")], name).await;
            assert_eq!(map.permissions(path, &user), Permissions::LIST, "{path}");
        }
    }

    /// A template is the entries that its names give when they replace the variables, and a
    /// glob is answered only if every path in its scope may be listed.
    #[tokio::test]
    async fn templates_are_the_entries_they_stand_for() {
        use rand::{RngExt, SeedableRng, rngs::StdRng};
        const USERS: [&str; 3] = ["ops", "a/b", r"AD\é"];
        const GROUPS: [&str; 7] = ["ops", "ops-b", "éé", "a/b", "", r"AD\ops", "opsops"];
        const FIXED: [&str; 5] = ["ops", "ops-b", r"a\/b", "é", "x"];
        const BY_USER: [&str; 2] = ["$[user]", "$[user]-b"];
        const BY_GROUP: [&str; 4] =
            ["$[group]", "$[group]-b", "$[group]$[group]", "$[user]-$[group]"];
        const ENTITIES: [&str; 4] =
            ["$[group]", "$[group]-b", "$[group]$[group]", r"AD\$[group]"];
        const PERMS: [&str; 6] = ["l", "sl", "swlpd", "!l", "!swl", "!s"];
        let (mut yes, mut no, mut both) = (0, 0, 0);
        for seed in 0..8000u64 {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut pick = |n: usize| rng.random_range(0..n);
            let name = USERS[pick(3)];
            let groups = [GROUPS[pick(7)], GROUPS[pick(7)]];
            let mut perms = vec![(String::from("/"), name, "l")];
            for _ in 0..pick(6) {
                let mut path = String::new();
                for _ in 0..1 + pick(3) {
                    path.push('/');
                    path.push_str(match pick(4) {
                        0 => BY_USER[pick(2)],
                        1 => BY_GROUP[pick(4)],
                        _ => FIXED[pick(5)],
                    })
                }
                let who = if path.contains("$[group]") {
                    ENTITIES[pick(4)]
                } else if path.contains("$[user]") {
                    "$[user]"
                } else {
                    name
                };
                if !perms.iter().any(|(p, w, _)| *p == path && *w == who) {
                    perms.push((path, who, PERMS[pick(6)]))
                }
            }
            let mut entries: Vec<(Path, Permissions)> = vec![];
            for (path, who, rights) in &perms {
                let rights = Permissions::try_from(*rights).unwrap();
                let path = path.replace("$[user]", &Path::escape(name));
                if !path.contains("$[group]") {
                    entries.push((Path::from(path), rights));
                    continue;
                }
                // DoNotMap makes the user's name their primary group
                for group in groups.iter().chain([&name]) {
                    let ends =
                        || (0..=group.len()).filter(|i| group.is_char_boundary(*i));
                    let names = ends().flat_map(|i| ends().map(move |j| (i, j)));
                    let names = names.filter(|(i, j)| i < j).map(|(i, j)| &group[i..j]);
                    if let Some(n) =
                        names.into_iter().find(|n| who.replace("$[group]", n) == **group)
                    {
                        let path = path.replace("$[group]", &Path::escape(n));
                        entries.push((Path::from(path), rights))
                    }
                }
            }
            let rights = |path: &str| {
                Path::dirnames(path).fold(Permissions::empty(), |rights, at| {
                    let of = |deny: bool| {
                        entries
                            .iter()
                            .filter(|(p, r)| {
                                &**p == at && r.contains(Permissions::DENY) == deny
                            })
                            .fold(Permissions::empty(), |all, (_, r)| all | *r)
                    };
                    (rights | of(false)) & !of(true)
                })
            };
            let mut paths = vec![Path::from("/x/x/x/x")];
            for (path, _) in &entries {
                paths.extend(Path::dirnames(path).map(Path::from_str));
                paths.push(path.append("x"))
            }
            paths.sort();
            paths.dedup();
            let paths = paths.iter().map(|p| (p, rights(p))).collect::<Vec<_>>();
            let file = perms.iter().map(|(p, w, r)| (p.as_str(), *w, *r));
            let (map, user) = pmap(&file.collect::<Vec<_>>(), name).await;
            let user = in_groups(&user, &groups);
            for (path, rights) in &paths {
                let got = map.permissions(path, &user);
                assert_eq!(
                    got, *rights,
                    "seed {seed}: {name} {groups:?} {path} {perms:?}"
                );
            }
            for (base, _) in &paths {
                let n = Path::levels(*base);
                for scope in [Scope::Subtree, Scope::Finite(n + 1), Scope::Finite(n + 2)]
                {
                    let every = paths
                        .iter()
                        .filter(|(p, _)| Path::is_parent(*base, *p))
                        .filter(|(p, _)| scope.contains(Path::levels(*p)))
                        .all(|(_, rights)| rights.contains(Permissions::LIST));
                    let got =
                        map.allowed_in_scope(base, &scope, Permissions::LIST, &user);
                    assert_eq!(
                        got, every,
                        "seed {seed}: {name} {groups:?} {base} {scope:?} {perms:?}"
                    );
                    if every { yes += 1 } else { no += 1 }
                }
            }
            let mixed = |p: &str| p.contains("$[group]") && p.contains("$[user]");
            both += perms.iter().filter(|(p, _, _)| mixed(p)).count()
        }
        assert!(
            yes > 1000 && no > 1000 && both > 1000,
            "{yes} allowed, {no} refused, {both} templates with both"
        );
    }

    /// The table at `/` is made of its rows' columns, as any other is.
    #[test]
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
                        let root =
                            Path::dirname(p).map(|r| Path::dirname(r).unwrap_or("/"));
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

    #[test]
    fn the_root_glob_lists_every_name() {
        let mut store = Store::new(None, BTreeMap::new());
        let pb = publisher(1);
        for path in ["/$x", "/-x", "/.x", "/x"] {
            store.publish(p(path), &pb, false, None);
        }
        assert_eq!(
            matching(&store, &["/*"]),
            vec![p("/$x"), p("/-x"), p("/.x"), p("/x")]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_connection_that_panics_gives_its_slot_back() {
        let tracker = CTracker::new();
        let guard = tracker.open();
        assert_eq!(tracker.num_open(), 1);
        let res = tokio::task::spawn(async move {
            let _guard = guard;
            panic!("simulated connection panic");
        })
        .await;
        assert!(res.unwrap_err().is_panic());
        assert_eq!(tracker.num_open(), 0);
    }

    async fn anon_server_cfg(
        port: u16,
        parent: Option<sfile::Referral>,
        read_gated: ReadGate,
        writer_ttl: u64,
    ) -> sfile::Config {
        let member = sfile::MemberServerBuilder::default()
            .addr(SocketAddr::from(([127, 0, 0, 1], port)))
            .bind_addr("127.0.0.1".parse().unwrap())
            .auth(sfile::Auth::Anonymous)
            .read_gated(read_gated)
            .writer_ttl(writer_ttl)
            .build()
            .unwrap();
        let mut b = sfile::ConfigBuilder::default();
        b.member_servers(vec![member]);
        if let Some(parent) = parent {
            b.parent(parent);
        }
        b.build().unwrap()
    }

    async fn raw_connect_read(server: SocketAddr) -> Result<crate::channel::Channel> {
        use crate::{
            channel::{self, Channel},
            protocol::resolver::{AuthRead, ClientHello},
        };
        use cross_krb5::ClientCtx;
        let mut con = tokio::net::TcpStream::connect(server).await?;
        channel::write_raw(&mut con, &3u64).await?;
        assert_eq!(channel::read_raw::<u64, _, 1024>(&mut con).await?, 3);
        channel::write_raw(&mut con, &ClientHello::ReadOnly(AuthRead::Anonymous)).await?;
        channel::read_raw::<AuthRead, _, 1024>(&mut con).await?;
        Ok(Channel::new::<ClientCtx, _>(None, con))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_shut_gate_disconnects_an_idle_reader() -> Result<()> {
        use super::super::Server;
        use crate::{
            protocol::resolver::{FromRead, ToRead},
            testing::free_port,
        };
        use tokio::time;
        for gate in [
            ReadGate::Yes,
            ReadGate::Until(chrono::Utc::now() + chrono::Duration::seconds(60)),
        ] {
            let port = free_port();
            let open = anon_server_cfg(port, None, ReadGate::No, 120).await;
            let server = Server::new(config::Config::from_file(open)?, false, 0).await?;
            let mut con = raw_connect_read(*server.local_addr()).await?;
            con.send_one(&ToRead::List(p("/"))).await?;
            con.receive::<FromRead>().await?;
            let shut = anon_server_cfg(port, None, gate, 120).await;
            server.reload(&shut).await?;
            assert!(!server.reads_allowed());
            let r = time::timeout(Duration::from_secs(2), con.receive::<FromRead>())
                .await
                .expect("idle reader was not disconnected promptly when gate shut");
            assert!(r.is_err(), "expected disconnect on idle reader, got {r:?}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delay_reads_waits_for_one_writer_ttl() -> Result<()> {
        use super::super::Server;
        use crate::{
            protocol::resolver::{FromRead, ToRead},
            testing::free_port,
        };
        use tokio::time;
        let port = free_port();
        let cfg = anon_server_cfg(port, None, ReadGate::No, 1).await;
        let server = Server::new(config::Config::from_file(cfg)?, true, 0).await?;
        assert!(!server.reads_allowed());
        assert!(raw_connect_read(*server.local_addr()).await.is_err());
        time::sleep(Duration::from_millis(1200)).await;
        assert!(server.reads_allowed());
        let mut con = raw_connect_read(*server.local_addr()).await?;
        con.send_one(&ToRead::List(p("/"))).await?;
        con.receive::<FromRead>().await?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delay_reads_survives_referral_reload_and_opens_on_explicit_open()
    -> Result<()> {
        use super::super::Server;
        use crate::{
            protocol::resolver::{FromRead, ToRead},
            testing::free_port,
        };
        let mk_parent = |port: u16| sfile::Referral {
            path: ArcStr::from("/eu"),
            ttl: None,
            addrs: vec![(
                SocketAddr::from(([127, 0, 0, 1], port)),
                sfile::RefAuth::Anonymous,
            )],
        };
        let port = free_port();
        let initial =
            anon_server_cfg(port, Some(mk_parent(11111)), ReadGate::No, 60).await;
        let server = Server::new(config::Config::from_file(initial)?, true, 0).await?;
        assert!(!server.reads_allowed());
        assert!(raw_connect_read(*server.local_addr()).await.is_err());

        // An unrelated referral update must not clear the active startup delay.
        let ref_edit =
            anon_server_cfg(port, Some(mk_parent(22222)), ReadGate::No, 60).await;
        server.reload(&ref_edit).await?;
        assert!(!server.reads_allowed());
        assert!(raw_connect_read(*server.local_addr()).await.is_err());

        // An explicit gate-only re-save with ReadGate::No opens reads early.
        server.reload(&ref_edit).await?;
        assert!(server.reads_allowed());
        let mut con = raw_connect_read(*server.local_addr()).await?;
        con.send_one(&ToRead::List(p("/eu"))).await?;
        con.receive::<FromRead>().await?;

        // A stricter configured gate wins over a shorter delay_reads window.
        let port2 = free_port();
        let long_gate =
            ReadGate::Until(chrono::Utc::now() + chrono::Duration::seconds(60));
        let cfg2 = anon_server_cfg(port2, None, long_gate, 1).await;
        let server2 = Server::new(config::Config::from_file(cfg2)?, true, 0).await?;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        assert!(!server2.reads_allowed());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_changed_parent_path_is_reported_and_ignored() -> Result<()> {
        use super::super::Server;
        use crate::{
            protocol::resolver::{FromRead, ToRead},
            testing::free_port,
        };
        let mk_parent = |path: &str, port: u16| sfile::Referral {
            path: ArcStr::from(path),
            ttl: None,
            addrs: vec![(
                SocketAddr::from(([127, 0, 0, 1], port)),
                sfile::RefAuth::Anonymous,
            )],
        };
        let port = free_port();
        let cfg =
            anon_server_cfg(port, Some(mk_parent("/eu", 11111)), ReadGate::No, 120).await;
        let server = Server::new(config::Config::from_file(cfg)?, false, 0).await?;
        let mut con = raw_connect_read(*server.local_addr()).await?;

        // Same parent path with new address applies live.
        let same_path =
            anon_server_cfg(port, Some(mk_parent("/eu", 22222)), ReadGate::No, 120).await;
        let na = server.reload(&same_path).await?;
        assert!(na.is_empty(), "{na:?}");
        con.send_one(&ToRead::Resolve(p("/other/x"))).await?;
        match con.receive::<FromRead>().await? {
            FromRead::Referral(r) => {
                assert_eq!(r.addrs[0].0, SocketAddr::from(([127, 0, 0, 1], 22222)));
            }
            other => panic!("expected referral, got {other:?}"),
        }

        // Changed parent path is reported and not applied to the store.
        let moved =
            anon_server_cfg(port, Some(mk_parent("/us", 33333)), ReadGate::No, 120).await;
        let na = server.reload(&moved).await?;
        assert!(na.parent_changed);
        assert!(!na.is_empty());
        con.send_one(&ToRead::Resolve(p("/eu/x"))).await?;
        assert!(matches!(con.receive::<FromRead>().await?, FromRead::Resolved(_)));
        con.send_one(&ToRead::Resolve(p("/us/x"))).await?;
        match con.receive::<FromRead>().await? {
            FromRead::Referral(r) => {
                assert_eq!(r.addrs[0].0, SocketAddr::from(([127, 0, 0, 1], 22222)));
            }
            other => panic!("expected old parent referral, got {other:?}"),
        }

        // Removed parent is reported and old parent stays in the store.
        let removed = anon_server_cfg(port, None, ReadGate::No, 120).await;
        let na = server.reload(&removed).await?;
        assert!(na.parent_changed);
        con.send_one(&ToRead::Resolve(p("/us/x"))).await?;
        match con.receive::<FromRead>().await? {
            FromRead::Referral(r) => {
                assert_eq!(r.addrs[0].0, SocketAddr::from(([127, 0, 0, 1], 22222)));
            }
            other => panic!("expected old parent referral, got {other:?}"),
        }

        // Added parent on a root server is reported and ignored.
        let root_port = free_port();
        let root_cfg = anon_server_cfg(root_port, None, ReadGate::No, 120).await;
        let root_server =
            Server::new(config::Config::from_file(root_cfg)?, false, 0).await?;
        let with_parent =
            anon_server_cfg(root_port, Some(mk_parent("/eu", 44444)), ReadGate::No, 120)
                .await;
        let na = root_server.reload(&with_parent).await?;
        assert!(na.parent_changed);
        let mut rcon = raw_connect_read(*root_server.local_addr()).await?;
        rcon.send_one(&ToRead::Resolve(p("/other/x"))).await?;
        assert!(matches!(rcon.receive::<FromRead>().await?, FromRead::Resolved(_)));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn check_changed_hears_of_a_resolver_restart() -> Result<()> {
        use super::super::Server;
        use crate::{
            config::{Config as ClientConfig, DefaultAuthMech, file as cfile},
            resolver_client::{ChangeTracker, DesiredAuth, ResolverRead, ResolverWrite},
            testing::free_port,
        };
        use tokio::time;
        let port = free_port();
        let server_addr = SocketAddr::from(([127, 0, 0, 1], port));
        let cfg_file = anon_server_cfg(port, None, ReadGate::No, 120).await;
        let server =
            Server::new(config::Config::from_file(cfg_file.clone())?, false, 0).await?;
        let client_cfg = ClientConfig::from_file(
            cfile::ConfigBuilder::default()
                .addrs(vec![(server_addr, cfile::Auth::Anonymous)])
                .default_auth(DefaultAuthMech::Anonymous)
                .build()?,
        )?;
        let r = ResolverRead::new(client_cfg.clone(), DesiredAuth::Anonymous);
        let w = ResolverWrite::new(
            client_cfg.clone(),
            DesiredAuth::Anonymous,
            SocketAddr::from(([127, 0, 0, 1], 1)),
            PublisherPriority::Normal,
        )?;
        w.publish([p("/t/a")]).await?;
        let mut tracker = ChangeTracker::new(p("/t"));
        assert!(r.check_changed(&mut tracker).await?);
        assert!(!r.check_changed(&mut tracker).await?);
        drop(w);
        drop(server);
        let _server2 = loop {
            match Server::new(config::Config::from_file(cfg_file.clone())?, false, 0)
                .await
            {
                Ok(s) => break s,
                Err(_) => time::sleep(Duration::from_millis(20)).await,
            }
        };
        let w2 = ResolverWrite::new(
            client_cfg,
            DesiredAuth::Anonymous,
            SocketAddr::from(([127, 0, 0, 1], 2)),
            PublisherPriority::Normal,
        )?;
        w2.publish([p("/t/a")]).await?;
        assert!(
            r.check_changed(&mut tracker).await?,
            "check_changed missed a resolver restart with identical paths"
        );
        assert!(!r.check_changed(&mut tracker).await?);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn reads_survive_a_permissions_reload() -> Result<()> {
        use crate::{
            channel::Channel,
            protocol::resolver::{FromRead, ToRead},
        };
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::future::join_all;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::{
            net::{TcpListener, TcpStream},
            task, time,
        };

        let mk_perms = |allow: bool| {
            let mut pm = config::PMap::default();
            if allow {
                pm.0.entry(arcstr::literal!("/"))
                    .or_default()
                    .insert(arcstr::literal!(""), arcstr::literal!("swlpd"));
            }
            pm
        };
        let db = user_db(60, Mapper::DoNotMap);
        let secctx = SecCtx::test_with_users(db, &mk_perms(true))?;
        let id = SocketAddr::from(([127, 0, 0, 1], 9));
        let (store, _handles) =
            shard_store::Store::new(None, BTreeMap::new(), secctx.clone(), id);
        let anon = super::super::auth::ANONYMOUS.clone();
        let pb = publisher(1);
        store
            .handle_batch_write(
                None,
                anon.clone(),
                pb,
                GPooled::orphan(vec![ToWrite::Publish(p("/a/b"))]),
            )
            .await?;

        let done = Arc::new(AtomicBool::new(false));
        let mut readers = Vec::new();
        for _ in 0..8 {
            let store = store.clone();
            let anon = anon.clone();
            let done = done.clone();
            readers.push(task::spawn(async move {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let addr = listener.local_addr()?;
                let (c, s) =
                    tokio::try_join!(TcpStream::connect(addr), listener.accept())?;
                let mut client = Channel::new::<ClientCtx, _>(None, c);
                let mut server = Channel::new::<ServerCtx, _>(None, s.0);
                while !done.load(Ordering::Relaxed) {
                    store
                        .handle_batch_read(
                            &mut server,
                            anon.clone(),
                            Duration::from_secs(10),
                            [ToRead::List(p("/")), ToRead::Table(p("/"))].into_iter(),
                        )
                        .await?;
                    let r0 = client.receive::<FromRead>().await?;
                    let r1 = client.receive::<FromRead>().await?;
                    assert!(matches!(r0, FromRead::List(_) | FromRead::Denied));
                    assert!(matches!(r1, FromRead::Table(_) | FromRead::Denied));
                }
                Ok::<(), anyhow::Error>(())
            }));
        }
        let allow_pm = mk_perms(true);
        let deny_pm = mk_perms(false);
        for i in 0..200 {
            secctx.reload_pmap(if i % 2 == 0 { &deny_pm } else { &allow_pm }).await?;
            time::sleep(Duration::from_millis(1)).await;
        }
        done.store(true, Ordering::Relaxed);
        for r in join_all(readers).await {
            r??;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_connection_lost_during_clear_is_still_cleaned_up() -> Result<()> {
        use super::super::client_loop_write;
        use crate::{
            channel::Channel,
            protocol::resolver::{FromRead, ToRead},
        };
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use tokio::{io, task, time};

        let ctx = test_ctx_with(
            BTreeMap::new(),
            Duration::from_secs(60),
            Duration::from_millis(400),
        )
        .await?;
        let anon = super::super::auth::ANONYMOUS.clone();
        let hello = ClientHelloWrite {
            write_addr: "127.0.0.1:42".parse()?,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        };
        let guard = ctx.ctracker.open();
        let (pub_entry, _, rx_stop) =
            ctx.clinfos.lock().await.insert(&ctx, guard.id(), &anon, &hello).await?;
        let (c_io, s_io) = io::duplex(64 * 1024);
        let mut client = Channel::new::<ClientCtx, _>(None, c_io);
        let server = Channel::new::<ServerCtx, _>(None, s_io);
        let (_stop_tx, stop_rx) = oneshot::channel();
        let loop_task = task::spawn({
            let ctx = ctx.clone();
            let pub_entry = pub_entry.clone();
            let anon = anon.clone();
            async move {
                let r = client_loop_write(
                    ctx,
                    guard.id(),
                    server,
                    stop_rx,
                    rx_stop,
                    anon,
                    pub_entry,
                )
                .await;
                drop(guard);
                r
            }
        });
        for i in 0..1_000 {
            client.queue_send(&ToWrite::Publish(p(&format!("/p/{i}"))))?;
        }
        client.flush().await?;
        for _ in 0..1_000 {
            client.receive::<crate::protocol::resolver::FromWrite>().await?;
        }
        // Multiple Clears in one batch followed by a sentinel Publish, then
        // drop the peer so the first Clear's flush fails the background flush
        // task and a subsequent Clear's flush returns Err inside the Clear loop
        // before the sentinel Publish can run.
        for _ in 0..32 {
            client.queue_send(&ToWrite::Clear)?;
        }
        client.queue_send(&ToWrite::Publish(p("/sentinel")))?;
        client.flush().await?;
        drop(client);
        time::timeout(Duration::from_secs(2), async {
            while ctx.ctracker.num_open() > 0 {
                time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("connection did not close after Clear flush error");
        let (rc_io, rs_io) = io::duplex(4 * 1024);
        let mut rclient = Channel::new::<ClientCtx, _>(None, rc_io);
        let mut rserver = Channel::new::<ServerCtx, _>(None, rs_io);
        ctx.store
            .handle_batch_read(
                &mut rserver,
                anon.clone(),
                Duration::from_secs(5),
                [ToRead::List(p("/"))].into_iter(),
            )
            .await?;
        match rclient.receive::<FromRead>().await? {
            FromRead::List(l) => assert!(
                !l.contains(&p("/sentinel")),
                "Clear loop did not abort on flush error before trailing Publish: {l:?}"
            ),
            other => panic!("expected List, got {other:?}"),
        }
        let loop_res = time::timeout(Duration::from_secs(5), loop_task).await??;
        let err = loop_res.unwrap_err();
        assert!(
            format!("{err:#}").contains("write client timed out"),
            "expected write loop to survive Clear flush error and time out cleanly, got: {err:#}"
        );
        assert!(
            ctx.clinfos.lock().await.id(&hello.write_addr).is_none(),
            "publisher remained in clinfos after connection lost during Clear"
        );
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_rejected_batch_does_not_reset_writer_ttl() -> Result<()> {
        use super::super::client_loop_write;
        use crate::channel::Channel;
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use parking_lot::Mutex;
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::{TcpListener, TcpStream, UnixListener},
            task, time,
        };

        let dir = tempfile::tempdir()?;
        let sock_path = dir.path().join("sock");
        let ulistener = UnixListener::bind(&sock_path)?;
        let broken = Arc::new(Mutex::new(false));
        let id_task = task::spawn({
            let broken = broken.clone();
            async move {
                while let Ok((con, _)) = ulistener.accept().await {
                    let broken = broken.clone();
                    task::spawn(async move {
                        let mut con = BufReader::new(con);
                        let mut user = String::new();
                        if con.read_line(&mut user).await.is_err() {
                            return;
                        }
                        if !*broken.lock() {
                            let r = "uid=1(alice) gid=2(all) groups=3(staff)";
                            let _ = con.write_all(r.as_bytes()).await;
                        }
                    });
                }
            }
        });
        let db = UserDb::new(
            Duration::ZERO,
            Duration::from_secs(1),
            Mapper::Socket(ArcStr::from(sock_path.to_str().unwrap())),
        );
        let id: SocketAddr = "127.0.0.1:9".parse()?;
        let uifo = db.ifo(id, Some("alice")).await?;
        let secctx = SecCtx::test_with_users(db, &config::PMap::default())?;

        let member = sfile::MemberServerBuilder::default()
            .addr(id)
            .bind_addr("127.0.0.1".parse().unwrap())
            .auth(sfile::Auth::Anonymous)
            .build()
            .unwrap();
        let cfg =
            sfile::ConfigBuilder::default().member_servers(vec![member]).build().unwrap();
        let mut cfg = config::Config::from_file(cfg)?;
        let ttl = Duration::from_millis(500);
        cfg.member_servers[0].writer_ttl = ttl;
        let member = cfg.member_servers[0].clone();
        let (store, _handles) =
            shard_store::Store::new(None, BTreeMap::new(), secctx.clone(), id);
        let ctx = Arc::new(Ctx {
            clinfos: Clinfos::new(),
            ctracker: CTracker::new(),
            store,
            secctx,
            cfg: member,
            id,
            mount: Path::from("/"),
            read_gate: Arc::new(Gate::new(ReadGate::No)),
        });
        let hello = ClientHelloWrite {
            write_addr: "127.0.0.1:43".parse()?,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        };
        let guard = ctx.ctracker.open();
        let (pub_entry, _, rx_stop) =
            ctx.clinfos.lock().await.insert(&ctx, guard.id(), &uifo, &hello).await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (c_stream, (s_stream, _)) =
            tokio::try_join!(TcpStream::connect(addr), listener.accept())?;
        let mut client = Channel::new::<ClientCtx, _>(None, c_stream);
        let server = Channel::new::<ServerCtx, _>(None, s_stream);
        let (_stop_tx, stop_rx) = oneshot::channel();
        // Align to a grid boundary so we know the exact tick 1 and tick 2 times.
        timer_grid::sleep(ttl).await;
        let first_tick = time::Instant::from_std(timer_grid::next(
            ttl,
            std::time::Instant::now() + ttl,
        ));
        let loop_task = task::spawn({
            let ctx = ctx.clone();
            let pub_entry = pub_entry.clone();
            let uifo = uifo.clone();
            async move {
                let r = client_loop_write(
                    ctx,
                    guard.id(),
                    server,
                    stop_rx,
                    rx_stop,
                    uifo,
                    pub_entry,
                )
                .await;
                drop(guard);
                r
            }
        });
        // Break authorization and send a heartbeat well before tick 1. Wait for
        // the server to disconnect us so we know the rejected arm actually ran.
        *broken.lock() = true;
        client.send_one(&ToWrite::Heartbeat).await?;
        assert!(
            time::timeout(
                Duration::from_millis(400),
                client.receive::<crate::protocol::resolver::FromWrite>(),
            )
            .await?
            .is_err()
        );
        // Because SecCtx::current failed, `act` must remain false so tick 1
        // removes the publisher (before tick 1 + ttl/2) rather than tick 2.
        let _ = time::timeout_at(first_tick + ttl / 2, loop_task)
            .await
            .expect("rejected heartbeat extended writer_ttl past the first tick")?;
        assert!(ctx.clinfos.lock().await.id(&hello.write_addr).is_none());
        id_task.abort();
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn handle_clear_returns_err_when_shard_dies() -> Result<()> {
        use tokio::time;
        let ctx = ctx().await;
        let anon = &*super::super::auth::ANONYMOUS;
        let hello = ClientHelloWrite {
            write_addr: "127.0.0.1:44".parse()?,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        };
        let cid = CId::new();
        let (pb, _, _stop) =
            ctx.clinfos.lock().await.insert(&ctx, cid, anon, &hello).await?;
        ctx.store.kill_shard_for_test(0);
        time::sleep(Duration::from_millis(50)).await;
        let res = ctx.clinfos.lock().await.remove(&ctx, cid, &pb, anon).await;
        assert!(res.is_err(), "expected Err from dead shard, got {res:?}");
        // Clinfos must not stay stuck in CleaningUp after handle_clear errors.
        assert!(ctx.clinfos.lock().await.id(&hello.write_addr).is_none());
        let inserted = time::timeout(
            Duration::from_secs(1),
            ctx.clinfos.lock().await.insert(&ctx, CId::new(), anon, &hello),
        )
        .await
        .expect("insert deadlocked on stuck CleaningUp entry")?;
        assert_eq!(ctx.clinfos.lock().await.id(&hello.write_addr), Some(inserted.0.id));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_dead_shard_shuts_down_the_server() -> Result<()> {
        use super::super::Server;
        use crate::{
            protocol::resolver::{FromRead, ToRead},
            testing::free_port,
        };
        use tokio::time;
        let port = free_port();
        let cfg = anon_server_cfg(port, None, ReadGate::No, 120).await;
        let server = Server::new(config::Config::from_file(cfg)?, false, 0).await?;
        let mut rcon = raw_connect_read(*server.local_addr()).await?;
        rcon.send_one(&ToRead::List(p("/"))).await?;
        rcon.receive::<FromRead>().await?;
        server.store.kill_shard_for_test(0);
        let r = time::timeout(Duration::from_secs(2), rcon.receive::<FromRead>())
            .await
            .expect("connected reader was not disconnected after shard death");
        assert!(r.is_err());
        time::timeout(Duration::from_secs(2), async {
            while tokio::net::TcpStream::connect(*server.local_addr()).await.is_ok() {
                time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("listener stayed open after shard death");
        Ok(())
    }

    async fn test_ctx_with(
        children: BTreeMap<Path, Referral>,
        reader_ttl: Duration,
        writer_ttl: Duration,
    ) -> Result<Arc<Ctx>> {
        let member = sfile::MemberServerBuilder::default()
            .addr("127.0.0.1:9".parse().unwrap())
            .bind_addr("127.0.0.1".parse().unwrap())
            .auth(sfile::Auth::Anonymous)
            .build()
            .unwrap();
        let cfg =
            sfile::ConfigBuilder::default().member_servers(vec![member]).build().unwrap();
        let mut cfg = config::Config::from_file(cfg)?;
        cfg.member_servers[0].reader_ttl = reader_ttl;
        cfg.member_servers[0].writer_ttl = writer_ttl;
        let member = cfg.member_servers[0].clone();
        let secctx = SecCtx::new(&cfg, &member).await?;
        let id = member.addr;
        let (store, _handles) =
            shard_store::Store::new(None, children, secctx.clone(), id);
        Ok(Arc::new(Ctx {
            clinfos: Clinfos::new(),
            ctracker: CTracker::new(),
            store,
            secctx,
            cfg: member,
            id,
            mount: Path::from("/"),
            read_gate: Arc::new(Gate::new(ReadGate::No)),
        }))
    }

    fn big_referral_children() -> BTreeMap<Path, Referral> {
        let addrs = (0..16u16)
            .map(|i| {
                (
                    SocketAddr::from(([127, 0, 0, 1], 20_000 + i)),
                    crate::protocol::resolver::Auth::Anonymous,
                )
            })
            .collect();
        let mut m = BTreeMap::new();
        m.insert(
            p("/r"),
            Referral { path: p("/r"), ttl: None, addrs: GPooled::orphan(addrs) },
        );
        m
    }

    /// Wraps an `AsyncRead + AsyncWrite` stream, pausing `delay` after each
    /// non-empty read so tests can pace wire transfer deterministically across
    /// `flush_progress_timeout` and `timeout`.
    struct SlowRead<S> {
        inner: S,
        delay: Duration,
        sleep: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    }

    impl<S> SlowRead<S> {
        fn new(inner: S, delay: Duration) -> Self {
            Self { inner, delay, sleep: None }
        }
    }

    impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for SlowRead<S> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            use std::task::Poll;
            if let Some(sleep) = self.sleep.as_mut() {
                match sleep.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(()) => self.sleep = None,
                }
            }
            let before = buf.filled().len();
            let res = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
            if buf.filled().len() > before {
                self.sleep = Some(Box::pin(tokio::time::sleep(self.delay)));
            }
            res
        }
    }

    impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for SlowRead<S> {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_reader_of_a_large_reply_stays_connected() -> Result<()> {
        use super::super::client_loop_read;
        use crate::{
            channel::Channel,
            protocol::resolver::{FromRead, ToRead},
        };
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use tokio::{io, task, time};

        let ttl = Duration::from_millis(250);
        let ctx = test_ctx_with(BTreeMap::new(), ttl, Duration::from_secs(60)).await?;
        let anon = super::super::auth::ANONYMOUS.clone();
        let pb = publisher(1);
        let paths: Vec<ToWrite> = (0..5_000)
            .map(|i| ToWrite::Publish(p(&format!("/t/{i}-{}", "x".repeat(100)))))
            .collect();
        ctx.store
            .handle_batch_write(None, anon.clone(), pb, GPooled::orphan(paths))
            .await?;

        // 64 KB pipe paced at 18 ms/read: 10 x ~550 KB (~5.5 MB) takes ~1.6 s (> 6x ttl)
        // of continuous wire transfer, exercising both flush_progress_timeout and
        // the outer timeout.tick() bytes_written progress check.
        let (c_io, s_io) = io::duplex(64 * 1024);
        let mut client = Channel::new::<ClientCtx, _>(
            None,
            SlowRead::new(c_io, Duration::from_millis(18)),
        );
        let server = Channel::new::<ServerCtx, _>(None, s_io);
        let (stop_tx, stop_rx) = oneshot::channel();
        let loop_task = task::spawn(client_loop_read(ctx, server, stop_rx, anon));

        for _ in 0..10 {
            client.queue_send(&ToRead::List(p("/t")))?;
        }
        client.flush().await?;
        let start = time::Instant::now();
        for i in 0..10 {
            match client.receive::<FromRead>().await? {
                FromRead::List(l) => assert_eq!(l.len(), 5_000, "reply {i}"),
                other => panic!("expected List, got {other:?}"),
            }
        }
        assert!(
            start.elapsed() > ttl * 3,
            "transfer finished too fast: {:?}",
            start.elapsed()
        );
        // Connection must still be alive after the slow multi-chunk reply.
        client.send_one(&ToRead::List(p("/"))).await?;
        match client.receive::<FromRead>().await? {
            FromRead::List(l) => assert_eq!(&*l, &[p("/t")]),
            other => panic!("expected List, got {other:?}"),
        }
        let _ = stop_tx.send(());
        loop_task.await??;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_slow_writer_of_a_large_reply_stays_connected() -> Result<()> {
        use super::super::client_loop_write;
        use crate::{channel::Channel, protocol::resolver::FromWrite};
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use tokio::{io, task, time};

        let ttl = Duration::from_millis(250);
        let ctx =
            test_ctx_with(big_referral_children(), Duration::from_secs(60), ttl).await?;
        let anon = super::super::auth::ANONYMOUS.clone();
        let hello = ClientHelloWrite {
            write_addr: "127.0.0.1:51".parse()?,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        };
        let guard = ctx.ctracker.open();
        let (pub_entry, _, rx_stop) =
            ctx.clinfos.lock().await.insert(&ctx, guard.id(), &anon, &hello).await?;

        // 64 KB pipe paced at 18 ms/read: 20,000 referrals (~6 MB) takes ~1.7 s (> 6x ttl)
        // of continuous wire transfer.
        let (c_io, s_io) = io::duplex(64 * 1024);
        let client = Channel::new::<ClientCtx, _>(
            None,
            SlowRead::new(c_io, Duration::from_millis(18)),
        );
        let server = Channel::new::<ServerCtx, _>(None, s_io);
        let (stop_tx, stop_rx) = oneshot::channel();
        let loop_task = task::spawn({
            let ctx = ctx.clone();
            async move {
                let r = client_loop_write(
                    ctx,
                    guard.id(),
                    server,
                    stop_rx,
                    rx_stop,
                    anon,
                    pub_entry,
                )
                .await;
                drop(guard);
                r
            }
        });

        const COUNT: usize = 20_000;
        let (mut cread, mut cwrite) = client.split();
        let sender = task::spawn(async move {
            for _ in 0..COUNT {
                cwrite.queue_send(&ToWrite::Publish(p("/r/x")))?;
            }
            cwrite.flush().await?;
            Ok::<_, anyhow::Error>(cwrite)
        });
        let start = time::Instant::now();
        for i in 0..COUNT {
            assert!(
                matches!(cread.receive::<FromWrite>().await?, FromWrite::Referral(_)),
                "reply {i}"
            );
        }
        let mut cwrite = sender.await??;
        assert!(
            start.elapsed() > ttl * 3,
            "transfer finished too fast: {:?}",
            start.elapsed()
        );
        // Connection must still be alive after the slow multi-chunk reply.
        cwrite.send_one(&ToWrite::Publish(p("/ok"))).await?;
        assert!(matches!(cread.receive::<FromWrite>().await?, FromWrite::Published));
        let _ = stop_tx.send(());
        loop_task.await??;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_writer_that_stops_reading_times_out() -> Result<()> {
        use super::super::Server;
        use crate::{
            channel,
            protocol::resolver::{ClientHello, ServerHelloWrite},
            testing::free_port,
        };
        use tokio::{net::TcpStream, time};

        let port = free_port();
        let mut cfg = anon_server_cfg(port, None, ReadGate::No, 1).await;
        cfg.member_servers[0].max_connections = 1;
        cfg.children.push(sfile::Referral {
            path: arcstr::literal!("/r"),
            ttl: None,
            addrs: (0..16u16)
                .map(|i| {
                    (
                        SocketAddr::from(([127, 0, 0, 1], 21_000 + i)),
                        sfile::RefAuth::Anonymous,
                    )
                })
                .collect(),
        });
        let server = Server::new(config::Config::from_file(cfg)?, false, 0).await?;
        let mut held = Vec::new();
        for i in 0..2u16 {
            let mut s = TcpStream::connect(*server.local_addr()).await?;
            channel::write_raw(&mut s, &3u64).await?;
            assert_eq!(channel::read_raw::<u64, _, 1024>(&mut s).await?, 3);
            let hello = ClientHello::WriteOnly(ClientHelloWrite {
                write_addr: SocketAddr::from(([127, 0, 0, 1], 30_000 + i)),
                auth: AuthWrite::Anonymous,
                priority: PublisherPriority::Normal,
            });
            channel::write_raw(&mut s, &hello).await?;
            let _ = channel::read_raw::<ServerHelloWrite, _, 1024>(&mut s).await?;
            // Each Publish(/r/x) produces a ~300-byte Referral reply; 50,000
            // replies (~15 MB) overflow to_flush + TCP send buffers.
            let mut c = crate::channel::Channel::new::<cross_krb5::ClientCtx, _>(None, s);
            for _ in 0..50_000 {
                c.queue_send(&ToWrite::Publish(p("/r/x")))?;
            }
            c.flush().await?;
            held.push(c);
        }
        time::sleep(Duration::from_secs(3)).await;
        time::timeout(Duration::from_secs(2), raw_connect_read(*server.local_addr()))
            .await
            .expect(
                "stalled writers still held all connection slots after 3 writer_ttls",
            )?;
        drop(held);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_reader_exits_promptly_on_server_stop_and_gate_close() -> Result<()>
    {
        use super::super::client_loop_read;
        use crate::{channel::Channel, protocol::resolver::ToRead};
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use tokio::{io, task, time};

        for via_gate in [false, true] {
            let ctx = test_ctx_with(
                BTreeMap::new(),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .await?;
            let anon = super::super::auth::ANONYMOUS.clone();
            let pb = publisher(1);
            let paths: Vec<ToWrite> = (0..10_000)
                .map(|i| ToWrite::Publish(p(&format!("/t/{i}-{}", "x".repeat(100)))))
                .collect();
            ctx.store
                .handle_batch_write(None, anon.clone(), pb, GPooled::orphan(paths))
                .await?;

            let (c_io, s_io) = io::duplex(4 * 1024);
            let mut client = Channel::new::<ClientCtx, _>(None, c_io);
            let server = Channel::new::<ServerCtx, _>(None, s_io);
            let (stop_tx, stop_rx) = oneshot::channel();
            let loop_task =
                task::spawn(client_loop_read(ctx.clone(), server, stop_rx, anon));

            // Flood ~8.8 MB of replies into a 4 KB duplex without reading so
            // handle_batch_read stalls inside flush_progress_timeout(60s).
            for _ in 0..8 {
                client.queue_send(&ToRead::List(p("/t")))?;
            }
            client.flush().await?;
            time::sleep(Duration::from_millis(100)).await;
            assert!(!loop_task.is_finished(), "via_gate={via_gate}: should be stalled");

            if via_gate {
                ctx.read_gate.set(ReadGate::Yes);
            } else {
                let _ = stop_tx.send(());
            }
            let res = time::timeout(Duration::from_secs(2), loop_task)
                .await
                .unwrap_or_else(|_| {
                    panic!("via_gate={via_gate}: stalled reader did not exit promptly")
                })?;
            if via_gate {
                assert!(res.is_err());
            } else {
                assert!(res.is_ok());
            }
            // Channel must have been aborted immediately (peer sees closed pipe).
            time::timeout(Duration::from_secs(1), async {
                loop {
                    if client.send_one(&ToRead::List(p("/"))).await.is_err() {
                        break;
                    }
                    time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!("via_gate={via_gate}: aborted channel still accepted writes")
            });
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_writer_exits_promptly_on_server_stop_and_reconnect() -> Result<()>
    {
        use super::super::client_loop_write;
        use crate::channel::Channel;
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use tokio::{io, task, time};

        for via_reconnect in [false, true] {
            let ctx = test_ctx_with(
                big_referral_children(),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .await?;
            let anon = super::super::auth::ANONYMOUS.clone();
            let hello = ClientHelloWrite {
                write_addr: "127.0.0.1:52".parse()?,
                auth: AuthWrite::Anonymous,
                priority: PublisherPriority::Normal,
            };
            let guard = ctx.ctracker.open();
            let (pub_entry, _, rx_stop) =
                ctx.clinfos.lock().await.insert(&ctx, guard.id(), &anon, &hello).await?;

            let (c_io, s_io) = io::duplex(4 * 1024);
            let mut client = Channel::new::<ClientCtx, _>(None, c_io);
            let server = Channel::new::<ServerCtx, _>(None, s_io);
            let (stop_tx, stop_rx) = oneshot::channel();
            let loop_task = task::spawn({
                let ctx = ctx.clone();
                let anon = anon.clone();
                async move {
                    let r = client_loop_write(
                        ctx,
                        guard.id(),
                        server,
                        stop_rx,
                        rx_stop,
                        anon,
                        pub_entry,
                    )
                    .await;
                    drop(guard);
                    r
                }
            });

            // Flood ~6 MB of referral replies into a 4 KB duplex without reading.
            let sender = task::spawn(async move {
                for _ in 0..20_000 {
                    client.queue_send(&ToWrite::Publish(p("/r/x")))?;
                }
                let _ = client.flush().await;
                Ok::<_, anyhow::Error>(client)
            });
            time::sleep(Duration::from_millis(150)).await;
            assert!(
                !loop_task.is_finished(),
                "via_reconnect={via_reconnect}: should be stalled"
            );

            if via_reconnect {
                // Reconnecting from the same write_addr replaces the stop sender,
                // triggering rx_stop on the stalled old connection.
                let _ = ctx
                    .clinfos
                    .lock()
                    .await
                    .insert(&ctx, CId::new(), &anon, &hello)
                    .await?;
            } else {
                let _ = stop_tx.send(());
            }
            let res = time::timeout(Duration::from_secs(2), loop_task)
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "via_reconnect={via_reconnect}: stalled writer did not exit promptly"
                    )
                })?;
            assert!(res.is_ok());
            assert_eq!(ctx.ctracker.num_open(), 0);
            let mut client = time::timeout(Duration::from_secs(2), sender).await???;
            time::timeout(Duration::from_secs(1), async {
                loop {
                    if client.send_one(&ToWrite::Heartbeat).await.is_err() {
                        break;
                    }
                    time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "via_reconnect={via_reconnect}: aborted channel still accepted writes"
                )
            });
        }
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_long_answer_does_not_drop_a_live_writer_soon_after() -> Result<()> {
        use super::super::client_loop_write;
        use crate::{channel::Channel, protocol::resolver::FromWrite};
        use cross_krb5::{ClientCtx, ServerCtx};
        use futures::channel::oneshot;
        use parking_lot::Mutex;
        use tokio::{
            io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::UnixListener,
            task, time,
        };

        let dir = tempfile::tempdir()?;
        let sock_path = dir.path().join("sock");
        let ulistener = UnixListener::bind(&sock_path)?;
        let hold_until: Arc<Mutex<Option<time::Instant>>> = Arc::new(Mutex::new(None));
        let id_task = task::spawn({
            let hold_until = hold_until.clone();
            async move {
                while let Ok((con, _)) = ulistener.accept().await {
                    let hold_until = hold_until.clone();
                    task::spawn(async move {
                        let mut con = BufReader::new(con);
                        let mut user = String::new();
                        if con.read_line(&mut user).await.is_err() {
                            return;
                        }
                        let until = *hold_until.lock();
                        if let Some(until) = until {
                            time::sleep_until(until).await;
                        }
                        let r = "uid=1(alice) gid=2(all) groups=3(staff)";
                        let _ = con.write_all(r.as_bytes()).await;
                    });
                }
            }
        });
        let ttl = Duration::from_millis(500);
        let id: SocketAddr = "127.0.0.1:9".parse()?;
        let db = UserDb::new(
            Duration::ZERO,
            Duration::from_secs(5),
            Mapper::Socket(ArcStr::from(sock_path.to_str().unwrap())),
        );
        let uifo = db.ifo(id, Some("alice")).await?;
        let mut pmap = config::PMap::default();
        pmap.0
            .entry(arcstr::literal!("/"))
            .or_default()
            .insert(arcstr::literal!("alice"), arcstr::literal!("swlpd"));
        let secctx = SecCtx::test_with_users(db, &pmap)?;

        let member = sfile::MemberServerBuilder::default()
            .addr(id)
            .bind_addr("127.0.0.1".parse().unwrap())
            .auth(sfile::Auth::Anonymous)
            .build()
            .unwrap();
        let cfg =
            sfile::ConfigBuilder::default().member_servers(vec![member]).build().unwrap();
        let mut cfg = config::Config::from_file(cfg)?;
        cfg.member_servers[0].writer_ttl = ttl;
        let member = cfg.member_servers[0].clone();
        let (store, _handles) =
            shard_store::Store::new(None, BTreeMap::new(), secctx.clone(), id);
        let ctx = Arc::new(Ctx {
            clinfos: Clinfos::new(),
            ctracker: CTracker::new(),
            store,
            secctx,
            cfg: member,
            id,
            mount: Path::from("/"),
            read_gate: Arc::new(Gate::new(ReadGate::No)),
        });
        let hello = ClientHelloWrite {
            write_addr: "127.0.0.1:53".parse()?,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        };
        let guard = ctx.ctracker.open();
        let (pub_entry, _, rx_stop) =
            ctx.clinfos.lock().await.insert(&ctx, guard.id(), &uifo, &hello).await?;

        let (c_io, s_io) = io::duplex(16 * 1024);
        let mut client = Channel::new::<ClientCtx, _>(None, c_io);
        let server = Channel::new::<ServerCtx, _>(None, s_io);
        let (stop_tx, stop_rx) = oneshot::channel();
        // Align to a grid tick so first_tick = t0 + 2*ttl (1000 ms) and
        // next_tick = t0 + 3*ttl (1500 ms). Hold SecCtx::current on a Heartbeat
        // (0 reply bytes) until t0 + 1350 ms so the answer spans first_tick and
        // finishes 150 ms before next_tick.
        timer_grid::sleep(ttl).await;
        let t0 = time::Instant::now();
        *hold_until.lock() = Some(t0 + Duration::from_millis(1_350));
        let loop_task = task::spawn({
            let ctx = ctx.clone();
            let pub_entry = pub_entry.clone();
            async move {
                let r = client_loop_write(
                    ctx,
                    guard.id(),
                    server,
                    stop_rx,
                    rx_stop,
                    uifo,
                    pub_entry,
                )
                .await;
                drop(guard);
                r
            }
        });

        client.send_one(&ToWrite::Heartbeat).await?;
        // Wait past next_tick (1500 ms) while still well under one ttl (500 ms)
        // after the answer finished at 1350 ms.
        time::sleep_until(t0 + Duration::from_millis(1_650)).await;
        *hold_until.lock() = None;
        assert!(
            !loop_task.is_finished(),
            "live writer was dropped soon after a long answer"
        );
        assert_eq!(ctx.clinfos.lock().await.id(&hello.write_addr), Some(pub_entry.id));
        client.send_one(&ToWrite::Publish(p("/after-long"))).await?;
        assert!(matches!(client.receive::<FromWrite>().await?, FromWrite::Published));
        let _ = stop_tx.send(());
        loop_task.await??;
        id_task.abort();
        Ok(())
    }

    #[test]
    fn overdue_idle_timer_resets_to_next_future_grid_tick() {
        use super::super::{next_grid_tick, reset_if_overdue};
        use tokio::time;

        let rt =
            tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        rt.block_on(async {
            let ttl = Duration::from_millis(200);
            timer_grid::sleep(ttl).await;
            let first = next_grid_tick(ttl, time::Instant::now() + ttl);
            let timeout = time::sleep_until(first);
            tokio::pin!(timeout);
            // Wait past the scheduled tick so it is overdue, just before the next tick.
            time::sleep_until(first + ttl - Duration::from_millis(40)).await;
            reset_if_overdue(timeout.as_mut(), ttl);
            let now = time::Instant::now();
            assert!(
                timeout.deadline() > now,
                "overdue timer was not advanced past now: deadline {:?} <= now {:?}",
                timeout.deadline(),
                now
            );
            assert!(
                timeout.deadline() >= first + ttl,
                "overdue timer did not skip missed tick"
            );
        });
    }
}

#[cfg(unix)]
mod user_db {
    use super::super::auth::{MAX_ASKING, UserDb, UserInfo};
    use crate::os::Mapper;
    use anyhow::Result;
    use arcstr::ArcStr;
    use parking_lot::Mutex;
    use std::{process::Command, sync::Arc, time::Duration};
    use tempfile::TempDir;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::UnixListener,
        task,
        time::{self, Instant},
    };

    #[derive(Default)]
    struct Said {
        asked: Vec<String>,
        group: &'static str,
        delay: Duration,
        broken: bool,
    }

    /// An id map that puts everyone in the group it is told to, and never answers for
    /// a name that starts with `stuck`.
    struct IdMap {
        dir: TempDir,
        said: Arc<Mutex<Said>>,
    }

    impl IdMap {
        fn new(group: &'static str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let listener = UnixListener::bind(dir.path().join("sock")).unwrap();
            let said = Arc::new(Mutex::new(Said { group, ..Said::default() }));
            let t = IdMap { dir, said: said.clone() };
            task::spawn(async move {
                while let Ok((con, _)) = listener.accept().await {
                    let said = said.clone();
                    task::spawn(async move {
                        let mut con = BufReader::new(con);
                        let mut user = String::new();
                        con.read_line(&mut user).await.unwrap();
                        let user = user.trim();
                        let (group, delay, broken) = {
                            let mut said = said.lock();
                            said.asked.push(user.into());
                            (said.group, said.delay, said.broken)
                        };
                        if user.starts_with("stuck") {
                            std::future::pending::<()>().await
                        }
                        time::sleep(delay).await;
                        if !broken {
                            let r = format!("uid=1({user}) gid=2(all) groups=3({group})");
                            let _ = con.write_all(r.as_bytes()).await;
                        }
                    });
                }
            });
            t
        }

        fn db(&self, timeout: u64, ask_timeout: Duration) -> Arc<UserDb> {
            let sock = ArcStr::from(self.dir.path().join("sock").to_str().unwrap());
            let timeout = Duration::from_secs(timeout);
            Arc::new(UserDb::new(timeout, ask_timeout, Mapper::Socket(sock)))
        }
    }

    async fn ask(db: &UserDb, user: &str) -> Result<Arc<UserInfo>> {
        db.ifo("127.0.0.1:9".parse().unwrap(), Some(user)).await
    }

    fn group(ifo: &UserInfo) -> &str {
        &ifo.user_info.as_ref().unwrap().groups[0]
    }

    const LONG: Duration = Duration::from_secs(30);

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_is_asked_about_once_however_many_connect() {
        let map = IdMap::new("staff");
        map.said.lock().delay = Duration::from_millis(300);
        let db = map.db(60, LONG);
        let asking = (0..50).map(|_| {
            let db = db.clone();
            task::spawn(async move { ask(&db, "eric").await.map(|_| ()) })
        });
        for r in futures::future::join_all(asking).await {
            r.unwrap().unwrap()
        }
        assert_eq!(map.said.lock().asked, ["eric"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_user_the_map_does_not_answer_for_holds_up_nobody_else() {
        let map = IdMap::new("staff");
        let db = map.db(60, Duration::from_secs(2));
        let stuck = task::spawn({
            let db = db.clone();
            async move { ask(&db, "stuck").await.map(|_| ()) }
        });
        while map.said.lock().asked.is_empty() {
            time::sleep(Duration::from_millis(10)).await
        }
        let start = Instant::now();
        ask(&db, "eric").await.unwrap();
        assert!(!stuck.is_finished(), "eric waited {:?}", start.elapsed());
        let r = time::timeout(LONG, stuck).await.expect("still waiting").unwrap();
        assert!(r.is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_is_shared_when_nobody_else_can_ask() {
        let map = IdMap::new("staff");
        map.said.lock().delay = Duration::from_secs(1);
        let db = map.db(60, LONG);
        let ask = |user: String| {
            let db = db.clone();
            task::spawn(async move { ask(&db, &user).await.map(|_| ()) })
        };
        let asked = async |n| {
            while map.said.lock().asked.len() < n {
                time::sleep(Duration::from_millis(10)).await
            }
        };
        let erics = [ask("eric".into()), ask("eric".into())];
        asked(1).await;
        let _stuck: Vec<_> =
            (0..MAX_ASKING * 2).map(|i| ask(format!("stuck{i}"))).collect();
        asked(MAX_ASKING).await;
        for eric in erics {
            let r = time::timeout(LONG / 3, eric).await;
            r.expect("waited for a place to ask what is known").unwrap().unwrap()
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_from_before_a_flush_is_not_used() {
        let map = IdMap::new("staff");
        map.said.lock().delay = Duration::from_millis(500);
        let db = map.db(60, LONG);
        let asking = task::spawn({
            let db = db.clone();
            async move { ask(&db, "eric").await }
        });
        while map.said.lock().asked.is_empty() {
            time::sleep(Duration::from_millis(10)).await
        }
        map.said.lock().group = "revoked";
        db.flush();
        assert_eq!(group(&asking.await.unwrap().unwrap()), "revoked");
        assert_eq!(group(&ask(&db, "eric").await.unwrap()), "revoked");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_old_answer_is_not_used_when_the_map_is_down() {
        let map = IdMap::new("staff");
        let db = map.db(0, LONG);
        ask(&db, "eric").await.unwrap();
        map.said.lock().broken = true;
        assert!(ask(&db, "eric").await.is_err());
        map.said.lock().broken = false;
        ask(&db, "eric").await.unwrap();
    }

    /// The one thread there is has to run another task for the map to answer.
    #[tokio::test]
    async fn asking_the_map_does_not_block_the_runtime() {
        use std::{fs, os::unix::fs::PermissionsExt};
        let map = IdMap::new("staff");
        ask(&map.db(60, LONG), "eric").await.unwrap();
        let path = |name| map.dir.path().join(name);
        let (id, asked, go) = (path("id"), path("asked"), path("go"));
        let script = format!(
            "#! /bin/sh\ntouch {}\nfor i in `seq 100`; do\n\
             [ -e {} ] && echo 'uid=1(eric) gid=2(all) groups=3(staff)' && exit\n\
             sleep 0.1\ndone\nexit 1\n",
            asked.display(),
            go.display()
        );
        fs::write(&id, script).unwrap();
        fs::set_permissions(&id, fs::Permissions::from_mode(0o755)).unwrap();
        let id = Mapper::Command(ArcStr::from(id.to_str().unwrap()));
        let db = UserDb::new(Duration::from_secs(60), LONG, id);
        let answer = async {
            while !asked.exists() {
                time::sleep(Duration::from_millis(10)).await
            }
            fs::write(&go, "").unwrap()
        };
        let (ifo, ()) = futures::future::join(ask(&db, "eric"), answer).await;
        assert_eq!(group(&ifo.unwrap()), "staff");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_that_takes_too_long_is_stopped() {
        let secs = format!("1000.{}", std::process::id());
        let running = || {
            let r = Command::new("pgrep").args(["-f", &format!("sleep {secs}")]).output();
            r.unwrap().status.success()
        };
        let timeout = Duration::from_secs(60);
        let sleep = Mapper::Command(arcstr::literal!("sleep"));
        let db = Arc::new(UserDb::new(timeout, Duration::from_secs(2), sleep));
        let asking = task::spawn({
            let (db, secs) = (db.clone(), secs.clone());
            async move { ask(&db, &secs).await.map(|_| ()) }
        });
        while !running() {
            assert!(!asking.is_finished());
            time::sleep(Duration::from_millis(20)).await
        }
        assert!(asking.await.unwrap().is_err());
        time::timeout(LONG, async {
            while running() {
                time::sleep(Duration::from_millis(20)).await
            }
        })
        .await
        .expect("the command is still running");
    }
}
