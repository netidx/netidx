use super::*;
use crate::{
    channel::{self, Channel},
    config::{Config as ClientConfig, DefaultAuthMech, file as cfile},
    protocol::resolver::{
        AuthWrite, ClientHello, ClientHelloWrite, PublisherPriority, ServerHelloWrite,
    },
    resolver_client::{DesiredAuth, PublisherKey, ResolverRead},
    resolver_server::{
        Server,
        config::{Config as ServerConfig, PMap, file as sfile},
    },
    testing::free_port,
};
use arcstr::literal;
use cross_krb5::ClientCtx;
use proptest::prelude::*;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use tokio::net::TcpStream;

#[derive(Debug, Clone)]
enum DiffOp {
    Batch(Vec<ToWrite>),
    Reconnect,
    Reload { new_child_port: u16, new_parent_port: u16, new_ttl: u16 },
}

const DIFF_PATHS: [&str; 8] = [
    "/m/0",
    "/m/1",
    "/m/v",
    "/m/v/0",
    "/m/sub/0",
    "/m/us/0",
    "/m/us-east/0",
    "/outside/0",
];

fn arb_to_write() -> impl Strategy<Value = ToWrite> {
    let path = prop_oneof![
        8 => prop::sample::select(&DIFF_PATHS[..]).prop_map(|s| Path::from((*s).to_owned())),
        1 => Just(Path::from("relative/bad")),
    ];
    prop_oneof![
        3 => path.clone().prop_map(ToWrite::Publish),
        3 => (path.clone(), 1u32..8).prop_map(|(p, f)| ToWrite::PublishWithFlags(p, f)),
        2 => path.clone().prop_map(ToWrite::PublishDefault),
        2 => (path.clone(), 1u32..8).prop_map(|(p, f)| ToWrite::PublishDefaultWithFlags(p, f)),
        2 => path.clone().prop_map(ToWrite::Unpublish),
        2 => path.prop_map(ToWrite::UnpublishDefault),
        1 => Just(ToWrite::Clear),
        1 => Just(ToWrite::Heartbeat),
    ]
}

fn arb_diff_op() -> impl Strategy<Value = DiffOp> {
    prop_oneof![
        6 => prop::collection::vec(arb_to_write(), 1..=6).prop_map(DiffOp::Batch),
        2 => Just(DiffOp::Reconnect),
        2 => (31000u16..31010, 31010u16..31020, 1u16..10).prop_map(
            |(new_child_port, new_parent_port, new_ttl)| DiffOp::Reload {
                new_child_port,
                new_parent_port,
                new_ttl,
            }
        ),
    ]
}

fn local(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

fn make_server_cfg(
    port: u16,
    writer_ttl: u64,
    parent_port: u16,
    sub_port: u16,
    us_port: u16,
    us_east_port: u16,
    ref_ttl: u16,
) -> sfile::Config {
    let m = sfile::MemberServerBuilder::default()
        .addr(local(port))
        .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .auth(sfile::Auth::Anonymous)
        .writer_ttl(writer_ttl)
        .build()
        .unwrap();
    let rf = |p: &str, target: u16| sfile::Referral {
        path: ArcStr::from(p),
        ttl: Some(ref_ttl),
        addrs: vec![(local(target), sfile::RefAuth::Anonymous)],
    };
    sfile::ConfigBuilder::default()
        .member_servers(vec![m])
        .parent(rf("/m", parent_port))
        .children(vec![
            rf("/m/sub", sub_port),
            rf("/m/us", us_port),
            rf("/m/us-east", us_east_port),
        ])
        .build()
        .unwrap()
}

fn sim_refs(
    parent_port: u16,
    sub_port: u16,
    us_port: u16,
    us_east_port: u16,
    ref_ttl: u16,
) -> (Option<Referral>, BTreeMap<Path, Referral>) {
    let rf = |p: &str, target: u16| Referral {
        path: Path::from(p.to_owned()),
        ttl: Some(ref_ttl),
        addrs: GPooled::orphan(vec![(local(target), Auth::Anonymous)]),
    };
    let parent = Some(rf("/m", parent_port));
    let mut children = BTreeMap::new();
    children.insert(Path::from("/m/sub"), rf("/m/sub", sub_port));
    children.insert(Path::from("/m/us"), rf("/m/us", us_port));
    children.insert(Path::from("/m/us-east"), rf("/m/us-east", us_east_port));
    (parent, children)
}

async fn raw_write_connect(
    srv: SocketAddr,
    write_addr: SocketAddr,
) -> (Channel, ServerHelloWrite) {
    let mut con = TcpStream::connect(srv).await.unwrap();
    con.set_nodelay(true).unwrap();
    channel::write_raw(&mut con, &3u64).await.unwrap();
    assert_eq!(channel::read_raw::<u64, _, 1024>(&mut con).await.unwrap(), 3);
    let hello = ClientHello::WriteOnly(ClientHelloWrite {
        write_addr,
        auth: AuthWrite::Anonymous,
        priority: PublisherPriority::Normal,
    });
    channel::write_raw(&mut con, &hello).await.unwrap();
    let sh: ServerHelloWrite =
        channel::read_raw::<_, _, { 64 * 1024 }>(&mut con).await.unwrap();
    (Channel::new::<ClientCtx, TcpStream>(None, con), sh)
}

async fn raw_send_batch(con: &mut Channel, batch: &[ToWrite]) -> Vec<FromWrite> {
    for m in batch {
        con.queue_send(m).unwrap();
    }
    con.flush().await.unwrap();
    let expected = batch.iter().filter(|m| !matches!(m, ToWrite::Heartbeat)).count();
    let mut out = Vec::with_capacity(expected);
    while out.len() < expected {
        con.receive_batch(&mut out).await.unwrap();
    }
    out
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

    #[test]
    fn sim_server_matches_real_server(ops in prop::collection::vec(arb_diff_op(), 1..=14)) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let port = free_port();
            let (mut parent_p, mut sub_p, us_p, us_east_p, mut ref_ttl) =
                (30001u16, 30002u16, 30003u16, 30004u16, 5u16);
            let cfg = make_server_cfg(port, 120, parent_p, sub_p, us_p, us_east_p, ref_ttl);
            let real = Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0)
                .await
                .unwrap();
            let (sim_parent, sim_children) =
                sim_refs(parent_p, sub_p, us_p, us_east_p, ref_ttl);
            let now = Instant::now();
            let mut sim = SimServer::new(
                local(port),
                sim_parent.clone(),
                sim_children.clone(),
                Duration::from_secs(120),
            );
            sim.start(sim_parent, sim_children, Duration::from_secs(120));

            let write_addr = local(9999);
            let (mut ch, real_h) = raw_write_connect(local(port), write_addr).await;
            let (sim_ttl, sim_expired) =
                sim.hello(now, write_addr, PublisherPriority::Normal);
            assert_eq!(real_h.ttl, sim_ttl);
            assert_eq!(real_h.ttl_expired, sim_expired);
            assert_eq!(real_h.mount, Some(sim.mount()));

            for op in ops {
                match op {
                    DiffOp::Batch(batch) => {
                        let real_r = raw_send_batch(&mut ch, &batch).await;
                        let sim_r = sim.handle_batch(now, write_addr, &batch).unwrap();
                        assert_eq!(real_r, sim_r, "reply mismatch for batch {batch:?}");
                    }
                    DiffOp::Reconnect => {
                        drop(ch);
                        let (new_ch, rh) = raw_write_connect(local(port), write_addr).await;
                        ch = new_ch;
                        let (sttl, sexp) =
                            sim.hello(now, write_addr, PublisherPriority::Normal);
                        assert_eq!(rh.ttl, sttl);
                        assert_eq!(rh.ttl_expired, sexp);
                        assert_eq!(rh.mount, Some(sim.mount()));
                    }
                    DiffOp::Reload { new_child_port, new_parent_port, new_ttl } => {
                        parent_p = new_parent_port;
                        sub_p = new_child_port;
                        ref_ttl = new_ttl;
                        let new_cfg = make_server_cfg(
                            port, 120, parent_p, sub_p, us_p, us_east_p, ref_ttl,
                        );
                        real.reload(&new_cfg).await.unwrap();
                        let (sp, sc) = sim_refs(parent_p, sub_p, us_p, us_east_p, ref_ttl);
                        sim.reload(sp, &sc);
                    }
                }
            }

            // Compare final resolved state for kept paths.
            let rcfg = ClientConfig::from_file(
                cfile::ConfigBuilder::default()
                    .addrs(vec![(local(port), cfile::Auth::Anonymous)])
                    .default_auth(DefaultAuthMech::Anonymous)
                    .build()
                    .unwrap(),
            )
            .unwrap();
            let reader = ResolverRead::new(rcfg, DesiredAuth::Anonymous);
            let check_paths: Vec<Path> = ["/m/0", "/m/1", "/m/v", "/m/v/0", "/m/us/0"]
                .iter()
                .map(|s| Path::from((*s).to_owned()))
                .collect();
            let (pubs, resolved) = reader.resolve(check_paths.clone()).await.unwrap();
            for (path, res) in check_paths.iter().zip(resolved.iter()) {
                let res = res.as_ref().unwrap();
                let real_by: BTreeSet<SocketAddr> = res
                    .publishers
                    .iter()
                    .map(|p| pubs[&PublisherKey::new(res.resolver, p.id)].addr)
                    .collect();
                let (sim_by, sim_flags, alt_flags) = sim.resolve_exact(path);
                assert_eq!(real_by, sim_by, "resolved publishers mismatch at {path}");
                if !sim_by.is_empty() {
                    assert!(
                        res.flags == sim_flags
                            || alt_flags.is_some_and(|af| res.flags == af),
                        "resolved flags mismatch at {path}: real={}, sim={sim_flags}, alt={alt_flags:?}",
                        res.flags
                    );
                }
            }
            drop(ch);
            drop(real);
        });
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sim_server_ttl_expiry_matches_real_server() {
    let port = free_port();
    let cfg = make_server_cfg(port, 1, 30001, 30002, 30003, 30004, 5);
    let real =
        Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0).await.unwrap();
    let (sp, sc) = sim_refs(30001, 30002, 30003, 30004, 5);
    let mut now = Instant::now();
    let mut sim =
        SimServer::new(local(port), sp.clone(), sc.clone(), Duration::from_secs(1));
    sim.start(sp, sc, Duration::from_secs(1));

    let write_addr = local(9998);
    let (mut ch, rh) = raw_write_connect(local(port), write_addr).await;
    let (_, sexp) = sim.hello(now, write_addr, PublisherPriority::Normal);
    assert!(rh.ttl_expired && sexp);

    let batch = vec![ToWrite::Publish(Path::from("/m/0"))];
    assert_eq!(
        raw_send_batch(&mut ch, &batch).await,
        sim.handle_batch(now, write_addr, &batch).unwrap()
    );
    // Drop without waiting -> reconnect within TTL -> ttl_expired == false
    drop(ch);
    let (ch2, rh2) = raw_write_connect(local(port), write_addr).await;
    let (_, sexp2) = sim.hello(now, write_addr, PublisherPriority::Normal);
    assert!(!rh2.ttl_expired && !sexp2);
    drop(ch2);

    // Wait past writer_ttl (1s) with no activity -> expires on both!
    tokio::time::sleep(Duration::from_millis(2500)).await;
    now += Duration::from_secs(3);
    let (_ch3, rh3) = raw_write_connect(local(port), write_addr).await;
    let (_, sexp3) = sim.hello(now, write_addr, PublisherPriority::Normal);
    assert!(rh3.ttl_expired && sexp3);
    assert!(!sim.lists(write_addr, &Path::from("/m/0"), PubKind::Val));
    drop(real);
}

#[tokio::test(flavor = "multi_thread")]
async fn sim_server_permissions_match_real_server() {
    let port = free_port();
    let child_port = free_port();
    let m = sfile::MemberServerBuilder::default()
        .auth(sfile::Auth::Tls {
            name: literal!("resolver.example.com"),
            trusted: literal!("../cfg/tls/ca/certificate"),
            certificate: literal!("../cfg/tls/resolver/certificate"),
            private_key: literal!("../cfg/tls/resolver/private.key"),
        })
        .addr(local(port))
        .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .id_map_command(literal!("../cfg/tls/id"))
        .build()
        .unwrap();
    let child_ref_file = sfile::Referral {
        path: literal!("/a"),
        ttl: Some(5),
        addrs: vec![(
            local(child_port),
            sfile::RefAuth::Tls(literal!("resolver.example.com")),
        )],
    };
    let perms = PMap(HashMap::from([(
        literal!("/ok"),
        HashMap::from([(literal!("user"), literal!("swlpd"))]),
    )]));
    let cfg = sfile::ConfigBuilder::default()
        .member_servers(vec![m])
        .children(vec![child_ref_file])
        .perms(perms)
        .build()
        .unwrap();
    let _real =
        Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0).await.unwrap();

    let mut ccfg = ClientConfig::load("../cfg/tls/publisher/client.json").unwrap();
    ccfg.addrs[0].0 = local(port);
    ccfg.detach();
    let tls_cfg = ccfg.tls.clone().unwrap();
    let tls_conn = crate::tls::CachedConnector::new(tls_cfg);
    let tls_ctx = tls_conn.load("resolver.example.com").unwrap();
    let identity = tls_conn.default_identity().name.clone();

    // Bind a local listener to answer the resolver's TLS ownership check.
    let own_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let write_addr = own_listener.local_addr().unwrap();

    let mut tcp = TcpStream::connect(local(port)).await.unwrap();
    tcp.set_nodelay(true).unwrap();
    channel::write_raw(&mut tcp, &3u64).await.unwrap();
    assert_eq!(channel::read_raw::<u64, _, 1024>(&mut tcp).await.unwrap(), 3);
    let hello = ClientHello::WriteOnly(ClientHelloWrite {
        write_addr,
        auth: AuthWrite::Tls { name: identity.into() },
        priority: PublisherPriority::Normal,
    });
    channel::write_raw(&mut tcp, &hello).await.unwrap();
    let sname = rustls_pki_types::ServerName::try_from("resolver.example.com")
        .unwrap()
        .to_owned();
    let tls_stream = tls_ctx.connect(sname, tcp).await.unwrap();
    let mut ch = Channel::new::<ClientCtx, tokio_rustls::client::TlsStream<TcpStream>>(
        None, tls_stream,
    );
    let sh: ServerHelloWrite = ch.receive().await.unwrap();
    assert!(sh.refused.is_none());
    let secret: crate::protocol::resolver::Secret = ch.receive().await.unwrap();
    let own_task = tokio::spawn(async move {
        let (sock, _) = own_listener.accept().await.unwrap();
        let mut oc = Channel::new::<ClientCtx, TcpStream>(None, sock);
        assert_eq!(oc.receive::<u64>().await.unwrap(), 3);
        oc.send_one(&3u64).await.unwrap();
        let _: crate::protocol::publisher::Hello = oc.receive().await.unwrap();
        let chall: crate::protocol::resolver::AuthChallenge = oc.receive().await.unwrap();
        let ans = crate::utils::make_sha3_token([
            &chall.challenge.to_be_bytes()[..],
            &secret.0.to_be_bytes()[..],
        ]);
        oc.send_one(&ans).await.unwrap();
    });
    ch.send_one(&crate::protocol::resolver::ReadyForOwnershipCheck).await.unwrap();
    own_task.await.unwrap();

    let mut sim_children = BTreeMap::new();
    sim_children.insert(
        Path::from("/a"),
        Referral {
            path: Path::from("/a"),
            ttl: Some(5),
            addrs: GPooled::orphan(vec![(
                local(child_port),
                Auth::Tls { name: literal!("resolver.example.com") },
            )]),
        },
    );
    let now = Instant::now();
    let mut sim =
        SimServer::new(local(port), None, sim_children.clone(), Duration::from_secs(120));
    sim.start(None, sim_children, Duration::from_secs(120));
    // Everything outside /ok is denied on the real server!
    sim.denied_publish.insert(Path::from("/denied"));
    sim.denied_default.insert(Path::from("/denied"));
    sim.denied_publish.insert(Path::from("/a"));
    sim.denied_default.insert(Path::from("/a"));
    sim.hello(now, write_addr, PublisherPriority::Normal);

    // /ok/0 -> Published, /denied/0 -> Denied, /a/0 -> Referral (beats Denied!),
    // Unpublish(/denied/0) -> Unpublished, Clear -> Unpublished on BOTH!
    let batch = vec![
        ToWrite::Publish(Path::from("/ok/0")),
        ToWrite::Publish(Path::from("/denied/0")),
        ToWrite::PublishDefault(Path::from("/denied/1")),
        ToWrite::Publish(Path::from("/a/0")),
        ToWrite::Unpublish(Path::from("/denied/0")),
        ToWrite::Clear,
    ];
    let real_r = raw_send_batch(&mut ch, &batch).await;
    let sim_r = sim.handle_batch(now, write_addr, &batch).unwrap();
    assert_eq!(real_r, sim_r);
    // Also test without Clear so /a/0 isn't short-circuited before Clear!
    let batch2 = vec![
        ToWrite::Publish(Path::from("/ok/0")),
        ToWrite::Publish(Path::from("/denied/0")),
        ToWrite::PublishDefault(Path::from("/denied/1")),
        ToWrite::Publish(Path::from("/a/0")),
        ToWrite::Unpublish(Path::from("/denied/0")),
    ];
    let real_r2 = raw_send_batch(&mut ch, &batch2).await;
    let sim_r2 = sim.handle_batch(now, write_addr, &batch2).unwrap();
    assert_eq!(real_r2, sim_r2);
    assert!(matches!(real_r2[1], FromWrite::Denied));
    assert!(matches!(real_r2[2], FromWrite::Denied));
    assert!(matches!(real_r2[3], FromWrite::Referral(_)));
}
