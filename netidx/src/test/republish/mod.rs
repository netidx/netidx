//! What a publisher owes each member of its resolver cluster, and what it
//! must do to make good on that after one of them has been out of touch.
//!
//! A resolver holds a publisher's records only as long as the publisher keeps
//! talking to it, and it is the *publisher* that knows the truth. So every
//! write connection has to be able to reconstruct the whole picture on
//! reconnect. These tests pin that contract.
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
            .filter(|(_, r)| r.as_ref().map(|r| r.publishers.len() > 0).unwrap_or(false))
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
        let Ok(state) = link.wait_for(|l| *l != Link::Frozen).await.map(|s| *s) else {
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
    let r =
        ResolverRead::new(ClientConfig::load(&cfg_path).unwrap(), DesiredAuth::Anonymous);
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
    let not_applied = root.reload(&root_cfg_file(root_port, &[eu_port])).await.unwrap();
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
    let sub_with =
        |parent: sfile::Referral| start(cfg_with(&[sub], 120, Some(parent), vec![]), 0);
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
    let _moved = start(cfg_with(&[moved], 120, Some(child("/d", root)), vec![]), 0).await;
    nudge().await;
    converges_to("after", &reader(addr(moved)), &path, &path).await;
}

/// The parent is restarted before the child that is to serve /a/b, so for a
/// while each refers /a/b/x to the other.
#[tokio::test(flavor = "multi_thread")]
async fn a_path_referred_in_circles_during_a_restart_is_published_after_it() {
    let _ = env_logger::try_init();
    let (root, sub) = (free_port(), free_port());
    let _root = start(cfg_with(&[root], 120, None, vec![child("/a/b", sub)]), 0).await;
    let old = start(cfg_with(&[sub], 120, Some(child("/a/b/c", root)), vec![]), 0).await;
    let path = [p("/a/b/x")];
    let w = writer(&[addr(root)]);
    let _ = time::timeout(Duration::from_secs(5), w.publish(path.clone())).await;
    drop(old);
    let _sub = start(cfg_with(&[sub], 120, Some(child("/a/b", root)), vec![]), 0).await;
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
    let old_sub = start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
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
        let _sub = start(cfg_with(&[sub], 120, Some(child("/a", root)), vec![]), 0).await;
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
                cfg_with(&[cp], 120, Some(child(&format!("/c{i}"), root_port)), vec![]),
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

#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn bench_write_client_two_clusters() {
    const N: usize = 40_000;
    let (root, sub) = (free_port(), free_port());
    let _r = start(cfg_with(&[root], 120, None, vec![child("/c", sub)]), 0).await;
    let _c = start(cfg_with(&[sub], 120, Some(child("/c", root)), vec![]), 0).await;
    let w = writer(&[addr(root)]);
    let batch = |name: &str| -> Vec<Path> {
        (0..N)
            .map(|i| p(&format!("/{}/{name}/{i}", if i % 2 == 0 { "c" } else { "d" })))
            .collect()
    };
    let start = time::Instant::now();
    let (a, b) =
        futures::future::join(w.publish(batch("a")), w.publish(batch("b"))).await;
    a.unwrap();
    b.unwrap();
    eprintln!("BENCH 2 batches of {N} paths in two clusters: {:?}", start.elapsed());
}

/// Half of a large publish belongs to a cluster that is down.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn bench_write_client_half_is_down() {
    let (root, sub) = (free_port(), free_port());
    let _r = start(cfg_with(&[root], 120, None, vec![child("/c", sub)]), 0).await;
    for n in [40_000, 80_000, 160_000] {
        let w = writer(&[addr(root)]);
        let batch: Vec<Path> = (0..n)
            .map(|i| p(&format!("/{}/{i}", if i % 2 == 0 { "c" } else { "d" })))
            .collect();
        // so that it knows where /c is, and sends both halves at once
        assert!(w.publish([p("/c/first")]).await.is_err());
        let start = time::Instant::now();
        assert!(w.publish(batch).await.is_err());
        eprintln!("BENCH {n} paths, half of them down: {:?}", start.elapsed());
    }
}

/// Every child is lost and comes back, then something is published in each.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn bench_write_client_children_restart() {
    const N: usize = 40_000;
    const CHILDREN: usize = 100;
    let root = free_port();
    let ports: Vec<u16> = (0..CHILDREN).map(|_| free_port()).collect();
    let children =
        ports.iter().enumerate().map(|(i, c)| child(&format!("/c{i}"), *c)).collect();
    let _root = start(cfg_with(&[root], 120, None, children), 0).await;
    let start_children = async || {
        let mut servers = Vec::with_capacity(CHILDREN);
        for (i, &c) in ports.iter().enumerate() {
            let parent = Some(child(&format!("/c{i}"), root));
            servers.push(start(cfg_with(&[c], 120, parent, vec![]), 0).await);
        }
        servers
    };
    let in_each = |name: &str| -> Vec<Path> {
        (0..CHILDREN).map(|i| p(&format!("/c{i}/{name}"))).collect()
    };
    let w = writer(&[addr(root)]);
    let servers = start_children().await;
    w.publish((0..N).map(|i| p(&format!("/c{}/{i}", i % CHILDREN)))).await.unwrap();
    drop(servers);
    let _ = time::timeout(Duration::from_secs(20), w.publish(in_each("down"))).await;
    time::sleep(Duration::from_secs(1)).await;
    let _servers = start_children().await;
    let start = time::Instant::now();
    while w.publish(in_each("back")).await.is_err() {}
    eprintln!("BENCH {CHILDREN} children restart, {N} paths: {:?}", start.elapsed());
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
    let _new = start(cfg_with(&[new], 120, Some(child("/a/b", root)), vec![]), 0).await;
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
            let _ = time::timeout(Duration::from_secs(5), w.publish([p("/t/x")])).await;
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
    let fix = super::tls_fixture::TlsFixture::shared();
    let m = sfile::MemberServerBuilder::default()
        .auth(fix.resolver_auth())
        .addr(addr(port))
        .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
        .id_map_command(super::tls_fixture::TlsFixture::id_map_command())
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
    let mut c = super::tls_fixture::TlsFixture::shared().publisher_client_config();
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
    let root_cfg = |name| tls_cfg(root, None, vec![tls_child("/a", sub, name)], &["/"]);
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
    let mid =
        |up: &[u16]| cfg_with(&[a], 120, Some(above("/a", up)), vec![child("/a/b/c", c)]);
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
    let mid =
        |children| cfg_with(&[a0, a1], 120, Some(cluster_at("/a", &[r], None)), children);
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
    converges_to("sub-before", &reader(addr(sub)), &[p("/eu/sub/a")], &[p("/eu/sub/a")])
        .await;
    // Shrink sub to /eu/sub/deep while w still caches /eu/sub -> sub (TTL 3600s).
    drop(root_srv);
    drop(sub_srv);
    let _root =
        start(cfg_with(&[root], 120, None, vec![child("/eu/sub/deep", sub)]), 0).await;
    let _sub =
        start(cfg_with(&[sub], 120, Some(child("/eu/sub/deep", root)), vec![]), 0).await;
    // Reconnect both write connections after the server restarts without
    // disturbing w's cached /eu/sub -> sub referral.
    let _ = w.publish([p("/t/probe")]).await;
    w.publish([p("/t/probe")]).await.unwrap();
    let _ = w.publish([p("/eu/sub/deep/probe")]).await;
    w.publish([p("/eu/sub/deep/probe")]).await.unwrap();
    w.publish([p("/eu/sub/b")]).await.unwrap();
    converges_to("root-after", &reader(addr(root)), &[p("/eu/sub/b")], &[p("/eu/sub/b")])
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
                let _: u64 = channel::read_raw::<u64, _, 1024>(&mut con).await.unwrap();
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
    let w_ = w.clone();
    let publish = task::spawn(async move { w_.publish([p("/t/x")]).await });
    time::sleep(Duration::from_secs(35)).await;
    publish.abort();
    let made = seen.load(Ordering::SeqCst);
    assert!(made > 1, "35 seconds without an answer and {made} connection made");
    drop(w);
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
    while let Ok(Some(mut b)) = time::timeout(Duration::from_secs(3), events.next()).await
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
    converges_to("root", &reader(addr(root)), &[p("/t/early")], &[p("/t/early")]).await;
    let mut last: std::collections::HashMap<Path, PublishErrors> =
        std::collections::HashMap::new();
    while let Ok(Some(mut b)) = time::timeout(Duration::from_secs(2), events.next()).await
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
    let eu = cfg_with(&[eu0], 120, Some(child("/eu", root)), vec![child("/eu/sub", eu1)]);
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
    let eu_srv = start(cfg_with(&[eu], 120, Some(child("/eu", root)), vec![]), 0).await;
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
    let new = cfg_with(&eu, 120, Some(child("/eu", root)), vec![child("/eu/sub", sub)]);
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

/// A resolver 20 ms away, and many durable subscriptions made one after another.
#[tokio::test(flavor = "multi_thread")]
async fn many_dvals_do_not_each_wait_for_the_resolver() {
    const N: usize = 5000;
    let port = free_port();
    let _server = start_member(&[port], 120, 0).await;
    let pb = PublisherBuilder::new(client_cfg(&[addr(port)]))
        .bind_cfg(Some("127.0.0.1/32".parse().unwrap()))
        .build()
        .await
        .unwrap();
    let paths: Vec<Path> = (0..N).map(|i| p(&format!("/many/{i}"))).collect();
    let _vals: Vec<_> = paths.iter().map(|p| pb.publish(p.clone(), 1).unwrap()).collect();
    pb.flushed().await;
    let proxy = Proxy::new(addr(port)).await;
    proxy.delay.store(20, Ordering::Relaxed);
    let sub = crate::subscriber::SubscriberBuilder::new(client_cfg(&[proxy.addr]))
        .build()
        .unwrap();
    let begin = time::Instant::now();
    let dvals = std::thread::spawn({
        let sub = sub.clone();
        move || {
            paths
                .into_iter()
                .map(|p| {
                    let start = std::time::Instant::now();
                    while start.elapsed() < Duration::from_micros(20) {}
                    sub.subscribe(p)
                })
                .collect::<Vec<_>>()
        }
    })
    .join()
    .unwrap();
    let made = begin.elapsed();
    for dv in &dvals {
        time::timeout(Duration::from_secs(60), dv.wait_subscribed())
            .await
            .unwrap()
            .unwrap()
    }
    let took = begin.elapsed();
    println!("made {N} in {made:?}, all subscribed after {took:?}");
    assert!(took < made + Duration::from_secs(2), "{N} subscriptions took {took:?}");
}
