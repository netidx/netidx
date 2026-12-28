//! Surfacing why a durable subscription isn't subscribed.
use crate::{
    config::Config as ClientConfig,
    protocol::resolver::Auth,
    publisher::{
        BindCfg, DesiredAuth, PublishError, PublishErrors, Publisher, PublisherBuilder,
    },
    resolver_client::{MAX_REQUEST, ResolverError, ResolverErrors, ResolverRead},
    resolver_server::{
        Server,
        config::{Config as ServerConfig, PMap, file as sfile},
    },
    subscriber::{SubId, SubscribeError, SubscribeErrors, Subscriber, SubscriberBuilder},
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
    cfg["addrs"] =
        ports.iter().map(|p| serde_json::json!([addr(*p).to_string(), auth])).collect();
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

pub(super) fn subscriber(cfg: &ClientConfig, auth: DesiredAuth) -> Result<Subscriber> {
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
    let want: HashSet<Path> = denied.iter().map(|v| pb.path(v.id()).unwrap()).collect();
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
    let r =
        ResolverRead::new(tls_client(&ports[..1])?, DesiredAuth::Tls { identity: None });
    let deadline = time::Instant::now() + TO;
    loop {
        let (_, res) = time::timeout(TO, r.resolve([Path::from("/nopub/v0")])).await??;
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
                    let h =
                        crate::channel::read_raw::<ClientHello, _, 1024>(&mut s).await?;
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
                                addrs: GPooled::orphan(vec![(child, Auth::Anonymous)]),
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
    let gone = perrs(&[PublishError::NotPublished, PublishError::ResolverUnreachable]);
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
            .subscribe_nondurable_one(own_path("groups"), Some(Duration::from_secs(10)))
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
    // the same text, cut elsewhere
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

/// Everything a user could make of the tokens that a resolver gives them.
#[tokio::test(flavor = "multi_thread")]
async fn a_resolvers_token_opens_only_what_it_was_given_for() -> Result<()> {
    use crate::{
        channel::{Channel, read_raw, write_raw},
        protocol::publisher::{From, Hello, To},
    };
    use cross_krb5::ClientCtx;
    use tokio::net::TcpStream;

    const WRITE: u32 = 0x04;
    let port = crate::testing::free_port();
    let perms = [("/app", "slpd"), ("/app/secret", "!s")];
    let _server = start(tls_cluster(&[port], &perms), 0).await;
    let cfg = tls_client(&[port])?;
    let auth = DesiredAuth::Tls { identity: None };
    let pb = publisher(&cfg, auth.clone()).await?;
    let (open, secret) = (Path::from("/app/open"), Path::from("/app/secret"));
    let _open = pb.publish(open.clone(), 1i64)?;
    let _secret = pb.publish(secret.clone(), 2i64)?;
    pb.flushed().await;
    let resolver = ResolverRead::new(cfg.clone(), auth);
    let (publishers, r) = resolver.resolve([open.clone(), secret.clone()]).await?;
    assert!(r[1].is_err(), "the resolver gave out a token for {secret}");
    let r = r[0].as_ref().unwrap();
    assert_eq!(r.permissions & WRITE, 0);
    let me = publishers.values().next().unwrap().user_info.clone().unwrap();
    let real = (open.clone(), r.timestamp, r.permissions, r.publishers[0].token.clone());
    let (_, time, perm, token) = real.clone();
    let cases = [
        (real, true),
        ((secret.clone(), time, perm, token.clone()), false),
        ((Path::from("/app"), time, perm, token.clone()), false),
        ((open.clone(), time, perm | WRITE, token.clone()), false),
        ((open.clone(), time + 1, perm, token.clone()), false),
        ((open.clone(), time - 1, perm, token), false),
        ((open, time, perm, me.token.clone()), false),
        ((secret, time, perm, me.token), false),
    ];
    for ((path, timestamp, permissions, token), ok) in cases {
        let mut con = TcpStream::connect(pb.addr()).await?;
        write_raw(&mut con, &3u64).await?;
        assert_eq!(read_raw::<u64, _, 1024>(&mut con).await?, 3);
        write_raw(&mut con, &Hello::Local(None)).await?;
        let _ = read_raw::<Hello, _, 1024>(&mut con).await?;
        let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
        let what = format!("{path} at {timestamp} with {permissions:x}");
        let resolver = r.resolver;
        con.send_one(&To::Subscribe { path, resolver, timestamp, permissions, token })
            .await?;
        loop {
            match time::timeout(TO, con.receive::<From>()).await?? {
                From::Heartbeat => (),
                From::Subscribed(..) if ok => break,
                From::Denied(_) if !ok => break,
                m => panic!("{what}: {m:?}"),
            }
        }
    }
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
    let r = time::timeout(Duration::from_secs(20), resolver.list(Path::from("/"))).await;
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
            .subscribe_nondurable_one(own_path("identity"), Some(Duration::from_secs(5)))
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
