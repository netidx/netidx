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
    resolver_client::{
        ChangeTracker, DesiredAuth, PublisherKey, ResolverRead, ResolverWrite,
    },
    resolver_server::{
        Server,
        config::{Config as ServerConfig, ReadGate, file as sfile},
    },
    testing::free_port,
};
use anyhow::Result;
use arcstr::{ArcStr, literal};
use cross_krb5::ClientCtx;
#[cfg(unix)]
use parking_lot::Mutex;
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
            .addrs(addrs.iter().map(|a| (*a, cfile::Auth::Anonymous)).collect::<Vec<_>>())
            .default_auth(DefaultAuthMech::Anonymous)
            .build()
            .unwrap(),
    )
    .unwrap()
}

fn writer(cfg: ClientConfig, port: u16) -> ResolverWrite {
    ResolverWrite::new(cfg, DesiredAuth::Anonymous, addr(port), PublisherPriority::Normal)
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
    let mut con = connect(server, &ClientHello::ReadOnly(AuthRead::Anonymous)).await?;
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
                        tokio::io::copy_bidirectional(&mut client, &mut server).await?;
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
        std::fs::set_permissions(&cmd, std::fs::Permissions::from_mode(0o755)).unwrap();
        t
    }

    fn set(&self, groups: &str) {
        let out = format!("uid=1000(user) gid=1000(user) groups=1000(user){groups}\n");
        std::fs::write(self.0.path().join("out"), out).unwrap();
    }

    fn fail(&self) {
        std::fs::remove_file(self.0.path().join("out")).unwrap();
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
    for_staff(m)
}

/// A resolver that lets only the group staff do anything.
#[cfg(unix)]
fn for_staff(member: sfile::MemberServer) -> sfile::Config {
    let mut cfg = cluster(vec![member]);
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

/// An id map daemon that says who is in the group staff, and when that changes.
#[cfg(unix)]
struct IdMapDaemon {
    dir: tempfile::TempDir,
    says: Arc<Mutex<&'static str>>,
    watchers: tokio::net::UnixListener,
}

#[cfg(unix)]
impl IdMapDaemon {
    const STAFF: &str = "uid=1(user) gid=1(user) groups=1(user),50(staff)";
    const NOT_STAFF: &str = "uid=1(user) gid=1(user) groups=1(user)";
    const BROKEN: &str = "";

    fn new() -> Result<IdMapDaemon> {
        use tokio::{
            io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
            net::UnixListener,
        };
        let dir = tempfile::tempdir()?;
        let sock = dir.path().join("sock");
        let questions = UnixListener::bind(&sock)?;
        let watchers = UnixListener::bind(crate::utils::id_map_control_socket(&sock))?;
        let says = Arc::new(Mutex::new(Self::STAFF));
        task::spawn({
            let says = says.clone();
            async move {
                while let Ok((con, _)) = questions.accept().await {
                    let mut con = BufReader::new(con);
                    let _ = con.read_line(&mut String::new()).await;
                    let answer = *says.lock();
                    let _ = con.write_all(answer.as_bytes()).await;
                }
            }
        });
        Ok(IdMapDaemon { dir, says, watchers })
    }

    fn member(&self, port: u16) -> sfile::MemberServer {
        let sock = self.dir.path().join("sock");
        let mut m = tls_member_id_map(port, ArcStr::from(sock.to_str().unwrap()));
        m.id_map_type = sfile::IdMapType::Socket;
        m.id_map_timeout = Some(3600);
        m
    }

    async fn change(
        &self,
        watcher: &mut tokio::net::UnixStream,
        says: &'static str,
    ) -> Result<()> {
        *self.says.lock() = says;
        Ok(tokio::io::AsyncWriteExt::write_all(watcher, b"changed\n").await?)
    }
}

/// The same, but the id map says that it changed, long before an answer goes stale.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_revoked_group_is_revoked_once_the_id_map_says_so() -> Result<()> {
    time::timeout(TO, async {
        let map = IdMapDaemon::new()?;
        let port = free_port();
        let _server = start(for_staff(map.member(port))).await;
        let (mut watcher, _) = map.watchers.accept().await?;
        let cfg = tls_client(&[port])?;
        let r = ResolverRead::new(cfg.clone(), TLS);
        let w = owned_writer(&cfg).await?;
        w.publish([p("/before")]).await?;
        assert!(r.resolve([p("/x")]).await?.1[0].is_ok());
        map.change(&mut watcher, IdMapDaemon::NOT_STAFF).await?;
        while r.resolve([p("/x")]).await?.1[0].is_ok()
            || w.publish([p("/after")]).await.is_ok()
        {
            time::sleep(Duration::from_millis(100)).await
        }
        map.change(&mut watcher, IdMapDaemon::STAFF).await?;
        while r.resolve([p("/x")]).await?.1[0].is_err() {
            time::sleep(Duration::from_millis(100)).await
        }
        Ok(())
    })
    .await?
}

/// Its groups decide whether it is served, though it says nothing after they change.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_publisher_that_left_a_group_is_not_served() -> Result<()> {
    time::timeout(TO, async {
        let map = IdMapDaemon::new()?;
        let port = free_port();
        let mut server_cfg = for_staff(map.member(port));
        let root = server_cfg.perms.0.get_mut("/").unwrap();
        root.insert(literal!("user"), literal!("sl"));
        let _server = start(server_cfg).await;
        let (mut watcher, _) = map.watchers.accept().await?;
        let cfg = tls_client(&[port])?;
        let w = owned_writer(&cfg).await?;
        w.publish([p("/x")]).await?;
        drop(w);
        let r = ResolverRead::new(cfg, TLS);
        for (says, served) in [
            (IdMapDaemon::NOT_STAFF, 0),
            (IdMapDaemon::STAFF, 1),
            (IdMapDaemon::NOT_STAFF, 0),
            (IdMapDaemon::STAFF, 1),
        ] {
            map.change(&mut watcher, says).await?;
            while publishers(&r, "/x").await.len() != served {
                time::sleep(Duration::from_millis(50)).await
            }
        }
        Ok(())
    })
    .await?
}

/// What a publisher has stays while the id map can't answer for it.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_publisher_is_served_while_the_id_map_is_down() -> Result<()> {
    time::timeout(TO, async {
        let map = IdMapDaemon::new()?;
        let port = free_port();
        let mut server_cfg = for_staff(map.member(port));
        // anonymous readers don't need the id map
        let root = server_cfg.perms.0.get_mut("/").unwrap();
        root.insert(literal!(""), literal!("sl"));
        let _server = start(server_cfg).await;
        let (mut watcher, _) = map.watchers.accept().await?;
        let cfg = tls_client(&[port])?;
        let w = owned_writer(&cfg).await?;
        w.publish([p("/x")]).await?;
        drop(w);
        let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
        map.change(&mut watcher, IdMapDaemon::BROKEN).await?;
        time::sleep(Duration::from_secs(1)).await;
        assert_eq!(publishers(&r, "/x").await.len(), 1);
        map.change(&mut watcher, IdMapDaemon::NOT_STAFF).await?;
        while !publishers(&r, "/x").await.is_empty() {
            time::sleep(Duration::from_millis(50)).await
        }
        Ok(())
    })
    .await?
}

/// Whoever is connected is cut off while the id map can't answer for them, but what they
/// published stays, and they come back by themselves.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_id_map_that_is_down_refuses_who_is_connected() -> Result<()> {
    time::timeout(TO, async {
        let port = free_port();
        let map = IdMap::new(",50(staff)");
        let _server = start(staff_cfg(port, &map, 1)).await;
        let cfg = tls_client(&[port])?;
        let r = ResolverRead::new(cfg.clone(), TLS);
        let w = owned_writer(&cfg).await?;
        w.publish([p("/before")]).await?;
        assert!(r.resolve([p("/before")]).await?.1[0].is_ok());
        map.fail();
        time::sleep(Duration::from_millis(1500)).await;
        let (read, write) =
            futures::future::join(r.resolve([p("/before")]), w.publish([p("/x")])).await;
        assert_eq!(
            (read.is_ok(), write.is_ok()),
            (false, false),
            "may still (read, write)"
        );
        map.set(",50(staff)");
        for path in ["/before", "/x"] {
            loop {
                if let Ok((_, found)) = r.resolve([p(path)]).await
                    && !found[0].as_ref().unwrap().publishers.is_empty()
                {
                    break;
                }
                time::sleep(Duration::from_millis(200)).await
            }
        }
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
        let mut other =
            super::tls_fixture::TlsFixture::shared().subscriber_client_config();
        other.addrs[0].0 = addr(port);
        other.detach();
        let other = ResolverRead::new(other, TLS);
        let other = task::spawn(async move { other.resolve([p("/x")]).await.is_ok() });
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

/// The columns of a table are names under its rows.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_does_not_name_what_is_denied() -> Result<()> {
    time::timeout(TO, async {
        let port = free_port();
        let perms = [
            ("/app", "swlp"),
            ("/app/secret", "!sl"),
            ("/open", "swlp"),
            ("/open/x/a", "!sl"),
        ];
        let _server = start(tls_cluster(&[port], &perms)).await;
        let cfg = tls_client(&[port])?;
        let w = owned_writer(&cfg).await?;
        w.publish([p("/app/x/a"), p("/app/secret/hidden"), p("/open/x/a")]).await?;
        let r = ResolverRead::new(cfg, TLS);
        assert!(r.list(p("/app/secret")).await.is_err());
        assert!(r.table(p("/app")).await.is_err());
        assert_eq!(r.list(p("/app")).await?.len(), 2);
        for (table, col) in [("/app/x", None), ("/open", Some("a"))] {
            let t = r.table(p(table)).await?;
            assert_eq!(t.rows.len(), 1, "{table}");
            assert_eq!(t.cols.first().map(|(c, _)| c.as_ref()), col, "{table}");
        }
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
            stalled
                .push(connect(addr(port), &ClientHello::ReadOnly(AuthRead::Tls)).await?);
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
                let _ = time::timeout(Duration::from_secs(3), con.receive::<FromRead>())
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
            let to = SocketAddr::from(([127, 0, 1 + round, (i % 200) as u8 + 1], port));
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

async fn publishers(r: &ResolverRead, path: &str) -> Vec<SocketAddr> {
    let (publishers, mut found) = r.resolve([p(path)]).await.unwrap();
    let found = found.pop().unwrap().unwrap();
    let key = |id| PublisherKey::new(found.resolver, id);
    found.publishers.iter().map(|r| publishers[&key(r.id)].addr).collect()
}

/// A publisher that may no longer publish what it has.
#[tokio::test(flavor = "multi_thread")]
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
        assert_eq!(publishers(&r, "/x").await, [], "may not publish /x");
        // what it has comes back with the right to publish it
        server.reload(&tls_cluster(&[port], &[("/", "swlpd")])).await?;
        assert_eq!(publishers(&r, "/x").await.len(), 1);
        // but not what it was refused since, which it doesn't think it has
        server.reload(&tls_cluster(&[port], &[("/", "swl")])).await?;
        assert!(w.publish([p("/x")]).await.is_err());
        server.reload(&tls_cluster(&[port], &[("/", "swlpd")])).await?;
        assert_eq!(publishers(&r, "/x").await, [], "was refused");
        w.publish([p("/x")]).await?;
        assert_eq!(publishers(&r, "/x").await.len(), 1);
        Ok(())
    })
    .await?
}

/// Each publisher of a path is judged by its own rights, someone unknown by those of
/// anonymous users.
#[tokio::test(flavor = "multi_thread")]
async fn only_the_publisher_that_lost_its_right_is_not_served() -> Result<()> {
    time::timeout(TO, async {
        let port = free_port();
        let perms = |user: &str| {
            let mut cfg = tls_cluster(&[port], &[("/", user)]);
            let root = cfg.perms.0.get_mut("/").unwrap();
            root.insert(literal!(""), literal!("slpd"));
            cfg
        };
        let server = start(perms("swlpd")).await;
        let cfg = tls_client(&[port])?;
        let known = owned_writer(&cfg).await?;
        let unknown = writer(cfg.clone(), 1);
        for w in [&known, &unknown] {
            w.publish([p("/x")]).await?;
            w.publish_default([p("/d")]).await?;
        }
        let r = ResolverRead::new(cfg, TLS);
        for path in ["/x", "/d/y"] {
            assert_eq!(publishers(&r, path).await.len(), 2, "{path}");
        }
        server.reload(&perms("swl")).await?;
        for path in ["/x", "/d/y"] {
            assert_eq!(publishers(&r, path).await, [addr(1)], "{path}");
        }
        Ok(())
    })
    .await?
}

/// Nobody publishes it again: the client finds out by itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_path_is_published_once_it_may_be() -> Result<()> {
    time::timeout(TO, async {
        let port = free_port();
        let perms = |user: &str| {
            let mut cfg = tls_cluster(&[port], &[("/", user)]);
            cfg.member_servers[0].writer_ttl = 2;
            cfg
        };
        let server = start(perms("swl")).await;
        let cfg = tls_client(&[port])?;
        let w = owned_writer(&cfg).await?;
        assert!(w.publish([p("/x")]).await.is_err());
        assert!(w.publish_default([p("/d")]).await.is_err());
        server.reload(&perms("swlpd")).await?;
        let r = ResolverRead::new(cfg, TLS);
        for path in ["/x", "/d/y"] {
            while publishers(&r, path).await.is_empty() {
                time::sleep(Duration::from_millis(100)).await
            }
        }
        Ok(())
    })
    .await?
}

/// Take over the connection of the publisher at `write_addr`, whose secret is `secret`.
#[cfg(unix)]
async fn reuse(
    cfg: &ClientConfig,
    write_addr: SocketAddr,
    secret: u128,
) -> Result<Channel> {
    use crate::{protocol::resolver::AuthChallenge, tls::CachedConnector};
    let hello = ClientHello::WriteOnly(ClientHelloWrite {
        write_addr,
        auth: AuthWrite::Reuse,
        priority: PublisherPriority::Normal,
    });
    let con = connect(cfg.addrs[0].0, &hello).await?;
    let tls = CachedConnector::new(cfg.tls.clone().unwrap());
    let name = "resolver.example.com".try_into()?;
    let con = tls.load("resolver.example.com")?.connect(name, con).await?;
    let mut con = Channel::new::<ClientCtx, _>(None, con);
    let c: AuthChallenge = con.receive().await?;
    let answer = crate::utils::make_sha3_token([
        &c.challenge.to_be_bytes()[..],
        &secret.to_be_bytes()[..],
    ]);
    con.send_one(&answer).await?;
    con.receive::<ServerHelloWrite>().await?;
    Ok(con)
}

/// Someone taken out of a group while connected, or before connecting again, who only
/// ever sends heartbeats.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_publisher_that_left_a_group_is_not_served() -> Result<()> {
    time::timeout(TO, async {
        for connected in [true, false] {
            let port = free_port();
            let map = IdMap::new(",50(staff)");
            let mut server_cfg = staff_cfg(port, &map, 1);
            let root = server_cfg.perms.0.get_mut("/").unwrap();
            root.insert(literal!("user"), literal!("sl"));
            let _server = start(server_cfg).await;
            let cfg = tls_client(&[port])?;
            let w = owned_writer(&cfg).await?;
            w.publish([p("/x")]).await?;
            let secret = *w.secrets().read().values().next().unwrap();
            drop(w);
            let r = ResolverRead::new(cfg.clone(), TLS);
            let write_addr = publishers(&r, "/x").await[0];
            let mut con = match connected {
                true => Some(reuse(&cfg, write_addr, secret).await?),
                false => None,
            };
            map.set("");
            // twice as long as an answer may be cached
            for _ in 0..8 {
                time::sleep(Duration::from_millis(250)).await;
                if let Some(con) = &mut con {
                    con.send_one(&ToWrite::Heartbeat).await?
                }
            }
            if !connected {
                con = Some(reuse(&cfg, write_addr, secret).await?);
            }
            assert_eq!(publishers(&r, "/x").await, [], "connected: {connected}");
            drop(con)
        }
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
                .unwrap_or_else(|_| panic!("asked: {full}, 4 ttls later still held"))?;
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
