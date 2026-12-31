//! Tests from the 2026-12 review.
use super::*;
use crate::{
    InternalOnly,
    channel::{self as chan, Channel},
    protocol::publisher::{From as F, Hello, To},
    publisher::PublishFlags,
    resolver_client::ResolverRead,
    subscriber::{Event as SEvent, UpdatesFlags},
};
use bytes::Bytes;
use cross_krb5::ClientCtx;
use smallvec::smallvec;
use tokio::{net::TcpStream, time};

const TO: Duration = Duration::from_secs(10);
const SHORT: Duration = Duration::from_secs(3);

fn p(s: &str) -> Path {
    Path::from(String::from(s))
}

/// A client that speaks the protocol by hand
async fn raw(pb: &Publisher, hello: Hello) -> Result<Channel> {
    let mut con = TcpStream::connect(pb.addr()).await?;
    chan::write_raw(&mut con, &3u64).await?;
    chan::read_raw::<u64, _, 1024>(&mut con).await?;
    chan::write_raw(&mut con, &hello).await?;
    let _: Hello = chan::read_raw::<_, _, 8124>(&mut con).await?;
    Ok(Channel::new::<ClientCtx, TcpStream>(None, con))
}

fn sub(path: &str) -> To {
    To::Subscribe {
        path: p(path),
        resolver: "127.0.0.1:1".parse().unwrap(),
        timestamp: 0,
        permissions: 0,
        token: Bytes::new(),
    }
}

async fn next(con: &mut Channel) -> Result<F> {
    loop {
        match time::timeout(TO, con.receive::<F>()).await?? {
            F::Heartbeat => (),
            m => break Ok(m),
        }
    }
}

async fn subscribe_raw(con: &mut Channel, path: &str) -> Result<Id> {
    con.send_one(&sub(path)).await?;
    match next(con).await? {
        F::Subscribed(_, id, _) => Ok(id),
        m => bail!("unexpected {m:?}"),
    }
}

async fn publishers(r: &ResolverRead, path: &str) -> usize {
    let (_, mut res) = r.resolve(iter::once(p(path))).await.unwrap();
    res.pop().unwrap().unwrap().publishers.len()
}

#[tokio::test]
async fn a_default_replaced_at_once_stays_published() -> Result<()> {
    let env = InternalOnly::new().await?;
    let (pb, r) = (env.publisher(), env.subscriber().resolver());
    let h = pb.publish_default(p("/d"))?;
    pb.flushed().await;
    assert_eq!(publishers(&r, "/d/x").await, 1);
    drop(h);
    let _h = pb.publish_default(p("/d"))?;
    pb.flushed().await;
    assert_eq!(publishers(&r, "/d/x").await, 1, "the resolver lost the default");
    Ok(())
}

#[tokio::test]
async fn a_default_where_a_value_was_does_not_keep_the_value() -> Result<()> {
    let env = InternalOnly::new().await?;
    let (pb, r) = (env.publisher(), env.subscriber().resolver());
    let v = pb.publish(p("/p"), 1)?;
    pb.flushed().await;
    drop(v);
    let h = pb.publish_default(p("/p"))?;
    pb.flushed().await;
    drop(h);
    pb.flushed().await;
    assert_eq!(pb.id("/p"), None);
    assert_eq!(publishers(&r, "/p").await, 0, "the resolver still has /p");
    Ok(())
}

async fn routes_to(defaults: &[&str], path: &str) -> Result<Option<Path>> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let mut hs = vec![];
    for d in defaults {
        hs.push(pb.publish_default(p(d))?);
    }
    pb.flushed().await;
    let n = publishers(&env.subscriber().resolver(), path).await;
    println!("the resolver gives {n} publishers for {path} with defaults {defaults:?}");
    let mut con = raw(pb, Hello::Anonymous).await?;
    con.send_one(&sub(path)).await?;
    let path = hs[0].path.clone();
    let other = hs[1].path.clone();
    let (h0, h1) = hs.split_at_mut(1);
    tokio::select! {
        r = h0[0].next() => { println!("{:?} -> {path}", r.map(|r| r.0)); Ok(Some(path)) },
        r = h1[0].next() => { println!("{:?} -> {other}", r.map(|r| r.0)); Ok(Some(other)) },
        m = next(&mut con) => { println!("client got {m:?}"); Ok(None) },
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nested_default_does_not_hide_its_parent() -> Result<()> {
    assert_eq!(routes_to(&["/a", "/a/b"], "/a/c").await?, Some(p("/a")));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_beside_another_does_not_hide_it() -> Result<()> {
    assert_eq!(routes_to(&["/db", "/db-old"], "/db/x").await?, Some(p("/db")));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_default_gets_only_paths_under_it() -> Result<()> {
    assert_eq!(routes_to(&["/", "/foo"], "/foobar").await?, Some(p("/")));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_value_at_an_advertised_path_tells_its_subscribers() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let h = pb.publish_default(p("/d"))?;
    h.advertise(p("/d/x"))?;
    let v = pb.publish(p("/d/x"), 1)?;
    pb.flushed().await;
    let s = env.subscriber().subscribe_nondurable_one(p("/d/x"), Some(TO)).await?;
    let (tx, mut rx) = mpsc::channel(10);
    s.updates(UpdatesFlags::empty(), tx);
    drop(v);
    let r = time::timeout(SHORT, rx.next()).await;
    assert_eq!(pb.id("/d/x"), None);
    assert!(
        r.is_ok(),
        "value dropped {SHORT:?} ago, no Unsubscribed, last is still {:?}",
        s.last()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn batches_arrive_in_commit_order() -> Result<()> {
    const THREADS: u64 = 4;
    const ROUNDS: u64 = 20_000;
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let v = Arc::new(pb.publish(p("/v"), 0u64)?);
    pb.flushed().await;
    let mut con = raw(&pb, Hello::Anonymous).await?;
    subscribe_raw(&mut con, "/v").await?;
    let barrier = Arc::new(tokio::sync::Barrier::new(THREADS as usize + 1));
    for t in 0..THREADS {
        let (pb, v, barrier) = (pb.clone(), v.clone(), barrier.clone());
        task::spawn(async move {
            for i in 0..ROUNDS {
                barrier.wait().await;
                let mut b = pb.start_batch();
                v.update(&mut b, i * THREADS + t + 1);
                b.commit(None).await;
                barrier.wait().await;
            }
        });
    }
    let mut stale = 0;
    let mut first = None;
    for i in 0..ROUNDS {
        barrier.wait().await;
        barrier.wait().await;
        let mut last = Value::Null;
        for _ in 0..THREADS {
            match next(&mut con).await? {
                F::Update(_, v) => last = v,
                m => bail!("unexpected {m:?}"),
            }
        }
        let current = pb.current(&v.id()).unwrap();
        if last != current {
            stale += 1;
            first.get_or_insert((i, last, current));
        }
    }
    assert_eq!(
        stale, 0,
        "of {ROUNDS} rounds, the subscriber ended on a value that is not current; \
         first (round, subscriber has, publisher has) {first:?}"
    );
    Ok(())
}

/// Subscribe to values too big for the socket and then never read
async fn stalled(pb: &Publisher, n: usize) -> Result<(Channel, Vec<Val>)> {
    let big = Bytes::from(vec![0u8; 4 * 1024 * 1024]);
    let mut vals = vec![];
    for i in 0..n {
        vals.push(pb.publish(p(&format!("/big/{i}")), Value::from(big.clone()))?);
    }
    pb.flushed().await;
    let mut con = raw(pb, Hello::Anonymous).await?;
    for i in 0..n {
        con.send_one(&sub(&format!("/big/{i}"))).await?;
        time::timeout(TO, pb.wait_client(vals[i].id())).await?;
    }
    Ok((con, vals))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_subscriber_does_not_stop_publishing() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let (_con, mut vals) = stalled(&pb, 20).await?;
    while let Some(v) = vals.pop() {
        drop(v);
        let r = time::timeout(TO, pb.flushed()).await;
        assert!(r.is_ok(), "publishing is stuck with {} of 20 values left", vals.len());
    }
    let v = pb.publish(p("/new"), 1)?;
    time::timeout(TO, pb.flushed()).await?;
    let r = env.subscriber().resolver();
    assert_eq!(publishers(&r, "/new").await, 1);
    assert_eq!(publishers(&r, "/big/0").await, 0);
    assert_eq!(pb.clients(), 1);
    let weak = pb.downgrade();
    drop((v, pb));
    time::timeout(TO, async {
        while weak.upgrade().is_some() {
            time::sleep(Duration::from_millis(10)).await
        }
    })
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_value_is_unsubscribed_with_nothing_else_to_send() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(p("/v"), 0)?;
    pb.flushed().await;
    let mut con = raw(pb, Hello::Anonymous).await?;
    let id = subscribe_raw(&mut con, "/v").await?;
    drop(v);
    match next(&mut con).await? {
        F::Unsubscribed(i) => assert_eq!(i, id),
        m => bail!("unexpected {m:?}"),
    }
    Ok(())
}

/// Commit with a one second timeout until a client that stopped reading is gone
async fn cuts_off_stalled(pb: &Publisher, val: &Val) -> Result<()> {
    for i in 0..20 {
        let mut b = pb.start_batch();
        val.update(&mut b, i);
        let r = time::timeout(TO, b.commit(Some(Duration::from_secs(1)))).await;
        assert!(r.is_ok(), "commit {i} with a 1s timeout still waiting after {TO:?}");
        if pb.clients() == 0 {
            return Ok(());
        }
    }
    time::sleep(SHORT).await;
    assert_eq!(pb.clients(), 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_timeout_cuts_off_a_stalled_client() -> Result<()> {
    let env = InternalOnly::new().await?;
    let (_con, vals) = stalled(env.publisher(), 20).await?;
    cuts_off_stalled(env.publisher(), &vals[0]).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_timeout_holds_after_a_value_is_dropped() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let (_con, mut vals) = stalled(pb, 20).await?;
    drop(vals.pop());
    pb.flushed().await;
    cuts_off_stalled(pb, &vals[0]).await
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_published_after_shutdown() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let r = env.subscriber().resolver();
    let mut vals = vec![];
    for i in 0..50_000 {
        vals.push(pb.publish(p(&format!("/many/{i}")), 0)?);
    }
    // the publish loop has taken those, and is waiting for the resolver
    while pb.0.lock().to_publish.len() > 0 {
        task::yield_now().await
    }
    let _late = pb.publish(p("/late"), 0)?;
    pb.shutdown().await;
    time::sleep(Duration::from_secs(1)).await;
    let (many, late) = (publishers(&r, "/many/0").await, publishers(&r, "/late").await);
    assert_eq!((many, late), (0, 0), "still in the resolver after shutdown (many, late)");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_advertised_after_shutdown() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let r = env.subscriber().resolver();
    let mut h = pb.publish_default(p("/d"))?;
    pb.flushed().await;
    let pb1 = pb.clone();
    pb.shutdown().await;
    h.advertise(p("/d/x"))?;
    pb1.flushed().await;
    let n = publishers(&r, "/d/x").await;
    let ended = time::timeout(SHORT, h.next()).await.is_ok();
    assert!(n == 0 && ended, "publishers of /d/x {n}, the default handle ended {ended}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_wakes_those_waiting_for_a_client() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let v = pb.publish(p("/v"), 0)?;
    let one = task::spawn({
        let (pb, id) = (pb.clone(), v.id());
        async move { pb.wait_client(id).await }
    });
    let any = task::spawn({
        let pb = pb.clone();
        async move { pb.wait_any_client().await }
    });
    time::sleep(Duration::from_millis(100)).await;
    pb.shutdown().await;
    let one = time::timeout(SHORT, one).await.is_ok();
    let any = time::timeout(SHORT, any).await.is_ok();
    assert!(one && any, "wait_client returned {one}, wait_any_client returned {any}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_writes_lets_go_of_the_channel() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    for stop in [false, true] {
        let v = pb.publish(p("/v"), 0)?;
        let (tx, mut rx) = mpsc::channel(10);
        pb.writes(v.id(), tx);
        if stop {
            pb.stop_writes(v.id());
        }
        drop(v);
        let ended = time::timeout(SHORT, rx.next()).await.is_ok();
        let held = pb.0.lock().on_write_chans.len();
        assert!(ended, "stop_writes {stop}: the channel never ends, {held} held");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_given_twice_gets_a_write_once() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(p("/v"), 0)?;
    let (tx, mut rx) = mpsc::channel(10);
    pb.writes(v.id(), tx.clone());
    pb.writes(v.id(), tx);
    pb.flushed().await;
    let s = env.subscriber().subscribe_nondurable_one(p("/v"), Some(TO)).await?;
    s.write(Value::from(1));
    let batch = time::timeout(TO, rx.next()).await?.unwrap();
    assert_eq!(batch.len(), 1, "one write arrived {} times", batch.len());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_subscription_does_not_get_what_came_before_it() -> Result<()> {
    const N: usize = 60;
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let v = pb.publish(p("/v"), Value::Null)?;
    pb.flushed().await;
    let id = v.id();
    let mut con = raw(&pb, Hello::Anonymous).await?;
    subscribe_raw(&mut con, "/v").await?;
    let pad = "x".repeat(1024 * 1024);
    let commits = task::spawn({
        let pb = pb.clone();
        async move {
            for i in 0..N {
                let mut b = pb.start_batch();
                v.update(&mut b, format!("{i:04}{pad}"));
                b.commit(None).await;
            }
            v
        }
    });
    // let the updates back up, then drop the subscription and make a new one
    time::sleep(Duration::from_secs(1)).await;
    con.queue_send(&To::Unsubscribe(id))?;
    con.queue_send(&sub("/v"))?;
    con.flush().await?;
    time::sleep(Duration::from_secs(1)).await;
    let mut got: Vec<usize> = vec![];
    let mut joined = false;
    while got.last() != Some(&(N - 1)) {
        let v = match next(&mut con).await? {
            F::Subscribed(_, _, v) => {
                joined = true;
                v
            }
            F::Update(_, v) => v,
            F::Unsubscribed(_) => continue,
            m => bail!("unexpected {m:?}"),
        };
        if let (true, Value::String(s)) = (joined, v) {
            got.push(s[0..4].parse()?);
        }
    }
    commits.await?;
    assert!(
        got.windows(2).all(|w| w[1] == w[0] + 1),
        "the new subscription got {:?}...",
        &got[0..8.min(got.len())]
    );
    Ok(())
}

/// The same with a real subscriber, whose first consumer has fallen behind
#[tokio::test(flavor = "multi_thread")]
async fn a_new_dval_does_not_go_back_in_time() -> Result<()> {
    const N: usize = 60;
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let v = pb.publish(p("/v"), "0000")?;
    pb.flushed().await;
    let (tx, rx) = mpsc::channel(1);
    let flags = UpdatesFlags::empty();
    let old = env.subscriber().subscribe_updates(p("/v"), [(flags, tx)]);
    time::timeout(TO, old.wait_subscribed()).await??;
    let pad = "x".repeat(1024 * 1024);
    let commits = task::spawn(async move {
        for i in 0..N {
            let mut b = pb.start_batch();
            v.update(&mut b, format!("{i:04}{pad}"));
            b.commit(None).await;
        }
        v
    });
    time::sleep(Duration::from_secs(1)).await;
    drop((old, rx));
    let (tx, mut rx) = mpsc::channel(1000);
    let _new = env.subscriber().subscribe_updates(p("/v"), [(flags, tx)]);
    let mut got: Vec<usize> = vec![];
    while got.last() != Some(&(N - 1)) {
        let batch = time::timeout(TO, rx.next()).await?.unwrap();
        for (_, e) in batch.iter() {
            if let SEvent::Update(Value::String(s)) = e {
                got.push(s[0..4].parse()?)
            }
        }
    }
    commits.await?;
    assert!(got.windows(2).all(|w| w[1] == w[0] + 1), "the new Dval got {got:?}");
    Ok(())
}

/// Worse than out of order: nothing comes after the old updates to put it right
#[tokio::test(flavor = "multi_thread")]
async fn a_new_dval_ends_on_the_current_value() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let v = Arc::new(pb.publish(p("/v"), "0000")?);
    pb.flushed().await;
    let (tx, rx) = mpsc::channel(1);
    let flags = UpdatesFlags::empty();
    let old = env.subscriber().subscribe_updates(p("/v"), [(flags, tx)]);
    time::timeout(TO, old.wait_subscribed()).await??;
    // update until the client is so far behind that a commit has to wait
    let pad = "x".repeat(1024 * 1024);
    let mut waiting = vec![];
    for i in 0..100 {
        let mut b = pb.start_batch();
        v.update(&mut b, format!("{i:04}{pad}"));
        let mut commit = Box::pin(b.commit(None));
        if time::timeout(Duration::from_millis(100), &mut commit).await.is_err() {
            waiting.push(commit);
            break;
        }
    }
    assert_eq!(waiting.len(), 1);
    drop(old);
    while pb.subscribed_len(&v.id()) > 0 {
        time::sleep(Duration::from_millis(10)).await
    }
    let mut b = pb.start_batch();
    v.update(&mut b, "9999");
    b.commit(None).await;
    let (tx, mut rx1) = mpsc::channel(1000);
    let new = env.subscriber().subscribe_updates(p("/v"), [(flags, tx)]);
    time::timeout(TO, pb.wait_client(v.id())).await?;
    // the old consumer goes away, and the connection moves again
    drop(rx);
    let mut got: Vec<usize> = vec![];
    while let Ok(Some(batch)) = time::timeout(SHORT, rx1.next()).await {
        for (_, e) in batch.iter() {
            if let SEvent::Update(Value::String(s)) = e {
                got.push(s[0..4].parse()?)
            }
        }
    }
    let last = match new.last() {
        SEvent::Update(Value::String(s)) => s[0..4].to_string(),
        e => format!("{e:?}"),
    };
    let current = pb.current(&v.id()).unwrap();
    assert_eq!(
        Value::from(last.clone()),
        current,
        "{SHORT:?} after the last update the Dval has {last}, it got {got:?}"
    );
    Ok(())
}

/// A publisher that wants tokens, and a resolver secret to sign them with
async fn secured() -> Result<(InternalOnly, Publisher, SocketAddr, u128)> {
    let env = InternalOnly::new().await?;
    let pb = Publisher::new(
        env.cfg(),
        DesiredAuth::Local,
        BindCfg::Local,
        PublisherPriority::Normal,
        768,
        3,
    )
    .await?;
    let resolver: SocketAddr = "127.0.0.1:1".parse()?;
    let secret = 42u128;
    pb.0.lock().resolver.secrets().write().insert(resolver, secret);
    Ok((env, pb, resolver, secret))
}

fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn signed(path: &str, resolver: SocketAddr, secret: u128, perms: Permissions) -> To {
    let timestamp = now();
    let permissions = perms.bits();
    let token = crate::utils::make_sha3_token([
        &secret.to_be_bytes()[..],
        &timestamp.to_be_bytes()[..],
        &permissions.to_be_bytes()[..],
        path.as_bytes(),
    ]);
    To::Subscribe { path: p(path), resolver, timestamp, permissions, token }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_can_not_reword_or_keep_its_groups() -> Result<()> {
    let (_env, pb, resolver, secret) = secured().await?;
    let mut real = UserInfo {
        name: "eve".into(),
        primary_group: "users".into(),
        groups: smallvec!["not-admin".into()],
        resolver,
        token: Bytes::new(),
    };
    let now = now();
    real.sign(secret, now);
    let mut old = real.clone();
    old.sign(secret, now - 310);
    let forged =
        UserInfo { groups: smallvec!["not-".into(), "admin".into()], ..real.clone() };
    let root = UserInfo {
        name: "e".into(),
        primary_group: "ve".into(),
        groups: smallvec!["users".into(), "not-admin".into()],
        ..real.clone()
    };
    for (info, ok) in [(real, true), (old, false), (forged, false), (root, false)] {
        let mut con = raw(&pb, Hello::Local(Some(info))).await?;
        // the publisher answers the hello before it looks at the user
        con.send_one(&signed("/none", resolver, secret, Permissions::SUBSCRIBE)).await?;
        assert!(matches!(next(&mut con).await?, F::NoSuchValue(_)));
        let user = {
            let t = pb.0.lock();
            t.clients
                .iter()
                .max_by_key(|(c, _)| **c)
                .and_then(|(_, c)| c.user.as_deref().cloned())
        };
        assert_eq!(user.is_some(), ok, "the publisher believes {user:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alias_does_not_take_away_write_permission() -> Result<()> {
    let (_env, pb, resolver, secret) = secured().await?;
    let v = pb.publish(p("/rw"), 0)?;
    pb.alias(v.id(), p("/ro"))?;
    let (tx, _rx) = mpsc::channel(10);
    pb.writes(v.id(), tx.clone());
    let mut con = raw(&pb, Hello::Local(None)).await?;
    let rw = Permissions::SUBSCRIBE | Permissions::WRITE;
    con.send_one(&signed("/rw", resolver, secret, rw)).await?;
    println!("{:?}", next(&mut con).await?);
    con.send_one(&signed("/ro", resolver, secret, Permissions::SUBSCRIBE)).await?;
    println!("{:?}", next(&mut con).await?);
    con.send_one(&To::Write(v.id(), true, Value::from(1), Default::default())).await?;
    let r = time::timeout(SHORT, con.receive::<F>()).await;
    if let Ok(Ok(F::WriteResult(_, r, _))) = r {
        panic!("the write to /rw was answered {r:?}")
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_can_not_destroy_what_it_is_not_subscribed_to() -> Result<()> {
    let (_env, pb, _, _) = secured().await?;
    let v = pb.publish_with_flags(PublishFlags::DESTROY_ON_IDLE, p("/v"), 0)?;
    let (tx, mut ev) = unbounded();
    pb.events(tx);
    // no credentials at all
    let mut con = raw(&pb, Hello::Anonymous).await?;
    con.send_one(&To::Unsubscribe(v.id())).await?;
    println!("{:?}", next(&mut con).await?);
    let mut events = vec![];
    while let Ok(e) = ev.try_recv() {
        events.push(e)
    }
    assert!(pb.id("/v").is_some(), "the value is gone, events {events:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_resolver_can_check_a_full_publisher() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = Publisher::new(
        env.cfg(),
        DesiredAuth::Local,
        BindCfg::Local,
        PublisherPriority::Normal,
        1,
        3,
    )
    .await?;
    let id: SocketAddr = "127.0.0.1:1".parse()?;
    pb.0.lock().resolver.secrets().write().insert(id, 42);
    async fn check(pb: &Publisher, id: SocketAddr) -> Result<()> {
        use crate::{
            pack::BoundedBytes,
            protocol::resolver::{AuthChallenge, HashMethod},
        };
        // what resolver_server::ownership_check does
        let con = TcpStream::connect(pb.addr()).await?;
        let mut con = Channel::new::<ClientCtx, TcpStream>(None, con);
        con.send_one(&3u64).await?;
        time::timeout(TO, con.receive::<u64>()).await??;
        con.send_one(&Hello::ResolverAuthenticate(id)).await?;
        let hash_method = HashMethod::Sha3_512;
        con.send_one(&AuthChallenge { hash_method, challenge: 7 }).await?;
        time::timeout(TO, con.receive::<BoundedBytes<4096>>()).await??;
        Ok(())
    }
    check(&pb, id).await?;
    while pb.clients() > 0 {
        time::sleep(Duration::from_millis(50)).await
    }
    let _con = raw(&pb, Hello::Anonymous).await?;
    let r = check(&pb, id).await;
    assert!(r.is_ok(), "with max_clients connected the check gets {r:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn ended_subscriptions_leave_nothing_behind() -> Result<()> {
    const N: usize = 1000;
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let mut con = raw(pb, Hello::Anonymous).await?;
    for i in 0..N {
        let v =
            pb.publish_with_flags(PublishFlags::DESTROY_ON_IDLE, p("/v"), i as u64)?;
        subscribe_raw(&mut con, "/v").await?;
        drop(v);
        match next(&mut con).await? {
            F::Unsubscribed(_) => (),
            m => bail!("unexpected {m:?}"),
        }
    }
    let t = pb.0.lock();
    let subscribed: usize = t.clients.values().map(|c| c.subscribed.len()).sum();
    let idle = t.destroy_on_idle.len();
    assert_eq!((t.by_id.len(), subscribed, idle), (0, 0, 0), "(values, client, idle)");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_alias_has_no_errors() -> Result<()> {
    let mut cfg = InternalOnly::new().await?.cfg();
    cfg.addrs[0].0.set_port(crate::testing::free_port());
    cfg.detach();
    let pb = PublisherBuilder::new(cfg).build().await?;
    let v = pb.publish(p("/v"), 0)?;
    pb.alias(v.id(), p("/a"))?;
    pb.flushed().await;
    time::sleep(Duration::from_millis(200)).await;
    assert!(!pb.publish_errors_for_path("/a").is_empty());
    pb.remove_alias(v.id(), &p("/a"));
    pb.flushed().await;
    let e = pb.publish_errors_for_path("/a");
    assert!(e.is_empty(), "/a is not published, its errors are {e}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_value_has_no_errors() -> Result<()> {
    const N: usize = 200;
    let mut cfg = InternalOnly::new().await?.cfg();
    cfg.addrs[0].0.set_port(crate::testing::free_port());
    cfg.detach();
    let pb = PublisherBuilder::new(cfg).build().await?;
    for i in 0..N {
        let v = pb.publish(p(&format!("/v/{i}")), 0)?;
        while pb.0.lock().to_publish.len() > 0 {
            task::yield_now().await
        }
        drop(v)
    }
    pb.flushed().await;
    time::sleep(Duration::from_millis(500)).await;
    let t = pb.0.lock();
    let (values, failing) = (t.by_id.len(), t.failing.len());
    assert_eq!((values, failing), (0, 0), "(values, paths said to be failing) after {N}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_advertisement_outlives_one_of_its_defaults() -> Result<()> {
    let env = InternalOnly::new().await?;
    let (pb, r) = (env.publisher(), env.subscriber().resolver());
    let _outer = pb.publish_default(p("/a"))?;
    let inner = pb.publish_default(p("/a/b"))?;
    _outer.advertise(p("/a/b/x"))?;
    inner.advertise(p("/a/b/x"))?;
    pb.flushed().await;
    drop(inner);
    pb.flushed().await;
    let l = r.list(p("/a/b")).await?;
    assert!(pb.0.lock().is_advertised(&p("/a/b/x")));
    assert!(l.contains(&p("/a/b/x")), "/a still advertises it, /a/b lists {l:?}");
    Ok(())
}

#[test]
fn a_publisher_can_be_dropped_outside_the_runtime() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (_env, pb) = rt.block_on(async {
        let env = InternalOnly::new().await.unwrap();
        let pb = PublisherBuilder::new(env.cfg()).build().await.unwrap();
        (env, pb)
    });
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(pb)));
    rt.block_on(async { drop(_env) });
    if let Err(e) = r {
        panic!("dropping the publisher panicked: {:?}", e.downcast_ref::<String>())
    }
}

/// Those that use this hold a process wide lock for ever if they fail, so run each alone
#[cfg(unix)]
fn finishes(f: impl FnOnce() + Send + 'static) -> bool {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        f();
        let _ = tx.send(());
    });
    rx.recv_timeout(SHORT).is_ok()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_authorization_that_owns_a_value_can_be_replaced() -> Result<()> {
    if !crate::test::alone(
        "publisher::review::an_authorization_that_owns_a_value_can_be_replaced",
        "",
    ) {
        return Ok(());
    }
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let denied = pb.publish(p("/denied"), 0)?;
    pb.set_extended_authorization(Box::new(move |_, id, _| id != denied.id()));
    let pb1 = pb.clone();
    let done = finishes(move || pb1.clear_extended_authorization());
    if !done {
        println!("clear_extended_authorization did not return in {SHORT:?}");
        std::process::exit(101)
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_authorization_can_ask_what_path_it_is_for() -> Result<()> {
    if !crate::test::alone(
        "publisher::review::an_authorization_can_ask_what_path_it_is_for",
        "",
    ) {
        return Ok(());
    }
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let _v = pb.publish(p("/v"), 0)?;
    pb.flushed().await;
    let weak = pb.downgrade();
    pb.set_extended_authorization(Box::new(move |_, id, _| {
        weak.upgrade().and_then(|pb| pb.path(id)).is_some()
    }));
    // nothing here may wait on the runtime, the deadlock can take it down too
    let s = env.subscriber().subscribe(p("/v"));
    std::thread::sleep(SHORT);
    let s = s.last();
    let pb1 = pb.clone();
    if !finishes(move || {
        pb1.clients();
    }) {
        println!("subscribe {s:?}, and clients() did not return in {SHORT:?}");
        std::process::exit(101)
    }
    assert!(matches!(s, SEvent::Update(_)), "the subscription is {s:?}");
    Ok(())
}

/// Fail this process, which must be the test's own, if the test hangs
#[cfg(unix)]
fn exit_if_stuck() {
    std::thread::spawn(|| {
        std::thread::sleep(3 * TO);
        println!("stuck");
        std::process::exit(101)
    });
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn an_authorization_that_owns_a_value_can_remove_itself() -> Result<()> {
    if !crate::test::alone(
        "publisher::review::an_authorization_that_owns_a_value_can_remove_itself",
        "",
    ) {
        return Ok(());
    }
    exit_if_stuck();
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let _v = pb.publish(p("/v"), 0)?;
    let owned = pb.publish(p("/owned"), 0)?;
    let weak = pb.downgrade();
    pb.set_extended_authorization(Box::new(move |_, id, _| {
        if let Some(pb) = weak.upgrade() {
            pb.clear_extended_authorization();
        }
        id != owned.id()
    }));
    let mut con = raw(&pb, Hello::Anonymous).await?;
    subscribe_raw(&mut con, "/v").await?;
    con.send_one(&sub("/owned")).await?;
    assert!(matches!(next(&mut con).await?, F::NoSuchValue(_)));
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_value_that_ends_during_its_authorization_is_not_served() -> Result<()> {
    if !crate::test::alone(
        "publisher::review::a_value_that_ends_during_its_authorization_is_not_served",
        "",
    ) {
        return Ok(());
    }
    exit_if_stuck();
    for replaced in [false, true] {
        let env = InternalOnly::new().await?;
        let pb = env.publisher().clone();
        let first = pb.publish(p("/v"), 1)?;
        let (first_id, vals) = (first.id(), Mutex::new((Some(first), None)));
        let weak = pb.downgrade();
        pb.set_extended_authorization(Box::new(move |_, id, _| {
            let mut vals = vals.lock();
            if id == first_id {
                vals.0 = None;
                if replaced {
                    vals.1 = weak.upgrade().and_then(|pb| pb.publish(p("/v"), 2).ok());
                }
            }
            true
        }));
        let mut con = raw(&pb, Hello::Anonymous).await?;
        con.send_one(&sub("/v")).await?;
        let r = next(&mut con).await?;
        assert!(matches!(r, F::NoSuchValue(_)), "replaced {replaced}, got {r:?}");
        assert!(pb.0.lock().clients.values().all(|c| c.subscribed.is_empty()));
        con.send_one(&sub("/v")).await?;
        match next(&mut con).await? {
            F::Subscribed(_, id, v) if replaced => {
                assert!(id != first_id && v == Value::from(2), "got {id:?} {v}")
            }
            F::NoSuchValue(_) if !replaced => (),
            m => bail!("replaced {replaced}, got {m:?}"),
        }
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_authorization_holds_up_only_its_own_client() -> Result<()> {
    if !crate::test::alone(
        "publisher::review::a_slow_authorization_holds_up_only_its_own_client",
        "",
    ) {
        return Ok(());
    }
    exit_if_stuck();
    let (_env, pb, resolver, secret) = secured().await?;
    let slow = pb.publish(p("/slow"), 0)?;
    let fast = pb.publish(p("/fast"), 0)?;
    let (tx_asked, mut asked) = mpsc::unbounded();
    let (answer, rx_answer) = std::sync::mpsc::channel::<()>();
    let (slow_id, rx_answer) = (slow.id(), Mutex::new(rx_answer));
    pb.set_extended_authorization(Box::new(move |_, id, _| {
        if id == slow_id {
            let _ = tx_asked.unbounded_send(());
            let _ = task::block_in_place(|| rx_answer.lock().recv());
        }
        true
    }));
    let signed = |path| signed(path, resolver, secret, Permissions::SUBSCRIBE);
    let mut waits = raw(&pb, Hello::Local(None)).await?;
    waits.send_one(&signed("/slow")).await?;
    time::timeout(TO, asked.next()).await?;
    let mut con = raw(&pb, Hello::Local(None)).await?;
    con.send_one(&signed("/fast")).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(_, id, _) if id == fast.id()));
    let mut batch = pb.start_batch();
    fast.update(&mut batch, 1);
    batch.commit(None).await;
    assert!(matches!(next(&mut con).await?, F::Update(id, _) if id == fast.id()));
    let secrets = pb.0.lock().resolver.secrets();
    assert!(secrets.try_write_for(SHORT).is_some(), "a new secret has to wait");
    drop(answer);
    assert!(matches!(next(&mut waits).await?, F::Subscribed(_, id, _) if id == slow_id));
    Ok(())
}

#[tokio::test]
async fn a_batch_channel_ends_when_its_senders_do() {
    let (tx, rx) = crate::batch_channel::channel::<u64>();
    let r = task::spawn(async move { rx.recv().await.map(|b| b.len()) });
    time::sleep(Duration::from_millis(100)).await;
    drop(tx);
    assert!(time::timeout(SHORT, r).await.is_ok(), "recv is still waiting");
}

/// The entry in the write client is keyed by path alone
#[tokio::test(flavor = "multi_thread")]
async fn a_value_at_a_defaults_base_does_not_replace_it() -> Result<()> {
    use crate::resolver_server::{
        Server,
        config::{Config as SConfig, file},
    };
    let port = crate::testing::free_port();
    let addr: SocketAddr = ([127, 0, 0, 1], port).into();
    let scfg = || {
        let m = file::MemberServerBuilder::default()
            .auth(file::Auth::Anonymous)
            .addr(addr)
            .bind_addr("127.0.0.1".parse().unwrap())
            .writer_ttl(2u64)
            .build()
            .unwrap();
        let c = file::ConfigBuilder::default().member_servers(vec![m]).build().unwrap();
        SConfig::from_file(c).unwrap()
    };
    let server = Server::new(scfg(), false, 0).await?;
    let mut cfg = InternalOnly::new().await?.cfg();
    cfg.addrs[0].0 = addr;
    cfg.detach();
    let pb = PublisherBuilder::new(cfg.clone()).build().await?;
    let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
    let _h = pb.publish_default(p("/d"))?;
    let _other = pb.publish(p("/other"), 0)?;
    let v = pb.publish(p("/d"), 0)?;
    pb.flushed().await;
    drop(v);
    pb.flushed().await;
    assert_eq!(publishers(&r, "/d/x").await, 1);
    drop(server);
    let deadline = time::Instant::now() + TO;
    let _server = loop {
        match Server::new(scfg(), false, 0).await {
            Ok(s) => break s,
            Err(e) if time::Instant::now() > deadline => bail!(e),
            Err(_) => time::sleep(Duration::from_millis(50)).await,
        }
    };
    let deadline = time::Instant::now() + Duration::from_secs(20);
    loop {
        let r = r.resolve(iter::once(p("/other"))).await;
        if let Ok((_, r)) = r
            && r[0].as_ref().map(|r| r.publishers.len()).unwrap_or(0) == 1
        {
            break;
        }
        if time::Instant::now() > deadline {
            bail!("/other never came back")
        }
        time::sleep(Duration::from_millis(100)).await
    }
    let n = publishers(&r, "/d/x").await;
    assert_eq!(n, 1, "after a resolver restart /other is back and the default is not");
    Ok(())
}

/// End to end, with tls: a full publisher, and a resolver that restarts
#[tokio::test(flavor = "multi_thread")]
async fn a_full_publisher_survives_a_resolver_restart() -> Result<()> {
    use crate::{
        resolver_server::{
            Server,
            config::{Config as SConfig, PMap, file},
        },
        test::tls_fixture::TlsFixture,
    };
    use arcstr::ArcStr;
    use std::collections::HashMap;
    let fix = TlsFixture::shared();
    let port = crate::testing::free_port();
    let addr: SocketAddr = ([127, 0, 0, 1], port).into();
    let scfg = || {
        let m = file::MemberServerBuilder::default()
            .auth(fix.resolver_auth())
            .addr(addr)
            .bind_addr("127.0.0.1".parse().unwrap())
            .id_map_command(TlsFixture::id_map_command())
            .writer_ttl(2u64)
            .build()
            .unwrap();
        let perms = HashMap::from_iter([(ArcStr::from("user"), ArcStr::from("swlpd"))]);
        let c = file::ConfigBuilder::default()
            .member_servers(vec![m])
            .perms(PMap(HashMap::from_iter([(ArcStr::from("/"), perms)])))
            .build()
            .unwrap();
        SConfig::from_file(c).unwrap()
    };
    async fn start(cfg: SConfig) -> Result<Server> {
        let deadline = time::Instant::now() + TO;
        loop {
            match Server::new(cfg.clone(), false, 0).await {
                Ok(s) => break Ok(s),
                Err(e) if time::Instant::now() > deadline => bail!(e),
                Err(_) => time::sleep(Duration::from_millis(50)).await,
            }
        }
    }
    async fn comes_up(r: &ResolverRead, wait: Duration) -> bool {
        let deadline = time::Instant::now() + wait;
        loop {
            if let Ok((_, r)) = r.resolve(iter::once(p("/app/v"))).await
                && r[0].as_ref().map(|r| r.publishers.len()).unwrap_or(0) == 1
            {
                break true;
            }
            if time::Instant::now() > deadline {
                break false;
            }
            time::sleep(Duration::from_millis(100)).await
        }
    }
    let server = start(scfg()).await?;
    let mut cfg = fix.publisher_client_config();
    cfg.addrs[0].0 = addr;
    cfg.detach();
    let auth = DesiredAuth::Tls { identity: None };
    let pb = PublisherBuilder::new(cfg.clone())
        .desired_auth(auth.clone())
        .bind_cfg(Some(BindCfg::Local))
        .max_clients(1)
        .build()
        .await?;
    let r = ResolverRead::new(cfg, auth);
    let v = pb.publish(p("/app/v"), 0)?;
    pb.flushed().await;
    assert!(comes_up(&r, TO).await);
    while pb.clients() > 0 {
        time::sleep(Duration::from_millis(50)).await
    }
    let con = raw(&pb, Hello::Anonymous).await?;
    drop(server);
    let _server = start(scfg()).await?;
    let full = comes_up(&r, Duration::from_secs(20)).await;
    let errors = pb.publish_errors(v.id());
    drop(con);
    let freed = comes_up(&r, Duration::from_secs(20)).await;
    println!("back while full {full} ({errors}), back once a client left {freed}");
    assert!(full);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_shutdown_waits_for_completion() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let r = env.subscriber().resolver();
    let mut vals = vec![];
    for i in 0..10_000 {
        vals.push(pb.publish(p(&format!("/cshut/{i}")), 0)?);
    }
    while pb.0.lock().to_publish.len() > 0 {
        task::yield_now().await
    }
    let _late = pb.publish(p("/cshut/late"), 0)?;
    let pb2 = pb.clone();
    tokio::join!(pb.shutdown(), pb2.shutdown());
    let (first, late) =
        (publishers(&r, "/cshut/0").await, publishers(&r, "/cshut/late").await);
    assert_eq!((first, late), (0, 0));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_for_client_after_shutdown_returns_immediately() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let v = pb.publish(p("/v"), 0)?;
    pb.clone().shutdown().await;
    time::timeout(SHORT, pb.wait_any_client()).await?;
    time::timeout(SHORT, pb.wait_any_new_client()).await?;
    time::timeout(SHORT, pb.wait_client(v.id())).await?;
    Ok(())
}

#[test]
fn a_publisher_dropped_outside_the_runtime_clears_the_resolver() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (env, pb, _v) = rt.block_on(async {
        let env = InternalOnly::new().await.unwrap();
        let pb = PublisherBuilder::new(env.cfg()).build().await.unwrap();
        let v = pb.publish(p("/outside_clear"), 1).unwrap();
        pb.flushed().await;
        assert_eq!(publishers(&env.subscriber().resolver(), "/outside_clear").await, 1);
        (env, pb, v)
    });
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(pb)));
    assert!(r.is_ok(), "dropping publisher outside runtime panicked");
    rt.block_on(async {
        let resolver = env.subscriber().resolver();
        let deadline = time::Instant::now() + TO;
        loop {
            if publishers(&resolver, "/outside_clear").await == 0 {
                break;
            }
            assert!(
                time::Instant::now() < deadline,
                "resolver still had /outside_clear after drop outside runtime"
            );
            time::sleep(Duration::from_millis(20)).await;
        }
        drop(env);
    });
    drop(rt);

    let rt2 = tokio::runtime::Runtime::new().unwrap();
    let (_env2, pb2) = rt2.block_on(async {
        let env = InternalOnly::new().await.unwrap();
        let pb = PublisherBuilder::new(env.cfg()).build().await.unwrap();
        (env, pb)
    });
    drop(rt2);
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(pb2)));
    assert!(r.is_ok(), "dropping publisher after runtime shutdown panicked");
}

#[tokio::test(flavor = "multi_thread")]
async fn stale_error_for_unheld_path_is_ignored_and_alias_removal_clears_errors()
-> Result<()> {
    let mut cfg = InternalOnly::new().await?.cfg();
    cfg.addrs[0].0.set_port(crate::testing::free_port());
    cfg.detach();
    let pb = PublisherBuilder::new(cfg).build().await?;
    let v = pb.publish(p("/v"), 0)?;
    pb.alias(v.id(), p("/a1"))?;
    pb.alias(v.id(), p("/a2"))?;
    pb.alias(v.id(), p("/a3"))?;
    pb.flushed().await;
    time::sleep(Duration::from_millis(200)).await;
    assert!(!pb.publish_errors_for_path("/a1").is_empty());
    assert!(!pb.publish_errors_for_path("/a2").is_empty());
    assert!(!pb.publish_errors_for_path("/a3").is_empty());

    pb.remove_alias(v.id(), &p("/a1"));
    assert!(pb.publish_errors_for_path("/a1").is_empty());
    pb.remove_all_aliases(v.id());
    assert!(pb.publish_errors_for_path("/a2").is_empty());
    assert!(pb.publish_errors_for_path("/a3").is_empty());
    drop(v);
    pb.shutdown().await;

    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let held = pb.publish(p("/held"), 0)?;
    pb.alias(held.id(), p("/gone_alias"))?;
    let gone = pb.publish(p("/gone"), 0)?;
    let gone_def = pb.publish_default(p("/gone_def"))?;
    let both_def = pb.publish_default(p("/both"))?;
    let both_val = pb.publish(p("/both"), 0)?;
    pb.flushed().await;

    pb.remove_alias(held.id(), &p("/gone_alias"));
    drop(gone);
    drop(gone_def);
    pb.flushed().await;

    let (ev_tx, ev_rx) = unbounded();
    let rec = task::spawn(record_loop(pb.downgrade(), ev_rx));
    let send_ev = |path: &str, err: PublishError| {
        let mut b = poolshark::global::GPooled::orphan(Vec::new());
        b.push(crate::resolver_client::WriteEvent { path: p(path), errors: err.into() });
        ev_tx.unbounded_send(b).unwrap();
    };
    send_ev("/gone", PublishError::Denied);
    send_ev("/gone_alias", PublishError::Denied);
    send_ev("/gone_def", PublishError::Denied);
    send_ev("/held", PublishError::Denied);
    send_ev("/both", PublishError::Denied);
    let deadline = time::Instant::now() + TO;
    while !pb.publish_errors_for_path("/both").contains(PublishError::Denied) {
        assert!(time::Instant::now() < deadline);
        time::sleep(Duration::from_millis(10)).await;
    }
    assert!(pb.publish_errors_for_path("/gone").is_empty());
    assert!(pb.publish_errors_for_path("/gone_alias").is_empty());
    assert!(pb.publish_errors_for_path("/gone_def").is_empty());
    assert!(pb.publish_errors_for_path("/held").contains(PublishError::Denied));

    let (err_tx, mut err_rx) = mpsc::channel(10);
    pb.errors(err_tx);
    let initial = time::timeout(TO, err_rx.next()).await?.unwrap();
    assert!(initial.iter().all(|(path, _)| path.as_ref() != "/gone"
        && path.as_ref() != "/gone_alias"
        && path.as_ref() != "/gone_def"));

    drop(both_val);
    assert!(
        pb.publish_errors_for_path("/both").contains(PublishError::Denied),
        "dropping val at default base cleared default's error"
    );
    drop(both_def);
    assert!(pb.publish_errors_for_path("/both").is_empty());

    let pb_copy = pb.clone();
    pb.shutdown().await;
    send_ev("/held", PublishError::Denied);
    drop(ev_tx);
    rec.await?;
    assert!(pb_copy.publish_errors_for_path("/held").is_empty());
    drop(held);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn remove_advertisement_keeps_shared_advertisement() -> Result<()> {
    let env = InternalOnly::new().await?;
    let (pb, r) = (env.publisher(), env.subscriber().resolver());
    let outer = pb.publish_default(p("/a"))?;
    let inner = pb.publish_default(p("/a/b"))?;
    outer.advertise(p("/a/b/x"))?;
    inner.advertise(p("/a/b/x"))?;
    pb.flushed().await;
    inner.remove_advertisement(&p("/a/b/x"));
    pb.flushed().await;
    assert!(pb.0.lock().is_advertised(&p("/a/b/x")));
    let l = r.list(p("/a/b")).await?;
    assert!(l.contains(&p("/a/b/x")), "/a still advertises it, /a/b lists {l:?}");
    outer.remove_advertisement(&p("/a/b/x"));
    pb.flushed().await;
    assert!(!pb.0.lock().is_advertised(&p("/a/b/x")));
    let l = r.list(p("/a/b")).await?;
    assert!(!l.contains(&p("/a/b/x")), "advertisement still listed: {l:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn publisher_weak_is_public_and_shutdown_drops_extended_auth_outside_lock()
-> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let weak: PublisherWeak = pb.downgrade();
    let weak2 = weak.clone();
    assert!(!format!("{weak:?}").is_empty());
    assert!(weak2.upgrade().is_some());
    let owned_val = pb.publish(p("/owned"), 0)?;
    let cycle_pb = pb.clone();
    pb.set_extended_authorization(Box::new(move |_, id, _| {
        let _ = (&cycle_pb, &owned_val);
        id != owned_val.id()
    }));
    time::timeout(SHORT, pb.shutdown()).await?;
    assert!(
        weak.upgrade().is_none(),
        "PublisherInner leaked after shutdown with cyclic extended_auth"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_non_absolute_path_does_not_hit_root_default() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let mut root = pb.publish_default(p("/"))?;
    pb.flushed().await;
    let mut con = raw(pb, Hello::Anonymous).await?;
    for bad in ["", "foo", "foo/bar"] {
        con.send_one(&sub(bad)).await?;
        let reply = next(&mut con).await?;
        assert!(matches!(reply, F::NoSuchValue(_)), "for {bad:?} got {reply:?}");
    }
    assert!(
        time::timeout(Duration::from_millis(100), root.next()).await.is_err(),
        "root default was invoked for a non-absolute path"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn max_clients_enforced_after_hello_and_frees_slot_on_disconnect() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).max_clients(1).build().await?;
    let c1 = raw(&pb, Hello::Anonymous).await?;
    assert_eq!(pb.clients(), 1);
    let c2 = raw(&pb, Hello::Anonymous).await;
    assert!(c2.is_err(), "second client exceeded max_clients=1");
    assert_eq!(pb.clients(), 1);
    drop(c1);
    let deadline = time::Instant::now() + TO;
    while pb.clients() > 0 {
        assert!(time::Instant::now() < deadline);
        time::sleep(Duration::from_millis(20)).await;
    }
    let _c3 = raw(&pb, Hello::Anonymous).await?;
    assert_eq!(pb.clients(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn disconnecting_sole_subscriber_destroys_on_idle() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let _v = pb.publish_with_flags(PublishFlags::DESTROY_ON_IDLE, p("/idle"), 0)?;
    pb.flushed().await;
    let mut con = raw(pb, Hello::Anonymous).await?;
    subscribe_raw(&mut con, "/idle").await?;
    assert!(pb.id("/idle").is_some());
    drop(con);
    let deadline = time::Instant::now() + TO;
    while pb.id("/idle").is_some() {
        assert!(
            time::Instant::now() < deadline,
            "DESTROY_ON_IDLE value survived disconnect"
        );
        time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_alias_unions_write_permission_in_either_order() -> Result<()> {
    let (_env, pb, resolver, secret) = secured().await?;
    let v = pb.publish(p("/rw"), 0)?;
    pb.alias(v.id(), p("/ro"))?;
    let (tx, mut rx) = mpsc::channel(10);
    pb.writes(v.id(), tx);
    let mut con = raw(&pb, Hello::Local(None)).await?;
    let rw = Permissions::SUBSCRIBE | Permissions::WRITE;
    con.send_one(&signed("/ro", resolver, secret, Permissions::SUBSCRIBE)).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(_, _, _)));
    con.send_one(&signed("/rw", resolver, secret, rw)).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(_, _, _)));
    con.send_one(&To::Write(v.id(), false, Value::from(7), Default::default())).await?;
    let batch = time::timeout(TO, rx.next()).await?.unwrap();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].value, Value::from(7));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_value_during_extended_auth_does_not_invoke_default_and_denied_still_denies()
-> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher().clone();
    let mut def = pb.publish_default(p("/d"))?;
    let direct_val = pb.publish(p("/d/direct"), 1)?;
    let denied_val = pb.publish(p("/d/denied"), 1)?;
    let direct_id = direct_val.id();
    let denied_id = denied_val.id();
    let held: Arc<Mutex<(Option<Val>, Option<Val>, Option<Val>)>> =
        Arc::new(Mutex::new((Some(direct_val), None, Some(denied_val))));
    let deferred_id: Arc<Mutex<Option<Id>>> = Arc::new(Mutex::new(None));
    {
        let held = held.clone();
        let deferred_id = deferred_id.clone();
        pb.set_extended_authorization(Box::new(move |_, id, _| {
            let mut h = held.lock();
            if id == direct_id {
                h.0 = None;
                return true;
            }
            if Some(id) == *deferred_id.lock() {
                h.1 = None;
                return true;
            }
            if id == denied_id {
                h.2 = None;
                return false;
            }
            true
        }));
    }
    let mut con = raw(&pb, Hello::Anonymous).await?;

    // Part 1a: direct subscribe under default, dropped while f returns true -> NoSuchValue, no default call
    con.send_one(&sub("/d/direct")).await?;
    let r = next(&mut con).await?;
    assert!(matches!(r, F::NoSuchValue(_)), "direct got {r:?}");
    assert!(
        time::timeout(Duration::from_millis(100), def.next()).await.is_err(),
        "default publisher was invoked after direct value dropped in extended_auth"
    );

    // Part 1b: deferred subscribe publishes value, then extended_auth drops it and returns true -> NoSuchValue, no re-invocation
    con.send_one(&sub("/d/deferred")).await?;
    let (req_path, reply) = time::timeout(TO, def.next()).await?.unwrap();
    assert_eq!(req_path, p("/d/deferred"));
    let v = pb.publish(p("/d/deferred"), 2)?;
    *deferred_id.lock() = Some(v.id());
    held.lock().1 = Some(v);
    let _ = reply.send(());
    let r = next(&mut con).await?;
    assert!(matches!(r, F::NoSuchValue(_)), "deferred got {r:?}");
    assert!(
        time::timeout(Duration::from_millis(100), def.next()).await.is_err(),
        "default publisher was re-invoked after deferred value dropped in extended_auth"
    );

    // Part 2: dropped while f returns false -> Denied, no default call
    con.send_one(&sub("/d/denied")).await?;
    let r = next(&mut con).await?;
    assert!(matches!(r, F::Denied(_)), "denied got {r:?}");
    assert!(
        time::timeout(Duration::from_millis(100), def.next()).await.is_err(),
        "default publisher was invoked after value dropped while extended_auth denied"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_nested_default_falls_back_to_its_parent() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let mut parent = pb.publish_default(p("/a"))?;
    let mut child = pb.publish_default(p("/a/b"))?;
    pb.flushed().await;
    child.chan.close();
    let mut con = raw(pb, Hello::Anonymous).await?;
    con.send_one(&sub("/a/b/x")).await?;
    let (req_path, _reply) = time::timeout(TO, parent.next()).await?.unwrap();
    assert_eq!(req_path, p("/a/b/x"));
    drop(child);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_timed_out_client_is_aborted_immediately() -> Result<()> {
    use tokio::io::AsyncReadExt;
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(p("/slow"), 0u64)?;
    pb.flushed().await;
    let mut con = TcpStream::connect(pb.addr()).await?;
    let peer = con.local_addr()?;
    chan::write_raw(&mut con, &3u64).await?;
    chan::read_raw::<u64, _, 1024>(&mut con).await?;
    chan::write_raw(&mut con, &Hello::Anonymous).await?;
    let _: Hello = chan::read_raw::<_, _, 8124>(&mut con).await?;
    chan::write_raw(&mut con, &sub("/slow")).await?;
    time::timeout(TO, pb.wait_client(v.id())).await?;

    let big = Bytes::from(vec![0u8; 8 * 1024 * 1024]);
    let deadline = time::Instant::now() + Duration::from_secs(30);
    while pb.clients() > 0 {
        assert!(time::Instant::now() < deadline, "client was never timed out");
        let mut batch = pb.start_batch();
        v.update(&mut batch, big.clone());
        let commit = batch.commit(Some(Duration::from_millis(100)));
        let _ = time::timeout(Duration::from_secs(1), commit).await;
    }

    #[cfg(target_os = "linux")]
    {
        let hex = |a: SocketAddr| match a.ip() {
            IpAddr::V4(ip) => {
                format_compact!(
                    "{:08X}:{:04X}",
                    u32::from_ne_bytes(ip.octets()),
                    a.port()
                )
            }
            IpAddr::V6(_) => unreachable!(),
        };
        let (local, remote) = (hex(pb.addr()), hex(peer));
        let close_deadline = time::Instant::now() + Duration::from_secs(2);
        loop {
            let tcp = std::fs::read_to_string("/proc/net/tcp")?;
            let state = tcp.lines().find_map(|l| {
                let mut f = l.split_whitespace().skip(1);
                (f.next()? == local.as_str() && f.next()? == remote.as_str())
                    .then(|| f.next().unwrap())
            });
            if state != Some("01") {
                break;
            }
            assert!(
                time::Instant::now() < close_deadline,
                "socket still ESTABLISHED 2s after flush_timeout eviction"
            );
            time::sleep(Duration::from_millis(20)).await;
        }
    }
    let _ = peer;

    let mut scratch = vec![0u8; 64 * 1024];
    time::timeout(Duration::from_secs(2), async {
        loop {
            match con.read(&mut scratch).await {
                Ok(0) | Err(_) => break,
                Ok(_) => continue,
            }
        }
    })
    .await?;
    Ok(())
}

/// Subscribes to a path whose authorization waits, commits an update to another and shuts
/// down, then lets the authorization return.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_committed_before_a_shutdown_is_sent() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).build().await?;
    let v = pb.publish(p("/v"), 0)?;
    let w = pb.publish(p("/w"), 0)?;
    pb.flushed().await;
    let (tx_asked, mut asked) = mpsc::unbounded();
    let (answer, rx_answer) = std::sync::mpsc::channel::<()>();
    let (w_id, rx_answer) = (w.id(), Mutex::new(rx_answer));
    pb.set_extended_authorization(Box::new(move |_, id, _| {
        if id == w_id {
            let _ = tx_asked.unbounded_send(());
            let _ = task::block_in_place(|| rx_answer.lock().recv());
        }
        true
    }));
    let mut con = raw(&pb, Hello::Anonymous).await?;
    con.send_one(&sub("/v")).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(_, id, _) if id == v.id()));
    con.send_one(&sub("/w")).await?;
    time::timeout(TO, asked.next()).await?;
    let mut batch = pb.start_batch();
    v.update(&mut batch, 1);
    batch.commit(None).await;
    let down = task::spawn(pb.clone().shutdown());
    while pb.clients() > 0 {
        time::sleep(Duration::from_millis(10)).await
    }
    drop(answer);
    let mut got = vec![];
    while let Ok(m) = next(&mut con).await {
        got.push(m)
    }
    time::timeout(TO, down).await??;
    let update = F::Update(v.id(), Value::from(1));
    assert!(got.contains(&update), "the client only got {got:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn one_commit_with_a_timeout_cuts_off_a_stalled_client() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(p("/v"), 0)?;
    pb.flushed().await;
    let mut con = raw(pb, Hello::Anonymous).await?;
    con.send_one(&sub("/v")).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(..)));
    let big = Value::from(Bytes::from(vec![0u8; 8 * 1024 * 1024]));
    for timeout in
        iter::repeat_n(None, 11).chain(iter::once(Some(Duration::from_secs(1))))
    {
        let mut batch = pb.start_batch();
        v.update(&mut batch, big.clone());
        task::spawn(batch.commit(timeout));
        time::sleep(SHORT / 4).await;
    }
    time::sleep(Duration::from_secs(5)).await;
    assert_eq!(
        pb.clients(),
        0,
        "a client is stalled 5 s after a commit with a 1 s timeout"
    );
    Ok(())
}

/// A commit with a timeout queued after a slow commit(None) gets its full
/// timeout from when it was committed rather than from when the slow flush began.
#[tokio::test(flavor = "multi_thread")]
async fn a_timeout_after_a_slow_commit_is_measured_from_its_own_commit() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(p("/v"), 0)?;
    let _w = pb.publish(p("/w"), 0)?;
    pb.flushed().await;
    let mut con = raw(pb, Hello::Anonymous).await?;
    con.send_one(&sub("/v")).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(..)));
    let big = Value::from(Bytes::from(vec![0u8; 8 * 1024 * 1024]));
    for _ in 0..12 {
        let mut batch = pb.start_batch();
        v.update(&mut batch, big.clone());
        task::spawn(batch.commit(None));
        time::sleep(Duration::from_millis(150)).await;
    }
    time::sleep(Duration::from_millis(3500)).await;
    assert_eq!(pb.clients(), 1, "client disappeared during commit(None)");
    let mut batch = pb.start_batch();
    v.update(&mut batch, big);
    task::spawn(batch.commit(Some(Duration::from_secs(3))));
    con.send_one(&sub("/w")).await?;
    time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(pb.clients(), 1, "client was cut off before the 3 s timeout elapsed");
    let deadline = time::Instant::now() + Duration::from_secs(5);
    while pb.clients() > 0 {
        assert!(
            time::Instant::now() < deadline,
            "stalled client was not cut off after the 3 s timeout elapsed"
        );
        time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Dropping the last Publisher handle after committing an update (including a
/// batch with an unsubscribe) delivers the update cleanly instead of aborting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_update_committed_before_publisher_drop_is_sent() -> Result<()> {
    let env = InternalOnly::new().await?;
    let pb = PublisherBuilder::new(env.cfg()).slack(16).build().await?;
    let v = pb.publish(p("/v"), 0)?;
    let v_id = v.id();
    pb.flushed().await;
    let mut con = raw(&pb, Hello::Anonymous).await?;
    con.send_one(&sub("/v")).await?;
    assert!(matches!(next(&mut con).await?, F::Subscribed(_, id, _) if id == v_id));
    let clid = *pb.subscribed(&v_id).first().unwrap();
    let big = Value::from(Bytes::from(vec![0u8; 8 * 1024 * 1024]));
    for _ in 0..11 {
        let mut batch = pb.start_batch();
        v.update(&mut batch, big.clone());
        batch.commit(None).await;
    }
    let mut batch = pb.start_batch();
    v.update(&mut batch, 999i32);
    v.unsubscribe(&mut batch, clid);
    batch.commit(None).await;
    let weak = pb.downgrade();
    drop((v, pb));
    time::timeout(TO, async {
        while weak.upgrade().is_some() {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    let mut got_update = false;
    let mut got_unsub = false;
    while let Ok(m) = next(&mut con).await {
        match m {
            F::Update(id, Value::I32(999)) if id == v_id => got_update = true,
            F::Unsubscribed(id) if id == v_id => got_unsub = true,
            _ => (),
        }
    }
    assert!(got_update, "client missed final update committed before publisher drop");
    assert!(got_unsub, "client missed final unsubscribe committed before publisher drop");
    Ok(())
}
