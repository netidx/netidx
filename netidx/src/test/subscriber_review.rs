use crate::{
    path::Path,
    protocol::publisher::Id,
    publisher::{BindCfg, Publisher, PublisherBuilder, WriteRequest},
    subscriber::{
        Dval, Event, SubId, Subscriber, SubscriberBuilder, UpdateChan, UpdatesFlags,
        Value,
    },
    testing::free_port,
};
use anyhow::Result;
use bytes::Bytes;
use futures::{channel::mpsc, prelude::*};
use poolshark::global::GPooled;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket},
    task,
    time::{self, Instant},
};

const TO: Duration = Duration::from_secs(10);
pub(super) const SETTLE: Duration = Duration::from_millis(300);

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

pub(super) async fn collect(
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
    let db =
        sub.subscribe_updates(Path::from("/b"), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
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
        let mut futs =
            sub.subscribe_nondurable(join.then(|| path.clone()).into_iter(), None).await;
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
        sub.subscribe_nondurable_one(Path::from("/held/x"), Some(Duration::from_secs(1))),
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
async fn a_channel_ends_with_its_last_subscription() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let _v = pb.publish(Path::from("/p"), 42u64)?;
    let _o = pb.publish(Path::from("/other"), 42u64)?;
    pb.flushed().await;
    let _other = sub.subscribe_nondurable_one(Path::from("/other"), None).await?;
    let (tx, mut rx) = mpsc::channel::<Batch>(10);
    let dv =
        sub.subscribe_updates(Path::from("/p"), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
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

/// A value a Dval is joining is unpublished before the in-flight nondurable
/// subscribe is collected, then republished as a new value. Returns whether
/// the Dval got to the new value, and how many of the writes queued on it were
/// still queued after the old one went.
async fn replaced_while_resub_waits(flags: UpdatesFlags) -> Result<(bool, usize)> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let path = Path::from("/held/x");
    let v = pb.publish(path.clone(), 42u64)?;
    pb.flushed().await;
    let (tx_hold, _rx_hold) = mpsc::channel::<Batch>(10);
    let mut futs = sub
        .subscribe_nondurable_updates([(path.clone(), [(flags, tx_hold)])], None)
        .await;
    pb.wait_client(v.id()).await;
    time::sleep(SETTLE).await;
    let (tx, mut rx) = mpsc::channel::<Batch>(10);
    let dv = sub.subscribe_updates(path.clone(), [(flags, tx)]);
    time::sleep(SETTLE).await;
    dv.write(Value::U64(7));
    println!("queued {}", dv.queued_writes());
    drop(v);
    pb.flushed().await;
    time::sleep(SETTLE).await;
    let queued = dv.queued_writes();
    println!("after the unpublish, queued {queued}");
    let v = pb.publish(path, 43u64)?;
    pb.flushed().await;
    let _ = futs.next().await;
    time::timeout(TO, dv.wait_subscribed()).await??;
    update(pb, &v, 44).await;
    let up = reaches(&dv, u(44), Duration::from_secs(2)).await
        || pb.subscribed_len(&v.id()) > 0;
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
    let (up, _) = replaced_while_resub_waits(UpdatesFlags::STOP_COLLECTING_LAST).await?;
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

/// Register a channel, a second one, and the first again with the flags in
/// `calls`. The first always gets its initial value, on the first subscribe and
/// on the next, and the second gets `second` of them each time. `live` is whether
/// the Dval is subscribed for the last two, or its subscribe is held by the
/// publisher.
async fn initial_values(
    live: bool,
    calls: [UpdatesFlags; 3],
    second: usize,
) -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let mut df = pb.publish_default(Path::from("/held"))?;
    pb.flushed().await;
    let path = Path::from("/held/x");
    let (tx0, mut rx0) = mpsc::channel::<Batch>(10);
    let (tx1, mut rx1) = mpsc::channel::<Batch>(10);
    let dv = sub.subscribe_updates(path.clone(), [(calls[0], tx0.clone())]);
    let (_, reply) = df.next().await.expect("the default publisher ended");
    let register = || {
        dv.updates(calls[1], tx1);
        dv.updates(calls[2], tx0);
    };
    let v = if live {
        let v = pb.publish(path.clone(), 1u64)?;
        let _ = reply.send(());
        time::timeout(TO, dv.wait_subscribed()).await??;
        register();
        v
    } else {
        register();
        let v = pb.publish(path.clone(), 1u64)?;
        let _ = reply.send(());
        time::timeout(TO, dv.wait_subscribed()).await??;
        v
    };
    let id = dv.id();
    let case = format!("live {live} {calls:?}");
    assert_eq!(collect(&mut rx0, SETTLE).await, vec![(id, u(1))], "{case}");
    assert_eq!(collect(&mut rx1, SETTLE).await, vec![(id, u(1)); second], "{case}");
    drop(v);
    pb.flushed().await;
    for rx in [&mut rx0, &mut rx1] {
        let ended = time::timeout(TO, rx.next()).await?.map(|mut b| b.pop());
        assert_eq!(ended, Some(Some((id, Event::Unsubscribed))), "{case}");
    }
    let _v = pb.publish(path, 2u64)?;
    pb.flushed().await;
    // the publisher may hold a resubscribe that came before the value did
    let answer = tokio::spawn(async move {
        while let Some((_, reply)) = df.next().await {
            let _ = reply.send(());
        }
    });
    time::timeout(TO, dv.wait_subscribed()).await??;
    assert_eq!(collect(&mut rx0, SETTLE).await, vec![(id, u(2))], "{case}");
    assert_eq!(collect(&mut rx1, SETTLE).await, vec![(id, u(2)); second], "{case}");
    answer.abort();
    Ok(())
}

/// Collecting stops once, so the first `STOP_COLLECTING_LAST` alone divides the
/// channels that get an initial value from those that don't.
async fn stop_collecting_last_takes_effect_once(live: bool) -> Result<()> {
    let _ = env_logger::try_init();
    let begin = UpdatesFlags::BEGIN_WITH_LAST;
    let stop = UpdatesFlags::STOP_COLLECTING_LAST;
    initial_values(live, [begin, begin, stop], 1).await?;
    initial_values(live, [stop, begin, stop], 0).await?;
    initial_values(live, [begin, begin | stop, stop], 1).await
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_collecting_last_takes_effect_once_on_a_live_dval() -> Result<()> {
    stop_collecting_last_takes_effect_once(true).await
}

#[tokio::test(flavor = "multi_thread")]
async fn stop_collecting_last_takes_effect_once_on_a_pending_dval() -> Result<()> {
    stop_collecting_last_takes_effect_once(false).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_channel_listed_twice_is_registered_once() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let path = Path::from("/twice");
    let v = pb.publish(path.clone(), 1u64)?;
    pb.flushed().await;
    let (tx, mut rx) = mpsc::channel::<Batch>(10);
    let begin = UpdatesFlags::BEGIN_WITH_LAST;
    let dv = sub.subscribe_updates(path.clone(), [(begin, tx.clone()), (begin, tx)]);
    time::timeout(TO, dv.wait_subscribed()).await??;
    assert_eq!(collect(&mut rx, SETTLE).await, vec![(dv.id(), u(1))]);
    drop(v);
    pb.flushed().await;
    assert_eq!(collect(&mut rx, SETTLE).await, vec![(dv.id(), Event::Unsubscribed)]);
    let _v = pb.publish(path, 2u64)?;
    pb.flushed().await;
    time::timeout(TO, dv.wait_subscribed()).await??;
    assert_eq!(collect(&mut rx, SETTLE).await, vec![(dv.id(), u(2))]);
    Ok(())
}

/// A channel registered with `NO_SPURIOUS` is replayed to only once a
/// registration asks for it. One thread, so that the resubscribe task cannot run
/// between the two registrations.
#[tokio::test]
async fn reregistering_replays_only_when_asked() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let begin = UpdatesFlags::BEGIN_WITH_LAST;
    let quiet = begin | UpdatesFlags::NO_SPURIOUS;
    for (again, replays) in [
        (UpdatesFlags::empty(), 0),
        (UpdatesFlags::STOP_COLLECTING_LAST, 0),
        (quiet, 0),
        (begin, 1),
    ] {
        let path = Path::from(format!("/again/{}", again.bits()));
        let _v = pb.publish(path.clone(), 42u64)?;
        pb.flushed().await;
        let (tx, mut rx) = mpsc::channel::<Batch>(10);
        let val = sub
            .subscribe_nondurable_one_updates(path.clone(), [(begin, tx.clone())], None)
            .await?;
        assert_eq!(collect(&mut rx, SETTLE).await, vec![(val.id(), u(42))]);
        let dv = sub.subscribe_updates(path, [(quiet, tx.clone())]);
        dv.updates(again, tx);
        time::timeout(TO, dv.wait_subscribed()).await??;
        let seen = collect(&mut rx, SETTLE).await;
        assert_eq!(seen, vec![(dv.id(), u(42)); replays], "{again:?}");
    }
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

/// The publisher starts reading only after the Val is gone.
#[tokio::test(flavor = "multi_thread")]
async fn writes_made_before_a_val_is_dropped_arrive() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(Path::from("/w"), 0u64)?;
    pb.flushed().await;
    let (tx, mut rx) = mpsc::channel::<GPooled<Vec<WriteRequest>>>(0);
    pb.writes(v.id(), tx);
    let sub = SubscriberBuilder::new(env.cfg()).build()?;
    let val = sub.subscribe_nondurable_one(Path::from("/w"), None).await?;
    let big = Value::from(bytes::Bytes::from(vec![0u8; 4 * 1024 * 1024]));
    for _ in 0..40 {
        val.write(big.clone());
        time::sleep(Duration::from_millis(10)).await;
    }
    drop(val);
    time::sleep(Duration::from_secs(3)).await;
    let mut n = 0;
    while let Ok(Some(b)) = time::timeout(Duration::from_secs(3), rx.next()).await {
        n += b.len()
    }
    assert_eq!(n, 40);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_made_before_the_subscriber_is_dropped_arrives() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(Path::from("/w"), 0u64)?;
    pb.flushed().await;
    let (tx, mut rx) = mpsc::channel::<GPooled<Vec<WriteRequest>>>(10);
    pb.writes(v.id(), tx);
    let mut got = 0;
    for _ in 0..20 {
        let sub = SubscriberBuilder::new(env.cfg()).build()?;
        let dv = sub.subscribe(Path::from("/w"));
        time::timeout(TO, dv.wait_subscribed()).await??;
        assert!(dv.write(Value::U64(1)));
        drop(sub);
        let r = time::timeout(Duration::from_millis(500), rx.next()).await;
        got += matches!(r, Ok(Some(_))) as usize;
    }
    assert_eq!(got, 20, "writes that arrived");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn waiting_on_a_dval_ends_with_its_subscriber() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let sub = SubscriberBuilder::new(env.cfg()).build()?;
    let _v = env.publisher().publish(Path::from("/p"), 0u64)?;
    env.publisher().flushed().await;
    let dv = sub.subscribe(Path::from("/p"));
    time::timeout(TO, dv.wait_subscribed()).await??;
    drop(sub);
    time::sleep(SETTLE).await;
    let receipt = dv.write_with_recipt(Value::U64(1));
    let receipt = time::timeout(Duration::from_secs(3), receipt).await.is_ok();
    let wait = time::timeout(Duration::from_secs(3), dv.wait_subscribed()).await.is_ok();
    assert_eq!((receipt, wait), (true, true), "the receipt and the wait ended");
    Ok(())
}

/// The channel is full when the connection ends, and is read after the Dval is back.
#[tokio::test(flavor = "multi_thread")]
async fn the_last_event_on_a_slow_channel_is_the_latest() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let sub = env.subscriber();
    let path = Path::from("/p");
    let pb = publisher(&env).await?;
    let v = pb.publish(path.clone(), 1u64)?;
    pb.flushed().await;
    let (tx, mut rx) = mpsc::channel::<Batch>(0);
    let dv = sub.subscribe_updates(path.clone(), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
    time::timeout(TO, dv.wait_subscribed()).await??;
    for i in 2..5 {
        update(&pb, &v, i).await;
        time::sleep(Duration::from_millis(50)).await;
    }
    drop(v);
    pb.shutdown().await;
    for i in 0..20 {
        dv.write(Value::U64(i));
        time::sleep(Duration::from_millis(50)).await;
    }
    let pb = publisher(&env).await?;
    let _v = pb.publish(path, 43u64)?;
    pb.flushed().await;
    assert!(reaches(&dv, u(43), TO).await);
    let seen = collect(&mut rx, Duration::from_secs(2)).await;
    assert_eq!(seen.last().map(|(_, e)| e), Some(&u(43)), "the channel saw {seen:?}");
    Ok(())
}

/// Carries connections to `to`. Everything arrives `delay` late, and the end that connects
/// gets no more than `rate` bytes a second.
async fn link(from: TcpListener, to: SocketAddr, delay: Duration, rate: u32) {
    while let Ok((near, _)) = from.accept().await {
        let far = TcpSocket::new_v4().unwrap();
        far.set_recv_buffer_size(64 * 1024).unwrap();
        let Ok(far) = far.connect(to).await else { continue };
        near.set_nodelay(true).unwrap();
        far.set_nodelay(true).unwrap();
        let (near_r, near_w) = near.into_split();
        let (far_r, far_w) = far.into_split();
        for (mut r, mut w, rate) in [(near_r, far_w, u32::MAX), (far_r, near_w, rate)] {
            let (tx, mut rx) = mpsc::channel::<(Instant, Vec<u8>)>(0);
            task::spawn(async move {
                let mut buf = vec![0; 64 * 1024];
                while let Ok(n) = r.read(&mut buf).await
                    && n > 0
                    && tx
                        .clone()
                        .send((Instant::now() + delay, buf[..n].to_vec()))
                        .await
                        .is_ok()
                {
                    time::sleep(Duration::from_secs(1) * n as u32 / rate).await
                }
            });
            task::spawn(async move {
                while let Some((at, b)) = rx.next().await {
                    time::sleep_until(at).await;
                    if w.write_all(&b).await.is_err() {
                        break;
                    }
                }
            });
        }
    }
}

async fn far_publisher(
    env: &crate::InternalOnly,
    delay: Duration,
    rate: u32,
) -> Result<Publisher> {
    let from = TcpListener::bind("127.0.0.1:0").await?;
    let private = SocketAddr::from(([127, 0, 0, 1], free_port()));
    let bind = BindCfg::ElasticExact { public: from.local_addr()?, private };
    let pb = PublisherBuilder::new(env.cfg()).bind_cfg(Some(bind)).build().await?;
    task::spawn(link(from, private, delay, rate));
    Ok(pb)
}

/// 20 MB of values (in 2 MB subscribe chunks so some arrive before the cutoff
/// even with atomic batches) take the client 4 s to load. Meanwhile a small one
/// is updated by one commit with a timeout of 1 s, and what was queued before
/// that counts.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_client_is_cut_off_even_if_it_is_still_reading() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let pb = far_publisher(&env, Duration::ZERO, 5_000_000).await?;
    let clock = pb.publish(Path::from("/clock"), 0u64)?;
    let row = Value::from(Bytes::from(vec![7u8; 100_000]));
    let paths = (0..200).map(|i| Path::from(format!("/rows/{i}"))).collect::<Vec<_>>();
    let _rows = paths
        .iter()
        .map(|p| pb.publish(p.clone(), row.clone()))
        .collect::<Result<Vec<_>>>()?;
    pb.flushed().await;
    let clock_sub =
        env.subscriber().subscribe_nondurable_one(Path::from("/clock"), None).await?;
    let rows = async {
        let mut tasks = Vec::new();
        for chunk in paths.chunks(20) {
            let sub = env.subscriber().clone();
            let chunk = chunk.to_vec();
            tasks.push(task::spawn(async move {
                sub.subscribe_nondurable(chunk.into_iter(), Some(TO))
                    .await
                    .filter(|(_, r)| future::ready(r.is_ok()))
                    .count()
                    .await
            }));
            time::sleep(Duration::from_millis(50)).await;
        }
        let mut loaded = 0;
        for t in tasks {
            loaded += t.await.unwrap();
        }
        loaded
    };
    let update = async {
        time::sleep(Duration::from_secs(1)).await;
        let mut b = pb.start_batch();
        clock.update(&mut b, 1u64);
        b.commit(Some(Duration::from_secs(1))).await;
    };
    let (loaded, ()) = tokio::join!(rows, update);
    assert!(loaded > 0 && loaded < 200, "{loaded} values were loaded");
    assert_eq!(clock_sub.last(), Event::Unsubscribed);
    Ok(())
}

/// One subscribe is decided after 3 s. Meanwhile another value is updated by a commit with
/// a timeout of 1 s.
#[tokio::test(flavor = "multi_thread")]
async fn a_waiting_authorization_does_not_cut_off_its_client() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let v = pb.publish(Path::from("/v"), 0u64)?;
    let w = pb.publish(Path::from("/w"), 7u64)?;
    pb.flushed().await;
    let w_id = w.id();
    pb.set_extended_authorization(Box::new(move |_, id, _| {
        if id == w_id {
            task::block_in_place(|| std::thread::sleep(Duration::from_secs(3)))
        }
        true
    }));
    let vs = sub.subscribe_nondurable_one(Path::from("/v"), None).await?;
    let late = task::spawn({
        let sub = sub.clone();
        async move { sub.subscribe_nondurable_one(Path::from("/w"), Some(TO)).await }
    });
    time::sleep(SETTLE).await;
    let mut b = pb.start_batch();
    v.update(&mut b, 1u64);
    b.commit(Some(Duration::from_secs(1))).await;
    assert_eq!(late.await??.last(), u(7));
    assert_eq!(vs.last(), u(1));
    Ok(())
}

/// Several tasks each subscribe to one value after another and drop it at once, 20 ms from
/// the publisher.
#[tokio::test(flavor = "multi_thread")]
async fn dropped_values_are_unsubscribed_while_others_are_subscribed() -> Result<()> {
    const TASKS: usize = 8;
    let env = crate::InternalOnly::new().await?;
    let pb = far_publisher(&env, Duration::from_millis(20), u32::MAX).await?;
    let paths =
        Arc::new((0..2000).map(|i| Path::from(format!("/p/{i}"))).collect::<Vec<_>>());
    let vals =
        paths.iter().map(|p| pb.publish(p.clone(), 0u64)).collect::<Result<Vec<_>>>()?;
    pb.flushed().await;
    let tasks = (0..TASKS)
        .map(|t| {
            let (sub, paths) = (env.subscriber().clone(), paths.clone());
            task::spawn(async move {
                for (i, path) in paths.iter().enumerate().skip(t).step_by(TASKS) {
                    time::sleep(Duration::from_millis((i * 7919 % 20) as u64)).await;
                    let _ = sub.subscribe_nondurable_one(path.clone(), Some(TO)).await;
                }
            })
        })
        .collect::<Vec<_>>();
    time::sleep(Duration::from_secs(3)).await;
    let held = vals.iter().filter(|v| !pb.subscribed(&v.id()).is_empty()).count();
    tasks.iter().for_each(|t| t.abort());
    assert!(held <= 3 * TASKS, "{held} values are subscribed, by {TASKS} tasks");
    Ok(())
}
