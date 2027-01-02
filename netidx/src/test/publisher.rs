use crate::{
    config::Config as ClientConfig,
    publisher::{
        BindCfg, DesiredAuth, Event as PEvent, PublishFlags, Publisher, PublisherBuilder,
        Val,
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
    let vs = subscriber.subscribe_nondurable_one("/app/v0".into(), None).await.unwrap();
    let va = subscriber.subscribe_nondurable_one("/app/v1".into(), None).await.unwrap();
    assert_ne!(vs.id(), va.id());
    let q = subscriber.subscribe_nondurable_one("/app/q/foo".into(), None).await.unwrap();
    assert_eq!(q.last(), Event::Update(Value::Bool(true)));
    let (_, res) =
        subscriber.resolver().resolve(iter::once("/app/q/adv".into())).await.unwrap();
    assert_eq!(res.len(), 1);
    let a = subscriber.subscribe_nondurable_one("/app/q/adv".into(), None).await.unwrap();
    assert_eq!(a.last(), Event::Update(Value::Bool(false)));
    drop(q);
    drop(a);
    let mut c: u64 = 0;
    let mut seen_s = false;
    let mut seen_a = false;
    let (tx, mut rx) = mpsc::channel(10);
    let flags = UpdatesFlags::BEGIN_WITH_LAST | UpdatesFlags::NO_SPURIOUS;
    vs.updates(flags, tx.clone());
    va.updates(flags, tx);
    loop {
        match rx.next().await {
            None => panic!("publisher died"),
            Some(mut batch) => {
                for (id, v) in batch.drain(..) {
                    match v {
                        Event::Update(Value::U64(v)) => {
                            assert_eq!(c, v);
                            if id == vs.id() {
                                assert!(!seen_s, "duplicate update for vs at {c}");
                                seen_s = true;
                            } else if id == va.id() {
                                assert!(!seen_a, "duplicate update for va at {c}");
                                seen_a = true;
                            } else {
                                panic!("unexpected sub id {id:?}");
                            }
                            if seen_s && seen_a {
                                seen_s = false;
                                seen_a = false;
                                c += 1;
                                vs.write(Value::U64(c));
                            }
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
    let d2 = sub.subscribe_updates(path.clone(), [(UpdatesFlags::BEGIN_WITH_LAST, tx)]);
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

/// A durable subscription sharing a channel with an already-live `Val` on the
/// same path honors its `UpdatesFlags`: `BEGIN_WITH_LAST` without
/// `NO_SPURIOUS` replays the current value (whether passed to
/// `subscribe_updates` or to `Dval::updates`), while `NO_SPURIOUS` suppresses
/// the replay.
#[tokio::test(flavor = "multi_thread")]
async fn a_dval_beside_a_live_val_honors_replay_flags_on_shared_channel() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);

    // CR gemini for gemini: [test-gap/low] `drain_one` calls
    // `b.drain(..).next()`, discarding any remaining items in the received
    // batch `b`. Because ConnectionCtx::process_batch (From::Subscribed) and
    // ConnectionCtx::handle_from_sub coalesce replays from one batch into a
    // single Vec before send_updates(), a duplicate delivery in the same batch
    // is silently dropped and passes case 4 ("lone Dval must not get a
    // duplicate initial delivery") as well as cases 1 and 2. Fix: collect full
    // batches (like test::subscriber_review::collect) and assert the exact
    // received sequence for each case. (rv-sub-34)
    async fn drain_one(
        rx: &mut mpsc::Receiver<GPooled<Vec<(SubId, Event)>>>,
        wait: Duration,
    ) -> Option<(SubId, Event)> {
        time::timeout(wait, rx.next())
            .await
            .ok()
            .flatten()
            .and_then(|mut b| b.drain(..).next())
    }

    // 1. subscribe_updates with BEGIN_WITH_LAST (no NO_SPURIOUS) must replay.
    let p1 = Path::from("/shared/replay_updates");
    let _v1 = pb.publish(p1.clone(), 42u64)?;
    pb.flushed().await;
    let val1 = sub
        .subscribe_nondurable_one_updates(
            p1.clone(),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
            None,
        )
        .await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_secs(5)).await,
        Some((val1.id(), Event::Update(Value::U64(42))))
    );
    let dv1 = sub.subscribe_updates(p1, [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())]);
    dv1.wait_subscribed().await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_secs(2)).await,
        Some((dv1.id(), Event::Update(Value::U64(42)))),
        "subscribe_updates with BEGIN_WITH_LAST must replay on a shared channel"
    );

    // 2. subscribe + Dval::updates(BEGIN_WITH_LAST) must also replay.
    let p2 = Path::from("/shared/replay_late_updates");
    let _v2 = pb.publish(p2.clone(), 43u64)?;
    pb.flushed().await;
    let val2 = sub
        .subscribe_nondurable_one_updates(
            p2.clone(),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
            None,
        )
        .await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_secs(5)).await,
        Some((val2.id(), Event::Update(Value::U64(43))))
    );
    let dv2 = sub.subscribe(p2);
    dv2.updates(UpdatesFlags::BEGIN_WITH_LAST, tx.clone());
    dv2.wait_subscribed().await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_secs(2)).await,
        Some((dv2.id(), Event::Update(Value::U64(43)))),
        "subscribe + Dval::updates(BEGIN_WITH_LAST) must replay on a shared channel"
    );

    // 3. Explicit NO_SPURIOUS suppresses the replay on a shared channel.
    let p3 = Path::from("/shared/no_spurious");
    let _v3 = pb.publish(p3.clone(), 44u64)?;
    pb.flushed().await;
    let val3 = sub
        .subscribe_nondurable_one_updates(
            p3.clone(),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
            None,
        )
        .await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_secs(5)).await,
        Some((val3.id(), Event::Update(Value::U64(44))))
    );
    let dv3 = sub.subscribe_updates(
        p3,
        [(UpdatesFlags::BEGIN_WITH_LAST | UpdatesFlags::NO_SPURIOUS, tx.clone())],
    );
    dv3.wait_subscribed().await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_millis(300)).await,
        None,
        "explicit NO_SPURIOUS must suppress replay on a shared channel"
    );

    // 4. A lone Dval with BEGIN_WITH_LAST still gets exactly one initial
    // delivery, never a duplicate from finish_resubscription_batch.
    let p4 = Path::from("/shared/lone_dval");
    let _v4 = pb.publish(p4.clone(), 45u64)?;
    pb.flushed().await;
    let dv4 = sub.subscribe_updates(p4, [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())]);
    dv4.wait_subscribed().await?;
    assert_eq!(
        drain_one(&mut rx, Duration::from_secs(2)).await,
        Some((dv4.id(), Event::Update(Value::U64(45))))
    );
    assert_eq!(
        drain_one(&mut rx, Duration::from_millis(300)).await,
        None,
        "lone Dval must not get a duplicate initial delivery"
    );
    drop((val1, val2, val3, dv1, dv2, dv3, dv4));
    Ok(())
}

/// Replacing a `Dval` dropped mid-subscribe using the same shared channel and
/// `BEGIN_WITH_LAST` (without `NO_SPURIOUS`) delivers the replacement's own
/// replay, both when registered up front (`do_resub`) and when attached while
/// the replacement is already pending (`finish_resubscription_batch`).
#[tokio::test(flavor = "multi_thread")]
async fn a_dval_replacing_one_dropped_mid_subscribe_replays_on_shared_channel()
-> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let mut df = pb.publish_default(Path::from("/held_shared"))?;
    pb.flushed().await;

    for late_attach in [false, true] {
        let path = Path::from(format!("/held_shared/{late_attach}"));
        let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
        let d1 = sub.subscribe_updates(
            path.clone(),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
        );
        let (asked, reply) = df.next().await.expect("the default publisher ended");
        assert_eq!(asked, path);
        drop(d1);

        let d2 = if late_attach {
            let d2 = sub.subscribe(path.clone());
            while sub.durable_stats().dead > 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
            d2.updates(UpdatesFlags::BEGIN_WITH_LAST, tx.clone());
            d2
        } else {
            let d2 = sub.subscribe_updates(
                path.clone(),
                [(UpdatesFlags::BEGIN_WITH_LAST, tx.clone())],
            );
            while sub.durable_stats().dead > 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
            d2
        };

        let _v = pb.publish(path.clone(), 42u64)?;
        let _ = reply.send(());
        d2.wait_subscribed().await?;

        // Expect two deliveries of 42: one from d1's request completing and
        // one replay for d2 (which did not set NO_SPURIOUS).
        let mut seen = vec![];
        let deadline = Instant::now() + Duration::from_secs(2);
        while seen.len() < 2 {
            match time::timeout_at(deadline, rx.next()).await {
                Ok(Some(mut batch)) => seen.extend(batch.drain(..)),
                _ => break,
            }
        }
        assert_eq!(
            seen,
            vec![
                (d2.id(), Event::Update(Value::U64(42))),
                (d2.id(), Event::Update(Value::U64(42))),
            ],
            "late_attach={late_attach}: replacement Dval missed its replay"
        );
        drop(d2);
    }
    Ok(())
}

/// Re-registering the same channel on an already-pending `Dval` replays when
/// `NO_SPURIOUS` is omitted and suppresses the duplicate when `NO_SPURIOUS` is
/// set.
#[tokio::test(flavor = "multi_thread")]
async fn reregistering_channel_on_pending_dval_honors_no_spurious() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let mut df = pb.publish_default(Path::from("/held_rereg"))?;
    pb.flushed().await;

    for no_spurious in [false, true] {
        let path = Path::from(format!("/held_rereg/{no_spurious}"));
        let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
        let d = sub.subscribe_updates(
            path.clone(),
            [(UpdatesFlags::BEGIN_WITH_LAST | UpdatesFlags::NO_SPURIOUS, tx.clone())],
        );
        let (asked, reply) = df.next().await.expect("the default publisher ended");
        assert_eq!(asked, path);

        let flags = if no_spurious {
            UpdatesFlags::BEGIN_WITH_LAST | UpdatesFlags::NO_SPURIOUS
        } else {
            UpdatesFlags::BEGIN_WITH_LAST
        };
        d.updates(flags, tx.clone());

        let _v = pb.publish(path.clone(), 42u64)?;
        let _ = reply.send(());
        d.wait_subscribed().await?;

        let mut seen = vec![];
        let deadline = Instant::now() + Duration::from_millis(400);
        while let Ok(Some(mut batch)) = time::timeout_at(deadline, rx.next()).await {
            seen.extend(batch.drain(..));
        }
        let expected = if no_spurious { 1 } else { 2 };
        assert_eq!(
            seen.len(),
            expected,
            "no_spurious={no_spurious}: expected {expected} deliveries, saw {seen:?}"
        );
        drop(d);
    }
    Ok(())
}

/// A `Dval` registered with `UpdatesFlags::empty()` (without `BEGIN_WITH_LAST`)
/// does not cause an unrequested replay on a channel that the `Val` already
/// carries — neither beside a live `Val` nor replacing a dropped pending `Dval`.
#[tokio::test(flavor = "multi_thread")]
async fn empty_flags_on_shared_channel_do_not_replay() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());

    // 1. Beside a live Val (both subscribe_updates and late Dval::updates).
    for (suffix, late_attach) in [("upfront", false), ("late", true)] {
        let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
        let p = Path::from(format!("/shared_empty/{suffix}"));
        let _v = pb.publish(p.clone(), 42u64)?;
        pb.flushed().await;
        let val = sub
            .subscribe_nondurable_one_updates(
                p.clone(),
                [(UpdatesFlags::empty(), tx.clone())],
                None,
            )
            .await?;
        let first = time::timeout(Duration::from_secs(5), rx.next())
            .await?
            .and_then(|mut b| b.drain(..).next());
        assert_eq!(first, Some((val.id(), Event::Update(Value::U64(42)))));

        let dv = if late_attach {
            let dv = sub.subscribe(p);
            dv.updates(UpdatesFlags::empty(), tx.clone());
            dv
        } else {
            sub.subscribe_updates(p, [(UpdatesFlags::empty(), tx.clone())])
        };
        dv.wait_subscribed().await?;
        let extra = time::timeout(Duration::from_millis(300), rx.next()).await;
        assert!(
            extra.is_err(),
            "{suffix}: Dval with UpdatesFlags::empty() replayed {extra:?}"
        );
        drop((dv, val));
    }

    // 2. Replacing a Dval dropped mid-subscribe (both upfront and late attach).
    let mut df = pb.publish_default(Path::from("/held_empty"))?;
    pb.flushed().await;
    for late_attach in [false, true] {
        let path = Path::from(format!("/held_empty/{late_attach}"));
        let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
        let d1 =
            sub.subscribe_updates(path.clone(), [(UpdatesFlags::empty(), tx.clone())]);
        let (asked, reply) = df.next().await.expect("the default publisher ended");
        assert_eq!(asked, path);
        drop(d1);

        let d2 = if late_attach {
            let d2 = sub.subscribe(path.clone());
            while sub.durable_stats().dead > 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
            d2.updates(UpdatesFlags::empty(), tx.clone());
            d2
        } else {
            let d2 = sub
                .subscribe_updates(path.clone(), [(UpdatesFlags::empty(), tx.clone())]);
            while sub.durable_stats().dead > 0 {
                time::sleep(Duration::from_millis(1)).await;
            }
            d2
        };

        let _v = pb.publish(path.clone(), 42u64)?;
        let _ = reply.send(());
        d2.wait_subscribed().await?;

        let mut seen = vec![];
        let deadline = Instant::now() + Duration::from_millis(300);
        while let Ok(Some(mut batch)) = time::timeout_at(deadline, rx.next()).await {
            seen.extend(batch.drain(..));
        }
        assert_eq!(
            seen,
            vec![(d2.id(), Event::Update(Value::U64(42)))],
            "late_attach={late_attach}: empty() replacement Dval replayed"
        );
        drop(d2);
    }
    Ok(())
}

/// Re-registering `STOP_COLLECTING_LAST` on an already-registered channel of a
/// pending `Dval` takes effect on the in-flight `Val` without a spurious replay.
#[tokio::test(flavor = "multi_thread")]
async fn reregistering_stop_collecting_last_on_pending_dval_takes_effect() -> Result<()> {
    let _ = env_logger::try_init();
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let mut df = pb.publish_default(Path::from("/held_stop"))?;
    pb.flushed().await;

    let path = Path::from("/held_stop/x");
    let (tx, mut rx) = mpsc::channel::<GPooled<Vec<(SubId, Event)>>>(10);
    let d = sub.subscribe_updates(path.clone(), [(UpdatesFlags::empty(), tx.clone())]);
    let (asked, reply) = df.next().await.expect("the default publisher ended");
    assert_eq!(asked, path);

    d.updates(UpdatesFlags::STOP_COLLECTING_LAST, tx.clone());

    let v = pb.publish(path, 1u64)?;
    let _ = reply.send(());
    d.wait_subscribed().await?;
    // Flush the subscriber connection so ToCon::Stream(STOP_COLLECTING_LAST)
    // is applied before the publisher sends 2.
    sub.flush().await;

    let mut b = pb.start_batch();
    v.update(&mut b, 2u64);
    b.commit(None).await;

    let mut seen = vec![];
    let deadline = Instant::now() + Duration::from_secs(5);
    while !seen.contains(&(d.id(), Event::Update(Value::U64(2)))) {
        match time::timeout_at(deadline, rx.next()).await {
            Ok(Some(mut batch)) => seen.extend(batch.drain(..)),
            _ => panic!("timed out waiting for 2, saw {seen:?}"),
        }
    }
    assert_eq!(
        seen,
        vec![
            (d.id(), Event::Update(Value::U64(1))),
            (d.id(), Event::Update(Value::U64(2))),
        ],
        "STOP_COLLECTING_LAST must not cause a spurious replay"
    );
    assert_eq!(
        d.last(),
        Event::Update(Value::U64(1)),
        "STOP_COLLECTING_LAST re-registered while pending must take effect on this Val"
    );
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
    let fix = super::tls_fixture::TlsFixture::shared();
    let server_cfg = fix.server_config();
    let mut pub_cfg = fix.publisher_client_config();
    let mut sub_cfg = fix.subscriber_client_config();
    let default_destroyed = Arc::new(Mutex::new(false));
    let (tx, ready) = oneshot::channel();
    let server = Server::new(server_cfg, false, 0).await.expect("start server");
    pub_cfg.addrs[0].0 = *server.local_addr();
    pub_cfg.detach();
    sub_cfg.addrs[0].0 = *server.local_addr();
    sub_cfg.detach();
    task::spawn(run_publisher(
        pub_cfg,
        default_destroyed.clone(),
        tx,
        DesiredAuth::Tls { identity: None },
    ));
    time::timeout(Duration::from_secs(1), ready).await.unwrap().unwrap();
    run_subscriber(sub_cfg, default_destroyed, DesiredAuth::Tls { identity: None }).await;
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
    let fix = super::tls_fixture::TlsFixture::shared();
    let server_cfg = fix.server_config();
    let cfg = fix.subscriber_client_config();
    cold_subscribe_churn(server_cfg, cfg, DesiredAuth::Tls { identity: None }, 200).await;
}

// Mint a self-contained renewal lab in a tempdir: NGEN fresh CA-signed
// (cert, key) generations per identity plus initial "live" files, all
// chained to an ephemeral CA, with server/client/publisher configs pointing
// at the live files.
#[cfg(unix)]
fn mint_renew_lab() -> tempfile::TempDir {
    use super::tls_fixture::{EphemeralCa, TlsFixture};
    const NGEN: usize = 4;
    let dir = tempfile::Builder::new().prefix("netidx-renewlab-").tempdir().unwrap();
    let ca_gen = EphemeralCa::new();
    let ca = dir.path().join("ca.pem");
    std::fs::write(&ca, ca_gen.cert_pem()).unwrap();
    let s = |p: &std::path::Path| p.to_str().unwrap().to_string();
    for (id, san) in [
        ("resolver", "resolver.example.com"),
        ("publisher", "publisher.example.com"),
        ("client", "client.example.com"),
    ] {
        let d = dir.path().join(id);
        std::fs::create_dir_all(&d).unwrap();
        for g in 0..NGEN {
            let ck = ca_gen.issue(san);
            std::fs::write(d.join(format!("cert{g}.pem")), &ck.cert_pem).unwrap();
            std::fs::write(d.join(format!("key{g}.pem")), &ck.key_pem).unwrap();
        }
        std::fs::copy(d.join("cert0.pem"), d.join("certificate.pem")).unwrap();
        std::fs::copy(d.join("key0.pem"), d.join("private.key")).unwrap();
    }
    let live = |id: &str, f: &str| s(&dir.path().join(id).join(f));
    let server = serde_json::json!({
        "parent": null,
        "children": [],
        "member_servers": [{
            "pid_file": "",
            "id_map_command": &*TlsFixture::id_map_command(),
            "addr": "127.0.0.1:0",
            "max_connections": 768,
            "hello_timeout": 10,
            "reader_ttl": 60,
            "writer_ttl": 120,
            "auth": {
                "Tls": {
                    "name": "resolver.example.com",
                    "trusted": s(&ca),
                    "certificate": live("resolver", "certificate.pem"),
                    "private_key": live("resolver", "private.key"),
                }
            }
        }],
        "perms": { "/": { "user": "swlpd" } }
    });
    let client = |id: &str| {
        serde_json::json!({
            "addrs": [["127.0.0.1:0", { "Tls": "resolver.example.com" }]],
            "base": "/",
            "default_auth": "Tls",
            "tls": {
                "identities": {
                    "example.com": {
                        "trusted": s(&ca),
                        "certificate": live(id, "certificate.pem"),
                        "private_key": live(id, "private.key"),
                    }
                }
            }
        })
    };
    std::fs::write(dir.path().join("server.json"), server.to_string()).unwrap();
    std::fs::write(dir.path().join("client.json"), client("client").to_string()).unwrap();
    std::fs::write(dir.path().join("publisher.json"), client("publisher").to_string())
        .unwrap();
    dir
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
    let lab = mint_renew_lab();
    let labs = lab.path().to_str().unwrap().to_string();
    let server_cfg = ServerConfig::load(lab.path().join("server.json")).unwrap();
    let mut pub_cfg = ClientConfig::load(lab.path().join("publisher.json")).unwrap();
    let mut sub_cfg = ClientConfig::load(lab.path().join("client.json")).unwrap();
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
        let sub = Subscriber::new(sub_cfg.clone(), DesiredAuth::Tls { identity: None })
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
    drop(lab);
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
async fn slow_consumer_without_pushback() -> Result<()> {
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
    let publisher = PublisherBuilder::new(cfg.clone()).slack(3).build().await?;
    let v = publisher.publish(Path::from("/local/foo"), Value::from(42))?;
    publisher.flushed().await;
    let (ev_tx, mut ev_rx) = mpsc::unbounded();
    publisher.events(ev_tx);
    // the fast consumer subscribes first, and alone, so that we
    // know which client it is.
    let subscriber = SubscriberBuilder::new(cfg.clone()).build()?;
    let s = subscriber.subscribe(Path::from("/local/foo"));
    let (tx, mut rx) = mpsc::channel(3);
    s.updates(UpdatesFlags::empty(), tx);
    let fast = loop {
        match time::timeout(timeout, ev_rx.next()).await? {
            Some(PEvent::Subscribe(_, cl)) => break cl,
            Some(PEvent::Unsubscribe(_, _)) | Some(PEvent::Destroyed(_)) => (),
            None => bail!("publisher events ended"),
        }
    };
    let slow_sub: JoinHandle<Result<()>> = task::spawn(async move {
        let subscriber = SubscriberBuilder::new(cfg).build()?;
        let s = subscriber.subscribe(Path::from("/local/foo"));
        let (tx, rx) = mpsc::channel(3);
        s.updates(UpdatesFlags::empty(), tx);
        future::pending::<()>().await;
        drop(rx);
        Ok(())
    });
    let pb: JoinHandle<()> = task::spawn(async move {
        loop {
            let mut batch = publisher.start_batch();
            for i in 0..1000 {
                v.update(&mut batch, Value::from(i));
            }
            batch.commit_without_pushback(Some(timeout));
            time::sleep(Duration::from_millis(10)).await;
        }
    });
    let start = Instant::now();
    let mut last_update = Instant::now();
    let mut hb = time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = hb.tick() => {
                // there is no pushback, so the slow consumer
                // should never hold up the fast one, even for the
                // time it takes to time out.
                if last_update.elapsed() > timeout / 2 {
                    bail!("updates stopped, the slow consumer pushed back!")
                }
                if start.elapsed() > timeout * 5 {
                    bail!("the slow consumer was never disconnected!")
                }
            },
            e = ev_rx.select_next_some() => match e {
                PEvent::Unsubscribe(_, cl) if cl == fast => {
                    bail!("the fast consumer was disconnected!")
                }
                // the slow consumer timed out, we are done
                PEvent::Unsubscribe(_, _) => break,
                PEvent::Subscribe(_, _) | PEvent::Destroyed(_) => (),
            },
            _ = rx.select_next_some() => {
                last_update = Instant::now();
            }
        }
    }
    slow_sub.abort();
    pb.abort();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_without_pushback_outside_runtime() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher().clone(), env.subscriber());
    let v = pb.publish(Path::from("/outside_rt"), Value::I64(0))?;
    pb.flushed().await;
    let s = sub.subscribe_nondurable_one(Path::from("/outside_rt"), None).await?;
    let (tx, mut rx) = mpsc::channel(8);
    s.updates(UpdatesFlags::empty(), tx);

    std::thread::spawn(move || {
        let mut batch = pb.start_batch();
        v.update(&mut batch, Value::I64(99));
        batch.commit_without_pushback(Some(Duration::from_secs(5)));
    })
    .join()
    .unwrap();

    let got = time::timeout(Duration::from_secs(5), async {
        while let Some(mut batch) = rx.next().await {
            for (_, ev) in batch.drain(..) {
                if ev == Event::Update(Value::I64(99)) {
                    return Ok(());
                }
            }
        }
        bail!("updates channel closed before receiving committed value")
    })
    .await?;
    got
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
    let s = subscriber.subscribe_nondurable_one(Path::from("/local/foo"), None).await?;
    for i in 0..10u64 {
        let rx = s.write_with_recipt(Value::from(i));
        assert_eq!(time::timeout(timeout, rx).await??, Value::from(i));
    }
    let receipts =
        (0..10_000u64).map(|i| s.write_with_recipt(Value::from(i))).collect::<Vec<_>>();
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
    fn new(priority: PublisherPriority, cfg: crate::config::Config, v: Value) -> Self {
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
    let mut high = PTestPub::new(PublisherPriority::High, cfg.clone(), Value::I64(42));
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
        let s = subscriber
            .subscribe_updates(Path::from("/local/foo"), [(UpdatesFlags::empty(), tx)]);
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
