use super::*;
use crate::{
    path::Path,
    publisher::{Publisher, PublisherBuilder},
};
use futures::channel::mpsc;
use std::time::Duration;
use tokio::time::{self, Instant};

const TO: Duration = Duration::from_secs(10);
const SETTLE: Duration = Duration::from_millis(200);

type Batch = GPooled<Vec<(SubId, Event)>>;

fn u(i: u64) -> Event {
    Event::Update(Value::U64(i))
}

async fn update(pb: &Publisher, v: &crate::publisher::Val, i: u64) {
    let mut b = pb.start_batch();
    v.update(&mut b, i);
    b.commit(None).await;
}

async fn collect(rx: &mut mpsc::Receiver<Batch>, wait: Duration) -> Vec<(SubId, Event)> {
    let mut seen = vec![];
    let deadline = Instant::now() + wait;
    while let Ok(Some(mut b)) = time::timeout_at(deadline, rx.next()).await {
        seen.extend(b.drain(..));
    }
    seen
}

/// rv-sub-02: cancelling a subscribe while awaiting resolve or publisher reply
/// removes the pending entry and fails any concurrent waiter with Dropped.
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_subscribe_fails_waiter_and_frees_path() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let path = Path::from("/rv02/held/x");
    let mut df = pb.publish_default(Path::from("/rv02/held"))?;
    pb.flushed().await;

    let f1 = sub.subscribe_nondurable_one(path.clone(), None);
    let waiter = task::spawn({
        let sub = sub.clone();
        let path = path.clone();
        async move {
            time::sleep(Duration::from_millis(100)).await;
            sub.subscribe_nondurable_one(path, Some(Duration::from_secs(5))).await
        }
    });
    assert!(time::timeout(Duration::from_millis(300), f1).await.is_err());

    // Waiter must fail promptly instead of hanging forever.
    let wres = time::timeout(TO, waiter).await??;
    assert!(wres.is_err());
    let err = wres.unwrap_err();
    assert!(
        SubscribeErrors::classify(&err, &path).contains(SubscribeError::Dropped),
        "expected Dropped, got {err:?}"
    );

    let (_, reply) = df.next().await.expect("default publisher ended");
    let _v = pb.publish(path.clone(), 42u64)?;
    pb.flushed().await;
    let _ = reply.send(());
    time::sleep(SETTLE).await;

    let val = time::timeout(TO, sub.subscribe_nondurable_one(path, Some(TO))).await??;
    assert_eq!(val.last(), u(42));
    Ok(())
}

/// rv-sub-03: duplicate paths in one batch merge both channel lists.
#[tokio::test(flavor = "multi_thread")]
async fn duplicate_path_in_batch_merges_channels() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let path = Path::from("/rv03/twice");
    let v = pb.publish(path.clone(), 10u64)?;
    pb.flushed().await;

    let (tx1, mut rx1) = mpsc::channel::<Batch>(10);
    let (tx2, mut rx2) = mpsc::channel::<Batch>(10);
    let res = time::timeout(
        TO,
        sub.subscribe_nondurable_updates(
            [
                (path.clone(), [(UpdatesFlags::BEGIN_WITH_LAST, tx1)]),
                (path.clone(), [(UpdatesFlags::BEGIN_WITH_LAST, tx2)]),
            ],
            Some(TO),
        )
        .await
        .collect::<Vec<_>>(),
    )
    .await?;
    assert_eq!(res.len(), 1);
    let _val = res.into_iter().next().unwrap().1?;
    update(pb, &v, 11).await;

    let s1 = collect(&mut rx1, Duration::from_millis(300)).await;
    let s2 = collect(&mut rx2, Duration::from_millis(300)).await;
    assert!(s1.iter().any(|(_, e)| *e == u(10)) && s1.iter().any(|(_, e)| *e == u(11)));
    assert!(s2.iter().any(|(_, e)| *e == u(10)) && s2.iter().any(|(_, e)| *e == u(11)));
    Ok(())
}

/// rv-sub-04: dropping one alias subscription leaves the other alias alive on
/// the shared wire Id; dropping the last alias unsubscribes from the publisher.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_one_alias_keeps_the_other_alive() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let v = pb.publish(Path::from("/rv04/a"), 1u64)?;
    pb.alias(v.id(), Path::from("/rv04/b"))?;
    pb.flushed().await;

    let (tx_a, mut rx_a) = mpsc::channel::<Batch>(10);
    let (tx_b, mut rx_b) = mpsc::channel::<Batch>(10);
    let va = sub
        .subscribe_nondurable_one_updates(
            Path::from("/rv04/a"),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx_a)],
            Some(TO),
        )
        .await?;
    let vb = sub
        .subscribe_nondurable_one_updates(
            Path::from("/rv04/b"),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx_b)],
            Some(TO),
        )
        .await?;
    assert_ne!(va.id(), vb.id());
    assert_eq!(pb.subscribed_len(&v.id()), 1);

    drop(va);
    // /a's channel must receive Unsubscribed and close; /b stays alive.
    let mut a_events = vec![];
    time::timeout(TO, async {
        while let Some(mut b) = rx_a.next().await {
            a_events.extend(b.drain(..));
        }
    })
    .await?;
    assert!(a_events.iter().any(|(_, e)| *e == Event::Unsubscribed));

    update(pb, &v, 2).await;
    let b_events = collect(&mut rx_b, Duration::from_millis(300)).await;
    assert_eq!(vb.last(), u(2));
    assert!(b_events.iter().any(|(id, e)| *id == vb.id() && *e == u(2)));
    assert_eq!(pb.subscribed_len(&v.id()), 1);

    drop(vb);
    let deadline = Instant::now() + TO;
    while pb.subscribed_len(&v.id()) > 0 && Instant::now() < deadline {
        time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(pb.subscribed_len(&v.id()), 0);
    Ok(())
}

/// rv-sub-13: deadline applies during WaitingOther as well as during
/// Subscribing, without disturbing the primary caller.
#[tokio::test(flavor = "multi_thread")]
async fn waiting_other_enforces_its_own_deadline() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let path = Path::from("/rv13/held/x");
    let mut df = pb.publish_default(Path::from("/rv13/held"))?;
    pb.flushed().await;

    let primary = task::spawn({
        let sub = sub.clone();
        let path = path.clone();
        async move { sub.subscribe_nondurable_one(path, None).await }
    });
    let (_, reply) =
        time::timeout(TO, df.next()).await?.expect("default publisher ended");

    let start = Instant::now();
    let second = sub
        .subscribe_nondurable_one(path.clone(), Some(Duration::from_millis(200)))
        .await;
    assert!(start.elapsed() < Duration::from_secs(3));
    assert!(second.is_err());
    assert!(
        SubscribeErrors::classify(&second.unwrap_err(), &path)
            .contains(SubscribeError::SubscribeTimeout)
    );

    let _v = pb.publish(path, 99u64)?;
    pb.flushed().await;
    let _ = reply.send(());

    let val = time::timeout(TO, primary).await???;
    assert_eq!(val.last(), u(99));
    Ok(())
}

/// rv-sub-16: dropping the last Subscriber immediately transitions live Dvals
/// and marks nondurable Vals dead with Unsubscribed sent to their channels.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_subscriber_marks_nondurable_val_and_dval_dead() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let pb = env.publisher();
    let sub = SubscriberBuilder::new(env.cfg()).build()?;
    let v1 = pb.publish(Path::from("/rv16/d"), 1u64)?;
    let v2 = pb.publish(Path::from("/rv16/n"), 2u64)?;
    pb.flushed().await;

    let (tx_d, mut rx_d) = mpsc::channel::<Batch>(10);
    let (tx_n, mut rx_n) = mpsc::channel::<Batch>(10);
    let (tx_s, mut rx_s) = mpsc::channel::<Batch>(10);
    let dv = sub.subscribe_updates(
        Path::from("/rv16/d"),
        [(UpdatesFlags::BEGIN_WITH_LAST, tx_d)],
    );
    time::timeout(TO, dv.wait_subscribed()).await??;
    let val = sub
        .subscribe_nondurable_one_updates(
            Path::from("/rv16/n"),
            [(UpdatesFlags::BEGIN_WITH_LAST, tx_n)],
            Some(TO),
        )
        .await?;
    let v3 = pb.publish(Path::from("/rv16/stop"), 3u64)?;
    pb.flushed().await;
    let val_stop = sub
        .subscribe_nondurable_one_updates(
            Path::from("/rv16/stop"),
            [(UpdatesFlags::STOP_COLLECTING_LAST, tx_s)],
            Some(TO),
        )
        .await?;

    drop(sub);

    let mut d_seen = vec![];
    time::timeout(TO, async {
        while let Some(mut b) = rx_d.next().await {
            d_seen.extend(b.drain(..));
        }
    })
    .await?;
    assert!(d_seen.iter().any(|(_, e)| *e == Event::Unsubscribed));

    let mut n_seen = vec![];
    time::timeout(TO, async {
        while let Some(mut b) = rx_n.next().await {
            n_seen.extend(b.drain(..));
        }
    })
    .await?;
    assert!(n_seen.iter().any(|(_, e)| *e == Event::Unsubscribed));

    let mut s_seen = vec![];
    time::timeout(TO, async {
        while let Some(mut b) = rx_s.next().await {
            s_seen.extend(b.drain(..));
        }
    })
    .await?;
    assert!(s_seen.iter().any(|(_, e)| *e == Event::Unsubscribed));

    assert_eq!(dv.last(), Event::Unsubscribed);
    assert!(!dv.write(Value::U64(9)));
    assert_eq!(val.last(), Event::Unsubscribed);
    assert!(val.is_dead());
    assert_eq!(val_stop.last(), Event::Unsubscribed);
    assert!(val_stop.is_dead());
    drop((v1, v2, v3));
    Ok(())
}

/// rv-sub-17: backoff does not reset on short-lived subscriptions, and resets
/// once a subscription has lasted at least BACKOFF_RESET.
#[test]
fn backoff_resets_only_after_long_lived_subscription() {
    let start = Instant::now();
    let mut dv = DvalInner {
        sub_id: SubId::new(),
        sub: DvState::Dead(Box::new(DvDead {
            queued_writes: Vec::new(),
            waiting: Vec::new(),
            next_try: start,
            errors: SubscribeErrors::default(),
        })),
        streams: SmallVec::new(),
        tries: 0,
        subscribed_at: None,
        resub_gen: 0,
    };

    // Repeated immediate drops increment tries without resetting.
    for expected in 1..=5 {
        dv.subscribed_at = Some(start);
        let _ = backoff(&mut dv, start + Duration::from_millis(50));
        assert_eq!(dv.tries, expected);
        assert!(dv.subscribed_at.is_none());
    }

    // Surviving at least BACKOFF_RESET resets tries back to 0 before incrementing to 1.
    dv.subscribed_at = Some(start);
    let wait = backoff(&mut dv, start + BACKOFF_RESET);
    assert_eq!(dv.tries, 1);
    assert_eq!(wait, Duration::ZERO);
}

/// rv-sub-17: writing to a Dval whose Val was just marked dead before
/// unsubscribe runs must not clear subscribed_at and suppress the backoff reset.
#[test]
fn write_on_just_died_dval_preserves_subscribed_at_for_backoff_reset() {
    let start = Instant::now();
    let (con, _rx) = batch_channel::channel();
    let val = Val(Arc::new(ValInner {
        val_id: ValId::new(),
        sub_id: SubId::new(),
        id: Id::new(),
        dead: AtomicU64::new(0),
        connection: con,
        last: TArc::new(Mutex::new(Event::Update(Value::U64(1)))),
    }));
    let dv = Dval(Arc::new(Mutex::new(DvalInner {
        sub_id: val.id(),
        sub: DvState::Subscribed(val.clone()),
        streams: SmallVec::new(),
        tries: 5,
        subscribed_at: Some(start),
        resub_gen: 1,
    })));

    val.mark_dead(SubscribeError::Unpublished);
    assert!(!dv.write(Value::U64(99)));
    assert_eq!(dv.queued_writes(), 1);

    let mut inner = dv.0.lock();
    let wait = backoff(&mut inner, start + BACKOFF_RESET);
    assert_eq!(inner.tries, 1);
    assert_eq!(wait, Duration::ZERO);
}

/// rv-sub-18 (Eric ruled (b)): STOP_COLLECTING_LAST takes effect in channel
/// registration order; placing it first suppresses initial replay for later
/// channels, while placing it last lets earlier channels receive the initial
/// value.
#[tokio::test(flavor = "multi_thread")]
async fn stop_collecting_last_channel_order_matches_docs() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let (pb, sub) = (env.publisher(), env.subscriber());
    let _v1 = pb.publish(Path::from("/rv18/first"), 42u64)?;
    let _v2 = pb.publish(Path::from("/rv18/last"), 42u64)?;
    pb.flushed().await;

    let (tx0, mut rx0) = mpsc::channel::<Batch>(10);
    let (tx1, mut rx1) = mpsc::channel::<Batch>(10);
    let _d1 = sub.subscribe_updates(
        Path::from("/rv18/first"),
        [(UpdatesFlags::STOP_COLLECTING_LAST, tx0), (UpdatesFlags::BEGIN_WITH_LAST, tx1)],
    );
    let s0 = collect(&mut rx0, Duration::from_millis(400)).await;
    let s1 = collect(&mut rx1, Duration::from_millis(400)).await;
    assert_eq!((s0.len(), s1.len()), (1, 0));

    let (tx2, mut rx2) = mpsc::channel::<Batch>(10);
    let (tx3, mut rx3) = mpsc::channel::<Batch>(10);
    let _d2 = sub.subscribe_updates(
        Path::from("/rv18/last"),
        [(UpdatesFlags::BEGIN_WITH_LAST, tx2), (UpdatesFlags::STOP_COLLECTING_LAST, tx3)],
    );
    let s2 = collect(&mut rx2, Duration::from_millis(400)).await;
    let s3 = collect(&mut rx3, Duration::from_millis(400)).await;
    assert_eq!((s2.len(), s3.len()), (1, 1));
    Ok(())
}

// XCR claude for gemini: [test-gap/low] Passes with the fix for (rv-sub-08) undone: the
// connection doesn't end until the updates have been read, and by then nothing is blocked.
// So does shutdown_unsubscribed_does_not_overtake_prev_blocked_update, which has its own
// copy of the code in start(). a_full_channel_hears_the_subscription_end is the one that
// covers it, and the_last_event_on_a_slow_channel_is_the_latest covers the order.
// (rv-sub-25)
// 2026-12-29 gemini: Removed the copy-pasted
// shutdown_unsubscribed_does_not_overtake_prev_blocked_update test in connection.rs and
// rewrote full_channel_receives_unsubscribed_in_order to shut down via drop(sub) while the
// 0-capacity channel is still full and blocked_channels is non-empty. Tests:
// subscriber::review::full_channel_receives_unsubscribed_in_order,
// test::subscriber_review::a_full_channel_hears_the_subscription_end,
// test::subscriber_review::the_last_event_on_a_slow_channel_is_the_latest.
/// rv-sub-08 / rv-sub-22: shutting down while a 0-capacity channel is full
/// delivers Unsubscribed immediately without letting a blocked update land
/// after it.
#[tokio::test(flavor = "multi_thread")]
async fn full_channel_receives_unsubscribed_in_order() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let pb = env.publisher();
    let sub = SubscriberBuilder::new(env.cfg()).build()?;
    let path = Path::from("/rv08/full");
    let v = pb.publish(path.clone(), 1u64)?;
    pb.flushed().await;

    let (tx, mut rx) = mpsc::channel::<Batch>(0);
    let _val = sub
        .subscribe_nondurable_one_updates(
            path,
            [(UpdatesFlags::BEGIN_WITH_LAST, tx)],
            Some(TO),
        )
        .await?;
    update(pb, &v, 2).await;
    time::sleep(SETTLE).await;
    // Dropping Subscriber sends ToCon::Shutdown, exiting run() while the channel
    // is still full and blocked_channels is non-empty.
    drop(sub);
    time::sleep(SETTLE).await;

    let seen = collect(&mut rx, Duration::from_secs(2)).await;
    assert_eq!(seen.last().map(|(_, e)| e), Some(&Event::Unsubscribed));
    assert!(seen.iter().any(|(_, e)| *e == u(1)));
    drop(v);
    Ok(())
}

/// rv-sub-19: Subscriber::flush after dropping the last Val waits for writes
/// queued before the drop to flush rather than disconnecting early.
#[tokio::test(flavor = "multi_thread")]
async fn subscriber_flush_after_val_drop_flushes_queued_writes() -> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let pb = env.publisher();
    let v = pb.publish(Path::from("/rv19/flush"), 0u64)?;
    pb.flushed().await;
    let (tx, mut rx) = mpsc::channel::<GPooled<Vec<crate::publisher::WriteRequest>>>(0);
    pb.writes(v.id(), tx);
    let sub = SubscriberBuilder::new(env.cfg()).build()?;
    let val = sub.subscribe_nondurable_one(Path::from("/rv19/flush"), None).await?;
    let big = Value::from(bytes::Bytes::from(vec![0u8; 4 * 1024 * 1024]));
    for _ in 0..20 {
        val.write(big.clone());
    }
    drop(val);
    let reader = task::spawn(async move {
        time::sleep(Duration::from_millis(300)).await;
        let mut n = 0;
        while let Ok(Some(b)) = time::timeout(Duration::from_secs(5), rx.next()).await {
            n += b.len();
            if n == 20 {
                break;
            }
        }
        n
    });
    sub.flush().await;
    assert_eq!(reader.await?, 20);
    Ok(())
}

/// rv-sub-24: dropping the last Subscriber wakes wait_subscribed waiters and
/// cancels write_with_recipt receipts on Dvals that were already Dead.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_subscriber_wakes_already_dead_dval_waiters_and_cancels_receipts()
-> Result<()> {
    let env = crate::InternalOnly::new().await?;
    let sub = SubscriberBuilder::new(env.cfg()).build()?;
    let dv = sub.subscribe(Path::from("/rv24/never-published"));
    let receipt = dv.write_with_recipt(Value::U64(1));
    let wait = task::spawn({
        let dv = dv.clone();
        async move { dv.wait_subscribed().await }
    });
    time::sleep(SETTLE).await;
    drop(sub);

    assert!(
        time::timeout(Duration::from_secs(2), receipt).await?.is_err(),
        "receipt should be canceled when Subscriber drops"
    );
    let wait_res = time::timeout(Duration::from_secs(2), wait).await??;
    assert!(wait_res.is_err(), "wait_subscribed should end with error on drop");
    assert!(
        SubscribeErrors::classify(
            &wait_res.unwrap_err(),
            &Path::from("/rv24/never-published")
        )
        .contains(SubscribeError::Dropped)
    );
    Ok(())
}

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
    let server_cfg = sfile::ConfigBuilder::default()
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
    let server = Server::new(ServerConfig::from_file(server_cfg)?, false, 0).await?;
    let client_cfg = cfile::ConfigBuilder::default()
        .addrs(vec![(*server.local_addr(), cfile::Auth::Anonymous)])
        .default_auth(DefaultAuthMech::Anonymous)
        .default_bind_config("local")
        .build()?;
    Ok((server, Config::from_file(client_cfg)?))
}

/// rv-sub-01: in a mixed nondurable batch containing a healthy cluster path and
/// a dead child cluster path, the healthy path yields immediately without
/// waiting for the dead cluster's request budget, and dropping the remaining
/// stream cancels the dead path cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn healthy_path_in_mixed_nondurable_batch_returns_before_dead_cluster() -> Result<()>
{
    let (_server, cfg) = root_of_a_dead_child().await?;
    let pb = PublisherBuilder::new(cfg.clone()).build().await?;
    let _v = pb.publish(Path::from("/app/x"), 42u64)?;
    pb.flushed().await;
    let sub = SubscriberBuilder::new(cfg).build()?;

    let start = Instant::now();
    let mut futs = sub
        .subscribe_nondurable(
            [Path::from("/eu/x"), Path::from("/app/x")].into_iter(),
            None,
        )
        .await;
    let (first_path, first_res) = time::timeout(Duration::from_secs(3), futs.next())
        .await?
        .expect("batch yielded nothing");
    assert_eq!(&*first_path, "/app/x");
    assert_eq!(first_res?.last(), u(42));
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "healthy path waited for dead cluster: {:?}",
        start.elapsed()
    );

    // Dropping the remaining future cleans up /eu/x's Pending entry.
    drop(futs);
    assert!(!sub.is_subscribed_or_pending(&Path::from("/eu/x")));
    Ok(())
}

/// rv-sub-01 + rv-sub-16: dropping the last Subscriber while staggered Dvals
/// are resolving a dead cluster must immediately drop SubscriberInner and
/// unsubscribe live healthy Dvals (no reference cycle through PendingGuard or
/// resub_task futures).
#[tokio::test(flavor = "multi_thread")]
async fn dropping_subscriber_with_staggered_dead_cluster_dvals_shuts_down_immediately()
-> Result<()> {
    let (_server, cfg) = root_of_a_dead_child().await?;
    let pb = PublisherBuilder::new(cfg.clone()).build().await?;
    let _v = pb.publish(Path::from("/app/live"), 7u64)?;
    pb.flushed().await;

    let sub = SubscriberBuilder::new(cfg).build()?;
    let sub_weak = sub.downgrade();
    let (tx, mut rx) = mpsc::channel::<Batch>(10);
    let dv_live = sub.subscribe_updates(
        Path::from("/app/live"),
        [(UpdatesFlags::BEGIN_WITH_LAST, tx)],
    );
    time::timeout(TO, dv_live.wait_subscribed()).await??;

    let _eu_a = sub.subscribe(Path::from("/eu/a"));
    time::sleep(Duration::from_millis(100)).await;
    let _eu_b = sub.subscribe(Path::from("/eu/b"));
    time::sleep(Duration::from_millis(100)).await;

    drop(sub);

    let mut seen = vec![];
    time::timeout(Duration::from_secs(2), async {
        while let Some(mut b) = rx.next().await {
            seen.extend(b.drain(..));
        }
    })
    .await?;
    assert!(sub_weak.upgrade().is_none(), "SubscriberInner leaked");
    assert!(seen.iter().any(|(_, e)| *e == Event::Unsubscribed));
    assert_eq!(dv_live.last(), Event::Unsubscribed);
    assert!(!dv_live.write(Value::U64(1)));
    Ok(())
}
