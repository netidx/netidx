use super::{
    driver::{WriteDriver, run_republish},
    *,
};
use crate::{
    channel::{self, Channel},
    protocol::resolver::{AuthWrite, ClientHello, ServerHelloWrite},
    resolver_client::common::DesiredAuth,
};
use cross_krb5::ClientCtx;
use futures::{StreamExt, channel::mpsc};
use parking_lot::RwLock;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    time,
};

struct CoreHarness {
    core: Core,
    now: Instant,
    events: Vec<WriteEvent>,
    outputs: Vec<Output>,
    path: Path,
}

struct DriverHarness {
    driver: WriteDriver,
    now: Instant,
    in_rx: mpsc::UnboundedReceiver<Input>,
    path: Path,
}

fn referral_with_auth(addrs: &[(SocketAddr, Auth)]) -> Arc<Referral> {
    Arc::new(Referral {
        path: Path::from("/"),
        ttl: None,
        addrs: GPooled::orphan(addrs.iter().cloned().collect()),
    })
}

fn referral(addrs: &[SocketAddr]) -> Arc<Referral> {
    Arc::new(Referral {
        path: Path::from("/"),
        ttl: None,
        addrs: GPooled::orphan(
            addrs.iter().map(|addr| (*addr, Auth::Anonymous)).collect(),
        ),
    })
}

impl CoreHarness {
    fn new(initial: &[SocketAddr]) -> Self {
        let path = Path::from("/test");
        let now = Instant::now();
        let mut core =
            Core::new(referral(initial), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let def_gid = core.default_group;
        core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        core.groups
            .get_mut(&def_gid)
            .unwrap()
            .published
            .insert(key, (0, ToWrite::Publish(path.clone())));
        let mut out = Vec::new();
        for &a in initial {
            core.ensure_member(now, a, true, &mut out);
        }
        let mut h = Self { core, now, events: Vec::new(), outputs: Vec::new(), path };
        h.collect(out);
        h
    }

    fn collect(&mut self, mut out: Vec<Output>) {
        for ev in out.drain(..) {
            if let Output::Report(mut batch) = ev {
                self.events.extend(batch.drain(..));
            } else {
                self.outputs.push(ev);
            }
        }
    }

    fn core(&self) -> &Core {
        &self.core
    }

    fn core_mut(&mut self) -> &mut Core {
        &mut self.core
    }

    fn run(&mut self, f: impl FnOnce(&mut Core, Instant, &mut Vec<Output>)) {
        let mut out = Vec::new();
        f(&mut self.core, self.now, &mut out);
        self.collect(out);
    }

    fn step(&mut self, input: Input) {
        let mut out = Vec::new();
        self.core.step(self.now, input, &mut out);
        self.collect(out);
    }

    fn reconcile(&mut self, addrs: &[SocketAddr]) {
        self.step(Input::Default(referral(addrs)));
    }

    fn publish(&mut self, path: &str, target: &[SocketAddr]) {
        let path = Path::from(ArcStr::from(path));
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let group =
            self.core.ensure_group(Target::Cluster(MemberSet::from_slice(target)));
        self.core.desired.insert(key.clone(), DesiredMeta { group, hop_gen: 0 });
        self.core
            .groups
            .get_mut(&group)
            .unwrap()
            .published
            .insert(key, (1, ToWrite::Publish(path)));
    }

    fn refer(&mut self, from: SocketAddr, path: &str, to: SocketAddr) {
        let r = Arc::new(Referral {
            path: Path::from(ArcStr::from(path)),
            ttl: Some(60),
            addrs: GPooled::orphan(vec![(to, Auth::Anonymous)]),
        });
        self.run(|core, now, out| core.record_referral(now, from, &r, out));
    }

    fn con_id_of(&self, a: SocketAddr) -> ConId {
        self.core.members[&a].state.active_con().expect("active con")
    }

    fn bring_up(
        &mut self,
        a: SocketAddr,
        ttl_expired: bool,
        repub_replies: Vec<(PubKey, u64, FromWrite)>,
    ) -> ConId {
        if matches!(self.core.members[&a].state, ConnState::Idle) {
            self.run(|core, _, out| core.open_member(a, out));
        }
        let con = self.con_id_of(a);
        if matches!(self.core.members[&a].state, ConnState::Opening(_)) {
            self.step(Input::Connected { con, ttl: TTL, ttl_expired, mount: None });
        }
        if let ConnState::Republishing { con: rc, op, n_prefix, .. } =
            self.core.members[&a].state
        {
            let mut prefix_replies = RAWFROMWRITEPOOL.take();
            for _ in 0..n_prefix {
                prefix_replies.push(FromWrite::Unpublished);
            }
            let mut replies = REPUBLISH_REPLIES.take();
            replies.extend(repub_replies);
            let total_pub = {
                let con = &self.core.members[&a];
                con.holding.len()
                    + con
                        .groups
                        .iter()
                        .filter_map(|gid| self.core.groups.get(gid))
                        .map(|g| g.published.len())
                        .sum::<usize>()
            };
            let accepted = total_pub > replies.len();
            self.step(Input::RepublishReplies {
                con: rc,
                op,
                prefix_replies,
                replies,
                accepted,
                complete: true,
            });
        }
        con
    }

    fn fail(&mut self, a: SocketAddr, reason: PublishError) {
        if matches!(self.core.members[&a].state, ConnState::Idle) {
            self.run(|core, _, out| core.open_member(a, out));
        }
        let con = self.con_id_of(a);
        self.step(Input::Lost { con, reason });
    }

    fn errors(&self) -> PublishErrors {
        self.core.condition_for_path(&self.path)
    }
}

impl DriverHarness {
    fn new(initial: &[SocketAddr]) -> Self {
        let path = Path::from("/test");
        let now = Instant::now();
        let (_default_tx, default_rx) = watch::channel(referral(initial));
        let (in_tx, in_rx) = mpsc::unbounded();
        let mut driver = WriteDriver::new(
            default_rx,
            DesiredAuth::Anonymous,
            Arc::new(RwLock::new(AHashMap::default())),
            addr(0),
            PublisherPriority::Normal,
            None,
            None,
            in_tx,
        );
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let def_gid = driver.core.default_group;
        driver
            .core
            .desired
            .insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        driver
            .core
            .groups
            .get_mut(&def_gid)
            .unwrap()
            .published
            .insert(key, (0, ToWrite::Publish(path.clone())));
        let mut out: LPooled<Vec<Output>> = LPooled::take();
        for &a in initial {
            driver.core.ensure_member(now, a, true, &mut out);
        }
        driver.apply_outputs(&mut out);
        Self { driver, now, in_rx, path }
    }

    fn core(&self) -> &Core {
        &self.driver.core
    }

    fn core_mut(&mut self) -> &mut Core {
        &mut self.driver.core
    }

    fn run_core(&mut self, f: impl FnOnce(&mut Core, Instant, &mut Vec<Output>)) {
        let mut out: LPooled<Vec<Output>> = LPooled::take();
        f(&mut self.driver.core, self.now, &mut out);
        self.driver.apply_outputs(&mut out);
    }

    fn reconcile(&mut self, addrs: &[SocketAddr]) {
        self.driver.drive_step(self.now, Input::Default(referral(addrs)));
    }

    fn step(&mut self, input: Input) {
        self.driver.drive_step(self.now, input);
    }

    fn errors(&self) -> PublishErrors {
        self.driver.core.condition_for_path(&self.path)
    }
}

fn addr(member: u16) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], member))
}

#[tokio::test]
async fn settled_states_match_acceptance() {
    for live in 0..=7_usize {
        let addrs: Vec<SocketAddr> = (1..=live as u16).map(addr).collect();
        let mut h = CoreHarness::new(&addrs);
        let path = h.path.clone();
        for mut state in 0..4_usize.pow(live as u32) {
            let mut accepted = false;
            for &a in &addrs {
                let outcome = state % 4;
                state /= 4;
                let con = h.core_mut().members.get_mut(&a).unwrap();
                con.unavailable = if outcome >= 2 {
                    Some(Unavailable::Failed(PublishError::ResolverUnreachable))
                } else {
                    None
                };
                con.refused.clear();
                if outcome % 2 == 1 {
                    con.refused.insert(
                        PubKey { path: path.clone(), kind: PubKind::Val },
                        PublishError::Denied,
                    );
                }
                accepted |= outcome == 0;
            }
            let errors = h.errors();
            assert_eq!(errors.contains(PublishError::NotPublished), !accepted);
        }
    }
}

#[tokio::test]
async fn adding_a_member_waits_for_its_publish_outcome() {
    let mut h = CoreHarness::new(&[addr(1)]);
    let key = PubKey { path: h.path.clone(), kind: PubKind::Val };
    h.bring_up(addr(1), false, vec![(key, 0, FromWrite::Denied)]);
    let refused = h.errors();
    assert!(refused.contains(PublishError::NotPublished));

    h.reconcile(&[addr(1), addr(2)]);
    assert_eq!(h.errors(), refused);
    let added = h.con_id_of(addr(2));
    h.step(Input::Connected { con: added, ttl: TTL, ttl_expired: false, mount: None });
    assert_eq!(h.errors(), refused);
    let ConnState::Republishing { op, n_prefix, .. } = h.core().members[&addr(2)].state
    else {
        panic!("expected republishing");
    };
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    for _ in 0..n_prefix {
        prefix_replies.push(FromWrite::Unpublished);
    }
    h.step(Input::RepublishReplies {
        con: added,
        op,
        prefix_replies,
        replies: REPUBLISH_REPLIES.take(),
        accepted: true,
        complete: true,
    });
    assert_eq!(h.errors(), PublishError::Denied.into());
}

#[tokio::test]
async fn refusing_members_never_report_acceptance_on_recovery() {
    let mut h = CoreHarness::new(&[addr(1), addr(2)]);
    let key = PubKey { path: h.path.clone(), kind: PubKind::Val };
    h.bring_up(addr(1), false, vec![(key.clone(), 0, FromWrite::Denied)]);
    for unavailable in
        [Unavailable::Pending, Unavailable::Failed(PublishError::ResolverUnreachable)]
    {
        {
            let m2 = h.core_mut().members.get_mut(&addr(2)).unwrap();
            if let Some(old) = m2.state.active_con() {
                h.core_mut().con_to_member.remove(&old);
            }
            let m2 = h.core_mut().members.get_mut(&addr(2)).unwrap();
            m2.state = ConnState::Idle;
            m2.degraded = true;
            m2.unavailable = Some(unavailable);
        }
        assert!(h.errors().contains(PublishError::NotPublished));
        h.bring_up(addr(2), true, vec![(key.clone(), 0, FromWrite::Denied)]);
        assert!(h.errors().contains(PublishError::NotPublished));
        assert!(h.errors().contains(PublishError::Denied));
        assert!(!h.errors().contains(PublishError::ResolverUnreachable));
    }
}

#[tokio::test]
async fn retired_connection_events_cannot_affect_its_replacement() {
    let mut h = CoreHarness::new(&[addr(1), addr(2)]);
    h.bring_up(addr(1), false, vec![]);
    let retired = h.bring_up(addr(2), false, vec![]);
    h.reconcile(&[addr(1)]);
    if let Some(c) = h.core_mut().members.get_mut(&addr(2)) {
        c.in_flight = 0;
        c.in_flight_op = None;
        c.queued.clear();
        c.pending_cleanup_since = None;
    }
    h.run(|core, now, out| core.reap_idle_members(now, out));
    h.reconcile(&[addr(1), addr(2)]);
    let replacement = h.con_id_of(addr(2));
    assert_ne!(replacement, retired);
    for input in [
        Input::Lost { con: retired, reason: PublishError::ResolverUnreachable },
        Input::Connected { con: retired, ttl: TTL, ttl_expired: true, mount: None },
        Input::RepublishReplies {
            con: retired,
            op: WaveId::new(),
            prefix_replies: RAWFROMWRITEPOOL.take(),
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: true,
        },
    ] {
        h.step(input);
        assert!(h.errors().is_empty());
        assert_eq!(h.core().members[&addr(2)].unavailable, Some(Unavailable::Pending));
    }
}

#[tokio::test]
async fn config_auth_change_replaces_connection() {
    let mut h = CoreHarness::new(&[addr(1)]);
    let before = h.bring_up(addr(1), false, vec![]);
    let new_auth = Auth::Tls { name: arcstr::literal!("resolver.example.com") };
    h.step(Input::Default(referral_with_auth(&[(addr(1), new_auth.clone())])));
    let after = h.con_id_of(addr(1));
    assert_ne!(before, after);
    assert_eq!(h.core().members[&addr(1)].auth, new_auth);
    assert_eq!(h.core().members[&addr(1)].unavailable, Some(Unavailable::Pending));
    h.step(Input::Lost { con: before, reason: PublishError::ResolverUnreachable });
    assert_eq!(h.core().members[&addr(1)].unavailable, Some(Unavailable::Pending));
}

async fn accept(listener: &TcpListener) -> Result<Channel> {
    let (mut stream, _) = listener.accept().await?;
    assert_eq!(channel::read_raw::<u64, _, 1024>(&mut stream).await?, 3);
    channel::write_raw(&mut stream, &3u64).await?;
    let hello = channel::read_raw::<ClientHello, _, 1024>(&mut stream).await?;
    assert!(matches!(hello, ClientHello::WriteOnly(_)));
    channel::write_raw(
        &mut stream,
        &ServerHelloWrite {
            ttl: TTL,
            ttl_expired: false,
            auth: AuthWrite::Anonymous,
            resolver_id: listener.local_addr()?,
            refused: None,
            mount: None,
        },
    )
    .await?;
    Ok(Channel::new::<ClientCtx, _>(None, stream))
}

#[tokio::test]
async fn a_new_connection_reports_up_only_after_republish() -> Result<()> {
    time::timeout(Duration::from_secs(5), async {
        for reply in [FromWrite::Published, FromWrite::Denied] {
            let listener = TcpListener::bind(addr(0)).await?;
            let a = listener.local_addr()?;
            let mut h = DriverHarness::new(&[a]);
            let mut con = accept(&listener).await?;
            let connected = h.in_rx.next().await.unwrap();
            assert!(matches!(connected, Input::Connected { .. }));
            h.step(connected);
            assert!(h.errors().contains(PublishError::NotPublished));
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
            assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(h.path.clone()));
            assert!(h.in_rx.try_recv().is_err());
            assert!(h.errors().contains(PublishError::NotPublished));
            con.send_one(&FromWrite::Unpublished).await?;
            con.send_one(&reply).await?;
            let repub = h.in_rx.next().await.unwrap();
            assert!(matches!(repub, Input::RepublishReplies { complete: true, .. }));
            h.step(repub);
            assert!(matches!(h.core().members[&a].state, ConnState::Ready(_)));
            assert_eq!(
                h.errors().contains(PublishError::NotPublished),
                reply == FromWrite::Denied
            );
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn interrupted_republish_reports_the_replies_it_received() -> Result<()> {
    time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind(addr(0)).await?;
        let a = listener.local_addr()?;
        let mut h = DriverHarness::new(&[]);
        let second = Path::from("/second");
        let def_gid = h.core().default_group;
        let second_key = PubKey { path: second.clone(), kind: PubKind::Val };
        h.core_mut()
            .desired
            .insert(second_key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        h.core_mut()
            .groups
            .get_mut(&def_gid)
            .unwrap()
            .published
            .insert(second_key, (1, ToWrite::Publish(second)));
        h.reconcile(&[a]);
        let mut con = accept(&listener).await?;
        let connected = h.in_rx.next().await.unwrap();
        assert!(matches!(connected, Input::Connected { .. }));
        h.step(connected);
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
        let ToWrite::Publish(denied) = con.receive().await? else {
            bail!("expected a publish")
        };
        let _: ToWrite = con.receive().await?;
        con.send_one(&FromWrite::Unpublished).await?;
        con.send_one(&FromWrite::Denied).await?;
        drop(con);
        let event = h.in_rx.next().await.unwrap();
        assert!(matches!(event, Input::RepublishReplies { complete: false, .. }));
        h.step(event);
        let errors = h.core().condition_for_path(&denied);
        assert!(errors.contains(PublishError::Denied));
        assert!(errors.contains(PublishError::NotPublished));
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn val_and_default_errors_are_tracked_separately() {
    let mut h = CoreHarness::new(&[addr(1)]);
    let val_key = PubKey { path: h.path.clone(), kind: PubKind::Val };
    let def_key = PubKey { path: h.path.clone(), kind: PubKind::Default };
    let def_gid = h.core().default_group;
    let path = h.path.clone();
    h.core_mut()
        .desired
        .insert(def_key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
    h.core_mut()
        .groups
        .get_mut(&def_gid)
        .unwrap()
        .published
        .insert(def_key.clone(), (1, ToWrite::PublishDefault(path.clone())));
    h.bring_up(addr(1), false, vec![(val_key.clone(), 0, FromWrite::Denied)]);
    assert!(h.errors().contains(PublishError::Denied));
    assert!(h.errors().contains(PublishError::NotPublished));
    h.events.clear();

    h.core_mut().desired.remove(&val_key);
    h.core_mut().groups.get_mut(&def_gid).unwrap().published.swap_remove(&val_key);
    h.core_mut().members.get_mut(&addr(1)).unwrap().refused.remove(&val_key);
    h.run(|core, _, out| core.sync_paths_errors([path.clone()], out));
    assert!(h.core().groups[&def_gid].published.contains_key(&def_key));
    assert!(h.errors().is_empty());
    assert_eq!(h.events.len(), 1);
    assert_eq!(h.events[0].path, h.path);
    assert!(h.events[0].errors.is_empty());
}

#[tokio::test]
async fn down_cluster_retry_backs_off_and_resets_on_recovery() {
    let mut h = CoreHarness::new(&[addr(1)]);
    h.bring_up(addr(1), false, vec![]);
    let child_ref = Arc::new(Referral {
        path: Path::from("/a"),
        ttl: None,
        addrs: GPooled::orphan(vec![(addr(2), Auth::Anonymous)]),
    });
    h.run(|core, now, out| core.record_referral(now, addr(1), &child_ref, out));
    let child_target = Target::Cluster(MemberSet::from_slice(&[addr(2)]));
    let child_gid = h.core_mut().ensure_group(child_target);
    let child_path = Path::from("/a/0");
    let child_key = PubKey { path: child_path.clone(), kind: PubKind::Val };
    h.core_mut()
        .desired
        .insert(child_key.clone(), DesiredMeta { group: child_gid, hop_gen: 0 });
    h.core_mut()
        .groups
        .get_mut(&child_gid)
        .unwrap()
        .published
        .insert(child_key, (1, ToWrite::Publish(child_path)));
    h.run(|core, now, out| {
        core.ensure_member(now, addr(2), false, out);
    });

    h.fail(addr(2), PublishError::ResolverUnreachable);
    assert!(h.core().groups[&child_gid].retry_at.is_some());
    assert_eq!(
        h.core().groups[&child_gid].retry_backoff,
        (RETRY_DELAY * 2).min(MAX_RETRY_BACKOFF)
    );

    h.now = h.core().groups[&child_gid].retry_at.unwrap();
    h.step(Input::Tick);
    assert!(h.core().waves.values().any(|w| {
        w.target == Target::Default
            && w.reclaim
                .as_ref()
                .is_some_and(|rc| rc.from_group == child_gid && &*rc.prefix == "/a")
    }));
    assert_eq!(
        h.core().groups[&child_gid].retry_backoff,
        (RETRY_DELAY * 4).min(MAX_RETRY_BACKOFF)
    );

    for _ in 0..8 {
        h.now = h.core().groups[&child_gid].retry_at.unwrap();
        h.step(Input::Tick);
    }
    assert_eq!(h.core().groups[&child_gid].retry_backoff, MAX_RETRY_BACKOFF);

    h.bring_up(addr(2), true, vec![]);
    assert!(h.core().groups[&child_gid].retry_at.is_none());
    assert_eq!(h.core().groups[&child_gid].retry_backoff, RETRY_DELAY);
}

#[tokio::test]
async fn reclaim_probe_denied_still_reports_denied_after_migration() -> Result<()> {
    time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind(addr(0)).await?;
        let root = listener.local_addr()?;
        let mut h = DriverHarness::new(&[root]);
        let mut con = accept(&listener).await?;
        let connected = h.in_rx.next().await.unwrap();
        h.step(connected);
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(h.path.clone()));
        con.send_one(&FromWrite::Unpublished).await?;
        con.send_one(&FromWrite::Published).await?;
        let repub = h.in_rx.next().await.unwrap();
        h.step(repub);
        assert!(matches!(h.core().members[&root].state, ConnState::Ready(_)));

        let child_ref = Arc::new(Referral {
            path: Path::from("/a"),
            ttl: None,
            addrs: GPooled::orphan(vec![(addr(2), Auth::Anonymous)]),
        });
        h.run_core(|core, now, out| core.record_referral(now, root, &child_ref, out));
        let child_target = Target::Cluster(MemberSet::from_slice(&[addr(2)]));
        let child_gid = h.core_mut().ensure_group(child_target);
        let denied_path = Path::from("/a/0");
        let denied_key = PubKey { path: denied_path.clone(), kind: PubKind::Val };
        h.core_mut()
            .desired
            .insert(denied_key.clone(), DesiredMeta { group: child_gid, hop_gen: 0 });
        h.core_mut()
            .groups
            .get_mut(&child_gid)
            .unwrap()
            .published
            .insert(denied_key.clone(), (1, ToWrite::Publish(denied_path.clone())));

        h.run_core(|core, now, out| {
            core.launch_reclaim_probe(
                now,
                child_gid,
                Path::from("/a"),
                Target::Default,
                None,
                out,
            );
        });
        assert_eq!(
            con.receive::<ToWrite>().await?,
            ToWrite::Publish(denied_path.clone())
        );
        con.send_one(&FromWrite::Denied).await?;
        while h.core().desired[&denied_key].group != h.core().default_group {
            let ev = h.in_rx.next().await.unwrap();
            h.step(ev);
        }

        assert_eq!(
            con.receive::<ToWrite>().await?,
            ToWrite::Publish(denied_path.clone())
        );
        con.send_one(&FromWrite::Denied).await?;
        while !h.core().condition_for_path(&denied_path).contains(PublishError::Denied) {
            let ev = h.in_rx.next().await.unwrap();
            h.step(ev);
        }
        assert!(
            h.core()
                .condition_for_path(&denied_path)
                .contains(PublishError::NotPublished)
        );
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn grow_accept_after_interleaved_unpublish_republishes_and_drains_in_flight()
-> Result<()> {
    time::timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind(addr(0)).await?;
        let m2 = listener.local_addr()?;
        let m1 = addr(1);
        let mut h = DriverHarness::new(&[m1, m2]);
        let mut con = accept(&listener).await?;
        loop {
            let ev = h.in_rx.next().await.unwrap();
            let is_m2_connected = matches!(
                ev,
                Input::Connected { con: id, .. }
                    if h.core().con_to_member.get(&id) == Some(&m2)
            );
            h.step(ev);
            if is_m2_connected {
                break;
            }
        }
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Clear);
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(h.path.clone()));
        con.send_one(&FromWrite::Unpublished).await?;
        con.send_one(&FromWrite::Published).await?;
        while !matches!(h.core().members[&m2].state, ConnState::Ready(_)) {
            let ev = h.in_rx.next().await.unwrap();
            h.step(ev);
        }

        let path = Path::from("/t/0");
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        let old_set = MemberSet::from_slice(&[m1]);
        let old_gid = h.core_mut().ensure_group(Target::Cluster(old_set.clone()));
        h.core_mut()
            .desired
            .insert(key.clone(), DesiredMeta { group: old_gid, hop_gen: 1 });
        h.core_mut()
            .groups
            .get_mut(&old_gid)
            .unwrap()
            .published
            .insert(key.clone(), (1, ToWrite::Publish(path.clone())));

        h.run_core(|core, now, out| {
            core.reconcile_groups(now, None, out);
        });
        assert!(h.core().in_flight_keys.contains_key(&key));

        let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        unpubs.push((m2, key.clone(), 1));
        h.run_core(|core, now, out| core.unpublish_batch(now, &mut unpubs, out));

        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(path.clone()));
        con.send_one(&FromWrite::Published).await?;
        while !matches!(
            &h.core().members[&m2].in_flight_op,
            Some(InFlightOp::Batch(q)) if !q.is_wave
        ) {
            let ev = h.in_rx.next().await.unwrap();
            h.step(ev);
        }
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Unpublish(path.clone()));
        con.send_one(&FromWrite::Unpublished).await?;

        while !h.core().in_flight_keys.is_empty()
            || !h.core().members[&m2].queued.is_empty()
        {
            let ev = h.in_rx.next().await.unwrap();
            h.step(ev);
        }
        assert!(h.core().group_contains(h.core().desired[&key].group, m2));
        assert_eq!(con.receive::<ToWrite>().await?, ToWrite::Publish(path.clone()));
        con.send_one(&FromWrite::Published).await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn failed_member_in_multi_member_grow_wave_is_reprobed_on_up() {
    let m1 = addr(1);
    let m2 = addr(2);
    let m3 = addr(3);
    let mut h = CoreHarness::new(&[m1, m2, m3]);
    let path = Path::from("/t/0");
    let key = PubKey { path: path.clone(), kind: PubKind::Val };
    let old_set = MemberSet::from_slice(&[m1]);
    let old_gid = h.core_mut().ensure_group(Target::Cluster(old_set.clone()));
    h.core_mut().desired.insert(key.clone(), DesiredMeta { group: old_gid, hop_gen: 1 });
    h.core_mut()
        .groups
        .get_mut(&old_gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(path)));

    h.run(|core, now, out| {
        core.reconcile_groups(now, None, out);
    });
    let first_wave = *h.core().waves.keys().next().expect("grow wave launched");
    h.fail(m2, PublishError::ResolverUnreachable);
    assert!(h.core().waves.contains_key(&first_wave));
    assert!(!h.core().has_pending_wave_for_key(m2, &key, 1));
    assert!(h.core().has_pending_wave_for_key(m3, &key, 1));
    assert!(h.core().group_contains(h.core().desired[&key].group, m2));

    h.bring_up(m2, true, vec![]);
    assert!(h.core().group_contains(h.core().desired[&key].group, m2));
}

#[tokio::test]
async fn in_flight_keys_shrinks_after_large_batch() {
    let m1 = addr(1);
    let mut h = CoreHarness::new(&[m1]);
    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    for i in 0..4096_usize {
        let path = Path::from(ArcStr::from(format_compact!("/bulk/{i}").as_str()));
        let key = PubKey { path: path.clone(), kind: PubKind::Val };
        items.push(WaveItem {
            req: None,
            seq: i as u64 + 1,
            msg: ToWrite::Publish(path),
            key: Some(key),
            hop_gen: 0,
            settled_for_caller: true,
        });
    }
    h.run(|core, now, out| {
        core.launch_wave(now, Target::Default, 0, LPooled::take(), items, None, out);
    });
    assert_eq!(h.core().in_flight_keys.len(), 4096);
    assert!(h.core().in_flight_keys.capacity() >= 4096);

    h.fail(m1, PublishError::ResolverUnreachable);
    assert!(h.core().in_flight_keys.is_empty());
    assert!(h.core().in_flight_keys.capacity() <= 2048);
}

#[tokio::test]
async fn rolling_add_keeps_sibling_until_it_refers_and_caches_only_on_agreement() {
    let r0 = addr(1);
    let r1 = addr(2);
    let child = addr(3);
    let mut h = CoreHarness::new(&[r0, r1]);
    h.bring_up(r0, false, vec![]);
    h.bring_up(r1, false, vec![]);

    let path = Path::from("/a/x");
    let key = PubKey { path: path.clone(), kind: PubKind::Val };
    let def_gid = h.core().default_group;
    h.core_mut().desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
    h.core_mut()
        .groups
        .get_mut(&def_gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(path.clone())));

    let r = Referral {
        path: Path::from("/a"),
        ttl: Some(60),
        addrs: GPooled::orphan(vec![(child, Auth::Anonymous)]),
    };
    let mut referred = REFERRED.take();
    referred.push((key.clone(), 1, r.clone()));
    h.run(|core, now, out| core.handle_member_referred(now, r0, referred, out));

    let gid = h.core().desired[&key].group;
    assert!(h.core().group_contains(gid, r1));
    assert!(h.core().group_contains(gid, child));
    assert!(!h.core().group_contains(gid, r0));
    assert!(h.core().migrating.is_empty());
    let now = h.now;
    assert_eq!(h.core_mut().route_path(now, &path), Target::Default);

    let mut referred2 = REFERRED.take();
    referred2.push((key.clone(), 1, r));
    h.run(|core, now, out| core.handle_member_referred(now, r1, referred2, out));

    let gid2 = h.core().desired[&key].group;
    assert!(!h.core().group_contains(gid2, r1));
    assert!(h.core().group_contains(gid2, child));
    assert_eq!(
        h.core_mut().route_path(now, &path),
        Target::Cluster(MemberSet::from_slice(&[child]))
    );
}

#[tokio::test]
async fn rolling_remove_adds_restarted_parent_while_keeping_child() {
    let r0 = addr(1);
    let r1 = addr(2);
    let child = addr(3);
    let mut h = CoreHarness::new(&[r0, r1]);
    let con0 = h.bring_up(r0, false, vec![]);
    let con1 = h.bring_up(r1, false, vec![]);

    let child_ref = Arc::new(Referral {
        path: Path::from("/a"),
        ttl: Some(60),
        addrs: GPooled::orphan(vec![(child, Auth::Anonymous)]),
    });
    h.run(|core, now, out| {
        core.record_referral(now, r0, &child_ref, out);
        core.record_referral(now, r1, &child_ref, out);
    });
    let now = h.now;
    assert_eq!(
        h.core_mut().route_path(now, &Path::from("/a/x")),
        Target::Cluster(MemberSet::from_slice(&[child]))
    );

    let path = Path::from("/a/x");
    let key = PubKey { path: path.clone(), kind: PubKind::Val };
    let child_gid =
        h.core_mut().ensure_group(Target::Cluster(MemberSet::from_slice(&[child])));
    h.core_mut()
        .desired
        .insert(key.clone(), DesiredMeta { group: child_gid, hop_gen: 0 });
    h.core_mut()
        .groups
        .get_mut(&child_gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(path.clone())));
    h.run(|core, now, out| {
        core.ensure_member(now, child, false, out);
    });
    h.bring_up(child, true, vec![]);

    // r0 restarts without /a while r1 still refers /a -> child.
    h.step(Input::Lost { con: con0, reason: PublishError::ResolverUnreachable });
    let con0 = h.bring_up(r0, true, vec![]);
    let wave_id =
        *h.core().waves.keys().find(|wid| h.core().waves[wid].reclaim.is_some()).unwrap();
    let mut pub_rep = RAWFROMWRITEPOOL.take();
    pub_rep.push(FromWrite::Published);
    h.step(Input::Replies { con: con0, op: wave_id, replies: pub_rep });
    let mut ref_rep = RAWFROMWRITEPOOL.take();
    ref_rep.push(FromWrite::Referral((*child_ref).clone()));
    h.step(Input::Replies { con: con1, op: wave_id, replies: ref_rep });

    let mid_gid = h.core().desired[&key].group;
    assert!(h.core().group_contains(mid_gid, r0));
    assert!(h.core().group_contains(mid_gid, child));
    assert!(!h.core().group_contains(mid_gid, r1));
    assert_eq!(h.core_mut().route_path(now, &path), Target::Default);

    // Drain the follow-up wave launched to r0 by add_reclaim_keepers before restarting r1.
    if let Some(InFlightOp::Batch(q)) = &h.core().members[&r0].in_flight_op {
        let op = q.op;
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Published);
        h.step(Input::Replies { con: con0, op, replies: rep });
    }

    // Now r1 restarts without /a too; child moves to migrating and Default takes over.
    h.step(Input::Lost { con: con1, reason: PublishError::ResolverUnreachable });
    let con1 = h.bring_up(r1, true, vec![]);
    let wave_id2 =
        *h.core().waves.keys().find(|wid| h.core().waves[wid].reclaim.is_some()).unwrap();
    // Answer any grow probe queued ahead of wave_id2 on r1.
    while let Some(InFlightOp::Batch(q)) = &h.core().members[&r1].in_flight_op
        && q.op != wave_id2
    {
        let op = q.op;
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Published);
        h.step(Input::Replies { con: con1, op, replies: rep });
    }
    let mut rep0 = RAWFROMWRITEPOOL.take();
    rep0.push(FromWrite::Published);
    h.step(Input::Replies { con: con0, op: wave_id2, replies: rep0 });
    let mut rep1 = RAWFROMWRITEPOOL.take();
    rep1.push(FromWrite::Published);
    h.step(Input::Replies { con: con1, op: wave_id2, replies: rep1 });

    assert_eq!(h.core().desired[&key].group, h.core().default_group);
    assert!(h.core().migrating.get(&key).is_some_and(|hs| hs.contains(&child)));
}

#[tokio::test]
async fn a_publish_while_parents_disagree_does_not_send_the_others_again() {
    let (r0, r1, child) = (addr(1), addr(2), addr(3));
    let mut h = CoreHarness::new(&[r0, r1]);
    for r in [r0, r1] {
        h.bring_up(r, false, vec![]);
    }
    h.publish("/a/x", &[r1, child]);
    h.refer(r0, "/a", child);
    let sent = h.core().waves.values().flat_map(|w| w.items.iter()).count();
    assert_eq!(sent, 0, "r0 referred /a again, and what r1 and the child have was sent")
}

#[tokio::test]
async fn asking_about_many_children_does_not_overflow_the_queue() {
    let root = addr(1);
    let mut h = CoreHarness::new(&[root]);
    let con = h.bring_up(root, false, vec![]);
    for i in 0..200 {
        h.publish(&format!("/s{i}/x"), &[addr(100 + i)]);
        h.refer(root, &format!("/s{i}"), addr(100 + i));
    }
    h.step(Input::Lost { con, reason: PublishError::ResolverUnreachable });
    h.bring_up(root, true, vec![]);
    assert!(!h.core().members[&root].lagged);
}

#[tokio::test]
async fn pending_reclaim_probes_drain_all_children() {
    let root = addr(1);
    let mut h = CoreHarness::new(&[root]);
    let con = h.bring_up(root, false, vec![]);
    for i in 0..200_u16 {
        h.publish(&format!("/s{i}/x"), &[addr(100 + i)]);
        h.refer(root, &format!("/s{i}"), addr(100 + i));
    }
    h.step(Input::Lost { con, reason: PublishError::ResolverUnreachable });
    let con = h.bring_up(root, true, vec![]);
    assert_eq!(h.core().waves.len(), MAX_ACTIVE_RECLAIM_PROBES);
    assert_eq!(h.core().pending_reclaim_probes.len(), 200 - MAX_ACTIVE_RECLAIM_PROBES);
    let mut answered = 0_usize;
    while let Some(InFlightOp::Batch(q)) = &h.core().members[&root].in_flight_op {
        assert!(h.core().waves.len() <= MAX_ACTIVE_RECLAIM_PROBES);
        let wave_id = q.op;
        let rc = h.core().waves[&wave_id].reclaim.as_ref().unwrap();
        let prefix = rc.prefix.clone();
        let from_group = rc.from_group;
        let target = *h
            .core()
            .target_members(&h.core().groups[&from_group].target)
            .iter()
            .next()
            .unwrap();
        let mut rep = RAWFROMWRITEPOOL.take();
        rep.push(FromWrite::Referral(Referral {
            path: prefix,
            ttl: Some(60),
            addrs: GPooled::orphan(vec![(target, Auth::Anonymous)]),
        }));
        h.step(Input::Replies { con, op: wave_id, replies: rep });
        answered += 1;
    }
    assert_eq!(answered, 200);
    assert!(h.core().waves.is_empty());
    assert!(h.core().pending_reclaim_probes.is_empty());
    assert!(!h.core().members[&root].lagged);
}

#[test]
fn outputs_are_deterministic_across_runs() {
    fn run_trace(now: Instant) -> Vec<String> {
        let r0 = addr(1);
        let r1 = addr(2);
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let mut trace = Vec::new();
        let mut record = |core: &Core, out: &mut Vec<Output>| {
            for ev in out.drain(..) {
                match ev {
                    Output::Open { addr, .. } => {
                        trace.push(format!("open {addr}"));
                    }
                    Output::Close { con } => {
                        let addr = core.con_to_member.get(&con).copied();
                        trace.push(format!("close {addr:?}"));
                    }
                    Output::Send { con, batch, .. } => {
                        let addr = core.con_to_member[&con];
                        let msgs: Vec<_> = batch.iter().map(|(_, m)| m.clone()).collect();
                        trace.push(format!("send {addr} {msgs:?}"));
                    }
                    Output::Republish { con, prefix, .. } => {
                        let addr = core.con_to_member[&con];
                        trace.push(format!("republish {addr} {prefix:?}"));
                    }
                    Output::FinishSend { result, .. } => {
                        trace.push(format!("finish_send {:?}", result.is_ok()));
                    }
                    Output::FinishClear { result, .. } => {
                        trace.push(format!("finish_clear {:?}", result.is_ok()));
                    }
                    Output::Report(evs) => {
                        let pairs: Vec<_> =
                            evs.iter().map(|e| (e.path.clone(), e.errors)).collect();
                        trace.push(format!("report {pairs:?}"));
                    }
                }
            }
        };

        let req = ReqId::new();
        let mut batch = GPooled::orphan(vec![]);
        for i in (0..12).rev() {
            batch.push(ToWrite::Publish(Path::from(ArcStr::from(
                format_compact!("/c{i}/x").as_str(),
            ))));
        }
        core.step(now, Input::Send { req, batch }, &mut out);
        record(&core, &mut out);

        for r in [r0, r1] {
            let con = core.members[&r].state.active_con().unwrap();
            core.step(
                now,
                Input::Connected { con, ttl: TTL, ttl_expired: false, mount: None },
                &mut out,
            );
            record(&core, &mut out);
            if let ConnState::Republishing { op, n_prefix, .. } = core.members[&r].state {
                let mut prefix_replies = RAWFROMWRITEPOOL.take();
                for _ in 0..n_prefix {
                    prefix_replies.push(FromWrite::Unpublished);
                }
                core.step(
                    now,
                    Input::RepublishReplies {
                        con,
                        op,
                        prefix_replies,
                        replies: REPUBLISH_REPLIES.take(),
                        accepted: !core.member_published_is_empty(r),
                        complete: true,
                    },
                    &mut out,
                );
                record(&core, &mut out);
            }
        }

        for i in (0..12_u16).rev() {
            let r = Arc::new(Referral {
                path: Path::from(ArcStr::from(format_compact!("/c{i}").as_str())),
                ttl: Some(10),
                addrs: GPooled::orphan(vec![(addr(100 + i), Auth::Anonymous)]),
            });
            core.record_referral(now, r0, &r, &mut out);
            core.record_referral(now, r1, &r, &mut out);
            record(&core, &mut out);
            let gid = core
                .ensure_group(Target::Cluster(MemberSet::from_slice(&[addr(100 + i)])));
            let p = Path::from(ArcStr::from(format_compact!("/c{i}/x").as_str()));
            let key = PubKey { path: p, kind: PubKind::Val };
            let mut unpubs = LPooled::take();
            core.move_desired_to_group(now, &key, gid, None, None, &mut unpubs);
        }
        let con0 = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con: con0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        record(&core, &mut out);
        let next = core.next_wakeup().unwrap();
        core.step(next, Input::Tick, &mut out);
        record(&core, &mut out);

        let clear_req = ReqId::new();
        core.step(next, Input::Clear { req: clear_req }, &mut out);
        record(&core, &mut out);
        trace
    }

    let t0 = Instant::now();
    let baseline = run_trace(t0);
    for _ in 0..16 {
        assert_eq!(run_trace(t0), baseline);
    }
}

#[test]
fn multi_member_down_child_reclaim_wave_still_migrates() {
    let root = addr(1);
    let old1 = addr(2);
    let old2 = addr(3);
    let new1 = addr(4);
    let new2 = addr(5);
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[root]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let path = Path::from("/a/b/v");
    let key = PubKey { path: path.clone(), kind: PubKind::Val };

    let old_ref = Arc::new(Referral {
        path: Path::from("/a/b"),
        ttl: Some(60),
        addrs: GPooled::orphan(vec![(old1, Auth::Anonymous), (old2, Auth::Anonymous)]),
    });
    core.record_referral(now, root, &old_ref, &mut out);

    let req = ReqId::new();
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(path.clone()));
    core.step(now, Input::Send { req, batch }, &mut out);
    let con_old1 = core.members[&old1].state.active_con().unwrap();
    let con_old2 = core.members[&old2].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_old1, ttl: TTL, ttl_expired: false, mount: None },
        &mut out,
    );
    if let ConnState::Republishing { op, n_prefix, .. } = core.members[&old1].state {
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        for _ in 0..n_prefix {
            prefix_replies.push(FromWrite::Unpublished);
        }
        core.step(
            now,
            Input::RepublishReplies {
                con: con_old1,
                op,
                prefix_replies,
                replies: REPUBLISH_REPLIES.take(),
                accepted: true,
                complete: true,
            },
            &mut out,
        );
    }
    let pub_wave = *core.waves.keys().next().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    core.step(
        now,
        Input::Replies { con: con_old1, op: pub_wave, replies: rep },
        &mut out,
    );
    core.step(
        now,
        Input::Lost { con: con_old2, reason: PublishError::ResolverUnreachable },
        &mut out,
    );

    // Root restarts and now refers /a/b to [new1, new2], both down.
    core.ensure_member(now, root, false, &mut out);
    core.open_member(root, &mut out);
    let con_root = core.members[&root].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_root, ttl: TTL, ttl_expired: true, mount: None },
        &mut out,
    );
    if let ConnState::Republishing { op, n_prefix, .. } = core.members[&root].state {
        let mut pr = RAWFROMWRITEPOOL.take();
        for _ in 0..n_prefix {
            pr.push(FromWrite::Unpublished);
        }
        core.step(
            now,
            Input::RepublishReplies {
                con: con_root,
                op,
                prefix_replies: pr,
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete: true,
            },
            &mut out,
        );
    }
    let hop0 = *core
        .waves
        .keys()
        .find(|wid| core.waves[wid].reclaim.is_some())
        .expect("hop 0 reclaim probe launched");
    let new_ref = Referral {
        path: Path::from("/a/b"),
        ttl: Some(1),
        addrs: GPooled::orphan(vec![(new1, Auth::Anonymous), (new2, Auth::Anonymous)]),
    };
    let mut ref_rep = RAWFROMWRITEPOOL.take();
    ref_rep.push(FromWrite::Referral(new_ref));
    core.step(
        now,
        Input::Replies { con: con_root, op: hop0, replies: ref_rep },
        &mut out,
    );

    assert!(core.waves.values().any(|w| w.reclaim.is_some() && w.hops == 1));
    let con_new1 = core.members[&new1].state.active_con().unwrap();
    let con_new2 = core.members[&new2].state.active_con().unwrap();

    // new1 fails first, then new2 fails (calling on_member_down -> reap_idle_members
    // before completing hop1). new1 must not be reaped mid-wave and hop1 must migrate
    // the group to [new1, new2].
    core.step(
        now,
        Input::Lost { con: con_new1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(core.members.contains_key(&new1));
    core.step(
        now,
        Input::Lost { con: con_new2, reason: PublishError::ResolverUnreachable },
        &mut out,
    );

    let gid = core.desired[&key].group;
    assert_eq!(
        core.groups[&gid].target,
        Target::Cluster(MemberSet::from_slice(&[new1, new2]))
    );
}

#[test]
fn lagged_member_republishes_with_clear() {
    let r0 = addr(1);
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 2);
    let mut out = Vec::new();

    // Publish /t/keep and /t/drop and bring r0 Ready.
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(Path::from("/t/keep")));
    batch.push(ToWrite::Publish(Path::from("/t/drop")));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    let con0 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con0, ttl: TTL, ttl_expired: false, mount: None },
        &mut out,
    );
    let ConnState::Republishing { op, n_prefix, .. } = core.members[&r0].state else {
        panic!("expected republishing");
    };
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    for _ in 0..n_prefix {
        prefix_replies.push(FromWrite::Unpublished);
    }
    core.step(
        now,
        Input::RepublishReplies {
            con: con0,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: true,
            complete: true,
        },
        &mut out,
    );
    let Some(InFlightOp::Batch(q)) = &core.members[&r0].in_flight_op else {
        panic!("expected initial batch in flight");
    };
    let init_op = q.op;
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    rep.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con0, op: init_op, replies: rep }, &mut out);
    assert!(!core.members[&r0].degraded);

    // Stall r0 with /t/stall, then unpublish /t/drop and overflow max_queue=2.
    let mut stall = GPooled::orphan(vec![]);
    stall.push(ToWrite::Publish(Path::from("/t/stall")));
    core.step(now, Input::Send { req: ReqId::new(), batch: stall }, &mut out);
    let mut unpub = GPooled::orphan(vec![]);
    unpub.push(ToWrite::Unpublish(Path::from("/t/drop")));
    core.step(now, Input::Send { req: ReqId::new(), batch: unpub }, &mut out);
    for i in 0..4 {
        let mut b = GPooled::orphan(vec![]);
        b.push(ToWrite::Publish(Path::from(ArcStr::from(
            format_compact!("/t/m/{i}").as_str(),
        ))));
        core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);
    }
    assert!(core.members[&r0].lagged);
    assert!(core.members[&r0].pending_clear);

    // Link drops and reconnects: Republish must carry ToWrite::Clear in prefix.
    out.clear();
    core.step(
        now,
        Input::Lost { con: con0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let con1 = core.members[&r0].state.active_con().expect("reopened");
    assert_ne!(con1, con0);
    out.clear();
    core.step(
        now,
        Input::Connected { con: con1, ttl: TTL, ttl_expired: false, mount: None },
        &mut out,
    );
    let has_clear_prefix = out.iter().any(|ev| {
        matches!(ev, Output::Republish { prefix, .. } if prefix.as_slice() == [ToWrite::Clear])
    });
    assert!(has_clear_prefix, "expected Republish prefix to begin with Clear");
}

fn republished(con: ConId, op: WaveId, n_prefix: usize) -> Input {
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    prefix_replies.extend((0..n_prefix).map(|_| FromWrite::Unpublished));
    Input::RepublishReplies {
        con,
        op,
        prefix_replies,
        replies: REPUBLISH_REPLIES.take(),
        accepted: true,
        complete: true,
    }
}

/// Every resolver is up and accepts everything.
fn answer_all(core: &mut Core, now: Instant, out: &mut Vec<Output>) {
    while !out.is_empty() {
        for o in mem::take(out) {
            let answer = match o {
                Output::Open { con, .. } => {
                    Input::Connected { con, ttl: 120, ttl_expired: true, mount: None }
                }
                Output::Republish { con, op, prefix, .. } => {
                    republished(con, op, prefix.len())
                }
                Output::Send { con, op, batch } => {
                    let mut replies = RAWFROMWRITEPOOL.take();
                    replies.extend(batch.iter().map(|_| FromWrite::Published));
                    Input::Replies { con, op, replies }
                }
                _ => continue,
            };
            core.step(now, answer, out)
        }
    }
}

/// Moving paths between groups while a republish is in flight does not lose them.
#[tokio::test(flavor = "multi_thread")]
async fn paths_that_move_during_a_republish_are_still_sent() {
    let [r0, r1, a, b] = [1, 2, 3, 4].map(addr);
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let moving = || (0..4).map(|i| ToWrite::Publish(format!("/moves/{i}").into()));
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(Path::from("/held")));
    batch.extend(moving());
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    answer_all(&mut core, now, &mut out);
    let move_to = |core: &mut Core, set: &[SocketAddr]| {
        let group = core.ensure_group(Target::Cluster(MemberSet::from_slice(set)));
        for m in moving() {
            let key = PubKey::from_write(&m).unwrap();
            let mut unpubs = LPooled::take();
            core.move_desired_to_group(now, &key, group, None, None, &mut unpubs);
        }
    };
    for m in [r1, a, b] {
        core.ensure_member(now, m, true, &mut out);
    }
    let _held = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1])));
    move_to(&mut core, &[r1, a]);
    core.open_member(r1, &mut out);
    let con = core.members[&r1].state.active_con().unwrap();
    out.clear();
    let up = Input::Connected { con, ttl: 120, ttl_expired: true, mount: None };
    core.step(now, up, &mut out);
    let (op, prefix, entries) = out
        .drain(..)
        .find_map(|o| match o {
            Output::Republish { con: c, op, prefix, entries } if c == con => {
                Some((op, prefix, entries))
            }
            _ => None,
        })
        .unwrap();
    let n_prefix = prefix.len();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let to = listener.local_addr().unwrap();
    let (client, server) = tokio::join!(TcpStream::connect(to), listener.accept());
    let server = tokio::spawn(async move {
        let mut con = Channel::new::<ClientCtx, TcpStream>(None, server.unwrap().0);
        let mut got = vec![];
        while let Ok(m) = con.receive::<ToWrite>().await {
            got.push(m);
            con.send_one(&FromWrite::Published).await.unwrap();
        }
        got
    });
    let republish = tokio::spawn(async move {
        let mut con = Channel::new::<ClientCtx, TcpStream>(None, client.unwrap());
        run_republish(&mut con, r1, &prefix, &entries).await.is_ok()
    });
    move_to(&mut core, &[r1, b]);
    assert!(republish.await.unwrap());
    let sent = server.await.unwrap();
    core.step(now, republished(con, op, n_prefix), &mut out);
    let mut got: Vec<ToWrite> = sent;
    for o in out {
        if let Output::Send { con: c, batch, .. } = o
            && c == con
        {
            got.extend(batch.iter().map(|(_, m)| m.clone()))
        }
    }
    let missed: Vec<_> = moving().filter(|m| !got.contains(m)).collect();
    assert!(missed.is_empty(), "r1 was never sent {missed:?}");
}

#[test]
fn failed_connect_marks_member_degraded_for_republish() {
    let r0 = addr(1);
    let mut now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();

    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(Path::from("/x")));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    let con0 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con0, ttl: 14, ttl_expired: true, mount: None },
        &mut out,
    );
    let ConnState::Republishing { op, n_prefix, .. } = core.members[&r0].state else {
        panic!("expected republishing");
    };
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    for _ in 0..n_prefix {
        prefix_replies.push(FromWrite::Unpublished);
    }
    core.step(
        now,
        Input::RepublishReplies {
            con: con0,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: true,
            complete: true,
        },
        &mut out,
    );
    let Some(InFlightOp::Batch(q)) = &core.members[&r0].in_flight_op else {
        panic!("expected batch in flight");
    };
    let init_op = q.op;
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con0, op: init_op, replies: rep }, &mut out);
    assert!(!core.members[&r0].degraded);

    // Idle linger closes the socket, then heartbeat opens a new one whose hello is lost.
    while matches!(core.members[&r0].state, ConnState::Ready(_)) {
        now = core.next_wakeup().unwrap();
        core.step(now, Input::Tick, &mut out);
    }
    assert!(matches!(core.members[&r0].state, ConnState::Idle));
    now = core.next_wakeup().unwrap();
    core.step(now, Input::Tick, &mut out);
    let con1 = core.members[&r0].state.active_con().expect("opening for heartbeat");
    core.step(
        now,
        Input::Lost { con: con1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(core.members[&r0].degraded);

    // Next retry gets ttl_expired: false, yet Core must still emit Output::Republish.
    now = core.next_wakeup().unwrap();
    core.step(now, Input::Tick, &mut out);
    let con2 = core.members[&r0].state.active_con().expect("reopening");
    out.clear();
    core.step(
        now,
        Input::Connected { con: con2, ttl: 14, ttl_expired: false, mount: None },
        &mut out,
    );
    assert!(out.iter().any(|ev| matches!(ev, Output::Republish { .. })));
}

fn raw_referral(path: &str, addrs: &[SocketAddr]) -> Referral {
    Referral {
        path: Path::from(path.to_owned()),
        ttl: None,
        addrs: GPooled::orphan(
            addrs.iter().map(|addr| (*addr, Auth::Anonymous)).collect(),
        ),
    }
}

fn connect_empty(core: &mut Core, now: Instant, a: SocketAddr, out: &mut Vec<Output>) {
    let con = core.members[&a].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con, ttl: 120, ttl_expired: true, mount: None },
        out,
    );
    if let ConnState::Republishing { op, n_prefix, .. } = core.members[&a].state {
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        for _ in 0..n_prefix {
            prefix_replies.push(FromWrite::Unpublished);
        }
        core.step(
            now,
            Input::RepublishReplies {
                con,
                op,
                prefix_replies,
                replies: REPUBLISH_REPLIES.take(),
                accepted: !core.member_published_is_empty(a),
                complete: true,
            },
            out,
        );
    }
}

#[test]
fn reclaim_wave_with_excluded_sibling_referral_replaces_dead_child() {
    let (r0, r1, c0, c1, n0, n1) = (addr(1), addr(2), addr(3), addr(4), addr(5), addr(6));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);

    // r0 refers /a/b to [c0, c1] while r1 is down.
    connect_empty(&mut core, now, r0, &mut out);
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_r1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r0 batch"),
    };
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Referral(raw_referral("/a/b", &[c0, c1])));
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

    for c in [c0, c1] {
        connect_empty(&mut core, now, c, &mut out);
        if let Some(InFlightOp::Batch(q)) = &core.members[&c].in_flight_op {
            let op = q.op;
            let con = core.members[&c].state.active_con().unwrap();
            let mut r = RAWFROMWRITEPOOL.take();
            r.push(FromWrite::Published);
            core.step(now, Input::Replies { con, op, replies: r }, &mut out);
        }
    }
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[c0, c1]))
    );

    // Now c0, c1 die, r0 restarts referring /a/b -> [n0, n1], and r1 comes up referring / -> [r0].
    for c in [c0, c1] {
        let con = core.members[&c].state.active_con().unwrap();
        core.step(
            now,
            Input::Lost { con, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
    }
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let now = now + Duration::from_secs(2);
    core.step(now, Input::Tick, &mut out);
    // r0 reconnects and launches a reclaim probe to [r0, r1].
    connect_empty(&mut core, now, r0, &mut out);
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Referral(raw_referral("/a/b", &[n0, n1])));
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

    // r1 reconnects and replies to the same reclaim probe with "/" -> [r0] (excluded).
    connect_empty(&mut core, now, r1, &mut out);
    let op_r1 = match &core.members[&r1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r1"),
    };
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Referral(raw_referral("/", &[r0])));
    core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: rep }, &mut out);

    // Drain the hop wave on [n0, n1] and any follow-up waves on [r0, r1] and [n0, n1].
    for _ in 0..8 {
        let mut progressed = false;
        for a in [n0, n1, r0, r1] {
            if let Some(con) = core.members.get(&a).and_then(|c| c.state.active_con()) {
                if matches!(core.members[&a].state, ConnState::Opening(_)) {
                    connect_empty(&mut core, now, a, &mut out);
                    progressed = true;
                    continue;
                }
                if let Some(InFlightOp::Batch(q)) = &core.members[&a].in_flight_op {
                    let op = q.op;
                    let n = q.batch.len();
                    let mut r = RAWFROMWRITEPOOL.take();
                    for _ in 0..n {
                        if a == r0 {
                            r.push(FromWrite::Referral(raw_referral("/a/b", &[n0, n1])));
                        } else if a == r1 {
                            r.push(FromWrite::Referral(raw_referral("/", &[r0])));
                        } else {
                            r.push(FromWrite::Published);
                        }
                    }
                    core.step(now, Input::Replies { con, op, replies: r }, &mut out);
                    progressed = true;
                }
            }
        }
        if !progressed {
            break;
        }
    }
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[n0, n1])),
        "dead child members must not stay merged into the replacement cluster"
    );
    assert!(core.condition_for_path(&key.path).is_empty());
}

#[test]
fn reclaim_wave_invalidates_router_when_group_empties_under_disagreement() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/d/tmp"), kind: PubKind::Val };
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);

    // r0 fails while r1 refers /d -> [c0], so router caches /d -> [c0].
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    connect_empty(&mut core, now, r1, &mut out);
    let op_r1 = match &core.members[&r1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r1 batch"),
    };
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Referral(raw_referral("/d", &[c0])));
    core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: rep }, &mut out);
    connect_empty(&mut core, now, c0, &mut out);
    if let Some(InFlightOp::Batch(q)) = &core.members[&c0].in_flight_op {
        let op = q.op;
        let con = core.members[&c0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        core.step(now, Input::Replies { con, op, replies: r }, &mut out);
    }
    assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/d"));

    // r0 comes back, launching a reclaim probe on [r0, r1].
    let now = now + Duration::from_secs(2);
    core.step(now, Input::Tick, &mut out);
    connect_empty(&mut core, now, r0, &mut out);

    // Before the reclaim probe finishes, /d/tmp is unpublished so [c0] empties.
    let mut unpub = GPooled::orphan(vec![]);
    unpub.push(ToWrite::Unpublish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch: unpub }, &mut out);

    // r0 accepts the reclaim probe (still keeps /d) while r1 still refers /d -> [c0].
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r0 reclaim probe"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: r }, &mut out);

    let op_r1 = match &core.members[&r1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r1 reclaim probe"),
    };
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Referral(raw_referral("/d", &[c0])));
    core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: r }, &mut out);

    assert!(
        !core.router.live_entries(now).any(|(p, _)| &**p == "/d"),
        "disagreeing parent reclaim must invalidate cached /d even when group emptied"
    );
}

#[test]
fn expired_referral_under_disagreeing_parents_reprobes_parent() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/d/v"), kind: PubKind::Val };
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);

    // r0 is down while r1 caches /d -> [c0] with a 1s TTL.
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    connect_empty(&mut core, now, r1, &mut out);
    let op_r1 = match &core.members[&r1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r1 batch"),
    };
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    let mut short_ref = raw_referral("/d", &[c0]);
    short_ref.ttl = Some(1);
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Referral(short_ref.clone()));
    core.step(now, Input::Replies { con: con_r1, op: op_r1, replies: r }, &mut out);
    connect_empty(&mut core, now, c0, &mut out);
    if let Some(InFlightOp::Batch(q)) = &core.members[&c0].in_flight_op {
        let op = q.op;
        let con = core.members[&c0].state.active_con().unwrap();
        let mut r = RAWFROMWRITEPOOL.take();
        r.push(FromWrite::Published);
        core.step(now, Input::Replies { con, op, replies: r }, &mut out);
    }

    // Simulate r0 already up when /d's referral TTL expires on r1: Tick marks
    // r1's /d referral stale and launches a reclaim probe on Default ([r0, r1]).
    core.members.get_mut(&r0).unwrap().unavailable = None;
    core.members.get_mut(&r0).unwrap().retry_at = None;
    core.members.get_mut(&r0).unwrap().degraded = false;
    let now = now + Duration::from_secs(2);
    core.step(now, Input::Tick, &mut out);

    assert!(
        core.waves
            .values()
            .any(|w| w.reclaim.as_ref().is_some_and(|rc| &*rc.prefix == "/d")),
        "expiring referral under disagreeing parents must reprobe parent"
    );
}

#[test]
fn republish_without_clear_preserves_mid_republish_lagged_pending_clear() {
    let r0 = addr(1);
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected publish wave"),
    };
    let con = core.members[&r0].state.active_con().unwrap();
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.push(FromWrite::Published);
    core.step(now, Input::Replies { con, op, replies }, &mut out);
    assert!(core.members[&r0].has_possible_publish());

    // Drop connection and reconnect with ttl_expired=false and no pending_clear
    // so Republish starts with n_prefix == 0 and sent_clear == false.
    core.step(
        now,
        Input::Lost { con, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let now = now + Duration::from_secs(2);
    core.step(now, Input::Tick, &mut out);
    let con2 = core.members[&r0].state.active_con().unwrap();
    out.clear();
    core.step(
        now,
        Input::Connected {
            con: con2,
            ttl: 120,
            ttl_expired: false,
            mount: Some(Path::from("/")),
        },
        &mut out,
    );
    let repub_op = match core.members[&r0].state {
        ConnState::Republishing { op, n_prefix, sent_clear, .. } => {
            assert_eq!(n_prefix, 0);
            assert!(!sent_clear);
            op
        }
        other => panic!("expected Republishing, got {other:?}"),
    };

    // Overflow queue mid-republish with two Clears -> lagged sets pending_clear.
    core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
    core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
    assert!(core.members[&r0].lagged);
    assert!(core.members[&r0].pending_clear);

    // Complete the old 0-prefix Republish: it must NOT clear pending_clear or sent_keys.
    out.clear();
    core.step(
        now,
        Input::RepublishReplies {
            con: con2,
            op: repub_op,
            prefix_replies: RAWFROMWRITEPOOL.take(),
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: true,
        },
        &mut out,
    );
    assert!(core.members[&r0].pending_clear);
    assert!(core.members[&r0].has_possible_publish());
}

#[test]
fn republish_with_clear_and_no_accepts_clears_sent_keys() {
    let r0 = addr(1);
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    let con = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected {
            con,
            ttl: 120,
            ttl_expired: true,
            mount: Some(Path::from("/")),
        },
        &mut out,
    );
    let repub_op = match core.members[&r0].state {
        ConnState::Republishing { op, sent_clear, .. } => {
            assert!(sent_clear);
            op
        }
        other => panic!("expected Republishing, got {other:?}"),
    };
    let mut b1 = GPooled::orphan(vec![]);
    b1.push(ToWrite::Publish(Path::from("/a/1")));
    core.step(now, Input::Send { req: ReqId::new(), batch: b1 }, &mut out);
    let mut b2 = GPooled::orphan(vec![]);
    b2.push(ToWrite::Publish(Path::from("/a/2")));
    core.step(now, Input::Send { req: ReqId::new(), batch: b2 }, &mut out);
    assert!(core.members[&r0].lagged);

    let mut pr = RAWFROMWRITEPOOL.take();
    pr.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con,
            op: repub_op,
            prefix_replies: pr,
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: true,
        },
        &mut out,
    );
    assert!(!core.members[&r0].has_possible_publish());
    assert!(!core.members[&r0].pending_clear);
}

#[test]
fn confirmed_unpublish_evicts_migrating_holder_and_reports_not_published() {
    let (r0, r1) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let mut b = GPooled::orphan(vec![]);
    b.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected publish wave"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_r0, op, replies: r }, &mut out);

    // Migrate key to a failed r1 while keeping r0 in holding/migrating.
    core.ensure_member(now, r1, false, &mut out);
    core.members.get_mut(&r1).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    let g1 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1])));
    let mut unpubs = LPooled::take();
    core.move_desired_to_group(now, &key, g1, None, None, &mut unpubs);
    assert!(core.migrating.get(&key).is_some_and(|h| h.contains(&r0)));
    assert!(!core.condition_for_path(&key.path).contains(PublishError::NotPublished));

    // Send an unpublish directly to r0 and confirm it; holding must clear and
    // NotPublished must now be reported.
    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    unpubs.push((r0, key.clone(), 1));
    core.unpublish_batch(now, &mut unpubs, &mut out);
    let unpub_op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected unpublish op"),
    };
    let mut ur = RAWFROMWRITEPOOL.take();
    ur.push(FromWrite::Unpublished);
    out.clear();
    core.step(now, Input::Replies { con: con_r0, op: unpub_op, replies: ur }, &mut out);
    assert!(!core.migrating.contains_key(&key));
    assert!(!core.members[&r0].holding.contains_key(&key));
    assert!(core.condition_for_path(&key.path).contains(PublishError::NotPublished));
}

#[test]
fn repurposed_default_member_mount_invalidates_ancestor_router_entry() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.router.add_referral(now, &Path::from("/"), true, r);
    assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/a"));

    // r0 drops and restarts repurposed to mount /a/b.
    let con = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let now = now + Duration::from_secs(2);
    core.step(now, Input::Tick, &mut out);
    let con2 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected {
            con: con2,
            ttl: 120,
            ttl_expired: true,
            mount: Some(Path::from("/a/b")),
        },
        &mut out,
    );
    assert_eq!(core.members[&r0].mount, Some(Path::from("/a/b")));
    assert!(
        !core.router.live_entries(now).any(|(p, _)| &**p == "/a"),
        "ancestor /a router entry must be invalidated when default member mounts /a/b"
    );
}

#[test]
fn walk_path_terminates_on_cycle_with_failed_siblings() {
    let (r0, r1, m0, m1, c0, c1) = (addr(1), addr(2), addr(3), addr(4), addr(5), addr(6));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    for &a in &[r0, r1, m0, m1, c0, c1] {
        core.ensure_member(now, a, false, &mut out);
        core.members.get_mut(&a).unwrap().unavailable = None;
    }
    core.members.get_mut(&m1).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    core.members.get_mut(&c1).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));

    let exp = Some(now + Duration::from_secs(60));
    core.members.get_mut(&r1).unwrap().mount = Some(Path::from("/a/b/c"));
    core.members.get_mut(&r1).unwrap().referred.insert(
        Path::from("/"),
        MemberSet::from_slice(&[c0, c1]),
        exp,
    );
    core.members.get_mut(&c0).unwrap().mount = Some(Path::from("/a/b"));
    core.members.get_mut(&c0).unwrap().referred.insert(
        Path::from("/"),
        MemberSet::from_slice(&[m0, m1]),
        exp,
    );
    core.members.get_mut(&m0).unwrap().mount = Some(Path::from("/a"));
    core.members.get_mut(&m0).unwrap().referred.insert(
        Path::from("/"),
        MemberSet::from_slice(&[r0, r1]),
        exp,
    );

    let walk = core.walk_path(now, &Path::from("/t/v"));
    assert_eq!(&*walk.up_keepers, &[r0]);
    assert!(!walk.cycle);
    assert!(!walk.cut_off);
    for a in [r0, r1, c0, c1, m0, m1] {
        assert!(walk.reached.contains(&a));
    }
}

#[test]
fn plain_published_reply_from_reachable_default_member_readds_keeper() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/1"), kind: PubKind::Val };
    let mut b = GPooled::orphan(vec![]);
    b.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);

    // r1 is initially failed when r0 refers /a/b/1 to c0, so key moves to Cluster([c0]).
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_r1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    connect_empty(&mut core, now, r0, &mut out);
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r0 wave"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Referral(raw_referral("/a", &[c0])));
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: r }, &mut out);
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[c0]))
    );

    // If r1 (still in default_set) replies Published for the current (key, seq)
    // on a plain wave, r1 must be added to the key's group rather than unpublished.
    let cur_seq = core.desired_seq(&key).unwrap();
    core.members.get_mut(&r1).unwrap().unavailable = None;
    let item = WaveItem {
        req: None,
        seq: cur_seq,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 0,
        settled_for_caller: true,
    };
    let mut next_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
    let mut dirty: LPooled<Vec<Path>> = LPooled::take();
    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    core.handle_published_reply(
        now,
        r1,
        &Target::Default,
        &item,
        &mut next_hops,
        &mut dirty,
        &mut unpubs,
    );
    assert!(unpubs.is_empty());
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[r1, c0]))
    );
}

#[test]
fn reconcile_groups_grows_new_key_while_earlier_grow_pending() {
    let (r0, m1, m2, m3) = (addr(9), addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let old_set = MemberSet::from_slice(&[m1, m2]);
    let gid = core.ensure_group(Target::Cluster(old_set));
    let k1 = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let k2 = PubKey { path: Path::from("/a/2"), kind: PubKind::Val };
    core.desired.insert(k1.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(k1.clone(), (1, ToWrite::Publish(k1.path.clone())));

    let grown_ref = Arc::new(Referral::from(raw_referral("/a", &[m1, m2, m3])));
    core.record_referral(now, r0, &grown_ref, &mut out);
    assert!(core.has_pending_wave_for_key(m3, &k1, 1));
    assert!(!core.has_pending_wave_for_key(m3, &k2, 2));

    // Add k2 to the old group while k1's wave to m3 is still in flight.
    core.desired.insert(k2.clone(), DesiredMeta { group: gid, hop_gen: 2 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(k2.clone(), (2, ToWrite::Publish(k2.path.clone())));

    core.reconcile_groups(now, Some(&Path::from("/a")), &mut out);
    assert!(
        core.has_pending_wave_for_key(m3, &k2, 2),
        "reconcile_groups must launch a wave for k2 to m3 even when k1 already has one"
    );
}

#[test]
fn reap_idle_members_drops_dead_member_without_sent_keys() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, c0, true, &mut out);
    core.open_member(c0, &mut out);
    core.members.get_mut(&c0).unwrap().pending_cleanup_since = Some(now);
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    core.reap_idle_members(now, &mut out);
    assert!(
        !core.members.contains_key(&c0),
        "dead member with no sent_keys must clear pending_cleanup_since and be reaped"
    );
}

#[test]
fn migration_wave_acceptance_settles_pending_caller_send() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/1"), kind: PubKind::Val };
    let req = ReqId::new();
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req, batch }, &mut out);

    // r0 refers /a/b -> [c0]; c0 stays connecting so caller's req waits on c0.
    connect_empty(&mut core, now, r0, &mut out);
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected r0 wave"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Referral(raw_referral("/a/b", &[c0])));
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: r }, &mut out);
    assert!(core.send_reqs.contains_key(&req));

    // Grow /a/b to [c0, c1] via referral, launching a req-less wave on c1.
    let grown = Arc::new(Referral::from(raw_referral("/a/b", &[c0, c1])));
    core.record_referral(now, r0, &grown, &mut out);
    connect_empty(&mut core, now, c1, &mut out);
    let op_c1 = match &core.members[&c1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected migration wave on c1"),
    };
    let con_c1 = core.members[&c1].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Published);
    out.clear();
    core.step(now, Input::Replies { con: con_c1, op: op_c1, replies: r }, &mut out);
    assert!(
        out.iter().any(|ev| matches!(ev, Output::FinishSend { req: r_id, result: Ok(_) } if *r_id == req)),
        "acceptance on migration wave must settle pending caller send immediately"
    );

    // Even if c1 then drops and c0 fails, the caller already succeeded.
    core.step(
        now,
        Input::Lost { con: con_c1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    out.clear();
    core.step(
        now,
        Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(
        !out.iter().any(|ev| matches!(ev, Output::FinishSend { .. })),
        "already-settled send must not be answered again on dead peer failure"
    );
}

#[test]
fn referral_dropping_failed_member_immediately_shrinks_group() {
    let (r0, h0, h1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(
        Arc::new(Referral::from(raw_referral("/a/b/c", &[r0]))),
        RetryJitter::Pinned(1),
        DEFAULT_MAX_QUEUE,
    );
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    // r0 (mounted at /a/b/c) initially refers "/" -> [h0, h1], pinning failed h1.
    let old_ref = Arc::new(Referral::from(raw_referral("/", &[h0, h1])));
    core.record_referral_no_reconcile(now, r0, &old_ref, &mut out);
    let key = PubKey { path: Path::from("/d/v"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h0, h1])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, h0, false, &mut out);
    core.open_member(h0, &mut out);
    connect_empty(&mut core, now, h0, &mut out);
    core.ensure_member(now, h1, false, &mut out);
    core.members.get_mut(&h1).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));

    // Reconcile while r0 still refers [h0, h1] must keep failed h1.
    core.reconcile_groups(now, None, &mut out);
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[h0, h1]))
    );

    // When r0 replaces "/" -> [h0] (dropping h1), failed h1 is immediately dropped.
    let new_ref = Arc::new(Referral::from(raw_referral("/", &[h0])));
    core.record_referral(now, r0, &new_ref, &mut out);
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[h0]))
    );
}

#[test]
fn stale_hop_publish_acceptance_unpublishes_untracked_member() {
    let (r0, r1) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.ensure_member(now, r1, false, &mut out);
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.default_group;
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 2 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    let item = WaveItem {
        req: None,
        seq: 1,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 1,
        settled_for_caller: true,
    };
    let mut next_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
    let mut dirty: LPooled<Vec<Path>> = LPooled::take();
    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    core.handle_published_reply(
        now,
        r1,
        &Target::Default,
        &item,
        &mut next_hops,
        &mut dirty,
        &mut unpubs,
    );
    assert_eq!(
        unpubs.as_slice(),
        &[(r1, key, 1)],
        "stale hop acceptance from non-holding member must queue an unpublish"
    );
}

#[test]
fn plain_published_reply_drops_dead_unreferred_child_on_replace() {
    let (r0, r1, h2, h3) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    for m in [r0, r1, h2, h3] {
        core.ensure_member(now, m, false, &mut out);
    }
    let r_new = Arc::new(Referral::from(raw_referral("/a", &[h3])));
    core.record_referral_no_reconcile(now, r0, &r_new, &mut out);
    core.members.get_mut(&h2).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1, h2])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    let item = WaveItem {
        req: None,
        seq: 1,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 1,
        settled_for_caller: true,
    };
    let mut next_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
    let mut dirty: LPooled<Vec<Path>> = LPooled::take();
    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    core.handle_published_reply(
        now,
        h3,
        &Target::Cluster(MemberSet::from_slice(&[h3])),
        &item,
        &mut next_hops,
        &mut dirty,
        &mut unpubs,
    );
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[r1, h3])),
        "dead unreferred non-default member h2 must be dropped when h3 accepts"
    );
}

#[test]
fn lagged_partial_republish_preserves_pending_clear_across_lost() {
    let r0 = addr(1);
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
    let mut out = Vec::new();
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(Path::from("/a/1")));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected publish wave"),
    };
    let con1 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con1, op, replies: r }, &mut out);

    // Drop connection and enter a Republish with sent_clear = true.
    core.step(
        now,
        Input::Lost { con: con1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    core.members.get_mut(&r0).unwrap().pending_clear = true;
    core.open_member(r0, &mut out);
    let con2 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con2, ttl: 10, ttl_expired: false, mount: None },
        &mut out,
    );
    let rep_op = match core.members[&r0].state {
        ConnState::Republishing { op, sent_clear: true, .. } => op,
        other => panic!("expected Republishing with sent_clear, got {other:?}"),
    };

    // Overflow the queue while Republishing so lagged + pending_clear are set.
    core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
    core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
    assert!(core.members[&r0].lagged);
    assert!(core.members[&r0].pending_clear);

    // Partial republish reply followed by Lost must preserve pending_clear.
    let mut pr = RAWFROMWRITEPOOL.take();
    pr.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con: con2,
            op: rep_op,
            prefix_replies: pr,
            replies: REPUBLISH_REPLIES.take(),
            accepted: true,
            complete: false,
        },
        &mut out,
    );
    assert!(core.members[&r0].pending_clear);
    core.step(
        now,
        Input::Lost { con: con2, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(
        core.members[&r0].pending_clear,
        "pending_clear must stay set after lagged Republish is lost"
    );
}

#[test]
fn reload_replaced_referral_launches_reclaim_even_when_stale_wave_pending() {
    let (r0, r1, h2, h3) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    for m in [r0, r1, h2, h3] {
        core.ensure_member(now, m, false, &mut out);
        core.open_member(m, &mut out);
        connect_empty(&mut core, now, m, &mut out);
    }
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1, h2])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    let old_ref = Arc::new(Referral::from(raw_referral("/a", &[h2])));
    core.record_referral_no_reconcile(now, r0, &old_ref, &mut out);

    // Simulate an in-flight reclaim wave targeting Default that r0 already answered
    // with pre-reload data (only r1 remains in pending_members).
    core.launch_reclaim_probe(
        now,
        gid,
        Path::from("/a"),
        Target::Default,
        None,
        &mut out,
    );
    let old_wave_id = *core.waves.keys().next().unwrap();
    core.waves.get_mut(&old_wave_id).unwrap().pending_members.retain(|a| *a != r0);
    assert!(!core.waves[&old_wave_id].pending_members.contains(&r0));

    // r0 now reports a reloaded referral /a -> [h3]; unified reconcile must move
    // /a/x to [r1, h3] and launch a publish wave to h3 immediately.
    let new_ref = Arc::new(Referral::from(raw_referral("/a", &[h3])));
    core.record_referral(now, r0, &new_ref, &mut out);
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[r1, h3]))
    );
    assert!(
        core.has_pending_wave_for_key(h3, &key, 1),
        "replaced referral from r0 must publish /a/x to newly referred h3"
    );
}

#[test]
fn fire_and_forget_unpublish_referral_records_and_grows_cluster() {
    let (r0, h1, h2) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.ensure_member(now, h1, false, &mut out);
    let old_ref = Arc::new(Referral::from(raw_referral("/a", &[h1])));
    core.record_referral_no_reconcile(now, r0, &old_ref, &mut out);

    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h1])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    let mut unpub = TOWRITEPOOL.take();
    unpub.push((1, ToWrite::Unpublish(Path::from("/a/y"))));
    core.send_fire_and_forget(now, r0, unpub, &mut out);
    let op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected fire-and-forget unpublish in flight"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Referral(raw_referral("/a", &[h1, h2])));
    core.step(now, Input::Replies { con: con_r0, op, replies: r }, &mut out);

    assert!(
        core.has_pending_wave_for_key(h2, &key, 1),
        "referral reply to fire-and-forget Unpublish must record new referral and grow cluster"
    );
}

#[test]
fn seen_refs_distinguishes_different_paths_with_same_addrs() {
    let (r0, h1) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(Path::from("/a/x")));
    batch.push(ToWrite::Publish(Path::from("/b/x")));
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected wave on r0"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Referral(raw_referral("/a", &[h1])));
    r.push(FromWrite::Referral(raw_referral("/b", &[h1])));
    core.step(now, Input::Replies { con: con_r0, op, replies: r }, &mut out);

    let refs: Vec<Path> =
        core.members[&r0].referred.live_entries(now).map(|(p, _)| p.clone()).collect();
    assert!(refs.contains(&Path::from("/a")));
    assert!(
        refs.contains(&Path::from("/b")),
        "batch referrals with identical addrs but distinct paths must both be recorded"
    );
}

#[test]
fn lost_in_flight_publish_for_unheld_key_queues_pending_unpublish() {
    let (r0, h1, h2) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let r_ab = Arc::new(Referral::from(raw_referral("/a/b", &[h2])));
    core.record_referral_no_reconcile(now, r0, &r_ab, &mut out);
    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
    let gid2 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h2])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid2, hop_gen: 1 });
    core.groups
        .get_mut(&gid2)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, h1, false, &mut out);
    core.ensure_member(now, h2, false, &mut out);
    core.open_member(h2, &mut out);
    connect_empty(&mut core, now, h2, &mut out);

    // Move /a/b/x to h1 while sending a publish wave on h2, then drop h2 before reply.
    let gid1 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h1])));
    core.groups.get_mut(&gid2).unwrap().published.swap_remove(&key);
    core.desired.insert(key.clone(), DesiredMeta { group: gid1, hop_gen: 2 });
    core.groups
        .get_mut(&gid1)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    let mut b = TOWRITEPOOL.take();
    b.push((1, ToWrite::Publish(key.path.clone())));
    core.send_fire_and_forget(now, h2, b, &mut out);
    let con_h2 = core.members[&h2].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_h2, reason: PublishError::ResolverUnreachable },
        &mut out,
    );

    let con = core.members.get(&h2).expect(
        "member with lost in-flight unheld publish must not be reaped before cleanup",
    );
    assert!(con.pending_unpublish.contains_key(&key));
    assert!(con.pending_cleanup_since.is_some());
}

#[test]
fn lost_partial_republish_reaps_idle_member_without_sent_keys() {
    let (r0, h1) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, h1, false, &mut out);
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    {
        let con = core.members.get_mut(&h1).unwrap();
        con.pending_unpublish.insert(key.clone(), key.unpublish_msg());
        con.pending_cleanup_since = Some(now);
        con.degraded = true;
    }
    core.open_member(h1, &mut out);
    let con_h1 = core.members[&h1].state.active_con().unwrap();
    // Server restarted (ttl_expired = true), clearing sent_keys, and runs the prefix
    // unpublish; a partial republish reply followed by Lost must reap h1.
    core.step(
        now,
        Input::Connected { con: con_h1, ttl: 10, ttl_expired: true, mount: None },
        &mut out,
    );
    let rep_op = match core.members[&h1].state {
        ConnState::Republishing { op, .. } => op,
        other => panic!("expected Republishing, got {other:?}"),
    };
    let mut pr = RAWFROMWRITEPOOL.take();
    pr.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con: con_h1,
            op: rep_op,
            prefix_replies: pr,
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: false,
        },
        &mut out,
    );
    core.step(
        now,
        Input::Lost { con: con_h1, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(
        !core.members.contains_key(&h1),
        "member with empty sent_keys and published must be reaped after lost partial republish"
    );
}

#[test]
fn batch_publish_succeeds_when_failed_slot_recovers_before_completion() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);

    // Teach router /d -> [c0] while leaving c0 still opening.
    let r_d = Arc::new(Referral::from(raw_referral("/d", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_d, &mut out);
    core.ensure_member(now, c0, false, &mut out);

    // Send a two-item batch: /a/1 goes to r0, /d/1 goes to c0.
    let req = ReqId::new();
    let mut batch = GPooled::orphan(vec![]);
    batch.push(ToWrite::Publish(Path::from("/a/1")));
    batch.push(ToWrite::Publish(Path::from("/d/1")));
    core.step(now, Input::Send { req, batch }, &mut out);

    // r0 drops before replying to /a/1, recording a transient failure for slot 0
    // while slot 1 (/d/1) is still waiting on c0.
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_r0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(core.send_reqs.contains_key(&req));

    // r0 reconnects and republishes /a/1 cleanly before c0 replies to /d/1.
    core.open_member(r0, &mut out);
    let con_r0_2 = core.members[&r0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_r0_2, ttl: 10, ttl_expired: true, mount: None },
        &mut out,
    );
    let rep_op = match core.members[&r0].state {
        ConnState::Republishing { op, .. } => op,
        other => panic!("expected Republishing on r0, got {other:?}"),
    };
    let mut rr = REPUBLISH_REPLIES.take();
    rr.push((
        PubKey { path: Path::from("/a/1"), kind: PubKind::Val },
        1,
        FromWrite::Published,
    ));
    core.step(
        now,
        Input::RepublishReplies {
            con: con_r0_2,
            op: rep_op,
            prefix_replies: RAWFROMWRITEPOOL.take(),
            replies: rr,
            accepted: true,
            complete: true,
        },
        &mut out,
    );

    // Now c0 connects and accepts /d/1: both items were accepted before FinishSend.
    connect_empty(&mut core, now, c0, &mut out);
    let op_c0 = match &core.members[&c0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected wave on c0"),
    };
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    let mut r = RAWFROMWRITEPOOL.take();
    r.push(FromWrite::Published);
    out.clear();
    core.step(now, Input::Replies { con: con_c0, op: op_c0, replies: r }, &mut out);
    assert!(
        out.iter().any(|ev| matches!(
            ev,
            Output::FinishSend { req: id, result: Ok(v) }
                if *id == req && v.as_slice() == [FromWrite::Published, FromWrite::Published]
        )),
        "batch must succeed when transiently failed publish slot recovered before completion"
    );
}

#[test]
fn fire_and_forget_stray_published_reply_unpublishes_key() {
    let (r0, h1) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_keep = Arc::new(Referral::from(raw_referral("/keep", &[h1])));
    core.record_referral_no_reconcile(now, r0, &r_keep, &mut out);
    let keep_key = PubKey { path: Path::from("/keep/y"), kind: PubKind::Val };
    let keep_gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[h1])));
    core.desired.insert(keep_key.clone(), DesiredMeta { group: keep_gid, hop_gen: 1 });
    core.groups
        .get_mut(&keep_gid)
        .unwrap()
        .published
        .insert(keep_key.clone(), (1, ToWrite::Publish(keep_key.path.clone())));
    core.ensure_member(now, h1, false, &mut out);
    core.open_member(h1, &mut out);
    connect_empty(&mut core, now, h1, &mut out);

    // Send a fire-and-forget publish for /a/x to h1 after /a/x is no longer desired.
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let mut batch = TOWRITEPOOL.take();
    batch.push((1, ToWrite::Publish(key.path.clone())));
    core.send_fire_and_forget(now, h1, batch, &mut out);
    let op = match &core.members[&h1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected fire-and-forget publish in flight on h1"),
    };
    let con_h1 = core.members[&h1].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    out.clear();
    core.step(now, Input::Replies { con: con_h1, op, replies: rep }, &mut out);

    assert!(
        out.iter().any(|ev| matches!(
            ev,
            Output::Send { con, batch, .. }
                if *con == con_h1
                    && batch.iter().any(|(_, m)| *m == ToWrite::Unpublish(key.path.clone()))
        )),
        "stray fire-and-forget Published reply on unheld key must queue Unpublish"
    );
}

#[test]
fn reclaim_probe_unpublished_mid_flight_unpublishes_via_in_flight_keys() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);

    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, c0, false, &mut out);
    core.open_member(c0, &mut out);
    connect_empty(&mut core, now, c0, &mut out);

    core.launch_reclaim_probe(
        now,
        gid,
        Path::from("/a"),
        Target::Default,
        None,
        &mut out,
    );
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };

    // Unpublish /a/x while the reclaim probe on r0 is still in flight.
    let mut unpub = GPooled::orphan(vec![]);
    unpub.push(ToWrite::Unpublish(key.path.clone()));
    core.step(now, Input::Send { req: ReqId::new(), batch: unpub }, &mut out);
    let op_c0 = match &core.members[&c0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected unpublish wave on c0"),
    };

    // r0 answers Published to the reclaim probe, then c0 finishes the unpublish wave;
    // finish_wave_keys must send Unpublish(/a/x) to r0 once the key's waves complete.
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    out.clear();
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);
    let mut urep = RAWFROMWRITEPOOL.take();
    urep.push(FromWrite::Unpublished);
    core.step(now, Input::Replies { con: con_c0, op: op_c0, replies: urep }, &mut out);

    assert!(
        out.iter().any(|ev| matches!(
            ev,
            Output::Send { con, batch, .. }
                if *con == con_r0
                    && batch.iter().any(|(_, m)| *m == ToWrite::Unpublish(key.path.clone()))
        )),
        "reclaim probe accepted after unpublish must still unpublish r0 via finish_wave_keys"
    );
}

#[test]
fn disagreeing_middle_cluster_keeps_accepting_sibling_alongside_child() {
    let (r0, m0, m1, c0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[m0, m1])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);

    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[m0, m1])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    for a in [m0, m1] {
        core.ensure_member(now, a, false, &mut out);
        core.open_member(a, &mut out);
        connect_empty(&mut core, now, a, &mut out);
    }
    let r_ab = Arc::new(Referral::from(raw_referral("/a/b", &[c0])));
    core.record_referral_no_reconcile(now, m0, &r_ab, &mut out);

    core.reconcile_groups(now, Some(&Path::from("/a/b")), &mut out);
    let target = &core.groups[&core.desired[&key].group].target;
    assert_eq!(
        *target,
        Target::Cluster(MemberSet::from_slice(&[m1, c0])),
        "m1 still accepts /a/b/x even though m0 refers /a/b -> c0"
    );
}

#[test]
fn reap_idle_members_keeps_live_middle_referrer_for_down_child() {
    let (r0, m0, m1, c0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[m0, m1])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);

    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[m1, c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, m0, false, &mut out);
    let r_ab = Arc::new(Referral::from(raw_referral("/a/b", &[c0])));
    core.record_referral_no_reconcile(now, m0, &r_ab, &mut out);
    for a in [m0, m1, c0] {
        core.ensure_member(now, a, false, &mut out);
        core.open_member(a, &mut out);
        connect_empty(&mut core, now, a, &mut out);
    }

    // Child c0 fails; m0 is idle with no published keys of its own, but its live
    // referral /a/b -> [c0] must not be dropped by reap_idle_members.
    core.members.get_mut(&c0).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    core.reap_idle_members(now, &mut out);
    assert!(core.members.contains_key(&m0), "live referrer m0 must not be reaped");
}

#[test]
fn reclaim_probe_denied_drops_down_child_from_group() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);

    let key = PubKey { path: Path::from("/a/denied"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, c0, false, &mut out);
    core.open_member(c0, &mut out);
    connect_empty(&mut core, now, c0, &mut out);

    core.members.get_mut(&c0).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    core.launch_reclaim_probe(
        now,
        gid,
        Path::from("/a"),
        Target::Default,
        None,
        &mut out,
    );
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Denied);
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

    assert_eq!(
        core.desired[&key].group, core.default_group,
        "Denied reclaim reply on r0 must clear /a referral and drop down child c0"
    );
    assert!(core.members[&r0].referred.is_empty());
}

#[test]
fn note_member_reply_clears_live_referral_on_republish_accept_and_deny() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    for reply in [FromWrite::Published, FromWrite::Denied] {
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
        let def = core.default_group;
        core.desired.insert(key.clone(), DesiredMeta { group: def, hop_gen: 1 });
        core.groups
            .get_mut(&def)
            .unwrap()
            .published
            .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
        core.ensure_member(now, r0, true, &mut out);
        let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
        core.record_referral_no_reconcile(now, r0, &r_a, &mut out);

        let con = core.members[&r0].state.active_con().unwrap();
        core.step(
            now,
            Input::Connected { con, ttl: TTL, ttl_expired: true, mount: None },
            &mut out,
        );
        let op = match core.members[&r0].state {
            ConnState::Republishing { op, .. } => op,
            other => panic!("expected Republishing, got {other:?}"),
        };
        let mut replies = REPUBLISH_REPLIES.take();
        replies.push((key.clone(), 1, reply.clone()));
        core.step(
            now,
            Input::RepublishReplies {
                con,
                op,
                prefix_replies: RAWFROMWRITEPOOL.take(),
                replies,
                accepted: reply == FromWrite::Published,
                complete: true,
            },
            &mut out,
        );
        assert!(
            core.members[&r0].referred.is_empty(),
            "republish {reply:?} on held key must clear r0's live /a referral"
        );
    }
}

#[test]
fn a_wave_that_clears_a_referral_reconciles_its_neighbours() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let k1 = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let k2 = PubKey { path: Path::from("/a/2"), kind: PubKind::Val };
    let batch = GPooled::orphan(vec![ToWrite::Publish(k1.path.clone())]);
    core.step(now, Input::Send { req: ReqId::new(), batch }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    connect_empty(&mut core, now, r1, &mut out);
    let op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) if q.is_wave => q.op,
        _ => panic!("expected a wave to r0"),
    };

    // r0 last sent /a to c0, so k2 is on r1, which keeps it, and on c0.
    let r = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r, &mut out);
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r1, c0])));
    core.next_seq += 1;
    let seq = core.next_seq;
    core.desired.insert(k2.clone(), DesiredMeta { group: gid, hop_gen: 0 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(k2.clone(), (seq, ToWrite::Publish(k2.path.clone())));

    let con = core.members[&r0].state.active_con().unwrap();
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.push(FromWrite::Published);
    core.step(now, Input::Replies { con, op, replies }, &mut out);
    assert_eq!(core.groups[&core.desired[&k2].group].target, Target::Default);
}

#[test]
fn partial_republish_after_clear_drops_sent_keys_and_pending_clear() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, c0, false, &mut out);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.sent_keys.insert(PubKey { path: Path::from("/a/x"), kind: PubKind::Val });
        con.pending_clear = true;
        con.degraded = true;
    }
    core.open_member(c0, &mut out);
    let con_id = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_id, ttl: TTL, ttl_expired: false, mount: None },
        &mut out,
    );
    let op = match core.members[&c0].state {
        ConnState::Republishing { op, sent_clear: true, .. } => op,
        other => panic!("expected Republishing with sent_clear, got {other:?}"),
    };
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    prefix_replies.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con: con_id,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: false,
        },
        &mut out,
    );
    let con = &core.members[&c0];
    assert!(
        con.sent_keys.is_empty(),
        "answered Clear must clear sent_keys even on !complete"
    );
    assert!(!con.pending_clear);
}

#[test]
fn lagged_republish_unpublish_prefix_still_removes_sent_keys() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    core.ensure_member(now, c0, false, &mut out);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.sent_keys.insert(key.clone());
        con.pending_clear = false;
        con.pending_unpublish.insert(key.clone(), ToWrite::Unpublish(key.path.clone()));
        con.degraded = true;
    }
    core.open_member(c0, &mut out);
    let con_id = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_id, ttl: TTL, ttl_expired: false, mount: None },
        &mut out,
    );
    let op = match core.members[&c0].state {
        ConnState::Republishing { op, sent_clear: false, n_prefix: 1, .. } => op,
        other => panic!("expected Republishing with unpublish prefix, got {other:?}"),
    };
    // Member lags mid-republish (e.g. a Clear wave overflows max_queue), wiping pending_unpublish.
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.lagged = true;
        con.pending_clear = true;
        con.pending_unpublish.clear();
    }
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    prefix_replies.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con: con_id,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: true,
        },
        &mut out,
    );
    assert!(
        !core.members.contains_key(&c0),
        "settled republish unpublish prefix must remove sent_keys even when lagged so c0 reaps"
    );
}

#[test]
fn finish_wave_key_skips_unpublish_for_never_sent_member() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let old_key = PubKey { path: Path::from("/a/old"), kind: PubKind::Val };
    core.ensure_member(now, c0, false, &mut out);
    core.ensure_member(now, c1, false, &mut out);
    // c0 already failed long ago with stale sent_keys and expired pending_cleanup_since.
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.sent_keys.insert(old_key);
        con.pending_clear = true;
        con.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        con.pending_cleanup_since = None;
    }
    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    items.push(WaveItem {
        req: None,
        seq: 1,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 1,
        settled_for_caller: true,
    });
    let target = Target::Cluster(MemberSet::from_slice(&[c0, c1]));
    core.launch_wave(now, target, 0, LPooled::take(), items, None, &mut out);
    // c0 never sent /a/x on the wire (still Opening), then fails before reply.
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    // Wave finishes on c1 with Referral away from c0; finish_wave_keys must NOT send
    // Unpublish(/a/x) to c0 since c0 never had /a/x in sent_keys.
    out.clear();
    let con_c1 = core.members[&c1].state.active_con().unwrap();
    connect_empty(&mut core, now, c1, &mut out);
    let op_c1 = match &core.members[&c1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected wave on c1"),
    };
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.push(FromWrite::Referral(raw_referral("/a", &[r0])));
    core.step(now, Input::Replies { con: con_c1, op: op_c1, replies }, &mut out);
    assert!(
        core.members.get(&c0).is_none_or(|c| c.pending_cleanup_since.is_none()),
        "never-sent key must not trigger unpublish or re-arm pending_cleanup_since on dead c0"
    );
}

#[test]
fn batch_publish_recovers_failed_slot_from_same_reply_batch() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let k1 = PubKey { path: Path::from("/d/0"), kind: PubKind::Val };
    let k2 = PubKey { path: Path::from("/t/1"), kind: PubKind::Val };
    let req = ReqId::new();
    let batch = GPooled::orphan(vec![
        ToWrite::Publish(k1.path.clone()),
        ToWrite::Publish(k2.path.clone()),
    ]);
    core.step(now, Input::Send { req, batch }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.members.get_mut(&r0).unwrap().mount = Some(Path::from("/a"));
    core.record_referral_no_reconcile(
        now,
        r0,
        &Arc::new(Referral::from(raw_referral("/", &[c0]))),
        &mut out,
    );
    let seq1 = core.desired_seq(&k1).unwrap();
    let seq2 = core.desired_seq(&k2).unwrap();

    // Simulate k2's caller slot already failed with ReferralLimit while both keys sit in
    // Stranded, and k1's slot is still pending on r0's wave.
    let stranded = core.stranded_group;
    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    core.move_desired_to_group(now, &k1, stranded, None, None, &mut unpubs);
    core.move_desired_to_group(now, &k2, stranded, None, None, &mut unpubs);
    if let Some(w) = core.waves.values_mut().next() {
        let slot2 = w.items[1].req.take().unwrap();
        w.items[1].settled_for_caller = true;
        core.fail_slot(
            now,
            slot2,
            ResolverError::ReferralLimit.err(),
            Some((&k2, seq2)),
            &mut out,
        );
    }

    // A background wave to c0 carries both k1 and k2 and replies [Published, Published].
    let mut bg: LPooled<Vec<WaveItem>> = LPooled::take();
    bg.push(WaveItem {
        req: None,
        seq: seq1,
        msg: ToWrite::Publish(k1.path.clone()),
        key: Some(k1),
        hop_gen: 0,
        settled_for_caller: true,
    });
    bg.push(WaveItem {
        req: None,
        seq: seq2,
        msg: ToWrite::Publish(k2.path.clone()),
        key: Some(k2),
        hop_gen: 0,
        settled_for_caller: true,
    });
    core.launch_wave(
        now,
        Target::Cluster(MemberSet::from_slice(&[c0])),
        0,
        LPooled::take(),
        bg,
        None,
        &mut out,
    );
    connect_empty(&mut core, now, c0, &mut out);
    let op_c0 = match &core.members[&c0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected background wave on c0"),
    };
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    out.clear();
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.push(FromWrite::Published);
    replies.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_c0, op: op_c0, replies }, &mut out);
    let finished = out.iter().find_map(|ev| match ev {
        Output::FinishSend { req: r, result } if *r == req => Some(result.is_ok()),
        _ => None,
    });
    assert_eq!(
        finished,
        Some(true),
        "k1 settling req must wait until k2's Published reply in the same batch moves k2 out of Stranded"
    );
}

#[test]
fn pending_cleanup_since_waits_until_member_is_empty() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), 1);
    let mut out = Vec::new();
    let k1 = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(k1.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(k1.clone(), (1, ToWrite::Publish(k1.path.clone())));
    core.ensure_member(now, c0, true, &mut out);
    connect_empty(&mut core, now, c0, &mut out);
    core.members.get_mut(&c0).unwrap().sent_keys.insert(k1);

    // Queue an unpublish while c0 still holds /a/1, then overflow max_queue = 1.
    let mut b1 = TOWRITEPOOL.take();
    b1.push((2, ToWrite::Unpublish(Path::from("/a/0"))));
    core.send_fire_and_forget(now, c0, b1, &mut out);
    let mut b2 = TOWRITEPOOL.take();
    b2.push((3, ToWrite::Unpublish(Path::from("/a/2"))));
    core.send_fire_and_forget(now, c0, b2, &mut out);
    let mut b3 = TOWRITEPOOL.take();
    b3.push((4, ToWrite::Unpublish(Path::from("/a/3"))));
    core.send_fire_and_forget(now, c0, b3, &mut out);

    assert!(
        core.members[&c0].pending_cleanup_since.is_none(),
        "pending_cleanup_since must not start ticking while c0 still holds published keys"
    );
}

#[test]
fn route_publish_target_clears_referrals_on_cycle() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, c0, false, &mut out);
    core.open_member(c0, &mut out);
    connect_empty(&mut core, now, c0, &mut out);
    core.members.get_mut(&c0).unwrap().mount = Some(Path::from("/a"));
    core.members.get_mut(&c0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[r0]),
        None,
    );

    assert!(core.walk_path(now, &key.path).cycle);
    let mut ensure_retry: LPooled<Vec<SocketAddr>> = LPooled::take();
    let target = core.route_publish_target(now, &key, &mut ensure_retry);
    assert_eq!(target, Target::Default);
    assert!(core.members[&r0].referred.is_empty());
    assert!(core.members[&c0].referred.is_empty());
}

#[test]
fn reconcile_key_list_skips_duplicate_wave_while_publish_pending() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.ensure_member(now, c0, false, &mut out);
    core.open_member(c0, &mut out);
    connect_empty(&mut core, now, c0, &mut out);

    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let def = core.default_group;
    core.desired.insert(key.clone(), DesiredMeta { group: def, hop_gen: 1 });
    core.groups
        .get_mut(&def)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    // Launch a publish wave for (key, seq=1) already in flight to c0.
    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    items.push(WaveItem {
        req: None,
        seq: 1,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 1,
        settled_for_caller: true,
    });
    core.launch_wave(
        now,
        Target::Cluster(MemberSet::from_slice(&[c0])),
        0,
        LPooled::take(),
        items,
        None,
        &mut out,
    );
    let waves_before = core.waves.len();
    // Now r0 refers /a -> [c0] and reconcile runs: it must move key to [c0] without
    // launching a duplicate wave to c0.
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral(now, r0, &r_a, &mut out);
    assert_eq!(
        core.groups[&core.desired[&key].group].target,
        Target::Cluster(MemberSet::from_slice(&[c0]))
    );
    assert_eq!(
        core.waves.len(),
        waves_before,
        "reconcile_key_list must not launch a duplicate wave while (key, seq) is already pending on c0"
    );
}

#[test]
fn reap_idle_members_keeps_live_referrer_when_default_cut_off() {
    let (r0, m0, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    // r0 is Failed (default_cut_off), so walk_path does not reach m0; yet live m0 holds
    // /a/b -> [c0] for published /a/b/x in Cluster([c0]) and must not be reaped.
    core.ensure_member(now, r0, false, &mut out);
    core.members.get_mut(&r0).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key, (1, ToWrite::Publish(Path::from("/a/b/x"))));
    core.ensure_member(now, c0, false, &mut out);
    core.open_member(c0, &mut out);
    connect_empty(&mut core, now, c0, &mut out);
    core.ensure_member(now, m0, false, &mut out);
    let r_ab = Arc::new(Referral::from(raw_referral("/a/b", &[c0])));
    core.record_referral_no_reconcile(now, m0, &r_ab, &mut out);
    core.open_member(m0, &mut out);
    connect_empty(&mut core, now, m0, &mut out);

    core.reap_idle_members(now, &mut out);
    assert!(
        core.members.contains_key(&m0),
        "live referrer m0 for a published Cluster must survive reap_idle_members even while root r0 is down"
    );
}

#[test]
fn probe_member_on_up_seeds_sibling_refs_to_avoid_stampede() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    for i in 0..5 {
        let p = Path::from(format!("/a/{i}"));
        let k = PubKey { path: p.clone(), kind: PubKind::Val };
        core.desired.insert(k.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups
            .get_mut(&gid)
            .unwrap()
            .published
            .insert(k, (i as u64 + 1, ToWrite::Publish(p)));
    }
    // r1 connects for the first time while r0 refers /a -> [c0]: r1 must receive only a
    // 1-path reclaim probe and seed stale /a -> [c0], NOT a 5-path reconcile wave.
    core.ensure_member(now, r1, false, &mut out);
    core.open_member(r1, &mut out);
    out.clear();
    connect_empty(&mut core, now, r1, &mut out);
    let con_r1 = core.members[&r1].state.active_con().unwrap();
    let sent_sizes: Vec<usize> = out
        .iter()
        .filter_map(|ev| match ev {
            Output::Send { con, batch, .. } if *con == con_r1 => Some(batch.len()),
            _ => None,
        })
        .collect();
    assert_eq!(sent_sizes, vec![1], "only 1-path reclaim probe should be sent to r1");
    assert!(core.members[&r1].referred.has_stale(&Path::from("/a")));
}

#[test]
fn handle_default_changed_clears_removed_default_referrals_and_probes_replacement() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    for i in 0..4 {
        let p = Path::from(format!("/a/{i}"));
        let k = PubKey { path: p.clone(), kind: PubKind::Val };
        core.desired.insert(k.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups
            .get_mut(&gid)
            .unwrap()
            .published
            .insert(k, (i as u64 + 1, ToWrite::Publish(p)));
    }
    // Replace default [r0] -> [r1]: r0 must lose its referrals and be reaped, while r1
    // inherits /a as a stale referral with a 1-path reclaim probe instead of moving all 4
    // paths immediately.
    out.clear();
    core.step(now, Input::Default(referral(&[r1])), &mut out);
    assert!(!core.members.contains_key(&r0), "removed default r0 must be reaped");
    assert!(
        core.members[&r1].referred.has_stale(&Path::from("/a")),
        "replacement default r1 must seed stale /a while 1-path reclaim probe is in flight"
    );
    assert_eq!(core.groups[&gid].published.len(), 4);
}

#[test]
fn handle_reclaim_reply_clears_deeper_stale_referrals_on_broader_referral() {
    let (r0, c0, c1, c2) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    // r0 has two stale referrals: /a/b -> [c1] and /a/b/c -> [c2].
    {
        let con = core.members.get_mut(&r0).unwrap();
        con.referred
            .insert_stale_if_absent(Path::from("/a/b"), MemberSet::from_slice(&[c1]));
        con.referred
            .insert_stale_if_absent(Path::from("/a/b/c"), MemberSet::from_slice(&[c2]));
    }
    let key = PubKey { path: Path::from("/a/b/c/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c2])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    core.launch_reclaim_probe(
        now,
        gid,
        Path::from("/a/b"),
        Target::Default,
        Some(r0),
        &mut out,
    );
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    // r0 replies with a broader referral /a -> [c0]: clear_stale_for_path must clear both
    // stale /a/b and deeper stale /a/b/c so lookup resolves to confirmed /a -> [c0].
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Referral(raw_referral("/a", &[c0])));
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);
    assert!(!core.members[&r0].referred.has_stale(&Path::from("/a/b/c")));
    assert_eq!(core.member_live_referral(now, r0, &key.path).map(|(p, _)| p), Some("/a"));
}

#[test]
fn finish_reclaim_wave_follows_up_unshadowed_key_when_narrowed_by_confirmed() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.members
        .get_mut(&r0)
        .unwrap()
        .referred
        .insert_stale_if_absent(Path::from("/a"), MemberSet::from_slice(&[c0]));

    let k_deep = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };
    let k_other = PubKey { path: Path::from("/a/other"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    for (seq, k) in [(1, &k_deep), (2, &k_other)] {
        core.desired.insert(k.clone(), DesiredMeta { group: gid, hop_gen: 1 });
        core.groups
            .get_mut(&gid)
            .unwrap()
            .published
            .insert(k.clone(), (seq, ToWrite::Publish(k.path.clone())));
    }
    // Probe /a using /a/b/x; r0 replies with narrower confirmed /a/b -> [c1].
    core.launch_reclaim_probe(
        now,
        gid,
        Path::from("/a"),
        Target::Default,
        Some(r0),
        &mut out,
    );
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    out.clear();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Referral(raw_referral("/a/b", &[c1])));
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

    // Stale /a stays while a 1-path follow-up probe for /a/other is dispatched to r0.
    assert!(core.members[&r0].referred.has_stale(&Path::from("/a")));
    let probed_other = out.iter().any(|ev| {
        matches!(ev, Output::Send { con, batch, .. }
            if *con == con_r0
                && batch.len() == 1
                && batch[0].1 == ToWrite::Publish(k_other.path.clone()))
    });
    assert!(probed_other, "must launch 1-path follow-up probe for unshadowed /a/other");
}

#[test]
fn finish_reclaim_wave_served_invalidates_router_subtree_without_reconnect() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[c0])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);
    core.router.add_referral(
        now,
        &core.default_ref.path,
        false,
        Arc::new(Referral::from(raw_referral("/a/b", &[c1]))),
    );
    assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/a"));
    assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/a/b"));

    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key, (1, ToWrite::Publish(Path::from("/a/x"))));

    // Reclaim probe on already-connected r0 (not a reconnect) gets Published: rc.served
    // must clear /a and /a/b from core.router so brand-new /a/b/new routes to Default.
    core.launch_reclaim_probe(
        now,
        gid,
        Path::from("/a"),
        Target::Default,
        None,
        &mut out,
    );
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

    assert!(!core.router.live_entries(now).any(|(p, _)| &**p == "/a"));
    assert!(!core.router.live_entries(now).any(|(p, _)| &**p == "/a/b"));
    assert_eq!(core.route_path(now, &Path::from("/a/b/new")), Target::Default);
}

#[test]
fn handle_lost_during_republish_sets_pending_clear_when_empty_with_sent_keys() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, c0, false, &mut out);
    let key = PubKey { path: Path::from("/a/last"), kind: PubKind::Val };
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.sent_keys = SentKeys::Many;
        con.pending_clear = false;
        con.pending_unpublish.insert(key.clone(), ToWrite::Unpublish(key.path.clone()));
        con.degraded = true;
    }
    core.open_member(c0, &mut out);
    let con_id = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_id, ttl: TTL, ttl_expired: false, mount: None },
        &mut out,
    );
    let op = match core.members[&c0].state {
        ConnState::Republishing { op, .. } => op,
        other => panic!("expected Republishing, got {other:?}"),
    };
    // Partial reply settles the unpublish prefix (clearing pending_unpublish) while
    // sent_keys stays SentKeys::Many, then the socket drops before complete.
    let mut prefix_replies = RAWFROMWRITEPOOL.take();
    prefix_replies.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con: con_id,
            op,
            prefix_replies,
            replies: REPUBLISH_REPLIES.take(),
            accepted: false,
            complete: false,
        },
        &mut out,
    );
    core.step(
        now,
        Input::Lost { con: con_id, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    let con = core.members.get(&c0).expect(
        "empty member with SentKeys::Many lost during republish must stay for Clear",
    );
    assert!(con.pending_clear);
    assert!(con.pending_cleanup_since.is_some());
}

#[test]
fn handle_batch_reply_denied_releases_migrating_holder_when_target_refuses() {
    let (r0, old_c0, new_c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/denied"), kind: PubKind::Val };
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let r_old = Arc::new(Referral::from(raw_referral("/a", &[old_c0])));
    core.record_referral_no_reconcile(now, r0, &r_old, &mut out);
    let old_gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[old_c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: old_gid, hop_gen: 1 });
    core.groups
        .get_mut(&old_gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    core.ensure_member(now, old_c0, false, &mut out);
    core.open_member(old_c0, &mut out);
    connect_empty(&mut core, now, old_c0, &mut out);
    core.members.get_mut(&old_c0).unwrap().sent_keys.insert(key.clone());

    // r0 switches /a -> [new_c0]; bring new_c0 Ready first (before moving /a/denied) so
    // the migration goes via a normal wave and new_c0 replies Denied.
    let r_new = Arc::new(Referral::from(raw_referral("/a", &[new_c0])));
    core.record_referral_no_reconcile(now, r0, &r_new, &mut out);
    core.ensure_member(now, new_c0, false, &mut out);
    core.members.get_mut(&new_c0).unwrap().in_flight = 1;
    core.open_member(new_c0, &mut out);
    connect_empty(&mut core, now, new_c0, &mut out);
    core.members.get_mut(&new_c0).unwrap().in_flight = 0;

    let new_gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[new_c0])));
    let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    core.move_desired_to_group(now, &key, new_gid, None, None, &mut unpubs);
    assert!(core.migrating.get(&key).is_some_and(|h| h.contains(&old_c0)));
    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    items.push(WaveItem {
        req: None,
        seq: 1,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 1,
        settled_for_caller: true,
    });
    core.launch_wave(
        now,
        Target::Cluster(MemberSet::from_slice(&[new_c0])),
        0,
        LPooled::take(),
        items,
        None,
        &mut out,
    );
    let op_new = match &core.members[&new_c0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected wave on new_c0"),
    };
    let con_new = core.members[&new_c0].state.active_con().unwrap();
    let con_old = core.members[&old_c0].state.active_con().unwrap();
    out.clear();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Denied);
    core.step(now, Input::Replies { con: con_new, op: op_new, replies: rep }, &mut out);

    assert!(!core.migrating.contains_key(&key), "old_c0 must be released from migrating");
    let unpub_old = out.iter().any(|ev| {
        matches!(ev, Output::Send { con, batch, .. }
            if *con == con_old
                && batch.iter().any(|(_, m)| *m == ToWrite::Unpublish(key.path.clone())))
    });
    assert!(unpub_old, "old_c0 must receive Unpublish once new target refuses");
    let cond = core.condition_for_path(&key.path);
    assert!(
        cond.contains(PublishError::Denied) && cond.contains(PublishError::NotPublished)
    );
}

#[test]
fn reap_idle_members_keeps_in_flight_wire_pub_and_clears_unwatched_router() {
    let (r0, m0, m1, c0, c1) = (addr(1), addr(2), addr(3), addr(4), addr(5));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);

    // Part 1: in_flight_wire_pubs keeps idle c0 alive while c1's reply in the same wave
    // is still pending, so finishing c1 can still unpublish c0 after the key is removed.
    let r_c = Arc::new(Referral::from(raw_referral("/a", &[c0, c1])));
    core.record_referral_no_reconcile(now, r0, &r_c, &mut out);
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let gid = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0, c1])));
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 1 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .published
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    for a in [c0, c1] {
        core.ensure_member(now, a, false, &mut out);
        core.open_member(a, &mut out);
        connect_empty(&mut core, now, a, &mut out);
    }
    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    items.push(WaveItem {
        req: None,
        seq: 1,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 1,
        settled_for_caller: true,
    });
    core.launch_wave(
        now,
        Target::Cluster(MemberSet::from_slice(&[c0, c1])),
        0,
        LPooled::take(),
        items,
        None,
        &mut out,
    );
    let op_c0 = match &core.members[&c0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected wave on c0"),
    };
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_c0, op: op_c0, replies: rep }, &mut out);
    // Remove /a/x from desired and shrink wave target so c0 is idle except in_flight_wire_pubs.
    core.desired.remove(&key);
    core.groups.get_mut(&gid).unwrap().published.swap_remove(&key);
    for w in core.waves.values_mut() {
        w.target = Target::Cluster(MemberSet::from_slice(&[c1]));
    }
    core.reap_idle_members(now, &mut out);
    assert!(
        core.members.contains_key(&c0),
        "c0 must stay alive while in_flight_wire_pubs holds a pending wire publish on it"
    );

    // Part 2: still_watched keeps router[/a/b] when m1 still watches it, then clears it
    // once m1 is also reaped.
    let r_a = Arc::new(Referral::from(raw_referral("/a", &[m0, m1])));
    core.record_referral_no_reconcile(now, r0, &r_a, &mut out);
    for a in [m0, m1] {
        core.ensure_member(now, a, false, &mut out);
        core.members.get_mut(&a).unwrap().unavailable = None;
    }
    let r_ab = Arc::new(Referral::from(raw_referral("/a/b", &[c0])));
    core.record_referral_no_reconcile(now, m0, &r_ab, &mut out);
    core.record_referral_no_reconcile(now, m1, &r_ab, &mut out);
    assert!(core.router.live_entries(now).any(|(p, _)| &**p == "/a/b"));
    // Reap m0 while m1 still watches /a/b -> router keeps /a/b.
    core.members.get_mut(&r0).unwrap().referred.clear();
    core.members.get_mut(&m1).unwrap().in_flight = 1;
    core.reap_idle_members(now, &mut out);
    assert!(!core.members.contains_key(&m0));
    assert!(
        core.router.live_entries(now).any(|(p, _)| &**p == "/a/b"),
        "router must keep /a/b while live m1 still watches it"
    );
    // Now allow m1 to be reaped -> router must drop unwatched /a/b.
    core.members.get_mut(&m1).unwrap().in_flight = 0;
    core.reap_idle_members(now, &mut out);
    assert!(!core.members.contains_key(&m1));
    assert!(
        !core.router.live_entries(now).any(|(p, _)| &**p == "/a/b"),
        "router must remove /a/b once its last watching referrer m1 is reaped"
    );
}
