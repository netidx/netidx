mod invariants;
mod refused;
mod routing;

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
        c.pending_cleanup = PendingCleanup::None;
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
    h.core_mut().members.get_mut(&addr(1)).unwrap().refused.swap_remove(&val_key);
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
        run_republish(&mut con, r1, &prefix, &entries, 120).await.is_ok()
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
