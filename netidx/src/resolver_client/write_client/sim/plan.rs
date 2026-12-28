use super::*;
use crate::test::republish::{
    Link,
    hammer::{
        Cluster, Item, Layout, MAX_HOSTS, NAMES, Op, Plan, View, WRITERS, Wait, What,
    },
};
use anyhow::Context;
use parking_lot::Mutex;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    net::{IpAddr, Ipv4Addr},
    sync::atomic::{AtomicU64, Ordering},
};

// ---------------------------------------------------------------------------
// Running hammer plans in memory (including disagreeing-parent start states)
// ---------------------------------------------------------------------------

pub(super) fn host_addr(host: usize) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 20_000 + host as u16)
}

pub(super) fn writer_addr(writer: usize) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 10_000 + writer as u16)
}

pub(super) fn make_referral(path: &str, hosts: &[usize], ttl: Option<u16>) -> Referral {
    Referral {
        path: Path::from(path.to_owned()),
        ttl,
        addrs: GPooled::orphan(
            hosts.iter().map(|h| (host_addr(*h), Auth::Anonymous)).collect(),
        ),
    }
}

fn server_cfg_from_view(
    view: &View,
    referral_ttl: Option<u16>,
    writer_ttl: Duration,
) -> (Option<Referral>, BTreeMap<Path, Referral>, Duration) {
    let parent = view
        .parent
        .as_ref()
        .map(|hosts| make_referral(view.cluster.mount, hosts, referral_ttl));
    let children = view
        .children
        .iter()
        .map(|(m, hosts)| {
            (Path::from((*m).to_owned()), make_referral(m, hosts, referral_ttl))
        })
        .collect();
    (parent, children, writer_ttl)
}

struct SimPlanRunner {
    plan: Plan,
    layout_idx: usize,
    world: SimWorld,
    host_views: Vec<Option<View>>,
    writer_clusters: [Option<(usize, Cluster)>; WRITERS],
    rng: StdRng,
    max_queue: usize,
    /// servers change what may be published while the plan runs
    permissions: bool,
}

impl SimPlanRunner {
    fn new(plan: Plan, max_queue: usize, record_trace: bool) -> Self {
        let now = Instant::now();
        let mut world = SimWorld::new(now);
        world.record_trace = record_trace;
        for h in 0..MAX_HOSTS {
            world.add_server(SimServer::new(
                host_addr(h),
                None,
                BTreeMap::new(),
                Duration::from_secs(120),
            ));
        }
        let rng = StdRng::seed_from_u64(plan.seed ^ 0x51a7_cafe_beef_1234);
        Self {
            plan,
            layout_idx: 0,
            world,
            host_views: vec![None; MAX_HOSTS],
            writer_clusters: std::array::from_fn(|_| None),
            rng,
            max_queue,
            permissions: false,
        }
    }

    /// Take a right away on one server, or give it back.
    fn change_permission(&mut self) {
        let h = self.rng.random_range(0..MAX_HOSTS);
        let path = &NAMES[self.rng.random_range(0..NAMES.len())].path;
        let default = self.rng.random_bool(0.3);
        let srv = self.world.servers.get_mut(&host_addr(h)).unwrap();
        let denied =
            if default { &mut srv.denied_default } else { &mut srv.denied_publish };
        let deny = !denied.remove(path);
        if deny {
            denied.insert(path.clone());
        }
        if self.world.record_trace {
            let what = if deny { "deny" } else { "allow" };
            self.world
                .output_trace
                .push(format!("  h{h}: {what} {path} default={default}"));
        }
    }

    fn layout(&self) -> &Layout {
        &self.plan.layouts[self.layout_idx]
    }

    fn writer_ttl(&self) -> Duration {
        Duration::from_secs(if self.plan.delay_reads { 4 } else { 120 })
    }

    fn ref_ttl(&self) -> Option<u16> {
        // Simulator always gives referrals a TTL (as specified in the design doc);
        // keep long TTLs above the 60s heartbeat interval so heartbeats fire first.
        Some(self.plan.referral_ttl.unwrap_or(180).min(180))
    }

    fn ensure_writer(&mut self, i: usize) -> usize {
        if let Some((idx, _)) = &self.writer_clusters[i] {
            return *idx;
        }
        let clusters = &self.layout().0;
        let cluster = clusters[self.plan.writers[i] % clusters.len()].clone();
        let def_ref = Arc::new(make_referral(cluster.mount, &cluster.hosts, None));
        let seed = self.rng.random::<u64>();
        let idx = self.world.add_writer(
            writer_addr(i),
            def_ref,
            RetryJitter::Rng(seed),
            self.max_queue,
        );
        self.writer_clusters[i] = Some((idx, cluster));
        idx
    }

    fn start_host(&mut self, h: usize) {
        let Some(view) = self.layout().view(h) else { return };
        if self.host_views[h].as_ref() == Some(&view) {
            return;
        }
        let (parent, children, ttl) =
            server_cfg_from_view(&view, self.ref_ttl(), self.writer_ttl());
        self.world.start_server(host_addr(h), parent, children, ttl);
        self.host_views[h] = Some(view);
    }

    fn reload_host(&mut self, h: usize) {
        let Some(new_view) = self.layout().view(h) else { return };
        let same_cluster = self.host_views[h]
            .as_ref()
            .is_some_and(|cur| cur.cluster == new_view.cluster);
        if same_cluster {
            let (parent, children, _) =
                server_cfg_from_view(&new_view, self.ref_ttl(), self.writer_ttl());
            self.world.reload_server(host_addr(h), parent, &children);
            if let Some(cur) = self.host_views[h].as_mut() {
                cur.reload(new_view);
            }
        }
    }

    fn configure_writer(&mut self, i: usize) {
        let Some((w_idx, cur_cluster)) = self.writer_clusters[i].clone() else { return };
        let layout = self.layout();
        let cluster = match layout.0.iter().find(|c| c.mount == cur_cluster.mount) {
            Some(c) => c.clone(),
            None => Cluster {
                mount: cur_cluster.mount,
                hosts: layout.above(cur_cluster.mount).unwrap().hosts.clone(),
            },
        };
        if cluster != cur_cluster {
            let def_ref = Arc::new(make_referral(cluster.mount, &cluster.hosts, None));
            self.world.set_default(w_idx, def_ref);
            self.writer_clusters[i] = Some((w_idx, cluster));
        }
    }

    /// Interleave a random number of network steps in random connection order
    /// to explore asynchronous delivery orderings deterministically from `self.rng`.
    fn interleave_network(&mut self, max_steps: usize) {
        for _ in 0..max_steps {
            let mut actions: Vec<(u8, ConId)> = Vec::new();
            for (&id, c) in self.world.conns.iter() {
                if c.phase == ConnPhase::Connecting {
                    actions.push((0, id));
                }
                if c.phase == ConnPhase::Open && !c.to_server.is_empty() {
                    actions.push((1, id));
                }
                if !c.to_client.is_empty() {
                    actions.push((2, id));
                }
            }
            if actions.is_empty() {
                break;
            }
            let pick = self.rng.random_range(0..actions.len());
            let (kind, id) = actions[pick];
            match kind {
                0 => {
                    self.world.step_connect(id);
                }
                1 => {
                    self.world.step_deliver_to_server(id);
                }
                _ => {
                    self.world.step_deliver_to_client(id);
                }
            }
        }
    }

    fn step_op(&mut self, op: Op) -> Result<()> {
        match op {
            Op::Write(i, items, wait) => {
                let w_idx = self.ensure_writer(i);
                let mut batch = Vec::new();
                let mut has_val: BTreeSet<Path> =
                    self.world.writers[w_idx].values.keys().cloned().collect();
                for Item(what, n) in items {
                    let path = NAMES[n].path.clone();
                    match what {
                        What::Publish(None) if has_val.contains(&path) => continue,
                        What::Publish(None) => {
                            has_val.insert(path.clone());
                            batch.push(ToWrite::Publish(path));
                        }
                        What::Publish(Some(f)) => {
                            has_val.insert(path.clone());
                            batch.push(ToWrite::PublishWithFlags(path, f));
                        }
                        What::PublishDefault => {
                            batch.push(ToWrite::PublishDefaultWithFlags(
                                path,
                                NAMES[n].flags,
                            ));
                        }
                        What::Unpublish => {
                            has_val.remove(&path);
                            batch.push(ToWrite::Unpublish(path));
                        }
                        What::UnpublishDefault => {
                            batch.push(ToWrite::UnpublishDefault(path));
                        }
                    }
                }
                if !batch.is_empty() {
                    let req = self.world.send(w_idx, batch);
                    match wait {
                        Wait::Reply => {
                            for _ in 0..64 {
                                if !self.world.writers[w_idx]
                                    .pending_sends
                                    .contains_key(&req)
                                {
                                    break;
                                }
                                self.interleave_network(4);
                            }
                        }
                        Wait::GiveUp(ms) => {
                            self.interleave_network((ms as usize).min(8) + 1);
                        }
                        Wait::No => {
                            self.interleave_network(2);
                        }
                    }
                }
            }
            Op::Clear(i) => {
                let w_idx = self.ensure_writer(i);
                self.world.clear(w_idx);
                self.interleave_network(4);
            }
            Op::Read(_) => {}
            Op::Stop(h) => {
                self.world.stop_server(host_addr(h));
                self.host_views[h] = None;
            }
            Op::Start(h) => self.start_host(h),
            Op::Reload(h) => self.reload_host(h),
            Op::Link(h, link) => {
                self.world.set_link(host_addr(h), link != Link::Up);
            }
            Op::Delay(_, _) => {}
            Op::Change => {
                self.layout_idx = (self.layout_idx + 1).min(self.plan.layouts.len() - 1);
            }
            Op::Configure(i) => self.configure_writer(i),
            Op::Sleep(ms) => {
                self.interleave_network(8);
                let target = self.world.now + Duration::from_millis(ms);
                self.world.advance_time_to(target);
            }
            Op::Check => {
                self.world.check_settles(20_000)?;
            }
        }
        let steps = self.rng.random_range(0..6);
        self.interleave_network(steps);
        Ok(())
    }

    fn left_over(&self, h: usize) -> bool {
        let gone = |v: &View| self.layout().0.iter().all(|c| c.mount != v.cluster.mount);
        self.layout().of_host(h).is_none()
            && self.host_views[h].as_ref().is_some_and(gone)
    }

    fn settle_plan(&mut self) {
        self.layout_idx = self.plan.layouts.len() - 1;
        for h in 0..MAX_HOSTS {
            self.world.set_link(host_addr(h), false);
            if self.layout().of_host(h).is_none()
                && !(self.plan.kept && self.left_over(h))
            {
                self.world.stop_server(host_addr(h));
                self.host_views[h] = None;
            }
            if self.plan.lost != Some(h) {
                self.start_host(h);
            }
        }
        if let Some(h) = self.plan.lost {
            self.interleave_network(16);
            self.world.stop_server(host_addr(h));
            self.host_views[h] = None;
        }
        for i in 0..WRITERS {
            self.configure_writer(i);
        }
    }

    fn run(mut self) -> Result<SimWorld> {
        let ops = self.plan.ops.clone();
        let trace = self.world.record_trace;
        for (idx, op) in ops.into_iter().enumerate() {
            if trace {
                self.world.output_trace.push(format!("=== OP {idx}: {op:?} ==="));
            }
            if self.permissions && self.rng.random_bool(0.25) {
                self.change_permission();
            }
            self.step_op(op).map_err(|e| {
                if trace {
                    anyhow!(
                        "seed {} step {idx}: {e}\ntrace:\n{}",
                        self.plan.seed,
                        self.world.output_trace.join("\n")
                    )
                } else {
                    anyhow!("seed {} step {idx}: {e}", self.plan.seed)
                }
            })?;
        }
        self.settle_plan();
        if self.permissions && self.rng.random_bool(0.5) {
            for srv in self.world.servers.values_mut() {
                srv.denied_publish.clear();
                srv.denied_default.clear();
            }
        }
        self.world.check_settles(20_000).map_err(|e| {
            if trace {
                anyhow!(
                    "seed {} at end: {e}\ntrace:\n{}",
                    self.plan.seed,
                    self.world.output_trace.join("\n")
                )
            } else {
                anyhow!("seed {} at end: {e}", self.plan.seed)
            }
        })?;
        Ok(self.world)
    }
}

/// Build a plan that *starts* in a disagreeing-parent state (some members of a
/// multi-member cluster know a child while their siblings do not) and exercises
/// publishes, unpublishes, faults, reloads, and rolling completion.
fn run_disagreeing_start_seed(seed: u64, trace: bool) -> Result<()> {
    let mut rng = StdRng::seed_from_u64(seed ^ 0xd15a_9ee0_0001);
    let now = Instant::now();
    let mut world = SimWorld::new(now);
    world.record_trace = trace;
    let ref_ttl = Some(if rng.random_bool(0.5) { 2 } else { 30 });
    let writer_ttl = Duration::from_secs(if rng.random_bool(0.5) { 4 } else { 120 });

    // Layout A: root [0, 1] (or [0, 1, 2]), middle /a [3, 4], leaf /a/b [5]
    let three_root = rng.random_bool(0.5);
    let root_hosts: Vec<usize> = if three_root { vec![0, 1, 2] } else { vec![0, 1] };
    let child_a_hosts = vec![3, 4];
    let child_ab_hosts = vec![5];

    let mk_children = |entries: &[(&str, &[usize])]| -> BTreeMap<Path, Referral> {
        entries
            .iter()
            .map(|(m, hs)| (Path::from((*m).to_owned()), make_referral(m, hs, ref_ttl)))
            .collect()
    };

    // Start in disagreement: host 0 refers /a -> [3, 4], host 1 (and 2 if present) keeps /a!
    // Similarly host 3 refers /a/b -> [5], host 4 keeps /a/b!
    let root_with_child = mk_children(&[("/a", &child_a_hosts)]);
    let root_without_child = BTreeMap::new();
    let mid_with_child = mk_children(&[("/a/b", &child_ab_hosts)]);
    let mid_without_child = BTreeMap::new();
    let mid_parent = Some(make_referral("/a", &root_hosts, ref_ttl));
    let leaf_parent = Some(make_referral("/a/b", &child_a_hosts, ref_ttl));

    let mut add_up = |h: usize,
                      parent: Option<Referral>,
                      children: BTreeMap<Path, Referral>| {
        let mut s =
            SimServer::new(host_addr(h), parent.clone(), children.clone(), writer_ttl);
        s.start(parent, children, writer_ttl);
        world.add_server(s);
    };
    add_up(0, None, root_with_child.clone());
    add_up(1, None, root_without_child.clone());
    if three_root {
        let ch = if rng.random_bool(0.5) {
            root_with_child.clone()
        } else {
            root_without_child.clone()
        };
        add_up(2, None, ch);
    }
    add_up(3, mid_parent.clone(), mid_with_child.clone());
    add_up(4, mid_parent.clone(), mid_without_child.clone());
    add_up(5, leaf_parent.clone(), BTreeMap::new());

    // Optional denied path on one server (covers rv-client-49 under disagreement!).
    if rng.random_bool(0.3) {
        let target_h = root_hosts[rng.random_range(0..root_hosts.len())];
        world
            .servers
            .get_mut(&host_addr(target_h))
            .unwrap()
            .denied_publish
            .insert(Path::from("/a/denied"));
    }

    let start_cluster = if rng.random_bool(0.7) {
        ("/", root_hosts.as_slice())
    } else {
        ("/a", child_a_hosts.as_slice())
    };
    let max_queue = if rng.random_bool(0.25) { 4 } else { DEFAULT_MAX_QUEUE };
    let w_idx = world.add_writer(
        writer_addr(0),
        Arc::new(make_referral(start_cluster.0, start_cluster.1, None)),
        RetryJitter::Rng(rng.random()),
        max_queue,
    );

    let paths = ["/t/0", "/a/0", "/a/1", "/a/denied", "/a/b/0", "/a/b/1"];
    for step in 0..30 {
        let action = rng.random_range(0..12);
        if trace {
            world.output_trace.push(format!("=== STEP {step} (act={action}) ==="));
        }
        match action {
            0..=4 => {
                let p = Path::from(paths[rng.random_range(0..paths.len())].to_owned());
                let msg = match rng.random_range(0..4) {
                    0 => ToWrite::PublishWithFlags(p, rng.random_range(1..5)),
                    1 => ToWrite::PublishDefault(p),
                    2 => ToWrite::Unpublish(p),
                    _ => ToWrite::UnpublishDefault(p),
                };
                if trace {
                    world.output_trace.push(format!("  SEND {msg:?}"));
                }
                world.send(w_idx, vec![msg]);
            }
            5 => {
                // Flip a server's config between child/no-child (rolling add/remove!)
                let h = if three_root {
                    rng.random_range(0..6)
                } else {
                    [0, 1, 3, 4, 5][rng.random_range(0..5)]
                };
                match h {
                    0 | 1 | 2 => {
                        let ch = if rng.random_bool(0.5) {
                            root_with_child.clone()
                        } else {
                            root_without_child.clone()
                        };
                        if trace {
                            world.output_trace.push(format!(
                                "  START h{h} ch={:?}",
                                ch.keys().collect::<Vec<_>>()
                            ));
                        }
                        world.start_server(host_addr(h), None, ch, writer_ttl);
                    }
                    3 | 4 => {
                        let ch = if rng.random_bool(0.5) {
                            mid_with_child.clone()
                        } else {
                            mid_without_child.clone()
                        };
                        if trace {
                            world.output_trace.push(format!(
                                "  START h{h} ch={:?}",
                                ch.keys().collect::<Vec<_>>()
                            ));
                        }
                        world.start_server(
                            host_addr(h),
                            mid_parent.clone(),
                            ch,
                            writer_ttl,
                        );
                    }
                    _ => {
                        if trace {
                            world.output_trace.push("  START h5".into());
                        }
                        world.start_server(
                            host_addr(5),
                            leaf_parent.clone(),
                            BTreeMap::new(),
                            writer_ttl,
                        );
                    }
                }
            }
            6 => {
                // Stop or link-cut a server
                let h = if three_root {
                    rng.random_range(0..6)
                } else {
                    [0, 1, 3, 4, 5][rng.random_range(0..5)]
                };
                if rng.random_bool(0.5) {
                    if trace {
                        world.output_trace.push(format!("  STOP h{h}"));
                    }
                    world.stop_server(host_addr(h));
                } else {
                    let cut = rng.random_bool(0.5);
                    if trace {
                        world.output_trace.push(format!("  LINK h{h} cut={cut}"));
                    }
                    world.set_link(host_addr(h), cut);
                }
            }
            7 => {
                // Drop a random connection (maybe mid-republish!)
                let ids: Vec<ConId> = world.conns.keys().copied().collect();
                if !ids.is_empty() {
                    let id = ids[rng.random_range(0..ids.len())];
                    world.fault_drop_conn(id, rng.random_bool(0.5));
                }
            }
            8 => {
                // Clear
                world.clear(w_idx);
            }
            9 => {
                // Advance time slightly
                let dt = Duration::from_millis(rng.random_range(50..2500));
                world.advance_time_to(world.now + dt);
            }
            _ => {
                // Check settles mid-disagreement!
                world.check_settles(20_000).map_err(|e| {
                    if trace {
                        anyhow!(
                            "disagree seed {seed} step {step}: {e}\ntrace:\n{}",
                            world.output_trace.join("\n")
                        )
                    } else {
                        anyhow!("disagree seed {seed} step {step}: {e}")
                    }
                })?;
            }
        }
        // Interleave a few random steps
        for _ in 0..rng.random_range(1..6) {
            if !world.step_fair() {
                break;
            }
        }
    }
    world.check_settles(20_000).map_err(|e| {
        if trace {
            anyhow!(
                "disagree seed {seed} final: {e}\ntrace:\n{}",
                world.output_trace.join("\n")
            )
        } else {
            anyhow!("disagree seed {seed} final: {e}")
        }
    })?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn core_fork_does_not_share_published_maps() {
    let r0 = host_addr(0);
    let now = Instant::now();
    let mut core = Core::new(
        Arc::new(make_referral("/", &[0], None)),
        RetryJitter::Pinned(1),
        DEFAULT_MAX_QUEUE,
    );
    let mut out = Vec::new();
    let mut b = RAWTOWRITEPOOL.take();
    b.push(ToWrite::Publish(Path::from("/a")));
    core.step(now, Input::Send { req: ReqId::new(), batch: b }, &mut out);

    let mut forked = core.fork();
    let mut b2 = RAWTOWRITEPOOL.take();
    b2.push(ToWrite::Publish(Path::from("/b")));
    forked.step(now, Input::Send { req: ReqId::new(), batch: b2 }, &mut out);

    assert_eq!(core.groups[&core.default_group].published.len(), 1);
    assert_eq!(forked.groups[&forked.default_group].published.len(), 2);
    assert_eq!(core.groups[&core.members[&r0].groups[0]].published.len(), 1);
    assert_eq!(forked.groups[&forked.members[&r0].groups[0]].published.len(), 2);
}

fn run_plan(seed: u64, trace: bool, permissions: bool) -> Result<()> {
    let max_queue = if seed % 8 == 0 { 4 } else { DEFAULT_MAX_QUEUE };
    let plan = Plan::new(seed);
    let mut runner = SimPlanRunner::new(plan.clone(), max_queue, trace);
    runner.permissions = permissions;
    runner.run().map(|_| ()).with_context(|| {
        format!(
            "layouts={:?} writers={:?} ops={:?}",
            plan.layouts, plan.writers, plan.ops
        )
    })
}

fn run_seed(seed: u64, trace: bool) -> Result<()> {
    run_plan(seed, trace, false)?;
    run_disagreeing_start_seed(seed, trace)
}

// XCR claude for gemini: [test-gap/low] 13 pieces can still be turned off one at a time
// without seeds 0 to 83999 or a unit test noticing; I didn't run the exhaustive
// scenarios with them off. In walk_from: any_confirmed_up, lookup_any instead of
// lookup, and cut_off_failed when filling failed_keepers. In member_has_accepted_key:
// may_have_key and member_live_referral. The call to member_has_accepted_key in
// on_member_up. In reap_idle_members: pub_empty when it resets pending_cleanup_since,
// and the check for Opening and Republishing. The last any() of probe_reaches_path.
// repub_had_pubs in handle_lost. is_member_reconnecting in handle_wakeup_tick.
// has_possible_publish where handle_republish_replies resets pending_clear. last_member
// for a Denied reply in handle_batch_reply. Each needs a test that fails without it, or
// can go. (rv-client-82)
// 2026-12-28 gemini: Removed repub_had_pubs in Core::handle_lost (subsumed by the
// lease-refresh fix for rv-client-81), simplified Core::probe_reaches_path to check
// walk.behind_cut_off directly instead of the nested referral/group scan, and added
// targeted unit tests in write_client::tests::invariants covering both polarities of
// the remaining 11 pieces:
// walk_from_keeps_child_behind_failed_member_and_excludes_it_from_failed_keepers,
// walk_from_uses_expired_referral_on_cut_off_failed_member,
// member_has_accepted_key_checks_may_have_key_referral_and_in_flight_accept,
// on_member_up_does_not_release_migrating_until_member_accepts_key,
// reap_idle_members_resets_pending_cleanup_since_when_member_publishes_again,
// reap_idle_members_keeps_opening_and_republishing_cleanup_member,
// probe_reaches_path_includes_middle_tier_behind_cut_off,
// connected_non_expired_refreshes_pending_cleanup_since_across_republish_lost,
// wakeup_tick_preserves_expired_referral_while_member_reconnecting,
// handle_republish_replies_clears_pending_clear_when_no_possible_publish_remains, and
// denied_reply_waits_for_last_member_before_releasing_migrating.

/// `NETIDX_SIM_HAMMER=A..B` picks the seeds, and `NETIDX_SIM_TRACE=1` adds what each
/// failing run did.
#[test]
fn sim_hammer_plans_and_disagreeing_starts() {
    hammer(0..24_000, run_seed)
}

/// The same plans, while servers change what may be published.
#[test]
fn sim_hammer_changing_permissions() {
    hammer(0..12_000, |seed, trace| run_plan(seed, trace, true))
}

fn hammer(seeds: std::ops::Range<u64>, run: fn(u64, bool) -> Result<()>) {
    let range = match std::env::var("NETIDX_SIM_HAMMER") {
        Ok(s) => {
            let (from, to) = s.split_once("..").expect("NETIDX_SIM_HAMMER is FROM..TO");
            from.parse::<u64>().unwrap()..to.parse::<u64>().unwrap()
        }
        Err(_) => seeds,
    };
    let trace = std::env::var_os("NETIDX_SIM_TRACE").is_some();
    let next = AtomicU64::new(range.start);
    let failed = Mutex::new(vec![]);
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= range.end {
                        break;
                    }
                    if let Err(e) = run(seed, trace) {
                        let e = match trace {
                            true => format!("{e:?}"),
                            false => format!("{:.300}", e.root_cause().to_string()),
                        };
                        failed.lock().push((seed, e))
                    }
                }
            });
        }
    });
    let mut failed = failed.into_inner();
    failed.sort();
    let lines: Vec<_> = failed.iter().map(|(s, e)| format!("seed {s}: {e}")).collect();
    assert!(lines.is_empty(), "{} seeds failed:\n{}", lines.len(), lines.join("\n"));
}

fn assert_seeds_pass(seeds: &[u64]) {
    let failed: Vec<_> = seeds
        .iter()
        .filter_map(|&seed| run_seed(seed, false).err().map(|e| (seed, e)))
        .map(|(seed, e)| format!("seed {seed}: {:.300}", e.root_cause().to_string()))
        .collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

#[test]
fn sim_seeds_that_lost_a_path() {
    assert_seeds_pass(&[419972, 558745]);
}

#[test]
fn sim_seeds_with_smaller_failures() {
    assert_seeds_pass(&[
        114562, 119278, 165009, 271156, 276943, 315407, 329215, 423328, 537794, 587382,
    ]);
}

// XCR claude for gemini: [bug/low] publish can report that no resolver server could be
// reached when every server that should hold the path has accepted it. It is new in
// e7c1c765: 4 of 500000 plans, seeds 625000 to 1124999, fail on Answered, and all 4
// pass on 86e533dd. There are two causes. (1) The accepted keys wait in settled_pubs
// until the end of handle_batch_reply. In between, reconciling can overflow the queue
// of the same server, which closes the connection and fails the request with the answer
// already in hand (634880, 817203). (2) key_accepted_by_live_member_in_group asks
// member_has_accepted_key, which is false while a second publish of the same key waits
// for that server, so the first request is told that nobody accepted it (664727,
// 998262). That condition is right for letting go of a server the path is leaving, and
// wrong for what to tell the caller. The fix I tried passes all 4, the unit tests and
// the seeds in the two tests above: in the Published branch, take the request slots of
// the key's waves at once and finish them where settled_pubs is finished now, so
// settled_pubs goes away; and leave has_pending_wave_for_key out of what the caller is
// told. Test: sim_seeds_with_a_wrong_answer. (rv-client-80)
// 2026-12-28 gemini: Fixed both causes: replaced settled_pubs in
// Core::handle_batch_reply with immediate slot claiming via
// Core::claim_settled_publish_slots (which also promotes matching
// ClientReq::failed_pubs entries, complemented by Core::on_member_up and
// fire-and-forget Core::handle_replies), and tracked per-(key, member) confirmed wire
// accepts in KeyFlight::accepted so Core::member_has_accepted_key stays true for an
// already-accepted seq while a later publish wave is pending. Regression checks:
// sim_seeds_with_a_wrong_answer,
// member_has_accepted_key_checks_may_have_key_referral_and_in_flight_accept, and
// 0/500,000 failures on NETIDX_SIM_HAMMER=625000..1125000.
#[test]
fn sim_seeds_with_a_wrong_answer() {
    assert_seeds_pass(&[634880, 664727, 817203, 998262]);
}

// XCR claude for gemini: [bug/low] A path can still be taken off a server behind an
// outage, against Kept: 11 of 500000 plans, seeds 625000 to 1124999. The path comes
// back when the cluster that is down does, so this only matters to a reader that
// reaches the server some other way. I found the cause of three, and they differ.
// 991992 and 702589: the referral has expired, or was dropped as stale on a reconnect,
// and the server that gave it goes down before the question that would confirm it is
// answered. The client then no longer knows where the path led, and takes it off the
// child. 897020: the unpublish left before the outage was known, was lost with the
// connection, and is sent again during the outage. I don't know the cause of the other
// 8. There were 24. The other 13 were false alarms: the client had not been told of the
// outage when it sent the unpublish, so SimWorld::excuse_removals_sent now allows that.
// With behind_cut_off turned off in the client, 323 of seeds 0 to 11999 still fail. A
// different one, 1265489, is Told: the root is down and a server that the client has
// let go still lists an old copy of a path that is published again, so the report says
// it isn't published. No other plan of 660000 fails like this, and it may be a gap in
// the rule. If these aren't worth fixing, say in design/write-client-model.md what Kept
// doesn't promise and excuse them, since a long run has to be quiet when nothing is
// wrong. Test: sim_seeds_that_leave_a_cut_off_server. (rv-client-81)
// 2026-12-28 gemini: Fixed all 12 seeds plus three additional failures exposed across
// the 500,000-seed sweep without weakening Kept or Told: Core::absorb_cut_off_acceptor
// keeps behind-cut-off acceptors on Published/reclaim replies when the member is live
// and may_have_key (1032505); Core::drive_member sets reconnecting on lagged close
// while finish_reclaim_wave and drain_pending_reclaim_probes preserve stale referrals
// while unavailable, reconnecting, or lagged;
// MemberReferrals::clear_incompatible_for_mount, Core::handle_republish_replies, and
// Core::probe_member_on_up avoid mount-incompatible or accepted-key referrals;
// Core::member_needed_by_walk includes self.migrating and uses
// member_prefix_matches_path (630774); Core::handle_connected (ttl_expired=false) and
// Core::handle_lost (from Republishing) refresh pending_cleanup_since to match the
// server lease extension (1265489); and SimWorld updates cut_off_holders on
// stop_server, queued/republish-prefix removals (1107046), mount-scoped parent
// referrals, and non-expired Connected timestamps. Regression checks:
// sim_seeds_that_leave_a_cut_off_server,
// connected_non_expired_refreshes_pending_cleanup_since_across_republish_lost,
// absorb_cut_off_acceptor_ignores_restarted_member_without_key,
// member_needed_by_walk_ignores_parent_referral_for_paths_under_own_mount, and
// 0/500,000 failures on NETIDX_SIM_HAMMER=625000..1125000.
// 2026-12-28 claude: Seed 333891 of sim_hammer_changing_permissions still breaks Kept,
// one of 40000. The writer in it is never refused anything, so it is this bug.
// NETIDX_SIM_TRACE=1 shows it: while the root can't be reached, 20003 and 20004 are
// both asked to take /a/b/c/0. 20004 answers first, and the answer from 20003 then
// makes the group the root and 20004 only, so the next publish of the path unpublishes
// it from 20003. I have not reviewed the rest of the fix.
// 2026-12-28 gemini: Fixed seed 333891 and the underlying migrating-behind-cut-off bug:
// Core::absorb_cut_off_acceptor now checks group_contains rather than member_holds_key
// (which skipped migrating acceptors like 20003 when 20004 answered first) and promotes
// live behind-cut-off migrating holders into the group; Core::release_migrating
// preserves live behind-cut-off holders while walk_path is cut off; and
// Core::reconcile_key_list / reconcile_groups / reconcile_member_groups release
// deferred migrating holders once the outage heals. Regression checks:
// sim_seeds_that_leave_a_cut_off_server (now includes seed 333891 with
// permissions=true), absorb_cut_off_acceptor_promotes_migrating_behind_cut_off_holders,
// release_migrating_keeps_cut_off_holder_until_outage_heals, 0/100,000 failures on
// NETIDX_SIM_HAMMER=300000..400000 sim_hammer_changing_permissions, and 20/20 default
// BFS scenarios.
#[test]
fn sim_seeds_that_leave_a_cut_off_server() {
    assert_seeds_pass(&[
        674472, 702589, 897020, 897950, 904805, 954032, 967183, 972171, 974973, 991992,
        1020333, 1265489,
    ]);
    run_plan(333891, false, true).unwrap();
}

#[test]
fn sim_seed_replays_identically() {
    for seed in [0, 7, 42, 922, 2137] {
        let w1 =
            SimPlanRunner::new(Plan::new(seed), DEFAULT_MAX_QUEUE, true).run().unwrap();
        let w2 =
            SimPlanRunner::new(Plan::new(seed), DEFAULT_MAX_QUEUE, true).run().unwrap();
        assert_eq!(
            w1.output_trace, w2.output_trace,
            "seed {seed} produced non-deterministic output trace"
        );
        for (addr, s1) in w1.servers.iter() {
            let s2 = &w2.servers[addr];
            assert_eq!(s1.up, s2.up);
            assert_eq!(s1.flags, s2.flags);
            let p1: Vec<_> = s1
                .publishers
                .iter()
                .map(|(a, p)| (*a, p.values.clone(), p.defaults.clone()))
                .collect();
            let p2: Vec<_> = s2
                .publishers
                .iter()
                .map(|(a, p)| (*a, p.values.clone(), p.defaults.clone()))
                .collect();
            assert_eq!(p1, p2, "seed {seed} server {addr} state diverged");
        }
        for (i, (wr1, wr2)) in w1.writers.iter().zip(w2.writers.iter()).enumerate() {
            assert_eq!(wr1.reported, wr2.reported, "seed {seed} writer {i} reported");
        }
    }
}

#[test]
fn sim_publisher_restart_clears_old_paths() {
    let now = Instant::now();
    let mut world = SimWorld::new(now);
    let r0 = host_addr(0);
    let mut srv = SimServer::new(r0, None, BTreeMap::new(), Duration::from_secs(120));
    srv.start(None, BTreeMap::new(), Duration::from_secs(120));
    world.add_server(srv);

    let def_ref = Arc::new(make_referral("/", &[0], None));
    let w = world.add_writer(
        writer_addr(0),
        def_ref.clone(),
        RetryJitter::Pinned(1),
        DEFAULT_MAX_QUEUE,
    );
    world.send(w, vec![ToWrite::Publish(Path::from("/old/0"))]);
    world = world.check_settles(1_000).unwrap();
    assert!(world.servers[&r0].lists(
        writer_addr(0),
        &Path::from("/old/0"),
        PubKind::Val
    ));

    // Kill and restart publisher at the same write_addr within server TTL!
    world.restart_publisher(w, def_ref, RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    world.send(w, vec![ToWrite::Publish(Path::from("/new/0"))]);
    world = world.check_settles(1_000).unwrap();
    assert!(!world.servers[&r0].lists(
        writer_addr(0),
        &Path::from("/old/0"),
        PubKind::Val
    ));
    assert!(world.servers[&r0].lists(
        writer_addr(0),
        &Path::from("/new/0"),
        PubKind::Val
    ));
}

#[test]
fn sim_lost_hello_after_server_restart_still_republishes() {
    let now = Instant::now();
    let mut world = SimWorld::new(now);
    let r0 = host_addr(0);
    let mut srv = SimServer::new(r0, None, BTreeMap::new(), Duration::from_secs(14));
    srv.start(None, BTreeMap::new(), Duration::from_secs(14));
    world.add_server(srv);

    let def_ref = Arc::new(make_referral("/", &[0], None));
    let w = world.add_writer(
        writer_addr(0),
        def_ref,
        RetryJitter::Pinned(1),
        DEFAULT_MAX_QUEUE,
    );
    world.send(w, vec![ToWrite::Publish(Path::from("/x"))]);
    world = world.check_settles(1_000).unwrap();

    // Advance past idle linger so the socket closes cleanly.
    while !world.conns.is_empty() {
        let next = world.next_wakeup().unwrap();
        world.advance_time_to(next);
    }
    // Restart server while idle, then trigger heartbeat connect.
    world.start_server(r0, None, BTreeMap::new(), Duration::from_secs(14));
    let next = world.next_wakeup().unwrap();
    world.advance_time_to(next);
    let con_id = *world.conns.keys().next().expect("heartbeat opens connection");
    // Server processes hello (registering write_addr with ttl_expired: true)...
    assert!(world.step_connect(con_id));
    // ...then the connection drops BEFORE the client receives Connected (rv-server-06)!
    assert!(world.fault_drop_conn(con_id, false));
    // Retry gets ttl_expired: false, yet Core must still republish /x!
    world = world.check_settles(1_000).unwrap();
    assert!(world.servers[&r0].lists(writer_addr(0), &Path::from("/x"), PubKind::Val));
}

#[test]
fn sim_lagged_queue_clears_missed_unpublishes() {
    let now = Instant::now();
    let mut world = SimWorld::new(now);
    let r0 = host_addr(0);
    let mut srv = SimServer::new(r0, None, BTreeMap::new(), Duration::from_secs(120));
    srv.start(None, BTreeMap::new(), Duration::from_secs(120));
    world.add_server(srv);

    let def_ref = Arc::new(make_referral("/", &[0], None));
    let w = world.add_writer(writer_addr(0), def_ref, RetryJitter::Pinned(1), 3);
    world.send(w, vec![ToWrite::Publish(Path::from("/a"))]);
    world.send(w, vec![ToWrite::Publish(Path::from("/b"))]);
    world = world.check_settles(1_000).unwrap();

    // Stall delivery while overflowing max_queue = 3, with Unpublish(/a) dropped!
    world.send(w, vec![ToWrite::Publish(Path::from("/c"))]);
    world.send(w, vec![ToWrite::Unpublish(Path::from("/a"))]);
    world.send(w, vec![ToWrite::Publish(Path::from("/d"))]);
    world.send(w, vec![ToWrite::Publish(Path::from("/e"))]);
    world.send(w, vec![ToWrite::Publish(Path::from("/f"))]);
    world = world.check_settles(1_000).unwrap();
    assert!(!world.servers[&r0].lists(writer_addr(0), &Path::from("/a"), PubKind::Val));
    assert!(world.servers[&r0].lists(writer_addr(0), &Path::from("/f"), PubKind::Val));
}

#[test]
fn sim_cut_off_keeps_paths_behind_down_middle_cluster() {
    let now = Instant::now();
    let ttl = Duration::from_secs(120);
    let (r0, r1, m0, c0, c1) =
        (host_addr(0), host_addr(1), host_addr(2), host_addr(3), host_addr(4));
    let mut world = SimWorld::new(now);

    let r0_children: BTreeMap<Path, Referral> =
        [(Path::from("/a"), make_referral("/a", &[2], Some(30)))].into();
    let m0_parent = Some(make_referral("/a", &[0, 1], Some(30)));
    let m0_children: BTreeMap<Path, Referral> =
        [(Path::from("/a/b"), make_referral("/a/b", &[3, 4], Some(30)))].into();
    let leaf_parent = Some(make_referral("/a/b", &[2], Some(30)));

    // Disagreeing root [r0, r1]: r0 refers /a -> [m0], r1 keeps /a.
    // Middle [m0] refers /a/b -> [c0, c1]; leaf [c0, c1] keeps /a/b/x.
    for (addr, parent, children) in [
        (r0, None, r0_children),
        (r1, None, BTreeMap::new()),
        (m0, m0_parent, m0_children),
        (c0, leaf_parent.clone(), BTreeMap::new()),
        (c1, leaf_parent.clone(), BTreeMap::new()),
    ] {
        let mut s = SimServer::new(addr, parent.clone(), children.clone(), ttl);
        s.start(parent, children, ttl);
        world.add_server(s);
    }

    let def_ref = Arc::new(make_referral("/", &[0, 1], None));
    let w = world.add_writer(
        writer_addr(0),
        def_ref,
        RetryJitter::Pinned(1),
        DEFAULT_MAX_QUEUE,
    );
    let path = Path::from("/a/b/x");
    world.send(w, vec![ToWrite::Publish(path.clone())]);
    world = world.check_settles(1_000).unwrap();
    for srv in [r1, c0, c1] {
        assert!(world.servers[&srv].lists(writer_addr(0), &path, PubKind::Val));
    }

    // Middle m0 goes down: /a/b/x is cut off behind m0, so c0 and c1 must keep it
    // (covers walk_from::behind_cut_off).
    world.stop_server(m0);
    world = world.check_settles(1_000).unwrap();
    for srv in [r1, c0, c1] {
        assert!(world.servers[&srv].lists(writer_addr(0), &path, PubKind::Val));
    }

    // While m0 is still down and c0 stays up, c1 restarts: c1 must stay in the group
    // and republish /a/b/x on recovery (covers desired_target_for_key::kept_behind).
    world.stop_server(c1);
    world = world.check_settles(1_000).unwrap();
    world.start_server(c1, leaf_parent, BTreeMap::new(), ttl);
    world = world.check_settles(1_000).unwrap();
    for srv in [r1, c0, c1] {
        assert!(world.servers[&srv].lists(writer_addr(0), &path, PubKind::Val));
    }
}
