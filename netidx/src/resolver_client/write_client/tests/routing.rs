use super::*;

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
        &mut out,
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
    core.members.get_mut(&c0).unwrap().pending_cleanup = PendingCleanup::Since(now);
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
        &mut out,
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
        &mut out,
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
    assert!(con.pending_cleanup_since().is_some());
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
        con.pending_cleanup = PendingCleanup::Since(now);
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
        con.pending_cleanup = PendingCleanup::None;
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
        core.members.get(&c0).is_none_or(|c| c.pending_cleanup_since().is_none()),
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
        core.members[&c0].pending_cleanup_since().is_none(),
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
    let mut ensure_open: LPooled<Vec<SocketAddr>> = LPooled::take();
    let target =
        core.route_publish_target(now, &key, &mut ensure_retry, &mut ensure_open);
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
    assert!(con.pending_cleanup_since().is_some());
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
