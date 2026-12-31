use super::{super::routing::TargetDecision, *};

#[test]
fn walk_from_keeps_child_behind_failed_member_and_excludes_it_from_failed_keepers() {
    let (r0, m0, m1, c0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };

    let req = ReqId::new();
    let mut batch = RAWTOWRITEPOOL.take();
    batch.push(ToWrite::Publish(key.path.clone()));
    core.step(now, Input::Send { req, batch }, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    let (r0_con, r0_op) = match core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(ref q)) => {
            (core.members[&r0].state.active_con().unwrap(), q.op)
        }
        _ => panic!("expected batch on r0"),
    };
    let mut r0_replies = RAWFROMWRITEPOOL.take();
    r0_replies.push(FromWrite::Referral(raw_referral("/a", &[m0, m1])));
    core.step(
        now,
        Input::Replies { con: r0_con, op: r0_op, replies: r0_replies },
        &mut out,
    );

    // m0 connects and refers /a/b -> [c0]; m1 stays Pending (never confirmed up).
    connect_empty(&mut core, now, m0, &mut out);
    let (m0_con, m0_op) = match core.members[&m0].in_flight_op {
        Some(InFlightOp::Batch(ref q)) => {
            (core.members[&m0].state.active_con().unwrap(), q.op)
        }
        _ => panic!("expected batch on m0"),
    };
    let mut m0_replies = RAWFROMWRITEPOOL.take();
    m0_replies.push(FromWrite::Referral(raw_referral("/a/b", &[c0])));
    core.step(
        now,
        Input::Replies { con: m0_con, op: m0_op, replies: m0_replies },
        &mut out,
    );

    // m0 fails while m1 is still Pending.
    core.on_member_down(now, m0, PublishError::ResolverUnreachable, &mut out);
    assert!(matches!(core.members[&m1].unavailable, Some(Unavailable::Pending)));

    let walk = core.walk_path(now, &key.path);
    assert!(walk.cut_off, "failed m0 with referral while m1 is Pending must set cut_off");
    assert!(walk.cut_off_failed.contains(&m0));
    assert!(walk.behind_cut_off.contains(&c0));
    assert!(
        !walk.up_keepers.contains(&m1),
        "unconfirmed sibling m1 must not become a keeper while failed m0 holds a referral"
    );
    assert!(
        !walk.failed_keepers.contains(&m0),
        "cut_off_failed member must not also be added to failed_keepers"
    );

    let cur = Target::Cluster(MemberSet::from_slice(&[c0]));
    assert!(
        matches!(
            core.desired_target_for_key(now, &key, Some(&cur), &walk),
            TargetDecision::Keep
        ),
        "c0 behind cut-off m0 must be kept without adding m0 or unconfirmed m1"
    );
    // Case 2: m1 is confirmed up (unavailable = None) with no referral -> any_confirmed_up
    // is true, so m0 is a failed_keeper instead of cut_off_failed.
    core.members.get_mut(&m1).unwrap().unavailable = None;
    let walk_sibling_up = core.walk_path(now, &key.path);
    assert!(
        !walk_sibling_up.cut_off,
        "confirmed-up sibling m1 must prevent failed m0 from setting cut_off"
    );
    assert!(!walk_sibling_up.cut_off_failed.contains(&m0));
    assert!(!walk_sibling_up.behind_cut_off.contains(&c0));
    assert!(walk_sibling_up.failed_keepers.contains(&m0));
}

#[test]
fn walk_from_uses_expired_referral_on_cut_off_failed_member() {
    let (r0, m0, m1, c0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let path = Path::from("/a/b/x");

    core.ensure_member(now, r0, false, &mut out);
    core.ensure_member(now, m0, false, &mut out);
    core.ensure_member(now, m1, false, &mut out);
    core.members.get_mut(&r0).unwrap().unavailable = None;
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[m0, m1]),
        Some(now + Duration::from_secs(60)),
    );
    core.members.get_mut(&m0).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    core.members.get_mut(&m0).unwrap().referred.insert(
        Path::from("/a/b"),
        MemberSet::from_slice(&[c0]),
        Some(now + Duration::from_secs(2)),
    );

    // Advance past m0's 2s referral TTL without ticking.
    let later = now + Duration::from_secs(10);

    // Case 1: m1 is Pending (!any_confirmed_up), so m0 enters cut_off_failed via lookup_any.
    let walk_pending = core.walk_path(later, &path);
    assert!(walk_pending.cut_off_failed.contains(&m0));
    assert!(walk_pending.behind_cut_off.contains(&c0));

    // Case 2: both m0 and m1 are Failed, so behind_cut_off follows m0's expired referral via lookup_any.
    core.members.get_mut(&m1).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    let walk_all_down = core.walk_path(later, &path);
    assert!(walk_all_down.cut_off_failed.contains(&m0));
    assert!(walk_all_down.behind_cut_off.contains(&c0));
}

#[test]
fn member_has_accepted_key_checks_may_have_key_referral_and_in_flight_accept() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.members.get_mut(&r0).unwrap().sent_keys.clear();

    // Never sent to r0 -> may_have_key is false.
    assert!(!core.member_has_accepted_key(now, r0, &key, 1));

    // Once sent_keys may contain key (SentKeys::Many) and no referral or pending wave -> true.
    core.members.get_mut(&r0).unwrap().sent_keys = SentKeys::Many;
    assert!(core.member_has_accepted_key(now, r0, &key, 1));

    // Live referral covering /a/x -> must be false even when sent_keys is Many.
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[c0]),
        Some(now + Duration::from_secs(60)),
    );
    assert!(!core.member_has_accepted_key(now, r0, &key, 1));
    core.members.get_mut(&r0).unwrap().referred.clear();

    // Pending wave for seq=2 on r0 without prior acceptance -> false for seq=1 and seq=2.
    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    items.push(WaveItem {
        req: None,
        seq: 2,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 0,
        settled_for_caller: true,
    });
    core.launch_wave(now, Target::Default, 0, LPooled::take(), items, None, &mut out);
    assert!(!core.member_has_accepted_key(now, r0, &key, 1));
    assert!(!core.member_has_accepted_key(now, r0, &key, 2));

    // Recording confirmed acceptance of seq=1 lets seq=1 succeed while seq=2 stays pending.
    core.mark_wire_accepted(&key, r0, 1);
    assert!(core.member_has_accepted_key(now, r0, &key, 1));
    assert!(!core.member_has_accepted_key(now, r0, &key, 2));
}

#[test]
fn on_member_up_does_not_release_migrating_until_member_accepts_key() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    core.ensure_member(now, r0, false, &mut out);
    core.members.get_mut(&r0).unwrap().unavailable = None;
    core.members.get_mut(&r0).unwrap().degraded = false;
    core.members.get_mut(&r0).unwrap().sent_keys.insert(key.clone());
    core.members
        .get_mut(&r0)
        .unwrap()
        .holding
        .insert(key.clone(), (1, ToWrite::Publish(key.path.clone())));
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(r0);
    core.migrating.insert(key.clone(), holders);

    // c0 comes up without having sent/accepted `key` (sent_keys is Empty).
    core.ensure_member(now, c0, false, &mut out);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.unavailable = None;
        con.degraded = false;
    }
    out.clear();
    core.on_member_up(now, c0, &mut out);
    assert!(
        core.migrating.contains_key(&key),
        "migrating holder r0 must stay until c0 has accepted key"
    );
    assert!(core.members[&r0].holding.contains_key(&key));

    // Once c0 has sent_keys containing `key`, on_member_up releases migrating holder r0.
    core.members.get_mut(&c0).unwrap().sent_keys.insert(key.clone());
    core.on_member_up(now, c0, &mut out);
    assert!(
        !core.migrating.contains_key(&key),
        "migrating holder r0 must be released once c0 has accepted key"
    );
    assert!(!core.members[&r0].holding.contains_key(&key));
}

#[test]
fn reap_idle_members_resets_pending_cleanup_since_when_member_publishes_again() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    core.ensure_member(now, c0, false, &mut out);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.sent_keys.insert(key.clone());
        con.pending_cleanup = PendingCleanup::Since(now);
    }

    // While pub_empty and within con.ttl(), pending_cleanup_since stays Some.
    core.reap_idle_members(now + Duration::from_secs(1), &mut out);
    assert_eq!(core.members[&c0].pending_cleanup_since(), Some(now));

    // Publishing on c0 makes !pub_empty; reap_idle_members must clear pending_cleanup_since
    // even before con.ttl() has elapsed.
    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(key, (1, ToWrite::Publish(Path::from("/a/x"))));
    core.reap_idle_members(now + Duration::from_secs(1), &mut out);
    assert!(core.members[&c0].pending_cleanup_since().is_none());
}

#[test]
fn reap_idle_members_keeps_opening_and_republishing_cleanup_member() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    // Case 1: Opening while pending_clear is set and pending_cleanup_since is None.
    core.ensure_member(now, c0, false, &mut out);
    let con_id = ConId::new();
    core.con_to_member.insert(con_id, c0);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.state = ConnState::Opening(con_id);
        con.sent_keys.insert(key.clone());
        con.pending_clear = true;
        con.pending_cleanup = PendingCleanup::None;
    }
    out.clear();
    core.reap_idle_members(now, &mut out);
    assert!(core.members.contains_key(&c0), "Opening cleanup member must not be reaped");
    assert!(!out.iter().any(|o| matches!(o, Output::Close { .. })));

    // Case 2: Republishing while pending_unpublish is non-empty and pending_cleanup_since is None.
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.state = ConnState::Republishing {
            con: con_id,
            op: WaveId::new(),
            ttl: 120,
            n_prefix: 1,
            sent_clear: false,
        };
        con.pending_clear = false;
        con.pending_unpublish.insert(key.clone(), ToWrite::Unpublish(key.path));
    }
    core.reap_idle_members(now, &mut out);
    assert!(
        core.members.contains_key(&c0),
        "Republishing cleanup member must not be reaped"
    );
    assert!(!out.iter().any(|o| matches!(o, Output::Close { .. })));

    // Case 3: Once Idle with pending_cleanup_since == None, c0 IS reaped.
    core.members.get_mut(&c0).unwrap().state = ConnState::Idle;
    core.reap_idle_members(now, &mut out);
    assert!(!core.members.contains_key(&c0), "Idle cleanup member must be reaped");
}

#[test]
fn probe_reaches_path_includes_middle_tier_behind_cut_off() {
    let (r0, m0, n0, c0, unrelated) = (addr(1), addr(2), addr(3), addr(4), addr(5));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let path = Path::from("/a/b/c/x");

    for a in [r0, m0, n0, c0] {
        core.ensure_member(now, a, false, &mut out);
    }
    core.members.get_mut(&r0).unwrap().unavailable = None;
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[m0]),
        Some(now + Duration::from_secs(60)),
    );
    core.members.get_mut(&m0).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    core.members.get_mut(&m0).unwrap().referred.insert(
        Path::from("/a/b"),
        MemberSet::from_slice(&[n0]),
        Some(now + Duration::from_secs(60)),
    );
    core.members.get_mut(&n0).unwrap().unavailable = None;
    core.members.get_mut(&n0).unwrap().referred.insert(
        Path::from("/a/b/c"),
        MemberSet::from_slice(&[c0]),
        Some(now + Duration::from_secs(60)),
    );

    assert!(core.probe_reaches_path(now, &MemberSet::from_slice(&[n0]), &path));
    assert!(!core.probe_reaches_path(now, &MemberSet::from_slice(&[unrelated]), &path));
}

#[test]
fn connected_non_expired_refreshes_pending_cleanup_since_across_republish_lost() {
    let (r0, c0) = (addr(1), addr(2));
    let t0 = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    core.ensure_member(t0, c0, false, &mut out);
    core.open_member(c0, &mut out);
    let con = core.members[&c0].state.active_con().unwrap();
    {
        let m = core.members.get_mut(&c0).unwrap();
        m.sent_keys.insert(key);
        m.pending_clear = true;
        m.hb_interval = Duration::from_secs(10);
        m.pending_cleanup = PendingCleanup::Since(t0);
    }

    // Just before the original 20s TTL expires, hello succeeds with ttl_expired=false,
    // which extends the publisher's lease on c0 by another full TTL.
    let t1 = t0 + Duration::from_secs(19);
    core.step(
        t1,
        Input::Connected {
            con,
            ttl: 20,
            ttl_expired: false,
            mount: Some(Path::from("/a")),
        },
        &mut out,
    );
    assert!(matches!(core.members[&c0].state, ConnState::Republishing { .. }));
    assert_eq!(core.members[&c0].pending_cleanup_since(), Some(t1));

    // Connection drops mid-republish after t0 + 20s: c0 must NOT be reaped yet.
    let t2 = t0 + Duration::from_secs(21);
    core.step(
        t2,
        Input::Lost { con, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(
        core.members.contains_key(&c0),
        "c0 lease was refreshed by hello at t1 and must not be reaped at t2"
    );
    assert_eq!(core.members[&c0].pending_cleanup_since(), Some(t2));
}

#[test]
fn wakeup_tick_preserves_expired_referral_while_member_reconnecting() {
    let (r0, m0, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/x"), kind: PubKind::Val };

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(key, (1, ToWrite::Publish(Path::from("/a/b/x"))));

    for a in [r0, m0, c0] {
        core.ensure_member(now, a, false, &mut out);
        core.members.get_mut(&a).unwrap().unavailable = None;
        core.members.get_mut(&a).unwrap().degraded = false;
    }
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[m0]),
        Some(now + Duration::from_secs(60)),
    );
    core.members.get_mut(&m0).unwrap().referred.insert(
        Path::from("/a/b"),
        MemberSet::from_slice(&[c0]),
        Some(now + Duration::from_secs(2)),
    );
    // m0 dropped from Ready and is currently reconnecting (not yet Failed).
    core.members.get_mut(&m0).unwrap().reconnecting = true;
    out.clear();

    core.step(now + Duration::from_secs(3), Input::Tick, &mut out);
    assert!(
        core.members[&m0].referred.has_stale(&Path::from("/a/b")),
        "reconnecting member must keep its expired referral as stale until reconnect settles"
    );
    assert!(
        core.waves.is_empty(),
        "reconnecting member must not launch a reclaim probe on referral expiry"
    );
}

#[test]
fn handle_republish_replies_clears_pending_clear_when_no_possible_publish_remains() {
    for complete in [true, false] {
        let r0 = addr(1);
        let now = Instant::now();
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(now, r0, false, &mut out);
        let con = ConId::new();
        let op = WaveId::new();
        core.con_to_member.insert(con, r0);
        {
            let m = core.members.get_mut(&r0).unwrap();
            m.state = ConnState::Republishing {
                con,
                op,
                ttl: 120,
                n_prefix: 1,
                sent_clear: true,
            };
            m.pending_clear = true;
            m.lagged = true;
            m.sent_keys.insert(PubKey { path: Path::from("/a"), kind: PubKind::Val });
        }
        let mut prefix_replies = RAWFROMWRITEPOOL.take();
        prefix_replies.push(FromWrite::Unpublished);
        core.step(
            now,
            Input::RepublishReplies {
                con,
                op,
                prefix_replies,
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete,
            },
            &mut out,
        );
        let m = &core.members[&r0];
        assert!(!m.has_possible_publish());
        assert!(
            !m.pending_clear,
            "complete={complete}: pending_clear must reset when no possible publish remains"
        );
        assert!(m.pending_unpublish.is_empty());

        // When has_possible_publish() is still true (sent_clear=false, sent_keys non-empty),
        // pending_clear must NOT be reset.
        let op2 = WaveId::new();
        {
            let m = core.members.get_mut(&r0).unwrap();
            m.state = ConnState::Republishing {
                con,
                op: op2,
                ttl: 120,
                n_prefix: 0,
                sent_clear: false,
            };
            m.pending_clear = true;
            m.lagged = true;
            m.sent_keys.insert(PubKey { path: Path::from("/a"), kind: PubKind::Val });
        }
        core.step(
            now,
            Input::RepublishReplies {
                con,
                op: op2,
                prefix_replies: RAWFROMWRITEPOOL.take(),
                replies: REPUBLISH_REPLIES.take(),
                accepted: false,
                complete,
            },
            &mut out,
        );
        let m = &core.members[&r0];
        assert!(m.has_possible_publish());
        assert!(
            m.pending_clear,
            "complete={complete}: pending_clear must stay set while has_possible_publish is true"
        );
    }
}

#[test]
fn denied_reply_waits_for_last_member_before_releasing_migrating() {
    let (r0, a, b) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let keep = PubKey { path: Path::from("/a/keep"), kind: PubKind::Val };
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    let target = Target::Cluster(MemberSet::from_slice(&[a, b]));
    let gid = core.ensure_group(target.clone());
    core.desired.insert(keep.clone(), DesiredMeta { group: gid, hop_gen: 0 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .insert_published(keep, (1, ToWrite::Publish(Path::from("/a/keep"))));

    // r0 refers /a -> [a, b].
    core.ensure_member(now, r0, false, &mut out);
    core.members.get_mut(&r0).unwrap().unavailable = None;
    core.members.get_mut(&r0).unwrap().degraded = false;
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[a, b]),
        Some(now + Duration::from_secs(60)),
    );

    // a is already Ready (kept alive by /a/keep); b is Failed and Idle.
    core.ensure_member(now, a, false, &mut out);
    core.open_member(a, &mut out);
    connect_empty(&mut core, now, a, &mut out);

    core.ensure_member(now, b, false, &mut out);
    core.members.get_mut(&b).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));

    // Migrate `key` onto [a, b] while r0 still holds `key`.
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 0 });
    core.groups
        .get_mut(&gid)
        .unwrap()
        .insert_published(key.clone(), (2, ToWrite::Publish(key.path.clone())));
    core.members.get_mut(&r0).unwrap().sent_keys.insert(key.clone());
    core.members
        .get_mut(&r0)
        .unwrap()
        .holding
        .insert(key.clone(), (2, ToWrite::Publish(key.path.clone())));
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(r0);
    core.migrating.insert(key.clone(), holders);

    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
    items.push(WaveItem {
        req: None,
        seq: 2,
        msg: ToWrite::Publish(key.path.clone()),
        key: Some(key.clone()),
        hop_gen: 0,
        settled_for_caller: true,
    });
    core.launch_wave(now, target, 0, LPooled::take(), items, None, &mut out);
    let (a_con, wave_op) = match core.members[&a].in_flight_op {
        Some(InFlightOp::Batch(ref q)) => {
            (core.members[&a].state.active_con().unwrap(), q.op)
        }
        _ => panic!("expected batch on a"),
    };
    assert!(matches!(core.members[&b].state, ConnState::Opening(_)));
    assert_eq!(core.waves[&wave_op].pending_members.len(), 2);
    assert!(core.migrating.contains_key(&key));

    // a replies Denied while b is still Opening (last_member == false).
    // Even though `a.refused` and `b.unavailable == Failed` satisfy `tm.all(...)`,
    // migrating holder r0 must NOT be released until b finishes the wave.
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.push(FromWrite::Denied);
    out.clear();
    core.step(now, Input::Replies { con: a_con, op: wave_op, replies }, &mut out);
    assert!(
        core.migrating.contains_key(&key),
        "migrating holder r0 must stay while b is still pending in the wave"
    );
    assert!(core.members[&r0].holding.contains_key(&key));

    // When b connects and replies Denied as the last_member of the wave, r0 IS released
    // because every target member has now refused the key.
    connect_empty(&mut core, now, b, &mut out);
    let (b_con, b_op) = match core.members[&b].in_flight_op {
        Some(InFlightOp::Batch(ref q)) => {
            (core.members[&b].state.active_con().unwrap(), q.op)
        }
        _ => panic!("expected batch on b"),
    };
    let mut b_replies = RAWFROMWRITEPOOL.take();
    b_replies.push(FromWrite::Denied);
    core.step(now, Input::Replies { con: b_con, op: b_op, replies: b_replies }, &mut out);
    assert!(
        !core.migrating.contains_key(&key),
        "migrating holder r0 must be released once last member b replies Denied"
    );
    assert!(!core.members[&r0].holding.contains_key(&key));
}

#[test]
fn member_needed_by_walk_ignores_parent_referral_for_paths_under_own_mount() {
    let (d0, m0, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[d0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/c/0"), kind: PubKind::Val };

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(key, (1, ToWrite::Publish(Path::from("/a/b/c/0"))));

    // m0 is mounted at /a and holds a parent referral "/" -> [c0] (which only applies
    // outside /a). A path under /a/b/c/0 must not keep m0 alive.
    core.ensure_member(now, m0, false, &mut out);
    {
        let m = core.members.get_mut(&m0).unwrap();
        m.unavailable = None;
        m.mount = Some(Path::from("/a"));
        m.referred.insert(
            Path::from("/"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    assert!(!core.member_needed_by_walk(now, m0));
}

#[test]
fn absorb_cut_off_acceptor_ignores_restarted_member_without_key() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/d/v/1"), kind: PubKind::Val };

    let def_gid = core.default_group;
    core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
    core.groups
        .get_mut(&def_gid)
        .unwrap()
        .insert_published(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        r.referred.insert(
            Path::from("/d"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    // c0 restarted with ttl_expired=true, so sent_keys is Empty (it no longer lists key).
    core.ensure_member(now, c0, false, &mut out);
    core.members.get_mut(&c0).unwrap().unavailable = None;

    let mut dirty: LPooled<Vec<Path>> = LPooled::take();
    let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    assert!(!core.absorb_cut_off_acceptor(now, c0, &key, &mut dirty, &mut extra_unpubs));
    assert_eq!(core.desired[&key].group, def_gid);
}

#[test]
fn absorb_cut_off_acceptor_promotes_migrating_behind_cut_off_holders() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/c/0"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    let def_gid = core.default_group;
    core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
    core.groups
        .get_mut(&def_gid)
        .unwrap()
        .insert_published(key.clone(), (1, msg.clone()));

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        r.referred.insert(
            Path::from("/a/b"),
            MemberSet::from_slice(&[c0, c1]),
            Some(now + Duration::from_secs(60)),
        );
    }
    for m in [c0, c1] {
        core.ensure_member(now, m, false, &mut out);
        let con = core.members.get_mut(&m).unwrap();
        con.unavailable = None;
        con.sent_keys.insert(key.clone());
    }
    // c0 holds key in migrating while c1 accepts first.
    core.members.get_mut(&c0).unwrap().holding.insert(key.clone(), (1, msg));
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(c0);
    core.migrating.insert(key.clone(), holders);

    let mut dirty: LPooled<Vec<Path>> = LPooled::take();
    let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    assert!(core.absorb_cut_off_acceptor(now, c1, &key, &mut dirty, &mut extra_unpubs));
    let gid = core.desired[&key].group;
    let members = core.target_members(&core.groups[&gid].target);
    assert!(members.contains(&c1));
    assert!(members.contains(&c0));
    assert!(!core.migrating.contains_key(&key));
    assert!(!core.members[&c0].holding.contains_key(&key));
    assert!(extra_unpubs.is_empty());
}

#[test]
fn release_migrating_keeps_cut_off_holder_until_outage_heals() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/b/c/0"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    let target = Target::Cluster(MemberSet::from_slice(&[r0, c1]));
    let gid = core.ensure_group(target);
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 0 });
    core.groups.get_mut(&gid).unwrap().insert_published(key.clone(), (1, msg.clone()));

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        r.referred.insert(
            Path::from("/a/b"),
            MemberSet::from_slice(&[c0, c1]),
            Some(now + Duration::from_secs(60)),
        );
    }
    for m in [c0, c1] {
        core.ensure_member(now, m, false, &mut out);
        let con = core.members.get_mut(&m).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.sent_keys.insert(key.clone());
    }
    core.members.get_mut(&c0).unwrap().holding.insert(key.clone(), (1, msg));
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(c0);
    core.migrating.insert(key.clone(), holders);

    // While default r0 is cut off, release_migrating keeps c0 instead of unpublishing it.
    let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    core.release_migrating(now, &key, 1, &mut extra_unpubs);
    assert!(extra_unpubs.is_empty());
    assert!(core.migrating.get(&key).is_some_and(|h| h.contains(&c0)));
    assert!(core.members[&c0].holding.contains_key(&key));

    // Once r0 is back up and still refers /a/b -> [c1] only, reconcile releases c0.
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = None;
        r.degraded = false;
        r.referred.clear();
        r.referred.insert(
            Path::from("/a/b"),
            MemberSet::from_slice(&[c1]),
            Some(now + Duration::from_secs(60)),
        );
    }
    core.release_migrating(now, &key, 1, &mut extra_unpubs);
    assert_eq!(extra_unpubs.len(), 1);
    assert_eq!(extra_unpubs[0].0, c0);
    assert!(!core.migrating.contains_key(&key));
    assert!(!core.members[&c0].holding.contains_key(&key));
}

#[test]
fn reap_idle_members_starts_cleanup_wait_when_deferred_member_becomes_empty() {
    let (r0, c0) = (addr(1), addr(2));
    let t0 = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let k_old = PubKey { path: Path::from("/a/old"), kind: PubKind::Val };
    let k_live = PubKey { path: Path::from("/a/live"), kind: PubKind::Val };

    core.ensure_member(t0, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, t0, r0, &mut out);
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[c0]),
        Some(t0 + Duration::from_secs(300)),
    );
    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(k_live.clone(), DesiredMeta { group: cg, hop_gen: 1 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(k_live.clone(), (1, ToWrite::Publish(k_live.path.clone())));
    core.ensure_member(t0, c0, true, &mut out);
    connect_empty(&mut core, t0, c0, &mut out);
    core.members.get_mut(&c0).unwrap().sent_keys.insert(k_old);

    // Send a Clear to c0 while k_live is still on c0, then drop the connection.
    let mut clear_batch = TOWRITEPOOL.take();
    clear_batch.push((2, ToWrite::Clear));
    core.send_fire_and_forget(t0, c0, clear_batch, &mut out);
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    core.step(
        t0,
        Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(core.members[&c0].pending_clear);
    assert!(core.members[&c0].pending_cleanup_since().is_none());
    assert_eq!(core.members[&c0].pending_cleanup, PendingCleanup::Deferred(t0));

    // k_live leaves c0 later while c0 is Idle: c0 keeps waiting from t0 (the failed
    // removal / last contact) rather than restarting the TTL clock at t1.
    core.members.get_mut(&r0).unwrap().referred.clear();
    core.desired.remove(&k_live);
    core.groups.get_mut(&cg).unwrap().remove_published(&k_live);
    core.members.get_mut(&c0).unwrap().state = ConnState::Idle;
    let t1 = t0 + Duration::from_secs(5);
    core.reap_idle_members(t1, &mut out);
    assert!(core.members.contains_key(&c0));
    assert_eq!(core.members[&c0].pending_cleanup_since(), Some(t0));

    let ttl = core.members[&c0].ttl();
    core.reap_idle_members(t0 + ttl - Duration::from_secs(1), &mut out);
    assert!(core.members.contains_key(&c0));

    // Publishing again while waiting pauses the clock back to Deferred(t0); leaving
    // again without contacting c0 resumes the same t0 clock instead of starting over.
    let cg2 = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(k_live.clone(), DesiredMeta { group: cg2, hop_gen: 2 });
    core.groups
        .get_mut(&cg2)
        .unwrap()
        .insert_published(k_live.clone(), (3, ToWrite::Publish(k_live.path.clone())));
    let t2 = t0 + Duration::from_secs(10);
    core.reap_idle_members(t2, &mut out);
    assert!(core.members[&c0].pending_cleanup_since().is_none());
    assert_eq!(core.members[&c0].pending_cleanup, PendingCleanup::Deferred(t0));

    core.desired.remove(&k_live);
    core.groups.get_mut(&cg2).unwrap().remove_published(&k_live);
    let t3 = t2 + Duration::from_secs(5);
    core.reap_idle_members(t3, &mut out);
    assert!(core.members.contains_key(&c0));
    assert_eq!(core.members[&c0].pending_cleanup_since(), Some(t0));

    // Once the server TTL elapses from t0, c0 is reaped.
    core.reap_idle_members(t0 + ttl, &mut out);
    assert!(!core.members.contains_key(&c0));
}

#[test]
fn deferred_cleanup_reaps_immediately_when_ttl_elapsed_before_empty_and_refreshes_on_contact()
 {
    let (r0, c0) = (addr(1), addr(2));
    let t0 = Instant::now();
    let k_old = PubKey { path: Path::from("/a/old"), kind: PubKind::Val };
    let k_live = PubKey { path: Path::from("/a/live"), kind: PubKind::Val };

    let setup = |k_old: &PubKey| {
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        core.ensure_member(t0, r0, false, &mut out);
        core.open_member(r0, &mut out);
        connect_empty(&mut core, t0, r0, &mut out);
        core.members.get_mut(&r0).unwrap().referred.insert(
            Path::from("/a"),
            MemberSet::from_slice(&[c0]),
            Some(t0 + Duration::from_secs(300)),
        );
        let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
        core.desired.insert(k_live.clone(), DesiredMeta { group: cg, hop_gen: 1 });
        core.groups
            .get_mut(&cg)
            .unwrap()
            .insert_published(k_live.clone(), (1, ToWrite::Publish(k_live.path.clone())));
        core.ensure_member(t0, c0, true, &mut out);
        connect_empty(&mut core, t0, c0, &mut out);
        core.members.get_mut(&c0).unwrap().sent_keys.insert(k_old.clone());

        let mut clear_batch = TOWRITEPOOL.take();
        clear_batch.push((2, ToWrite::Clear));
        core.send_fire_and_forget(t0, c0, clear_batch, &mut out);
        let con_c0 = core.members[&c0].state.active_con().unwrap();
        core.step(
            t0,
            Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert_eq!(core.members[&c0].pending_cleanup, PendingCleanup::Deferred(t0));
        (core, cg, out)
    };

    // Case 1: c0 stays down past t0 + ttl before k_live leaves -> reaped immediately.
    {
        let (mut core, cg, mut out) = setup(&k_old);
        let ttl = core.members[&c0].ttl();
        core.members.get_mut(&r0).unwrap().referred.clear();
        core.desired.remove(&k_live);
        core.groups.get_mut(&cg).unwrap().remove_published(&k_live);
        core.members.get_mut(&c0).unwrap().state = ConnState::Idle;
        core.reap_idle_members(t0 + ttl, &mut out);
        assert!(
            !core.members.contains_key(&c0),
            "down member whose deferred cleanup TTL already elapsed must be reaped immediately"
        );
    }

    // Case 2: c0 reconnects (!ttl_expired) at t1 while Deferred(t0), then loses
    // connection during republish at t2 -> Deferred clock refreshes to t2.
    {
        let (mut core, _cg, mut out) = setup(&k_old);
        let t1 = t0 + Duration::from_secs(30);
        core.members.get_mut(&c0).unwrap().state = ConnState::Idle;
        core.open_member(c0, &mut out);
        let con1 = core.members[&c0].state.active_con().unwrap();
        core.step(
            t1,
            Input::Connected { con: con1, ttl: TTL, ttl_expired: false, mount: None },
            &mut out,
        );
        assert_eq!(core.members[&c0].pending_cleanup, PendingCleanup::Deferred(t1));

        let t2 = t1 + Duration::from_secs(10);
        core.step(
            t2,
            Input::Lost { con: con1, reason: PublishError::ResolverUnreachable },
            &mut out,
        );
        assert_eq!(core.members[&c0].pending_cleanup, PendingCleanup::Deferred(t2));
    }
}

#[test]
fn absorb_cut_off_acceptor_checks_group_contains_not_member_holds_key() {
    let (r0, c0, old0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let key = PubKey { path: Path::from("/a/b/c/0"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    // Part 1: migrating holder c0 behind cut-off default must be promoted when c0
    // itself is passed to absorb_cut_off_acceptor (member_holds_key would skip it).
    {
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let def_gid = core.default_group;
        core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
        core.groups
            .get_mut(&def_gid)
            .unwrap()
            .insert_published(key.clone(), (1, msg.clone()));
        core.ensure_member(now, r0, false, &mut out);
        {
            let r = core.members.get_mut(&r0).unwrap();
            r.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
            r.referred.insert(
                Path::from("/a/b"),
                MemberSet::from_slice(&[c0]),
                Some(now + Duration::from_secs(60)),
            );
        }
        core.ensure_member(now, c0, false, &mut out);
        {
            let con = core.members.get_mut(&c0).unwrap();
            con.unavailable = None;
            con.sent_keys.insert(key.clone());
            con.holding.insert(key.clone(), (1, msg.clone()));
        }
        let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
        holders.push(c0);
        core.migrating.insert(key.clone(), holders);

        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        assert!(core.absorb_cut_off_acceptor(
            now,
            c0,
            &key,
            &mut dirty,
            &mut extra_unpubs
        ));
        let gid = core.desired[&key].group;
        assert!(core.group_contains(gid, c0));
        assert!(!core.migrating.contains_key(&key));
    }

    // Part 2: member c0 already in cur_gid must return false from absorb_cut_off_acceptor
    // so handle_published_reply releases an unrelated migrating holder old0.
    {
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let target = Target::Cluster(MemberSet::from_slice(&[c0]));
        let gid = core.ensure_group(target.clone());
        core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 0 });
        core.groups
            .get_mut(&gid)
            .unwrap()
            .insert_published(key.clone(), (1, msg.clone()));
        core.ensure_member(now, r0, false, &mut out);
        {
            let r = core.members.get_mut(&r0).unwrap();
            r.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
            r.referred.insert(
                Path::from("/a/b"),
                MemberSet::from_slice(&[c0]),
                Some(now + Duration::from_secs(60)),
            );
        }
        for m in [c0, old0] {
            core.ensure_member(now, m, false, &mut out);
            let con = core.members.get_mut(&m).unwrap();
            con.unavailable = None;
            con.degraded = false;
            con.sent_keys.insert(key.clone());
        }
        core.members
            .get_mut(&old0)
            .unwrap()
            .holding
            .insert(key.clone(), (1, msg.clone()));
        let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
        holders.push(old0);
        core.migrating.insert(key.clone(), holders);

        let mut publish_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        core.handle_published_reply(
            now,
            c0,
            &target,
            &key,
            1,
            &msg,
            &mut publish_hops,
            &mut dirty,
            &mut extra_unpubs,
            &mut out,
        );
        assert!(
            !core.migrating.contains_key(&key),
            "unrelated migrating holder old0 must be released when group member c0 publishes"
        );
        assert_eq!(extra_unpubs.len(), 1);
        assert_eq!(extra_unpubs[0].0, old0);
    }
}

#[test]
fn reconcile_key_list_releases_migrating_when_target_all_refused_or_failed() {
    let (r0, c0, c1, old0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/denied"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = None;
        r.degraded = false;
        r.referred.insert(
            Path::from("/a"),
            MemberSet::from_slice(&[c0, c1]),
            Some(now + Duration::from_secs(60)),
        );
    }
    let target = Target::Cluster(MemberSet::from_slice(&[c0, c1]));
    let gid = core.ensure_group(target);
    core.desired.insert(key.clone(), DesiredMeta { group: gid, hop_gen: 0 });
    core.groups.get_mut(&gid).unwrap().insert_published(key.clone(), (1, msg.clone()));

    for m in [c0, c1, old0] {
        core.ensure_member(now, m, false, &mut out);
    }
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.refused.insert(key.clone(), PublishError::Denied);
    }
    {
        let con = core.members.get_mut(&old0).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.sent_keys.insert(key.clone());
        con.holding.insert(key.clone(), (1, msg));
    }
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(old0);
    core.migrating.insert(key.clone(), holders);

    // c1 fails while c0 already refused key: target [c0, c1] is now all refused/failed,
    // so reconcile_key_list must release old0 from migrating and unpublish it.
    core.on_member_down(now, c1, PublishError::ResolverUnreachable, &mut out);
    assert!(!core.migrating.contains_key(&key));
    assert!(!core.members[&old0].holding.contains_key(&key));
    assert!(
        core.last_reported
            .get(&key.path)
            .is_some_and(|e| e.contains(PublishError::NotPublished))
    );
}

#[test]
fn reconcile_groups_releases_default_group_migrating_without_default_referrals() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/denied"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    let def_gid = core.default_group;
    core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
    core.groups
        .get_mut(&def_gid)
        .unwrap()
        .insert_published(key.clone(), (1, msg.clone()));

    for m in [r0, r1, c0] {
        core.ensure_member(now, m, false, &mut out);
    }
    {
        let con = core.members.get_mut(&r0).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.refused.insert(key.clone(), PublishError::Denied);
    }
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.sent_keys.insert(key.clone());
        con.holding.insert(key.clone(), (1, msg));
    }
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(c0);
    core.migrating.insert(key.clone(), holders);

    // No default member has any referrals, yet default_group still has a migrating
    // holder c0; when r1 fails, reconcile_groups must not skip default_group.
    core.on_member_down(now, r1, PublishError::ResolverUnreachable, &mut out);
    assert!(!core.migrating.contains_key(&key));
    assert!(!core.members[&c0].holding.contains_key(&key));
}

#[test]
fn drain_pending_reclaim_probes_preserves_stale_referral_while_reconnecting() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let k_keep = PubKey { path: Path::from("/a/keep"), kind: PubKind::Val };
    let k_gone = PubKey { path: Path::from("/a/gone"), kind: PubKind::Val };

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(k_keep.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(k_keep.clone(), (1, ToWrite::Publish(k_keep.path.clone())));

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = None;
        r.reconnecting = true;
        r.referred.insert_stale_if_absent(Path::from("/a"), MemberSet::from_slice(&[c0]));
    }
    // Queue a pending reclaim probe whose source group no longer exists (so it won't launch).
    core.pending_reclaim_probes.push_back(PendingReclaimProbe {
        from_group: GroupId::new(),
        sample_key: k_gone,
        prefix: Path::from("/a"),
        probe_target: Target::Default,
        trigger: Some(r0),
    });

    core.drain_pending_reclaim_probes(now, &mut out);
    assert!(
        core.members[&r0].referred.has_stale(&Path::from("/a")),
        "reconnecting member must keep its stale referral until it reconnects and probes"
    );
    assert_eq!(core.desired[&k_keep].group, cg);
}

#[test]
fn probe_member_on_up_skips_mount_incompatible_sibling_referrals() {
    let (r0, r1, parent0, b0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();

    // Case 1: r0 (mount /a) has parent referral "/" -> [parent0]; r1 comes up with
    // mount "/" and must NOT inherit a stale parent referral "/".
    {
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/b/x"), kind: PubKind::Val };
        let pg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[parent0])));
        core.desired.insert(key.clone(), DesiredMeta { group: pg, hop_gen: 0 });
        core.groups
            .get_mut(&pg)
            .unwrap()
            .insert_published(key, (1, ToWrite::Publish(Path::from("/b/x"))));

        for m in [r0, r1] {
            core.ensure_member(now, m, false, &mut out);
        }
        {
            let con = core.members.get_mut(&r0).unwrap();
            con.unavailable = None;
            con.mount = Some(Path::from("/a"));
            con.referred.insert(
                Path::from("/"),
                MemberSet::from_slice(&[parent0]),
                Some(now + Duration::from_secs(60)),
            );
        }
        {
            let con = core.members.get_mut(&r1).unwrap();
            con.unavailable = None;
            con.mount = Some(Path::from("/"));
        }

        core.probe_member_on_up(now, r1, false, &mut out);
        assert!(
            core.has_any_reclaim_probe_for_member(r1, &Path::from("/")),
            "precondition: reclaim probe for / must be launched on r1"
        );
        assert!(
            core.members[&r1].referred.parent.is_none(),
            "root-mounted r1 must not inherit parent referral / from sibling r0"
        );
    }

    // Case 2: r0 (mount /) has child referral "/b" -> [b0]; r1 comes up with
    // mount "/a" and must NOT inherit child referral "/b" outside its mount.
    {
        let mut core =
            Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        let key = PubKey { path: Path::from("/b/x"), kind: PubKind::Val };
        let bg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[b0])));
        core.desired.insert(key.clone(), DesiredMeta { group: bg, hop_gen: 0 });
        core.groups
            .get_mut(&bg)
            .unwrap()
            .insert_published(key, (1, ToWrite::Publish(Path::from("/b/x"))));

        for m in [r0, r1] {
            core.ensure_member(now, m, false, &mut out);
        }
        {
            let con = core.members.get_mut(&r0).unwrap();
            con.unavailable = None;
            con.mount = Some(Path::from("/"));
            con.referred.insert(
                Path::from("/b"),
                MemberSet::from_slice(&[b0]),
                Some(now + Duration::from_secs(60)),
            );
        }
        {
            let con = core.members.get_mut(&r1).unwrap();
            con.unavailable = None;
            con.mount = Some(Path::from("/a"));
        }

        core.probe_member_on_up(now, r1, false, &mut out);
        assert!(
            core.has_any_reclaim_probe_for_member(r1, &Path::from("/b")),
            "precondition: reclaim probe for /b must be launched on r1"
        );
        assert!(
            !core.members[&r1].referred.children.contains_key(&Path::from("/b")),
            "/a-mounted r1 must not inherit out-of-mount child referral /b"
        );
    }
}

#[test]
fn handle_reclaim_reply_marks_wire_accepted_while_other_wave_pending() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    let def_gid = core.default_group;
    core.desired.insert(key.clone(), DesiredMeta { group: def_gid, hop_gen: 0 });
    core.groups
        .get_mut(&def_gid)
        .unwrap()
        .insert_published(key.clone(), (1, msg.clone()));
    core.ensure_member(now, r0, true, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.ensure_member(now, c0, false, &mut out);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.sent_keys.insert(key.clone());
        con.holding.insert(key.clone(), (1, msg.clone()));
    }
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(c0);
    core.migrating.insert(key.clone(), holders);

    // Launch a reclaim probe on r0 FIRST, then a normal wave for the same key behind it
    // on r0 so has_pending_wave_for_key(r0, key, 1) is true when the reclaim reply arrives.
    core.dispatch_reclaim_probe(
        now,
        def_gid,
        Path::from("/a"),
        Target::Default,
        Some(r0),
        key.clone(),
        1,
        msg.clone(),
        &mut out,
    );
    let mut normal_items: LPooled<Vec<WaveItem>> = LPooled::take();
    normal_items.push(WaveItem {
        req: None,
        seq: 1,
        msg,
        key: Some(key.clone()),
        hop_gen: 0,
        settled_for_caller: true,
    });
    core.launch_wave(
        now,
        Target::Default,
        0,
        LPooled::take(),
        normal_items,
        None,
        &mut out,
    );
    assert!(core.has_pending_wave_for_key(r0, &key, 1));

    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let reclaim_op = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim wave in flight on r0"),
    };
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_r0, op: reclaim_op, replies }, &mut out);

    assert_eq!(core.in_flight_accepted_seq(r0, &key), Some(1));
    assert!(core.member_has_accepted_key(now, r0, &key, 1));
    assert!(
        !core.migrating.contains_key(&key),
        "reclaim acceptance must mark wire accepted so migrating c0 releases despite pending wave"
    );
}

#[test]
fn on_member_up_settles_failed_pub_before_member_fails_again() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let ka = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let kb = PubKey { path: Path::from("/b/1"), kind: PubKind::Val };

    core.ensure_member(now, r0, false, &mut out);
    core.open_member(r0, &mut out);
    connect_empty(&mut core, now, r0, &mut out);
    core.record_referral_no_reconcile(
        now,
        r0,
        &Arc::new(Referral::from(raw_referral("/a", &[c0]))),
        &mut out,
    );
    core.record_referral_no_reconcile(
        now,
        r0,
        &Arc::new(Referral::from(raw_referral("/b", &[c1]))),
        &mut out,
    );

    let req = ReqId::new();
    let batch = GPooled::orphan(vec![
        ToWrite::Publish(ka.path.clone()),
        ToWrite::Publish(kb.path.clone()),
    ]);
    core.step(now, Input::Send { req, batch }, &mut out);

    // c0 fails its wave so slot 0 (/a/1) lands in req.failed_pubs while slot 1 (/b/1)
    // is still pending on c1.
    let con_c0 = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Lost { con: con_c0, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    assert!(core.send_reqs[&req].failed_pubs.contains_key(&ka));

    // c0 reconnects and republishes /a/1 -> on_member_up must settle slot 0 right away.
    core.open_member(c0, &mut out);
    let con_c0_2 = core.members[&c0].state.active_con().unwrap();
    core.step(
        now,
        Input::Connected { con: con_c0_2, ttl: TTL, ttl_expired: true, mount: None },
        &mut out,
    );
    let rep_op = match core.members[&c0].state {
        ConnState::Republishing { op, .. } => op,
        other => panic!("expected Republishing on c0, got {other:?}"),
    };
    let mut pr = RAWFROMWRITEPOOL.take();
    pr.push(FromWrite::Unpublished);
    core.step(
        now,
        Input::RepublishReplies {
            con: con_c0_2,
            op: rep_op,
            prefix_replies: pr,
            replies: REPUBLISH_REPLIES.take(),
            accepted: true,
            complete: true,
        },
        &mut out,
    );

    // Now c0 fails AGAIN before c1 answers slot 1.
    core.step(
        now,
        Input::Lost { con: con_c0_2, reason: PublishError::ResolverUnreachable },
        &mut out,
    );
    core.on_member_down(now, c0, PublishError::ResolverUnreachable, &mut out);

    // c1 answers slot 1 -> req must still succeed because slot 0 was settled on c0's up.
    out.clear();
    connect_empty(&mut core, now, c1, &mut out);
    let con_c1 = core.members[&c1].state.active_con().unwrap();
    let op_c1 = match &core.members[&c1].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected wave on c1"),
    };
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_c1, op: op_c1, replies: rep }, &mut out);

    let finished = out.iter().find_map(|ev| match ev {
        Output::FinishSend { req: r, result } if *r == req => {
            Some(result.as_ref().map(|v| v.to_vec()).ok())
        }
        _ => None,
    });
    assert_eq!(
        finished,
        Some(Some(vec![FromWrite::Published, FromWrite::Published])),
        "slot 0 published on c0 reconnect must stay settled even if c0 later drops"
    );
}

#[test]
fn handle_replies_take_back_does_not_reconcile_before_all_probe_members_reply() {
    let (r0, r1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[r0, r1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let kx = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let ky = PubKey { path: Path::from("/a/y"), kind: PubKind::Val };

    for m in [r0, r1, c0] {
        core.ensure_member(now, m, false, &mut out);
        core.open_member(m, &mut out);
        connect_empty(&mut core, now, m, &mut out);
    }
    // Both r0 and r1 have stale referral /a -> [c0].
    for m in [r0, r1] {
        core.members
            .get_mut(&m)
            .unwrap()
            .referred
            .insert_stale_if_absent(Path::from("/a"), MemberSet::from_slice(&[c0]));
    }
    // kx is in Cluster([r0, c0]) (so member_holds_key(r0, kx) == true),
    // while ky is in Cluster([c0]) only.
    let g_rc = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[r0, c0])));
    core.desired.insert(kx.clone(), DesiredMeta { group: g_rc, hop_gen: 0 });
    core.groups
        .get_mut(&g_rc)
        .unwrap()
        .insert_published(kx.clone(), (1, ToWrite::Publish(kx.path.clone())));

    let g_c = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(ky.clone(), DesiredMeta { group: g_c, hop_gen: 0 });
    core.groups
        .get_mut(&g_c)
        .unwrap()
        .insert_published(ky.clone(), (2, ToWrite::Publish(ky.path.clone())));

    // Launch a reclaim probe for /a to [r0, r1] using sample key kx.
    core.dispatch_reclaim_probe(
        now,
        g_rc,
        Path::from("/a"),
        Target::Default,
        None,
        kx.clone(),
        1,
        ToWrite::Publish(kx.path.clone()),
        &mut out,
    );

    // Only r0 replies Published while r1 is still pending: take-back branch must NOT
    // trigger reconcile_groups before r1 answers.
    let con_r0 = core.members[&r0].state.active_con().unwrap();
    let op_r0 = match &core.members[&r0].in_flight_op {
        Some(InFlightOp::Batch(q)) => q.op,
        _ => panic!("expected reclaim probe on r0"),
    };
    let mut rep = RAWFROMWRITEPOOL.take();
    rep.push(FromWrite::Published);
    core.step(now, Input::Replies { con: con_r0, op: op_r0, replies: rep }, &mut out);

    assert_eq!(
        core.desired[&ky].group, g_c,
        "reconcile_groups must not run on take-back reply before all probe members answer"
    );
}

#[test]
fn apply_walk_for_key_move_releases_migrating_when_target_all_refused_or_failed() {
    let (r0, c0, c1, c2) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/denied"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = None;
        r.degraded = false;
        r.referred.insert(
            Path::from("/a"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    let cur_target = Target::Cluster(MemberSet::from_slice(&[c0, c1, c2]));
    let cur_gid = core.ensure_group(cur_target);
    core.desired.insert(key.clone(), DesiredMeta { group: cur_gid, hop_gen: 0 });
    core.groups.get_mut(&cur_gid).unwrap().insert_published(key.clone(), (1, msg));

    for m in [c0, c1, c2] {
        core.ensure_member(now, m, false, &mut out);
        let con = core.members.get_mut(&m).unwrap();
        con.unavailable = None;
        con.degraded = false;
    }
    core.members.get_mut(&c0).unwrap().refused.insert(key.clone(), PublishError::Denied);
    core.members.get_mut(&c2).unwrap().sent_keys.insert(key.clone());

    // apply_walk_for_key shrinks [c0, c1, c2] -> [c0] (added is empty); move_desired_to_group
    // puts c2 in migrating. Since c0 refused key, Move must release c2 immediately.
    let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
    let (hop, stranded) = core.apply_walk_for_key(
        now,
        &key,
        1,
        Some(c1),
        true,
        &mut extra_unpubs,
        &mut out,
    );
    assert!(hop.is_none());
    assert!(!stranded);
    assert!(
        !core.migrating.contains_key(&key),
        "apply_walk_for_key Move branch must release migrating when new target is all refused/failed"
    );
    assert!(!core.members[&c2].holding.contains_key(&key));
    assert!(extra_unpubs.iter().any(|(a, k, _)| *a == c2 && k == &key));
}

#[test]
fn reconcile_key_list_move_releases_migrating_when_target_all_refused_or_failed() {
    let (r0, c0, c1) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/denied"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    core.ensure_member(now, r0, false, &mut out);
    {
        let r = core.members.get_mut(&r0).unwrap();
        r.unavailable = None;
        r.degraded = false;
        r.referred.insert(
            Path::from("/a"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    let cur_target = Target::Cluster(MemberSet::from_slice(&[c0, c1]));
    let cur_gid = core.ensure_group(cur_target);
    core.desired.insert(key.clone(), DesiredMeta { group: cur_gid, hop_gen: 0 });
    core.groups
        .get_mut(&cur_gid)
        .unwrap()
        .insert_published(key.clone(), (1, msg.clone()));

    for m in [c0, c1] {
        core.ensure_member(now, m, false, &mut out);
        let con = core.members.get_mut(&m).unwrap();
        con.unavailable = None;
        con.degraded = false;
    }
    core.members.get_mut(&c0).unwrap().refused.insert(key.clone(), PublishError::Denied);
    core.members.get_mut(&c1).unwrap().sent_keys.insert(key.clone());

    // reconcile_key_list shrinks [c0, c1] -> [c0] (to_send is empty); move_desired_to_group
    // puts c1 in migrating. Since c0 refused key, Move must release c1 immediately.
    let mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> = LPooled::take();
    keys.push((cur_gid, key.clone(), 1, msg));
    core.reconcile_key_list(now, keys, &mut out);
    assert!(
        !core.migrating.contains_key(&key),
        "reconcile_key_list Move branch must release migrating when new target is all refused/failed"
    );
    assert!(!core.members[&c1].holding.contains_key(&key));
}

#[test]
fn walk_from_does_not_add_unconfirmed_sibling_when_connected_sibling_refers() {
    let (d0, d1, root) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let default_ref = Arc::new(Referral::from(raw_referral("/a", &[d0, d1])));
    let mut core = Core::new(default_ref, RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/d/v"), kind: PubKind::Val };
    let cur = Target::Cluster(MemberSet::from_slice(&[root]));

    for m in [d0, d1, root] {
        core.ensure_member(now, m, false, &mut out);
    }
    {
        let c = core.members.get_mut(&d0).unwrap();
        c.unavailable = None;
        c.mount = Some(Path::from("/a"));
        c.referred.insert(
            Path::from("/"),
            MemberSet::from_slice(&[root]),
            Some(now + Duration::from_secs(10)),
        );
    }
    core.members.get_mut(&root).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    assert!(matches!(core.members[&d1].unavailable, Some(Unavailable::Pending)));

    // Confirmed-up d0 refers "/" -> [root] while d1 is Pending and root is Failed.
    let walk_up = core.walk_for_key(now, &key.path, Some(&cur));
    assert!(!walk_up.up_keepers.contains(&d1));
    assert!(matches!(
        core.desired_target_for_key(now, &key, Some(&cur), &walk_up),
        TargetDecision::Keep
    ));

    // Reconnecting d0 with live referral "/" -> [root] while d1 is Pending.
    core.members.get_mut(&d0).unwrap().reconnecting = true;
    let walk_reconn = core.walk_for_key(now, &key.path, Some(&cur));
    assert!(!walk_reconn.up_keepers.contains(&d1));
    assert!(matches!(
        core.desired_target_for_key(now, &key, Some(&cur), &walk_reconn),
        TargetDecision::Keep
    ));

    // Reconnecting d0 after its referral TTL expires while d1 is Pending.
    let later = now + Duration::from_secs(20);
    let walk_reconn_exp = core.walk_path(later, &key.path);
    assert!(walk_reconn_exp.default_cut_off);
    assert!(!walk_reconn_exp.up_keepers.contains(&d1));
    assert!(matches!(
        core.desired_target_for_key(later, &key, Some(&cur), &walk_reconn_exp),
        TargetDecision::Keep
    ));
}

#[test]
fn walk_from_repurposed_child_member_and_cycle_fallback_still_try_unconfirmed_peer() {
    let (r0, d0, d1, c0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let path = Path::from("/d/1");

    // r0 refers /d -> [d0, d1]; d1 was repurposed to /a (refers "/" -> [c0]) while d0
    // is unseen. Because [d0, d1] was reached via child referral /d, d1's parent referral
    // "/" must not suppress d0 whether d1 is confirmed up or failed.
    for m in [r0, d1, c0] {
        core.ensure_member(now, m, false, &mut out);
        core.members.get_mut(&m).unwrap().unavailable = None;
    }
    core.members.get_mut(&r0).unwrap().referred.insert(
        Path::from("/d"),
        MemberSet::from_slice(&[d0, d1]),
        Some(now + Duration::from_secs(60)),
    );
    {
        let con = core.members.get_mut(&d1).unwrap();
        con.mount = Some(Path::from("/a"));
        con.referred.insert(
            Path::from("/"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    let walk_up = core.walk_path(now, &path);
    assert!(walk_up.up_keepers.contains(&d0));

    core.members.get_mut(&d1).unwrap().unavailable =
        Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    let walk_failed = core.walk_path(now, &path);
    assert!(!walk_failed.cut_off);
    assert!(walk_failed.up_keepers.contains(&d0));

    // Downward sibling referral forming a cycle (r0 -> [d0, d1], d1 -> [c0] for /d/1,
    // c0 -> [r0] for "/") falls back to skipped unconfirmed d0 instead of stranding.
    {
        let con = core.members.get_mut(&d1).unwrap();
        con.unavailable = None;
        con.mount = Some(Path::from("/d"));
        con.referred.clear();
        con.referred.insert(
            Path::from("/d/1"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.mount = Some(Path::from("/other"));
        con.referred.insert(
            Path::from("/"),
            MemberSet::from_slice(&[r0]),
            Some(now + Duration::from_secs(60)),
        );
    }
    let walk_cycle = core.walk_path(now, &path);
    assert!(!walk_cycle.cycle);
    assert_eq!(&*walk_cycle.up_keepers, &[d0]);
}

#[test]
fn walk_callers_open_skipped_unconfirmed_siblings_without_merging_group() {
    let (r0, m0, m1, c0) = (addr(1), addr(2), addr(3), addr(4));
    let now = Instant::now();
    let key = PubKey { path: Path::from("/a/b/1"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    let setup = || {
        let mut core =
            Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        for m in [r0, m0, c0] {
            core.ensure_member(now, m, false, &mut out);
            core.members.get_mut(&m).unwrap().unavailable = None;
        }
        core.members.get_mut(&r0).unwrap().referred.insert(
            Path::from("/a"),
            MemberSet::from_slice(&[m0, m1]),
            Some(now + Duration::from_secs(60)),
        );
        core.members.get_mut(&m0).unwrap().mount = Some(Path::from("/a"));
        core.members.get_mut(&m0).unwrap().referred.insert(
            Path::from("/a/b"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
        out.clear();
        (core, out)
    };

    // 1. reconcile_key_list opens unseen m1 while keeping /a/b/1 on Cluster([c0]).
    {
        let (mut core, mut out) = setup();
        let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
        core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
        core.groups.get_mut(&cg).unwrap().insert_published(key.clone(), (1, msg.clone()));
        let mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> = LPooled::take();
        keys.push((cg, key.clone(), 1, msg.clone()));
        core.reconcile_key_list(now, keys, &mut out);
        assert_eq!(core.desired[&key].group, cg);
        assert!(
            out.iter().any(|o| matches!(o, Output::Open { addr, .. } if *addr == m1))
        );
    }

    // 2. apply_walk_for_key opens unseen m1 without including m1 in the hop target.
    {
        let (mut core, mut out) = setup();
        let dg = core.default_group;
        core.desired.insert(key.clone(), DesiredMeta { group: dg, hop_gen: 0 });
        core.groups.get_mut(&dg).unwrap().insert_published(key.clone(), (1, msg.clone()));
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let (hop, stranded) = core.apply_walk_for_key(
            now,
            &key,
            1,
            Some(r0),
            true,
            &mut extra_unpubs,
            &mut out,
        );
        assert!(!stranded);
        assert_eq!(hop, Some(Target::Cluster(MemberSet::from_slice(&[c0]))));
        assert!(
            out.iter().any(|o| matches!(o, Output::Open { addr, .. } if *addr == m1))
        );
    }

    // 3. handle_published_reply opens unseen m1 while moving /a/b/1 to Cluster([c0]).
    {
        let (mut core, mut out) = setup();
        let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
        core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
        core.groups.get_mut(&cg).unwrap().insert_published(key.clone(), (1, msg.clone()));
        let mut hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        core.handle_published_reply(
            now,
            c0,
            &Target::Cluster(MemberSet::from_slice(&[c0])),
            &key,
            1,
            &msg,
            &mut hops,
            &mut dirty,
            &mut unpubs,
            &mut out,
        );
        assert_eq!(core.desired[&key].group, cg);
        assert!(
            out.iter().any(|o| matches!(o, Output::Open { addr, .. } if *addr == m1))
        );
    }

    // 4. route_publish_target records unseen m1 in ensure_open while keeping Cluster([c0]).
    {
        let (mut core, mut out) = setup();
        let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
        core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
        core.groups.get_mut(&cg).unwrap().insert_published(key.clone(), (1, msg.clone()));
        let mut ensure_retry: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut ensure_open: LPooled<Vec<SocketAddr>> = LPooled::take();
        let target =
            core.route_publish_target(now, &key, &mut ensure_retry, &mut ensure_open);
        assert_eq!(target, Target::Cluster(MemberSet::from_slice(&[c0])));
        assert_eq!(&*ensure_open, &[m1]);
        core.open_unconfirmed_members(now, &mut ensure_open, &mut out);
        assert!(
            out.iter().any(|o| matches!(o, Output::Open { addr, .. } if *addr == m1))
        );
    }

    // 5. reconcile_key_list opens unseen default member d1 while failed d0, the only one
    // that has answered, cuts /a/b/1 off.
    {
        let (d0, d1) = (r0, m1);
        let mut core =
            Core::new(referral(&[d0, d1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
        let mut out = Vec::new();
        for m in [d0, c0] {
            core.ensure_member(now, m, false, &mut out);
        }
        core.members.get_mut(&c0).unwrap().unavailable = None;
        let d = core.members.get_mut(&d0).unwrap();
        d.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
        d.referred.insert(
            Path::from("/a/b"),
            MemberSet::from_slice(&[c0]),
            Some(now + Duration::from_secs(60)),
        );
        let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
        core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
        core.groups.get_mut(&cg).unwrap().insert_published(key.clone(), (1, msg.clone()));
        out.clear();
        let mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> = LPooled::take();
        keys.push((cg, key.clone(), 1, msg.clone()));
        core.reconcile_key_list(now, keys, &mut out);
        assert_eq!(core.desired[&key].group, cg);
        assert!(
            out.iter().any(|o| matches!(o, Output::Open { addr, .. } if *addr == d1))
        );
    }
}

#[test]
fn member_referrals_insert_prunes_stale_descendants() {
    let (m0, m1) = (addr(1), addr(2));
    let now = Instant::now();
    let mut r = MemberReferrals::default();
    r.insert_stale_if_absent(Path::from("/a/b"), MemberSet::from_slice(&[m0]));
    r.insert(
        Path::from("/c/d"),
        MemberSet::from_slice(&[m0]),
        Some(now + Duration::from_secs(60)),
    );
    // Inserting a broader confirmed referral /a prunes stale /a/b while keeping live /c/d.
    r.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[m1]),
        Some(now + Duration::from_secs(60)),
    );
    let mount = Path::from("/");
    assert_eq!(r.lookup(now, &mount, &Path::from("/a/b/x")).map(|(p, _)| p), Some("/a"));
    assert!(!r.has_stale(&Path::from("/a/b")));
    assert_eq!(
        r.lookup(now, &mount, &Path::from("/c/d/x")).map(|(p, _)| p),
        Some("/c/d")
    );

    // Inserting a confirmed parent referral "/" prunes stale child entries too.
    r.mark_all_stale();
    r.insert(
        Path::from("/"),
        MemberSet::from_slice(&[m1]),
        Some(now + Duration::from_secs(60)),
    );
    assert!(!r.has_stale(&Path::from("/a")));
    assert!(!r.has_stale(&Path::from("/c/d")));
}

#[test]
fn handle_clear_cmd_pins_targets_when_default_is_lagged() {
    let (d0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[d0]), RetryJitter::Pinned(1), 1);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(key.clone(), (1, ToWrite::Publish(key.path.clone())));

    core.ensure_member(now, d0, false, &mut out);
    core.members.get_mut(&d0).unwrap().lagged = true;

    core.ensure_member(now, c0, false, &mut out);
    core.open_member(c0, &mut out);
    connect_empty(&mut core, now, c0, &mut out);
    core.members.get_mut(&c0).unwrap().sent_keys.insert(key);
    out.clear();

    // Clear with lagged default d0 must still send Clear to c0 instead of reaping c0 early.
    core.step(now, Input::Clear { req: ReqId::new() }, &mut out);
    assert!(core.members.contains_key(&c0));
    assert!(out.iter().any(|o| {
        matches!(
            o,
            Output::Send { batch, .. }
                if batch.iter().any(|(_, m)| matches!(m, ToWrite::Clear))
        )
    }));
}

#[test]
fn target_all_refused_or_failed_ignores_degraded_and_reconnecting_refusals() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let target = Target::Cluster(MemberSet::from_slice(&[c0]));

    core.ensure_member(now, c0, false, &mut out);
    {
        let con = core.members.get_mut(&c0).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.reconnecting = false;
        con.refused.insert(key.clone(), PublishError::Denied);
    }
    assert!(core.target_all_refused_or_failed(&target, &key));

    core.members.get_mut(&c0).unwrap().degraded = true;
    assert!(!core.target_all_refused_or_failed(&target, &key));

    {
        let con = core.members.get_mut(&c0).unwrap();
        con.degraded = false;
        con.reconnecting = true;
    }
    assert!(!core.target_all_refused_or_failed(&target, &key));

    {
        let con = core.members.get_mut(&c0).unwrap();
        con.reconnecting = false;
        con.unavailable = Some(Unavailable::Failed(PublishError::ResolverUnreachable));
    }
    assert!(!core.target_all_refused_or_failed(&target, &key));
}

#[test]
fn finish_member_ready_clean_linger_reconnect_releases_migrating_holder() {
    let (r0, c0) = (addr(1), addr(2));
    let now = Instant::now();
    let mut core = Core::new(referral(&[r0]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(key.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups.get_mut(&cg).unwrap().insert_published(key.clone(), (1, msg.clone()));

    for m in [r0, c0] {
        core.ensure_member(now, m, false, &mut out);
        let con = core.members.get_mut(&m).unwrap();
        con.unavailable = None;
        con.degraded = false;
        con.sent_keys.insert(key.clone());
    }
    core.add_to_holding(r0, key.clone(), 1, msg);

    // c0 was closed cleanly after linger and opens again with ttl_expired=false.
    core.open_member(c0, &mut out);
    let con_id = core.members[&c0].state.active_con().unwrap();
    out.clear();
    core.step(
        now,
        Input::Connected { con: con_id, ttl: 120, ttl_expired: false, mount: None },
        &mut out,
    );
    assert!(
        !core.migrating.contains_key(&key),
        "clean linger reconnect on c0 must release migrating holder r0"
    );
    assert!(!core.members[&r0].holding.contains_key(&key));
}

#[test]
fn handle_default_changed_strips_departed_member_from_cluster_and_migrating() {
    let (d0, d1, c0) = (addr(1), addr(2), addr(3));
    let now = Instant::now();
    let mut core =
        Core::new(referral(&[d0, d1]), RetryJitter::Pinned(1), DEFAULT_MAX_QUEUE);
    let mut out = Vec::new();
    let k1 = PubKey { path: Path::from("/a/1"), kind: PubKind::Val };
    let k2 = PubKey { path: Path::from("/a/2"), kind: PubKind::Val };

    let cg = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[d0, c0])));
    core.desired.insert(k1.clone(), DesiredMeta { group: cg, hop_gen: 0 });
    core.groups
        .get_mut(&cg)
        .unwrap()
        .insert_published(k1.clone(), (1, ToWrite::Publish(k1.path.clone())));

    let c0g = core.ensure_group(Target::Cluster(MemberSet::from_slice(&[c0])));
    core.desired.insert(k2.clone(), DesiredMeta { group: c0g, hop_gen: 0 });
    core.groups
        .get_mut(&c0g)
        .unwrap()
        .insert_published(k2.clone(), (2, ToWrite::Publish(k2.path.clone())));

    for m in [d0, d1, c0] {
        core.ensure_member(now, m, false, &mut out);
        let con = core.members.get_mut(&m).unwrap();
        con.unavailable = None;
        con.degraded = false;
    }
    core.members.get_mut(&d1).unwrap().referred.insert(
        Path::from("/a"),
        MemberSet::from_slice(&[c0]),
        Some(now + Duration::from_secs(60)),
    );
    for m in [d0, c0] {
        let con = core.members.get_mut(&m).unwrap();
        con.sent_keys.insert(k1.clone());
        con.sent_keys.insert(k2.clone());
    }
    core.add_to_holding(d0, k2.clone(), 2, ToWrite::Publish(k2.path.clone()));
    out.clear();

    // Shrinking default [d0, d1] to [d1] strips departed d0 from Cluster([d0, c0])
    // and migrating even while d1 continues referring /a -> [c0].
    core.step(now, Input::Default(referral(&[d1])), &mut out);
    let k1_members = core.target_members(&core.groups[&core.desired[&k1].group].target);
    assert!(!k1_members.contains(&d0));
    assert!(k1_members.contains(&c0));
    assert!(!core.migrating.contains_key(&k2));
    assert!(core.members.get(&d0).is_none_or(|c| !c.holding.contains_key(&k2)));
}
