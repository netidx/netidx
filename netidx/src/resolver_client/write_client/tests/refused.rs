use super::*;

/// A client with one member, which `allows` some of what it is asked to publish.
struct Refusing<F> {
    h: CoreHarness,
    allows: F,
    /// the paths in each batch it was sent
    asked: Vec<Vec<Path>>,
}

impl<F: Fn(&Path) -> bool> Refusing<F> {
    /// All `n` paths were refused.
    fn new(n: usize, allows: F) -> Self {
        let mut h = CoreHarness::new(&[addr(1)]);
        h.core_mut().clear_all_state();
        h.core_mut().retry_jitter = RetryJitter::Rng(42);
        let group = h.core().default_group;
        let mut replies = vec![];
        for i in 0..n {
            let path = Path::from(format!("/r/{i}"));
            let key = PubKey { path: path.clone(), kind: PubKind::Val };
            let core = h.core_mut();
            core.desired.insert(key.clone(), DesiredMeta { group, hop_gen: 0 });
            let published = &mut core.groups.get_mut(&group).unwrap().published;
            published.insert(key.clone(), (i as u64 + 1, ToWrite::Publish(path)));
            replies.push((key, i as u64 + 1, FromWrite::Denied));
        }
        h.bring_up(addr(1), false, replies);
        h.outputs.clear();
        let t = Self { h, allows, asked: vec![] };
        assert_eq!(t.refused().len(), n);
        t
    }

    fn refused(&self) -> &RefusedMap {
        &self.h.core().members[&addr(1)].refused
    }

    fn answer(&mut self) {
        while !self.h.outputs.is_empty() {
            for out in mem::take(&mut self.h.outputs) {
                match out {
                    Output::Open { con, .. } => self.h.step(Input::Connected {
                        con,
                        ttl: TTL,
                        ttl_expired: false,
                        mount: None,
                    }),
                    Output::Send { con, op, batch } => {
                        let mut replies = RAWFROMWRITEPOOL.take();
                        let mut asked = vec![];
                        for (_, msg) in batch.iter() {
                            replies.push(match msg {
                                ToWrite::Publish(p) if (self.allows)(p) => {
                                    asked.push(p.clone());
                                    FromWrite::Published
                                }
                                ToWrite::Publish(p) => {
                                    asked.push(p.clone());
                                    FromWrite::Denied
                                }
                                _ => FromWrite::Unpublished,
                            });
                        }
                        if !asked.is_empty() {
                            self.asked.push(asked);
                        }
                        self.h.step(Input::Replies { con, op, replies });
                    }
                    _ => (),
                }
            }
        }
    }

    /// The batches that the next heartbeat asks about.
    fn heartbeat(&mut self) -> Vec<Vec<Path>> {
        self.h.now = self.h.core().members[&addr(1)].heartbeat_at;
        self.h.step(Input::Tick);
        self.answer();
        mem::take(&mut self.asked)
    }
}

#[test]
fn refused_paths_are_asked_about_ever_less_often() {
    let mut t = Refusing::new(3, |_| false);
    let asked = (1..=40).filter(|_| !t.heartbeat().is_empty()).collect::<Vec<_>>();
    assert_eq!(asked, [1, 3, 7, 15, 23, 31, 39]);
    // one that is newly refused starts over
    let path = Path::from("/r/new");
    let batch = GPooled::orphan(vec![ToWrite::Publish(path.clone())]);
    t.h.step(Input::Send { req: ReqId::new(), batch });
    t.answer();
    assert_eq!(t.refused().len(), 4);
    t.asked.clear();
    assert!(t.heartbeat().iter().any(|b| b.contains(&path)));
}

#[test]
fn a_few_of_many_refused_paths_are_asked_about() {
    let n = 100_000;
    let (mut t, mut firsts) = (Refusing::new(n, |_| false), AHashSet::new());
    for _ in 0..40 {
        for batch in t.heartbeat() {
            assert!((n / 100 - 1..=n / 100).contains(&batch.len()), "{}", batch.len());
            // spread out, so that it can't miss as many in a row
            let at =
                |p| t.refused().get_index_of(&PubKey { path: p, kind: PubKind::Val });
            let at = batch.into_iter().map(|p| at(p).unwrap()).collect::<Vec<_>>();
            assert!(at[0] < 100 && at.windows(2).all(|w| w[1] - w[0] == 100));
            firsts.insert(at[0]);
        }
    }
    assert!(firsts.len() > 4, "always asks about the same: {firsts:?}");
}

/// Whatever is allowed again is published after one heartbeat, if it is enough to find.
#[test]
fn once_one_is_accepted_all_are_asked_about() {
    let number = |p: &Path| p[3..].parse::<usize>().unwrap();
    let allow: [fn(usize) -> bool; 4] =
        [|_| true, |i| i % 2 == 0, |i| (7_000..7_100).contains(&i), |i| i >= 20_000];
    for (case, allow) in allow.into_iter().enumerate() {
        let n = 25_000;
        let mut t = Refusing::new(n, move |p| allow(number(p)));
        let asked = t.heartbeat();
        assert!(asked.iter().all(|b| b.len() <= EVENT_CHUNK), "case {case}");
        let all = asked[1..].iter().flatten().collect::<Vec<_>>();
        let once = all.iter().collect::<AHashSet<_>>();
        assert_eq!(once.len(), all.len(), "case {case}: asked twice about one");
        assert!(all.len() <= n);
        let left = t.refused().keys().map(|k| number(&k.path)).collect::<BTreeSet<_>>();
        assert_eq!(left, (0..n).filter(|i| !allow(*i)).collect(), "case {case}");
        // and it is told what is published
        let core = t.h.core();
        for i in [0, 7_050, 24_999] {
            let errors = core.condition_for_path(&Path::from(format!("/r/{i}")));
            assert_eq!(errors.is_empty(), allow(i), "case {case} path {i}: {errors}");
        }
        assert_eq!(t.heartbeat().is_empty(), left.is_empty(), "case {case}");
    }
}

#[test]
fn a_lost_answer_does_not_stop_the_asking() {
    let mut t = Refusing::new(3, |_| true);
    t.h.now = t.h.core().members[&addr(1)].heartbeat_at;
    t.h.step(Input::Tick);
    t.h.outputs.clear();
    t.h.fail(addr(1), PublishError::ResolverUnreachable);
    let refused = t.refused().keys().cloned().collect::<Vec<_>>();
    let refused = refused.into_iter().map(|k| (k, 1, FromWrite::Denied)).collect();
    t.h.outputs.clear();
    t.h.bring_up(addr(1), false, refused);
    t.h.outputs.clear();
    assert_eq!(t.refused().len(), 3);
    t.heartbeat();
    assert!(t.refused().is_empty());
}

/// One of the servers a path moved to refused it, and the other has yet to answer, so the
/// server it was on kept it.
#[test]
fn a_path_leaves_its_old_server_once_a_refusal_is_taken_back() {
    let (root, old, slow, refuses) = (addr(1), addr(2), addr(3), addr(4));
    let mut h = CoreHarness::new(&[root]);
    h.core_mut().clear_all_state();
    h.bring_up(root, false, vec![]);
    let key = PubKey { path: Path::from("/a/x"), kind: PubKind::Val };
    let msg = ToWrite::Publish(key.path.clone());
    h.publish("/a/x", &[slow, refuses]);
    h.run(|core, now, out| {
        for a in [old, slow, refuses] {
            core.ensure_member(now, a, false, out);
        }
    });
    h.refer(root, "/a", refuses);
    let to = MemberSet::from_slice(&[slow, refuses]);
    let core = h.core_mut();
    let ttl = Some(Instant::now() + Duration::from_secs(3600));
    core.members.get_mut(&root).unwrap().referred.insert(Path::from("/a"), to, ttl);
    let mut holders: LPooled<Vec<SocketAddr>> = LPooled::take();
    holders.push(old);
    core.migrating.insert(key.clone(), holders);
    core.members.get_mut(&old).unwrap().holding.insert(key.clone(), (1, msg));
    h.bring_up(old, false, vec![]);
    h.bring_up(refuses, false, vec![(key.clone(), 1, FromWrite::Denied)]);
    assert!(h.core().members[&refuses].refused.contains_key(&key));
    assert!(h.core().migrating.contains_key(&key));

    let mut t = Refusing { h, allows: |_: &Path| true, asked: vec![] };
    t.h.outputs.clear();
    t.h.now = t.h.core().members[&refuses].heartbeat_at;
    t.h.step(Input::Tick);
    t.answer();
    let core = t.h.core();
    assert!(!core.members[&refuses].refused.contains_key(&key));
    assert!(!core.migrating.contains_key(&key), "{old} still has it");
}

/// Asked to take back one path, a server takes the one that it refused.
#[test]
fn a_path_that_is_taken_back_is_no_longer_refused() {
    for reply in [FromWrite::Published, FromWrite::Denied] {
        let mut t = Refusing::new(1, |_| true);
        let refused = t.refused().keys().next().unwrap().clone();
        t.h.core_mut()
            .members
            .get_mut(&addr(1))
            .unwrap()
            .referred
            .insert_stale_if_absent(Path::from("/r"), MemberSet::from_slice(&[addr(2)]));
        let group = t.h.core().default_group;
        t.h.events.clear();
        t.h.run(|core, now, out| {
            let (at, by) = (Path::from("/r"), Some(addr(1)));
            assert!(core.launch_reclaim_probe(now, group, at, Target::Default, by, out))
        });
        let asked = t.h.outputs.drain(..).find_map(|out| match out {
            Output::Send { con, op, .. } => Some((con, op)),
            _ => None,
        });
        let (con, op) = asked.unwrap();
        let mut replies = RAWFROMWRITEPOOL.take();
        let accepted = reply == FromWrite::Published;
        replies.push(reply);
        t.h.step(Input::Replies { con, op, replies });
        assert_eq!(t.refused().is_empty(), accepted);
        let told = t.h.events.iter().any(|e| e.path == refused.path);
        assert_eq!(told, accepted, "{:?}", t.h.events);
    }
}

/// A server that has too much to do is connected to again, and told everything then.
#[test]
fn a_server_that_lags_is_not_asked_about_the_rest() {
    let mut t = Refusing::new(3 * EVENT_CHUNK, |_| true);
    t.h.now = t.h.core().members[&addr(1)].heartbeat_at;
    t.h.step(Input::Tick);
    let (con, op, batch) = loop {
        match t.h.outputs.remove(0) {
            Output::Send { con, op, batch } => break (con, op, batch),
            Output::Open { con, .. } => t.h.step(Input::Connected {
                con,
                ttl: TTL,
                ttl_expired: false,
                mount: None,
            }),
            _ => (),
        }
    };
    t.h.core_mut().max_queue = 1;
    let new = GPooled::orphan(vec![ToWrite::Publish(Path::from("/new"))]);
    t.h.step(Input::Send { req: ReqId::new(), batch: new });
    assert_eq!(t.h.core().members[&addr(1)].queued.len(), 1);
    let mut replies = RAWFROMWRITEPOOL.take();
    replies.extend(batch.iter().map(|_| FromWrite::Published));
    t.h.step(Input::Replies { con, op, replies });
    let con = &t.h.core().members[&addr(1)];
    assert!(matches!(con.state, ConnState::Opening(_)), "{:?}", con.state);
    assert!(con.queued.is_empty(), "{} batches queued", con.queued.len());
}

/// No server ever accepts a relative path.
#[test]
fn a_path_that_is_not_valid_is_not_asked_about_again() {
    let mut t = Refusing::new(2, |_| true);
    let con = t.h.core_mut().members.get_mut(&addr(1)).unwrap();
    con.refused[0] = PublishError::InvalidPath;
    let never = con.refused.get_index(0).unwrap().0.path.clone();
    for _ in 0..40 {
        for asked in t.heartbeat() {
            assert!(!asked.contains(&never))
        }
    }
    assert_eq!(t.refused().len(), 1);
}
