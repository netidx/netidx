use super::{
    plan::{host_addr, make_referral, writer_addr},
    *,
};
use stateright::{Checker, HasDiscoveries, Model, Property, report::WriteReporter};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    hash::{DefaultHasher, Hash, Hasher},
};

// ---------------------------------------------------------------------------
// Canonical rank-normalized state representation for Stateright BFS
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum RelTime {
    Past(Duration),
    Future(Duration),
}

fn rel_time(now: Instant, t: Instant) -> RelTime {
    if t < now {
        RelTime::Past(now.duration_since(t))
    } else {
        RelTime::Future(t.duration_since(now))
    }
}

fn deadline_rem(now: Instant, t: Instant) -> Duration {
    t.saturating_duration_since(now)
}

fn cleanup_age(now: Instant, since: Instant) -> Duration {
    now.saturating_duration_since(since).min(Duration::from_secs(TTL))
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalAuth {
    Anonymous,
    Local(ArcStr),
    Krb5(ArcStr),
    Tls(ArcStr),
}

impl From<&Auth> for CanonicalAuth {
    fn from(a: &Auth) -> Self {
        match a {
            Auth::Anonymous => Self::Anonymous,
            Auth::Local { path } => Self::Local(path.clone()),
            Auth::Krb5 { spn } => Self::Krb5(spn.clone()),
            Auth::Tls { name } => Self::Tls(name.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct CanonicalReferral {
    path: Path,
    ttl: Option<u16>,
    addrs: Vec<(SocketAddr, CanonicalAuth)>,
}

impl From<&Referral> for CanonicalReferral {
    fn from(r: &Referral) -> Self {
        Self {
            path: r.path.clone(),
            ttl: r.ttl,
            addrs: r
                .addrs
                .iter()
                .map(|(a, auth)| (*a, CanonicalAuth::from(auth)))
                .collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalFromWrite {
    Published,
    Unpublished,
    Referral(CanonicalReferral),
    Denied,
    Error(ArcStr),
}

impl From<&FromWrite> for CanonicalFromWrite {
    fn from(f: &FromWrite) -> Self {
        match f {
            FromWrite::Published => Self::Published,
            FromWrite::Unpublished => Self::Unpublished,
            FromWrite::Referral(r) => Self::Referral(CanonicalReferral::from(r)),
            FromWrite::Denied => Self::Denied,
            FromWrite::Error(s) => Self::Error(s.clone()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalUnavailable {
    Pending,
    Failed(u64),
}

impl From<Unavailable> for CanonicalUnavailable {
    fn from(u: Unavailable) -> Self {
        match u {
            Unavailable::Pending => Self::Pending,
            Unavailable::Failed(e) => Self::Failed(e as u64),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalConnState {
    Idle,
    Opening(usize),
    Republishing { con: usize, op: usize, ttl: u64, n_prefix: usize, sent_clear: bool },
    Ready(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalReqSlot {
    Send(usize, usize),
    Clear(usize),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalQueuedOp {
    op: usize,
    is_wave: bool,
    report_referred: bool,
    record_outcomes: bool,
    batch: Vec<(u64, ToWrite)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalInFlightOp {
    Batch(CanonicalQueuedOp),
    Heartbeat { op: usize },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalRefEntry {
    target: MemberSet,
    exp: Option<Duration>,
    stale: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalMemberReferrals {
    children: BTreeMap<Path, CanonicalRefEntry>,
    parent: Option<CanonicalRefEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalRefusedRetry {
    Wait { heartbeats: u8, backoff: u8 },
    Sample { op: Option<usize>, backoff: u8 },
    All { op: Option<usize>, rest: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CanonicalPendingCleanup {
    None,
    Deferred(Duration),
    Since(Duration),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalMemberCon {
    auth: CanonicalAuth,
    mount: Option<Path>,
    published_groups: Vec<usize>,
    /// Preserves exact `IndexMap` order because republish iterates in insertion order.
    holding: Vec<(PubKey, u64, ToWrite)>,
    state: CanonicalConnState,
    pending_clear: bool,
    pending_unpublish: BTreeMap<PubKey, ToWrite>,
    degraded: bool,
    active: bool,
    hb_interval: Duration,
    linger_interval: Duration,
    heartbeat_rem: Duration,
    disconnect_rem: Option<Duration>,
    retry_attempts: u8,
    retry_rem: Option<Duration>,
    lagged: bool,
    queued: Vec<CanonicalQueuedOp>,
    in_flight_op: Option<CanonicalInFlightOp>,
    unavailable: Option<CanonicalUnavailable>,
    reconnecting: bool,
    /// Preserves exact `IndexMap` order because a retry picks refused paths by position.
    refused: Vec<(PubKey, u64)>,
    refused_retry: CanonicalRefusedRetry,
    referred: CanonicalMemberReferrals,
    in_flight: usize,
    sent_keys: SentKeys,
    repub_sent_keys: SentKeys,
    repub_unpub_keys: Vec<PubKey>,
    pending_cleanup: CanonicalPendingCleanup,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalTargetGroup {
    id: usize,
    target: Target,
    /// Preserves exact `IndexMap` order because republish iterates in insertion order.
    published: Vec<(PubKey, u64, ToWrite)>,
    retry_rem: Option<Duration>,
    retry_backoff: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalReclaimState {
    from_group: usize,
    prefix: Path,
    served: bool,
    replied_members: Vec<SocketAddr>,
    accepted_by: Vec<SocketAddr>,
    referred_to: Vec<CanonicalReferral>,
    changed_prefixes: Vec<Path>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalPendingReclaimProbe {
    from_group: usize,
    sample_key: PubKey,
    prefix: Path,
    probe_target: Target,
    trigger: Option<SocketAddr>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalWaveItem {
    req: Option<CanonicalReqSlot>,
    seq: u64,
    msg: ToWrite,
    key: Option<PubKey>,
    hop_gen: u64,
    settled_for_caller: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CanonicalWireState {
    Published { seq: u64, op: u64 },
    Rejected { op: u64 },
    Unpublished,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalKeyFlight {
    active_waves: usize,
    last_counted_op: u64,
    wire: Vec<(SocketAddr, CanonicalWireState)>,
    accepted: Vec<(SocketAddr, u64)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalWave {
    target: Target,
    hops: usize,
    wire_op: u64,
    excluded: Vec<SocketAddr>,
    items: Vec<CanonicalWaveItem>,
    pending_members: Vec<SocketAddr>,
    reclaim: Option<CanonicalReclaimState>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalCore {
    router: BTreeMap<Path, (Option<Duration>, CanonicalReferral)>,
    default_ref: CanonicalReferral,
    default_set: MemberSet,
    known_auth: BTreeMap<SocketAddr, CanonicalAuth>,
    retry_jitter: RetryJitter,
    max_queue: usize,
    default_group: usize,
    stranded_group: usize,
    groups: Vec<CanonicalTargetGroup>,
    desired: BTreeMap<PubKey, (usize, u64)>,
    migrating: BTreeMap<PubKey, Vec<SocketAddr>>,
    in_flight_keys: BTreeMap<PubKey, CanonicalKeyFlight>,
    members: BTreeMap<SocketAddr, CanonicalMemberCon>,
    con_to_member: BTreeMap<usize, SocketAddr>,
    last_reported: BTreeMap<Path, u64>,
    referred_by: BTreeMap<SocketAddr, Vec<Path>>,
    last_referrals: BTreeMap<SocketAddr, (Option<Path>, CanonicalMemberReferrals)>,
    referral_hops: BTreeMap<PubKey, u16>,
    send_reqs: BTreeMap<
        usize,
        (
            Vec<(usize, CanonicalFromWrite)>,
            usize,
            Option<String>,
            Vec<(usize, PubKey, u64)>,
            bool,
        ),
    >,
    split_slots: BTreeMap<(usize, usize), (usize, bool)>,
    clear_reqs: BTreeMap<usize, (usize, Option<String>)>,
    waves: BTreeMap<usize, CanonicalWave>,
    pending_reclaim_probes: Vec<CanonicalPendingReclaimProbe>,
    member_ops: BTreeMap<usize, (SocketAddr, bool)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalPubState {
    priority: u8,
    act: bool,
    next_tick: RelTime,
    values: BTreeSet<Path>,
    defaults: BTreeSet<Path>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalServer {
    addr: SocketAddr,
    up: bool,
    link_cut: bool,
    parent: Option<CanonicalReferral>,
    children: BTreeMap<Path, CanonicalReferral>,
    writer_ttl: Duration,
    denied_publish: BTreeSet<Path>,
    denied_default: BTreeSet<Path>,
    config_gen: usize,
    publishers: BTreeMap<SocketAddr, CanonicalPubState>,
    flags: BTreeMap<Path, u32>,
    default_flags: BTreeMap<Path, u32>,
    flags_by_writer: BTreeMap<Path, BTreeMap<SocketAddr, u32>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalToServerMsg {
    Batch {
        op: usize,
        batch: Vec<(u64, ToWrite)>,
    },
    RepublishSent {
        op: usize,
        prefix: Vec<ToWrite>,
        entries: Vec<(PubKey, u64, ToWrite)>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CanonicalToClientMsg {
    Connected {
        ttl: u64,
        ttl_expired: bool,
        mount: Option<Path>,
    },
    Replies {
        op: usize,
        sent: Vec<(u64, ToWrite)>,
        replies: Vec<CanonicalFromWrite>,
        server_gen: usize,
    },
    RepublishReplies {
        op: usize,
        prefix: Vec<ToWrite>,
        prefix_replies: Vec<CanonicalFromWrite>,
        sent_keys: Vec<PubKey>,
        replies: Vec<(PubKey, u64, CanonicalFromWrite)>,
        accepted: bool,
        complete: bool,
        server_gen: usize,
    },
    Lost {
        reason: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalConn {
    con: usize,
    writer: usize,
    server: SocketAddr,
    phase: ConnPhase,
    to_server: Vec<CanonicalToServerMsg>,
    to_client: Vec<CanonicalToClientMsg>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalPendingSend {
    min_seq: u64,
    publishes: Vec<PubKey>,
    all_publish_valid: bool,
    accepted_by: BTreeMap<PubKey, BTreeSet<SocketAddr>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CanonicalWriter {
    core: CanonicalCore,
    write_addr: SocketAddr,
    default_addrs: Vec<SocketAddr>,
    default_path: Path,
    values: BTreeMap<Path, Option<u32>>,
    defaults: BTreeMap<Path, Option<u32>>,
    reported: BTreeMap<Path, u64>,
    pending_sends: BTreeMap<usize, CanonicalPendingSend>,
    pending_clears: BTreeSet<usize>,
    server_referrals: BTreeMap<
        SocketAddr,
        BTreeMap<(Path, bool), (Vec<SocketAddr>, Option<Duration>, usize)>,
    >,
    ever_referred: BTreeMap<(Path, bool), BTreeSet<SocketAddr>>,
    may_have_published: BTreeMap<SocketAddr, BTreeMap<PubKey, Option<Duration>>>,
    cut_off_holders: BTreeMap<PubKey, BTreeSet<SocketAddr>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct CanonicalWorld {
    servers: BTreeMap<SocketAddr, CanonicalServer>,
    writers: Vec<CanonicalWriter>,
    conns: Vec<CanonicalConn>,
    answered_violations: Vec<String>,
}

fn rank_u64_map(vals: &BTreeSet<u64>) -> HashMap<u64, u64> {
    let mut map = HashMap::with_capacity(vals.len());
    for (i, &v) in vals.iter().enumerate() {
        map.insert(v, (i + 1) as u64);
    }
    map
}

fn norm_seq(map: &HashMap<u64, u64>, v: u64) -> u64 {
    if v == 0 { 0 } else { map[&v] }
}

fn norm_u64(map: &HashMap<u64, u64>, v: u64) -> u64 {
    if v == 0 { 0 } else { map[&v] }
}

fn canonical_error(err: &Option<Error>) -> Option<String> {
    err.as_ref().map(|e| e.to_string())
}

impl SimWorld {
    pub(super) fn canonical(&self) -> CanonicalWorld {
        let SimWorld {
            now,
            servers,
            writers,
            conns,
            answered_violations,
            output_trace: _,
            record_trace: _,
        } = self;
        let now = *now;

        // 1. Canonical ConId ranks ordered by (writer, server, creation_order).
        let mut con_order: Vec<(usize, SocketAddr, ConId)> =
            conns.iter().map(|(&cid, c)| (c.writer, c.server, cid)).collect();
        con_order.sort_unstable();
        let mut con_ranks: HashMap<ConId, usize> =
            HashMap::with_capacity(con_order.len());
        for (_, _, cid) in &con_order {
            let next = con_ranks.len();
            con_ranks.entry(*cid).or_insert(next);
        }
        for (w_idx, w) in writers.iter().enumerate() {
            for (&addr, m) in w.core.members.iter() {
                if let Some(cid) = m.state.active_con() {
                    let next = con_ranks.len();
                    con_ranks.entry(cid).or_insert(next);
                }
                let _ = (w_idx, addr);
            }
            let mut extra_cids: Vec<(SocketAddr, ConId)> =
                w.core.con_to_member.iter().map(|(&cid, &a)| (a, cid)).collect();
            extra_cids.sort_unstable();
            for (_, cid) in extra_cids {
                let next = con_ranks.len();
                con_ranks.entry(cid).or_insert(next);
            }
        }

        // 2. Per-server config_gen rank tables preserving `<` and `==`.
        let mut srv_gen_sets: BTreeMap<SocketAddr, BTreeSet<u64>> = BTreeMap::new();
        for (&addr, s) in servers.iter() {
            srv_gen_sets.entry(addr).or_default().insert(s.config_gen);
        }
        for w in writers.iter() {
            for (&addr, refs) in w.server_referrals.iter() {
                let set = srv_gen_sets.entry(addr).or_default();
                for &(_, _, sgen) in refs.values() {
                    set.insert(sgen);
                }
            }
        }
        for c in conns.values() {
            let set = srv_gen_sets.entry(c.server).or_default();
            for msg in c.to_client.iter() {
                match msg {
                    ToClientMsg::Replies { server_gen, .. }
                    | ToClientMsg::RepublishReplies { server_gen, .. } => {
                        set.insert(*server_gen);
                    }
                    ToClientMsg::Connected { .. } | ToClientMsg::Lost { .. } => (),
                }
            }
        }
        let srv_gen_ranks: BTreeMap<SocketAddr, HashMap<u64, usize>> = srv_gen_sets
            .into_iter()
            .map(|(addr, set)| {
                let map = set.into_iter().enumerate().map(|(i, g)| (g, i)).collect();
                (addr, map)
            })
            .collect();

        // 3. Per-writer normalization (GroupId, ReqId, WaveId, seq, hop_gen, wire_op).
        let mut writer_wave_ranks: Vec<HashMap<WaveId, usize>> =
            Vec::with_capacity(writers.len());
        let mut writer_seq_ranks: Vec<HashMap<u64, u64>> =
            Vec::with_capacity(writers.len());
        let mut canon_writers = Vec::with_capacity(writers.len());

        for (w_idx, w) in writers.iter().enumerate() {
            let SimWriter {
                core,
                write_addr,
                default_addrs,
                default_path,
                values,
                defaults,
                reported,
                pending_sends,
                pending_clears,
                answered_reqs: _,
                server_referrals,
                ever_referred,
                may_have_published,
                cut_off_holders,
            } = w;

            let Core {
                router,
                default_ref,
                default_set,
                known_auth,
                retry_jitter,
                max_queue,
                next_seq: _,
                next_hop_gen: _,
                next_wire_op: _,
                default_group,
                stranded_group,
                groups,
                target_to_group,
                desired,
                migrating,
                in_flight_keys,
                in_flight_wire_pubs: _,
                members,
                con_to_member,
                last_reported,
                referred_by,
                last_referrals,
                referral_hops,
                send_reqs,
                split_slots,
                clear_reqs,
                waves,
                pending_reclaim_probes,
                member_ops,
            } = core;

            // 3a. GroupId ranks: target_to_group in Target order.
            let mut group_ranks: HashMap<GroupId, usize> =
                HashMap::with_capacity(groups.len());
            for (_t, &gid) in target_to_group.iter() {
                let r = group_ranks.len();
                group_ranks.insert(gid, r);
            }
            for &gid in [*default_group, *stranded_group].iter() {
                let next = group_ranks.len();
                group_ranks.entry(gid).or_insert(next);
            }

            // 3b. Collect seq, hop_gen, wire_op, and ReqId sets.
            let mut seq_set: BTreeSet<u64> = BTreeSet::new();
            let mut hop_set: BTreeSet<u64> = BTreeSet::new();
            let mut op_set: BTreeSet<u64> = BTreeSet::new();
            let mut req_set: BTreeSet<ReqId> = BTreeSet::new();

            let mut add_seq = |s: u64| {
                if s > 0 {
                    seq_set.insert(s);
                }
            };
            let mut add_hop = |h: u64| {
                if h > 0 {
                    hop_set.insert(h);
                }
            };
            let mut add_op = |o: u64| {
                if o > 0 {
                    op_set.insert(o);
                }
            };

            for g in groups.values() {
                for &(seq, _) in g.published.values() {
                    add_seq(seq);
                }
            }
            for meta in desired.values() {
                add_hop(meta.hop_gen);
            }
            for kf in in_flight_keys.values() {
                add_op(kf.last_counted_op);
                for &(_, ws) in kf.wire.iter() {
                    match ws {
                        WireState::Published { seq, op } => {
                            add_seq(seq);
                            add_op(op);
                        }
                        WireState::Rejected { op } => add_op(op),
                        WireState::Unpublished => (),
                    }
                }
                for &(_, seq) in kf.accepted.iter() {
                    add_seq(seq);
                }
            }
            for m in members.values() {
                for &(seq, _) in m.holding.values() {
                    add_seq(seq);
                }
                for q in m.queued.iter() {
                    for &(seq, _) in q.batch.iter() {
                        add_seq(seq);
                    }
                }
                if let Some(InFlightOp::Batch(q)) = &m.in_flight_op {
                    for &(seq, _) in q.batch.iter() {
                        add_seq(seq);
                    }
                }
            }
            for (&r, cr) in send_reqs.iter() {
                req_set.insert(r);
                for &(_, seq) in cr.failed_pubs.values().flatten() {
                    add_seq(seq);
                }
            }
            for &(r, _) in split_slots.keys() {
                req_set.insert(r);
            }
            for (&r, _) in clear_reqs.iter() {
                req_set.insert(r);
            }
            for (&r, ps) in pending_sends.iter() {
                req_set.insert(r);
                add_seq(ps.min_seq);
            }
            for &r in pending_clears.iter() {
                req_set.insert(r);
            }
            for wv in waves.values() {
                add_op(wv.wire_op);
                for it in wv.items.iter() {
                    match it.req {
                        Some(ReqSlot::Send(r, _)) | Some(ReqSlot::Clear(r)) => {
                            req_set.insert(r);
                        }
                        None => (),
                    }
                    add_seq(it.seq);
                    add_hop(it.hop_gen);
                }
            }
            for &(_, _, cid) in con_order.iter().filter(|(wi, _, _)| *wi == w_idx) {
                let c = &conns[&cid];
                for m in c.to_server.iter() {
                    match m {
                        ToServerMsg::Batch { batch, .. } => {
                            for &(seq, _) in batch.iter() {
                                add_seq(seq);
                            }
                        }
                        ToServerMsg::RepublishSent { entries, .. } => {
                            for &(_, seq, _) in entries.iter() {
                                add_seq(seq);
                            }
                        }
                    }
                }
                for m in c.to_client.iter() {
                    match m {
                        ToClientMsg::Replies { sent, .. } => {
                            for &(seq, _) in sent.iter() {
                                add_seq(seq);
                            }
                        }
                        ToClientMsg::RepublishReplies { replies, .. } => {
                            for &(_, seq, _) in replies.iter() {
                                add_seq(seq);
                            }
                        }
                        ToClientMsg::Connected { .. } | ToClientMsg::Lost { .. } => (),
                    }
                }
            }

            let seq_ranks = rank_u64_map(&seq_set);
            let hop_ranks = rank_u64_map(&hop_set);
            let op_ranks = rank_u64_map(&op_set);
            let req_ranks: HashMap<ReqId, usize> =
                req_set.into_iter().enumerate().map(|(i, r)| (r, i)).collect();

            // 3c. WaveId ranks by canonical structural traversal order.
            let mut wave_ranks: HashMap<WaveId, usize> = HashMap::new();
            let mut reg_wave = |wid: WaveId| {
                let next = wave_ranks.len();
                wave_ranks.entry(wid).or_insert(next);
            };
            for m in members.values() {
                if let ConnState::Republishing { op, .. } = m.state {
                    reg_wave(op);
                }
                match &m.in_flight_op {
                    Some(InFlightOp::Batch(q)) => reg_wave(q.op),
                    Some(InFlightOp::Heartbeat { op }) => reg_wave(*op),
                    None => (),
                }
                for q in m.queued.iter() {
                    reg_wave(q.op);
                }
            }
            for &(_, _, cid) in con_order.iter().filter(|(wi, _, _)| *wi == w_idx) {
                let c = &conns[&cid];
                for m in c.to_server.iter() {
                    match m {
                        ToServerMsg::Batch { op, .. }
                        | ToServerMsg::RepublishSent { op, .. } => reg_wave(*op),
                    }
                }
                for m in c.to_client.iter() {
                    match m {
                        ToClientMsg::Replies { op, .. }
                        | ToClientMsg::RepublishReplies { op, .. } => reg_wave(*op),
                        ToClientMsg::Connected { .. } | ToClientMsg::Lost { .. } => (),
                    }
                }
            }
            let mut extra_waves: Vec<(Target, usize, u64, WaveId)> = waves
                .iter()
                .filter(|(wid, _)| !wave_ranks.contains_key(wid))
                .map(|(&wid, wv)| {
                    (wv.target.clone(), wv.hops, norm_u64(&op_ranks, wv.wire_op), wid)
                })
                .collect();
            extra_waves.sort_unstable();
            for (_, _, _, wid) in extra_waves {
                let next = wave_ranks.len();
                wave_ranks.entry(wid).or_insert(next);
            }
            let mut extra_mops: Vec<(SocketAddr, bool, WaveId)> = member_ops
                .iter()
                .filter(|(wid, _)| !wave_ranks.contains_key(wid))
                .map(|(&wid, &(a, iw))| (a, iw, wid))
                .collect();
            extra_mops.sort_unstable();
            for (_, _, wid) in extra_mops {
                let next = wave_ranks.len();
                wave_ranks.entry(wid).or_insert(next);
            }

            // Assign ranks for any dangling GroupIds in waves or pending_reclaim_probes
            // in deterministic canonical order (wave rank order, then FIFO pending order).
            let mut waves_by_rank: Vec<(usize, &Wave)> =
                waves.iter().map(|(wid, wv)| (wave_ranks[wid], wv)).collect();
            waves_by_rank.sort_unstable_by_key(|(r, _)| *r);
            for (_, wv) in &waves_by_rank {
                if let Some(rc) = &wv.reclaim {
                    let next = group_ranks.len();
                    group_ranks.entry(rc.from_group).or_insert(next);
                }
            }
            for p in pending_reclaim_probes.iter() {
                let next = group_ranks.len();
                group_ranks.entry(p.from_group).or_insert(next);
            }

            // 3d. Build canonical Core fields.
            let canon_router: BTreeMap<Path, (Option<Duration>, CanonicalReferral)> =
                router
                    .entries()
                    .iter()
                    .map(|(p, (exp, r))| {
                        (
                            p.clone(),
                            (
                                exp.map(|t| deadline_rem(now, t)),
                                CanonicalReferral::from(&**r),
                            ),
                        )
                    })
                    .collect();

            let canon_groups: Vec<CanonicalTargetGroup> = target_to_group
                .values()
                .map(|gid| {
                    let TargetGroup {
                        id,
                        target,
                        published,
                        path_lcp: _,
                        retry_at,
                        retry_backoff,
                    } = &groups[gid];
                    let pub_vec = published
                        .iter()
                        .map(|(k, (seq, msg))| {
                            (k.clone(), norm_seq(&seq_ranks, *seq), msg.clone())
                        })
                        .collect();
                    CanonicalTargetGroup {
                        id: group_ranks[id],
                        target: target.clone(),
                        published: pub_vec,
                        retry_rem: retry_at.map(|t| deadline_rem(now, t)),
                        retry_backoff: *retry_backoff,
                    }
                })
                .collect();

            let canon_desired: BTreeMap<PubKey, (usize, u64)> = desired
                .iter()
                .map(|(k, DesiredMeta { group, hop_gen })| {
                    (k.clone(), (group_ranks[group], norm_u64(&hop_ranks, *hop_gen)))
                })
                .collect();

            let canon_migrating: BTreeMap<PubKey, Vec<SocketAddr>> = migrating
                .iter()
                .map(|(k, v)| {
                    let mut addrs: Vec<SocketAddr> = v.iter().copied().collect();
                    addrs.sort_unstable();
                    (k.clone(), addrs)
                })
                .collect();

            let canon_in_flight_keys: BTreeMap<PubKey, CanonicalKeyFlight> =
                in_flight_keys
                    .iter()
                    .map(
                        |(
                            k,
                            KeyFlight {
                                active_waves,
                                last_counted_op,
                                wire,
                                accepted,
                                waves: _,
                            },
                        )| {
                            let mut w_vec: Vec<(SocketAddr, CanonicalWireState)> = wire
                                .iter()
                                .map(|&(a, ws)| {
                                    let cws = match ws {
                                        WireState::Published { seq, op } => {
                                            CanonicalWireState::Published {
                                                seq: norm_seq(&seq_ranks, seq),
                                                op: norm_u64(&op_ranks, op),
                                            }
                                        }
                                        WireState::Rejected { op } => {
                                            CanonicalWireState::Rejected {
                                                op: norm_u64(&op_ranks, op),
                                            }
                                        }
                                        WireState::Unpublished => {
                                            CanonicalWireState::Unpublished
                                        }
                                    };
                                    (a, cws)
                                })
                                .collect();
                            w_vec.sort_unstable_by_key(|(a, _)| *a);
                            let mut acc_vec: Vec<(SocketAddr, u64)> = accepted
                                .iter()
                                .map(|&(a, seq)| (a, norm_seq(&seq_ranks, seq)))
                                .collect();
                            acc_vec.sort_unstable_by_key(|(a, _)| *a);
                            (
                                k.clone(),
                                CanonicalKeyFlight {
                                    active_waves: *active_waves,
                                    last_counted_op: norm_u64(
                                        &op_ranks,
                                        *last_counted_op,
                                    ),
                                    wire: w_vec,
                                    accepted: acc_vec,
                                },
                            )
                        },
                    )
                    .collect();

            let norm_queued = |q: &QueuedOp| {
                let QueuedOp { op, is_wave, report_referred, record_outcomes, batch } = q;
                CanonicalQueuedOp {
                    op: wave_ranks[op],
                    is_wave: *is_wave,
                    report_referred: *report_referred,
                    record_outcomes: *record_outcomes,
                    batch: batch
                        .iter()
                        .map(|(s, m)| (norm_seq(&seq_ranks, *s), m.clone()))
                        .collect(),
                }
            };

            let canon_members: BTreeMap<SocketAddr, CanonicalMemberCon> = members
                .iter()
                .map(|(&addr, mc)| {
                    let MemberCon {
                        auth,
                        mount,
                        groups,
                        holding,
                        state,
                        pending_clear,
                        pending_unpublish,
                        degraded,
                        active,
                        hb_interval,
                        linger_interval,
                        heartbeat_at,
                        disconnect_at,
                        retry_attempts,
                        retry_at,
                        lagged,
                        queued,
                        in_flight_op,
                        unavailable,
                        reconnecting,
                        refused,
                        refused_retry,
                        referred,
                        in_flight,
                        sent_keys,
                        repub_sent_keys,
                        repub_unpub_keys,
                        pending_cleanup,
                    } = mc;
                    let published_groups: Vec<usize> =
                        groups.iter().map(|gid| group_ranks[gid]).collect();
                    let holding: Vec<(PubKey, u64, ToWrite)> = holding
                        .iter()
                        .map(|(k, (s, m))| {
                            (k.clone(), norm_seq(&seq_ranks, *s), m.clone())
                        })
                        .collect();
                    let canon_state = match *state {
                        ConnState::Idle => CanonicalConnState::Idle,
                        ConnState::Opening(c) => {
                            CanonicalConnState::Opening(con_ranks[&c])
                        }
                        ConnState::Republishing {
                            con,
                            op,
                            ttl,
                            n_prefix,
                            sent_clear,
                        } => CanonicalConnState::Republishing {
                            con: con_ranks[&con],
                            op: wave_ranks[&op],
                            ttl,
                            n_prefix,
                            sent_clear,
                        },
                        ConnState::Ready(c) => CanonicalConnState::Ready(con_ranks[&c]),
                    };
                    let MemberReferrals { children, parent } = referred;
                    let norm_ref_entry = |e: &RefEntry| CanonicalRefEntry {
                        target: e.target.clone(),
                        exp: e.exp.map(|t| deadline_rem(now, t)),
                        stale: e.stale,
                    };
                    let canon_referred = CanonicalMemberReferrals {
                        children: children
                            .iter()
                            .map(|(p, e)| (p.clone(), norm_ref_entry(e)))
                            .collect(),
                        parent: parent.as_ref().map(norm_ref_entry),
                    };
                    (
                        addr,
                        CanonicalMemberCon {
                            auth: CanonicalAuth::from(auth),
                            mount: mount.clone(),
                            published_groups,
                            holding,
                            state: canon_state,
                            pending_clear: *pending_clear,
                            pending_unpublish: pending_unpublish.clone(),
                            degraded: *degraded,
                            active: *active,
                            hb_interval: *hb_interval,
                            linger_interval: *linger_interval,
                            heartbeat_rem: deadline_rem(now, *heartbeat_at),
                            disconnect_rem: disconnect_at.map(|t| deadline_rem(now, t)),
                            retry_attempts: *retry_attempts,
                            retry_rem: retry_at.map(|t| deadline_rem(now, t)),
                            lagged: *lagged,
                            queued: queued.iter().map(&norm_queued).collect(),
                            in_flight_op: in_flight_op.as_ref().map(|op| match op {
                                InFlightOp::Batch(q) => {
                                    CanonicalInFlightOp::Batch(norm_queued(q))
                                }
                                InFlightOp::Heartbeat { op } => {
                                    CanonicalInFlightOp::Heartbeat { op: wave_ranks[op] }
                                }
                            }),
                            unavailable: unavailable.map(CanonicalUnavailable::from),
                            reconnecting: *reconnecting,
                            refused: refused
                                .iter()
                                .map(|(k, &e)| (k.clone(), e as u64))
                                .collect(),
                            refused_retry: match *refused_retry {
                                RefusedRetry::Wait { heartbeats, backoff } => {
                                    CanonicalRefusedRetry::Wait { heartbeats, backoff }
                                }
                                RefusedRetry::Sample { op, backoff } => {
                                    let op = wave_ranks.get(&op).copied();
                                    CanonicalRefusedRetry::Sample { op, backoff }
                                }
                                RefusedRetry::All { op, rest } => {
                                    let op = wave_ranks.get(&op).copied();
                                    CanonicalRefusedRetry::All { op, rest }
                                }
                            },
                            referred: canon_referred,
                            in_flight: *in_flight,
                            sent_keys: sent_keys.clone(),
                            repub_sent_keys: repub_sent_keys.clone(),
                            repub_unpub_keys: repub_unpub_keys.clone(),
                            pending_cleanup: match pending_cleanup {
                                PendingCleanup::None => CanonicalPendingCleanup::None,
                                PendingCleanup::Deferred(t) => {
                                    CanonicalPendingCleanup::Deferred(cleanup_age(
                                        now, *t,
                                    ))
                                }
                                PendingCleanup::Since(t) => {
                                    CanonicalPendingCleanup::Since(cleanup_age(now, *t))
                                }
                            },
                        },
                    )
                })
                .collect();

            let canon_con_to_member: BTreeMap<usize, SocketAddr> =
                con_to_member.iter().map(|(cid, &a)| (con_ranks[cid], a)).collect();

            let canon_send_reqs = send_reqs
                .iter()
                .map(
                    |(
                        rid,
                        ClientReq {
                            finished,
                            remaining,
                            first_err,
                            failed_pubs,
                            has_non_pub_err,
                        },
                    )| {
                        let mut fin: Vec<(usize, CanonicalFromWrite)> = finished
                            .iter()
                            .map(|(i, fw)| (*i, CanonicalFromWrite::from(fw)))
                            .collect();
                        fin.sort_unstable_by_key(|(i, _)| *i);
                        let mut fp: Vec<(usize, PubKey, u64)> = failed_pubs
                            .iter()
                            .flat_map(|(k, failed)| {
                                failed.iter().map(|(i, s)| {
                                    (*i, k.clone(), norm_seq(&seq_ranks, *s))
                                })
                            })
                            .collect();
                        fp.sort_unstable();
                        (
                            req_ranks[rid],
                            (
                                fin,
                                *remaining,
                                canonical_error(first_err),
                                fp,
                                *has_non_pub_err,
                            ),
                        )
                    },
                )
                .collect();

            let canon_split_slots = split_slots
                .iter()
                .map(|(&(rid, idx), &v)| ((req_ranks[&rid], idx), v))
                .collect();

            let canon_clear_reqs = clear_reqs
                .iter()
                .map(|(rid, ClearReq { remaining, first_err })| {
                    (req_ranks[rid], (*remaining, canonical_error(first_err)))
                })
                .collect();

            let canon_waves: BTreeMap<usize, CanonicalWave> = waves_by_rank
                .into_iter()
                .map(|(wr, wv)| {
                    let Wave {
                        target,
                        hops,
                        wire_op,
                        excluded,
                        items,
                        pending_members,
                        reclaim,
                    } = wv;
                    let canon_items = items
                        .iter()
                        .map(|it| {
                            let WaveItem {
                                req,
                                seq,
                                msg,
                                key,
                                hop_gen,
                                settled_for_caller,
                            } = it;
                            CanonicalWaveItem {
                                req: req.map(|s| match s {
                                    ReqSlot::Send(r, i) => {
                                        CanonicalReqSlot::Send(req_ranks[&r], i)
                                    }
                                    ReqSlot::Clear(r) => {
                                        CanonicalReqSlot::Clear(req_ranks[&r])
                                    }
                                }),
                                seq: norm_seq(&seq_ranks, *seq),
                                msg: msg.clone(),
                                key: key.clone(),
                                hop_gen: norm_u64(&hop_ranks, *hop_gen),
                                settled_for_caller: *settled_for_caller,
                            }
                        })
                        .collect();
                    let canon_reclaim = reclaim.as_ref().map(|rc| {
                        let ReclaimState {
                            from_group,
                            prefix,
                            served,
                            replied_members,
                            accepted_by,
                            referred_to,
                            changed_prefixes,
                        } = rc;
                        CanonicalReclaimState {
                            from_group: group_ranks[from_group],
                            prefix: prefix.clone(),
                            served: *served,
                            replied_members: replied_members.iter().copied().collect(),
                            accepted_by: accepted_by.iter().copied().collect(),
                            referred_to: referred_to
                                .iter()
                                .map(|r| CanonicalReferral::from(&**r))
                                .collect(),
                            changed_prefixes: changed_prefixes.iter().cloned().collect(),
                        }
                    });
                    (
                        wr,
                        CanonicalWave {
                            target: target.clone(),
                            hops: *hops,
                            wire_op: norm_u64(&op_ranks, *wire_op),
                            excluded: excluded.iter().copied().collect(),
                            items: canon_items,
                            pending_members: pending_members.iter().copied().collect(),
                            reclaim: canon_reclaim,
                        },
                    )
                })
                .collect();

            let canon_pending_reclaim_probes = pending_reclaim_probes
                .iter()
                .map(|p| {
                    let PendingReclaimProbe {
                        from_group,
                        sample_key,
                        prefix,
                        probe_target,
                        trigger,
                    } = p;
                    CanonicalPendingReclaimProbe {
                        from_group: group_ranks[from_group],
                        sample_key: sample_key.clone(),
                        prefix: prefix.clone(),
                        probe_target: probe_target.clone(),
                        trigger: *trigger,
                    }
                })
                .collect();

            let canon_core = CanonicalCore {
                router: canon_router,
                default_ref: CanonicalReferral::from(&**default_ref),
                default_set: default_set.clone(),
                known_auth: known_auth
                    .iter()
                    .map(|(&a, auth)| (a, CanonicalAuth::from(auth)))
                    .collect(),
                retry_jitter: retry_jitter.clone(),
                max_queue: *max_queue,
                default_group: group_ranks[default_group],
                stranded_group: group_ranks[stranded_group],
                groups: canon_groups,
                desired: canon_desired,
                migrating: canon_migrating,
                in_flight_keys: canon_in_flight_keys,
                members: canon_members,
                con_to_member: canon_con_to_member,
                last_reported: last_reported
                    .iter()
                    .map(|(p, e)| (p.clone(), e.0.bits()))
                    .collect(),
                referred_by: referred_by
                    .iter()
                    .map(|(&a, ps)| (a, ps.iter().cloned().collect()))
                    .collect(),
                last_referrals: last_referrals
                    .iter()
                    .map(|(&a, (m, r))| {
                        let MemberReferrals { children, parent } = r;
                        let norm = |e: &RefEntry| CanonicalRefEntry {
                            target: e.target.clone(),
                            exp: e.exp.map(|t| deadline_rem(now, t)),
                            stale: e.stale,
                        };
                        (
                            a,
                            (
                                m.clone(),
                                CanonicalMemberReferrals {
                                    children: children
                                        .iter()
                                        .map(|(p, e)| (p.clone(), norm(e)))
                                        .collect(),
                                    parent: parent.as_ref().map(norm),
                                },
                            ),
                        )
                    })
                    .collect(),
                referral_hops: referral_hops
                    .iter()
                    .map(|(k, &h)| (k.clone(), h))
                    .collect(),
                send_reqs: canon_send_reqs,
                split_slots: canon_split_slots,
                clear_reqs: canon_clear_reqs,
                waves: canon_waves,
                pending_reclaim_probes: canon_pending_reclaim_probes,
                member_ops: member_ops
                    .iter()
                    .map(|(wid, &v)| (wave_ranks[wid], v))
                    .collect(),
            };

            let canon_pending_sends = pending_sends
                .iter()
                .map(|(rid, ps)| {
                    let PendingSend {
                        min_seq,
                        publishes,
                        all_publish_valid,
                        accepted_by,
                    } = ps;
                    (
                        req_ranks[rid],
                        CanonicalPendingSend {
                            min_seq: norm_seq(&seq_ranks, *min_seq),
                            publishes: publishes.clone(),
                            all_publish_valid: *all_publish_valid,
                            accepted_by: accepted_by.clone(),
                        },
                    )
                })
                .collect();

            let canon_server_referrals = server_referrals
                .iter()
                .map(|(&srv, map)| {
                    let gen_map = &srv_gen_ranks[&srv];
                    let inner = map
                        .iter()
                        .map(|(scope, (targets, exp, sgen))| {
                            (
                                scope.clone(),
                                (
                                    targets.clone(),
                                    exp.map(|t| deadline_rem(now, t)),
                                    gen_map[sgen],
                                ),
                            )
                        })
                        .collect();
                    (srv, inner)
                })
                .collect();

            let canon_may_have = may_have_published
                .iter()
                .map(|(&srv, map)| {
                    let inner = map
                        .iter()
                        .map(|(k, unpub_at)| {
                            (k.clone(), unpub_at.map(|t| cleanup_age(now, t)))
                        })
                        .collect();
                    (srv, inner)
                })
                .collect();

            canon_writers.push(CanonicalWriter {
                core: canon_core,
                write_addr: *write_addr,
                default_addrs: default_addrs.clone(),
                default_path: default_path.clone(),
                values: values.clone(),
                defaults: defaults.clone(),
                reported: reported.iter().map(|(p, e)| (p.clone(), e.0.bits())).collect(),
                pending_sends: canon_pending_sends,
                pending_clears: pending_clears.iter().map(|r| req_ranks[r]).collect(),
                server_referrals: canon_server_referrals,
                ever_referred: ever_referred.clone(),
                may_have_published: canon_may_have,
                cut_off_holders: cut_off_holders.clone(),
            });
            writer_wave_ranks.push(wave_ranks);
            writer_seq_ranks.push(seq_ranks);
        }

        // 4. Canonical servers.
        let canon_servers: BTreeMap<SocketAddr, CanonicalServer> = servers
            .iter()
            .map(|(&addr, s)| {
                let SimServer {
                    addr: s_addr,
                    up,
                    link_cut,
                    parent,
                    children,
                    writer_ttl,
                    denied_publish,
                    denied_default,
                    config_gen,
                    publishers,
                    flags,
                    default_flags,
                    flags_by_writer,
                } = s;
                let canon_pubs = publishers
                    .iter()
                    .map(|(&pa, ps)| {
                        let SimPubState { priority, act, next_tick, values, defaults } =
                            ps;
                        let prio = match priority {
                            PublisherPriority::High => 0,
                            PublisherPriority::Normal => 1,
                            PublisherPriority::Low => 2,
                        };
                        (
                            pa,
                            CanonicalPubState {
                                priority: prio,
                                act: *act,
                                next_tick: rel_time(now, *next_tick),
                                values: values.clone(),
                                defaults: defaults.clone(),
                            },
                        )
                    })
                    .collect();
                (
                    addr,
                    CanonicalServer {
                        addr: *s_addr,
                        up: *up,
                        link_cut: *link_cut,
                        parent: parent.as_ref().map(CanonicalReferral::from),
                        children: children
                            .iter()
                            .map(|(p, r)| (p.clone(), CanonicalReferral::from(r)))
                            .collect(),
                        writer_ttl: *writer_ttl,
                        denied_publish: denied_publish.clone(),
                        denied_default: denied_default.clone(),
                        config_gen: srv_gen_ranks[&addr][config_gen],
                        publishers: canon_pubs,
                        flags: flags.clone(),
                        default_flags: default_flags.clone(),
                        flags_by_writer: flags_by_writer.clone(),
                    },
                )
            })
            .collect();

        // 5. Canonical connections in (writer, server, creation_order) order.
        let canon_conns: Vec<CanonicalConn> = con_order
            .into_iter()
            .map(|(_, _, cid)| {
                let SimConn { con, writer, server, phase, to_server, to_client } =
                    &conns[&cid];
                let w_ranks = &writer_wave_ranks[*writer];
                let s_ranks = &writer_seq_ranks[*writer];
                let gen_ranks = &srv_gen_ranks[server];
                let c_to_srv = to_server
                    .iter()
                    .map(|m| match m {
                        ToServerMsg::Batch { op, batch } => CanonicalToServerMsg::Batch {
                            op: w_ranks[op],
                            batch: batch
                                .iter()
                                .map(|(s, msg)| (norm_seq(s_ranks, *s), msg.clone()))
                                .collect(),
                        },
                        ToServerMsg::RepublishSent { op, prefix, entries } => {
                            CanonicalToServerMsg::RepublishSent {
                                op: w_ranks[op],
                                prefix: prefix.clone(),
                                entries: entries
                                    .iter()
                                    .map(|(k, s, msg)| {
                                        (k.clone(), norm_seq(s_ranks, *s), msg.clone())
                                    })
                                    .collect(),
                            }
                        }
                    })
                    .collect();
                let c_to_cli = to_client
                    .iter()
                    .map(|m| match m {
                        ToClientMsg::Connected { ttl, ttl_expired, mount } => {
                            CanonicalToClientMsg::Connected {
                                ttl: *ttl,
                                ttl_expired: *ttl_expired,
                                mount: mount.clone(),
                            }
                        }
                        ToClientMsg::Replies { op, sent, replies, server_gen } => {
                            CanonicalToClientMsg::Replies {
                                op: w_ranks[op],
                                sent: sent
                                    .iter()
                                    .map(|(s, msg)| (norm_seq(s_ranks, *s), msg.clone()))
                                    .collect(),
                                replies: replies
                                    .iter()
                                    .map(CanonicalFromWrite::from)
                                    .collect(),
                                server_gen: gen_ranks[server_gen],
                            }
                        }
                        ToClientMsg::RepublishReplies {
                            op,
                            prefix,
                            prefix_replies,
                            sent_keys,
                            replies,
                            accepted,
                            complete,
                            server_gen,
                        } => CanonicalToClientMsg::RepublishReplies {
                            op: w_ranks[op],
                            prefix: prefix.clone(),
                            prefix_replies: prefix_replies
                                .iter()
                                .map(CanonicalFromWrite::from)
                                .collect(),
                            sent_keys: sent_keys.clone(),
                            replies: replies
                                .iter()
                                .map(|(k, s, r)| {
                                    (
                                        k.clone(),
                                        norm_seq(s_ranks, *s),
                                        CanonicalFromWrite::from(r),
                                    )
                                })
                                .collect(),
                            accepted: *accepted,
                            complete: *complete,
                            server_gen: gen_ranks[server_gen],
                        },
                        ToClientMsg::Lost { reason } => {
                            CanonicalToClientMsg::Lost { reason: *reason as u64 }
                        }
                    })
                    .collect();
                CanonicalConn {
                    con: con_ranks[con],
                    writer: *writer,
                    server: *server,
                    phase: phase.clone(),
                    to_server: c_to_srv,
                    to_client: c_to_cli,
                }
            })
            .collect();

        CanonicalWorld {
            servers: canon_servers,
            writers: canon_writers,
            conns: canon_conns,
            answered_violations: answered_violations.clone(),
        }
    }
}

impl PartialEq for SimWorld {
    fn eq(&self, other: &Self) -> bool {
        self.canonical() == other.canonical()
    }
}

impl Eq for SimWorld {}

impl Hash for SimWorld {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.canonical().hash(state);
    }
}

impl fmt::Debug for SimWorld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.canonical().fmt(f)
    }
}

// ---------------------------------------------------------------------------
// Stateright Model over SimWorld
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct ServerSpec {
    host: usize,
    up: bool,
    parent: Option<(String, Vec<usize>)>,
    children: Vec<(String, Vec<usize>)>,
    denied_publish: Vec<String>,
    denied_default: Vec<String>,
    writer_ttl: Duration,
}

#[derive(Clone, Debug)]
enum BfsCmd {
    Send { writer: usize, batch: Vec<ToWrite> },
    Clear { writer: usize },
    SetDefault { writer: usize, path: String, hosts: Vec<usize> },
    RestartPublisher { writer: usize, path: String, hosts: Vec<usize> },
}

#[derive(Clone, Debug)]
enum BfsTopoStep {
    RestartServer {
        host: usize,
        parent: Option<(String, Vec<usize>)>,
        children: Vec<(String, Vec<usize>)>,
        writer_ttl: Duration,
    },
    ReloadServer {
        host: usize,
        parent: Option<(String, Vec<usize>)>,
        children: Vec<(String, Vec<usize>)>,
    },
}

#[derive(Clone, Debug)]
struct BfsScenario {
    servers: Vec<ServerSpec>,
    writers: Vec<(String, Vec<usize>)>,
    initial_sends: Vec<(usize, Vec<ToWrite>)>,
    ref_ttl: u16,
    jitter: RetryJitter,
    max_queue: usize,
    cmds: Vec<BfsCmd>,
    ordered_cmds: bool,
    topo_steps: Vec<BfsTopoStep>,
    ordered_topo: bool,
    fault_budget: u8,
    allow_drop_conn: bool,
    allow_partial_republish: bool,
    fault_stop_hosts: Vec<usize>,
    fault_cut_hosts: Vec<usize>,
    timer_budget: u8,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ConnKey {
    writer: usize,
    server: SocketAddr,
    ordinal: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum BfsAction {
    Connect(ConnKey),
    DeliverToServer(ConnKey),
    DeliverToClient(ConnKey),
    Cmd(usize),
    Topo(usize),
    DropConn { conn: ConnKey, partial_republish: bool },
    StopServer(SocketAddr),
    StartServer(SocketAddr),
    LinkCut(SocketAddr),
    LinkHeal(SocketAddr),
    AdvanceTimer,
}

struct BfsState {
    world: SimWorld,
    cmds_done: u16,
    topo_done: u16,
    faults_left: u8,
    timers_left: u8,
    stopped_servers: BTreeSet<SocketAddr>,
    cut_servers: BTreeSet<SocketAddr>,
}

impl Clone for BfsState {
    fn clone(&self) -> Self {
        Self {
            world: self.world.fork(),
            cmds_done: self.cmds_done,
            topo_done: self.topo_done,
            faults_left: self.faults_left,
            timers_left: self.timers_left,
            stopped_servers: self.stopped_servers.clone(),
            cut_servers: self.cut_servers.clone(),
        }
    }
}

impl PartialEq for BfsState {
    fn eq(&self, other: &Self) -> bool {
        self.cmds_done == other.cmds_done
            && self.topo_done == other.topo_done
            && self.faults_left == other.faults_left
            && self.timers_left == other.timers_left
            && self.stopped_servers == other.stopped_servers
            && self.cut_servers == other.cut_servers
            && self.world == other.world
    }
}

impl Eq for BfsState {}

impl Hash for BfsState {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cmds_done.hash(state);
        self.topo_done.hash(state);
        self.faults_left.hash(state);
        self.timers_left.hash(state);
        self.stopped_servers.hash(state);
        self.cut_servers.hash(state);
        self.world.hash(state);
    }
}

impl fmt::Debug for BfsState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BfsState")
            .field("settled", &self.world.is_settled())
            .field("cmds_done", &self.cmds_done)
            .field("topo_done", &self.topo_done)
            .field("faults_left", &self.faults_left)
            .field("timers_left", &self.timers_left)
            .field("conns", &self.world.conns.len())
            .finish()
    }
}

struct BfsModel {
    scenario: BfsScenario,
}

fn build_refs(
    parent: &Option<(String, Vec<usize>)>,
    children: &[(String, Vec<usize>)],
    ref_ttl: u16,
) -> (Option<Referral>, BTreeMap<Path, Referral>) {
    let p =
        parent.as_ref().map(|(path, hosts)| make_referral(path, hosts, Some(ref_ttl)));
    let ch = children
        .iter()
        .map(|(path, hosts)| {
            (Path::from(path.clone()), make_referral(path, hosts, Some(ref_ttl)))
        })
        .collect();
    (p, ch)
}

fn canonical_conn_list(world: &SimWorld) -> Vec<(ConnKey, ConId)> {
    let mut raw: Vec<(usize, SocketAddr, ConId)> =
        world.conns.iter().map(|(&cid, c)| (c.writer, c.server, cid)).collect();
    raw.sort_unstable();
    let mut out = Vec::with_capacity(raw.len());
    let mut prev: Option<(usize, SocketAddr)> = None;
    let mut ord = 0usize;
    for (writer, server, cid) in raw {
        if prev == Some((writer, server)) {
            ord += 1;
        } else {
            prev = Some((writer, server));
            ord = 0;
        }
        out.push((ConnKey { writer, server, ordinal: ord }, cid));
    }
    out
}

fn resolve_conn_key(world: &SimWorld, key: ConnKey) -> Option<ConId> {
    canonical_conn_list(world).into_iter().find(|(k, _)| *k == key).map(|(_, cid)| cid)
}

impl Model for BfsModel {
    type State = BfsState;
    type Action = BfsAction;

    fn init_states(&self) -> Vec<Self::State> {
        let now = Instant::now();
        let mut world = SimWorld::new(now);
        for spec in &self.scenario.servers {
            let addr = host_addr(spec.host);
            let (parent, children) =
                build_refs(&spec.parent, &spec.children, self.scenario.ref_ttl);
            let mut srv =
                SimServer::new(addr, parent.clone(), children.clone(), spec.writer_ttl);
            for p in &spec.denied_publish {
                srv.denied_publish.insert(Path::from(p.clone()));
            }
            for p in &spec.denied_default {
                srv.denied_default.insert(Path::from(p.clone()));
            }
            if spec.up {
                srv.start(parent, children, spec.writer_ttl);
            }
            world.add_server(srv);
        }
        for (i, (path, hosts)) in self.scenario.writers.iter().enumerate() {
            let def_ref = Arc::new(make_referral(path, hosts, None));
            world.add_writer(
                writer_addr(i),
                def_ref,
                self.scenario.jitter.clone(),
                self.scenario.max_queue,
            );
        }
        for (w_idx, batch) in &self.scenario.initial_sends {
            world.send(*w_idx, batch.clone());
        }
        vec![BfsState {
            world,
            cmds_done: 0,
            topo_done: 0,
            faults_left: self.scenario.fault_budget,
            timers_left: self.scenario.timer_budget,
            stopped_servers: BTreeSet::new(),
            cut_servers: BTreeSet::new(),
        }]
    }

    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
        let world = &state.world;
        let conn_list = canonical_conn_list(world);

        // 1. Deterministic connection & message delivery steps (dt = 0).
        for &(key, cid) in &conn_list {
            let c = &world.conns[&cid];
            if c.phase == ConnPhase::Connecting {
                actions.push(BfsAction::Connect(key));
            }
            if c.phase == ConnPhase::Open && !c.to_server.is_empty() {
                actions.push(BfsAction::DeliverToServer(key));
            }
            if !c.to_client.is_empty() {
                actions.push(BfsAction::DeliverToClient(key));
            }
        }
        let net_quiescent = actions.is_empty();

        // 2. Scenario caller commands (dt = 0).
        for idx in 0..self.scenario.cmds.len() {
            let bit = 1u16 << idx;
            if state.cmds_done & bit == 0 {
                actions.push(BfsAction::Cmd(idx));
                if self.scenario.ordered_cmds {
                    break;
                }
            }
        }

        // 3. Scenario topology / config changes (dt = 0).
        for idx in 0..self.scenario.topo_steps.len() {
            let bit = 1u16 << idx;
            if state.topo_done & bit == 0 {
                actions.push(BfsAction::Topo(idx));
                if self.scenario.ordered_topo {
                    break;
                }
            }
        }

        // 4. Faults (dt = 0, bounded by faults_left).
        if state.faults_left > 0 {
            if self.scenario.allow_drop_conn {
                for &(key, cid) in &conn_list {
                    let c = &world.conns[&cid];
                    if c.phase != ConnPhase::Closing {
                        actions.push(BfsAction::DropConn {
                            conn: key,
                            partial_republish: false,
                        });
                        if self.scenario.allow_partial_republish
                            && matches!(
                                c.to_client.front(),
                                Some(ToClientMsg::RepublishReplies {
                                    complete: true,
                                    ..
                                })
                            )
                        {
                            actions.push(BfsAction::DropConn {
                                conn: key,
                                partial_republish: true,
                            });
                        }
                    }
                }
            }
            for &h in &self.scenario.fault_stop_hosts {
                let addr = host_addr(h);
                if world.servers.get(&addr).is_some_and(|s| s.up) {
                    actions.push(BfsAction::StopServer(addr));
                }
            }
            for &h in &self.scenario.fault_cut_hosts {
                let addr = host_addr(h);
                if world.servers.get(&addr).is_some_and(|s| s.up && !s.link_cut) {
                    actions.push(BfsAction::LinkCut(addr));
                }
            }
        }

        // 5. Recovery actions for previously stopped / link-cut servers (dt = 0).
        for &addr in &state.stopped_servers {
            if world.servers.get(&addr).is_some_and(|s| !s.up) {
                actions.push(BfsAction::StartServer(addr));
            }
        }
        for &addr in &state.cut_servers {
            if world.servers.get(&addr).is_some_and(|s| s.link_cut) {
                actions.push(BfsAction::LinkHeal(addr));
            }
        }

        // 6. Explicit timer step: advance now to earliest wakeup.
        if let Some(next) = world.next_wakeup() {
            let overdue = next <= world.now;
            let all_cmds =
                state.cmds_done.count_ones() as usize == self.scenario.cmds.len();
            let all_topo =
                state.topo_done.count_ones() as usize == self.scenario.topo_steps.len();
            let pending_recovery =
                !state.stopped_servers.is_empty() || !state.cut_servers.is_empty();
            let settled = world.is_settled();
            if overdue
                || (net_quiescent
                    && state.timers_left > 0
                    && (!settled || !all_cmds || !all_topo || pending_recovery))
            {
                actions.push(BfsAction::AdvanceTimer);
            }
        }
    }

    fn next_state(
        &self,
        last_state: &Self::State,
        action: Self::Action,
    ) -> Option<Self::State> {
        let mut next = last_state.clone();
        match action {
            BfsAction::Connect(key) => {
                let cid = resolve_conn_key(&next.world, key)?;
                if !next.world.step_connect(cid) {
                    return None;
                }
            }
            BfsAction::DeliverToServer(key) => {
                let cid = resolve_conn_key(&next.world, key)?;
                if !next.world.step_deliver_to_server(cid) {
                    return None;
                }
            }
            BfsAction::DeliverToClient(key) => {
                let cid = resolve_conn_key(&next.world, key)?;
                if !next.world.step_deliver_to_client(cid) {
                    return None;
                }
            }
            BfsAction::Cmd(idx) => {
                let bit = 1u16 << idx;
                if next.cmds_done & bit != 0 {
                    return None;
                }
                next.cmds_done |= bit;
                match &self.scenario.cmds[idx] {
                    BfsCmd::Send { writer, batch } => {
                        next.world.send(*writer, batch.clone());
                    }
                    BfsCmd::Clear { writer } => {
                        next.world.clear(*writer);
                    }
                    BfsCmd::SetDefault { writer, path, hosts } => {
                        let r = Arc::new(make_referral(path, hosts, None));
                        next.world.set_default(*writer, r);
                    }
                    BfsCmd::RestartPublisher { writer, path, hosts } => {
                        let r = Arc::new(make_referral(path, hosts, None));
                        next.world.restart_publisher(
                            *writer,
                            r,
                            self.scenario.jitter.clone(),
                            self.scenario.max_queue,
                        );
                    }
                }
            }
            BfsAction::Topo(idx) => {
                let bit = 1u16 << idx;
                if next.topo_done & bit != 0 {
                    return None;
                }
                next.topo_done |= bit;
                match &self.scenario.topo_steps[idx] {
                    BfsTopoStep::RestartServer { host, parent, children, writer_ttl } => {
                        let addr = host_addr(*host);
                        let (p, ch) = build_refs(parent, children, self.scenario.ref_ttl);
                        next.stopped_servers.remove(&addr);
                        next.world.start_server(addr, p, ch, *writer_ttl);
                    }
                    BfsTopoStep::ReloadServer { host, parent, children } => {
                        let addr = host_addr(*host);
                        let (p, ch) = build_refs(parent, children, self.scenario.ref_ttl);
                        next.world.reload_server(addr, p, &ch);
                    }
                }
            }
            BfsAction::DropConn { conn, partial_republish } => {
                if next.faults_left == 0 {
                    return None;
                }
                let cid = resolve_conn_key(&next.world, conn)?;
                if !next.world.fault_drop_conn(cid, partial_republish) {
                    return None;
                }
                next.faults_left -= 1;
            }
            BfsAction::StopServer(addr) => {
                if next.faults_left == 0 {
                    return None;
                }
                next.faults_left -= 1;
                next.stopped_servers.insert(addr);
                next.world.stop_server(addr);
            }
            BfsAction::StartServer(addr) => {
                if !next.stopped_servers.remove(&addr) {
                    return None;
                }
                let srv = next.world.servers.get(&addr)?;
                let (p, ch, ttl) =
                    (srv.parent.clone(), srv.children.clone(), srv.writer_ttl);
                next.world.start_server(addr, p, ch, ttl);
            }
            BfsAction::LinkCut(addr) => {
                if next.faults_left == 0 {
                    return None;
                }
                next.faults_left -= 1;
                next.cut_servers.insert(addr);
                next.world.set_link(addr, true);
            }
            BfsAction::LinkHeal(addr) => {
                if !next.cut_servers.remove(&addr) {
                    return None;
                }
                next.world.set_link(addr, false);
            }
            BfsAction::AdvanceTimer => {
                let target = next.world.next_wakeup()?;
                if target > next.world.now {
                    if next.timers_left == 0 {
                        return None;
                    }
                    next.timers_left -= 1;
                }
                next.world.advance_time_to(target);
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("Answered", |_, s: &BfsState| {
                s.world.answered_violations.is_empty()
            }),
            Property::always("SettledProps", |_, s: &BfsState| {
                !s.world.is_settled() || s.world.check_settled_properties().is_ok()
            }),
            Property::always("Settles", |_, s: &BfsState| {
                s.world.check_settles(2_000).is_ok()
            }),
        ]
    }
}

fn check_bfs_once(name: &str, scenario: BfsScenario) -> (usize, usize) {
    let jitter = scenario.jitter.clone();
    let t0 = std::time::Instant::now();
    let threads = std::env::var("NETIDX_BFS_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or_else(|| num_cpus::get().clamp(1, 16));
    let mut builder = BfsModel { scenario: scenario.clone() }
        .checker()
        .threads(threads)
        .finish_when(HasDiscoveries::Any);
    if let Ok(max_s) = std::env::var("NETIDX_BFS_MAX_STATES") {
        builder = builder.target_state_count(max_s.parse::<usize>().unwrap());
    }
    let checker = if std::env::var_os("NETIDX_BFS_REPORT").is_some() {
        let mut stderr = std::io::stderr();
        builder.spawn_bfs().report(&mut WriteReporter::new(&mut stderr))
    } else {
        builder.spawn_bfs().join()
    };
    let unique = checker.unique_state_count();
    let total = checker.state_count();
    let elapsed = t0.elapsed();

    for prop in ["Answered", "SettledProps", "Settles"] {
        if let Some(mut path) = checker.discovery(prop) {
            // Re-run single-threaded to guarantee the shortest counterexample when
            // parallel search found one.
            if threads > 1 {
                let shortest = BfsModel { scenario }
                    .checker()
                    .threads(1)
                    .finish_when(HasDiscoveries::Any)
                    .spawn_bfs()
                    .join();
                if let Some(p) = shortest.discovery(prop) {
                    path = p;
                }
            }
            let detail = {
                let last = path.last_state();
                match prop {
                    "Answered" => {
                        format!("violations={:?}", last.world.answered_violations)
                    }
                    "SettledProps" => {
                        format!("{:?}", last.world.check_settled_properties())
                    }
                    "Settles" => {
                        let mut forked = last.world.fork();
                        forked.record_trace = true;
                        format!("{:?}", forked.check_settles(2_000).err())
                    }
                    _ => String::new(),
                }
            };
            let actions = path.into_actions();
            panic!(
                "Stateright BFS [{name} / {jitter:?}] violated {prop} after {} steps \
                 (unique={unique}, total={total}, elapsed={elapsed:?}):\n  \
                 actions={actions:?}\n  detail={detail}",
                actions.len()
            );
        }
    }
    eprintln!(
        "BFS [{name} / {jitter:?}]: unique={unique}, total={total}, elapsed={elapsed:?}"
    );
    (unique, total)
}

fn run_bfs_both_jitters(name: &str, build: impl Fn(RetryJitter) -> BfsScenario) {
    for jitter in [RetryJitter::Pinned(1), RetryJitter::Pinned(11)] {
        check_bfs_once(name, build(jitter));
    }
}

fn hash_of<T: Hash>(v: &T) -> u64 {
    let mut h = DefaultHasher::new();
    v.hash(&mut h);
    h.finish()
}

// ---------------------------------------------------------------------------
// Unit tests for canonical state equality & hashing
// ---------------------------------------------------------------------------

#[test]
fn canonical_state_eq_and_hash_normalize_ids_seqs_and_time() {
    let build = |base: Instant, extra_churn: bool| {
        let mut w = SimWorld::new(base);
        let r0 = host_addr(0);
        let mut srv = SimServer::new(r0, None, BTreeMap::new(), Duration::from_secs(10));
        srv.start(None, BTreeMap::new(), Duration::from_secs(10));
        w.add_server(srv);
        let wi = w.add_writer(
            writer_addr(0),
            Arc::new(make_referral("/", &[0], None)),
            RetryJitter::Pinned(1),
            DEFAULT_MAX_QUEUE,
        );
        if extra_churn {
            // Bump ConId, ReqId, WaveId, next_seq, and config_gen before reaching the same state.
            w.send(wi, vec![ToWrite::Publish(Path::from("/tmp"))]);
            w = w.check_settles(500).unwrap();
            w.send(wi, vec![ToWrite::Unpublish(Path::from("/tmp"))]);
            w = w.check_settles(500).unwrap();
            w.start_server(r0, None, BTreeMap::new(), Duration::from_secs(10));
            w = w.check_settles(500).unwrap();
            // Advance to a fresh heartbeat boundary so act/timers match.
            let t = w.next_wakeup().unwrap();
            w.advance_time_to(t);
            w = w.check_settles(500).unwrap();
        }
        w.send(wi, vec![ToWrite::Publish(Path::from("/a/x"))]);
        w = w.check_settles(500).unwrap();
        // Reset server timers/act identically by restarting server and settling.
        w.start_server(r0, None, BTreeMap::new(), Duration::from_secs(10));
        w.check_settles(500).unwrap()
    };

    let t0 = Instant::now();
    let a = build(t0, false);
    let b = build(t0 + Duration::from_secs(500), true);
    assert_eq!(a, b, "rank-normalized states with different IDs/seqs/now must be equal");
    assert_eq!(
        hash_of(&a),
        hash_of(&b),
        "equal canonical states must always produce identical hashes"
    );
}

#[test]
fn canonical_state_distinguishes_published_indexmap_order_and_referral_metadata() {
    let now = Instant::now();
    let make = |paths: [&str; 2]| {
        let mut w = SimWorld::new(now);
        let r0 = host_addr(0);
        let mut srv = SimServer::new(r0, None, BTreeMap::new(), Duration::from_secs(10));
        srv.start(None, BTreeMap::new(), Duration::from_secs(10));
        w.add_server(srv);
        let wi = w.add_writer(
            writer_addr(0),
            Arc::new(make_referral("/", &[0], None)),
            RetryJitter::Pinned(1),
            DEFAULT_MAX_QUEUE,
        );
        w.send(
            wi,
            paths
                .into_iter()
                .map(|p| ToWrite::Publish(Path::from(p.to_owned())))
                .collect(),
        );
        w.check_settles(500).unwrap()
    };
    let w1 = make(["/a", "/b"]);
    let w2 = make(["/b", "/a"]);
    assert_ne!(
        w1, w2,
        "Published IndexMap order affects republish order so states must not compare equal"
    );

    // Referral path/ttl differences must also be preserved in canonical equality.
    let mut r_a = SimWorld::new(now);
    let mut r_b = SimWorld::new(now);
    let mut s_a = SimServer::new(
        host_addr(0),
        None,
        BTreeMap::from([(Path::from("/a"), make_referral("/a", &[1], Some(5)))]),
        Duration::from_secs(10),
    );
    s_a.start(
        None,
        BTreeMap::from([(Path::from("/a"), make_referral("/a", &[1], Some(5)))]),
        Duration::from_secs(10),
    );
    let mut s_b = SimServer::new(
        host_addr(0),
        None,
        BTreeMap::from([(Path::from("/a"), make_referral("/a", &[1], Some(9)))]),
        Duration::from_secs(10),
    );
    s_b.start(
        None,
        BTreeMap::from([(Path::from("/a"), make_referral("/a", &[1], Some(9)))]),
        Duration::from_secs(10),
    );
    r_a.add_server(s_a);
    r_b.add_server(s_b);
    assert_ne!(r_a, r_b, "referrals with different TTLs must not compare equal");
}

// ---------------------------------------------------------------------------
// Exhaustive Stateright BFS scenarios (both Pinned(1) and Pinned(11))
// ---------------------------------------------------------------------------

#[test]
fn bfs_baseline_root2_child1_config_change_and_fault() {
    // Starter from design/write-client-model.md:
    // 1 writer, 1 path (/a/x), root of 2 (h0, h1) + child of 1 (h2 at /a),
    // 1 config change (Default([h0, h1]) -> Default([h0])), 1 fault (drop conn or stop/start).
    run_bfs_both_jitters("baseline_root2_child1", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![BfsCmd::SetDefault { writer: 0, path: "/".into(), hosts: vec![0] }],
        ordered_cmds: true,
        topo_steps: vec![],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![0, 2],
        fault_cut_hosts: vec![],
        timer_budget: 3,
    });
}

#[test]
fn bfs_rolling_add_child_root2() {
    // 1 writer, 1 path (/a/x), root of 2 (h0, h1) starts without child,
    // rolling restart h0 then h1 to refer /a -> [h2], plus 1 fault.
    run_bfs_both_jitters("rolling_add_child_root2", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::RestartServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::RestartServer {
                host: 1,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![2],
        fault_cut_hosts: vec![],
        timer_budget: 3,
    });
}

#[test]
fn bfs_rolling_remove_child_root2() {
    // 1 writer, 1 path (/a/x), root of 2 (h0, h1) initially refers /a -> [h2],
    // rolling restart h0 then h1 to remove /a, plus 1 fault.
    run_bfs_both_jitters("rolling_remove_child_root2", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::RestartServer {
                host: 0,
                parent: None,
                children: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::RestartServer {
                host: 1,
                parent: None,
                children: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        ordered_topo: true,
        fault_budget: 0,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
fn bfs_disagreeing_parents_child_replace_and_fault() {
    // Start in disagreeing state: h0 refers /a -> [h2], h1 keeps /a.
    // Reload h0 to /a -> [h3], plus 1 fault (stop h2).
    run_bfs_both_jitters("disagreeing_child_replace", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 3,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::ReloadServer {
            host: 0,
            parent: None,
            children: vec![("/a".into(), vec![3])],
        }],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![2],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
fn bfs_unpublish_clear_and_publisher_restart() {
    // Exercises rv-client-08, rv-server-06, Gone, Quiet across every interleaving of
    // publish, unpublish, publisher restart at the same write_addr, and link/conn fault.
    run_bfs_both_jitters("unpublish_and_restart_pub", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![
            BfsCmd::Send {
                writer: 0,
                batch: vec![ToWrite::Unpublish(Path::from("/a/x"))],
            },
            BfsCmd::RestartPublisher { writer: 0, path: "/".into(), hosts: vec![0] },
            BfsCmd::Send { writer: 0, batch: vec![ToWrite::Publish(Path::from("/a/y"))] },
        ],
        ordered_cmds: true,
        topo_steps: vec![],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![1],
        fault_cut_hosts: vec![1],
        timer_budget: 3,
    });
}

#[test]
fn bfs_lagged_queue_small_max_queue() {
    // Exercises rv-client-07 / SentKeys / lagged queue overflow with max_queue = 1.
    run_bfs_both_jitters("lagged_max_queue_1", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/1"))])],
        ref_ttl: 3,
        jitter,
        max_queue: 1,
        cmds: vec![
            BfsCmd::Send {
                writer: 0,
                batch: vec![ToWrite::Unpublish(Path::from("/a/1"))],
            },
            BfsCmd::Send { writer: 0, batch: vec![ToWrite::Publish(Path::from("/a/2"))] },
            BfsCmd::Clear { writer: 0 },
        ],
        ordered_cmds: true,
        topo_steps: vec![],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![0],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
fn bfs_two_hop_chain_and_denied_path() {
    // 1 writer, 2-hop chain (/ -> /a -> /a/b), denied path on /a, plus child
    // removal on /a and 1 fault.
    run_bfs_both_jitters("two_hop_and_denied", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![("/a/b".into(), vec![2])],
                denied_publish: vec!["/a/b".into()],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a/b".into(), vec![1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/b/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::RestartServer {
            host: 1,
            parent: Some(("/a".into(), vec![0])),
            children: vec![],
            writer_ttl: Duration::from_secs(10),
        }],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![2],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
fn bfs_child_grow_and_shrink_via_reload() {
    // Root h0 -> child [h1], reload to grow [h1, h2], reload to shrink [h2],
    // plus 1 fault (drop conn or stop h1).
    run_bfs_both_jitters("child_grow_and_shrink", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::ReloadServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![1, 2])],
            },
            BfsTopoStep::ReloadServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![2])],
            },
        ],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: false,
        fault_stop_hosts: vec![1],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
fn bfs_wider_child_starts_late() {
    // Root h0 refers /a/b -> [h1], restarts to wider child /a -> [h2] where h2 starts
    // down and boots later, plus 1 fault.
    run_bfs_both_jitters("wider_child_starts_late", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a/b".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a/b".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: false,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/b/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::RestartServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::RestartServer {
                host: 2,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: false,
        fault_stop_hosts: vec![1],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
fn bfs_two_faults_root1_child1() {
    // Double-fault interleavings (fault_budget = 2): root h0 + child h1,
    // publish + unpublish, connection drops, partial republish, server stops, and link cuts.
    run_bfs_both_jitters("two_faults_root1_child1", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![BfsCmd::Send {
            writer: 0,
            batch: vec![ToWrite::Unpublish(Path::from("/a/x"))],
        }],
        ordered_cmds: true,
        topo_steps: vec![],
        ordered_topo: true,
        fault_budget: 2,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![0, 1],
        fault_cut_hosts: vec![1],
        timer_budget: 2,
    });
}

#[test]
fn bfs_two_writers_shared_path_and_flags() {
    // 2 writers publishing the same path with different flags and default,
    // unpublish interleaving, plus 1 fault (drop conn or stop server).
    run_bfs_both_jitters("two_writers_shared_path", |jitter| BfsScenario {
        servers: vec![ServerSpec {
            host: 0,
            up: true,
            parent: None,
            children: vec![],
            denied_publish: vec![],
            denied_default: vec![],
            writer_ttl: Duration::from_secs(10),
        }],
        writers: vec![("/".into(), vec![0]), ("/".into(), vec![0])],
        initial_sends: vec![
            (0, vec![ToWrite::PublishWithFlags(Path::from("/a/x"), 1)]),
            (1, vec![ToWrite::PublishDefaultWithFlags(Path::from("/a/x"), 2)]),
        ],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![BfsCmd::Send {
            writer: 0,
            batch: vec![ToWrite::Unpublish(Path::from("/a/x"))],
        }],
        ordered_cmds: true,
        topo_steps: vec![],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: false,
        fault_stop_hosts: vec![0],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
fn bfs_disagreeing_middle_cluster_remove() {
    // Root h0 -> middle [h1, h2] where h1 refers /a/b -> [h3] and h2 keeps /a/b;
    // h1 restarts without /a/b. Covers rv-client-63/66.
    run_bfs_both_jitters("disagreeing_middle_remove", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1, 2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![("/a/b".into(), vec![3])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 3,
                up: true,
                parent: Some(("/a/b".into(), vec![1, 2])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/b/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::RestartServer {
            host: 1,
            parent: Some(("/a".into(), vec![0])),
            children: vec![],
            writer_ttl: Duration::from_secs(10),
        }],
        ordered_topo: true,
        fault_budget: 0,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
fn bfs_disagreeing_middle_cluster_down_child() {
    // Root h0 -> middle [h1, h2] where h1 refers /a/b -> [h3] and h2 keeps /a/b;
    // child h3 stops while h1 holds the referral. Covers rv-client-66/67.
    run_bfs_both_jitters("disagreeing_middle_down_child", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1, 2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![("/a/b".into(), vec![3])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 3,
                up: true,
                parent: Some(("/a/b".into(), vec![1, 2])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/b/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![3],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
fn bfs_child_starts_after_disagreeing_parent() {
    // Root [h0, h1] starts without /a and child h2 starts down; h0 restarts to
    // refer /a -> [h2] while h1 keeps /a, then h2 boots later. Covers rv-client-64.
    run_bfs_both_jitters("child_starts_after_parent", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: false,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::RestartServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::RestartServer {
                host: 2,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        ordered_topo: true,
        fault_budget: 0,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
fn bfs_child_joins_parent_from_beside() {
    // Writer sits at /d (h1); root h0 refers /d -> [h1] and /a -> [h2].
    // /a (h2) joins the root cluster [h0, h2] and h1 reloads its parent to [h0, h2].
    // Covers rv-client-50/52.
    run_bfs_both_jitters("child_joins_parent_from_beside", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/d".into(), vec![1]), ("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/d".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/d".into(), vec![1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::RestartServer {
                host: 0,
                parent: None,
                children: vec![("/d".into(), vec![1])],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::RestartServer {
                host: 2,
                parent: None,
                children: vec![("/d".into(), vec![1])],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::ReloadServer {
                host: 1,
                parent: Some(("/d".into(), vec![0, 2])),
                children: vec![],
            },
        ],
        ordered_topo: true,
        fault_budget: 0,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
fn bfs_nested_children_removed_together() {
    // Root h0 -> /a [h1] -> /a/b [h2]; root drops /a so both nested children
    // are removed together, plus 1 fault (drop conn or stop h1/h2). Covers rv-client-45.
    run_bfs_both_jitters("nested_children_removed", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![("/a/b".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a/b".into(), vec![1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/b/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::RestartServer {
            host: 0,
            parent: None,
            children: vec![],
            writer_ttl: Duration::from_secs(10),
        }],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: false,
        fault_stop_hosts: vec![1, 2],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
fn bfs_parent_member_down_surviving_reclaims() {
    // Root [h0, h1] refers /a -> [h2]; h1 drops /a while h0 can stop so the
    // surviving parent reclaims /a without waiting on dead h0. Covers rv-client-54/56.
    run_bfs_both_jitters("parent_member_down_reclaim", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::RestartServer {
            host: 1,
            parent: None,
            children: vec![],
            writer_ttl: Duration::from_secs(10),
        }],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![0],
        fault_cut_hosts: vec![],
        timer_budget: 0,
    });
}

#[test]
fn bfs_child_removed_parent_denies_sample() {
    // Root h0 refers /a -> [h1] and denies /a/x; h0 restarts without /a while h1
    // stops so h0's Denied reclaim reply must drop dead h1. Covers rv-client-69.
    run_bfs_both_jitters("child_removed_parent_denies", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec!["/a/x".into()],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::RestartServer {
            host: 0,
            parent: None,
            children: vec![],
            writer_ttl: Duration::from_secs(10),
        }],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![1],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

// ---------------------------------------------------------------------------
// Multi-million-state frontier scenarios (run explicitly with `-- --ignored`)
// ---------------------------------------------------------------------------

#[test]
#[ignore]
fn bfs_frontier_child_grow_and_shrink_two_paths() {
    // ~2.07M unique / 6.18M total per jitter (~72s release).
    run_bfs_both_jitters("frontier_child_grow_shrink_2p", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![1])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![BfsCmd::Send {
            writer: 0,
            batch: vec![ToWrite::Publish(Path::from("/a/y"))],
        }],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::ReloadServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![1, 2])],
            },
            BfsTopoStep::ReloadServer {
                host: 0,
                parent: None,
                children: vec![("/a".into(), vec![2])],
            },
        ],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: false,
        fault_stop_hosts: vec![1],
        fault_cut_hosts: vec![],
        timer_budget: 2,
    });
}

#[test]
#[ignore]
fn bfs_frontier_rolling_remove_child_root2() {
    // ~3.78M unique / 11.22M total per jitter (~145s release).
    run_bfs_both_jitters("frontier_rolling_remove_child_root2", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![],
        ordered_cmds: true,
        topo_steps: vec![
            BfsTopoStep::RestartServer {
                host: 0,
                parent: None,
                children: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            BfsTopoStep::RestartServer {
                host: 1,
                parent: None,
                children: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        ordered_topo: true,
        fault_budget: 1,
        allow_drop_conn: true,
        allow_partial_republish: true,
        fault_stop_hosts: vec![2],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}

#[test]
#[ignore]
fn bfs_frontier_disagreeing_parents_child_replace_two_paths() {
    // ~2.23M unique / 7.33M total per jitter (~165s each).
    run_bfs_both_jitters("frontier_disagreeing_child_replace_2p", |jitter| BfsScenario {
        servers: vec![
            ServerSpec {
                host: 0,
                up: true,
                parent: None,
                children: vec![("/a".into(), vec![2])],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 1,
                up: true,
                parent: None,
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 2,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
            ServerSpec {
                host: 3,
                up: true,
                parent: Some(("/a".into(), vec![0, 1])),
                children: vec![],
                denied_publish: vec![],
                denied_default: vec![],
                writer_ttl: Duration::from_secs(10),
            },
        ],
        writers: vec![("/".into(), vec![0, 1])],
        initial_sends: vec![(0, vec![ToWrite::Publish(Path::from("/a/x"))])],
        ref_ttl: 3,
        jitter,
        max_queue: DEFAULT_MAX_QUEUE,
        cmds: vec![BfsCmd::Send {
            writer: 0,
            batch: vec![ToWrite::Publish(Path::from("/a/y"))],
        }],
        ordered_cmds: true,
        topo_steps: vec![BfsTopoStep::ReloadServer {
            host: 0,
            parent: None,
            children: vec![("/a".into(), vec![3])],
        }],
        ordered_topo: true,
        fault_budget: 0,
        allow_drop_conn: false,
        allow_partial_republish: false,
        fault_stop_hosts: vec![],
        fault_cut_hosts: vec![],
        timer_budget: 1,
    });
}
