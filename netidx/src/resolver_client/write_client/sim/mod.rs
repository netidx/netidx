mod bfs;
mod differential;
mod plan;
mod server;

use super::*;
use crate::resolver_client::ResolverErrors;
use anyhow::bail;
use compact_str::{CompactString, format_compact};
use poolshark::local::LPooled;
use server::{SimPubState, SimServer};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

// ---------------------------------------------------------------------------
// Core::fork — deep copy without sharing any Arc<RwLock<...>>
// ---------------------------------------------------------------------------

fn clone_lpooled_vec<T: Clone>(src: &LPooled<Vec<T>>) -> LPooled<Vec<T>> {
    let mut dst: LPooled<Vec<T>> = LPooled::take();
    dst.extend(src.iter().cloned());
    dst
}

fn clone_error(err: &Error) -> Error {
    if let Some(re) = err.downcast_ref::<ResolverErrors>() {
        Error::from(*re)
    } else {
        anyhow!("{err:#}")
    }
}

fn clone_member_referrals(src: &MemberReferrals) -> MemberReferrals {
    MemberReferrals { children: src.children.clone(), parent: src.parent.clone() }
}

fn clone_queued_op(src: &QueuedOp) -> QueuedOp {
    QueuedOp {
        op: src.op,
        is_wave: src.is_wave,
        report_referred: src.report_referred,
        record_outcomes: src.record_outcomes,
        batch: src.batch.clone(),
    }
}

fn clone_in_flight_op(src: &InFlightOp) -> InFlightOp {
    match src {
        InFlightOp::Batch(q) => InFlightOp::Batch(clone_queued_op(q)),
        InFlightOp::Heartbeat { op } => InFlightOp::Heartbeat { op: *op },
    }
}

fn clone_req_slot(src: &ReqSlot) -> ReqSlot {
    match src {
        ReqSlot::Send(req, idx) => ReqSlot::Send(*req, *idx),
        ReqSlot::Clear(req) => ReqSlot::Clear(*req),
    }
}

fn clone_reclaim_state(src: &ReclaimState) -> ReclaimState {
    ReclaimState {
        from_group: src.from_group,
        prefix: src.prefix.clone(),
        served: src.served,
        replied_members: clone_lpooled_vec(&src.replied_members),
        accepted_by: clone_lpooled_vec(&src.accepted_by),
        referred_to: clone_lpooled_vec(&src.referred_to),
        changed_prefixes: clone_lpooled_vec(&src.changed_prefixes),
    }
}

fn clone_wave_item(src: &WaveItem) -> WaveItem {
    WaveItem {
        req: src.req.as_ref().map(clone_req_slot),
        seq: src.seq,
        msg: src.msg.clone(),
        key: src.key.clone(),
        hop_gen: src.hop_gen,
        settled_for_caller: src.settled_for_caller,
    }
}

fn clone_key_flight(src: &KeyFlight) -> KeyFlight {
    KeyFlight {
        active_waves: src.active_waves,
        last_counted_op: src.last_counted_op,
        wire: src.wire.clone(),
        accepted: src.accepted.clone(),
        waves: src.waves.clone(),
    }
}

impl Core {
    pub(super) fn fork(&self) -> Self {
        let mut groups: AHashMap<GroupId, TargetGroup> = AHashMap::default();
        for (&gid, g) in self.groups.iter() {
            groups.insert(
                gid,
                TargetGroup {
                    id: g.id,
                    target: g.target.clone(),
                    published: g.published.clone(),
                    path_lcp: g.path_lcp.clone(),
                    retry_at: g.retry_at,
                    retry_backoff: g.retry_backoff,
                },
            );
        }
        let mut members: BTreeMap<SocketAddr, MemberCon> = BTreeMap::new();
        for (&addr, con) in self.members.iter() {
            members.insert(
                addr,
                MemberCon {
                    auth: con.auth.clone(),
                    mount: con.mount.clone(),
                    groups: con.groups.clone(),
                    holding: con.holding.clone(),
                    state: con.state,
                    pending_clear: con.pending_clear,
                    pending_unpublish: con.pending_unpublish.clone(),
                    degraded: con.degraded,
                    active: con.active,
                    hb_interval: con.hb_interval,
                    linger_interval: con.linger_interval,
                    heartbeat_at: con.heartbeat_at,
                    disconnect_at: con.disconnect_at,
                    retry_attempts: con.retry_attempts,
                    retry_at: con.retry_at,
                    lagged: con.lagged,
                    queued: con.queued.iter().map(clone_queued_op).collect(),
                    in_flight_op: con.in_flight_op.as_ref().map(clone_in_flight_op),
                    unavailable: con.unavailable,
                    reconnecting: con.reconnecting,
                    refused: con.refused.clone(),
                    refused_retry: con.refused_retry,
                    referred: clone_member_referrals(&con.referred),
                    in_flight: con.in_flight,
                    sent_keys: con.sent_keys.clone(),
                    repub_sent_keys: con.repub_sent_keys.clone(),
                    repub_unpub_keys: con.repub_unpub_keys.clone(),
                    pending_cleanup: con.pending_cleanup,
                },
            );
        }
        let migrating = self
            .migrating
            .iter()
            .map(|(k, v)| (k.clone(), clone_lpooled_vec(v)))
            .collect();
        let in_flight_keys = self
            .in_flight_keys
            .iter()
            .map(|(k, v)| (k.clone(), clone_key_flight(v)))
            .collect();
        let referred_by =
            self.referred_by.iter().map(|(&a, v)| (a, clone_lpooled_vec(v))).collect();
        let send_reqs = self
            .send_reqs
            .iter()
            .map(|(&req_id, r)| {
                let mut finished = FROMWRITEPOOL.take();
                finished.extend(r.finished.iter().cloned());
                (
                    req_id,
                    ClientReq {
                        finished,
                        remaining: r.remaining,
                        first_err: r.first_err.as_ref().map(clone_error),
                        failed_pubs: r
                            .failed_pubs
                            .iter()
                            .map(|(key, failed)| (key.clone(), failed.clone()))
                            .collect(),
                        has_non_pub_err: r.has_non_pub_err,
                    },
                )
            })
            .collect();
        let clear_reqs = self
            .clear_reqs
            .iter()
            .map(|(&req_id, r)| {
                (
                    req_id,
                    ClearReq {
                        remaining: r.remaining,
                        first_err: r.first_err.as_ref().map(clone_error),
                    },
                )
            })
            .collect();
        let waves = self
            .waves
            .iter()
            .map(|(&wid, w)| {
                let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                items.extend(w.items.iter().map(clone_wave_item));
                (
                    wid,
                    Wave {
                        target: w.target.clone(),
                        hops: w.hops,
                        wire_op: w.wire_op,
                        excluded: clone_lpooled_vec(&w.excluded),
                        items,
                        pending_members: clone_lpooled_vec(&w.pending_members),
                        reclaim: w.reclaim.as_ref().map(clone_reclaim_state),
                    },
                )
            })
            .collect();
        let pending_reclaim_probes = self
            .pending_reclaim_probes
            .iter()
            .map(|p| PendingReclaimProbe {
                from_group: p.from_group,
                sample_key: p.sample_key.clone(),
                prefix: p.prefix.clone(),
                probe_target: p.probe_target.clone(),
                trigger: p.trigger,
            })
            .collect();

        Self {
            router: self.router.clone(),
            default_ref: self.default_ref.clone(),
            default_set: self.default_set.clone(),
            known_auth: self.known_auth.clone(),
            retry_jitter: self.retry_jitter.clone(),
            max_queue: self.max_queue,
            next_seq: self.next_seq,
            next_hop_gen: self.next_hop_gen,
            next_wire_op: self.next_wire_op,
            default_group: self.default_group,
            stranded_group: self.stranded_group,
            groups,
            target_to_group: self.target_to_group.clone(),
            desired: self.desired.clone(),
            migrating,
            in_flight_keys,
            in_flight_wire_pubs: self.in_flight_wire_pubs.clone(),
            members,
            con_to_member: self.con_to_member.clone(),
            last_reported: self.last_reported.clone(),
            referred_by,
            last_referrals: self
                .last_referrals
                .iter()
                .map(|(&a, (m, r))| (a, (m.clone(), clone_member_referrals(r))))
                .collect(),
            referral_hops: self.referral_hops.clone(),
            send_reqs,
            split_slots: self.split_slots.clone(),
            clear_reqs,
            waves,
            pending_reclaim_probes,
            member_ops: self.member_ops.clone(),
        }
    }
}

// ---------------------------------------------------------------------------
// SimWorld — simulated multi-writer / multi-server network & property oracle
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum ConnPhase {
    Connecting,
    Open,
    /// Socket died; `to_client` holds the terminal `Lost` (or partial republish + `Lost`).
    Closing,
}

#[derive(Debug, Clone)]
pub(super) enum ToServerMsg {
    Batch {
        op: WaveId,
        batch: Vec<(u64, ToWrite)>,
    },
    /// Republish snapshot emitted by `Output::Republish`, ready for delivery to `SimServer`.
    RepublishSent {
        op: WaveId,
        prefix: Vec<ToWrite>,
        entries: Vec<(PubKey, u64, ToWrite)>,
    },
}

#[derive(Debug, Clone)]
pub(super) enum ToClientMsg {
    Connected {
        ttl: u64,
        ttl_expired: bool,
        mount: Option<Path>,
    },
    Replies {
        op: WaveId,
        sent: Vec<(u64, ToWrite)>,
        replies: Vec<FromWrite>,
        server_gen: u64,
    },
    RepublishReplies {
        op: WaveId,
        prefix: Vec<ToWrite>,
        prefix_replies: Vec<FromWrite>,
        sent_keys: Vec<PubKey>,
        replies: Vec<(PubKey, u64, FromWrite)>,
        accepted: bool,
        complete: bool,
        server_gen: u64,
    },
    Lost {
        reason: PublishError,
    },
}

#[derive(Debug, Clone)]
pub(super) struct SimConn {
    pub(super) con: ConId,
    pub(super) writer: usize,
    pub(super) server: SocketAddr,
    pub(super) phase: ConnPhase,
    pub(super) to_server: VecDeque<ToServerMsg>,
    pub(super) to_client: VecDeque<ToClientMsg>,
}

#[derive(Debug, Clone)]
pub(super) struct PendingSend {
    /// First Core sequence number assigned to this send request.
    pub(super) min_seq: u64,
    /// Publish items in this send request, for checking `Answered`.
    pub(super) publishes: Vec<PubKey>,
    pub(super) all_publish_valid: bool,
    /// Servers whose `FromWrite::Published` reply for `seq >= min_seq` has been
    /// delivered to `Core` while this send was pending.
    pub(super) accepted_by: BTreeMap<PubKey, BTreeSet<SocketAddr>>,
}

pub(super) struct SimWriter {
    pub(super) core: Core,
    pub(super) write_addr: SocketAddr,
    pub(super) default_addrs: Vec<SocketAddr>,
    pub(super) default_path: Path,
    pub(super) values: BTreeMap<Path, Option<u32>>,
    pub(super) defaults: BTreeMap<Path, Option<u32>>,
    pub(super) reported: BTreeMap<Path, PublishErrors>,
    pub(super) pending_sends: BTreeMap<ReqId, PendingSend>,
    pub(super) pending_clears: BTreeSet<ReqId>,
    pub(super) answered_reqs: BTreeSet<ReqId>,
    /// Ground truth of referrals received from each server:
    /// `server -> (prefix, is_parent) -> (target_addrs, expiry, server_config_gen_when_sent)`.
    pub(super) server_referrals: BTreeMap<
        SocketAddr,
        BTreeMap<(Path, bool), (Vec<SocketAddr>, Option<Instant>, u64)>,
    >,
    /// Every target server ever named for a referral scope `(prefix, is_parent)`
    /// (for `cut_off` checks in `Quiet`).
    pub(super) ever_referred: BTreeMap<(Path, bool), BTreeSet<SocketAddr>>,
    /// Ground truth of servers that a publish may have reached and that haven't
    /// confirmed the unpublish/clear yet:
    /// `server -> key -> None (still published) | Some(unpub_started_at)`.
    pub(super) may_have_published:
        BTreeMap<SocketAddr, BTreeMap<PubKey, Option<Instant>>>,
    /// Servers that have confirmed listing each published key since it was last
    /// published and have not been legitimately migrated away while reachable.
    /// Used to verify the cut-off property ("leave it where it was").
    pub(super) cut_off_holders: BTreeMap<PubKey, BTreeSet<SocketAddr>>,
}

impl SimWriter {
    fn fork(&self) -> Self {
        Self {
            core: self.core.fork(),
            write_addr: self.write_addr,
            default_addrs: self.default_addrs.clone(),
            default_path: self.default_path.clone(),
            values: self.values.clone(),
            defaults: self.defaults.clone(),
            reported: self.reported.clone(),
            pending_sends: self.pending_sends.clone(),
            pending_clears: self.pending_clears.clone(),
            answered_reqs: self.answered_reqs.clone(),
            server_referrals: self.server_referrals.clone(),
            ever_referred: self.ever_referred.clone(),
            may_have_published: self.may_have_published.clone(),
            cut_off_holders: self.cut_off_holders.clone(),
        }
    }

    fn publishes(&self, path: &Path, kind: PubKind) -> bool {
        match kind {
            PubKind::Val => self.values.contains_key(path),
            PubKind::Default => self.defaults.contains_key(path),
        }
    }

    /// Where `server` last told this writer to go for `path`.
    fn told_referral(&self, server: SocketAddr, path: &Path) -> Option<Vec<SocketAddr>> {
        let refs = self.server_referrals.get(&server)?;
        refs.iter()
            .filter(|((p, is_parent), _)| !*is_parent && Path::is_parent(p, path))
            .max_by_key(|((p, _), _)| Path::levels(p))
            .or_else(|| {
                refs.iter()
                    .find(|((p, is_parent), _)| *is_parent && !Path::is_parent(p, path))
            })
            .map(|(_, (targets, _, _))| targets.clone())
    }

    /// Whether this writer has been told that every server of a cluster on the way to
    /// `path` is down.
    fn told_cut_off(&self, path: &Path) -> bool {
        let mut visited: BTreeSet<SocketAddr> = BTreeSet::new();
        let mut queue: VecDeque<Vec<SocketAddr>> = [self.default_addrs.clone()].into();
        while let Some(cluster) = queue.pop_front() {
            let down = |a: &SocketAddr| {
                self.core.is_member_failed(*a) || self.core.is_member_reconnecting(*a)
            };
            if cluster.iter().all(down) {
                return true;
            }
            for addr in cluster.iter().filter(|a| !down(a)) {
                if visited.insert(*addr)
                    && let Some(next) = self.told_referral(*addr, path)
                {
                    queue.push_back(next);
                }
            }
        }
        false
    }

    fn all_published_keys(&self) -> Vec<PubKey> {
        let mut keys = Vec::with_capacity(self.values.len() + self.defaults.len());
        for p in self.values.keys() {
            keys.push(PubKey { path: p.clone(), kind: PubKind::Val });
        }
        for p in self.defaults.keys() {
            keys.push(PubKey { path: p.clone(), kind: PubKind::Default });
        }
        keys
    }
}

pub(super) struct ReferralWalk {
    pub(super) keepers: BTreeSet<SocketAddr>,
    pub(super) referred_servers: BTreeSet<SocketAddr>,
    pub(super) behind_cut_off: BTreeSet<SocketAddr>,
    pub(super) leads_to_down: bool,
    pub(super) cut_off: bool,
    pub(super) cycle: bool,
}

pub(super) struct SimWorld {
    pub(super) now: Instant,
    servers: BTreeMap<SocketAddr, SimServer>,
    pub(super) writers: Vec<SimWriter>,
    pub(super) conns: BTreeMap<ConId, SimConn>,
    pub(super) answered_violations: Vec<String>,
    pub(super) output_trace: Vec<String>,
    pub(super) record_trace: bool,
}

impl SimWorld {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            now,
            servers: BTreeMap::new(),
            writers: Vec::new(),
            conns: BTreeMap::new(),
            answered_violations: Vec::new(),
            output_trace: Vec::new(),
            record_trace: false,
        }
    }

    pub(super) fn fork(&self) -> Self {
        Self {
            now: self.now,
            servers: self.servers.clone(),
            writers: self.writers.iter().map(SimWriter::fork).collect(),
            conns: self.conns.clone(),
            answered_violations: self.answered_violations.clone(),
            output_trace: Vec::new(),
            record_trace: self.record_trace,
        }
    }

    fn add_server(&mut self, srv: SimServer) {
        self.servers.insert(srv.addr, srv);
    }

    pub(super) fn add_writer(
        &mut self,
        write_addr: SocketAddr,
        default_ref: Arc<Referral>,
        jitter: RetryJitter,
        max_queue: usize,
    ) -> usize {
        let default_addrs: Vec<SocketAddr> =
            default_ref.addrs.iter().map(|(a, _)| *a).collect();
        let default_path = default_ref.path.clone();
        let mut ever_referred = BTreeMap::new();
        ever_referred.insert(
            (default_path.clone(), false),
            default_addrs.iter().copied().collect(),
        );
        let core = Core::new(default_ref, jitter, max_queue);
        let idx = self.writers.len();
        self.writers.push(SimWriter {
            core,
            write_addr,
            default_addrs,
            default_path,
            values: BTreeMap::new(),
            defaults: BTreeMap::new(),
            reported: BTreeMap::new(),
            pending_sends: BTreeMap::new(),
            pending_clears: BTreeSet::new(),
            answered_reqs: BTreeSet::new(),
            server_referrals: BTreeMap::new(),
            ever_referred,
            may_have_published: BTreeMap::new(),
            cut_off_holders: BTreeMap::new(),
        });
        idx
    }

    pub(super) fn server_reachable(&self, addr: SocketAddr) -> bool {
        self.servers.get(&addr).is_some_and(SimServer::is_reachable)
    }

    fn apply_outputs(&mut self, w_idx: usize, outputs: Vec<Output>) {
        for out in outputs {
            if self.record_trace {
                let srv = match &out {
                    Output::Close { con }
                    | Output::Send { con, .. }
                    | Output::Republish { con, .. } => {
                        self.conns.get(con).map(|c| c.server)
                    }
                    _ => None,
                };
                self.output_trace.push(format_output(w_idx, srv, &out));
            }
            match out {
                Output::Open { con, addr, auth: _ } => {
                    self.conns.insert(
                        con,
                        SimConn {
                            con,
                            writer: w_idx,
                            server: addr,
                            phase: ConnPhase::Connecting,
                            to_server: VecDeque::new(),
                            to_client: VecDeque::new(),
                        },
                    );
                }
                Output::Close { con } => {
                    self.conns.remove(&con);
                }
                Output::Send { con, op, batch } => {
                    let msgs: Vec<(u64, ToWrite)> = batch.iter().cloned().collect();
                    if let Some(srv) = self.conns.get(&con).map(|c| c.server) {
                        self.excuse_removals_sent(w_idx, srv, &msgs);
                    }
                    if let Some(c) = self.conns.get_mut(&con) {
                        let srv = c.server;
                        let w = &mut self.writers[w_idx];
                        for (_, m) in &msgs {
                            if PubKey::is_publish(m)
                                && let Some(k) = PubKey::from_write(m)
                            {
                                w.may_have_published
                                    .entry(srv)
                                    .or_default()
                                    .insert(k, None);
                            }
                        }
                        if c.phase == ConnPhase::Open {
                            c.to_server.push_back(ToServerMsg::Batch { op, batch: msgs });
                        }
                    }
                }
                Output::Republish { con, op, prefix, entries } => {
                    let prefix_vec: Vec<ToWrite> = prefix.iter().cloned().collect();
                    let entries_vec: Vec<(PubKey, u64, ToWrite)> =
                        entries.iter().cloned().collect();
                    if let Some(srv) = self.conns.get(&con).map(|c| c.server)
                        && !prefix_vec.is_empty()
                    {
                        let prefix_msgs: Vec<(u64, ToWrite)> =
                            prefix_vec.iter().cloned().map(|m| (0, m)).collect();
                        self.excuse_removals_sent(w_idx, srv, &prefix_msgs);
                    }
                    if let Some(c) = self.conns.get_mut(&con) {
                        let srv = c.server;
                        let w = &mut self.writers[w_idx];
                        for (key, _, _) in &entries_vec {
                            w.may_have_published
                                .entry(srv)
                                .or_default()
                                .insert(key.clone(), None);
                        }
                        if c.phase == ConnPhase::Open {
                            c.to_server.push_back(ToServerMsg::RepublishSent {
                                op,
                                prefix: prefix_vec,
                                entries: entries_vec,
                            });
                        }
                    }
                }
                Output::FinishSend { req, result } => {
                    self.check_finish_send(w_idx, req, &result);
                }
                Output::FinishClear { req, result: _ } => {
                    let w = &mut self.writers[w_idx];
                    if !w.pending_clears.remove(&req) {
                        self.answered_violations.push(format!(
                            "writer {w_idx}: FinishClear for unknown/duplicate req {req:?}"
                        ));
                    } else if !w.answered_reqs.insert(req) {
                        self.answered_violations.push(format!(
                            "writer {w_idx}: FinishClear answered twice for req {req:?}"
                        ));
                    }
                }
                Output::Report(mut events) => {
                    let w = &mut self.writers[w_idx];
                    for ev in events.drain(..) {
                        if ev.errors.is_empty() {
                            w.reported.remove(&ev.path);
                        } else {
                            w.reported.insert(ev.path, ev.errors);
                        }
                    }
                }
            }
        }
    }

    fn check_finish_send(
        &mut self,
        w_idx: usize,
        req: ReqId,
        result: &Result<GPooled<Vec<FromWrite>>>,
    ) {
        let pending = {
            let w = &mut self.writers[w_idx];
            let p = w.pending_sends.remove(&req);
            if p.is_none() {
                self.answered_violations.push(format!(
                    "writer {w_idx}: FinishSend for unknown/duplicate req {req:?}"
                ));
                return;
            }
            if !w.answered_reqs.insert(req) {
                self.answered_violations.push(format!(
                    "writer {w_idx}: FinishSend answered twice for req {req:?}"
                ));
                return;
            }
            p.unwrap()
        };
        if result.is_err() && pending.all_publish_valid && !pending.publishes.is_empty() {
            let w = &self.writers[w_idx];
            let mut all_accepted = true;
            for key in &pending.publishes {
                if !w.publishes(&key.path, key.kind) {
                    all_accepted = false;
                    break;
                }
                let walk = self.walk_referrals(w_idx, &key.path);
                let accepting_keepers: Vec<SocketAddr> = walk
                    .keepers
                    .iter()
                    .copied()
                    .filter(|k| {
                        !self.servers[k]
                            .is_denied(&key.path, key.kind == PubKind::Default)
                    })
                    .collect();
                let accepted_set = pending.accepted_by.get(key);
                if accepting_keepers.is_empty()
                    || !accepting_keepers.iter().all(|k| {
                        accepted_set.is_some_and(|s| s.contains(k))
                            && self.servers[k].lists(w.write_addr, &key.path, key.kind)
                    })
                {
                    all_accepted = false;
                    break;
                }
            }
            if all_accepted {
                let details: Vec<_> = pending
                    .publishes
                    .iter()
                    .map(|k| {
                        let wk = self.walk_referrals(w_idx, &k.path);
                        let grp = w
                            .core
                            .desired
                            .get(k)
                            .map(|m| w.core.groups[&m.group].target.clone());
                        (k.clone(), wk.keepers, grp)
                    })
                    .collect();
                self.answered_violations.push(format!(
                    "writer {w_idx}: FinishSend returned Err({:?}) even though every keeper accepted {details:?} (conns={:?})",
                    result.as_ref().unwrap_err(),
                    self.conns.values().map(|c| (c.writer, c.server, &c.phase)).collect::<Vec<_>>(),
                ));
            }
        }
    }

    pub(super) fn step_core(&mut self, w_idx: usize, input: Input) {
        let before: Option<BTreeMap<PubKey, Target>> = self.record_trace.then(|| {
            let core = &self.writers[w_idx].core;
            core.desired
                .iter()
                .map(|(k, m)| (k.clone(), core.groups[&m.group].target.clone()))
                .collect()
        });
        let mut out = Vec::new();
        self.writers[w_idx].core.step(self.now, input, &mut out);
        if let Some(before) = before {
            let core = &self.writers[w_idx].core;
            let after: BTreeMap<PubKey, Target> = core
                .desired
                .iter()
                .map(|(k, m)| (k.clone(), core.groups[&m.group].target.clone()))
                .collect();
            for (k, t) in &after {
                if before.get(k) != Some(t) {
                    self.output_trace.push(format!(
                        "  GRP w{w_idx} {:?} {}: {:?} -> {:?}",
                        k.kind,
                        k.path,
                        before.get(k),
                        t
                    ));
                }
            }
        }
        self.apply_outputs(w_idx, out);
        if !self.writers[w_idx].cut_off_holders.is_empty() {
            let queued_removals: Vec<(SocketAddr, Vec<(u64, ToWrite)>)> = self.writers
                [w_idx]
                .core
                .members
                .iter()
                .filter_map(|(&srv, con)| {
                    if con.queued.is_empty() {
                        return None;
                    }
                    let msgs: Vec<(u64, ToWrite)> = con
                        .queued
                        .iter()
                        .flat_map(|q| q.batch.iter())
                        .filter(|(_, m)| {
                            matches!(m, ToWrite::Clear) || PubKey::is_unpublish(m)
                        })
                        .cloned()
                        .collect();
                    (!msgs.is_empty()).then_some((srv, msgs))
                })
                .collect();
            for (srv, msgs) in queued_removals {
                self.excuse_removals_sent(w_idx, srv, &msgs);
            }
        }
    }

    pub(super) fn send(&mut self, w_idx: usize, batch: Vec<ToWrite>) -> ReqId {
        let req = ReqId::new();
        let now = self.now;
        let mut publishes = Vec::new();
        let mut all_publish_valid = true;
        {
            let w = &mut self.writers[w_idx];
            for msg in &batch {
                match msg {
                    ToWrite::Publish(p) => {
                        if !Path::is_absolute(&**p) {
                            all_publish_valid = false;
                        }
                        w.values.entry(p.clone()).or_insert(None);
                        publishes.push(PubKey { path: p.clone(), kind: PubKind::Val });
                        for map in w.may_have_published.values_mut() {
                            if let Some(slot) = map
                                .get_mut(&PubKey { path: p.clone(), kind: PubKind::Val })
                            {
                                *slot = None;
                            }
                        }
                    }
                    ToWrite::PublishWithFlags(p, f) => {
                        if !Path::is_absolute(&**p) {
                            all_publish_valid = false;
                        }
                        w.values.insert(p.clone(), Some(*f));
                        publishes.push(PubKey { path: p.clone(), kind: PubKind::Val });
                        for map in w.may_have_published.values_mut() {
                            if let Some(slot) = map
                                .get_mut(&PubKey { path: p.clone(), kind: PubKind::Val })
                            {
                                *slot = None;
                            }
                        }
                    }
                    ToWrite::PublishDefault(p) => {
                        if !Path::is_absolute(&**p) {
                            all_publish_valid = false;
                        }
                        w.defaults.entry(p.clone()).or_insert(None);
                        publishes
                            .push(PubKey { path: p.clone(), kind: PubKind::Default });
                        for map in w.may_have_published.values_mut() {
                            if let Some(slot) = map.get_mut(&PubKey {
                                path: p.clone(),
                                kind: PubKind::Default,
                            }) {
                                *slot = None;
                            }
                        }
                    }
                    ToWrite::PublishDefaultWithFlags(p, f) => {
                        if !Path::is_absolute(&**p) {
                            all_publish_valid = false;
                        }
                        w.defaults.insert(p.clone(), Some(*f));
                        publishes
                            .push(PubKey { path: p.clone(), kind: PubKind::Default });
                        for map in w.may_have_published.values_mut() {
                            if let Some(slot) = map.get_mut(&PubKey {
                                path: p.clone(),
                                kind: PubKind::Default,
                            }) {
                                *slot = None;
                            }
                        }
                    }
                    ToWrite::Unpublish(p) => {
                        all_publish_valid = false;
                        w.values.remove(p);
                        let key = PubKey { path: p.clone(), kind: PubKind::Val };
                        w.cut_off_holders.remove(&key);
                        for map in w.may_have_published.values_mut() {
                            if let Some(slot) = map.get_mut(&key)
                                && slot.is_none()
                            {
                                *slot = Some(now);
                            }
                        }
                    }
                    ToWrite::UnpublishDefault(p) => {
                        all_publish_valid = false;
                        w.defaults.remove(p);
                        let key = PubKey { path: p.clone(), kind: PubKind::Default };
                        w.cut_off_holders.remove(&key);
                        for map in w.may_have_published.values_mut() {
                            if let Some(slot) = map.get_mut(&key)
                                && slot.is_none()
                            {
                                *slot = Some(now);
                            }
                        }
                    }
                    ToWrite::Clear => {
                        all_publish_valid = false;
                        w.values.clear();
                        w.defaults.clear();
                        w.cut_off_holders.clear();
                        for map in w.may_have_published.values_mut() {
                            for slot in map.values_mut() {
                                if slot.is_none() {
                                    *slot = Some(now);
                                }
                            }
                        }
                    }
                    ToWrite::Heartbeat => {
                        all_publish_valid = false;
                    }
                }
            }
        }
        let min_seq = self.writers[w_idx].core.next_seq + 1;
        self.writers[w_idx].pending_sends.insert(
            req,
            PendingSend {
                min_seq,
                publishes,
                all_publish_valid,
                accepted_by: BTreeMap::new(),
            },
        );
        let mut pooled = RAWTOWRITEPOOL.take();
        pooled.extend(batch);
        self.step_core(w_idx, Input::Send { req, batch: pooled });
        req
    }

    pub(super) fn clear(&mut self, w_idx: usize) -> ReqId {
        let req = ReqId::new();
        let now = self.now;
        {
            let w = &mut self.writers[w_idx];
            w.values.clear();
            w.defaults.clear();
            w.cut_off_holders.clear();
            for map in w.may_have_published.values_mut() {
                for slot in map.values_mut() {
                    if slot.is_none() {
                        *slot = Some(now);
                    }
                }
            }
            w.pending_clears.insert(req);
        }
        self.step_core(w_idx, Input::Clear { req });
        req
    }

    pub(super) fn set_default(&mut self, w_idx: usize, new_ref: Arc<Referral>) {
        let w = &mut self.writers[w_idx];
        w.default_addrs = new_ref.addrs.iter().map(|(a, _)| *a).collect();
        w.default_path = new_ref.path.clone();
        w.cut_off_holders.clear();
        w.ever_referred
            .entry((w.default_path.clone(), false))
            .or_default()
            .extend(w.default_addrs.iter().copied());
        self.step_core(w_idx, Input::Default(new_ref));
    }

    /// Kill a publisher and start a fresh one at the same `write_addr` (keeping
    /// all servers' state intact, just like an anonymous publisher crash/restart).
    pub(super) fn restart_publisher(
        &mut self,
        w_idx: usize,
        default_ref: Arc<Referral>,
        jitter: RetryJitter,
        max_queue: usize,
    ) {
        let dead_cons: Vec<ConId> = self
            .conns
            .iter()
            .filter(|(_, c)| c.writer == w_idx)
            .map(|(id, _)| *id)
            .collect();
        for id in dead_cons {
            self.conns.remove(&id);
        }
        let write_addr = self.writers[w_idx].write_addr;
        let default_addrs: Vec<SocketAddr> =
            default_ref.addrs.iter().map(|(a, _)| *a).collect();
        let default_path = default_ref.path.clone();
        let mut ever_referred = BTreeMap::new();
        ever_referred.insert(
            (default_path.clone(), false),
            default_addrs.iter().copied().collect(),
        );
        self.writers[w_idx] = SimWriter {
            core: Core::new(default_ref, jitter, max_queue),
            write_addr,
            default_addrs,
            default_path,
            values: BTreeMap::new(),
            defaults: BTreeMap::new(),
            reported: BTreeMap::new(),
            pending_sends: BTreeMap::new(),
            pending_clears: BTreeSet::new(),
            answered_reqs: BTreeSet::new(),
            server_referrals: BTreeMap::new(),
            ever_referred,
            may_have_published: BTreeMap::new(),
            cut_off_holders: BTreeMap::new(),
        };
    }

    fn kill_conns_for_server(&mut self, server: SocketAddr) {
        for c in self.conns.values_mut() {
            if c.server == server && c.phase != ConnPhase::Closing {
                c.phase = ConnPhase::Closing;
                c.to_server.clear();
                c.to_client.push_back(ToClientMsg::Lost {
                    reason: PublishError::ResolverUnreachable,
                });
            }
        }
    }

    fn kill_conns_for_writer_server(
        &mut self,
        w_idx: usize,
        server: SocketAddr,
        except: ConId,
    ) {
        for c in self.conns.values_mut() {
            if c.writer == w_idx
                && c.server == server
                && c.con != except
                && c.phase != ConnPhase::Closing
            {
                c.phase = ConnPhase::Closing;
                c.to_server.clear();
                c.to_client.push_back(ToClientMsg::Lost {
                    reason: PublishError::ResolverUnreachable,
                });
            }
        }
    }

    /// The client may take a path off `srv` as long as it hasn't been told that a whole
    /// cluster on the way there is down.
    fn excuse_removals_sent(
        &mut self,
        w_idx: usize,
        srv: SocketAddr,
        msgs: &[(u64, ToWrite)],
    ) {
        let clears = msgs.iter().any(|(_, m)| matches!(m, ToWrite::Clear));
        let mut removed: Vec<PubKey> = self.writers[w_idx]
            .cut_off_holders
            .iter()
            .filter(|(k, hs)| {
                hs.contains(&srv)
                    && (clears
                        || msgs.iter().any(|(_, m)| {
                            PubKey::is_unpublish(m)
                                && PubKey::from_write(m).as_ref() == Some(*k)
                        }))
            })
            .map(|(k, _)| k.clone())
            .collect();
        for key in removed.drain(..) {
            let told = self.writers[w_idx].told_cut_off(&key.path)
                && self.walk_referrals(w_idx, &key.path).behind_cut_off.contains(&srv);
            if !told && let Some(hs) = self.writers[w_idx].cut_off_holders.get_mut(&key) {
                hs.remove(&srv);
                if hs.is_empty() {
                    self.writers[w_idx].cut_off_holders.remove(&key);
                }
            }
        }
    }

    fn prune_cut_off_holders_before_down(&mut self) {
        for w_idx in 0..self.writers.len() {
            let keys: Vec<PubKey> =
                self.writers[w_idx].cut_off_holders.keys().cloned().collect();
            for key in keys {
                let walk = self.walk_referrals(w_idx, &key.path);
                if !walk.cut_off
                    && let Some(hs) = self.writers[w_idx].cut_off_holders.get_mut(&key)
                {
                    hs.retain(|h| walk.keepers.contains(h));
                    if hs.is_empty() {
                        self.writers[w_idx].cut_off_holders.remove(&key);
                    }
                }
            }
        }
    }

    fn prune_cut_off_holders_on_down(&mut self) {
        for w_idx in 0..self.writers.len() {
            let keys: Vec<PubKey> =
                self.writers[w_idx].cut_off_holders.keys().cloned().collect();
            for key in keys {
                let walk = self.walk_referrals(w_idx, &key.path);
                if !walk.cut_off {
                    continue;
                }
                let is_def = key.kind == PubKind::Default;
                let any_reachable_behind =
                    self.writers[w_idx].cut_off_holders.get(&key).is_some_and(|hs| {
                        hs.iter().any(|&h| {
                            walk.behind_cut_off.contains(&h)
                                && self.server_reachable(h)
                                && self.servers.get(&h).is_some_and(|s| {
                                    s.check_referral(&key.path).is_none()
                                        && !s.is_denied(&key.path, is_def)
                                })
                        })
                    });
                if !any_reachable_behind
                    && let Some(hs) = self.writers[w_idx].cut_off_holders.get_mut(&key)
                {
                    hs.retain(|h| !walk.behind_cut_off.contains(h));
                    if hs.is_empty() {
                        self.writers[w_idx].cut_off_holders.remove(&key);
                    }
                }
            }
        }
    }

    pub(super) fn stop_server(&mut self, addr: SocketAddr) {
        self.prune_cut_off_holders_before_down();
        if let Some(s) = self.servers.get_mut(&addr) {
            s.stop();
        }
        for w in self.writers.iter_mut() {
            w.cut_off_holders.retain(|_, hs| {
                hs.remove(&addr);
                !hs.is_empty()
            });
        }
        self.kill_conns_for_server(addr);
        self.prune_cut_off_holders_on_down();
    }

    pub(super) fn start_server(
        &mut self,
        addr: SocketAddr,
        parent: Option<Referral>,
        children: BTreeMap<Path, Referral>,
        writer_ttl: Duration,
    ) {
        self.kill_conns_for_server(addr);
        if let Some(s) = self.servers.get_mut(&addr) {
            s.start(parent, children, writer_ttl);
        } else {
            let mut s =
                SimServer::new(addr, parent.clone(), children.clone(), writer_ttl);
            s.start(parent, children, writer_ttl);
            self.servers.insert(addr, s);
        }
        self.prune_cut_off_holders_before_down();
        for w in self.writers.iter_mut() {
            w.cut_off_holders.retain(|key, hs| {
                let is_def = key.kind == PubKind::Default;
                if self.servers.get(&addr).is_some_and(|s| {
                    s.check_referral(&key.path).is_some()
                        || s.is_denied(&key.path, is_def)
                }) {
                    hs.remove(&addr);
                }
                !hs.is_empty()
            });
        }
    }

    pub(super) fn reload_server(
        &mut self,
        addr: SocketAddr,
        parent: Option<Referral>,
        children: &BTreeMap<Path, Referral>,
    ) {
        if let Some(s) = self.servers.get_mut(&addr) {
            s.reload(parent, children);
        }
        self.prune_cut_off_holders_before_down();
    }

    pub(super) fn set_link(&mut self, addr: SocketAddr, cut: bool) {
        if cut {
            self.prune_cut_off_holders_before_down();
        }
        if let Some(s) = self.servers.get_mut(&addr) {
            s.link_cut = cut;
        }
        if cut {
            self.kill_conns_for_server(addr);
            self.prune_cut_off_holders_on_down();
        }
    }

    /// Complete connection handshake for a `Connecting` socket.
    pub(super) fn step_connect(&mut self, con_id: ConId) -> bool {
        let Some((w_idx, srv_addr)) = self.conns.get(&con_id).and_then(|c| {
            (c.phase == ConnPhase::Connecting).then_some((c.writer, c.server))
        }) else {
            return false;
        };
        if self.server_reachable(srv_addr) {
            let write_addr = self.writers[w_idx].write_addr;
            let srv = self.servers.get_mut(&srv_addr).unwrap();
            let (ttl, ttl_expired) =
                srv.hello(self.now, write_addr, PublisherPriority::Normal);
            let mount = Some(srv.mount());
            // Mirror `ClinfosInner::insert`: a new hello from the same publisher
            // stops the previous write connection on this server.
            self.kill_conns_for_writer_server(w_idx, srv_addr, con_id);
            let c = self.conns.get_mut(&con_id).unwrap();
            c.phase = ConnPhase::Open;
            c.to_client.push_back(ToClientMsg::Connected { ttl, ttl_expired, mount });
        } else {
            let c = self.conns.get_mut(&con_id).unwrap();
            c.phase = ConnPhase::Closing;
            c.to_client.push_back(ToClientMsg::Lost {
                reason: PublishError::ResolverUnreachable,
            });
        }
        true
    }

    /// Deliver the next client->server message on `con_id` to `SimServer`.
    pub(super) fn step_deliver_to_server(&mut self, con_id: ConId) -> bool {
        let ready = self
            .conns
            .get(&con_id)
            .is_some_and(|c| c.phase == ConnPhase::Open && !c.to_server.is_empty());
        if !ready {
            return false;
        }
        let (w_idx, srv_addr, msg) = {
            let c = self.conns.get_mut(&con_id).unwrap();
            (c.writer, c.server, c.to_server.pop_front().unwrap())
        };
        if !self.server_reachable(srv_addr) {
            let c = self.conns.get_mut(&con_id).unwrap();
            c.phase = ConnPhase::Closing;
            c.to_server.clear();
            c.to_client.push_back(ToClientMsg::Lost {
                reason: PublishError::ResolverUnreachable,
            });
            return true;
        }
        let write_addr = self.writers[w_idx].write_addr;
        match msg {
            ToServerMsg::Batch { op, batch } => {
                let srv = self.servers.get_mut(&srv_addr).unwrap();
                let server_gen = srv.config_gen;
                let wire: Vec<ToWrite> = batch.iter().map(|(_, m)| m.clone()).collect();
                match srv.handle_batch(self.now, write_addr, &wire) {
                    None => {
                        let c = self.conns.get_mut(&con_id).unwrap();
                        c.phase = ConnPhase::Closing;
                        c.to_server.clear();
                        c.to_client.push_back(ToClientMsg::Lost {
                            reason: PublishError::ResolverUnreachable,
                        });
                    }
                    Some(replies) => {
                        self.conns.get_mut(&con_id).unwrap().to_client.push_back(
                            ToClientMsg::Replies { op, sent: batch, replies, server_gen },
                        );
                    }
                }
            }
            ToServerMsg::RepublishSent { op, prefix, entries } => {
                let mut wire = Vec::with_capacity(prefix.len() + entries.len());
                wire.extend(prefix.iter().cloned());
                wire.extend(entries.iter().map(|(_, _, m)| m.clone()));
                if wire.is_empty() {
                    let server_gen = self.servers[&srv_addr].config_gen;
                    self.conns.get_mut(&con_id).unwrap().to_client.push_back(
                        ToClientMsg::RepublishReplies {
                            op,
                            prefix,
                            prefix_replies: Vec::new(),
                            sent_keys: Vec::new(),
                            replies: Vec::new(),
                            accepted: false,
                            complete: true,
                            server_gen,
                        },
                    );
                    return true;
                }
                let srv = self.servers.get_mut(&srv_addr).unwrap();
                let server_gen = srv.config_gen;
                match srv.handle_batch(self.now, write_addr, &wire) {
                    None => {
                        let c = self.conns.get_mut(&con_id).unwrap();
                        c.phase = ConnPhase::Closing;
                        c.to_server.clear();
                        c.to_client.push_back(ToClientMsg::Lost {
                            reason: PublishError::ResolverUnreachable,
                        });
                    }
                    Some(mut raw) => {
                        let rest = raw.split_off(prefix.len());
                        let prefix_replies = raw;
                        let mut sent_keys = Vec::with_capacity(entries.len());
                        let mut replies = Vec::new();
                        let mut accepted = false;
                        for ((key, seq, _), r) in entries.into_iter().zip(rest) {
                            sent_keys.push(key.clone());
                            if matches!(r, FromWrite::Published) {
                                accepted = true;
                            } else {
                                replies.push((key, seq, r));
                            }
                        }
                        self.conns.get_mut(&con_id).unwrap().to_client.push_back(
                            ToClientMsg::RepublishReplies {
                                op,
                                prefix,
                                prefix_replies,
                                sent_keys,
                                replies,
                                accepted,
                                complete: true,
                                server_gen,
                            },
                        );
                    }
                }
            }
        }
        true
    }

    fn record_client_referral(
        &mut self,
        w_idx: usize,
        srv_addr: SocketAddr,
        r: &Referral,
        path: Option<&Path>,
        server_gen: u64,
    ) {
        let mount =
            self.writers[w_idx].core.members.get(&srv_addr).and_then(|c| c.mount.clone());
        let is_parent = match (&mount, path) {
            (Some(m), Some(p)) if &**m != "/" && !Path::is_parent(m, p) => true,
            (Some(m), None) if &**m != "/" && &*r.path == "/" => true,
            _ => path.is_some_and(|p| !Path::is_parent(&r.path, p)),
        };
        let scope_prefix = if is_parent {
            mount.unwrap_or_else(|| r.path.clone())
        } else {
            r.path.clone()
        };
        let exp = r.ttl.map(|ttl| self.now + Duration::from_secs(ttl as u64));
        let targets: Vec<SocketAddr> = r.addrs.iter().map(|(a, _)| *a).collect();
        self.writers[w_idx]
            .ever_referred
            .entry((scope_prefix.clone(), is_parent))
            .or_default()
            .extend(targets.iter().copied());
        self.writers[w_idx]
            .server_referrals
            .entry(srv_addr)
            .or_default()
            .insert((scope_prefix, is_parent), (targets, exp, server_gen));
    }

    fn record_confirmed_removal(
        &mut self,
        w_idx: usize,
        srv_addr: SocketAddr,
        msg: &ToWrite,
        reply: &FromWrite,
    ) {
        match msg {
            ToWrite::Clear => {
                if matches!(reply, FromWrite::Unpublished | FromWrite::Referral(_)) {
                    self.writers[w_idx].may_have_published.remove(&srv_addr);
                    let keys: Vec<PubKey> = self.writers[w_idx]
                        .cut_off_holders
                        .iter()
                        .filter_map(|(k, hs)| hs.contains(&srv_addr).then(|| k.clone()))
                        .collect();
                    for k in keys {
                        let walk = self.walk_referrals(w_idx, &k.path);
                        if !walk.cut_off || !walk.behind_cut_off.contains(&srv_addr) {
                            if let Some(hs) =
                                self.writers[w_idx].cut_off_holders.get_mut(&k)
                            {
                                hs.remove(&srv_addr);
                                if hs.is_empty() {
                                    self.writers[w_idx].cut_off_holders.remove(&k);
                                }
                            }
                        }
                    }
                }
            }
            ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                if matches!(reply, FromWrite::Unpublished | FromWrite::Referral(_))
                    && let Some(key) = PubKey::from_write(msg)
                {
                    if let Some(map) =
                        self.writers[w_idx].may_have_published.get_mut(&srv_addr)
                    {
                        map.remove(&key);
                        if map.is_empty() {
                            self.writers[w_idx].may_have_published.remove(&srv_addr);
                        }
                    }
                    if self.writers[w_idx]
                        .cut_off_holders
                        .get(&key)
                        .is_some_and(|hs| hs.contains(&srv_addr))
                    {
                        let walk = self.walk_referrals(w_idx, &key.path);
                        if !walk.cut_off || !walk.behind_cut_off.contains(&srv_addr) {
                            if let Some(hs) =
                                self.writers[w_idx].cut_off_holders.get_mut(&key)
                            {
                                hs.remove(&srv_addr);
                                if hs.is_empty() {
                                    self.writers[w_idx].cut_off_holders.remove(&key);
                                }
                            }
                        }
                    }
                }
            }
            _ => {
                if matches!(reply, FromWrite::Referral(_) | FromWrite::Denied)
                    && let Some(key) = PubKey::from_write(msg)
                {
                    let w = &mut self.writers[w_idx];
                    if let Some(map) = w.may_have_published.get_mut(&srv_addr) {
                        map.remove(&key);
                        if map.is_empty() {
                            w.may_have_published.remove(&srv_addr);
                        }
                    }
                    if let Some(hs) = w.cut_off_holders.get_mut(&key) {
                        hs.remove(&srv_addr);
                        if hs.is_empty() {
                            w.cut_off_holders.remove(&key);
                        }
                    }
                }
            }
        }
    }

    /// Deliver the next server->client message on `con_id` to `Core::step`.
    pub(super) fn step_deliver_to_client(&mut self, con_id: ConId) -> bool {
        let Some((w_idx, srv_addr, msg)) = self
            .conns
            .get_mut(&con_id)
            .and_then(|c| c.to_client.pop_front().map(|m| (c.writer, c.server, m)))
        else {
            return false;
        };
        match msg {
            ToClientMsg::Connected { ttl, ttl_expired, mount } => {
                if self.record_trace {
                    self.output_trace.push(format!(
                        "  <- w{w_idx}@{srv_addr} Connected(expired={ttl_expired}, mount={mount:?})"
                    ));
                }
                if ttl_expired {
                    self.writers[w_idx].server_referrals.remove(&srv_addr);
                    self.writers[w_idx].may_have_published.remove(&srv_addr);
                } else if let Some(map) =
                    self.writers[w_idx].may_have_published.get_mut(&srv_addr)
                {
                    let now = self.now;
                    for slot in map.values_mut() {
                        if slot.is_some() {
                            *slot = Some(now);
                        }
                    }
                }
                self.step_core(
                    w_idx,
                    Input::Connected { con: con_id, ttl, ttl_expired, mount },
                );
            }
            ToClientMsg::Replies { op, sent, replies, server_gen } => {
                if self.record_trace {
                    self.output_trace
                        .push(format!("  <- w{w_idx}@{srv_addr} Replies({replies:?})"));
                }
                let non_hb =
                    sent.iter().filter(|(_, m)| !matches!(m, ToWrite::Heartbeat));
                for ((seq, m), r) in non_hb.zip(replies.iter()) {
                    if let FromWrite::Referral(ref_r) = r {
                        let p = PubKey::from_write(m).map(|k| k.path);
                        self.record_client_referral(
                            w_idx,
                            srv_addr,
                            ref_r,
                            p.as_ref(),
                            server_gen,
                        );
                    }
                    if PubKey::is_publish(m)
                        && matches!(r, FromWrite::Published)
                        && let Some(k) = PubKey::from_write(m)
                    {
                        let cut_off = self.walk_referrals(w_idx, &k.path).cut_off;
                        let write_addr = self.writers[w_idx].write_addr;
                        let still_listed = self.servers.get(&srv_addr).is_some_and(|s| {
                            s.up && s.lists(write_addr, &k.path, k.kind)
                        });
                        let w = &mut self.writers[w_idx];
                        for p in w.pending_sends.values_mut() {
                            if *seq >= p.min_seq && p.publishes.contains(&k) {
                                p.accepted_by
                                    .entry(k.clone())
                                    .or_default()
                                    .insert(srv_addr);
                            }
                        }
                        let status = if w.publishes(&k.path, k.kind) {
                            if !cut_off
                                && still_listed
                                && w.core.desired_seq(&k) == Some(*seq)
                            {
                                w.cut_off_holders
                                    .entry(k.clone())
                                    .or_default()
                                    .insert(srv_addr);
                            }
                            None
                        } else {
                            Some(self.now)
                        };
                        w.may_have_published
                            .entry(srv_addr)
                            .or_default()
                            .insert(k, status);
                    } else {
                        self.record_confirmed_removal(w_idx, srv_addr, m, r);
                    }
                }
                let mut pooled = RAWFROMWRITEPOOL.take();
                pooled.extend(replies);
                self.step_core(
                    w_idx,
                    Input::Replies { con: con_id, op, replies: pooled },
                );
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
            } => {
                if self.record_trace {
                    self.output_trace.push(format!(
                        "  <- w{w_idx}@{srv_addr} RepublishReplies(prefix={prefix_replies:?}, replies={replies:?}, acc={accepted}, complete={complete})"
                    ));
                }
                for (m, r) in prefix.iter().zip(prefix_replies.iter()) {
                    if let FromWrite::Referral(ref_r) = r {
                        let p = PubKey::from_write(m).map(|k| k.path);
                        self.record_client_referral(
                            w_idx,
                            srv_addr,
                            ref_r,
                            p.as_ref(),
                            server_gen,
                        );
                    }
                    self.record_confirmed_removal(w_idx, srv_addr, m, r);
                }
                // Entries in `sent_keys` were sent AFTER `prefix` (including any `Clear`).
                let now = self.now;
                let mut record_repub_holders: Vec<PubKey> = Vec::new();
                let write_addr = self.writers[w_idx].write_addr;
                if complete {
                    for key in &sent_keys {
                        if self.writers[w_idx].publishes(&key.path, key.kind)
                            && self.servers.get(&srv_addr).is_some_and(|s| {
                                s.up && s.lists(write_addr, &key.path, key.kind)
                            })
                            && !replies.iter().any(|(rk, _, rr)| {
                                rk == key && !matches!(rr, FromWrite::Published)
                            })
                            && !self.walk_referrals(w_idx, &key.path).cut_off
                        {
                            record_repub_holders.push(key.clone());
                        }
                    }
                }
                {
                    let w = &mut self.writers[w_idx];
                    for key in record_repub_holders {
                        w.cut_off_holders.entry(key).or_default().insert(srv_addr);
                    }
                    for key in &sent_keys {
                        let status = if w.publishes(&key.path, key.kind) {
                            None
                        } else {
                            Some(now)
                        };
                        w.may_have_published
                            .entry(srv_addr)
                            .or_default()
                            .insert(key.clone(), status);
                    }
                }
                for (key, _, r) in replies.iter() {
                    if let FromWrite::Referral(ref_r) = r {
                        self.record_client_referral(
                            w_idx,
                            srv_addr,
                            ref_r,
                            Some(&key.path),
                            server_gen,
                        );
                    }
                    if matches!(r, FromWrite::Referral(_) | FromWrite::Denied) {
                        let w = &mut self.writers[w_idx];
                        if let Some(map) = w.may_have_published.get_mut(&srv_addr) {
                            map.remove(key);
                            if map.is_empty() {
                                w.may_have_published.remove(&srv_addr);
                            }
                        }
                        if let Some(hs) = w.cut_off_holders.get_mut(key) {
                            hs.remove(&srv_addr);
                            if hs.is_empty() {
                                w.cut_off_holders.remove(key);
                            }
                        }
                    }
                }
                let mut pp = RAWFROMWRITEPOOL.take();
                pp.extend(prefix_replies);
                let mut pr = REPUBLISH_REPLIES.take();
                pr.extend(replies);
                self.step_core(
                    w_idx,
                    Input::RepublishReplies {
                        con: con_id,
                        op,
                        prefix_replies: pp,
                        replies: pr,
                        accepted,
                        complete,
                    },
                );
            }
            ToClientMsg::Lost { reason } => {
                if self.record_trace {
                    self.output_trace
                        .push(format!("  <- w{w_idx}@{srv_addr} Lost({reason:?})"));
                }
                // Delivering Lost for a reachable server (a transient socket drop)
                // makes Core view it as Failed even though SimServer still sees it as up,
                // which can legitimately end a cut-off or drop a disagreeing sibling.
                if self.server_reachable(srv_addr) {
                    let w = &mut self.writers[w_idx];
                    if w.server_referrals.get(&srv_addr).is_some_and(|m| !m.is_empty()) {
                        w.cut_off_holders.clear();
                    } else {
                        w.cut_off_holders.retain(|_, hs| {
                            hs.remove(&srv_addr);
                            !hs.is_empty()
                        });
                    }
                }
                self.conns.remove(&con_id);
                self.step_core(w_idx, Input::Lost { con: con_id, reason });
            }
        }
        true
    }

    /// Fault: drop an active connection (optionally losing unread replies/requests,
    /// or delivering a partial republish prefix before `Lost`).
    pub(super) fn fault_drop_conn(
        &mut self,
        con_id: ConId,
        partial_republish: bool,
    ) -> bool {
        let Some((_w_idx, _srv_addr)) = self.conns.get(&con_id).and_then(|c| {
            (c.phase != ConnPhase::Closing).then_some((c.writer, c.server))
        }) else {
            return false;
        };
        let c = self.conns.get_mut(&con_id).unwrap();
        c.phase = ConnPhase::Closing;
        c.to_server.clear();
        if partial_republish
            && let Some(ToClientMsg::RepublishReplies {
                op,
                prefix,
                prefix_replies,
                sent_keys,
                mut replies,
                accepted,
                complete: true,
                server_gen,
            }) = c.to_client.pop_front()
        {
            replies.truncate(replies.len() / 2);
            c.to_client.clear();
            c.to_client.push_back(ToClientMsg::RepublishReplies {
                op,
                prefix,
                prefix_replies,
                sent_keys,
                replies,
                accepted,
                complete: false,
                server_gen,
            });
            c.to_client.push_back(ToClientMsg::Lost {
                reason: PublishError::ResolverUnreachable,
            });
        } else {
            c.to_client.clear();
            c.to_client.push_back(ToClientMsg::Lost {
                reason: PublishError::ResolverUnreachable,
            });
        }
        true
    }

    pub(super) fn next_wakeup(&self) -> Option<Instant> {
        let core_min = self.writers.iter().filter_map(|w| w.core.next_wakeup()).min();
        let srv_min = self.servers.values().filter_map(SimServer::next_expiry).min();
        match (core_min, srv_min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub(super) fn advance_time_to(&mut self, target: Instant) {
        if target > self.now {
            self.now = target;
        }
        let srv_addrs: Vec<SocketAddr> = self.servers.keys().copied().collect();
        for addr in srv_addrs {
            let expired = self.servers.get_mut(&addr).unwrap().expire(self.now);
            for pub_addr in expired {
                let w_indices: Vec<usize> = self
                    .writers
                    .iter()
                    .enumerate()
                    .filter(|(_, w)| w.write_addr == pub_addr)
                    .map(|(i, _)| i)
                    .collect();
                for w_idx in w_indices {
                    for c in self.conns.values_mut() {
                        if c.writer == w_idx
                            && c.server == addr
                            && c.phase != ConnPhase::Closing
                        {
                            c.phase = ConnPhase::Closing;
                            c.to_server.clear();
                            c.to_client.push_back(ToClientMsg::Lost {
                                reason: PublishError::ResolverUnreachable,
                            });
                        }
                    }
                }
            }
        }
        for w_idx in 0..self.writers.len() {
            if self.writers[w_idx].core.next_wakeup().is_some_and(|t| t <= self.now) {
                self.step_core(w_idx, Input::Tick);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Oracle: referral walk, settledness, and the 7 properties
    // -----------------------------------------------------------------------

    pub(super) fn walk_referrals(&self, w_idx: usize, path: &Path) -> ReferralWalk {
        let w = &self.writers[w_idx];
        let mut keepers = BTreeSet::new();
        let mut referred_servers = BTreeSet::new();
        let mut behind_cut_off = BTreeSet::new();
        let mut cut_off_clusters: Vec<Vec<SocketAddr>> = Vec::new();
        let mut visited = BTreeSet::new();
        let mut queue: VecDeque<Vec<SocketAddr>> = VecDeque::new();
        let mut leads_to_down = false;
        let mut cut_off = false;
        let mut saw_referral = false;

        queue.push_back(w.default_addrs.clone());
        while let Some(cluster) = queue.pop_front() {
            let mut any_up = false;
            for &addr in &cluster {
                referred_servers.insert(addr);
                if self.server_reachable(addr) {
                    any_up = true;
                } else {
                    leads_to_down = true;
                }
            }
            if !any_up {
                cut_off = true;
                cut_off_clusters.push(cluster);
                continue;
            }
            for addr in cluster {
                if !self.server_reachable(addr) || !visited.insert(addr) {
                    continue;
                }
                match self.servers[&addr].check_referral(path) {
                    None => {
                        keepers.insert(addr);
                    }
                    Some(r) => {
                        saw_referral = true;
                        let next: Vec<SocketAddr> =
                            r.addrs.iter().map(|(a, _)| *a).collect();
                        queue.push_back(next);
                    }
                }
            }
        }
        if !cut_off_clusters.is_empty() {
            let mut bq: VecDeque<Vec<SocketAddr>> = cut_off_clusters.into();
            let mut bvis: BTreeSet<SocketAddr> = visited.clone();
            while let Some(cluster) = bq.pop_front() {
                let any_up = cluster.iter().any(|&a| self.server_reachable(a));
                for u in cluster {
                    if any_up && !self.server_reachable(u) {
                        continue;
                    }
                    if !bvis.insert(u) {
                        continue;
                    }
                    let next_addrs: Option<Vec<SocketAddr>> = if any_up {
                        self.servers[&u]
                            .check_referral(path)
                            .map(|r| r.addrs.iter().map(|(a, _)| *a).collect())
                    } else {
                        w.told_referral(u, path)
                    };
                    if let Some(targets) = next_addrs {
                        for &m in &targets {
                            behind_cut_off.insert(m);
                        }
                        bq.push_back(targets);
                    }
                }
            }
        }
        let cycle = saw_referral && keepers.is_empty() && !cut_off;
        ReferralWalk {
            keepers,
            referred_servers,
            behind_cut_off,
            leads_to_down,
            cut_off,
            cycle,
        }
    }

    pub(super) fn is_settled(&self) -> bool {
        self.first_unsettled::<false>().is_none()
    }

    fn first_unsettled<const FORMAT: bool>(&self) -> Option<CompactString> {
        macro_rules! unsettled {
            ($($arg:tt)*) => {
                return Some(if FORMAT {
                    format_compact!($($arg)*)
                } else {
                    CompactString::const_new("")
                })
            };
        }

        // 1. No request, reply or event is on its way, and no connection is being made.
        for (id, c) in self.conns.iter() {
            if c.phase == ConnPhase::Connecting
                || c.phase == ConnPhase::Closing
                || !c.to_server.is_empty()
                || !c.to_client.is_empty()
            {
                unsettled!(
                    "conn {id:?}(w{}, {}) phase={:?} to_srv={} to_cli={}",
                    c.writer,
                    c.server,
                    c.phase,
                    c.to_server.len(),
                    c.to_client.len()
                );
            }
        }
        for (w_idx, w) in self.writers.iter().enumerate() {
            // 2. No active handshake/republish/in-flight op, and every scheduled
            //    retry is only for servers that are down (or a live cycle).
            for (&addr, con) in w.core.members.iter() {
                if matches!(
                    con.state,
                    ConnState::Opening(_) | ConnState::Republishing { .. }
                ) || con.in_flight_op.is_some()
                    || !con.queued.is_empty()
                    || con.lagged
                {
                    unsettled!(
                        "w{w_idx} member {addr} state={:?} in_flight_op={} queued={} lagged={}",
                        con.state,
                        con.in_flight_op.is_some(),
                        con.queued.len(),
                        con.lagged
                    );
                }
                if con.retry_at.is_some() && self.server_reachable(addr) {
                    unsettled!(
                        "w{w_idx} member {addr} retry_at={:?} (reachable)",
                        con.retry_at.map(|t| t.saturating_duration_since(self.now))
                    );
                }
                // If a server went down while idle or before its first reconnect
                // noticed, the client has not detected the failure yet.
                if con.unavailable.is_none() && !self.server_reachable(addr) {
                    unsettled!(
                        "w{w_idx} member {addr} unavailable=None while unreachable (retry={:?}, hb={:?})",
                        con.retry_at.map(|t| t.saturating_duration_since(self.now)),
                        con.heartbeat_at.saturating_duration_since(self.now)
                    );
                }
                // If a server restarted while idle, the client has no open socket
                // and cannot detect the cleared registration until its next heartbeat.
                if con.unavailable.is_none()
                    && self.server_reachable(addr)
                    && !w.core.member_published_is_empty(addr)
                    && !self.servers[&addr].publishers.contains_key(&w.write_addr)
                {
                    unsettled!(
                        "w{w_idx} member {addr} restarted while idle (awaiting heartbeat in {:?})",
                        con.heartbeat_at.saturating_duration_since(self.now)
                    );
                }
            }
            // A path that was refused and wouldn't be now is still to be asked about.
            for (&addr, con) in w.core.members.iter() {
                let srv = &self.servers[&addr];
                if let Some(key) = con.refused.keys().find(|k| {
                    self.server_reachable(addr)
                        && Path::is_absolute(&*k.path)
                        && srv.check_referral(&k.path).is_none()
                        && !srv.is_denied(&k.path, k.kind == PubKind::Default)
                }) {
                    unsettled!(
                        "w{w_idx} member {addr} would take {} now (retry={:?})",
                        key.path,
                        con.refused_retry
                    );
                }
            }
            for g in w.core.groups.values() {
                if g.retry_at.is_some() {
                    let retry_is_for_down = match &g.target {
                        Target::Default => {
                            w.default_addrs.iter().all(|a| !self.server_reachable(*a))
                        }
                        Target::Cluster(set) => {
                            set.iter().all(|a| !self.server_reachable(*a))
                                && g.published.keys().all(|k| {
                                    let walk = self.walk_referrals(w_idx, &k.path);
                                    walk.cut_off || walk.cycle
                                })
                        }
                        Target::Stranded => g.published.keys().all(|k| {
                            let walk = self.walk_referrals(w_idx, &k.path);
                            walk.cut_off || walk.cycle
                        }),
                    };
                    if !retry_is_for_down {
                        unsettled!(
                            "w{w_idx} group {:?} retry_at={:?} pubs={}",
                            g.target,
                            g.retry_at.map(|t| t.saturating_duration_since(self.now)),
                            g.published.len()
                        );
                    }
                }
            }
            // 3. No server has changed its config by Server::reload since it last
            //    answered this client, unless the referrals it gave have expired since.
            for (&srv_addr, refs) in w.server_referrals.iter() {
                if !self.server_reachable(srv_addr) {
                    continue;
                }
                let cur_gen = self.servers[&srv_addr].config_gen;
                for ((prefix, is_parent), (_targets, exp, ref_gen)) in refs.iter() {
                    if *ref_gen < cur_gen && exp.is_none_or(|e| self.now < e) {
                        unsettled!(
                            "w{w_idx} stale reload on {srv_addr} prefix {prefix} (parent={is_parent}, ref_gen={ref_gen} < cur={cur_gen}, exp={:?})",
                            exp.map(|e| e.saturating_duration_since(self.now))
                        );
                    }
                }
            }
        }
        None
    }

    fn unsettled_reason(&self) -> CompactString {
        self.first_unsettled::<true>().unwrap_or_default()
    }

    /// Take one deterministic fair step (no new faults or caller commands).
    /// Returns `false` if nothing can happen.
    pub(super) fn step_fair(&mut self) -> bool {
        let mut cursor = 0;
        self.step_fair_rr(&mut cursor)
    }

    pub(super) fn step_fair_rr(&mut self, cursor: &mut usize) -> bool {
        let mut actions: Vec<(u8, ConId)> = Vec::new();
        for (&id, c) in self.conns.iter() {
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
        if !actions.is_empty() {
            let idx = *cursor % actions.len();
            *cursor = cursor.wrapping_add(1);
            let (kind, id) = actions[idx];
            return match kind {
                0 => self.step_connect(id),
                1 => self.step_deliver_to_server(id),
                _ => self.step_deliver_to_client(id),
            };
        }
        if let Some(next) = self.next_wakeup() {
            let target =
                if next <= self.now { self.now + Duration::from_millis(1) } else { next };
            self.advance_time_to(target);
            return true;
        }
        false
    }

    pub(super) fn check_settled_properties(&self) -> Result<()> {
        let mut errs = Vec::new();
        // Answered (accumulated violations)
        for v in &self.answered_violations {
            errs.push(format!("Answered: {v}"));
        }
        for (w_idx, w) in self.writers.iter().enumerate() {
            // Clean
            if !w.core.waves.is_empty() {
                errs.push(format!(
                    "Clean: writer {w_idx} has {} waves left",
                    w.core.waves.len()
                ));
            }
            if !w.core.member_ops.is_empty() {
                errs.push(format!(
                    "Clean: writer {w_idx} has {} member_ops left",
                    w.core.member_ops.len()
                ));
            }
            if !w.core.in_flight_keys.is_empty() {
                errs.push(format!(
                    "Clean: writer {w_idx} has {} in_flight_keys left",
                    w.core.in_flight_keys.len()
                ));
            }
            if !w.core.send_reqs.is_empty() || !w.pending_sends.is_empty() {
                errs.push(format!(
                    "Clean/Answered: writer {w_idx} has {} send_reqs ({} pending)",
                    w.core.send_reqs.len(),
                    w.pending_sends.len()
                ));
            }
            if !w.core.clear_reqs.is_empty() || !w.pending_clears.is_empty() {
                errs.push(format!(
                    "Clean/Answered: writer {w_idx} has {} clear_reqs ({} pending)",
                    w.core.clear_reqs.len(),
                    w.pending_clears.len()
                ));
            }
            if !w.core.split_slots.is_empty() {
                errs.push(format!(
                    "Clean: writer {w_idx} has {} split_slots left",
                    w.core.split_slots.len()
                ));
            }
            if !w.core.pending_reclaim_probes.is_empty() {
                errs.push(format!(
                    "Clean: writer {w_idx} has {} pending_reclaim_probes left",
                    w.core.pending_reclaim_probes.len()
                ));
            }

            // Found
            let pub_keys = w.all_published_keys();
            let mut walks: BTreeMap<Path, ReferralWalk> = BTreeMap::new();
            for key in &pub_keys {
                let walk = walks
                    .entry(key.path.clone())
                    .or_insert_with(|| self.walk_referrals(w_idx, &key.path));
                let is_def = key.kind == PubKind::Default;
                let expected_flags = if is_def {
                    w.defaults.get(&key.path).copied().flatten()
                } else {
                    w.values.get(&key.path).copied().flatten()
                };
                for &keeper in &walk.keepers {
                    let srv = &self.servers[&keeper];
                    if !Path::is_absolute(&*key.path) || srv.is_denied(&key.path, is_def)
                    {
                        continue;
                    }
                    if !srv.lists(w.write_addr, &key.path, key.kind) {
                        let grp = w
                            .core
                            .desired
                            .get(key)
                            .map(|m| &w.core.groups[&m.group].target);
                        let router_dump: Vec<(Path, Vec<SocketAddr>)> = w
                            .core
                            .router
                            .live_entries(self.now)
                            .map(|(p, r)| {
                                (p.clone(), r.addrs.iter().map(|(a, _)| *a).collect())
                            })
                            .collect();
                        let srv_dump: Vec<_> = self
                            .servers
                            .iter()
                            .filter(|(_, s)| s.up)
                            .map(|(&a, s)| {
                                (
                                    a,
                                    s.link_cut,
                                    s.config_gen,
                                    s.parent.as_ref().map(|r| {
                                        (
                                            r.path.clone(),
                                            r.addrs
                                                .iter()
                                                .map(|(x, _)| *x)
                                                .collect::<Vec<_>>(),
                                        )
                                    }),
                                    s.children
                                        .iter()
                                        .map(|(p, r)| {
                                            (
                                                p.clone(),
                                                r.addrs
                                                    .iter()
                                                    .map(|(x, _)| *x)
                                                    .collect::<Vec<_>>(),
                                            )
                                        })
                                        .collect::<Vec<_>>(),
                                )
                            })
                            .collect();
                        let mem_dump: Vec<_> = w
                            .core
                            .members
                            .iter()
                            .map(|(&a, c)| {
                                (
                                    a,
                                    c.state,
                                    c.unavailable,
                                    c.referred.live_entries(self.now).collect::<Vec<_>>(),
                                )
                            })
                            .collect();
                        errs.push(format!(
                            "Found: writer {w_idx} keeper {keeper} does not list {:?} {} (grp={grp:?}, default={:?}, router={router_dump:?}, srv_refs={:?}, members={mem_dump:?}, referred_by={:?}, servers={srv_dump:?})",
                            key.kind, key.path, w.default_addrs, w.server_referrals, w.core.referred_by
                        ));
                    } else if let Some(want_flags) = expected_flags {
                        // Store::flags_by_path holds a single last-writer-wins flag per
                        // path until the last publisher unpublishes it. Verify this
                        // writer delivered `want_flags` and the server's live flag came
                        // from a writer that published this path while it stayed listed.
                        let written = srv.flags_by_writer.get(&key.path);
                        let delivered = written.and_then(|m| m.get(&w.write_addr))
                            == Some(&want_flags);
                        let got = srv.flags_of(&key.path);
                        let valid =
                            written.is_some_and(|m| m.values().any(|&v| v == got));
                        if !delivered || !valid {
                            errs.push(format!(
                                "Found: writer {w_idx} keeper {keeper} has {} with flags {got}, expected {want_flags} (written {written:?})",
                                key.path
                            ));
                        }
                    }
                }
                // Kept (cut-off): while a cluster on the way to `key` is down, leave
                // `key` on the reachable servers behind that cut-off that already held it.
                if walk.cut_off
                    && Path::is_absolute(&*key.path)
                    && let Some(holders) = w.cut_off_holders.get(key)
                {
                    for &holder in holders {
                        if !walk.behind_cut_off.contains(&holder)
                            || !self.server_reachable(holder)
                        {
                            continue;
                        }
                        let srv = &self.servers[&holder];
                        if srv.check_referral(&key.path).is_some()
                            || srv.is_denied(&key.path, is_def)
                        {
                            continue;
                        }
                        if !srv.lists(w.write_addr, &key.path, key.kind) {
                            let grp = w
                                .core
                                .desired
                                .get(key)
                                .map(|m| &w.core.groups[&m.group].target);
                            errs.push(format!(
                                "Kept: writer {w_idx} cut-off holder {holder} no longer lists {:?} {} (grp={grp:?}, behind={:?})",
                                key.kind, key.path, walk.behind_cut_off
                            ));
                        }
                    }
                }
            }

            // Gone
            for (&srv_addr, srv) in self.servers.iter() {
                if !srv.up || !w.core.members.contains_key(&srv_addr) {
                    continue;
                }
                let con = &w.core.members[&srv_addr];
                for (path, kind) in srv.listed_for(w.write_addr) {
                    if !w.publishes(&path, kind) {
                        let key = PubKey { path: path.clone(), kind };
                        let queued_for_heal = srv.link_cut
                            && (con.pending_clear
                                || con.pending_unpublish.contains_key(&key));
                        if !queued_for_heal {
                            errs.push(format!(
                                "Gone: writer {w_idx} holds {srv_addr} (link_cut={}, pending_clear={}, pending_unpub={}) which still lists unpublished {kind:?} {path}",
                                srv.link_cut,
                                con.pending_clear,
                                con.pending_unpublish.contains_key(&key)
                            ));
                        }
                    }
                }
            }

            // Told
            let mut all_paths: BTreeSet<Path> = BTreeSet::new();
            all_paths.extend(w.values.keys().cloned());
            all_paths.extend(w.defaults.keys().cloned());
            all_paths.extend(w.reported.keys().cloned());
            for path in all_paths {
                let pub_val = w.values.contains_key(&path);
                let pub_def = w.defaults.contains_key(&path);
                let told = w.reported.get(&path).copied().unwrap_or_default();
                if !pub_val && !pub_def {
                    if !told.is_empty() {
                        errs.push(format!(
                            "Told: writer {w_idx} still reports {told} for unpublished {path}"
                        ));
                    }
                    continue;
                }
                let val_listed = !pub_val
                    || self.servers.values().any(|s| {
                        s.is_reachable() && s.lists(w.write_addr, &path, PubKind::Val)
                    });
                let def_listed = !pub_def
                    || self.servers.values().any(|s| {
                        s.is_reachable() && s.lists(w.write_addr, &path, PubKind::Default)
                    });
                let want_not_pub = !val_listed || !def_listed;
                if told.contains(PublishError::NotPublished) != want_not_pub {
                    let listing: Vec<(SocketAddr, bool)> = self
                        .servers
                        .iter()
                        .filter(|(_, s)| {
                            s.is_reachable()
                                && ((pub_val
                                    && s.lists(w.write_addr, &path, PubKind::Val))
                                    || (pub_def
                                        && s.lists(
                                            w.write_addr,
                                            &path,
                                            PubKind::Default,
                                        )))
                        })
                        .map(|(&a, _)| (a, w.core.members.contains_key(&a)))
                        .collect();
                    let vk = PubKey { path: path.clone(), kind: PubKind::Val };
                    let dk = PubKey { path: path.clone(), kind: PubKind::Default };
                    let grp = w
                        .core
                        .desired
                        .get(&vk)
                        .or_else(|| w.core.desired.get(&dk))
                        .map(|m| &w.core.groups[&m.group].target);
                    let mig =
                        w.core.migrating.get(&vk).or_else(|| w.core.migrating.get(&dk));
                    let mig_info: Vec<_> = mig
                        .map(|v| v.as_slice())
                        .unwrap_or(&[])
                        .iter()
                        .map(|&a| {
                            let c = w.core.members.get(&a);
                            let s = self.servers.get(&a);
                            (
                                a,
                                c.map(|c| {
                                    (
                                        c.state,
                                        c.unavailable,
                                        c.mount.clone(),
                                        c.holding.contains_key(&vk),
                                    )
                                }),
                                s.map(|s| {
                                    (
                                        s.up,
                                        s.link_cut,
                                        s.mount(),
                                        s.listed_for(w.write_addr),
                                    )
                                }),
                            )
                        })
                        .collect();
                    errs.push(format!(
                        "Told: writer {w_idx} path {path} NotPublished={} expected {want_not_pub} (told={told}, listing={listing:?}, grp={grp:?}, mig={mig_info:?})",
                        told.contains(PublishError::NotPublished)
                    ));
                }
                let walk = walks
                    .entry(path.clone())
                    .or_insert_with(|| self.walk_referrals(w_idx, &path));
                if !walk.cut_off && !(walk.cycle && walk.keepers.is_empty()) {
                    let any_denied = walk.referred_servers.iter().any(|s| {
                        (walk.keepers.contains(s) || !self.server_reachable(*s))
                            && self.servers.get(s).is_some_and(|srv| {
                                (pub_val && srv.is_denied(&path, false))
                                    || (pub_def && srv.is_denied(&path, true))
                            })
                    }) || w.core.members.iter().any(|(&addr, con)| {
                        // what it last said stands while it can't be asked
                        !self.server_reachable(addr)
                            && con.refused.keys().any(|k| k.path == path)
                    });
                    let invalid_path = !Path::is_absolute(&*path);
                    for err in told.0.iter() {
                        if err == PublishError::NotPublished {
                            continue;
                        }
                        let justified = match err {
                            PublishError::ResolverUnreachable => walk.leads_to_down,
                            PublishError::Denied => any_denied,
                            PublishError::ResolverError => walk.cycle || invalid_path,
                            PublishError::InvalidPath => invalid_path,
                            _ => false,
                        };
                        if !justified {
                            let vk = PubKey { path: path.clone(), kind: PubKind::Val };
                            let dk =
                                PubKey { path: path.clone(), kind: PubKind::Default };
                            let grp = w
                                .core
                                .desired
                                .get(&vk)
                                .or_else(|| w.core.desired.get(&dk))
                                .map(|m| &w.core.groups[&m.group].target);
                            let members_st: Vec<(SocketAddr, Option<Unavailable>)> = grp
                                .map(|t| {
                                    w.core
                                        .target_members(t)
                                        .iter()
                                        .map(|a| {
                                            (
                                                *a,
                                                w.core
                                                    .members
                                                    .get(a)
                                                    .and_then(|c| c.unavailable),
                                            )
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            let router_dump: Vec<(Path, Vec<SocketAddr>)> = w
                                .core
                                .router
                                .live_entries(self.now)
                                .map(|(p, r)| {
                                    (p.clone(), r.addrs.iter().map(|(a, _)| *a).collect())
                                })
                                .collect();
                            let srv_dump: Vec<(
                                SocketAddr,
                                bool,
                                Option<Path>,
                                Vec<(Path, Vec<SocketAddr>)>,
                            )> = self
                                .servers
                                .iter()
                                .filter(|(_, s)| s.up)
                                .map(|(&a, s)| {
                                    (
                                        a,
                                        s.link_cut,
                                        s.parent.as_ref().map(|r| r.path.clone()),
                                        s.children
                                            .iter()
                                            .map(|(p, r)| {
                                                (
                                                    p.clone(),
                                                    r.addrs
                                                        .iter()
                                                        .map(|(x, _)| *x)
                                                        .collect(),
                                                )
                                            })
                                            .collect(),
                                    )
                                })
                                .collect();
                            let ref_dump: Vec<(SocketAddr, Vec<(Path, MemberSet)>)> = w
                                .core
                                .members
                                .iter()
                                .map(|(&a, c)| {
                                    (
                                        a,
                                        c.referred
                                            .live_entries(self.now)
                                            .map(|(p, s)| (p, s.clone()))
                                            .collect::<Vec<_>>(),
                                    )
                                })
                                .filter(|(_, v)| !v.is_empty())
                                .collect();
                            errs.push(format!(
                                "Told: writer {w_idx} path {path} reports unjustified error {err:?} (told={told}, keepers={:?}, down={}, cycle={}, grp={grp:?}, members={members_st:?}, default={:?}, router={router_dump:?}, mem_refs={ref_dump:?}, servers={srv_dump:?})",
                                walk.keepers,
                                walk.leads_to_down,
                                walk.cycle,
                                w.default_addrs,
                            ));
                        }
                    }
                }
            }

            // Quiet
            for &addr in w.core.members.keys() {
                if self.member_allowed_quiet(w_idx, addr, &walks) {
                    continue;
                }
                let con = &w.core.members[&addr];
                let holding: Vec<Path> =
                    con.holding.keys().map(|k| k.path.clone()).collect();
                let group_paths: Vec<(Target, Vec<Path>)> = w
                    .core
                    .ordered_groups()
                    .filter(|g| w.core.group_contains(g.id, addr))
                    .map(|g| {
                        (
                            g.target.clone(),
                            g.published.keys().map(|k| k.path.clone()).collect(),
                        )
                    })
                    .collect();
                let walk_info: Vec<(Path, BTreeSet<SocketAddr>, bool)> = group_paths
                    .iter()
                    .flat_map(|(_, ps)| ps.iter())
                    .filter_map(|p| {
                        walks.get(p).map(|wk| (p.clone(), wk.keepers.clone(), wk.cut_off))
                    })
                    .collect();
                errs.push(format!(
                    "Quiet: writer {w_idx} holds unnecessary member {addr} (reachable={}, listed={:?}, holding={holding:?}, group_paths={group_paths:?}, walks={walk_info:?}, cleanup={:?}, pending_clear={}, pending_unpub={:?}, sent_keys={:?}, repub_sent={:?}, unavail={:?}, may_have={:?}, referred_by={:?})",
                    self.server_reachable(addr),
                    self.servers
                        .get(&addr)
                        .map(|s| s.listed_for(w.write_addr))
                        .unwrap_or_default(),
                    con.pending_cleanup_since()
                        .map(|t| self.now.saturating_duration_since(t)),
                    con.pending_clear,
                    con.pending_unpublish.keys().collect::<Vec<_>>(),
                    con.sent_keys,
                    con.repub_sent_keys,
                    con.unavailable,
                    w.may_have_published.get(&addr),
                    w.core.referred_by.get(&addr),
                ));
            }
        }
        if errs.is_empty() { Ok(()) } else { bail!("{}", errs.join("\n  ")) }
    }

    fn member_allowed_quiet(
        &self,
        w_idx: usize,
        addr: SocketAddr,
        walks: &BTreeMap<Path, ReferralWalk>,
    ) -> bool {
        let w = &self.writers[w_idx];
        // 1. Servers in its config.
        if w.default_addrs.contains(&addr) {
            return true;
        }
        // 2. Servers that list or should list one of its paths.
        if let Some(srv) = self.servers.get(&addr)
            && srv.up
            && !srv.listed_for(w.write_addr).is_empty()
        {
            return true;
        }
        for (path, walk) in walks.iter() {
            if walk.keepers.contains(&addr) || walk.referred_servers.contains(&addr) {
                return true;
            }
            // If a published path is cut off, the client leaves it where it was
            // (any server it previously published/attempted it on, or that an
            // earlier referral sent this path to).
            if walk.cut_off {
                if w.may_have_published.get(&addr).is_some_and(|map| {
                    map.iter().any(|(k, unpub_at)| k.path == *path && unpub_at.is_none())
                }) {
                    return true;
                }
                if w.ever_referred.iter().any(|((prefix, is_parent), targets)| {
                    let matches = if *is_parent {
                        !Path::is_parent(prefix, path)
                    } else {
                        Path::is_parent(prefix, path)
                    };
                    matches && targets.contains(&addr)
                }) {
                    return true;
                }
            }
        }
        // 3. Servers that referred a prefix under which it still publishes in
        //    another cluster (a down one only if no up server referred the same prefix).
        let is_up = self.server_reachable(addr);
        let addr_prefixes: Vec<(Path, bool)> = w
            .server_referrals
            .get(&addr)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();
        // Also allow siblings of a live referred cluster whose sibling referred a prefix,
        // matching a cluster-wide referral where `addr` was known from the same cluster.
        let mut candidate_prefixes = addr_prefixes;
        if is_up {
            for refs in w.server_referrals.values() {
                for (targets, _, _) in refs.values() {
                    if targets.contains(&addr) {
                        for sibling in targets {
                            if let Some(srefs) = w.server_referrals.get(sibling) {
                                for p in srefs.keys() {
                                    if !candidate_prefixes.contains(p) {
                                        candidate_prefixes.push(p.clone());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        for scope in &candidate_prefixes {
            let (prefix, is_parent) = scope;
            let publishes_under_elsewhere = walks.iter().any(|(path, walk)| {
                let under = if *is_parent {
                    !Path::is_parent(prefix, path)
                } else {
                    Path::is_parent(prefix, path)
                };
                under && !walk.keepers.contains(&addr)
            });
            if !publishes_under_elsewhere {
                continue;
            }
            if is_up {
                return true;
            }
            let up_sibling_referred = w.server_referrals.iter().any(|(&other, refs)| {
                other != addr && self.server_reachable(other) && refs.contains_key(scope)
            });
            if !up_sibling_referred {
                return true;
            }
        }
        // 4. For at most two writer TTLs (the server's two-phase expiry window),
        //    servers that a publish may have reached and that haven't confirmed the
        //    unpublish.
        if let Some(map) = w.may_have_published.get(&addr) {
            let ttl = Duration::from_secs(TTL * 2);
            if map.values().any(|unpub_at| match unpub_at {
                None => !is_up, // still trying to deliver/clean on unreachable server
                Some(t) => self.now < *t + ttl,
            }) {
                return true;
            }
        }
        false
    }

    /// Check **Settles** and all 5 settled properties by forking, stopping all
    /// faults, running to the FIRST settled state within `max_steps`, and checking.
    pub(super) fn check_settles(&self, max_steps: usize) -> Result<SimWorld> {
        let mut w = self.fork();
        let mut steps = 0;
        let mut cursor = 0;
        while !w.is_settled() {
            if steps >= max_steps {
                let mut detail = String::new();
                for (wi, wr) in w.writers.iter().enumerate() {
                    let grps: Vec<(Target, Vec<Path>)> = wr
                        .core
                        .ordered_groups()
                        .into_iter()
                        .filter(|g| !g.published.is_empty())
                        .map(|g| {
                            (
                                g.target.clone(),
                                g.published.keys().map(|k| k.path.clone()).collect(),
                            )
                        })
                        .collect();
                    let wvs: Vec<(Target, bool, Vec<Option<Path>>)> = wr
                        .core
                        .waves
                        .values()
                        .map(|wv| {
                            (
                                wv.target.clone(),
                                wv.reclaim.is_some(),
                                wv.items
                                    .iter()
                                    .map(|it| it.key.as_ref().map(|k| k.path.clone()))
                                    .collect(),
                            )
                        })
                        .collect();
                    let prp: Vec<_> = wr
                        .core
                        .pending_reclaim_probes
                        .iter()
                        .map(|p| (&p.from_group, &p.prefix, &p.probe_target))
                        .collect();
                    detail.push_str(&format!(
                        "\nw{wi} groups={grps:?}\nw{wi} waves={wvs:?}\nw{wi} pending_reclaim={prp:?}"
                    ));
                }
                let tail = if w.record_trace {
                    let n = w.output_trace.len();
                    format!(
                        "\ntail:\n{}",
                        w.output_trace[n.saturating_sub(40)..].join("\n")
                    )
                } else {
                    String::new()
                };
                bail!(
                    "Settles: failed to settle within {max_steps} steps (now+{:?}): {}{detail}{tail}",
                    w.now.saturating_duration_since(self.now),
                    w.unsettled_reason()
                );
            }
            if !w.step_fair_rr(&mut cursor) {
                bail!(
                    "Settles: stalled after {steps} steps without settling: {}",
                    w.unsettled_reason()
                );
            }
            steps += 1;
        }
        if let Err(e) = w.check_settled_properties() {
            if w.record_trace {
                bail!("{e}\nsettled_trace:\n{}", w.output_trace.join("\n"));
            }
            return Err(e);
        }
        Ok(w)
    }
}

fn format_output(w_idx: usize, srv: Option<SocketAddr>, out: &Output) -> String {
    let s = srv.map(|a| format!("@{a}")).unwrap_or_default();
    match out {
        Output::Open { addr, .. } => format!("w{w_idx}:Open({addr})"),
        Output::Close { .. } => format!("w{w_idx}:Close{s}"),
        Output::Send { batch, .. } => {
            let msgs: Vec<String> = batch.iter().map(|(_, m)| format!("{m:?}")).collect();
            format!("w{w_idx}:Send{s}([{}])", msgs.join(","))
        }
        Output::Republish { prefix, .. } => {
            format!("w{w_idx}:Republish{s}(prefix={})", prefix.len())
        }
        Output::FinishSend { result, .. } => {
            format!("w{w_idx}:FinishSend(ok={})", result.is_ok())
        }
        Output::FinishClear { result, .. } => {
            format!("w{w_idx}:FinishClear(ok={})", result.is_ok())
        }
        Output::Report(evs) => {
            let items: Vec<String> =
                evs.iter().map(|e| format!("{}:{}", e.path, e.errors)).collect();
            format!("w{w_idx}:Report([{}])", items.join(","))
        }
    }
}
