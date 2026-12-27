use super::*;
use crate::{
    resolver_client::ResolverErrors,
    resolver_server::check_referral,
    test::republish::{
        Link,
        hammer::{
            Cluster, Item, Layout, MAX_HOSTS, NAMES, Op, Plan, View, WRITERS, Wait, What,
        },
    },
};
use anyhow::{Context, bail};
use parking_lot::Mutex;
use poolshark::local::LPooled;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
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
        origin_set: src.origin_set.clone(),
        any_reply: src.any_reply,
        still_owned: src.still_owned,
        keep_from: src.keep_from,
        served: src.served,
        served_by: clone_lpooled_vec(&src.served_by),
        accepted_by: clone_lpooled_vec(&src.accepted_by),
        kept_in_from: clone_lpooled_vec(&src.kept_in_from),
        extra_keepers: clone_lpooled_vec(&src.extra_keepers),
        referred_to: clone_lpooled_vec(&src.referred_to),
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
        probe: src.probe.clone(),
    }
}

fn clone_key_flight(src: &KeyFlight) -> KeyFlight {
    KeyFlight {
        active_waves: src.active_waves,
        last_counted_op: src.last_counted_op,
        wire: src.wire.clone(),
    }
}

impl Core {
    pub(super) fn fork(&self) -> Self {
        let mut ptr_map: AHashMap<usize, Published> = AHashMap::default();
        let mut groups: AHashMap<GroupId, TargetGroup> = AHashMap::default();
        for (&gid, g) in self.groups.iter() {
            let new_pub: Published = Arc::new(RwLock::new(g.published.read().clone()));
            ptr_map.insert(Arc::as_ptr(&g.published) as usize, new_pub.clone());
            groups.insert(
                gid,
                TargetGroup {
                    id: g.id,
                    target: g.target.clone(),
                    published: new_pub,
                    retry_at: g.retry_at,
                    retry_backoff: g.retry_backoff,
                },
            );
        }
        let mut members: BTreeMap<SocketAddr, MemberCon> = BTreeMap::new();
        for (&addr, con) in self.members.iter() {
            let new_mp = {
                let old = con.published.read();
                let mut new_groups = Vec::with_capacity(old.groups.len());
                for gp in old.groups.iter() {
                    let mapped = ptr_map
                        .get(&(Arc::as_ptr(gp) as usize))
                        .cloned()
                        .unwrap_or_else(|| Arc::new(RwLock::new(gp.read().clone())));
                    new_groups.push(mapped);
                }
                MemberPublished { groups: new_groups, holding: old.holding.clone() }
            };
            members.insert(
                addr,
                MemberCon {
                    auth: con.auth.clone(),
                    mount: con.mount.clone(),
                    published: Arc::new(RwLock::new(new_mp)),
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
                    refused: con.refused.clone(),
                    referred: clone_member_referrals(&con.referred),
                    parent_referred: con.parent_referred.clone(),
                    in_flight: con.in_flight,
                    sent_keys: con.sent_keys.clone(),
                    repub_sent_keys: con.repub_sent_keys.clone(),
                    pending_cleanup_since: con.pending_cleanup_since,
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
        let pending_shrinks = self
            .pending_shrinks
            .iter()
            .map(|(&a, v)| (a, clone_lpooled_vec(v)))
            .collect();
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
                        failed_pubs: clone_lpooled_vec(&r.failed_pubs),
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
                origin_set: p.origin_set.clone(),
                prefix: p.prefix.clone(),
                probe_target: p.probe_target.clone(),
                full_target: p.full_target.clone(),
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
            members,
            con_to_member: self.con_to_member.clone(),
            last_reported: self.last_reported.clone(),
            expired_referrals: clone_lpooled_vec(&self.expired_referrals),
            referred_by,
            pending_shrinks,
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
// SimServer — in-memory model of resolver_server::Server's write path
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SimPubState {
    pub(super) priority: PublisherPriority,
    pub(super) act: bool,
    pub(super) next_tick: Instant,
    pub(super) values: BTreeSet<Path>,
    pub(super) defaults: BTreeSet<Path>,
}

#[derive(Debug, Clone)]
pub(super) struct SimServer {
    pub(super) addr: SocketAddr,
    pub(super) up: bool,
    pub(super) link_cut: bool,
    pub(super) parent: Option<Referral>,
    pub(super) children: BTreeMap<Path, Referral>,
    pub(super) writer_ttl: Duration,
    /// Prefix-based denied sets checked after `check_referral`, as in `shard_store.rs`.
    pub(super) denied_publish: BTreeSet<Path>,
    pub(super) denied_default: BTreeSet<Path>,
    pub(super) config_gen: u64,
    pub(super) publishers: BTreeMap<SocketAddr, SimPubState>,
    pub(super) flags: BTreeMap<Path, u32>,
    pub(super) default_flags: BTreeMap<Path, u32>,
    pub(super) flags_by_writer: BTreeMap<Path, BTreeMap<SocketAddr, u32>>,
}

impl SimServer {
    pub(super) fn new(
        addr: SocketAddr,
        parent: Option<Referral>,
        children: BTreeMap<Path, Referral>,
        writer_ttl: Duration,
    ) -> Self {
        Self {
            addr,
            up: false,
            link_cut: false,
            parent,
            children,
            writer_ttl,
            denied_publish: BTreeSet::new(),
            denied_default: BTreeSet::new(),
            config_gen: 0,
            publishers: BTreeMap::new(),
            flags: BTreeMap::new(),
            default_flags: BTreeMap::new(),
            flags_by_writer: BTreeMap::new(),
        }
    }

    pub(super) fn is_reachable(&self) -> bool {
        self.up && !self.link_cut
    }

    pub(super) fn check_referral(&self, path: &Path) -> Option<Referral> {
        check_referral(self.parent.as_ref(), &self.children, path)
    }

    pub(super) fn is_denied(&self, path: &Path, default: bool) -> bool {
        let set = if default { &self.denied_default } else { &self.denied_publish };
        set.iter().any(|prefix| Path::is_parent(prefix, path))
    }

    pub(super) fn start(
        &mut self,
        parent: Option<Referral>,
        children: BTreeMap<Path, Referral>,
        writer_ttl: Duration,
    ) {
        self.up = true;
        self.parent = parent;
        self.children = children;
        self.writer_ttl = writer_ttl;
        self.publishers.clear();
        self.flags.clear();
        self.default_flags.clear();
        self.flags_by_writer.clear();
        self.config_gen += 1;
    }

    pub(super) fn stop(&mut self) {
        self.up = false;
        self.publishers.clear();
        self.flags.clear();
        self.default_flags.clear();
        self.flags_by_writer.clear();
    }

    pub(super) fn reload(
        &mut self,
        parent: Option<Referral>,
        children: &BTreeMap<Path, Referral>,
    ) {
        if !self.up {
            return;
        }
        self.parent = parent;
        for (path, next) in children.iter() {
            if let Some(cur) = self.children.get_mut(path) {
                cur.ttl = next.ttl;
                cur.addrs = next.addrs.clone();
            }
        }
        self.config_gen += 1;
    }

    pub(super) fn next_expiry(&self) -> Option<Instant> {
        if !self.up {
            return None;
        }
        self.publishers.values().map(|p| p.next_tick).min()
    }

    fn gc_flag(&mut self, path: &Path) {
        let listed = self
            .publishers
            .values()
            .any(|p| p.values.contains(path) || p.defaults.contains(path));
        if !listed {
            self.flags.remove(path);
            self.default_flags.remove(path);
            self.flags_by_writer.remove(path);
        } else if !self.publishers.values().any(|p| p.defaults.contains(path)) {
            self.default_flags.remove(path);
        }
    }

    fn clear_publisher_paths(&mut self, write_addr: &SocketAddr) {
        let mut to_gc: LPooled<Vec<Path>> = LPooled::take();
        if let Some(p) = self.publishers.get_mut(write_addr) {
            to_gc.extend(p.values.iter().cloned());
            to_gc.extend(p.defaults.iter().cloned());
            p.values.clear();
            p.defaults.clear();
        }
        for path in to_gc.drain(..) {
            self.gc_flag(&path);
        }
    }

    /// Expire any publishers whose TTL tick fired without intervening activity.
    /// Returns the addresses of expired publishers so active sockets can be dropped.
    pub(super) fn expire(&mut self, now: Instant) -> Vec<SocketAddr> {
        if !self.up {
            return Vec::new();
        }
        let mut expired = Vec::new();
        let addrs: Vec<SocketAddr> = self.publishers.keys().copied().collect();
        for addr in addrs {
            let remove = {
                let p = self.publishers.get_mut(&addr).unwrap();
                let mut remove = false;
                while p.next_tick <= now {
                    if p.act {
                        p.act = false;
                        p.next_tick += self.writer_ttl;
                    } else {
                        remove = true;
                        break;
                    }
                }
                remove
            };
            if remove {
                self.clear_publisher_paths(&addr);
                self.publishers.remove(&addr);
                expired.push(addr);
            }
        }
        expired
    }

    pub(super) fn mount(&self) -> Path {
        self.parent.as_ref().map(|r| r.path.clone()).unwrap_or_else(|| Path::from("/"))
    }

    pub(super) fn hello(
        &mut self,
        now: Instant,
        write_addr: SocketAddr,
        priority: PublisherPriority,
    ) -> (u64, bool) {
        self.expire(now);
        let ttl = self.writer_ttl.as_secs();
        if let Some(existing) = self.publishers.get_mut(&write_addr) {
            if existing.priority == priority {
                existing.act = false;
                existing.next_tick = now + self.writer_ttl;
                return (ttl, false);
            }
            self.clear_publisher_paths(&write_addr);
            self.publishers.remove(&write_addr);
        }
        self.publishers.insert(
            write_addr,
            SimPubState {
                priority,
                act: false,
                next_tick: now + self.writer_ttl,
                values: BTreeSet::new(),
                defaults: BTreeSet::new(),
            },
        );
        (ttl, true)
    }

    pub(super) fn handle_batch(
        &mut self,
        now: Instant,
        write_addr: SocketAddr,
        batch: &[ToWrite],
    ) -> Option<Vec<FromWrite>> {
        self.expire(now);
        if !self.publishers.contains_key(&write_addr) {
            return None;
        }
        self.publishers.get_mut(&write_addr).unwrap().act = true;
        if batch.len() == 1 && batch[0] == ToWrite::Heartbeat {
            return Some(Vec::new());
        }
        let mut replies = Vec::new();
        let mut slice = batch;
        // Mirror `client_loop_write`: messages before a `Clear` in the same
        // batch are short-circuited without consulting referrals or permissions.
        while let Some(pos) = slice.iter().position(|m| matches!(m, ToWrite::Clear)) {
            for m in &slice[..=pos] {
                match m {
                    ToWrite::Heartbeat => (),
                    ToWrite::Publish(_)
                    | ToWrite::PublishDefault(_)
                    | ToWrite::PublishWithFlags(_, _)
                    | ToWrite::PublishDefaultWithFlags(_, _) => {
                        replies.push(FromWrite::Published);
                    }
                    ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                        replies.push(FromWrite::Unpublished);
                    }
                    ToWrite::Clear => {
                        self.clear_publisher_paths(&write_addr);
                        replies.push(FromWrite::Unpublished);
                    }
                }
            }
            slice = &slice[pos + 1..];
        }
        for m in slice {
            match m {
                ToWrite::Heartbeat => (),
                ToWrite::Clear => unreachable!(),
                ToWrite::Publish(p) => {
                    replies.push(self.handle_publish(write_addr, p, false, None));
                }
                ToWrite::PublishWithFlags(p, f) => {
                    replies.push(self.handle_publish(write_addr, p, false, Some(*f)));
                }
                ToWrite::PublishDefault(p) => {
                    replies.push(self.handle_publish(write_addr, p, true, None));
                }
                ToWrite::PublishDefaultWithFlags(p, f) => {
                    replies.push(self.handle_publish(write_addr, p, true, Some(*f)));
                }
                ToWrite::Unpublish(p) => {
                    replies.push(self.handle_unpublish(write_addr, p, false));
                }
                ToWrite::UnpublishDefault(p) => {
                    replies.push(self.handle_unpublish(write_addr, p, true));
                }
            }
        }
        Some(replies)
    }

    fn handle_publish(
        &mut self,
        write_addr: SocketAddr,
        path: &Path,
        default: bool,
        flags: Option<u32>,
    ) -> FromWrite {
        if !Path::is_absolute(&**path) {
            return FromWrite::Error("absolute paths required".into());
        }
        if let Some(r) = self.check_referral(path) {
            return FromWrite::Referral(r);
        }
        if self.is_denied(path, default) {
            return FromWrite::Denied;
        }
        let pub_state = self.publishers.get_mut(&write_addr).unwrap();
        if default {
            pub_state.defaults.insert(path.clone());
        } else {
            pub_state.values.insert(path.clone());
        }
        if let Some(f) = flags {
            self.flags.insert(path.clone(), f);
            self.flags_by_writer.entry(path.clone()).or_default().insert(write_addr, f);
            if default {
                self.default_flags.insert(path.clone(), f);
            }
        }
        FromWrite::Published
    }

    fn handle_unpublish(
        &mut self,
        write_addr: SocketAddr,
        path: &Path,
        default: bool,
    ) -> FromWrite {
        if !Path::is_absolute(&**path) {
            return FromWrite::Error("absolute paths required".into());
        }
        if let Some(r) = self.check_referral(path) {
            return FromWrite::Referral(r);
        }
        let removed = if let Some(pub_state) = self.publishers.get_mut(&write_addr) {
            if default {
                pub_state.defaults.remove(path)
            } else {
                pub_state.values.remove(path)
            }
        } else {
            false
        };
        if removed {
            self.gc_flag(path);
        }
        FromWrite::Unpublished
    }

    pub(super) fn lists(
        &self,
        write_addr: SocketAddr,
        path: &Path,
        kind: PubKind,
    ) -> bool {
        if !self.up {
            return false;
        }
        self.publishers.get(&write_addr).is_some_and(|p| match kind {
            PubKind::Val => p.values.contains(path),
            PubKind::Default => p.defaults.contains(path),
        })
    }

    pub(super) fn flags_of(&self, path: &Path) -> u32 {
        self.flags.get(path).copied().unwrap_or(0)
    }

    pub(super) fn listed_for(&self, write_addr: SocketAddr) -> Vec<(Path, PubKind)> {
        if !self.up {
            return Vec::new();
        }
        let Some(p) = self.publishers.get(&write_addr) else { return Vec::new() };
        let mut out = Vec::with_capacity(p.values.len() + p.defaults.len());
        for path in p.values.iter() {
            out.push((path.clone(), PubKind::Val));
        }
        for path in p.defaults.iter() {
            out.push((path.clone(), PubKind::Default));
        }
        out
    }

    pub(super) fn resolve_exact(
        &self,
        path: &Path,
    ) -> (BTreeSet<SocketAddr>, u32, Option<u32>) {
        let mut by = BTreeSet::new();
        for (&addr, p) in self.publishers.iter() {
            if p.values.contains(path) {
                by.insert(addr);
            }
        }
        if !by.is_empty() {
            return (by, self.flags_of(path), None);
        }
        // Mirror Store::resolve_default (including rv-server-08 semantics for exact match)
        let mut best: Option<&Path> = None;
        for p in self.publishers.values() {
            if let Some(cand) = p
                .defaults
                .range::<str, _>((
                    std::ops::Bound::Unbounded,
                    std::ops::Bound::Included(path.as_ref()),
                ))
                .next_back()
            {
                if best.is_none_or(|b| cand > b) {
                    best = Some(cand);
                }
            }
        }
        if let Some(dp) = best
            && Path::is_parent(dp, path)
        {
            for (&addr, p) in self.publishers.iter() {
                if p.defaults.contains(dp) {
                    by.insert(addr);
                }
            }
            let all_f = self.flags_of(dp);
            let def_f = self.default_flags.get(dp).copied().unwrap_or(0);
            let alt = (dp != path && def_f != all_f).then_some(def_f);
            return (by, all_f, alt);
        }
        (by, 0, None)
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
    /// Emitted by `Output::Republish`; reading `MemberPublishedHandle` is its own step.
    RepublishPending {
        op: WaveId,
        prefix: Vec<ToWrite>,
    },
    /// Snapshot created when the handle is read; ready for delivery to `SimServer`.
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
    pub(super) repub_observed: BTreeSet<PubKey>,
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
        }
    }

    fn publishes(&self, path: &Path, kind: PubKind) -> bool {
        match kind {
            PubKind::Val => self.values.contains_key(path),
            PubKind::Default => self.defaults.contains_key(path),
        }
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
    pub(super) leads_to_down: bool,
    pub(super) cut_off: bool,
    pub(super) cycle: bool,
}

pub(super) struct SimWorld {
    pub(super) now: Instant,
    pub(super) servers: BTreeMap<SocketAddr, SimServer>,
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

    pub(super) fn add_server(&mut self, srv: SimServer) {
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
                            repub_observed: BTreeSet::new(),
                        },
                    );
                }
                Output::Close { con } => {
                    self.conns.remove(&con);
                }
                Output::Send { con, op, batch } => {
                    let msgs: Vec<(u64, ToWrite)> = batch.iter().cloned().collect();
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
                Output::Republish { con, op, prefix, published } => {
                    let prefix_vec: Vec<ToWrite> = prefix.iter().cloned().collect();
                    if let Some(c) = self.conns.get_mut(&con) {
                        let srv = c.server;
                        let w = &mut self.writers[w_idx];
                        let mp = published.read();
                        for key in mp.holding.keys() {
                            w.may_have_published
                                .entry(srv)
                                .or_default()
                                .insert(key.clone(), None);
                        }
                        for g in mp.groups.iter() {
                            for key in g.read().keys() {
                                w.may_have_published
                                    .entry(srv)
                                    .or_default()
                                    .insert(key.clone(), None);
                            }
                        }
                        if c.phase == ConnPhase::Open {
                            c.to_server.push_back(ToServerMsg::RepublishPending {
                                op,
                                prefix: prefix_vec,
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
        // Track any keys present in `con.published` while a republish is active so
        // if that connection drops, `may_have_published` reflects what the driver
        // task could asynchronously have read from `MemberPublishedHandle`.
        for con in self.writers[w_idx].core.members.values() {
            if let ConnState::Republishing { con: con_id, .. } = con.state
                && let Some(c) = self.conns.get_mut(&con_id)
            {
                let mp = con.published.read();
                for k in mp.holding.keys() {
                    c.repub_observed.insert(k.clone());
                }
                for g in mp.groups.iter() {
                    for k in g.read().keys() {
                        c.repub_observed.insert(k.clone());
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

    pub(super) fn stop_server(&mut self, addr: SocketAddr) {
        if let Some(s) = self.servers.get_mut(&addr) {
            s.stop();
        }
        self.kill_conns_for_server(addr);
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
    }

    pub(super) fn set_link(&mut self, addr: SocketAddr, cut: bool) {
        if let Some(s) = self.servers.get_mut(&addr) {
            s.link_cut = cut;
        }
        if cut {
            self.kill_conns_for_server(addr);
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

    /// Snapshot `MemberPublishedHandle` for a pending `Output::Republish`.
    pub(super) fn step_read_republish_handle(&mut self, con_id: ConId) -> bool {
        let Some((w_idx, srv_addr)) = self.conns.get(&con_id).and_then(|c| {
            matches!(c.to_server.front(), Some(ToServerMsg::RepublishPending { .. }))
                .then_some((c.writer, c.server))
        }) else {
            return false;
        };
        let Some(ToServerMsg::RepublishPending { op, prefix }) =
            self.conns.get_mut(&con_id).unwrap().to_server.pop_front()
        else {
            unreachable!()
        };
        let mut entries = Vec::new();
        if let Some(con) = self.writers[w_idx].core.members.get(&srv_addr) {
            let mut groups: LPooled<Vec<Published>> = LPooled::take();
            {
                let mp = con.published.read();
                groups.extend(mp.groups.iter().cloned());
                for (key, (seq, msg)) in mp.holding.iter() {
                    entries.push((key.clone(), *seq, msg.clone()));
                }
            }
            for group in groups.iter() {
                let published = group.read();
                for (key, (seq, msg)) in published.iter() {
                    entries.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        let w = &mut self.writers[w_idx];
        for (key, _, _) in &entries {
            w.may_have_published.entry(srv_addr).or_default().insert(key.clone(), None);
        }
        self.conns
            .get_mut(&con_id)
            .unwrap()
            .to_server
            .push_front(ToServerMsg::RepublishSent { op, prefix, entries });
        true
    }

    /// Deliver the next client->server message on `con_id` to `SimServer`.
    pub(super) fn step_deliver_to_server(&mut self, con_id: ConId) -> bool {
        let ready = self.conns.get(&con_id).is_some_and(|c| {
            c.phase == ConnPhase::Open
                && matches!(
                    c.to_server.front(),
                    Some(ToServerMsg::Batch { .. } | ToServerMsg::RepublishSent { .. })
                )
        });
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
            ToServerMsg::RepublishPending { .. } => unreachable!(),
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
        let is_parent = path.is_some_and(|p| !Path::is_parent(&r.path, p));
        let exp = r.ttl.map(|ttl| self.now + Duration::from_secs(ttl as u64));
        let targets: Vec<SocketAddr> = r.addrs.iter().map(|(a, _)| *a).collect();
        self.writers[w_idx]
            .ever_referred
            .entry((r.path.clone(), is_parent))
            .or_default()
            .extend(targets.iter().copied());
        self.writers[w_idx]
            .server_referrals
            .entry(srv_addr)
            .or_default()
            .insert((r.path.clone(), is_parent), (targets, exp, server_gen));
    }

    fn record_confirmed_removal(
        &mut self,
        w_idx: usize,
        srv_addr: SocketAddr,
        msg: &ToWrite,
        reply: &FromWrite,
    ) {
        let w = &mut self.writers[w_idx];
        match msg {
            ToWrite::Clear => {
                if matches!(reply, FromWrite::Unpublished | FromWrite::Referral(_)) {
                    w.may_have_published.remove(&srv_addr);
                }
            }
            ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                if matches!(reply, FromWrite::Unpublished | FromWrite::Referral(_))
                    && let Some(key) = PubKey::from_write(msg)
                    && let Some(map) = w.may_have_published.get_mut(&srv_addr)
                {
                    map.remove(&key);
                    if map.is_empty() {
                        w.may_have_published.remove(&srv_addr);
                    }
                }
            }
            _ => {
                if matches!(reply, FromWrite::Referral(_) | FromWrite::Denied)
                    && let Some(key) = PubKey::from_write(msg)
                    && let Some(map) = w.may_have_published.get_mut(&srv_addr)
                {
                    map.remove(&key);
                    if map.is_empty() {
                        w.may_have_published.remove(&srv_addr);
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
                {
                    let w = &mut self.writers[w_idx];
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
                if !complete && let Some(c) = self.conns.get_mut(&con_id) {
                    let now = self.now;
                    let w = &mut self.writers[w_idx];
                    for key in mem::take(&mut c.repub_observed) {
                        let status = if w.publishes(&key.path, key.kind) {
                            None
                        } else {
                            Some(now)
                        };
                        w.may_have_published
                            .entry(srv_addr)
                            .or_default()
                            .insert(key, status);
                    }
                } else if let Some(c) = self.conns.get_mut(&con_id) {
                    c.repub_observed.clear();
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
                    if matches!(r, FromWrite::Referral(_) | FromWrite::Denied)
                        && let Some(map) =
                            self.writers[w_idx].may_have_published.get_mut(&srv_addr)
                    {
                        map.remove(key);
                        if map.is_empty() {
                            self.writers[w_idx].may_have_published.remove(&srv_addr);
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
                // If the connection drops mid-republish, `Core` cannot tell whether
                // the driver task read the shared `MemberPublishedHandle` before or
                // after keys were added to it, so those keys may have reached `srv_addr`.
                let observed = self
                    .conns
                    .remove(&con_id)
                    .map(|c| c.repub_observed)
                    .unwrap_or_default();
                if !observed.is_empty() {
                    let now = self.now;
                    let w = &mut self.writers[w_idx];
                    for key in observed {
                        let status = if w.publishes(&key.path, key.kind) {
                            None
                        } else {
                            Some(now)
                        };
                        w.may_have_published
                            .entry(srv_addr)
                            .or_default()
                            .insert(key, status);
                    }
                }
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
        let cycle = saw_referral && keepers.is_empty() && !cut_off;
        ReferralWalk { keepers, referred_servers, leads_to_down, cut_off, cycle }
    }

    pub(super) fn is_settled(&self) -> bool {
        // 1. No request, reply or event is on its way, and no connection is being made.
        for c in self.conns.values() {
            if c.phase == ConnPhase::Connecting
                || c.phase == ConnPhase::Closing
                || !c.to_server.is_empty()
                || !c.to_client.is_empty()
            {
                return false;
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
                    return false;
                }
                if con.retry_at.is_some() && self.server_reachable(addr) {
                    return false;
                }
                // If a server went down while idle or before its first reconnect
                // noticed, the client has not detected the failure yet.
                if con.unavailable.is_none() && !self.server_reachable(addr) {
                    return false;
                }
                // If a server restarted while idle, the client has no open socket
                // and cannot detect the cleared registration until its next heartbeat.
                if con.unavailable.is_none()
                    && self.server_reachable(addr)
                    && !member_published_is_empty(&con.published)
                    && !self.servers[&addr].publishers.contains_key(&w.write_addr)
                {
                    return false;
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
                                && g.published.read().keys().all(|k| {
                                    let walk = self.walk_referrals(w_idx, &k.path);
                                    walk.cut_off || walk.cycle
                                })
                        }
                        Target::Stranded => g.published.read().keys().all(|k| {
                            let walk = self.walk_referrals(w_idx, &k.path);
                            walk.cut_off || walk.cycle
                        }),
                    };
                    if !retry_is_for_down {
                        return false;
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
                for (_prefix, (_targets, exp, ref_gen)) in refs.iter() {
                    if *ref_gen < cur_gen && exp.is_none_or(|e| self.now < e) {
                        return false;
                    }
                }
            }
        }
        true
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
            if matches!(c.to_server.front(), Some(ToServerMsg::RepublishPending { .. })) {
                actions.push((1, id));
            } else if c.phase == ConnPhase::Open && !c.to_server.is_empty() {
                actions.push((2, id));
            }
            if !c.to_client.is_empty() {
                actions.push((3, id));
            }
        }
        if !actions.is_empty() {
            let idx = *cursor % actions.len();
            *cursor = cursor.wrapping_add(1);
            let (kind, id) = actions[idx];
            return match kind {
                0 => self.step_connect(id),
                1 => self.step_read_republish_handle(id),
                2 => self.step_deliver_to_server(id),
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
                                        c.published.read().holding.contains_key(&vk),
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
                                "Told: writer {w_idx} path {path} reports unjustified error {err:?} (told={told}, keepers={:?}, down={}, cycle={}, grp={grp:?}, members={members_st:?}, default={:?}, router={router_dump:?}, mem_refs={ref_dump:?}, pending_shrinks={:?}, servers={srv_dump:?})",
                                walk.keepers,
                                walk.leads_to_down,
                                walk.cycle,
                                w.default_addrs,
                                w.core.pending_shrinks,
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
                let mp = con.published.read();
                let holding: Vec<Path> =
                    mp.holding.keys().map(|k| k.path.clone()).collect();
                let group_paths: Vec<(Target, Vec<Path>)> = w
                    .core
                    .ordered_groups()
                    .filter(|g| w.core.group_contains(g.id, addr))
                    .map(|g| {
                        (
                            g.target.clone(),
                            g.published.read().keys().map(|k| k.path.clone()).collect(),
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
                    con.pending_cleanup_since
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
        // 4. For at most one ttl, servers that a publish may have reached and that
        //    haven't confirmed the unpublish.
        if let Some(map) = w.may_have_published.get(&addr) {
            let ttl = Duration::from_secs(TTL);
            if map.values().any(|unpub_at| match unpub_at {
                None => !is_up, // still trying to deliver/clean on unreachable server
                Some(t) => self.now < *t + ttl,
            }) {
                return true;
            }
        }
        false
    }

    // CR claude for gemini: [structure/low] This repeats every condition of is_settled,
    // and the two will drift apart. Keep one that returns the first reason, as
    // Option<CompactString>, and let is_settled be its is_none(). That costs an
    // allocation only when the state isn't settled, so check that the exhaustive
    // scenarios don't get slower. (rv-client-73)
    fn unsettled_reason(&self) -> String {
        let mut reasons = Vec::new();
        for (id, c) in self.conns.iter() {
            if c.phase == ConnPhase::Connecting
                || c.phase == ConnPhase::Closing
                || !c.to_server.is_empty()
                || !c.to_client.is_empty()
            {
                reasons.push(format!(
                    "conn {id:?}(w{}, {}) phase={:?} to_srv={} to_cli={}",
                    c.writer,
                    c.server,
                    c.phase,
                    c.to_server.len(),
                    c.to_client.len()
                ));
            }
        }
        for (w_idx, w) in self.writers.iter().enumerate() {
            for (&addr, con) in w.core.members.iter() {
                if matches!(
                    con.state,
                    ConnState::Opening(_) | ConnState::Republishing { .. }
                ) || con.in_flight_op.is_some()
                    || !con.queued.is_empty()
                    || con.lagged
                {
                    reasons.push(format!(
                        "w{w_idx} member {addr} state={:?} in_flight_op={} queued={} lagged={}",
                        con.state,
                        con.in_flight_op.is_some(),
                        con.queued.len(),
                        con.lagged
                    ));
                }
                if con.retry_at.is_some() && self.server_reachable(addr) {
                    reasons.push(format!(
                        "w{w_idx} member {addr} retry_at={:?} (reachable)",
                        con.retry_at.map(|t| t.saturating_duration_since(self.now))
                    ));
                }
                if con.unavailable.is_none() && !self.server_reachable(addr) {
                    reasons.push(format!(
                        "w{w_idx} member {addr} unavailable=None while unreachable (retry={:?}, hb={:?})",
                        con.retry_at.map(|t| t.saturating_duration_since(self.now)),
                        con.heartbeat_at.saturating_duration_since(self.now)
                    ));
                }
                if con.unavailable.is_none()
                    && self.server_reachable(addr)
                    && !member_published_is_empty(&con.published)
                    && !self.servers[&addr].publishers.contains_key(&w.write_addr)
                {
                    reasons.push(format!(
                        "w{w_idx} member {addr} restarted while idle (awaiting heartbeat in {:?})",
                        con.heartbeat_at.saturating_duration_since(self.now)
                    ));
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
                                && g.published.read().keys().all(|k| {
                                    let walk = self.walk_referrals(w_idx, &k.path);
                                    walk.cut_off || walk.cycle
                                })
                        }
                        Target::Stranded => g.published.read().keys().all(|k| {
                            let walk = self.walk_referrals(w_idx, &k.path);
                            walk.cut_off || walk.cycle
                        }),
                    };
                    if !retry_is_for_down {
                        reasons.push(format!(
                            "w{w_idx} group {:?} retry_at={:?} pubs={}",
                            g.target,
                            g.retry_at.map(|t| t.saturating_duration_since(self.now)),
                            g.published.read().len()
                        ));
                    }
                }
            }
            for (&srv_addr, refs) in w.server_referrals.iter() {
                if !self.server_reachable(srv_addr) {
                    continue;
                }
                let cur_gen = self.servers[&srv_addr].config_gen;
                for ((prefix, is_parent), (_targets, exp, ref_gen)) in refs.iter() {
                    if *ref_gen < cur_gen && exp.is_none_or(|e| self.now < e) {
                        reasons.push(format!(
                            "w{w_idx} stale reload on {srv_addr} prefix {prefix} (parent={is_parent}, ref_gen={ref_gen} < cur={cur_gen}, exp={:?})",
                            exp.map(|e| e.saturating_duration_since(self.now))
                        ));
                    }
                }
            }
        }
        reasons.join("; ")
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
                        .filter(|g| !g.published.read().is_empty())
                        .map(|g| {
                            (
                                g.target.clone(),
                                g.published
                                    .read()
                                    .keys()
                                    .map(|k| k.path.clone())
                                    .collect(),
                            )
                        })
                        .collect();
                    let wvs: Vec<(Target, Vec<(Option<Path>, ProbeKind)>)> = wr
                        .core
                        .waves
                        .values()
                        .map(|wv| {
                            (
                                wv.target.clone(),
                                wv.items
                                    .iter()
                                    .map(|it| {
                                        (
                                            it.key.as_ref().map(|k| k.path.clone()),
                                            it.probe.clone(),
                                        )
                                    })
                                    .collect(),
                            )
                        })
                        .collect();
                    let prp: Vec<_> = wr
                        .core
                        .pending_reclaim_probes
                        .iter()
                        .map(|p| {
                            (&p.from_group, &p.prefix, &p.probe_target, &p.full_target)
                        })
                        .collect();
                    detail.push_str(&format!(
                        "\nw{wi} groups={grps:?}\nw{wi} waves={wvs:?}\nw{wi} pending_reclaim={prp:?}\nw{wi} expired_ref={:?}\nw{wi} pending_shrinks={:?}",
                        wr.core.expired_referrals,
                        wr.core.pending_shrinks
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

// ---------------------------------------------------------------------------
// Running hammer plans in memory (including disagreeing-parent start states)
// ---------------------------------------------------------------------------

fn host_addr(host: usize) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 20_000 + host as u16)
}

fn writer_addr(writer: usize) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 10_000 + writer as u16)
}

fn make_referral(path: &str, hosts: &[usize], ttl: Option<u16>) -> Referral {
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
                if matches!(
                    c.to_server.front(),
                    Some(ToServerMsg::RepublishPending { .. })
                ) {
                    actions.push((1, id));
                } else if c.phase == ConnPhase::Open && !c.to_server.is_empty() {
                    actions.push((2, id));
                }
                if !c.to_client.is_empty() {
                    actions.push((3, id));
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
                    self.world.step_read_republish_handle(id);
                }
                2 => {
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

    assert_eq!(core.groups[&core.default_group].published.read().len(), 1);
    assert_eq!(forked.groups[&forked.default_group].published.read().len(), 2);
    assert_eq!(core.members[&r0].published.read().groups[0].read().len(), 1);
    assert_eq!(forked.members[&r0].published.read().groups[0].read().len(), 2);
}

fn run_seed(seed: u64, trace: bool) -> Result<()> {
    let max_queue = if seed % 8 == 0 { 4 } else { DEFAULT_MAX_QUEUE };
    let plan = Plan::new(seed);
    SimPlanRunner::new(plan.clone(), max_queue, trace).run().with_context(|| {
        format!(
            "layouts={:?} writers={:?} ops={:?}",
            plan.layouts, plan.writers, plan.ops
        )
    })?;
    run_disagreeing_start_seed(seed, trace)
}

/// `NETIDX_SIM_HAMMER=A..B` picks the seeds, and `NETIDX_SIM_TRACE=1` adds what each
/// failing run did.
#[test]
fn sim_hammer_plans_and_disagreeing_starts() {
    let range = match std::env::var("NETIDX_SIM_HAMMER") {
        Ok(s) => {
            let (from, to) = s.split_once("..").expect("NETIDX_SIM_HAMMER is FROM..TO");
            from.parse::<u64>().unwrap()..to.parse::<u64>().unwrap()
        }
        Err(_) => 0..24_000,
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
                    if let Err(e) = run_seed(seed, trace) {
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

// ---------------------------------------------------------------------------
// Differential proptest: SimServer vs real resolver_server::Server
// ---------------------------------------------------------------------------

mod differential {
    use super::*;
    use crate::{
        channel::{self, Channel},
        config::{Config as ClientConfig, DefaultAuthMech, file as cfile},
        protocol::resolver::{
            AuthWrite, ClientHello, ClientHelloWrite, PublisherPriority, ServerHelloWrite,
        },
        resolver_client::{DesiredAuth, PublisherKey, ResolverRead},
        resolver_server::{
            Server,
            config::{Config as ServerConfig, PMap, file as sfile},
        },
        testing::free_port,
    };
    use arcstr::literal;
    use cross_krb5::ClientCtx;
    use proptest::prelude::*;
    use std::collections::HashMap;
    use tokio::net::TcpStream;

    #[derive(Debug, Clone)]
    enum DiffOp {
        Batch(Vec<ToWrite>),
        Reconnect,
        Reload { new_child_port: u16, new_parent_port: u16, new_ttl: u16 },
    }

    const DIFF_PATHS: [&str; 8] = [
        "/m/0",
        "/m/1",
        "/m/v",
        "/m/v/0",
        "/m/sub/0",
        "/m/us/0",
        "/m/us-east/0",
        "/outside/0",
    ];

    fn arb_to_write() -> impl Strategy<Value = ToWrite> {
        let path = prop_oneof![
            8 => prop::sample::select(&DIFF_PATHS[..]).prop_map(|s| Path::from((*s).to_owned())),
            1 => Just(Path::from("relative/bad")),
        ];
        prop_oneof![
            3 => path.clone().prop_map(ToWrite::Publish),
            3 => (path.clone(), 1u32..8).prop_map(|(p, f)| ToWrite::PublishWithFlags(p, f)),
            2 => path.clone().prop_map(ToWrite::PublishDefault),
            2 => (path.clone(), 1u32..8).prop_map(|(p, f)| ToWrite::PublishDefaultWithFlags(p, f)),
            2 => path.clone().prop_map(ToWrite::Unpublish),
            2 => path.prop_map(ToWrite::UnpublishDefault),
            1 => Just(ToWrite::Clear),
            1 => Just(ToWrite::Heartbeat),
        ]
    }

    fn arb_diff_op() -> impl Strategy<Value = DiffOp> {
        prop_oneof![
            6 => prop::collection::vec(arb_to_write(), 1..=6).prop_map(DiffOp::Batch),
            2 => Just(DiffOp::Reconnect),
            2 => (31000u16..31010, 31010u16..31020, 1u16..10).prop_map(
                |(new_child_port, new_parent_port, new_ttl)| DiffOp::Reload {
                    new_child_port,
                    new_parent_port,
                    new_ttl,
                }
            ),
        ]
    }

    fn local(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    fn make_server_cfg(
        port: u16,
        writer_ttl: u64,
        parent_port: u16,
        sub_port: u16,
        us_port: u16,
        us_east_port: u16,
        ref_ttl: u16,
    ) -> sfile::Config {
        let m = sfile::MemberServerBuilder::default()
            .addr(local(port))
            .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .auth(sfile::Auth::Anonymous)
            .writer_ttl(writer_ttl)
            .build()
            .unwrap();
        let rf = |p: &str, target: u16| sfile::Referral {
            path: ArcStr::from(p),
            ttl: Some(ref_ttl),
            addrs: vec![(local(target), sfile::RefAuth::Anonymous)],
        };
        sfile::ConfigBuilder::default()
            .member_servers(vec![m])
            .parent(rf("/m", parent_port))
            .children(vec![
                rf("/m/sub", sub_port),
                rf("/m/us", us_port),
                rf("/m/us-east", us_east_port),
            ])
            .build()
            .unwrap()
    }

    fn sim_refs(
        parent_port: u16,
        sub_port: u16,
        us_port: u16,
        us_east_port: u16,
        ref_ttl: u16,
    ) -> (Option<Referral>, BTreeMap<Path, Referral>) {
        let rf = |p: &str, target: u16| Referral {
            path: Path::from(p.to_owned()),
            ttl: Some(ref_ttl),
            addrs: GPooled::orphan(vec![(local(target), Auth::Anonymous)]),
        };
        let parent = Some(rf("/m", parent_port));
        let mut children = BTreeMap::new();
        children.insert(Path::from("/m/sub"), rf("/m/sub", sub_port));
        children.insert(Path::from("/m/us"), rf("/m/us", us_port));
        children.insert(Path::from("/m/us-east"), rf("/m/us-east", us_east_port));
        (parent, children)
    }

    async fn raw_write_connect(
        srv: SocketAddr,
        write_addr: SocketAddr,
    ) -> (Channel, ServerHelloWrite) {
        let mut con = TcpStream::connect(srv).await.unwrap();
        con.set_nodelay(true).unwrap();
        channel::write_raw(&mut con, &3u64).await.unwrap();
        assert_eq!(channel::read_raw::<u64, _, 1024>(&mut con).await.unwrap(), 3);
        let hello = ClientHello::WriteOnly(ClientHelloWrite {
            write_addr,
            auth: AuthWrite::Anonymous,
            priority: PublisherPriority::Normal,
        });
        channel::write_raw(&mut con, &hello).await.unwrap();
        let sh: ServerHelloWrite =
            channel::read_raw::<_, _, { 64 * 1024 }>(&mut con).await.unwrap();
        (Channel::new::<ClientCtx, TcpStream>(None, con), sh)
    }

    async fn raw_send_batch(con: &mut Channel, batch: &[ToWrite]) -> Vec<FromWrite> {
        for m in batch {
            con.queue_send(m).unwrap();
        }
        con.flush().await.unwrap();
        let expected = batch.iter().filter(|m| !matches!(m, ToWrite::Heartbeat)).count();
        let mut out = Vec::with_capacity(expected);
        while out.len() < expected {
            con.receive_batch(&mut out).await.unwrap();
        }
        out
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 24, ..ProptestConfig::default() })]

        #[test]
        fn sim_server_matches_real_server(ops in prop::collection::vec(arb_diff_op(), 1..=14)) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let port = free_port();
                let (mut parent_p, mut sub_p, us_p, us_east_p, mut ref_ttl) =
                    (30001u16, 30002u16, 30003u16, 30004u16, 5u16);
                let cfg = make_server_cfg(port, 120, parent_p, sub_p, us_p, us_east_p, ref_ttl);
                let real = Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0)
                    .await
                    .unwrap();
                let (sim_parent, sim_children) =
                    sim_refs(parent_p, sub_p, us_p, us_east_p, ref_ttl);
                let now = Instant::now();
                let mut sim = SimServer::new(
                    local(port),
                    sim_parent.clone(),
                    sim_children.clone(),
                    Duration::from_secs(120),
                );
                sim.start(sim_parent, sim_children, Duration::from_secs(120));

                let write_addr = local(9999);
                let (mut ch, real_h) = raw_write_connect(local(port), write_addr).await;
                let (sim_ttl, sim_expired) =
                    sim.hello(now, write_addr, PublisherPriority::Normal);
                assert_eq!(real_h.ttl, sim_ttl);
                assert_eq!(real_h.ttl_expired, sim_expired);
                assert_eq!(real_h.mount, Some(sim.mount()));

                for op in ops {
                    match op {
                        DiffOp::Batch(batch) => {
                            let real_r = raw_send_batch(&mut ch, &batch).await;
                            let sim_r = sim.handle_batch(now, write_addr, &batch).unwrap();
                            assert_eq!(real_r, sim_r, "reply mismatch for batch {batch:?}");
                        }
                        DiffOp::Reconnect => {
                            drop(ch);
                            let (new_ch, rh) = raw_write_connect(local(port), write_addr).await;
                            ch = new_ch;
                            let (sttl, sexp) =
                                sim.hello(now, write_addr, PublisherPriority::Normal);
                            assert_eq!(rh.ttl, sttl);
                            assert_eq!(rh.ttl_expired, sexp);
                            assert_eq!(rh.mount, Some(sim.mount()));
                        }
                        DiffOp::Reload { new_child_port, new_parent_port, new_ttl } => {
                            parent_p = new_parent_port;
                            sub_p = new_child_port;
                            ref_ttl = new_ttl;
                            let new_cfg = make_server_cfg(
                                port, 120, parent_p, sub_p, us_p, us_east_p, ref_ttl,
                            );
                            real.reload(&new_cfg).await.unwrap();
                            let (sp, sc) = sim_refs(parent_p, sub_p, us_p, us_east_p, ref_ttl);
                            sim.reload(sp, &sc);
                        }
                    }
                }

                // Compare final resolved state for kept paths.
                let rcfg = ClientConfig::from_file(
                    cfile::ConfigBuilder::default()
                        .addrs(vec![(local(port), cfile::Auth::Anonymous)])
                        .default_auth(DefaultAuthMech::Anonymous)
                        .build()
                        .unwrap(),
                )
                .unwrap();
                let reader = ResolverRead::new(rcfg, DesiredAuth::Anonymous);
                let check_paths: Vec<Path> = ["/m/0", "/m/1", "/m/v", "/m/v/0", "/m/us/0"]
                    .iter()
                    .map(|s| Path::from((*s).to_owned()))
                    .collect();
                let (pubs, resolved) = reader.resolve(check_paths.clone()).await.unwrap();
                for (path, res) in check_paths.iter().zip(resolved.iter()) {
                    let res = res.as_ref().unwrap();
                    let real_by: BTreeSet<SocketAddr> = res
                        .publishers
                        .iter()
                        .map(|p| pubs[&PublisherKey::new(res.resolver, p.id)].addr)
                        .collect();
                    let (sim_by, sim_flags, alt_flags) = sim.resolve_exact(path);
                    assert_eq!(real_by, sim_by, "resolved publishers mismatch at {path}");
                    if !sim_by.is_empty() {
                        assert!(
                            res.flags == sim_flags
                                || alt_flags.is_some_and(|af| res.flags == af),
                            "resolved flags mismatch at {path}: real={}, sim={sim_flags}, alt={alt_flags:?}",
                            res.flags
                        );
                    }
                }
                drop(ch);
                drop(real);
            });
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sim_server_ttl_expiry_matches_real_server() {
        let port = free_port();
        let cfg = make_server_cfg(port, 1, 30001, 30002, 30003, 30004, 5);
        let real =
            Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0).await.unwrap();
        let (sp, sc) = sim_refs(30001, 30002, 30003, 30004, 5);
        let mut now = Instant::now();
        let mut sim =
            SimServer::new(local(port), sp.clone(), sc.clone(), Duration::from_secs(1));
        sim.start(sp, sc, Duration::from_secs(1));

        let write_addr = local(9998);
        let (mut ch, rh) = raw_write_connect(local(port), write_addr).await;
        let (_, sexp) = sim.hello(now, write_addr, PublisherPriority::Normal);
        assert!(rh.ttl_expired && sexp);

        let batch = vec![ToWrite::Publish(Path::from("/m/0"))];
        assert_eq!(
            raw_send_batch(&mut ch, &batch).await,
            sim.handle_batch(now, write_addr, &batch).unwrap()
        );
        // Drop without waiting -> reconnect within TTL -> ttl_expired == false
        drop(ch);
        let (ch2, rh2) = raw_write_connect(local(port), write_addr).await;
        let (_, sexp2) = sim.hello(now, write_addr, PublisherPriority::Normal);
        assert!(!rh2.ttl_expired && !sexp2);
        drop(ch2);

        // Wait past writer_ttl (1s) with no activity -> expires on both!
        tokio::time::sleep(Duration::from_millis(2500)).await;
        now += Duration::from_secs(3);
        let (_ch3, rh3) = raw_write_connect(local(port), write_addr).await;
        let (_, sexp3) = sim.hello(now, write_addr, PublisherPriority::Normal);
        assert!(rh3.ttl_expired && sexp3);
        assert!(!sim.lists(write_addr, &Path::from("/m/0"), PubKind::Val));
        drop(real);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn sim_server_permissions_match_real_server() {
        let port = free_port();
        let child_port = free_port();
        let m = sfile::MemberServerBuilder::default()
            .auth(sfile::Auth::Tls {
                name: literal!("resolver.example.com"),
                trusted: literal!("../cfg/tls/ca/certificate"),
                certificate: literal!("../cfg/tls/resolver/certificate"),
                private_key: literal!("../cfg/tls/resolver/private.key"),
            })
            .addr(local(port))
            .bind_addr(IpAddr::V4(Ipv4Addr::LOCALHOST))
            .id_map_command(literal!("../cfg/tls/id"))
            .build()
            .unwrap();
        let child_ref_file = sfile::Referral {
            path: literal!("/a"),
            ttl: Some(5),
            addrs: vec![(
                local(child_port),
                sfile::RefAuth::Tls(literal!("resolver.example.com")),
            )],
        };
        let perms = PMap(HashMap::from([(
            literal!("/ok"),
            HashMap::from([(literal!("user"), literal!("swlpd"))]),
        )]));
        let cfg = sfile::ConfigBuilder::default()
            .member_servers(vec![m])
            .children(vec![child_ref_file])
            .perms(perms)
            .build()
            .unwrap();
        let _real =
            Server::new(ServerConfig::from_file(cfg).unwrap(), false, 0).await.unwrap();

        let mut ccfg = ClientConfig::load("../cfg/tls/publisher/client.json").unwrap();
        ccfg.addrs[0].0 = local(port);
        ccfg.detach();
        let tls_cfg = ccfg.tls.clone().unwrap();
        let tls_conn = crate::tls::CachedConnector::new(tls_cfg);
        let tls_ctx = tls_conn.load("resolver.example.com").unwrap();
        let identity = tls_conn.default_identity().name.clone();

        // Bind a local listener to answer the resolver's TLS ownership check.
        let own_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let write_addr = own_listener.local_addr().unwrap();

        let mut tcp = TcpStream::connect(local(port)).await.unwrap();
        tcp.set_nodelay(true).unwrap();
        channel::write_raw(&mut tcp, &3u64).await.unwrap();
        assert_eq!(channel::read_raw::<u64, _, 1024>(&mut tcp).await.unwrap(), 3);
        let hello = ClientHello::WriteOnly(ClientHelloWrite {
            write_addr,
            auth: AuthWrite::Tls { name: identity.into() },
            priority: PublisherPriority::Normal,
        });
        channel::write_raw(&mut tcp, &hello).await.unwrap();
        let sname = rustls_pki_types::ServerName::try_from("resolver.example.com")
            .unwrap()
            .to_owned();
        let tls_stream = tls_ctx.connect(sname, tcp).await.unwrap();
        let mut ch = Channel::new::<ClientCtx, tokio_rustls::client::TlsStream<TcpStream>>(
            None, tls_stream,
        );
        let sh: ServerHelloWrite = ch.receive().await.unwrap();
        assert!(sh.refused.is_none());
        let secret: crate::protocol::resolver::Secret = ch.receive().await.unwrap();
        let own_task = tokio::spawn(async move {
            let (sock, _) = own_listener.accept().await.unwrap();
            let mut oc = Channel::new::<ClientCtx, TcpStream>(None, sock);
            assert_eq!(oc.receive::<u64>().await.unwrap(), 3);
            oc.send_one(&3u64).await.unwrap();
            let _: crate::protocol::publisher::Hello = oc.receive().await.unwrap();
            let chall: crate::protocol::resolver::AuthChallenge =
                oc.receive().await.unwrap();
            let ans = crate::utils::make_sha3_token([
                &chall.challenge.to_be_bytes()[..],
                &secret.0.to_be_bytes()[..],
            ]);
            oc.send_one(&ans).await.unwrap();
        });
        ch.send_one(&crate::protocol::resolver::ReadyForOwnershipCheck).await.unwrap();
        own_task.await.unwrap();

        let mut sim_children = BTreeMap::new();
        sim_children.insert(
            Path::from("/a"),
            Referral {
                path: Path::from("/a"),
                ttl: Some(5),
                addrs: GPooled::orphan(vec![(
                    local(child_port),
                    Auth::Tls { name: literal!("resolver.example.com") },
                )]),
            },
        );
        let now = Instant::now();
        let mut sim = SimServer::new(
            local(port),
            None,
            sim_children.clone(),
            Duration::from_secs(120),
        );
        sim.start(None, sim_children, Duration::from_secs(120));
        // Everything outside /ok is denied on the real server!
        sim.denied_publish.insert(Path::from("/denied"));
        sim.denied_default.insert(Path::from("/denied"));
        sim.denied_publish.insert(Path::from("/a"));
        sim.denied_default.insert(Path::from("/a"));
        sim.hello(now, write_addr, PublisherPriority::Normal);

        // /ok/0 -> Published, /denied/0 -> Denied, /a/0 -> Referral (beats Denied!),
        // Unpublish(/denied/0) -> Unpublished, Clear -> Unpublished on BOTH!
        let batch = vec![
            ToWrite::Publish(Path::from("/ok/0")),
            ToWrite::Publish(Path::from("/denied/0")),
            ToWrite::PublishDefault(Path::from("/denied/1")),
            ToWrite::Publish(Path::from("/a/0")),
            ToWrite::Unpublish(Path::from("/denied/0")),
            ToWrite::Clear,
        ];
        let real_r = raw_send_batch(&mut ch, &batch).await;
        let sim_r = sim.handle_batch(now, write_addr, &batch).unwrap();
        assert_eq!(real_r, sim_r);
        // Also test without Clear so /a/0 isn't short-circuited before Clear!
        let batch2 = vec![
            ToWrite::Publish(Path::from("/ok/0")),
            ToWrite::Publish(Path::from("/denied/0")),
            ToWrite::PublishDefault(Path::from("/denied/1")),
            ToWrite::Publish(Path::from("/a/0")),
            ToWrite::Unpublish(Path::from("/denied/0")),
        ];
        let real_r2 = raw_send_batch(&mut ch, &batch2).await;
        let sim_r2 = sim.handle_batch(now, write_addr, &batch2).unwrap();
        assert_eq!(real_r2, sim_r2);
        assert!(matches!(real_r2[1], FromWrite::Denied));
        assert!(matches!(real_r2[2], FromWrite::Denied));
        assert!(matches!(real_r2[3], FromWrite::Referral(_)));
    }
}

#[path = "write_client_bfs.rs"]
mod bfs;
