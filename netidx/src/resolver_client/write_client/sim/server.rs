use super::super::*;
use crate::resolver_server::check_referral;
use poolshark::local::LPooled;
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    time::Duration,
};
use tokio::time::Instant;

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

    pub(super) fn handle_publish(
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

    pub(super) fn handle_unpublish(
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
