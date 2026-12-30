use super::*;

pub(super) struct PathWalk {
    /// Non-failed servers reached by the walk that have no live referral for `path`.
    pub(super) up_keepers: LPooled<Vec<SocketAddr>>,
    /// Failed servers in a cluster where at least one non-failed server keeps `path`.
    pub(super) failed_keepers: LPooled<Vec<SocketAddr>>,
    /// Failed servers in an all-failed (`cut_off`) cluster reached after a referral.
    pub(super) cut_off_failed: LPooled<Vec<SocketAddr>>,
    /// Servers reached by following the last-known referrals of `cut_off_failed`.
    pub(super) behind_cut_off: LPooled<Vec<SocketAddr>>,
    /// Every server reached in any cluster during the walk.
    pub(super) reached: LPooled<Vec<SocketAddr>>,
    /// Unconfirmed (`None` or `Pending`) members omitted from `up_keepers` because a
    /// sibling in their cluster holds a referral for `path`.
    pub(super) skipped_unconfirmed: LPooled<Vec<SocketAddr>>,
    /// True if `default_set` itself has every member `Failed`.
    pub(super) default_cut_off: bool,
    /// True if any cluster encountered in the walk had every member `Failed`.
    pub(super) cut_off: bool,
    /// True if the walk followed at least one referral, found no `up_keepers`, and `!cut_off`.
    pub(super) cycle: bool,
}

pub(super) enum TargetDecision {
    Keep,
    Stranded,
    Move(Target),
}

impl Core {
    pub(super) fn is_member_failed(&self, addr: SocketAddr) -> bool {
        self.members
            .get(&addr)
            .is_some_and(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))))
    }

    pub(super) fn is_member_reconnecting(&self, addr: SocketAddr) -> bool {
        self.members.get(&addr).is_some_and(|c| c.reconnecting)
    }

    pub(super) fn member_mount(&self, addr: SocketAddr) -> &Path {
        self.members
            .get(&addr)
            .and_then(|c| c.mount.as_ref())
            .unwrap_or(&self.default_ref.path)
    }

    pub(super) fn referral_prefix_matches_path(
        &self,
        prefix: &Path,
        path: &Path,
    ) -> bool {
        if &**prefix == "/" { true } else { Path::is_parent(prefix, path) }
    }

    pub(super) fn member_prefix_matches_path(
        &self,
        addr: SocketAddr,
        prefix: &Path,
        path: &Path,
    ) -> bool {
        if &**prefix == "/" {
            let mount = self.member_mount(addr);
            &**mount == "/" || !Path::is_parent(mount, path)
        } else {
            Path::is_parent(prefix, path)
        }
    }

    pub(super) fn record_referral_auth(
        &mut self,
        now: Instant,
        r: &Referral,
        out: &mut Vec<Output>,
    ) {
        let mut to_replace: LPooled<Vec<(SocketAddr, Auth)>> = LPooled::take();
        for (addr, auth) in r.addrs.iter() {
            if self.default_set.contains(addr) {
                self.known_auth.entry(*addr).or_insert_with(|| auth.clone());
                continue;
            }
            match self.members.get(addr) {
                None => {
                    self.known_auth.insert(*addr, auth.clone());
                }
                Some(con) => {
                    if con.auth != *auth
                        && matches!(con.unavailable, Some(Unavailable::Failed(_)))
                    {
                        self.known_auth.insert(*addr, auth.clone());
                        to_replace.push((*addr, auth.clone()));
                    }
                }
            }
        }
        for (addr, new_auth) in to_replace.drain(..) {
            self.replace_member_auth(now, addr, new_auth, out);
        }
    }

    pub(super) fn record_referred_prefix(&mut self, referrer: SocketAddr, r: &Referral) {
        let prefixes = self.referred_by.entry(referrer).or_insert_with(LPooled::take);
        if !prefixes.contains(&r.path) {
            prefixes.push(r.path.clone());
        }
    }

    pub(super) fn remove_from_holding(&mut self, addr: SocketAddr, key: &PubKey) -> bool {
        let mut removed = false;
        let in_group =
            self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
        if let Some(con) = self.members.get_mut(&addr) {
            if con.holding.swap_remove(key).is_some() {
                removed = true;
            }
            if !in_group {
                con.refused.swap_remove(key);
            }
        }
        if let Some(holders) = self.migrating.get_mut(key) {
            let before = holders.len();
            holders.retain(|a| *a != addr);
            if holders.len() != before {
                removed = true;
            }
            if holders.is_empty() {
                self.migrating.remove(key);
            }
        }
        removed
    }

    pub(super) fn add_to_holding(
        &mut self,
        addr: SocketAddr,
        key: PubKey,
        seq: u64,
        msg: ToWrite,
    ) {
        if let Some(con) = self.members.get_mut(&addr) {
            con.holding.insert(key.clone(), (seq, msg));
        }
        let holders = self.migrating.entry(key).or_insert_with(LPooled::take);
        if !holders.contains(&addr) {
            holders.push(addr);
        }
    }

    fn member_holds_under_prefix(&self, addr: SocketAddr, prefix: &Path) -> bool {
        self.members.get(&addr).is_some_and(|con| {
            con.holding
                .keys()
                .any(|k| self.member_prefix_matches_path(addr, prefix, &k.path))
                || con.groups.iter().any(|gid| {
                    self.groups.get(gid).is_some_and(|g| {
                        g.published.keys().any(|k| {
                            self.member_prefix_matches_path(addr, prefix, &k.path)
                        })
                    })
                })
        })
    }

    fn strand_key(
        &mut self,
        now: Instant,
        key: &PubKey,
        seq: u64,
        referrer: Option<SocketAddr>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        self.move_desired_to_group(
            now,
            key,
            self.stranded_group,
            None,
            referrer,
            extra_unpubs,
        );
        self.release_migrating(now, key, seq, extra_unpubs);
        self.referral_hops.remove(key);
        self.schedule_stranded_retry(now);
    }

    pub(super) fn release_migrating(
        &mut self,
        now: Instant,
        key: &PubKey,
        seq: u64,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        if self.migrating.is_empty() {
            return;
        }
        let Some(mut holders) = self.migrating.remove(key) else { return };
        let still_desired = self.desired.contains_key(key);
        let walk = still_desired.then(|| self.walk_path(now, &key.path));
        let accepted_in_group =
            still_desired && self.key_accepted_by_live_member_in_group(now, key, seq);
        let mut kept: LPooled<Vec<SocketAddr>> = LPooled::take();
        for addr in holders.drain(..) {
            let in_group =
                self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
            if !in_group
                && let Some(w) = &walk
                && w.cut_off
                && self.members.get(&addr).is_some_and(|c| {
                    c.unavailable.is_none()
                        && c.may_have_key(key)
                        && !c.refused.contains_key(key)
                })
                && self.member_confirmed_referral(now, addr, &key.path).is_none()
                && (!accepted_in_group
                    || (w.default_cut_off
                        && self.is_behind_cut_off_default(now, addr, &key.path))
                    || (!w.default_cut_off && w.behind_cut_off.contains(&addr)))
            {
                kept.push(addr);
                continue;
            }
            if let Some(con) = self.members.get_mut(&addr) {
                con.holding.swap_remove(key);
                if !in_group {
                    con.refused.swap_remove(key);
                    extra_unpubs.push((addr, key.clone(), seq));
                }
            }
        }
        if !kept.is_empty() {
            self.migrating.insert(key.clone(), kept);
        }
    }

    /// Move `key` from its current `TargetGroup` to `new_group`.
    /// Live old members (except `exclude_from_holding` and members already in `new_group`)
    /// stay in sparse make-before-break `holding`/`migrating`; failed old members that may
    /// have received `key` are queued directly into `extra_unpubs` so a dead server never
    /// pins `holding`.
    pub(super) fn move_desired_to_group(
        &mut self,
        now: Instant,
        key: &PubKey,
        new_group: GroupId,
        override_entry: Option<(u64, ToWrite)>,
        exclude_from_holding: Option<SocketAddr>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        let Some(old_group) = self.desired.get(key).map(|m| m.group) else { return };
        let Some((seq, msg)) = (if old_group == new_group {
            if let Some(pair) = override_entry {
                self.groups
                    .get_mut(&new_group)
                    .unwrap()
                    .insert_published(key.clone(), pair.clone());
                Some(pair)
            } else {
                None
            }
        } else {
            let removed = self.groups.get_mut(&old_group).unwrap().remove_published(key);
            let pair = override_entry.or(removed);
            if let Some((s, m)) = &pair {
                self.groups
                    .get_mut(&new_group)
                    .unwrap()
                    .insert_published(key.clone(), (*s, m.clone()));
                self.desired.get_mut(key).unwrap().group = new_group;
            }
            pair
        }) else {
            return;
        };

        let new_members = self.target_members(&self.groups[&new_group].target);
        if let Some(holders) = self.migrating.get_mut(key) {
            let mut moved_back: LPooled<Vec<SocketAddr>> = LPooled::take();
            holders.retain(|a| {
                if new_members.contains(a) {
                    moved_back.push(*a);
                    false
                } else {
                    true
                }
            });
            let empty = holders.is_empty();
            for addr in moved_back.drain(..) {
                if let Some(con) = self.members.get_mut(&addr) {
                    con.holding.swap_remove(key);
                }
            }
            if empty {
                self.migrating.remove(key);
            } else if let Some(holders) = self.migrating.get(key) {
                for &addr in holders.iter() {
                    if let Some(con) = self.members.get_mut(&addr) {
                        con.holding.insert(key.clone(), (seq, msg.clone()));
                    }
                }
            }
        }
        if old_group == new_group {
            return;
        }
        let old_members = self.target_members(&self.groups[&old_group].target);
        for &old_addr in old_members.iter() {
            if new_members.contains(&old_addr) {
                continue;
            }
            let failed = self.is_member_failed(old_addr);
            let confirmed_ref =
                self.member_confirmed_referral(now, old_addr, &key.path).is_some();
            if let Some(con) = self.members.get_mut(&old_addr) {
                if Some(old_addr) == exclude_from_holding
                    || confirmed_ref
                    || !con.may_have_key(key)
                {
                    con.refused.swap_remove(key);
                    continue;
                }
                if failed {
                    con.refused.swap_remove(key);
                    extra_unpubs.push((old_addr, key.clone(), seq));
                    continue;
                }
                con.holding.insert(key.clone(), (seq, msg.clone()));
                let holders =
                    self.migrating.entry(key.clone()).or_insert_with(LPooled::take);
                if !holders.contains(&old_addr) {
                    holders.push(old_addr);
                }
            }
        }
    }

    pub(super) fn member_live_referral(
        &self,
        now: Instant,
        addr: SocketAddr,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        let con = self.members.get(&addr)?;
        if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
            return None;
        }
        let mount = con.mount.as_ref().unwrap_or(&self.default_ref.path);
        con.referred.lookup(now, mount, path)
    }

    pub(super) fn member_confirmed_referral(
        &self,
        now: Instant,
        addr: SocketAddr,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        let con = self.members.get(&addr)?;
        if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
            return None;
        }
        let mount = con.mount.as_ref().unwrap_or(&self.default_ref.path);
        con.referred.lookup_confirmed(now, mount, path)
    }

    pub(super) fn walk_path(&self, now: Instant, path: &Path) -> PathWalk {
        self.walk_from(now, self.default_set.clone(), path)
    }

    pub(super) fn lookup_last_referral(
        &self,
        addr: SocketAddr,
        path: &Path,
    ) -> Option<(&str, &MemberSet)> {
        if let Some(con) = self.members.get(&addr) {
            if !con.referred.is_empty() {
                let mount = con.mount.as_ref().unwrap_or(&self.default_ref.path);
                return con.referred.lookup_any(mount, path);
            }
            if con.unavailable.is_none() && !con.reconnecting {
                return None;
            }
        }
        let (mount_opt, referred) = self.last_referrals.get(&addr)?;
        let mount = mount_opt.as_ref().unwrap_or(&self.default_ref.path);
        referred.lookup_any(mount, path)
    }

    pub(super) fn schedule_stranded_retry(&mut self, now: Instant) {
        let g = self.groups.get_mut(&self.stranded_group).unwrap();
        if g.retry_at.is_none() {
            g.schedule_retry(now);
        }
    }

    pub(super) fn bump_referral_hops(&mut self, key: &PubKey) -> usize {
        let hops = self.referral_hops.entry(key.clone()).or_insert(0);
        *hops = hops.saturating_add(1);
        *hops as usize
    }

    pub(super) fn is_behind_cut_off_default(
        &self,
        now: Instant,
        addr: SocketAddr,
        path: &Path,
    ) -> bool {
        if self.member_confirmed_referral(now, addr, path).is_some() {
            return false;
        }
        let mut bq: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        let mut bvis: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            bvis.push(m);
            bq.push_back(m);
        }
        while let Some(u) = bq.pop_front() {
            if let Some((_, next_set)) = self.lookup_last_referral(u, path) {
                for &m in next_set.iter() {
                    if m == addr {
                        return true;
                    }
                    if !bvis.contains(&m) {
                        bvis.push(m);
                        bq.push_back(m);
                    }
                }
            }
        }
        false
    }

    pub(super) fn absorb_cut_off_acceptor(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        key: &PubKey,
        dirty: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) -> bool {
        let Some(cur_gid) = self.desired.get(key).map(|m| m.group) else {
            return false;
        };
        if self.group_contains(cur_gid, addr) {
            return false;
        }
        if !self.members.get(&addr).is_some_and(|c| {
            c.unavailable.is_none() && c.may_have_key(key) && !c.refused.contains_key(key)
        }) {
            return false;
        }
        let walk = self.walk_path(now, &key.path);
        let behind = |m: SocketAddr| {
            walk.cut_off
                && ((walk.default_cut_off
                    && self.is_behind_cut_off_default(now, m, &key.path))
                    || (!walk.default_cut_off
                        && walk.behind_cut_off.contains(&m)
                        && self.member_confirmed_referral(now, m, &key.path).is_none()))
        };
        if !behind(addr) {
            return false;
        }
        let cur_target = self.groups[&cur_gid].target.clone();
        let mut next: LPooled<Vec<SocketAddr>> = LPooled::take();
        if cur_target != Target::Stranded {
            next.extend(self.target_members(&cur_target).iter().copied());
        }
        if !next.contains(&addr) {
            next.push(addr);
        }
        if let Some(holders) = self.migrating.get(key) {
            for &m in holders.iter() {
                if !next.contains(&m)
                    && self.members.get(&m).is_some_and(|c| {
                        c.unavailable.is_none()
                            && c.may_have_key(key)
                            && !c.refused.contains_key(key)
                    })
                    && behind(m)
                {
                    next.push(m);
                }
            }
        }
        let new_target = self.target_for_set(MemberSet::from_slice(&next));
        let new_gid = self.ensure_group(new_target);
        self.move_desired_to_group(now, key, new_gid, None, None, extra_unpubs);
        dirty.push(key.path.clone());
        true
    }

    pub(super) fn hold_cut_off_acceptor(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        key: &PubKey,
        dirty: &mut LPooled<Vec<Path>>,
    ) -> bool {
        let Some((cur_gid, _, cur_seq, cur_msg)) = self.desired_seq_msg(key) else {
            return false;
        };
        if self.group_contains(cur_gid, addr) {
            return false;
        }
        if !self.members.get(&addr).is_some_and(|c| {
            c.unavailable.is_none() && c.may_have_key(key) && !c.refused.contains_key(key)
        }) || self.member_confirmed_referral(now, addr, &key.path).is_some()
        {
            return false;
        }
        let walk = self.walk_path(now, &key.path);
        if !walk.cut_off || self.key_accepted_by_live_member_in_group(now, key, cur_seq) {
            return false;
        }
        self.add_to_holding(addr, key.clone(), cur_seq, cur_msg);
        dirty.push(key.path.clone());
        true
    }

    pub(super) fn should_rescue_cut_off_unpub(
        &self,
        now: Instant,
        addr: SocketAddr,
        key: &PubKey,
    ) -> Option<(u64, ToWrite, bool)> {
        let (cur_gid, _, seq, msg) = self.desired_seq_msg(key)?;
        let con = self.members.get(&addr)?;
        let mount = con.mount.as_ref().unwrap_or(&self.default_ref.path);
        if !con.may_have_key(key)
            || con.refused.contains_key(key)
            || con.referred.lookup_confirmed(now, mount, &key.path).is_some()
        {
            return None;
        }
        let walk = self.walk_path(now, &key.path);
        if !walk.cut_off {
            return None;
        }
        let behind = (walk.default_cut_off
            && self.is_behind_cut_off_default(now, addr, &key.path))
            || (!walk.default_cut_off && walk.behind_cut_off.contains(&addr));
        if !behind && self.key_accepted_by_live_member_in_group(now, key, seq) {
            return None;
        }
        Some((seq, msg, self.group_contains(cur_gid, addr)))
    }

    pub(super) fn walk_for_key(
        &self,
        now: Instant,
        path: &Path,
        cur_target: Option<&Target>,
    ) -> PathWalk {
        let walk = self.walk_path(now, path);
        if walk.default_cut_off
            && let Some(Target::Cluster(cur_set)) = cur_target
        {
            let mut res = self.walk_from(now, cur_set.clone(), path);
            for &m in walk.skipped_unconfirmed.iter() {
                if !res.skipped_unconfirmed.contains(&m) {
                    res.skipped_unconfirmed.push(m);
                }
            }
            return res;
        }
        walk
    }

    fn walk_from(&self, now: Instant, start: MemberSet, path: &Path) -> PathWalk {
        let mut up_keepers: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut failed_keepers: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut cut_off_failed: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut behind_cut_off: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut reached: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut skipped_unconfirmed: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<(MemberSet, bool, bool)>> = LPooled::take();
        let mut default_cut_off = false;
        let mut cut_off = false;
        let mut saw_referral = false;

        queue.push_back((start, true, false));
        while let Some((cluster, is_default, is_child_ref)) = queue.pop_front() {
            let mut connected: SmallVec<[(SocketAddr, &MemberCon); 4]> = SmallVec::new();
            let mut unconfirmed: SmallVec<[(SocketAddr, Option<&MemberCon>); 4]> =
                SmallVec::new();
            let mut cluster_failed: SmallVec<[(SocketAddr, &MemberCon); 4]> =
                SmallVec::new();
            let mut any_not_down = false;
            let mut any_confirmed_up = false;
            for &addr in cluster.iter() {
                if !reached.contains(&addr) {
                    reached.push(addr);
                }
                match self.members.get(&addr) {
                    Some(c) if matches!(c.unavailable, Some(Unavailable::Failed(_))) => {
                        cluster_failed.push((addr, c));
                    }
                    Some(c) if c.unavailable.is_none() => {
                        connected.push((addr, c));
                        if !c.reconnecting {
                            any_not_down = true;
                            any_confirmed_up = true;
                        }
                    }
                    other => {
                        unconfirmed.push((addr, other));
                        any_not_down = true;
                    }
                }
            }
            let has_down_ref = |addr: SocketAddr, c: &MemberCon| {
                let mount = c.mount.as_ref().unwrap_or(&self.default_ref.path);
                let found = if !c.referred.is_empty() {
                    c.referred.lookup_any(mount, path)
                } else {
                    self.lookup_last_referral(addr, path)
                };
                found.is_some_and(|(rp, _)| !(is_child_ref && rp == "/"))
            };
            let down_has_ref = !any_confirmed_up
                && (cluster_failed.iter().any(|&(a, c)| has_down_ref(a, c))
                    || connected.iter().any(|&(a, c)| {
                        let mount = c.mount.as_ref().unwrap_or(&self.default_ref.path);
                        c.referred.lookup(now, mount, path).is_none()
                            && has_down_ref(a, c)
                    }));
            if !any_not_down || down_has_ref {
                for (addr, _) in unconfirmed {
                    if !skipped_unconfirmed.contains(&addr) {
                        skipped_unconfirmed.push(addr);
                    }
                }
                cut_off = true;
                if is_default {
                    default_cut_off = true;
                } else {
                    for &addr in cluster.iter() {
                        if !cut_off_failed.contains(&addr) {
                            cut_off_failed.push(addr);
                        }
                    }
                }
                continue;
            }
            let mut cluster_has_keeper = false;
            let mut cluster_referred = false;
            for (addr, c) in connected {
                if visited.contains(&addr) {
                    if up_keepers.contains(&addr) {
                        cluster_has_keeper = true;
                    }
                    continue;
                }
                visited.push(addr);
                let mount = c.mount.as_ref().unwrap_or(&self.default_ref.path);
                match c.referred.lookup(now, mount, path) {
                    None => {
                        if !up_keepers.contains(&addr) {
                            up_keepers.push(addr);
                        }
                        cluster_has_keeper = true;
                    }
                    Some((ref_path, next_set)) => {
                        saw_referral = true;
                        if !(is_child_ref && ref_path == "/") {
                            cluster_referred = true;
                        }
                        if !next_set.is_empty() {
                            queue.push_back((next_set.clone(), false, ref_path != "/"));
                        }
                    }
                }
            }
            let mut unconfirmed_no_ref: SmallVec<[SocketAddr; 4]> = SmallVec::new();
            for (addr, con) in unconfirmed {
                if visited.contains(&addr) {
                    if up_keepers.contains(&addr) {
                        cluster_has_keeper = true;
                    }
                    continue;
                }
                let referral = con.and_then(|c| {
                    let mount = c.mount.as_ref().unwrap_or(&self.default_ref.path);
                    c.referred.lookup(now, mount, path)
                });
                match referral {
                    Some((ref_path, next_set)) => {
                        visited.push(addr);
                        saw_referral = true;
                        if !next_set.is_empty() {
                            queue.push_back((next_set.clone(), false, ref_path != "/"));
                        }
                    }
                    None => unconfirmed_no_ref.push(addr),
                }
            }
            if cluster_has_keeper || !cluster_referred {
                for addr in unconfirmed_no_ref {
                    visited.push(addr);
                    if !up_keepers.contains(&addr) {
                        up_keepers.push(addr);
                    }
                    cluster_has_keeper = true;
                }
            } else {
                for addr in unconfirmed_no_ref {
                    if !skipped_unconfirmed.contains(&addr) {
                        skipped_unconfirmed.push(addr);
                    }
                }
            }
            if cluster_has_keeper {
                for &(addr, _) in cluster_failed.iter() {
                    if !cut_off_failed.contains(&addr) && !failed_keepers.contains(&addr)
                    {
                        failed_keepers.push(addr);
                    }
                }
            }
        }

        if up_keepers.is_empty() && !cut_off && !skipped_unconfirmed.is_empty() {
            for addr in skipped_unconfirmed.drain(..) {
                if !up_keepers.contains(&addr) {
                    up_keepers.push(addr);
                }
            }
        }

        if !cut_off_failed.is_empty() {
            let mut bq: LPooled<VecDeque<SocketAddr>> = LPooled::take();
            let mut bvis: LPooled<Vec<SocketAddr>> = LPooled::take();
            for &addr in cut_off_failed.iter() {
                bvis.push(addr);
                bq.push_back(addr);
            }
            while let Some(u) = bq.pop_front() {
                if let Some((_, next_set)) = self.lookup_last_referral(u, path) {
                    for &m in next_set.iter() {
                        if !behind_cut_off.contains(&m) {
                            behind_cut_off.push(m);
                        }
                        if !bvis.contains(&m) {
                            bvis.push(m);
                            bq.push_back(m);
                        }
                    }
                }
            }
        }

        let cycle = saw_referral && up_keepers.is_empty() && !cut_off;
        PathWalk {
            up_keepers,
            failed_keepers,
            cut_off_failed,
            behind_cut_off,
            reached,
            skipped_unconfirmed,
            default_cut_off,
            cut_off,
            cycle,
        }
    }

    pub(super) fn desired_target_for_key(
        &self,
        now: Instant,
        key: &PubKey,
        cur_target: Option<&Target>,
        walk: &PathWalk,
    ) -> TargetDecision {
        if walk.default_cut_off {
            return TargetDecision::Keep;
        }
        if walk.cycle {
            return TargetDecision::Stranded;
        }
        let cur_members = cur_target.map(|t| self.target_members(t));
        let mut next: LPooled<Vec<SocketAddr>> = LPooled::take();
        next.extend_from_slice(&walk.up_keepers);
        for &m in walk.failed_keepers.iter() {
            if !next.contains(&m) {
                next.push(m);
            }
        }
        if walk.cut_off {
            let migrating = self.migrating.get(key);
            for &m in cur_members
                .iter()
                .flat_map(|s| s.iter())
                .chain(migrating.iter().flat_map(|h| h.iter()))
            {
                let behind = walk.behind_cut_off.contains(&m)
                    && self.member_live_referral(now, m, &key.path).is_none();
                let same_cut_off = cur_members.as_ref().is_some_and(|s| s.contains(&m))
                    && walk.cut_off_failed.contains(&m);
                if (behind || same_cut_off) && !next.contains(&m) {
                    next.push(m);
                }
            }
            if next.is_empty() {
                for &m in walk.cut_off_failed.iter() {
                    if !next.contains(&m) {
                        next.push(m);
                    }
                }
            }
        }
        if next.is_empty() {
            return TargetDecision::Stranded;
        }
        let target = self.target_for_set(MemberSet::from_slice(&next));
        if cur_target == Some(&target) {
            TargetDecision::Keep
        } else {
            TargetDecision::Move(target)
        }
    }

    pub(super) fn route_path(&mut self, now: Instant, path: &Path) -> Target {
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        let found = self.router.lookup_path(now, path, &mut gc);
        if !gc.is_empty() {
            self.router.remove_expired(&gc);
        }
        match found {
            None => Target::Default,
            Some(r) => self.target_for_referral(&r),
        }
    }

    pub(super) fn ensure_failed_retries(
        &mut self,
        now: Instant,
        addrs: &mut LPooled<Vec<SocketAddr>>,
    ) {
        for m in addrs.drain(..) {
            let needs_sched = self.members.get(&m).is_some_and(|c| {
                matches!(c.unavailable, Some(Unavailable::Failed(_)))
                    && matches!(c.state, ConnState::Idle)
                    && c.retry_at.is_none()
            });
            if needs_sched {
                self.schedule_member_retry(now, m);
            }
        }
    }

    pub(super) fn open_unconfirmed_members(
        &mut self,
        now: Instant,
        addrs: &mut LPooled<Vec<SocketAddr>>,
        out: &mut Vec<Output>,
    ) {
        for m in addrs.drain(..) {
            let needs_open = match self.members.get(&m) {
                None => true,
                Some(c) => {
                    matches!(c.unavailable, Some(Unavailable::Pending))
                        && matches!(c.state, ConnState::Idle)
                        && c.retry_at.is_none()
                }
            };
            if needs_open {
                self.ensure_member(now, m, false, out);
                self.open_member(m, out);
            }
        }
    }

    pub(super) fn route_publish_target(
        &mut self,
        now: Instant,
        key: &PubKey,
        ensure_retry: &mut LPooled<Vec<SocketAddr>>,
        ensure_open: &mut LPooled<Vec<SocketAddr>>,
    ) -> Target {
        let cur_target =
            self.desired.get(&key).map(|m| self.groups[&m.group].target.clone());
        let walk = self.walk_path(now, &key.path);
        for &m in walk.reached.iter() {
            if self.is_member_failed(m) && !ensure_retry.contains(&m) {
                ensure_retry.push(m);
            }
        }
        for &m in walk.skipped_unconfirmed.iter() {
            if !ensure_open.contains(&m) {
                ensure_open.push(m);
            }
        }
        if walk.cycle {
            let mut ignored: LPooled<Vec<Path>> = LPooled::take();
            for &m in walk.reached.iter() {
                if !self.is_member_failed(m) && !self.is_member_reconnecting(m) {
                    self.clear_member_referred(m, &key.path, &mut ignored);
                }
            }
            return Target::Default;
        }
        if cur_target.is_none() {
            return self.route_path(now, &key.path);
        }
        if walk.default_cut_off {
            return match cur_target {
                Some(t) if t != Target::Stranded => t,
                _ => self.route_path(now, &key.path),
            };
        }
        match self.desired_target_for_key(now, key, cur_target.as_ref(), &walk) {
            TargetDecision::Keep => cur_target.unwrap_or(Target::Default),
            TargetDecision::Stranded => Target::Stranded,
            TargetDecision::Move(t) => t,
        }
    }

    /// Apply the unified walk after `referrer` referred `key` away, returning
    /// `(hop_target, stranded)` where `hop_target` contains only newly added members.
    pub(super) fn apply_walk_for_key(
        &mut self,
        now: Instant,
        key: &PubKey,
        seq: u64,
        referrer: Option<SocketAddr>,
        allow_hop: bool,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        out: &mut Vec<Output>,
    ) -> (Option<Target>, bool) {
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let cur_members = self.target_members(&cur_target);
        let walk = self.walk_for_key(now, &key.path, Some(&cur_target));
        let decision = self.desired_target_for_key(now, key, Some(&cur_target), &walk);
        let mut skipped = walk.skipped_unconfirmed;
        self.open_unconfirmed_members(now, &mut skipped, out);

        self.next_hop_gen += 1;
        let hop_gen = self.next_hop_gen;
        self.desired.get_mut(key).unwrap().hop_gen = hop_gen;

        match decision {
            TargetDecision::Stranded => {
                self.strand_key(now, key, seq, referrer, extra_unpubs);
                (None, true)
            }
            TargetDecision::Keep => (None, false),
            TargetDecision::Move(new_target) => {
                let new_members = self.target_members(&new_target);
                let mut added: LPooled<Vec<SocketAddr>> = LPooled::take();
                for &m in new_members.iter() {
                    if !cur_members.contains(&m) && Some(m) != referrer {
                        added.push(m);
                    }
                }
                if !added.is_empty()
                    && (!allow_hop || self.bump_referral_hops(key) > MAX_REFERRALS)
                {
                    self.strand_key(now, key, seq, referrer, extra_unpubs);
                    return (None, true);
                }
                let new_gid = self.ensure_group(new_target.clone());
                self.move_desired_to_group(
                    now,
                    key,
                    new_gid,
                    None,
                    referrer,
                    extra_unpubs,
                );
                if added.is_empty() {
                    if matches!(new_target, Target::Cluster(_))
                        && self.target_all_failed(&new_target)
                    {
                        let g = self.groups.get_mut(&new_gid).unwrap();
                        if g.retry_at.is_none() {
                            g.schedule_retry(now);
                        }
                    } else if self.key_accepted_by_live_member_in_group(now, key, seq)
                        || self.target_all_refused_or_failed(&new_target, key)
                    {
                        self.release_migrating(now, key, seq, extra_unpubs);
                    }
                    (None, false)
                } else {
                    let hop_target = self.target_for_set(MemberSet::from_slice(&added));
                    (Some(hop_target), false)
                }
            }
        }
    }

    pub(super) fn has_pending_wave_for_key(
        &self,
        addr: SocketAddr,
        key: &PubKey,
        seq: u64,
    ) -> bool {
        let Some(kf) = self.in_flight_keys.get(key) else { return false };
        kf.waves.iter().any(|&(wid, idx)| {
            self.waves.get(&wid).is_some_and(|w| {
                w.reclaim.is_none()
                    && w.pending_members.contains(&addr)
                    && w.items.get(idx).is_some_and(|it| {
                        PubKey::is_publish(&it.msg)
                            && it.key.as_ref() == Some(key)
                            && it.seq >= seq
                    })
            })
        })
    }

    pub(super) fn reconcile_key_list(
        &mut self,
        now: Instant,
        mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>>,
        out: &mut Vec<Output>,
    ) {
        if keys.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut ensure_retry: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut ensure_open: LPooled<Vec<SocketAddr>> = LPooled::take();

        for (cur_gid, key, seq, msg) in keys.drain(..) {
            let Some(meta) = self.desired.get(&key) else { continue };
            if meta.group != cur_gid {
                continue;
            }
            let Some((cur_seq, _)) = self.groups[&cur_gid].published.get(&key) else {
                continue;
            };
            if *cur_seq != seq {
                continue;
            }
            let cur_target = self.groups[&cur_gid].target.clone();
            let walk = self.walk_for_key(now, &key.path, Some(&cur_target));
            for &m in walk.reached.iter() {
                if self.is_member_failed(m) && !ensure_retry.contains(&m) {
                    ensure_retry.push(m);
                }
            }
            for &m in walk.skipped_unconfirmed.iter() {
                if !ensure_open.contains(&m) {
                    ensure_open.push(m);
                }
            }
            match self.desired_target_for_key(now, &key, Some(&cur_target), &walk) {
                TargetDecision::Keep => {
                    if matches!(cur_target, Target::Cluster(_))
                        && self.target_all_failed(&cur_target)
                    {
                        if let Some(g) = self.groups.get_mut(&cur_gid)
                            && g.retry_at.is_none()
                        {
                            g.schedule_retry(now);
                        }
                    } else if self.migrating.contains_key(&key)
                        && (self.key_accepted_by_live_member_in_group(now, &key, seq)
                            || self.target_all_refused_or_failed(&cur_target, &key))
                    {
                        self.release_migrating(now, &key, seq, &mut extra_unpubs);
                        dirty.push(key.path.clone());
                    }
                }
                TargetDecision::Stranded => {
                    if cur_target == Target::Stranded {
                        continue;
                    }
                    self.next_hop_gen += 1;
                    let hop_gen = self.next_hop_gen;
                    self.desired.get_mut(&key).unwrap().hop_gen = hop_gen;
                    self.strand_key(now, &key, seq, None, &mut extra_unpubs);
                    dirty.push(key.path.clone());
                }
                TargetDecision::Move(new_target) => {
                    let cur_members = self.target_members(&cur_target);
                    let new_members = self.target_members(&new_target);
                    let mut to_send: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in new_members.iter() {
                        if !cur_members.contains(&m) {
                            let idle_failed = self.members.get(&m).is_some_and(|c| {
                                matches!(c.unavailable, Some(Unavailable::Failed(_)))
                                    && matches!(c.state, ConnState::Idle)
                                    && c.degraded
                            });
                            if idle_failed {
                                if !ensure_retry.contains(&m) {
                                    ensure_retry.push(m);
                                }
                            } else if !self.has_pending_wave_for_key(m, &key, seq) {
                                to_send.push(m);
                            }
                        }
                    }
                    if !to_send.is_empty()
                        && cur_target != Target::Stranded
                        && self.bump_referral_hops(&key) > MAX_REFERRALS
                    {
                        self.next_hop_gen += 1;
                        let hop_gen = self.next_hop_gen;
                        self.desired.get_mut(&key).unwrap().hop_gen = hop_gen;
                        self.strand_key(now, &key, seq, None, &mut extra_unpubs);
                        dirty.push(key.path.clone());
                        continue;
                    }
                    let new_gid = self.ensure_group(new_target.clone());
                    self.next_hop_gen += 1;
                    let hop_gen = self.next_hop_gen;
                    self.desired.get_mut(&key).unwrap().hop_gen = hop_gen;
                    self.move_desired_to_group(
                        now,
                        &key,
                        new_gid,
                        None,
                        None,
                        &mut extra_unpubs,
                    );
                    dirty.push(key.path.clone());
                    if !to_send.is_empty() {
                        let send_target =
                            self.target_for_set(MemberSet::from_slice(&to_send));
                        by_target.entry(send_target).or_insert_with(LPooled::take).push(
                            WaveItem {
                                req: None,
                                seq,
                                msg,
                                key: Some(key),
                                hop_gen,
                                settled_for_caller: true,
                            },
                        );
                    } else if matches!(new_target, Target::Cluster(_))
                        && self.target_all_failed(&new_target)
                    {
                        let g = self.groups.get_mut(&new_gid).unwrap();
                        if g.retry_at.is_none() {
                            g.schedule_retry(now);
                        }
                    } else if self.key_accepted_by_live_member_in_group(now, &key, seq)
                        || self.target_all_refused_or_failed(&new_target, &key)
                    {
                        self.release_migrating(now, &key, seq, &mut extra_unpubs);
                    }
                }
            }
        }

        if self.groups[&self.stranded_group].published.is_empty() {
            self.groups.get_mut(&self.stranded_group).unwrap().retry_at = None;
        }
        self.ensure_failed_retries(now, &mut ensure_retry);
        self.unpublish_batch(now, &mut extra_unpubs, out);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_waves_by_target(now, by_target, 0, &[], out);
        self.open_unconfirmed_members(now, &mut ensure_open, out);
    }

    pub(super) fn reconcile_group(
        &mut self,
        now: Instant,
        gid: GroupId,
        out: &mut Vec<Output>,
    ) {
        let mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> = LPooled::take();
        if let Some(g) = self.groups.get(&gid) {
            for (k, (seq, msg)) in g.published.iter() {
                keys.push((gid, k.clone(), *seq, msg.clone()));
            }
        }
        self.reconcile_key_list(now, keys, out);
    }

    pub(super) fn reconcile_groups(
        &mut self,
        now: Instant,
        prefix: Option<&Path>,
        out: &mut Vec<Output>,
    ) {
        if self.desired.is_empty() {
            return;
        }
        let default_has_referrals = self
            .default_set
            .iter()
            .any(|m| self.members.get(m).is_some_and(|c| !c.referred.is_empty()));
        let mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> = LPooled::take();
        for g in self.ordered_groups() {
            if g.published.is_empty() {
                continue;
            }
            if g.id == self.default_group
                && !default_has_referrals
                && self.migrating.is_empty()
            {
                continue;
            }
            if let Some(p) = prefix
                && !g.may_match_prefix(p)
            {
                continue;
            }
            for (k, (seq, msg)) in g.published.iter() {
                if prefix.is_none_or(|p| self.referral_prefix_matches_path(p, &k.path)) {
                    keys.push((g.id, k.clone(), *seq, msg.clone()));
                }
            }
        }
        self.reconcile_key_list(now, keys, out);
    }

    pub(super) fn reconcile_member_groups(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        if self.desired.is_empty() {
            return;
        }
        if self.default_set.contains(&addr) {
            self.reconcile_groups(now, None, out);
            return;
        }
        let mut prefixes: LPooled<Vec<Path>> = LPooled::take();
        if let Some(ps) = self.referred_by.get(&addr) {
            for p in ps.iter() {
                if !prefixes.contains(p) {
                    prefixes.push(p.clone());
                }
            }
        }
        if let Some(con) = self.members.get(&addr) {
            for (p, _) in con.referred.live_entries(now) {
                if !prefixes.contains(&p) {
                    prefixes.push(p);
                }
            }
        }
        for con in self.members.values() {
            for (p, set) in con.referred.live_entries(now) {
                if set.contains(&addr) && !prefixes.contains(&p) {
                    prefixes.push(p);
                }
            }
        }
        for (p, r) in self.router.live_entries(now) {
            if r.addrs.iter().any(|(a, _)| *a == addr) && !prefixes.contains(p) {
                prefixes.push(p.clone());
            }
        }
        if prefixes.iter().any(|p| &**p == "/") {
            self.reconcile_groups(now, None, out);
            return;
        }
        let mut addr_groups: LPooled<Vec<GroupId>> = LPooled::take();
        if let Some(con) = self.members.get(&addr) {
            addr_groups.extend_from_slice(&con.groups);
        }
        if addr_groups.is_empty() && prefixes.is_empty() {
            return;
        }
        let default_has_referrals = self
            .default_set
            .iter()
            .any(|m| self.members.get(m).is_some_and(|c| !c.referred.is_empty()));
        let mut keys: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> = LPooled::take();
        for g in self.ordered_groups() {
            if g.published.is_empty() {
                continue;
            }
            if addr_groups.contains(&g.id) {
                for (k, (seq, msg)) in g.published.iter() {
                    keys.push((g.id, k.clone(), *seq, msg.clone()));
                }
                continue;
            }
            if prefixes.is_empty()
                || (g.id == self.default_group && !default_has_referrals)
                || !prefixes.iter().any(|p| g.may_match_prefix(p))
            {
                continue;
            }
            for (k, (seq, msg)) in g.published.iter() {
                if prefixes.iter().any(|p| Path::is_parent(p, &k.path)) {
                    keys.push((g.id, k.clone(), *seq, msg.clone()));
                }
            }
        }
        self.reconcile_key_list(now, keys, out);
    }

    /// True if `addr` is reached by `walk_path` for some published path, or is
    /// non-failed and holds a live referral targeting a non-empty Cluster group.
    pub(super) fn member_needed_by_walk(&self, now: Instant, addr: SocketAddr) -> bool {
        if self.desired.is_empty() {
            return false;
        }
        if self.default_set.contains(&addr) {
            return true;
        }
        if !self.is_member_failed(addr)
            && let Some(con) = self.members.get(&addr)
        {
            for (p, ref_set) in con.referred.live_entries(now) {
                for g in self.groups.values() {
                    let Target::Cluster(set) = &g.target else { continue };
                    if !g.published.is_empty()
                        && set.shares_member(ref_set)
                        && g.published
                            .keys()
                            .any(|k| self.member_prefix_matches_path(addr, &p, &k.path))
                    {
                        return true;
                    }
                }
                for (k, holders) in self.migrating.iter() {
                    if self.member_prefix_matches_path(addr, &p, &k.path)
                        && holders.iter().any(|h| ref_set.contains(h))
                    {
                        return true;
                    }
                }
            }
        }

        // Fast-path reject: non-default `addr` can only appear in `walk_path.reached`
        // if some non-failed member has a live referral whose target includes `addr`.
        let mut in_prefixes: LPooled<Vec<Path>> = LPooled::take();
        let mut all_prefixes: LPooled<AHashSet<Path>> = LPooled::take();
        for (&u, con) in self.members.iter() {
            if self.is_member_failed(u) {
                continue;
            }
            if let Some(m) = &con.mount
                && &**m != "/"
            {
                all_prefixes.insert(m.clone());
            }
            for (p, set) in con.referred.live_entries(now) {
                if &*p != "/" {
                    all_prefixes.insert(p.clone());
                }
                if set.contains(&addr) && !in_prefixes.contains(&p) {
                    in_prefixes.push(p);
                }
            }
        }
        if in_prefixes.is_empty() {
            return false;
        }
        if &*self.default_ref.path != "/" {
            all_prefixes.insert(self.default_ref.path.clone());
        }
        let mut seen_sigs: LPooled<AHashSet<Path>> = LPooled::take();
        let root_sig = Path::from(literal!("/"));
        for g in self.ordered_groups() {
            if g.published.is_empty() {
                continue;
            }
            for k in g.published.keys() {
                if !in_prefixes
                    .iter()
                    .any(|p| self.referral_prefix_matches_path(p, &k.path))
                {
                    continue;
                }
                let sig = path_ancestors(&k.path)
                    .find_map(|anc| all_prefixes.get(anc).cloned())
                    .unwrap_or_else(|| root_sig.clone());
                if !seen_sigs.insert(sig) {
                    continue;
                }
                if self.walk_path(now, &k.path).reached.contains(&addr) {
                    return true;
                }
            }
        }
        false
    }

    pub(super) fn clear_member_referred(
        &mut self,
        addr: SocketAddr,
        path: &Path,
        cleared: &mut LPooled<Vec<Path>>,
    ) {
        let default_path = &self.default_ref.path;
        if let Some(con) = self.members.get_mut(&addr) {
            let mount = con.mount.as_ref().unwrap_or(default_path);
            con.referred.clear_for_path(mount, path, cleared);
        }
    }

    pub(super) fn remove_router_subtree(&mut self, now: Instant, prefix: &Path) {
        let mut stale: LPooled<Vec<Path>> = LPooled::take();
        for (p, _) in self.router.live_entries(now) {
            if *p != self.default_ref.path && Path::is_parent(prefix, p) {
                stale.push(p.clone());
            }
        }
        for p in stale.drain(..) {
            self.router.remove_path(&p);
        }
    }

    pub(super) fn record_referral(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        r: &Arc<Referral>,
        out: &mut Vec<Output>,
    ) {
        if self.record_referral_no_reconcile(now, referrer, r, out) {
            self.reconcile_groups(now, Some(&r.path), out);
        }
    }

    pub(super) fn record_referral_no_reconcile(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        r: &Arc<Referral>,
        out: &mut Vec<Output>,
    ) -> bool {
        let from_default = self.default_set.contains(&referrer);
        if !from_default && !self.members.contains_key(&referrer) {
            return false;
        }
        if from_default && !self.members.contains_key(&referrer) {
            self.ensure_member(now, referrer, false, out);
        }
        self.record_referral_auth(now, r, out);
        self.record_referred_prefix(referrer, r);
        let new_set = MemberSet::from_referral(r);
        let referrer_mount = self.member_mount(referrer).clone();
        let explicit_root_mount =
            self.members.get(&referrer).is_some_and(|c| c.mount.as_deref() == Some("/"));
        let exp = r.ttl.map(|ttl| now + Duration::from_secs(ttl as u64));
        let storable =
            r.path != referrer_mount || (&*r.path == "/" && !explicit_root_mount);
        let mut prev_set = None;
        if storable && let Some(con) = self.members.get_mut(&referrer) {
            prev_set = con.referred.insert(r.path.clone(), new_set.clone(), exp);
        }
        if r.path != referrer_mount && (&*r.path != "/" || from_default) {
            let pt = self.probe_target_for_member(now, referrer);
            let parent_members = self.target_members(&pt);
            let all_agree = parent_members.iter().all(|&m| {
                if m == referrer {
                    return true;
                }
                match self.members.get(&m) {
                    Some(con)
                        if matches!(con.unavailable, Some(Unavailable::Failed(_))) =>
                    {
                        true
                    }
                    Some(con) if con.unavailable.is_none() => {
                        let same_mount = &*r.path != "/"
                            || con.mount.as_ref().unwrap_or(&self.default_ref.path)
                                == &referrer_mount;
                        same_mount
                            && con
                                .referred
                                .matches_exact_confirmed(now, &r.path, &new_set)
                    }
                    _ => false,
                }
            });
            let parent_in_router = from_default
                || self.router.live_entries(now).any(|(p, rr)| {
                    *p != self.default_ref.path
                        && self.referral_prefix_matches_path(p, &r.path)
                        && rr.addrs.iter().any(|(a, _)| *a == referrer)
                });
            let router_mount_matches =
                &*r.path != "/" || referrer_mount == self.default_ref.path;
            if all_agree && parent_in_router && router_mount_matches {
                self.router.add_referral(
                    now,
                    &self.default_ref.path,
                    from_default,
                    r.clone(),
                );
            } else {
                self.remove_router_subtree(now, &r.path);
            }
        }
        prev_set.as_ref() != Some(&new_set)
    }

    pub(super) fn probe_target_for_member(
        &self,
        now: Instant,
        addr: SocketAddr,
    ) -> Target {
        if self.default_set.contains(&addr) {
            return Target::Default;
        }
        for (_, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if set.contains(&addr) {
                return self.target_for_set(set);
            }
        }
        for con in self.members.values() {
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (_, set) in con.referred.live_entries(now) {
                if set.contains(&addr) {
                    return self.target_for_set(set.clone());
                }
            }
        }
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && set.contains(&addr)
            {
                return g.target.clone();
            }
        }
        Target::Cluster(MemberSet::from_slice(&[addr]))
    }

    pub(super) fn has_active_reclaim_probe(
        &self,
        from_group: GroupId,
        prefix: &Path,
        target: &Target,
        trigger: Option<SocketAddr>,
    ) -> bool {
        let in_waves = self.waves.values().any(|w| {
            w.target == *target
                && trigger.is_none_or(|a| w.pending_members.contains(&a))
                && w.reclaim
                    .as_ref()
                    .is_some_and(|rc| rc.from_group == from_group && rc.prefix == *prefix)
        });
        in_waves
            || self.pending_reclaim_probes.iter().any(|p| {
                p.from_group == from_group
                    && p.prefix == *prefix
                    && p.probe_target == *target
                    && trigger.is_none_or(|a| p.trigger == Some(a) || p.trigger.is_none())
            })
    }

    pub(super) fn has_any_reclaim_probe_for_member(
        &self,
        addr: SocketAddr,
        prefix: &Path,
    ) -> bool {
        self.waves.values().any(|w| {
            w.pending_members.contains(&addr)
                && w.reclaim.as_ref().is_some_and(|rc| rc.prefix == *prefix)
        }) || self.pending_reclaim_probes.iter().any(|p| {
            p.prefix == *prefix && self.target_members(&p.probe_target).contains(&addr)
        })
    }

    pub(super) fn reclaim_target_busy(&self, probe_target: &Target) -> bool {
        let max_reclaim = MAX_ACTIVE_RECLAIM_PROBES.min((self.max_queue / 2).max(1));
        let max_queued = (self.max_queue / 2).max(1);
        let members = self.target_members(probe_target);
        members.iter().any(|m| {
            let member_busy = self.members.get(m).is_some_and(|c| {
                c.lagged || c.queued.len() >= max_queued || c.in_flight >= max_reclaim * 2
            });
            member_busy
                || self
                    .waves
                    .values()
                    .filter(|w| w.reclaim.is_some() && w.pending_members.contains(m))
                    .count()
                    >= max_reclaim
        })
    }

    pub(super) fn drain_pending_reclaim_probes(
        &mut self,
        now: Instant,
        out: &mut Vec<Output>,
    ) {
        let mut stale_cleared: LPooled<Vec<Path>> = LPooled::take();
        let mut remaining = self.pending_reclaim_probes.len();
        let mut i = 0;
        while remaining > 0 && i < self.pending_reclaim_probes.len() {
            remaining -= 1;
            if !self.reclaim_target_busy(&self.pending_reclaim_probes[i].probe_target) {
                let p = self.pending_reclaim_probes.remove(i).unwrap();
                let target_gid = if self
                    .groups
                    .get(&p.from_group)
                    .is_some_and(|g| !g.published.is_empty())
                {
                    Some(p.from_group)
                } else {
                    self.desired.get(&p.sample_key).map(|m| m.group).filter(|gid| {
                        self.groups.get(gid).is_some_and(|g| {
                            matches!(g.target, Target::Cluster(_))
                                && !g.published.is_empty()
                        })
                    })
                };
                let launched = match target_gid {
                    Some(gid) => self.launch_reclaim_probe(
                        now,
                        gid,
                        p.prefix.clone(),
                        p.probe_target.clone(),
                        p.trigger,
                        out,
                    ),
                    None => false,
                };
                if !launched {
                    for &m in self.target_members(&p.probe_target).iter() {
                        if self.members.get(&m).is_some_and(|c| {
                            !matches!(c.unavailable, Some(Unavailable::Failed(_)))
                                && !c.reconnecting
                        }) && !self.has_any_reclaim_probe_for_member(m, &p.prefix)
                            && let Some(con) = self.members.get_mut(&m)
                            && con.referred.remove_if_stale(&p.prefix)
                            && !stale_cleared.contains(&p.prefix)
                        {
                            stale_cleared.push(p.prefix.clone());
                        }
                    }
                }
            } else {
                i += 1;
            }
        }
        for p in stale_cleared.drain(..) {
            self.reconcile_groups(now, Some(&p), out);
        }
    }

    pub(super) fn probe_reaches_path(
        &self,
        now: Instant,
        probe_members: &MemberSet,
        path: &Path,
    ) -> bool {
        if probe_members.iter().any(|m| self.default_set.contains(m)) {
            return true;
        }
        let walk = self.walk_path(now, path);
        walk.default_cut_off
            || probe_members
                .iter()
                .any(|m| walk.reached.contains(m) || walk.behind_cut_off.contains(m))
    }

    pub(super) fn launch_reclaim_probe(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) -> bool {
        let probe_members = self.target_members(&probe_target);
        let has_stale_on_probe = match trigger {
            Some(a) => {
                self.members.get(&a).is_some_and(|c| c.referred.has_stale(&prefix))
            }
            None => probe_members.iter().any(|&m| {
                self.members.get(&m).is_some_and(|c| c.referred.has_stale(&prefix))
            }),
        };
        if (!has_stale_on_probe
            && self.target_to_group.get(&probe_target) == Some(&from_group))
            || self.has_active_reclaim_probe(from_group, &prefix, &probe_target, trigger)
        {
            return false;
        }
        let from_set = match self.groups.get(&from_group) {
            Some(g) => self.target_members(&g.target),
            None => return false,
        };
        if !has_stale_on_probe && probe_members.iter().all(|m| from_set.contains(m)) {
            return false;
        }
        let sample = self.groups.get(&from_group).and_then(|g| {
            let mut fallback = None;
            for (key, (seq, msg)) in g.published.iter() {
                let matches_probe = match trigger {
                    Some(a) => self.member_prefix_matches_path(a, &prefix, &key.path),
                    None => probe_members
                        .iter()
                        .any(|&m| self.member_prefix_matches_path(m, &prefix, &key.path)),
                };
                if !matches_probe
                    || !self.probe_reaches_path(now, &probe_members, &key.path)
                {
                    continue;
                }
                let shadowed_on_probe = probe_members.iter().any(|&m| {
                    self.member_confirmed_referral(now, m, &key.path)
                        .is_some_and(|(rp, _)| Path::levels(rp) > Path::levels(&prefix))
                });
                if !shadowed_on_probe {
                    return Some((key.clone(), *seq, msg.clone()));
                }
                if fallback.is_none() {
                    fallback = Some((key.clone(), *seq, msg.clone()));
                }
            }
            fallback
        });
        let Some((key, seq, msg)) = sample else { return false };
        self.dispatch_reclaim_probe(
            now,
            from_group,
            prefix,
            probe_target,
            trigger,
            key,
            seq,
            msg,
            out,
        );
        true
    }

    pub(super) fn dispatch_reclaim_probe(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
        trigger: Option<SocketAddr>,
        key: PubKey,
        seq: u64,
        msg: ToWrite,
        out: &mut Vec<Output>,
    ) {
        if self.reclaim_target_busy(&probe_target) {
            if !self.pending_reclaim_probes.iter().any(|p| {
                p.from_group == from_group
                    && p.prefix == prefix
                    && p.probe_target == probe_target
                    && trigger.is_none_or(|a| p.trigger == Some(a) || p.trigger.is_none())
            }) {
                self.pending_reclaim_probes.push_back(PendingReclaimProbe {
                    from_group,
                    sample_key: key,
                    prefix,
                    probe_target,
                    trigger,
                });
            }
            return;
        }
        let hop_gen = self.desired.get(&key).map(|m| m.hop_gen).unwrap_or(0);
        let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
        items.push(WaveItem {
            req: None,
            seq,
            msg,
            key: Some(key),
            hop_gen,
            settled_for_caller: true,
        });
        let reclaim = ReclaimState {
            from_group,
            prefix,
            served: false,
            replied_members: LPooled::take(),
            accepted_by: LPooled::take(),
            referred_to: LPooled::take(),
            changed_prefixes: LPooled::take(),
        };
        self.launch_wave(
            now,
            probe_target,
            0,
            LPooled::take(),
            items,
            Some(reclaim),
            out,
        );
    }

    pub(super) fn reclaim_prefixes_for(
        &self,
        now: Instant,
        probe_target: &Target,
    ) -> LPooled<Vec<Path>> {
        let mut base: LPooled<Vec<Path>> = LPooled::take();
        for &m in self.target_members(probe_target).iter() {
            if let Some(ps) = self.referred_by.get(&m) {
                for p in ps.iter() {
                    if !base.contains(p) {
                        base.push(p.clone());
                    }
                }
            }
            if let Some(con) = self.members.get(&m) {
                for (p, _) in con.referred.live_entries(now) {
                    if !base.contains(&p) {
                        base.push(p);
                    }
                }
            }
        }
        if base.is_empty() {
            return base;
        }
        let mut all: LPooled<Vec<Path>> = LPooled::take();
        all.extend(base.iter().cloned());
        if *probe_target == Target::Default
            && &*self.default_ref.path != "/"
            && !all.contains(&self.default_ref.path)
            && base.iter().any(|bp| Path::is_parent(bp, &self.default_ref.path))
        {
            all.push(self.default_ref.path.clone());
        }
        for &m in self.target_members(probe_target).iter() {
            if let Some(mount) = self.members.get(&m).and_then(|c| c.mount.as_ref())
                && &**mount != "/"
                && !all.contains(mount)
                && base.iter().any(|bp| Path::is_parent(bp, mount))
            {
                all.push(mount.clone());
            }
        }
        for (p, _) in self.router.live_entries(now) {
            if *p != self.default_ref.path
                && !all.contains(p)
                && base.iter().any(|bp| Path::is_parent(bp, p))
            {
                all.push(p.clone());
            }
        }
        all
    }

    pub(super) fn probe_reclaim_prefixes(
        &mut self,
        now: Instant,
        prefixes: &[Path],
        probe_target: Target,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) -> bool {
        if prefixes.is_empty() {
            return false;
        }
        let probe_members = self.target_members(&probe_target);
        let mut stale_prefix_mask: LPooled<Vec<bool>> = LPooled::take();
        for p in prefixes.iter() {
            let has_stale = match trigger {
                Some(a) => self.members.get(&a).is_some_and(|c| c.referred.has_stale(p)),
                None => probe_members.iter().any(|&m| {
                    self.members.get(&m).is_some_and(|c| c.referred.has_stale(p))
                }),
            };
            stale_prefix_mask.push(has_stale);
        }
        let any_stale_prefix = stale_prefix_mask.iter().any(|&b| b);
        let mut root_idx: Option<usize> = None;
        let mut prefix_map: LPooled<AHashMap<&str, usize>> = LPooled::take();
        for (idx, p) in prefixes.iter().enumerate() {
            if &**p == "/" {
                root_idx = Some(idx);
            } else {
                prefix_map.insert(&**p, idx);
            }
        }
        let mut matches: LPooled<Vec<(GroupId, usize, PubKey, u64, ToWrite)>> =
            LPooled::take();
        let mut group_best: LPooled<AHashMap<usize, (bool, PubKey, u64, ToWrite)>> =
            LPooled::take();
        for g in self.ordered_groups() {
            if g.target == Target::Stranded || g.published.is_empty() {
                continue;
            }
            let from_set = self.target_members(&g.target);
            let same_or_subset = g.target == Target::Default
                || self.target_to_group.get(&probe_target) == Some(&g.id)
                || probe_members.iter().all(|m| from_set.contains(m));
            if same_or_subset && !any_stale_prefix {
                continue;
            }
            group_best.clear();
            let mut unshadowed_count = 0_usize;
            let mut consider =
                |idx: usize, key: &PubKey, seq: u64, msg: &ToWrite| -> bool {
                    if same_or_subset && !stale_prefix_mask[idx] {
                        return false;
                    }
                    if group_best.get(&idx).is_some_and(|(unsh, _, _, _)| *unsh) {
                        return false;
                    }
                    let matches_probe = match trigger {
                        Some(a) => {
                            self.member_prefix_matches_path(a, &prefixes[idx], &key.path)
                        }
                        None => probe_members.iter().any(|&m| {
                            self.member_prefix_matches_path(m, &prefixes[idx], &key.path)
                        }),
                    };
                    if !matches_probe
                        || !self.probe_reaches_path(now, &probe_members, &key.path)
                    {
                        return false;
                    }
                    let unsh = !probe_members.iter().any(|&m| {
                        self.member_confirmed_referral(now, m, &key.path).is_some_and(
                            |(rp, _)| Path::levels(rp) > Path::levels(&prefixes[idx]),
                        )
                    });
                    if unsh || !group_best.contains_key(&idx) {
                        group_best.insert(idx, (unsh, key.clone(), seq, msg.clone()));
                        return unsh;
                    }
                    false
                };
            for (key, (seq, msg)) in g.published.iter() {
                if !prefix_map.is_empty() {
                    for anc in path_ancestors(&key.path) {
                        if let Some(&idx) = prefix_map.get(anc)
                            && consider(idx, key, *seq, msg)
                        {
                            unshadowed_count += 1;
                        }
                    }
                }
                if let Some(idx) = root_idx
                    && consider(idx, key, *seq, msg)
                {
                    unshadowed_count += 1;
                }
                if unshadowed_count == prefixes.len() {
                    break;
                }
            }
            let mut picked: LPooled<Vec<(usize, PubKey, u64, ToWrite)>> = group_best
                .drain()
                .map(|(idx, (_, key, seq, msg))| (idx, key, seq, msg))
                .collect();
            picked.sort_unstable_by_key(|(idx, _, _, _)| *idx);
            for (idx, key, seq, msg) in picked.drain(..) {
                matches.push((g.id, idx, key, seq, msg));
            }
        }
        let mut any_launched = false;
        for (gid, idx, key, seq, msg) in matches.drain(..) {
            let prefix = prefixes[idx].clone();
            if self.has_active_reclaim_probe(gid, &prefix, &probe_target, trigger) {
                any_launched = true;
                continue;
            }
            self.dispatch_reclaim_probe(
                now,
                gid,
                prefix,
                probe_target.clone(),
                trigger,
                key,
                seq,
                msg,
                out,
            );
            any_launched = true;
        }
        any_launched
    }

    pub(super) fn probe_member_on_up(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        reconnected: bool,
        out: &mut Vec<Output>,
    ) {
        let probe_target = self.probe_target_for_member(now, addr);
        let probe_members = self.target_members(&probe_target);

        // Collect sibling live referrals so a newly connected or recovered member
        // inherits stale assumptions while its 1-path probe is in flight (avoiding a
        // stampede onto a member that agrees with its siblings).
        let member_mount = self.members.get(&addr).and_then(|c| c.mount.clone());
        let mut sibling_refs: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        for &m in probe_members.iter() {
            if m == addr || self.is_member_failed(m) || self.is_member_reconnecting(m) {
                continue;
            }
            if let Some(con) = self.members.get(&m) {
                for (p, set) in con.referred.live_entries(now) {
                    if &*p == "/" && (con.mount.is_none() || con.mount != member_mount) {
                        continue;
                    }
                    if !set.contains(&addr)
                        && !sibling_refs.iter().any(|(sp, _)| *sp == p)
                    {
                        sibling_refs.push((p, set.clone()));
                    }
                }
            }
        }
        let prefixes = self.reclaim_prefixes_for(now, &probe_target);
        if reconnected {
            for p in prefixes.iter() {
                if *p != self.default_ref.path {
                    self.router.remove_path(p);
                }
            }
        }
        if !prefixes.is_empty() {
            self.probe_reclaim_prefixes(
                now,
                &prefixes,
                probe_target.clone(),
                Some(addr),
                out,
            );
        }

        // Seed stale entries only for prefixes that now have an active/pending probe,
        // and drop any stale entry on `addr` that has no probe (maintaining the
        // invariant that no UP member ever keeps an orphaned stale referral).
        let mut stale: LPooled<Vec<Path>> = LPooled::take();
        if let Some(con) = self.members.get(&addr) {
            con.referred.stale_prefixes(&mut stale);
        }
        for p in stale.drain(..) {
            if !self.has_any_reclaim_probe_for_member(addr, &p)
                && let Some(con) = self.members.get_mut(&addr)
            {
                con.referred.remove_if_stale(&p);
            }
        }
        for (p, set) in sibling_refs.drain(..) {
            let valid_for_mount = match &member_mount {
                None => true,
                Some(m) => {
                    if &*p == "/" {
                        &**m != "/"
                    } else {
                        Path::is_parent(m, &p) && *p != **m
                    }
                }
            };
            if !valid_for_mount {
                continue;
            }
            if !self.member_holds_under_prefix(addr, &p)
                && self.has_any_reclaim_probe_for_member(addr, &p)
                && let Some(con) = self.members.get_mut(&addr)
            {
                con.referred.insert_stale_if_absent(p, set);
            }
        }
    }

    pub(super) fn handle_default_changed(
        &mut self,
        now: Instant,
        new_ref: Arc<Referral>,
        out: &mut Vec<Output>,
    ) {
        let old_ref = self.default_ref.clone();
        let old_set = self.default_set.clone();
        let new_set = MemberSet::from_referral(&new_ref);
        let mut auth_changed: LPooled<Vec<(SocketAddr, Auth)>> = LPooled::take();
        for (addr, auth) in new_ref.addrs.iter() {
            self.known_auth.insert(*addr, auth.clone());
            if let Some(con) = self.members.get(addr)
                && con.auth != *auth
            {
                auth_changed.push((*addr, auth.clone()));
            }
        }
        self.default_ref = new_ref.clone();
        self.default_set = new_set.clone();
        if old_ref.path != new_ref.path || old_set != new_set {
            self.remove_router_subtree(now, &Path::from("/"));
        }
        if old_ref.path != new_ref.path {
            self.router.remove_path(&old_ref.path);
        }
        self.router.set_default(new_ref);
        for (addr, new_auth) in auth_changed.drain(..) {
            self.replace_member_auth(now, addr, new_auth, out);
        }
        if old_set == new_set {
            return;
        }

        self.referral_hops.clear();
        self.groups.get_mut(&self.stranded_group).unwrap().retry_backoff = RETRY_DELAY;
        let old_target = Target::Cluster(old_set.clone());
        for w in self.waves.values_mut() {
            if w.target == Target::Default {
                w.target = old_target.clone();
            }
        }
        self.pending_reclaim_probes.retain(|p| p.probe_target != Target::Default);

        let default_gid = self.default_group;
        let has_removed = old_set.iter().any(|m| !new_set.contains(m));

        // Normalize any Cluster(new_default) back into `default_group` so it follows
        // future config reloads.
        if let Some(old_gid) =
            self.target_to_group.remove(&Target::Cluster(new_set.clone()))
            && let Some(mut old_g) = self.groups.remove(&old_gid)
        {
            for &addr in new_set.iter() {
                self.detach_group_from_member(addr, old_gid);
            }
            let mut moved: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
            for (k, (s, m)) in old_g.published.drain(..) {
                moved.push((k, s, m));
            }
            let def_g = self.groups.get_mut(&default_gid).unwrap();
            for (k, s, m) in moved.drain(..) {
                if let Some(meta) = self.desired.get_mut(&k)
                    && meta.group == old_gid
                {
                    meta.group = default_gid;
                    def_g.insert_published(k, (s, m));
                }
            }
        }

        let mut removed_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        if has_removed {
            let mut stripped: LPooled<
                Vec<(PubKey, u64, Target, SmallVec<[SocketAddr; 4]>)>,
            > = LPooled::take();
            for g in self.ordered_groups() {
                let Target::Cluster(set) = &g.target else { continue };
                if !set.iter().any(|m| old_set.contains(m) && !new_set.contains(m)) {
                    continue;
                }
                for (key, (seq, _)) in g.published.iter() {
                    let mut drop_addrs: SmallVec<[SocketAddr; 4]> = SmallVec::new();
                    for &m in set.iter() {
                        if old_set.contains(&m)
                            && !new_set.contains(&m)
                            && !self.is_behind_cut_off_default(now, m, &key.path)
                        {
                            drop_addrs.push(m);
                        }
                    }
                    if drop_addrs.is_empty() {
                        continue;
                    }
                    let remaining = set.without_addrs(&drop_addrs);
                    let next_target = if remaining.is_empty() {
                        Target::Default
                    } else {
                        self.target_for_set(remaining)
                    };
                    stripped.push((key.clone(), *seq, next_target, drop_addrs));
                }
            }
            for (key, seq, next_target, drop_addrs) in stripped.drain(..) {
                let new_gid = self.ensure_group(next_target);
                let mut ignored: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                    LPooled::take();
                self.move_desired_to_group(now, &key, new_gid, None, None, &mut ignored);
                for m in drop_addrs {
                    self.remove_from_holding(m, &key);
                    if let Some(con) = self.members.get_mut(&m) {
                        con.refused.swap_remove(&key);
                        if con.may_have_key(&key) {
                            removed_unpubs.push((m, key.clone(), seq));
                        }
                    }
                }
                dirty.push(key.path);
            }
            if !self.migrating.is_empty() {
                let mut mig_keys: LPooled<Vec<(PubKey, SocketAddr, u64)>> = self
                    .migrating
                    .iter()
                    .flat_map(|(k, hs)| {
                        hs.iter().filter_map(|&m| {
                            (old_set.contains(&m)
                                && !new_set.contains(&m)
                                && !self.is_behind_cut_off_default(now, m, &k.path))
                            .then(|| {
                                let seq = self.desired_seq(k).unwrap_or(0);
                                (k.clone(), m, seq)
                            })
                        })
                    })
                    .collect();
                for (key, m, seq) in mig_keys.drain(..) {
                    self.remove_from_holding(m, &key);
                    if let Some(con) = self.members.get_mut(&m)
                        && con.may_have_key(&key)
                    {
                        removed_unpubs.push((m, key.clone(), seq));
                    }
                    dirty.push(key.path);
                }
            }
        }

        let mut default_entries: LPooled<Vec<(PubKey, u64, ToWrite, u64)>> =
            LPooled::take();
        for (key, (seq, msg)) in self.groups[&default_gid].published.iter() {
            let hop_gen = self.desired.get(key).map(|m| m.hop_gen).unwrap_or(0);
            default_entries.push((key.clone(), *seq, msg.clone(), hop_gen));
        }

        if !self.migrating.is_empty() {
            for (key, _, _, _) in default_entries.iter() {
                if let Some(holders) = self.migrating.get_mut(key) {
                    let mut joined: LPooled<Vec<SocketAddr>> = LPooled::take();
                    holders.retain(|a| {
                        if new_set.contains(a) {
                            joined.push(*a);
                            false
                        } else {
                            true
                        }
                    });
                    let empty = holders.is_empty();
                    for addr in joined.drain(..) {
                        if let Some(con) = self.members.get_mut(&addr) {
                            con.holding.swap_remove(key);
                        }
                    }
                    if empty {
                        self.migrating.remove(key);
                    }
                }
            }
        }

        for &m in old_set.iter() {
            if !new_set.contains(&m) {
                self.detach_group_from_member(m, default_gid);
                if let Some(con) = self.members.get_mut(&m) {
                    for (key, seq, _, _) in default_entries.iter() {
                        con.refused.swap_remove(key);
                        removed_unpubs.push((m, key.clone(), *seq));
                    }
                }
            }
        }

        let mut existing_added: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in new_set.iter() {
            if !old_set.contains(&m) {
                let existed = self.members.contains_key(&m);
                if existed {
                    self.attach_group_to_member(m, default_gid);
                    if !has_removed && !default_entries.is_empty() {
                        existing_added.push(m);
                    }
                } else {
                    self.ensure_member(now, m, !has_removed, out);
                }
            }
        }

        self.unpublish_batch(now, &mut removed_unpubs, out);

        for m in existing_added.drain(..) {
            let mut batch = TOWRITEPOOL.take();
            for (_, seq, msg, _) in default_entries.iter() {
                batch.push((*seq, msg.clone()));
            }
            self.send_fire_and_forget(now, m, batch, out);
        }

        let mut reprobe: LPooled<Vec<WaveItem>> = LPooled::take();
        for (key, seq, msg, hop_gen) in default_entries.drain(..) {
            dirty.push(key.path.clone());
            if has_removed {
                reprobe.push(WaveItem {
                    req: None,
                    seq,
                    msg,
                    key: Some(key),
                    hop_gen,
                    settled_for_caller: true,
                });
            }
        }
        if !reprobe.is_empty() {
            self.launch_wave(
                now,
                Target::Default,
                0,
                LPooled::take(),
                reprobe,
                None,
                out,
            );
        }

        let mut inherited: LPooled<Vec<Path>> = LPooled::take();
        let mut old_live_refs: LPooled<Vec<(Path, Option<Path>, MemberSet)>> =
            LPooled::take();
        for &m in old_set.iter() {
            if let Some(ps) = self.referred_by.get(&m) {
                for p in ps.iter() {
                    if !inherited.contains(p) {
                        inherited.push(p.clone());
                    }
                }
            }
            if !self.is_member_failed(m)
                && !self.is_member_reconnecting(m)
                && let Some(con) = self.members.get(&m)
            {
                for (p, set) in con.referred.live_entries(now) {
                    if !old_live_refs
                        .iter()
                        .any(|(op, om, _)| *op == p && *om == con.mount)
                    {
                        old_live_refs.push((p, con.mount.clone(), set.clone()));
                    }
                }
            }
            if !new_set.contains(&m) {
                self.referred_by.remove(&m);
                self.last_referrals.remove(&m);
                if let Some(con) = self.members.get_mut(&m) {
                    con.referred.clear();
                }
            }
        }
        if !inherited.is_empty() {
            for &m in new_set.iter() {
                let ps = self.referred_by.entry(m).or_insert_with(LPooled::take);
                for p in inherited.iter() {
                    if !ps.contains(p) {
                        ps.push(p.clone());
                    }
                }
            }
            let prefixes = self.reclaim_prefixes_for(now, &Target::Default);
            self.probe_reclaim_prefixes(now, &prefixes, Target::Default, None, out);
            for (p, src_mount, set) in old_live_refs.drain(..) {
                for &m in new_set.iter() {
                    if old_set.contains(&m)
                        || set.contains(&m)
                        || !self.has_any_reclaim_probe_for_member(m, &p)
                        || self.member_holds_under_prefix(m, &p)
                    {
                        continue;
                    }
                    if let Some(con) = self.members.get_mut(&m) {
                        let valid_for_mount = if &*p == "/" {
                            src_mount.is_some()
                                && con.mount == src_mount
                                && con.mount.as_deref() != Some("/")
                        } else {
                            con.mount
                                .as_ref()
                                .is_none_or(|mt| Path::is_parent(mt, &p) && *p != **mt)
                        };
                        if valid_for_mount {
                            con.referred.insert_stale_if_absent(p.clone(), set.clone());
                        }
                    }
                }
            }
        }
        for &m in new_set.iter() {
            let mut stale: LPooled<Vec<Path>> = LPooled::take();
            if let Some(con) = self.members.get(&m) {
                con.referred.stale_prefixes(&mut stale);
            }
            for p in stale.drain(..) {
                if !self.has_any_reclaim_probe_for_member(m, &p)
                    && let Some(con) = self.members.get_mut(&m)
                {
                    con.referred.remove_if_stale(&p);
                }
            }
        }
        self.reconcile_groups(now, None, out);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.reap_idle_members(now, out);
    }

    pub(super) fn handle_member_referred(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        mut referred: GPooled<Vec<(PubKey, u64, Referral)>>,
        out: &mut Vec<Output>,
    ) {
        if !self.members.contains_key(&addr) {
            return;
        }
        let mut seen_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        let mut changed_prefixes: LPooled<Vec<Path>> = LPooled::take();
        let mut grouped_hops: LPooled<
            Vec<(Target, usize, LPooled<Vec<SocketAddr>>, LPooled<Vec<WaveItem>>)>,
        > = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();

        for (key, seq, r) in referred.drain(..) {
            if r.addrs.iter().any(|(a, _)| *a == addr) {
                continue;
            }
            if !seen_refs.iter().any(|prev| referral_same(prev, &r)) {
                let arc = Arc::new(r);
                if self.record_referral_no_reconcile(now, addr, &arc, out)
                    && !changed_prefixes.contains(&arc.path)
                {
                    changed_prefixes.push(arc.path.clone());
                }
                seen_refs.push(arc);
            }
            if self.remove_from_holding(addr, &key) {
                dirty.push(key.path.clone());
            }
            let pending_on_addr = self.in_flight_keys.get(&key).is_some_and(|kf| {
                kf.waves.iter().any(|&(wid, idx)| {
                    self.waves.get(&wid).is_some_and(|w| {
                        w.pending_members.contains(&addr)
                            && w.items.get(idx).is_some_and(|it| {
                                PubKey::is_publish(&it.msg)
                                    && it.key.as_ref() == Some(&key)
                            })
                    })
                })
            });
            if !pending_on_addr && let Some(kf) = self.in_flight_keys.get_mut(&key) {
                Self::clear_wire_accepted(kf, addr);
                if let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
                    && matches!(*state, WireState::Published { seq: s, .. } if s == seq)
                {
                    *state = WireState::Unpublished;
                    Self::dec_wire_pub(&mut self.in_flight_wire_pubs, addr);
                }
            }
            let Some((cur_gid, _, cur_seq, cur_msg)) = self.desired_seq_msg(&key) else {
                continue;
            };
            if cur_seq != seq {
                continue;
            }
            dirty.push(key.path.clone());
            if !self.group_contains(cur_gid, addr) {
                continue;
            }
            let mut key_excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
            key_excluded.push(addr);
            let mut key_hops = 1_usize;
            if let Some(kf) = self.in_flight_keys.get(&key) {
                for &(wid, idx) in kf.waves.iter() {
                    if let Some(w) = self.waves.get(&wid)
                        && w.pending_members.contains(&addr)
                        && w.items
                            .get(idx)
                            .is_some_and(|it| it.key.as_ref() == Some(&key))
                    {
                        key_hops = key_hops.max(w.hops + 1);
                        for &ex in w.excluded.iter() {
                            if !key_excluded.contains(&ex) {
                                key_excluded.push(ex);
                            }
                        }
                    }
                }
            }
            key_excluded.sort_unstable();
            let allow_hop = key_hops <= MAX_REFERRALS;
            let (hop_target, _) = self.apply_walk_for_key(
                now,
                &key,
                seq,
                Some(addr),
                allow_hop,
                &mut extra_unpubs,
                out,
            );
            if let Some(target) = hop_target {
                let hop_gen = self.desired[&key].hop_gen;
                let item = WaveItem {
                    req: None,
                    seq,
                    msg: cur_msg,
                    key: Some(key),
                    hop_gen,
                    settled_for_caller: true,
                };
                if let Some((_, _, _, items)) =
                    grouped_hops.iter_mut().find(|(t, h, ex, _)| {
                        *t == target && *h == key_hops && **ex == *key_excluded
                    })
                {
                    items.push(item);
                } else {
                    let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                    items.push(item);
                    grouped_hops.push((target, key_hops, key_excluded, items));
                }
            }
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
        grouped_hops.sort_unstable_by(|a, b| {
            a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2))
        });
        for (target, hop_num, excluded, items) in grouped_hops.drain(..) {
            self.launch_wave(now, target, hop_num, excluded, items, None, out);
        }
        for p in changed_prefixes.drain(..) {
            self.reconcile_groups(now, Some(&p), out);
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.reap_idle_members(now, out);
    }

    pub(super) fn handle_reclaim_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave_id: WaveId,
        replies: &mut GPooled<Vec<FromWrite>>,
        out: &mut Vec<Output>,
    ) {
        let (sample_key, sample_seq, wave_op, rc_prefix) = {
            let Some(wave) = self.waves.get_mut(&wave_id) else { return };
            let rc = wave.reclaim.as_mut().unwrap();
            if !rc.replied_members.contains(&member_addr) {
                rc.replied_members.push(member_addr);
            }
            (
                wave.items.first().and_then(|it| it.key.clone()),
                wave.items.first().map(|it| it.seq),
                wave.wire_op,
                rc.prefix.clone(),
            )
        };
        let Some(reply) = replies.drain(..).next() else { return };
        match reply {
            FromWrite::Referral(raw) => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                }
                if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                    return;
                }
                let r = Arc::new(Referral::from(raw));
                let changed =
                    self.record_referral_no_reconcile(now, member_addr, &r, out);
                let mut cleared_stale: LPooled<Vec<Path>> = LPooled::take();
                if let Some(key) = &sample_key
                    && Path::levels(&r.path) <= Path::levels(&rc_prefix)
                {
                    let default_path = &self.default_ref.path;
                    if let Some(con) = self.members.get_mut(&member_addr) {
                        let mount = con.mount.as_ref().unwrap_or(default_path);
                        con.referred.clear_stale_for_path(
                            mount,
                            &key.path,
                            &mut cleared_stale,
                        );
                    }
                }
                if let Some(wave) = self.waves.get_mut(&wave_id)
                    && let Some(rc) = wave.reclaim.as_mut()
                {
                    if changed && !rc.changed_prefixes.contains(&r.path) {
                        rc.changed_prefixes.push(r.path.clone());
                    }
                    for cp in cleared_stale.drain(..) {
                        if !rc.changed_prefixes.contains(&cp) {
                            rc.changed_prefixes.push(cp);
                        }
                    }
                    if !rc.referred_to.iter().any(|prev| referral_same(prev, &r)) {
                        rc.referred_to.push(r);
                    }
                }
            }
            FromWrite::Published => {
                if let Some(key) = &sample_key {
                    self.referral_hops.remove(key);
                    let mut ignored: LPooled<Vec<Path>> = LPooled::take();
                    self.clear_member_referred(member_addr, &key.path, &mut ignored);
                    if let Some(seq) = sample_seq {
                        self.mark_wire_accepted(key, member_addr, seq);
                        self.settle_pending_publish_for_key(now, key, seq, out);
                    }
                }
                if let Some(wave) = self.waves.get_mut(&wave_id)
                    && let Some(rc) = wave.reclaim.as_mut()
                {
                    rc.served = true;
                    if !rc.accepted_by.contains(&member_addr) {
                        rc.accepted_by.push(member_addr);
                    }
                }
            }
            FromWrite::Denied => {
                if let Some(key) = &sample_key {
                    self.referral_hops.remove(key);
                    self.mark_wire_rejected(key, member_addr, wave_op);
                    let mut ignored: LPooled<Vec<Path>> = LPooled::take();
                    self.clear_member_referred(member_addr, &key.path, &mut ignored);
                }
                if let Some(wave) = self.waves.get_mut(&wave_id)
                    && let Some(rc) = wave.reclaim.as_mut()
                {
                    rc.served = true;
                }
            }
            _ => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                }
            }
        }
    }

    pub(super) fn finish_reclaim_wave(
        &mut self,
        now: Instant,
        wave_id: WaveId,
        mut wave: Wave,
        out: &mut Vec<Output>,
    ) {
        let Some(mut rc) = wave.reclaim.take() else {
            self.finish_wave_items(now, wave_id, wave.wire_op, &wave.items, out);
            return;
        };
        let Some(item) = wave.items.drain(..).next() else {
            self.drain_pending_reclaim_probes(now, out);
            return;
        };
        let sample_key = item.key;

        if rc.served {
            self.remove_router_subtree(now, &rc.prefix);
        }

        // If a member still has a stale entry for `rc.prefix` after replying with a
        // more-specific child referral (e.g., `/a/b` while probing `/a`), probe another
        // key under `rc.prefix` not covered by a confirmed referral on that member;
        // otherwise drop the stale entry so no UP member ever retains an unprobed stale
        // referral. Also drop orphaned stale entries on any non-failed target member
        // that did not reply (e.g., skipped while lagged).
        let mut follow_up_probes: LPooled<Vec<(GroupId, Target, PubKey, u64, ToWrite)>> =
            LPooled::take();
        let mut check_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in self.target_members(&wave.target).iter() {
            check_members.push(m);
        }
        for &m in rc.replied_members.iter() {
            if !check_members.contains(&m) {
                check_members.push(m);
            }
        }
        for &m in check_members.iter() {
            if self.members.get(&m).is_none_or(|c| {
                matches!(c.unavailable, Some(Unavailable::Failed(_)))
                    || c.reconnecting
                    || c.lagged
            }) {
                continue;
            }
            let still_stale =
                self.members.get(&m).is_some_and(|c| c.referred.has_stale(&rc.prefix));
            if !still_stale {
                continue;
            }
            let narrowed_by_confirmed = rc.replied_members.contains(&m)
                && sample_key.as_ref().is_some_and(|sk| {
                    self.member_confirmed_referral(now, m, &sk.path).is_some()
                });
            let next_sample = if narrowed_by_confirmed {
                self.ordered_groups().find_map(|g| {
                    if g.target == Target::Stranded || g.published.is_empty() {
                        return None;
                    }
                    g.published.iter().find_map(|(k, (seq, msg))| {
                        if sample_key.as_ref() != Some(k)
                            && self.member_prefix_matches_path(m, &rc.prefix, &k.path)
                            && self.member_confirmed_referral(now, m, &k.path).is_none()
                            && self.probe_reaches_path(
                                now,
                                &MemberSet::from_slice(&[m]),
                                &k.path,
                            )
                        {
                            Some((g.id, k.clone(), *seq, msg.clone()))
                        } else {
                            None
                        }
                    })
                })
            } else {
                None
            };
            match next_sample {
                Some((gid, k, seq, msg)) => {
                    let t = self.target_for_set(MemberSet::from_slice(&[m]));
                    if !self.has_active_reclaim_probe(gid, &rc.prefix, &t, Some(m)) {
                        follow_up_probes.push((gid, t, k, seq, msg));
                    }
                }
                None => {
                    if !self.has_any_reclaim_probe_for_member(m, &rc.prefix)
                        && let Some(con) = self.members.get_mut(&m)
                    {
                        con.referred.remove_if_stale(&rc.prefix);
                    }
                }
            }
        }
        for (gid, target, key, seq, msg) in follow_up_probes.drain(..) {
            self.dispatch_reclaim_probe(
                now,
                gid,
                rc.prefix.clone(),
                target,
                None,
                key,
                seq,
                msg,
                out,
            );
        }

        // Hop 1-path reclaim probe into newly discovered child clusters before moving
        // an entire group onto a server that might itself refer further down.
        let mut launched_hop = false;
        if !rc.referred_to.is_empty() && wave.hops + 1 <= MAX_REFERRALS {
            let mut next_excluded = wave.excluded;
            for &m in self.target_members(&wave.target).iter() {
                if !next_excluded.contains(&m) {
                    next_excluded.push(m);
                }
            }
            for next_ref in rc.referred_to.drain(..) {
                if &*next_ref.path == "/" {
                    continue;
                }
                let filtered =
                    MemberSet::from_referral(&next_ref).without_addrs(&next_excluded);
                if filtered.is_empty() {
                    continue;
                }
                let has_unseen = filtered.iter().any(|m| !self.members.contains_key(m));
                if !has_unseen {
                    continue;
                }
                let next_target = self.target_for_set(filtered);
                if self.target_to_group.get(&next_target) == Some(&rc.from_group) {
                    continue;
                }
                let mut hop_excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
                hop_excluded.extend_from_slice(&next_excluded);
                let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                items.push(WaveItem {
                    req: None,
                    seq: item.seq,
                    msg: item.msg.clone(),
                    key: sample_key.clone(),
                    hop_gen: item.hop_gen,
                    settled_for_caller: true,
                });
                let next_rc = ReclaimState {
                    from_group: rc.from_group,
                    prefix: rc.prefix.clone(),
                    served: false,
                    replied_members: LPooled::take(),
                    accepted_by: LPooled::take(),
                    referred_to: LPooled::take(),
                    changed_prefixes: LPooled::take(),
                };
                self.launch_wave(
                    now,
                    next_target,
                    wave.hops + 1,
                    hop_excluded,
                    items,
                    Some(next_rc),
                    out,
                );
                launched_hop = true;
            }
        }

        let mut to_reconcile: LPooled<Vec<Path>> = LPooled::take();
        if !launched_hop {
            to_reconcile.push(rc.prefix.clone());
        }
        for p in rc.changed_prefixes.drain(..) {
            if (!launched_hop || !self.referral_prefix_matches_path(&rc.prefix, &p))
                && !to_reconcile.contains(&p)
            {
                to_reconcile.push(p);
            }
        }
        for p in to_reconcile.drain(..) {
            self.reconcile_groups(now, Some(&p), out);
        }
        if !rc.accepted_by.is_empty()
            && let Some(key) = &sample_key
            && self.desired_seq(key) == Some(item.seq)
        {
            let mut dirty: LPooled<Vec<Path>> = LPooled::take();
            let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                LPooled::take();
            for &addr in rc.accepted_by.iter() {
                self.absorb_cut_off_acceptor(
                    now,
                    addr,
                    key,
                    &mut dirty,
                    &mut extra_unpubs,
                );
            }
            self.unpublish_batch(now, &mut extra_unpubs, out);
            if !dirty.is_empty() {
                self.sync_paths_errors(dirty.drain(..), out);
            }
        }
        self.finish_wave_keys(now, wave_id, wave.wire_op, sample_key.as_ref(), out);
        self.drain_pending_reclaim_probes(now, out);
        self.reap_idle_members(now, out);
    }
}
