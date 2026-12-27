use super::*;

impl Core {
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

    pub(super) fn remove_from_holding(&mut self, addr: SocketAddr, key: &PubKey) -> bool {
        let mut removed = false;
        let in_group =
            self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
        if let Some(con) = self.members.get_mut(&addr) {
            if con.published.write().holding.swap_remove(key).is_some() {
                removed = true;
            }
            if !in_group {
                con.refused.remove(key);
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

    pub(super) fn release_migrating(
        &mut self,
        key: &PubKey,
        seq: u64,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) {
        if self.migrating.is_empty() {
            return;
        }
        let Some(mut holders) = self.migrating.remove(key) else { return };
        for addr in holders.drain(..) {
            let in_group =
                self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr));
            if let Some(con) = self.members.get_mut(&addr) {
                con.published.write().holding.swap_remove(key);
                if !in_group {
                    con.refused.remove(key);
                    extra_unpubs.push((addr, key.clone(), seq));
                }
            }
        }
    }

    /// Move `key` from its current `TargetGroup` to `new_group`, keeping any
    /// old target members (except `exclude_from_holding` and members already in
    /// `new_group`) in sparse make-before-break `holding`/`migrating`.
    pub(super) fn move_desired_to_group(
        &mut self,
        key: &PubKey,
        new_group: GroupId,
        override_entry: Option<(u64, ToWrite)>,
        exclude_from_holding: Option<SocketAddr>,
    ) {
        let Some(old_group) = self.desired.get(key).map(|m| m.group) else { return };
        let Some((seq, msg)) = (if old_group == new_group {
            if let Some(pair) = override_entry {
                self.groups
                    .get(&new_group)
                    .unwrap()
                    .published
                    .write()
                    .insert(key.clone(), pair.clone());
                Some(pair)
            } else {
                None
            }
        } else {
            let removed =
                self.groups.get(&old_group).unwrap().published.write().swap_remove(key);
            let pair = override_entry.or(removed);
            if let Some((s, m)) = &pair {
                self.groups
                    .get(&new_group)
                    .unwrap()
                    .published
                    .write()
                    .insert(key.clone(), (*s, m.clone()));
                self.desired.get_mut(key).unwrap().group = new_group;
            }
            pair
        }) else {
            return;
        };

        let new_members = self.target_members(&self.groups[&new_group].target);
        self.note_repub_key(new_group, key);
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
                if let Some(con) = self.members.get(&addr) {
                    con.published.write().holding.swap_remove(key);
                }
            }
            if empty {
                self.migrating.remove(key);
            } else if let Some(holders) = self.migrating.get(key) {
                for &addr in holders.iter() {
                    if let Some(con) = self.members.get(&addr) {
                        con.published
                            .write()
                            .holding
                            .insert(key.clone(), (seq, msg.clone()));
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
            if let Some(con) = self.members.get_mut(&old_addr) {
                if Some(old_addr) == exclude_from_holding || !con.may_have_key(key) {
                    con.refused.remove(key);
                    continue;
                }
                con.published.write().holding.insert(key.clone(), (seq, msg.clone()));
                if matches!(con.state, ConnState::Republishing { .. }) {
                    con.repub_sent_keys.insert(key.clone());
                }
                let holders =
                    self.migrating.entry(key.clone()).or_insert_with(LPooled::take);
                if !holders.contains(&old_addr) {
                    holders.push(old_addr);
                }
            }
        }
    }

    pub(super) fn member_needed_for_grow(&self, now: Instant, addr: SocketAddr) -> bool {
        let needs_grow_for = |p: &Path, set: &MemberSet, referrer: Option<SocketAddr>| {
            if !set.contains(&addr) {
                return false;
            }
            self.groups.values().any(|g| {
                matches!(
                    &g.target,
                    Target::Cluster(old)
                        if !old.contains(&addr) && old.shares_member(set)
                ) && g.published.read().keys().any(|k| {
                    self.referral_prefix_matches_path(p, &k.path)
                        && !self.any_live_referral_prefers_other_prefix(now, &k.path, p)
                        && referrer.is_none_or(|r| {
                            self.member_reachable_for_path(now, r, &k.path)
                        })
                })
            })
        };
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            let set = MemberSet::from_referral(r);
            if needs_grow_for(p, &set, None) {
                return true;
            }
        }
        for (&other, con) in self.members.iter() {
            if other == addr || matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (p, set) in con.referred.live_entries(now) {
                if needs_grow_for(&p, set, Some(other)) {
                    return true;
                }
            }
        }
        false
    }

    pub(super) fn has_reclaim_prefixes_for(&self, probe_target: &Target) -> bool {
        self.target_members(probe_target)
            .iter()
            .any(|m| self.referred_by.get(m).is_some_and(|ps| !ps.is_empty()))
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
        if &**prefix == "/" {
            self.default_set.iter().any(|&m| !Path::is_parent(self.member_mount(m), path))
        } else {
            Path::is_parent(prefix, path)
        }
    }

    pub(super) fn member_reachable_for_path(
        &self,
        now: Instant,
        target: SocketAddr,
        path: &Path,
    ) -> bool {
        if self.default_set.contains(&target) {
            return true;
        }
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            if !visited.contains(&m) {
                visited.push(m);
                queue.push_back(m);
            }
        }
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        if let Some(r) = self.router.lookup_path(now, path, &mut gc)
            && r.path != self.default_ref.path
        {
            for (m, _) in r.addrs.iter() {
                if !visited.contains(m) {
                    visited.push(*m);
                    queue.push_back(*m);
                }
            }
        }
        while let Some(u) = queue.pop_front() {
            if u == target {
                return true;
            }
            if let Some((_, next_set)) = self.member_live_referral(now, u, path) {
                for &m in next_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
            }
        }
        false
    }

    pub(super) fn member_referred_for_path(
        &self,
        now: Instant,
        target: SocketAddr,
        path: &Path,
    ) -> bool {
        let default_down = self.target_all_failed(&Target::Default);
        let in_live = self.members.keys().any(|&addr| {
            (default_down || self.member_reachable_for_path(now, addr, path))
                && self.member_live_referral(now, addr, path).is_some_and(|(p, set)| {
                    set.contains(&target)
                        && !self.any_live_referral_prefers_other_prefix(now, path, p)
                })
        });
        in_live
            || self.expired_referrals.iter().any(|(p, set)| {
                set.contains(&target)
                    && self.referral_prefix_matches_path(p, path)
                    && !self.any_live_referral_prefers_other_prefix(now, path, p)
            })
    }

    /// Prefixes for which a path can still reach `addr` from `default_set`
    /// through live router entries, expired referrals, or live member referrals.
    pub(super) fn incoming_prefixes_for(
        &self,
        now: Instant,
        addr: SocketAddr,
        include_expired: bool,
    ) -> LPooled<Vec<Path>> {
        let mut scopes: LPooled<AHashMap<SocketAddr, LPooled<Vec<Path>>>> =
            LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        let add_scope =
            |scopes: &mut LPooled<AHashMap<SocketAddr, LPooled<Vec<Path>>>>,
             queue: &mut LPooled<VecDeque<SocketAddr>>,
             target: SocketAddr,
             prefix: Path| {
                let entry = scopes.entry(target).or_insert_with(LPooled::take);
                if !entry.contains(&prefix) {
                    entry.push(prefix);
                    queue.push_back(target);
                }
            };
        for &m in self.default_set.iter() {
            add_scope(&mut scopes, &mut queue, m, Path::from("/"));
        }
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            for (a, _) in r.addrs.iter() {
                add_scope(&mut scopes, &mut queue, *a, p.clone());
            }
        }
        if include_expired {
            for (p, set) in self.expired_referrals.iter() {
                if *p == self.default_ref.path {
                    continue;
                }
                for &a in set.iter() {
                    add_scope(&mut scopes, &mut queue, a, p.clone());
                }
            }
        }
        while let Some(u) = queue.pop_front() {
            let Some(con) = self.members.get(&u) else { continue };
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            let u_scopes: LPooled<Vec<Path>> =
                scopes.get(&u).map(|v| v.iter().cloned().collect()).unwrap_or_default();
            for (p, set) in con.referred.live_entries(now) {
                if u_scopes.iter().any(|s| {
                    &**s == "/" || Path::is_parent(s, &p) || Path::is_parent(&p, s)
                }) {
                    for &next in set.iter() {
                        add_scope(&mut scopes, &mut queue, next, p.clone());
                    }
                }
            }
            if let Some((parent_set, exp)) = &con.parent_referred
                && exp.is_none_or(|e| now < e)
            {
                for &next in parent_set.iter() {
                    for s in u_scopes.iter() {
                        add_scope(&mut scopes, &mut queue, next, s.clone());
                    }
                }
            }
        }
        scopes.remove(&addr).unwrap_or_else(LPooled::take)
    }

    pub(super) fn member_needed_for_reclaim(
        &self,
        now: Instant,
        addr: SocketAddr,
    ) -> bool {
        if !self.groups.values().any(|g| {
            matches!(g.target, Target::Cluster(_)) && !g.published.read().is_empty()
        }) {
            return false;
        }
        let incoming = self.incoming_prefixes_for(now, addr, true);
        if incoming.is_empty() {
            return false;
        }
        let incoming_matches_path = |path: &Path| {
            incoming.iter().any(|ip| self.referral_prefix_matches_path(ip, path))
        };
        let probe_target = self.probe_target_for_member(now, addr);
        let probe_members = self.target_members(&probe_target);
        let referral_reaches_set =
            |ref_set: &MemberSet, target_set: &MemberSet, path: &Path| {
                let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
                let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
                for &m in ref_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
                while let Some(u) = queue.pop_front() {
                    if target_set.contains(&u) {
                        return true;
                    }
                    if let Some((_, next_set)) = self.member_live_referral(now, u, path) {
                        for &m in next_set.iter() {
                            if !visited.contains(&m) {
                                visited.push(m);
                                queue.push_back(m);
                            }
                        }
                    }
                }
                false
            };
        if let Some(con) = self.members.get(&addr)
            && !matches!(con.unavailable, Some(Unavailable::Failed(_)))
        {
            for (p, ref_set) in con.referred.live_entries(now) {
                for g in self.groups.values() {
                    let Target::Cluster(set) = &g.target else { continue };
                    let direct = set.shares_member(ref_set);
                    if g.published.read().keys().any(|k| {
                        self.referral_prefix_matches_path(&p, &k.path)
                            && incoming_matches_path(&k.path)
                            && self.probe_reaches_path(now, set, &probe_members, &k.path)
                            && (direct || referral_reaches_set(ref_set, set, &k.path))
                    }) {
                        return true;
                    }
                }
            }
        }
        let mut prefixes: LPooled<Vec<Path>> = LPooled::take();
        if let Some(ps) = self.referred_by.get(&addr) {
            prefixes.extend(ps.iter().cloned());
        }
        let in_live_referral = self
            .router
            .live_entries(now)
            .any(|(_, r)| r.addrs.iter().any(|(a, _)| *a == addr))
            || self.members.iter().any(|(&other, con)| {
                other != addr
                    && !matches!(con.unavailable, Some(Unavailable::Failed(_)))
                    && con.referred.live_entries(now).any(|(_, set)| set.contains(&addr))
            });
        if in_live_referral {
            for &m in probe_members.iter() {
                if m != addr
                    && let Some(ps) = self.referred_by.get(&m)
                {
                    for p in ps.iter() {
                        if !prefixes.contains(p) {
                            prefixes.push(p.clone());
                        }
                    }
                }
            }
        }
        let is_down = self
            .members
            .get(&addr)
            .is_some_and(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
        if is_down && !in_live_referral {
            prefixes.retain(|p| {
                !self.referred_by.iter().any(|(&other, ps)| {
                    other != addr
                        && self
                            .members
                            .get(&other)
                            .is_some_and(|c| c.unavailable.is_none())
                        && ps.contains(p)
                })
            });
        }
        if prefixes.is_empty() {
            return false;
        }
        let has_root = prefixes.iter().any(|p| &**p == "/");
        let incoming_has_root = incoming.iter().any(|ip| &**ip == "/");
        for g in self.groups.values() {
            let Target::Cluster(set) = &g.target else { continue };
            if set.contains(&addr) || *set == probe_members {
                continue;
            }
            let pub_map = g.published.read();
            if pub_map.is_empty() {
                continue;
            }
            if has_root && incoming_has_root {
                if pub_map.keys().any(|k| {
                    incoming_matches_path(&k.path)
                        && self.probe_reaches_path(now, set, &probe_members, &k.path)
                }) {
                    return true;
                }
                continue;
            }
            let mut covered: LPooled<Vec<SocketAddr>> = LPooled::take();
            let mut need_key_scan = false;
            let mut check_ref = |rp: &Path, ref_set: &MemberSet| -> bool {
                if !ref_set.shares_member(set) {
                    return false;
                }
                for &m in set.iter() {
                    if ref_set.contains(&m) && !covered.contains(&m) {
                        covered.push(m);
                    }
                }
                let out_ok = has_root || prefixes.iter().any(|p| Path::is_parent(p, rp));
                if !out_ok {
                    return false;
                }
                if incoming_matches_path(rp)
                    && self.probe_reaches_path(now, set, &probe_members, rp)
                {
                    return true;
                }
                if incoming.iter().any(|ip| Path::is_parent(rp, ip)) {
                    need_key_scan = true;
                }
                false
            };
            for (rp, r) in self.router.live_entries(now) {
                if *rp == self.default_ref.path {
                    continue;
                }
                if check_ref(rp, &MemberSet::from_referral(r)) {
                    return true;
                }
            }
            for (rp, s) in self.expired_referrals.iter() {
                if *rp == self.default_ref.path {
                    continue;
                }
                if check_ref(rp, s) {
                    return true;
                }
            }
            for con in self.members.values() {
                if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                    continue;
                }
                for (rp, s) in con.referred.live_entries(now) {
                    if rp == self.default_ref.path {
                        continue;
                    }
                    if check_ref(&rp, s) {
                        return true;
                    }
                }
            }
            let all_covered = covered.len() == set.0.len();
            if (!all_covered || need_key_scan)
                && pub_map.keys().any(|k| {
                    incoming_matches_path(&k.path)
                        && (has_root
                            || prefixes.iter().any(|p| Path::is_parent(p, &k.path)))
                        && self.probe_reaches_path(now, set, &probe_members, &k.path)
                })
            {
                return true;
            }
        }
        false
    }

    pub(super) fn cluster_groups_sharing(
        &self,
        exp_set: &MemberSet,
    ) -> LPooled<Vec<GroupId>> {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && set.shares_member(exp_set)
                && !g.published.read().is_empty()
            {
                gids.push(g.id);
            }
        }
        gids
    }

    pub(super) fn cluster_groups_for_expired_prefix(
        &self,
        exp_path: &Path,
        exp_set: &MemberSet,
    ) -> LPooled<Vec<GroupId>> {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            let Target::Cluster(set) = &g.target else { continue };
            let pub_map = g.published.read();
            if pub_map.is_empty() {
                continue;
            }
            if set.shares_member(exp_set)
                || pub_map
                    .keys()
                    .any(|k| self.referral_prefix_matches_path(exp_path, &k.path))
            {
                gids.push(g.id);
            }
        }
        gids
    }

    pub(super) fn has_cluster_group_sharing(&self, exp_set: &MemberSet) -> bool {
        self.groups.values().any(|g| {
            matches!(&g.target, Target::Cluster(set) if set.shares_member(exp_set))
                && !g.published.read().is_empty()
        })
    }

    pub(super) fn record_expired_gc(&mut self, gc: &[(Path, Arc<Referral>)]) {
        self.router.remove_expired(gc);
        for (exp_path, exp_ref) in gc {
            let exp_set = MemberSet::from_referral(exp_ref);
            let has_entries = self.has_cluster_group_sharing(&exp_set);
            if has_entries
                && !self
                    .expired_referrals
                    .iter()
                    .any(|(p, s)| p == exp_path && *s == exp_set)
            {
                self.expired_referrals.push((exp_path.clone(), exp_set));
            }
        }
    }

    pub(super) fn route_path(&mut self, now: Instant, path: &Path) -> Target {
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        let found = self.router.lookup_path(now, path, &mut gc);
        if !gc.is_empty() {
            self.record_expired_gc(&gc);
        }
        match found {
            None => Target::Default,
            Some(r) => self.target_for_referral(&r),
        }
    }

    pub(super) fn has_active_shrink_probe(&self, from: &MemberSet, to: &Target) -> bool {
        self.waves.values().any(|w| {
            w.target == *to
                && w.items.iter().any(|it| {
                    matches!(&it.probe, ProbeKind::Shrink { old_set, .. } if old_set == from)
                })
        })
    }

    pub(super) fn has_pending_grow_probe(
        &self,
        from: &MemberSet,
        member: SocketAddr,
    ) -> bool {
        self.waves.values().any(|w| {
            w.pending_members.contains(&member)
                && w.items.iter().any(|it| {
                    matches!(&it.probe, ProbeKind::Grow { old_set } if old_set == from)
                })
        })
    }

    pub(super) fn has_pending_grow_probe_for_key(
        &self,
        from: &MemberSet,
        member: SocketAddr,
        key: &PubKey,
    ) -> bool {
        self.waves.values().any(|w| {
            w.pending_members.contains(&member) && w.items.iter().any(|it| {
                it.key.as_ref() == Some(key)
                    && matches!(&it.probe, ProbeKind::Grow { old_set } if old_set == from)
            })
        })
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
        let mut remaining = self.pending_reclaim_probes.len();
        let mut i = 0;
        while remaining > 0 && i < self.pending_reclaim_probes.len() {
            remaining -= 1;
            if !self.reclaim_target_busy(&self.pending_reclaim_probes[i].probe_target) {
                let p = self.pending_reclaim_probes.remove(i).unwrap();
                let still_has = self
                    .groups
                    .get(&p.from_group)
                    .is_some_and(|g| !g.published.read().is_empty());
                if still_has {
                    self.launch_reclaim_probe_for(
                        now,
                        p.from_group,
                        p.prefix,
                        p.probe_target,
                        p.full_target.as_ref(),
                        p.trigger,
                        out,
                    );
                } else if let Some(cur_gid) =
                    self.desired.get(&p.sample_key).map(|m| m.group)
                {
                    let shares = self.groups.get(&cur_gid).is_some_and(|g| {
                        matches!(
                            &g.target,
                            Target::Cluster(s) if s.shares_member(&p.origin_set)
                        )
                    });
                    if shares {
                        self.launch_reclaim_probe_for(
                            now,
                            cur_gid,
                            p.prefix,
                            p.probe_target,
                            p.full_target.as_ref(),
                            p.trigger,
                            out,
                        );
                    }
                } else {
                    let mut gids = self.cluster_groups_sharing(&p.origin_set);
                    for gid in gids.drain(..) {
                        self.launch_reclaim_probe_for(
                            now,
                            gid,
                            p.prefix.clone(),
                            p.probe_target.clone(),
                            p.full_target.as_ref(),
                            p.trigger,
                            out,
                        );
                    }
                }
            } else {
                i += 1;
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
        if let Some(found) = con.referred.lookup(now, mount, path) {
            return Some(found);
        }
        if let Some((set, exp)) = &con.parent_referred
            && exp.is_none_or(|t| t > now)
            && con.mount.as_ref().is_some_and(|m| !Path::is_parent(m, path))
        {
            return Some(("/", set));
        }
        None
    }

    pub(super) fn resolve_live_referral_targets(
        &self,
        now: Instant,
        start: SocketAddr,
        path: &Path,
        excluded: &[SocketAddr],
        out: &mut LPooled<Vec<SocketAddr>>,
    ) {
        if self.member_live_referral(now, start, path).is_none() {
            if !excluded.contains(&start) && !out.contains(&start) {
                out.push(start);
            }
            return;
        }
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        visited.push(start);
        queue.push_back(start);
        while let Some(u) = queue.pop_front() {
            let Some((_, target)) = self.member_live_referral(now, u, path) else {
                continue;
            };
            for &t in target.iter() {
                if visited.contains(&t) {
                    continue;
                }
                if self.member_live_referral(now, t, path).is_some() {
                    visited.push(t);
                    queue.push_back(t);
                } else if !excluded.contains(&t) && !out.contains(&t) {
                    visited.push(t);
                    out.push(t);
                }
            }
        }
    }

    pub(super) fn router_prefers_other_prefix(
        &self,
        now: Instant,
        path: &Path,
        r_path: &str,
    ) -> bool {
        let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        if let Some(found) = self.router.lookup_path(now, path, &mut gc) {
            found.path != self.default_ref.path
                && Path::levels(&found.path) > Path::levels(r_path)
        } else {
            false
        }
    }

    // CR claude for eric: [structure/high] Which servers should hold a path is decided
    // separately in finish_reclaim_wave, apply_member_referral, apply_shrink_accept,
    // collect_independent_reclaim_keepers and reconcile_cluster_membership, each from
    // part of what the client knows. Most of the bugs from (rv-client-27) on are two of
    // them disagreeing, and so are the lost paths that are left with (rv-client-66) and
    // (rv-client-67) fixed: NETIDX_SIM_HAMMER seeds 13935, 24704, 24854, 28645 and
    // 39908. Seed 76622 leaves an unpublished path on a server whose link was cut, and
    // I haven't found why. I would replace the five with one function that starts at
    // the client's own servers and follows the answer that each server last gave, as
    // walk_referrals does in the simulator, and then moves the path to that set. It is
    // a rewrite of the centre of this file, but the simulator can now check it in
    // seconds. The alternative is to go on fixing them one at a time.
    // finish_reclaim_wave is also about 475 deeply nested lines, as (rv-client-37) was.
    // (rv-client-70)
    pub(super) fn any_live_referral_prefers_other_prefix(
        &self,
        now: Instant,
        path: &Path,
        r_path: &str,
    ) -> bool {
        if self.router_prefers_other_prefix(now, path, r_path) {
            return true;
        }
        let min_levels = Path::levels(r_path);
        self.members.keys().any(|&addr| {
            self.member_live_referral(now, addr, path)
                .is_some_and(|(p, _)| Path::levels(p) > min_levels)
                && self.member_reachable_for_path(now, addr, path)
        })
    }

    pub(super) fn clear_member_referred(&mut self, addr: SocketAddr, path: &Path) {
        let default_path = &self.default_ref.path;
        if let Some(con) = self.members.get_mut(&addr) {
            let mount = con.mount.as_ref().unwrap_or(default_path);
            con.referred.clear_for_path(mount, path);
            // CR claude for gemini: [test-gap/low] Nothing fails without this, nor
            // without unpublish_stray in finish_reclaim_wave: not the unit tests, the
            // exhaustive scenarios, the socket tests or 7000 seeds. Either find a case
            // that needs each and test it, or remove them. (rv-client-71)
            if con.parent_referred.is_some()
                && con.mount.as_ref().is_some_and(|m| !Path::is_parent(m, path))
            {
                con.parent_referred = None;
            }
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

    pub(super) fn invalidate_reclaimed_router_prefix(
        &mut self,
        now: Instant,
        prefix: &Path,
        origin_set: &MemberSet,
    ) {
        let mut stale: LPooled<Vec<Path>> = LPooled::take();
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            if Path::is_parent(prefix, p)
                && (p != prefix || MemberSet::from_referral(r).shares_member(origin_set))
            {
                stale.push(p.clone());
            }
        }
        for p in stale.drain(..) {
            self.router.remove_path(&p);
        }
    }

    pub(super) fn add_reclaim_keepers(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: &Path,
        skip_prefix: Option<&Path>,
        added: &[SocketAddr],
        origin_set: &MemberSet,
        out: &mut Vec<Output>,
    ) -> GroupId {
        let Some(from_set) =
            self.groups.get(&from_group).map(|g| self.target_members(&g.target))
        else {
            return from_group;
        };
        let mut new_only: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in added {
            if !from_set.contains(&m) && !new_only.contains(&m) {
                new_only.push(m);
            }
        }
        if new_only.is_empty() {
            return from_group;
        }
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                if Path::is_parent(prefix, &key.path)
                    && !skip_prefix.is_some_and(|sp| Path::is_parent(sp, &key.path))
                {
                    keys.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        if keys.is_empty() {
            return from_group;
        }
        let mut grouped: LPooled<
            AHashMap<MemberSet, LPooled<Vec<(PubKey, u64, ToWrite)>>>,
        > = LPooled::take();
        let mut eligible: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (key, seq, msg) in keys.drain(..) {
            eligible.clear();
            for &m in new_only.iter() {
                resolved.clear();
                self.resolve_live_referral_targets(now, m, &key.path, &[], &mut resolved);
                for &t in resolved.iter() {
                    if !from_set.contains(&t) && !eligible.contains(&t) {
                        eligible.push(t);
                    }
                }
            }
            if !eligible.is_empty() {
                let send_set = MemberSet::from_slice(&eligible);
                grouped
                    .entry(send_set)
                    .or_insert_with(LPooled::take)
                    .push((key, seq, msg));
            }
        }
        if grouped.is_empty() {
            return from_group;
        }
        let mut send_sets: LPooled<
            Vec<(MemberSet, LPooled<Vec<(PubKey, u64, ToWrite)>>)>,
        > = grouped.drain().collect();
        send_sets.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut last_group = from_group;
        let mut failed_from: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in from_set.iter() {
            if !self.default_set.contains(&m)
                && self
                    .members
                    .get(&m)
                    .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))))
            {
                failed_from.push(m);
            }
        }
        let mut combined: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (send_set, mut entries) in send_sets.drain(..) {
            combined.clear();
            combined.extend(from_set.iter().copied());
            combined.extend(send_set.iter().copied());
            let combined_set = MemberSet::from_slice(&combined);
            let to_target = self.target_for_set(combined_set.clone());
            if self.target_to_group.get(&to_target) == Some(&from_group) {
                continue;
            }
            let probe =
                if !failed_from.is_empty() && matches!(to_target, Target::Cluster(_)) {
                    ProbeKind::Shrink {
                        old_set: combined_set,
                        remove: MemberSet::from_slice(&failed_from),
                    }
                } else {
                    ProbeKind::None
                };
            let to_group = self.ensure_group(to_target);
            last_group = to_group;
            for &m in combined.iter() {
                if !origin_set.contains(&m) {
                    let entries =
                        self.pending_shrinks.entry(m).or_insert_with(LPooled::take);
                    if !entries.iter().any(|(p, s)| p == prefix && s == origin_set) {
                        entries.push((prefix.clone(), origin_set.clone()));
                    }
                }
            }
            let send_target = self.target_for_set(send_set);
            let wave_items = by_target.entry(send_target).or_insert_with(LPooled::take);
            for (key, seq, msg) in entries.drain(..) {
                self.next_hop_gen += 1;
                let hop_gen = self.next_hop_gen;
                if let Some(meta) = self.desired.get_mut(&key) {
                    meta.hop_gen = hop_gen;
                }
                self.move_desired_to_group(&key, to_group, None, None);
                dirty.push(key.path.clone());
                wave_items.push(WaveItem {
                    req: None,
                    seq,
                    msg,
                    key: Some(key),
                    hop_gen,
                    settled_for_caller: true,
                    probe: probe.clone(),
                });
            }
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_waves_by_target(now, by_target, 0, &[], out);
        if self.groups.get(&from_group).is_some_and(|g| !g.published.read().is_empty()) {
            from_group
        } else {
            last_group
        }
    }

    pub(super) fn record_referred_prefix(&mut self, referrer: SocketAddr, r: &Referral) {
        if r.path == self.default_ref.path
            && MemberSet::from_referral(r).shares_member(&self.default_set)
        {
            return;
        }
        let prefixes = self.referred_by.entry(referrer).or_insert_with(LPooled::take);
        if !prefixes.contains(&r.path) {
            prefixes.push(r.path.clone());
        }
    }

    pub(super) fn collect_independent_reclaim_keepers(
        &self,
        now: Instant,
        from_set: &MemberSet,
        accepted_set: &MemberSet,
        extra_keepers: &[SocketAddr],
        path: &Path,
        out: &mut LPooled<Vec<SocketAddr>>,
    ) {
        for &m in from_set.iter() {
            if accepted_set.contains(&m) || extra_keepers.contains(&m) || out.contains(&m)
            {
                continue;
            }
            let Some(con) = self.members.get(&m) else { continue };
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            if self.member_live_referral(now, m, path).is_some() {
                continue;
            }
            let default_keeper = self.default_set.contains(&m)
                && (Path::is_parent(self.member_mount(m), path)
                    || con
                        .parent_referred
                        .as_ref()
                        .is_none_or(|(_, exp)| exp.is_some_and(|e| now >= e)));
            // CR claude for gemini: [bug/high] A path is taken off a server that still
            // accepts it, because another server refers it further down. Say a middle
            // cluster of s3 and s4 is half restarted: s3 refers /a/b to s5 and s4 keeps
            // it. finish_reclaim_wave asks this which servers of the old set to keep.
            // The root still refers /a to s4, but
            // any_live_referral_prefers_other_prefix sees the longer /a/b that s3 gave,
            // and drops s4. Subscribers that ask s4 are told that the path doesn't
            // exist. A longer referral only overrides a shorter one given by the same
            // server, and member_live_referral has already chosen the longest of
            // ref_addr's. Test: sim_hammer_plans_and_disagreeing_starts, seeds 17078,
            // 17723, 18310, 19817 and 21661. Fix, tried: take the
            // any_live_referral_prefers_other_prefix test out of externally_referred.
            // That clears those five and adds no failure in 0..42000, and the unit
            // tests, the socket tests and eight of the exhaustive scenarios pass with
            // it. (rv-client-66)
            let externally_referred = !default_keeper
                && self.members.keys().any(|&ref_addr| {
                    !from_set.contains(&ref_addr)
                        && self.member_reachable_for_path(now, ref_addr, path)
                        && self.member_live_referral(now, ref_addr, path).is_some_and(
                            |(p, set)| {
                                set.contains(&m)
                                    && !self.any_live_referral_prefers_other_prefix(
                                        now, path, p,
                                    )
                            },
                        )
                });
            if default_keeper || externally_referred {
                out.push(m);
            }
        }
    }

    pub(super) fn reclaim_group_prefix(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: &Path,
        accepted_target: &Target,
        extra_keepers: &[SocketAddr],
        excluded: &[SocketAddr],
        out: &mut Vec<Output>,
    ) {
        let Some((from_target, from_set)) = self
            .groups
            .get(&from_group)
            .map(|g| (g.target.clone(), self.target_members(&g.target)))
        else {
            return;
        };
        let accepted_set = self.target_members(accepted_target);
        let mut stale_paths: LPooled<Vec<Path>> = LPooled::take();
        for (p, r) in self.router.live_entries(now) {
            if *p == self.default_ref.path {
                continue;
            }
            let r_set = MemberSet::from_referral(r);
            let remove_self = p == prefix
                && r_set.shares_member(&from_set)
                && (!r_set.shares_member(&accepted_set)
                    || r_set.iter().all(|m| from_set.contains(m)));
            let remove_descendant = p != prefix
                && Path::is_parent(prefix, p)
                && !r_set.shares_member(&accepted_set);
            let remove_ancestor = p != prefix
                && Path::is_parent(p, prefix)
                && !r_set.shares_member(&accepted_set)
                && !r_set.iter().any(|m| excluded.contains(m));
            if remove_self || remove_descendant || remove_ancestor {
                stale_paths.push(p.clone());
            }
        }
        for p in stale_paths.drain(..) {
            self.router.remove_path(&p);
        }
        if *prefix != self.default_ref.path {
            self.expired_referrals
                .retain(|(p, s)| !(p == prefix && s.shares_member(&from_set)));
        }
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                if Path::is_parent(prefix, &key.path) {
                    keys.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        if keys.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut indep: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (key, seq, msg) in keys.drain(..) {
            indep.clear();
            self.collect_independent_reclaim_keepers(
                now,
                &from_set,
                &accepted_set,
                extra_keepers,
                &key.path,
                &mut indep,
            );
            let routed = if extra_keepers.is_empty() && indep.is_empty() {
                self.route_path(now, &key.path)
            } else {
                let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                members.extend(accepted_set.iter().copied());
                members.extend_from_slice(extra_keepers);
                members.extend_from_slice(&indep);
                self.target_for_set(MemberSet::from_slice(&members))
            };
            if routed == from_target {
                continue;
            }
            let to_group = self.ensure_group(routed.clone());
            self.next_hop_gen += 1;
            let hop_gen = self.next_hop_gen;
            if let Some(meta) = self.desired.get_mut(&key) {
                meta.hop_gen = hop_gen;
            }
            self.move_desired_to_group(&key, to_group, None, None);
            dirty.push(key.path.clone());
            by_target.entry(routed).or_insert_with(LPooled::take).push(WaveItem {
                req: None,
                seq,
                msg,
                key: Some(key),
                hop_gen,
                settled_for_caller: true,
                probe: ProbeKind::None,
            });
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_waves_by_target(now, by_target, 0, &[], out);
    }

    pub(super) fn replace_set_in_group_target(
        &self,
        from_group: GroupId,
        replaced: &MemberSet,
        with: &Target,
    ) -> Target {
        let Some(g) = self.groups.get(&from_group) else { return with.clone() };
        let from_set = self.target_members(&g.target);
        let with_set = self.target_members(with);
        let mut combined: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut kept_outside = false;
        for &m in from_set.iter() {
            if !replaced.contains(&m) {
                combined.push(m);
                if !with_set.contains(&m) {
                    kept_outside = true;
                }
            }
        }
        if !kept_outside {
            return with.clone();
        }
        for &m in with_set.iter() {
            if !combined.contains(&m) {
                combined.push(m);
            }
        }
        self.target_for_set(MemberSet::from_slice(&combined))
    }

    pub(super) fn migrate_group_prefix(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: &Path,
        to_target: Target,
        respect_router: bool,
        out: &mut Vec<Output>,
    ) {
        if self.target_to_group.get(&to_target) == Some(&from_group) {
            return;
        }
        let mut keys: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
        let has_non_root_default =
            self.default_set.iter().any(|&m| &**self.member_mount(m) != "/");
        if let Some(g) = self.groups.get(&from_group) {
            for (key, (seq, msg)) in g.published.read().iter() {
                let matches = if &**prefix == "/" && has_non_root_default {
                    self.referral_prefix_matches_path(prefix, &key.path)
                } else {
                    Path::is_parent(prefix, &key.path)
                };
                if matches
                    && (!respect_router
                        || !self.router_prefers_other_prefix(now, &key.path, prefix))
                {
                    keys.push((key.clone(), *seq, msg.clone()));
                }
            }
        }
        if keys.is_empty() {
            return;
        }
        let to_group = self.ensure_group(to_target.clone());
        let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        for (key, seq, msg) in keys.drain(..) {
            self.next_hop_gen += 1;
            let hop_gen = self.next_hop_gen;
            if let Some(meta) = self.desired.get_mut(&key) {
                meta.hop_gen = hop_gen;
            }
            self.move_desired_to_group(&key, to_group, None, None);
            dirty.push(key.path.clone());
            items.push(WaveItem {
                req: None,
                seq,
                msg,
                key: Some(key),
                hop_gen,
                settled_for_caller: true,
                probe: ProbeKind::None,
            });
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.launch_wave(now, to_target, 0, LPooled::take(), items, None, out);
    }

    pub(super) fn record_referral(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        r: &Arc<Referral>,
        out: &mut Vec<Output>,
    ) {
        self.record_referral_with_reconcile(now, referrer, r, true, None, out);
    }

    pub(super) fn record_referral_with_reconcile(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        r: &Arc<Referral>,
        reconcile: bool,
        skip_reclaim_group: Option<GroupId>,
        out: &mut Vec<Output>,
    ) {
        let from_default = self.default_set.contains(&referrer);
        if !from_default
            && !self
                .groups
                .values()
                .any(|g| self.target_members(&g.target).contains(&referrer))
            && self.incoming_prefixes_for(now, referrer, true).is_empty()
        {
            return;
        }
        self.record_referral_auth(now, r, out);
        self.record_referred_prefix(referrer, r);
        let new_set = MemberSet::from_referral(r);
        let referrer_mount = self.member_mount(referrer).clone();
        let cacheable = r.path != referrer_mount && (&*r.path != "/" || from_default);
        let mut parent_target = None;
        let mut all_agree = true;
        let mut prev_set = None;
        let exp = r.ttl.map(|ttl| now + Duration::from_secs(ttl as u64));
        if cacheable {
            if let Some(con) = self.members.get_mut(&referrer) {
                prev_set = con.referred.insert(r.path.clone(), new_set.clone(), exp);
            }
            let pt = self.probe_target_for_member(now, referrer);
            let parent_members = self.target_members(&pt);
            all_agree = parent_members.iter().all(|&m| {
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
                        same_mount && con.referred.matches_exact(now, &r.path, &new_set)
                    }
                    _ => false,
                }
            });
            parent_target = Some(pt);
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
        } else if &*r.path == "/"
            && let Some(con) = self.members.get_mut(&referrer)
        {
            con.parent_referred = Some((new_set.clone(), exp));
        }
        let new_target = self.target_for_set(new_set.clone());

        let mut unreferred_failed: LPooled<Vec<SocketAddr>> = LPooled::take();
        if let Some(old_set) = &prev_set {
            for &m in old_set.iter() {
                if !new_set.contains(&m)
                    && self.pending_shrinks.contains_key(&m)
                    && self.members.get(&m).is_some_and(|c| {
                        matches!(c.unavailable, Some(Unavailable::Failed(_)))
                    })
                {
                    unreferred_failed.push(m);
                }
            }
        }
        let referral_changed = prev_set.as_ref() != Some(&new_set);
        let mut replaced_sets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        if let Some(old_set) = prev_set
            && old_set != new_set
            && !old_set.shares_member(&new_set)
        {
            replaced_sets.push((r.path.clone(), old_set));
        }
        if !self.expired_referrals.is_empty() {
            self.expired_referrals.retain(|(exp_path, exp_set)| {
                if *exp_path == r.path {
                    if (!all_agree
                        || (*exp_set != new_set && !exp_set.shares_member(&new_set)))
                        && !replaced_sets
                            .iter()
                            .any(|(p, s)| p == exp_path && s == exp_set)
                    {
                        replaced_sets.push((exp_path.clone(), exp_set.clone()));
                    }
                    false
                } else {
                    true
                }
            });
        }
        for (exp_path, exp_set) in replaced_sets.drain(..) {
            let mut gids = self.cluster_groups_for_expired_prefix(&exp_path, &exp_set);
            for exp_gid in gids.drain(..) {
                let shares = self.groups.get(&exp_gid).is_some_and(|g| {
                    matches!(&g.target, Target::Cluster(s) if s.shares_member(&exp_set))
                });
                if all_agree {
                    if shares {
                        let dest = self.replace_set_in_group_target(
                            exp_gid,
                            &exp_set,
                            &new_target,
                        );
                        self.migrate_group_prefix(
                            now, exp_gid, &exp_path, dest, false, out,
                        );
                    } else {
                        self.launch_reclaim_probe(
                            now,
                            exp_gid,
                            exp_path.clone(),
                            new_target.clone(),
                            None,
                            out,
                        );
                    }
                } else if let Some(pt) = &parent_target {
                    self.launch_reclaim_probe(
                        now,
                        exp_gid,
                        exp_path.clone(),
                        pt.clone(),
                        Some(referrer),
                        out,
                    );
                }
            }
        }

        if cacheable && let Some(pt) = &parent_target {
            let parent_members = self.target_members(pt);
            let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
            for g in self.ordered_groups() {
                if let Target::Cluster(set) = &g.target
                    && skip_reclaim_group != Some(g.id)
                    && !self.has_active_reclaim_probe(g.id, &r.path, pt, Some(referrer))
                    && !set.contains(&referrer)
                    && !g.published.read().is_empty()
                    && (if all_agree {
                        set.iter().all(|m| parent_members.contains(m))
                    } else {
                        set.shares_member(&parent_members)
                    })
                {
                    gids.push(g.id);
                }
            }
            if !gids.is_empty() {
                if all_agree {
                    for gid in gids.drain(..) {
                        let all_failed = self
                            .groups
                            .get(&gid)
                            .is_some_and(|g| self.target_all_failed(&g.target));
                        if all_failed {
                            self.migrate_group_prefix(
                                now,
                                gid,
                                &r.path,
                                new_target.clone(),
                                false,
                                out,
                            );
                        }
                    }
                } else {
                    let added: LPooled<Vec<SocketAddr>> =
                        new_set.iter().copied().collect();
                    let skip = (&*r.path == "/").then(|| referrer_mount.clone());
                    for gid in gids.drain(..) {
                        self.add_reclaim_keepers(
                            now,
                            gid,
                            &r.path,
                            skip.as_ref(),
                            &added,
                            &new_set,
                            out,
                        );
                    }
                }
            }
        }

        if reconcile && cacheable && referral_changed {
            let parent_members = parent_target.as_ref().map(|pt| self.target_members(pt));
            let mut probes: LPooled<
                Vec<(GroupId, MemberSet, Target, PubKey, u64, ToWrite)>,
            > = LPooled::take();
            let mut probe_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            for g in self.ordered_groups() {
                let Target::Cluster(set) = &g.target else { continue };
                if *set == new_set
                    || set.contains(&referrer)
                    || parent_members.as_ref().is_some_and(|pm| set.shares_member(pm))
                {
                    continue;
                }
                let pub_map = g.published.read();
                if pub_map.is_empty() {
                    continue;
                }
                let found = pub_map.iter().find_map(|(k, (seq, msg))| {
                    if !self.referral_prefix_matches_path(&r.path, &k.path)
                        || (&*r.path == "/" && Path::is_parent(&referrer_mount, &k.path))
                        || !self.member_reachable_for_path(now, referrer, &k.path)
                    {
                        return None;
                    }
                    probe_members.clear();
                    for &m in new_set.iter() {
                        if set.contains(&m)
                            || self.has_pending_grow_probe_for_key(set, m, k)
                            || self.members.get(&m).is_some_and(|c| {
                                matches!(c.unavailable, Some(Unavailable::Failed(_)))
                            })
                            || self.member_live_referral(now, m, &k.path).is_some()
                        {
                            continue;
                        }
                        probe_members.push(m);
                    }
                    if probe_members.is_empty() {
                        return None;
                    }
                    let probe_target =
                        self.target_for_set(MemberSet::from_slice(&probe_members));
                    if self.has_active_reclaim_probe(g.id, &r.path, &probe_target, None) {
                        return None;
                    }
                    let origin = set.without_addrs(&probe_members);
                    let origin_set = if origin.is_empty() { set.clone() } else { origin };
                    Some((g.id, origin_set, probe_target, k.clone(), *seq, msg.clone()))
                });
                if let Some(p) = found {
                    probes.push(p);
                }
            }
            for (gid, origin_set, probe_target, key, seq, msg) in probes.drain(..) {
                self.dispatch_reclaim_probe(
                    now,
                    gid,
                    r.path.clone(),
                    origin_set,
                    probe_target,
                    None,
                    None,
                    key,
                    seq,
                    msg,
                    out,
                );
            }
        }

        if reconcile {
            self.reconcile_cluster_membership(now, &r.path, &new_set, out);
            for m in unreferred_failed.drain(..) {
                self.check_shrink_on_down(now, m, out);
            }
        }
    }

    pub(super) fn reconcile_cluster_membership(
        &mut self,
        now: Instant,
        scope_path: &Path,
        new_set: &MemberSet,
        out: &mut Vec<Output>,
    ) {
        // Clear any pending shrink record for members that appear in `new_set`.
        for &m in new_set.iter() {
            if let Some(entries) = self.pending_shrinks.get_mut(&m) {
                entries.retain(|(p, s)| !(p == scope_path && s.shares_member(new_set)));
                if entries.is_empty() {
                    self.pending_shrinks.remove(&m);
                }
            }
        }
        // Reconcile existing referred clusters that share members with `new_set`:
        // - Added members (new_set \ old_set): probe them before growing `entry.target`.
        // - Removed members (old_set \ new_set): probe the surviving intersection so
        //   accepted paths drop failed members while split paths follow referrals.
        let mut matching: LPooled<Vec<(GroupId, MemberSet)>> = LPooled::take();
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && *set != *new_set
                && set.shares_member(new_set)
                && !g.published.read().is_empty()
            {
                matching.push((g.id, set.clone()));
            }
        }
        for (gid, old_set) in matching.drain(..) {
            let mut added_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            let mut pending_grow: LPooled<
                AHashMap<SocketAddr, LPooled<AHashSet<PubKey>>>,
            > = LPooled::take();
            for &m in new_set.iter() {
                if !old_set.contains(&m) {
                    added_members.push(m);
                    if self.has_pending_grow_probe(&old_set, m) {
                        let ks = pending_grow.entry(m).or_insert_with(LPooled::take);
                        for w in self.waves.values() {
                            if !w.pending_members.contains(&m) {
                                continue;
                            }
                            for it in w.items.iter() {
                                if let ProbeKind::Grow { old_set: w_old } = &it.probe
                                    && *w_old == old_set
                                    && let Some(k) = &it.key
                                {
                                    ks.insert(k.clone());
                                }
                            }
                        }
                    }
                }
            }
            let mut removed_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            let mut kept_members: LPooled<Vec<SocketAddr>> = LPooled::take();
            for &m in old_set.iter() {
                if new_set.contains(&m) {
                    kept_members.push(m);
                } else {
                    removed_members.push(m);
                }
            }
            for &m in removed_members.iter() {
                let entries = self.pending_shrinks.entry(m).or_insert_with(LPooled::take);
                if !entries.iter().any(|(p, s)| p == scope_path && s == new_set) {
                    entries.push((scope_path.clone(), new_set.clone()));
                }
            }
            let added_target = (!added_members.is_empty())
                .then(|| Target::Cluster(MemberSet::from_slice(&added_members)));
            let kept_target = (!removed_members.is_empty())
                .then(|| self.target_for_set(MemberSet::from_slice(&kept_members)));
            let removed_set = (!removed_members.is_empty())
                .then(|| MemberSet::from_slice(&removed_members));

            let send_grow = added_target.is_some();
            let has_failed_removed = removed_members.iter().any(|m| {
                self.members
                    .get(m)
                    .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))))
            });
            let send_shrink = has_failed_removed
                && kept_target
                    .as_ref()
                    .is_some_and(|t| !self.has_active_shrink_probe(&old_set, t));
            if !send_grow && !send_shrink {
                continue;
            }

            let mut grow_by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
                LPooled::take();
            let mut shrink_items: LPooled<Vec<WaveItem>> = LPooled::take();
            let mut entries: LPooled<Vec<(PubKey, u64, ToWrite, u64)>> = LPooled::take();
            if let Some(g) = self.groups.get(&gid) {
                for (key, (seq, msg)) in g.published.read().iter() {
                    if Path::is_parent(scope_path, &key.path)
                        && !self.any_live_referral_prefers_other_prefix(
                            now, &key.path, scope_path,
                        )
                        && let Some(meta) = self.desired.get(key)
                    {
                        entries.push((key.clone(), *seq, msg.clone(), meta.hop_gen));
                    }
                }
            }
            for (key, seq, msg, hop_gen) in entries.drain(..) {
                if send_grow {
                    let mut eligible: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in added_members.iter() {
                        if self.member_live_referral(now, m, &key.path).is_none()
                            && !pending_grow.get(&m).is_some_and(|ks| ks.contains(&key))
                        {
                            eligible.push(m);
                        }
                    }
                    if !eligible.is_empty() {
                        let t = if eligible.len() == added_members.len() {
                            added_target.as_ref().unwrap().clone()
                        } else {
                            Target::Cluster(MemberSet::from_slice(&eligible))
                        };
                        grow_by_target.entry(t).or_insert_with(LPooled::take).push(
                            WaveItem {
                                req: None,
                                seq,
                                msg: msg.clone(),
                                key: Some(key.clone()),
                                hop_gen,
                                settled_for_caller: true,
                                probe: ProbeKind::Grow { old_set: old_set.clone() },
                            },
                        );
                    }
                }
                if send_shrink {
                    shrink_items.push(WaveItem {
                        req: None,
                        seq,
                        msg,
                        key: Some(key),
                        hop_gen,
                        settled_for_caller: true,
                        probe: ProbeKind::Shrink {
                            old_set: old_set.clone(),
                            remove: removed_set.as_ref().unwrap().clone(),
                        },
                    });
                }
            }
            self.launch_waves_by_target(now, grow_by_target, 0, &[], out);
            if let Some(t) = kept_target
                && !shrink_items.is_empty()
            {
                self.launch_wave(now, t, 0, LPooled::take(), shrink_items, None, out);
            }
        }
    }

    pub(super) fn check_grow_on_up(
        &mut self,
        now: Instant,
        up: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let mut sets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        if self.default_set.contains(&up) {
            sets.push((Path::from("/"), self.default_set.clone()));
        }
        for (p, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if set.contains(&up) && !sets.iter().any(|(sp, ss)| sp == p && *ss == set) {
                sets.push((p.clone(), set));
            }
        }
        for (&addr, con) in self.members.iter() {
            if addr == up || matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (p, set) in con.referred.live_entries(now) {
                if set.contains(&up) && !sets.iter().any(|(sp, ss)| *sp == p && ss == set)
                {
                    sets.push((p, set.clone()));
                }
            }
        }
        for (scope_path, set) in sets.drain(..) {
            self.reconcile_cluster_membership(now, &scope_path, &set, out);
        }
    }

    // CR claude for gemini: [bug/medium] A server that is down and that nothing refers
    // to any more can stay in a path's group. The publisher then goes on being told
    // "resolver unreachable" for a path that every server lists (Told), or the client
    // goes on trying a server that it doesn't need (Quiet). One way there: the root
    // refuses the one path that is asked about when its child is removed, so the
    // child's servers are never dropped. Test: sim_hammer_plans_and_disagreeing_starts,
    // seeds 4628, 8479, 10805 and 23489 for Quiet and 11217 for Told, and past the
    // default range 30235, 30634 and 33119. No path is lost. I haven't tried a fix.
    // (rv-client-69)
    pub(super) fn check_shrink_on_down(
        &mut self,
        now: Instant,
        down: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let mut subsets: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        if !self.default_set.contains(&down) {
            subsets.push((Path::from("/"), self.default_set.clone()));
        }
        for (p, r) in self.router.live_entries(now) {
            let set = MemberSet::from_referral(r);
            if !set.contains(&down)
                && !subsets.iter().any(|(sp, ss)| sp == p && *ss == set)
            {
                subsets.push((p.clone(), set));
            }
        }
        for (&addr, con) in self.members.iter() {
            if addr == down || matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            for (p, set) in con.referred.live_entries(now) {
                if !set.contains(&down)
                    && !subsets.iter().any(|(sp, ss)| *sp == p && ss == set)
                {
                    subsets.push((p, set.clone()));
                }
            }
        }
        if let Some(pending) = self.pending_shrinks.get(&down) {
            for (p, set) in pending.iter() {
                if !set.contains(&down)
                    && !subsets.iter().any(|(sp, ss)| sp == p && ss == set)
                {
                    subsets.push((p.clone(), set.clone()));
                }
            }
        }
        for (scope_path, set) in subsets.drain(..) {
            self.reconcile_cluster_membership(now, &scope_path, &set, out);
        }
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
            if let Some((set, exp)) = &con.parent_referred
                && exp.is_none_or(|e| now < e)
                && set.contains(&addr)
            {
                return self.target_for_set(set.clone());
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

    pub(super) fn launch_reclaim_probe(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        self.launch_reclaim_probe_for(
            now,
            from_group,
            prefix,
            probe_target,
            None,
            trigger,
            out,
        );
    }

    pub(super) fn probe_reaches_path(
        &self,
        now: Instant,
        from_set: &MemberSet,
        probe_members: &MemberSet,
        path: &Path,
    ) -> bool {
        if probe_members.iter().any(|m| self.default_set.contains(m)) {
            return true;
        }
        let mut visited: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut queue: LPooled<VecDeque<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            if !visited.contains(&m) {
                visited.push(m);
                queue.push_back(m);
            }
        }
        while let Some(u) = queue.pop_front() {
            if probe_members.contains(&u) {
                return true;
            }
            let Some(con) = self.members.get(&u) else { continue };
            if matches!(con.unavailable, Some(Unavailable::Failed(_))) {
                continue;
            }
            if let Some((_, next_set)) = self.member_live_referral(now, u, path) {
                for &m in next_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
                continue;
            }
            if from_set.contains(&u) && con.unavailable.is_none() {
                continue;
            }
            if let Some((parent_set, exp)) = &con.parent_referred
                && exp.is_none_or(|e| now < e)
            {
                for &m in parent_set.iter() {
                    if !visited.contains(&m) {
                        visited.push(m);
                        queue.push_back(m);
                    }
                }
            }
            if self.default_set.contains(&u) {
                let mut gc: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
                if let Some(r) = self.router.lookup_path(now, path, &mut gc)
                    && r.path != self.default_ref.path
                {
                    for (m, _) in r.addrs.iter() {
                        if !visited.contains(m) {
                            visited.push(*m);
                            queue.push_back(*m);
                        }
                    }
                }
            }
        }
        false
    }

    pub(super) fn launch_reclaim_probe_for(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        probe_target: Target,
        full_target: Option<&Target>,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        if self.target_to_group.get(&probe_target) == Some(&from_group)
            || self.has_active_reclaim_probe(from_group, &prefix, &probe_target, trigger)
        {
            return;
        }
        let from_set = match self.groups.get(&from_group) {
            Some(g) => self.target_members(&g.target),
            None => return,
        };
        let probe_members = self.target_members(&probe_target);
        let full_members = self.target_members(full_target.unwrap_or(&probe_target));
        let outside_full: LPooled<Vec<SocketAddr>> =
            from_set.iter().copied().filter(|m| !full_members.contains(m)).collect();
        if outside_full.is_empty() && probe_members.iter().all(|m| from_set.contains(m)) {
            return;
        }
        let origin_set = if outside_full.is_empty() {
            from_set.clone()
        } else {
            MemberSet::from_slice(&outside_full)
        };
        let sample = self.groups.get(&from_group).and_then(|g| {
            let map = g.published.read();
            let mut router_fallback = None;
            let mut fallback = None;
            for (key, (seq, msg)) in map.iter() {
                if self.referral_prefix_matches_path(&prefix, &key.path)
                    && self.probe_reaches_path(now, &from_set, &probe_members, &key.path)
                {
                    if !self
                        .any_live_referral_prefers_other_prefix(now, &key.path, &prefix)
                    {
                        return Some((key.clone(), *seq, msg.clone()));
                    }
                    if router_fallback.is_none()
                        && !self.router_prefers_other_prefix(now, &key.path, &prefix)
                    {
                        router_fallback = Some((key.clone(), *seq, msg.clone()));
                    }
                    if fallback.is_none() {
                        fallback = Some((key.clone(), *seq, msg.clone()));
                    }
                }
            }
            router_fallback.or(fallback)
        });
        let Some((key, seq, msg)) = sample else { return };
        self.dispatch_reclaim_probe(
            now,
            from_group,
            prefix,
            origin_set,
            probe_target,
            full_target,
            trigger,
            key,
            seq,
            msg,
            out,
        );
    }

    pub(super) fn dispatch_reclaim_probe(
        &mut self,
        now: Instant,
        from_group: GroupId,
        prefix: Path,
        origin_set: MemberSet,
        probe_target: Target,
        full_target: Option<&Target>,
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
                    && p.full_target.as_ref() == full_target
                    && trigger.is_none_or(|a| p.trigger == Some(a) || p.trigger.is_none())
            }) {
                self.pending_reclaim_probes.push_back(PendingReclaimProbe {
                    from_group,
                    sample_key: key,
                    origin_set,
                    prefix,
                    probe_target,
                    full_target: full_target.cloned(),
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
            probe: ProbeKind::Reclaim { from_group, prefix: prefix.clone() },
        });
        let reclaim = ReclaimState {
            from_group,
            prefix,
            origin_set,
            any_reply: false,
            still_owned: false,
            keep_from: false,
            served: false,
            served_by: LPooled::take(),
            accepted_by: LPooled::take(),
            kept_in_from: LPooled::take(),
            extra_keepers: LPooled::take(),
            referred_to: LPooled::take(),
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
        full_target: Option<&Target>,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        if prefixes.is_empty() {
            return;
        }
        let probe_members = self.target_members(&probe_target);
        let full_members = self.target_members(full_target.unwrap_or(&probe_target));
        let mut root_idx: Option<usize> = None;
        let mut prefix_map: LPooled<AHashMap<&str, usize>> = LPooled::take();
        for (idx, p) in prefixes.iter().enumerate() {
            if &**p == "/" {
                root_idx = Some(idx);
            } else {
                prefix_map.insert(&**p, idx);
            }
        }
        let mut matches: LPooled<Vec<(GroupId, usize, MemberSet, PubKey, u64, ToWrite)>> =
            LPooled::take();
        let mut group_best: LPooled<AHashMap<usize, (bool, PubKey, u64, ToWrite)>> =
            LPooled::take();
        for g in self.ordered_groups() {
            let Target::Cluster(from_set) = &g.target else { continue };
            if self.target_to_group.get(&probe_target) == Some(&g.id) {
                continue;
            }
            let outside_full: LPooled<Vec<SocketAddr>> =
                from_set.iter().copied().filter(|m| !full_members.contains(m)).collect();
            if outside_full.is_empty()
                && probe_members.iter().all(|m| from_set.contains(m))
            {
                continue;
            }
            let pub_map = g.published.read();
            if pub_map.is_empty() {
                continue;
            }
            let origin_set = if outside_full.is_empty() {
                from_set.clone()
            } else {
                MemberSet::from_slice(&outside_full)
            };
            group_best.clear();
            let mut unshadowed_count = 0_usize;
            let mut consider = |idx: usize,
                                key: &PubKey,
                                seq: u64,
                                msg: &ToWrite|
             -> bool {
                if group_best.get(&idx).is_some_and(|(unsh, _, _, _)| *unsh) {
                    return false;
                }
                if !self.router_prefers_other_prefix(now, &key.path, &prefixes[idx])
                    && self.probe_reaches_path(now, from_set, &probe_members, &key.path)
                {
                    let unsh = !self.any_live_referral_prefers_other_prefix(
                        now,
                        &key.path,
                        &prefixes[idx],
                    );
                    if unsh || !group_best.contains_key(&idx) {
                        group_best.insert(idx, (unsh, key.clone(), seq, msg.clone()));
                        return unsh;
                    }
                }
                false
            };
            for (key, (seq, msg)) in pub_map.iter() {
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
                matches.push((g.id, idx, origin_set.clone(), key, seq, msg));
            }
        }
        for (gid, idx, origin_set, key, seq, msg) in matches.drain(..) {
            let prefix = prefixes[idx].clone();
            if self.has_active_reclaim_probe(gid, &prefix, &probe_target, trigger) {
                continue;
            }
            self.dispatch_reclaim_probe(
                now,
                gid,
                prefix,
                origin_set,
                probe_target.clone(),
                full_target,
                trigger,
                key,
                seq,
                msg,
                out,
            );
        }
    }

    pub(super) fn probe_reclaim_target(
        &mut self,
        now: Instant,
        probe_target: Target,
        trigger: Option<SocketAddr>,
        out: &mut Vec<Output>,
    ) {
        let prefixes = self.reclaim_prefixes_for(now, &probe_target);
        self.probe_reclaim_prefixes(now, &prefixes, probe_target, None, trigger, out);
    }

    pub(super) fn check_reclaim_on_up(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        probe_target: &Target,
        drop_from_router: bool,
        out: &mut Vec<Output>,
    ) {
        let prefixes = self.reclaim_prefixes_for(now, probe_target);
        self.probe_reclaim_prefixes(
            now,
            &prefixes,
            probe_target.clone(),
            None,
            Some(addr),
            out,
        );
        if drop_from_router {
            for prefix in prefixes.iter() {
                if *prefix != self.default_ref.path {
                    self.router.remove_path(prefix);
                }
            }
        }
        if self.default_set.contains(&addr) && !self.expired_referrals.is_empty() {
            let mut expired: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            expired.extend(self.expired_referrals.iter().cloned());
            for (exp_path, exp_set) in expired.drain(..) {
                let mut gids = self.cluster_groups_sharing(&exp_set);
                for gid in gids.drain(..) {
                    self.launch_reclaim_probe(
                        now,
                        gid,
                        exp_path.clone(),
                        Target::Default,
                        Some(addr),
                        out,
                    );
                }
            }
        }
    }

    pub(super) fn probe_expired_referrals(
        &mut self,
        now: Instant,
        gc: &[(Path, Arc<Referral>)],
        out: &mut Vec<Output>,
    ) {
        for (exp_path, exp_ref) in gc {
            if *exp_path == self.default_ref.path {
                continue;
            }
            let exp_set = MemberSet::from_referral(exp_ref);
            if exp_set == self.default_set {
                continue;
            }
            let mut gids = self.cluster_groups_for_expired_prefix(exp_path, &exp_set);
            for gid in gids.drain(..) {
                self.launch_reclaim_probe(
                    now,
                    gid,
                    exp_path.clone(),
                    Target::Default,
                    None,
                    out,
                );
            }
        }
    }

    pub(super) fn check_expired_referrals_on_accept(
        &mut self,
        now: Instant,
        accepted_target: &Target,
        path: &Path,
        out: &mut Vec<Output>,
    ) {
        if self.expired_referrals.is_empty() {
            return;
        }
        let accepted_set = self.target_members(accepted_target);
        let mut matched: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        let default_path = self.default_ref.path.clone();
        let mut keep_expired: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        let mut expired = mem::replace(&mut self.expired_referrals, LPooled::take());
        for (exp_path, exp_set) in expired.drain(..) {
            let under_child = exp_path != default_path
                && Path::is_parent(&exp_path, path)
                && !self.router_prefers_other_prefix(now, path, &exp_path);
            if under_child && exp_set != accepted_set {
                matched.push((exp_path, exp_set));
            } else {
                keep_expired.push((exp_path, exp_set));
            }
        }
        self.expired_referrals = keep_expired;
        for (exp_path, exp_set) in matched.drain(..) {
            let still_referred = self.members.keys().any(|&addr| {
                self.member_reachable_for_path(now, addr, path)
                    && self.member_live_referral(now, addr, path).is_some_and(
                        |(p, set)| p == &*exp_path && set.shares_member(&exp_set),
                    )
            });
            let mut gids = self.cluster_groups_sharing(&exp_set);
            for exp_gid in gids.drain(..) {
                if still_referred {
                    let added: LPooled<Vec<SocketAddr>> =
                        accepted_set.iter().copied().collect();
                    self.add_reclaim_keepers(
                        now, exp_gid, &exp_path, None, &added, &exp_set, out,
                    );
                } else if *accepted_target == Target::Default
                    && self.default_set.0.len() <= 1
                {
                    let dest = self.replace_set_in_group_target(
                        exp_gid,
                        &exp_set,
                        accepted_target,
                    );
                    self.migrate_group_prefix(now, exp_gid, &exp_path, dest, true, out);
                } else {
                    self.launch_reclaim_probe(
                        now,
                        exp_gid,
                        exp_path.clone(),
                        Target::Default,
                        None,
                        out,
                    );
                }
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
        if old_ref.path != new_ref.path {
            self.remove_router_subtree(now, &Path::from("/"));
            self.router.remove_path(&old_ref.path);
        }
        self.router.set_default(new_ref);
        for (addr, new_auth) in auth_changed.drain(..) {
            self.replace_member_auth(now, addr, new_auth, out);
        }
        if old_set == new_set {
            return;
        }

        let default_pub = self.groups[&self.default_group].published.clone();
        let has_removed = old_set.iter().any(|m| !new_set.contains(m));

        // Normalize any Cluster(new_default) back into `default_group` so it follows
        // future config reloads.
        if let Some(old_gid) =
            self.target_to_group.remove(&Target::Cluster(new_set.clone()))
            && let Some(old_g) = self.groups.remove(&old_gid)
        {
            for &addr in new_set.iter() {
                self.detach_group_from_member(addr, &old_g.published);
            }
            let mut moved: LPooled<Vec<(PubKey, u64, ToWrite)>> = LPooled::take();
            for (k, (s, m)) in old_g.published.write().drain(..) {
                moved.push((k, s, m));
            }
            {
                let mut def_map = default_pub.write();
                for (k, s, m) in moved.drain(..) {
                    if let Some(meta) = self.desired.get_mut(&k)
                        && meta.group == old_gid
                    {
                        meta.group = self.default_group;
                        def_map.insert(k, (s, m));
                    }
                }
            }
            for &addr in new_set.iter() {
                if let Some(con) = self.members.get_mut(&addr)
                    && matches!(con.state, ConnState::Republishing { .. })
                {
                    con.repub_sent_keys.insert_member_published(&con.published);
                }
            }
        }

        // Snapshot default entries once for removed unpublishes, existing added members,
        // reprobe, and dirty error sync.
        let mut default_entries: LPooled<Vec<(PubKey, u64, ToWrite, u64)>> =
            LPooled::take();
        {
            let def_map = default_pub.read();
            for (key, (seq, msg)) in def_map.iter() {
                let hop_gen = self.desired.get(key).map(|m| m.hop_gen).unwrap_or(0);
                default_entries.push((key.clone(), *seq, msg.clone(), hop_gen));
            }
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
                        if let Some(con) = self.members.get(&addr) {
                            con.published.write().holding.swap_remove(key);
                        }
                    }
                    if empty {
                        self.migrating.remove(key);
                    }
                }
            }
        }

        let mut removed_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        for &m in old_set.iter() {
            if !new_set.contains(&m) {
                self.detach_group_from_member(m, &default_pub);
                if let Some(con) = self.members.get_mut(&m) {
                    for (key, seq, _, _) in default_entries.iter() {
                        con.refused.remove(key);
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
                    self.attach_group_to_member(m, &default_pub);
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

        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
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
                    probe: ProbeKind::None,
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
        for &m in old_set.iter() {
            if let Some(ps) = self.referred_by.get(&m) {
                for p in ps.iter() {
                    if !inherited.contains(p) {
                        inherited.push(p.clone());
                    }
                }
            }
            if !new_set.contains(&m) {
                self.referred_by.remove(&m);
                self.clear_all_member_referrals(now, m, out);
            }
        }
        self.reconcile_cluster_membership(now, &Path::from("/"), &new_set, out);
        if has_removed {
            let mut live_refs: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
            for (p, r) in self.router.live_entries(now) {
                if *p != self.default_ref.path {
                    let set = MemberSet::from_referral(r);
                    if !live_refs.iter().any(|(lp, ls)| lp == p && *ls == set) {
                        live_refs.push((p.clone(), set));
                    }
                }
            }
            for &m in new_set.iter() {
                if let Some(con) = self.members.get(&m)
                    && !matches!(con.unavailable, Some(Unavailable::Failed(_)))
                {
                    for (p, set) in con.referred.live_entries(now) {
                        if !live_refs.iter().any(|(lp, ls)| *lp == p && ls == set) {
                            live_refs.push((p, set.clone()));
                        }
                    }
                }
            }
            for (p, set) in live_refs.drain(..) {
                self.reconcile_cluster_membership(now, &p, &set, out);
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
            self.probe_reclaim_target(now, Target::Default, None, out);
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.reap_idle_members(now, out);
    }

    /// Apply a referral from `referrer` for a key currently in `meta.group` (where
    /// `referrer` is a member of `meta.group`): drop `referrer` and any failed sibling,
    /// keep live siblings that still keep `key`, add newly referred targets, and return
    /// `(hop_target, stranded)` where `hop_target` is `Some` only for newly added members
    /// that do not yet have `key`.
    pub(super) fn apply_member_referral(
        &mut self,
        now: Instant,
        referrer: SocketAddr,
        key: &PubKey,
        seq: u64,
        r: &Referral,
        excluded: &[SocketAddr],
        allow_hop: bool,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
    ) -> (Option<Target>, bool) {
        let cur_gid = self.desired[key].group;
        let cur_members = self.target_members(&self.groups[&cur_gid].target);
        let mut surviving: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in cur_members.iter() {
            if m == referrer {
                continue;
            }
            let failed = self
                .members
                .get(&m)
                .is_some_and(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
            if !failed {
                surviving.push(m);
            }
        }
        let filtered = if allow_hop {
            MemberSet::from_referral(r).without_addrs(excluded)
        } else {
            MemberSet(Arc::from([]))
        };
        let mut next_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        next_members.extend_from_slice(&surviving);
        let mut added_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &m in filtered.iter() {
            self.resolve_live_referral_targets(
                now,
                m,
                &key.path,
                excluded,
                &mut resolved,
            );
        }
        for &m in resolved.iter() {
            if m == referrer {
                continue;
            }
            if !next_members.contains(&m) {
                next_members.push(m);
            }
            if !cur_members.contains(&m) {
                added_members.push(m);
            }
        }

        self.next_hop_gen += 1;
        let hop_gen = self.next_hop_gen;
        self.desired.get_mut(key).unwrap().hop_gen = hop_gen;

        if next_members.is_empty() {
            self.move_desired_to_group(key, self.stranded_group, None, Some(referrer));
            self.release_migrating(key, seq, extra_unpubs);
            self.groups
                .get_mut(&self.stranded_group)
                .unwrap()
                .retry_at
                .get_or_insert(now + RETRY_DELAY);
            return (None, true);
        }

        let new_target = self.target_for_set(MemberSet::from_slice(&next_members));
        let new_gid = self.ensure_group(new_target.clone());
        self.move_desired_to_group(key, new_gid, None, Some(referrer));
        if !filtered.is_empty() {
            for &s in surviving.iter() {
                if !filtered.contains(&s) {
                    let entries =
                        self.pending_shrinks.entry(s).or_insert_with(LPooled::take);
                    if !entries.iter().any(|(p, set)| p == &r.path && set == &filtered) {
                        entries.push((r.path.clone(), filtered.clone()));
                    }
                }
            }
        }
        if added_members.is_empty() {
            if matches!(new_target, Target::Cluster(_))
                && self.target_all_failed(&new_target)
            {
                let g = self.groups.get_mut(&new_gid).unwrap();
                if g.retry_at.is_none() {
                    g.schedule_retry(now);
                }
            }
            (None, false)
        } else {
            let hop_target = self.target_for_set(MemberSet::from_slice(&added_members));
            (Some(hop_target), false)
        }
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
        let mut grouped_hops: LPooled<
            Vec<(Target, usize, LPooled<Vec<SocketAddr>>, LPooled<Vec<WaveItem>>)>,
        > = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();

        for (key, seq, r) in referred.drain(..) {
            if r.addrs.iter().any(|(a, _)| *a == addr) {
                continue;
            }
            let r = match seen_refs.iter().find(|prev| referral_same(prev, &r)) {
                Some(existing) => existing.clone(),
                None => {
                    let arc = Arc::new(r);
                    self.record_referral(now, addr, &arc, out);
                    seen_refs.push(arc.clone());
                    arc
                }
            };
            if self.remove_from_holding(addr, &key) {
                dirty.push(key.path.clone());
            }
            let pending_on_addr = self.waves.values().any(|w| {
                w.pending_members.contains(&addr)
                    && w.items.iter().any(|it| {
                        PubKey::is_publish(&it.msg) && it.key.as_ref() == Some(&key)
                    })
            });
            if !pending_on_addr
                && let Some(kf) = self.in_flight_keys.get_mut(&key)
                && let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
                && matches!(*state, WireState::Published { seq: s, .. } if s == seq)
            {
                *state = WireState::Unpublished;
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
            for w in self.waves.values() {
                if w.pending_members.contains(&addr)
                    && w.items.iter().any(|it| it.key.as_ref() == Some(&key))
                {
                    key_hops = key_hops.max(w.hops + 1);
                    for &ex in w.excluded.iter() {
                        if !key_excluded.contains(&ex) {
                            key_excluded.push(ex);
                        }
                    }
                }
            }
            key_excluded.sort_unstable();
            let allow_hop = key_hops <= MAX_REFERRALS;
            let (hop_target, _) = self.apply_member_referral(
                now,
                addr,
                &key,
                seq,
                &r,
                &key_excluded,
                allow_hop,
                &mut extra_unpubs,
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
                    probe: ProbeKind::None,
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
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.reap_idle_members(now, out);
    }

    pub(super) fn handle_reclaim_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave: &mut Wave,
        replies: &mut GPooled<Vec<FromWrite>>,
        out: &mut Vec<Output>,
    ) {
        wave.reclaim.as_mut().unwrap().any_reply = true;
        let Some(reply) = replies.drain(..).next() else { return };
        let sample_key = wave.items.first().and_then(|it| it.key.clone());
        let wave_op = wave.wire_op;
        let from_group = wave.reclaim.as_ref().unwrap().from_group;
        let from_set =
            self.groups.get(&from_group).map(|g| self.target_members(&g.target));
        let in_from = from_set.as_ref().is_some_and(|fs| fs.contains(&member_addr));
        match reply {
            FromWrite::Referral(raw) => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                }
                if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                    return;
                }
                let r = Arc::new(Referral::from(raw));
                self.record_referral_with_reconcile(
                    now,
                    member_addr,
                    &r,
                    true,
                    Some(from_group),
                    out,
                );
                let ref_set = MemberSet::from_referral(&r);
                let rc = wave.reclaim.as_mut().unwrap();
                let owned = ref_set.shares_member(&rc.origin_set)
                    && (r.path == rc.prefix
                        || (Path::is_parent(&rc.prefix, &r.path)
                            && ref_set.iter().all(|m| rc.origin_set.contains(m))));
                if owned {
                    rc.still_owned = true;
                } else if !rc.referred_to.iter().any(|prev| **prev == *r) {
                    rc.referred_to.push(r);
                }
            }
            FromWrite::Published => {
                if let Some(key) = &sample_key {
                    self.clear_member_referred(member_addr, &key.path);
                    if let Some(seq) = wave.items.first().map(|it| it.seq) {
                        self.settle_pending_publish_for_key(key, seq, out);
                    }
                }
                let rc = wave.reclaim.as_mut().unwrap();
                rc.served = true;
                if in_from {
                    if !rc.kept_in_from.contains(&member_addr) {
                        rc.kept_in_from.push(member_addr);
                    }
                } else {
                    if !rc.served_by.contains(&member_addr) {
                        rc.served_by.push(member_addr);
                    }
                    rc.accepted_by.push(member_addr);
                }
            }
            FromWrite::Denied => {
                if let Some(key) = &sample_key {
                    self.mark_wire_rejected(key, member_addr, wave_op);
                    self.clear_member_referred(member_addr, &key.path);
                }
                let rc = wave.reclaim.as_mut().unwrap();
                rc.served = true;
                if in_from {
                    if !rc.kept_in_from.contains(&member_addr) {
                        rc.kept_in_from.push(member_addr);
                    }
                } else if !rc.served_by.contains(&member_addr) {
                    rc.served_by.push(member_addr);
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
        mut wave: Wave,
        out: &mut Vec<Output>,
    ) {
        let Some(mut rc) = wave.reclaim.take() else {
            self.finish_wave_items(now, wave.wire_op, &wave.items, out);
            return;
        };
        let Some(item) = wave.items.drain(..).next() else {
            self.drain_pending_reclaim_probes(now, out);
            return;
        };
        let sample_key = item.key;
        let finish_key = sample_key.clone();
        let still_exists = self
            .groups
            .get(&rc.from_group)
            .is_some_and(|g| !g.published.read().is_empty());

        let unpublish_stray = |this: &mut Self,
                               accepted: &mut LPooled<Vec<SocketAddr>>,
                               out: &mut Vec<Output>| {
            if let Some(key) = &sample_key {
                let mut unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
                for addr in accepted.drain(..) {
                    let holds = this
                        .desired
                        .get(key)
                        .is_some_and(|m| this.group_contains(m.group, addr))
                        || this.migrating.get(key).is_some_and(|h| h.contains(&addr));
                    if !holds {
                        unpubs.push((addr, key.clone(), item.seq));
                    }
                }
                this.unpublish_batch(now, &mut unpubs, out);
            }
        };

        let origin_referred_outside = |this: &Self, skip: Option<&MemberSet>| {
            sample_key.as_ref().is_some_and(|key| {
                this.members.keys().any(|&addr| {
                    !rc.origin_set.contains(&addr)
                        && !skip.is_some_and(|s| s.contains(&addr))
                        && this.member_reachable_for_path(now, addr, &key.path)
                        && this.member_live_referral(now, addr, &key.path).is_some_and(
                            |(p, set)| {
                                set.shares_member(&rc.origin_set)
                                    && !this.any_live_referral_prefers_other_prefix(
                                        now, &key.path, p,
                                    )
                            },
                        )
                })
            })
        };
        let origin_still_referred = origin_referred_outside(self, None);
        let keep_from = rc.keep_from || rc.still_owned || origin_still_referred;
        let effective_from = if still_exists {
            Some(rc.from_group)
        } else {
            sample_key.as_ref().and_then(|key| {
                let gid = self.desired.get(key)?.group;
                let g = self.groups.get(&gid)?;
                match &g.target {
                    Target::Cluster(set)
                        if set.shares_member(&rc.origin_set)
                            && !g.published.read().is_empty() =>
                    {
                        Some(gid)
                    }
                    _ => None,
                }
            })
        };
        let mut all_served: LPooled<Vec<SocketAddr>> = LPooled::take();
        all_served.extend(rc.served_by.iter().copied());
        for &m in rc.kept_in_from.iter() {
            if !all_served.contains(&m) {
                all_served.push(m);
            }
        }
        let collect_other_prefix_groups = |this: &Self, skip_gid: Option<GroupId>| {
            let mut other_gids: LPooled<Vec<GroupId>> = LPooled::take();
            if &*rc.prefix != "/" {
                for g in this.ordered_groups() {
                    if Some(g.id) == skip_gid {
                        continue;
                    }
                    let Target::Cluster(set) = &g.target else { continue };
                    if !all_served.is_empty()
                        && all_served.iter().all(|m| set.contains(m))
                    {
                        continue;
                    }
                    if g.published
                        .read()
                        .keys()
                        .any(|k| Path::is_parent(&rc.prefix, &k.path))
                    {
                        other_gids.push(g.id);
                    }
                }
            }
            other_gids
        };
        let Some(mut cur_from_group) = effective_from else {
            if rc.served {
                self.invalidate_reclaimed_router_prefix(now, &rc.prefix, &rc.origin_set);
                let mut other_gids = collect_other_prefix_groups(self, None);
                if !keep_from && rc.referred_to.is_empty() {
                    for gid in other_gids.drain(..) {
                        self.reclaim_group_prefix(
                            now,
                            gid,
                            &rc.prefix,
                            &wave.target,
                            &rc.extra_keepers,
                            &wave.excluded,
                            out,
                        );
                    }
                } else if !all_served.is_empty() {
                    for gid in other_gids.drain(..) {
                        self.add_reclaim_keepers(
                            now,
                            gid,
                            &rc.prefix,
                            None,
                            &all_served,
                            &rc.origin_set,
                            out,
                        );
                    }
                }
            }
            unpublish_stray(self, &mut rc.accepted_by, out);
            self.finish_wave_keys(now, wave.wire_op, finish_key.as_ref(), out);
            self.drain_pending_reclaim_probes(now, out);
            self.reap_idle_members(now, out);
            return;
        };
        let mut extra_keepers = rc.extra_keepers;
        if rc.served {
            let mut other_gids = collect_other_prefix_groups(self, Some(cur_from_group));
            if !keep_from && rc.referred_to.is_empty() {
                self.reclaim_group_prefix(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    &wave.target,
                    &extra_keepers,
                    &wave.excluded,
                    out,
                );
                for gid in other_gids.drain(..) {
                    self.reclaim_group_prefix(
                        now,
                        gid,
                        &rc.prefix,
                        &wave.target,
                        &extra_keepers,
                        &wave.excluded,
                        out,
                    );
                }
                unpublish_stray(self, &mut rc.accepted_by, out);
                self.finish_wave_keys(now, wave.wire_op, finish_key.as_ref(), out);
                self.drain_pending_reclaim_probes(now, out);
                self.reap_idle_members(now, out);
                return;
            }
            if !rc.served_by.is_empty() {
                cur_from_group = self.add_reclaim_keepers(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    None,
                    &rc.served_by,
                    &rc.origin_set,
                    out,
                );
                for &m in rc.served_by.iter() {
                    if !extra_keepers.contains(&m) {
                        extra_keepers.push(m);
                    }
                }
            }
            if !all_served.is_empty() {
                for gid in other_gids.drain(..) {
                    self.add_reclaim_keepers(
                        now,
                        gid,
                        &rc.prefix,
                        None,
                        &all_served,
                        &rc.origin_set,
                        out,
                    );
                }
            }
            for &m in rc.kept_in_from.iter() {
                if !extra_keepers.contains(&m) {
                    extra_keepers.push(m);
                }
            }
            self.invalidate_reclaimed_router_prefix(now, &rc.prefix, &rc.origin_set);
        }
        if !rc.referred_to.is_empty() && wave.hops + 1 <= MAX_REFERRALS {
            let mut next_excluded = wave.excluded;
            for &m in self.target_members(&wave.target).iter() {
                if !next_excluded.contains(&m) {
                    next_excluded.push(m);
                }
            }
            let from_set =
                self.groups.get(&cur_from_group).map(|g| self.target_members(&g.target));
            let mut valid_refs: LPooled<Vec<(Arc<Referral>, MemberSet)>> =
                LPooled::take();
            for next_ref in rc.referred_to.drain(..) {
                let filtered =
                    MemberSet::from_referral(&next_ref).without_addrs(&next_excluded);
                if filtered.is_empty()
                    || (Path::is_parent(&rc.prefix, &next_ref.path)
                        && from_set.as_ref().is_some_and(|fs| {
                            filtered.iter().all(|m| fs.contains(m))
                                && !fs.iter().any(|m| {
                                    !filtered.contains(m)
                                        && !extra_keepers.contains(m)
                                        && !self.default_set.contains(m)
                                        && self.members.get(m).is_none_or(|c| {
                                            matches!(
                                                c.unavailable,
                                                Some(Unavailable::Failed(_))
                                            )
                                        })
                                        && sample_key.as_ref().is_some_and(|sk| {
                                            !self.member_referred_for_path(
                                                now, *m, &sk.path,
                                            )
                                        })
                                })
                        }))
                {
                    continue;
                }
                let next_target = self.target_for_set(filtered.clone());
                if self.target_to_group.get(&next_target) == Some(&cur_from_group) {
                    continue;
                }
                valid_refs.push((next_ref, filtered));
            }
            let multi_branch = valid_refs.len() > 1;
            let branch_keep = keep_from || multi_branch;
            for (next_ref, filtered) in valid_refs.drain(..) {
                let next_target = self.target_for_set(filtered.clone());
                if &*next_ref.path == "/" {
                    // Parent referrals always carry path "/" regardless of the parent's
                    // actual mount, so a single sample can miss keys that the new parent
                    // keeps while referring sibling prefixes further up.
                    let advances = self.groups.get(&cur_from_group).is_some_and(|g| {
                        let cur_set = self.target_members(&g.target);
                        let mut resolved: LPooled<Vec<SocketAddr>> = LPooled::take();
                        g.published.read().keys().any(|k| {
                            if !Path::is_parent(&rc.prefix, &k.path) {
                                return false;
                            }
                            filtered.iter().any(|&m| {
                                resolved.clear();
                                self.resolve_live_referral_targets(
                                    now,
                                    m,
                                    &k.path,
                                    &next_excluded,
                                    &mut resolved,
                                );
                                resolved.iter().any(|t| !cur_set.contains(t))
                            })
                        })
                    });
                    if !advances {
                        continue;
                    }
                    if branch_keep || !extra_keepers.is_empty() {
                        let added: LPooled<Vec<SocketAddr>> =
                            filtered.iter().copied().collect();
                        cur_from_group = self.add_reclaim_keepers(
                            now,
                            cur_from_group,
                            &rc.prefix,
                            None,
                            &added,
                            &rc.origin_set,
                            out,
                        );
                    } else {
                        self.migrate_group_prefix(
                            now,
                            cur_from_group,
                            &rc.prefix,
                            next_target,
                            false,
                            out,
                        );
                    }
                    continue;
                }
                let mut hop_excluded: LPooled<Vec<SocketAddr>> = LPooled::take();
                hop_excluded.extend_from_slice(&next_excluded);
                let mut hop_extra: LPooled<Vec<SocketAddr>> = LPooled::take();
                hop_extra.extend_from_slice(&extra_keepers);
                let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
                items.push(WaveItem {
                    req: None,
                    seq: item.seq,
                    msg: item.msg.clone(),
                    key: sample_key.clone(),
                    hop_gen: item.hop_gen,
                    settled_for_caller: true,
                    probe: ProbeKind::Reclaim {
                        from_group: cur_from_group,
                        prefix: rc.prefix.clone(),
                    },
                });
                let hop_keep = rc.keep_from
                    || rc.still_owned
                    || multi_branch
                    || origin_referred_outside(self, Some(&filtered));
                let next_rc = ReclaimState {
                    from_group: cur_from_group,
                    prefix: rc.prefix.clone(),
                    origin_set: rc.origin_set.clone(),
                    any_reply: false,
                    still_owned: false,
                    keep_from: hop_keep,
                    served: false,
                    served_by: LPooled::take(),
                    accepted_by: LPooled::take(),
                    kept_in_from: LPooled::take(),
                    extra_keepers: hop_extra,
                    referred_to: LPooled::take(),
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
            }
        } else if !rc.any_reply && wave.hops > 0 {
            if keep_from {
                let target_members = self.target_members(&wave.target);
                let added: LPooled<Vec<SocketAddr>> =
                    target_members.iter().copied().collect();
                let _ = self.add_reclaim_keepers(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    None,
                    &added,
                    &rc.origin_set,
                    out,
                );
            } else {
                let mut indep: LPooled<Vec<SocketAddr>> = LPooled::take();
                if let Some(key) = &sample_key
                    && let Some(g) = self.groups.get(&cur_from_group)
                {
                    let from_set = self.target_members(&g.target);
                    let target_set = self.target_members(&wave.target);
                    self.collect_independent_reclaim_keepers(
                        now,
                        &from_set,
                        &target_set,
                        &extra_keepers,
                        &key.path,
                        &mut indep,
                    );
                }
                let to_target = if extra_keepers.is_empty() && indep.is_empty() {
                    wave.target.clone()
                } else {
                    let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                    members.extend(self.target_members(&wave.target).iter().copied());
                    members.extend_from_slice(&extra_keepers);
                    members.extend_from_slice(&indep);
                    self.target_for_set(MemberSet::from_slice(&members))
                };
                self.invalidate_reclaimed_router_prefix(now, &rc.prefix, &rc.origin_set);
                self.migrate_group_prefix(
                    now,
                    cur_from_group,
                    &rc.prefix,
                    to_target,
                    false,
                    out,
                );
            }
        }
        if !rc.served
            && rc.any_reply
            && let Some(sample) = &sample_key
        {
            let probe_members = self.target_members(&wave.target);
            let mut reprobe_prefix = rc.prefix.clone();
            if wave.hops > 0
                && let Some(&first) = probe_members.0.first()
                && let Some(first_mount) =
                    self.members.get(&first).and_then(|c| c.mount.as_ref())
                && Path::is_parent(&rc.prefix, first_mount)
                && probe_members.iter().all(|m| {
                    self.members.get(m).and_then(|c| c.mount.as_ref())
                        == Some(first_mount)
                })
            {
                reprobe_prefix = first_mount.clone();
            }
            if !self.has_active_reclaim_probe(
                cur_from_group,
                &reprobe_prefix,
                &wave.target,
                None,
            ) && probe_members
                .iter()
                .any(|&m| self.member_live_referral(now, m, &sample.path).is_some())
            {
                let next_sample = self.groups.get(&cur_from_group).and_then(|g| {
                    let from_set = self.target_members(&g.target);
                    g.published.read().iter().find_map(|(k, (seq, msg))| {
                        if self.referral_prefix_matches_path(&reprobe_prefix, &k.path)
                            && probe_members.iter().any(|&m| {
                                self.member_live_referral(now, m, &sample.path).is_some()
                                    && self
                                        .member_live_referral(now, m, &k.path)
                                        .is_none()
                            })
                            && self.probe_reaches_path(
                                now,
                                &from_set,
                                &probe_members,
                                &k.path,
                            )
                        {
                            Some((k.clone(), *seq, msg.clone()))
                        } else {
                            None
                        }
                    })
                });
                if let Some((next_key, next_seq, next_msg)) = next_sample {
                    self.dispatch_reclaim_probe(
                        now,
                        cur_from_group,
                        reprobe_prefix,
                        rc.origin_set.clone(),
                        wave.target.clone(),
                        None,
                        None,
                        next_key,
                        next_seq,
                        next_msg,
                        out,
                    );
                }
            }
        }
        unpublish_stray(self, &mut rc.accepted_by, out);
        self.finish_wave_keys(now, wave.wire_op, finish_key.as_ref(), out);
        self.drain_pending_reclaim_probes(now, out);
        self.reap_idle_members(now, out);
    }

    pub(super) fn member_wanted_for_cluster(
        &self,
        now: Instant,
        path: &Path,
        cur_set: &MemberSet,
        member_addr: SocketAddr,
    ) -> bool {
        if self.default_set.contains(&member_addr)
            && self.default_set.shares_member(cur_set)
        {
            return true;
        }
        if self.router.live_entries(now).any(|(p, r)| {
            Path::is_parent(p, path)
                && !self.router_prefers_other_prefix(now, path, p)
                && {
                    let set = MemberSet::from_referral(r);
                    set.contains(&member_addr) && set.shares_member(cur_set)
                }
        }) {
            return true;
        }
        self.members.keys().any(|&addr| {
            self.member_reachable_for_path(now, addr, path)
                && self.member_live_referral(now, addr, path).is_some_and(|(p, set)| {
                    !self.any_live_referral_prefers_other_prefix(now, path, p)
                        && set.contains(&member_addr)
                        && set.shares_member(cur_set)
                })
        })
    }

    pub(super) fn apply_grow_accept(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        old_set: &MemberSet,
        key: &PubKey,
        same_gen: bool,
        dirty_paths: &mut LPooled<Vec<Path>>,
    ) {
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let should_add = match &cur_target {
            Target::Cluster(cur_set) if !cur_set.contains(&member_addr) => {
                same_gen
                    || (cur_set.shares_member(old_set)
                        && self.member_wanted_for_cluster(
                            now,
                            &key.path,
                            cur_set,
                            member_addr,
                        ))
            }
            _ => false,
        };
        let already_targeted = self.target_members(&cur_target).contains(&member_addr);
        if should_add || already_targeted {
            if should_add && let Target::Cluster(cur_set) = cur_target {
                let mut members: LPooled<Vec<SocketAddr>> = LPooled::take();
                members.extend(cur_set.iter().copied());
                members.push(member_addr);
                let next_target = self.target_for_set(MemberSet::from_slice(&members));
                let next_gid = self.ensure_group(next_target);
                self.move_desired_to_group(key, next_gid, None, None);
            }
            dirty_paths.push(key.path.clone());
        }
    }

    pub(super) fn apply_shrink_accept(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        key: &PubKey,
        old_set: &MemberSet,
        remove: &MemberSet,
        same_gen: bool,
    ) {
        let cur_gid = self.desired[key].group;
        let Target::Cluster(cur_set) = &self.groups[&cur_gid].target else { return };
        if !same_gen
            && !(cur_set.contains(&member_addr) && cur_set.shares_member(old_set))
        {
            return;
        }
        let mut next_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut dropped_any = false;
        for &m in cur_set.iter() {
            let is_failed = self
                .members
                .get(&m)
                .is_none_or(|c| matches!(c.unavailable, Some(Unavailable::Failed(_))));
            if remove.contains(&m)
                && is_failed
                && !self.member_referred_for_path(now, m, &key.path)
            {
                dropped_any = true;
            } else {
                next_members.push(m);
            }
        }
        if dropped_any && !next_members.is_empty() {
            let shrunk_target = self.target_for_set(MemberSet::from_slice(&next_members));
            let shrunk_gid = self.ensure_group(shrunk_target);
            self.move_desired_to_group(key, shrunk_gid, None, None);
        }
    }
}
