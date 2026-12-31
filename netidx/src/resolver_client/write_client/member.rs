use super::*;

impl Core {
    pub(super) fn open_member(&mut self, addr: SocketAddr, out: &mut Vec<Output>) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        if !matches!(con.state, ConnState::Idle) {
            return;
        }
        let id = ConId::new();
        con.state = ConnState::Opening(id);
        con.disconnect_at = None;
        let auth = con.auth.clone();
        self.con_to_member.insert(id, addr);
        out.push(Output::Open { con: id, addr, auth });
    }

    pub(super) fn close_socket(
        &mut self,
        addr: SocketAddr,
        con_id: ConId,
        out: &mut Vec<Output>,
    ) {
        self.con_to_member.remove(&con_id);
        if let Some(con) = self.members.get_mut(&addr)
            && con.state.active_con() == Some(con_id)
        {
            con.state = ConnState::Idle;
            con.disconnect_at = None;
        }
        out.push(Output::Close { con: con_id });
    }

    pub(super) fn schedule_member_retry(&mut self, now: Instant, addr: SocketAddr) {
        let keep_retrying = !self.member_published_is_empty(addr)
            || self.member_needed_by_walk(now, addr);
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.retry_attempts < 2 {
            con.retry_attempts += 1;
            let wait = self.retry_jitter.next_secs();
            con.retry_at = Some(now + Duration::from_secs(wait).min(MAX_RETRY_BACKOFF));
        } else if con.pending_clear || !con.pending_unpublish.is_empty() {
            con.retry_at = Some(now + RETRY_DELAY);
        } else if keep_retrying {
            con.retry_at = Some(now + MAX_RETRY_BACKOFF);
        } else {
            con.retry_attempts = 0;
            con.retry_at = None;
        }
    }

    pub(super) fn record_failed_removals(con: &mut MemberCon, batch: &[(u64, ToWrite)]) {
        if !con.has_possible_publish() {
            return;
        }
        for (_, tx) in batch.iter() {
            match tx {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _)
                | ToWrite::Heartbeat => (),
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    if !con.pending_clear {
                        let key = PubKey::from_write(tx).unwrap();
                        if con.may_have_key(&key) {
                            con.pending_unpublish.insert(key, tx.clone());
                        }
                    }
                }
                ToWrite::Clear => {
                    con.pending_clear = true;
                    con.pending_unpublish.clear();
                }
            }
        }
    }

    pub(super) fn send_member_heartbeat(
        &mut self,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let state = match self.members.get(&addr) {
            Some(con) => con.state,
            None => return,
        };
        match state {
            ConnState::Ready(con_id) => {
                let op = WaveId::new();
                let mut batch = TOWRITEPOOL.take();
                batch.push((0, ToWrite::Heartbeat));
                let batch = Arc::new(batch);
                let con = self.members.get_mut(&addr).unwrap();
                con.in_flight_op = Some(InFlightOp::Heartbeat { op });
                out.push(Output::Send { con: con_id, op, batch });
            }
            ConnState::Idle => {
                self.open_member(addr, out);
            }
            ConnState::Opening(_) | ConnState::Republishing { .. } => (),
        }
    }

    pub(super) fn drive_member(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let pub_empty = self.member_published_is_empty(addr);
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.in_flight_op.is_some()
            || matches!(con.state, ConnState::Opening(_) | ConnState::Republishing { .. })
        {
            return;
        }
        if con.lagged {
            con.lagged = false;
            con.degraded = true;
            if con.unavailable.is_none() {
                con.reconnecting = true;
            }
            con.mark_pending_clear(now, pub_empty);
            let active_con = con.state.active_con();
            let mut dropped: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
            while let Some(q) = con.queued.pop_front() {
                dropped.push((q.op, q.is_wave));
            }
            if let Some(con_id) = active_con {
                self.close_socket(addr, con_id, out);
            }
            for (op, is_wave) in dropped.drain(..) {
                self.handle_batch_reply(now, addr, op, is_wave, Err(()), out);
            }
            if let Some(con) = self.members.get(&addr)
                && matches!(con.state, ConnState::Idle)
                && (!con.queued.is_empty() || con.degraded)
            {
                self.open_member(addr, out);
            }
            return;
        }
        if con.queued.is_empty() {
            return;
        }
        let is_ready = matches!(con.state, ConnState::Ready(_));
        if is_ready {
            self.rescue_queued_cut_off_unpubs(now, addr, out);
        }
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.in_flight_op.is_some() || con.queued.is_empty() {
            return;
        }
        match con.state {
            ConnState::Ready(con_id) => {
                let next = con.queued.pop_front().unwrap();
                let op = next.op;
                let batch = next.batch.clone();
                for (_, msg) in batch.iter() {
                    if PubKey::is_publish(msg)
                        && let Some(k) = PubKey::from_write(msg)
                    {
                        con.sent_keys.insert(k);
                    }
                }
                con.active = true;
                con.in_flight_op = Some(InFlightOp::Batch(next));
                out.push(Output::Send { con: con_id, op, batch });
            }
            ConnState::Idle => {
                self.open_member(addr, out);
            }
            ConnState::Opening(_) | ConnState::Republishing { .. } => (),
        }
    }

    pub(super) fn spawn_member_con(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        auth: Auth,
        groups: Vec<GroupId>,
        holding: PublishedMap,
        connect_now: bool,
        out: &mut Vec<Output>,
    ) {
        let has_published = !holding.is_empty()
            || groups
                .iter()
                .any(|gid| self.groups.get(gid).is_some_and(|g| !g.published.is_empty()));
        let should_open = connect_now && has_published;
        self.members.insert(
            addr,
            MemberCon {
                auth,
                mount: None,
                groups,
                holding,
                state: ConnState::Idle,
                pending_clear: true,
                pending_unpublish: BTreeMap::new(),
                degraded: true,
                active: false,
                hb_interval: HB,
                linger_interval: LINGER,
                heartbeat_at: now + HB,
                disconnect_at: None,
                retry_attempts: 0,
                retry_at: None,
                lagged: false,
                queued: VecDeque::new(),
                in_flight_op: None,
                unavailable: Some(Unavailable::Pending),
                reconnecting: false,
                refused: RefusedMap::default(),
                refused_retry: RefusedRetry::FIRST,
                referred: MemberReferrals::default(),
                in_flight: 0,
                sent_keys: SentKeys::Empty,
                repub_sent_keys: SentKeys::Empty,
                repub_unpub_keys: Vec::new(),
                pending_cleanup: PendingCleanup::None,
            },
        );
        // a member added to a cluster that is already publishing has to be
        // brought up to date now; the next heartbeat is half a ttl away
        if should_open {
            self.open_member(addr, out);
        }
    }

    pub(super) fn ensure_member(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        connect_now: bool,
        out: &mut Vec<Output>,
    ) -> &mut MemberCon {
        if !self.members.contains_key(&addr) {
            let auth = self.known_auth.get(&addr).cloned().unwrap_or(Auth::Anonymous);
            let mut groups = Vec::new();
            for g in self.ordered_groups() {
                let in_group = match &g.target {
                    Target::Default => self.default_set.contains(&addr),
                    Target::Cluster(set) => set.contains(&addr),
                    Target::Stranded => false,
                };
                if in_group {
                    groups.push(g.id);
                }
            }
            self.spawn_member_con(
                now,
                addr,
                auth,
                groups,
                PublishedMap::default(),
                connect_now,
                out,
            );
        }
        self.members.get_mut(&addr).unwrap()
    }

    pub(super) fn replace_member_auth(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        new_auth: Auth,
        out: &mut Vec<Output>,
    ) {
        let Some(mut old) = self.members.remove(&addr) else { return };
        if let Some(con_id) = old.state.active_con() {
            self.con_to_member.remove(&con_id);
            out.push(Output::Close { con: con_id });
        }
        let mut abandoned: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
        if let Some(InFlightOp::Batch(q)) = old.in_flight_op.take() {
            abandoned.push((q.op, q.is_wave));
        }
        while let Some(q) = old.queued.pop_front() {
            abandoned.push((q.op, q.is_wave));
        }
        old.sent_keys.merge(old.repub_sent_keys);
        let old_sent_keys = old.sent_keys;
        let old_cleanup = old.pending_cleanup;
        self.spawn_member_con(now, addr, new_auth, old.groups, old.holding, true, out);
        if let Some(con) = self.members.get_mut(&addr) {
            con.sent_keys = old_sent_keys;
            con.pending_cleanup = old_cleanup;
        }
        for (op, is_wave) in abandoned.drain(..) {
            self.handle_batch_reply(now, addr, op, is_wave, Err(()), out);
        }
    }

    pub(super) fn send_events(
        &mut self,
        batch: GPooled<Vec<WriteEvent>>,
        out: &mut Vec<Output>,
    ) {
        if !batch.is_empty() {
            out.push(Output::Report(batch));
        }
    }

    pub(super) fn emit_event(
        &mut self,
        batch: &mut GPooled<Vec<WriteEvent>>,
        ev: WriteEvent,
        out: &mut Vec<Output>,
    ) {
        if batch.len() >= EVENT_CHUNK {
            let full = mem::replace(batch, WRITE_EVENTS.take());
            self.send_events(full, out);
        }
        batch.push(ev);
    }

    pub(super) fn condition_for_key(&self, key: &PubKey) -> Option<PublishErrors> {
        let meta = self.desired.get(key)?;
        let target = &self.groups.get(&meta.group)?.target;
        let mut errors = PublishErrors::default();
        if *target == Target::Stranded {
            errors.insert(PublishError::ResolverError);
            let held_live = self.migrating.get(key).is_some_and(|holders| {
                holders.iter().any(|m| {
                    self.members.get(m).is_some_and(|con| {
                        con.unavailable.is_none() && !con.refused.contains_key(key)
                    })
                })
            });
            if !held_live {
                errors.insert(PublishError::NotPublished);
            }
            return Some(errors);
        }
        let target_members = self.target_members(target);
        if target_members.is_empty() {
            errors.insert(PublishError::NotPublished);
            return Some(errors);
        }
        let mut accepted = false;
        for m in target_members.iter() {
            match self.members.get(m) {
                None => (),
                Some(con) => {
                    if let Some(Unavailable::Failed(e)) = con.unavailable {
                        errors.insert(e);
                    }
                    let refused = con.refused.get(key).copied();
                    if let Some(e) = refused {
                        errors.insert(e);
                    }
                    if con.unavailable.is_none() && refused.is_none() {
                        accepted = true;
                    }
                }
            }
        }
        if !accepted && let Some(holders) = self.migrating.get(key) {
            for m in holders.iter() {
                if let Some(con) = self.members.get(m)
                    && con.unavailable.is_none()
                    && !con.refused.contains_key(key)
                {
                    accepted = true;
                    break;
                }
            }
        }
        if !accepted {
            errors.insert(PublishError::NotPublished);
        }
        Some(errors)
    }

    pub(super) fn condition_for_path(&self, path: &Path) -> PublishErrors {
        let mut errors = PublishErrors::default();
        for kind in [PubKind::Val, PubKind::Default] {
            let key = PubKey { path: path.clone(), kind };
            if let Some(e) = self.condition_for_key(&key) {
                errors.insert(e.0);
            }
        }
        errors
    }

    pub(super) fn sync_path_error(
        &mut self,
        path: &Path,
        batch: &mut GPooled<Vec<WriteEvent>>,
        out: &mut Vec<Output>,
    ) {
        let now = self.condition_for_path(path);
        let prev = self.last_reported.get(path).copied().unwrap_or_default();
        if now == PublishError::NotPublished.into()
            && !prev.contains(PublishError::NotPublished)
        {
            return;
        }
        if now != prev {
            if now.is_empty() {
                self.last_reported.remove(path);
            } else {
                self.last_reported.insert(path.clone(), now);
            }
            self.emit_event(batch, WriteEvent { path: path.clone(), errors: now }, out);
        }
    }

    pub(super) fn sync_paths_errors(
        &mut self,
        paths: impl IntoIterator<Item = Path>,
        out: &mut Vec<Output>,
    ) {
        let mut batch = WRITE_EVENTS.take();
        let mut seen: LPooled<AHashSet<Path>> = LPooled::take();
        for path in paths {
            if seen.insert(path.clone()) {
                self.sync_path_error(&path, &mut batch, out);
            }
        }
        self.send_events(batch, out);
    }

    pub(super) fn sync_member_paths(&mut self, addr: SocketAddr, out: &mut Vec<Output>) {
        let mut paths: LPooled<Vec<Path>> = LPooled::take();
        if let Some(con) = self.members.get(&addr) {
            for key in con.holding.keys() {
                paths.push(key.path.clone());
            }
        }
        for g in self.ordered_groups() {
            let in_target = match &g.target {
                Target::Default => self.default_set.contains(&addr),
                Target::Cluster(set) => set.contains(&addr),
                Target::Stranded => false,
            };
            if in_target {
                for key in g.published.keys() {
                    paths.push(key.path.clone());
                }
            }
        }
        if !paths.is_empty() {
            self.sync_paths_errors(paths.drain(..), out);
        }
    }

    pub(super) fn target_all_failed(&self, target: &Target) -> bool {
        let members = self.target_members(target);
        !members.is_empty()
            && members.iter().all(|m| {
                self.members.get(m).is_some_and(|c| {
                    matches!(c.unavailable, Some(Unavailable::Failed(_)))
                })
            })
    }

    pub(super) fn target_all_refused_or_failed(
        &self,
        target: &Target,
        key: &PubKey,
    ) -> bool {
        let members = self.target_members(target);
        let live_refused = |c: &MemberCon| {
            c.unavailable.is_none()
                && !c.degraded
                && !c.reconnecting
                && c.refused.contains_key(key)
        };
        !members.is_empty()
            && members.iter().any(|m| self.members.get(m).is_some_and(live_refused))
            && members.iter().all(|m| {
                self.members.get(m).is_some_and(|c| {
                    live_refused(c)
                        || matches!(c.unavailable, Some(Unavailable::Failed(_)))
                })
            })
    }

    pub(super) fn next_wakeup(&self) -> Option<Instant> {
        let retry = self.groups.values().filter_map(|g| g.retry_at).min();
        let router_expiry = self.router.next_expiry();
        let member_expiry =
            self.members.values().filter_map(|c| c.referred.next_expiry()).min();
        let member_timer = self.members.values().filter_map(|c| c.next_timer()).min();
        let cleanup_expiry = self
            .members
            .values()
            .filter_map(|c| c.pending_cleanup_since().map(|s| s + c.ttl()))
            .min();
        [retry, router_expiry, member_expiry, member_timer, cleanup_expiry]
            .into_iter()
            .flatten()
            .min()
    }

    pub(super) fn schedule_down_retries_for(&mut self, now: Instant, addr: SocketAddr) {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && set.contains(&addr)
                && g.retry_at.is_none()
                && !g.published.is_empty()
                && self.target_all_failed(&g.target)
            {
                gids.push(g.id);
            }
        }
        for gid in gids.drain(..) {
            if let Some(g) = self.groups.get_mut(&gid) {
                g.schedule_retry(now);
            }
        }
    }

    pub(super) fn on_member_up(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let mut gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            let in_group = match &g.target {
                Target::Default => self.default_set.contains(&addr),
                Target::Cluster(set) => set.contains(&addr),
                Target::Stranded => false,
            };
            if in_group {
                gids.push(g.id);
            }
        }
        for &gid in gids.iter() {
            if let Some(g) = self.groups.get_mut(&gid) {
                g.clear_retry();
            }
        }
        if !self.send_reqs.is_empty() {
            let mut settled: LPooled<Vec<(ReqId, PubKey, u64)>> = LPooled::take();
            for (&req_id, req) in self.send_reqs.iter() {
                for (key, failed) in req.failed_pubs.iter() {
                    if self.desired.get(key).is_some_and(|m| gids.contains(&m.group)) {
                        let accepted = failed.iter().filter(|(_, seq)| {
                            self.member_has_accepted_key(now, addr, key, *seq)
                        });
                        settled.extend(accepted.map(|(_, s)| (req_id, key.clone(), *s)))
                    }
                }
            }
            for (req_id, key, seq) in settled.drain(..) {
                if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    req.settle_failed(&key, seq)
                }
            }
        }
        if self.migrating.is_empty() {
            return;
        }
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut keys: LPooled<Vec<(PubKey, u64)>> = LPooled::take();
        for key in self.migrating.keys() {
            if let Some(meta) = self.desired.get(key)
                && gids.contains(&meta.group)
                && let Some((seq, _)) = self.groups[&meta.group].published.get(key)
                && self.member_has_accepted_key(now, addr, key, *seq)
            {
                keys.push((key.clone(), *seq));
            }
        }
        keys.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (key, seq) in keys.drain(..) {
            self.release_migrating(now, &key, seq, &mut extra_unpubs);
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
    }

    pub(super) fn reap_empty_groups(&mut self) {
        let mut empty_gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.groups.values() {
            if g.id == self.default_group || g.id == self.stranded_group {
                continue;
            }
            if !g.published.is_empty() {
                continue;
            }
            let in_wave = self.waves.values().any(|w| {
                w.target == g.target
                    || w.reclaim.as_ref().is_some_and(|rc| rc.from_group == g.id)
            });
            if !in_wave {
                empty_gids.push(g.id);
            }
        }
        for gid in empty_gids.drain(..) {
            if let Some(g) = self.groups.remove(&gid) {
                self.target_to_group.remove(&g.target);
                let members = self.target_members(&g.target);
                for &addr in members.iter() {
                    self.detach_group_from_member(addr, gid);
                }
            }
        }
    }

    pub(super) fn reap_idle_members(&mut self, now: Instant, out: &mut Vec<Output>) {
        self.reap_empty_groups();
        for con in self.members.values_mut() {
            let pub_empty = con.holding.is_empty()
                && con.groups.iter().all(|gid| {
                    self.groups.get(gid).is_none_or(|g| g.published.is_empty())
                });
            if !con.has_possible_publish()
                || (!con.pending_clear && con.pending_unpublish.is_empty())
            {
                con.pending_cleanup = PendingCleanup::None;
            } else if !pub_empty {
                if let PendingCleanup::Since(since) = con.pending_cleanup {
                    con.pending_cleanup = PendingCleanup::Deferred(since);
                }
            } else {
                match con.pending_cleanup {
                    PendingCleanup::None => (),
                    PendingCleanup::Deferred(since) => {
                        if now.saturating_duration_since(since) >= con.ttl() {
                            con.pending_cleanup = PendingCleanup::None;
                        } else {
                            con.pending_cleanup = PendingCleanup::Since(since);
                        }
                    }
                    PendingCleanup::Since(since) => {
                        if now.saturating_duration_since(since) >= con.ttl() {
                            con.pending_cleanup = PendingCleanup::None;
                        }
                    }
                }
            }
        }
        let mut to_remove: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&addr, con) in self.members.iter() {
            if self.default_set.contains(&addr) || con.in_flight > 0 {
                continue;
            }
            if !self.member_published_is_empty(addr) {
                continue;
            }
            if con.pending_cleanup_since().is_some() {
                continue;
            }
            if matches!(con.state, ConnState::Opening(_) | ConnState::Republishing { .. })
                && con.has_possible_publish()
                && (con.pending_clear || !con.pending_unpublish.is_empty())
            {
                continue;
            }
            if self.in_flight_wire_pubs.contains_key(&addr) {
                continue;
            }
            if self.waves.values().any(|w| self.target_members(&w.target).contains(&addr))
            {
                continue;
            }
            if self
                .pending_reclaim_probes
                .iter()
                .any(|p| self.target_members(&p.probe_target).contains(&addr))
            {
                continue;
            }
            if self.member_needed_by_walk(now, addr) {
                continue;
            }
            to_remove.push(addr);
        }
        for addr in to_remove.drain(..) {
            if let Some(mut con) = self.members.remove(&addr) {
                if let Some(con_id) = con.state.active_con() {
                    self.con_to_member.remove(&con_id);
                    out.push(Output::Close { con: con_id });
                }
                if !con.referred.is_empty() {
                    con.referred.mark_all_stale();
                    if self.last_referrals.len() >= LAST_REFERRALS_CAP
                        && !self.last_referrals.contains_key(&addr)
                    {
                        self.last_referrals.pop_first();
                    }
                    self.last_referrals.insert(addr, (con.mount, con.referred));
                }
            }
            if let Some(prefixes) = self.referred_by.remove(&addr) {
                for p in prefixes.iter() {
                    if *p != self.default_ref.path {
                        let still_watched = self.members.values().any(|c| {
                            !matches!(c.unavailable, Some(Unavailable::Failed(_)))
                                && c.referred.live_entries(now).any(|(cp, _)| cp == *p)
                        });
                        if !still_watched {
                            self.router.remove_path(p);
                        }
                    }
                }
            }
        }
    }

    pub(super) fn member_holds_key(&self, addr: SocketAddr, key: &PubKey) -> bool {
        self.desired.get(key).is_some_and(|m| self.group_contains(m.group, addr))
            || self.migrating.get(key).is_some_and(|h| h.contains(&addr))
    }

    pub(super) fn note_member_reply(
        &mut self,
        addr: SocketAddr,
        key: &PubKey,
        reply: &FromWrite,
        dirty: &mut LPooled<Vec<Path>>,
        cleared_prefixes: &mut LPooled<Vec<Path>>,
    ) -> bool {
        let holds = self.member_holds_key(addr, key);
        match refusal(addr, &key.path, reply) {
            Some(e) => {
                if holds {
                    if let Some(con) = self.members.get_mut(&addr)
                        && con.refuse(key, e)
                    {
                        dirty.push(key.path.clone());
                    }
                    if e == PublishError::Denied {
                        self.clear_member_referred(addr, &key.path, cleared_prefixes);
                    }
                } else if let Some(con) = self.members.get_mut(&addr) {
                    con.refused.swap_remove(key);
                }
                !matches!(e, PublishError::Denied | PublishError::InvalidPath)
            }
            None => {
                if let Some(con) = self.members.get_mut(&addr)
                    && con.refused.swap_remove(key).is_some()
                {
                    dirty.push(key.path.clone());
                }
                if holds {
                    self.clear_member_referred(addr, &key.path, cleared_prefixes);
                }
                false
            }
        }
    }

    pub(super) fn mark_member_referrals_stale(&mut self, addr: SocketAddr) {
        if let Some(con) = self.members.get_mut(&addr) {
            con.referred.mark_all_stale();
        }
    }

    pub(super) fn on_member_ready(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        republished: bool,
        out: &mut Vec<Output>,
    ) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        let prev = con.unavailable.take();
        let was_reconnecting = mem::take(&mut con.reconnecting);
        con.pending_cleanup = PendingCleanup::None;
        self.finish_member_ready(now, addr, prev, was_reconnecting, republished, out);
    }

    fn rescue_queued_cut_off_unpubs(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) {
        let has_internal_unpub = self.members.get(&addr).is_some_and(|c| {
            c.has_possible_publish()
                && c.queued.iter().any(|q| {
                    !q.is_wave && q.batch.iter().any(|(_, m)| PubKey::is_unpublish(m))
                })
        });
        if !has_internal_unpub {
            return;
        }
        let mut to_rescue: LPooled<Vec<(PubKey, u64, ToWrite, bool)>> = LPooled::take();
        {
            let con = &self.members[&addr];
            for q in con.queued.iter() {
                if q.is_wave {
                    continue;
                }
                for (_, m) in q.batch.iter() {
                    if PubKey::is_unpublish(m)
                        && let Some(k) = PubKey::from_write(m)
                        && !to_rescue.iter().any(|(rk, _, _, _)| rk == &k)
                        && let Some((seq, msg, in_group)) =
                            self.should_rescue_cut_off_unpub(now, addr, &k)
                    {
                        to_rescue.push((k, seq, msg, in_group));
                    }
                }
            }
        }
        if to_rescue.is_empty() {
            return;
        }
        let mut dropped_ops: LPooled<Vec<WaveId>> = LPooled::take();
        let mut updated_ops: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
        if let Some(con) = self.members.get_mut(&addr) {
            let mut old_queued = mem::take(&mut con.queued);
            while let Some(mut q) = old_queued.pop_front() {
                if q.is_wave {
                    con.queued.push_back(q);
                    continue;
                }
                let mut changed = false;
                let mut filtered = TOWRITEPOOL.take();
                for (seq, m) in q.batch.iter() {
                    if PubKey::is_unpublish(m)
                        && let Some(k) = PubKey::from_write(m)
                        && to_rescue.iter().any(|(rk, _, _, _)| rk == &k)
                    {
                        changed = true;
                        continue;
                    }
                    filtered.push((*seq, m.clone()));
                }
                if !changed {
                    con.queued.push_back(q);
                } else if filtered.is_empty() {
                    con.in_flight = con.in_flight.saturating_sub(1);
                    dropped_ops.push(q.op);
                } else {
                    let has_removal = filtered.iter().any(|(_, m)| {
                        PubKey::is_unpublish(m) || matches!(m, ToWrite::Clear)
                    });
                    q.batch = Arc::new(filtered);
                    updated_ops.push((q.op, has_removal));
                    con.queued.push_back(q);
                }
            }
        }
        for op in dropped_ops.drain(..) {
            self.member_ops.remove(&op);
        }
        for (op, has_removal) in updated_ops.drain(..) {
            if let Some((_, hr)) = self.member_ops.get_mut(&op) {
                *hr = has_removal;
            }
        }
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        for (k, seq, msg, in_group) in to_rescue.drain(..) {
            if !in_group {
                let path = k.path.clone();
                self.add_to_holding(addr, k, seq, msg);
                dirty.push(path);
            }
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
    }

    fn finish_member_ready(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        prev: Option<Unavailable>,
        was_reconnecting: bool,
        republished: bool,
        out: &mut Vec<Output>,
    ) {
        self.last_referrals.remove(&addr);
        if matches!(prev, Some(Unavailable::Failed(_))) {
            self.referral_hops.clear();
        }
        self.rescue_queued_cut_off_unpubs(now, addr, out);
        if prev.is_some() || was_reconnecting || republished {
            let reconnected = !matches!(prev, Some(Unavailable::Pending));
            self.on_member_up(now, addr, out);
            self.probe_member_on_up(now, addr, reconnected, out);
            self.reconcile_member_groups(now, addr, out);
            self.sync_member_paths(addr, out);
            self.drain_pending_reclaim_probes(now, out);
            self.reap_idle_members(now, out);
        } else if !self.migrating.is_empty() || !self.send_reqs.is_empty() {
            self.on_member_up(now, addr, out);
            self.reap_idle_members(now, out);
        }
        if self.members.contains_key(&addr) {
            self.drive_member(now, addr, out);
        }
    }

    pub(super) fn on_member_down(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        reason: PublishError,
        out: &mut Vec<Output>,
    ) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        if con.unavailable == Some(Unavailable::Failed(reason)) {
            return;
        }
        con.unavailable = Some(Unavailable::Failed(reason));
        con.reconnecting = false;

        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut holding_dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut held_keys: LPooled<Vec<(PubKey, u64)>> = self
            .members
            .get(&addr)
            .map(|c| c.holding.iter().map(|(k, (s, _))| (k.clone(), *s)).collect())
            .unwrap_or_else(LPooled::take);
        for (key, seq) in held_keys.drain(..) {
            let may_have = self.members.get(&addr).is_some_and(|c| c.may_have_key(&key));
            if self.remove_from_holding(addr, &key) {
                holding_dirty.push(key.path.clone());
                if may_have {
                    extra_unpubs.push((addr, key, seq));
                }
            }
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
        if !holding_dirty.is_empty() {
            self.sync_paths_errors(holding_dirty.drain(..), out);
        }

        self.reconcile_member_groups(now, addr, out);
        self.schedule_down_retries_for(now, addr);
        self.sync_member_paths(addr, out);
        self.reap_idle_members(now, out);
    }

    pub(super) fn handle_connected(
        &mut self,
        now: Instant,
        con_id: ConId,
        ttl: u64,
        ttl_expired: bool,
        mount: Option<Path>,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.get(&con_id).copied() else { return };
        let mount_mismatches_default = {
            let Some(con) = self.members.get_mut(&addr) else { return };
            if con.state != ConnState::Opening(con_id) {
                return;
            }
            if let Some(m) = mount {
                let mount_changed = con.mount.as_ref().is_some_and(|old| *old != m);
                con.referred.clear_incompatible_for_mount(&m, mount_changed);
                con.mount = Some(m);
            }
            self.default_set.contains(&addr)
                && con.mount.as_ref().is_some_and(|m| *m != self.default_ref.path)
        };
        if mount_mismatches_default
            && let Some(m) = self.members.get(&addr).and_then(|c| c.mount.clone())
        {
            let mut stale: LPooled<Vec<Path>> = LPooled::take();
            for (p, _) in self.router.live_entries(now) {
                if *p != self.default_ref.path && Path::is_parent(p, &m) {
                    stale.push(p.clone());
                }
            }
            for p in stale.drain(..) {
                self.router.remove_path(&p);
            }
        }
        let Some(con) = self.members.get_mut(&addr) else { return };
        if ttl_expired {
            con.sent_keys.clear();
            con.pending_cleanup = PendingCleanup::None;
        } else {
            con.refresh_cleanup(now);
        }
        let republished = ttl_expired || con.degraded;
        if !republished {
            info!("connected to resolver {:?} for write", addr);
            con.state = ConnState::Ready(con_id);
            con.hb_interval = Duration::from_secs(max(1, ttl / 2));
            con.linger_interval = Duration::from_secs(max(1, ttl / 10));
            con.heartbeat_at = now + con.hb_interval;
            con.disconnect_at = Some(now + con.linger_interval);
            con.retry_attempts = 0;
            con.retry_at = None;
            self.on_member_ready(now, addr, false, out);
            return;
        }
        if !matches!(con.unavailable, Some(Unavailable::Pending)) {
            self.mark_member_referrals_stale(addr);
        }
        if !ttl_expired
            && self
                .members
                .get(&addr)
                .is_some_and(|c| !c.pending_clear && !c.pending_unpublish.is_empty())
        {
            let mut keep_keys: LPooled<Vec<(PubKey, u64, ToWrite, bool)>> =
                LPooled::take();
            let candidates: LPooled<Vec<PubKey>> =
                self.members[&addr].pending_unpublish.keys().cloned().collect();
            for k in candidates.iter() {
                if let Some((seq, msg, in_group)) =
                    self.should_rescue_cut_off_unpub(now, addr, k)
                {
                    keep_keys.push((k.clone(), seq, msg, in_group));
                }
            }
            for (k, seq, msg, in_group) in keep_keys.drain(..) {
                if let Some(con) = self.members.get_mut(&addr) {
                    con.pending_unpublish.remove(&k);
                }
                if !in_group {
                    self.add_to_holding(addr, k, seq, msg);
                }
            }
        }
        if !ttl_expired {
            self.rescue_queued_cut_off_unpubs(now, addr, out);
        }
        let pub_empty = self.member_published_is_empty(addr);
        let Some(con) = self.members.get_mut(&addr) else { return };
        let mut prefix = RAWTOWRITEPOOL.take();
        let has_pending_clear = con.pending_clear;
        if has_pending_clear {
            prefix.push(ToWrite::Clear);
        }
        con.repub_unpub_keys.clear();
        for (k, msg) in con.pending_unpublish.iter() {
            con.repub_unpub_keys.push(k.clone());
            prefix.push(msg.clone());
        }
        let n_retry = prefix.len();
        if n_retry == 0 && pub_empty {
            if con.degraded {
                prefix.push(ToWrite::Clear);
                let op = WaveId::new();
                con.repub_sent_keys.clear();
                con.state = ConnState::Republishing {
                    con: con_id,
                    op,
                    ttl,
                    n_prefix: 1,
                    sent_clear: true,
                };
                out.push(Output::Republish {
                    con: con_id,
                    op,
                    prefix,
                    entries: REPUBLISH_ENTRIES.take(),
                });
            } else {
                info!("connected to resolver {:?} for write", addr);
                con.state = ConnState::Ready(con_id);
                con.hb_interval = Duration::from_secs(max(1, ttl / 2));
                con.linger_interval = Duration::from_secs(max(1, ttl / 10));
                con.heartbeat_at = now + con.hb_interval;
                con.disconnect_at = Some(now + con.linger_interval);
                con.retry_attempts = 0;
                con.retry_at = None;
                self.on_member_ready(now, addr, true, out);
            }
            return;
        }
        let op = WaveId::new();
        let entries = self.collect_member_republish(addr);
        let con = self.members.get_mut(&addr).unwrap();
        con.repub_sent_keys.clear();
        for (key, _, _) in entries.iter() {
            con.repub_sent_keys.insert(key.clone());
        }
        con.state = ConnState::Republishing {
            con: con_id,
            op,
            ttl,
            n_prefix: n_retry,
            sent_clear: has_pending_clear,
        };
        out.push(Output::Republish { con: con_id, op, prefix, entries });
    }

    pub(super) fn handle_republish_replies(
        &mut self,
        now: Instant,
        con_id: ConId,
        op: WaveId,
        prefix_replies: GPooled<Vec<FromWrite>>,
        mut replies: GPooled<Vec<(PubKey, u64, FromWrite)>>,
        accepted: bool,
        complete: bool,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.get(&con_id).copied() else { return };
        let (ttl, n_prefix, sent_clear) = match self.members.get(&addr) {
            Some(con) => match con.state {
                ConnState::Republishing {
                    con: c,
                    op: expected,
                    ttl,
                    n_prefix,
                    sent_clear,
                } if c == con_id && expected == op => (ttl, n_prefix, sent_clear),
                _ => return,
            },
            None => return,
        };
        let mut settled_prefix = 0_usize;
        let mut prefix_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
        for r in prefix_replies.iter() {
            match r {
                FromWrite::Unpublished => settled_prefix += 1,
                FromWrite::Referral(raw) => {
                    settled_prefix += 1;
                    if !raw.addrs.iter().any(|(a, _)| *a == addr) {
                        let r_val = Referral::from(raw.clone());
                        if !prefix_refs.iter().any(|prev| referral_same(prev, &r_val)) {
                            prefix_refs.push(Arc::new(r_val));
                        }
                    }
                }
                other => warn!(
                    "republish unexpected response to retry {:?} from resolver {:?}",
                    other, addr
                ),
            }
        }
        let all_prefix_settled = settled_prefix == n_prefix;
        let cleared_on_server = all_prefix_settled && sent_clear;
        if let Some(con) = self.members.get_mut(&addr) {
            let repub_unpubs = mem::take(&mut con.repub_unpub_keys);
            if all_prefix_settled && n_prefix > 0 {
                if !sent_clear {
                    for k in repub_unpubs.iter() {
                        con.sent_keys.remove(k);
                    }
                }
                if !con.lagged {
                    if sent_clear {
                        con.pending_clear = false;
                        con.pending_unpublish.clear();
                    } else {
                        con.pending_unpublish.clear();
                    }
                }
            }
        }

        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut referred = REFERRED.take();
        let mut cleared_prefixes: LPooled<Vec<Path>> = LPooled::take();
        let mut seen_refused: LPooled<AHashSet<PubKey>> = LPooled::take();
        let mut rejected_keys: LPooled<Vec<PubKey>> = LPooled::take();
        let mut all_pub_settled = true;
        let mut pub_accepted = accepted;

        for (key, seq, reply) in replies.drain(..) {
            if let FromWrite::Referral(r) = reply {
                rejected_keys.push(key.clone());
                if let Some(con) = self.members.get_mut(&addr)
                    && con.refused.swap_remove(&key).is_some()
                {
                    dirty.push(key.path.clone());
                }
                referred.push((key, seq, Referral::from(r)));
            } else {
                self.referral_hops.remove(&key);
                if reply == FromWrite::Denied {
                    rejected_keys.push(key.clone());
                } else {
                    pub_accepted = true;
                }
                let unsettled = self.note_member_reply(
                    addr,
                    &key,
                    &reply,
                    &mut dirty,
                    &mut cleared_prefixes,
                );
                if unsettled {
                    all_pub_settled = false;
                }
                if self.members.get(&addr).is_some_and(|c| c.refused.contains_key(&key)) {
                    seen_refused.insert(key);
                }
            }
        }

        let mut ready_prev: Option<(Option<Unavailable>, bool)> = None;
        if complete {
            let pub_empty = self.member_published_is_empty(addr);
            if let Some(con) = self.members.get_mut(&addr) {
                if !con.refused.is_empty() {
                    let mut cleared: LPooled<Vec<PubKey>> = LPooled::take();
                    for k in con.refused.keys() {
                        if !seen_refused.contains(k) {
                            cleared.push(k.clone());
                        }
                    }
                    for k in cleared.drain(..) {
                        con.refused.swap_remove(&k);
                        dirty.push(k.path);
                    }
                }
                con.degraded = !(all_prefix_settled && all_pub_settled);
                con.refused_retry = RefusedRetry::FIRST;
                con.state = ConnState::Ready(con_id);
                con.hb_interval = Duration::from_secs(max(1, ttl / 2));
                con.linger_interval = Duration::from_secs(max(1, ttl / 10));
                con.heartbeat_at = now + con.hb_interval;
                con.disconnect_at = Some(now + con.linger_interval);
                con.retry_attempts = 0;
                con.retry_at = None;
                let repub = mem::replace(&mut con.repub_sent_keys, SentKeys::Empty);
                if pub_accepted
                    && !con.referred.is_empty()
                    && let SentKeys::Exact(ref sent) = repub
                {
                    let mount = con.mount.as_ref().unwrap_or(&self.default_ref.path);
                    for k in sent.iter() {
                        if !rejected_keys.contains(k) && !con.refused.contains_key(k) {
                            con.referred.clear_for_path(
                                mount,
                                &k.path,
                                &mut cleared_prefixes,
                            );
                        }
                    }
                }
                if cleared_on_server {
                    con.sent_keys = if pub_accepted { repub } else { SentKeys::Empty };
                } else if pub_accepted {
                    con.sent_keys.merge(repub);
                }
                for k in rejected_keys.iter() {
                    con.sent_keys.remove(k);
                }
                if !con.has_possible_publish() {
                    con.pending_clear = false;
                    con.pending_unpublish.clear();
                }
                let prev = con.unavailable.take();
                let was_reconnecting = mem::take(&mut con.reconnecting);
                if !con.has_possible_publish()
                    || (!con.pending_clear && con.pending_unpublish.is_empty())
                {
                    con.pending_cleanup = PendingCleanup::None;
                } else {
                    con.arm_cleanup(now, pub_empty);
                    con.refresh_cleanup(now);
                }
                ready_prev = Some((prev, was_reconnecting));
                info!(
                    "connected to resolver {:?} for write degraded: {}",
                    addr, con.degraded
                );
            }
        } else if let Some(con) = self.members.get_mut(&addr) {
            con.degraded = true;
            let repub = mem::replace(&mut con.repub_sent_keys, SentKeys::Empty);
            if cleared_on_server {
                con.sent_keys = if pub_accepted || !repub.is_empty() {
                    repub
                } else {
                    SentKeys::Empty
                };
            } else if pub_accepted || !repub.is_empty() {
                con.sent_keys.merge(repub);
            }
            for k in rejected_keys.iter() {
                con.sent_keys.remove(k);
            }
            if !con.has_possible_publish() {
                con.pending_clear = false;
                con.pending_unpublish.clear();
            }
        }
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        for r in prefix_refs.drain(..) {
            self.record_referral(now, addr, &r, out);
        }
        if !referred.is_empty() {
            self.handle_member_referred(now, addr, referred, out);
        }
        if let Some((prev, was_reconnecting)) = ready_prev {
            self.finish_member_ready(now, addr, prev, was_reconnecting, true, out);
        }
    }

    pub(super) fn handle_replies(
        &mut self,
        now: Instant,
        con_id: ConId,
        op: WaveId,
        replies: GPooled<Vec<FromWrite>>,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.get(&con_id).copied() else { return };
        let queued = {
            let Some(con) = self.members.get_mut(&addr) else { return };
            if con.state != ConnState::Ready(con_id) {
                return;
            }
            match con.in_flight_op.take() {
                Some(InFlightOp::Heartbeat { op: hb_op }) if hb_op == op => {
                    con.retry_attempts = 0;
                    con.retry_at = None;
                    con.refresh_cleanup(now);
                    self.drive_member(now, addr, out);
                    return;
                }
                Some(InFlightOp::Batch(q)) if q.op == op => {
                    con.retry_attempts = 0;
                    con.retry_at = None;
                    con.refresh_cleanup(now);
                    q
                }
                other => {
                    con.in_flight_op = other;
                    return;
                }
            }
        };

        let mut confirmed_unpubs: LPooled<Vec<PubKey>> = LPooled::take();
        let mut unpub_holding_check: LPooled<Vec<(usize, PubKey)>> = LPooled::take();
        let mut clear_holding_check: Option<usize> = None;
        if let Some(con) = self.members.get_mut(&addr) {
            for (idx, ((_, msg), rx)) in
                queued.batch.iter().zip(replies.iter()).enumerate()
            {
                match msg {
                    ToWrite::Clear if *rx == FromWrite::Unpublished => {
                        con.sent_keys.clear();
                        clear_holding_check = Some(idx);
                    }
                    _ if PubKey::is_publish(msg) => {
                        if let Some(k) = PubKey::from_write(msg) {
                            if matches!(rx, FromWrite::Referral(_) | FromWrite::Denied) {
                                con.sent_keys.remove(&k);
                            } else {
                                con.sent_keys.insert(k);
                            }
                        }
                    }
                    _ if PubKey::is_unpublish(msg)
                        && matches!(
                            rx,
                            FromWrite::Unpublished | FromWrite::Referral(_)
                        ) =>
                    {
                        if let Some(k) = PubKey::from_write(msg) {
                            con.sent_keys.remove(&k);
                            confirmed_unpubs.push(k.clone());
                            if con.holding.contains_key(&k) {
                                unpub_holding_check.push((idx, k));
                            }
                        }
                    }
                    _ => (),
                }
            }
        }
        if clear_holding_check.is_some() || !unpub_holding_check.is_empty() {
            let mut holding_dirty: LPooled<Vec<Path>> = LPooled::take();
            let mut last_pub_in_batch: LPooled<AHashMap<PubKey, usize>> = LPooled::take();
            for (i, (_, m)) in queued.batch.iter().enumerate() {
                if PubKey::is_publish(m)
                    && let Some(k) = PubKey::from_write(m)
                {
                    last_pub_in_batch.insert(k, i);
                }
            }
            let mut queued_pubs: LPooled<AHashSet<PubKey>> = LPooled::take();
            if let Some(con) = self.members.get(&addr) {
                for q in con.queued.iter() {
                    for (_, m) in q.batch.iter() {
                        if PubKey::is_publish(m)
                            && let Some(k) = PubKey::from_write(m)
                        {
                            queued_pubs.insert(k);
                        }
                    }
                }
            }
            let has_later_pub = |after_idx: usize, k: &PubKey| {
                last_pub_in_batch.get(k).is_some_and(|&i| i > after_idx)
                    || queued_pubs.contains(k)
            };
            if let Some(clear_idx) = clear_holding_check {
                let held_keys: LPooled<Vec<PubKey>> = self
                    .members
                    .get(&addr)
                    .map(|c| c.holding.keys().cloned().collect())
                    .unwrap_or_else(LPooled::take);
                for k in held_keys.iter() {
                    if !has_later_pub(clear_idx, k) && self.remove_from_holding(addr, k) {
                        holding_dirty.push(k.path.clone());
                    }
                }
            }
            for (idx, k) in unpub_holding_check.drain(..) {
                if !has_later_pub(idx, &k) && self.remove_from_holding(addr, &k) {
                    holding_dirty.push(k.path);
                }
            }
            if !holding_dirty.is_empty() {
                self.sync_paths_errors(holding_dirty.drain(..), out);
            }
        }
        let mut cleared_prefixes: LPooled<Vec<Path>> = LPooled::take();
        if queued.record_outcomes {
            let mut dirty: LPooled<Vec<Path>> = LPooled::take();
            let mut stray_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                LPooled::take();
            let mut referred =
                if queued.report_referred { Some(REFERRED.take()) } else { None };
            let mut unpub_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
            let mut became_degraded = false;
            for (idx, ((seq, msg), rx)) in
                queued.batch.iter().zip(replies.iter()).enumerate()
            {
                match msg {
                    ToWrite::Publish(_)
                    | ToWrite::PublishDefault(_)
                    | ToWrite::PublishWithFlags(_, _)
                    | ToWrite::PublishDefaultWithFlags(_, _) => {
                        let key = PubKey::from_write(msg).unwrap();
                        if let FromWrite::Referral(r) = rx {
                            if let Some(con) = self.members.get_mut(&addr)
                                && con.refused.swap_remove(&key).is_some()
                            {
                                dirty.push(key.path.clone());
                            }
                            if let Some(referred) = referred.as_mut() {
                                referred.push((key, *seq, Referral::from(r.clone())));
                            }
                        } else {
                            self.referral_hops.remove(&key);
                            if self.note_member_reply(
                                addr,
                                &key,
                                rx,
                                &mut dirty,
                                &mut cleared_prefixes,
                            ) {
                                became_degraded = true;
                            }
                            if !queued.is_wave
                                && *rx == FromWrite::Published
                                && !self.member_holds_key(addr, &key)
                            {
                                let later_removal =
                                    queued.batch[idx + 1..].iter().any(|(_, m)| {
                                        matches!(m, ToWrite::Clear)
                                            || (PubKey::is_unpublish(m)
                                                && PubKey::from_write(m).as_ref()
                                                    == Some(&key))
                                    }) || self.members.get(&addr).is_some_and(|con| {
                                        con.queued.iter().any(|q| {
                                            q.batch.iter().any(|(_, m)| {
                                                matches!(m, ToWrite::Clear)
                                                    || (PubKey::is_unpublish(m)
                                                        && PubKey::from_write(m).as_ref()
                                                            == Some(&key))
                                            })
                                        })
                                    });
                                if !later_removal
                                    && !self.absorb_cut_off_acceptor(
                                        now,
                                        addr,
                                        &key,
                                        &mut dirty,
                                        &mut stray_unpubs,
                                    )
                                    && !self.hold_cut_off_acceptor(
                                        now, addr, &key, &mut dirty,
                                    )
                                {
                                    stray_unpubs.push((addr, key, *seq));
                                }
                            }
                        }
                    }
                    ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                        let key = PubKey::from_write(msg).unwrap();
                        if let Some(con) = self.members.get_mut(&addr)
                            && con.refused.swap_remove(&key).is_some()
                        {
                            dirty.push(key.path);
                        }
                        if queued.report_referred
                            && let FromWrite::Referral(r) = rx
                            && !r.addrs.iter().any(|(a, _)| *a == addr)
                        {
                            let r_val = Referral::from(r.clone());
                            if !unpub_refs.iter().any(|prev| referral_same(prev, &r_val))
                            {
                                unpub_refs.push(Arc::new(r_val));
                            }
                        }
                    }
                    ToWrite::Clear => {
                        if let Some(con) = self.members.get_mut(&addr) {
                            for (key, _) in mem::take(&mut con.refused) {
                                dirty.push(key.path);
                            }
                        }
                    }
                    ToWrite::Heartbeat => (),
                }
            }
            if became_degraded && let Some(con) = self.members.get_mut(&addr) {
                con.degraded = true;
            }
            if !dirty.is_empty() {
                self.sync_paths_errors(dirty.drain(..), out);
            }
            if !queued.is_wave {
                let mut accepted: LPooled<Vec<(GroupId, PubKey, u64, ToWrite)>> =
                    LPooled::take();
                for ((seq, msg), rx) in queued.batch.iter().zip(replies.iter()) {
                    if *rx == FromWrite::Published
                        && PubKey::is_publish(msg)
                        && let Some(key) = PubKey::from_write(msg)
                    {
                        self.mark_wire_accepted(&key, addr, *seq);
                        self.settle_pending_publish_for_key(now, &key, *seq, out);
                        if self.desired_seq(&key) == Some(*seq) {
                            let group = self.desired[&key].group;
                            accepted.push((group, key, *seq, msg.clone()))
                        }
                    }
                }
                self.reconcile_key_list(now, accepted, out);
            }
            self.unpublish_batch(now, &mut stray_unpubs, out);
            for r in unpub_refs.drain(..) {
                self.record_referral(now, addr, &r, out);
            }
            if let Some(referred) = referred
                && !referred.is_empty()
            {
                self.handle_member_referred(now, addr, referred, out);
            }
        } else {
            // Asked to take a path back, a member drops what it refuses. Where the paths
            // go is decided once every member has answered.
            let mut dirty: LPooled<Vec<Path>> = LPooled::take();
            let mut ignored: LPooled<Vec<Path>> = LPooled::take();
            for ((_, msg), rx) in queued.batch.iter().zip(replies.iter()) {
                if matches!(rx, FromWrite::Published | FromWrite::Denied)
                    && PubKey::is_publish(msg)
                    && let Some(key) = PubKey::from_write(msg)
                {
                    self.note_member_reply(addr, &key, rx, &mut dirty, &mut ignored);
                }
            }
            self.sync_paths_errors(dirty.drain(..), out);
        }

        let accepted = replies.contains(&FromWrite::Published);
        self.handle_batch_reply(now, addr, queued.op, queued.is_wave, Ok(replies), out);
        self.refused_retry_answered(now, addr, queued.op, accepted, out);
        if !cleared_prefixes.is_empty() {
            for p in cleared_prefixes.drain(..) {
                self.reconcile_groups(now, Some(&p), out);
            }
            self.reap_idle_members(now, out);
        }
        let pub_empty = self.member_published_is_empty(addr);
        if let Some(con) = self.members.get_mut(&addr)
            && matches!(con.sent_keys, SentKeys::Many)
            && !self.in_flight_wire_pubs.contains_key(&addr)
            && con.in_flight_op.is_none()
            && pub_empty
            && !con.degraded
            && !con.pending_clear
            && con.pending_unpublish.is_empty()
            && con.queued.iter().all(|q| {
                q.batch.iter().all(|(_, msg)| {
                    matches!(msg, ToWrite::Heartbeat)
                        || (PubKey::is_unpublish(msg)
                            && PubKey::from_write(msg)
                                .is_some_and(|k| confirmed_unpubs.contains(&k)))
                })
            })
        {
            con.sent_keys.clear();
        }
        if self.members.contains_key(&addr) {
            self.drive_member(now, addr, out);
        }
    }

    pub(super) fn handle_lost(
        &mut self,
        now: Instant,
        con_id: ConId,
        reason: PublishError,
        out: &mut Vec<Output>,
    ) {
        let Some(addr) = self.con_to_member.remove(&con_id) else { return };
        let prev_state = match self.members.get(&addr) {
            Some(con) if con.state.active_con() == Some(con_id) => con.state,
            _ => return,
        };
        match prev_state {
            ConnState::Opening(_) | ConnState::Republishing { .. } => {
                let pub_empty = self.member_published_is_empty(addr);
                if let Some(con) = self.members.get_mut(&addr) {
                    if matches!(prev_state, ConnState::Republishing { .. }) {
                        con.repub_unpub_keys.clear();
                        let repub =
                            mem::replace(&mut con.repub_sent_keys, SentKeys::Empty);
                        con.sent_keys.merge(repub);
                        con.refresh_cleanup(now);
                        if pub_empty
                            && con.has_possible_publish()
                            && !con.pending_clear
                            && con.pending_unpublish.is_empty()
                        {
                            con.pending_clear = true;
                            con.arm_cleanup(now, true);
                        }
                    }
                    con.state = ConnState::Idle;
                    con.disconnect_at = None;
                    con.degraded = true;
                    if con.lagged {
                        con.lagged = false;
                        con.mark_pending_clear(now, pub_empty);
                    }
                    if con.heartbeat_at <= now {
                        con.heartbeat_at = now + con.hb_interval;
                    }
                }
                self.on_member_down(now, addr, reason, out);
                let mut failed_ops: LPooled<Vec<(WaveId, bool)>> = LPooled::take();
                let pub_empty = self.member_published_is_empty(addr);
                if let Some(con) = self.members.get_mut(&addr) {
                    if con.lagged {
                        con.lagged = false;
                        con.degraded = true;
                        con.mark_pending_clear(now, pub_empty);
                    }
                    while let Some(q) = con.queued.pop_front() {
                        con.degraded = true;
                        Self::record_failed_removals(con, &q.batch);
                        failed_ops.push((q.op, q.is_wave));
                    }
                    if con.retry_at.is_none() {
                        if con.pending_clear || !con.pending_unpublish.is_empty() {
                            con.retry_at = Some(now + RETRY_DELAY);
                        } else {
                            self.schedule_member_retry(now, addr);
                        }
                    }
                }
                for (op, is_wave) in failed_ops.drain(..) {
                    self.handle_batch_reply(now, addr, op, is_wave, Err(()), out);
                }
                self.reap_idle_members(now, out);
            }
            ConnState::Ready(_) => {
                let in_flight = {
                    let con = self.members.get_mut(&addr).unwrap();
                    con.state = ConnState::Idle;
                    con.reconnecting = true;
                    con.disconnect_at = None;
                    con.in_flight_op.take()
                };
                match in_flight {
                    Some(InFlightOp::Heartbeat { .. }) => {
                        self.open_member(addr, out);
                    }
                    Some(InFlightOp::Batch(failed_op)) => {
                        let mut stray_pubs: LPooled<Vec<PubKey>> = LPooled::take();
                        for (_, m) in failed_op.batch.iter() {
                            if PubKey::is_publish(m)
                                && let Some(k) = PubKey::from_write(m)
                                && !self.member_holds_key(addr, &k)
                            {
                                stray_pubs.push(k);
                            }
                        }
                        let pub_empty = self.member_published_is_empty(addr);
                        if let Some(con) = self.members.get_mut(&addr) {
                            for (_, m) in failed_op.batch.iter() {
                                if PubKey::is_publish(m)
                                    && let Some(k) = PubKey::from_write(m)
                                {
                                    con.sent_keys.insert(k);
                                }
                            }
                            con.degraded = true;
                            Self::record_failed_removals(con, &failed_op.batch);
                            if !stray_pubs.is_empty() {
                                for k in stray_pubs.drain(..) {
                                    if !con.pending_clear {
                                        let msg = k.unpublish_msg();
                                        con.pending_unpublish.insert(k, msg);
                                    }
                                }
                                con.arm_cleanup(now, pub_empty);
                            }
                            if con.heartbeat_at <= now {
                                con.heartbeat_at = now + con.hb_interval;
                            }
                            if con.retry_at.is_none() {
                                if con.pending_clear || !con.pending_unpublish.is_empty()
                                {
                                    con.retry_at = Some(now + RETRY_DELAY);
                                } else {
                                    self.schedule_member_retry(now, addr);
                                }
                            }
                        }
                        self.handle_batch_reply(
                            now,
                            addr,
                            failed_op.op,
                            failed_op.is_wave,
                            Err(()),
                            out,
                        );
                        if self.members.contains_key(&addr) {
                            self.drive_member(now, addr, out);
                        }
                    }
                    None => {
                        if let Some(con) = self.members.get_mut(&addr) {
                            con.degraded = true;
                            if con.heartbeat_at <= now {
                                con.heartbeat_at = now + con.hb_interval;
                            }
                            if con.retry_at.is_none() {
                                self.schedule_member_retry(now, addr);
                            }
                        }
                        self.reap_idle_members(now, out);
                        if self.members.contains_key(&addr) {
                            self.drive_member(now, addr, out);
                        }
                    }
                }
            }
            ConnState::Idle => (),
        }
    }

    pub(super) fn handle_wakeup_tick(&mut self, now: Instant, out: &mut Vec<Output>) {
        let mut expired: LPooled<Vec<(Path, Arc<Referral>)>> = LPooled::take();
        self.router.take_expired(now, &mut expired);
        if !expired.is_empty() {
            self.router.remove_expired(&expired);
        }
        let mut member_expired: LPooled<Vec<(SocketAddr, Path, MemberSet)>> =
            LPooled::take();
        let mut per_member: LPooled<Vec<(Path, MemberSet)>> = LPooled::take();
        for (&addr, con) in self.members.iter_mut() {
            per_member.clear();
            con.referred.mark_expired_stale(now, &mut per_member);
            for (p, set) in per_member.drain(..) {
                member_expired.push((addr, p, set));
            }
        }
        for (addr, exp_path, _exp_set) in member_expired.drain(..) {
            if self.is_member_failed(addr) || self.is_member_reconnecting(addr) {
                continue;
            }
            let probe_target = self.probe_target_for_member(now, addr);
            let _ = self.probe_reclaim_prefixes(
                now,
                std::slice::from_ref(&exp_path),
                probe_target,
                Some(addr),
                out,
            );
            if !self.has_any_reclaim_probe_for_member(addr, &exp_path) {
                let removed = self
                    .members
                    .get_mut(&addr)
                    .is_some_and(|c| c.referred.remove_if_stale(&exp_path));
                if removed {
                    self.reconcile_groups(now, Some(&exp_path), out);
                }
            }
        }

        let mut due_gids: LPooled<Vec<GroupId>> = LPooled::take();
        for g in self.ordered_groups() {
            if g.retry_at.is_some_and(|at| at <= now) {
                due_gids.push(g.id);
            }
        }
        if !due_gids.is_empty() {
            let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
                LPooled::take();
            let mut dirty: LPooled<Vec<Path>> = LPooled::take();
            let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                LPooled::take();
            for gid in due_gids.drain(..) {
                let Some(cur_target) = self.groups.get(&gid).map(|g| g.target.clone())
                else {
                    continue;
                };
                match cur_target {
                    Target::Stranded => {
                        self.groups.get_mut(&gid).unwrap().retry_at = None;
                        let mut entries: LPooled<Vec<(PubKey, u64, ToWrite)>> =
                            LPooled::take();
                        for (key, (seq, msg)) in self.groups[&gid].published.iter() {
                            entries.push((key.clone(), *seq, msg.clone()));
                        }
                        let mut to_reconcile: LPooled<
                            Vec<(GroupId, PubKey, u64, ToWrite)>,
                        > = LPooled::take();
                        let mut ensure_retry: LPooled<Vec<SocketAddr>> = LPooled::take();
                        for (key, seq, msg) in entries.drain(..) {
                            self.referral_hops.remove(&key);
                            let walk = self.walk_path(now, &key.path);
                            for &m in walk.reached.iter() {
                                if self.is_member_failed(m) && !ensure_retry.contains(&m)
                                {
                                    ensure_retry.push(m);
                                }
                            }
                            if walk.cycle {
                                if self.in_flight_keys.contains_key(&key) {
                                    continue;
                                }
                                let mut probe_addrs: LPooled<Vec<SocketAddr>> =
                                    LPooled::take();
                                for &m in walk.reached.iter() {
                                    if !self.is_member_failed(m)
                                        && !probe_addrs.contains(&m)
                                    {
                                        probe_addrs.push(m);
                                    }
                                }
                                if !probe_addrs.is_empty() {
                                    let hop_gen = self
                                        .desired
                                        .get(&key)
                                        .map(|m| m.hop_gen)
                                        .unwrap_or(0);
                                    let pt = self.target_for_set(MemberSet::from_slice(
                                        &probe_addrs,
                                    ));
                                    by_target
                                        .entry(pt)
                                        .or_insert_with(LPooled::take)
                                        .push(WaveItem {
                                            req: None,
                                            seq,
                                            msg,
                                            key: Some(key),
                                            hop_gen,
                                            settled_for_caller: true,
                                        });
                                }
                            } else if walk.default_cut_off {
                                self.next_hop_gen += 1;
                                let hop_gen = self.next_hop_gen;
                                if let Some(meta) = self.desired.get_mut(&key) {
                                    meta.hop_gen = hop_gen;
                                }
                                self.move_desired_to_group(
                                    now,
                                    &key,
                                    self.default_group,
                                    None,
                                    None,
                                    &mut extra_unpubs,
                                );
                                dirty.push(key.path.clone());
                                by_target
                                    .entry(Target::Default)
                                    .or_insert_with(LPooled::take)
                                    .push(WaveItem {
                                        req: None,
                                        seq,
                                        msg,
                                        key: Some(key),
                                        hop_gen,
                                        settled_for_caller: true,
                                    });
                            } else {
                                to_reconcile.push((gid, key, seq, msg));
                            }
                        }
                        self.ensure_failed_retries(now, &mut ensure_retry);
                        self.reconcile_key_list(now, to_reconcile, out);
                        if !self.groups[&self.stranded_group].published.is_empty() {
                            self.schedule_stranded_retry(now);
                        } else {
                            self.groups.get_mut(&self.stranded_group).unwrap().retry_at =
                                None;
                        }
                    }
                    Target::Cluster(old_set) => {
                        let old_target = Target::Cluster(old_set.clone());
                        if !self.target_all_failed(&old_target) {
                            self.groups.get_mut(&gid).unwrap().clear_retry();
                            continue;
                        }
                        self.reconcile_group(now, gid, out);
                        let still_has = self
                            .groups
                            .get(&gid)
                            .is_some_and(|g| !g.published.is_empty());
                        if still_has {
                            // Probe every non-failed referrer along the walk leading to
                            // this down cluster (covers reload on root or middle tier).
                            let mut probes: LPooled<Vec<(Target, Path)>> =
                                LPooled::take();
                            let mut sample_paths: LPooled<Vec<Path>> = LPooled::take();
                            if let Some(g) = self.groups.get(&gid) {
                                for k in g.published.keys() {
                                    if sample_paths.len() >= 16 {
                                        break;
                                    }
                                    if !sample_paths.contains(&k.path) {
                                        sample_paths.push(k.path.clone());
                                    }
                                }
                            }
                            for path in sample_paths.iter() {
                                let walk = self.walk_path(now, path);
                                for &u in walk.reached.iter() {
                                    if self.is_member_failed(u) {
                                        continue;
                                    }
                                    if let Some((p, _)) =
                                        self.member_live_referral(now, u, path)
                                    {
                                        let pt = self.probe_target_for_member(now, u);
                                        let p_owned = Path::from(ArcStr::from(p));
                                        if !probes
                                            .iter()
                                            .any(|(t, pp)| *t == pt && *pp == p_owned)
                                        {
                                            probes.push((pt, p_owned));
                                        }
                                    }
                                }
                            }
                            for (pt, prefix) in probes.drain(..) {
                                self.launch_reclaim_probe(
                                    now, gid, prefix, pt, None, out,
                                );
                            }
                            if let Some(g) = self.groups.get_mut(&gid) {
                                g.schedule_retry(now);
                            }
                        } else if let Some(g) = self.groups.get_mut(&gid) {
                            g.clear_retry();
                        }
                    }
                    Target::Default => {
                        self.groups.get_mut(&gid).unwrap().clear_retry();
                    }
                }
            }
            self.unpublish_batch(now, &mut extra_unpubs, out);
            if !dirty.is_empty() {
                self.sync_paths_errors(dirty.drain(..), out);
            }
            self.launch_waves_by_target(now, by_target, 0, &[], out);
        }

        let mut due_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&addr, con) in self.members.iter() {
            if con.next_timer().is_some_and(|at| at <= now) {
                due_members.push(addr);
            }
        }
        for addr in due_members.drain(..) {
            let Some(con) = self.members.get_mut(&addr) else { continue };
            if con.in_flight_op.is_some()
                || matches!(
                    con.state,
                    ConnState::Opening(_) | ConnState::Republishing { .. }
                )
            {
                continue;
            }
            if let ConnState::Ready(con_id) = con.state
                && con.disconnect_at.is_some_and(|at| at <= now)
            {
                if con.active {
                    con.active = false;
                    con.disconnect_at = Some(now + con.linger_interval);
                } else {
                    info!("write_con dropping inactive connection");
                    self.close_socket(addr, con_id, out);
                }
            }
            let Some(con) = self.members.get_mut(&addr) else { continue };
            if con.in_flight_op.is_some()
                || matches!(
                    con.state,
                    ConnState::Opening(_) | ConnState::Republishing { .. }
                )
            {
                continue;
            }
            if con.heartbeat_at <= now {
                con.heartbeat_at = now + con.hb_interval;
                if self.retry_refused(now, addr, out) {
                    continue;
                }
                let Some(con) = self.members.get_mut(&addr) else { continue };
                if con.active && !con.degraded {
                    con.active = false;
                } else {
                    con.retry_attempts = 0;
                    con.retry_at = None;
                    self.send_member_heartbeat(addr, out);
                }
                continue;
            }
            if matches!(con.state, ConnState::Idle)
                && con.retry_at.is_some_and(|at| at <= now)
            {
                con.retry_at = None;
                self.open_member(addr, out);
            }
        }
        self.reap_idle_members(now, out);
    }
}
