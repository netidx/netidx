use super::{routing::TargetDecision, *};

impl Core {
    pub(super) fn dec_wire_pub(
        wire_pubs: &mut AHashMap<SocketAddr, usize>,
        addr: SocketAddr,
    ) {
        if let Some(n) = wire_pubs.get_mut(&addr) {
            *n -= 1;
            if *n == 0 {
                wire_pubs.remove(&addr);
            }
        }
    }

    pub(super) fn set_wire_state(
        wire_pubs: &mut AHashMap<SocketAddr, usize>,
        kf: &mut KeyFlight,
        addr: SocketAddr,
        state: WireState,
    ) {
        let new_pub = matches!(state, WireState::Published { .. });
        if let Some((_, existing)) = kf.wire.iter_mut().find(|(a, _)| *a == addr) {
            let old_pub = matches!(*existing, WireState::Published { .. });
            *existing = state;
            if old_pub && !new_pub {
                Self::dec_wire_pub(wire_pubs, addr);
            } else if !old_pub && new_pub {
                *wire_pubs.entry(addr).or_insert(0) += 1;
            }
        } else {
            kf.wire.push((addr, state));
            if new_pub {
                *wire_pubs.entry(addr).or_insert(0) += 1;
            }
        }
    }

    pub(super) fn clear_wire_accepted(kf: &mut KeyFlight, addr: SocketAddr) {
        if let Some(pos) = kf.accepted.iter().position(|(a, _)| *a == addr) {
            kf.accepted.swap_remove(pos);
        }
    }

    pub(super) fn mark_wire_accepted(
        &mut self,
        key: &PubKey,
        addr: SocketAddr,
        seq: u64,
    ) {
        if let Some(kf) = self.in_flight_keys.get_mut(key) {
            if let Some((_, prev)) = kf.accepted.iter_mut().find(|(a, _)| *a == addr) {
                if seq > *prev {
                    *prev = seq;
                }
            } else {
                kf.accepted.push((addr, seq));
            }
        }
    }

    pub(super) fn in_flight_accepted_seq(
        &self,
        addr: SocketAddr,
        key: &PubKey,
    ) -> Option<u64> {
        self.in_flight_keys
            .get(key)?
            .accepted
            .iter()
            .find(|(a, _)| *a == addr)
            .map(|&(_, seq)| seq)
    }

    pub(super) fn mark_wire_rejected(
        &mut self,
        key: &PubKey,
        addr: SocketAddr,
        wave_op: u64,
    ) {
        if let Some(kf) = self.in_flight_keys.get_mut(key) {
            Self::clear_wire_accepted(kf, addr);
            if let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
                && matches!(*state, WireState::Published { op, .. } if op == wave_op)
            {
                *state = WireState::Rejected { op: wave_op };
                Self::dec_wire_pub(&mut self.in_flight_wire_pubs, addr);
            }
        }
    }

    pub(super) fn record_fire_and_forget_wire(
        &mut self,
        addr: SocketAddr,
        items: &[(u64, ToWrite)],
        op: u64,
    ) {
        if self.in_flight_keys.is_empty() {
            return;
        }
        for (seq, msg) in items {
            if matches!(msg, ToWrite::Clear) {
                for kf in self.in_flight_keys.values_mut() {
                    Self::clear_wire_accepted(kf, addr);
                    if let Some((_, state)) = kf.wire.iter_mut().find(|(a, _)| *a == addr)
                    {
                        let old_pub = matches!(*state, WireState::Published { .. });
                        *state = WireState::Unpublished;
                        if old_pub {
                            Self::dec_wire_pub(&mut self.in_flight_wire_pubs, addr);
                        }
                    }
                }
            } else if let Some(key) = PubKey::from_write(msg)
                && let Some(kf) = self.in_flight_keys.get_mut(&key)
            {
                if PubKey::is_publish(msg) {
                    Self::set_wire_state(
                        &mut self.in_flight_wire_pubs,
                        kf,
                        addr,
                        WireState::Published { seq: *seq, op },
                    );
                } else if PubKey::is_unpublish(msg) {
                    Self::clear_wire_accepted(kf, addr);
                    Self::set_wire_state(
                        &mut self.in_flight_wire_pubs,
                        kf,
                        addr,
                        WireState::Unpublished,
                    );
                }
            }
        }
    }

    pub(super) fn finish_wave_key(
        &mut self,
        now: Instant,
        key: &PubKey,
        wave_id: WaveId,
        finish_op: u64,
        resend_pubs: &mut LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        dirty: &mut LPooled<Vec<Path>>,
    ) {
        let done = match self.in_flight_keys.get_mut(key) {
            Some(kf) => {
                if kf.last_counted_op == finish_op {
                    return;
                }
                kf.last_counted_op = finish_op;
                kf.waves.retain(|(wid, _)| *wid != wave_id);
                kf.active_waves = kf.active_waves.saturating_sub(1);
                kf.active_waves == 0
            }
            None => false,
        };
        if !done {
            return;
        }
        let Some(mut kf) = self.in_flight_keys.remove(key) else { return };
        match self.desired_seq_msg(key) {
            Some((_, _, cur_seq, cur_msg)) => {
                for (addr, state) in kf.wire.drain(..) {
                    if matches!(state, WireState::Published { .. }) {
                        Self::dec_wire_pub(&mut self.in_flight_wire_pubs, addr);
                    }
                    let in_group = self
                        .desired
                        .get(key)
                        .is_some_and(|m| self.group_contains(m.group, addr));
                    if in_group {
                        let needs_pub = match state {
                            WireState::Unpublished => true,
                            WireState::Published { seq, .. } => seq != cur_seq,
                            WireState::Rejected { .. } => false,
                        };
                        if needs_pub && self.members.contains_key(&addr) {
                            resend_pubs
                                .entry(addr)
                                .or_insert_with(|| TOWRITEPOOL.take())
                                .push((cur_seq, cur_msg.clone()));
                        }
                    } else {
                        let is_migrating =
                            self.migrating.get(key).is_some_and(|h| h.contains(&addr));
                        if !is_migrating
                            && let WireState::Published { seq, .. } = state
                            && self
                                .members
                                .get(&addr)
                                .is_some_and(|c| c.may_have_key(key))
                        {
                            let kept = self.absorb_cut_off_acceptor(
                                now,
                                addr,
                                key,
                                dirty,
                                extra_unpubs,
                            ) || self
                                .hold_cut_off_acceptor(now, addr, key, dirty);
                            if kept {
                                if seq != cur_seq && self.members.contains_key(&addr) {
                                    resend_pubs
                                        .entry(addr)
                                        .or_insert_with(|| TOWRITEPOOL.take())
                                        .push((cur_seq, cur_msg.clone()));
                                }
                            } else {
                                extra_unpubs.push((addr, key.clone(), seq));
                            }
                        }
                    }
                }
            }
            None => {
                for (addr, state) in kf.wire.drain(..) {
                    if let WireState::Published { seq, .. } = state {
                        Self::dec_wire_pub(&mut self.in_flight_wire_pubs, addr);
                        if self.members.get(&addr).is_some_and(|c| c.may_have_key(key)) {
                            extra_unpubs.push((addr, key.clone(), seq));
                        }
                    }
                }
            }
        }
    }

    pub(super) fn finish_wave_keys<'a>(
        &mut self,
        now: Instant,
        wave_id: WaveId,
        wave_op: u64,
        keys: impl IntoIterator<Item = &'a PubKey>,
        out: &mut Vec<Output>,
    ) {
        if wave_op == 0 || self.in_flight_keys.is_empty() {
            return;
        }
        self.next_wire_op += 1;
        let finish_op = self.next_wire_op;
        let mut resend_pubs: LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>> =
            LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        for key in keys {
            self.finish_wave_key(
                now,
                key,
                wave_id,
                finish_op,
                &mut resend_pubs,
                &mut extra_unpubs,
                &mut dirty,
            );
        }
        if self.in_flight_keys.is_empty() && self.in_flight_keys.capacity() > 1024 {
            self.in_flight_keys.shrink_to(1024);
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        self.send_fire_and_forget_by_member(now, resend_pubs, out);
    }

    pub(super) fn finish_wave_items(
        &mut self,
        now: Instant,
        wave_id: WaveId,
        wave_op: u64,
        items: &[WaveItem],
        out: &mut Vec<Output>,
    ) {
        if wave_op == 0 || items.is_empty() || self.in_flight_keys.is_empty() {
            return;
        }
        self.finish_wave_keys(
            now,
            wave_id,
            wave_op,
            items.iter().filter_map(|item| {
                (PubKey::is_publish(&item.msg) || PubKey::is_unpublish(&item.msg))
                    .then_some(item.key.as_ref())
                    .flatten()
            }),
            out,
        );
    }

    fn enqueue_fire_and_forget(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        items: GPooled<Vec<(u64, ToWrite)>>,
    ) -> Option<WaveId> {
        if items.is_empty() {
            return None;
        }
        let has_removal = items
            .iter()
            .any(|(_, msg)| PubKey::is_unpublish(msg) || matches!(msg, ToWrite::Clear));
        let op_id = WaveId::new();
        let wire = Arc::new(items);
        let pub_empty = self.member_published_is_empty(addr);
        let enqueued = {
            let con = self.members.get_mut(&addr)?;
            if con.lagged || con.queued.len() >= self.max_queue {
                con.lagged = true;
                con.mark_pending_clear(now, pub_empty);
                false
            } else {
                con.in_flight += 1;
                con.queued.push_back(QueuedOp {
                    op: op_id,
                    is_wave: false,
                    report_referred: true,
                    record_outcomes: true,
                    batch: wire.clone(),
                });
                true
            }
        };
        if enqueued {
            self.member_ops.insert(op_id, (addr, has_removal));
            self.next_wire_op += 1;
            let op = self.next_wire_op;
            self.record_fire_and_forget_wire(addr, &wire, op);
        }
        enqueued.then_some(op_id)
    }

    pub(super) fn send_fire_and_forget(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        items: GPooled<Vec<(u64, ToWrite)>>,
        out: &mut Vec<Output>,
    ) -> Option<WaveId> {
        let op_id = self.enqueue_fire_and_forget(now, addr, items);
        self.drive_member(now, addr, out);
        op_id
    }

    pub(super) fn send_fire_and_forget_by_member(
        &mut self,
        now: Instant,
        mut by_member: LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>>,
        out: &mut Vec<Output>,
    ) {
        if by_member.is_empty() {
            return;
        }
        let mut sorted: LPooled<Vec<(SocketAddr, GPooled<Vec<(u64, ToWrite)>>)>> =
            LPooled::take();
        sorted.extend(by_member.drain());
        sorted.sort_unstable_by_key(|(addr, _)| *addr);
        let mut to_drive: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (addr, batch) in sorted.drain(..) {
            if !batch.is_empty() && self.members.contains_key(&addr) {
                self.enqueue_fire_and_forget(now, addr, batch);
                to_drive.push(addr);
            }
        }
        for addr in to_drive.drain(..) {
            self.drive_member(now, addr, out);
        }
    }

    pub(super) fn unpublish_batch(
        &mut self,
        now: Instant,
        unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        out: &mut Vec<Output>,
    ) {
        if unpubs.is_empty() {
            return;
        }
        let mut by_member: LPooled<AHashMap<SocketAddr, GPooled<Vec<(u64, ToWrite)>>>> =
            LPooled::take();
        for (addr, key, seq) in unpubs.drain(..) {
            if self.members.contains_key(&addr) {
                by_member
                    .entry(addr)
                    .or_insert_with(|| TOWRITEPOOL.take())
                    .push((seq, key.unpublish_msg()));
            }
        }
        self.send_fire_and_forget_by_member(now, by_member, out);
    }

    pub(super) fn split_send_slot(&mut self, req_id: ReqId, idx: usize) -> ReqSlot {
        let entry = self.split_slots.entry((req_id, idx)).or_insert((1, false));
        entry.0 += 1;
        ReqSlot::Send(req_id, idx)
    }

    pub(super) fn finish_slot(
        &mut self,
        now: Instant,
        slot: ReqSlot,
        reply: FromWrite,
        out: &mut Vec<Output>,
    ) {
        match slot {
            ReqSlot::Send(req_id, idx) => {
                if let Some(entry) = self.split_slots.get_mut(&(req_id, idx)) {
                    entry.0 -= 1;
                    let first = !entry.1;
                    entry.1 = true;
                    if entry.0 == 0 {
                        self.split_slots.remove(&(req_id, idx));
                    }
                    if !first {
                        return;
                    }
                }
                let done = if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    req.finished.push((idx, reply));
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_send_req(now, req_id, out);
                }
            }
            ReqSlot::Clear(req_id) => {
                let done = if let Some(req) = self.clear_reqs.get_mut(&req_id) {
                    if reply != FromWrite::Unpublished && req.first_err.is_none() {
                        req.first_err = Some(anyhow!(
                            "unexpected response to clear command {:?}",
                            reply
                        ));
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_clear_req(req_id, out);
                }
            }
        }
    }

    pub(super) fn fail_slot(
        &mut self,
        now: Instant,
        slot: ReqSlot,
        err: Error,
        pub_info: Option<(&PubKey, u64)>,
        out: &mut Vec<Output>,
    ) {
        match slot {
            ReqSlot::Send(req_id, idx) => {
                if let Some(entry) = self.split_slots.get_mut(&(req_id, idx)) {
                    entry.0 -= 1;
                    let done = entry.0 == 0;
                    let settled = entry.1;
                    if done {
                        self.split_slots.remove(&(req_id, idx));
                    }
                    if !done || settled {
                        return;
                    }
                }
                let done = if let Some(req) = self.send_reqs.get_mut(&req_id) {
                    if req.first_err.is_none() {
                        req.first_err = Some(err);
                    }
                    match pub_info {
                        Some((key, seq)) => {
                            let failed = req.failed_pubs.entry(key.clone());
                            failed.or_default().push((idx, seq))
                        }
                        None => req.has_non_pub_err = true,
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_send_req(now, req_id, out);
                }
            }
            ReqSlot::Clear(req_id) => {
                let done = if let Some(req) = self.clear_reqs.get_mut(&req_id) {
                    if req.first_err.is_none() {
                        req.first_err = Some(err);
                    }
                    req.remaining -= 1;
                    req.remaining == 0
                } else {
                    false
                };
                if done {
                    self.complete_clear_req(req_id, out);
                }
            }
        }
    }

    pub(super) fn complete_send_req(
        &mut self,
        now: Instant,
        req_id: ReqId,
        out: &mut Vec<Output>,
    ) {
        let Some(mut req) = self.send_reqs.remove(&req_id) else { return };
        if req.first_err.is_some()
            && !req.has_non_pub_err
            && !req.failed_pubs.is_empty()
            && req.failed_pubs.iter().all(|(key, failed)| {
                failed
                    .iter()
                    .all(|(_, seq)| self.key_accepted_by_live_member(now, key, *seq))
            })
        {
            req.first_err = None;
            for (idx, _) in req.failed_pubs.drain().flat_map(|(_, failed)| failed) {
                req.finished.push((idx, FromWrite::Published));
            }
        }
        let result = match req.first_err {
            Some(err) => Err(err),
            None => {
                req.finished.sort_by_key(|(idx, _)| *idx);
                let mut res = RAWFROMWRITEPOOL.take();
                res.extend(req.finished.drain(..).map(|(_, m)| m));
                Ok(res)
            }
        };
        out.push(Output::FinishSend { req: req_id, result });
    }

    pub(super) fn complete_clear_req(&mut self, req_id: ReqId, out: &mut Vec<Output>) {
        let Some(req) = self.clear_reqs.remove(&req_id) else { return };
        let result = match req.first_err {
            Some(err) => Err(err),
            None => Ok(()),
        };
        out.push(Output::FinishClear { req: req_id, result });
    }

    pub(super) fn launch_wave(
        &mut self,
        now: Instant,
        target: Target,
        hops: usize,
        excluded: LPooled<Vec<SocketAddr>>,
        mut items: LPooled<Vec<WaveItem>>,
        reclaim: Option<ReclaimState>,
        out: &mut Vec<Output>,
    ) {
        if items.is_empty() {
            return;
        }
        let target_members = self.target_members(&target);
        if target_members.is_empty() {
            for mut item in items.drain(..) {
                if let Some(slot) = item.req.take() {
                    let pub_info = PubKey::is_publish(&item.msg)
                        .then(|| item.key.as_ref().map(|k| (k, item.seq)))
                        .flatten();
                    self.fail_slot(
                        now,
                        slot,
                        ResolverError::Unreachable.err(),
                        pub_info,
                        out,
                    );
                }
            }
            return;
        }
        let mut wire = TOWRITEPOOL.take();
        for item in items.iter() {
            wire.push((item.seq, item.msg.clone()));
        }
        let wire = Arc::new(wire);
        let wave_id = WaveId::new();
        let record_outcomes = reclaim.is_none();
        let mut pending_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut lagged_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for &addr in target_members.iter() {
            self.ensure_member(now, addr, false, out);
            let pub_empty = self.member_published_is_empty(addr);
            let con = self.members.get_mut(&addr).unwrap();
            if con.lagged || con.queued.len() >= self.max_queue {
                con.lagged = true;
                con.mark_pending_clear(now, pub_empty);
                lagged_members.push(addr);
            } else {
                con.in_flight += 1;
                con.queued.push_back(QueuedOp {
                    op: wave_id,
                    is_wave: true,
                    report_referred: false,
                    record_outcomes,
                    batch: wire.clone(),
                });
                pending_members.push(addr);
            }
        }
        if pending_members.is_empty() {
            let wave = Wave {
                target,
                hops,
                wire_op: 0,
                excluded,
                items,
                pending_members,
                reclaim,
            };
            self.handle_wave_err(now, wave_id, wave, out);
            for addr in lagged_members.drain(..) {
                self.drive_member(now, addr, out);
            }
            return;
        }
        self.next_wire_op += 1;
        let wire_op = self.next_wire_op;
        for (idx, item) in items.iter().enumerate() {
            if matches!(item.msg, ToWrite::Clear) {
                for kf in self.in_flight_keys.values_mut() {
                    for &addr in pending_members.iter() {
                        Self::clear_wire_accepted(kf, addr);
                        if let Some((_, state)) =
                            kf.wire.iter_mut().find(|(a, _)| *a == addr)
                        {
                            let old_pub = matches!(*state, WireState::Published { .. });
                            *state = WireState::Unpublished;
                            if old_pub {
                                Self::dec_wire_pub(&mut self.in_flight_wire_pubs, addr);
                            }
                        }
                    }
                }
            } else if (PubKey::is_publish(&item.msg) || PubKey::is_unpublish(&item.msg))
                && let Some(key) = &item.key
            {
                let kf =
                    self.in_flight_keys.entry(key.clone()).or_insert_with(|| KeyFlight {
                        active_waves: 0,
                        last_counted_op: 0,
                        wire: SmallVec::new(),
                        accepted: SmallVec::new(),
                        waves: SmallVec::new(),
                    });
                if kf.last_counted_op != wire_op {
                    kf.last_counted_op = wire_op;
                    kf.active_waves += 1;
                }
                kf.waves.push((wave_id, idx));
                let state = if PubKey::is_publish(&item.msg) {
                    WireState::Published { seq: item.seq, op: wire_op }
                } else {
                    for &addr in pending_members.iter() {
                        Self::clear_wire_accepted(kf, addr);
                    }
                    WireState::Unpublished
                };
                for &addr in pending_members.iter() {
                    Self::set_wire_state(&mut self.in_flight_wire_pubs, kf, addr, state);
                }
            }
        }
        let mut to_drive: LPooled<Vec<SocketAddr>> = LPooled::take();
        to_drive.extend_from_slice(&pending_members);
        to_drive.extend_from_slice(&lagged_members);
        self.waves.insert(
            wave_id,
            Wave { target, hops, wire_op, excluded, items, pending_members, reclaim },
        );
        for addr in to_drive.drain(..) {
            self.drive_member(now, addr, out);
        }
    }

    pub(super) fn launch_waves_by_target(
        &mut self,
        now: Instant,
        mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>>,
        hops: usize,
        excluded: &[SocketAddr],
        out: &mut Vec<Output>,
    ) {
        if by_target.is_empty() {
            return;
        }
        let mut sorted: LPooled<Vec<(Target, LPooled<Vec<WaveItem>>)>> = LPooled::take();
        sorted.extend(by_target.drain());
        sorted.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (target, items) in sorted.drain(..) {
            let mut ex: LPooled<Vec<SocketAddr>> = LPooled::take();
            ex.extend_from_slice(excluded);
            self.launch_wave(now, target, hops, ex, items, None, out);
        }
    }

    pub(super) fn dispatch_referred_hops(
        &mut self,
        now: Instant,
        mut hops: LPooled<Vec<(Target, WaveItem)>>,
        hop_num: usize,
        excluded: &[SocketAddr],
        out: &mut Vec<Output>,
    ) {
        if hops.is_empty() {
            return;
        }
        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        for (target, item) in hops.drain(..) {
            by_target.entry(target).or_insert_with(LPooled::take).push(item);
        }
        self.launch_waves_by_target(now, by_target, hop_num, excluded, out);
    }

    pub(super) fn claim_settled_publish_slots(
        &mut self,
        key: &PubKey,
        seq: u64,
        out_slots: &mut LPooled<Vec<(ReqSlot, FromWrite)>>,
    ) {
        if self.send_reqs.is_empty() {
            return;
        }
        for req in self.send_reqs.values_mut() {
            req.settle_failed(key, seq)
        }
        if self.waves.is_empty() {
            return;
        }
        let Some(kf) = self.in_flight_keys.get(key) else { return };
        let mut slots: LPooled<Vec<ReqSlot>> = LPooled::take();
        for &(wid, idx) in kf.waves.iter() {
            if let Some(wave) = self.waves.get_mut(&wid)
                && let Some(it) = wave.items.get_mut(idx)
                && !it.settled_for_caller
                && PubKey::is_publish(&it.msg)
                && it.key.as_ref() == Some(key)
                && it.seq <= seq
            {
                it.settled_for_caller = true;
                if let Some(slot) = it.req.take() {
                    slots.push(slot);
                }
            }
        }
        slots.sort_unstable();
        for slot in slots.drain(..) {
            out_slots.push((slot, FromWrite::Published));
        }
    }

    pub(super) fn settle_pending_publish_for_key(
        &mut self,
        now: Instant,
        key: &PubKey,
        seq: u64,
        out: &mut Vec<Output>,
    ) {
        let mut slots: LPooled<Vec<(ReqSlot, FromWrite)>> = LPooled::take();
        self.claim_settled_publish_slots(key, seq, &mut slots);
        for (slot, reply) in slots.drain(..) {
            self.finish_slot(now, slot, reply, out);
        }
    }

    pub(super) fn member_has_accepted_key(
        &self,
        now: Instant,
        addr: SocketAddr,
        key: &PubKey,
        seq: u64,
    ) -> bool {
        let Some(c) = self.members.get(&addr) else { return false };
        matches!(c.state, ConnState::Ready(_) | ConnState::Idle)
            && c.unavailable.is_none()
            && !c.degraded
            && !c.lagged
            && !c.refused.contains_key(key)
            && c.may_have_key(key)
            && self.member_live_referral(now, addr, &key.path).is_none()
            && (!self.has_pending_wave_for_key(addr, key, seq)
                || self.in_flight_accepted_seq(addr, key).is_some_and(|s| s >= seq))
    }

    pub(super) fn key_accepted_by_live_member_in_group(
        &self,
        now: Instant,
        key: &PubKey,
        seq: u64,
    ) -> bool {
        if !self.desired_seq(key).is_some_and(|s| s >= seq) {
            return false;
        }
        let Some(meta) = self.desired.get(key) else { return false };
        let Some(g) = self.groups.get(&meta.group) else { return false };
        self.target_members(&g.target)
            .iter()
            .any(|&m| self.member_has_accepted_key(now, m, key, seq))
    }

    pub(super) fn key_accepted_by_live_member(
        &self,
        now: Instant,
        key: &PubKey,
        seq: u64,
    ) -> bool {
        if self.key_accepted_by_live_member_in_group(now, key, seq) {
            return true;
        }
        if !self.desired_seq(key).is_some_and(|s| s >= seq) {
            return false;
        }
        let member_live = |m: &SocketAddr| {
            self.members.get(m).is_some_and(|c| {
                matches!(c.state, ConnState::Ready(_) | ConnState::Idle)
                    && c.unavailable.is_none()
                    && !c.degraded
                    && !c.lagged
                    && !c.refused.contains_key(key)
            })
        };
        if self.migrating.get(key).is_some_and(|holders| {
            holders.iter().any(|m| {
                member_live(m)
                    && self.members[m].holding.get(key).is_some_and(|(s, _)| *s >= seq)
            })
        }) {
            return true;
        }
        self.waves.values().any(|w| {
            w.reclaim.as_ref().is_some_and(|rc| {
                w.items
                    .first()
                    .is_some_and(|it| it.key.as_ref() == Some(key) && it.seq >= seq)
                    && rc.accepted_by.iter().any(member_live)
            })
        })
    }

    pub(super) fn handle_wave_err(
        &mut self,
        now: Instant,
        wave_id: WaveId,
        mut wave: Wave,
        out: &mut Vec<Output>,
    ) {
        if wave.reclaim.is_some() {
            self.finish_reclaim_wave(now, wave_id, wave, out);
            return;
        }
        let mut check_groups: LPooled<Vec<GroupId>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        for item in wave.items.iter_mut() {
            if !item.settled_for_caller {
                item.settled_for_caller = true;
                if let Some(slot) = item.req.take() {
                    if PubKey::is_publish(&item.msg)
                        && let Some(key) = &item.key
                        && self.key_accepted_by_live_member(now, key, item.seq)
                    {
                        self.finish_slot(now, slot, FromWrite::Published, out);
                    } else {
                        let pub_info = PubKey::is_publish(&item.msg)
                            .then(|| item.key.as_ref().map(|k| (k, item.seq)))
                            .flatten();
                        self.fail_slot(
                            now,
                            slot,
                            ResolverError::Unreachable.err(),
                            pub_info,
                            out,
                        );
                    }
                }
            }
            if PubKey::is_publish(&item.msg)
                && let Some(key) = &item.key
            {
                if self.key_accepted_by_live_member_in_group(now, key, item.seq) {
                    self.release_migrating(now, key, item.seq, &mut extra_unpubs);
                }
                if let Some(meta) = self.desired.get(key)
                    && !check_groups.contains(&meta.group)
                {
                    check_groups.push(meta.group);
                }
            }
        }
        for gid in check_groups.drain(..) {
            let all_failed = self.groups.get(&gid).is_some_and(|g| {
                matches!(g.target, Target::Cluster(_))
                    && !g.published.is_empty()
                    && self.target_all_failed(&g.target)
            });
            if all_failed {
                let g = self.groups.get_mut(&gid).unwrap();
                if g.retry_at.is_none() {
                    g.schedule_retry(now);
                }
            }
        }
        self.unpublish_batch(now, &mut extra_unpubs, out);
        self.finish_wave_items(now, wave_id, wave.wire_op, &wave.items, out);
        self.drain_pending_reclaim_probes(now, out);
        self.reap_idle_members(now, out);
    }

    pub(super) fn take_or_split_wave_slot(
        &mut self,
        wave_id: WaveId,
        idx: usize,
        last_member: bool,
    ) -> Option<ReqSlot> {
        let item = self.waves.get_mut(&wave_id)?.items.get_mut(idx)?;
        if item.settled_for_caller {
            return None;
        }
        if last_member {
            item.settled_for_caller = true;
            item.req.take()
        } else {
            match item.req {
                Some(ReqSlot::Send(req_id, slot_idx)) => {
                    Some(self.split_send_slot(req_id, slot_idx))
                }
                _ => None,
            }
        }
    }

    pub(super) fn settle_wave_item_slot(
        &mut self,
        wave_id: WaveId,
        idx: usize,
    ) -> Option<ReqSlot> {
        let item = self.waves.get_mut(&wave_id)?.items.get_mut(idx)?;
        if item.settled_for_caller {
            return None;
        }
        item.settled_for_caller = true;
        item.req.take()
    }

    pub(super) fn handle_referred_publish(
        &mut self,
        now: Instant,
        wave_id: WaveId,
        idx: usize,
        member_addr: SocketAddr,
        wave_hops: usize,
        last_member: bool,
        next_excluded: &[SocketAddr],
        r: &Arc<Referral>,
        next_hops: &mut LPooled<Vec<(Target, WaveItem)>>,
        dirty_paths: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        out: &mut Vec<Output>,
    ) {
        let (key, seq, msg) = {
            let it = &self.waves[&wave_id].items[idx];
            (it.key.as_ref().unwrap().clone(), it.seq, it.msg.clone())
        };
        if self.remove_from_holding(member_addr, &key) {
            dirty_paths.push(key.path.clone());
        }
        let is_current = self.desired_seq(&key) == Some(seq);
        if !is_current {
            if let Some(slot) = self.settle_wave_item_slot(wave_id, idx) {
                let reply = if self.desired.contains_key(&key) {
                    FromWrite::Published
                } else {
                    FromWrite::Unpublished
                };
                self.finish_slot(now, slot, reply, out);
            }
            return;
        }
        dirty_paths.push(key.path.clone());
        let meta = *self.desired.get(&key).unwrap();
        let in_group = self.group_contains(meta.group, member_addr);
        if in_group {
            let allow_hop = wave_hops + 1 <= MAX_REFERRALS;
            let (hop_target, stranded) = self.apply_walk_for_key(
                now,
                &key,
                seq,
                Some(member_addr),
                allow_hop,
                extra_unpubs,
                out,
            );
            let settled = self.waves[&wave_id].items[idx].settled_for_caller;
            if stranded {
                warn!(
                    "deferring referred publish {} after referral cycle/limit",
                    key.path
                );
                if !settled
                    && last_member
                    && let Some(slot) = self.settle_wave_item_slot(wave_id, idx)
                {
                    self.fail_slot(
                        now,
                        slot,
                        ResolverError::ReferralLimit
                            .err()
                            .context(format_compact!("giving up after {MAX_REFERRALS}")),
                        Some((&key, seq)),
                        out,
                    );
                }
            } else if let Some(target) = hop_target {
                let hop_gen = self.desired[&key].hop_gen;
                let req = self.take_or_split_wave_slot(wave_id, idx, last_member);
                next_hops.push((
                    target,
                    WaveItem {
                        settled_for_caller: req.is_none(),
                        req,
                        seq,
                        msg,
                        key: Some(key),
                        hop_gen,
                    },
                ));
            } else if !settled {
                if !allow_hop {
                    if last_member
                        && let Some(slot) = self.settle_wave_item_slot(wave_id, idx)
                    {
                        self.fail_slot(
                            now,
                            slot,
                            ResolverError::ReferralLimit.err().context(format_compact!(
                                "giving up after {MAX_REFERRALS}"
                            )),
                            Some((&key, seq)),
                            out,
                        );
                    }
                } else if self.key_accepted_by_live_member(now, &key, seq) {
                    if let Some(slot) = self.settle_wave_item_slot(wave_id, idx) {
                        self.finish_slot(now, slot, FromWrite::Published, out);
                    }
                } else {
                    let filtered =
                        MemberSet::from_referral(r).without_addrs(next_excluded);
                    if !filtered.is_empty() {
                        if let Some(slot) =
                            self.take_or_split_wave_slot(wave_id, idx, last_member)
                        {
                            let hop_gen = self.desired[&key].hop_gen;
                            next_hops.push((
                                self.target_for_set(filtered),
                                WaveItem {
                                    req: Some(slot),
                                    seq,
                                    msg,
                                    key: Some(key),
                                    hop_gen,
                                    settled_for_caller: false,
                                },
                            ));
                        }
                    } else if last_member
                        && let Some(slot) = self.settle_wave_item_slot(wave_id, idx)
                    {
                        self.fail_slot(
                            now,
                            slot,
                            ResolverError::Unreachable.err(),
                            Some((&key, seq)),
                            out,
                        );
                    }
                }
            }
        } else if !self.waves[&wave_id].items[idx].settled_for_caller {
            let cur_target = self.groups[&meta.group].target.clone();
            let filtered = MemberSet::from_referral(r).without_addrs(next_excluded);
            if cur_target == Target::Stranded || wave_hops + 1 > MAX_REFERRALS {
                if last_member
                    && let Some(slot) = self.settle_wave_item_slot(wave_id, idx)
                {
                    self.fail_slot(
                        now,
                        slot,
                        ResolverError::ReferralLimit.err(),
                        Some((&key, seq)),
                        out,
                    );
                }
            } else if self.key_accepted_by_live_member(now, &key, seq) {
                if let Some(slot) = self.settle_wave_item_slot(wave_id, idx) {
                    self.finish_slot(now, slot, FromWrite::Published, out);
                }
            } else {
                let next_target = if filtered.is_empty() {
                    cur_target
                } else {
                    self.target_for_set(filtered)
                };
                if let Some(slot) =
                    self.take_or_split_wave_slot(wave_id, idx, last_member)
                {
                    next_hops.push((
                        next_target,
                        WaveItem {
                            req: Some(slot),
                            seq,
                            msg,
                            key: Some(key),
                            hop_gen: meta.hop_gen,
                            settled_for_caller: false,
                        },
                    ));
                }
            }
        }
    }

    pub(super) fn handle_referred_unpublish(
        &mut self,
        now: Instant,
        wave_id: WaveId,
        idx: usize,
        wave_hops: usize,
        next_excluded: &[SocketAddr],
        r: &Arc<Referral>,
        next_hops: &mut LPooled<Vec<(Target, WaveItem)>>,
        out: &mut Vec<Output>,
    ) {
        let (key, seq, msg, settled) = {
            let it = &self.waves[&wave_id].items[idx];
            (
                it.key.as_ref().unwrap().clone(),
                it.seq,
                it.msg.clone(),
                it.settled_for_caller,
            )
        };
        let overtaken = self.desired_seq(&key).is_some_and(|s| s > seq);
        if settled {
            return;
        }
        let slot = self.settle_wave_item_slot(wave_id, idx);
        let filtered = MemberSet::from_referral(r).without_addrs(next_excluded);
        if overtaken {
            if let Some(slot) = slot {
                self.finish_slot(now, slot, FromWrite::Unpublished, out);
            }
        } else if wave_hops + 1 > MAX_REFERRALS || filtered.is_empty() {
            if let Some(slot) = slot {
                self.fail_slot(
                    now,
                    slot,
                    ResolverError::ReferralLimit
                        .err()
                        .context(format_compact!("giving up after {MAX_REFERRALS}")),
                    None,
                    out,
                );
            }
        } else {
            let next_target = self.target_for_set(filtered);
            next_hops.push((
                next_target,
                WaveItem {
                    req: slot,
                    seq,
                    msg,
                    key: Some(key),
                    hop_gen: 0,
                    settled_for_caller: false,
                },
            ));
        }
    }

    pub(super) fn handle_published_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave_target: &Target,
        key: &PubKey,
        seq: u64,
        msg: &ToWrite,
        publish_hops: &mut LPooled<Vec<(Target, WaveItem)>>,
        dirty_paths: &mut LPooled<Vec<Path>>,
        extra_unpubs: &mut LPooled<Vec<(SocketAddr, PubKey, u64)>>,
        out: &mut Vec<Output>,
    ) {
        let is_cur = self.desired_seq(key) == Some(seq);
        if !is_cur {
            if let Some((_, _, cur_seq, cur_msg)) = self.desired_seq_msg(key) {
                let kept =
                    self.absorb_cut_off_acceptor(
                        now,
                        member_addr,
                        key,
                        dirty_paths,
                        extra_unpubs,
                    ) || self.hold_cut_off_acceptor(now, member_addr, key, dirty_paths);
                if kept {
                    let hop_gen = self.desired[key].hop_gen;
                    publish_hops.push((
                        self.target_for_set(MemberSet::from_slice(&[member_addr])),
                        WaveItem {
                            req: None,
                            seq: cur_seq,
                            msg: cur_msg,
                            key: Some(key.clone()),
                            hop_gen,
                            settled_for_caller: true,
                        },
                    ));
                    return;
                }
            }
            if !self.member_holds_key(member_addr, key) {
                extra_unpubs.push((member_addr, key.clone(), seq));
            }
            return;
        }
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let walk = self.walk_for_key(now, &key.path, Some(&cur_target));
        let decision = self.desired_target_for_key(now, key, Some(&cur_target), &walk);
        let mut skipped = walk.skipped_unconfirmed;
        self.open_unconfirmed_members(now, &mut skipped, out);
        if let TargetDecision::Move(new_target) = decision {
            let cur_members = self.target_members(&cur_target);
            let new_members = self.target_members(&new_target);
            let mut added_other: LPooled<Vec<SocketAddr>> = LPooled::take();
            for &m in new_members.iter() {
                if m != member_addr && !cur_members.contains(&m) {
                    let idle_failed = self.members.get(&m).is_some_and(|c| {
                        matches!(c.unavailable, Some(Unavailable::Failed(_)))
                            && matches!(c.state, ConnState::Idle)
                            && c.degraded
                    });
                    if !idle_failed {
                        added_other.push(m);
                    }
                }
            }
            let new_gid = self.ensure_group(new_target);
            self.move_desired_to_group(now, key, new_gid, None, None, extra_unpubs);
            dirty_paths.push(key.path.clone());
            if !added_other.is_empty() {
                let hop_gen = self.desired[key].hop_gen;
                publish_hops.push((
                    self.target_for_set(MemberSet::from_slice(&added_other)),
                    WaveItem {
                        req: None,
                        seq,
                        msg: msg.clone(),
                        key: Some(key.clone()),
                        hop_gen,
                        settled_for_caller: true,
                    },
                ));
            }
        }
        let absorbed = self.absorb_cut_off_acceptor(
            now,
            member_addr,
            key,
            dirty_paths,
            extra_unpubs,
        );
        if !self.member_holds_key(member_addr, key)
            && !self.hold_cut_off_acceptor(now, member_addr, key, dirty_paths)
        {
            extra_unpubs.push((member_addr, key.clone(), seq));
            return;
        }
        let cur_gid = self.desired[key].group;
        let cur_target = self.groups[&cur_gid].target.clone();
        let target_matches =
            cur_target == *wave_target || self.group_contains(cur_gid, member_addr);
        if target_matches {
            if let Some(g) = self.groups.get_mut(&cur_gid) {
                g.clear_retry();
            }
            if !absorbed {
                self.release_migrating(now, key, seq, extra_unpubs);
            }
            dirty_paths.push(key.path.clone());
        }
    }

    pub(super) fn handle_batch_reply(
        &mut self,
        now: Instant,
        member_addr: SocketAddr,
        wave_id: WaveId,
        is_wave: bool,
        res: std::result::Result<GPooled<Vec<FromWrite>>, ()>,
        out: &mut Vec<Output>,
    ) {
        if !is_wave {
            let pub_empty = self.member_published_is_empty(member_addr);
            if let Some((expected_addr, has_removal)) = self.member_ops.remove(&wave_id)
                && expected_addr == member_addr
                && let Some(con) = self.members.get_mut(&member_addr)
            {
                con.in_flight = con.in_flight.saturating_sub(1);
                if res.is_err() && has_removal {
                    con.arm_cleanup(now, pub_empty);
                }
            }
            self.drain_pending_reclaim_probes(now, out);
            self.reap_idle_members(now, out);
            return;
        }
        let Some(wave) = self.waves.get_mut(&wave_id) else { return };
        let Some(pos) = wave.pending_members.iter().position(|a| *a == member_addr)
        else {
            return;
        };
        wave.pending_members.swap_remove(pos);
        let wave_has_removal = wave
            .items
            .iter()
            .any(|it| PubKey::is_unpublish(&it.msg) || matches!(it.msg, ToWrite::Clear));
        let last_member = wave.pending_members.is_empty();
        let is_reclaim = wave.reclaim.is_some();
        let pub_empty = self.member_published_is_empty(member_addr);
        if let Some(con) = self.members.get_mut(&member_addr) {
            con.in_flight = con.in_flight.saturating_sub(1);
            if res.is_err() && wave_has_removal {
                con.arm_cleanup(now, pub_empty);
            }
        }

        match res {
            Err(()) => {
                if !last_member {
                    return;
                }
                let wave = self.waves.remove(&wave_id).unwrap();
                self.handle_wave_err(now, wave_id, wave, out);
            }
            Ok(mut replies) => {
                if is_reclaim {
                    self.handle_reclaim_reply(
                        now,
                        member_addr,
                        wave_id,
                        &mut replies,
                        out,
                    );
                    if last_member {
                        let wave = self.waves.remove(&wave_id).unwrap();
                        self.finish_reclaim_wave(now, wave_id, wave, out);
                    }
                    return;
                }

                let (wave_target, wave_hops, wave_op, n_items, next_excluded) = {
                    let wave = &self.waves[&wave_id];
                    let mut ex: LPooled<Vec<SocketAddr>> = LPooled::take();
                    ex.extend_from_slice(&wave.excluded);
                    if !ex.contains(&member_addr) {
                        ex.push(member_addr);
                    }
                    (wave.target.clone(), wave.hops, wave.wire_op, wave.items.len(), ex)
                };

                // Deduplicate referrals across the batch so `record_referral` runs once
                // per unique referral instead of once per path.
                let mut seen_refs: LPooled<Vec<Arc<Referral>>> = LPooled::take();
                let mut reconcile_prefixes: LPooled<Vec<Path>> = LPooled::take();
                let mut next_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
                let mut publish_hops: LPooled<Vec<(Target, WaveItem)>> = LPooled::take();
                let mut dirty_paths: LPooled<Vec<Path>> = LPooled::take();
                let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> =
                    LPooled::take();
                let mut finished_slots: LPooled<Vec<(ReqSlot, FromWrite)>> =
                    LPooled::take();

                for (idx, reply) in replies.drain(..).take(n_items).enumerate() {
                    let (is_pub, is_unpub, key, seq, msg) = {
                        let it = &self.waves[&wave_id].items[idx];
                        (
                            PubKey::is_publish(&it.msg),
                            PubKey::is_unpublish(&it.msg),
                            it.key.clone(),
                            it.seq,
                            it.msg.clone(),
                        )
                    };
                    match reply {
                        FromWrite::Referral(raw) => {
                            if is_pub && let Some(key) = &key {
                                self.mark_wire_rejected(key, member_addr, wave_op);
                            }
                            if raw.addrs.iter().any(|(a, _)| *a == member_addr) {
                                if last_member
                                    && let Some(slot) =
                                        self.settle_wave_item_slot(wave_id, idx)
                                {
                                    let pub_info = is_pub
                                        .then(|| key.as_ref().map(|k| (k, seq)))
                                        .flatten();
                                    self.fail_slot(
                                        now,
                                        slot,
                                        ResolverError::Unreachable.err(),
                                        pub_info,
                                        out,
                                    );
                                }
                                continue;
                            }
                            let r_val = Referral::from(raw);
                            let r = match seen_refs
                                .iter()
                                .find(|prev| referral_same(prev, &r_val))
                            {
                                Some(existing) => existing.clone(),
                                None => {
                                    let arc = Arc::new(r_val);
                                    if self.record_referral_no_reconcile(
                                        now,
                                        member_addr,
                                        &arc,
                                        out,
                                    ) && !reconcile_prefixes.contains(&arc.path)
                                    {
                                        reconcile_prefixes.push(arc.path.clone());
                                    }
                                    seen_refs.push(arc.clone());
                                    arc
                                }
                            };
                            if is_pub {
                                self.handle_referred_publish(
                                    now,
                                    wave_id,
                                    idx,
                                    member_addr,
                                    wave_hops,
                                    last_member,
                                    &next_excluded,
                                    &r,
                                    &mut next_hops,
                                    &mut dirty_paths,
                                    &mut extra_unpubs,
                                    out,
                                );
                            } else if is_unpub {
                                self.handle_referred_unpublish(
                                    now,
                                    wave_id,
                                    idx,
                                    wave_hops,
                                    &next_excluded,
                                    &r,
                                    &mut next_hops,
                                    out,
                                );
                            } else if let Some(slot) =
                                self.settle_wave_item_slot(wave_id, idx)
                            {
                                self.finish_slot(now, slot, FromWrite::Unpublished, out);
                            }
                        }
                        other => {
                            let finish = self.settle_wave_item_slot(wave_id, idx);
                            if other == FromWrite::Published && is_pub {
                                if let Some(key) = &key {
                                    self.referral_hops.remove(key);
                                    self.clear_member_referred(
                                        member_addr,
                                        &key.path,
                                        &mut reconcile_prefixes,
                                    );
                                    self.mark_wire_accepted(key, member_addr, seq);
                                    self.claim_settled_publish_slots(
                                        key,
                                        seq,
                                        &mut finished_slots,
                                    );
                                    self.handle_published_reply(
                                        now,
                                        member_addr,
                                        &wave_target,
                                        key,
                                        seq,
                                        &msg,
                                        &mut publish_hops,
                                        &mut dirty_paths,
                                        &mut extra_unpubs,
                                        out,
                                    );
                                }
                                if self.groups[&self.stranded_group].published.is_empty()
                                {
                                    self.groups
                                        .get_mut(&self.stranded_group)
                                        .unwrap()
                                        .clear_retry();
                                }
                            } else if is_pub && let Some(key) = &key {
                                self.referral_hops.remove(key);
                                if other == FromWrite::Denied {
                                    self.clear_member_referred(
                                        member_addr,
                                        &key.path,
                                        &mut reconcile_prefixes,
                                    );
                                    if last_member
                                        && self.desired_seq(key) == Some(seq)
                                        && (self.key_accepted_by_live_member_in_group(
                                            now, key, seq,
                                        ) || self.desired.get(key).is_some_and(
                                            |meta| {
                                                self.target_all_refused_or_failed(
                                                    &self.groups[&meta.group].target,
                                                    key,
                                                )
                                            },
                                        ))
                                    {
                                        self.release_migrating(
                                            now,
                                            key,
                                            seq,
                                            &mut extra_unpubs,
                                        );
                                        dirty_paths.push(key.path.clone());
                                    }
                                }
                                self.mark_wire_rejected(key, member_addr, wave_op);
                            }
                            if let Some(slot) = finish {
                                finished_slots.push((slot, other));
                            }
                        }
                    }
                }

                let finished_wave =
                    if last_member { self.waves.remove(&wave_id) } else { None };
                self.unpublish_batch(now, &mut extra_unpubs, out);
                self.dispatch_referred_hops(
                    now,
                    next_hops,
                    wave_hops + 1,
                    &next_excluded,
                    out,
                );
                self.dispatch_referred_hops(now, publish_hops, 0, &[], out);
                for p in reconcile_prefixes.drain(..) {
                    self.reconcile_groups(now, Some(&p), out);
                }
                for (slot, reply) in finished_slots.drain(..) {
                    self.finish_slot(now, slot, reply, out);
                }
                if let Some(wave) = finished_wave {
                    self.finish_wave_items(now, wave_id, wave.wire_op, &wave.items, out);
                }
                if !dirty_paths.is_empty() {
                    self.sync_paths_errors(dirty_paths.drain(..), out);
                }
                self.drain_pending_reclaim_probes(now, out);
                self.reap_idle_members(now, out);
            }
        }
    }

    pub(super) fn clear_all_state(&mut self) {
        self.desired.clear();
        self.migrating.clear();
        self.referral_hops.clear();
        self.pending_reclaim_probes.clear();
        for g in self.groups.values_mut() {
            g.clear_published();
            g.clear_retry();
        }
        for con in self.members.values_mut() {
            con.holding.clear();
            con.refused.clear();
            if !matches!(con.unavailable, Some(Unavailable::Failed(_)))
                && !con.reconnecting
            {
                con.referred.clear_all_stale();
            }
        }
    }

    pub(super) fn handle_clear_cmd(
        &mut self,
        now: Instant,
        req_id: ReqId,
        out: &mut Vec<Output>,
    ) {
        self.next_seq += 1;
        let seq = self.next_seq;
        // Gather every cluster that needs Clear before emptying state.
        let mut targets: LPooled<Vec<Target>> = LPooled::take();
        targets.push(Target::Default);
        let mut covered: LPooled<AHashSet<SocketAddr>> = LPooled::take();
        for &m in self.default_set.iter() {
            covered.insert(m);
        }
        for g in self.ordered_groups() {
            if let Target::Cluster(set) = &g.target
                && !g.published.is_empty()
                && !targets.contains(&g.target)
            {
                targets.push(g.target.clone());
                for &m in set.iter() {
                    covered.insert(m);
                }
            }
        }
        let mut extra_members: LPooled<Vec<SocketAddr>> = LPooled::take();
        for (&m, con) in self.members.iter() {
            if covered.contains(&m) {
                continue;
            }
            let needs_clear = !self.member_published_is_empty(m)
                || con.degraded
                || con.pending_clear
                || !con.pending_unpublish.is_empty()
                || matches!(con.state, ConnState::Republishing { .. })
                || matches!(
                    &con.in_flight_op,
                    Some(InFlightOp::Batch(q))
                        if q.batch.iter().any(|(_, msg)| PubKey::is_publish(msg))
                )
                || con
                    .queued
                    .iter()
                    .any(|q| q.batch.iter().any(|(_, msg)| PubKey::is_publish(msg)));
            if needs_clear {
                extra_members.push(m);
            }
        }
        for m in extra_members.drain(..) {
            targets.push(Target::Cluster(MemberSet::from_slice(&[m])));
        }

        self.clear_all_state();
        let mut clear_events = WRITE_EVENTS.take();
        let mut reported_paths: LPooled<Vec<Path>> = LPooled::take();
        reported_paths.extend(self.last_reported.drain().map(|(p, _)| p));
        reported_paths.sort_unstable();
        for path in reported_paths.drain(..) {
            self.emit_event(
                &mut clear_events,
                WriteEvent { path, errors: PublishErrors::default() },
                out,
            );
        }
        self.send_events(clear_events, out);

        self.clear_reqs
            .insert(req_id, ClearReq { remaining: targets.len(), first_err: None });
        // Pin members across targets so an all-lagged wave's handle_wave_err ->
        // reap_idle_members cannot drop later targets and wipe their sent_keys before
        // their Clear wave is launched.
        let mut guarded: LPooled<Vec<SocketAddr>> = LPooled::take();
        for target in targets.iter() {
            for &m in self.target_members(target).iter() {
                if !guarded.contains(&m)
                    && let Some(con) = self.members.get_mut(&m)
                {
                    con.in_flight += 1;
                    guarded.push(m);
                }
            }
        }
        for target in targets.drain(..) {
            let mut items: LPooled<Vec<WaveItem>> = LPooled::take();
            items.push(WaveItem {
                req: Some(ReqSlot::Clear(req_id)),
                seq,
                msg: ToWrite::Clear,
                key: None,
                hop_gen: 0,
                settled_for_caller: false,
            });
            self.launch_wave(now, target, 0, LPooled::take(), items, None, out);
        }
        for m in guarded.drain(..) {
            if let Some(con) = self.members.get_mut(&m) {
                con.in_flight = con.in_flight.saturating_sub(1);
            }
        }
        self.reap_idle_members(now, out);
    }

    pub(super) fn handle_send_cmd(
        &mut self,
        now: Instant,
        req_id: ReqId,
        batch: GPooled<Vec<ToWrite>>,
        out: &mut Vec<Output>,
    ) {
        if batch.is_empty() {
            out.push(Output::FinishSend {
                req: req_id,
                result: Ok(RAWFROMWRITEPOOL.take()),
            });
            return;
        }
        self.send_reqs.insert(
            req_id,
            ClientReq {
                finished: FROMWRITEPOOL.take(),
                remaining: batch.len(),
                first_err: None,
                failed_pubs: LPooled::take(),
                has_non_pub_err: false,
            },
        );

        // Pre-scan for the last operation affecting each PubKey and last Clear inside
        // this batch so superseded earlier ops in the same batch don't hit the wire out
        // of order.
        let mut last_clear: Option<usize> = None;
        let mut last_for_key: LPooled<AHashMap<PubKey, (usize, bool)>> = LPooled::take();
        for (idx, msg) in batch.iter().enumerate() {
            if matches!(msg, ToWrite::Clear) {
                last_clear = Some(idx);
                last_for_key.clear();
            } else if let Some(key) = PubKey::from_write(msg) {
                last_for_key.insert(key, (idx, PubKey::is_publish(msg)));
            }
        }

        let mut by_target: LPooled<AHashMap<Target, LPooled<Vec<WaveItem>>>> =
            LPooled::take();
        let mut dirty: LPooled<Vec<Path>> = LPooled::take();
        let mut extra_unpubs: LPooled<Vec<(SocketAddr, PubKey, u64)>> = LPooled::take();
        let mut ensure_retry: LPooled<Vec<SocketAddr>> = LPooled::take();
        let mut ensure_open: LPooled<Vec<SocketAddr>> = LPooled::take();

        for (idx, msg) in batch.iter().enumerate() {
            self.next_seq += 1;
            let seq = self.next_seq;
            if let Some(c) = last_clear
                && idx < c
            {
                self.finish_slot(
                    now,
                    ReqSlot::Send(req_id, idx),
                    FromWrite::Unpublished,
                    out,
                );
                continue;
            }
            match msg {
                ToWrite::Publish(_)
                | ToWrite::PublishDefault(_)
                | ToWrite::PublishWithFlags(_, _)
                | ToWrite::PublishDefaultWithFlags(_, _) => {
                    let key = PubKey::from_write(msg).unwrap();
                    if let Some(&(last_idx, last_is_pub)) = last_for_key.get(&key)
                        && idx < last_idx
                    {
                        let r = if last_is_pub {
                            FromWrite::Published
                        } else {
                            FromWrite::Unpublished
                        };
                        self.finish_slot(now, ReqSlot::Send(req_id, idx), r, out);
                        continue;
                    }
                    self.referral_hops.remove(&key);
                    let target = self.route_publish_target(
                        now,
                        &key,
                        &mut ensure_retry,
                        &mut ensure_open,
                    );
                    self.next_hop_gen += 1;
                    let hop_gen = self.next_hop_gen;
                    if target == Target::Stranded {
                        let gid = self.stranded_group;
                        if let Some(meta) = self.desired.get_mut(&key) {
                            meta.hop_gen = hop_gen;
                            self.move_desired_to_group(
                                now,
                                &key,
                                gid,
                                Some((seq, msg.clone())),
                                None,
                                &mut extra_unpubs,
                            );
                        } else {
                            self.desired
                                .insert(key.clone(), DesiredMeta { group: gid, hop_gen });
                            self.groups
                                .get_mut(&gid)
                                .unwrap()
                                .insert_published(key.clone(), (seq, msg.clone()));
                        }
                        self.release_migrating(now, &key, seq, &mut extra_unpubs);
                        self.schedule_stranded_retry(now);
                        dirty.push(key.path.clone());
                        self.fail_slot(
                            now,
                            ReqSlot::Send(req_id, idx),
                            ResolverError::ReferralLimit.err().context(format_compact!(
                                "giving up after {MAX_REFERRALS}"
                            )),
                            Some((&key, seq)),
                            out,
                        );
                        continue;
                    }
                    let gid = self.ensure_group(target.clone());
                    if let Some(meta) = self.desired.get_mut(&key) {
                        meta.hop_gen = hop_gen;
                        self.move_desired_to_group(
                            now,
                            &key,
                            gid,
                            Some((seq, msg.clone())),
                            None,
                            &mut extra_unpubs,
                        );
                    } else {
                        self.desired
                            .insert(key.clone(), DesiredMeta { group: gid, hop_gen });
                        self.groups
                            .get_mut(&gid)
                            .unwrap()
                            .insert_published(key.clone(), (seq, msg.clone()));
                    }
                    dirty.push(key.path.clone());
                    by_target.entry(target).or_insert_with(LPooled::take).push(
                        WaveItem {
                            req: Some(ReqSlot::Send(req_id, idx)),
                            seq,
                            msg: msg.clone(),
                            key: Some(key),
                            hop_gen,
                            settled_for_caller: false,
                        },
                    );
                }
                ToWrite::Unpublish(_) | ToWrite::UnpublishDefault(_) => {
                    let key = PubKey::from_write(msg).unwrap();
                    self.referral_hops.remove(&key);
                    if let Some(&(last_idx, last_is_pub)) = last_for_key.get(&key)
                        && idx < last_idx
                    {
                        if last_is_pub && let Some(meta) = self.desired.remove(&key) {
                            let old_members =
                                self.target_members(&self.groups[&meta.group].target);
                            self.groups
                                .get_mut(&meta.group)
                                .unwrap()
                                .remove_published(&key);
                            for &m in old_members.iter() {
                                if let Some(con) = self.members.get_mut(&m) {
                                    con.refused.swap_remove(&key);
                                }
                                extra_unpubs.push((m, key.clone(), seq));
                            }
                            self.release_migrating(now, &key, seq, &mut extra_unpubs);
                            dirty.push(key.path.clone());
                        }
                        self.finish_slot(
                            now,
                            ReqSlot::Send(req_id, idx),
                            FromWrite::Unpublished,
                            out,
                        );
                        continue;
                    }
                    let removed = self.desired.remove(&key);
                    dirty.push(key.path.clone());
                    match removed {
                        Some(meta) => {
                            let old_target = self.groups[&meta.group].target.clone();
                            self.groups
                                .get_mut(&meta.group)
                                .unwrap()
                                .remove_published(&key);
                            for &m in self.target_members(&old_target).iter() {
                                if let Some(con) = self.members.get_mut(&m) {
                                    con.refused.swap_remove(&key);
                                }
                            }
                            let mut held = self.migrating.remove(&key);
                            if let Some(holders) = held.as_ref() {
                                for &m in holders.iter() {
                                    if let Some(con) = self.members.get_mut(&m) {
                                        con.holding.swap_remove(&key);
                                        con.refused.swap_remove(&key);
                                    }
                                }
                            }
                            let primary = match old_target {
                                Target::Stranded => match held.as_ref() {
                                    Some(h) if !h.is_empty() => {
                                        Some(Target::Cluster(MemberSet::from_slice(h)))
                                    }
                                    _ => None,
                                },
                                t => Some(t),
                            };
                            let primary_members = primary
                                .as_ref()
                                .map(|t| self.target_members(t))
                                .unwrap_or_else(|| MemberSet(Arc::from([])));
                            if let Some(mut holders) = held.take() {
                                for m in holders.drain(..) {
                                    if !primary_members.contains(&m) {
                                        extra_unpubs.push((m, key.clone(), seq));
                                    }
                                }
                            }
                            match primary {
                                Some(t) => {
                                    by_target
                                        .entry(t)
                                        .or_insert_with(LPooled::take)
                                        .push(WaveItem {
                                            req: Some(ReqSlot::Send(req_id, idx)),
                                            seq,
                                            msg: msg.clone(),
                                            key: Some(key),
                                            hop_gen: 0,
                                            settled_for_caller: false,
                                        });
                                }
                                None => {
                                    self.finish_slot(
                                        now,
                                        ReqSlot::Send(req_id, idx),
                                        FromWrite::Unpublished,
                                        out,
                                    );
                                }
                            }
                        }
                        None => {
                            let target = self.route_path(now, &key.path);
                            by_target.entry(target).or_insert_with(LPooled::take).push(
                                WaveItem {
                                    req: Some(ReqSlot::Send(req_id, idx)),
                                    seq,
                                    msg: msg.clone(),
                                    key: Some(key),
                                    hop_gen: 0,
                                    settled_for_caller: false,
                                },
                            );
                        }
                    }
                }
                ToWrite::Clear => {
                    self.clear_all_state();
                    let mut reported: LPooled<Vec<Path>> =
                        self.last_reported.keys().cloned().collect();
                    reported.sort_unstable();
                    dirty.extend(reported.drain(..));
                    let mut other_members: LPooled<Vec<SocketAddr>> = LPooled::take();
                    for &m in self.members.keys() {
                        if !self.default_set.contains(&m) {
                            other_members.push(m);
                        }
                    }
                    for m in other_members.drain(..) {
                        let mut b = TOWRITEPOOL.take();
                        b.push((seq, ToWrite::Clear));
                        self.send_fire_and_forget(now, m, b, out);
                    }
                    by_target.entry(Target::Default).or_insert_with(LPooled::take).push(
                        WaveItem {
                            req: Some(ReqSlot::Send(req_id, idx)),
                            seq,
                            msg: ToWrite::Clear,
                            key: None,
                            hop_gen: 0,
                            settled_for_caller: false,
                        },
                    );
                }
                ToWrite::Heartbeat => {
                    let target = match write_path(msg) {
                        None => Target::Default,
                        Some(p) => self.route_path(now, p),
                    };
                    by_target.entry(target).or_insert_with(LPooled::take).push(
                        WaveItem {
                            req: Some(ReqSlot::Send(req_id, idx)),
                            seq,
                            msg: ToWrite::Heartbeat,
                            key: None,
                            hop_gen: 0,
                            settled_for_caller: false,
                        },
                    );
                }
            }
        }

        self.ensure_failed_retries(now, &mut ensure_retry);
        self.unpublish_batch(now, &mut extra_unpubs, out);
        if !dirty.is_empty() {
            self.sync_paths_errors(dirty.drain(..), out);
        }
        if by_target.is_empty() {
            self.reap_idle_members(now, out);
        } else {
            self.launch_waves_by_target(now, by_target, 0, &[], out);
        }
        self.open_unconfirmed_members(now, &mut ensure_open, out);
    }
}
