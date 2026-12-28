use super::*;

/// How many refused paths a member is asked about to find out if it would take them now.
const SAMPLE: usize = 1_000;
const MAX_BACKOFF: u8 = 8;

/// When a member is next asked about the paths it refused. Only its answer can say that
/// permissions have changed, and there may be millions of paths, so it is asked about a
/// few of them, ever less often, and about the rest once it accepts one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum RefusedRetry {
    /// after this many heartbeats
    Wait { heartbeats: u8, backoff: u8 },
    /// `op` asks about a sample
    Sample { op: WaveId, backoff: u8 },
    /// `op` asks about all of them in turn, and those before `rest` are still to come
    All { op: WaveId, rest: usize },
}

impl RefusedRetry {
    pub(super) const FIRST: Self = Self::Wait { heartbeats: 1, backoff: 1 };

    fn back_off(backoff: u8) -> Self {
        let backoff = (backoff * 2).min(MAX_BACKOFF);
        Self::Wait { heartbeats: backoff, backoff }
    }
}

impl MemberCon {
    /// `error` is why the member refused `key`. True if that is news.
    pub(super) fn refuse(&mut self, key: &PubKey, error: PublishError) -> bool {
        let was = self.refused.insert(key.clone(), error);
        if was.is_none() && matches!(self.refused_retry, RefusedRetry::Wait { .. }) {
            self.refused_retry = RefusedRetry::FIRST;
        }
        was != Some(error)
    }
}

impl Core {
    fn send_refused(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        which: impl Iterator<Item = usize>,
        out: &mut Vec<Output>,
    ) -> Option<WaveId> {
        let refused = &self.members.get(&addr)?.refused;
        let mut batch = TOWRITEPOOL.take();
        batch.extend(which.filter_map(|i| {
            let (key, _) = refused.get_index(i)?;
            let (_, _, seq, msg) = self.desired_seq_msg(key)?;
            Some((seq, msg))
        }));
        self.send_fire_and_forget(now, addr, batch, out)
    }

    /// `addr` is due a heartbeat. True if it was asked about refused paths, which does
    /// as well.
    pub(super) fn retry_refused(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        out: &mut Vec<Output>,
    ) -> bool {
        let Some(con) = self.members.get_mut(&addr) else { return false };
        let RefusedRetry::Wait { heartbeats, backoff } = &mut con.refused_retry else {
            return false;
        };
        if con.refused.is_empty() || con.unavailable.is_some() {
            return false;
        }
        *heartbeats -= 1;
        if *heartbeats > 0 {
            return false;
        }
        let (n, backoff) = (con.refused.len(), *backoff);
        let step = n.div_ceil(SAMPLE);
        let first = self.retry_jitter.below(step);
        let op = self.send_refused(now, addr, (first..n).step_by(step), out);
        if let Some(con) = self.members.get_mut(&addr) {
            con.refused_retry = match op {
                Some(op) => RefusedRetry::Sample { op, backoff },
                None => RefusedRetry::back_off(backoff),
            };
        }
        op.is_some()
    }

    pub(super) fn refused_retry_answered(
        &mut self,
        now: Instant,
        addr: SocketAddr,
        answered: WaveId,
        accepted: bool,
        out: &mut Vec<Output>,
    ) {
        let Some(con) = self.members.get_mut(&addr) else { return };
        let rest = match con.refused_retry {
            RefusedRetry::Sample { op, backoff } if op == answered && !accepted => {
                con.refused_retry = RefusedRetry::back_off(backoff);
                return;
            }
            RefusedRetry::Sample { op, .. } if op == answered => con.refused.len(),
            RefusedRetry::All { op, rest } if op == answered => rest,
            _ => return,
        };
        // From the end, since the last path takes the place of one that is removed, and
        // that must not move one that is still to come out of reach.
        let mut end = rest.min(con.refused.len());
        let mut next = RefusedRetry::FIRST;
        // CR gemini for claude: [perf/low] If con.queued.len() >= self.max_queue on the
        // first Core::send_refused call, Core::send_fire_and_forget marks con.lagged and
        // Core::drive_member drains con.queued and begins reopening for a full republish,
        // returning None; the next iteration of this loop then sees an empty queue on
        // ConnState::Opening and enqueues another EVENT_CHUNK batch behind the upcoming
        // republish. Fix: stop the loop if the member is no longer Ready (or became
        // degraded). Separately, PublishError::InvalidPath entries stay in
        // MemberCon::refused and are retried every MAX_BACKOFF heartbeats forever even
        // though the server can never accept a non-absolute path. (rv-client-86)
        while end > 0 {
            let rest = end.saturating_sub(EVENT_CHUNK);
            if let Some(op) = self.send_refused(now, addr, rest..end, out) {
                next = RefusedRetry::All { op, rest };
                break;
            }
            end = rest;
        }
        if let Some(con) = self.members.get_mut(&addr) {
            con.refused_retry = next;
        }
    }
}
