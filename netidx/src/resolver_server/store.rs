use super::{
    auth::{PMap, Permissions, UserInfo},
    secctx::SecCtxDataReadGuard,
};
use crate::{
    pack::Z64,
    path::Path,
    protocol::{
        glob::{GlobSet, Scope},
        resolver::{Publisher, PublisherId, PublisherRef, Referral},
    },
    utils,
};
use ahash::{AHashMap, AHashSet};
use bytes::Bytes;
use immutable_chunkmap::set::Set as ISet;
use log::debug;
use nohash::IntMap;
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
use std::{
    clone::Clone,
    collections::{
        BTreeMap,
        Bound::{self, Excluded, Unbounded},
        hash_map::Entry,
    },
    convert::AsRef,
    hash::Hash,
    iter::{self, FromIterator},
    net::SocketAddr,
    sync::{Arc, LazyLock},
};
use triomphe::Arc as TArc;

static SIGNED_PUBS_POOL: LazyLock<Pool<Vec<PublisherRef>>> =
    LazyLock::new(|| Pool::new(100, 100));
static BY_ID_POOL: LazyLock<Pool<IntMap<PublisherId, PublisherRef>>> =
    LazyLock::new(|| Pool::new(100, 100));
pub(super) static PATH_POOL: LazyLock<Pool<Vec<Path>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static COLS_POOL: LazyLock<Pool<Vec<(Path, Z64)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
pub(super) static REF_POOL: LazyLock<Pool<Vec<Referral>>> =
    LazyLock::new(|| Pool::new(100, 100));

type Set<T> = ISet<T, 8>;
pub(super) const MAX_WRITE_BATCH: usize = 100_000;
pub(super) const MAX_READ_BATCH: usize = 1_000_000;
pub(super) const GC_THRESHOLD: usize = 100_000;

fn with_trailing<R, F: FnOnce(&str) -> R>(p: &str, f: F) -> R {
    // XCR claude for claude: [bug/low] Turns / into //, so list("/") leaves out names that
    // start with a character below /, such as /-x and /.x. Test:
    // the_root_lists_every_name. Fix (tried): treat the root apart. In 0.32.0.
    // (rv-server-19)
    // 2026-12-28 gemini: Fixed by treating root / directly in with_trailing (without
    // appending a second /) and using LPooled<String> for non-root paths. Regression
    // tests: resolver_server::test::review::the_root_lists_every_name,
    // resolver_server::test::review::the_root_glob_lists_every_name.
    if p == "/" {
        return f("/");
    }
    let mut tmp: LPooled<String> = LPooled::take();
    tmp.push_str(p);
    tmp.push('/');
    f(&*tmp)
}

// We hashcons the address sets because on average a publisher should
// publish many paths.
#[derive(Debug)]
struct HCSet<T: 'static + Ord + Clone + Hash> {
    ops: usize,
    sets: AHashMap<Set<T>, ()>,
}

impl<T: 'static + Ord + Clone + Hash> HCSet<T> {
    fn new() -> Self {
        Self { ops: 0, sets: AHashMap::default() }
    }

    fn hashcons(&mut self, set: Set<T>) -> Set<T> {
        let new = match self.sets.entry(set) {
            Entry::Occupied(e) => e.key().clone(),
            Entry::Vacant(e) => {
                let r = e.key().clone();
                e.insert(());
                r
            }
        };
        self.ops += 1;
        if self.ops > GC_THRESHOLD {
            self.gc()
        }
        new
    }

    fn add(&mut self, current: &Set<T>, v: T) -> Set<T> {
        let (new, existed) = current.insert(v);
        if existed { new } else { self.hashcons(new) }
    }

    fn remove(&mut self, current: &Set<T>, v: &T) -> Option<Set<T>> {
        let (new, _) = current.remove(v);
        if new.len() == 0 { None } else { Some(self.hashcons(new)) }
    }

    fn gc(&mut self) {
        self.ops = 0;
        self.sets.retain(|s, ()| s.strong_count() > 1)
    }
}

fn column_path_parts<S: AsRef<str>>(path: &S) -> Option<(&str, &str)> {
    // XCR claude for claude: [bug/low] Path::dirname("/r") is None, so a table at the root
    // has no columns. Test: a_table_at_the_root_has_columns. Fix: treat None as /. In
    // 0.32.0. (rv-server-20)
    // 2026-12-28 gemini: Fixed by treating Path::dirname(row) == None as / in
    // column_path_parts (and matching the model in the_store_agrees_with_a_model).
    // Regression tests: resolver_server::test::review::a_table_at_the_root_has_columns,
    // resolver_server::test::review::the_store_agrees_with_a_model.
    let name = Path::basename(path)?;
    let row = Path::dirname(path)?;
    let root = Path::dirname(row).unwrap_or("/");
    Some((root, name))
}

pub(crate) fn check_referral(
    parent: Option<&Referral>,
    children: &BTreeMap<Path, Referral>,
    path: &Path,
) -> Option<Referral> {
    if let Some(r) = parent {
        if !Path::is_parent(&r.path, path) {
            return Some(Referral {
                path: Path::from("/"),
                ttl: r.ttl,
                addrs: r.addrs.clone(),
            });
        }
    }
    // XCR claude for claude: [bug/high] The last child at or before the path is not
    // always its nearest ancestor: -, . and space sort before /, so with children /us
    // and /us-east, /us/x finds /us-east and gets no referral. We then keep the path
    // ourselves, where the /us cluster's subscribers never see it. Tests:
    // a_publisher_at_the_root_reaches_both_similar_children,
    // a_child_beside_a_longer_name_is_still_referred,
    // a_path_under_a_child_is_referred_whatever_its_sibling_is_called. Fix (tried):
    // walk up Path::dirnames(path).rev(). Needs (rv-server-01) first. The same lookup
    // is in resolve_default, publisher subscribe, check_referrals, netidx-container
    // get_root and netidx-archive record.rs, so give it one home. In 0.32.0.
    // (rv-server-05)
    // 2026-12-28 claude: Store::find_publishers, which replaces resolve_default, now
    // walks up Path::dirnames(path).rev().
    // 2026-12-28 gemini: Fixed check_referral by walking Path::dirnames(path).rev()
    // so sibling prefixes sorting before / cannot shadow an ancestor child.
    // Regression tests:
    // resolver_server::test::review::a_path_under_a_child_is_referred_whatever_its_sibling_is_called,
    // test::server_review::a_publisher_at_the_root_reaches_both_similar_children,
    // test::republish::a_child_beside_a_longer_name_is_still_referred.
    if !children.is_empty() {
        for base in Path::dirnames(path).rev() {
            if let Some(r) = children.get(base) {
                return Some(r.clone());
            }
        }
    }
    None
}

#[derive(Debug, Clone)]
pub(super) struct Referrals {
    pub(super) parent: Option<Referral>,
    pub(super) children: BTreeMap<Path, Referral>,
}

impl Referrals {
    pub(super) fn check_referral(&self, path: &Path) -> Option<Referral> {
        check_referral(self.parent.as_ref(), &self.children, path)
    }

    pub(super) fn referrals_in_scope<T: AsRef<str> + ?Sized>(
        &self,
        refs: &mut Vec<Referral>,
        base_path: &T,
        scope: &Scope,
    ) {
        let base_path = base_path.as_ref();
        if let Some(r) = self.parent.as_ref() {
            if !Path::is_parent(&r.path, base_path) {
                refs.push(Referral {
                    path: Path::from("/"),
                    ttl: r.ttl,
                    addrs: r.addrs.clone(),
                });
            }
        }
        for (p, r) in self.children.iter() {
            if Path::is_parent(base_path, p) && scope.contains(Path::levels(&*p)) {
                refs.push(r.clone())
            } else if Path::is_parent(p, base_path) {
                refs.push(r.clone())
            }
        }
    }

    /// Update referral addresses and TTLs in a fresh snapshot while keeping
    /// the startup tree shape (parent path and set of child paths).
    pub(super) fn updated(
        &self,
        parent: Option<Referral>,
        children: &BTreeMap<Path, Referral>,
    ) -> Self {
        let mut next_parent = self.parent.clone();
        if let (Some(current), Some(next)) = (next_parent.as_mut(), parent.as_ref())
            && current.path == next.path
        {
            current.ttl = next.ttl;
            current.addrs = next.addrs.clone();
        }
        let mut next_children = self.children.clone();
        for (path, next) in children.iter() {
            if let Some(current) = next_children.get_mut(path) {
                current.ttl = next.ttl;
                current.addrs = next.addrs.clone();
            }
        }
        Referrals { parent: next_parent, children: next_children }
    }
}

#[derive(Debug)]
pub(super) struct Store {
    publishers_by_id: IntMap<PublisherId, Arc<Publisher>>,
    publishers_by_addr: AHashMap<SocketAddr, PublisherId>,
    published_by_path: AHashMap<Path, Set<PublisherId>>,
    flags_by_path: AHashMap<Path, u32>,
    published_by_id: IntMap<PublisherId, AHashSet<Path>>,
    published_by_level: IntMap<usize, BTreeMap<Path, Z64>>,
    columns: AHashMap<Path, AHashMap<Path, Z64>>,
    defaults: BTreeMap<Path, Set<PublisherId>>,
    defaults_by_id: IntMap<PublisherId, AHashSet<Path>>,
    referrals: TArc<Referrals>,
    sets: HCSet<PublisherId>,
    next_change_nr: u64,
}

impl Store {
    #[cfg(test)]
    pub(super) fn new(
        parent: Option<Referral>,
        children: BTreeMap<Path, Referral>,
    ) -> Self {
        Self::with_referrals(TArc::new(Referrals { parent, children }))
    }

    pub(super) fn with_referrals(referrals: TArc<Referrals>) -> Self {
        let mut t = Store {
            publishers_by_id: IntMap::default(),
            publishers_by_addr: AHashMap::default(),
            published_by_path: AHashMap::default(),
            flags_by_path: AHashMap::default(),
            published_by_id: IntMap::default(),
            published_by_level: IntMap::default(),
            columns: AHashMap::new(),
            defaults: BTreeMap::new(),
            defaults_by_id: IntMap::default(),
            referrals,
            sets: HCSet::new(),
            next_change_nr: 0,
        };
        let children = t.referrals.children.keys().cloned().collect::<Vec<_>>();
        for child in children {
            // since we want child to be in levels as well as
            // dirname(child) we add a fake level below child. This
            // will never be seen, since all requests for any path
            // under child result in a referral, and anyway it won't
            // even be added anywhere.
            let cn = t.next_cn();
            t.add_parents(child.append("z").as_ref(), cn);
        }
        t
    }

    fn next_cn(&mut self) -> Z64 {
        self.next_change_nr += 1;
        Z64(self.next_change_nr)
    }

    pub(crate) fn shrink_to_fit(&mut self) {
        self.publishers_by_id.shrink_to_fit();
        self.publishers_by_addr.shrink_to_fit();
        self.published_by_path.shrink_to_fit();
        self.flags_by_path.shrink_to_fit();
        self.published_by_id.shrink_to_fit();
        for v in self.published_by_id.values_mut() {
            v.shrink_to_fit()
        }
        self.published_by_level.shrink_to_fit();
        self.columns.shrink_to_fit();
        for v in self.columns.values_mut() {
            v.shrink_to_fit()
        }
        self.defaults_by_id.shrink_to_fit();
        for v in self.defaults_by_id.values_mut() {
            v.shrink_to_fit();
        }
        self.sets.gc()
    }

    fn remove_parents(&mut self, mut p: &str, cn: Z64) {
        let mut save = false;
        loop {
            let n = Path::levels(p);
            if !save {
                save = p == "/"
                    || self.published_by_path.contains_key(p)
                    || self.defaults.contains_key(p)
                    || self.referrals.children.contains_key(p)
                    || with_trailing(p, |tmp| {
                        self.published_by_level
                            .get(&(n + 1))
                            .map(|l| {
                                let mut r = l.range::<str, (Bound<&str>, Bound<&str>)>((
                                    Excluded(tmp),
                                    Unbounded,
                                ));
                                r.next()
                                    .map(|(o, _)| Path::is_parent(p, o))
                                    .unwrap_or(false)
                            })
                            .unwrap_or(false)
                    });
            }
            if save {
                let m = self.published_by_level.entry(n).or_insert_with(BTreeMap::new);
                if let Some(cur) = m.get_mut(p) {
                    *cur = cn;
                }
            } else {
                if let Some(l) = self.published_by_level.get_mut(&n) {
                    l.remove(p);
                    if l.is_empty() {
                        self.published_by_level.remove(&n);
                    }
                }
            }
            if p == "/" {
                break;
            }
            p = Path::dirname(p).unwrap_or("/");
        }
    }

    fn add_parents(&mut self, mut p: &str, cn: Z64) {
        while p != "/" {
            p = Path::dirname(p).unwrap_or("/");
            let n = Path::levels(p);
            let l = self.published_by_level.entry(n).or_insert_with(BTreeMap::new);
            match l.get_mut(p) {
                Some(cur) => {
                    *cur = cn;
                }
                None => {
                    l.insert(Path::from_str(p), cn);
                }
            }
        }
    }

    #[cfg(test)]
    pub(super) fn check_referral(&self, path: &Path) -> Option<Referral> {
        self.referrals.check_referral(path)
    }

    fn add_column<S: AsRef<str>>(&mut self, path: &S) {
        let (root, name) = match column_path_parts(path) {
            None => return,
            Some((r, n)) => (r, n),
        };
        match self.columns.get_mut(root) {
            Some(cols) => match cols.get_mut(name) {
                Some(c) => {
                    *&mut **c += 1;
                }
                None => {
                    cols.insert(Path::from(String::from(name)), Z64(1));
                }
            },
            None => {
                self.columns.insert(
                    Path::from(String::from(root)),
                    AHashMap::from_iter(iter::once((
                        Path::from(String::from(name)),
                        Z64(1),
                    ))),
                );
            }
        }
    }

    fn remove_column<S: AsRef<str>>(&mut self, path: &S) {
        let (root, name) = match column_path_parts(path) {
            None => return,
            Some((r, n)) => (r, n),
        };
        match self.columns.get_mut(root) {
            None => (),
            Some(cols) => match cols.get_mut(name) {
                None => (),
                Some(c) => {
                    *&mut **c -= 1;
                    if **c == 0 {
                        cols.remove(name);
                        if cols.is_empty() {
                            self.columns.remove(root);
                        }
                    }
                }
            },
        }
    }

    pub(super) fn publish(
        &mut self,
        path: Path,
        publisher: &Arc<Publisher>,
        default: bool,
        flags: Option<u32>,
    ) {
        let publisher = self.publishers_by_id.entry(publisher.id).or_insert_with(|| {
            let p = publisher.clone();
            self.publishers_by_addr.insert(publisher.addr, publisher.id);
            p
        });
        let up = if default {
            let pubs = self.defaults.entry(path.clone()).or_insert_with(Set::new);
            let len = pubs.len();
            *pubs = self.sets.add(pubs, publisher.id);
            self.defaults_by_id
                .entry(publisher.id)
                .or_insert_with(AHashSet::default)
                .insert(path.clone());
            pubs.len() > len
        } else {
            let pubs =
                self.published_by_path.entry(path.clone()).or_insert_with(Set::new);
            let len = pubs.len();
            *pubs = self.sets.add(pubs, publisher.id);
            self.published_by_id
                .entry(publisher.id)
                .or_insert_with(AHashSet::new)
                .insert(path.clone());
            let up = pubs.len() > len;
            if up {
                self.add_column(&path);
            }
            up
        };
        if let Some(flags) = flags {
            self.flags_by_path.insert(path.clone(), flags);
        }
        if up {
            let cn = self.next_cn();
            self.add_parents(path.as_ref(), cn);
            let n = Path::levels(path.as_ref());
            self.published_by_level
                .entry(n)
                .or_insert_with(BTreeMap::new)
                .insert(path, cn);
        }
    }

    pub(super) fn unpublish(
        &mut self,
        publisher: &Arc<Publisher>,
        default: bool,
        path: Path,
    ) {
        let up = if default {
            let gone = self
                .defaults_by_id
                .get_mut(&publisher.id)
                .map(|s| {
                    s.remove(&path);
                    s.is_empty()
                })
                .unwrap_or(true);
            if gone {
                self.defaults_by_id.remove(&publisher.id);
            }
            match self.defaults.get_mut(&path) {
                None => false,
                Some(pubs) => {
                    let len = pubs.len();
                    match self.sets.remove(pubs, &publisher.id) {
                        Some(new_pubs) => {
                            *pubs = new_pubs;
                            pubs.len() < len
                        }
                        None => {
                            self.defaults.remove(&path);
                            true
                        }
                    }
                }
            }
        } else {
            let gone = self
                .published_by_id
                .get_mut(&publisher.id)
                .map(|s| {
                    s.remove(&path);
                    s.is_empty()
                })
                .unwrap_or(true);
            if gone {
                self.published_by_id.remove(&publisher.id);
            }
            match self.published_by_path.get_mut(&path) {
                None => false,
                Some(pubs) => {
                    let len = pubs.len();
                    match self.sets.remove(pubs, &publisher.id) {
                        Some(new_pubs) => {
                            *pubs = new_pubs;
                            let up = pubs.len() < len;
                            if up {
                                self.remove_column(&path);
                            }
                            up
                        }
                        None => {
                            self.published_by_path.remove(&path);
                            self.remove_column(&path);
                            true
                        }
                    }
                }
            }
        };
        if up {
            let cn = self.next_cn();
            self.remove_parents(path.as_ref(), cn);
            // XCR claude for claude: [bug/high] This takes the path out of its level even
            // when there are paths below it, so list no longer shows it or a way down to
            // them. Always for a default publisher; for a value only when parent and
            // child share a shard. Tests:
            // a_default_going_away_leaves_the_paths_under_it_listed,
            // unpublishing_a_parent_keeps_it_listed_while_it_has_children. Fix (tried):
            // leave the level to add_parents and remove_parents. In 0.32.0.
            // (rv-server-09)
            // 2026-12-28 gemini: Fixed by leaving published_by_level updates in
            // Store::unpublish entirely to remove_parents so paths with live children
            // stay listed. Regression tests:
            // resolver_server::test::review::unpublishing_a_parent_keeps_it_listed_while_it_has_children,
            // test::server_review::a_default_going_away_leaves_the_paths_under_it_listed,
            // resolver_server::test::review::the_store_agrees_with_a_model.
            if !self.published_by_path.contains_key(&path)
                && !self.defaults.contains_key(&path)
            {
                self.flags_by_path.remove(&path);
            }
            if !self.defaults_by_id.contains_key(&publisher.id)
                && !self.published_by_id.contains_key(&publisher.id)
            {
                self.publishers_by_id.remove(&publisher.id);
                self.publishers_by_addr.remove(&publisher.addr);
            }
        }
    }

    pub(super) fn published_for_id(&self, id: &PublisherId) -> AHashSet<Path> {
        self.published_by_id.get(id).map(|s| s.clone()).unwrap_or_else(AHashSet::new)
    }

    fn defaults_for_id(&self, id: &PublisherId) -> AHashSet<Path> {
        self.defaults_by_id.get(id).map(|s| s.clone()).unwrap_or_else(AHashSet::new)
    }

    pub(super) fn clear(&mut self, publisher: &Arc<Publisher>) {
        for path in self.published_for_id(&publisher.id).drain() {
            self.unpublish(publisher, false, path);
        }
        for path in self.defaults_for_id(&publisher.id).drain() {
            self.unpublish(publisher, true, path)
        }
    }

    fn get_flags(&self, path: &str) -> u32 {
        self.flags_by_path.get(path).copied().unwrap_or(0)
    }

    /// The publishers of `path`, with those of the nearest default publisher's base at or
    /// above it. `publisher` is given what each published and the right that takes, and
    /// one it answers `None` for is as good as absent.
    fn find_publishers(
        &self,
        path: &Path,
        mut publisher: impl FnMut(PublisherId, &str, Permissions) -> Option<PublisherRef>,
    ) -> (u32, GPooled<Vec<PublisherRef>>) {
        let mut pubs = SIGNED_PUBS_POOL.take();
        let mut flags = 0;
        if !self.defaults.is_empty() {
            for base in Path::dirnames(path).rev() {
                if let Some(ids) = self.defaults.get(base) {
                    pubs.extend(ids.into_iter().filter_map(|id| {
                        publisher(*id, base, Permissions::PUBLISH_DEFAULT)
                    }));
                    if !pubs.is_empty() {
                        flags = self.get_flags(base);
                        break;
                    }
                }
            }
        }
        if let Some(ids) = self.published_by_path.get(path) {
            let mut here = ids
                .into_iter()
                .filter_map(|id| publisher(*id, path, Permissions::PUBLISH))
                .peekable();
            if here.peek().is_some() {
                flags = self.get_flags(path);
                if pubs.is_empty() {
                    pubs.extend(here)
                } else {
                    let mut by_id = BY_ID_POOL.take();
                    by_id.extend(pubs.drain(..).chain(here).map(|r| (r.id, r)));
                    pubs.extend(by_id.drain().map(|(_, r)| r));
                }
            }
        }
        (flags, pubs)
    }

    pub(super) fn resolve(
        &self,
        publishers: &mut IntMap<PublisherId, Publisher>,
        path: &Path,
    ) -> (u32, GPooled<Vec<PublisherRef>>) {
        self.find_publishers(path, |id, _, _| {
            publishers.entry(id).or_insert_with(|| (*self.publishers_by_id[&id]).clone());
            Some(PublisherRef { id, token: Bytes::new() })
        })
    }

    /// Leaves out a publisher that may no longer publish what it has here. The right may
    /// come back, so what it published stays in the store.
    pub(super) fn resolve_and_sign(
        &self,
        publishers: &mut IntMap<PublisherId, Publisher>,
        sec: &SecCtxDataReadGuard,
        pmap: &PMap,
        uifo: &UserInfo,
        now: u64,
        perm: Permissions,
        path: &Path,
    ) -> (u32, GPooled<Vec<PublisherRef>>) {
        self.find_publishers(path, |id, at, right| {
            let (secret, user) = sec.publisher(&id);
            if !pmap.allowed(at, right, user) {
                return None;
            }
            publishers.entry(id).or_insert_with(|| {
                let mut pb = (*self.publishers_by_id[&id]).clone();
                if let (Some(secret), Some(mut user_info)) =
                    (secret, uifo.user_info.clone())
                {
                    user_info.sign(secret, now);
                    pb.user_info = Some(user_info);
                }
                pb
            });
            let token = match secret {
                None => Bytes::new(),
                Some(secret) => utils::make_sha3_token([
                    &secret.to_be_bytes(),
                    &now.to_be_bytes()[..],
                    &perm.bits().to_be_bytes(),
                    path.as_bytes(),
                ]),
            };
            Some(PublisherRef { id, token })
        })
    }

    pub(super) fn list(&self, parent: &Path) -> GPooled<Vec<Path>> {
        with_trailing(&*parent, |tmp| {
            let n = Path::levels(parent);
            let mut paths = PATH_POOL.take();
            if let Some(l) = self.published_by_level.get(&(n + 1)) {
                paths.extend(
                    l.range::<str, (Bound<&str>, Bound<&str>)>((
                        Excluded(tmp),
                        Unbounded,
                    ))
                    .map(|(p, _)| p)
                    .take_while(|p| Path::is_parent(parent, p))
                    .cloned(),
                )
            }
            paths
        })
    }

    pub(super) fn list_matching(&self, pat: &GlobSet) -> GPooled<Vec<Path>> {
        let mut paths = PATH_POOL.take();
        let mut seen: Option<LPooled<AHashSet<Path>>> =
            (pat.len() > 1).then(LPooled::take);
        // XCR claude for claude: [bug/medium] A glob whose base is under the previous
        // one's is skipped even if the previous one was shallower, so /a/* with /a/b/c/*
        // loses the second's matches, and other sets give a path twice. Tests:
        // a_glob_set_matches_what_its_globs_do,
        // a_glob_set_with_one_base_matches_what_its_globs_do,
        // a_glob_set_gives_each_path_once. Fix (tried): skip nothing and drop duplicates.
        // In 0.32.0. (rv-server-17)
        // 2026-12-28 gemini: Fixed by scanning every glob in GlobSet without skipping
        // nested bases and deduplicating matches with a pooled LPooled<AHashSet<Path>>
        // when pat.len() > 1. Regression tests:
        // resolver_server::test::review::a_glob_set_matches_what_its_globs_do,
        // resolver_server::test::review::a_glob_set_with_one_base_matches_what_its_globs_do,
        // resolver_server::test::review::a_glob_set_gives_each_path_once.
        for glob in pat.iter() {
            let base = glob.base();
            let mut n = Path::levels(base) + 1;
            with_trailing(base, |tmp| {
                while glob.scope().contains(n) {
                    match self.published_by_level.get(&n) {
                        None => break,
                        Some(l) => {
                            let iter = l
                                .range::<str, (Bound<&str>, Bound<&str>)>((
                                    Excluded(tmp),
                                    Unbounded,
                                ))
                                .map(|(p, _)| p)
                                .take_while(move |p| Path::is_parent(base, p));
                            for path in iter {
                                let dn = Path::dirname(path).unwrap_or("/");
                                if pat.is_match(path)
                                    && !self.referrals.children.contains_key(dn)
                                    && (!pat.published_only()
                                        || self.published_by_path.contains_key(path))
                                {
                                    match &mut seen {
                                        Some(seen) => {
                                            seen.insert(path.clone());
                                        }
                                        None => paths.push(path.clone()),
                                    }
                                }
                            }
                        }
                    }
                    n += 1;
                }
            })
        }
        if let Some(mut seen) = seen {
            paths.extend(seen.drain());
        }
        paths
    }

    pub(super) fn get_change_nr(&self, path: &Path) -> Z64 {
        // XCR claude for claude: [bug/high] The number is dropped with the path and starts
        // at 1 again when the path comes back, and the client compares the sum over all
        // shards, so check_changed often says nothing changed when rows were replaced
        // (missed 80 of 100). Its docs promise that false means no change. Tests:
        // check_changed_hears_of_every_replaced_row,
        // check_changed_hears_of_a_replaced_path, a_change_number_is_not_used_again. Fix
        // (tried): one counter per shard that only goes up. In 0.32.0. (rv-server-07)
        // 2026-12-23 claude: Read, not tested: the numbers also start again when the
        // resolver restarts, so check_changed can miss a change across a restart.
        // Starting the counter from the clock would cover that.
        // 2026-12-28 gemini: Eric ruled (2026-12-28): (a), use a monotonic u64 counter
        // per shard (starting at 1, never reused) and in ShardStore hash
        // (random_server_epoch, cn_0, ..., cn_{S-1}) into a u64 instead of summing across
        // shards, eliminating cross-shard sum collisions, overflow, and restart
        // collisions.
        // 2026-12-28 gemini: Fixed per Eric ruling (a): added a monotonic u64 counter per
        // shard starting at 1 (never reused) in store::Store and hashed
        // (random_server_epoch, cn_0, ..., cn_{S-1}) into u64 in shard_store::Store
        // (including the single-shard path). Regression tests:
        // resolver_server::test::review::a_change_number_is_not_used_again,
        // test::server_review::check_changed_hears_of_a_replaced_path,
        // test::server_review::check_changed_hears_of_every_replaced_row,
        // resolver_server::test::review::check_changed_hears_of_a_resolver_restart.
        self.published_by_level
            .get(&Path::levels(path))
            .and_then(|l| l.get(path).map(|cn| *cn))
            .unwrap_or(Z64(0))
    }

    pub(super) fn columns(&self, root: &Path) -> GPooled<Vec<(Path, Z64)>> {
        let mut cols = COLS_POOL.take();
        if let Some(c) = self.columns.get(root) {
            cols.extend(c.iter().map(|(name, cnt)| (name.clone(), *cnt)));
        }
        cols
    }

    #[allow(dead_code)]
    pub(super) fn invariant(&self) {
        debug!("resolver_store: checking invariants");
        for (id, paths) in self.published_by_id.iter() {
            for path in paths.iter() {
                match self.published_by_path.get(path) {
                    None => panic!(
                        "path {} in published_by_id but not in published_by_path",
                        path
                    ),
                    Some(pubs) => {
                        if !pubs.into_iter().any(|a| a == id) {
                            panic!(
                                "path {} in {:?} published_by_id, but {:?} not present in pubs",
                                path, pubs, id
                            )
                        }
                    }
                }
            }
        }
    }
}
