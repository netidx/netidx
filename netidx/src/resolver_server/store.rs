use super::{
    auth::{Permissions, UserInfo},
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
use poolshark::global::{GPooled, Pool};
use std::{
    clone::Clone,
    collections::{
        BTreeMap,
        Bound::{self, Excluded, Included, Unbounded},
        hash_map::Entry,
    },
    convert::AsRef,
    hash::Hash,
    iter::{self, FromIterator},
    net::SocketAddr,
    sync::{Arc, LazyLock},
};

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
    // CR claude for claude: [bug/low] Turns / into //, so list("/") leaves out names that
    // start with a character below /, such as /-x and /.x. Test:
    // the_root_lists_every_name. Fix (tried): treat the root apart. In 0.32.0.
    // (rv-server-19)
    use std::{cell::RefCell, fmt::Write};
    const MAX: usize = 8 * 1024;
    thread_local! {
        static TMP: RefCell<String> = RefCell::new(String::new());
    }
    TMP.with(|tmp| {
        let mut tmp = tmp.borrow_mut();
        tmp.clear();
        if tmp.capacity() > MAX {
            tmp.shrink_to(MAX)
        }
        write!(&mut *tmp, "{}/", p).unwrap();
        f(&*tmp)
    })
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
    // CR claude for claude: [bug/low] Path::dirname("/r") is None, so a table at the root
    // has no columns. Test: a_table_at_the_root_has_columns. Fix: treat None as /. In
    // 0.32.0. (rv-server-20)
    let name = Path::basename(path)?;
    let root = Path::dirname(Path::dirname(path)?)?;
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
    // CR claude for claude: [bug/high] The last child at or before the path is not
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
    let r = children
        .range::<str, (Bound<&str>, Bound<&str>)>((Unbounded, Included(path.as_ref())))
        .next_back();
    match r {
        None => None,
        Some((p, r)) if Path::is_parent(p, path) => Some(r.clone()),
        Some(_) => None,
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
    parent: Option<Referral>,
    children: BTreeMap<Path, Referral>,
    sets: HCSet<PublisherId>,
}

impl Store {
    pub(super) fn new(
        parent: Option<Referral>,
        children: BTreeMap<Path, Referral>,
    ) -> Self {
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
            parent,
            children,
            sets: HCSet::new(),
        };
        let children = t.children.keys().cloned().collect::<Vec<_>>();
        for child in children {
            // since we want child to be in levels as well as
            // dirname(child) we add a fake level below child. This
            // will never be seen, since all requests for any path
            // under child result in a referral, and anyway it won't
            // even be added anywhere.
            t.add_parents(child.append("z").as_ref());
        }
        t
    }

    /// Replace the referrals this store hands out.
    ///
    /// The parent is swapped whole — nothing structural depends on it, it is
    /// only consulted when deciding whether a path lives elsewhere. Children
    /// are matched by path and only their addresses are taken: the set of
    /// child paths is baked into `published_by_level` when the store is built,
    /// so adding or removing one still needs a restart.
    pub(super) fn set_referrals(
        &mut self,
        parent: Option<Referral>,
        children: &BTreeMap<Path, Referral>,
    ) {
        self.parent = parent;
        for (path, next) in children.iter() {
            if let Some(current) = self.children.get_mut(path) {
                current.ttl = next.ttl;
                current.addrs = next.addrs.clone();
            }
        }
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

    fn remove_parents(&mut self, mut p: &str) {
        let mut save = false;
        loop {
            let n = Path::levels(p);
            if !save {
                save = p == "/"
                    || self.published_by_path.contains_key(p)
                    || self.defaults.contains_key(p)
                    || self.children.contains_key(p)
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
                if let Some(cn) = m.get_mut(p) {
                    **cn += 1;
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

    fn add_parents(&mut self, mut p: &str) {
        loop {
            p = Path::dirname(p).unwrap_or("/");
            let n = Path::levels(p);
            let l = self.published_by_level.entry(n).or_insert_with(BTreeMap::new);
            match l.get_mut(p) {
                Some(cn) => {
                    **cn += 1;
                }
                None => {
                    l.insert(Path::from(String::from(p)), Z64(1));
                }
            }
            if p == "/" {
                break;
            }
        }
    }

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
            self.add_parents(path.as_ref());
            let n = Path::levels(path.as_ref());
            let cn = self
                .published_by_level
                .entry(n)
                .or_insert_with(BTreeMap::new)
                .entry(path.clone())
                .or_insert(Z64(0));
            **cn += 1;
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
            self.remove_parents(path.as_ref());
            let n = Path::levels(path.as_ref());
            let cn = self
                .published_by_level
                .entry(n)
                .or_insert_with(BTreeMap::new)
                .entry(path.clone())
                .or_insert(Z64(0));
            **cn += 1;
            // CR claude for claude: [bug/high] This takes the path out of its level even
            // when there are paths below it, so list no longer shows it or a way down to
            // them. Always for a default publisher; for a value only when parent and
            // child share a shard. Tests:
            // a_default_going_away_leaves_the_paths_under_it_listed,
            // unpublishing_a_parent_keeps_it_listed_while_it_has_children. Fix (tried):
            // leave the level to add_parents and remove_parents. In 0.32.0.
            // (rv-server-09)
            if !self.published_by_path.contains_key(&path)
                && !self.defaults.contains_key(&path)
            {
                self.flags_by_path.remove(&path);
                if let Some(s) = self.published_by_level.get_mut(&n) {
                    s.remove(&path);
                };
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

    fn record_publisher(
        &self,
        sec: Option<(&SecCtxDataReadGuard, &UserInfo)>,
        publishers: &mut IntMap<PublisherId, Publisher>,
        id: &PublisherId,
    ) {
        publishers.entry(*id).or_insert_with(|| {
            let mut pb = (*self.publishers_by_id[id]).clone();
            if let Some((sec, uifo)) = sec {
                let secret = match sec {
                    SecCtxDataReadGuard::Anonymous => None,
                    SecCtxDataReadGuard::Local(sec) => sec.secret(id),
                    SecCtxDataReadGuard::Krb5(sec) => sec.secret(id),
                    SecCtxDataReadGuard::Tls(sec) => sec.secret(id),
                };
                let user_info = uifo.user_info.clone();
                if let (Some(secret), Some(mut user_info)) = (secret, user_info) {
                    let token = utils::make_sha3_token(
                        iter::once(&secret.to_be_bytes()[..])
                            .chain(iter::once(user_info.name.as_bytes()))
                            .chain(iter::once(user_info.primary_group.as_bytes()))
                            .chain(user_info.groups.iter().map(|s| s.as_bytes())),
                    );
                    user_info.token = token;
                    pb.user_info = Some(user_info);
                }
            }
            pb
        });
    }

    fn resolve_default(
        &self,
        sec: Option<(&SecCtxDataReadGuard, &UserInfo)>,
        publishers: &mut IntMap<PublisherId, Publisher>,
        path: &Path,
    ) -> (u32, GPooled<Vec<PublisherRef>>) {
        // CR claude for claude: [bug/high] The mistake in (rv-server-05), for default
        // publishers: /app does not answer for /app/x if /app-two is also a default, nor
        // for /app/b/x if /app/a is. Any publisher's default can hide another's. Tests:
        // a_default_publisher_answers_beside_a_nested_one,
        // a_default_beside_a_longer_name_still_answers,
        // a_default_holding_another_default_still_answers. See also (rv-pub-05). In
        // 0.32.0. (rv-server-08)
        let default = self
            .defaults
            .range::<str, (Bound<&str>, Bound<&str>)>((
                Unbounded,
                Included(path.as_ref()),
            ))
            .next_back();
        match default {
            None => (0, SIGNED_PUBS_POOL.take()),
            Some((p, ids)) if Path::is_parent(p, path) => {
                let mut pubs = SIGNED_PUBS_POOL.take();
                let refs = ids.into_iter().map(|id| {
                    self.record_publisher(sec, publishers, id);
                    PublisherRef { id: *id, token: Bytes::new() }
                });
                pubs.extend(refs);
                (self.get_flags(p.as_ref()), pubs)
            }
            Some(_) => (0, SIGNED_PUBS_POOL.take()),
        }
    }

    pub(super) fn resolve(
        &self,
        publishers: &mut IntMap<PublisherId, Publisher>,
        path: &Path,
    ) -> (u32, GPooled<Vec<PublisherRef>>) {
        let (flags, mut pubs) = self.resolve_default(None, publishers, path);
        let flags = match self.published_by_path.get(path.as_ref()) {
            None => flags,
            Some(ids) => {
                if pubs.len() == 0 {
                    pubs.extend(ids.into_iter().map(|id| {
                        self.record_publisher(None, publishers, id);
                        PublisherRef { id: *id, token: Bytes::new() }
                    }));
                    self.get_flags(path.as_ref())
                } else {
                    let mut by_id = BY_ID_POOL.take();
                    by_id.extend(pubs.drain(..).map(|r| (r.id, r)));
                    by_id.extend(ids.into_iter().map(|id| {
                        self.record_publisher(None, publishers, id);
                        (*id, PublisherRef { id: *id, token: Bytes::new() })
                    }));
                    pubs.extend(by_id.drain().map(|(_, r)| r));
                    self.get_flags(path.as_ref())
                }
            }
        };
        (flags, pubs)
    }

    pub(super) fn resolve_and_sign(
        &self,
        publishers: &mut IntMap<PublisherId, Publisher>,
        sec: &SecCtxDataReadGuard,
        uifo: &UserInfo,
        now: u64,
        perm: Permissions,
        path: &Path,
    ) -> (u32, GPooled<Vec<PublisherRef>>) {
        let sign = |id: PublisherId| {
            let secret = match sec {
                SecCtxDataReadGuard::Anonymous => None,
                SecCtxDataReadGuard::Local(sec) => sec.secret(&id),
                SecCtxDataReadGuard::Krb5(sec) => sec.secret(&id),
                SecCtxDataReadGuard::Tls(sec) => sec.secret(&id),
            };
            match secret {
                None => PublisherRef { id, token: Bytes::new() },
                Some(secret) => PublisherRef {
                    id,
                    token: utils::make_sha3_token([
                        &secret.to_be_bytes(),
                        &now.to_be_bytes()[..],
                        &perm.bits().to_be_bytes(),
                        path.as_bytes(),
                    ]),
                },
            }
        };
        let (flags, mut pubs) = self.resolve_default(Some((sec, uifo)), publishers, path);
        for i in 0..pubs.len() {
            pubs[i] = sign(pubs[i].id);
        }
        let flags = match self.published_by_path.get(&*path) {
            None => flags,
            Some(ids) => {
                if pubs.len() == 0 {
                    pubs.extend(ids.into_iter().map(|id| {
                        self.record_publisher(Some((sec, uifo)), publishers, id);
                        sign(*id)
                    }));
                    self.get_flags(&*path)
                } else {
                    let mut by_id = BY_ID_POOL.take();
                    by_id.extend(pubs.drain(..).map(|r| (r.id, r)));
                    by_id.extend(ids.into_iter().map(|id| {
                        self.record_publisher(Some((sec, uifo)), publishers, id);
                        (*id, sign(*id))
                    }));
                    pubs.extend(by_id.drain().map(|(_, r)| r));
                    self.get_flags(&*path)
                }
            }
        };
        (flags, pubs)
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
        let mut cur: Option<&str> = None;
        // CR claude for claude: [bug/medium] A glob whose base is under the previous
        // one's is skipped even if the previous one was shallower, so /a/* with /a/b/c/*
        // loses the second's matches, and other sets give a path twice. Tests:
        // a_glob_set_matches_what_its_globs_do,
        // a_glob_set_with_one_base_matches_what_its_globs_do,
        // a_glob_set_gives_each_path_once. Fix (tried): skip nothing and drop duplicates.
        // In 0.32.0. (rv-server-17)
        for glob in pat.iter() {
            if !cur.map(|p| Path::is_parent(p, glob.base())).unwrap_or(false) {
                let base = glob.base();
                let mut n = Path::levels(base) + 1;
                with_trailing(&*base, |tmp| {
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
                                        && !self.children.contains_key(dn)
                                        && (!pat.published_only()
                                            || self.published_by_path.contains_key(path))
                                    {
                                        paths.push(path.clone());
                                    }
                                }
                            }
                        }
                        n += 1;
                    }
                })
            }
            cur = Some(glob.base());
        }
        paths
    }

    pub(super) fn get_change_nr(&self, path: &Path) -> Z64 {
        // CR claude for claude: [bug/high] The number is dropped with the path and starts
        // at 1 again when the path comes back, and the client compares the sum over all
        // shards, so check_changed often says nothing changed when rows were replaced
        // (missed 80 of 100). Its docs promise that false means no change. Tests:
        // check_changed_hears_of_every_replaced_row,
        // check_changed_hears_of_a_replaced_path, a_change_number_is_not_used_again. Fix
        // (tried): one counter per shard that only goes up. In 0.32.0. (rv-server-07)
        // 2026-12-23 claude: Read, not tested: the numbers also start again when the
        // resolver restarts, so check_changed can miss a change across a restart.
        // Starting the counter from the clock would cover that.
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
