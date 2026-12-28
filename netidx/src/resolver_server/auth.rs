use super::config;
use crate::{
    os::Mapper,
    path::Path,
    protocol::{glob::Scope, resolver::Referral},
};
use ahash::AHashMap;
use anyhow::{Context, Error, Result, anyhow};
use arcstr::ArcStr;
use chrono::prelude::*;
use compact_str::format_compact;
use netidx_netproto::resolver;
use nohash::IntMap;
use parking_lot::Mutex;
use poolshark::local::LPooled;
use smallvec::SmallVec;
use std::{
    collections::{BTreeMap, Bound, HashMap},
    convert::TryFrom,
    iter,
    net::SocketAddr,
    sync::{Arc, LazyLock, Weak},
    time::Duration,
};
use tokio::{
    sync::{Mutex as AsyncMutex, Semaphore},
    time,
};

bitflags! {
    /// A set of resolver permission bits. Parse from the on-disk
    /// `!swlpd` string form via `Permissions::try_from(&str)`: `s`
    /// subscribe, `w` write, `l` list, `p` publish, `d`
    /// publish-default, and a leading `!` marks the entry as a deny
    /// mask. This is the single canonical parser for permission
    /// strings — config tooling validates by attempting this parse.
    #[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Permissions: u32 {
        const DENY             = 0x01;
        const SUBSCRIBE        = 0x02;
        const WRITE            = 0x04;
        const LIST             = 0x08;
        const PUBLISH          = 0x10;
        const PUBLISH_DEFAULT  = 0x20;
    }
}

impl TryFrom<&str> for Permissions {
    type Error = Error;

    fn try_from(s: &str) -> Result<Self> {
        let mut p = Permissions::empty();
        for (i, c) in s.chars().enumerate() {
            match c {
                '!' => {
                    if i == 0 {
                        p |= Permissions::DENY;
                    } else {
                        return Err(anyhow!("! may only be used as the first character"));
                    }
                }
                's' => {
                    p |= Permissions::SUBSCRIBE;
                }
                'w' => {
                    p |= Permissions::WRITE;
                }
                'l' => {
                    p |= Permissions::LIST;
                }
                'p' => {
                    p |= Permissions::PUBLISH;
                }
                'd' => {
                    p |= Permissions::PUBLISH_DEFAULT;
                }
                c => {
                    return Err(anyhow!(
                        "unrecognized permission bit {}, valid bits are !swlpd",
                        c
                    ));
                }
            }
        }
        Ok(p)
    }
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Entity(u32);

impl nohash::IsEnabled for Entity {}

#[derive(Debug, Clone, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct UserInfo {
    pub(crate) timestamp: DateTime<Utc>,
    pub(crate) id: Entity,
    pub(crate) primary_group: Entity,
    pub(crate) groups: Vec<Entity>,
    pub(crate) user_info: Option<resolver::UserInfo>,
}

impl UserInfo {
    fn entities(&self) -> impl Iterator<Item = &Entity> {
        iter::once(&self.id)
            .chain(iter::once(&self.primary_group))
            .chain(self.groups.iter())
    }
}

pub(crate) static ANONYMOUS: LazyLock<Arc<UserInfo>> = LazyLock::new(|| {
    Arc::new(UserInfo {
        timestamp: Utc::now(),
        id: Entity(0),
        primary_group: Entity(0),
        groups: vec![Entity(0)],
        user_info: None,
    })
});

/// How many users the mapper is asked about at once.
pub(super) const MAX_ASKING: usize = 32;

struct Cache {
    next: u32,
    names: IntMap<Entity, ArcStr>,
    entities: AHashMap<ArcStr, Entity>,
    users: AHashMap<ArcStr, Arc<UserInfo>>,
    flushes: u64,
    asking: AHashMap<ArcStr, Weak<AsyncMutex<()>>>,
}

impl Cache {
    fn entity(&mut self, name: &str) -> Entity {
        match self.entities.get(name) {
            Some(e) => *e,
            None => {
                let e = Entity(self.next);
                self.next += 1;
                let name = ArcStr::from(name);
                self.entities.insert(name.clone(), e);
                self.names.insert(e, name);
                e
            }
        }
    }

    fn user(&self, user: &str, timeout: chrono::Duration) -> Option<Arc<UserInfo>> {
        let ifo = self.users.get(user)?;
        // CR claude for claude: [risk/low] Wall clock time, so setting the clock
        // back keeps old groups for that much longer. Read, not tested. Fix: use
        // Instant for the age. (rv-server-31)
        (Utc::now() - ifo.timestamp < timeout).then(|| ifo.clone())
    }

    fn insert_user(
        &mut self,
        resolver: SocketAddr,
        user: &str,
        primary_group_s: ArcStr,
        groups_s: Vec<ArcStr>,
    ) -> Arc<UserInfo> {
        let primary_group = self.entity(&primary_group_s);
        let groups = groups_s.iter().map(|b| self.entity(b)).collect::<Vec<_>>();
        let id = self.entity(user);
        let ifo = Arc::new(UserInfo {
            timestamp: Utc::now(),
            id,
            primary_group,
            groups,
            user_info: Some(resolver::UserInfo {
                name: ArcStr::from(user),
                primary_group: primary_group_s,
                groups: groups_s.into(),
                resolver,
                token: bytes::Bytes::new(),
            }),
        });
        self.users.insert(self.names[&id].clone(), ifo.clone());
        ifo
    }

    /// Held by whoever is asking the mapper about `user`.
    fn asking(&mut self, user: &str) -> Arc<AsyncMutex<()>> {
        self.asking.retain(|_, a| a.strong_count() > 0);
        if let Some(a) = self.asking.get(user).and_then(Weak::upgrade) {
            return a;
        }
        let a = Arc::new(AsyncMutex::new(()));
        self.asking.insert(ArcStr::from(user), Arc::downgrade(&a));
        a
    }
}

pub(crate) struct UserDb {
    timeout: chrono::Duration,
    ask_timeout: Duration,
    mapper: Mapper,
    slots: Semaphore,
    cache: Mutex<Cache>,
}

impl UserDb {
    /// An answer from `mapper` is used for `timeout`, and a user it takes longer than
    /// `ask_timeout` to answer for is refused.
    pub(crate) fn new(
        timeout: chrono::Duration,
        ask_timeout: Duration,
        mapper: Mapper,
    ) -> UserDb {
        UserDb {
            timeout,
            ask_timeout,
            mapper,
            slots: Semaphore::new(MAX_ASKING),
            cache: Mutex::new(Cache {
                next: 1,
                names: HashMap::default(),
                entities: AHashMap::default(),
                users: AHashMap::default(),
                flushes: 0,
                asking: AHashMap::default(),
            }),
        }
    }

    /// Forget every cached group lookup, so the next query for each identity
    /// asks the mapper again.
    ///
    /// Only the lookups. `names`/`entities` are the interning tables, and the
    /// compiled [`PMap`] refers to entities by the `Entity` handed out from
    /// them — clearing those would not expire a cache, it would silently
    /// repoint every permission entry in the running server.
    // Portable; it is the *caller* that is unix-only, because the id-map
    // daemon that asks for a flush speaks over a unix socket.
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) fn flush(&self) {
        let mut cache = self.cache.lock();
        cache.users.clear();
        cache.flushes += 1;
    }

    fn entity(&self, name: &str) -> Entity {
        self.cache.lock().entity(name)
    }

    /// Who `user` is and which groups they are in. It is an error if the mapper can't
    /// say: an old answer is never used in its place.
    pub(crate) async fn ifo(
        &self,
        resolver: SocketAddr,
        user: Option<&str>,
    ) -> Result<Arc<UserInfo>> {
        let Some(user) = user else { return Ok(ANONYMOUS.clone()) };
        if let Some(ifo) = self.cache.lock().user(user, self.timeout) {
            return Ok(ifo);
        }
        time::timeout(self.ask_timeout, self.ask(resolver, user)).await.with_context(
            || format_compact!("the id map took too long to answer for {user:?}"),
        )?
    }

    async fn ask(&self, resolver: SocketAddr, user: &str) -> Result<Arc<UserInfo>> {
        let asking = self.cache.lock().asking(user);
        let _asking = asking.lock().await;
        if let Some(ifo) = self.cache.lock().user(user, self.timeout) {
            return Ok(ifo);
        }
        let _slot = self.slots.acquire().await?;
        loop {
            let flushes = self.cache.lock().flushes;
            let (primary_group, groups) = self.mapper.groups(user).await?;
            let mut cache = self.cache.lock();
            // an answer from before a flush may be what the flush was for
            if cache.flushes == flushes {
                return Ok(cache.insert_user(resolver, user, primary_group, groups));
            }
        }
    }
}

/// Every group `user` is in. An id map need not list the primary one with the others.
fn groups(user: &resolver::UserInfo) -> impl Iterator<Item = &ArcStr> {
    iter::once(&user.primary_group).chain(&user.groups)
}

const USER: &str = "$[user]";
const GROUP: &str = "$[group]";

/// The name that gives `group` when it stands between every two of `texts`.
fn name_in<'a>(texts: &[ArcStr], group: &'a str) -> Option<&'a str> {
    let (first, texts) = texts.split_first()?;
    let rest = group.strip_prefix(first.as_str())?;
    let names = rest.len().checked_sub(texts.iter().map(|t| t.len()).sum())?;
    let name = rest.get(..names.checked_div(texts.len())?)?;
    let left = texts
        .iter()
        .try_fold(rest, |s, t| s.strip_prefix(name)?.strip_prefix(t.as_str()))?;
    left.is_empty().then_some(name)
}

#[derive(Debug)]
enum Piece {
    Text(ArcStr),
    User,
    Group,
}

impl Piece {
    fn split(path: &str) -> Vec<Piece> {
        let mut pieces = vec![];
        for (i, s) in path.split(USER).enumerate() {
            if i > 0 {
                pieces.push(Piece::User)
            }
            for (i, s) in s.split(GROUP).enumerate() {
                if i > 0 {
                    pieces.push(Piece::Group)
                }
                pieces.push(Piece::Text(s.into()))
            }
        }
        pieces
    }
}

/// An entry for every path that `path` gives with names in place of its variables. The
/// names are escaped, so each stays within its part of the path.
#[derive(Debug)]
struct Template {
    path: Vec<Piece>,
    levels: usize,
    /// What is around each `$[group]` in the name of the groups it is for, or None if
    /// `path` has no `$[group]` and it is for the user
    group: Option<Vec<ArcStr>>,
    permissions: Permissions,
}

impl Template {
    // CR gemini for claude: [bug/low] Three minor edge cases in PMap templates:
    // (1) If a template path has an odd number of literal backslashes right before
    // $[user] or $[group] (e.g. r"/team/x\$[user]") and the escaped name starts with
    // `\/` (e.g. "/bob"), concatenation produces r"/team/x\\/bob" (one extra level vs
    // Template::levels), so PMap::permissions skips it (t.levels != level) while
    // PMap::allowed_in_scope(r"/team/x\\", Subtree, ..) sees Path::is_parent = true and
    // denies. (2) Template::any rejects an empty user.name even for $[group]-only
    // templates that do not use $[user]. (3) PMap::allowed_in_scope visits base_path in
    // both Path::dirnames(base_path) and under(&self.templates, base_path)
    // (Bound::Included), evaluating templates keyed at base_path twice. (rv-server-42)
    /// Whether `f` holds for the escaped name of `user` and that of one of the groups this
    /// is for, which is empty if it is for the user.
    fn any(&self, user: &resolver::UserInfo, f: impl Fn(&str, &str) -> bool) -> bool {
        let name = Path::escape(&user.name);
        !name.is_empty()
            && match &self.group {
                None => f(&name, ""),
                Some(texts) => groups(user)
                    .filter_map(|g| name_in(texts, g))
                    .any(|g| !g.is_empty() && f(&name, &Path::escape(g))),
            }
    }

    fn pieces<'a>(
        &'a self,
        user: &'a str,
        group: &'a str,
    ) -> impl Iterator<Item = &'a str> {
        self.path.iter().map(move |piece| match piece {
            Piece::Text(s) => s,
            Piece::User => user,
            Piece::Group => group,
        })
    }

    fn applies_at(&self, path: &str, user: &resolver::UserInfo) -> bool {
        self.any(user, |user, group| {
            let mut pieces = self.pieces(user, group);
            pieces.try_fold(path, |rest, s| rest.strip_prefix(s)) == Some("")
        })
    }

    fn applies_under(&self, base: &str, user: &resolver::UserInfo) -> bool {
        self.any(user, |user, group| {
            let mut path: LPooled<String> = LPooled::take();
            path.extend(self.pieces(user, group));
            Path::is_parent(base, path.as_str())
        })
    }
}

/// The entries of `map` at `base` and under it.
fn under<'a, T>(
    map: &'a BTreeMap<Path, T>,
    base: &'a str,
) -> impl Iterator<Item = (&'a Path, &'a T)> {
    map.range::<str, _>((Bound::Included(base), Bound::Unbounded))
        .take_while(move |(path, _)| path.starts_with(base))
        .filter(move |(path, _)| Path::is_parent(base, path))
}

#[derive(Debug)]
pub(super) struct PMap {
    normal: BTreeMap<Path, IntMap<Entity, Permissions>>,
    /// By the last parent of their paths that has no variable in it
    templates: BTreeMap<Path, Vec<Template>>,
}

impl PMap {
    pub(super) fn from_file(
        file: &config::PMap,
        db: &UserDb,
        root: &str,
        children: &BTreeMap<Path, Referral>,
    ) -> Result<Self> {
        let mut normal = BTreeMap::new();
        let mut templates: BTreeMap<Path, Vec<Template>> = BTreeMap::new();
        for (path, tbl) in file.0.iter() {
            let path = Path::from(path);
            if !Path::is_parent(root, &path) {
                bail!("permission entry for parent: {}, entry: {}", root, path)
            }
            for child in children.keys() {
                if Path::is_parent(child, &path) {
                    bail!("permission entry for child: {}, entry: {}", child, path)
                }
            }
            let variable = [USER, GROUP].into_iter().filter_map(|v| path.find(v)).min();
            if let Some(i) = variable {
                let parent = Path::from_str(Path::dirname(&path[..i]).unwrap_or("/"));
                let templates = templates.entry(parent).or_default();
                for (ent, perm) in tbl.iter() {
                    let group = if path.contains(GROUP) {
                        if !ent.contains(GROUP) || ent.contains(USER) {
                            bail!("{path} is for groups with {GROUP} in them, not {ent}")
                        }
                        Some(ent.split(GROUP).map(ArcStr::from).collect())
                    } else {
                        if ent != USER {
                            bail!("{path} is only for {USER}, not {ent}")
                        }
                        None
                    };
                    templates.push(Template {
                        path: Piece::split(&path),
                        levels: Path::dirnames(&path).skip(1).count(),
                        group,
                        permissions: Permissions::try_from(perm.as_str())?,
                    })
                }
            } else {
                let mut entry = HashMap::default();
                for (ent, perm) in tbl.iter() {
                    let entity = if ent == "" { ANONYMOUS.id } else { db.entity(ent) };
                    entry.insert(entity, Permissions::try_from(perm.as_str())?);
                }
                normal.insert(path, entry);
            }
        }
        Ok(PMap { normal, templates })
    }

    pub(crate) fn allowed(
        &self,
        path: &str,
        desired_rights: Permissions,
        user: &UserInfo,
    ) -> bool {
        let actual_rights = self.permissions(path, user);
        actual_rights & desired_rights == desired_rights
    }

    /// True if `user` has `desired_rights` to `base_path` and to every path under it in
    /// `scope`.
    pub(crate) fn allowed_in_scope(
        &self,
        base_path: &str,
        scope: &Scope,
        desired_rights: Permissions,
        user: &UserInfo,
    ) -> bool {
        let denies = |p: &Permissions| {
            p.contains(Permissions::DENY) && p.intersects(desired_rights)
        };
        let fixed = || {
            under(&self.normal, base_path).any(|(path, set)| {
                scope.contains(Path::levels(path))
                    && user.entities().filter_map(|e| set.get(e)).any(denies)
            })
        };
        let by_template = |uifo: &resolver::UserInfo| {
            let above = Path::dirnames(base_path).filter_map(|p| self.templates.get(p));
            let below = under(&self.templates, base_path).map(|(_, templates)| templates);
            above.chain(below).flatten().any(|t| {
                denies(&t.permissions)
                    && scope.contains(t.levels)
                    && t.applies_under(base_path, uifo)
            })
        };
        self.allowed(base_path, desired_rights, user)
            && !fixed()
            && !user.user_info.as_ref().is_some_and(by_template)
    }

    pub(crate) fn permissions(&self, path: &str, user: &UserInfo) -> Permissions {
        let mut rights = Permissions::empty();
        // those kept under a parent of the path being looked at
        let mut templates: SmallVec<[&[Template]; 8]> = SmallVec::new();
        for (level, path) in Path::dirnames(path).enumerate() {
            let mut granted = Permissions::empty();
            let mut denied = Permissions::empty();
            let mut add = |p: Permissions| {
                if p.contains(Permissions::DENY) { denied |= p } else { granted |= p }
            };
            if let Some(set) = self.normal.get(path) {
                user.entities().filter_map(|e| set.get(e)).for_each(|p| add(*p))
            }
            if let Some(uifo) = &user.user_info {
                let templates = templates.iter().copied().flatten();
                templates
                    .filter(|t| t.levels == level && t.applies_at(path, uifo))
                    .for_each(|t| add(t.permissions))
            }
            rights = (rights | granted) & !denied;
            templates.extend(self.templates.get(path).map(|t| t.as_slice()))
        }
        rights
    }
}

#[cfg(test)]
mod tests {
    use super::Permissions;

    #[test]
    fn parses_canonical_alphabet() {
        for s in ["s", "w", "l", "p", "d", "swlpd", "!swlpd", "sw", "lpd"] {
            assert!(Permissions::try_from(s).is_ok(), "should accept {s}");
        }
    }

    #[test]
    fn rejects_unknown_bits() {
        for s in ["x", "swx", "S", "1"] {
            assert!(Permissions::try_from(s).is_err(), "should reject {s}");
        }
    }

    #[test]
    fn rejects_misplaced_bang() {
        assert!(Permissions::try_from("s!w").is_err());
        assert!(Permissions::try_from("sw!").is_err());
    }

    #[test]
    fn leading_bang_sets_deny() {
        let p = Permissions::try_from("!swlpd").unwrap();
        assert!(p.contains(Permissions::DENY));
        let p = Permissions::try_from("swlpd").unwrap();
        assert!(!p.contains(Permissions::DENY));
    }
}
