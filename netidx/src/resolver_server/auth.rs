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

/// What stands for a name in a [`Template`].
#[derive(Debug, Clone, Copy)]
enum Var {
    User,
    Group,
}

impl Var {
    fn as_str(self) -> &'static str {
        match self {
            Var::User => "$[user]",
            Var::Group => "$[group]",
        }
    }

    /// The name that turns `template` into `s` when it stands in for every variable.
    fn name_in<'a>(self, template: &str, s: &'a str) -> Option<&'a str> {
        let var = self.as_str();
        let rest = s.strip_prefix(template.split(var).next()?)?;
        let names = template.matches(var).count();
        let len = (s.len() + names * var.len())
            .checked_sub(template.len())?
            .checked_div(names)?;
        let name = rest.get(..len)?;
        let mut parts = template.split(var).skip(1);
        let left =
            parts.try_fold(rest, |s, part| s.strip_prefix(name)?.strip_prefix(part))?;
        left.is_empty().then_some(name)
    }
}

/// An entry for every path whose last part is `path` with a name in place of the
/// variable, and for whoever `entity` is with the same name in it.
#[derive(Debug)]
struct Template {
    var: Var,
    path: ArcStr,
    entity: ArcStr,
    permissions: Permissions,
}

impl Template {
    /// The names that turn `entity` into `user`, or into a group they are in.
    fn names<'a>(
        &'a self,
        user: &'a resolver::UserInfo,
    ) -> impl Iterator<Item = &'a str> {
        let (user, groups) = match self.var {
            Var::User => (Some(&user.name), None),
            Var::Group => (None, Some(groups(user))),
        };
        user.into_iter()
            .chain(groups.into_iter().flatten())
            .filter_map(|e| self.var.name_in(&self.entity, e))
    }

    /// Whether this is about `user` at a path that ends in `last`.
    fn applies_at(&self, last: &str, user: &resolver::UserInfo) -> bool {
        self.var
            .name_in(&self.path, last)
            .is_some_and(|name| self.names(user).any(|n| n == name))
    }

    /// Whether this is about `user` at any path. A name with a `/` in it gives none.
    fn applies(&self, user: &resolver::UserInfo) -> bool {
        self.names(user).any(|name| {
            let last = self.path.replace(self.var.as_str(), name);
            Path::basename(&last) == Some(&last)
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
    /// By the parent of the paths they are for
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
            let has = |var: Var| path.contains(var.as_str());
            let var = match (has(Var::User), has(Var::Group)) {
                (false, false) => None,
                (true, false) => Some(Var::User),
                (false, true) => Some(Var::Group),
                (true, true) => bail!("both $[user] and $[group] in {path}"),
            };
            if let Some(var) = var {
                let name = var.as_str();
                let parent = Path::dirname(&path).unwrap_or("/");
                let last = Path::basename(&path).unwrap_or("");
                if parent.contains(name) {
                    bail!("{name} is only allowed in the last part of a path: {path}")
                }
                let templates = templates.entry(Path::from_str(parent)).or_default();
                for (ent, perm) in tbl.iter() {
                    match var {
                        Var::User if ent != name => {
                            bail!("{path} may only have an entry for {name}, not {ent}")
                        }
                        Var::Group if !ent.contains(name) => {
                            bail!("{path} may only have entries with {name}, not {ent}")
                        }
                        Var::User | Var::Group => templates.push(Template {
                            var,
                            path: last.into(),
                            entity: ent.clone(),
                            permissions: Permissions::try_from(perm.as_str())?,
                        }),
                    }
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
            under(&self.templates, base_path).any(|(parent, templates)| {
                scope.contains(Path::levels(parent) + 1)
                    && templates.iter().any(|t| denies(&t.permissions) && t.applies(uifo))
            })
        };
        self.allowed(base_path, desired_rights, user)
            && !fixed()
            && !user.user_info.as_ref().is_some_and(by_template)
    }

    /// What the entries at `path` itself grant `user`, and what they deny them.
    fn entries(&self, path: &str, user: &UserInfo) -> (Permissions, Permissions) {
        let mut granted = Permissions::empty();
        let mut denied = Permissions::empty();
        let mut add = |p: Permissions| {
            if p.contains(Permissions::DENY) { denied |= p } else { granted |= p }
        };
        if let Some(set) = self.normal.get(path) {
            user.entities().filter_map(|e| set.get(e)).for_each(|p| add(*p))
        }
        if let Some(uifo) = &user.user_info
            && let Some(last) = Path::basename(path)
        {
            let parent = Path::dirname(path).unwrap_or("/");
            let templates = self.templates.get(parent).into_iter().flatten();
            templates
                .filter(|t| t.applies_at(last, uifo))
                .for_each(|t| add(t.permissions))
        }
        (granted, denied)
    }

    // CR claude for eric: [risk/medium] After a reload takes away the right to publish
    // /x, what is already published there is still served. The book says permission
    // changes apply live. Do you want existing paths withdrawn? Test, if so:
    // a_path_that_may_no_longer_be_published_is_not_served. I would withdraw them: a deny
    // that waits for the publisher to restart is easy to miss. (rv-server-28)
    pub(crate) fn permissions(&self, path: &str, user: &UserInfo) -> Permissions {
        Path::dirnames(path).fold(Permissions::empty(), |rights, path| {
            let (granted, denied) = self.entries(path, user);
            (rights | granted) & !denied
        })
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
