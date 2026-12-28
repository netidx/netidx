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
    cell::RefCell,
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
const MAX_ASKING: usize = 32;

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
        let _slot = self.slots.acquire().await?;
        loop {
            let flushes = {
                let cache = self.cache.lock();
                if let Some(ifo) = cache.user(user, self.timeout) {
                    return Ok(ifo);
                }
                cache.flushes
            };
            let (primary_group, groups) = self.mapper.groups(user).await?;
            let mut cache = self.cache.lock();
            // an answer from before a flush may be what the flush was for
            if cache.flushes == flushes {
                return Ok(cache.insert_user(resolver, user, primary_group, groups));
            }
        }
    }
}

fn subst(expr: &str, dst: &mut String, sub: &str) {
    dst.clear();
    for c in expr.chars() {
        if c == ']' {
            if dst.ends_with("$[group") {
                dst.replace_range(dst.len() - 7.., sub);
            } else {
                dst.push(c)
            }
        } else {
            dst.push(c);
        }
    }
}

thread_local! {
    static BUF: RefCell<String> = RefCell::new(String::new());
}

#[derive(Debug)]
pub(super) struct PMap {
    normal: BTreeMap<Path, IntMap<Entity, Permissions>>,
    user_dynamic: BTreeMap<Path, Permissions>,
    group_dynamic: BTreeMap<Path, Vec<(ArcStr, Permissions)>>,
}

impl PMap {
    pub(super) fn from_file(
        file: &config::PMap,
        db: &UserDb,
        root: &str,
        children: &BTreeMap<Path, Referral>,
    ) -> Result<Self> {
        let mut normal = BTreeMap::new();
        let mut user_dynamic = BTreeMap::new();
        let mut group_dynamic = BTreeMap::new();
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
            if path.contains("$[user]") && !path.ends_with("$[user]") {
                bail!("user dynamic permissions must end in $[user]")
            }
            if path.contains("$[group]") {
                match Path::basename(&path) {
                    None => bail!("$[group] with no parent"),
                    Some(ent) => {
                        if !ent.contains("$[group]") {
                            bail!(
                                "group dynamic permissions basename must contain $[group]"
                            )
                        }
                    }
                }
            }
            if path.ends_with("$[user]") {
                // CR claude for claude: [bug/low] Panics on an entry at the root,
                // /$[user] or /$[group] (also in CODE_REVIEW.md). Test:
                // a_user_dynamic_entry_at_the_root. Fix (tried): use / as the parent. In
                // 0.32.0. (rv-server-27)
                let path = Path::from(ArcStr::from(Path::dirname(&path).unwrap()));
                let mut dynamic = Permissions::empty();
                for (ent, perm) in tbl.iter() {
                    let p = Permissions::try_from(perm.as_str())?;
                    if ent == "$[user]" {
                        dynamic = p;
                    } else {
                        bail!(
                            "user dynamic permissions may only include the $[user] permission set"
                        )
                    }
                }
                user_dynamic.insert(path, dynamic);
            } else if path.ends_with("$[group]") {
                let path = Path::from(ArcStr::from(Path::dirname(&path).unwrap()));
                let mut dynamic = Vec::new();
                for (ent, perm) in tbl.iter() {
                    let p = Permissions::try_from(perm.as_str())?;
                    if ent.contains("$[group]") {
                        dynamic.push((ent.clone(), p));
                    } else {
                        bail!("group dynamic permissions may only contain .*$[group].*")
                    }
                }
                group_dynamic.insert(path, dynamic);
            } else {
                let mut entry = HashMap::default();
                for (ent, perm) in tbl.iter() {
                    let entity = if ent == "" { ANONYMOUS.id } else { db.entity(ent) };
                    entry.insert(entity, Permissions::try_from(perm.as_str())?);
                }
                normal.insert(path, entry);
            }
        }
        Ok(PMap { normal, user_dynamic, group_dynamic })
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

    // should only be used by list_matching
    pub(crate) fn allowed_in_scope(
        &self,
        base_path: &str,
        scope: &Scope,
        desired_rights: Permissions,
        user: &UserInfo,
    ) -> bool {
        let rights_at_base = self.permissions(base_path, user);
        let mut rights = rights_at_base;
        let mut iter = self.normal.range::<str, (Bound<&str>, Bound<&str>)>((
            Bound::Excluded(base_path),
            Bound::Unbounded,
        ));
        while let Some((path, set)) = iter.next() {
            // CR claude for claude: [bug/high] Stopping here skips denies further on.
            // Paths sort as plain strings, so /app-dev comes between /app and
            // /app/secret, and with any entry on /app-dev, list_matching("/app/**") shows
            // names under a denied /app/secret. An entry too deep for the scope ends the
            // loop the same way, and $[user] and $[group] entries are never looked at.
            // Tests: a_denied_subtree_is_not_listed_by_a_glob,
            // a_denied_path_is_not_listed_whatever_is_beside_it,
            // a_denied_path_is_not_listed_behind_a_deeper_one,
            // a_denied_user_dynamic_path_is_not_listed. Fix (tried for the first two):
            // continue. The dynamic entries need a check of their own. In 0.32.0.
            // (rv-server-03)
            if !Path::is_parent(base_path, path) || !scope.contains(Path::levels(&*path))
            {
                break;
            }
            let deny =
                user.entities().fold(Permissions::empty(), |dp, e| match set.get(e) {
                    None => dp,
                    Some(p) => {
                        if p.contains(Permissions::DENY) {
                            dp | *p
                        } else {
                            dp
                        }
                    }
                });
            rights &= !deny;
        }
        rights & desired_rights == desired_rights
    }

    // CR claude for eric: [risk/medium] After a reload takes away the right to publish
    // /x, what is already published there is still served. The book says permission
    // changes apply live. Do you want existing paths withdrawn? Test, if so:
    // a_path_that_may_no_longer_be_published_is_not_served. I would withdraw them: a deny
    // that waits for the publisher to restart is easy to miss. (rv-server-28)
    pub(crate) fn permissions(&self, path: &str, user: &UserInfo) -> Permissions {
        Path::dirnames(path).fold(Permissions::empty(), |p, s| {
            let (basename, dirname) = (Path::basename(s), Path::dirname(s));
            let uifo = user.user_info.as_ref();
            let p = {
                match (basename, dirname, uifo) {
                    (_, _, None) | (_, None, _) | (None, _, _) => p,
                    (Some(sub), Some(parent), Some(uifo)) => {
                        let p = match self.user_dynamic.get(parent) {
                            None => p,
                            Some(ud) if sub == uifo.name => {
                                if ud.contains(Permissions::DENY) {
                                    p & !*ud
                                } else {
                                    p | *ud
                                }
                            }
                            Some(_) => p,
                        };
                        // CR claude for claude: [bug/high] The entries are applied one at
                        // a time in HashMap order, so an allow after a deny gives the
                        // right back. Whether a deny holds changes from one start or
                        // reload to the next; the book says it always wins. Test:
                        // a_dynamic_deny_wins_every_time (allowed 86 times in 200). Fix
                        // (tried): collect the denies and apply them last, as for
                        // ordinary entries. In 0.32.0. (rv-server-04)
                        let p = match self.group_dynamic.get(parent) {
                            None => p,
                            Some(gd) => gd.iter().fold(p, |p, (expr, gd)| {
                                BUF.with(|buf| {
                                    let mut buf = buf.borrow_mut();
                                    subst(&expr, &mut *buf, sub);
                                    if uifo
                                        .groups
                                        .iter()
                                        .find(|g| &**buf == &**g)
                                        .is_some()
                                    {
                                        if gd.contains(Permissions::DENY) {
                                            p & !*gd
                                        } else {
                                            p | *gd
                                        }
                                    } else {
                                        p
                                    }
                                })
                            }),
                        };
                        p
                    }
                }
            };
            let p = match self.normal.get(s) {
                None => p,
                Some(set) => {
                    let init = (p, Permissions::empty());
                    let (ap, dp) =
                        user.entities().fold(init, |(ap, dp), e| match set.get(e) {
                            None => (ap, dp),
                            Some(p_) => {
                                if p_.contains(Permissions::DENY) {
                                    (ap, dp | *p_)
                                } else {
                                    (ap | *p_, dp)
                                }
                            }
                        });
                    ap & !dp
                }
            };
            p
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
