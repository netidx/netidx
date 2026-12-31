//! Random abuse of the resolver client and server.
//!
//! A [`Plan`] is made from a seed: a tree of resolver clusters, the changes that
//! will be made to it, and what is done meanwhile. Several writers publish,
//! unpublish, give up and overlap; resolvers stop, start, are cut off, answer
//! late, and are restarted into the changed tree one at a time; clients keep
//! configs from before the changes. [`Domain`] carries the plan out beside a
//! model of what each running resolver was told, and every [`Op::Check`] asks
//! every resolver and every reader for every path and compares.
//!
//! The same seed makes the same plan, but not the same timing.
//!
//! ```text
//! NETIDX_HAMMER=0..500 cargo test -p netidx --lib hammer      # which seeds
//! NETIDX_HAMMER=7..8 NETIDX_HAMMER_SHRINK=1 cargo test ..     # fewest steps
//! ```

use super::*;
use crate::{
    publisher::{PublishError, PublishErrors},
    resolver_client::{Glob, GlobSet, PublisherKey, WriteEvent},
};
use anyhow::{Result, anyhow, bail};
use arcstr::ArcStr;
use futures::{channel::mpsc::UnboundedReceiver, prelude::*, stream};
use netidx_netproto::resolver::{FromWrite, ToWrite};
use parking_lot::Mutex;
use poolshark::global::GPooled;
use rand::{RngExt, SeedableRng, rngs::StdRng, seq::IndexedRandom};
use std::{
    collections::{BTreeMap, VecDeque},
    env, fmt,
    ops::Range,
    sync::LazyLock,
};
use tokio::task::JoinSet;

pub(crate) const MOUNTS: [&str; 5] = ["/", "/a", "/a/b", "/a/b/c", "/d"];
pub(crate) const DIRS: [&str; 5] = ["/t", "/a", "/a/b", "/a/b/c", "/d"];
pub(crate) const MAX_HOSTS: usize = 8;
pub(crate) const WRITERS: usize = 3;
const READERS: usize = 4;
const STEPS: usize = 40;

/// What the plans may do. A thing that runs into an open bug is off until the
/// bug is fixed.
struct Allow {
    /// asking a reader to list what is under a path that was itself published
    /// (rv-server-09)
    list_under: bool,
    /// a resolver that accepts connections and never answers (rv-client-09)
    hang: bool,
}

static ALLOW: LazyLock<Allow> = LazyLock::new(|| {
    let on = |s: &str| env::var("NETIDX_HAMMER_ALLOW").is_ok_and(|v| v.contains(s));
    Allow { list_under: on("list_under"), hang: on("hang") }
});

pub(crate) struct Name {
    pub(crate) path: Path,
    /// the only writer that publishes it, which may then change its flags
    pub(crate) only: Option<usize>,
    pub(crate) flags: u32,
    /// it may be a default publisher's base
    pub(crate) base: bool,
    /// the default base it is, or is under
    pub(crate) under: Option<usize>,
}

impl Name {
    fn listed(&self) -> bool {
        self.base || self.under.is_none() || ALLOW.list_under
    }
}

pub(crate) static NAMES: LazyLock<Vec<Name>> = LazyLock::new(|| {
    let mut names = vec![];
    for (i, dir) in DIRS.iter().enumerate() {
        let base = names.len() + 3;
        for leaf in ["0", "1", "only", "v", "v/0", "v/1"] {
            names.push(Name {
                path: p(&format!("{dir}/{leaf}")),
                only: (leaf == "only").then_some(i % WRITERS),
                flags: names.len() as u32 % 3 + 1,
                base: leaf == "v",
                under: leaf.starts_with('v').then_some(base),
            })
        }
    }
    names
});

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Cluster {
    pub(crate) mount: &'static str,
    pub(crate) hosts: Vec<usize>,
}

/// A tree of clusters. A cluster's parent is the nearest one mounted above it.
#[derive(Debug, Clone)]
pub(crate) struct Layout(pub(crate) Vec<Cluster>);

impl Layout {
    pub(crate) fn random(rng: &mut StdRng, hosts: &mut Range<usize>) -> Layout {
        let mut l = Layout(vec![]);
        l.mount(rng, "/", hosts);
        for _ in 0..rng.random_range(0..3) {
            if let Some(mount) = l.free_mount(rng) {
                l.mount(rng, mount, hosts)
            }
        }
        l
    }

    fn free_mount(&self, rng: &mut StdRng) -> Option<&'static str> {
        let free = |m: &&&str| self.0.iter().all(|c| c.mount != **m);
        MOUNTS.iter().filter(free).collect::<Vec<_>>().choose(rng).map(|m| **m)
    }

    fn mount(&mut self, rng: &mut StdRng, mount: &'static str, new: &mut Range<usize>) {
        let hosts: Vec<usize> = new.take(rng.random_range(1..3)).collect();
        if !hosts.is_empty() {
            self.0.push(Cluster { mount, hosts })
        }
    }

    /// A client goes on using a referral for as long as it lives. Writers find out
    /// from the parent that it has changed, and readers are left out ([`Plan::blind`]).
    pub(crate) fn changed(&self, rng: &mut StdRng, new: &mut Range<usize>) -> Layout {
        let mut l = self.clone();
        let i = rng.random_range(0..l.0.len());
        match rng.random_range(0..9) {
            0..=2 => {
                if let Some(mount) = l.free_mount(rng) {
                    l.mount(rng, mount, new)
                }
            }
            3 => l.0[i].hosts.extend(new.next()),
            4 if l.0[i].hosts.len() > 1 => {
                l.0[i].hosts.pop();
            }
            5 if i > 0 => {
                let gone = l.0.remove(i);
                let above = l.above(gone.mount).map(|c| c.mount);
                if rng.random()
                    && let Some(c) = l.0.iter_mut().find(|c| Some(c.mount) == above)
                {
                    c.hosts.extend(gone.hosts)
                }
            }
            6 if i > 0 => {
                let fresh: Vec<usize> = new.take(l.0[i].hosts.len()).collect();
                if !fresh.is_empty() {
                    l.0[i].hosts = fresh
                }
            }
            7 if l.0[i].hosts.len() > 1 => {
                if let Some(host) = new.next() {
                    let k = rng.random_range(0..l.0[i].hosts.len());
                    l.0[i].hosts[k] = host
                }
            }
            _ => {
                let mount = l.free_mount(rng);
                let from = l.0.iter_mut().find(|c| c.hosts.len() > 1);
                if let (Some(mount), Some(from)) = (mount, from) {
                    let hosts = vec![from.hosts.pop().unwrap()];
                    l.0.push(Cluster { mount, hosts })
                }
            }
        }
        l
    }

    pub(crate) fn above(&self, path: &str) -> Option<&Cluster> {
        self.0
            .iter()
            .filter(|c| c.mount != path && Path::is_parent(c.mount, path))
            .max_by_key(|c| Path::levels(c.mount))
    }

    pub(crate) fn of_host(&self, host: usize) -> Option<&Cluster> {
        self.0.iter().find(|c| c.hosts.contains(&host))
    }

    pub(crate) fn view(&self, host: usize) -> Option<View> {
        let c = self.of_host(host)?;
        let below = self.0.iter().filter(|b| self.above(b.mount) == Some(c));
        Some(View {
            cluster: c.clone(),
            parent: self.above(c.mount).map(|p| p.hosts.clone()),
            children: below.map(|b| (b.mount, b.hosts.clone())).collect(),
        })
    }
}

/// What a running resolver was told about the tree.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct View {
    pub(crate) cluster: Cluster,
    pub(crate) parent: Option<Vec<usize>>,
    pub(crate) children: BTreeMap<&'static str, Vec<usize>>,
}

impl View {
    /// The cluster this resolver refers `path` to, or `None` if it is ours.
    fn refers(&self, path: &Path) -> Option<&[usize]> {
        if !Path::is_parent(self.cluster.mount, path) {
            return self.parent.as_deref();
        }
        let child = self.children.iter().find(|(m, _)| Path::is_parent(**m, path));
        child.map(|(_, hosts)| &**hosts)
    }

    /// Take from `new` what a resolver takes without a restart.
    pub(crate) fn reload(&mut self, new: View) {
        self.parent = new.parent;
        for (mount, hosts) in new.children {
            self.children.entry(mount).and_modify(|h| *h = hosts);
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum What {
    Publish(Option<u32>),
    PublishDefault,
    Unpublish,
    UnpublishDefault,
}

#[derive(Clone, Copy)]
pub(crate) struct Item(pub(crate) What, pub(crate) usize);

impl fmt::Debug for Item {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} {}", self.0, NAMES[self.1].path)
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Wait {
    Reply,
    /// drop the call after this many milliseconds
    GiveUp(u64),
    /// go on to the next step while the call runs
    No,
}

#[derive(Debug, Clone)]
pub(crate) enum Op {
    Write(usize, Vec<Item>, Wait),
    Clear(usize),
    /// Look everything up, so the reader has referrals from this moment.
    Read(usize),
    Stop(usize),
    /// Start, or restart if the tree has changed since it was started.
    Start(usize),
    Reload(usize),
    Link(usize, Link),
    /// Answer this many milliseconds late.
    Delay(usize, u64),
    /// Go on to the next layout. No resolver knows of it until it is started
    /// again or reloaded.
    Change,
    /// Give a writer the present addresses of its cluster.
    Configure(usize),
    Sleep(u64),
    Check,
}

#[derive(Debug, Clone)]
pub(crate) struct Plan {
    pub(crate) seed: u64,
    pub(crate) referral_ttl: Option<u16>,
    pub(crate) layouts: Vec<Layout>,
    /// which cluster each client is configured for, of those there are when it
    /// first does something
    pub(crate) writers: [usize; WRITERS],
    /// the same for readers, and how many layouts their config is behind
    pub(crate) readers: [(usize, usize); READERS],
    pub(crate) ops: Vec<Op>,
    /// a resolver that doesn't come back once the others have the last layout
    pub(crate) lost: Option<usize>,
    /// the resolvers of a cluster that is removed go on running
    pub(crate) kept: bool,
    /// newly started resolvers refuse reads for one writer ttl
    pub(crate) delay_reads: bool,
}

impl Plan {
    /// Referrals outlive the plan.
    fn forever(&self) -> bool {
        self.referral_ttl.is_none_or(|ttl| ttl > 1)
    }

    /// Readers may go on using a referral to a cluster that has changed.
    fn blind(&self) -> bool {
        self.forever()
            && self.layouts.windows(2).any(|w| w[0].0.iter().any(|c| !w[1].0.contains(c)))
    }

    pub(crate) fn new(seed: u64) -> Plan {
        let mut rng = StdRng::seed_from_u64(seed);
        let rng = &mut rng;
        let mut hosts = 0..MAX_HOSTS;
        let forever = rng.random_bool(0.5);
        let mut layouts = vec![Layout::random(rng, &mut hosts)];
        for _ in 0..rng.random_range(1..4) {
            let next = layouts.last().unwrap().changed(rng, &mut hosts);
            layouts.push(next)
        }
        let mut ops: Vec<Op> = (0..MAX_HOSTS)
            .filter(|_| rng.random_range(0..4) > 0)
            .map(Op::Start)
            .collect();
        ops.extend((0..STEPS).map(|_| Self::op(rng)));
        for _ in 1..layouts.len() {
            ops.insert(rng.random_range(MAX_HOSTS..ops.len()), Op::Change)
        }
        for _ in 0..2 {
            ops.insert(rng.random_range(MAX_HOSTS..ops.len()), Op::Check)
        }
        let writers = std::array::from_fn(|_| rng.random_range(0..12));
        let readers =
            std::array::from_fn(|_| (rng.random_range(0..12), rng.random_range(0..3)));
        let last = layouts.last().unwrap().0.iter().filter(|c| c.hosts.len() > 1);
        let last: Vec<usize> = last.flat_map(|c| c.hosts.iter().copied()).collect();
        let lost = last.choose(rng).copied().filter(|_| rng.random());
        Plan {
            lost,
            kept: rng.random(),
            delay_reads: rng.random(),
            seed,
            referral_ttl: Some(if forever { 3600 } else { 1 }),
            layouts,
            writers,
            readers,
            ops,
        }
    }

    fn op(rng: &mut StdRng) -> Op {
        let host = rng.random_range(0..MAX_HOSTS);
        let writer = rng.random_range(0..WRITERS);
        match rng.random_range(0..100) {
            0..=44 => {
                let batch = (0..rng.random_range(1..6))
                    .map(|_| Self::item(rng, writer))
                    .collect();
                let wait = match rng.random_range(0..6) {
                    0..=2 => Wait::Reply,
                    3 => Wait::GiveUp(rng.random_range(0..15)),
                    _ => Wait::No,
                };
                Op::Write(writer, batch, wait)
            }
            45..=46 => Op::Clear(writer),
            47..=52 => Op::Read(rng.random_range(0..READERS)),
            53..=61 => Op::Stop(host),
            62..=75 => Op::Start(host),
            76..=79 => Op::Reload(host),
            80..=82 => Op::Link(host, Link::Cut),
            83 if ALLOW.hang => Op::Link(host, Link::Frozen),
            83..=87 => Op::Link(host, Link::Up),
            88..=91 => Op::Delay(host, *[0, 1, 5, 30].choose(rng).unwrap()),
            92..=94 => Op::Configure(writer),
            _ => Op::Sleep(rng.random_range(1..80)),
        }
    }

    fn item(rng: &mut StdRng, writer: usize) -> Item {
        let i = rng.random_range(0..NAMES.len());
        let name = &NAMES[i];
        let publish = rng.random_range(0..3) > 0;
        let what = match (name.base && rng.random(), publish) {
            (true, true) => What::PublishDefault,
            (true, false) => What::UnpublishDefault,
            (false, false) => What::Unpublish,
            (false, true) => match name.only {
                None => What::Publish(Some(name.flags)),
                Some(_) => {
                    What::Publish(rng.random::<bool>().then(|| rng.random_range(1..9)))
                }
            },
        };
        match name.only {
            Some(only) if only != writer => Self::item(rng, writer),
            None | Some(_) => Item(what, i),
        }
    }
}

struct Host {
    port: u16,
    /// the address everyone but the checks knows it by
    proxy: Proxy,
    link: Link,
    up: Option<(Server, View)>,
    /// where a reload changed what it refers to since it started; "/" is its parent
    reloaded: Vec<&'static str>,
}

struct Writer {
    w: ResolverWrite,
    us: SocketAddr,
    config: std::path::PathBuf,
    cluster: Cluster,
    /// what it publishes, and with what flags
    values: BTreeMap<usize, u32>,
    defaults: BTreeSet<usize>,
    events: UnboundedReceiver<GPooled<Vec<WriteEvent>>>,
    told: BTreeMap<Path, PublishErrors>,
}

struct Found {
    by: BTreeSet<SocketAddr>,
    flags: u32,
}

/// Who should be found at a path.
struct Expected {
    must: BTreeSet<SocketAddr>,
    may: BTreeSet<SocketAddr>,
    flags: Option<u32>,
}

struct Domain {
    plan: Plan,
    now: usize,
    hosts: Vec<Host>,
    /// every view that any resolver has had
    views: Vec<View>,
    writers: [Option<Writer>; WRITERS],
    readers: [Option<(ResolverRead, Cluster)>; READERS],
    running: JoinSet<()>,
    dir: tempfile::TempDir,
}

type Look = Vec<std::result::Result<Found, ArcStr>>;

/// Look up every name. A cluster that is down fails all of a batch, so each
/// directory, which is always in one cluster, has its own.
async fn look(r: &ResolverRead) -> Look {
    let dir = |names: &'static [Name]| async move {
        let paths = names.iter().map(|n| n.path.clone());
        let failed = |e: &dyn fmt::Display| {
            let e = ArcStr::from(format!("{e:#}"));
            names.iter().map(|_| Err(e.clone())).collect::<Look>()
        };
        match time::timeout(Duration::from_secs(3), r.resolve(paths)).await {
            Err(e) => failed(&e),
            Ok(Err(e)) => failed(&e),
            Ok(Ok((publishers, mut found))) => {
                let found = found.drain(..).map(|r| {
                    let r = r.map_err(|e| ArcStr::from(format!("{e:#}")))?;
                    let by = r
                        .publishers
                        .iter()
                        .map(|p| publishers[&PublisherKey::new(r.resolver, p.id)].addr);
                    Ok(Found { by: by.collect(), flags: r.flags })
                });
                found.collect()
            }
        }
    };
    let dirs = NAMES.chunks(NAMES.len() / DIRS.len()).map(dir);
    future::join_all(dirs).await.into_iter().flatten().collect()
}

async fn list(r: &ResolverRead) -> Result<BTreeSet<Path>> {
    let all = GlobSet::new(true, iter::once(Glob::new(literal!("/**"))?))?;
    let batches = time::timeout(Duration::from_secs(3), r.list_matching(&all)).await??;
    let ours = |path: &&Path| NAMES.iter().any(|n| n.path == **path && n.listed());
    Ok(batches.iter().flat_map(|b| b.iter()).filter(ours).cloned().collect())
}

/// Ports of finished runs, and when they can be used again. `free_port` keeps a
/// port until the process exits, so long tests would run out, but the clients of
/// a run can go on trying its addresses for a while after they are dropped.
static PORTS: Mutex<VecDeque<(time::Instant, u16)>> = Mutex::new(VecDeque::new());

fn port() -> u16 {
    let old = PORTS.lock().pop_front_if(|(when, _)| *when <= time::Instant::now());
    old.map(|(_, port)| port).unwrap_or_else(free_port)
}

impl Domain {
    async fn new(plan: Plan) -> Domain {
        let mut hosts = vec![];
        for _ in 0..MAX_HOSTS {
            let port = port();
            let proxy = Proxy::at(addr(self::port()), addr(port)).await;
            hosts.push(Host { port, proxy, link: Link::Up, up: None, reloaded: vec![] })
        }
        Domain {
            plan,
            now: 0,
            hosts,
            views: vec![],
            writers: std::array::from_fn(|_| None),
            readers: std::array::from_fn(|_| None),
            running: JoinSet::new(),
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn layout(&self) -> &Layout {
        &self.plan.layouts[self.now]
    }

    fn addrs(&self, hosts: &[usize]) -> Vec<SocketAddr> {
        hosts.iter().map(|h| self.hosts[*h].proxy.addr).collect()
    }

    fn server_cfg(&self, view: &View) -> sfile::Config {
        let ports: Vec<u16> =
            view.cluster.hosts.iter().map(|h| self.hosts[*h].port).collect();
        let refer = |path: &str, hosts: &[usize]| sfile::Referral {
            path: ArcStr::from(path),
            ttl: self.plan.referral_ttl,
            addrs: self
                .addrs(hosts)
                .into_iter()
                .map(|a| (a, sfile::RefAuth::Anonymous))
                .collect(),
        };
        let parent = view.parent.as_ref().map(|hosts| refer(view.cluster.mount, hosts));
        let children = view.children.iter().map(|(m, hosts)| refer(m, hosts)).collect();
        let ttl = if self.plan.delay_reads { 4 } else { 120 };
        cfg_with(&ports, ttl, parent, children)
    }

    fn client_cfg(&self, cluster: &Cluster) -> cfile::Config {
        let mut cfg = client_cfg_file(&self.addrs(&cluster.hosts));
        cfg.base = cluster.mount.into();
        cfg
    }

    async fn start(&mut self, host: usize) {
        let Some(view) = self.layout().view(host) else { return };
        if self.hosts[host].up.as_ref().is_some_and(|(_, v)| *v == view) {
            return;
        }
        self.hosts[host].up = None;
        let id = view.cluster.hosts.iter().position(|h| *h == host).unwrap();
        let server = start_with(self.server_cfg(&view), self.plan.delay_reads, id).await;
        self.views.push(view.clone());
        self.hosts[host].reloaded.clear();
        self.hosts[host].up = Some((server, view))
    }

    async fn reload(&mut self, host: usize) {
        let Some(new) = self.layout().view(host) else { return };
        let cfg = self.server_cfg(&new);
        let Host { up, reloaded, .. } = &mut self.hosts[host];
        if let Some((server, view)) = up
            && view.cluster == new.cluster
        {
            server.reload(&cfg).await.unwrap();
            if view.parent != new.parent {
                reloaded.push("/")
            }
            let differs = |m: &&str| view.children.get(*m) != new.children.get(*m);
            reloaded.extend(view.children.keys().copied().filter(differs));
            view.reload(new);
            self.views.push(view.clone())
        }
    }

    async fn link(&mut self, host: usize, link: Link) {
        let host = &mut self.hosts[host];
        host.link = link;
        host.proxy.set(link).await
    }

    async fn configure(&mut self, writer: usize) {
        let Some(w) = &self.writers[writer] else { return };
        let layout = self.layout();
        let same = layout.0.iter().find(|c| c.mount == w.cluster.mount);
        let cluster = match same {
            Some(c) => c.clone(),
            None => Cluster {
                mount: w.cluster.mount,
                hosts: layout.above(w.cluster.mount).unwrap().hosts.clone(),
            },
        };
        let cfg = self.client_cfg(&cluster);
        let w = self.writers[writer].as_mut().unwrap();
        if cluster != w.cluster {
            time::sleep(netidx_core::utils::FS_TIMESTAMP_SETTLE).await;
            let tmp = w.config.with_extension("tmp");
            std::fs::write(&tmp, serde_json::to_string(&cfg).unwrap()).unwrap();
            std::fs::rename(&tmp, &w.config).unwrap();
            w.cluster = cluster
        }
    }

    fn writer(&mut self, i: usize) -> &mut Writer {
        if self.writers[i].is_none() {
            let clusters = &self.layout().0;
            let cluster = clusters[self.plan.writers[i] % clusters.len()].clone();
            let config = self.dir.path().join(format!("{i}.json"));
            let cfg = self.client_cfg(&cluster);
            std::fs::write(&config, serde_json::to_string(&cfg).unwrap()).unwrap();
            let us = addr(i as u16 + 1);
            let w = ResolverWrite::new(
                ClientConfig::load(&config).unwrap(),
                DesiredAuth::Anonymous,
                us,
                PublisherPriority::Normal,
            )
            .unwrap();
            self.writers[i] = Some(Writer {
                us,
                config,
                cluster,
                values: BTreeMap::new(),
                defaults: BTreeSet::new(),
                events: w.events().unwrap(),
                told: BTreeMap::new(),
                w,
            })
        }
        self.writers[i].as_mut().unwrap()
    }

    async fn write(&mut self, i: usize, items: &[Item], wait: Wait) -> Result<()> {
        let writer = self.writer(i);
        let mut batch = GPooled::orphan(vec![]);
        let mut sent = vec![];
        for Item(what, n) in items.iter().copied() {
            let path = NAMES[n].path.clone();
            batch.push(match what {
                // a publisher publishes a path once, so it never does this
                What::Publish(None) if writer.values.contains_key(&n) => continue,
                What::Publish(flags) => {
                    writer.values.insert(n, flags.unwrap_or(0));
                    match flags {
                        None => ToWrite::Publish(path),
                        Some(flags) => ToWrite::PublishWithFlags(path, flags),
                    }
                }
                What::PublishDefault => {
                    writer.defaults.insert(n);
                    ToWrite::PublishDefaultWithFlags(path, NAMES[n].flags)
                }
                What::Unpublish => {
                    writer.values.remove(&n);
                    ToWrite::Unpublish(path)
                }
                What::UnpublishDefault => {
                    writer.defaults.remove(&n);
                    ToWrite::UnpublishDefault(path)
                }
            });
            sent.push(n)
        }
        let w = writer.w.clone();
        let mut call = Box::pin(async move { w.send(&batch).await });
        match wait {
            Wait::GiveUp(ms) => {
                let _ = time::timeout(Duration::from_millis(ms), call).await;
                Ok(())
            }
            Wait::No => {
                // the order of two calls is the order in which they are first polled
                if futures::poll!(&mut call).is_pending() {
                    self.running.spawn(async move {
                        let _ = call.await;
                    });
                }
                Ok(())
            }
            Wait::Reply => match time::timeout(Duration::from_secs(1), call).await {
                Err(_) | Ok(Err(_)) => Ok(()),
                Ok(Ok(replies)) => self.check_accepted(i, &sent, &replies).await,
            },
        }
    }

    /// A path a resolver has accepted can be found, though another member may
    /// first have it handed to another cluster.
    async fn check_accepted(
        &self,
        writer: usize,
        sent: &[usize],
        replies: &[FromWrite],
    ) -> Result<()> {
        let w = self.writers[writer].as_ref().unwrap();
        let accepted: BTreeSet<usize> = sent
            .iter()
            .zip(replies)
            .filter(|(n, r)| {
                **r == FromWrite::Published
                    && (w.values.contains_key(n) || w.defaults.contains(n))
                    && self.certain(w, &NAMES[**n].path)
            })
            .map(|(n, _)| *n)
            .collect();
        if accepted.is_empty() {
            return Ok(());
        }
        let deadline = time::Instant::now()
            + Duration::from_secs(if self.plan.delay_reads { 8 } else { 2 });
        loop {
            let up = self.hosts.iter().filter(|h| h.up.is_some());
            let all = future::join_all(up.map(|h| self.look_at(h))).await;
            let has = |look: &Look, n: usize| {
                look[n].as_ref().is_ok_and(|f| f.by.contains(&w.us))
            };
            let Some(n) = accepted.iter().find(|n| !all.iter().any(|l| has(l, **n)))
            else {
                break;
            };
            if time::Instant::now() > deadline {
                let name = &NAMES[*n].path;
                bail!("writer {writer} was told {name} is published, and no one has it")
            }
            time::sleep(Duration::from_millis(20)).await
        }
        Ok(())
    }

    async fn look_at(&self, host: &Host) -> Look {
        look(&reader(addr(host.port))).await
    }

    fn reachable(&self, host: usize) -> bool {
        self.hosts[host].up.is_some() && self.hosts[host].link == Link::Up
    }

    fn view(&self, host: usize) -> &View {
        &self.hosts[host].up.as_ref().unwrap().1
    }

    /// It is of a cluster that isn't in the tree any more.
    fn left_over(&self, host: usize) -> bool {
        let gone = |v: &View| self.layout().0.iter().all(|c| c.mount != v.cluster.mount);
        self.layout().of_host(host).is_none()
            && self.hosts[host].up.as_ref().is_some_and(|(_, v)| gone(v))
    }

    /// The same, and no resolver that is still in the tree refers to it.
    fn removed(&self, host: usize) -> bool {
        let refers = |h: usize| {
            let v = self.hosts[h].up.as_ref().map(|(_, v)| v);
            let to = v.map(|v| v.children.values().chain(&v.parent).flatten());
            to.is_some_and(|mut to| to.any(|h| *h == host))
        };
        self.left_over(host) && !(0..MAX_HOSTS).any(|h| !self.left_over(h) && refers(h))
    }

    /// The resolvers that would keep `path` themselves.
    fn owners(&self, path: &Path) -> BTreeSet<usize> {
        (0..MAX_HOSTS)
            .filter(|h| self.reachable(*h) && self.view(*h).refers(path).is_none())
            .filter(|h| !self.removed(*h))
            .collect()
    }

    /// The resolvers that keep `path`, following referrals from all of `from`,
    /// or `None` if some way leads nowhere, or if one has moved to another
    /// cluster and not all are there to ask.
    fn reached(
        &self,
        from: &[usize],
        path: &Path,
        hops: usize,
    ) -> Option<BTreeSet<usize>> {
        let hung = |h: &usize| self.hosts[*h].link == Link::Frozen;
        if hops > MOUNTS.len() || from.iter().any(hung) {
            return None;
        }
        let up = || from.iter().copied().filter(|h| self.reachable(*h));
        let gone = |h: &usize| !self.reachable(*h);
        let moved = |h: &usize| up().any(|u| !self.view(u).cluster.hosts.contains(h));
        if from.iter().any(|h| gone(h) && moved(h)) {
            return None;
        }
        let mut reached = BTreeSet::new();
        for h in up() {
            match self.view(h).refers(path) {
                None => drop(reached.insert(h)),
                Some(to) => reached.extend(self.reached(to, path, hops + 1)?),
            }
        }
        (!reached.is_empty()).then_some(reached)
    }

    /// A client may still have a referral to some of `owners` for which `differs`.
    fn outdated(
        &self,
        owners: &BTreeSet<usize>,
        differs: impl Fn(&BTreeSet<usize>) -> bool,
    ) -> bool {
        let sets = self.views.iter().flat_map(|v| v.children.values().chain(&v.parent));
        self.plan.forever()
            && sets
                .map(|hosts| hosts.iter().copied().collect())
                .any(|set: BTreeSet<usize>| !set.is_disjoint(owners) && differs(&set))
    }

    /// A resolver sends `path` elsewhere than when it started. A client with a referral
    /// that outlives the plan doesn't hear of that, since a reload keeps connections.
    fn unheard(&self, path: &Path) -> bool {
        let changed = |h: &Host| {
            h.up.as_ref().is_some_and(|(_, view)| {
                h.reloaded.iter().any(|m| match *m {
                    "/" => !Path::is_parent(view.cluster.mount, path),
                    child => Path::is_parent(child, path),
                })
            })
        };
        self.plan.forever() && self.hosts.iter().any(changed)
    }

    /// Every resolver that keeps `path` is one the writer is led to. While the
    /// tree is being changed it may not be, and then what is there is unknown. So
    /// it is while a cluster that `path` may have been handed to is down: it stays
    /// there until that cluster says otherwise. A member that has joined the
    /// writer's own cluster is one it hears of only from its config. One that has
    /// been told of a member that is to leave doesn't lead to it, though it has yet
    /// to leave.
    fn certain(&self, writer: &Writer, path: &Path) -> bool {
        let asked = |c: &&Cluster| {
            Path::is_parent(c.mount, path)
                || Path::is_parent(c.mount, writer.cluster.mount)
        };
        let up = |c: &Cluster| c.hosts.iter().any(|h| self.reachable(*h));
        let known = &writer.cluster.hosts;
        let joined = |h: &usize| {
            let hosts = &self.view(*h).cluster.hosts;
            !known.contains(h) && hosts.iter().any(|h| known.contains(h))
        };
        let owners = self.owners(path);
        let leaving = |h: &usize| {
            let mount = self.view(*h).cluster.mount;
            let told = self.hosts.iter().filter_map(|h| h.up.as_ref());
            let mut told = told.filter_map(|(_, v)| v.children.get(mount));
            told.any(|members| !members.contains(h))
        };
        !self.unheard(path)
            && !owners.iter().any(leaving)
            && !self.outdated(&owners, |set| {
                !set.is_superset(&owners) && !set.is_subset(&owners)
            })
            && self.layout().0.iter().filter(asked).all(up)
            && !owners.iter().any(joined)
            && self.reached(known, path, 0) == Some(owners)
    }

    fn expected(&self, n: usize) -> Expected {
        let name = &NAMES[n];
        let mut e = Expected { must: BTreeSet::new(), may: BTreeSet::new(), flags: None };
        let mut exact = None;
        for w in self.writers.iter().flatten() {
            let value = w.values.get(&n);
            let default = name.under.filter(|d| w.defaults.contains(d));
            exact = exact
                .or(value.copied())
                .or(default.filter(|d| *d == n).map(|_| name.flags));
            if value.is_some() || default.is_some() {
                e.may.insert(w.us);
            }
            if value.is_some() && self.certain(w, &name.path)
                || default.is_some_and(|d| self.certain(w, &NAMES[d].path))
            {
                e.must.insert(w.us);
            }
        }
        if e.must == e.may && !e.must.is_empty() {
            e.flags = exact.or(name.under.map(|d| NAMES[d].flags))
        }
        e
    }

    /// Compare what `who`, starting from any of `from`, found.
    fn compare(&self, wrong: &mut Vec<String>, who: &str, from: &[usize], look: &Look) {
        for (n, (name, found)) in NAMES.iter().zip(look).enumerate() {
            let path = &name.path;
            let leads = self.reached(from, path, 0).is_some();
            let found = match found {
                Ok(found) => found,
                Err(e) if leads => {
                    wrong.push(format!("{who} could not look up {path}: {e}"));
                    continue;
                }
                Err(_) => continue,
            };
            let e = self.expected(n);
            let stale: Vec<_> = found.by.difference(&e.may).collect();
            if !stale.is_empty() {
                wrong.push(format!("{who} still has {path} by {stale:?}"))
            }
            if leads {
                let missing: Vec<_> = e.must.difference(&found.by).collect();
                if !missing.is_empty() {
                    wrong.push(format!("{who} does not have {path} by {missing:?}"))
                } else if let Some(flags) = e.flags
                    && flags != found.flags
                {
                    let f = found.flags;
                    wrong.push(format!("{who} has {path} with flags {f}, not {flags}"))
                }
            }
        }
    }

    /// Every resolver there should be is running and can be reached.
    fn whole(&self) -> bool {
        self.layout().0.iter().flat_map(|c| &c.hosts).all(|h| self.reachable(*h))
    }

    async fn wrong(&mut self) -> Vec<String> {
        let mut wrong = vec![];
        let reachable: Vec<usize> =
            (0..MAX_HOSTS).filter(|h| self.reachable(*h) && !self.removed(*h)).collect();
        let looks = reachable.iter().map(|h| self.look_at(&self.hosts[*h]));
        for (h, found) in reachable.iter().zip(future::join_all(looks).await) {
            self.compare(&mut wrong, &format!("resolver {h}"), &[*h], &found)
        }
        let mut listed: Option<BTreeSet<Path>> = Some(BTreeSet::new());
        for (n, name) in NAMES.iter().enumerate() {
            let e = self.expected(n);
            if e.must != e.may || self.reached(&reachable, &name.path, 0).is_none() {
                listed = None
            } else if let Some(listed) = &mut listed
                && name.listed()
                && self.writers.iter().flatten().any(|w| w.values.contains_key(&n))
            {
                listed.insert(name.path.clone());
            }
        }
        if self.whole() && !self.plan.blind() {
            for (i, (r, cluster)) in self
                .readers
                .iter()
                .enumerate()
                .filter_map(|(i, r)| Some((i, r.as_ref()?)))
            {
                if !cluster.hosts.iter().any(|h| self.reachable(*h))
                    || cluster.hosts.iter().any(|h| self.removed(*h))
                {
                    continue;
                }
                // it may have kept a referral to any of them
                let who = format!("reader {i}, configured for {cluster:?},");
                self.compare(&mut wrong, &who, &reachable, &look(r).await);
                if let Some(want) = &listed {
                    match list(r).await {
                        Err(e) => wrong.push(format!("{who} could not list: {e:#}")),
                        Ok(got) if got == *want => (),
                        Ok(got) => {
                            let missing: Vec<_> = want.difference(&got).collect();
                            let stale: Vec<_> = got.difference(want).collect();
                            wrong.push(format!(
                                "{who} listed {stale:?} too, and not {missing:?}"
                            ))
                        }
                    }
                }
            }
        }
        self.check_told(&mut wrong);
        wrong
    }

    /// What the writers were told about what they publish.
    fn check_told(&mut self, wrong: &mut Vec<String>) {
        for w in self.writers.iter_mut().flatten() {
            while let Ok(mut batch) = w.events.try_recv() {
                for ev in batch.drain(..) {
                    w.told.insert(ev.path, ev.errors);
                }
            }
        }
        let settled = self.whole()
            && (0..MAX_HOSTS).all(|h| {
                self.hosts[h].up.as_ref().map(|(_, v)| v)
                    == self.layout().view(h).as_ref()
            });
        for (i, w) in self.writers.iter().enumerate() {
            let Some(w) = w else { continue };
            for n in w.values.keys().chain(&w.defaults) {
                let path = &NAMES[*n].path;
                let told = w.told.get(path).copied().unwrap_or_default();
                let owners = self.owners(path);
                let settled =
                    settled && !self.outdated(&owners, |set| !set.is_subset(&owners));
                if self.certain(w, path)
                    && (settled && !told.is_empty()
                        || told.0.contains(PublishError::NotPublished))
                {
                    wrong.push(format!("writer {i} is told {told} of {path}"))
                }
            }
        }
    }

    /// Give every writer a reason to talk to every cluster. Nothing is left behind, so
    /// that there can be clusters where a writer publishes nothing. With `delay_reads`
    /// heartbeats are every 2 s, and they have to be enough.
    async fn nudge(&self) {
        if self.plan.delay_reads {
            return;
        }
        let nudge = |w: &Writer, dir: &str| {
            let (path, w) = (p(&format!("{dir}/nudge")), w.w.clone());
            async move {
                let nudge = async {
                    let _ = w.publish([path.clone()]).await;
                    let _ = w.unpublish([path]).await;
                };
                let _ = time::timeout(Duration::from_secs(1), nudge).await;
            }
        };
        let writers = self.writers.iter().flatten();
        future::join_all(writers.flat_map(|w| DIRS.iter().map(move |d| nudge(w, d))))
            .await;
    }

    async fn check(&mut self) -> Result<()> {
        let deadline =
            time::Instant::now() + Duration::from_secs(if ALLOW.hang { 60 } else { 15 });
        loop {
            self.nudge().await;
            let wrong = self.wrong().await;
            if wrong.is_empty() {
                return Ok(());
            }
            if time::Instant::now() > deadline {
                bail!("{}", wrong.join("\n  "))
            }
            time::sleep(Duration::from_millis(250)).await
        }
    }

    async fn step(&mut self, op: Op) -> Result<()> {
        match op {
            Op::Write(w, batch, wait) => self.write(w, &batch, wait).await?,
            Op::Clear(w) => {
                let w = self.writer(w);
                w.values.clear();
                w.defaults.clear();
                let _ = time::timeout(Duration::from_secs(1), w.w.clear()).await;
            }
            Op::Read(i) => {
                if self.readers[i].is_none() {
                    let (cluster, behind) = self.plan.readers[i];
                    let clusters = &self.plan.layouts[self.now.saturating_sub(behind)].0;
                    let cluster = clusters[cluster % clusters.len()].clone();
                    let cfg = ClientConfig::from_file(self.client_cfg(&cluster)).unwrap();
                    let r = ResolverRead::new(cfg, DesiredAuth::Anonymous);
                    self.readers[i] = Some((r, cluster))
                }
                let (r, _) = self.readers[i].as_ref().unwrap();
                let _ = time::timeout(Duration::from_millis(500), look(r)).await;
            }
            Op::Stop(h) => self.hosts[h].up = None,
            Op::Start(h) => self.start(h).await,
            Op::Reload(h) => self.reload(h).await,
            Op::Link(h, link) => self.link(h, link).await,
            Op::Delay(h, ms) => self.hosts[h].proxy.delay(ms),
            Op::Change => self.now = (self.now + 1).min(self.plan.layouts.len() - 1),
            Op::Configure(w) => self.configure(w).await,
            Op::Sleep(ms) => time::sleep(Duration::from_millis(ms)).await,
            Op::Check => self.check().await?,
        }
        Ok(())
    }

    /// Finish the last change, and bring back all that was stopped or cut off.
    async fn settle(&mut self) {
        self.now = self.plan.layouts.len() - 1;
        for h in 0..MAX_HOSTS {
            self.link(h, Link::Up).await;
            if self.layout().of_host(h).is_none()
                && !(self.plan.kept && self.left_over(h))
            {
                self.hosts[h].up = None
            }
            if self.plan.lost != Some(h) {
                self.start(h).await
            }
        }
        if let Some(h) = self.plan.lost {
            self.nudge().await;
            time::sleep(Duration::from_secs(1)).await;
            self.hosts[h].up = None
        }
        for i in 0..WRITERS {
            if let Some(w) = &self.writers[i]
                && !NAMES.iter().all(|n| self.certain(w, &n.path))
            {
                self.configure(i).await
            }
        }
    }

    async fn run(mut self) -> Result<()> {
        let result = self.run_plan().await;
        let ports = self.hosts.iter().flat_map(|h| [h.port, h.proxy.addr.port()]);
        let when = time::Instant::now() + Duration::from_secs(60);
        PORTS.lock().extend(ports.map(|port| (when, port)));
        result
    }

    async fn run_plan(&mut self) -> Result<()> {
        for (i, op) in self.plan.ops.clone().into_iter().enumerate() {
            self.step(op).await.map_err(|e| anyhow!("at step {i}:\n  {e}"))?
        }
        self.settle().await;
        self.check().await.map_err(|e| anyhow!("at the end:\n  {e}"))?;
        time::sleep(Duration::from_millis(300)).await;
        match self.wrong().await {
            wrong if wrong.is_empty() => Ok(()),
            wrong => bail!("right, and then not:\n  {}", wrong.join("\n  ")),
        }
    }
}

struct Failure {
    plan: Plan,
    why: String,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Plan {
            seed,
            referral_ttl,
            layouts,
            writers,
            readers,
            ops,
            lost,
            kept,
            delay_reads,
        } = &self.plan;
        writeln!(
            f,
            "seed {seed}, referral ttl {referral_ttl:?}, delay_reads {delay_reads}, {}",
            self.why
        )?;
        for (i, l) in layouts.iter().enumerate() {
            let clusters = l.0.iter().map(|c| format!("{} {:?}", c.mount, c.hosts));
            writeln!(f, "  layout {i}: {}", clusters.collect::<Vec<_>>().join(", "))?
        }
        writeln!(f, "  writers {writers:?}, readers {readers:?}")?;
        for (i, op) in ops.iter().enumerate() {
            writeln!(f, "  {i}: {op:?}")?
        }
        if let Some(lost) = lost {
            writeln!(f, "  resolver {lost} is lost for good")?
        }
        if *kept {
            writeln!(f, "  what is removed goes on running")?
        }
        Ok(())
    }
}

fn max_concurrent_domains() -> usize {
    #[cfg(unix)]
    let budget = {
        let mut lim = nix::libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // Safety: `lim` is a valid out-pointer for `getrlimit`.
        let rc = unsafe { nix::libc::getrlimit(nix::libc::RLIMIT_NOFILE, &mut lim) };
        if rc == 0 {
            // Each Domain opens ~125 sockets; leave headroom for other tests in
            // the same cargo-test process.
            (lim.rlim_cur.saturating_sub(350) / 180) as usize
        } else {
            3
        }
    };
    #[cfg(not(unix))]
    let budget = 4;
    budget.clamp(1, 16)
}

static DOMAIN_SLOTS: LazyLock<tokio::sync::Semaphore> =
    LazyLock::new(|| tokio::sync::Semaphore::new(max_concurrent_domains()));

async fn run(plan: Plan) -> Option<Failure> {
    let _permit = DOMAIN_SLOTS.acquire().await.unwrap();
    let domain = Domain::new(plan.clone()).await;
    let why = match tokio::spawn(domain.run()).await {
        Ok(Ok(())) => return None,
        Ok(Err(e)) => format!("{e:#}"),
        Err(e) => format!("panicked: {e}"),
    };
    Some(Failure { plan, why })
}

/// Drop steps for as long as it still fails.
async fn shrink(mut failure: Failure) -> Failure {
    let mut n = failure.plan.ops.len() / 2;
    while n > 0 {
        let ops = &failure.plan.ops;
        let without = (0..ops.len()).step_by(n).map(|i| {
            let mut plan = failure.plan.clone();
            plan.ops.drain(i..(i + n).min(ops.len()));
            plan
        });
        let without: Vec<Plan> =
            without.flat_map(|plan| iter::repeat_n(plan, 3)).collect();
        let mut runs = stream::iter(without).map(run).buffer_unordered(16);
        let mut smaller = None;
        while smaller.is_none()
            && let Some(r) = runs.next().await
        {
            smaller = r
        }
        drop(runs);
        match smaller {
            Some(smaller) => failure = smaller,
            None => n /= 2,
        }
        n = n.min(failure.plan.ops.len());
    }
    failure
}

fn seeds() -> Range<u64> {
    let Ok(s) = env::var("NETIDX_HAMMER") else { return 0..16 };
    let (from, to) = s.split_once("..").expect("NETIDX_HAMMER is FROM..TO");
    from.parse().unwrap()..to.parse().unwrap()
}

/// The writer's own cluster joins its parent, which was down when the path was
/// published. One of the servers that joined may accept the path and then lose it.
#[tokio::test(flavor = "multi_thread")]
async fn a_path_is_kept_when_the_writers_cluster_joins_its_parent() {
    let _ = env_logger::try_init();
    let cluster = |mount, hosts: &[usize]| Cluster { mount, hosts: hosts.to_vec() };
    let below = [cluster("/a/b/c", &[4, 5]), cluster("/a/b", &[6]), cluster("/a", &[7])];
    let layout = |top: &[Cluster]| Layout([top, &below[..]].concat());
    let item = |what, path: &str| {
        Item(what, NAMES.iter().position(|n| &*n.path == path).unwrap())
    };
    let publish = |path| item(What::Publish(Some(1)), path);
    let unpublish = |path| item(What::Unpublish, path);
    let plan = Plan {
        seed: 0,
        referral_ttl: Some(1),
        layouts: vec![
            layout(&[cluster("/", &[0, 1]), cluster("/d", &[2, 3])]),
            layout(&[cluster("/", &[0, 1, 2, 3])]),
        ],
        writers: [1, 0, 0],
        readers: [(0, 0); READERS],
        lost: None,
        kept: false,
        delay_reads: false,
        ops: vec![
            Op::Write(1, vec![publish("/d/v")], Wait::Reply),
            Op::Start(2),
            Op::Clear(0),
            Op::Write(0, vec![publish("/a/b/c/0"), unpublish("/a/b/1")], Wait::No),
            Op::Write(1, vec![publish("/t/1"), publish("/a/b/c/0")], Wait::No),
            Op::Write(0, vec![publish("/t/0"), unpublish("/a/b/c/v/0")], Wait::Reply),
        ],
    };
    let runs = stream::iter(iter::repeat_n(plan, 32)).map(run).buffer_unordered(16);
    let failed: Vec<Failure> = runs.filter_map(future::ready).collect().await;
    if let Some(first) = failed.first() {
        panic!("{} of 32 runs failed\n{first}", failed.len())
    }
}

/// However resolvers are stopped, cut off and rearranged, every path that is
/// published is found, with its flags, by everyone who has a way to it, no other
/// path is, and no writer is told otherwise.
#[tokio::test(flavor = "multi_thread")]
async fn hammer() {
    let _ = env_logger::try_init();
    let seeds = seeds();
    let total = seeds.end - seeds.start;
    let runs = stream::iter(seeds).map(|seed| run(Plan::new(seed)));
    let mut failed: Vec<Failure> =
        runs.buffer_unordered(16).filter_map(future::ready).collect().await;
    failed.sort_by_key(|f| f.plan.ops.len());
    let n = failed.len();
    for f in &failed {
        eprintln!("seed {}: {}", f.plan.seed, f.why)
    }
    if let Some(first) = failed.into_iter().next() {
        let first = match env::var_os("NETIDX_HAMMER_SHRINK") {
            None => first,
            Some(_) => shrink(first).await,
        };
        panic!("{n} of {total} runs failed\n{first}")
    }
}
