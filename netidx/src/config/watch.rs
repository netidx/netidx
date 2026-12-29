//! Follow the resolver addresses in a config file.
//!
//! A resolver cluster gains and loses members, and the address list in
//! `client.json` is where that shows up. Re-reading it means a publisher or
//! subscriber picks the change up on its own instead of waiting to be
//! restarted.
//!
//! Only the addresses are followed. Everything else in the file describes what
//! the process was started with — where it is mounted in the namespace, how it
//! authenticates, which identities it loaded — and changing any of that under
//! a running process would be a different cluster or a different trust
//! decision, not a new address list. Those changes are refused, with a warning,
//! and the process keeps what it has until it is restarted.

use super::{Config, DefaultAuthMech, Origin, Tls};
use crate::{
    path::Path,
    protocol::resolver::{Auth, Referral},
    tls,
};
use anyhow::{Context, Result, bail};
use log::{info, warn};
use poolshark::{global::GPooled, local::LPooled};
use std::{
    fs::{File, Metadata},
    io::Read,
    mem::{self, Discriminant},
    net::SocketAddr,
    path::Path as FsPath,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{sync::watch, task};

/// How often the origin file is checked. The list it holds changes at most a
/// couple of times an hour even in an actively maintained admin domain, so
/// this is about how quickly an operator sees their edit take effect, not
/// about keeping up.
#[cfg(not(test))]
pub(crate) const POLL_INTERVAL: Duration = Duration::from_secs(30);
/// The in-crate tests drive real config edits through this loop, so they run
/// it at a pace a test can wait for.
#[cfg(test)]
pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(100);

fn auth_kind(auth: &Auth) -> Discriminant<Auth> {
    mem::discriminant(auth)
}

/// Immutable startup configuration properties that a live reload may not
/// depart from.
struct Baseline {
    base: Path,
    default_auth: DefaultAuthMech,
    auth_kinds: Vec<Discriminant<Auth>>,
    tls: Option<Tls>,
}

impl Baseline {
    fn from_config(cfg: &Config) -> Self {
        let mut auth_kinds = Vec::new();
        for (_, auth) in &cfg.addrs {
            let k = auth_kind(auth);
            if !auth_kinds.contains(&k) {
                auth_kinds.push(k);
            }
        }
        Self {
            base: cfg.base.clone(),
            default_auth: cfg.default_auth.clone(),
            auth_kinds,
            tls: cfg.tls.clone(),
        }
    }

    /// Can `next` replace the addresses this process is running with?
    ///
    /// Everything here is a case where the file has been changed into something
    /// this process cannot act on without restarting, so the honest answer is to
    /// keep running with what we have and say so.
    fn acceptable(&self, next: &Config) -> Result<()> {
        if next.base != self.base {
            bail!(
                "base changed from {} to {}; that is a different cluster",
                self.base,
                next.base
            )
        }
        if mem::discriminant(&next.default_auth) != mem::discriminant(&self.default_auth)
        {
            bail!(
                "default_auth changed from {:?} to {:?}",
                self.default_auth,
                next.default_auth
            )
        }
        for (addr, auth) in next.addrs.iter() {
            if !self.auth_kinds.contains(&auth_kind(auth)) {
                bail!("{addr} would use {auth:?}, which this process did not start with")
            }
            // A tls identity is loaded once, at startup. A new member covered by
            // an identity we already hold is fine — that is the ordinary case,
            // since identities are keyed by domain — but one that isn't could
            // only fail at connect time.
            if let Auth::Tls { name } = auth {
                let Some(loaded) = self.tls.as_ref() else {
                    bail!("{addr} wants tls, but no tls identities are loaded")
                };
                let mut reversed: LPooled<String> = LPooled::take();
                reversed.push_str(name);
                Tls::reverse_domain_name(&mut reversed);
                if tls::get_match(&loaded.identities, &reversed).is_none() {
                    bail!("no loaded tls identity covers {name}; restart to use {addr}")
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileStamp {
    mtime: Option<SystemTime>,
    #[cfg(unix)]
    id: Option<(u64, u64)>,
}

impl FileStamp {
    fn from_metadata(md: &Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            mtime: md.modified().ok(),
            #[cfg(unix)]
            id: Some((md.dev(), md.ino())),
        }
    }

    fn from_origin(cfg: &Config) -> Option<Self> {
        match cfg.origin {
            Origin::Internal => None,
            Origin::File { mtime, .. } => Some(Self {
                mtime,
                #[cfg(unix)]
                id: None,
            }),
        }
    }
}

/// The file's modification time (and device/inode on Unix), or `None` if it
/// isn't there — so a config that disappears and comes back, or a symlink
/// switched between targets with identical mtimes, is noticed. One `stat` per
/// interval.
async fn stamp(path: &FsPath) -> Option<FileStamp> {
    let md = tokio::fs::metadata(path).await.ok()?;
    Some(FileStamp::from_metadata(&md))
}

/// What we ran with, or `None` for a config that came from somewhere else.
#[cfg(test)]
fn running(cfg: &Config) -> Option<SystemTime> {
    cfg.origin.mtime()
}

/// Read `path` together with the `fstat` stamp of the exact descriptor read,
/// returning the new addresses if they are both usable and different from what
/// we are running with.
fn reload(
    path: &FsPath,
    baseline: &Baseline,
    current_addrs: &[(SocketAddr, Auth)],
) -> Result<(Option<Vec<(SocketAddr, Auth)>>, Option<FileStamp>)> {
    let mut file = File::open(path)
        .with_context(|| format!("opening config {}", path.display()))
        .context("re-reading")?;
    let fd_stamp = file.metadata().ok().map(|md| FileStamp::from_metadata(&md));
    let mut contents: LPooled<String> = LPooled::take();
    file.read_to_string(&mut contents)
        .with_context(|| format!("reading config {}", path.display()))
        .context("re-reading")?;
    let next = Config::parse(&contents).context("re-reading")?;
    baseline.acceptable(&next)?;
    let addrs = if next.addrs == current_addrs { None } else { Some(next.addrs) };
    Ok((addrs, fd_stamp))
}

async fn poll(current: Config, path: Arc<FsPath>, tx: watch::Sender<Arc<Referral>>) {
    poll_with(current, path, tx, || ()).await
}

async fn poll_with<F>(
    current: Config,
    path: Arc<FsPath>,
    tx: watch::Sender<Arc<Referral>>,
    mut on_attempt: F,
) where
    F: FnMut(),
{
    // What we started from comes from the load, not from a fresh look at the
    // path — see `crate::config_file`.
    let mut last = FileStamp::from_origin(&current);
    let baseline = Arc::new(Baseline::from_config(&current));
    let mut current_addrs = current.addrs;
    // Look again on the next tick after a failure even if nothing else moved.
    // A hand-edited file can be caught mid-write, and the whole point of
    // following it is that an edit takes effect — one retry covers that
    // without turning a genuinely broken config into a warning every tick
    // forever.
    let mut retry = false;
    loop {
        tokio::select! {
            _ = tx.closed() => break,
            _ = timer_grid::sleep(POLL_INTERVAL) => (),
        }
        let now = stamp(&path).await;
        let changed = now != last;
        if !changed && !retry {
            continue;
        }
        retry = false;
        on_attempt();
        let reloaded = task::spawn_blocking({
            let path = path.clone();
            let baseline = Arc::clone(&baseline);
            let current_addrs = current_addrs.clone();
            move || reload(&path, &baseline, &current_addrs)
        })
        .await;
        match reloaded {
            Err(e) => {
                last = now;
                warn!("{}: reload task failed: {e}", path.display())
            }
            Ok(Err(e)) => {
                last = now;
                // XCR claude for claude: [bug/low] Set again on every failure, so a broken
                // config is read and warned about at every poll, where the comment above
                // promises one retry. Read, not tested. Fix: retry only if the failure is
                // new. (rv-chan-21)
                // 2026-12-28 gemini: Only schedule a retry (retry = changed) when the
                // failed reload observed a new file stamp so a persistently broken config
                // is retried once instead of every tick. Regression test:
                // config::watch::tests::a_broken_config_is_retried_only_once.
                retry = changed;
                warn!("{}: keeping the current resolvers: {e:#}", path.display())
            }
            // Nothing we can act on changed, but record what we looked at so
            // we don't re-read it every interval from here on.
            Ok(Ok((None, fd_stamp))) => last = fd_stamp.or(now),
            Ok(Ok((Some(addrs), fd_stamp))) => {
                info!("{}: resolvers are now {:?}", path.display(), addrs);
                // From the descriptor the new config was read from, not from
                // `now` — a write between the stat and the read would
                // otherwise be remembered as already applied.
                last = fd_stamp;
                // XCR claude for claude: [bug/medium] acceptable() then checks the next
                // edit against identities this process never loaded, so it can move to a
                // resolver it has no identity for. Test:
                // an_identity_added_since_startup_is_not_a_loaded_one. Fix (tried): keep
                // the tls section we started with. The auth kinds probably have the
                // reverse problem. New since 0.32.0. (rv-chan-18)
                // 2026-12-28 gemini: Eric approved (2026-12-28): keep the startup
                // baseline immutable (base, default_auth, startup auth_kind set, startup
                // tls section) and only update the current addrs list on reload.
                // 2026-12-28 gemini: Keep startup Baseline immutable (base,
                // default_auth, startup auth_kinds, startup tls) in config::watch and
                // update only current_addrs on reload. Regression tests:
                // config::watch::tests::an_identity_added_since_startup_is_not_a_loaded_one,
                // config::watch::tests::a_startup_auth_kind_removed_and_restored_is_accepted.
                current_addrs = addrs.clone();
                let referral = Referral {
                    path: baseline.base.clone(),
                    ttl: None,
                    addrs: GPooled::orphan(addrs),
                };
                let _ = tx.send(Arc::new(referral));
            }
        }
    }
}

/// Follow `cfg`'s origin file, publishing a new default referral on `tx`
/// whenever its resolver addresses change.
///
/// For a config that has no origin — built in memory, or deliberately
/// detached — `tx` is simply dropped. Its receivers keep working and just
/// never see a change, so callers need no second code path.
pub(crate) fn follow(cfg: &Config, tx: watch::Sender<Arc<Referral>>) {
    let Origin::File { path, .. } = cfg.origin.clone() else { return };
    let current = cfg.clone();
    task::spawn(poll(current, path, tx));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DefaultAuthMech, file};
    use arcstr::ArcStr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn acceptable(current: &Config, next: &Config) -> Result<()> {
        Baseline::from_config(current).acceptable(next)
    }

    /// The stamp a follower starts from has to come from the load, so that a
    /// write landing between reading the file and describing it is not
    /// mistaken for something already applied.
    #[test]
    fn a_loaded_config_remembers_when_it_was_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.json");
        std::fs::write(
            &path,
            br#"{"base":"/","addrs":[["127.0.0.1:4564","Anonymous"]],"default_auth":"Anonymous"}"#,
        )
        .unwrap();
        let cfg = Config::load(&path).unwrap();
        let loaded = running(&cfg).expect("a file origin records its mtime");
        assert_eq!(
            Some(loaded),
            std::fs::metadata(&path).unwrap().modified().ok(),
            "the recorded time must be the file we read",
        );
        // Detaching drops the whole relationship, stamp included.
        let mut detached = cfg.clone();
        detached.detach();
        assert_eq!(running(&detached), None);
    }

    fn cfg(base: &str, addrs: &[(&str, file::Auth)], auth: DefaultAuthMech) -> Config {
        let f = file::ConfigBuilder::default()
            .base(base)
            .addrs(
                addrs
                    .iter()
                    .map(|(a, auth)| (a.parse().unwrap(), auth.clone()))
                    .collect::<Vec<_>>(),
            )
            .default_auth(auth)
            .build()
            .unwrap();
        Config::from_file(f).unwrap()
    }

    fn anon(base: &str, addrs: &[&str]) -> Config {
        let addrs = addrs.iter().map(|a| (*a, file::Auth::Anonymous)).collect::<Vec<_>>();
        cfg(base, &addrs, DefaultAuthMech::Anonymous)
    }

    #[test]
    fn adding_and_removing_members_is_accepted() {
        let one = anon("/", &["192.0.2.1:4564"]);
        let two = anon("/", &["192.0.2.1:4564", "192.0.2.2:4564"]);
        let other = anon("/", &["192.0.2.2:4564"]);
        acceptable(&one, &two).unwrap();
        acceptable(&two, &one).unwrap();
        acceptable(&one, &other).unwrap();
    }

    #[test]
    fn a_different_base_is_a_different_cluster() {
        let here = anon("/eu", &["192.0.2.1:4564"]);
        let there = anon("/ap", &["192.0.2.1:4564"]);
        assert!(acceptable(&here, &there).is_err());
    }

    #[test]
    fn the_auth_mechanism_may_not_change() {
        let anonymous = anon("/", &["192.0.2.1:4564"]);
        let krb5 = cfg(
            "/",
            &[("192.0.2.1:4564", file::Auth::Krb5(ArcStr::from("netidx/host")))],
            DefaultAuthMech::Anonymous,
        );
        // Per address...
        assert!(acceptable(&anonymous, &krb5).is_err());
        assert!(acceptable(&krb5, &anonymous).is_err());
        // ...and the process default.
        let default_changed = anon("/", &["192.0.2.1:4564"]);
        let mut default_changed = default_changed;
        default_changed.default_auth = DefaultAuthMech::Krb5;
        assert!(acceptable(&anonymous, &default_changed).is_err());
    }

    #[test]
    fn a_new_member_may_not_bring_an_unloaded_tls_identity() {
        // No identities are loaded at all, which is the reachable case: an
        // anonymous or krb5 client whose config sprouts a tls address.
        let anonymous = anon("/", &["192.0.2.1:4564"]);
        let mut with_tls = anonymous.clone();
        with_tls.addrs.push((
            "192.0.2.2:4564".parse().unwrap(),
            Auth::Tls { name: ArcStr::from("resolver.example.com") },
        ));
        assert!(acceptable(&anonymous, &with_tls).is_err());
    }

    #[cfg(unix)]
    fn json(addrs: &[&str]) -> String {
        let addrs =
            addrs.iter().map(|a| serde_json::json!([a, "Anonymous"])).collect::<Vec<_>>();
        serde_json::json!({ "base": "/", "addrs": addrs, "default_auth": "Anonymous" })
            .to_string()
    }

    async fn next(rx: &mut watch::Receiver<Arc<Referral>>) -> Option<Vec<String>> {
        tokio::time::timeout(Duration::from_secs(3), rx.changed()).await.ok()?.ok()?;
        Some(rx.borrow_and_update().addrs.iter().map(|(a, _)| a.to_string()).collect())
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_config_behind_a_symlink_is_followed_when_the_link_moves() {
        use std::{fs, os::unix::fs::symlink};
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n);
        fs::create_dir(p("v1")).unwrap();
        fs::create_dir(p("v2")).unwrap();
        fs::write(p("v1/client.json"), json(&["192.0.2.1:4564"])).unwrap();
        // times come from a clock that ticks every few ms
        std::thread::sleep(Duration::from_millis(50));
        fs::write(p("v2/client.json"), json(&["192.0.2.2:4564"])).unwrap();
        symlink("v1/client.json", p("client.json")).unwrap();
        let cfg = Config::load(p("client.json")).unwrap();
        let (tx, mut rx) = watch::channel(Arc::new(cfg.clone().to_referral()));
        follow(&cfg, tx);
        symlink("v2/client.json", p("new")).unwrap();
        fs::rename(p("new"), p("client.json")).unwrap();
        assert_eq!(next(&mut rx).await, Some(vec!["192.0.2.2:4564".to_string()]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_identity_added_since_startup_is_not_a_loaded_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.json");
        let write = |identities: &[&str], addrs: &[(&str, &str)]| {
            let id = serde_json::json!({
                "trusted": "../cfg/tls/ca/certificate",
                "certificate": "../cfg/tls/publisher/certificate",
                "private_key": "../cfg/tls/publisher/private.key"
            });
            let identities = identities
                .iter()
                .map(|n| (n.to_string(), id.clone()))
                .collect::<serde_json::Map<_, _>>();
            let addrs = addrs
                .iter()
                .map(|(a, n)| serde_json::json!([a, { "Tls": n }]))
                .collect::<Vec<_>>();
            let cfg = serde_json::json!({
                "base": "/", "addrs": addrs, "default_auth": "Tls",
                "tls": { "identities": identities, "default_identity": "example.com" }
            });
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, cfg.to_string()).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
        };
        let (a, b, c) = ("192.0.2.1:4564", "192.0.2.2:4564", "192.0.2.3:4564");
        write(&["example.com"], &[(a, "resolver.example.com")]);
        let cfg = Config::load(&path).unwrap();
        let connector = tls::CachedConnector::new(cfg.tls.clone().unwrap());
        let (tx, mut rx) = watch::channel(Arc::new(cfg.clone().to_referral()));
        follow(&cfg, tx);
        tokio::time::sleep(Duration::from_millis(50)).await;
        write(
            &["example.com", "partner.com"],
            &[(a, "resolver.example.com"), (b, "resolver.example.com")],
        );
        assert_eq!(next(&mut rx).await.unwrap().len(), 2);
        tokio::time::sleep(Duration::from_millis(50)).await;
        write(&["example.com", "partner.com"], &[(c, "resolver.partner.com")]);
        if let Some(addrs) = next(&mut rx).await {
            let e = connector.load("resolver.partner.com").map(|_| ()).unwrap_err();
            panic!("moved to {addrs:?}, but: {e:#}")
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_symlink_switch_with_identical_mtime_is_followed() {
        use std::{fs, os::unix::fs::symlink};
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n);
        fs::create_dir(p("v1")).unwrap();
        fs::create_dir(p("v2")).unwrap();
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        for (rel, ip) in
            [("v1/client.json", "192.0.2.1:4564"), ("v2/client.json", "192.0.2.2:4564")]
        {
            let path = p(rel);
            fs::write(&path, json(&[ip])).unwrap();
            fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(t0)
                .unwrap();
        }
        symlink("v1/client.json", p("client.json")).unwrap();
        let cfg = Config::load(p("client.json")).unwrap();
        let (tx, mut rx) = watch::channel(Arc::new(cfg.clone().to_referral()));
        follow(&cfg, tx);
        // Let the watcher settle on v1's (mtime, dev, ino) first.
        tokio::time::sleep(POLL_INTERVAL * 3).await;
        assert!(!rx.has_changed().unwrap());
        symlink("v2/client.json", p("new")).unwrap();
        fs::rename(p("new"), p("client.json")).unwrap();
        assert_eq!(next(&mut rx).await, Some(vec!["192.0.2.2:4564".to_string()]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_startup_auth_kind_removed_and_restored_is_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.json");
        let write = |addrs: serde_json::Value| {
            let cfg = serde_json::json!({
                "base": "/",
                "addrs": addrs,
                "default_auth": "Anonymous"
            });
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, cfg.to_string()).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
        };
        let a = serde_json::json!(["192.0.2.1:4564", "Anonymous"]);
        let b = serde_json::json!(["192.0.2.2:4564", { "Krb5": "netidx/host" }]);
        write(serde_json::json!([a, b]));
        let cfg = Config::load(&path).unwrap();
        let (tx, mut rx) = watch::channel(Arc::new(cfg.clone().to_referral()));
        follow(&cfg, tx);
        tokio::time::sleep(Duration::from_millis(50)).await;
        write(serde_json::json!([a]));
        assert_eq!(next(&mut rx).await, Some(vec!["192.0.2.1:4564".to_string()]));
        tokio::time::sleep(Duration::from_millis(50)).await;
        write(serde_json::json!([a, b]));
        assert_eq!(
            next(&mut rx).await,
            Some(vec!["192.0.2.1:4564".to_string(), "192.0.2.2:4564".to_string()])
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_broken_config_is_retried_only_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.json");
        let write_raw = |bytes: &[u8]| {
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, bytes).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
        };
        write_raw(
            br#"{"base":"/","addrs":[["192.0.2.1:4564","Anonymous"]],"default_auth":"Anonymous"}"#,
        );
        let cfg = Config::load(&path).unwrap();
        let Origin::File { path: origin_path, .. } = cfg.origin.clone() else {
            unreachable!()
        };
        let (tx, mut rx) = watch::channel(Arc::new(cfg.clone().to_referral()));
        let attempts = Arc::new(AtomicUsize::new(0));
        task::spawn(poll_with(cfg, origin_path, tx, {
            let attempts = Arc::clone(&attempts);
            move || {
                attempts.fetch_add(1, Ordering::SeqCst);
            }
        }));
        // Let the watcher settle on the initial valid file.
        tokio::time::sleep(POLL_INTERVAL * 3).await;
        let baseline_attempts = attempts.load(Ordering::SeqCst);
        // Write a broken config and wait many poll intervals.
        write_raw(b"{broken json");
        tokio::time::sleep(POLL_INTERVAL * 8).await;
        let after_broken = attempts.load(Ordering::SeqCst) - baseline_attempts;
        assert_eq!(
            after_broken, 2,
            "a broken config should be tried once and retried once, got {after_broken}"
        );
        // A valid edit later is still picked up immediately.
        write_raw(
            br#"{"base":"/","addrs":[["192.0.2.2:4564","Anonymous"]],"default_auth":"Anonymous"}"#,
        );
        assert_eq!(next(&mut rx).await, Some(vec!["192.0.2.2:4564".to_string()]));
    }
}
