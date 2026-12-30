use anyhow::{Context, Result};
use arcstr::ArcStr;
use clap::Args;
#[cfg(unix)]
use daemonize::Daemonize;
use log::{info, warn};
use netidx::resolver_server::{
    NotApplied, Server,
    config::{Config, file},
};
use std::{
    path::PathBuf,
    time::{Duration, SystemTime},
};
#[cfg(unix)]
use tokio::signal::unix::{Signal, SignalKind, signal};

#[derive(Args, Debug)]
pub(crate) struct Params {
    /// path to the server config
    #[arg(short, long)]
    config: String,
    /// don't daemonize
    #[arg(short, long)]
    #[allow(dead_code)]
    foreground: bool,
    /// don't allow read clients until 1 writer ttl has passed
    #[arg(long)]
    delay_reads: bool,
    /// index of the member server to run
    #[arg(long, default_value = "0")]
    id: usize,
}

/// SIGHUP-driven "reload now" trigger. On unix this is a real signal stream;
/// elsewhere it simply never fires, leaving the poll as the only trigger.
enum Sighup {
    #[cfg(unix)]
    Signal(Signal),
    #[cfg(not(unix))]
    Never,
}

impl Sighup {
    fn new() -> Result<Self> {
        #[cfg(unix)]
        {
            Ok(Self::Signal(
                signal(SignalKind::hangup()).context("registering SIGHUP handler")?,
            ))
        }
        #[cfg(not(unix))]
        {
            Ok(Self::Never)
        }
    }

    async fn recv(&mut self) {
        match self {
            #[cfg(unix)]
            Self::Signal(s) => {
                s.recv().await;
            }
            #[cfg(not(unix))]
            Self::Never => std::future::pending::<()>().await,
        }
    }
}

#[tokio::main]
async fn tokio_run(
    config: Config,
    baseline: file::Config,
    config_path: PathBuf,
    main_mtime: Option<SystemTime>,
    params: Params,
) -> Result<()> {
    // `main_mtime` came from the descriptor the startup config was read from,
    // so what we record here describes exactly what the server is starting
    // with — not whatever is at the path once it has finished coming up.
    let mut stamp = Vec::new();
    stamp_of(&config_path, &baseline.include_permissions, main_mtime, &mut stamp).await;
    let server = Server::new(config, params.delay_reads, params.id)
        .await
        .context("starting server")?;
    run_reload_loop(server, config_path, baseline, stamp).await
}

/// The stamp for a configuration that was just read: the main config's time
/// from the descriptor it came from, the include files stat'ed.
async fn stamp_of(
    config_path: &std::path::Path,
    includes: &[ArcStr],
    main: Option<SystemTime>,
    into: &mut Vec<Option<SystemTime>>,
) {
    mtimes(config_path, includes, into).await;
    into[0] = main;
}

/// How often the config and its `include_permissions` files are checked for
/// changes. The same interval a netidx client polls its own config on.
const POLL_INTERVAL: Duration = Duration::from_secs(30);

/// The modification time of every file the running configuration is made of:
/// the main config, then each `include_permissions` entry in order. `None` for
/// a file that isn't there, so deleting one reads as a change.
///
/// A poll rather than a filesystem watch, because the watch version did not
/// work. Every tool that writes these files — the admin plane certainly, and
/// most editors — replaces them by renaming a new file over the top, so a
/// watch has to follow the path onto a fresh inode each time. When it silently
/// stopped doing that the daemon had no way to tell: the event channel stayed
/// open and the loop went on waiting for events that could not arrive, and a
/// resolver applied the first change pushed to it and ignored every one after.
/// Two or three `stat`s twice a minute cannot go quietly deaf.
///
/// Consecutive writes have to land on different timestamps for this to see
/// them, which is why `netidx_admin::atomic` settles for longer than a
/// filesystem timestamp tick before returning.
///
/// Fills `into` rather than returning, so a poll that finds nothing allocates
/// nothing.
async fn mtimes(
    config_path: &std::path::Path,
    includes: &[ArcStr],
    into: &mut Vec<Option<SystemTime>>,
) {
    async fn mtime(path: &std::path::Path) -> Option<SystemTime> {
        tokio::fs::metadata(path).await.ok()?.modified().ok()
    }
    into.clear();
    into.push(mtime(config_path).await);
    for p in includes {
        into.push(mtime(std::path::Path::new(p.as_str())).await);
    }
}

/// Reload loop, driven by SIGHUP (unix) and by on-disk changes to the config
/// or any `include_permissions` file (all platforms). Both triggers run the
/// same reload.
async fn run_reload_loop(
    server: Server,
    config_path: PathBuf,
    baseline: file::Config,
    mut current: Vec<Option<SystemTime>>,
) -> Result<()> {
    // `baseline` is the startup snapshot, and it is **never updated**. It is
    // used only to notice a `member_servers` edit, which is the one field
    // nothing about a running server can act on. See `members_changed`.
    let mut sighup = Sighup::new()?;
    // The include set comes from the running config, so it follows an edit
    // that adds or drops an include file.
    let mut includes = baseline.include_permissions.clone();
    let mut latest = Vec::new();
    // An interval, not a fresh `sleep` per iteration: a timer rebuilt each
    // time round the loop is cancelled by any other arm firing, so the poll
    // would slip every time a signal arrived.
    let mut poll = tokio::time::interval_at(
        tokio::time::Instant::now() + POLL_INTERVAL,
        POLL_INTERVAL,
    );
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let (trigger, main_changed) = tokio::select! {
            // A shutdown request (ctrl-c / SIGTERM, or the activation
            // supervisor's Windows event) ends the loop cleanly, dropping
            // the server rather than waiting to be hard-killed.
            _ = netidx_activation::shutdown::wait() => break Ok(()),
            _ = sighup.recv() => (Some("SIGHUP"), true),
            _ = poll.tick() => {
                mtimes(&config_path, &includes, &mut latest).await;
                if latest == current {
                    continue;
                }
                let main_changed = latest.first() != current.first();
                std::mem::swap(&mut current, &mut latest);
                (Some("file change"), main_changed)
            }
        };
        let Some(trigger) = trigger else { break Ok(()) };
        info!("resolver: {trigger} — reloading");
        let res = if main_changed {
            handle_reload(&server, &config_path, &baseline).await
        } else {
            handle_perms_reload(&server, &config_path).await
        };
        match res {
            Ok((new_file, main_mtime)) => {
                info!("config reloaded successfully");
                if new_file.include_permissions != includes {
                    info!(
                        "include_permissions changed ({} → {} paths)",
                        includes.len(),
                        new_file.include_permissions.len(),
                    );
                }
                // The main config's time comes from the descriptor it was
                // read from, so it always describes what we just applied.
                // The include files are re-stat'ed because the include set
                // may have changed — and because that is the safe direction:
                // one edited while we were reloading looks newer next pass
                // and gets applied then, where remembering a time we never
                // read would lose it for good.
                stamp_of(
                    &config_path,
                    &new_file.include_permissions,
                    main_mtime,
                    &mut current,
                )
                .await;
                includes = new_file.include_permissions.clone();
            }
            // Leave the record where it is. A config we could not apply gets
            // tried again when it changes — which is what an operator fixing
            // it does — rather than failing identically twice a minute.
            Err(e) => warn!("resolver: reload failed: {e:#}"),
        }
    }
}

async fn handle_perms_reload(
    server: &Server,
    config_path: &std::path::Path,
) -> Result<(file::Config, Option<SystemTime>)> {
    info!("re-reading permissions for {:?}", config_path);
    let (new_file, mtime) = load_file_config(config_path)?;
    let perms = netidx::resolver_server::config::merge_perms_only(&new_file)
        .context("merging perms (include_permissions + inline)")?;
    server.reload_perms(&perms).await.context("applying permissions")?;
    Ok((new_file, mtime))
}

/// Returns the config that was applied, and the modification time of the
/// descriptor it was read from.
async fn handle_reload(
    server: &Server,
    config_path: &std::path::Path,
    baseline: &file::Config,
) -> Result<(file::Config, Option<SystemTime>)> {
    info!("re-reading {:?}", config_path);
    let (new_file, mtime) = load_file_config(config_path)?;
    warn_members_changed(baseline, &new_file);
    let not_applied = server.reload(&new_file).await.context("applying the config")?;
    warn_not_applied(&not_applied);
    Ok((new_file, mtime))
}

fn load_file_config(
    path: &std::path::Path,
) -> Result<(file::Config, Option<SystemTime>)> {
    // Goes through `Config::load_file` (not raw serde_json) so that
    // relative `include_permissions` paths are resolved against the
    // config file's parent directory — matching the startup load
    // path exactly.
    Config::load_raw(path).with_context(|| format!("reading {:?}", path))
}

/// Has `member_servers` changed since startup?
///
/// It is the one field a reload can do nothing at all with: it says which
/// server this process is and how it listens, both settled when the listener
/// was bound. Referral *addresses* are applied live, and the rest of what a
/// reload has to refuse comes back from the server itself as
/// [`NotApplied`].
///
/// Compared against the startup snapshot rather than the previous reload, so
/// an operator who edits and reverts is warned once, and one who edits and
/// leaves it keeps being told their change still hasn't taken effect.
/// Comparison is by serialized JSON: structural equality without depending on
/// `PartialEq`, and none of these fields have nondeterministic ordering.
fn members_changed(orig: &file::Config, new: &file::Config) -> bool {
    // `read_gated` lives inside `member_servers` and is the one field in there
    // that a reload applies immediately, so comparing the array as-is would
    // tell an operator to roll the cluster every time they opened or shut a
    // gate — the exact thing the gate exists to avoid.
    let without_gates = |cfg: &file::Config| {
        serde_json::to_string(
            &cfg.member_servers
                .iter()
                .map(|m| file::MemberServer {
                    read_gated: Default::default(),
                    ..m.clone()
                })
                .collect::<Vec<_>>(),
        )
        .ok()
    };
    without_gates(orig) != without_gates(new)
}

fn warn_members_changed(orig: &file::Config, new: &file::Config) {
    if members_changed(orig, new) {
        warn!(
            "config field 'member_servers' changed; the running resolver was \
             not restarted — use a manual one-member-at-a-time rolling restart \
             to apply the change"
        );
    }
}

fn warn_not_applied(not_applied: &NotApplied) {
    if not_applied.parent_changed {
        warn!(
            "parent referral path changed in the config; where this cluster \
             mounts below its parent is fixed when the server starts, so \
             restart to apply it"
        );
    }
    for path in not_applied.children_added.iter() {
        warn!(
            "child cluster {path} was added to the config; where a child \
             attaches is fixed when the server starts, so restart to serve it"
        );
    }
    for path in not_applied.children_removed.iter() {
        warn!(
            "child cluster {path} was removed from the config; the running \
             resolver still refers clients to it, restart to stop"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arcstr::ArcStr;

    fn empty_config() -> file::Config {
        file::ConfigBuilder::default().member_servers(vec![]).build().unwrap()
    }

    async fn stamp(
        cfg: &std::path::Path,
        includes: &[ArcStr],
    ) -> Vec<Option<SystemTime>> {
        let mut v = Vec::new();
        mtimes(cfg, includes, &mut v).await;
        v
    }

    /// The case a filesystem watch got wrong: the admin plane, and most
    /// editors, replace a config by renaming a new file over the top, so the
    /// path gets a fresh inode every time. Nothing here follows an inode.
    ///
    /// The sleep is the documented limit of an mtime check, not test noise —
    /// without it these four replaces land in one timer tick and share a
    /// timestamp. Real writers are administrative operations seconds apart.
    #[tokio::test]
    async fn a_rename_over_is_noticed_every_time() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("resolver.json");
        let tmp = dir.path().join("resolver.json.tmp");
        std::fs::write(&cfg, b"v0").unwrap();
        let mut last = stamp(&cfg, &[]).await;
        assert_eq!(last.len(), 1);
        for round in 1..=4 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            std::fs::write(&tmp, format!("v{round}")).unwrap();
            std::fs::rename(&tmp, &cfg).unwrap();
            let now = stamp(&cfg, &[]).await;
            assert_ne!(now, last, "replace {round} went unnoticed");
            last = now;
        }
    }

    /// An `include_permissions` file is part of the configuration, and a
    /// missing one has to be distinguishable from a present one — otherwise
    /// deleting it would look like no change at all.
    #[tokio::test]
    async fn includes_are_part_of_what_is_watched() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("resolver.json");
        let perms = dir.path().join("perms.json");
        std::fs::write(&cfg, b"{}").unwrap();
        let includes = [ArcStr::from(perms.to_str().unwrap())];

        let absent = stamp(&cfg, &includes).await;
        assert_eq!(absent, vec![stamp(&cfg, &[]).await[0], None]);
        std::fs::write(&perms, b"{}").unwrap();
        let present = stamp(&cfg, &includes).await;
        assert_ne!(absent, present, "a missing include must differ from a present one");

        std::fs::remove_file(&perms).unwrap();
        assert_eq!(stamp(&cfg, &includes).await, absent, "deleting it is a change back");

        // Dropping the entry entirely is a shorter list, so also a change.
        std::fs::write(&perms, b"{}").unwrap();
        assert_ne!(stamp(&cfg, &includes).await, stamp(&cfg, &[]).await);
    }

    #[test]
    fn a_member_edit_is_reported_for_manual_restart() {
        let original = empty_config();
        let mut changed = original.clone();
        changed.member_servers.push(
            file::MemberServerBuilder::default()
                .addr("127.0.0.1:4564".parse().unwrap())
                .bind_addr("127.0.0.1".parse().unwrap())
                .auth(file::Auth::Anonymous)
                .build()
                .unwrap(),
        );
        assert!(!members_changed(&original, &original));
        assert!(members_changed(&original, &changed));
    }

    /// The gate is the one field inside `member_servers` that a reload applies
    /// straight away, so changing it must not tell an operator to roll the
    /// cluster — that is the very thing a gate exists to avoid.
    #[test]
    fn a_read_gate_change_is_not_a_member_edit() {
        let mut original = empty_config();
        original.member_servers.push(
            file::MemberServerBuilder::default()
                .addr("127.0.0.1:4564".parse().unwrap())
                .bind_addr("127.0.0.1".parse().unwrap())
                .auth(file::Auth::Anonymous)
                .build()
                .unwrap(),
        );
        for gate in [
            netidx::resolver_server::config::ReadGate::Yes,
            netidx::resolver_server::config::ReadGate::Until(chrono::Utc::now()),
            netidx::resolver_server::config::ReadGate::No,
        ] {
            let mut changed = original.clone();
            changed.member_servers[0].read_gated = gate;
            assert!(!members_changed(&original, &changed), "{gate:?}");
        }
        // ... but a real member edit alongside it still is one.
        let mut changed = original.clone();
        changed.member_servers[0].read_gated =
            netidx::resolver_server::config::ReadGate::Yes;
        changed.member_servers[0].addr = "127.0.0.1:4565".parse().unwrap();
        assert!(members_changed(&original, &changed));
    }

    #[test]
    fn a_referral_edit_is_not_reported_here() {
        // Referral addresses are applied live, and a change to where a child
        // attaches comes back from `Server::reload` as `NotApplied` — neither
        // belongs in the member diff.
        let original = empty_config();
        let mut changed = original.clone();
        changed.children.push(file::Referral {
            path: ArcStr::from("/eu"),
            ttl: None,
            addrs: vec![],
        });
        assert!(!members_changed(&original, &changed));
    }
}

pub(crate) fn run(params: Params) -> Result<()> {
    env_logger::init();
    // Canonicalize on unix so SIGHUP / the watcher can still find the
    // config after `daemonize` chdirs to `/`. On Windows we keep the
    // path as given — `canonicalize` there yields a `\\?\` extended
    // path the watcher doesn't reliably handle, and there's no chdir
    // to canonicalize against.
    #[cfg(unix)]
    let config_path = std::path::Path::new(&params.config)
        .canonicalize()
        .with_context(|| format!("canonicalizing config path {:?}", params.config))?;
    #[cfg(not(unix))]
    let config_path = PathBuf::from(&params.config);
    // Load the file once at startup. We need:
    //   - the file::Config for the reload baseline diff
    //   - the file::Config to set pid_file before daemonizing (unix)
    //   - the validated Config for the running server
    #[cfg_attr(not(unix), allow(unused_mut))]
    let (mut file_cfg, main_mtime) = load_file_config(&config_path)?;
    #[cfg(unix)]
    if !params.foreground {
        let member = &mut file_cfg.member_servers[params.id];
        member.pid_file.set_extension(params.id.to_string());
        Daemonize::new()
            .pid_file(&member.pid_file)
            .start()
            .context("failed to daemonize")?;
    }
    let baseline = file_cfg.clone();
    let config =
        Config::from_file(file_cfg).context("validating resolver server config")?;
    tokio_run(config, baseline, config_path, main_mtime, params)
}
