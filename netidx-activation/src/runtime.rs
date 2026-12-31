//! Activation daemon runtime.
//!
//! Lifted from `netidx-tools` so the supervisor can be embedded by
//! tooling (CLI, GUI, tests) and reasoned about independently of the
//! `netidx` binary's `main`.

use crate::{
    control::{self, ControlOp, ControlRequest, ControlResponse, UnitState, UnitStatus},
    file::{ProcessCfg, Restart, Trigger, Unit},
    platform::{self, SigEvent},
};
use anyhow::{Context, Result, anyhow, bail};
use futures::{future::join_all, prelude::*, select_biased, stream::SelectAll};
use log::{error, info, warn};
use netidx::{
    config::Config,
    publisher::{BindCfg, DefaultHandle, DesiredAuth, Publisher, PublisherBuilder},
};
use std::{collections::HashMap, path::PathBuf, process::ExitStatus, time::Duration};
use tokio::{
    fs,
    process::Command,
    sync::{mpsc, oneshot},
    task,
    time::{Instant, sleep, timeout},
};

/// Runtime helpers on `ProcessCfg`. Imported by callers that need to
/// drive a `ProcessCfg` against the operating system. Schema-only
/// consumers never see this trait.
pub trait ProcessCfgExt {
    /// Verify on disk that `exe` exists and is executable. This is a
    /// runtime check; the schema layer cannot perform it.
    fn validate(&self) -> impl Future<Output = Result<()>> + Send;

    /// Construct a `tokio::process::Command` from this configuration.
    fn command(&self) -> Result<Command>;
}

impl ProcessCfgExt for ProcessCfg {
    async fn validate(&self) -> Result<()> {
        let md = fs::metadata(&self.exe).await?;
        if !md.is_file() {
            bail!("exe must be a file")
        }
        platform::validate_exe(&md)?;
        Ok(())
    }

    fn command(&self) -> Result<Command> {
        use std::fs;
        let mut c = Command::new(&self.exe);
        c.args(self.args.iter());
        if let Some(dir) = self.working_directory.as_ref() {
            c.current_dir(dir);
        }
        platform::configure_privileges(&mut c, self.uid, self.gid)?;
        // Name the file in these errors. They otherwise surface as "failed to
        // setup process /usr/local/bin/netidx ... No such file or directory",
        // which reads as a missing executable and sends you looking in the
        // wrong place entirely.
        if let Some(stdin) = &self.stdin {
            c.stdin(
                fs::File::open(stdin)
                    .with_context(|| format!("opening stdin {}", stdin.display()))?,
            );
        }
        // A log file the unit names but that does not exist yet is an ordinary
        // thing to write down, not a reason to refuse to start the unit.
        let log = |path: &std::path::Path| {
            fs::OpenOptions::new()
                .create(true)
                .write(true)
                .append(true)
                .open(path)
                .with_context(|| format!("opening log file {}", path.display()))
        };
        if let Some(stdout) = &self.stdout {
            c.stdout(log(stdout)?);
        }
        if let Some(stderr) = &self.stderr {
            c.stderr(log(stderr)?);
        }
        match &self.environment {
            crate::file::Environment::Inherit(overrides) => {
                c.envs(overrides.iter());
            }
            crate::file::Environment::Replace(vars) => {
                c.env_clear();
                c.envs(vars.iter());
            }
        }
        Ok(c)
    }
}

/// Default unit-directory search:
/// `${dirs::config_dir}/netidx/activation` then
/// `/etc/netidx/activation`.
pub fn default_units_dir() -> Option<PathBuf> {
    if let Some(mut p) = dirs::config_dir() {
        p.push("netidx");
        p.push("activation");
        if std::path::Path::is_dir(&p) {
            return Some(p);
        }
    }
    platform::system_units_dir()
}

/// Load every `*.unit` file from `dir` (or the default location). Keys
/// in the returned map are the file basenames *including* the `.unit`
/// suffix, matching historical behavior.
///
/// Performs structural cross-unit validation (no two `OnAccess` units
/// claim the same path) and async filesystem validation of every
/// referenced executable.
pub async fn load_units(dir: Option<&PathBuf>) -> Result<HashMap<String, Unit>> {
    let path = dir
        .cloned()
        .or_else(|| task::block_in_place(default_units_dir))
        .ok_or_else(|| anyhow!("no unit directory specified and no default was found"))?;
    let mut hm: HashMap<String, Unit> = HashMap::new();
    let mut dirs = fs::read_dir(path).await?;
    while let Some(ent) = dirs.next_entry().await? {
        let name = ent.file_name().to_string_lossy().into_owned();
        let typ = ent.file_type().await?;
        if (typ.is_file() || typ.is_symlink()) && name.ends_with(".unit") {
            match serde_json::from_str(&fs::read_to_string(ent.path()).await?) {
                Ok(u) => {
                    hm.insert(name, u);
                }
                Err(e) => {
                    error!(
                        "invalid unit definition {}: {}",
                        ent.path().to_string_lossy(),
                        e
                    )
                }
            }
        }
    }
    for unit in hm.values() {
        unit.process.validate().await?;
    }
    crate::file::check_trigger_conflicts(hm.iter().map(|(name, u)| (name.as_str(), u)))?;
    Ok(hm)
}

enum ProcStatus {
    NotStarted,
    Died(Instant),
    Running {
        proc: platform::Spawned,
        started_unix: u64,
    },
    /// Explicitly stopped via the control socket — every auto-restart path
    /// (crash, OnAccess, reconfigure) treats this as "leave it alone" until
    /// an explicit `Start`.
    Stopped,
}

fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

enum ToProcess {
    Shutdown,
    Reconfigure(Unit, Option<Publisher>),
    /// A control-socket op; the resulting [`UnitStatus`] is sent back on
    /// `reply` so the caller can report what happened.
    Control {
        op: ControlOp,
        reply: oneshot::Sender<UnitStatus>,
    },
}

/// Snapshot a process's runtime state for the control protocol.
fn unit_status(name: &str, proc: &ProcStatus) -> UnitStatus {
    let (state, started_unix) = match proc {
        ProcStatus::NotStarted => (UnitState::NotStarted, None),
        ProcStatus::Stopped => (UnitState::Stopped, None),
        ProcStatus::Died(_) => (UnitState::Died, None),
        ProcStatus::Running { proc, started_unix } => {
            (UnitState::Running { pid: proc.id() }, Some(*started_unix))
        }
    };
    UnitStatus { unit: name.to_string(), state, started_unix }
}

/// Grace period an explicitly stop/restart'd process gets to exit on SIGTERM
/// before SIGKILL. Kept comfortably under the conf server's connection
/// timeout so a remote control op always gets a real reply (rather than the
/// connection being dropped mid-shutdown and the op reported as failed).
const CONTROL_SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Grace period a child gets on final supervisor shutdown before the hard
/// kill. Longer than the control-op grace because a normal shutdown isn't
/// racing a remote control reply.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(30);

/// Ask a running child to stop — gracefully first (SIGTERM on unix, the
/// shutdown event on Windows), then a hard kill after `grace` — and reap
/// it. A no-op for any non-running state.
async fn stop_proc(proc: &mut ProcStatus, grace: Duration) {
    if let ProcStatus::Running { proc: spawned, .. } = proc {
        platform::stop_proc(spawned, grace).await;
    }
}

struct Process {
    join_handle: task::JoinHandle<()>,
    tx: mpsc::UnboundedSender<ToProcess>,
}

impl Process {
    async fn run(
        mut publisher: Option<Publisher>,
        name: String,
        mut unit: Unit,
        mut rx: mpsc::UnboundedReceiver<ToProcess>,
        job: platform::Job,
    ) -> Result<()> {
        let mut proc: ProcStatus = ProcStatus::NotStarted;
        let mut default: Option<SelectAll<DefaultHandle>> =
            publish(&publisher, &name, &unit.trigger)?;
        fn publish(
            publisher: &Option<Publisher>,
            name: &str,
            trigger: &Trigger,
        ) -> Result<Option<SelectAll<DefaultHandle>>> {
            match trigger {
                Trigger::OnStart => Ok(None),
                Trigger::OnAccess(paths) => match publisher {
                    Some(publisher) => {
                        let handles = paths
                            .iter()
                            .map(|path| publisher.publish_default(path.clone()))
                            .collect::<Result<SelectAll<_>>>()?;
                        Ok(Some(handles))
                    }
                    None => {
                        warn!(
                            "unit {name}: OnAccess trigger unavailable until client \
                             config is ready"
                        );
                        Ok(None)
                    }
                },
            }
        }
        async fn wait_proc(proc: &mut ProcStatus) -> Result<ExitStatus> {
            match proc {
                ProcStatus::Running { proc, .. } => Ok(proc.wait().await?),
                ProcStatus::Died(_) | ProcStatus::NotStarted | ProcStatus::Stopped => {
                    future::pending().await
                }
            }
        }
        async fn wait_default(default: &mut Option<SelectAll<DefaultHandle>>) {
            match default {
                Some(default) => {
                    let _ = default.select_next_some().await;
                }
                None => future::pending().await,
            }
        }
        fn start(
            proc: &mut ProcStatus,
            default: &mut Option<SelectAll<DefaultHandle>>,
            cfg: &ProcessCfg,
            job: &platform::Job,
        ) {
            match task::block_in_place(|| cfg.command()) {
                Err(e) => error!("failed to setup process {} failed with {}", cfg.exe, e),
                Ok(c) => match platform::spawn(c, Some(job)) {
                    Err(e) => {
                        error!("failed to spawn process {} failed with {}", cfg.exe, e)
                    }
                    Ok(spawned) => {
                        *proc = ProcStatus::Running {
                            proc: spawned,
                            started_unix: now_unix(),
                        };
                        *default = None;
                    }
                },
            }
        }
        async fn restart_proc(
            proc: &mut ProcStatus,
            default: &mut Option<SelectAll<DefaultHandle>>,
            unit: &Unit,
            when: Instant,
            job: &platform::Job,
        ) {
            match &unit.process.restart {
                Restart::No => (),
                Restart::Yes => start(proc, default, &unit.process, job),
                Restart::RateLimited(secs) => {
                    let elapsed = when.elapsed();
                    if elapsed.as_secs_f64() > *secs {
                        start(proc, default, &unit.process, job)
                    } else {
                        sleep(Duration::from_secs_f64(*secs) - elapsed).await;
                        start(proc, default, &unit.process, job)
                    }
                }
            }
        }
        async fn maybe_restart(
            proc: &mut ProcStatus,
            default: &mut Option<SelectAll<DefaultHandle>>,
            unit: &Unit,
            job: &platform::Job,
        ) {
            match proc {
                ProcStatus::Running { .. } | ProcStatus::Stopped => (),
                ProcStatus::NotStarted => match &unit.trigger {
                    Trigger::OnAccess(_) => (),
                    Trigger::OnStart => start(proc, default, &unit.process, job),
                },
                ProcStatus::Died(when) => match &unit.trigger {
                    Trigger::OnAccess(_) => (),
                    Trigger::OnStart => {
                        let when = *when;
                        restart_proc(proc, default, unit, when, job).await
                    }
                },
            }
        }
        maybe_restart(&mut proc, &mut default, &unit, &job).await;
        loop {
            select_biased! {
                m = rx.recv().fuse() => match m {
                    Some(ToProcess::Reconfigure(new_unit, new_publisher)) => {
                        unit = new_unit;
                        publisher = new_publisher;
                        match proc {
                            // A manually-stopped unit stays stopped across a
                            // reconfigure; a running one keeps running.
                            ProcStatus::Running { .. } | ProcStatus::Stopped => (),
                            ProcStatus::NotStarted | ProcStatus::Died(_) => {
                                default = publish(&publisher, &name, &unit.trigger)?;
                                maybe_restart(&mut proc, &mut default, &unit, &job).await
                            }
                        }
                    }
                    Some(ToProcess::Control { op, reply }) => {
                        match op {
                            // Reload is supervisor-global; it's converted to a
                            // per-unit Status before reaching here, so a unit
                            // task never actually sees it.
                            ControlOp::Status | ControlOp::Reload => (),
                            ControlOp::Stop => {
                                stop_proc(&mut proc, CONTROL_SHUTDOWN_GRACE).await;
                                proc = ProcStatus::Stopped;
                                default = None;
                            }
                            ControlOp::Start => {
                                if !matches!(proc, ProcStatus::Running { .. }) {
                                    // Force-start regardless of trigger (an
                                    // explicit operator action), clearing any
                                    // Stopped latch. `start` sets `default =
                                    // None`; we must NOT re-publish the trigger
                                    // paths here — the unit's own handles are
                                    // still live, so a re-publish would bail
                                    // ("already published") and kill the task.
                                    start(&mut proc, &mut default, &unit.process, &job);
                                }
                            }
                            ControlOp::Restart => {
                                stop_proc(&mut proc, CONTROL_SHUTDOWN_GRACE).await;
                                start(&mut proc, &mut default, &unit.process, &job);
                            }
                        }
                        let _ = reply.send(unit_status(&name, &proc));
                    }
                    None | Some(ToProcess::Shutdown) => {
                        stop_proc(&mut proc, SHUTDOWN_GRACE).await;
                        break Ok(())
                    }
                },
                e = wait_proc(&mut proc).fuse() => match e {
                    Err(e) => {
                        error!("failed to wait for unit {}, failed with {}", name, e);
                        sleep(Duration::from_secs(1)).await;
                    }
                    Ok(e) => {
                        warn!("process for unit {} shutdown with {:?}", name, e);
                        proc = ProcStatus::Died(Instant::now());
                        default = publish(&publisher, &name, &unit.trigger)?;
                        maybe_restart(&mut proc, &mut default, &unit, &job).await
                    }
                },
                () = wait_default(&mut default).fuse() => match &proc {
                    ProcStatus::Running { .. } | ProcStatus::Stopped => (),
                    ProcStatus::NotStarted => start(&mut proc, &mut default, &unit.process, &job),
                    ProcStatus::Died(when) => {
                        let when = *when;
                        restart_proc(&mut proc, &mut default, &unit, when, &job).await
                    },
                },
                complete => bail!("default handle finished"),
            }
        }
    }

    fn new(
        publisher: Option<Publisher>,
        name: String,
        unit: Unit,
        job: platform::Job,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        let join_handle = task::spawn(async move {
            match Self::run(publisher, name.clone(), unit, rx, job).await {
                Err(e) => error!("unit {} failed with {}", name, e),
                Ok(()) => info!("unit {} shutdown", name),
            }
        });
        Self { join_handle, tx }
    }

    fn reconfigure(&self, unit: Unit, publisher: Option<Publisher>) {
        let _ = self.tx.send(ToProcess::Reconfigure(unit, publisher));
    }

    async fn shutdown(self) {
        let _ = self.tx.send(ToProcess::Shutdown);
        let _ = self.join_handle.await;
    }
}

fn has_on_access(units: &HashMap<String, Unit>) -> bool {
    units.values().any(|u| matches!(u.trigger, Trigger::OnAccess(_)))
}

async fn start_processes(
    publisher: &Option<Publisher>,
    units: &HashMap<String, Unit>,
    processes: &mut HashMap<String, Process>,
    job: &platform::Job,
) {
    let to_kill = processes
        .keys()
        .filter(|k| !units.contains_key(k.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    join_all(
        to_kill.into_iter().filter_map(|k| processes.remove(&k)).map(|p| p.shutdown()),
    )
    .await;
    for (name, unit) in units {
        match processes.get_mut(name) {
            Some(proc) => proc.reconfigure(unit.clone(), publisher.clone()),
            None => {
                processes.insert(
                    name.clone(),
                    Process::new(
                        publisher.clone(),
                        name.clone(),
                        unit.clone(),
                        job.clone(),
                    ),
                );
            }
        }
    }
}

/// Strip a trailing `.unit` so `resolver` and `resolver.unit` compare equal.
fn unit_key(s: &str) -> &str {
    s.strip_suffix(".unit").unwrap_or(s)
}

/// A `Reload` request from a control connection to the supervisor loop. The
/// loop reloads units from disk and replies with the new per-unit control
/// channel snapshot, over which the handler then reports `Status`.
type ReloadRequest = oneshot::Sender<HashMap<String, mpsc::UnboundedSender<ToProcess>>>;

/// Handle one control connection: read the request, drive the named units'
/// supervisor tasks, and reply with each unit's resulting status. `senders`
/// is a snapshot of the per-unit control channels taken at accept time;
/// `reload_tx` reaches the supervisor loop to service a `Reload`.
async fn handle_control_conn(
    mut stream: platform::ControlStream,
    senders: HashMap<String, mpsc::UnboundedSender<ToProcess>>,
    reload_tx: mpsc::Sender<ReloadRequest>,
) -> Result<()> {
    let req: ControlRequest = control::read_msg(&mut stream).await?;
    // A Reload is supervisor-global: ask the run loop to reload units from
    // disk, then report Status over the fresh unit set (its `units` list is
    // ignored). Every other op acts on the snapshot taken at accept time.
    let (op, senders, units) = if let ControlOp::Reload = req.op {
        let (tx, rx) = oneshot::channel();
        if reload_tx.send(tx).await.is_err() {
            let resp =
                ControlResponse::Err { reason: "supervisor is shutting down".into() };
            return control::write_msg(&mut stream, &resp).await;
        }
        match rx.await {
            Ok(new_senders) => (ControlOp::Status, new_senders, Vec::new()),
            Err(_) => {
                let resp = ControlResponse::Err { reason: "reload failed".into() };
                return control::write_msg(&mut stream, &resp).await;
            }
        }
    } else {
        (req.op, senders, req.units)
    };
    // Empty target list ⇒ every unit. Otherwise resolve each requested name
    // (suffix-insensitive) to a known unit, failing the whole request on an
    // unknown name so a typo isn't reported as success.
    let targets: Vec<String> = if units.is_empty() {
        let mut all: Vec<String> = senders.keys().cloned().collect();
        all.sort();
        all
    } else {
        let mut out = Vec::new();
        for want in &units {
            match senders.keys().find(|k| unit_key(k) == unit_key(want)) {
                Some(k) => out.push(k.clone()),
                None => {
                    let resp = ControlResponse::Err {
                        reason: format!("no unit matching {want:?}"),
                    };
                    return control::write_msg(&mut stream, &resp).await;
                }
            }
        }
        out
    };
    // Dispatch all units first, then await their replies concurrently — a
    // multi-unit request is bounded by the slowest unit, not the sum, so it
    // stays under the conf server's connection timeout.
    let mut pending = Vec::with_capacity(targets.len());
    for key in targets {
        let display = unit_key(&key).to_string();
        match senders.get(&key) {
            None => pending.push((display, None)),
            Some(tx) => {
                let (rtx, rrx) = oneshot::channel();
                // tx.send only fails if the supervisor task vanished (e.g. a
                // concurrent reload removed the unit); report it, don't hang.
                pending.push((
                    display,
                    tx.send(ToProcess::Control { op, reply: rtx }).ok().map(|()| rrx),
                ));
            }
        }
    }
    let results = join_all(pending.into_iter().map(|(display, rrx)| async move {
        match rrx {
            None => UnitStatus {
                unit: display,
                state: UnitState::NotStarted,
                started_unix: None,
            },
            // The control op itself bounds the wait (CONTROL_SHUTDOWN_GRACE);
            // this is a backstop against a wedged supervisor task.
            Some(rrx) => match timeout(Duration::from_secs(25), rrx).await {
                Ok(Ok(mut st)) => {
                    st.unit = unit_key(&st.unit).to_string();
                    st
                }
                _ => UnitStatus {
                    unit: display,
                    state: UnitState::Died,
                    started_unix: None,
                },
            },
        }
    }))
    .await;
    control::write_msg(&mut stream, &ControlResponse::Ok { units: results }).await
}

/// Parameters used to construct a [`Server`].
pub struct ServerParams {
    /// Publisher bind configuration. `None` lets the publisher pick.
    pub bind: Option<BindCfg>,
    /// Override the unit directory. `None` uses the default search.
    pub units_dir: Option<PathBuf>,
}

/// Loads the netidx client config and desired auth on demand for `OnAccess`
/// units. `OnStart` units do not require a publisher, so the supervisor does
/// not invoke this unless at least one `OnAccess` unit is configured.
pub type ClientLoader = Box<dyn Fn() -> Result<(Config, DesiredAuth)> + Send + Sync>;

/// A running activation supervisor.
///
/// Construct with [`Server::new`]; that loads the unit directory, lazily
/// brings up the publisher when any `OnAccess` unit is present, and spawns a
/// supervisor task for each unit. Call [`Server::run`] to drive the shutdown /
/// reload loop until the server is asked to terminate.
pub struct Server {
    load_client: ClientLoader,
    bind: Option<BindCfg>,
    publisher: Option<Publisher>,
    processes: HashMap<String, Process>,
    units: HashMap<String, Unit>,
    units_dir: Option<PathBuf>,
    job: platform::Job,
}

impl Server {
    async fn ensure_publisher(&mut self) {
        if self.publisher.is_some() || !has_on_access(&self.units) {
            return;
        }
        let (cfg, auth) = match (self.load_client)() {
            Ok(loaded) => loaded,
            Err(e) => {
                error!(
                    "activation: cannot load client config for OnAccess units \
                     (OnStart units continue running): {e:#}"
                );
                return;
            }
        };
        match PublisherBuilder::new(cfg)
            .desired_auth(auth)
            .bind_cfg(self.bind)
            .build()
            .await
        {
            Ok(publisher) => self.publisher = Some(publisher),
            Err(e) => error!(
                "activation: cannot start publisher for OnAccess units \
                 (OnStart units continue running): {e:#}"
            ),
        }
    }

    /// Load units, bring up the publisher if any unit needs `OnAccess`, and
    /// spawn supervisor tasks.
    pub async fn new(load_client: ClientLoader, params: ServerParams) -> Result<Self> {
        let job = platform::Job::new()?;
        let units = load_units(params.units_dir.as_ref()).await?;
        let mut server = Self {
            load_client,
            bind: params.bind,
            publisher: None,
            processes: HashMap::new(),
            units,
            units_dir: params.units_dir,
            job,
        };
        server.ensure_publisher().await;
        start_processes(
            &server.publisher,
            &server.units,
            &mut server.processes,
            &server.job,
        )
        .await;
        Ok(server)
    }

    /// Reload the unit directory from disk and reconcile. Driven on unix
    /// by SIGHUP and on every platform by the `Reload` control op.
    async fn reload(&mut self) {
        match load_units(self.units_dir.as_ref()).await {
            Err(e) => error!("could not reconfigure, could not load units {}", e),
            Ok(u) => {
                self.units = u;
                self.ensure_publisher().await;
                start_processes(
                    &self.publisher,
                    &self.units,
                    &mut self.processes,
                    &self.job,
                )
                .await;
                info!("units reloaded successfully")
            }
        }
    }

    /// Run until asked to shut down (SIGINT/SIGTERM/SIGQUIT on unix,
    /// ctrl-c / ctrl-break on Windows). A reload signal (SIGHUP on unix)
    /// triggers a unit reload from disk.
    pub async fn run(mut self) -> Result<()> {
        let mut signals = platform::Signals::new()?;
        // The local control endpoint (unix socket / named pipe) under the
        // unit directory. Lets the conf server (same host, same user) drive
        // a unit's start/stop/restart/status/reload on a role admin's
        // behalf. Best-effort: a bind failure logs and the supervisor still
        // serves units.
        let units_dir = self.units_dir.clone().or_else(default_units_dir);
        let mut control_listener = units_dir.as_deref().and_then(platform::bind_control);
        // Control handlers run in their own tasks; a `Reload` op reaches the
        // loop back through this channel so the reload runs here (where `self`
        // lives) and the handler gets the fresh unit set to report on.
        let (reload_tx, mut reload_rx) = mpsc::channel::<ReloadRequest>(8);
        loop {
            select_biased! {
                ev = signals.next().fuse() => match ev {
                    SigEvent::Shutdown => break,
                    SigEvent::Reload => self.reload().await,
                },
                req = reload_rx.recv().fuse() => {
                    if let Some(reply) = req {
                        self.reload().await;
                        let senders: HashMap<String, mpsc::UnboundedSender<ToProcess>> =
                            self.processes.iter().map(|(k, p)| (k.clone(), p.tx.clone())).collect();
                        let _ = reply.send(senders);
                    }
                }
                conn = platform::accept_control(&mut control_listener).fuse() => {
                    if let Some(stream) = conn {
                        if platform::peer_allowed(&stream) {
                            // Snapshot the per-unit control channels so a slow
                            // client never stalls this loop.
                            let senders: HashMap<String, mpsc::UnboundedSender<ToProcess>> =
                                self.processes.iter().map(|(k, p)| (k.clone(), p.tx.clone())).collect();
                            let reload_tx = reload_tx.clone();
                            task::spawn(async move {
                                if let Err(e) = handle_control_conn(stream, senders, reload_tx).await {
                                    warn!("activation control: connection error: {e}");
                                }
                            });
                        } else {
                            warn!("activation control: rejected a connection from a non-owner peer");
                        }
                    }
                }
                complete => break,
            }
        }
        start_processes(
            &self.publisher,
            &HashMap::default(),
            &mut self.processes,
            &self.job,
        )
        .await;
        if let Some(d) = &units_dir {
            platform::remove_control(d);
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::file::{ProcessCfgBuilder, UnitBuilder};
    use netidx_core::path::Path as NetidxPath;
    use std::{
        collections::BTreeSet,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    fn write_unit(dir: &std::path::Path, name: &str, trigger: Trigger) {
        let process = ProcessCfgBuilder::default()
            .exe("/bin/sleep".to_string())
            .args(vec!["60".to_string()])
            .restart(Restart::No)
            .build()
            .unwrap();
        let unit =
            UnitBuilder::default().trigger(trigger).process(process).build().unwrap();
        std::fs::write(
            dir.join(format!("{name}.unit")),
            serde_json::to_vec_pretty(&unit).unwrap(),
        )
        .unwrap();
    }

    async fn query_status(server: &Server, name: &str) -> UnitStatus {
        let (tx, rx) = oneshot::channel();
        server.processes[&format!("{name}.unit")]
            .tx
            .send(ToProcess::Control { op: ControlOp::Status, reply: tx })
            .unwrap();
        rx.await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn on_start_units_do_not_load_client_config() {
        let dir = tempfile::tempdir().unwrap();
        write_unit(dir.path(), "daemon", Trigger::OnStart);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let mut server = Server::new(
            Box::new(move || {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                bail!("missing private.key")
            }),
            ServerParams { bind: None, units_dir: Some(dir.path().to_path_buf()) },
        )
        .await
        .expect("OnStart-only supervisor must start even if client config is broken");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(server.publisher.is_none());

        // Wait briefly for the OnStart unit task to spawn the process.
        let mut running = false;
        for _ in 0..40 {
            if matches!(
                query_status(&server, "daemon").await.state,
                UnitState::Running { .. }
            ) {
                running = true;
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        assert!(running, "OnStart unit did not start");

        start_processes(
            &server.publisher,
            &HashMap::new(),
            &mut server.processes,
            &server.job,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn broken_client_config_for_on_access_does_not_block_on_start() {
        let dir = tempfile::tempdir().unwrap();
        write_unit(dir.path(), "daemon", Trigger::OnStart);
        let mut paths = BTreeSet::new();
        paths.insert(NetidxPath::from("/local/lazy"));
        write_unit(dir.path(), "lazy", Trigger::OnAccess(paths));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let mut server = Server::new(
            Box::new(move || {
                calls_ref.fetch_add(1, Ordering::SeqCst);
                bail!("missing private.key")
            }),
            ServerParams { bind: None, units_dir: Some(dir.path().to_path_buf()) },
        )
        .await
        .expect("client load failure for OnAccess must not abort supervisor startup");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(server.publisher.is_none());

        let mut running = false;
        for _ in 0..40 {
            if matches!(
                query_status(&server, "daemon").await.state,
                UnitState::Running { .. }
            ) {
                running = true;
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
        assert!(running, "OnStart unit did not start when OnAccess client config failed");
        assert!(matches!(
            query_status(&server, "lazy").await.state,
            UnitState::NotStarted
        ));

        start_processes(
            &server.publisher,
            &HashMap::new(),
            &mut server.processes,
            &server.job,
        )
        .await;
    }
}
