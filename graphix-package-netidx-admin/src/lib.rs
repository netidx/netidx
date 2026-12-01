//! netidx administration from Graphix.
//!
//! The Graphix face of `netidx_admin`: the fourth consumer of the
//! query/action + `Answerer` seams (after the strict CLI, the ratatui
//! TUI, and Atlas). Design: `design/graphix-admin.md`. The Rust in this
//! crate is BRIDGING ONLY — types, IO, and the `Answerer` seam; decision
//! and presentation logic belongs in Graphix (the no-workarounds rule).

use anyhow::{Context, Error, Result};
use arcstr::ArcStr;
use compact_str::format_compact;
use graphix_compiler::{
    Apply, BuiltIn, CompileCtx, ExecCtx, Node, Rt, Scope, TagValue, effects::Effect,
    errf, expr::ExprId, image::ImageBuf, typ::FnType,
};
use graphix_derive::builtin;
use graphix_package_core::CachedVals;
use netidx_admin::{
    answer::Answerer as _,
    ops::{self as aops, AdminTarget},
};
use netidx_admin_proto::{
    fingerprint::Fingerprint,
    policy::{AdminInfo, SlotKind},
};
use netidx_core::pack::PackError;
use netidx_derive::{FromValue, IntoValue};
use netidx_value::{ValArray, Value};
use std::{
    cmp::Ordering,
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
};

// ── errors ───────────────────────────────────────────────────────

/// Convert an op failure into the package's error union. Typed routing:
/// [`aops::password_change_required`] becomes its own variant because
/// frontends must route on it, not on message text.
pub(crate) fn admin_err(e: Error) -> Value {
    if e.downcast_ref::<ceremony::Cancelled>().is_some() {
        return errf!("Cancelled", "{e}");
    }
    if let Some(p) = aops::password_change_required(&e) {
        return errf!("PasswordChangeRequired", "{}", p.admin);
    }
    if netidx_admin::plan::install::install_incomplete(&e).is_some() {
        return errf!("InstallIncomplete", "{e:#}");
    }
    match aops::login_required(&e) {
        Some(_) => errf!("LoginRequired", "{e:#}"),
        None => errf!("Admin", "{e:#}"),
    }
}

// ── Target (opaque) ──────────────────────────────────────────────

/// The opaque `Target` value: which admin server an operation talks to,
/// shared by pointer identity like every graphix opaque handle.
#[derive(Clone)]
pub(crate) struct TargetValue(pub(crate) Arc<AdminTarget>);

/// Manual because [`AdminTarget`] holds an [`aops::AdminSession`] whose
/// credential must never reach a debug rendering.
impl std::fmt::Debug for TargetValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &*self.0 {
            #[cfg(unix)]
            AdminTarget::Local { cfg_path } => {
                f.debug_struct("Target").field("local", cfg_path).finish()
            }
            AdminTarget::Remote { session } => f
                .debug_struct("Target")
                .field("server", &session.server)
                .field("admin", &session.admin)
                .finish(),
        }
    }
}

impl PartialEq for TargetValue {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for TargetValue {}

impl PartialOrd for TargetValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TargetValue {
    fn cmp(&self, other: &Self) -> Ordering {
        Arc::as_ptr(&self.0).cmp(&Arc::as_ptr(&other.0))
    }
}

impl Hash for TargetValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state)
    }
}

graphix_package_core::impl_no_pack!(TargetValue);

graphix_package_core::abstract_wrapper!(
    TargetValue,
    static TARGET_WRAPPER = "netidx_admin::Target"
);

// ── data model mirrors ───────────────────────────────────────────
//
// Wire mirrors of the ops row types, shaped exactly as the `.gxi`
// declares them. `IntoValue` on a named struct produces the sorted-pair
// graphix struct representation; unit enum variants become tag strings
// and payload variants `(tag, payload)` — the graphix variant forms.

#[derive(Debug, Clone, IntoValue, FromValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
pub(crate) struct FingerprintV {
    pub(crate) code: String,
    pub(crate) short: String,
}

impl From<&Fingerprint> for FingerprintV {
    fn from(fp: &Fingerprint) -> Self {
        FingerprintV { code: fp.text(), short: fp.short() }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum AgreementV {
    Current { version: u64 },
    Behind { reported: Option<u64>, want: u64 },
    Unrecorded,
    Ahead { reported: u64, ca: u64 },
}

impl From<aops::drift::Agreement> for AgreementV {
    fn from(a: aops::drift::Agreement) -> Self {
        use aops::drift::Agreement as A;
        match a {
            A::Current { version } => AgreementV::Current { version },
            A::Behind { reported, want } => AgreementV::Behind { reported, want },
            A::Unrecorded => AgreementV::Unrecorded,
            A::Ahead { reported, ca } => AgreementV::Ahead { reported, ca },
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ServerDriftV {
    server: String,
    addr: String,
    perms: Option<AgreementV>,
    id_map: Option<AgreementV>,
    config: Option<AgreementV>,
    config_drift: bool,
}

impl From<aops::drift::ServerDrift> for ServerDriftV {
    fn from(d: aops::drift::ServerDrift) -> Self {
        ServerDriftV {
            server: d.server.to_string(),
            addr: d.addr.to_string(),
            perms: d.perms.map(AgreementV::from),
            id_map: d.id_map.map(AgreementV::from),
            config: d.config.map(AgreementV::from),
            config_drift: d.config_drift,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum SlotKindV {
    Signing,
    Role,
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct AdminInfoV {
    slot_id: String,
    admin: String,
    kind: SlotKindV,
    policy: ops::PolicyV,
    must_change: bool,
}

impl From<AdminInfo> for AdminInfoV {
    fn from(a: AdminInfo) -> Self {
        AdminInfoV {
            slot_id: a.slot_id.to_string(),
            admin: a.admin,
            kind: match a.kind {
                SlotKind::Signing => SlotKindV::Signing,
                SlotKind::Role => SlotKindV::Role,
            },
            policy: a.policy.into(),
            must_change: a.must_change,
        }
    }
}

pub(crate) fn rows_value<T, V: Into<Value> + From<T>>(rows: Vec<T>) -> Value {
    Value::Array(ValArray::from_iter_exact(rows.into_iter().map(|r| V::from(r).into())))
}

// ── local (async) ────────────────────────────────────────────────

#[cfg(unix)]
#[builtin]
async fn netidx_admin_local(cfg_path: Option<ArcStr>, trigger: Value) -> Value {
    let _ = trigger;
    let cfg_path = match cfg_path.map(|s| PathBuf::from(s.as_str())) {
        Some(p) if p.is_file() => p,
        Some(p) => {
            return errf!("Admin", "no admin server config at {}", p.display());
        }
        None => match netidx_admin::paths::discover_admin_server_config() {
            Ok(p) => p,
            Err(e) => return admin_err(e),
        },
    };
    TargetValue(Arc::new(AdminTarget::Local { cfg_path })).into()
}

#[cfg(not(unix))]
#[builtin]
async fn netidx_admin_local(cfg_path: Option<ArcStr>, trigger: Value) -> Value {
    let _ = (cfg_path, trigger);
    errf!(
        "Unsupported",
        "the local admin server control socket is unix-only; use connect"
    )
}

// ── drift (async) ────────────────────────────────────────────────

#[builtin]
async fn netidx_admin_drift(t: TargetValue) -> Value {
    match aops::drift::drift(&t.0).await {
        Ok(rows) => rows_value::<_, ServerDriftV>(rows),
        Err(e) => admin_err(e),
    }
}

// ── list_admins (async) ──────────────────────────────────────────

#[builtin]
async fn netidx_admin_list_admins(t: TargetValue) -> Value {
    match aops::roster::list_admins(&t.0).await {
        Ok(rows) => rows_value::<_, AdminInfoV>(rows),
        Err(e) => admin_err(e),
    }
}

// ── logout (async) ───────────────────────────────────────────────

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum LogoutOutcomeV {
    Revoked,
    NotRevoked(String),
    NotCached,
}

#[builtin]
async fn netidx_admin_logout(t: TargetValue) -> Value {
    let (_, fingerprint) = match t.remote() {
        Ok(r) => r,
        Err(e) => return admin_err(e),
    };
    match aops::logout(aops::LogoutSelection::Ca(fingerprint)).await {
        Ok(out) => match out.into_iter().next().map(|l| l.outcome) {
            Some(aops::LogoutOutcome::Revoked) => LogoutOutcomeV::Revoked,
            Some(aops::LogoutOutcome::NotRevoked(why)) => LogoutOutcomeV::NotRevoked(why),
            Some(aops::LogoutOutcome::NotCached) | None => LogoutOutcomeV::NotCached,
        }
        .into(),
        Err(e) => admin_err(e),
    }
}

// ── parse_fingerprint (sync, pure) ───────────────────────────────

#[builtin]
fn netidx_admin_parse_fingerprint(code: &str) -> Value {
    match Fingerprint::parse_text(code) {
        Ok(fp) => FingerprintV::from(&fp).into(),
        Err(e) => errf!("Admin", "{e:#}"),
    }
}

// ── identicon (sync, pure) ───────────────────────────────────────

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct RgbV {
    r: u8,
    g: u8,
    b: u8,
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct IdenticonV {
    cells: Vec<Vec<bool>>,
    color: RgbV,
}

#[builtin]
fn netidx_admin_identicon(fp: FingerprintV) -> Value {
    match Fingerprint::parse_text(&fp.code) {
        Ok(fp) => {
            let (r, g, b) = fp.identicon_color();
            IdenticonV {
                cells: fp.identicon_cells().iter().map(|row| row.to_vec()).collect(),
                color: RgbV { r, g, b },
            }
            .into()
        }
        Err(e) => errf!("Admin", "{e:#}"),
    }
}

// ── info (sync, pure) ────────────────────────────────────────────

#[cfg_attr(not(unix), allow(dead_code))]
#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum TargetInfoV {
    Local { cfg_path: String },
    Remote { server: String, admin: String, identity: ceremony::CaIdentityV },
}

#[builtin]
fn netidx_admin_info(t: &TargetValue) -> Value {
    match &*t.0 {
        #[cfg(unix)]
        AdminTarget::Local { cfg_path } => {
            TargetInfoV::Local { cfg_path: cfg_path.display().to_string() }
        }
        AdminTarget::Remote { session } => TargetInfoV::Remote {
            server: session.server.to_string(),
            admin: session.admin.clone(),
            identity: (&session.identity).into(),
        },
    }
    .into()
}

// ── session ceremonies: connect, change_password_at ──────────────

/// What a session ceremony runs once its credentials are in hand.
pub(crate) trait SessionKind: fmt::Debug + Send + Sync + 'static {
    const NAME: &str;
    /// Where the builtin `NAME` takes `#admin`, `#password`, `#ca_dir`,
    /// `#glyph` and `server`, among its arguments.
    const ADMIN: usize;
    const PASSWORD: usize;
    const CA_DIR: usize;
    const GLYPH: usize;
    const SERVER: usize;

    /// `args` holds every argument's value, the kind's own labeled args
    /// among them.
    fn run(
        addr: SocketAddr,
        ca_dir: Option<PathBuf>,
        admin: Option<String>,
        password: Option<netidx_admin_proto::Secret>,
        args: &CachedVals,
    ) -> Result<ceremony::BoxOp>;
}

/// A ceremony that opens a session from scratch. It takes the labeled
/// args `#admin`, `#password`, `#ca_dir` and `#glyph` (the CA
/// fingerprint already confirmed out of band — a matching identity is
/// accepted without asking), the kind's own, and `server`, the trigger.
#[derive(Debug)]
pub(crate) struct SessionCeremony<K: SessionKind> {
    trigger: ceremony::Trigger,
    out: TagValue,
    ph: PhantomData<K>,
}

impl<R: Rt, K: SessionKind> BuiltIn<R> for SessionCeremony<K> {
    const EFFECT: Effect = Effect::Async;
    const NAME: &str = K::NAME;

    fn init<'a, 'b, 'c, 'd>(
        _ctx: &'a mut CompileCtx<R>,
        _typ: &'a FnType,
        _resolved: Option<&'d FnType>,
        _scope: &'b Scope,
        from: &'c [Node<R>],
        _top_id: ExprId,
    ) -> Result<Box<dyn Apply<R>>> {
        Ok(Box::new(SessionCeremony::<K> {
            trigger: ceremony::Trigger::new(from),
            out: TagValue::phantom(),
            ph: PhantomData,
        }))
    }

    fn image_decode(
        _ctx: &mut ExecCtx<'_, R>,
        _from: &[Node<R>],
        buf: &mut &[u8],
    ) -> Result<Box<dyn Apply<R>>, PackError> {
        Ok(Box::new(SessionCeremony::<K> {
            trigger: ceremony::Trigger::image_decode(buf)?,
            out: TagValue::phantom(),
            ph: PhantomData,
        }))
    }
}

impl<R: Rt, K: SessionKind> Apply<R> for SessionCeremony<K> {
    fn image_encode(&self, buf: &mut ImageBuf) -> Result<(), PackError> {
        self.trigger.image_encode(buf)
    }

    fn update(&mut self, ctx: &mut ExecCtx<'_, R>, from: &mut [Node<R>]) -> &TagValue {
        let Some(args) = self.trigger.tick(ctx, from, K::SERVER) else {
            return self.out.ride();
        };
        let started = (|| -> Result<Value> {
            let server = args.value(K::SERVER);
            let addr: SocketAddr = ops::req_string(server, "server")?
                .parse()
                .context("bad server address")?;
            let op = K::run(
                addr,
                ops::opt_string(args.value(K::CA_DIR))?.map(PathBuf::from),
                ops::opt_string(args.value(K::ADMIN))?,
                ops::opt_string(args.value(K::PASSWORD))?.map(netidx_admin_proto::Secret),
                args,
            )?;
            let glyph = ops::opt_glyph(args.value(K::GLYPH))?;
            Ok(ceremony::start_ceremony(ctx, glyph, op))
        })();
        self.out.set(TagValue::fired(match started {
            Ok(v) => v,
            Err(e) => errf!("Admin", "{e:#}"),
        }))
    }

    fn sleep(&mut self, _ctx: &mut ExecCtx<'_, R>) {}
}

/// Open an authenticated remote-admin session; `Done` carries the
/// `Target`.
#[derive(Debug)]
pub(crate) struct ConnectKind;

impl SessionKind for ConnectKind {
    const NAME: &str = crate::sig::netidx_admin_connect::NAME;
    const ADMIN: usize = crate::sig::netidx_admin_connect::index::admin;
    const PASSWORD: usize = crate::sig::netidx_admin_connect::index::password;
    const CA_DIR: usize = crate::sig::netidx_admin_connect::index::ca_dir;
    const GLYPH: usize = crate::sig::netidx_admin_connect::index::glyph;
    const SERVER: usize = crate::sig::netidx_admin_connect::index::server;

    fn run(
        addr: SocketAddr,
        ca_dir: Option<PathBuf>,
        admin: Option<String>,
        password: Option<netidx_admin_proto::Secret>,
        _args: &CachedVals,
    ) -> Result<ceremony::BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let mut session =
                    aops::open_admin_session(ans, Some(addr), ca_dir, admin, password)
                        .await?;
                // Exchange the password for a bearer token — which is also
                // where the password is VERIFIED (a password session is a
                // credential holder; the server checks on first use) and
                // where PasswordChangeRequired surfaces. The cached token
                // is what keeps every later op on this target quiet.
                match aops::cache_session(&mut session, aops::Retention::ProcessLifetime)
                    .await
                {
                    Ok(Some(logged)) => {
                        if let Some(why) = logged.unsealed {
                            ans.note(&format_compact!(
                                "{why}; this login lasts until the process exits"
                            ));
                        }
                    }
                    Ok(None) => (),
                    Err(e) => return Err(e),
                }
                Ok(TargetValue(Arc::new(AdminTarget::Remote { session })).into())
            })
        }))
    }
}

type Connect = SessionCeremony<ConnectKind>;

/// Change an admin's password over a fresh password session — the
/// route when `connect` is refused with `PasswordChangeRequired`, where
/// no `Target` exists to hand `change_password`. Its own labeled arg is
/// `#new_password`.
#[derive(Debug)]
pub(crate) struct ChangePasswordAtKind;

impl SessionKind for ChangePasswordAtKind {
    const NAME: &str = crate::sig::netidx_admin_change_password_at::NAME;
    const ADMIN: usize = crate::sig::netidx_admin_change_password_at::index::admin;
    const PASSWORD: usize = crate::sig::netidx_admin_change_password_at::index::password;
    const CA_DIR: usize = crate::sig::netidx_admin_change_password_at::index::ca_dir;
    const GLYPH: usize = crate::sig::netidx_admin_change_password_at::index::glyph;
    const SERVER: usize = crate::sig::netidx_admin_change_password_at::index::server;

    fn run(
        addr: SocketAddr,
        ca_dir: Option<PathBuf>,
        admin: Option<String>,
        password: Option<netidx_admin_proto::Secret>,
        args: &CachedVals,
    ) -> Result<ceremony::BoxOp> {
        let at = crate::sig::netidx_admin_change_password_at::index::new_password;
        let new_password =
            ops::opt_string(args.value(at))?.map(netidx_admin_proto::Secret);
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let session = aops::open_admin_password_session(
                    ans,
                    Some(addr),
                    ca_dir,
                    admin,
                    password,
                )
                .await?;
                let target = AdminTarget::Remote { session };
                aops::roster::change_password(ans, &target, new_password).await?;
                Ok(Value::Null)
            })
        }))
    }
}

type ChangePasswordAt = SessionCeremony<ChangePasswordAtKind>;

// ── package registration ─────────────────────────────────────────

graphix_derive::defpackage! {
    builtins => [
        netidx_admin_local,
        netidx_admin_drift,
        netidx_admin_list_admins,
        netidx_admin_logout,
        netidx_admin_parse_fingerprint,
        netidx_admin_identicon,
        netidx_admin_info,
        Connect,
        ChangePasswordAt,
        ceremony::Events,
        ceremony::Answer,
        ops::ListQueue,
        ops::ApproveReq,
        ops::ApproveRenewals,
        ops::Deny,
        ops::Issued,
        ops::Revoke,
        ops::ListPendingDelegations,
        ops::ApproveDelegation,
        ops::DenyDelegation,
        ops::ListServers,
        ops::ListServiceServers,
        ops::ServiceControl,
        ops::SetReadGate,
        ops::RemoveServer,
        ops::ReconcileCa,
        ops::ChangePassword,
        ops::netidx_admin_list_resolver_clusters,
        ops::netidx_admin_show_perms,
        ops::netidx_admin_set_perm,
        ops::netidx_admin_remove_perm,
        ops::netidx_admin_show_id_map,
        ops::netidx_admin_id_map_add_group,
        ops::netidx_admin_id_map_remove_group,
        ops::netidx_admin_id_map_add_user,
        ops::netidx_admin_id_map_remove_user,
        ops::netidx_admin_id_map_add_member,
        ops::netidx_admin_id_map_remove_member,
        ops::netidx_admin_add_role_admin,
        ops::netidx_admin_reset_password,
        ops::netidx_admin_set_admin_policy,
        ops::netidx_admin_remove_admin,
        ops::netidx_admin_discover,
        ops::netidx_admin_discover_domains,
        ops::IdentityAt,
        ops::netidx_admin_local_domain,
        local::netidx_admin_installs,
        local::netidx_admin_sync_check,
        local::netidx_admin_ca_credentials,
        local::netidx_admin_units_dir,
        local::netidx_admin_local_resolver_base,
        local::netidx_admin_installable_roles,
        local::netidx_admin_list_units,
        local::netidx_admin_control_units,
        local::netidx_admin_install_unit,
        local::netidx_admin_remove_unit,
        local::netidx_admin_unit_template,
        lifecycle::Install,
        lifecycle::Join,
        lifecycle::netidx_admin_parent_candidates,
        lifecycle::AddParent,
        lifecycle::RestoreStage,
        lifecycle::RestoreFinish,
        lifecycle::Uninstall,
        lifecycle::netidx_admin_install_service,
        lifecycle::netidx_admin_escalate_command,
        lifecycle::netidx_admin_verify_system_service,
        local::Renew,
        local::Update,
        local::Backup,
        local::AutoApprove,
        local::RecoveryRotate,
        local::ExternalCsr,
        local::ExternalInstall,
    ],
}

mod ceremony;
mod lifecycle;
mod local;
mod ops;

#[cfg(all(test, unix))]
mod e2e;
#[cfg(test)]
mod test;
#[cfg(all(test, unix))]
mod tui_test;
