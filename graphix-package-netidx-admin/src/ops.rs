//! The remote-admin query/action surface.
//!
//! Two shapes, mirroring how the ratatui TUI drives the same
//! `netidx_admin::ops` functions:
//!
//! - **Remote ceremonies** ([`RemoteOp`] / [`RemoteCeremony`]): the
//!   answerer-threaded ops (queue, revoke, delegation, servers). Each
//!   takes a `Target` and runs with the session's server + admin name
//!   and a pinned-glyph answerer, so in steady state no questions fire —
//!   but a session-cache expiry honestly surfaces a `Secret` question
//!   instead of failing.
//! - **Plain async builtins**: the `AdminTarget`-based ops (roster,
//!   id-map, clusters) that never converse.

use crate::{
    FingerprintV, TargetValue, admin_err,
    ceremony::{self, BoxOp, Trigger},
    get_target, rows_value,
};
use anyhow::{Result, anyhow, bail};
use arcstr::ArcStr;
use enumflags2::BitFlags;
use graphix_compiler::{
    Apply, BuiltIn, CompileCtx, ExecCtx, Node, Rt, Scope, TagValue, effects::Effect,
    errf, expr::ExprId, image::ImageBuf, typ::FnType,
};
use graphix_derive::builtin;
use graphix_package_core::{
    CachedArgsAsync, CachedVals, EvalCachedAsync, unit_image_state,
};
use netidx::resolver_server::config::ReadGate;
use netidx_admin::{
    discovery,
    ops::{self, AdminTarget, RecordedEdit},
    paths,
    plan::enroll,
    provenance::InstallRecord,
    transport,
};
use netidx_admin_proto::{
    AdminServerId, PeerResult, Role, Secret, ServiceUnit, ServiceUnitDef,
    fingerprint::Fingerprint, policy::Policy,
};
use netidx_core::pack::PackError;
use netidx_derive::{FromValue, IntoValue};
use netidx_value::{FromValue, Value};
use std::{fmt::Debug, marker::PhantomData, net::SocketAddr, time::Duration};

// ── shared conversions ───────────────────────────────────────────

fn roles_value(roles: BitFlags<Role>) -> Vec<String> {
    roles.iter().map(|r| format!("{r:?}")).collect()
}

fn parse_roles(names: &[String]) -> Result<BitFlags<Role>> {
    let mut out = BitFlags::empty();
    for n in names {
        out.insert(match n.as_str() {
            "Ca" => Role::Ca,
            "Resolver" => Role::Resolver,
            "IdMap" => Role::IdMap,
            n => bail!("unknown role {n}: expected Ca, Resolver, or IdMap"),
        });
    }
    Ok(out)
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct PeerResultV {
    server: String,
    addr: String,
    error: Option<String>,
}

impl From<PeerResult> for PeerResultV {
    fn from(p: PeerResult) -> Self {
        PeerResultV {
            server: p.server.to_string(),
            addr: p.addr.to_string(),
            error: p.error,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct QueueItemV {
    code: Option<FingerprintV>,
    kind: String,
    requested_name: String,
    requested_validity: Duration,
    age_secs: u64,
    peer: String,
    verified_renewal: bool,
    enroll_listen: Option<String>,
    requested_roles: Vec<String>,
    cluster_base: Option<String>,
    replaces_serial: Option<u64>,
}

impl From<ops::queue::QueueItem> for QueueItemV {
    fn from(q: ops::queue::QueueItem) -> Self {
        QueueItemV {
            code: q.code.as_ref().map(FingerprintV::from),
            kind: format!("{:?}", q.kind),
            requested_name: q.requested_name,
            requested_validity: q.requested_validity,
            age_secs: q.age_secs,
            peer: q.peer,
            verified_renewal: q.verified_renewal,
            enroll_listen: q.enroll_listen.map(|a| a.to_string()),
            requested_roles: roles_value(q.requested_roles),
            cluster_base: q.cluster_base,
            replaces_serial: q.replaces_serial,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ApproveOutcomeV {
    requested_name: String,
    enroll_listen: Option<String>,
    id_map_groups: Vec<String>,
    warnings: Vec<String>,
}

impl From<ops::queue::ApproveOutcome> for ApproveOutcomeV {
    fn from(o: ops::queue::ApproveOutcome) -> Self {
        ApproveOutcomeV {
            requested_name: o.requested_name,
            enroll_listen: o.enroll_listen.map(|a| a.to_string()),
            id_map_groups: o.id_map_groups,
            warnings: o.warnings,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct RenewalResultV {
    requested_name: String,
    error: Option<String>,
}

impl From<ops::queue::RenewalResult> for RenewalResultV {
    fn from(r: ops::queue::RenewalResult) -> Self {
        RenewalResultV { requested_name: r.requested_name, error: r.error }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct IssuedEntryV {
    serial: u64,
    name: String,
    spki_fp: String,
    not_after_unix: u64,
    revoked: bool,
}

impl From<netidx_admin_proto::IssuedEntry> for IssuedEntryV {
    fn from(e: netidx_admin_proto::IssuedEntry) -> Self {
        IssuedEntryV {
            serial: e.serial,
            name: e.name,
            spki_fp: e.spki_fp,
            not_after_unix: e.not_after_unix,
            revoked: e.revoked,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct RevokeOutcomeV {
    revoked: Vec<IssuedEntryV>,
    warnings: Vec<String>,
    operation_id: Option<String>,
    peers: Vec<PeerResultV>,
}

impl From<ops::revoke::RevokeOutcome> for RevokeOutcomeV {
    fn from(o: ops::revoke::RevokeOutcome) -> Self {
        RevokeOutcomeV {
            revoked: o.revoked.into_iter().map(IssuedEntryV::from).collect(),
            warnings: o.warnings,
            operation_id: o.operation_id.map(|o| o.to_string()),
            peers: o.peers.into_iter().map(PeerResultV::from).collect(),
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct PendingDelegationV {
    code: FingerprintV,
    proposed_path: String,
    parent_base: String,
    child_base: String,
    parent: Vec<String>,
    child: Vec<String>,
    approved: bool,
    age_secs: u64,
    peer: String,
}

impl From<ops::delegation::PendingDelegation> for PendingDelegationV {
    fn from(d: ops::delegation::PendingDelegation) -> Self {
        PendingDelegationV {
            code: FingerprintV::from(&d.code),
            proposed_path: d.proposed_path,
            parent_base: d.parent_base,
            child_base: d.child_base,
            parent: d.parent.iter().map(|a| a.addr.to_string()).collect(),
            child: d.child.iter().map(|a| a.addr.to_string()).collect(),
            approved: d.approved,
            age_secs: d.age_secs,
            peer: d.peer,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct DelegationDecisionV {
    proposed_path: String,
    peers: Vec<PeerResultV>,
}

impl From<ops::delegation::DelegationDecision> for DelegationDecisionV {
    fn from(d: ops::delegation::DelegationDecision) -> Self {
        DelegationDecisionV {
            proposed_path: d.proposed_path,
            peers: d.peers.into_iter().map(PeerResultV::from).collect(),
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ServerInfoV {
    id: String,
    addr: String,
    roles: Vec<String>,
    state: String,
    resolver: Option<String>,
    cluster_base: Option<String>,
    cluster_state: Option<String>,
    ca: bool,
    read_gate: Option<ReadGateV>,
}

/// A read gate as a server reports it.
#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum ReadGateV {
    Open,
    Shut,
    Until(chrono::DateTime<chrono::Utc>),
}

impl From<ReadGate> for ReadGateV {
    fn from(g: ReadGate) -> Self {
        match g {
            ReadGate::No => ReadGateV::Open,
            ReadGate::Yes => ReadGateV::Shut,
            ReadGate::Until(t) => ReadGateV::Until(t),
        }
    }
}

/// A gate to set: the reported forms, or shut for a while from now.
#[derive(Debug, Clone, FromValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum GateRequestV {
    Open,
    Shut,
    Until(chrono::DateTime<chrono::Utc>),
    ShutFor(Duration),
}

impl TryFrom<GateRequestV> for ReadGate {
    type Error = anyhow::Error;

    fn try_from(g: GateRequestV) -> Result<ReadGate> {
        Ok(match g {
            GateRequestV::Open => ReadGate::No,
            GateRequestV::Shut => ReadGate::Yes,
            GateRequestV::Until(t) => ReadGate::Until(t),
            GateRequestV::ShutFor(d) => ops::servers::read_gate_for(d)?,
        })
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ServiceServerV {
    id: String,
    addr: String,
    base: String,
    roles: Vec<String>,
}

impl From<ops::service::ServiceServer> for ServiceServerV {
    fn from(s: ops::service::ServiceServer) -> Self {
        ServiceServerV {
            id: s.id.to_string(),
            addr: s.addr.to_string(),
            base: s.base,
            roles: roles_value(s.roles),
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum UnitStateV {
    NotStarted,
    Running(Option<u32>),
    Stopped,
    Died,
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ServiceUnitDefV {
    exe: String,
    args: Vec<String>,
    trigger: String,
    restart: String,
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ServiceUnitV {
    unit: String,
    state: UnitStateV,
    definition: Option<ServiceUnitDefV>,
}

impl From<ServiceUnit> for ServiceUnitV {
    fn from(u: ServiceUnit) -> Self {
        use netidx_activation::control::UnitState as S;
        ServiceUnitV {
            unit: u.unit,
            state: match u.state {
                S::NotStarted => UnitStateV::NotStarted,
                S::Running { pid } => UnitStateV::Running(pid),
                S::Stopped => UnitStateV::Stopped,
                S::Died => UnitStateV::Died,
            },
            definition: u.definition.map(
                |ServiceUnitDef { exe, args, trigger, restart }| ServiceUnitDefV {
                    exe,
                    args,
                    trigger,
                    restart,
                },
            ),
        }
    }
}

#[derive(Debug, Clone, FromValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
enum ServiceOpV {
    Start,
    Stop,
    Restart,
    Status,
}

impl From<ServiceOpV> for netidx_activation::control::ControlOp {
    fn from(op: ServiceOpV) -> Self {
        use netidx_activation::control::ControlOp as C;
        match op {
            ServiceOpV::Start => C::Start,
            ServiceOpV::Stop => C::Stop,
            ServiceOpV::Restart => C::Restart,
            ServiceOpV::Status => C::Status,
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct PermEntryV {
    path: String,
    entity: String,
    bits: String,
}

fn perm_entries(p: &netidx::resolver_server::config::PMap) -> Value {
    let mut rows: Vec<PermEntryV> = netidx_admin::perms::iter(p)
        .map(|(path, entity, bits)| PermEntryV {
            path: path.to_string(),
            entity: entity.to_string(),
            bits: bits.to_string(),
        })
        .collect();
    rows.sort_by(|a, b| (&a.path, &a.entity).cmp(&(&b.path, &b.entity)));
    rows_value::<_, PermEntryV>(rows)
}

impl From<ops::servers::ServerInfo> for ServerInfoV {
    fn from(s: ops::servers::ServerInfo) -> Self {
        ServerInfoV {
            id: s.id.to_string(),
            addr: s.addr.to_string(),
            roles: roles_value(s.roles),
            state: format!("{:?}", s.state),
            resolver: s.resolver.map(|r| r.addr.to_string()),
            cluster_base: s.cluster_base.clone(),
            cluster_state: s.cluster_state.map(|c| format!("{c:?}")),
            ca: s.ca,
            read_gate: s.read_gate.map(ReadGateV::from),
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct RemoveServerOutcomeV {
    version: u64,
    operation_id: Option<String>,
    revoked: u64,
    removed: bool,
    affected_clusters: Vec<String>,
    peers: Vec<PeerResultV>,
    crl_peers: Vec<PeerResultV>,
    gated: Option<PeerResultV>,
}

impl From<netidx_admin::transport::RemoveServerOutcome> for RemoveServerOutcomeV {
    fn from(o: netidx_admin::transport::RemoveServerOutcome) -> Self {
        RemoveServerOutcomeV {
            version: o.version,
            operation_id: o.operation_id.map(|o| o.to_string()),
            revoked: o.revoked,
            removed: o.removed,
            affected_clusters: o.affected_clusters,
            peers: o.peers.into_iter().map(PeerResultV::from).collect(),
            crl_peers: o.crl_peers.into_iter().map(PeerResultV::from).collect(),
            gated: o.gated.map(PeerResultV::from),
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct ReconcileOutcomeV {
    operation: String,
    peers: Vec<PeerResultV>,
}

#[derive(Debug, Clone, IntoValue, FromValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
pub(crate) struct PolicyV {
    pub(crate) allowed_san: Vec<String>,
    pub(crate) max_validity: Duration,
    pub(crate) id_map_groups: Vec<String>,
    pub(crate) server_enroll_scopes: Vec<String>,
    pub(crate) server_enroll_roles: Vec<String>,
    pub(crate) perms_edit_scopes: Vec<String>,
    pub(crate) may_manage_admins: bool,
    pub(crate) service_control_scopes: Vec<String>,
}

impl From<Policy> for PolicyV {
    fn from(p: Policy) -> Self {
        PolicyV {
            allowed_san: p.allowed_san,
            max_validity: p.max_validity,
            id_map_groups: p.id_map_groups,
            server_enroll_scopes: p.server_enroll_scopes,
            server_enroll_roles: roles_value(p.server_enroll_roles),
            perms_edit_scopes: p.perms_edit_scopes,
            may_manage_admins: p.may_manage_admins,
            service_control_scopes: p.service_control_scopes,
        }
    }
}

impl TryFrom<PolicyV> for Policy {
    type Error = anyhow::Error;

    fn try_from(p: PolicyV) -> Result<Policy> {
        Ok(Policy {
            allowed_san: p.allowed_san,
            max_validity: p.max_validity,
            id_map_groups: p.id_map_groups,
            server_enroll_scopes: p.server_enroll_scopes,
            server_enroll_roles: parse_roles(&p.server_enroll_roles)?,
            perms_edit_scopes: p.perms_edit_scopes,
            may_manage_admins: p.may_manage_admins,
            service_control_scopes: p.service_control_scopes,
        })
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct IdentityV {
    name: String,
    primary_group: String,
    groups: Vec<String>,
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct IdMapV {
    default_group: Option<String>,
    groups: Vec<String>,
    identities: Vec<IdentityV>,
}

impl From<netidx_id_map::file::IdMap> for IdMapV {
    fn from(m: netidx_id_map::file::IdMap) -> Self {
        IdMapV {
            default_group: m.default_group.map(|g| g.to_string()),
            groups: m.groups.iter().map(|g| g.to_string()).collect(),
            identities: m
                .identities
                .iter()
                .map(|(name, id)| IdentityV {
                    name: name.to_string(),
                    primary_group: id.primary_group.to_string(),
                    groups: id.groups.iter().map(|g| g.to_string()).collect(),
                })
                .collect(),
        }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct RecordedEditV {
    version: u64,
    changed: bool,
}

impl From<RecordedEdit> for RecordedEditV {
    fn from(e: RecordedEdit) -> Self {
        RecordedEditV { version: e.version, changed: e.changed }
    }
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct DiscoveredV {
    addrs: Vec<String>,
    port: u16,
    domain: String,
    roles: Vec<String>,
    fp_short: String,
}

impl From<discovery::Discovered> for DiscoveredV {
    fn from(d: discovery::Discovered) -> Self {
        DiscoveredV {
            addrs: d.addrs.iter().map(|a| a.to_string()).collect(),
            port: d.port,
            domain: d.domain,
            roles: roles_value(d.roles),
            fp_short: d.fp_short,
        }
    }
}

// ── config value helpers ─────────────────────────────────────────

pub(crate) fn opt_string(v: Option<&Value>) -> Result<Option<String>> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.to_string())),
        Some(v) => bail!("expected a string or null, got {v}"),
    }
}

pub(crate) fn req_string(v: Option<&Value>, what: &str) -> Result<String> {
    match opt_string(v)? {
        Some(s) => Ok(s),
        None => bail!("{what} is required"),
    }
}

/// A `[Fingerprint, null]` arg: the CA fingerprint already confirmed.
pub(crate) fn opt_glyph(v: Option<&Value>) -> Result<Option<Fingerprint>> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let fp = FingerprintV::from_value(v.clone())?;
            Ok(Some(Fingerprint::parse_text(&fp.code)?))
        }
    }
}

/// An admin server's immutable id, as `ServerInfo.id` shows it.
fn server_id(v: Option<&Value>) -> Result<AdminServerId> {
    let id = req_string(v, "the server id")?;
    Ok(AdminServerId(id.parse().map_err(|e| anyhow!("bad server id: {e}"))?))
}

/// The trailing `Target` arg of a ceremony.
fn target_arg(v: Option<&Value>) -> Option<TargetValue> {
    match v? {
        Value::Abstract(a) => a.downcast_ref::<TargetValue>().cloned(),
        _ => None,
    }
}

fn opt_bool(v: Option<&Value>, default: bool) -> Result<bool> {
    match v {
        None | Some(Value::Null) => Ok(default),
        Some(Value::Bool(b)) => Ok(*b),
        Some(v) => bail!("expected a bool, got {v}"),
    }
}

fn string_list(v: Option<&Value>) -> Result<Vec<String>> {
    match v {
        None | Some(Value::Null) => Ok(vec![]),
        Some(Value::Array(a)) => a
            .iter()
            .map(|v| match v {
                Value::String(s) => Ok(s.to_string()),
                v => bail!("expected a string, got {v}"),
            })
            .collect(),
        Some(v) => bail!("expected an array of strings, got {v}"),
    }
}

// ── the remote-ceremony builtin family ───────────────────────────

/// The connection facts a remote op runs with, taken from the target's
/// authenticated session.
pub(crate) struct ConnInfo {
    pub(crate) server: SocketAddr,
    pub(crate) admin: String,
}

impl TargetValue {
    /// The remote session's facts, or an error for a Local target —
    /// these ops live on the admin plane.
    pub(crate) fn remote(&self) -> Result<(ConnInfo, Fingerprint)> {
        match &*self.0 {
            AdminTarget::Remote { session } => Ok((
                ConnInfo { server: session.server, admin: session.admin.clone() },
                session.identity.fingerprint.clone(),
            )),
            #[cfg(unix)]
            AdminTarget::Local { .. } => Err(anyhow!(
                "this operation needs an authenticated remote session — use connect"
            )),
        }
    }
}

pub(crate) trait RemoteOp: Debug + Send + Sync + 'static {
    const NAME: &'static str;
    /// Where the builtin `NAME` takes its `Target`, the trigger.
    const TARGET: usize;
    /// Build the ceremony's op from the latest config values. An error
    /// becomes the mint site's error value.
    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp>;
}

#[derive(Debug)]
pub(crate) struct RemoteCeremony<T: RemoteOp> {
    trigger: Trigger,
    out: TagValue,
    ph: PhantomData<T>,
}

impl<R: Rt, T: RemoteOp> BuiltIn<R> for RemoteCeremony<T> {
    const EFFECT: Effect = Effect::Async;
    const NAME: &str = T::NAME;

    fn init<'a, 'b, 'c, 'd>(
        _ctx: &'a mut CompileCtx<R>,
        _typ: &'a FnType,
        _resolved: Option<&'d FnType>,
        _scope: &'b Scope,
        from: &'c [Node<R>],
        _top_id: ExprId,
    ) -> Result<Box<dyn Apply<R>>> {
        Ok(Box::new(RemoteCeremony::<T> {
            trigger: Trigger::new(from),
            out: TagValue::phantom(),
            ph: PhantomData,
        }))
    }

    fn image_decode(
        _ctx: &mut ExecCtx<'_, R>,
        _from: &[Node<R>],
        buf: &mut &[u8],
    ) -> Result<Box<dyn Apply<R>>, PackError> {
        Ok(Box::new(RemoteCeremony::<T> {
            trigger: Trigger::image_decode(buf)?,
            out: TagValue::phantom(),
            ph: PhantomData,
        }))
    }
}

impl<R: Rt, T: RemoteOp> Apply<R> for RemoteCeremony<T> {
    fn image_encode(&self, buf: &mut ImageBuf) -> Result<(), PackError> {
        self.trigger.image_encode(buf)
    }

    fn update(&mut self, ctx: &mut ExecCtx<'_, R>, from: &mut [Node<R>]) -> &TagValue {
        let Some(args) = self.trigger.tick(ctx, from, T::TARGET) else {
            return self.out.ride();
        };
        let Some(target) = target_arg(args.value(T::TARGET)) else {
            return self.out.ride();
        };
        let (conn, fp) = match target.remote() {
            Ok(r) => r,
            Err(e) => return self.out.set(TagValue::fired(admin_err(e))),
        };
        match T::op(args, conn) {
            Ok(op) => {
                self.out.set(TagValue::fired(ceremony::start_ceremony(ctx, Some(fp), op)))
            }
            Err(e) => self.out.set(TagValue::fired(errf!("Admin", "{e:#}"))),
        }
    }

    fn sleep(&mut self, _ctx: &mut ExecCtx<'_, R>) {}
}

// ── the remote ops ───────────────────────────────────────────────

#[derive(Debug)]
pub(crate) struct ListQueueOp;

impl RemoteOp for ListQueueOp {
    const NAME: &'static str = crate::sig::netidx_admin_list_queue::NAME;
    const TARGET: usize = crate::sig::netidx_admin_list_queue::index::t;

    fn op(_cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let rows = ops::queue::list_queue(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                )
                .await?;
                Ok(rows_value::<_, QueueItemV>(rows))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ApproveOp;

impl RemoteOp for ApproveOp {
    const NAME: &'static str = crate::sig::netidx_admin_approve::NAME;
    const TARGET: usize = crate::sig::netidx_admin_approve::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_approve::index as a;
        let groups = string_list(cfg.value(a::groups))?;
        let no_id_map = opt_bool(cfg.value(a::no_id_map), false)?;
        let code = req_string(cfg.value(a::code), "the request code")?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let out = ops::queue::approve(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    &code,
                    &groups,
                    no_id_map,
                )
                .await?;
                Ok(ApproveOutcomeV::from(out).into())
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ApproveRenewalsOp;

impl RemoteOp for ApproveRenewalsOp {
    const NAME: &'static str = crate::sig::netidx_admin_approve_renewals::NAME;
    const TARGET: usize = crate::sig::netidx_admin_approve_renewals::index::t;

    fn op(_cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let rows = ops::queue::approve_renewals(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                )
                .await?;
                Ok(rows_value::<_, RenewalResultV>(rows))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct DenyOp;

impl RemoteOp for DenyOp {
    const NAME: &'static str = crate::sig::netidx_admin_deny::NAME;
    const TARGET: usize = crate::sig::netidx_admin_deny::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_deny::index as a;
        let reason = opt_string(cfg.value(a::reason))?;
        let code = req_string(cfg.value(a::code), "the request code")?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let denied = ops::queue::deny(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    &code,
                    reason.as_deref(),
                )
                .await?;
                Ok(Value::String(ArcStr::from(denied.as_str())))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct IssuedOp;

impl RemoteOp for IssuedOp {
    const NAME: &'static str = crate::sig::netidx_admin_issued::NAME;
    const TARGET: usize = crate::sig::netidx_admin_issued::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_issued::index as a;
        let include_revoked = opt_bool(cfg.value(a::include_revoked), false)?;
        let name_filter = opt_string(cfg.value(a::name_filter))?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let rows = ops::revoke::issued(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    include_revoked,
                    name_filter.as_deref(),
                )
                .await?;
                Ok(rows_value::<_, IssuedEntryV>(rows))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct RevokeOp;

impl RemoteOp for RevokeOp {
    const NAME: &'static str = crate::sig::netidx_admin_revoke::NAME;
    const TARGET: usize = crate::sig::netidx_admin_revoke::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_revoke::index as a;
        let glyph = match opt_string(cfg.value(a::glyph))? {
            Some(g) => Some(Fingerprint::parse_text(&g)?),
            None => None,
        };
        let reason = opt_string(cfg.value(a::reason))?;
        let selector = ops::revoke::parse_selector(&req_string(
            cfg.value(a::selector),
            "the selector",
        )?);
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let out = ops::revoke::revoke(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    selector,
                    glyph,
                    reason.as_deref(),
                )
                .await?;
                Ok(RevokeOutcomeV::from(out).into())
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ListPendingDelegationsOp;

impl RemoteOp for ListPendingDelegationsOp {
    const NAME: &'static str = crate::sig::netidx_admin_list_pending_delegations::NAME;
    const TARGET: usize = crate::sig::netidx_admin_list_pending_delegations::index::t;

    fn op(_cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let rows = ops::delegation::list_pending_delegations(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                )
                .await?;
                Ok(rows_value::<_, PendingDelegationV>(rows))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ApproveDelegationOp;

impl RemoteOp for ApproveDelegationOp {
    const NAME: &'static str = crate::sig::netidx_admin_approve_delegation::NAME;
    const TARGET: usize = crate::sig::netidx_admin_approve_delegation::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_approve_delegation::index as a;
        let code = req_string(cfg.value(a::code), "the request code")?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let out = ops::delegation::approve_delegation(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    &code,
                )
                .await?;
                Ok(DelegationDecisionV::from(out).into())
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct DenyDelegationOp;

impl RemoteOp for DenyDelegationOp {
    const NAME: &'static str = crate::sig::netidx_admin_deny_delegation::NAME;
    const TARGET: usize = crate::sig::netidx_admin_deny_delegation::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_deny_delegation::index as a;
        let reason = opt_string(cfg.value(a::reason))?;
        let code = req_string(cfg.value(a::code), "the request code")?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let out = ops::delegation::deny_delegation(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    &code,
                    reason.as_deref(),
                )
                .await?;
                Ok(PendingDelegationV::from(out).into())
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ListServersOp;

impl RemoteOp for ListServersOp {
    const NAME: &'static str = crate::sig::netidx_admin_list_servers::NAME;
    const TARGET: usize = crate::sig::netidx_admin_list_servers::index::t;

    fn op(_cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let rows =
                    ops::servers::list_servers(ans, Some(conn.server), None).await?;
                Ok(rows_value::<_, ServerInfoV>(rows))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct RemoveServerOp;

impl RemoteOp for RemoveServerOp {
    const NAME: &'static str = crate::sig::netidx_admin_remove_server::NAME;
    const TARGET: usize = crate::sig::netidx_admin_remove_server::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        let id = server_id(cfg.value(crate::sig::netidx_admin_remove_server::index::id))?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let out = ops::servers::remove_server(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    id,
                )
                .await?;
                Ok(RemoveServerOutcomeV::from(out).into())
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ListServiceServersOp;

impl RemoteOp for ListServiceServersOp {
    const NAME: &'static str = crate::sig::netidx_admin_list_service_servers::NAME;
    const TARGET: usize = crate::sig::netidx_admin_list_service_servers::index::t;

    fn op(_cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let rows =
                    ops::service::list_service_servers(ans, conn.server, None).await?;
                Ok(rows_value::<_, ServiceServerV>(rows))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ServiceControlOp;

impl RemoteOp for ServiceControlOp {
    const NAME: &'static str = crate::sig::netidx_admin_service_control::NAME;
    const TARGET: usize = crate::sig::netidx_admin_service_control::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_service_control::index as a;
        let units = string_list(cfg.value(a::units))?;
        let op =
            ServiceOpV::from_value(cfg.value(a::op).cloned().unwrap_or(Value::Null))?;
        let server = server_id(cfg.value(a::server))?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let units = ops::service::control_remote(
                    ans,
                    conn.server,
                    None,
                    Some(conn.admin),
                    None,
                    server,
                    units,
                    op.into(),
                )
                .await?;
                Ok(rows_value::<_, ServiceUnitV>(units))
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct SetReadGateOp;

impl RemoteOp for SetReadGateOp {
    const NAME: &'static str = crate::sig::netidx_admin_set_read_gate::NAME;
    const TARGET: usize = crate::sig::netidx_admin_set_read_gate::index::t;

    fn op(cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        use crate::sig::netidx_admin_set_read_gate::index as a;
        let server = server_id(cfg.value(a::server))?;
        let gate =
            GateRequestV::from_value(cfg.value(a::gate).cloned().unwrap_or(Value::Null))?;
        let gate = ReadGate::try_from(gate)?;
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                ops::service::set_read_gate(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                    server,
                    gate,
                )
                .await?;
                Ok(Value::Null)
            })
        }))
    }
}

#[derive(Debug)]
pub(crate) struct ReconcileCaOp;

impl RemoteOp for ReconcileCaOp {
    const NAME: &'static str = crate::sig::netidx_admin_reconcile_ca::NAME;
    const TARGET: usize = crate::sig::netidx_admin_reconcile_ca::index::t;

    fn op(_cfg: &CachedVals, conn: ConnInfo) -> Result<BoxOp> {
        Ok(Box::new(move |ans| {
            Box::pin(async move {
                let (op_id, peers) = ops::servers::reconcile_ca(
                    ans,
                    Some(conn.server),
                    None,
                    Some(conn.admin),
                    None,
                )
                .await?;
                Ok(ReconcileOutcomeV {
                    operation: op_id.to_string(),
                    peers: peers.into_iter().map(PeerResultV::from).collect(),
                }
                .into())
            })
        }))
    }
}

pub(crate) type ListServiceServers = RemoteCeremony<ListServiceServersOp>;
pub(crate) type ServiceControl = RemoteCeremony<ServiceControlOp>;
pub(crate) type SetReadGate = RemoteCeremony<SetReadGateOp>;
pub(crate) type ListQueue = RemoteCeremony<ListQueueOp>;
pub(crate) type ApproveReq = RemoteCeremony<ApproveOp>;
pub(crate) type ApproveRenewals = RemoteCeremony<ApproveRenewalsOp>;
pub(crate) type Deny = RemoteCeremony<DenyOp>;
pub(crate) type Issued = RemoteCeremony<IssuedOp>;
pub(crate) type Revoke = RemoteCeremony<RevokeOp>;
pub(crate) type ListPendingDelegations = RemoteCeremony<ListPendingDelegationsOp>;
pub(crate) type ApproveDelegation = RemoteCeremony<ApproveDelegationOp>;
pub(crate) type DenyDelegation = RemoteCeremony<DenyDelegationOp>;
pub(crate) type ListServers = RemoteCeremony<ListServersOp>;
pub(crate) type RemoveServer = RemoteCeremony<RemoveServerOp>;
pub(crate) type ReconcileCa = RemoteCeremony<ReconcileCaOp>;

// ── change_password (target-based ceremony) ──────────────────────

/// Unlike the queue family this op takes the `AdminTarget` itself (it
/// works over the local socket too), so it gets its own builtin rather
/// than a [`RemoteOp`].
#[derive(Debug)]
pub(crate) struct ChangePassword {
    trigger: Trigger,
    out: TagValue,
}

impl<R: Rt> BuiltIn<R> for ChangePassword {
    const EFFECT: Effect = Effect::Async;
    const NAME: &str = crate::sig::netidx_admin_change_password::NAME;

    fn init<'a, 'b, 'c, 'd>(
        _ctx: &'a mut CompileCtx<R>,
        _typ: &'a FnType,
        _resolved: Option<&'d FnType>,
        _scope: &'b Scope,
        from: &'c [Node<R>],
        _top_id: ExprId,
    ) -> Result<Box<dyn Apply<R>>> {
        Ok(Box::new(ChangePassword {
            trigger: Trigger::new(from),
            out: TagValue::phantom(),
        }))
    }

    fn image_decode(
        _ctx: &mut ExecCtx<'_, R>,
        _from: &[Node<R>],
        buf: &mut &[u8],
    ) -> Result<Box<dyn Apply<R>>, PackError> {
        Ok(Box::new(ChangePassword {
            trigger: Trigger::image_decode(buf)?,
            out: TagValue::phantom(),
        }))
    }
}

impl<R: Rt> Apply<R> for ChangePassword {
    fn image_encode(&self, buf: &mut ImageBuf) -> Result<(), PackError> {
        self.trigger.image_encode(buf)
    }

    fn update(&mut self, ctx: &mut ExecCtx<'_, R>, from: &mut [Node<R>]) -> &TagValue {
        use crate::sig::netidx_admin_change_password::index as a;
        let Some(args) = self.trigger.tick(ctx, from, a::t) else {
            return self.out.ride();
        };
        let Some(target) = target_arg(args.value(a::t)) else {
            return self.out.ride();
        };
        let new_password = match opt_string(args.value(a::new_password)) {
            Ok(p) => p.map(Secret),
            Err(e) => return self.out.set(TagValue::fired(errf!("Admin", "{e:#}"))),
        };
        let glyph = target.remote().ok().map(|(_, fp)| fp);
        let op: BoxOp = Box::new(move |ans| {
            Box::pin(async move {
                ops::roster::change_password(ans, &target.0, new_password).await?;
                Ok(Value::Null)
            })
        });
        self.out.set(TagValue::fired(ceremony::start_ceremony(ctx, glyph, op)))
    }

    fn sleep(&mut self, _ctx: &mut ExecCtx<'_, R>) {}
}

// ── plain target-based builtins ──────────────────────────────────

macro_rules! target_op {
    ($ty:ident, $sig:ident as $a:ident, $args:ty, $prepare:expr, $run:expr) => {
        #[derive(Debug, Default)]
        pub(crate) struct $ty;

        unit_image_state!($ty);

        impl EvalCachedAsync for $ty {
            type Args = (TargetValue, $args);

            const NAME: &str = crate::sig::$sig::NAME;

            fn prepare_args(&mut self, cached: &CachedVals) -> Option<Self::Args> {
                use crate::sig::$sig::index as $a;
                let t = get_target(cached, $a::t)?;
                let extra = ($prepare)(cached)?;
                Some((t, extra))
            }

            fn eval((t, extra): Self::Args) -> impl Future<Output = Value> + Send {
                async move {
                    match ($run)(t, extra).await {
                        Ok(v) => v,
                        Err(e) => admin_err(e),
                    }
                }
            }
        }
    };
}

target_op!(
    ListResolverClustersEv,
    netidx_admin_list_resolver_clusters as a,
    (),
    |_c: &CachedVals| Some(()),
    |t: TargetValue, _: ()| async move {
        let rows = ops::perms::list_resolver_clusters(&t.0).await?;
        Ok::<_, anyhow::Error>(Value::from(rows))
    }
);

target_op!(
    ShowPermsEv,
    netidx_admin_show_perms as a,
    String,
    |c: &CachedVals| c.get::<String>(a::at),
    |t: TargetValue, at: String| async move {
        let p = ops::perms::show_perms(&t.0, &at).await?;
        Ok::<_, anyhow::Error>(perm_entries(&p))
    }
);

target_op!(
    SetPermEv,
    netidx_admin_set_perm as a,
    (String, String, String, String),
    |c: &CachedVals| Some((
        c.get::<String>(a::at)?,
        c.get::<String>(a::path)?,
        c.get::<String>(a::entity)?,
        c.get::<String>(a::bits)?
    )),
    |t: TargetValue, (at, path, entity, bits): (String, String, String, String)| async move {
        let e = ops::perms::set_entry(&t.0, &at, &path, &entity, &bits).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    RemovePermEv,
    netidx_admin_remove_perm as a,
    (String, String, String),
    |c: &CachedVals| Some((
        c.get::<String>(a::at)?,
        c.get::<String>(a::path)?,
        c.get::<String>(a::entity)?
    )),
    |t: TargetValue, (at, path, entity): (String, String, String)| async move {
        let e = ops::perms::remove_entry(&t.0, &at, &path, &entity).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    ShowIdMapEv,
    netidx_admin_show_id_map as a,
    (),
    |_c: &CachedVals| Some(()),
    |t: TargetValue, _: ()| async move {
        let m = ops::id_map::show_id_map(&t.0).await?;
        Ok::<_, anyhow::Error>(IdMapV::from(m).into())
    }
);

target_op!(
    IdMapAddGroupEv,
    netidx_admin_id_map_add_group as a,
    String,
    |c: &CachedVals| c.get::<String>(a::name),
    |t: TargetValue, name: String| async move {
        let e = ops::id_map::add_group(&t.0, &name).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    IdMapRemoveGroupEv,
    netidx_admin_id_map_remove_group as a,
    String,
    |c: &CachedVals| c.get::<String>(a::name),
    |t: TargetValue, name: String| async move {
        let e = ops::id_map::remove_group(&t.0, &name).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    IdMapAddUserEv,
    netidx_admin_id_map_add_user as a,
    (Vec<String>, String, String),
    |c: &CachedVals| {
        let groups = string_list(c.value(a::groups)).ok()?;
        Some((groups, c.get::<String>(a::san)?, c.get::<String>(a::primary_group)?))
    },
    |t: TargetValue, (groups, san, primary): (Vec<String>, String, String)| async move {
        let e = ops::id_map::add_user(&t.0, &san, &primary, &groups).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    IdMapRemoveUserEv,
    netidx_admin_id_map_remove_user as a,
    String,
    |c: &CachedVals| c.get::<String>(a::san),
    |t: TargetValue, san: String| async move {
        let e = ops::id_map::remove_user(&t.0, &san).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    IdMapAddMemberEv,
    netidx_admin_id_map_add_member as a,
    (String, String),
    |c: &CachedVals| Some((c.get::<String>(a::san)?, c.get::<String>(a::group)?)),
    |t: TargetValue, (san, group): (String, String)| async move {
        let e = ops::id_map::add_member(&t.0, &san, &group).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    IdMapRemoveMemberEv,
    netidx_admin_id_map_remove_member as a,
    (String, String),
    |c: &CachedVals| Some((c.get::<String>(a::san)?, c.get::<String>(a::group)?)),
    |t: TargetValue, (san, group): (String, String)| async move {
        let e = ops::id_map::remove_member(&t.0, &san, &group).await?;
        Ok::<_, anyhow::Error>(RecordedEditV::from(e).into())
    }
);

target_op!(
    AddRoleAdminEv,
    netidx_admin_add_role_admin as a,
    (String, PolicyV),
    |c: &CachedVals| Some((c.get::<String>(a::name)?, c.get::<PolicyV>(a::policy)?)),
    |t: TargetValue, (name, policy): (String, PolicyV)| async move {
        let policy = Policy::try_from(policy)?;
        let pw = ops::roster::add_role_admin(&t.0, &name, policy).await?;
        Ok::<_, anyhow::Error>(Value::String(ArcStr::from(pw.as_str())))
    }
);

target_op!(
    ResetPasswordEv,
    netidx_admin_reset_password as a,
    String,
    |c: &CachedVals| c.get::<String>(a::name),
    |t: TargetValue, name: String| async move {
        let pw = ops::roster::reset_password(&t.0, &name).await?;
        Ok::<_, anyhow::Error>(Value::String(ArcStr::from(pw.as_str())))
    }
);

target_op!(
    SetAdminPolicyEv,
    netidx_admin_set_admin_policy as a,
    (String, PolicyV),
    |c: &CachedVals| Some((c.get::<String>(a::name)?, c.get::<PolicyV>(a::policy)?)),
    |t: TargetValue, (name, policy): (String, PolicyV)| async move {
        let policy = Policy::try_from(policy)?;
        ops::roster::set_admin_policy(&t.0, &name, policy).await?;
        Ok::<_, anyhow::Error>(Value::Null)
    }
);

target_op!(
    RemoveAdminEv,
    netidx_admin_remove_admin as a,
    String,
    |c: &CachedVals| c.get::<String>(a::name),
    |t: TargetValue, name: String| async move {
        ops::roster::remove_admin(&t.0, &name).await?;
        Ok::<_, anyhow::Error>(Value::Null)
    }
);

pub(crate) type ListResolverClusters = CachedArgsAsync<ListResolverClustersEv>;
pub(crate) type ShowPerms = CachedArgsAsync<ShowPermsEv>;
pub(crate) type SetPerm = CachedArgsAsync<SetPermEv>;
pub(crate) type RemovePerm = CachedArgsAsync<RemovePermEv>;
pub(crate) type ShowIdMap = CachedArgsAsync<ShowIdMapEv>;
pub(crate) type IdMapAddGroup = CachedArgsAsync<IdMapAddGroupEv>;
pub(crate) type IdMapRemoveGroup = CachedArgsAsync<IdMapRemoveGroupEv>;
pub(crate) type IdMapAddUser = CachedArgsAsync<IdMapAddUserEv>;
pub(crate) type IdMapRemoveUser = CachedArgsAsync<IdMapRemoveUserEv>;
pub(crate) type IdMapAddMember = CachedArgsAsync<IdMapAddMemberEv>;
pub(crate) type IdMapRemoveMember = CachedArgsAsync<IdMapRemoveMemberEv>;
pub(crate) type AddRoleAdmin = CachedArgsAsync<AddRoleAdminEv>;
pub(crate) type ResetPassword = CachedArgsAsync<ResetPasswordEv>;
pub(crate) type SetAdminPolicy = CachedArgsAsync<SetAdminPolicyEv>;
pub(crate) type RemoveAdmin = CachedArgsAsync<RemoveAdminEv>;

// ── discover ─────────────────────────────────────────────────────

#[builtin]
pub(crate) async fn netidx_admin_discover(
    timeout: Option<Duration>,
    trigger: Value,
) -> Value {
    let _ = trigger;
    match discovery::browse(timeout.unwrap_or(Duration::from_secs(2))).await {
        Ok(rows) => rows_value::<_, DiscoveredV>(rows),
        Err(e) => admin_err(e),
    }
}

unit_image_state!(IdentityAtEv);

// ── verified discovery, identity fetch, this host's domain ───────

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct DomainReportV {
    domain: String,
    servers: Vec<String>,
    identity: Option<ceremony::CaIdentityV>,
    error: Option<String>,
}

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct DiscoveryV {
    domains: Vec<DomainReportV>,
    diagnosis: Vec<String>,
}

fn opt_timeout(v: Option<&Value>, default: Duration) -> Option<Duration> {
    match v? {
        Value::Null => Some(default),
        Value::Duration(d) => Some(**d),
        _ => None,
    }
}

#[builtin]
pub(crate) async fn netidx_admin_discover_domains(
    timeout: Option<Duration>,
    trigger: Value,
) -> Value {
    let _ = trigger;
    let timeout = timeout.unwrap_or(discovery::DISCOVERY_TIMEOUT);
    let reports = enroll::discover_admin_domains(
        timeout,
        netidx_admin_proto::NodeKind::Client,
        None,
    )
    .await;
    let diagnosis = enroll::discovery_diagnosis(&reports).unwrap_or_default();
    let domains = reports
        .into_iter()
        .map(|r| DomainReportV {
            domain: r.domain,
            servers: r.admin_servers.iter().map(|a| a.to_string()).collect(),
            identity: r.identity.as_ref().ok().map(ceremony::CaIdentityV::from),
            error: r.identity.err(),
        })
        .collect();
    DiscoveryV { domains, diagnosis }.into()
}

/// How long one identity fetch may take before the address counts as
/// unreachable — a down or firewalled server must not stall a screen.
const IDENTITY_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Default)]
pub(crate) struct IdentityAtEv;

impl EvalCachedAsync for IdentityAtEv {
    type Args = (Duration, SocketAddr);

    const NAME: &str = crate::sig::netidx_admin_identity_at::NAME;

    fn prepare_args(&mut self, cached: &CachedVals) -> Option<Self::Args> {
        use crate::sig::netidx_admin_identity_at::index as a;
        let timeout = opt_timeout(cached.value(a::timeout), IDENTITY_TIMEOUT)?;
        let addr = cached.get::<String>(a::server)?.parse().ok()?;
        Some((timeout, addr))
    }

    fn eval((timeout, addr): Self::Args) -> impl Future<Output = Value> + Send {
        async move {
            let fetched = tokio::time::timeout(
                timeout,
                transport::fetch_identity(addr, netidx_admin_proto::NodeKind::Client),
            )
            .await;
            match fetched {
                Ok(Ok(id)) => ceremony::CaIdentityV::from(&id).into(),
                Ok(Err(e)) => admin_err(e),
                Err(_) => errf!("Admin", "no answer from {addr} within {timeout:?}"),
            }
        }
    }
}

pub(crate) type IdentityAt = CachedArgsAsync<IdentityAtEv>;

#[derive(Debug, Clone, IntoValue)]
#[value(shape = "graphix_compiler::rep::GraphixShape")]
struct LocalDomainV {
    domain: String,
    fingerprint: String,
    addr: Option<String>,
}

#[builtin]
pub(crate) async fn netidx_admin_local_domain(trigger: Value) -> Value {
    let _ = trigger;
    let record =
        paths::discover_install_record().ok().and_then(|p| InstallRecord::load(&p).ok());
    let Some(record) = record else { return Value::Null };
    let Some(net) = record.admin_domain else { return Value::Null };
    let addr = ops::local_admin_server_listen().or(record.admin_servers.first().copied());
    LocalDomainV {
        domain: net.domain,
        fingerprint: net.ca_fingerprint,
        addr: addr.map(|a| a.to_string()),
    }
    .into()
}
