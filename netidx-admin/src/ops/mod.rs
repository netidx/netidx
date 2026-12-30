//! Remote-admin operations behind the [`Answerer`] seam.
//!
//! Every operator-facing admin action was, historically, one interactive
//! ceremony in the CLI: list a queue, pick an item, eyeball a code, act. Those
//! are relocated here and restructured into **query + action** pairs so the
//! strict CLI, the TUI, and Atlas share one implementation and the library
//! never touches a terminal.
//!
//! The redesign: a *query* returns structured data (a list); an *action* takes
//! the item's **code** — the grouped base32 fingerprint an operator reads out
//! of band — as its argument. Passing the code both *selects* the item and
//! *asserts* it: [`find_by_code`] re-derives the code from fresh data and
//! refuses on mismatch or ambiguity, which is the non-interactive form of the
//! old "does this code match? y/n" gesture and mirrors
//! `ca fingerprint <addr>` → `--accept-glyph <code>`.
//!
//! Codes are **always recomputed locally** from the fresh query result (never
//! trusted from the wire): an action re-runs the query, then `find_by_code`, so
//! the assertion is against current state. The opaque per-request id the RPC
//! needs stays a private field of the query row — callers address a request
//! only by its code.

use crate::{
    admin_proto::{AdminCredential, NodeKind, Secret},
    admin_server_config,
    answer::{Answerer, Field},
    fingerprint::Fingerprint,
    paths,
    plan::enroll::current_username,
    provenance::InstallRecord,
    transport::{self, CaIdentity},
};
use anyhow::{Context, Result, bail};
use compact_str::format_compact;
use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
};

pub mod delegation;
pub mod drift;
pub mod id_map;
#[cfg(unix)]
pub mod offline;
pub mod perms;
pub mod queue;
pub mod revoke;
pub mod roster;
pub mod servers;
pub mod service;
#[cfg(unix)]
pub mod slots;

/// The CA verified the password and refused to go further: the slot holds a
/// one-time key that authorizes only its own replacement.
///
/// A typed error rather than a message because frontends must *route* on it —
/// the TUI opens its change-password screen, the strict CLI prints what to
/// run — and routing on the text of an error is the coupling that breaks the
/// first time someone rewords it. Recover it from an [`anyhow::Error`] with
/// [`password_change_required`].
#[derive(Debug, Clone)]
pub struct PasswordChangeRequired {
    pub admin: String,
}

impl std::fmt::Display for PasswordChangeRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}'s password was reset and must be changed before anything else — run \
             `netidx admin ca admin change-password`",
            self.admin
        )
    }
}

impl std::error::Error for PasswordChangeRequired {}

/// Recover a [`PasswordChangeRequired`] from an error returned by any admin
/// operation, or `None` if it failed for some other reason.
pub fn password_change_required(e: &anyhow::Error) -> Option<&PasswordChangeRequired> {
    e.downcast_ref::<PasswordChangeRequired>()
}

/// The CA no longer honours the cached login this operation presented: the
/// session expired, the admin server restarted and lost its session table, or
/// the admin's credential was reset. The cache is already dropped by the time
/// this is returned; a frontend that holds a session routes on it to log in
/// again once, instead of every later operation asking for the password.
/// Recover it with [`login_required`].
#[derive(Debug, Clone)]
pub struct LoginRequired {
    pub reason: String,
}

impl std::fmt::Display for LoginRequired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for LoginRequired {}

pub fn login_required(e: &anyhow::Error) -> Option<&LoginRequired> {
    e.downcast_ref::<LoginRequired>()
}

/// The outcome of an edit: the model version the CA recorded, and whether that
/// was a change.
///
/// No per-peer results, because nothing is pushed. Every host converges on the
/// recorded version at its next register, so "did it reach everyone yet" is a
/// question about the admin domain *now* — answered by [`drift`], which reads
/// the versions hosts report — not by a snapshot taken during the edit that is
/// stale by the time it prints.
pub struct RecordedEdit {
    /// The version the CA is now at for this state.
    pub version: u64,
    /// Whether this edit altered anything. An edit that asked for something
    /// already true leaves the version where it was, which is not an error and
    /// is what makes re-running a command safe.
    pub changed: bool,
}

/// What a whole-document edit did.
///
/// Submitting a whole document erases anything the editor did not see, so the
/// CA refuses one whose base version is no longer current rather than silently
/// dropping whatever landed in between. That refusal is not a failure — the
/// caller did nothing wrong — so it is an outcome with the current document
/// attached, and the caller decides whether their intent survives a rebase.
///
/// Entry-level edits (`set_entry`, `remove_entry`) rebase themselves and never
/// return this; a `$EDITOR` document reaches its operator.
pub enum EditResult {
    Recorded(RecordedEdit),
    Stale {
        /// The version the CA holds now. `None` means it holds no model.
        current_version: Option<u64>,
        /// What is there now, so the caller can show or rebase onto it
        /// without another round trip.
        current: crate::perms::PMap,
    },
}

/// A pinned, authenticated remote-admin session: the admin server to talk to,
/// its confirmed identity (later connections verify against *this* CA, not a
/// re-presented one), and the admin credentials authorizing the operation.
pub struct AdminSession {
    /// The admin server this session talks to.
    pub server: SocketAddr,
    /// The confirmed CA identity (glyph verified or local-cert matched).
    pub identity: CaIdentity,
    /// The role-admin name authorizing the operation.
    pub admin: String,
    pub credential: AdminCredential,
}

/// The admin domain this host belongs to, discovered from its install records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalAdminDomain {
    pub domain: String,
    pub fingerprint: String,
    pub addr: Option<SocketAddr>,
}

/// Discover this host's own admin domain across user and system scopes (user
/// first, matching `local::detect`), so a standalone user-scope install never
/// hides a system-scope install that belongs to an admin domain.
pub fn local_admin_domain() -> Option<LocalAdminDomain> {
    let user = paths::user_config_root().ok();
    let sys = paths::system_config_root();
    let roots = [
        user.as_deref(),
        (user.as_deref() != Some(sys.as_path())).then_some(sys.as_path()),
    ];
    local_admin_domain_in(roots.into_iter().flatten(), local_admin_server_listen)
}

fn local_admin_domain_in<'a>(
    roots: impl IntoIterator<Item = &'a Path>,
    fallback_listen: impl Fn() -> Option<SocketAddr>,
) -> Option<LocalAdminDomain> {
    let mut fallback: Option<LocalAdminDomain> = None;
    for root in roots {
        let Ok(record) = InstallRecord::load(&root.join("install.json")) else {
            continue;
        };
        let Some(net) = record.admin_domain else { continue };
        let addr = admin_server_config::load(&root.join("admin-server.json"))
            .ok()
            .map(|c| reachable_listen(c.listen))
            .or_else(&fallback_listen)
            .or_else(|| record.admin_servers.first().copied().map(reachable_listen));
        let found = LocalAdminDomain {
            domain: net.domain,
            fingerprint: net.ca_fingerprint,
            addr,
        };
        if found.addr.is_some() {
            return Some(found);
        }
        if fallback.is_none() {
            fallback = Some(found);
        }
    }
    fallback
}

/// This host's own admin-server listen address, read from its
/// `admin-server.json`, loopback-adjusted when it binds all interfaces. `None`
/// when this host runs no admin server — the caller then requires `--server`.
pub fn local_admin_server_listen() -> Option<SocketAddr> {
    let path = paths::discover_admin_server_config().ok()?;
    Some(reachable_listen(admin_server_config::load(&path).ok()?.listen))
}

/// The address a client *on this host* can actually dial. A server bound to all
/// interfaces is reached over loopback; without this a host whose admin server
/// listens on `0.0.0.0` would have its own commands connect to `0.0.0.0`.
fn reachable_listen(mut addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        addr.set_ip(IpAddr::V4(Ipv4Addr::LOCALHOST));
    }
    addr
}

/// Resolve which admin server to talk to and establish its identity — no auth
/// yet. `server = None` means *this host's own admin server*. The identity is
/// **auto-verified** against the local CA certificate when present (the CA-host
/// case — no glyph to confirm); otherwise it is routed through
/// [`Answerer::confirm_identity`] (an interactive glyph confirm, or the strict
/// answerer's `--accept-glyph` comparison). The library never mDNS-discovers:
/// an interactive frontend resolves a discovered admin domain to a concrete
/// `Some(addr)` before calling in.
async fn resolve_identity(
    ans: &mut dyn Answerer,
    server: Option<SocketAddr>,
    ca_dir: Option<&Path>,
) -> Result<(SocketAddr, CaIdentity)> {
    let server = server.or_else(local_admin_server_listen).context(
        "no admin server specified and none found on this host — pass --server <ip:port>",
    )?;
    let identity = transport::fetch_identity(server, NodeKind::Client)
        .await
        .with_context(|| format!("contacting admin server {server}"))?;
    // On the CA host (or any box holding the CA dir) the local CA cert is the
    // trust anchor — verify against it rather than asking the operator to
    // confirm their own glyph.
    let local_fp = ca_dir
        .map(Path::to_path_buf)
        .or_else(|| paths::user_ca_dir().ok())
        .and_then(|d| std::fs::read(d.join("certificate.pem")).ok())
        .and_then(|pem| Fingerprint::of_cert_pem(&pem).ok());
    match local_fp {
        Some(fp) if fp == identity.fingerprint => {
            ans.note(&format_compact!("verified {server} against the local CA"));
        }
        _ => {
            if !ans.confirm_identity(&identity).await? {
                bail!("the admin server's identity was not confirmed; nothing was sent");
            }
        }
    }
    Ok((server, identity))
}

/// Where an admin-roster (or other management) op runs: this host's own admin
/// server over its local control socket, or a pinned remote admin server.
///
/// The two are authenticated completely differently and must not be conflated:
/// **Local** talks to the daemon over its `0600` + `SO_PEERCRED` control
/// socket, which trusts the connecting superuser with no glyph and no password;
/// **Remote** is a pinned TLS session that glyph-confirms the CA and
/// authenticates a named admin with a password. A `--server` pointing at *this*
/// host's own CA is still `Remote` (it fetches the identity and auto-verifies
/// against the local cert) — only the absence of `--server` selects `Local`.
pub enum AdminTarget {
    /// This host's admin server, over its local control socket.
    #[cfg(unix)]
    Local { cfg_path: PathBuf },
    /// A pinned, authenticated remote admin session.
    Remote { session: AdminSession },
}

/// The address of the admin server to contact, defaulting to this host's own.
///
/// The counterpart to [`resolve_admin_target`] for operations that exist only
/// in their authenticated-admin form and so have no local-socket variant to
/// fall back to. They still need an address, and the machine the operator is
/// standing on is not one they should have to type — every `--server` in the
/// admin CLI says it defaults to this host's own admin server, and this is
/// what makes that true for them too.
///
/// Note what it does *not* do: the returned address is used to open a pinned
/// TLS session and authenticate a named admin, exactly as any other address
/// would be. Defaulting here saves typing, it does not make an operation
/// local, and it grants nobody anything they did not already have.
#[cfg(unix)]
pub fn own_admin_server_addr(server: Option<SocketAddr>) -> Result<SocketAddr> {
    if let Some(addr) = server {
        return Ok(addr);
    }
    let cfg_path = paths::discover_admin_server_config().context(
        "no --server given and no admin server on this host to default to — pass \
         --server <ip:port>",
    )?;
    Ok(crate::admin_server_config::load(&cfg_path)
        .with_context(|| format!("reading this host's admin server config {cfg_path:?}"))?
        .listen)
}

/// On a platform with no local admin server there is nothing to default to.
#[cfg(not(unix))]
pub fn own_admin_server_addr(server: Option<SocketAddr>) -> Result<SocketAddr> {
    server.context("a remote admin server address is required on this platform")
}

/// Resolve which admin server a management op runs against: `Some(addr)` opens a
/// pinned [`AdminSession`] ([`AdminTarget::Remote`]); `None` selects this host's
/// own admin server over its local control socket ([`AdminTarget::Local`]),
/// erroring if this host runs none.
pub async fn resolve_admin_target(
    ans: &mut dyn Answerer,
    server: Option<SocketAddr>,
    ca_dir: Option<PathBuf>,
    admin: Option<String>,
    password: Option<Secret>,
) -> Result<AdminTarget> {
    match server {
        Some(addr) => {
            let session =
                open_admin_session(ans, Some(addr), ca_dir, admin, password).await?;
            Ok(AdminTarget::Remote { session })
        }
        None => {
            #[cfg(unix)]
            {
                let cfg_path = paths::discover_admin_server_config().context(
                    "no --server given and no local admin server on this host — this box \
                     must run the admin server to manage its roster locally, or pass \
                     --server <ip:port> to manage a remote CA",
                )?;
                Ok(AdminTarget::Local { cfg_path })
            }
            #[cfg(not(unix))]
            {
                bail!("a remote admin server address is required on this platform")
            }
        }
    }
}

/// Why a certificate or a queued request is being refused, recorded where an
/// operator will read it later. Taking it here — rather than each frontend
/// asking in its own way — is what keeps the wording, the default, and the
/// "it must not be blank" rule from being three different things.
pub async fn refusal_reason(
    ans: &mut dyn Answerer,
    provided: Option<&str>,
    default: &str,
) -> Result<String> {
    ans.text(
        crate::answer::Field::RevokeReason,
        provided.map(str::to_string),
        Some(default),
        true,
    )
    .await?
    .context("a reason is required")
}

/// The one shared remote preamble: resolve the admin server + confirm its
/// identity, then collect the admin name (defaulting to the current OS user)
/// and password. Every authenticated remote query and action starts here.
///
/// A cached session is reused only when the caller named nobody or named the
/// admin it was minted for — `--admin bob` must never be served as alice
/// because alice is who happens to be logged in.
pub async fn open_admin_session(
    ans: &mut dyn Answerer,
    server: Option<SocketAddr>,
    ca_dir: Option<PathBuf>,
    admin: Option<String>,
    password: Option<Secret>,
) -> Result<AdminSession> {
    let (server, ca_identity) = resolve_ca(ans, server, ca_dir.as_deref()).await?;
    if password.is_none()
        && !ans.has_explicit_secret(Field::AdminPassword)
        && let Some(cached) =
            crate::session_cache::load(&ca_identity.fingerprint.text(), admin.as_deref())?
    {
        return Ok(AdminSession {
            server,
            identity: ca_identity,
            admin: cached.admin,
            credential: AdminCredential::Session { token: cached.token },
        });
    }
    password_session(ans, server, ca_identity, admin, password).await
}

/// Open an authenticated admin session and ensure the CA honours it.
///
/// A cached session is verified against the CA (refreshing its idle timer); if
/// the CA no longer honours it (restarted, timed out, or revoked), the stale
/// cache entry is dropped and the operator is prompted to log in again. A fresh
/// password session is exchanged for a cached bearer token via
/// [`cache_session`].
pub async fn connect_admin_session(
    ans: &mut dyn Answerer,
    server: Option<SocketAddr>,
    ca_dir: Option<PathBuf>,
    admin: Option<String>,
    password: Option<Secret>,
    retention: Retention,
) -> Result<(AdminSession, Option<CachedLogin>)> {
    let (server, ca_identity) = resolve_ca(ans, server, ca_dir.as_deref()).await?;
    if password.is_none()
        && !ans.has_explicit_secret(Field::AdminPassword)
        && let Some(cached) =
            crate::session_cache::load(&ca_identity.fingerprint.text(), admin.as_deref())?
    {
        let credential = AdminCredential::Session { token: cached.token };
        match transport::list_queue(server, credential.clone(), &ca_identity).await {
            Ok(_) => {
                return Ok((
                    AdminSession {
                        server,
                        identity: ca_identity,
                        admin: cached.admin,
                        credential,
                    },
                    None,
                ));
            }
            // `admin_refusal` already evicted the stale session from the cache.
            Err(e) if login_required(&e).is_some() => (),
            Err(e) => return Err(e),
        }
    }
    let mut session = password_session(ans, server, ca_identity, admin, password).await?;
    let logged = cache_session(&mut session, retention).await?;
    Ok((session, logged))
}

/// Open a ca-verified password session even if a reusable login cache
/// exists. This is the `admin login` path: an explicit login replaces the
/// selected cached session instead of accidentally reusing it.
pub async fn open_admin_password_session(
    ans: &mut dyn Answerer,
    server: Option<SocketAddr>,
    ca_dir: Option<PathBuf>,
    admin: Option<String>,
    password: Option<Secret>,
) -> Result<AdminSession> {
    let (server, ca_identity) = resolve_ca(ans, server, ca_dir.as_deref()).await?;
    password_session(ans, server, ca_identity, admin, password).await
}

/// Resolve and verify the admin domain's authoritative CA, holding no secret.
///
/// Public because `admin login` prompts for its password itself and must do so
/// *after* this returns: an operator who rejects the glyph should never have
/// typed a password for it. Every other caller goes through
/// [`open_admin_session`] or [`open_admin_password_session`].
pub async fn resolve_ca(
    ans: &mut dyn Answerer,
    server: Option<SocketAddr>,
    ca_dir: Option<&Path>,
) -> Result<(SocketAddr, CaIdentity)> {
    let (server, identity) = resolve_identity(ans, server, ca_dir).await?;
    // Resolve the authoritative CA while we still hold no secret.
    let map = transport::get_map_pinned(server, NodeKind::Client, &identity).await?;
    let ca = map
        .ca_entry()
        .filter(|s| s.state == netidx_admin_proto::ServerState::Registered)
        .context("the authoritative map has no registered CA")?;
    let server = ca.addr;
    let ca_identity = transport::fetch_identity(server, NodeKind::Client).await?;
    if ca_identity.fingerprint != identity.fingerprint
        || !ca_identity.ca
        || ca_identity.server_id != map.ca
    {
        bail!("the map's CA candidate failed exact home-CA verification");
    }
    Ok((server, ca_identity))
}

/// Whether a login may fall back to process memory when this platform cannot
/// seal it at rest. Both answers are correct; which one is right depends on how
/// long the frontend asking lives, which only the frontend knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retention {
    /// Refuse rather than leave a bearer token unprotected at rest. A one-shot
    /// command gains nothing from an in-memory session — it keeps using
    /// password authentication instead.
    Sealed,
    /// Fall back to process memory. A long-lived frontend already holds the
    /// token in RAM, and losing it at exit is the whole guarantee.
    ProcessLifetime,
}

/// What [`cache_session`] persisted, for a frontend to report.
pub struct CachedLogin {
    pub admin: String,
    pub ca_fingerprint: String,
    pub absolute_deadline_unix: u64,
    /// Why the token could only be held in memory, when it could.
    pub unsealed: Option<String>,
}

/// Exchange a password session for a bearer token and cache it, so later
/// commands against this CA need no password. The session itself carries the
/// token from here on: the password it was opened with is dropped, and every
/// operation on the session, cached or not, presents the one credential the
/// CA can withdraw. A session that already carries a token came from the
/// cache and is left alone (`None`).
pub async fn cache_session(
    session: &mut AdminSession,
    retention: Retention,
) -> Result<Option<CachedLogin>> {
    let AdminCredential::Password { admin, password } = &session.credential else {
        return Ok(None);
    };
    let logged =
        transport::login(session.server, &session.identity, admin, password.as_str())
            .await?;
    let ca_fingerprint = session.identity.fingerprint.text();
    session.credential = AdminCredential::Session { token: logged.token.clone() };
    let cached = crate::session_cache::CachedSession {
        ca_fingerprint: ca_fingerprint.clone(),
        bootstrap: session.server,
        admin: logged.admin.clone(),
        token: logged.token,
        issued_unix: logged.issued_unix,
        absolute_deadline_unix: logged.absolute_deadline_unix,
        idle_timeout_secs: logged.idle_timeout_secs,
    };
    let unsealed = match retention {
        // No fallback to hold it for, so no second copy of the token is made.
        Retention::Sealed => {
            crate::session_cache::store(cached)?;
            None
        }
        Retention::ProcessLifetime => match crate::session_cache::store(cached.clone()) {
            Ok(()) => None,
            Err(e) => {
                crate::session_cache::remember(cached)?;
                Some(format_compact!("{e:#}").to_string())
            }
        },
    };
    Ok(Some(CachedLogin {
        admin: logged.admin,
        ca_fingerprint,
        absolute_deadline_unix: logged.absolute_deadline_unix,
        unsealed,
    }))
}

/// Which cached sessions [`logout`] acts on.
pub enum LogoutSelection {
    /// Every cached session.
    All,
    /// The session cached for this CA.
    Ca(Fingerprint),
    /// The only cached session; an error when more than one is cached, so a
    /// bare `logout` can never revoke an admin domain the operator didn't name.
    TheOnlyOne,
}

/// What became of one session in a [`logout`].
pub enum LogoutOutcome {
    /// Revoked at the CA and deleted locally.
    Revoked,
    /// Deleted locally; the CA could not be told.
    NotRevoked(String),
    /// Nothing usable was cached. Anything still on disk for this CA was
    /// removed regardless — `load_all` skips an entry it cannot unseal, and a
    /// logout must not leave one behind.
    NotCached,
}

pub struct LoggedOut {
    pub ca_fingerprint: String,
    pub admin: Option<String>,
    pub outcome: LogoutOutcome,
}

/// Revoke the selected sessions at their CA and delete them locally.
///
/// An unreachable CA never blocks the local delete: a token the operator can no
/// longer present is better gone, and it expires on its own. The identity is
/// re-fetched and matched against the one the session was cached under before
/// the token is sent, so a reused address cannot collect it.
pub async fn logout(select: LogoutSelection) -> Result<Vec<LoggedOut>> {
    let cached = crate::session_cache::load_all()?;
    let selected: Vec<_> = match &select {
        LogoutSelection::All => cached,
        LogoutSelection::Ca(fp) => {
            let want = fp.text();
            let found: Vec<_> =
                cached.into_iter().filter(|s| s.ca_fingerprint == want).collect();
            if found.is_empty() {
                crate::session_cache::delete(&want)?;
                return Ok(vec![LoggedOut {
                    ca_fingerprint: want,
                    admin: None,
                    outcome: LogoutOutcome::NotCached,
                }]);
            }
            found
        }
        LogoutSelection::TheOnlyOne => {
            if cached.len() > 1 {
                bail!(
                    "more than one admin domain session is cached; name one with \
                     --accept-glyph, or --all"
                );
            }
            cached
        }
    };
    let mut out = Vec::with_capacity(selected.len());
    for session in selected {
        let revoked = async {
            let identity =
                transport::fetch_identity(session.bootstrap, NodeKind::Client).await?;
            if identity.fingerprint.text() != session.ca_fingerprint || !identity.ca {
                bail!("the cached address now presents a different CA");
            }
            transport::logout(session.bootstrap, &identity, session.token.as_str()).await
        }
        .await;
        crate::session_cache::delete(&session.ca_fingerprint)?;
        out.push(LoggedOut {
            ca_fingerprint: session.ca_fingerprint,
            admin: Some(session.admin),
            outcome: match revoked {
                Ok(()) => LogoutOutcome::Revoked,
                Err(e) => LogoutOutcome::NotRevoked(format_compact!("{e:#}").to_string()),
            },
        });
    }
    if matches!(select, LogoutSelection::All) {
        crate::session_cache::delete_all()?;
    }
    Ok(out)
}

async fn password_session(
    ans: &mut dyn Answerer,
    server: SocketAddr,
    ca_identity: CaIdentity,
    admin: Option<String>,
    password: Option<Secret>,
) -> Result<AdminSession> {
    let admin = ans
        .text(Field::AdminName, admin, current_username().as_deref(), true)
        .await?
        .context("an admin name is required")?;
    let password = ans.secret(Field::AdminPassword, password).await?;
    Ok(AdminSession {
        server,
        identity: ca_identity,
        admin: admin.clone(),
        credential: AdminCredential::Password { admin, password },
    })
}

/// Select exactly one item from `items` by its **full** security code.
///
/// `code` is the grouped base32 fingerprint an operator read out of band and
/// must be the FULL form: all 52 base32 chars = the full 256-bit fingerprint.
/// Matching is whitespace- and case-insensitive. A short prefix is deliberately
/// **refused for actions**: a query command may show a short code for
/// readability, but acting on a request (approve / deny / delegate) asserts all
/// 256 bits — so a request that has since left the queue (TTL expiry, already
/// actioned) cannot be impersonated by a cheaper prefix collision. Refuses:
/// - a code that is not exactly a full fingerprint (`use the full code`),
/// - a non-base32 character,
/// - a code that matches no item (`no request matches`),
/// - (defensively) a code that matches more than one item.
///
/// `of` derives the code for a row; a row whose code cannot be derived (e.g. an
/// unparseable CSR) yields `None` and never matches. Pure and IO-free — the
/// security assertion is unit-testable and shared by the queue and delegation
/// action groups.
pub fn find_by_code<'a, T>(
    items: &'a [T],
    code: &str,
    of: impl Fn(&T) -> Option<Fingerprint>,
) -> Result<&'a T> {
    let norm: String = code
        .chars()
        .filter(|c| !c.is_whitespace())
        .flat_map(char::to_uppercase)
        .collect();
    if norm.is_empty() {
        bail!("a code is required to select a request");
    }
    if let Some(bad) =
        norm.chars().find(|c| !c.is_ascii_uppercase() && !('2'..='7').contains(c))
    {
        bail!("invalid code character {bad:?} — codes are base32 (A–Z, 2–7)");
    }
    if norm.len() != 52 {
        bail!(
            "code {code:?} is not a full request code — copy all 52 base32 \
             characters shown by the query command (a short prefix is not \
             accepted for this action)"
        );
    }
    let mut found: Option<&T> = None;
    for it in items {
        let Some(fp) = of(it) else { continue };
        let text: String = fp.text().chars().filter(|c| *c != ' ').collect();
        if text == norm {
            if found.is_some() {
                bail!(
                    "code {code:?} matches more than one request (duplicate \
                     fingerprints) — refusing to act ambiguously"
                );
            }
            found = Some(it);
        }
    }
    found.with_context(|| format!("no request matches code {code:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fp(seed: &str) -> Fingerprint {
        // A distinct fingerprint per seed char, via a full 52-char base32 code.
        Fingerprint::parse_text(&seed.repeat(52)).unwrap()
    }

    /// A host whose admin server binds every interface must still dial a real
    /// address. `netidx admin login` with no `--server` used to reach a copy of
    /// this that dropped the adjustment, so it connected to `0.0.0.0:4565`.
    #[test]
    fn a_wildcard_bind_is_dialled_over_loopback() {
        let adjusted = |s: &str| reachable_listen(s.parse().unwrap()).to_string();
        assert_eq!(adjusted("0.0.0.0:4565"), "127.0.0.1:4565");
        assert_eq!(adjusted("[::]:4565"), "127.0.0.1:4565");
        // A concrete address is already dialable and must be left alone —
        // including loopback itself and a v6 literal.
        assert_eq!(adjusted("10.0.0.11:4565"), "10.0.0.11:4565");
        assert_eq!(adjusted("127.0.0.1:4565"), "127.0.0.1:4565");
        assert_eq!(adjusted("[::1]:4565"), "[::1]:4565");
    }

    #[test]
    fn local_admin_domain_falls_through_standalone_user_to_system() {
        use crate::{
            config_lock::ConfigDirLock,
            provenance::{AdminDomainIdentity, InstallRole},
        };
        let user_dir = tempfile::tempdir().unwrap();
        let sys_dir = tempfile::tempdir().unwrap();

        let standalone =
            InstallRecord::new(InstallRole::Workstation, "/local", "local", None, None);
        let ulock = ConfigDirLock::acquire(user_dir.path()).unwrap();
        standalone.save(&ulock, &user_dir.path().join("install.json")).unwrap();

        let fp = fp("C");
        let founded = InstallRecord::new(
            InstallRole::Ca,
            "/",
            "admin-tls",
            Some(AdminDomainIdentity::new("lab.example", &fp)),
            Some("0.0.0.0:4565".parse().unwrap()),
        );
        let slock = ConfigDirLock::acquire(sys_dir.path()).unwrap();
        founded.save(&slock, &sys_dir.path().join("install.json")).unwrap();

        let got = local_admin_domain_in([user_dir.path(), sys_dir.path()], || None)
            .expect("system domain found");
        assert_eq!(got.domain, "lab.example");
        assert_eq!(got.fingerprint, fp.text());
        assert_eq!(got.addr, Some("127.0.0.1:4565".parse().unwrap()));
    }

    #[test]
    fn find_by_code_full_exact_match() {
        let items = [fp("A"), fp("B")];
        let code = items[0].text();
        let got = find_by_code(&items, &code, |f| Some(*f)).unwrap();
        assert_eq!(*got, items[0]);
    }

    #[test]
    fn find_by_code_short_prefix_refused() {
        // A short prefix that would once have matched is now refused: an action
        // must assert the full 256-bit code, never a cheaper prefix.
        let items = [fp("A"), fp("B")];
        let e = find_by_code(&items, "AAAAA", |f| Some(*f)).unwrap_err();
        assert!(format!("{e:#}").contains("full request code"));
    }

    #[test]
    fn find_by_code_duplicate_full_code_refused() {
        // Two rows with the *same* full fingerprint — the defensive ambiguity
        // guard still refuses rather than acting on an arbitrary one.
        let items = [fp("A"), fp("A")];
        let code = items[0].text();
        let e = find_by_code(&items, &code, |f| Some(*f)).unwrap_err();
        assert!(format!("{e:#}").contains("more than one request"));
    }

    #[test]
    fn find_by_code_no_match() {
        let items = [fp("A"), fp("B")];
        let code = fp("Z").text(); // not in the set
        let e = find_by_code(&items, &code, |f| Some(*f)).unwrap_err();
        assert!(format!("{e:#}").contains("no request matches"));
    }

    #[test]
    fn find_by_code_rejects_non_base32() {
        let items = [fp("A")];
        let e = find_by_code(&items, "!!oops", |f| Some(*f)).unwrap_err();
        assert!(format!("{e:#}").contains("base32"));
    }

    #[test]
    fn find_by_code_skips_underivable_rows() {
        // A row whose code cannot be derived never matches.
        let items = [fp("A")];
        let code = items[0].text();
        let e = find_by_code(&items, &code, |_| None).unwrap_err();
        assert!(format!("{e:#}").contains("no request matches"));
    }
}
