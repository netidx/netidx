//! Admin server: the per-host daemon behind discovery-driven setup. It
//! answers [`admin_proto::Request::GetInfo`] with this host's local facts + known
//! peers, and — on the host holding the CA — turns a join client's
//! [`admin_proto::Request::Sign`] into a signed cert and an
//! [`admin_proto::Request::Enroll`] into
//! a new admin server's reserved-SAN serving cert. After a successful
//! sign it pushes id-map registrations to every id-map-role peer.
//!
//! The request-handling cores ([`issuance::handle_sign_request`],
//! [`enrollment::handle_enroll_request`], [`issuance::handle_add_identity`]) are pure of TLS
//! and directly testable: the sign/enroll paths authenticate the supplied
//! administrator credential, enforce that administrator's live [`netidx_admin_proto::policy::Policy`],
//! sign with the CA's own credential, and append an audit line. The
//! TLS accept loop is a thin shell over them.

mod admins;
mod auth;
mod ca_ops;
mod desired;
mod enrollment;
mod id_map;
mod issuance;
mod password_limiter;
mod permissions;
mod queue;
mod read_gate;
mod request;
mod revocation;
mod runtime;
mod service_control;
#[cfg(test)]
mod test_support;
mod topology;

use auth::PasswordAttempt;
use runtime::load_serving_keypair;
use topology::{apply_referral_edit_local, local_resolver_data, own_ca_entry, roles_of};

#[cfg(test)]
pub(crate) use ca_ops::read_autorenew_password;
pub(crate) use ca_ops::read_autorenew_password_async;
pub use runtime::{load_roots, serve};

use crate::{
    admin_domain,
    admin_proto::{
        AdminDomainMap, ApplyIdMapEditOk, ApplyReferralEditRequest,
        ApplyReferralEditResponse, IdMapEdit, Role,
    },
    admin_server_config::AdminServerConfig,
    ca_store,
    config_lock::ConfigDirLock,
    transport,
};
use anyhow::{Context, Result, bail};
use enumflags2::BitFlags;
use log::{error, warn};
use parking_lot::Mutex;
use password_limiter::{PasswordLimiter, Reservation};
use rustls::RootCertStore;
use rustls_pki_types::CertificateDer;
use sha2::{Digest, Sha256};
use std::{
    net::IpAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::AsyncWriteExt,
    sync::{Notify, RwLock},
};

/// Max simultaneous connections. These are cheap (a TLS handshake and a
/// few small messages), so this can be generous — it just bounds socket
/// / task fan-out.
const MAX_CONNECTIONS: usize = 768;

/// Max simultaneous Argon2/signing operations. The per-source password limiter
/// below is the normal brute-force/resource-exhaustion defence; this semaphore
/// is the hard global memory ceiling for genuinely distributed traffic.
const MAX_CONCURRENT_SIGNS: usize = 64;

/// Upper bound on a single connection's whole lifetime (handshake +
/// request + sign + push + response). Without it a client that connects
/// and stalls holds a connection slot indefinitely.
const CONN_TIMEOUT: Duration = Duration::from_secs(30);

/// Budget for the whole post-sign id-map push fan-out. Bounded well
/// under [`CONN_TIMEOUT`] so a dead id-map host degrades a join to a
/// warning instead of timing the connection out.
const PUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// The dedicated auto-renewal admin: a vault slot with an empty issuance
/// policy whose only over-the-wire power is approving verified renewals.
/// When [`CaRole::autorenew`](crate::admin_server_config::CaRole) names its
/// keytab, the daemon authenticates as this slot to approve renewals
/// in-process — the same narrow principal the separate `admin ca auto-approve`
/// process used to be, now without the extra process.
pub use netidx_admin_proto::policy::AUTORENEW_ADMIN;

/// How often the in-process autorenew approver scans the queue. Renewals
/// are submitted by the per-host `renewd` on a multi-hour cadence and are
/// not latency-sensitive, so a slow poll is plenty.
const AUTORENEW_POLL: Duration = Duration::from_secs(60);

#[cfg(test)]
mod state_tests {
    use super::auth::{
        PreparedAdminAuthentication, PreparedServerUnlock, authenticate, server_unlock,
    };
    use super::*;
    use crate::admin_proto;

    #[test]
    fn custom_config_root_retains_the_offline_ca_lock() {
        let root = tempfile::tempdir().unwrap();
        let ca_dir = root.path().join("ca");
        let config_lock = ConfigDirLock::acquire(root.path()).unwrap();
        let alias = config_lock
            .ca_alias_root(&ca_dir)
            .unwrap()
            .map(ConfigDirLock::acquire)
            .transpose()
            .unwrap();
        assert!(alias.is_some());
        assert!(ConfigDirLock::acquire(&ca_dir).is_err());
    }

    use super::test_support::test_server;

    fn limiter_server() -> Arc<Server> {
        test_server(None)
    }

    #[tokio::test]
    async fn concurrent_password_attempt_waits_for_the_argon_owner() {
        let state = limiter_server();
        let source = "203.0.113.10".parse().unwrap();
        let (request_attempt, delay) = state.begin_password_attempt(source).await;
        assert_eq!(delay, Duration::ZERO);
        let argon_attempt = request_attempt.clone();
        drop(request_attempt);
        let waiting = tokio::spawn({
            let state = state.clone();
            async move { state.begin_password_attempt(source).await }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());

        argon_attempt.finish(false);
        drop(argon_attempt);
        let (next, delay) =
            tokio::time::timeout(Duration::from_secs(1), waiting).await.unwrap().unwrap();
        assert!(
            delay > Duration::from_millis(800) && delay <= Duration::from_secs(1),
            "the completed Argon2 attempt must record its failure: {delay:?}"
        );
        drop(next);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rwlock_serializes_writers() {
        let state = limiter_server();
        let callers: [_; 8] = std::array::from_fn(|_| {
            let state = state.clone();
            tokio::spawn(async move {
                for _ in 0..100 {
                    state.write(move |state| state.map.version += 1).await;
                }
            })
        });
        for caller in callers {
            caller.await.unwrap();
        }
        assert_eq!(state.read(move |state| state.map.version).await, 800);
    }

    #[tokio::test]
    async fn rwlock_state_revalidates_worker_authentication() {
        let dir = tempfile::tempdir().unwrap();
        let lock = ConfigDirLock::acquire_for_ca_dir(dir.path()).await.unwrap();
        let mut ca = ca_store::CaDir::open(lock, dir.path()).await.unwrap();
        ca.vault
            .create(
                b"mock-ca-key",
                "alice",
                "old",
                netidx_admin_proto::policy::recovery_policy(),
            )
            .await
            .unwrap();
        let state = test_server(Some(ca));
        let snapshot = state
            .read(move |state| state.ca.as_ref().unwrap().vault.snapshot())
            .await
            .unwrap();
        let authenticated = snapshot.authenticate("alice", "old").unwrap();
        let credential = admin_proto::AdminCredential::password("alice", "old");
        let prepared = PreparedAdminAuthentication::Password(Ok(authenticated.clone()));
        let first = state
            .write(|state| {
                authenticate(state.ca.as_mut().unwrap(), &credential, &prepared)
            })
            .await;
        assert_eq!(first.unwrap().admin, "alice");

        state
            .write_async(async move |state| {
                let vault = &mut state.ca.as_mut().unwrap().vault;
                vault.remove_slot("alice", true).await.unwrap();
                vault
                    .add_role_slot(
                        "alice",
                        "new",
                        netidx_admin_proto::policy::recovery_policy(),
                        false,
                    )
                    .await
                    .unwrap();
            })
            .await;
        let prepared = PreparedAdminAuthentication::Password(Ok(authenticated));
        let stale = state
            .write(|state| {
                authenticate(state.ca.as_mut().unwrap(), &credential, &prepared)
            })
            .await;
        assert!(stale.is_err());
    }

    #[tokio::test]
    async fn prepared_authentication_must_match_the_credential_kind() {
        let dir = tempfile::tempdir().unwrap();
        let lock = ConfigDirLock::acquire_for_ca_dir(dir.path()).await.unwrap();
        let mut ca = ca_store::CaDir::open(lock, dir.path()).await.unwrap();
        ca.vault
            .create(
                b"mock-ca-key",
                "alice",
                "pw",
                netidx_admin_proto::policy::recovery_policy(),
            )
            .await
            .unwrap();
        let authenticated = ca.vault.authenticate("alice", "pw").unwrap();
        let password = admin_proto::AdminCredential::password("alice", "pw");
        let session = admin_proto::AdminCredential::Session {
            token: admin_proto::Secret("not-a-session".into()),
        };

        assert!(
            authenticate(
                &mut ca,
                &password,
                &PreparedAdminAuthentication::Session(Ok(authenticated.clone())),
            )
            .is_err()
        );
        assert!(
            authenticate(
                &mut ca,
                &session,
                &PreparedAdminAuthentication::Password(Ok(authenticated)),
            )
            .is_err()
        );
    }

    /// The one-time-password refusal lives in `authenticate`, the funnel every
    /// admin handler resolves its caller through — so it covers ops that did
    /// not exist when it was written, rather than a list someone maintains.
    /// The single exemption is `authenticate_for_password_change`, which
    /// serves the op that clears the flag and the login that reports it.
    ///
    /// This asserts the funnel itself, not a set of handlers: if the gate were
    /// moved into individual ops, or a new op resolved its caller some other
    /// way, that is exactly what this stops catching.
    #[tokio::test]
    async fn a_one_time_password_authorizes_nothing_but_its_own_replacement() {
        use super::auth::authenticate_for_password_change;
        let dir = tempfile::tempdir().unwrap();
        let lock = ConfigDirLock::acquire_for_ca_dir(dir.path()).await.unwrap();
        let mut ca = ca_store::CaDir::open(lock, dir.path()).await.unwrap();
        ca.vault
            .create(
                b"mock-ca-key",
                "recovery",
                "rpw",
                netidx_admin_proto::policy::recovery_policy(),
            )
            .await
            .unwrap();
        let key = crate::password::gen_crockford_password();
        ca.vault
            .add_role_slot(
                "alice",
                &key,
                netidx_admin_proto::policy::superuser_policy(),
                true,
            )
            .await
            .unwrap();

        let authenticated = ca.vault.authenticate("alice", &key).unwrap();
        let credential = admin_proto::AdminCredential::password("alice", key.as_str());
        let prepared = PreparedAdminAuthentication::Password(Ok(authenticated));

        // Every op: refused, and told what to do about it. Note the policy is
        // the superuser's — authority is irrelevant while the flag is set.
        // Matched rather than `unwrap_err`: `Authenticated` has no `Debug`.
        match authenticate(&mut ca, &credential, &prepared) {
            Ok(a) => {
                panic!("{} authenticated while holding a one-time password", a.admin)
            }
            Err(refused) => assert!(refused.contains("change-password"), "{refused}"),
        }

        // The exemption: same prepared authentication.
        let allowed = authenticate_for_password_change(&mut ca, &prepared).unwrap();
        assert_eq!(allowed.admin, "alice");
        assert!(allowed.must_change);

        // The exemption is for a *password*. A session proves only that one
        // was typed hours ago, and a rekey outlives every session and ends
        // them all — so a token can never be what replaces the credential
        // behind it. `ChangePasswordRequest` carries no session field, which
        // is what makes this unreachable; this is the second refusal.
        let session_authenticated = ca.vault.authenticate("alice", &key).unwrap();
        let session = PreparedAdminAuthentication::Session(Ok(session_authenticated));
        match authenticate_for_password_change(&mut ca, &session) {
            Ok(a) => panic!("{} changed its password with a session", a.admin),
            Err(refused) => assert_eq!(refused, "authentication failed"),
        }

        // And once a password is chosen, the gate lifts for everything.
        let rekey = ca
            .vault
            .snapshot()
            .unwrap()
            .prepare_role_rekey("alice", "chosen-pw", false)
            .unwrap();
        ca.vault.install_role_rekey(rekey).await.unwrap();
        let authenticated = ca.vault.authenticate("alice", "chosen-pw").unwrap();
        let credential = admin_proto::AdminCredential::password("alice", "chosen-pw");
        let prepared = PreparedAdminAuthentication::Password(Ok(authenticated));
        assert_eq!(authenticate(&mut ca, &credential, &prepared).unwrap().admin, "alice");
    }

    #[tokio::test]
    async fn rwlock_state_revalidates_worker_server_unlock() {
        let dir = tempfile::tempdir().unwrap();
        let lock = ConfigDirLock::acquire_for_ca_dir(dir.path()).await.unwrap();
        let mut ca = ca_store::CaDir::open(lock, dir.path()).await.unwrap();
        ca.vault
            .create(
                b"mock-ca-key",
                "recovery",
                "rpw",
                netidx_admin_proto::policy::recovery_policy(),
            )
            .await
            .unwrap();
        ca.vault
            .add_signing_slot(
                "rpw",
                AUTORENEW_ADMIN,
                "apw",
                netidx_admin_proto::policy::autorenew_policy(),
            )
            .await
            .unwrap();
        let unlocked = ca.vault.snapshot().unwrap().unlock("apw").unwrap();
        let prepared =
            PreparedServerUnlock::from_result(Ok(triomphe::Arc::new(unlocked)));
        let state = test_server(Some(ca));

        state
            .write_async(async move |state| {
                state
                    .ca
                    .as_mut()
                    .unwrap()
                    .vault
                    .remove_slot(AUTORENEW_ADMIN, false)
                    .await
                    .unwrap();
            })
            .await;
        let stale = state
            .write_async(async |state| {
                server_unlock(state.ca.as_mut().unwrap(), &prepared).await
            })
            .await;
        assert!(stale.is_err());
    }

    /// A request that needs the server's own key must reject an unauthenticated
    /// credential BEFORE unlocking it. The unlock is a 64 MiB Argon2id on the
    /// bounded blocking pool, so if a bogus session token can reach it, any
    /// client can exhaust that pool over cheap connections. Session tokens are
    /// validated by a hashmap lookup and so must be checked first.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_rejected_session_never_reaches_the_server_key() {
        use super::request::serve_request;
        use admin_proto::{
            AdminCredential, ClientHello, NodeKind, PROTOCOL_VERSION, Request, Secret,
            ServerHello, SignRequest, SignResponse,
        };
        let dir = tempfile::tempdir().unwrap();
        let lock = ConfigDirLock::acquire_for_ca_dir(dir.path()).await.unwrap();
        let mut ca = ca_store::CaDir::open(lock, dir.path()).await.unwrap();
        ca.vault
            .create(
                b"mock-ca-key",
                "recovery",
                "rpw",
                netidx_admin_proto::policy::recovery_policy(),
            )
            .await
            .unwrap();
        ca.vault
            .add_signing_slot(
                "rpw",
                AUTORENEW_ADMIN,
                "apw",
                netidx_admin_proto::policy::autorenew_policy(),
            )
            .await
            .unwrap();
        ca.autorenew_pw = Some(zeroize::Zeroizing::new("apw".to_string()));
        let state = test_server(Some(ca));
        // Take the only KDF permit: anything that tries to derive a key now
        // blocks until this test ends.
        let signs = Arc::new(tokio::sync::Semaphore::new(1));
        let _held = signs.clone().acquire_owned().await.unwrap();
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let served = tokio::spawn({
            let state = state.clone();
            async move {
                serve_request(
                    server,
                    "203.0.113.7:1234".parse().unwrap(),
                    None,
                    false,
                    &state,
                    signs,
                )
                .await
            }
        });
        admin_proto::write_msg(
            &mut client,
            &ClientHello { protocol_version: PROTOCOL_VERSION, kind: NodeKind::Client },
        )
        .await
        .unwrap();
        let _: ServerHello = admin_proto::read_msg(&mut client).await.unwrap();
        admin_proto::write_msg(
            &mut client,
            &Request::Sign(SignRequest {
                kind: NodeKind::Client,
                credential: AdminCredential::Session {
                    token: Secret("not-a-session".into()),
                },
                csr_pem: String::new(),
                requested_name: "victim.example.com".to_string(),
                requested_validity: Duration::from_secs(3600),
                id_map_groups: Vec::new(),
                replaces_serial: None,
            }),
        )
        .await
        .unwrap();
        let resp: SignResponse = tokio::time::timeout(
            Duration::from_secs(5),
            admin_proto::read_msg(&mut client),
        )
        .await
        .expect("a bogus session must be refused without waiting for a KDF permit")
        .unwrap();
        assert!(matches!(resp, SignResponse::Err { .. }), "{resp:?}");
        served.await.unwrap().unwrap();
    }

    /// Change-password end to end: the request carries the current password
    /// and the replacement, so a wrong current one must change nothing, and
    /// what lands must be the *new* one.
    ///
    /// Driven through `serve_request` rather than the handler because that is
    /// where the claim lives: the requirements table decides what authenticates
    /// the request, the preamble spends the KDF on it, and the handler commits
    /// a rekey prepared somewhere else entirely. All three have to agree about
    /// which of the two passwords is which, and only the whole path shows it.
    #[tokio::test(flavor = "multi_thread")]
    async fn change_password_proves_the_current_one_and_installs_the_new_one() {
        use admin_proto::AdminMgmtResponse;
        let dir = tempfile::tempdir().unwrap();
        let lock = ConfigDirLock::acquire_for_ca_dir(dir.path()).await.unwrap();
        let mut ca = ca_store::CaDir::open(lock, dir.path()).await.unwrap();
        ca.vault
            .create(
                b"mock-ca-key",
                "recovery",
                "rpw",
                netidx_admin_proto::policy::recovery_policy(),
            )
            .await
            .unwrap();
        ca.vault
            .add_role_slot(
                "alice",
                "alice-current-pw",
                netidx_admin_proto::policy::superuser_policy(),
                false,
            )
            .await
            .unwrap();
        let state = test_server(Some(ca));
        let holds = async |state: &Arc<Server>, password: &'static str| {
            let password = password.to_string();
            state
                .read(move |state| {
                    state
                        .ca
                        .as_ref()
                        .expect("CA role held")
                        .vault
                        .authenticate("alice", &password)
                        .is_ok()
                })
                .await
        };

        // Wrong current password: refused with the same words a bad login
        // gets, and the slot it named is untouched.
        match change_password_over_the_wire(&state, "not-alices-password", "chosen-pw")
            .await
        {
            AdminMgmtResponse::Ok(()) => panic!("a wrong current password rekeyed alice"),
            AdminMgmtResponse::Err { reason } => {
                assert_eq!(reason, "authentication failed")
            }
        }
        assert!(holds(&state, "alice-current-pw").await);
        assert!(!holds(&state, "chosen-pw").await);

        // The right one: the replacement lands, and the password that
        // authorized the change stops working with it.
        match change_password_over_the_wire(&state, "alice-current-pw", "chosen-pw").await
        {
            AdminMgmtResponse::Ok(()) => (),
            AdminMgmtResponse::Err { reason } => panic!("{reason}"),
        }
        assert!(holds(&state, "chosen-pw").await);
        assert!(!holds(&state, "alice-current-pw").await);
    }

    /// One connection, one change-password request, hello exchange and all.
    async fn change_password_over_the_wire(
        state: &Arc<Server>,
        old_password: &str,
        new_password: &str,
    ) -> admin_proto::AdminMgmtResponse {
        use super::request::serve_request;
        use admin_proto::{
            ClientHello, NodeKind, PROTOCOL_VERSION, Request, Secret, ServerHello,
        };
        let (mut client, server) = tokio::io::duplex(64 * 1024);
        let served = tokio::spawn({
            let state = state.clone();
            async move {
                serve_request(
                    server,
                    "203.0.113.7:1234".parse().unwrap(),
                    None,
                    false,
                    &state,
                    Arc::new(tokio::sync::Semaphore::new(4)),
                )
                .await
            }
        });
        admin_proto::write_msg(
            &mut client,
            &ClientHello { protocol_version: PROTOCOL_VERSION, kind: NodeKind::Client },
        )
        .await
        .unwrap();
        let _: ServerHello = admin_proto::read_msg(&mut client).await.unwrap();
        admin_proto::write_msg(
            &mut client,
            &Request::ChangePassword(admin_proto::ChangePasswordRequest {
                admin: "alice".to_string(),
                old_password: Secret(old_password.to_string()),
                new_password: Secret(new_password.to_string()),
            }),
        )
        .await
        .unwrap();
        let resp = admin_proto::read_msg(&mut client).await.unwrap();
        served.await.unwrap().unwrap();
        resp
    }
}

struct MutableState {
    cfg: AdminServerConfig,
    map: AdminDomainMap,
    ca: Option<ca_store::CaDir>,
    password_limiter: PasswordLimiter,
}

struct CachedOutboundClient {
    digest: [u8; 32],
    client: transport::AuthenticatedPkiClient,
}

fn outbound_identity_digest(cert_pem: &[u8], key_pem: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(cert_pem.len().to_le_bytes());
    digest.update(cert_pem);
    digest.update(key_pem.len().to_le_bytes());
    digest.update(key_pem);
    digest.finalize().into()
}

struct Server {
    state: RwLock<MutableState>,
    config_lock: ConfigDirLock,
    _offline_ca_lock_guard: Option<ConfigDirLock>,
    /// Where to persist peer updates. `None` (tests) keeps them
    /// in-memory only.
    cfg_path: Option<PathBuf>,
    /// Startup serving chain and key, retained for the initial acceptor.
    serving_cert_pem: Vec<u8>,
    serving_key_pem: Vec<u8>,
    /// Trust anchors (the CA bundle) for verifying peers — both their
    /// serving certs outbound and their client certs inbound.
    roots: RootCertStore,
    /// `started_unix` of the local resolver unit whose `--delay-reads` startup
    /// gate was explicitly opened by an administrator.
    cleared_startup_gate_for: Mutex<Option<u64>>,
    pki_client: transport::PkiClient,
    outbound_tls: Mutex<Option<CachedOutboundClient>>,
    password_attempt_completed: Notify,
    renewal_enqueued: Arc<Notify>,
    /// The one home CA for application-level admin authorization. Other
    /// certificates in `trusted.pem` remain data-plane federation anchors.
    home_ca_der: CertificateDer<'static>,
}

impl Server {
    async fn new(
        config_lock: ConfigDirLock,
        offline_ca_lock_guard: Option<ConfigDirLock>,
        cfg: AdminServerConfig,
        cfg_path: Option<PathBuf>,
        serving_cert_pem: Vec<u8>,
        serving_key_pem: Vec<u8>,
    ) -> Result<Arc<Self>> {
        let trusted = tokio::fs::read(&cfg.trusted)
            .await
            .with_context(|| format!("reading trust bundle {}", cfg.trusted.display()))?;
        let roots = load_roots(&trusted)
            .with_context(|| format!("trust bundle {}", cfg.trusted.display()))?;
        let home_fp =
            crate::fingerprint::Fingerprint::parse_text(&cfg.home_ca_fingerprint)?;
        let home_ca_der = rustls_pemfile::certs(&mut std::io::Cursor::new(&trusted))
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .find(|der| {
                crate::fingerprint::Fingerprint::of_cert_der(der.as_ref()).ok()
                    == Some(home_fp)
            })
            .context("home CA fingerprint is not present in trusted.pem")?;
        let serving_identity =
            crate::tls::admin_cert_identity_from_pem(&serving_cert_pem)?;
        if serving_identity.server_id != cfg.server_id
            || serving_identity.ca != cfg.roles.ca.is_some()
        {
            bail!("admin-server config identity does not match its serving certificate");
        }
        // The installation guard was acquired before parsing the config. If we
        // hold the CA, it must be nested below that guarded root.
        let ca_dir = cfg.roles.ca.as_ref().map(|r| r.dir.clone());
        // The server's signing credential: the box-held autorenew password,
        // read + unsealed once. In the server-only model this is the only key
        // to the CA. Without it the CA authenticates + serves read-only but
        // signs nothing — loud, because that is a degraded CA, not a crash.
        let autorenew_pw = match cfg.roles.ca.as_ref() {
            None => None,
            Some(ca) => match ca.autorenew.as_ref() {
                Some(keytab) => match read_autorenew_password_async(keytab).await {
                    Ok(pw) => Some(pw),
                    Err(e) => {
                        error!(
                            "admin-server: CANNOT SIGN — the autorenew credential is \
                             unavailable: {e:#}. The CA serves read-only (auth/list/deny \
                             work; issue/enroll/approve/revoke fail). Recover with \
                             `netidx admin ca recovery rotate`."
                        );
                        None
                    }
                },
                None => {
                    error!(
                        "admin-server: CANNOT SIGN — this CA has no autorenew credential. \
                         Set one up with `netidx admin ca auto-approve`; until then it serves \
                         read-only."
                    );
                    None
                }
            },
        };
        // Open the CA state under the installation guard and retain the
        // box-held signing credential.
        let ca = match &ca_dir {
            Some(dir) => {
                config_lock.require_descendant(dir)?;
                let mut cadir = ca_store::CaDir::open(config_lock.clone(), dir).await?;
                if let Some(role) = cfg.roles.ca.as_ref() {
                    cadir.sessions.configure(
                        role.session_absolute_lifetime,
                        role.session_idle_timeout,
                    );
                }
                cadir.autorenew_pw = autorenew_pw;
                Some(cadir)
            }
            None => None,
        };
        // The admin domain map: the CA owns + persists it, seeded with the CA's
        // own entry + address so it's never empty of itself; every other
        // host starts with an empty cache the refresh loop fills.
        let map = match &ca_dir {
            Some(dir) => {
                let mut m = admin_domain::load_async(dir, cfg.server_id).await?;
                let (resolver, facts) = local_resolver_data(&cfg, None).await;
                let entry = own_ca_entry(&m, &cfg, resolver, facts.is_some());
                admin_domain::upsert_ca(&mut m, entry, facts)?;
                admin_domain::save_async(&config_lock, dir, &m).await?;
                m
            }
            None => AdminDomainMap::default(),
        };
        Server::from_state(
            config_lock,
            offline_ca_lock_guard,
            MutableState { cfg, map, ca, password_limiter: PasswordLimiter::default() },
            cfg_path,
            serving_cert_pem,
            serving_key_pem,
            roots,
            home_ca_der,
        )
    }

    fn from_state(
        config_lock: ConfigDirLock,
        offline_ca_lock_guard: Option<ConfigDirLock>,
        state: MutableState,
        cfg_path: Option<PathBuf>,
        serving_cert_pem: Vec<u8>,
        serving_key_pem: Vec<u8>,
        roots: RootCertStore,
        home_ca_der: CertificateDer<'static>,
    ) -> Result<Arc<Self>> {
        let pki_client = transport::PkiClient::new(roots.clone())?;
        let outbound_tls = if serving_cert_pem.is_empty() || serving_key_pem.is_empty() {
            None
        } else {
            Some(CachedOutboundClient {
                digest: outbound_identity_digest(&serving_cert_pem, &serving_key_pem),
                client: transport::AuthenticatedPkiClient::from_pem(
                    roots.clone(),
                    &serving_cert_pem,
                    &serving_key_pem,
                )?,
            })
        };
        Ok(Arc::new(Server {
            state: RwLock::new(state),
            config_lock,
            _offline_ca_lock_guard: offline_ca_lock_guard,
            cfg_path,
            serving_cert_pem,
            serving_key_pem,
            roots,
            pki_client,
            outbound_tls: Mutex::new(outbound_tls),
            password_attempt_completed: Notify::new(),
            renewal_enqueued: Arc::new(Notify::new()),
            home_ca_der,
            cleared_startup_gate_for: Mutex::new(None),
        }))
    }

    fn cleared_startup_gate_for(&self) -> Option<u64> {
        *self.cleared_startup_gate_for.lock()
    }

    fn set_cleared_startup_gate_for(&self, started_unix: Option<u64>) {
        *self.cleared_startup_gate_for.lock() = started_unix;
    }

    async fn read<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&MutableState) -> T,
    {
        f(&*self.state.read().await)
    }

    async fn read_async<T, F>(&self, f: F) -> T
    where
        F: AsyncFnOnce(&MutableState) -> T,
    {
        f(&*self.state.read().await).await
    }

    async fn write<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&mut MutableState) -> T,
    {
        f(&mut *self.state.write().await)
    }

    async fn write_async<T, F>(&self, f: F) -> T
    where
        F: AsyncFnOnce(&mut MutableState) -> T,
    {
        f(&mut *self.state.write().await).await
    }

    fn config_lock(&self) -> &ConfigDirLock {
        &self.config_lock
    }

    async fn has_ca(&self) -> bool {
        self.read(move |state| state.ca.is_some()).await
    }

    async fn ca_dir(&self) -> Option<PathBuf> {
        self.read(move |state| state.ca.as_ref().map(|ca| ca.dir().to_path_buf())).await
    }

    async fn begin_password_attempt(
        self: &Arc<Self>,
        source: IpAddr,
    ) -> (PasswordAttempt, Duration) {
        loop {
            let completed = self.password_attempt_completed.notified();
            tokio::pin!(completed);
            completed.as_mut().enable();
            match self.write(move |state| state.password_limiter.reserve(source)).await {
                Reservation::Ready(delay) => {
                    return (PasswordAttempt::new(self, source), delay);
                }
                Reservation::InFlight => completed.await,
            }
        }
    }

    /// Apply one id-map operation to this host's map, under the state write
    /// lock so it is serialized with every other id-map write.
    async fn apply_id_map_edit(
        &self,
        edit: &IdMapEdit,
        version: Option<u64>,
    ) -> Result<ApplyIdMapEditOk> {
        let edit = edit.clone();
        let config_lock = self.config_lock.clone();
        self.write_async(async move |state| match state.cfg.roles.id_map.as_ref() {
            Some(role) => {
                id_map::apply_edit_local(&config_lock, &role.map, &edit, version).await
            }
            None => bail!("this host has no id-map role"),
        })
        .await
    }

    /// The version of the CA-rendered resolver config this host has written,
    /// for its register. `None` when it runs no resolver, or when its config
    /// has never been stamped.
    async fn applied_config_version(&self) -> Option<u64> {
        let path = self
            .read(move |state| {
                state.cfg.roles.resolver.as_ref().map(|r| r.config.clone())
            })
            .await?;
        crate::version_stamp::read(&path).await
    }

    /// The config version the CA has rendered for this host, when this host
    /// *is* the CA. `None` on a member — a member never renders, it is handed
    /// one — and `None` at the CA until it has rendered its own at least once.
    async fn rendered_config_version(&self) -> Option<u64> {
        let server = self.read(|state| state.cfg.server_id).await;
        self.read_async(async move |state| match state.ca.as_ref() {
            Some(ca) => ca
                .store
                .desired_configs()
                .await
                .ok()
                .and_then(|c| c.get(server).map(|s| s.version)),
            None => None,
        })
        .await
    }

    /// The perms model version this host's resolver document is at, for its
    /// register. `None` when it runs no resolver, or when its perms file has
    /// never been stamped.
    async fn applied_perms_version(&self) -> Option<u64> {
        let path = permissions::local_perms_file(self).await.ok()?;
        crate::version_stamp::read(&path).await
    }

    /// The id-map model version this host's map reflects, for its register.
    async fn applied_id_map_version(&self) -> Option<u64> {
        let path = self
            .read(move |state| state.cfg.roles.id_map.as_ref().map(|r| r.map.clone()))
            .await?;
        crate::version_stamp::read(&path).await
    }

    /// This host's id-map.
    async fn read_id_map(&self) -> Result<crate::id_map::IdMap> {
        let path = self
            .read(move |state| state.cfg.roles.id_map.as_ref().map(|r| r.map.clone()))
            .await
            .context("this host has no id-map role — no map to read")?;
        crate::id_map::load_or_empty_async(&path).await
    }

    async fn apply_referral_edit(
        &self,
        req: &ApplyReferralEditRequest,
    ) -> ApplyReferralEditResponse {
        let req = req.clone();
        let config_lock = self.config_lock.clone();
        self.write_async(async move |state| match state.cfg.roles.resolver.as_ref() {
            Some(role) => {
                match apply_referral_edit_local(&config_lock, &role.config, &req.edit)
                    .await
                {
                    Ok(()) => ApplyReferralEditResponse::Ok(()),
                    Err(e) => ApplyReferralEditResponse::Err { reason: format!("{e:#}") },
                }
            }
            None => ApplyReferralEditResponse::Err {
                reason: "this host has no resolver role to edit".to_string(),
            },
        })
        .await
    }

    async fn roles(&self) -> BitFlags<Role> {
        self.read(move |state| roles_of(&state.cfg)).await
    }

    async fn outbound_client(&self) -> Result<transport::AuthenticatedPkiClient> {
        let (cert_path, key_path) = self
            .read(move |state| {
                (state.cfg.serving_cert.clone(), state.cfg.serving_key.clone())
            })
            .await;
        let (cert, key) = match load_serving_keypair(&cert_path, &key_path).await {
            Ok(identity) => identity,
            Err(e) => {
                warn!(
                    "admin-server: re-reading serving identity for push failed, \
                     using cached identity: {e:#}"
                );
                return self
                    .outbound_tls
                    .lock()
                    .as_ref()
                    .map(|cached| cached.client.clone())
                    .context("no cached outbound serving identity");
            }
        };
        let digest = outbound_identity_digest(&cert, &key);
        let mut cached = self.outbound_tls.lock();
        if let Some(cached) = &*cached
            && cached.digest == digest
        {
            return Ok(cached.client.clone());
        }
        let client =
            transport::AuthenticatedPkiClient::from_pem(self.roots.clone(), &cert, &key)
                .context("building outbound TLS client")?;
        *cached = Some(CachedOutboundClient { digest, client: client.clone() });
        Ok(client)
    }
}

async fn ca_dir(state: &Server) -> Option<PathBuf> {
    state.ca_dir().await
}

async fn audit(ca_dir: &Path, admin: &str, op: &str, name: &str, validity: Duration) {
    let ts =
        SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    let validity = humantime::format_duration(validity);
    let line = format!("ts={ts} admin={admin} op={op} name={name} validity={validity}\n");
    let r = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(ca_dir.join("audit.log"))
        .await;
    let r = match r {
        Ok(mut file) => file.write_all(line.as_bytes()).await,
        Err(e) => Err(e),
    };
    if let Err(e) = r {
        // Audit is best-effort; a failed write must not fail issuance.
        eprintln!("admin-server: WARNING failed to append audit log: {e}");
    }
}
