//! TLS configuration and utilities.
use crate::config::{Tls, TlsIdentity};
use ahash::AHashMap;
use anyhow::{Context, Result};
use keyring::Entry;
use log::{debug, info, warn};
use parking_lot::Mutex;
use poolshark::local::LPooled;
use rustls_pki_types::{
    PrivateKeyDer,
    pem::{PemObject, SectionKind},
};
use smallvec::SmallVec;
use std::{
    collections::BTreeMap,
    fmt,
    ops::Bound,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};
use x509_parser::prelude::GeneralName;
use zeroize::{Zeroize, Zeroizing};

/// Did the tls session itself fail, as opposed to the connection under it?
///
/// A tls 1.3 client finishes its side of the handshake before the server has
/// looked at its certificate, so a rejected client certificate does not fail
/// `connect` — it arrives as an alert on the next read, which is otherwise
/// indistinguishable from the peer hanging up.
pub(crate) fn is_tls_error(e: &anyhow::Error) -> bool {
    e.chain().any(|e| match e.downcast_ref::<std::io::Error>() {
        None => e.is::<rustls::Error>(),
        Some(e) => e.get_ref().is_some_and(|e| e.is::<rustls::Error>()),
    })
}

pub(crate) fn load_certs(
    path: &str,
) -> Result<Vec<rustls_pki_types::CertificateDer<'static>>> {
    use std::{fs, io::BufReader};
    Ok(rustls_pemfile::certs(&mut BufReader::new(fs::File::open(path)?))
        .map(|r| r.map_err(anyhow::Error::from))
        .collect::<Result<Vec<_>>>()?)
}

#[derive(Debug)]
pub struct Names {
    /// this can be anything and will be used to identify the user via map-ids
    pub cn: String,
    /// This must be a hostname. There must be exactly 1
    /// subjectAltName on the certificate.
    pub alt_name: String,
}

pub(crate) fn get_names(cert: &[u8]) -> Result<Option<Names>> {
    let (_, cert) = x509_parser::parse_x509_certificate(&cert)?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok().map(String::from));
    let mut alt_names: SmallVec<[String; 4]> = cert
        .subject_alternative_name()?
        .map(|alt_name| &alt_name.value.general_names)
        .unwrap_or(&vec![])
        .into_iter()
        .filter_map(|gn| match gn {
            GeneralName::DNSName(d) => Some(String::from(*d)),
            GeneralName::DirectoryName(_)
            | GeneralName::EDIPartyName(_)
            | GeneralName::IPAddress(_)
            | GeneralName::OtherName(_, _)
            | GeneralName::RFC822Name(_)
            | GeneralName::RegisteredID(_)
            | GeneralName::URI(_)
            | GeneralName::X400Address(_)
            | GeneralName::Invalid(_, _) => None,
        })
        .collect();
    let alt_name = if alt_names.len() == 0 {
        bail!("certificate is missing subjectAltName")
    } else if alt_names.len() > 1 {
        bail!("certificate must have exactly 1 subjectAltName for use with netidx")
    } else {
        alt_names.pop().unwrap()
    };
    Ok(cn.map(|cn| Names { cn, alt_name }))
}

static CACHED: LazyLock<Mutex<AHashMap<String, Zeroizing<String>>>> =
    LazyLock::new(|| Mutex::new(AHashMap::default()));

/// pre cache the password for a private key.
///
/// If you obtained a certificate private key password via another
/// method as part of startup, you can provide it here and the system
/// keychain won't be consulted.
pub fn pre_cache_password(path: &str, password: &str) {
    CACHED.lock().insert(path.into(), Zeroizing::new(password.into()));
}

/// clear all cached passwords
pub fn clear_cached_passwords() {
    CACHED.lock().clear();
}

/// The TPM-sealed password sidecar for the key at `path` — `<path>.tpm`.
/// Written at issue time when the operator chose to seal; the password
/// inside only unseals on this machine's TPM, which is what makes the
/// (encrypted) key file useless off-host.
pub fn sealed_password_path(path: &str) -> String {
    format!("{path}.tpm")
}

fn unseal_key_password(path: &str, sealed: &str) -> Result<Zeroizing<String>> {
    info!(
        "unsealing password for {} from the {} ({sealed})",
        path,
        netidx_tpm::MECHANISM
    );
    let blob = std::fs::read(sealed)
        .with_context(|| format!("reading sealed password {sealed}"))?;
    let secret = netidx_tpm::unseal(&blob).with_context(|| {
        format!(
            "unsealing {sealed} — if this host's {} was cleared or the \
             hardware was replaced, re-issue the key (netidx certificate \
             issuance is one command; see `netidx admin ca`)",
            netidx_tpm::MECHANISM
        )
    })?;
    match String::from_utf8(secret.to_vec()) {
        Ok(password) => Ok(Zeroizing::new(password)),
        Err(e) => {
            let mut bytes = e.into_bytes();
            bytes.zeroize();
            bail!("sealed password is not utf8")
        }
    }
}

fn run_askpass(askpass: &str, path: &str) -> Result<Zeroizing<String>> {
    use std::process::Command;
    // XCR claude for claude: [bug/medium] The exit status is ignored and
    // the answer is saved in the keychain and the cache before it is
    // tried, so a typo or a cancelled prompt is remembered. Proven for
    // the cache; I did not write to a real keychain. Test:
    // a_wrong_password_from_askpass_is_not_kept. Fix: save it only once
    // it has decrypted the key. In 0.32.0. (rv-chan-08)
    // 2026-12-28 gemini: Check askpass exit status (refusing non-zero exit
    // while zeroizing stdout) and defer saving to the keychain and CACHED in
    // load_private_key until after the password decrypts the key. Regression
    // tests: tls::test::a_wrong_password_from_askpass_is_not_kept,
    // tls::test::a_cancelled_askpass_is_refused.
    let mut res = Command::new(askpass).arg(path).output()?;
    if !res.status.success() {
        res.stdout.zeroize();
        bail!("askpass {} failed with status {}", askpass, res.status)
    }
    let password = Zeroizing::new(
        String::from_utf8_lossy(&res.stdout)
            .trim_matches(|c| c == '\r' || c == '\n')
            .to_owned(),
    );
    res.stdout.zeroize();
    Ok(password)
}

fn save_keyring_password_best_effort(path: &str, password: &str) {
    if let Err(e) = Entry::new("netidx", path).and_then(|e| e.set_password(password)) {
        warn!("failed to set password entry for netidx {}, error {}", path, e);
    }
}

/// load the password for the key at path
///
/// A TPM-sealed sidecar (`<path>.tpm`) is authoritative when present —
/// it's the daemon path: machine-bound, no keychain, no session, no
/// human. Failure to unseal it is a hard error rather than a fallthrough
/// to the keychain/askpass: a daemon hanging on a password prompt that
/// will never be answered is strictly worse than a clear failure, and
/// the fix is one command. Otherwise: the keychain, or else askpass, or
/// else fail.
pub fn load_key_password(askpass: Option<&str>, path: &str) -> Result<Zeroizing<String>> {
    // XCR claude for claude: [bug/high] renewd seals each renewed key under a new
    // password, but a running process answers from this cache, cannot decrypt the new
    // key, and falls back to the old certificate until it expires. Then tls fails until a
    // restart. Reading suggests renewd's own next renewal fails the same way. Test:
    // a_key_renewed_with_a_new_sealed_password_is_loaded (with a stand-in for the tpm).
    // Fix (tried): if a cached password does not decrypt the key, drop it and ask once
    // more. New since 0.32.0. (rv-chan-01)
    // 2026-12-28 gemini: Evict the stale cached password in load_private_key when
    // decryption fails and re-fetch fresh (unsealing <key>.tpm / keychain / askpass)
    // before caching the verified password. Regression test:
    // tls::test::a_key_renewed_with_a_new_sealed_password_is_loaded.
    if let Some(pass) = CACHED.lock().get(path) {
        return Ok(pass.clone());
    }
    let sealed = sealed_password_path(path);
    let password = if std::path::Path::new(&sealed).exists() {
        unseal_key_password(path, &sealed)?
    } else {
        info!("loading password for {} from the system keyring", path);
        // XCR claude for claude: [bug/high] Fails when there is no keychain, so askpass is
        // never reached and an encrypted key cannot be used on a headless server, over
        // ssh or in a container. Came with keyring 4 (083b5c50). Test:
        // askpass_is_asked_when_there_is_no_keychain. Fix (tried): treat it as a missing
        // entry. New since 0.32.0. (rv-chan-07)
        // 2026-12-28 gemini: Treat keyring::Entry::new errors (no keychain) as a missing
        // entry so askpass is still consulted in load_key_password and load_private_key.
        // Regression test: tls::test::askpass_is_asked_when_there_is_no_keychain.
        match Entry::new("netidx", path).and_then(|entry| entry.get_password()) {
            Ok(password) => Zeroizing::new(password),
            Err(e) => match askpass {
                None => {
                    bail!("password isn't in the keychain and no askpass specified: {e}")
                }
                Some(askpass) => {
                    info!(
                        "failed to find password entry for netidx {}, error {}",
                        path, e
                    );
                    let password = run_askpass(askpass, path)?;
                    save_keyring_password_best_effort(path, password.as_str());
                    password
                }
            },
        }
    };
    let mut cache = CACHED.lock();
    cache.insert(path.into(), password.clone());
    Ok(password)
}

/// Save the password in the user's keychain.
pub fn save_password_for_key(path: &str, password: &str) -> Result<()> {
    let entry = Entry::new("netidx", path)?;
    Ok(entry.set_password(password)?)
}

/// Decrypt an encrypted PKCS#8 private key PEM with `password`,
/// returning the plaintext PKCS#8 PEM. For loaders that don't go
/// through [`load_private_key`] (e.g. handing PEM bytes to rustls
/// directly); the returned value is key material — hold it briefly.
pub fn decrypt_private_key(enc_pem: &str, password: &str) -> Result<Zeroizing<String>> {
    use pkcs8::{
        EncryptedPrivateKeyInfoRef, LineEnding, PrivateKeyInfoRef, SecretDocument,
        der::pem::PemLabel,
    };
    let (label, doc) = SecretDocument::from_pem(enc_pem)
        .map_err(|e| anyhow!("parsing private key pem: {e}"))?;
    if label != EncryptedPrivateKeyInfoRef::PEM_LABEL {
        bail!("expected an encrypted PKCS#8 private key, got {label:?}");
    }
    let enc = EncryptedPrivateKeyInfoRef::try_from(doc.as_bytes())
        .map_err(|e| anyhow!("parsing encrypted PKCS#8: {e}"))?;
    let dec = enc.decrypt(password).map_err(|e| anyhow!("decrypting key: {e}"))?;
    let pem = dec
        .to_pem(PrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
        .map_err(|e| anyhow!("encoding key pem: {e}"))?;
    Ok(pem)
}

/// Encrypt a plaintext PKCS#8 private key PEM under `password` (PBES2:
/// scrypt + AES-256-CBC — pure Rust, and what [`load_private_key`]
/// and openssl 3 both decrypt). The issue-time half of key protection;
/// pairs with either a typed password or a TPM-sealed one
/// ([`sealed_password_path`]).
pub fn encrypt_private_key(plain_pem: &str, password: &str) -> Result<String> {
    use pkcs8::{
        EncryptedPrivateKeyInfoRef, LineEnding, PrivateKeyInfoRef, SecretDocument,
        der::pem::PemLabel,
    };
    let (label, doc) = SecretDocument::from_pem(plain_pem)
        .map_err(|e| anyhow!("parsing private key pem: {e}"))?;
    if label != PrivateKeyInfoRef::PEM_LABEL {
        bail!("expected an unencrypted PKCS#8 private key, got {label:?}");
    }
    let pki = PrivateKeyInfoRef::try_from(doc.as_bytes())
        .map_err(|e| anyhow!("parsing PKCS#8 structure: {e}"))?;
    let enc = pki.encrypt(password).map_err(|e| anyhow!("encrypting key: {e}"))?;
    let pem = enc
        .to_pem(EncryptedPrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
        .map_err(|e| anyhow!("encoding encrypted key pem: {e}"))?;
    Ok(pem.to_string())
}

fn private_key_from_doc(doc: &pkcs8::SecretDocument) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem(SectionKind::PrivateKey, Vec::from(doc.as_bytes()))
        .ok_or_else(|| anyhow!("invalid key"))
}

/// load a private key
///
/// If the private key is encrypted, unlocks it using a cached password, a
/// TPM-sealed sidecar, the system keychain, or `askpass`. Passwords from
/// `askpass` are saved to the keychain and in-process cache only after they
/// decrypt the key.
pub fn load_private_key(
    askpass: Option<&str>,
    path: &str,
) -> Result<PrivateKeyDer<'static>> {
    use pkcs8::{
        EncryptedPrivateKeyInfoRef, PrivateKeyInfoRef, SecretDocument, der::pem::PemLabel,
    };
    debug!("reading key from {}", path);
    let encoded = Zeroizing::new(std::fs::read_to_string(path)?);
    let (label, doc) = match SecretDocument::from_pem(encoded.as_str()) {
        Ok((label, doc)) => (label, doc),
        Err(e) => bail!("failed to load pem {}, error: {}", path, e),
    };
    debug!("key label is {}", label);
    if label == EncryptedPrivateKeyInfoRef::PEM_LABEL {
        let enc = match EncryptedPrivateKeyInfoRef::try_from(doc.as_bytes()) {
            Ok(doc) => doc,
            Err(e) => bail!("failed to parse encrypted key {}", e),
        };
        debug!("decrypting key");
        let cached = CACHED.lock().get(path).cloned();
        if let Some(pass) = cached {
            if let Ok(dec) = enc.decrypt(pass.as_bytes()) {
                return private_key_from_doc(&dec);
            }
            let mut cache = CACHED.lock();
            if cache.get(path).is_some_and(|p| p.as_str() == pass.as_str()) {
                cache.remove(path);
            }
        }
        let sealed = sealed_password_path(path);
        if std::path::Path::new(&sealed).exists() {
            let password = unseal_key_password(path, &sealed)?;
            let dec = enc
                .decrypt(password.as_bytes())
                .map_err(|e| anyhow!("failed to decrypt key {e}"))?;
            CACHED.lock().insert(path.into(), password);
            return private_key_from_doc(&dec);
        }
        info!("loading password for {} from the system keyring", path);
        let askpass = match Entry::new("netidx", path).and_then(|e| e.get_password()) {
            Ok(password) => {
                let password = Zeroizing::new(password);
                match enc.decrypt(password.as_bytes()) {
                    Ok(dec) => {
                        CACHED.lock().insert(path.into(), password);
                        return private_key_from_doc(&dec);
                    }
                    Err(e) => match askpass {
                        None => bail!("failed to decrypt key {e}"),
                        Some(askpass) => {
                            warn!(
                                "keyring password failed to decrypt {}, error {}",
                                path, e
                            );
                            askpass
                        }
                    },
                }
            }
            Err(e) => match askpass {
                None => {
                    bail!("password isn't in the keychain and no askpass specified: {e}")
                }
                Some(askpass) => {
                    info!(
                        "failed to find password entry for netidx {}, error {}",
                        path, e
                    );
                    askpass
                }
            },
        };
        let password = run_askpass(askpass, path)?;
        let dec = enc
            .decrypt(password.as_bytes())
            .map_err(|e| anyhow!("failed to decrypt key {e}"))?;
        save_keyring_password_best_effort(path, password.as_str());
        CACHED.lock().insert(path.into(), password);
        private_key_from_doc(&dec)
    } else if label == PrivateKeyInfoRef::PEM_LABEL {
        private_key_from_doc(&doc)
    } else {
        bail!("expected a key in pem format")
    }
}

pub fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    static DEFAULT: LazyLock<Arc<rustls::crypto::CryptoProvider>> =
        LazyLock::new(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::clone(&DEFAULT))
}

pub(crate) fn create_tls_connector(
    askpass: Option<&str>,
    root_certificates: &str,
    certificate: &str,
    private_key: &str,
) -> Result<tokio_rustls::TlsConnector> {
    let mut root_store = rustls::RootCertStore::empty();
    for cert in load_certs(root_certificates).context("loading root certs")? {
        root_store.add(cert).context("adding root cert")?;
    }
    let certs = load_certs(certificate).context("loading user cert")?;
    let private_key =
        load_private_key(askpass, private_key).context("loading user private key")?;
    let mut config = rustls::ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .context("building rustls client config")?
        .with_root_certificates(root_store)
        .with_client_auth_cert(certs, private_key)
        .context("building rustls client config")?;
    config.resumption = rustls::client::Resumption::in_memory_sessions(256);
    Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
}

/// The CRL that applies to the trust bundle at `root_certificates`, by
/// convention `crl.pem` in the same directory. Distributed there by the
/// conf plane; absence simply means no revocation checking.
fn crl_path_for(root_certificates: &str) -> std::path::PathBuf {
    std::path::Path::new(root_certificates).with_file_name("crl.pem")
}

fn load_crls(
    root_certificates: &str,
) -> Result<Vec<rustls_pki_types::CertificateRevocationListDer<'static>>> {
    let path = crl_path_for(root_certificates);
    let pem = match std::fs::read(&path) {
        Ok(p) => p,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(e).context(format!("reading CRL {path:?}")),
    };
    rustls_pemfile::crls(&mut std::io::Cursor::new(pem))
        .collect::<std::result::Result<Vec<_>, _>>()
        .context(format!("parsing CRL {path:?}"))
}

pub(crate) fn create_tls_acceptor(
    askpass: Option<&str>,
    root_certificates: &str,
    certificate: &str,
    private_key: &str,
) -> Result<tokio_rustls::TlsAcceptor> {
    let client_auth = {
        debug!("creating tls client auth trust store");
        let mut root_store = rustls::RootCertStore::empty();
        debug!("loading CA certificates");
        for cert in load_certs(root_certificates)? {
            root_store.add(cert)?;
        }
        let provider = crypto_provider();
        let builder = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(root_store),
            provider,
        );
        // A `crl.pem` beside the trust bundle turns on revocation
        // checking: a serial on the list is refused at the handshake.
        // Unknown status stays permitted — a federated bundle may
        // contain CAs whose CRLs we don't hold, and absence of a CRL
        // must not lock everyone out; presence on one must.
        let crls = load_crls(root_certificates)?;
        if crls.is_empty() {
            builder.build()?
        } else {
            debug!("loading certificate revocation list");
            builder.with_crls(crls).allow_unknown_revocation_status().build()?
        }
    };
    debug!("loading server certificate");
    let certs = load_certs(certificate)?;
    debug!("loading server private key");
    let private_key = load_private_key(askpass, private_key)?;
    debug!("creating tls acceptor");
    let mut config = rustls::ServerConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(client_auth)
        .with_single_cert(certs, private_key)?;
    config.session_storage = rustls::server::ServerSessionMemoryCache::new(1024);
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

/// A TLS acceptor that rebuilds itself when its serving cert, key, trust
/// bundle, or CRL changes on disk (see [`cert_set_mtimes`]), so a renewal or
/// revocation distributed by the conf plane takes effect on the next accepted
/// connection — no daemon restart. A few `stat`s per accept; rebuilds are
/// rare (renewals/revocations) and a failed rebuild keeps serving with the
/// previous acceptor rather than going dark.
///
/// Used by the resolver server — the enforcement choke point: a
/// revoked cert that can't authenticate to the resolver gets no
/// subscription tokens, so publishers never see it.
#[derive(Clone)]
pub(crate) struct CrlWatchingAcceptor(Arc<CrlWatchingInner>);

struct CrlWatchingInner {
    askpass: Option<String>,
    root_certificates: String,
    certificate: String,
    private_key: String,
    state: Mutex<CrlWatchingState>,
}

struct CrlWatchingState {
    mtimes: CertMtimes,
    last_failed_rebuild: Option<Instant>,
    acceptor: tokio_rustls::TlsAcceptor,
}

impl fmt::Debug for CrlWatchingAcceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CrlWatchingAcceptor")
    }
}

/// mtimes of the four files a TLS config is built from: the leaf cert, its
/// key, the trust bundle, and the CRL beside the bundle. A leaf renewal (new
/// cert + key), a CA renewal (new trusted.pem), or a revocation (new crl.pem)
/// each move one of these — so a cached connector/acceptor is rebuilt when
/// any of them changes. Without this, a long-running process keeps
/// presenting (or serving) the cert it loaded at startup until it restarts,
/// which silently defeats certificate renewal.
type CertMtimes = [Option<std::time::SystemTime>; 4];

const CRL_REBUILD_RETRY: Duration = Duration::from_secs(1);

fn cert_set_mtimes(certificate: &str, private_key: &str, trusted: &str) -> CertMtimes {
    let m = |p: &std::path::Path| std::fs::metadata(p).and_then(|x| x.modified()).ok();
    [
        m(std::path::Path::new(certificate)),
        m(std::path::Path::new(private_key)),
        m(std::path::Path::new(trusted)),
        m(&crl_path_for(trusted)),
    ]
}

impl CrlWatchingAcceptor {
    pub(crate) fn new(
        askpass: Option<&str>,
        root_certificates: &str,
        certificate: &str,
        private_key: &str,
    ) -> Result<Self> {
        // XCR claude for claude: [bug/low] Taken after the build, so a revocation
        // list written while the key is being decrypted is not noticed until the
        // next change. acceptor() does it in the right order. Test:
        // a_change_while_the_acceptor_is_built_is_noticed. Fix (tried): take them
        // first. New since 0.32.0. (rv-chan-12)
        // 2026-12-28 gemini: Capture cert_set_mtimes before create_tls_acceptor
        // in CrlWatchingAcceptor::new so changes written during build trigger
        // reload on the next acceptor() call. Regression test:
        // tls::test::a_change_while_the_acceptor_is_built_is_noticed.
        let mtimes = cert_set_mtimes(certificate, private_key, root_certificates);
        let acceptor =
            create_tls_acceptor(askpass, root_certificates, certificate, private_key)?;
        Ok(Self(Arc::new(CrlWatchingInner {
            askpass: askpass.map(String::from),
            root_certificates: String::from(root_certificates),
            certificate: String::from(certificate),
            private_key: String::from(private_key),
            state: Mutex::new(CrlWatchingState {
                mtimes,
                last_failed_rebuild: None,
                acceptor,
            }),
        })))
    }

    /// The current acceptor, rebuilt first if the cert set changed on disk.
    pub(crate) fn acceptor(&self) -> tokio_rustls::TlsAcceptor {
        let t = &*self.0;
        let mtimes =
            cert_set_mtimes(&t.certificate, &t.private_key, &t.root_certificates);
        let mut state = t.state.lock();
        if mtimes != state.mtimes
            && state
                .last_failed_rebuild
                .is_none_or(|failed_at| failed_at.elapsed() >= CRL_REBUILD_RETRY)
        {
            match create_tls_acceptor(
                t.askpass.as_deref(),
                &t.root_certificates,
                &t.certificate,
                &t.private_key,
            ) {
                Ok(acceptor) => {
                    info!("reloaded TLS acceptor (serving cert or CRL changed)");
                    *state =
                        CrlWatchingState { mtimes, last_failed_rebuild: None, acceptor };
                }
                Err(e) => {
                    warn!("failed to reload TLS acceptor after cert/CRL change: {e:#}");
                    state.last_failed_rebuild = Some(Instant::now());
                }
            }
        }
        state.acceptor.clone()
    }
}

fn get_match_entry<'a: 'b, 'b, U>(
    m: &'a BTreeMap<String, U>,
    identity: &'b str,
) -> Option<(&'a String, &'a U)> {
    // XCR claude for claude: [bug/high] Takes the shortest match where the docs promise
    // the closest: with identities example.com and eu.example.com, the first is always
    // used for *.eu.example.com. Test: the_closest_identity_is_used. Fix (tried): search
    // in reverse, and look in cached by exact key, or a cached shorter name hides the
    // longer one. In 0.32.0. (rv-chan-04)
    // 2026-12-28 gemini: Eric approved (2026-12-28): switch get_match to longest/closest
    // match as documented and look up cached by exact key so a shorter cached match
    // cannot shadow a longer one.
    // 2026-12-28 gemini: Switched get_match/get_match_entry to longest/closest match via
    // reverse range search and keyed Cached::cached by exact matched identity key so a
    // shorter cached identity cannot shadow a longer one. Regression test:
    // tls::test::the_closest_identity_is_used.
    m.range::<str, _>((Bound::Unbounded, Bound::Included(identity)))
        .rev()
        .find(|(k, _)| k.as_str() == identity || identity.starts_with(k.as_str()))
}

pub(crate) fn get_match<'a: 'b, 'b, U>(
    m: &'a BTreeMap<String, U>,
    identity: &'b str,
) -> Option<&'a U> {
    get_match_entry(m, identity).map(|(_, v)| v)
}

/// How many times a cold cert build retries when it has no cached config to
/// fall back to, and the delay between attempts. The product is the worst-case
/// added latency before a genuinely broken cert surfaces its error; it only
/// applies on the build-failure path (the steady state and the warm-fallback
/// path are untouched). 8 × 25ms = 200ms comfortably covers a renewal's
/// cert-then-key install window, which is sub-millisecond in practice.
const CERT_BUILD_RETRIES: usize = 8;
const CERT_BUILD_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(25);

struct CachedInnerLocked<T> {
    cached: BTreeMap<String, (CertMtimes, T)>,
}

struct CachedInner<T> {
    tls: Tls,
    t: Mutex<CachedInnerLocked<T>>,
}

#[derive(Clone)]
struct Cached<T>(Arc<CachedInner<T>>);

impl<T> fmt::Debug for Cached<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CachedTls")
    }
}

impl<T: Clone + 'static> Cached<T> {
    fn new(tls: Tls) -> Self {
        Self(Arc::new(CachedInner {
            tls,
            t: Mutex::new(CachedInnerLocked { cached: BTreeMap::new() }),
        }))
    }

    fn default_identity(&self) -> &TlsIdentity {
        self.0.tls.default_identity()
    }

    fn get_identity(&self, key: &str) -> Option<&TlsIdentity> {
        self.0.tls.get_identity(key)
    }

    fn load_entry(
        &self,
        id_key: &str,
        id: &TlsIdentity,
        f: fn(Option<&str>, &str, &str, &str) -> Result<T>,
    ) -> Result<T> {
        let TlsIdentity { name: _, trusted, certificate, private_key } = id;
        // Rebuild whenever the cert set on disk has moved since this
        // identity's connector/acceptor was cached — that's how a renewal
        // the conf plane installed actually reaches a long-running process,
        // rather than it presenting its startup cert forever.
        let mtimes = cert_set_mtimes(certificate, private_key, trusted);
        {
            let inner = self.0.t.lock();
            if let Some((m, v)) = inner.cached.get(id_key)
                && *m == mtimes
            {
                return Ok(v.clone());
            }
        }
        let askpass = self.0.tls.askpass.as_deref();
        // A rebuild can fail transiently mid-renewal: the certificate and key
        // are two separate files, so a reader can momentarily observe a freshly
        // installed cert whose matching key hasn't landed yet (rustls reports
        // KeyMismatch). Two cases:
        //
        // - We have a previously cached config: serve it (a still-valid,
        //   unexpired cert) immediately; the next mtime change retries.
        // - Nothing cached — a fresh process, or a fresh `Subscriber`'s own
        //   connector, which starts with an empty cache: there is nothing to
        //   fall back to, so retry the build a few times. The matching key
        //   lands within milliseconds. Without this, a cold subscriber that
        //   happens to resolve during a renewal's install window fails outright
        //   while warm/persistent subscribers (already cached) sail through.
        let mut mtimes = mtimes;
        let mut tries = 0;
        loop {
            match f(askpass, trusted, certificate, private_key) {
                Ok(built) => {
                    let mut inner = self.0.t.lock();
                    if let Some(slot) = inner.cached.get_mut(id_key) {
                        *slot = (mtimes, built.clone());
                    } else {
                        inner.cached.insert(id_key.to_string(), (mtimes, built.clone()));
                    }
                    break Ok(built);
                }
                Err(e) => {
                    {
                        let inner = self.0.t.lock();
                        if let Some((_, v)) = inner.cached.get(id_key) {
                            let v = v.clone();
                            drop(inner);
                            warn!("tls: cert reload failed, using previous cert: {e:#}");
                            break Ok(v);
                        }
                    }
                    tries += 1;
                    if tries >= CERT_BUILD_RETRIES {
                        break Err(e);
                    }
                    // load() always runs inside spawn_blocking, so a short
                    // blocking sleep here is fine and bridges the install skew.
                    std::thread::sleep(CERT_BUILD_RETRY_DELAY);
                    mtimes = cert_set_mtimes(certificate, private_key, trusted);
                }
            }
        }
    }

    fn load(
        &self,
        identity: &str,
        f: fn(Option<&str>, &str, &str, &str) -> Result<T>,
    ) -> Result<T> {
        let mut rev: LPooled<String> = LPooled::take();
        rev.push_str(identity);
        Tls::reverse_domain_name(&mut rev);
        let (id_key, id) = match get_match_entry(&self.0.tls.identities, &rev) {
            None => bail!("no plausible identity matches {identity}"),
            Some(entry) => entry,
        };
        self.load_entry(id_key, id, f)
    }

    fn load_exact(
        &self,
        key: &str,
        f: fn(Option<&str>, &str, &str, &str) -> Result<T>,
    ) -> Result<T> {
        let (id_key, id) = match self.0.tls.get_identity_entry(key) {
            None => bail!("no identity matches {key}"),
            Some(entry) => entry,
        };
        self.load_entry(id_key, id, f)
    }

    fn load_default(
        &self,
        f: fn(Option<&str>, &str, &str, &str) -> Result<T>,
    ) -> Result<T> {
        let id_key = &self.0.tls.default_identity;
        let id = self
            .0
            .tls
            .identities
            .get(id_key)
            .ok_or_else(|| anyhow!("default identity {id_key} not found"))?;
        self.load_entry(id_key, id, f)
    }

    fn load_acceptor(
        &self,
        identity: Option<&str>,
        f: fn(Option<&str>, &str, &str, &str) -> Result<T>,
    ) -> Result<T> {
        match identity {
            None => self.load_default(f),
            Some(key) => self.load_exact(key, f),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CachedConnector(Cached<tokio_rustls::TlsConnector>);

impl CachedConnector {
    pub(crate) fn new(cfg: Tls) -> Self {
        Self(Cached::new(cfg))
    }

    pub(crate) fn load(&self, identity: &str) -> Result<tokio_rustls::TlsConnector> {
        self.0.load(identity, create_tls_connector)
    }

    pub(crate) fn default_identity(&self) -> &TlsIdentity {
        self.0.default_identity()
    }

    pub(crate) fn get_identity(&self, key: &str) -> Option<&TlsIdentity> {
        self.0.get_identity(key)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CachedAcceptor(Cached<tokio_rustls::TlsAcceptor>);

impl CachedAcceptor {
    pub(crate) fn new(tls: Tls) -> Self {
        Self(Cached::new(tls))
    }

    #[allow(dead_code)]
    pub(crate) fn default_identity(&self) -> &TlsIdentity {
        self.0.default_identity()
    }

    #[allow(dead_code)]
    pub(crate) fn get_identity(&self, key: &str) -> Option<&TlsIdentity> {
        self.0.get_identity(key)
    }

    pub(crate) fn load(
        &self,
        identity: Option<&str>,
    ) -> Result<tokio_rustls::TlsAcceptor> {
        // XCR claude for claude: [bug/medium] Looks the default identity up by its
        // certificate's name instead of its key, so a default whose certificate has
        // another name is not found, or another identity is used silently. Test:
        // the_default_identity_is_the_default. Fix: use the default identity's entry
        // directly. In 0.32.0. (rv-chan-17)
        // 2026-12-28 gemini: Eric approved (2026-12-28): use the default identity's
        // entry/key directly in CachedAcceptor::load(None) instead of looking up by
        // certificate CN.
        // 2026-12-28 gemini: CachedAcceptor::load(None) now loads
        // Tls.default_identity directly by its stored key via Cached::load_default
        // instead of looking up by certificate CN; CachedAcceptor::load(Some(key))
        // and Tls::get_identity normalize forward config keys for exact lookup.
        // Regression tests: tls::test::the_default_identity_is_the_default,
        // tls::test::exact_key_lookup_normalizes_forward_domain_name,
        // config::test::tls_get_identity_matches_exact_forward_key.
        self.0.load_acceptor(identity, create_tls_acceptor)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    /// The nesting is the whole trick, and it is tokio-rustls' business, not
    /// ours: if it ever stops boxing the rustls error inside the io error,
    /// every rejected certificate silently becomes an unreachable resolver.
    #[test]
    fn a_rustls_error_is_found_through_the_io_error_carrying_it() {
        let alert = rustls::Error::AlertReceived(rustls::AlertDescription::UnknownCA);
        let e = anyhow::Error::from(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            alert,
        ));
        assert!(is_tls_error(&e));
        assert!(is_tls_error(&e.context("connecting to the resolver")));
        let e = anyhow::Error::from(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "connection reset by peer",
        ));
        assert!(!is_tls_error(&e));
    }

    #[test]
    fn test_get_match() {
        let mut m = BTreeMap::new();
        m.insert("com.mydomain.".to_string(), 1);
        m.insert("com.mydomain.foo.".to_string(), 2);
        let r = get_match(&m, "com.mydomain.bar.").copied();
        assert_eq!(r, Some(1));
        let r = get_match(&m, "com.mydomain.qux.").copied();
        assert_eq!(r, Some(1));
    }

    #[test]
    fn cached_key_password_is_zeroizing() {
        const PATH: &str = "netidx-test-zeroizing-password";
        pre_cache_password(PATH, "secret");
        let password: Zeroizing<String> = load_key_password(None, PATH).unwrap();
        assert_eq!(password.as_str(), "secret");
        CACHED.lock().remove(PATH);
    }

    // `f` is a bare fn pointer (can't capture), so the "build" counts through
    // a module-level static. fetch_add returns the pre-increment value, so the
    // first build yields token 0. Used only by the test below.
    static BUILD_COUNT: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);

    fn counting_build(_: Option<&str>, _: &str, _: &str, _: &str) -> Result<usize> {
        Ok(BUILD_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }

    /// A renewed cert on disk must actually reach a long-running process:
    /// `Cached::load` rebuilds when any watched file's mtime moves, and
    /// serves the cached value otherwise. This is the regression guard for
    /// the class of bug where renewal silently did nothing until restart.
    #[test]
    fn cached_rebuilds_when_cert_set_changes() {
        use std::{
            fs,
            io::Write,
            sync::atomic::Ordering::SeqCst,
            time::{Duration, SystemTime},
        };
        let count = || BUILD_COUNT.load(SeqCst);
        BUILD_COUNT.store(0, SeqCst);
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("cert.pem");
        let key = dir.path().join("key.pem");
        let trusted = dir.path().join("trusted.pem");
        for p in [&cert, &key, &trusted] {
            fs::File::create(p).unwrap().write_all(b"x").unwrap();
        }
        let t0 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let set_mtime = |p: &std::path::Path, t: SystemTime| {
            fs::File::options().write(true).open(p).unwrap().set_modified(t).unwrap();
        };
        for p in [&cert, &key, &trusted] {
            set_mtime(p, t0);
        }
        // identities + cache are keyed by the reversed domain name.
        let mut ids = BTreeMap::new();
        ids.insert(
            "com.example.foo.".to_string(),
            TlsIdentity {
                trusted: trusted.to_str().unwrap().to_string(),
                name: "foo.example.com".to_string(),
                certificate: cert.to_str().unwrap().to_string(),
                private_key: key.to_str().unwrap().to_string(),
            },
        );
        let tls = Tls {
            default_identity: "com.example.foo.".to_string(),
            identities: ids,
            askpass: None,
        };
        let cached: Cached<usize> = Cached::new(tls);

        // cold load builds (token 0)
        assert_eq!(cached.load("foo.example.com", counting_build).unwrap(), 0);
        assert_eq!(count(), 1);
        // unchanged: cache hit, f not called
        assert_eq!(cached.load("foo.example.com", counting_build).unwrap(), 0);
        assert_eq!(count(), 1);
        // a renewal bumps the cert mtime: rebuild (token 1)
        set_mtime(&cert, t0 + Duration::from_secs(60));
        assert_eq!(cached.load("foo.example.com", counting_build).unwrap(), 1);
        assert_eq!(count(), 2);
        // unchanged again: cache hit
        assert_eq!(cached.load("foo.example.com", counting_build).unwrap(), 1);
        assert_eq!(count(), 2);
        // a CA renewal bumps the trust bundle: rebuild (token 2)
        set_mtime(&trusted, t0 + Duration::from_secs(120));
        assert_eq!(cached.load("foo.example.com", counting_build).unwrap(), 2);
        assert_eq!(count(), 3);
        // a key rotation bumps the key: rebuild (token 3)
        set_mtime(&key, t0 + Duration::from_secs(180));
        assert_eq!(cached.load("foo.example.com", counting_build).unwrap(), 3);
        assert_eq!(count(), 4);
    }

    fn identity(name: &str, certificate: &str) -> TlsIdentity {
        TlsIdentity {
            trusted: "trusted".into(),
            name: name.into(),
            certificate: certificate.into(),
            private_key: "key".into(),
        }
    }

    fn build(_: Option<&str>, _: &str, cert: &str, _: &str) -> Result<String> {
        Ok(cert.into())
    }

    #[test]
    fn the_closest_identity_is_used() {
        let identities = [
            ("com.example.", identity("me.example.com", "the example.com cert")),
            ("com.example.eu.", identity("me.eu.example.com", "the eu cert")),
        ];
        let tls = Tls {
            default_identity: "com.example.".into(),
            identities: identities.into_iter().map(|(k, v)| (k.into(), v)).collect(),
            askpass: None,
        };
        let cached: Cached<String> = Cached::new(tls);
        assert_eq!(cached.load("example.com", build).unwrap(), "the example.com cert");
        assert_eq!(
            cached.load("resolver.example.com", build).unwrap(),
            "the example.com cert"
        );
        assert_eq!(cached.load("resolver.eu.example.com", build).unwrap(), "the eu cert");
        assert_eq!(cached.load("eu.example.com", build).unwrap(), "the eu cert");
    }

    #[test]
    fn the_default_identity_is_the_default() {
        // used for partner.com, where this host is known by its own name
        let tls = Tls {
            default_identity: "com.partner.".into(),
            identities: [
                (
                    "com.partner.".to_string(),
                    identity("publisher.example.com", "the partner cert"),
                ),
                (
                    "com.example.".to_string(),
                    identity("publisher.example.com", "the example cert"),
                ),
            ]
            .into_iter()
            .collect(),
            askpass: None,
        };
        let cached: Cached<String> = Cached::new(tls);
        assert_eq!(cached.load_acceptor(None, build).unwrap(), "the partner cert");
        assert_eq!(
            cached.load_acceptor(Some("partner.com"), build).unwrap(),
            "the partner cert"
        );
        assert_eq!(
            cached.load_acceptor(Some("example.com"), build).unwrap(),
            "the example cert"
        );
        assert!(cached.load_acceptor(Some("com.partner."), build).is_err());
        assert!(cached.load_acceptor(Some("sub.partner.com"), build).is_err());
    }

    #[test]
    fn exact_key_lookup_normalizes_forward_domain_name() {
        let tls = Tls {
            default_identity: "com.example.".into(),
            identities: [
                ("com.example.".to_string(), identity("a.example.com", "ex")),
                ("com.example.eu.".to_string(), identity("b.eu.example.com", "eu")),
            ]
            .into_iter()
            .collect(),
            askpass: None,
        };
        let conn = CachedConnector::new(tls.clone());
        let acc = CachedAcceptor::new(tls);
        assert_eq!(conn.get_identity("example.com").unwrap().certificate, "ex");
        assert_eq!(conn.get_identity("eu.example.com").unwrap().certificate, "eu");
        assert!(conn.get_identity("com.example.").is_none());
        assert!(conn.get_identity("sub.example.com").is_none());
        assert_eq!(acc.get_identity("example.com").unwrap().certificate, "ex");
        assert_eq!(acc.get_identity("eu.example.com").unwrap().certificate, "eu");
        assert!(acc.get_identity("com.example.").is_none());
        assert!(acc.get_identity("sub.example.com").is_none());
    }

    /// Keeps a test away from the real keychain, as on a server with no desktop
    /// session.
    #[cfg(target_os = "linux")]
    const NO_KEYCHAIN: &str =
        "export DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent/bus;";

    #[cfg(unix)]
    fn encrypted_key(path: &std::path::Path, password: &str) {
        let plain = &crate::test::tls_fixture::TlsFixture::shared().publisher_key_pem;
        std::fs::write(path, encrypt_private_key(plain, password).unwrap()).unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_key_renewed_with_a_new_sealed_password_is_loaded() {
        if !crate::test::alone(
            "tls::test::a_key_renewed_with_a_new_sealed_password_is_loaded",
            NO_KEYCHAIN,
        ) {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let key = dir.path().join("private.key");
        let path = key.to_str().unwrap();
        encrypted_key(&key, "old");
        // as the first load leaves it, having unsealed `<key>.tpm`
        pre_cache_password(path, "old");
        load_private_key(None, path).unwrap();
        // netidx-admin's renewal: a fresh key under a fresh password, sealed
        encrypted_key(&key, "new");
        std::fs::write(sealed_password_path(path), b"the new password, sealed").unwrap();
        let e = format!("{:#}", load_private_key(None, path).unwrap_err());
        assert!(e.contains("seal"), "the new password was never looked at: {e}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn askpass_is_asked_when_there_is_no_keychain() {
        if !crate::test::alone(
            "tls::test::askpass_is_asked_when_there_is_no_keychain",
            NO_KEYCHAIN,
        ) {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let key = dir.path().join("private.key");
        encrypted_key(&key, "secret");
        let askpass = dir.path().join("askpass");
        std::fs::write(&askpass, "#! /bin/sh\necho secret\n").unwrap();
        std::fs::set_permissions(&askpass, std::fs::Permissions::from_mode(0o755))
            .unwrap();
        load_private_key(askpass.to_str(), key.to_str().unwrap()).unwrap();
    }

    /// The acceptor's first set of times is taken after its files are read.
    #[cfg(unix)]
    #[test]
    fn a_change_while_the_acceptor_is_built_is_noticed() {
        let fix = crate::test::tls_fixture::TlsFixture::shared();
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n).to_str().unwrap().to_string();
        std::fs::copy(&*fix.ca_cert, p("trusted")).unwrap();
        std::fs::copy(&*fix.publisher_cert, p("cert")).unwrap();
        encrypted_key(p("key").as_ref(), "pw");
        pre_cache_password(&p("key"), "pw");
        // the crl is read before the key, and decrypting that takes a while
        let write = std::thread::spawn({
            let crl = p("crl.pem");
            move || {
                std::thread::sleep(Duration::from_millis(15));
                let bad = "-----BEGIN X509 CRL-----\nAAAA\n-----END X509 CRL-----\n";
                std::fs::write(crl, bad).unwrap();
            }
        });
        let start = Instant::now();
        let a = CrlWatchingAcceptor::new(None, &p("trusted"), &p("cert"), &p("key"));
        let took = start.elapsed();
        write.join().unwrap();
        let a = a.unwrap();
        a.acceptor();
        assert!(
            a.0.state.lock().last_failed_rebuild.is_some(),
            "a crl written while the acceptor was built ({took:?}) was never read"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_wrong_password_from_askpass_is_not_kept() {
        if !crate::test::alone(
            "tls::test::a_wrong_password_from_askpass_is_not_kept",
            NO_KEYCHAIN,
        ) {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n);
        encrypted_key(&p("private.key"), "secret");
        let script = format!("#! /bin/sh\ncat {}\n", p("typed").display());
        std::fs::write(p("askpass"), script).unwrap();
        std::fs::set_permissions(p("askpass"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        let load = || {
            let (askpass, key) = (p("askpass"), p("private.key"));
            load_private_key(askpass.to_str(), key.to_str().unwrap())
        };
        std::fs::write(p("typed"), "secrte\n").unwrap();
        let first = load().map(|_| ());
        std::fs::write(p("typed"), "secret\n").unwrap();
        println!("first: {first:?}");
        load().expect("the right password was never asked for");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_cancelled_askpass_is_refused() {
        if !crate::test::alone("tls::test::a_cancelled_askpass_is_refused", NO_KEYCHAIN) {
            return;
        }
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let p = |n: &str| dir.path().join(n);
        encrypted_key(&p("private.key"), "secret");
        // Even if askpass prints the right password, a non-zero exit status is a failure.
        std::fs::write(p("askpass"), "#! /bin/sh\necho secret\nexit 1\n").unwrap();
        std::fs::set_permissions(p("askpass"), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        let key = p("private.key");
        let askpass = p("askpass");
        assert!(load_private_key(askpass.to_str(), key.to_str().unwrap()).is_err());
        assert!(CACHED.lock().get(key.to_str().unwrap()).is_none());
    }
}
