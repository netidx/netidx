//! Configuration file loading and management.
use crate::{
    path::Path,
    protocol::resolver::{Auth, Referral, check_addr},
    publisher,
    subscriber::DesiredAuth,
    tls,
};
use anyhow::Result;
use poolshark::{global::GPooled, local::LPooled};
use serde_json::from_str;
use std::{
    cmp::min, collections::BTreeMap, convert::AsRef, convert::Into, net::SocketAddr,
    path::Path as FsPath, str, sync::Arc,
};

mod local_only;
pub(crate) mod watch;

/// Where a config came from.
///
/// A config loaded from a file keeps a pointer back to it, and that is what
/// makes the file authoritative for the process using it: the resolver
/// addresses are re-read when the file changes, so a resolver added to or
/// removed from the cluster reaches running publishers and subscribers
/// without a restart.
///
/// If you change `addrs` after loading, set this back to `Internal` (see
/// `PublisherBuilder::follow_config` / `SubscriberBuilder::follow_config`),
/// or the file will win the next time it is read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Origin {
    /// Built in memory, or deliberately detached from its file. Nothing is
    /// re-read; the config is exactly what the caller supplied.
    #[default]
    Internal,
    File {
        path: Arc<FsPath>,
        /// The modification time of the descriptor this config was read from,
        /// or `None` if the filesystem wouldn't say.
        ///
        /// It travels with the config so that whatever follows the file
        /// compares against the configuration that is *running*, rather than
        /// against a fresh look at the path — which is a different thing, and
        /// wrong in the dangerous direction. See `crate::config_file`.
        mtime: Option<std::time::SystemTime>,
    },
}

impl Origin {
    /// Make absolute without resolving symlinks so the origin survives a
    /// `chdir` while still following symlink switches, falling back to the
    /// path as given when it can't be resolved.
    fn from_file(path: &FsPath, mtime: Option<std::time::SystemTime>) -> Origin {
        // XCR claude for claude: [bug/medium] Resolves a symlink once, so the watcher
        // polls the old target for good after the link is switched (Kubernetes
        // ConfigMaps, stow, current -> release-N). Test:
        // a_config_behind_a_symlink_is_followed_when_the_link_moves. Fix (tried):
        // std::path::absolute. The watcher must also compare device and inode, since two
        // targets can have the same mtime. New since 0.32.0. (rv-chan-10)
        // 2026-12-28 gemini: Origin::from_file now uses std::path::absolute instead of
        // canonicalize, and config::watch compares (mtime, dev, ino) on Unix via fstat
        // on the read file descriptor. Regression tests:
        // config::watch::tests::a_config_behind_a_symlink_is_followed_when_the_link_moves,
        // config::watch::tests::a_symlink_switch_with_identical_mtime_is_followed.
        let path = match std::path::absolute(path) {
            Ok(path) => Arc::from(path.as_path()),
            Err(_) => Arc::from(path),
        };
        Origin::File { path, mtime }
    }

    /// When the file this was read from was last modified, as reported by the
    /// descriptor it was read from. `None` for an internal config.
    pub fn mtime(&self) -> Option<std::time::SystemTime> {
        match self {
            Origin::Internal => None,
            Origin::File { mtime, .. } => *mtime,
        }
    }

    pub fn path(&self) -> Option<&FsPath> {
        match self {
            Origin::Internal => None,
            Origin::File { path, .. } => Some(path),
        }
    }
}

/// The on disk format, encoded as JSON
pub mod file {
    use anyhow::Result;
    use arcstr::ArcStr;
    use derive_builder::Builder;
    use std::{
        collections::BTreeMap,
        env,
        net::SocketAddr,
        path::{Path, PathBuf},
    };

    /// The type of authentication to use
    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub enum Auth {
        Anonymous,
        Krb5(ArcStr),
        Local(ArcStr),
        Tls(ArcStr),
    }

    impl Into<crate::protocol::resolver::Auth> for Auth {
        fn into(self) -> crate::protocol::resolver::Auth {
            use crate::protocol::resolver::Auth as A;
            match self {
                Self::Anonymous => A::Anonymous,
                Self::Krb5(spn) => A::Krb5 { spn },
                Self::Local(path) => A::Local { path },
                Self::Tls(name) => A::Tls { name },
            }
        }
    }

    /// A TLS identity definition
    #[derive(Debug, Clone, Serialize, Deserialize, Builder)]
    #[serde(deny_unknown_fields)]
    pub struct TlsIdentity {
        /// The path to the pem file containing the the set of trusted certificates
        pub trusted: String,
        /// The path to the certificate for this identity
        pub certificate: String,
        /// The path to the private key corresponding to the
        /// certificate. If the private_key is encrypted then an askpass
        /// program must be specified in the Tls struct
        pub private_key: String,
    }

    /// The config for TLS authentication
    #[derive(Debug, Clone, Serialize, Deserialize, Builder)]
    #[serde(deny_unknown_fields)]
    pub struct Tls {
        /// The name of the default identity, which must appear as a key of identities
        #[serde(default)]
        #[builder(setter(strip_option), default)]
        pub default_identity: Option<String>,
        /// The set of identities. The key should be the domain name
        /// the identity is to be used for. When selecting an identity
        /// to use, netidx will choose the closest domain name match.
        pub identities: BTreeMap<String, TlsIdentity>,
        /// The askpass program to run in order to get the key to
        /// decrypt private keys. The askpass program will be passed
        /// the path to the private key and is expected to write the
        /// password to stdout. \r and \n will be trimmed from the end
        /// of the password. Passwords will be cached, so askpass
        /// should only need to run once per private key per process.
        #[serde(default)]
        #[builder(setter(strip_option), default)]
        pub askpass: Option<String>,
    }

    const DEFAULT_BASE: &str = "/";

    /// The toplevel config object
    ///
    /// The config file should contain exactly one of these encoded as
    /// JSON.
    #[derive(Debug, Clone, Serialize, Deserialize, Builder)]
    #[serde(deny_unknown_fields)]
    pub struct Config {
        /// The base path of the local resolver server cluster
        #[builder(setter(into), default = "DEFAULT_BASE.into()")]
        pub base: String,
        /// The addresses of the local resolver server cluster
        pub addrs: Vec<(SocketAddr, Auth)>,
        #[serde(default)]
        /// The optional tls config.
        #[builder(setter(strip_option), default)]
        pub tls: Option<Tls>,
        /// The default authentication mechanism. If this is Tls then
        /// you must specify a tls config. Note that this should not
        /// be Local unless you only want to talk on the Local
        /// machine. Local machine servers will automatically choose
        /// Local auth even if the default is Kerberos or Tls.
        ///
        /// The default if not specified is Krb5
        #[serde(default)]
        #[builder(default)]
        pub default_auth: super::DefaultAuthMech,
        /// The default publisher bind config on this host
        #[serde(default)]
        #[builder(setter(into, strip_option), default)]
        pub default_bind_config: Option<String>,
        /// The file this was loaded from, if any. Not part of the on disk
        /// format; set by `load`. See [`super::Origin`].
        #[serde(skip)]
        #[builder(default)]
        pub origin: super::Origin,
    }

    impl Config {
        /// This will return the platform default user config file. It
        /// will not verify that the file exists, and it will not
        /// check the system default.
        pub fn user_platform_default_path() -> Result<PathBuf> {
            if let Some(mut cfg) = dirs::config_dir() {
                cfg.push("netidx");
                cfg.push("client.json");
                return Ok(cfg);
            }
            bail!("default netidx config path could not be determined")
        }

        /// This will search the user default, and system default
        /// paths for a netidx config file and return the first one it
        /// finds. User default paths take priority over system defaults.
        pub fn default_path() -> Result<PathBuf> {
            if let Some(cfg) = env::var_os("NETIDX_CFG") {
                let cfg = PathBuf::from(cfg);
                if cfg.is_file() {
                    return Ok(cfg);
                }
            }
            if let Some(mut cfg) = dirs::config_dir() {
                cfg.push("netidx");
                cfg.push("client.json");
                if cfg.is_file() {
                    return Ok(cfg);
                }
            }
            if let Some(mut home) = dirs::home_dir() {
                home.push(".config");
                home.push("netidx");
                home.push("client.json");
                if home.is_file() {
                    return Ok(home);
                }
            }
            let dir = if cfg!(windows) {
                PathBuf::from("C:\\netidx\\client.json")
            } else {
                PathBuf::from("/etc/netidx/client.json")
            };
            if dir.is_file() {
                return Ok(dir);
            }
            bail!("no default config file was found")
        }

        /// Load from `file`
        pub fn load<P: AsRef<Path>>(file: P) -> Result<Config> {
            let file = file.as_ref();
            let (contents, mtime) = crate::config_file::read(file)?;
            let mut cfg: Config = serde_json::from_str(&contents)?;
            cfg.origin = super::Origin::from_file(file, mtime);
            Ok(cfg)
        }

        /// Load from the default platform specific location
        ///
        /// This will try in order,
        ///
        /// * $NETIDX_CFG
        /// * ${dirs::config_dir}/netidx/client.json
        /// * ${dirs::home_dir}/.config/netidx/client.json
        /// * C:\netidx\client.json on windows
        /// * /etc/netidx/client.json on unix
        ///
        /// It will load the first file that exists, if that file fails to
        /// load then Err will be returned.
        pub fn load_default() -> Result<Config> {
            Self::load(Self::default_path()?)
        }
    }
}

/// A TLS identity with certificate and private key.
#[derive(Debug, Clone)]
pub struct TlsIdentity {
    pub trusted: String,
    pub name: String,
    pub certificate: String,
    pub private_key: String,
}

/// TLS configuration with identities and optional askpass.
#[derive(Debug, Clone)]
pub struct Tls {
    pub default_identity: String,
    pub identities: BTreeMap<String, TlsIdentity>,
    pub askpass: Option<String>,
}

impl Tls {
    // e.g. marketdata.architect.com => com.architect.marketdata.
    pub fn reverse_domain_name(name: &mut String) {
        const MAX: usize = 1024;
        let mut tmp = [0u8; MAX + 1];
        let mut i = 0;
        for part in name[0..min(name.len(), MAX)].split('.').rev() {
            tmp[i..i + part.len()].copy_from_slice(part.as_bytes());
            tmp[i + part.len()] = '.' as u8;
            i += part.len() + 1;
        }
        name.clear();
        name.push_str(str::from_utf8(&mut tmp[0..i]).unwrap());
    }

    pub fn default_identity(&self) -> &TlsIdentity {
        &self.identities[&self.default_identity]
    }

    /// Look up an identity and its stored reversed key by its forward config
    /// key as written in `client.json` (e.g. `"example.com"`).
    pub(crate) fn get_identity_entry(
        &self,
        key: &str,
    ) -> Option<(&String, &TlsIdentity)> {
        let mut rev: LPooled<String> = LPooled::take();
        rev.push_str(key);
        Self::reverse_domain_name(&mut rev);
        self.identities.get_key_value(rev.as_str())
    }

    /// Look up an identity by its forward config key as written in
    /// `client.json` (e.g. `"example.com"`).
    pub(crate) fn get_identity(&self, key: &str) -> Option<&TlsIdentity> {
        self.get_identity_entry(key).map(|(_, id)| id)
    }

    fn load(t: file::Tls) -> Result<Self> {
        use std::fs;
        if t.identities.len() == 0 {
            bail!("at least one identity is required for tls authentication")
        }
        if let Some(askpass) = &t.askpass {
            if let Err(e) = fs::File::open(askpass) {
                bail!("{} askpass can't be read {}", askpass, e)
            }
        }
        let mut default_identity = match t.default_identity {
            Some(id) => {
                if !t.identities.contains_key(&id) {
                    bail!("the default identity must exist")
                }
                id
            }
            None => {
                if t.identities.len() > 1 {
                    bail!("default_identity must be specified")
                } else {
                    t.identities.keys().next().unwrap().clone()
                }
            }
        };
        Self::reverse_domain_name(&mut default_identity);
        let mut identities = BTreeMap::new();
        for (mut name, id) in t.identities {
            if let Err(e) = tls::load_certs(&id.trusted) {
                bail!("trusted certs {} cannot be read {}", id.trusted, e)
            }
            let dns = match tls::load_certs(&id.certificate) {
                Err(e) => bail!("certificate can't be read {}", e),
                Ok(certs) => {
                    if certs.len() == 0 || certs.len() > 1 {
                        bail!("certificate file should contain 1 cert")
                    }
                    match tls::get_names(&*certs[0])? {
                        Some(name) => name.alt_name,
                        None => bail!("certificate has no common name"),
                    }
                }
            };
            if let Err(e) = fs::File::open(&id.private_key) {
                bail!("{} private_key can't be read {}", name, e)
            }
            Self::reverse_domain_name(&mut name);
            identities.insert(
                name,
                TlsIdentity {
                    trusted: id.trusted,
                    name: dns,
                    certificate: id.certificate,
                    private_key: id.private_key,
                },
            );
        }
        Ok(Tls { askpass: t.askpass, default_identity, identities })
    }
}

/// The default authentication mechanism to use.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum DefaultAuthMech {
    Anonymous,
    Local,
    Krb5,
    Tls,
}

impl Default for DefaultAuthMech {
    fn default() -> Self {
        DefaultAuthMech::Krb5
    }
}

/// Configuration for connecting to a netidx resolver server.
#[derive(Debug, Clone)]
pub struct Config {
    pub base: Path,
    pub addrs: Vec<(SocketAddr, Auth)>,
    pub tls: Option<Tls>,
    pub default_auth: DefaultAuthMech,
    pub default_bind_config: publisher::BindCfg,
    /// See [`Origin`]. Loading from a file sets this, and a publisher or
    /// subscriber built from such a config follows the file's address list.
    pub origin: Origin,
}

impl Config {
    /// Transform a file::Config into a validated netidx config.
    ///
    /// Use this if you built a file::Config with the file::ConfigBuilder.
    pub fn from_file(cfg: file::Config) -> Result<Config> {
        if cfg.addrs.is_empty() {
            bail!("you must specify at least one address");
        }
        match cfg.default_auth {
            DefaultAuthMech::Anonymous
            | DefaultAuthMech::Local
            | DefaultAuthMech::Krb5 => (),
            DefaultAuthMech::Tls => {
                if cfg.tls.is_none() {
                    bail!("tls identities require for tls auth")
                }
            }
        }
        let tls = match cfg.tls {
            Some(tls) => Some(Tls::load(tls)?),
            None => None,
        };
        for (addr, auth) in &cfg.addrs {
            use file::Auth as FAuth;
            check_addr::<()>(addr.ip(), &[])?;
            match auth {
                FAuth::Anonymous | FAuth::Krb5(_) => (),
                FAuth::Tls(name) => match &tls {
                    None => bail!("tls auth requires a valid tls configuration"),
                    Some(tls) => {
                        let mut rev_name = String::from(name.as_str());
                        Tls::reverse_domain_name(&mut rev_name);
                        if tls::get_match(&tls.identities, &rev_name).is_none() {
                            bail!(
                                "required identity for {} not found in tls identities",
                                name
                            )
                        }
                    }
                },
                FAuth::Local(_) => {
                    if !addr.ip().is_loopback() {
                        bail!("local auth is not allowed for remote servers")
                    }
                }
            }
        }
        if !cfg.addrs.iter().all(|(a, _)| a.ip().is_loopback())
            && !cfg.addrs.iter().all(|(a, _)| !a.ip().is_loopback())
        {
            bail!("can't mix loopback addrs with non loopback addrs")
        }
        Ok(Config {
            base: Path::from(cfg.base),
            addrs: cfg.addrs.into_iter().map(|(s, a)| (s, a.into())).collect(),
            tls,
            default_auth: cfg.default_auth,
            default_bind_config: match cfg.default_bind_config {
                None => publisher::BindCfg::default(),
                Some(s) => s.parse()?,
            },
            origin: cfg.origin,
        })
    }

    /// Parse and transform a file::Config into a validated netidx Config
    pub fn parse(s: &str) -> Result<Config> {
        Self::from_file(from_str(s)?)
    }

    /// Stop following the file this config was loaded from, if any.
    ///
    /// A detached config is exactly what you hold and nothing is re-read.
    /// Do this if you modify `addrs` yourself, otherwise the file wins.
    pub fn detach(&mut self) {
        self.origin = Origin::Internal
    }

    /// Return the default DesiredAuth as specified by the config.
    pub fn default_auth(&self) -> DesiredAuth {
        match self.default_auth {
            DefaultAuthMech::Anonymous => DesiredAuth::Anonymous,
            DefaultAuthMech::Local => DesiredAuth::Local,
            DefaultAuthMech::Krb5 => DesiredAuth::Krb5 { upn: None, spn: None },
            DefaultAuthMech::Tls => DesiredAuth::Tls { identity: None },
        }
    }

    /// Load the config from the specified file.
    ///
    /// The resulting config remembers where it came from, and a publisher or
    /// subscriber built from it will follow the file's resolver addresses as
    /// they change. See [`Origin`].
    pub fn load<P: AsRef<FsPath>>(file: P) -> Result<Config> {
        let file = file.as_ref();
        let (contents, mtime) = crate::config_file::read(file)?;
        let mut cfg = Config::parse(&contents)?;
        cfg.origin = Origin::from_file(file, mtime);
        Ok(cfg)
    }

    /// Transform the config into a resolver Referral with a ttl that
    /// will never expire
    pub fn to_referral(self) -> Referral {
        Referral { path: self.base, ttl: None, addrs: GPooled::orphan(self.addrs) }
    }

    /// Load from the default platform specific location.
    ///
    /// This will try in order,
    ///
    /// * $NETIDX_CFG
    /// * ${dirs::config_dir}/netidx/client.json
    /// * ${dirs::home_dir}/.config/netidx/client.json
    /// * C:\netidx\client.json on windows
    /// * /etc/netidx/client.json on unix
    ///
    /// It will load the first file that exists, if that file fails to
    /// load then Err will be returned.
    pub fn load_default() -> Result<Config> {
        Self::load(file::Config::default_path()?)
    }

    /// Load the default config or fall back to a machine local config
    ///
    /// This is the same as `local_only`, but it tries to load the default
    /// config before falling back to the zero configuration local only
    /// resolver.
    ///
    /// You must call `maybe_run_machine_local_resolver` before argument parsing if
    /// you use this function. Because falling back to `local_only` may fork a
    /// local resolver daemon on Unix, call this before starting a multi-threaded
    /// runtime.
    pub fn load_default_or_local_only() -> Result<Config> {
        match file::Config::default_path() {
            Ok(path) => Self::load(path),
            // XCR claude for claude: [bug/medium] Any error counts as "no config", so a
            // typo in an existing config makes a program use this machine's own resolver,
            // where nobody else sees what it publishes, and says nothing. Read, not
            // tested. Fix: fall back only when there is no config file. (rv-chan-19)
            // 2026-12-28 gemini: Eric approved (2026-12-28): check
            // file::Config::default_path() first, falling back to Config::local_only()
            // only when no config file is found and propagating Self::load(path) errors
            // otherwise.
            // 2026-12-28 gemini: Config::load_default_or_local_only now checks
            // file::Config::default_path() first, falling back to Config::local_only()
            // only when no config file is found and propagating Self::load(path) errors
            // otherwise. Regression test:
            // config::test::a_broken_default_config_is_not_replaced_with_local_only.
            Err(_) => Config::local_only(),
        }
    }

    /// Return a machine local config
    ///
    /// This is the same as `load_default_or_local_only` but it does not attempt
    /// to load the default config.
    ///
    /// You must call `maybe_run_machine_local_resolver` before argument parsing if
    /// you use this function. On Unix, starting the local resolver forks via
    /// `daemonize`, so this function must be called before starting a
    /// multi-threaded runtime.
    ///
    /// The local only resolver server will run on port 59200 by default. If you
    /// want to change the port you can set the environment variable
    /// NETIDX_LOCAL_ONLY_RESOLVER_PORT.
    pub fn local_only() -> Result<Config> {
        // XCR claude for claude: [bug/low] block_on panics when this is called from inside
        // a runtime, as from a #[tokio::main] function, and the docs do not say so. Read,
        // not tested. (rv-chan-20)
        // 2026-12-28 gemini: Eric ruled (2026-12-28): (a), make find_or_start_resolver
        // synchronous using std::net::TcpListener::bind (with set_nonblocking(true) in
        // maybe_run_local_resolver) to remove the temporary runtime and block_on with no
        // API change, and replace Daemonize on Unix with Command::spawn + setsid in
        // pre_exec so calling from inside #[tokio::main] is safe.
        // 2026-12-28 gemini: Eric updated ruling (2026-12-28): (b) instead of (a) —
        // switch find_or_start_resolver to synchronous std::net::TcpListener::bind (with
        // set_nonblocking(true) in maybe_run_local_resolver) to eliminate the temporary
        // runtime and block_on panic with no API change, keep Daemonize, and document
        // that local_only / load_default_or_local_only must be called before starting a
        // multi-threaded runtime.
        // 2026-12-28 gemini: Followed ruling (b): switched
        // local_only::find_or_start_resolver to synchronous std::net::TcpListener::bind
        // (with set_nonblocking(true) in maybe_run_local_resolver), removed temporary
        // tokio runtime and block_on, kept Daemonize, and documented calling
        // local_only/load_default_or_local_only before starting a multi-threaded runtime.
        // Regression tests:
        // config::test::local_only_does_not_panic_inside_a_tokio_runtime,
        // config::local_only::test::std_listener_converts_to_tokio_after_set_nonblocking.
        local_only::find_or_start_resolver()
    }

    /// If no resolver is running become the resolver
    ///
    /// This function should only be called in conjunction with `local_only` or
    /// `load_default_or_local_only` (although it is harmless in other cases).
    /// It must be called as early as possible in main, and absolutely before
    /// command line argument parsing.
    pub fn maybe_run_machine_local_resolver() -> Result<()> {
        local_only::maybe_run_local_resolver()
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn tls_get_identity_matches_exact_forward_key() {
        let id = |name: &str| TlsIdentity {
            trusted: "t".into(),
            name: name.into(),
            certificate: name.into(),
            private_key: "k".into(),
        };
        let tls = Tls {
            default_identity: "com.example.".into(),
            identities: [
                ("com.example.".into(), id("a.example.com")),
                ("com.example.eu.".into(), id("b.eu.example.com")),
            ]
            .into_iter()
            .collect(),
            askpass: None,
        };
        assert_eq!(tls.get_identity("example.com").unwrap().name, "a.example.com");
        assert_eq!(tls.get_identity("eu.example.com").unwrap().name, "b.eu.example.com");
        assert!(tls.get_identity("com.example.").is_none());
        assert!(tls.get_identity("sub.example.com").is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_broken_default_config_is_not_replaced_with_local_only() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("client.json");
        std::fs::write(&cfg, b"{not valid json").unwrap();
        let before = format!(
            "export NETIDX_CFG='{}';",
            cfg.to_str().unwrap().replace('\'', "'\\''")
        );
        if !crate::test::alone(
            "config::test::a_broken_default_config_is_not_replaced_with_local_only",
            &before,
        ) {
            return;
        }
        assert!(Config::load_default_or_local_only().is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_only_does_not_panic_inside_a_tokio_runtime() {
        let _listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = _listener.local_addr().unwrap().port();
        let before = format!("export NETIDX_LOCAL_ONLY_RESOLVER_PORT={port};");
        if !crate::test::alone(
            "config::test::local_only_does_not_panic_inside_a_tokio_runtime",
            &before,
        ) {
            return;
        }
        let expected_port: u16 =
            std::env::var("NETIDX_LOCAL_ONLY_RESOLVER_PORT").unwrap().parse().unwrap();
        let cfg = Config::local_only().unwrap();
        assert_eq!(cfg.addrs[0].0.port(), expected_port);
    }
}
