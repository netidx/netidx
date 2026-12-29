use crate::{
    config::{Config as ClientConfig, DefaultAuthMech, file as cfile},
    resolver_server::config::{Config as ServerConfig, PMap, file as sfile},
};
use arcstr::{ArcStr, literal};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose,
};
use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::OnceLock,
};

pub(crate) struct CertKey {
    pub(crate) cert_pem: String,
    pub(crate) key_pem: String,
}

pub(crate) struct EphemeralCa {
    params: CertificateParams,
    key: KeyPair,
    cert_pem: String,
}

impl EphemeralCa {
    pub(crate) fn new() -> Self {
        let mut params = CertificateParams::new(vec!["example.com".into()]).unwrap();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "example.com");
        dn.push(DnType::CountryName, "US");
        dn.push(DnType::StateOrProvinceName, "State");
        dn.push(DnType::LocalityName, "City");
        dn.push(DnType::OrganizationName, "example");
        params.distinguished_name = dn;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let key = KeyPair::generate().unwrap();
        let cert_pem = params.self_signed(&key).unwrap().pem();
        Self { params, key, cert_pem }
    }

    pub(crate) fn cert_pem(&self) -> &str {
        &self.cert_pem
    }

    pub(crate) fn issue(&self, name: &str) -> CertKey {
        let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, name);
        dn.push(DnType::CountryName, "US");
        dn.push(DnType::StateOrProvinceName, "State");
        dn.push(DnType::LocalityName, "City");
        dn.push(DnType::OrganizationName, "example");
        params.distinguished_name = dn;
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages =
            vec![KeyUsagePurpose::DigitalSignature, KeyUsagePurpose::ContentCommitment];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().unwrap();
        let issuer = Issuer::from_params(&self.params, &self.key);
        let cert_pem = params.signed_by(&key, &issuer).unwrap().pem();
        CertKey { cert_pem, key_pem: key.serialize_pem() }
    }
}

pub(crate) struct TlsFixture {
    _dir: tempfile::TempDir,
    pub(crate) ca_cert: ArcStr,
    pub(crate) resolver_cert: ArcStr,
    pub(crate) resolver_key: ArcStr,
    pub(crate) publisher_cert: ArcStr,
    pub(crate) publisher_key: ArcStr,
    pub(crate) client_cert: ArcStr,
    pub(crate) client_key: ArcStr,
    pub(crate) publisher_key_pem: ArcStr,
}

// CR claude for gemini: [test-gap/low] A static is never dropped, so each test process
// leaves its /tmp/netidx-test-tls-* directory behind. (rv-chan-30)
static SHARED: OnceLock<TlsFixture> = OnceLock::new();

impl TlsFixture {
    pub(crate) fn shared() -> &'static Self {
        SHARED.get_or_init(Self::new)
    }

    fn new() -> Self {
        let dir = tempfile::Builder::new().prefix("netidx-test-tls-").tempdir().unwrap();
        let write = |name: &str, contents: &str| -> ArcStr {
            let path = dir.path().join(name);
            std::fs::write(&path, contents).unwrap();
            ArcStr::from(path.to_str().unwrap())
        };
        let ca = EphemeralCa::new();
        let resolver = ca.issue("resolver.example.com");
        let publisher = ca.issue("publisher.example.com");
        let client = ca.issue("client.example.com");
        let ca_cert = write("ca.pem", ca.cert_pem());
        let resolver_cert = write("resolver.crt", &resolver.cert_pem);
        let resolver_key = write("resolver.key", &resolver.key_pem);
        let publisher_cert = write("publisher.crt", &publisher.cert_pem);
        let publisher_key = write("publisher.key", &publisher.key_pem);
        let client_cert = write("client.crt", &client.cert_pem);
        let client_key = write("client.key", &client.key_pem);
        Self {
            _dir: dir,
            ca_cert,
            resolver_cert,
            resolver_key,
            publisher_cert,
            publisher_key,
            client_cert,
            client_key,
            publisher_key_pem: ArcStr::from(publisher.key_pem),
        }
    }

    pub(crate) fn id_map_command() -> ArcStr {
        #[cfg(unix)]
        {
            literal!("../cfg/tls/id")
        }
        #[cfg(windows)]
        {
            literal!("../cfg/tls/id.exe")
        }
    }

    pub(crate) fn resolver_auth(&self) -> sfile::Auth {
        sfile::Auth::Tls {
            name: literal!("resolver.example.com"),
            trusted: self.ca_cert.clone(),
            certificate: self.resolver_cert.clone(),
            private_key: self.resolver_key.clone(),
        }
    }

    pub(crate) fn server_config(&self) -> ServerConfig {
        let m = sfile::MemberServerBuilder::default()
            .pid_file("")
            .id_map_command(Self::id_map_command())
            .addr("127.0.0.1:0".parse().unwrap())
            .bind_addr("127.0.0.1".parse().unwrap())
            .max_connections(768usize)
            .hello_timeout(10u64)
            .reader_ttl(60u64)
            .writer_ttl(120u64)
            .auth(self.resolver_auth())
            .build()
            .unwrap();
        let perms = PMap(HashMap::from([
            (literal!("/"), HashMap::from([(literal!("user"), literal!("swlpd"))])),
            (literal!("/denied"), HashMap::from([(literal!("user"), literal!("!s"))])),
        ]));
        let cfg = sfile::ConfigBuilder::default()
            .member_servers(vec![m])
            .perms(perms)
            .build()
            .unwrap();
        ServerConfig::from_file(cfg).unwrap()
    }

    fn client_config(&self, cert: &ArcStr, key: &ArcStr) -> ClientConfig {
        let mut identities = BTreeMap::new();
        identities.insert(
            "example.com".to_string(),
            cfile::TlsIdentity {
                trusted: self.ca_cert.to_string(),
                certificate: cert.to_string(),
                private_key: key.to_string(),
            },
        );
        let cfg = cfile::ConfigBuilder::default()
            .addrs(vec![(
                "127.0.0.1:0".parse().unwrap(),
                cfile::Auth::Tls(literal!("resolver.example.com")),
            )])
            .base("/")
            .default_auth(DefaultAuthMech::Tls)
            .tls(cfile::Tls { askpass: None, default_identity: None, identities })
            .build()
            .unwrap();
        ClientConfig::from_file(cfg).unwrap()
    }

    pub(crate) fn publisher_client_config(&self) -> ClientConfig {
        self.client_config(&self.publisher_cert, &self.publisher_key)
    }

    pub(crate) fn subscriber_client_config(&self) -> ClientConfig {
        self.client_config(&self.client_cert, &self.client_key)
    }

    pub(crate) fn publisher_identity_json(&self) -> serde_json::Value {
        serde_json::json!({
            "trusted": &*self.ca_cert,
            "certificate": &*self.publisher_cert,
            "private_key": &*self.publisher_key,
        })
    }

    pub(crate) fn publisher_client_json(
        &self,
        addrs: &[SocketAddr],
    ) -> serde_json::Value {
        let addrs: Vec<_> = addrs
            .iter()
            .map(
                |a| serde_json::json!([a.to_string(), { "Tls": "resolver.example.com" }]),
            )
            .collect();
        serde_json::json!({
            "addrs": addrs,
            "base": "/",
            "default_auth": "Tls",
            "tls": {
                "identities": {
                    "example.com": self.publisher_identity_json(),
                }
            }
        })
    }
}

#[test]
fn ephemeral_fixture_mints_valid_certs() {
    let fix = TlsFixture::shared();
    for (path, want) in [
        (&fix.resolver_cert, "resolver.example.com"),
        (&fix.publisher_cert, "publisher.example.com"),
        (&fix.client_cert, "client.example.com"),
    ] {
        let certs = crate::tls::load_certs(path).unwrap();
        assert_eq!(certs.len(), 1);
        let names = crate::tls::get_names(&certs[0]).unwrap().unwrap();
        assert_eq!(names.cn, want);
        assert_eq!(names.alt_name, want);
    }
    assert!(fix.publisher_key_pem.contains("PRIVATE KEY"));
    assert!(fix.publisher_client_config().tls.is_some());
    assert!(fix.subscriber_client_config().tls.is_some());
    let _ = fix.server_config();
}
