use crate::glob::GlobSet;
use arcstr::ArcStr;
use bytes::{Buf, BufMut, Bytes};
use netidx_core::{
    pack::{
        Pack, PackError, Z64, len_wrapped_decode, len_wrapped_encode, len_wrapped_len,
    },
    path::Path,
    utils::make_sha3_token,
};
use netidx_derive::Pack;
use poolshark::global::GPooled;
use smallvec::SmallVec;
use std::{
    cmp::{Eq, PartialEq},
    error, fmt,
    hash::{Hash, Hasher},
    net::{IpAddr, SocketAddr},
    result,
};

type Error = PackError;
pub type Result<T> = result::Result<T, Error>;

#[derive(Clone, Debug, Copy, PartialEq, Eq, Pack)]
pub enum HashMethod {
    Sha3_512,
}

#[derive(Clone, Debug, Copy, PartialEq, Pack)]
pub struct AuthChallenge {
    pub hash_method: HashMethod,
    pub challenge: u128,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum AuthRead {
    Anonymous,
    Krb5,
    Local,
    Tls,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum AuthWrite {
    Anonymous,
    Reuse,
    Krb5 { spn: ArcStr },
    Local,
    Tls { name: ArcStr },
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct ClientHelloWrite {
    pub write_addr: SocketAddr,
    pub auth: AuthWrite,
    #[pack(default)]
    pub priority: PublisherPriority,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum ClientHello {
    /// Instruct the resolver server that this connection will not
    /// publish paths.
    ReadOnly(AuthRead),
    /// Instruct the resolver server that this connection will
    /// only publish paths. All published paths will use the
    /// specified address `write_addr`, and the publisher must
    /// send a heartbeat at least every `ttl` seconds or the
    /// resolver server will purge all paths published by
    /// `write_addr`.
    WriteOnly(ClientHelloWrite),
}

/// Why the resolver will not accept this publisher.
///
/// Tags are positional: the order of these variants is the wire format. Add
/// new reasons to the end.
#[derive(Clone, Debug, Copy, PartialEq, Eq, Pack)]
#[repr(u8)]
pub enum WriteRefusal {
    /// A reason this version has no name for. Never sent.
    #[pack(other)]
    Unknown,
    LinkLocalAddr,
    BroadcastAddr,
    PrivateAddr,
    UnspecifiedAddr,
    MulticastAddr,
    LoopbackAddr,
    /// The resolver authenticated the publisher and could not then decide what
    /// it may do. Retrying will not help.
    Unauthorized,
}

impl fmt::Display for WriteRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Unknown => "the resolver refused this publisher, see its log",
            Self::LinkLocalAddr => "addr is a link local address",
            Self::BroadcastAddr => "addr is a broadcast address",
            Self::PrivateAddr => "addr is a private address, and the resolver is not",
            Self::UnspecifiedAddr => "addr is an unspecified address",
            Self::MulticastAddr => "addr is a multicast address",
            Self::LoopbackAddr => "addr is a loopback address and the resolver is not",
            Self::Unauthorized => "the resolver could not authorize this publisher",
        };
        write!(f, "{s}")
    }
}

impl error::Error for WriteRefusal {}

/// Check that `ip` is an address subscribers told to come back to it could
/// reach from where `resolvers` are.
pub fn check_addr<A>(
    ip: IpAddr,
    resolvers: &[(SocketAddr, A)],
) -> result::Result<(), WriteRefusal> {
    match ip {
        IpAddr::V4(ip) if ip.is_link_local() => return Err(WriteRefusal::LinkLocalAddr),
        IpAddr::V4(ip) if ip.is_broadcast() => return Err(WriteRefusal::BroadcastAddr),
        IpAddr::V4(ip) if ip.is_private() => {
            let ok = resolvers.iter().all(|(a, _)| match a.ip() {
                IpAddr::V4(ip) if ip.is_private() || ip.is_loopback() => true,
                IpAddr::V6(_) => true,
                _ => false,
            });
            if !ok {
                return Err(WriteRefusal::PrivateAddr);
            }
        }
        _ => (),
    }
    if ip.is_unspecified() {
        return Err(WriteRefusal::UnspecifiedAddr);
    }
    if ip.is_multicast() {
        return Err(WriteRefusal::MulticastAddr);
    }
    if ip.is_loopback() && !resolvers.iter().all(|(a, _)| a.ip().is_loopback()) {
        return Err(WriteRefusal::LoopbackAddr);
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct ServerHelloWrite {
    pub ttl: u64,
    pub ttl_expired: bool,
    pub auth: AuthWrite,
    pub resolver_id: SocketAddr,
    /// If set, everything above is moot: the connection is about to close.
    /// Must stay trailing and defaulted.
    #[pack(default)]
    pub refused: Option<WriteRefusal>,
    /// The prefix this resolver owns (`"/"` for a root, `parent.path` for a child).
    /// Must stay trailing and defaulted.
    #[pack(default)]
    pub mount: Option<Path>,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct Secret(pub u128);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadyForOwnershipCheck;

impl Pack for ReadyForOwnershipCheck {
    fn encoded_len(&self) -> usize {
        len_wrapped_len(1)
    }

    fn encode(&self, buf: &mut impl BufMut) -> Result<()> {
        len_wrapped_encode(buf, self, |buf| Ok(buf.put_u8(0)))
    }

    fn decode(buf: &mut impl Buf) -> Result<Self> {
        len_wrapped_decode(buf, |buf| match <u8 as Pack>::decode(buf)? {
            0 => Ok(ReadyForOwnershipCheck),
            _ => Err(PackError::UnknownTag),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum ToRead {
    /// Resolve path to addresses/ports
    Resolve(Path),
    /// List the paths published under the specified root path
    List(Path),
    /// Describe the table rooted at the specified path
    Table(Path),
    /// List paths matching the specified glob set.
    ListMatching(GlobSet),
    /// Get the change nr for the specified path
    GetChangeNr(Path),
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum Auth {
    Anonymous,
    Local { path: ArcStr },
    Krb5 { spn: ArcStr },
    Tls { name: ArcStr },
}

atomic_id!(PublisherId);

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum TargetAuth {
    Anonymous,
    Local,
    Krb5 { spn: ArcStr },
    Tls { name: ArcStr },
}

impl TargetAuth {
    pub fn is_anonymous(&self) -> bool {
        match self {
            Self::Anonymous => true,
            Self::Krb5 { .. } | Self::Local | Self::Tls { .. } => false,
        }
    }
}

impl TryFrom<AuthWrite> for TargetAuth {
    type Error = anyhow::Error;

    fn try_from(v: AuthWrite) -> result::Result<Self, Self::Error> {
        match v {
            AuthWrite::Anonymous => Ok(Self::Anonymous),
            AuthWrite::Local => Ok(Self::Local),
            AuthWrite::Krb5 { spn } => Ok(Self::Krb5 { spn }),
            AuthWrite::Reuse => bail!("no session to reuse"),
            AuthWrite::Tls { name } => Ok(Self::Tls { name }),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Pack)]
pub struct UserInfo {
    pub name: ArcStr,
    pub primary_group: ArcStr,
    pub groups: SmallVec<[ArcStr; 16]>,
    pub resolver: SocketAddr,
    pub token: Bytes,
}

/// For how many seconds a publisher takes a token from the resolver
pub const TOKEN_MAX_AGE: u64 = 300;

impl UserInfo {
    /// Vouch for these names, as they are at `now`, to the publisher that `secret` is
    /// shared with.
    pub fn sign(&mut self, secret: u128, now: u64) {
        let now = now.to_be_bytes();
        self.token = [&now[..], &self.hash_names(secret, &now)].concat().into();
    }

    /// Whether these names were [signed](Self::sign) with `secret` close enough to `now`.
    pub fn is_signed(&self, secret: u128, now: u64) -> bool {
        self.token.split_first_chunk().is_some_and(|(time, hash)| {
            now.abs_diff(u64::from_be_bytes(*time)) <= TOKEN_MAX_AGE
                && *hash == self.hash_names(secret, time)
        })
    }

    /// No string holds the byte 0xff, so no other names have the same hash, and nor does
    /// a path, whose token has a timestamp in place of the label.
    fn hash_names(&self, secret: u128, time: &[u8; 8]) -> Bytes {
        let secret = secret.to_be_bytes();
        let names = [&self.name, &self.primary_group].into_iter().chain(&self.groups);
        make_sha3_token(
            [&secret[..], b"\xffuser info\xff", time]
                .into_iter()
                .chain(names.flat_map(|n| [n.as_bytes(), b"\xff"])),
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Pack)]
pub enum PublisherPriority {
    High,
    Normal,
    Low,
}

impl Default for PublisherPriority {
    fn default() -> Self {
        PublisherPriority::Normal
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct Publisher {
    pub resolver: SocketAddr,
    pub id: PublisherId,
    pub addr: SocketAddr,
    pub hash_method: HashMethod,
    pub target_auth: TargetAuth,
    #[pack(default)]
    pub user_info: Option<UserInfo>,
    #[pack(default)]
    pub priority: PublisherPriority,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct PublisherRef {
    pub id: PublisherId,
    pub token: Bytes,
}

/// The result of resolving a path
#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct Resolved {
    pub resolver: SocketAddr,
    pub publishers: GPooled<Vec<PublisherRef>>,
    pub timestamp: u64,
    pub flags: u32,
    pub permissions: u32,
}

#[derive(Clone, Debug, Pack)]
pub struct Referral {
    pub path: Path,
    pub ttl: Option<u16>,
    pub addrs: GPooled<Vec<(SocketAddr, Auth)>>,
}

impl Hash for Referral {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for (addr, _) in &*self.addrs {
            Hash::hash(&addr, state)
        }
    }
}

impl PartialEq for Referral {
    fn eq(&self, other: &Referral) -> bool {
        *self.addrs == *other.addrs
    }
}

impl Eq for Referral {}

/// An inferred table
#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct Table {
    pub rows: GPooled<Vec<Path>>,
    pub cols: GPooled<Vec<(Path, Z64)>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct ListMatching {
    pub matched: GPooled<Vec<GPooled<Vec<Path>>>>,
    pub referrals: GPooled<Vec<Referral>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub struct GetChangeNr {
    pub change_number: Z64,
    pub resolver: SocketAddr,
    pub referrals: GPooled<Vec<Referral>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Pack)]
pub enum FromRead {
    Publisher(Publisher),
    Resolved(Resolved),
    List(GPooled<Vec<Path>>),
    Table(Table),
    Referral(Referral),
    Denied,
    Error(ArcStr),
    ListMatching(ListMatching),
    GetChangeNr(GetChangeNr),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Pack)]
pub enum ToWrite {
    /// Publish the path
    Publish(Path),
    /// Add a default publisher to path
    PublishDefault(Path),
    /// Stop publishing the path
    Unpublish(Path),
    /// Clear all values you've published
    Clear,
    /// Tell the resolver that we are still alive
    Heartbeat,
    /// Publish the path and set associated flags
    PublishWithFlags(Path, u32),
    /// Add a default publisher to path and set associated flags
    PublishDefaultWithFlags(Path, u32),
    /// Unpublish a default publisher
    UnpublishDefault(Path),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Pack)]
pub enum FromWrite {
    Published,
    Unpublished,
    Referral(Referral),
    Denied,
    Error(ArcStr),
}
