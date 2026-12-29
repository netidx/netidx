//! Publish values to subscribers.
mod server;
pub use crate::protocol::{
    publisher::Id,
    value::{FromValue, Typ, Value},
};
pub use crate::resolver_client::DesiredAuth;
use crate::{
    config::Config,
    path::Path,
    protocol::{
        publisher,
        resolver::{UserInfo, WriteRefusal, check_addr},
    },
    resolver_client::{ResolverWrite, WriteEvent},
    resolver_server::auth::Permissions,
    tls,
    utils::{ChanId, ChanWrap},
};
use ahash::{AHashMap, AHashSet};
use anyhow::{Error, Result, anyhow};
use compact_str::format_compact;
use enumflags2::{BitFlags, bitflags};
use futures::{
    channel::{
        mpsc::{self, Receiver, Sender, UnboundedReceiver, UnboundedSender, unbounded},
        oneshot,
    },
    future::Shared,
    prelude::*,
    stream::FusedStream,
    task::noop_waker_ref,
};
use if_addrs::get_if_addrs;
use log::{info, warn};
use netidx_netproto::resolver::PublisherPriority;
use nohash::{IntMap, IntSet};
use parking_lot::Mutex;
use poolshark::{
    global::{GPooled, Pool},
    local::LPooled,
};
use rand::{self, RngExt};
use std::{
    boxed::Box,
    collections::{BTreeMap, BTreeSet, hash_map::Entry},
    convert::{From, Into, TryInto},
    default::Default,
    fmt, iter, mem,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
    pin::Pin,
    result,
    str::FromStr,
    sync::{Arc, LazyLock, Weak},
    task::Context,
    time::Duration,
};
use tokio::{net::TcpListener, task};

/// Control how the publisher picks a bind address.
///
/// The address we give to the resolver server must be uniquely
/// routable back to us, otherwise clients will not be able to
/// subscribe. In the furtherance of this goal there are a number of
/// address rules to follow,
///
/// - no unspecified (0.0.0.0)
/// - no broadcast (255.255.255.255)
/// - no multicast addresses (224.0.0.0/8)
/// - no link local addresses (169.254.0.0/16)
/// - loopback (127.0.0.1, or ::1) is only allowed if the default resolver is local
/// - private addresses (192.168.0.0/16, 10.0.0.0/8, 172.16.0.0/12)
/// are only allowed if the default resolver is also using a private
/// address
///
/// As well as the above rules we will enumerate all the network
/// interface addresses present at startup time and check that the
/// specified bind address (or specification in case of Addr) matches
/// exactly 1 of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindCfg {
    /// Bind to 127.0.0.1
    Local,
    /// Bind to the interface who's address matches `addr` when masked
    /// with `netmask`, e.g.
    ///
    /// `192.168.0.0/16`
    ///
    /// will match interfaces with addresses 192.168.1.1, 192.168.10.234, ... etc,
    ///
    /// `192.168.0.0/24`
    ///
    /// will match interfaces with addresses 192.168.0.[1-254]
    ///
    /// # Examples
    /// ```
    /// use netidx::publisher::BindCfg;
    /// "ffff:1c00:2700:3c00::/64".parse::<BindCfg>().unwrap();
    /// "127.0.0.1/32".parse::<BindCfg>().unwrap();
    /// "192.168.2.0/24".parse::<BindCfg>().unwrap();
    /// ```
    Match { addr: IpAddr, netmask: IpAddr },

    /// If you have a public ip that will always route traffic to the machine
    /// the publisher is running on, but isn't actually visible on that machine.
    /// The publisher will put the public ip in the resolver server, but will bind
    /// to the matching private ip.
    ///
    /// `54.32.224.1@172.23.112.0/24`
    ///
    /// will bind the listener to any address in the 172.23.112.* subnet, but will
    /// tell the resolver server that it's address is 54.32.224.1.
    ///
    /// # Examples
    /// ```
    /// use netidx::publisher::BindCfg;
    /// "54.32.224.1@172.23.112.0/24".parse::<BindCfg>().unwrap();
    /// "54.32.224.1@0.0.0.0/32".parse::<BindCfg>().unwrap();
    /// ```
    Elastic { public: IpAddr, private: IpAddr, netmask: IpAddr },

    /// If you have a public ip and port that are set up to forward to
    /// a private ip and port (e.g. you have a NAT of some kind). Then
    /// you can use this directive to ensure the publisher puts the public
    /// ip and port in the resolver, but binds to the private ip and port.
    ///
    /// # Examples
    /// ```
    /// use netidx::publisher::BindCfg;
    /// "54.32.224.1:1234@172.31.224.4:5001".parse::<BindCfg>().unwrap();
    /// ```
    ElasticExact { public: SocketAddr, private: SocketAddr },

    /// Bind to the specifed `SocketAddr`, error if it is in use. If
    /// you want to OS to pick a port for you, use Exact with port
    /// 0. The ip address you specify must obey all the rules, and
    /// must be the ip address of one of the network interfaces
    /// present on the machine at the time of publisher creation.
    ///
    /// # Examples
    /// ```
    /// use netidx::publisher::BindCfg;
    /// "[ffff:1c00:2700:3c00::]:1234".parse::<BindCfg>().unwrap();
    /// "192.168.0.1:1234".parse::<BindCfg>().unwrap();
    /// ```
    Exact(SocketAddr),
}

impl Default for BindCfg {
    fn default() -> Self {
        BindCfg::Local
    }
}

impl FromStr for BindCfg {
    type Err = Error;
    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match Self::parse_str(s) {
            Ok(t) => Ok(t),
            Err(e) => bail!("failed to parse '{}', {}", s, e),
        }
    }
}

impl BindCfg {
    fn parse_str(s: &str) -> Result<Self> {
        fn addr_and_netmask(s: &str) -> Result<(IpAddr, IpAddr)> {
            let mut parts = s.splitn(2, '/');
            let addr: IpAddr =
                parts.next().ok_or_else(|| anyhow!("expected ip"))?.parse()?;
            let bits: u32 =
                parts.next().ok_or_else(|| anyhow!("expected netmask"))?.parse()?;
            if parts.next().is_some() {
                bail!("parse error, trailing garbage after netmask")
            }
            let netmask = match addr {
                IpAddr::V4(_) => {
                    if bits > 32 {
                        bail!("invalid netmask");
                    }
                    IpAddr::V4(Ipv4Addr::from(u32::MAX.wrapping_shl(32 - bits)))
                }
                IpAddr::V6(_) => {
                    if bits > 128 {
                        bail!("invalid netmask");
                    }
                    IpAddr::V6(Ipv6Addr::from(u128::MAX.wrapping_shl(128 - bits)))
                }
            };
            Ok((addr, netmask))
        }
        fn parse_elastic(s: &str) -> Result<BindCfg> {
            let mut parts = s.splitn(2, '@');
            let public = parts.next().ok_or_else(|| anyhow!("expected a public ip"))?;
            match public.parse::<SocketAddr>() {
                Ok(public) => {
                    let private = parts
                        .next()
                        .ok_or_else(|| anyhow!("expected private ip:port"))?
                        .parse::<SocketAddr>()?;
                    Ok(BindCfg::ElasticExact { public, private })
                }
                Err(_) => {
                    let public = public.parse::<IpAddr>()?;
                    let (private, netmask) = addr_and_netmask(
                        parts
                            .next()
                            .ok_or_else(|| anyhow!("expected private addr/netmask"))?,
                    )?;
                    Ok(BindCfg::Elastic { public, private, netmask })
                }
            }
        }
        if s.trim() == "local" {
            Ok(BindCfg::Local)
        } else {
            match s.find("/") {
                None => match s.find("@") {
                    None => Ok(BindCfg::Exact(s.parse()?)),
                    Some(_) => parse_elastic(s),
                },
                Some(_) => match s.find("@") {
                    None => {
                        let (addr, netmask) = addr_and_netmask(s)?;
                        Ok(BindCfg::Match { addr, netmask })
                    }
                    Some(_) => parse_elastic(s),
                },
            }
        }
    }

    fn select_local_ip(&self, addr: &IpAddr, netmask: &IpAddr) -> Result<IpAddr> {
        // this may or may not be allowed, that will be checked later
        match addr {
            IpAddr::V4(a) => {
                if a.is_unspecified() {
                    return Ok(*addr);
                }
            }
            IpAddr::V6(a) => {
                if a.is_unspecified() {
                    return Ok(*addr);
                }
            }
        }
        let selected = get_if_addrs()?
            .iter()
            .filter_map(|i| match (i.ip(), addr, netmask) {
                (IpAddr::V4(ip), IpAddr::V4(addr), IpAddr::V4(nm)) => {
                    let masked = Ipv4Addr::from(
                        u32::from_be_bytes(ip.octets()) & u32::from_be_bytes(nm.octets()),
                    );
                    if &masked == addr { Some(IpAddr::V4(ip)) } else { None }
                }
                (IpAddr::V6(ip), IpAddr::V6(addr), IpAddr::V6(nm)) => {
                    let masked = Ipv6Addr::from(
                        u128::from_be_bytes(ip.octets())
                            & u128::from_be_bytes(nm.octets()),
                    );
                    if &masked == addr { Some(IpAddr::V6(ip)) } else { None }
                }
                (_, _, _) => None,
            })
            .collect::<Vec<_>>();
        if selected.len() == 1 {
            Ok(selected[0])
        } else if selected.len() == 0 {
            bail!("no interface matches {:?}", self);
        } else {
            bail!("ambigous specification {:?} matches {:?}", self, selected);
        }
    }

    fn select(&self) -> Result<(IpAddr, IpAddr)> {
        match self {
            BindCfg::Local => {
                Ok((IpAddr::V4(Ipv4Addr::LOCALHOST), IpAddr::V4(Ipv4Addr::LOCALHOST)))
            }
            BindCfg::Exact(addr) => {
                if get_if_addrs()?.iter().any(|i| i.ip() == addr.ip()) {
                    Ok((addr.ip(), addr.ip()))
                } else {
                    bail!("no interface matches the bind address {:?}", addr);
                }
            }
            BindCfg::Elastic { public, private, netmask } => {
                let private = self.select_local_ip(private, netmask)?;
                Ok((*public, private))
            }
            BindCfg::ElasticExact { public, private } => Ok((public.ip(), private.ip())),
            BindCfg::Match { addr, netmask } => {
                let private = self.select_local_ip(addr, netmask)?;
                Ok((private, private))
            }
        }
    }
}

atomic_id!(ClId);

static BATCHES: LazyLock<Pool<Vec<WriteRequest>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
static TOPUB: LazyLock<Pool<AHashMap<Path, Option<u32>>>> =
    LazyLock::new(|| Pool::new(10, 10_000));
static TOUPUB: LazyLock<Pool<AHashSet<Path>>> = LazyLock::new(|| Pool::new(5, 10_000));
static TOUSUB: LazyLock<Pool<IntMap<Id, Subscribed>>> =
    LazyLock::new(|| Pool::new(5, 10_000));
static RAWBATCH: LazyLock<Pool<Vec<BatchMsg>>> = LazyLock::new(|| Pool::new(100, 10_000));
static UPDATES: LazyLock<Pool<Vec<publisher::From>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
static RAWUNSUBS: LazyLock<Pool<Vec<(ClId, Id)>>> =
    LazyLock::new(|| Pool::new(100, 10_000));
static UNSUBS: LazyLock<Pool<Vec<Id>>> = LazyLock::new(|| Pool::new(100, 10_000));
static BATCH: LazyLock<Pool<IntMap<ClId, Update>>> =
    LazyLock::new(|| Pool::new(100, 1000));
static PUB_ERRORS: LazyLock<Pool<Vec<(Path, PublishErrors)>>> =
    LazyLock::new(|| Pool::new(64, 10_000));

/// Why the resolver would not publish a path.
///
/// A classification, not a diagnosis. Which resolver refused and exactly what
/// it said is in the log; this tells you what kind of thing went wrong, and
/// `NotPublished` tells you whether the path is in netidx at all.
#[bitflags]
#[repr(u64)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishError {
    /// No resolver accepted this path, or the publisher can no longer assert
    /// it — it is not in netidx, or will cease to be when its ttl expires.
    ///
    /// A batch succeeds if any one member of a cluster accepts it, so reasons
    /// without this bit mean published but degraded.
    NotPublished,
    /// The resolver refused the path.
    Denied,
    /// The path is not absolute.
    InvalidPath,
    /// The resolver answered with an error, or with something that did not
    /// answer the request.
    ResolverError,
    /// The resolver could not be reached.
    ResolverUnreachable,
    /// The kerberos exchange with the resolver failed. The gssapi error is in
    /// the log.
    KrbError,
    /// The tls session with the resolver failed. The rustls error is in the
    /// log.
    TlsError,
    /// The resolver authenticated the publisher and then could not decide
    /// what it is allowed to do. The name it presented did not map to a user,
    /// or the map that would have said so did not answer — the resolver's log
    /// says which. Nothing the publisher can do about either, but it is not
    /// the network, and retrying will not help.
    Unauthorized,
    /// The resolver refused the publisher for a reason this version has no
    /// name for. Retrying will not help.
    Refused,
    // the resolver refused the publisher's address at hello time
    LinkLocalAddr,
    BroadcastAddr,
    PrivateAddr,
    UnspecifiedAddr,
    MulticastAddr,
    LoopbackAddr,
}

// `From` in this module is the publisher's wire message
impl std::convert::From<WriteRefusal> for PublishError {
    fn from(r: WriteRefusal) -> Self {
        match r {
            WriteRefusal::LinkLocalAddr => Self::LinkLocalAddr,
            WriteRefusal::BroadcastAddr => Self::BroadcastAddr,
            WriteRefusal::PrivateAddr => Self::PrivateAddr,
            WriteRefusal::UnspecifiedAddr => Self::UnspecifiedAddr,
            WriteRefusal::MulticastAddr => Self::MulticastAddr,
            WriteRefusal::LoopbackAddr => Self::LoopbackAddr,
            WriteRefusal::Unauthorized => Self::Unauthorized,
            WriteRefusal::Unknown => Self::Refused,
        }
    }
}

impl fmt::Display for PublishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl std::error::Error for PublishError {}

impl PublishError {
    fn name(&self) -> &'static str {
        match self {
            Self::NotPublished => "not published",
            Self::Denied => "permission denied",
            Self::InvalidPath => "invalid path",
            Self::ResolverError => "resolver error",
            Self::ResolverUnreachable => "resolver unreachable",
            Self::KrbError => "kerberos error",
            Self::TlsError => "tls error",
            Self::Unauthorized => "the resolver could not authorize this publisher",
            Self::Refused => "the resolver refused this publisher, see its log",
            Self::LinkLocalAddr => "the publisher address is link local",
            Self::BroadcastAddr => "the publisher address is a broadcast address",
            Self::PrivateAddr => {
                "the publisher address is private and the resolver is not"
            }
            Self::UnspecifiedAddr => "the publisher address is unspecified",
            Self::MulticastAddr => "the publisher address is multicast",
            Self::LoopbackAddr => {
                "the publisher address is loopback and the resolver is not"
            }
        }
    }

    /// An `anyhow::Error` carrying this classification, which
    /// `handle_failed_connect` can recover, and `d` as its message.
    pub(crate) fn err(self, d: impl fmt::Display) -> Error {
        Error::from(self).context(format_compact!("{d}"))
    }
}

/// The set of reasons a path is not published, or is published but degraded.
///
/// Empty means published with no errors. `NotPublished` is the outcome, and
/// the rest are why: a three member cluster where one denies and two are
/// unreachable publishes nothing and reads `not published, permission denied,
/// resolver unreachable`, which is exactly what happened.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PublishErrors(pub BitFlags<PublishError>);

impl PublishErrors {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn contains(&self, e: PublishError) -> bool {
        self.0.contains(e)
    }

    pub fn iter(&self) -> impl Iterator<Item = PublishError> {
        self.0.iter()
    }

    pub fn insert(&mut self, e: impl Into<BitFlags<PublishError>>) {
        self.0 |= e.into();
    }
}

// `From` in this module is the publisher's wire message
impl std::convert::From<PublishError> for PublishErrors {
    fn from(e: PublishError) -> Self {
        Self(e.into())
    }
}

impl fmt::Display for PublishErrors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return write!(f, "no errors");
        }
        for (i, e) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?
            }
            write!(f, "{}", e.name())?
        }
        Ok(())
    }
}

impl std::error::Error for PublishErrors {}

// estokes 2021: This is reasonable because there will never be
// that many publishers in a process. Since a publisher wraps
// actual expensive OS resources, users will hit other constraints
// (e.g. file descriptor exhaustion) long before N^2 drop becomes
// a problem.
//
// Moreover publisher is architected such that there should not be
// very many applications that require more than one publisher in
// a process.
//
// The payback on the other hand is saving a word in EVERY
// published value, and that adds up quite fast to a lot of saved
// memory.
static PUBLISHERS: LazyLock<Mutex<Vec<PublisherWeak>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

bitflags! {
    /// Flags to control how a value is published
    #[derive(Debug, Clone, Copy, Hash, PartialEq, Eq, PartialOrd, Ord)]
    pub struct PublishFlags: u32 {
        /// if set, then subscribers will be forced to use an existing
        /// connection, if it exists, when subscribing to this value.
        ///
        /// Because the creation of connections is atomic, this flag
        /// guarantees that all subscriptions that can will use the
        /// same connection.
        ///
        /// The net effect is that a group of published values that,
        ///
        /// 1. all have this flag set
        /// 2. are published by multiple publishers
        ///
        /// will behave differently from the default, in that a
        /// subscriber that subscribes to all of them will connect to
        /// exactly one of the publishers.
        ///
        /// This can be important for control interfaces, and is used
        /// by the RPC protocol to ensure that all function parameters
        /// are written to the same publisher, even if a procedure is
        /// published by multiple publishers.
        const USE_EXISTING = 0x01;

        /// if set, then the publisher will destroy it's internal Val
        /// when the subscriber count transitions from 1 to 0. A
        /// message will be sent to the events channel signaling the
        /// destruction. updates to internally destroyed values will
        /// be silenty ignored. If the path is advertised the
        /// advertisement will not be removed.
        ///
        /// This flag is intended to make it possible to advertise a
        /// large sparse namespace where the actual values are
        /// retreivable from e.g. a database and would not all fit in
        /// memory at the same time.
        const DESTROY_ON_IDLE = 0x02;

        /// If set, then subscribers will never reuse an existing
        /// connection to the publisher when subscribing to this
        /// value.

        /// This flag should not be set lightly, as connections are
        /// not an infinite resource. However, for example, channels
        /// use this flag to ensure that multiple channels connected
        /// to the same publisher are isolated from each other with
        /// respect to blocking behavior. That is, if more than one
        /// channel is connected to the same publisher, and one of
        /// them backs up, but others do not, then if they were
        /// subscribed with the ISOLATED flag set they will operate
        /// independently, whereas if the ISOLATED flag was not set
        /// then they would all block if one of them blocks.
        ///
        /// This flag is mutually exclusive with USE_EXISTING, and if
        /// both are set then USE_EXISTING will override.
        const ISOLATED = 0x04;

        /// If the subscriber has a choice between publishers, it will
        /// choose the one "closest" to it first before trying any others.
        /// In this context "closest" means, in order of closeness
        ///
        /// - on the same host
        /// - in the same subnet
        /// - any
        ///
        /// Meaning a subsciber with this flag set will first try the
        /// publisher on the local machine, and if that fails, then it
        /// will try the publisher in the same subnet with it, and only
        /// if that fails will it try all the other publishers.
        const PREFER_LOCAL = 0x08;

        /// This is the same as PREFER_LOCAL except when mixed with
        /// USE_EXISTING. In that case it will override USE_EXISTING.
        /// If your publisher semantics rely on all clients talking
        /// to the same publisher then do not use this flag. e.g. do
        /// not use this flag for rpcs.
        const FORCE_LOCAL = 0x10;
    }
}

/// Send a result value back to a write client.
#[derive(Clone, Debug)]
pub struct SendResult(Arc<Mutex<Option<oneshot::Sender<Value>>>>);

impl SendResult {
    fn new() -> (Self, oneshot::Receiver<Value>) {
        let (tx, rx) = oneshot::channel();
        (SendResult(Arc::new(Mutex::new(Some(tx)))), rx)
    }

    pub fn send(self, v: Value) {
        if let Some(s) = self.0.lock().take() {
            let _ = s.send(v);
        }
    }
}

/// A write request from a subscriber to a published value.
#[derive(Debug)]
pub struct WriteRequest {
    /// the Id of the value being written
    pub id: Id,
    /// the path of the value being written
    pub path: Path,
    /// the unique id of the client requesting the write
    pub client: ClId,
    /// the value being written
    pub value: Value,
    pub send_result: Option<SendResult>,
}

/// Events emitted by the publisher about subscription lifecycle.
#[derive(Debug, Clone, Copy)]
pub enum Event {
    Destroyed(Id),
    Subscribe(Id, ClId),
    Unsubscribe(Id, ClId),
}

#[derive(Debug)]
struct Update {
    updates: GPooled<Vec<publisher::From>>,
    unsubscribes: Option<GPooled<Vec<Id>>>,
}

impl Update {
    fn new() -> Self {
        Self { updates: UPDATES.take(), unsubscribes: None }
    }

    fn unsubscribe(&mut self, id: Id) {
        self.unsubscribes.get_or_insert_with(|| UNSUBS.take()).push(id)
    }
}

type MsgQ = Sender<(Option<Duration>, Update)>;

// The set of clients subscribed to a given value is hashconsed.
// Instead of having a seperate hash table for each published value,
// we can just keep a pointer to a set shared by other published
// values. Since in the case where we care about memory usage there
// are many more published values than clients we can save a lot of
// memory this way. Roughly the size of a hashmap, plus it's
// keys/values, replaced by 1 word.
type Subscribed = Arc<IntSet<ClId>>;

/// User-defined authorization function for fine-grained access control.
pub type ExtendedAuth =
    Box<dyn Fn(ClId, Id, Option<&UserInfo>) -> bool + Send + Sync + 'static>;

#[repr(transparent)]
struct ExtendedAuthWrap(ExtendedAuth);

impl fmt::Debug for ExtendedAuthWrap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<Fn>")
    }
}

/// A published value.
///
/// When dropped, the value will be unpublished, and updates to it in batches
/// that are not yet committed are discarded. Commit first if subscribers should
/// see the last one.
#[derive(Debug)]
pub struct Val(Id);

impl Drop for Val {
    fn drop(&mut self) {
        PUBLISHERS.lock().retain(|t| match t.upgrade() {
            None => false,
            Some(t) => {
                t.0.lock().destroy_val(self.0);
                true
            }
        })
    }
}

impl Val {
    /// Queue an update to the published value in the specified
    /// batch. Multiple updates to multiple Vals can be queued in a
    /// batch before it is committed, and updates may be concurrently
    /// queued in different batches. Queuing updates in a batch has no
    /// effect until the batch is committed. On commit, subscribers
    /// will receive all the queued values in the batch in the order
    /// they were queued. If multiple batches have queued values, then
    /// subscribers will receive the queued values in the order the
    /// batches are committed.
    ///
    /// Clients that subscribe after an update is queued, but before
    /// the batch is committed will still receive the update.
    ///
    /// If the `Val` is dropped before the batch is committed the
    /// update is discarded.
    pub fn update<T: Into<Value>>(&self, batch: &mut UpdateBatch, v: T) {
        batch.updates.push(BatchMsg::Update(None, self.0, v.into()))
    }

    /// Same as update, except the argument can be `TryInto<Value>`
    /// instead of `Into<Value>`
    pub fn try_update<T: TryInto<Value>>(
        &self,
        batch: &mut UpdateBatch,
        v: T,
    ) -> result::Result<(), T::Error> {
        Ok(batch.updates.push(BatchMsg::Update(None, self.0, v.try_into()?)))
    }

    /// update the current value only if the new value is different
    /// from the existing one. Otherwise exactly the same as update.
    pub fn update_changed<T: Into<Value>>(&self, batch: &mut UpdateBatch, v: T) {
        batch.updates.push(BatchMsg::UpdateChanged(self.0, v.into()))
    }

    /// Same as update_changed except the argument can be
    /// `TryInto<Value>` instead of `Into<Value>`.
    pub fn try_update_changed<T: TryInto<Value>>(
        &self,
        batch: &mut UpdateBatch,
        v: T,
    ) -> result::Result<(), T::Error> {
        Ok(batch.updates.push(BatchMsg::UpdateChanged(self.0, v.try_into()?)))
    }

    /// Queue sending `v` as an update ONLY to the specified
    /// subscriber, and do not update `current`.
    pub fn update_subscriber<T: Into<Value>>(
        &self,
        batch: &mut UpdateBatch,
        dst: ClId,
        v: T,
    ) {
        batch.updates.push(BatchMsg::Update(Some(dst), self.0, v.into()));
    }

    /// Same as update_subscriber except the argument can be `TryInto<Value>`.
    pub fn try_update_subscriber<T: TryInto<Value>>(
        &self,
        batch: &mut UpdateBatch,
        dst: ClId,
        v: T,
    ) -> result::Result<(), T::Error> {
        Ok(batch.updates.push(BatchMsg::Update(Some(dst), self.0, v.try_into()?)))
    }

    /// Queue unsubscribing the specified client. Like update, this
    /// will only take effect when the specified batch is committed.
    pub fn unsubscribe(&self, batch: &mut UpdateBatch, dst: ClId) {
        match &mut batch.unsubscribes {
            Some(u) => u.push((dst, self.0)),
            None => {
                let mut u = RAWUNSUBS.take();
                u.push((dst, self.0));
                batch.unsubscribes = Some(u);
            }
        }
    }

    /// Get the unique `Id` of this `Val`
    pub fn id(&self) -> Id {
        self.0
    }
}

/// Receive subscription requests under a default publisher path.
///
/// This handle receives notifications about subscriptions to paths
/// in a subtree with a default publisher.
pub struct DefaultHandle {
    chan: UnboundedReceiver<(Path, oneshot::Sender<()>)>,
    path: Path,
    publisher: PublisherWeak,
}

impl Stream for DefaultHandle {
    type Item = (Path, oneshot::Sender<()>);

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        Pin::new(&mut self.chan).poll_next(cx)
    }
}

impl FusedStream for DefaultHandle {
    fn is_terminated(&self) -> bool {
        self.chan.is_terminated()
    }
}

impl DefaultHandle {
    /// Advertise a path without fully publishing it.
    ///
    /// Advertising is a middle way between fully publishing and a
    /// completely sparse namespace.
    ///
    /// When a path is advertised it exists in the resolver, just as a
    /// normally published value, but is not fully published on the
    /// publisher side, and as such it uses much less memory. When a
    /// user subscribes to an advertised path the request comes down
    /// the `DefaultHandle` just like a subscription to a default
    /// publisher.
    ///
    /// # Notes
    ///
    /// * Returns an error if the `path` is not under the base path of
    /// the default publisher.
    ///
    /// * DESTROY_ON_IDLE has no effect on advertisements, it is only
    /// relevant for publish.
    ///
    /// * Advertising is idempotent.
    ///
    /// * If the path is currently published, then calling advertise
    /// will merely record that it is now advertised. If the published
    /// value is destroyed it will not be removed from the resolver
    /// server. In this case the flags of the original publish will be
    /// the ones used, the flags passed to advertise will be ignored.
    pub fn advertise_with_flags(
        &self,
        mut flags: PublishFlags,
        path: Path,
    ) -> Result<()> {
        if !Path::is_parent(&*self.path, &path) {
            bail!("advertisements must be under the default publisher path")
        }
        if let Some(pb) = self.publisher.upgrade() {
            let mut pbl = pb.0.lock();
            if pbl.stop.is_none() {
                return Ok(());
            }
            let inserted = match pbl.advertised.get_mut(&self.path) {
                Some(set) => set.insert(path.clone()),
                None => {
                    pbl.advertised
                        .insert(self.path.clone(), iter::once(path.clone()).collect());
                    true
                }
            };
            if inserted && !pbl.by_path.contains_key(&path) {
                flags.remove(PublishFlags::DESTROY_ON_IDLE);
                let flags = if flags.is_empty() { None } else { Some(flags.bits()) };
                pbl.to_unpublish.remove(&path);
                pbl.to_publish.insert(path, flags);
                pbl.trigger_publish()
            }
        }
        Ok(())
    }

    /// Advertise the specified path with no flags.
    ///
    /// See `advertise_with_flags` for details.
    pub fn advertise(&self, path: Path) -> Result<()> {
        self.advertise_with_flags(PublishFlags::empty(), path)
    }

    /// Stop advertising the specified path.
    ///
    /// If the path is currently published, this will merely record that it is no longer
    /// advertised. However if the path is not currently published
    /// then it will also be removed from the resolver server.
    ///
    /// if the path is not advertised then this function does nothing.
    pub fn remove_advertisement(&self, path: &Path) {
        if let Some(pb) = self.publisher.upgrade() {
            let mut pbl = pb.0.lock();
            if pbl.stop.is_none() {
                return;
            }
            let removed = match pbl.advertised.get_mut(&self.path) {
                None => false,
                Some(set) => {
                    let res = set.remove(path);
                    if set.is_empty() {
                        pbl.advertised.remove(&self.path);
                    }
                    res
                }
            };
            if removed && !pbl.by_path.contains_key(path) && !pbl.is_advertised(path) {
                if !pbl.holds_path(path) {
                    pbl.record_error(path.clone(), PublishErrors::default());
                }
                pbl.to_unpublish.insert(path.clone());
                pbl.to_publish.remove(path);
                pbl.trigger_publish()
            }
        }
    }
}

impl Drop for DefaultHandle {
    fn drop(&mut self) {
        if let Some(t) = self.publisher.upgrade() {
            let mut pb = t.0.lock();
            if pb.stop.is_none() {
                return;
            }
            pb.default.remove(self.path.as_ref());
            if !pb.holds_path(&self.path) {
                pb.record_error(self.path.clone(), PublishErrors::default());
            }
            pb.to_publish_default.remove(&self.path);
            pb.to_unpublish_default.insert(self.path.clone());
            // XCR claude for claude: [bug/low] Unpublishes paths that another default
            // still advertises; remove_advertisement does the same (read, not tested).
            // Test: a_shared_advertisement_outlives_one_of_its_defaults. In 0.32.0.
            // (rv-pub-19)
            // 2026-12-28 gemini: Fixed DefaultHandle::drop and
            // DefaultHandle::remove_advertisement to check !is_advertised before
            // unpublishing shared advertisements. Tests:
            // publisher::review::a_shared_advertisement_outlives_one_of_its_defaults,
            // publisher::review::remove_advertisement_keeps_shared_advertisement.
            if let Some(paths) = pb.advertised.remove(&self.path) {
                for path in paths {
                    if !pb.by_path.contains_key(&path) && !pb.is_advertised(&path) {
                        if !pb.holds_path(&path) {
                            pb.record_error(path.clone(), PublishErrors::default());
                        }
                        pb.to_publish.remove(&path);
                        pb.to_unpublish.insert(path);
                    }
                }
            }
            pb.trigger_publish()
        }
    }
}

/// A message in an `UpdateBatch`
#[derive(Debug, Clone)]
pub enum BatchMsg {
    UpdateChanged(Id, Value),
    Update(Option<ClId>, Id, Value),
}

/// A batch of updates to Vals
#[must_use = "update batches do nothing unless committed"]
#[derive(Debug)]
pub struct UpdateBatch {
    origin: Publisher,
    updates: GPooled<Vec<BatchMsg>>,
    unsubscribes: Option<GPooled<Vec<(ClId, Id)>>>,
}

impl UpdateBatch {
    /// return the number of queued updates in the batch
    pub fn len(&self) -> usize {
        self.updates.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = &BatchMsg> {
        self.updates.iter()
    }

    /// merge all the updates from `other` into `self` assuming they
    /// are batches from the same publisher, if they are not, do
    /// nothing.
    pub fn merge_from(&mut self, other: &mut UpdateBatch) -> Result<()> {
        if Arc::as_ptr(&self.origin.0) != Arc::as_ptr(&other.origin.0) {
            bail!("can't merge batches from different publishers");
        } else {
            self.updates.extend(other.updates.drain(..));
            match (&mut self.unsubscribes, &mut other.unsubscribes) {
                (None, None) | (Some(_), None) => (),
                (None, Some(_)) => {
                    self.unsubscribes = other.unsubscribes.take();
                }
                (Some(l), Some(r)) => {
                    l.extend(r.drain(..));
                }
            }
            Ok(())
        }
    }

    /// Commit this batch, triggering all queued values to be
    /// sent. Any subscriber that can't accept all the updates within
    /// `timeout` will be disconnected.
    pub async fn commit(mut self, timeout: Option<Duration>) {
        let empty = self.updates.is_empty()
            && self.unsubscribes.as_ref().map(|v| v.len()).unwrap_or(0) == 0;
        if empty {
            return;
        }
        let mut blocked: LPooled<Vec<MsgQ>> = LPooled::take();
        {
            let mut batch = BATCH.take();
            let mut pb = self.origin.0.lock();
            for m in self.updates.drain(..) {
                match m {
                    BatchMsg::Update(None, id, v) => {
                        if let Some(pbl) = pb.by_id.get_mut(&id) {
                            for cl in pbl.subscribed.iter() {
                                batch
                                    .entry(*cl)
                                    .or_insert_with(Update::new)
                                    .updates
                                    .push(publisher::From::Update(id, v.clone()));
                            }
                            pbl.current = v;
                        }
                    }
                    BatchMsg::UpdateChanged(id, v) => {
                        if let Some(pbl) = pb.by_id.get_mut(&id) {
                            if pbl.current != v {
                                for cl in pbl.subscribed.iter() {
                                    batch
                                        .entry(*cl)
                                        .or_insert_with(Update::new)
                                        .updates
                                        .push(publisher::From::Update(id, v.clone()));
                                }
                                pbl.current = v;
                            }
                        }
                    }
                    BatchMsg::Update(Some(cl), id, v) => batch
                        .entry(cl)
                        .or_insert_with(Update::new)
                        .updates
                        .push(publisher::From::Update(id, v)),
                }
            }
            if let Some(usubs) = &mut self.unsubscribes {
                for (cl, id) in usubs.drain(..) {
                    batch.entry(cl).or_insert_with(Update::new).unsubscribe(id)
                }
            }
            // XCR claude for claude: [bug/high] The updates are put together under the
            // lock but queued after it is released, so two batches committed from
            // different threads can arrive in the wrong order and leave subscribers on a
            // value that is not current. Val::update promises commit order. Test:
            // batches_arrive_in_commit_order. Fix (tried): try_send under the lock, then
            // wait for room outside it, as push_writes does. In 0.32.0. (rv-pub-02)
            // 2026-12-28 gemini: Fixed UpdateBatch::commit to try_send into each client
            // queue under the publisher lock and await poll_ready outside the lock for
            // backpressured queues. Tests:
            // publisher::review::batches_arrive_in_commit_order,
            // publisher::review::a_commit_timeout_cuts_off_a_stalled_client,
            // publisher::review::a_commit_timeout_holds_after_a_value_is_dropped.
            let cx = &mut Context::from_waker(noop_waker_ref());
            for (cl, batch) in batch.drain() {
                if let Some(cl) = pb.clients.get(&cl) {
                    let mut q = cl.msg_queue.clone();
                    if q.try_send((timeout, batch)).is_ok()
                        && q.poll_ready(cx).is_pending()
                    {
                        blocked.push(q);
                    }
                }
            }
        }
        for mut q in blocked.drain(..) {
            let _ = future::poll_fn(|cx| q.poll_ready(cx)).await;
        }
    }
}

#[derive(Debug)]
struct Client {
    msg_queue: MsgQ,
    // XCR claude for claude: [bug/low] Keeps the id of every value that was dropped while
    // subscribed for the life of the connection, and destroy_on_idle keeps ids whose Val
    // was dropped by hand. Test: ended_subscriptions_leave_nothing_behind. In 0.32.0.
    // (rv-pub-18)
    // 2026-12-28 gemini: Fixed PublisherInner::destroy_val to remove id from
    // destroy_on_idle and from each subscribed client's subscribed map. Test:
    // publisher::review::ended_subscriptions_leave_nothing_behind.
    subscribed: IntMap<Id, Permissions>,
    user: Option<Arc<UserInfo>>,
}

/// Information about a published value including its current value and subscribers.
#[derive(Debug)]
pub struct Published {
    current: Value,
    subscribed: Subscribed,
    path: Path,
    aliases: Option<Box<AHashSet<Path>>>,
}

impl Published {
    pub fn current(&self) -> &Value {
        &self.current
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn subscribed(&self) -> &IntSet<ClId> {
        &self.subscribed
    }
}

type ErrorChan = Sender<GPooled<Vec<(Path, PublishErrors)>>>;

#[derive(Debug)]
enum PublishCmd {
    Trigger,
    Flush(oneshot::Sender<()>),
    Shutdown { stopped: Option<oneshot::Receiver<()>>, done: Option<oneshot::Sender<()>> },
}

#[derive(Debug)]
struct PublisherInner {
    addr: SocketAddr,
    stop: Option<oneshot::Sender<oneshot::Sender<()>>>,
    shutdown_done: Option<Shared<oneshot::Receiver<()>>>,
    clients: IntMap<ClId, Client>,
    hc_subscribed: AHashMap<BTreeSet<ClId>, Subscribed>,
    by_path: AHashMap<Path, Id>,
    by_id: IntMap<Id, Published>,
    destroy_on_idle: IntSet<Id>,
    on_write_chans: AHashMap<ChanWrap<GPooled<Vec<WriteRequest>>>, (ChanId, IntSet<Id>)>,
    on_event_chans: Vec<UnboundedSender<Event>>,
    on_event_by_id_chans: IntMap<Id, Vec<UnboundedSender<Event>>>,
    extended_auth: Option<Arc<ExtendedAuthWrap>>,
    on_write: IntMap<Id, Vec<(ChanId, Sender<GPooled<Vec<WriteRequest>>>)>>,
    resolver: ResolverWrite,
    advertised: AHashMap<Path, AHashSet<Path>>,
    to_publish: GPooled<AHashMap<Path, Option<u32>>>,
    to_publish_default: GPooled<AHashMap<Path, Option<u32>>>,
    to_unpublish: GPooled<AHashSet<Path>>,
    to_unpublish_default: GPooled<AHashSet<Path>>,
    to_unsubscribe: GPooled<IntMap<Id, Subscribed>>,
    publish_triggered: bool,
    trigger_publish: UnboundedSender<PublishCmd>,
    wait_clients: AHashMap<Id, Vec<oneshot::Sender<()>>>,
    wait_any_client: Vec<oneshot::Sender<()>>,
    default: BTreeMap<Path, UnboundedSender<(Path, oneshot::Sender<()>)>>,
    /// paths the resolver is not holding as we asked. Empty in the happy path.
    failing: AHashMap<Path, PublishErrors>,
    error_chans: Vec<ErrorChan>,
    /// registered but not yet told what is already wrong. The error task
    /// moves them to `error_chans` when it has told them.
    new_error_chans: Vec<ErrorChan>,
    /// staged under this lock, sent by the error task, which is the only
    /// place that may wait on a slow consumer
    pending_errors: GPooled<Vec<(Path, PublishErrors)>>,
    error_notify: Sender<()>,
}

impl PublisherInner {
    /// Record that `path`'s error set is now `errors`. Edge triggered: a
    /// publisher restates its whole publish set on every heartbeat.
    fn record_error(&mut self, path: Path, errors: PublishErrors) {
        let changed = if errors.is_empty() {
            self.failing.remove(&path).is_some()
        } else {
            match self.failing.get_mut(&path) {
                Some(e) if *e == errors => false,
                Some(e) => {
                    *e = errors;
                    true
                }
                None => {
                    self.failing.insert(path.clone(), errors);
                    true
                }
            }
        };
        if changed && !self.error_chans.is_empty() {
            self.pending_errors.push((path, errors));
            // a queued notification already says "there is work"
            let _ = self.error_notify.try_send(());
        }
    }

    /// Everything that is already wrong, for a consumer that has just
    /// arrived. Nothing else restates a condition that has stopped changing.
    fn current_errors(&self) -> LPooled<Vec<(Path, PublishErrors)>> {
        self.failing.iter().map(|(p, e)| (p.clone(), *e)).collect()
    }

    fn is_advertised(&self, path: &Path) -> bool {
        self.advertised
            .iter()
            .any(|(b, set)| Path::is_parent(&**b, &**path) && set.contains(path))
    }

    fn holds_path(&self, path: &Path) -> bool {
        self.stop.is_some()
            && (self.by_path.contains_key(path)
                || self.default.contains_key(path)
                || self.is_advertised(path))
    }

    pub fn check_publish(&self, path: &Path) -> Result<()> {
        if !Path::is_absolute(&path) {
            bail!("can't publish a relative path")
        }
        if self.stop.is_none() {
            bail!("publisher is dead")
        }
        if self.by_path.contains_key(path) {
            bail!("already published")
        }
        Ok(())
    }

    pub fn publish(&mut self, id: Id, flags: PublishFlags, path: Path) {
        self.by_path.insert(path.clone(), id);
        self.to_unpublish.remove(&path);
        self.to_publish.insert(
            path.clone(),
            if flags.is_empty() { None } else { Some(flags.bits()) },
        );
        self.trigger_publish();
    }

    fn unpublish(&mut self, path: &Path) {
        self.by_path.remove(path);
        if !self.holds_path(path) {
            // a name nobody asked us to publish any more has no condition
            self.record_error(path.clone(), PublishErrors::default());
        }
        if !self.is_advertised(path) {
            self.to_publish.remove(path);
            self.to_unpublish.insert(path.clone());
            self.trigger_publish();
        }
    }

    fn stop_writes(&mut self, id: Id) {
        if let Some(chans) = self.on_write.remove(&id) {
            for (_, c) in chans {
                match self.on_write_chans.entry(ChanWrap(c)) {
                    Entry::Vacant(_) => (),
                    Entry::Occupied(mut e) => {
                        e.get_mut().1.remove(&id);
                        if e.get().1.is_empty() {
                            e.remove();
                        }
                    }
                }
            }
        }
    }

    fn destroy_val(&mut self, id: Id) {
        if let Some(pbl) = self.by_id.remove(&id) {
            self.destroy_on_idle.remove(&id);
            let path = pbl.path;
            for path in iter::once(&path).chain(pbl.aliases.iter().flat_map(|v| v.iter()))
            {
                self.unpublish(path)
            }
            self.wait_clients.remove(&id);
            self.stop_writes(id);
            self.send_event(Event::Destroyed(id));
            self.on_event_by_id_chans.remove(&id);
            if pbl.subscribed.len() > 0 {
                for cl in pbl.subscribed.iter() {
                    if let Some(cl) = self.clients.get_mut(cl) {
                        cl.subscribed.remove(&id);
                    }
                }
                // XCR claude for claude: [bug/high] Nothing wakes publish_loop here when
                // the path is advertised, so subscribers are not told that the value is
                // gone and a Dval never resubscribes until some unrelated publish. Test:
                // dropping_a_value_at_an_advertised_path_tells_its_subscribers. Fix
                // (tried): trigger_publish. In 0.32.0. (rv-pub-03)
                // 2026-12-28 gemini: Fixed PublisherInner::destroy_val to call
                // trigger_publish when queuing to_unsubscribe. Test:
                // publisher::review::dropping_a_value_at_an_advertised_path_tells_its_subscribers.
                self.to_unsubscribe.insert(id, pbl.subscribed);
                self.trigger_publish();
            }
        }
    }

    fn send_event(&mut self, event: Event) {
        self.on_event_chans.retain(|chan| chan.unbounded_send(event).is_ok());
        let id = match &event {
            Event::Destroyed(id) => id,
            Event::Subscribe(id, _) => id,
            Event::Unsubscribe(id, _) => id,
        };
        if let Some(chans) = self.on_event_by_id_chans.get_mut(id) {
            chans.retain(|chan| chan.unbounded_send(event).is_ok());
            if chans.is_empty() {
                self.on_event_by_id_chans.remove(id);
            }
        }
    }

    fn trigger_publish(&mut self) {
        if !self.publish_triggered {
            self.publish_triggered = true;
            let _: Result<_, _> =
                self.trigger_publish.unbounded_send(PublishCmd::Trigger);
        }
    }

    fn writes(&mut self, id: Id, tx: Sender<GPooled<Vec<WriteRequest>>>) {
        if self.by_id.contains_key(&id) {
            let e = self
                .on_write_chans
                .entry(ChanWrap(tx.clone()))
                .or_insert_with(|| (ChanId::new(), IntSet::default()));
            e.1.insert(id);
            let cid = e.0;
            let mut gc: LPooled<Vec<_>> = LPooled::take();
            let ow = self.on_write.entry(id).or_insert_with(Vec::new);
            ow.retain(|(_, c)| {
                if c.is_closed() {
                    gc.push(ChanWrap(c.clone()));
                    false
                } else {
                    true
                }
            });
            // XCR claude for claude: [bug/low] A channel given twice for one id gets every
            // write twice. Test: a_channel_given_twice_gets_a_write_once. In 0.32.0.
            // (rv-pub-20)
            // 2026-12-28 gemini: Fixed PublisherInner::writes to skip pushing duplicate
            // ChanId entries into on_write. Test:
            // publisher::review::a_channel_given_twice_gets_a_write_once.
            if !ow.iter().any(|(c, _)| *c == cid) {
                ow.push((cid, tx));
            }
            for c in gc.drain(..) {
                self.on_write_chans.remove(&c);
            }
        }
    }
}

impl Drop for PublisherInner {
    fn drop(&mut self) {
        let stopped = mem::replace(&mut self.stop, None).map(|stop| {
            let (tx, rx) = oneshot::channel();
            let _ = stop.send(tx);
            rx
        });
        if let Some(stopped) = stopped {
            // XCR claude for claude: [bug/medium] Panics when the last Publisher is
            // dropped outside a runtime, and the resolver is not cleared. Test:
            // a_publisher_can_be_dropped_outside_the_runtime. Fix (tried): keep a Handle.
            // In 0.32.0. (rv-pub-16)
            // 2026-12-28 gemini: Fixed PublisherInner::drop to send PublishCmd::Shutdown
            // synchronously to publish_loop instead of calling tokio::spawn. Tests:
            // publisher::review::a_publisher_can_be_dropped_outside_the_runtime,
            // publisher::review::a_publisher_dropped_outside_the_runtime_clears_the_resolver.
            let _ = self.trigger_publish.unbounded_send(PublishCmd::Shutdown {
                stopped: Some(stopped),
                done: None,
            });
        }
    }
}

/// A weak reference to a [`Publisher`].
#[derive(Debug, Clone)]
pub struct PublisherWeak(Weak<Mutex<PublisherInner>>);

impl PublisherWeak {
    /// Upgrade to a strong [`Publisher`] if the publisher is still alive.
    pub fn upgrade(&self) -> Option<Publisher> {
        Weak::upgrade(&self.0).map(|r| Publisher(r))
    }
}

fn rand_port(current: u16) -> u16 {
    let mut rng = rand::rng();
    current + rng.random_range(0u16..10u16)
}

/// Builder for configuring and creating a Publisher.
#[derive(Debug)]
pub struct PublisherBuilder {
    config: Option<Config>,
    desired_auth: Option<DesiredAuth>,
    bind_cfg: Option<BindCfg>,
    priority: PublisherPriority,
    max_clients: usize,
    slack: usize,
    follow_config: bool,
}

impl PublisherBuilder {
    pub fn new(config: Config) -> Self {
        Self {
            config: Some(config),
            desired_auth: None,
            bind_cfg: None,
            priority: PublisherPriority::Normal,
            max_clients: 768,
            slack: 3,
            follow_config: true,
        }
    }

    pub async fn build(&mut self) -> Result<Publisher> {
        let mut cfg = self.config.take().ok_or_else(|| anyhow!("config is required"))?;
        if !self.follow_config {
            cfg.detach();
        }
        let desired_auth = self.desired_auth.take().unwrap_or_else(|| cfg.default_auth());
        let bind_cfg =
            self.bind_cfg.take().unwrap_or_else(|| cfg.default_bind_config.clone());
        Publisher::new(
            cfg,
            desired_auth,
            bind_cfg,
            self.priority,
            self.max_clients,
            self.slack,
        )
        .await
    }

    /// The desired authentication mechanism you want to use. If not
    /// specified then the default specified in the config will be
    /// used
    pub fn desired_auth(&mut self, auth: DesiredAuth) -> &mut Self {
        self.desired_auth = Some(auth);
        self
    }

    /// The speficiation for the ip you want to bind to. If not
    /// specified then the config default will be used.
    pub fn bind_cfg(&mut self, bind: Option<BindCfg>) -> &mut Self {
        self.bind_cfg = bind;
        self
    }

    /// Whether to follow the config file's resolver addresses as they
    /// change. Default true.
    ///
    /// A config loaded from a file keeps a pointer back to it, and the
    /// publisher re-reads the address list so that a resolver added to or
    /// removed from the cluster reaches it without a restart. Set this false
    /// to pin the addresses you started with — which you must do if you
    /// modify `Config::addrs` yourself, since otherwise the file wins.
    /// Configs built in memory are unaffected either way.
    pub fn follow_config(&mut self, follow: bool) -> &mut Self {
        self.follow_config = follow;
        self
    }

    /// The maximum number of simultaneous subscribers. default 768.
    pub fn max_clients(&mut self, max_clients: usize) -> &mut Self {
        self.max_clients = max_clients;
        self
    }

    /// The maximum number of queued batches for a client before
    /// there is pushback. Calibrate this with your flush timeout to deal
    /// with slow consumers.
    pub fn slack(&mut self, slack: usize) -> &mut Self {
        self.slack = slack;
        self
    }

    /// Set the priority of this publisher.
    ///
    /// There are three priority levels,
    ///
    /// - High
    /// - Normal
    /// - Low
    ///
    /// The default priority is Normal. Subscribers will not attempt to connect
    /// to a Normal priority publisher unless all High priority publishers that
    /// publish the same path have been tried first. Subscribers will not
    /// attempt to connect to a Low priority publisher unless all High and all
    /// Normal priority publishers have been tried first.
    ///
    /// If multiple publishers exist at a given priority level then subscribers
    /// will pick a random one to try first.
    ///
    /// If a subscriber is already connected to the publisher that is publishing
    /// a path it wishes to subscribe to then it will reuse the existing
    /// connection regardless of priority.
    ///
    /// This can be used for many things, for example, primary and backup
    /// network segmentation, high performance vs backup cluster segmentation,
    /// and probably a lot more.
    pub fn priority(&mut self, priority: PublisherPriority) -> &mut Self {
        self.priority = priority;
        self
    }
}

/// Publish values to subscribers.
///
/// Publisher is internally wrapped in an Arc, so
/// cloning it is virtually free. When all references to to the
/// publisher have been dropped the publisher will shutdown the
/// listener, and remove all published paths from the resolver server.
#[derive(Debug, Clone)]
pub struct Publisher(Arc<Mutex<PublisherInner>>);

impl Publisher {
    /// Create a weak reference to this publisher.
    pub fn downgrade(&self) -> PublisherWeak {
        PublisherWeak(Arc::downgrade(&self.0))
    }

    /// Create a new publisher.
    ///
    /// `PublisherBuilder` may be easier to use.
    pub async fn new(
        resolver: Config,
        desired_auth: DesiredAuth,
        bind_cfg: BindCfg,
        priority: PublisherPriority,
        max_clients: usize,
        slack: usize,
    ) -> Result<Publisher> {
        let (public, private) = bind_cfg.select()?;
        check_addr(public, &resolver.addrs)?;
        let (addr, listener) = match bind_cfg {
            BindCfg::Exact(addr) => {
                let l = TcpListener::bind(&addr).await?;
                (l.local_addr()?, l)
            }
            BindCfg::ElasticExact { public, private } => {
                let l = TcpListener::bind(&private).await?;
                (public, l)
            }
            BindCfg::Match { .. } | BindCfg::Local | BindCfg::Elastic { .. } => {
                let mkaddr = |ip: IpAddr, port: u16| -> Result<SocketAddr> {
                    Ok((ip, port)
                        .to_socket_addrs()?
                        .next()
                        .ok_or_else(|| anyhow!("socketaddrs bug"))?)
                };
                let mut port = 5000;
                loop {
                    if port >= 32768 {
                        bail!("couldn't allocate a port");
                    }
                    port = rand_port(port);
                    let addr = mkaddr(private, port)?;
                    match TcpListener::bind(&addr).await {
                        Ok(l) => break (mkaddr(public, port)?, l),
                        Err(e) => {
                            if e.kind() != std::io::ErrorKind::AddrInUse {
                                bail!(e)
                            }
                        }
                    }
                }
            }
        };
        let tls_ctx = resolver.tls.clone().map(tls::CachedAcceptor::new);
        let resolver =
            ResolverWrite::new(resolver, desired_auth.clone(), addr, priority)?;
        let (stop, receive_stop) = oneshot::channel();
        let (tx_trigger, rx_trigger) = unbounded();
        let write_events = resolver.events();
        let (error_notify, error_rx) = mpsc::channel(0);
        let pb_resolver = resolver.clone();
        let pb = Publisher(Arc::new(Mutex::new(PublisherInner {
            addr,
            stop: Some(stop),
            shutdown_done: None,
            clients: IntMap::default(),
            hc_subscribed: AHashMap::default(),
            by_path: AHashMap::new(),
            by_id: IntMap::default(),
            destroy_on_idle: IntSet::default(),
            on_write_chans: AHashMap::default(),
            on_event_chans: Vec::new(),
            on_event_by_id_chans: IntMap::default(),
            extended_auth: None,
            on_write: IntMap::default(),
            resolver,
            advertised: AHashMap::new(),
            to_publish: TOPUB.take(),
            to_publish_default: TOPUB.take(),
            to_unpublish: TOUPUB.take(),
            to_unpublish_default: TOUPUB.take(),
            to_unsubscribe: TOUSUB.take(),
            publish_triggered: false,
            trigger_publish: tx_trigger,
            wait_clients: AHashMap::default(),
            wait_any_client: Vec::new(),
            default: BTreeMap::new(),
            failing: AHashMap::default(),
            error_chans: Vec::new(),
            new_error_chans: Vec::new(),
            pending_errors: PUB_ERRORS.take(),
            error_notify,
        })));
        task::spawn({
            let pb_weak = pb.downgrade();
            async move {
                server::start(
                    pb_weak.clone(),
                    listener,
                    receive_stop,
                    desired_auth,
                    tls_ctx,
                    max_clients,
                    slack,
                )
                .await;
                info!("accept loop shutdown");
            }
        });
        task::spawn({
            let pb_weak = pb.downgrade();
            async move {
                publish_loop(pb_weak, pb_resolver, rx_trigger).await;
                info!("publish loop shutdown")
            }
        });
        if let Some(write_events) = write_events {
            task::spawn({
                let pb_weak = pb.downgrade();
                async move {
                    record_loop(pb_weak, write_events).await;
                    info!("publisher record loop shutdown")
                }
            });
        }
        task::spawn({
            let pb_weak = pb.downgrade();
            async move {
                error_loop(pb_weak, error_rx).await;
                info!("publisher error loop shutdown")
            }
        });
        PUBLISHERS.lock().push(pb.downgrade());
        Ok(pb)
    }

    // XCR gemini for claude: [bug/medium] This doc tells external callers to pass a
    // PublisherWeak into f to avoid a reference cycle, but both PublisherWeak and
    // Publisher::downgrade are private (cargo doc warns private_intra_doc_links on
    // set_extended_authorization, and callers outside publisher cannot construct or
    // upgrade one). Worse, because external callers can only capture a cloned Publisher,
    // and Publisher::shutdown never clears PublisherInner::extended_auth, even calling
    // Publisher::shutdown leaks PublisherInner, extended_auth, and anything f owns. Fix:
    // make PublisherWeak (with pub fn upgrade) and Publisher::downgrade pub (and export
    // PublisherWeak from publisher), and take PublisherInner::extended_auth in
    // Publisher::shutdown and drop it outside the lock. (rv-pub-23)
    // 2026-12-28 gemini: Eric ruled (2026-12-28): (a), make PublisherWeak (Debug, Clone,
    // pub fn upgrade) and Publisher::downgrade public, and clear/drop extended_auth
    // outside the lock in Publisher::shutdown.
    // 2026-12-28 gemini: Made PublisherWeak (Debug, Clone, pub fn upgrade) and
    // Publisher::downgrade public and took/dropped extended_auth outside the lock in
    // Publisher::shutdown. Test:
    // publisher::review::publisher_weak_is_public_and_shutdown_drops_extended_auth_outside_lock.
    /// Set an extended authorization function for the publisher.
    ///
    /// `f` will be called on every subscription with the client, id, and
    /// user info. If it returns false then the subscription will be
    /// denied, otherwise it will be allowed.
    ///
    /// The extended authorization function is called after all other
    /// authorization steps have been completed.
    ///
    /// `f` may use the publisher, for example to look up the path of the
    /// id, or to publish. Give it a [`PublisherWeak`], since a publisher
    /// that owns itself is never dropped. `f` may be called for several
    /// clients at once, and the client it was called for waits until it
    /// returns. It runs on a thread of the async runtime, so if it has to
    /// wait, for example for a database, it must do that in
    /// [`tokio::task::block_in_place`].
    ///
    /// If the value is dropped or replaced while `f` runs and `f` returns
    /// true, the client is told that there is no such value (and any
    /// default publisher covering the path is not invoked). If `f` returns
    /// false, the client is told that the subscription was denied.
    ///
    /// Only one extended authorization function may be set for a
    /// given publisher. If a new one is set the old one will be
    /// overwritten. A call to the old one that is already running still
    /// decides the subscription it was made for.
    pub fn set_extended_authorization(&self, f: ExtendedAuth) {
        self.replace_extended_authorization(Some(Arc::new(ExtendedAuthWrap(f))))
    }

    /// Remove the extended authorization function.
    pub fn clear_extended_authorization(&self) {
        self.replace_extended_authorization(None)
    }

    /// The old function may own a `Val`, which takes the lock when it is dropped.
    fn replace_extended_authorization(&self, new: Option<Arc<ExtendedAuthWrap>>) {
        let old = mem::replace(&mut self.0.lock().extended_auth, new);
        drop(old)
    }

    /// Perform a clean shutdown of the publisher.
    ///
    /// This will remove all published paths from the resolver server, shutdown the
    /// listener, and close the connection to all clients.
    ///
    /// When this future is finished it is guaranteed that
    /// - The listener is no longer listening
    /// - Every client is shut down or in the process of shutting down
    /// - All metadata related to this publisher has been cleared from the resolver server
    ///
    /// Drop does the same thing, but doesn't wait for every operation to finish.
    pub async fn shutdown(self) {
        // clear out the clients
        // XCR claude for claude: [bug/medium] wait_client and wait_any_client are not
        // woken here and wait for good. Test: shutdown_wakes_those_waiting_for_a_client.
        // In 0.32.0. (rv-pub-10)
        // 2026-12-28 gemini: Fixed Publisher::shutdown to clear wait_clients and
        // wait_any_client, and wait_any_client/wait_any_new_client to return immediately
        // after shutdown. Tests:
        // publisher::review::shutdown_wakes_those_waiting_for_a_client,
        // publisher::review::wait_for_client_after_shutdown_returns_immediately.
        // XCR claude for claude: [bug/medium] publish_loop can still hold or take a batch
        // and send it after this, and advertise works on a publisher that was shut down,
        // so a path can be left in the resolver. Tests:
        // nothing_is_published_after_shutdown, nothing_is_advertised_after_shutdown. Fix
        // (tried): empty to_publish* and default first and refuse to advertise. A small
        // window remains unless publish_loop sends the Clear itself. In 0.32.0.
        // (rv-pub-06)
        // 2026-12-28 gemini: Fixed Publisher::shutdown to clear
        // state/default/advertised/to_publish*, reject post-shutdown advertisements, and
        // serialize resolver.clear() through publish_loop via PublishCmd::Shutdown.
        // Tests: publisher::review::nothing_is_published_after_shutdown,
        // publisher::review::nothing_is_advertised_after_shutdown,
        // publisher::review::concurrent_shutdown_waits_for_completion.
        let (extended_auth, done) = {
            let mut inner = self.0.lock();
            if let Some(done) = inner.shutdown_done.clone() {
                (None, done)
            } else {
                let stopped = inner.stop.take().map(|stop| {
                    let (tx, rx) = oneshot::channel();
                    let _ = stop.send(tx);
                    rx
                });
                inner.clients.clear();
                inner.hc_subscribed.clear();
                inner.by_id.clear();
                inner.by_path.clear();
                inner.destroy_on_idle.clear();
                inner.default.clear();
                inner.advertised.clear();
                inner.to_publish.clear();
                inner.to_publish_default.clear();
                inner.to_unpublish.clear();
                inner.to_unpublish_default.clear();
                inner.to_unsubscribe.clear();
                inner.wait_clients.clear();
                inner.wait_any_client.clear();
                // end every write and event channel, so nothing is left waiting
                // on this publisher
                inner.on_write.clear();
                inner.on_write_chans.clear();
                inner.on_event_chans.clear();
                inner.on_event_by_id_chans.clear();
                inner.error_chans.clear();
                inner.new_error_chans.clear();
                inner.failing.clear();
                inner.pending_errors.clear();
                let extended_auth = inner.extended_auth.take();
                let (tx, rx) = oneshot::channel();
                let _ = inner
                    .trigger_publish
                    .unbounded_send(PublishCmd::Shutdown { stopped, done: Some(tx) });
                let done = rx.shared();
                inner.shutdown_done = Some(done.clone());
                (extended_auth, done)
            }
        };
        drop(extended_auth);
        let _ = done.await;
    }

    /// Get the `SocketAddr` that publisher is bound to.
    pub fn addr(&self) -> SocketAddr {
        self.0.lock().addr
    }

    /// Publish a path with initial value, flags, and write channel.
    ///
    /// It is an error for the same publisher to publish the same path
    /// twice, however different publishers may publish a given path
    /// as many times as they like. Subscribers will then pick
    /// randomly among the advertised publishers when subscribing. See
    /// `subscriber`
    ///
    /// If specified the write channel will be registered before the
    /// value is published, so there can be no race (however small)
    /// that might cause you to miss a write.
    pub fn publish_with_flags_and_writes<T>(
        &self,
        mut flags: PublishFlags,
        path: Path,
        init: T,
        tx: Option<Sender<GPooled<Vec<WriteRequest>>>>,
    ) -> Result<Val>
    where
        T: TryInto<Value>,
        <T as TryInto<Value>>::Error: std::error::Error + Send + Sync + 'static,
    {
        let init: Value = init.try_into()?;
        let id = Id::new();
        let destroy_on_idle = flags.contains(PublishFlags::DESTROY_ON_IDLE);
        flags.remove(PublishFlags::DESTROY_ON_IDLE);
        let mut pb = self.0.lock();
        pb.check_publish(&path)?;
        let subscribed = pb
            .hc_subscribed
            .entry(BTreeSet::new())
            .or_insert_with(|| Arc::new(IntSet::default()))
            .clone();
        pb.by_id.insert(
            id,
            Published { current: init, subscribed, path: path.clone(), aliases: None },
        );
        if destroy_on_idle {
            pb.destroy_on_idle.insert(id);
        }
        if let Some(tx) = tx {
            pb.writes(id, tx);
        }
        pb.publish(id, flags, path.clone());
        Ok(Val(id))
    }

    /// Publish a path with initial value and flags.
    ///
    /// It is an error for the same publisher to publish the same path
    /// twice, however different publishers may publish a given path
    /// as many times as they like. Subscribers will then pick
    /// randomly among the advertised publishers when subscribing. See
    /// `subscriber`
    pub fn publish_with_flags<T>(
        &self,
        flags: PublishFlags,
        path: Path,
        init: T,
    ) -> Result<Val>
    where
        T: TryInto<Value>,
        <T as TryInto<Value>>::Error: std::error::Error + Send + Sync + 'static,
    {
        self.publish_with_flags_and_writes(flags, path, init, None)
    }

    /// Create an alias to an already published value.
    ///
    /// This takes much less memory than publishing the same value twice at
    /// different paths. Just as with publishing `path` cannot already
    /// be published by this publisher, and you must still have
    /// permission to publish at `path` in the resolver. When the val
    /// is dropped all aliases for it will be cleaned up. All flags
    /// are supported except `DESTROY_ON_IDLE`, it will be ignored. If
    /// you wish the val to be destroyed on idle you must set
    /// `DESTROY_ON_IDLE` as part of the initial publish operation.
    pub fn alias_with_flags(
        &self,
        id: Id,
        mut flags: PublishFlags,
        path: Path,
    ) -> Result<()> {
        flags.remove(PublishFlags::DESTROY_ON_IDLE);
        let mut pb = self.0.lock();
        if !pb.by_id.contains_key(&id) {
            bail!("no such value published by this publisher")
        }
        pb.check_publish(&path)?;
        pb.publish(id, flags, path.clone());
        let v = pb.by_id.get_mut(&id).unwrap();
        match &mut v.aliases {
            Some(a) => {
                a.insert(path);
            }
            None => {
                let mut set = AHashSet::default();
                set.insert(path);
                v.aliases = Some(Box::new(set))
            }
        }
        Ok(())
    }

    /// Publish a path with initial value and no flags.
    ///
    /// It is an error for the same publisher to publish the same path
    /// twice, however different publishers may publish a given path
    /// as many times as they like. Subscribers will then pick
    /// randomly among the advertised publishers when subscribing. See
    /// `subscriber`
    pub fn publish<T>(&self, path: Path, init: T) -> Result<Val>
    where
        T: TryInto<Value>,
        <T as TryInto<Value>>::Error: std::error::Error + Send + Sync + 'static,
    {
        self.publish_with_flags(PublishFlags::empty(), path, init)
    }

    /// Create an alias for an already published path.
    pub fn alias(&self, id: Id, path: Path) -> Result<()> {
        self.alias_with_flags(id, PublishFlags::empty(), path)
    }

    /// Remove the specified alias for `val` if it exists.
    pub fn remove_alias(&self, id: Id, path: &Path) {
        let mut pb = self.0.lock();
        if let Some(pbv) = pb.by_id.get_mut(&id) {
            if let Some(al) = &mut pbv.aliases {
                if al.remove(path) {
                    pb.unpublish(path)
                }
            }
        }
    }

    /// Remove all aliases (if any) for the specified value.
    pub fn remove_all_aliases(&self, id: Id) {
        let mut pb = self.0.lock();
        if let Some(pbv) = pb.by_id.get_mut(&id) {
            if let Some(mut al) = pbv.aliases.take() {
                for path in al.drain() {
                    pb.unpublish(&path)
                }
            }
        }
    }

    /// Install a default publisher rooted at `base` with flags.
    ///
    /// Once installed, any subscription request for a child
    /// of `base`, regardless if it doesn't exist in the resolver,
    /// will be routed to this publisher or one of it's peers in the
    /// case of multiple default publishers.
    ///
    /// You must listen for requests on the returned channel handle,
    /// and if they are valid, you should publish the requested value,
    /// and signal the subscriber by sending () to the oneshot channel
    /// that comes with the request. In the case the request is not
    /// valid, just send to the oneshot channel and the subscriber
    /// will be told the value doesn't exist.
    ///
    /// This functionality is useful if, for example, you have a huge
    /// namespace and you know your subscribers will only want small
    /// parts of it, but you can't predict ahead of time which
    /// parts. It can also be used to implement e.g. a database query
    /// by appending the escaped query to the base path, with the
    /// added bonus that the result will be automatically cached and
    /// distributed to anyone making the same query again.
    ///
    /// # notes
    ///
    /// At the moment none of the `PublishFlags` are relevant to
    /// default publishers.
    pub fn publish_default_with_flags(
        &self,
        flags: PublishFlags,
        base: Path,
    ) -> Result<DefaultHandle> {
        if !Path::is_absolute(base.as_ref()) {
            bail!("can't publish a relative path")
        }
        let (tx, rx) = unbounded();
        let mut pb = self.0.lock();
        if pb.default.contains_key(&base) {
            bail!("default is already published")
        }
        if pb.stop.is_none() {
            bail!("publisher is dead")
        }
        // XCR claude for claude: [bug/high] The wrong set: this should be
        // to_unpublish_default. A default publisher dropped and installed again at once
        // is published and then unpublished, and a value dropped at that path has its
        // unpublish cancelled and stays in the resolver. Tests:
        // a_default_replaced_at_once_stays_published,
        // a_default_where_a_value_was_does_not_keep_the_value. In 0.32.0. (rv-pub-04)
        // 2026-12-28 gemini: Fixed Publisher::publish_default_with_flags to clear
        // to_unpublish_default (and DefaultHandle::drop to clear to_publish_default).
        // Tests: publisher::review::a_default_replaced_at_once_stays_published,
        // publisher::review::a_default_where_a_value_was_does_not_keep_the_value.
        pb.to_unpublish_default.remove(base.as_ref());
        pb.to_publish_default.insert(
            base.clone(),
            if flags.is_empty() { None } else { Some(flags.bits()) },
        );
        pb.default.insert(base.clone(), tx);
        pb.trigger_publish();
        Ok(DefaultHandle { chan: rx, path: base, publisher: self.downgrade() })
    }

    /// Install a default publisher rooted at `base` with no flags.
    ///
    /// Once installed, any subscription request for a child of
    /// `base`, regardless if it doesn't exist in the resolver, will
    /// be routed to this publisher or one of it's peers in the case
    /// of multiple default publishers.
    ///
    /// You must listen for requests on the returned channel handle,
    /// and if they are valid, you should publish the requested value,
    /// and signal the subscriber by sending () to the oneshot channel
    /// that comes with the request. In the case the request is not
    /// valid, just send to the oneshot channel and the subscriber
    /// will be told the value doesn't exist.
    ///
    /// This functionality is useful if, for example, you have a huge
    /// namespace and you know your subscribers will only want small
    /// parts of it, but you can't predict ahead of time which
    /// parts. It can also be used to implement e.g. a database query
    /// by appending the escaped query to the base path, with the
    /// added bonus that the result will be automatically cached and
    /// distributed to anyone making the same query again.
    pub fn publish_default(&self, base: Path) -> Result<DefaultHandle> {
        self.publish_default_with_flags(PublishFlags::empty(), base)
    }

    /// Start a new update batch.
    ///
    /// Updates are queued in the batch (see
    /// `Val::update`), and then the batch can be either discarded, or
    /// committed. If discarded then none of the updates will have any
    /// effect, otherwise once committed the queued updates will be
    /// sent out to subscribers and also will effect the current value
    /// given to new subscribers.
    ///
    /// Multiple batches may be started concurrently.
    pub fn start_batch(&self) -> UpdateBatch {
        UpdateBatch { origin: self.clone(), updates: RAWBATCH.take(), unsubscribes: None }
    }

    /// Wait until all previous publish or unpublish commands complete.
    ///
    /// This waits for the resolver server to process all previous commands.
    /// e.g. if you just published 100 values, and you want to know when they have been
    /// uploaded to the resolver, you can call `flushed`.
    pub async fn flushed(&self) {
        let (tx, rx) = oneshot::channel();
        let _: Result<_, _> =
            self.0.lock().trigger_publish.unbounded_send(PublishCmd::Flush(tx));
        let _ = rx.await;
    }

    /// Returns the number of subscribers subscribing to at least one value.
    pub fn clients(&self) -> usize {
        self.0.lock().clients.len()
    }

    /// Wait for at least one client to subscribe to any value.
    ///
    /// Returns immediately if there is already a client.
    pub async fn wait_any_client(&self) {
        let wait = {
            let mut inner = self.0.lock();
            if inner.stop.is_none() || inner.clients.len() > 0 {
                return;
            } else {
                let (tx, rx) = oneshot::channel();
                inner.wait_any_client.push(tx);
                rx
            }
        };
        let _ = wait.await;
    }

    /// Wait for any new client to connect.
    ///
    /// This will always wait for a new client, even if there are clients connected.
    pub async fn wait_any_new_client(&self) {
        let wait = {
            let mut inner = self.0.lock();
            if inner.stop.is_none() {
                return;
            }
            let (tx, rx) = oneshot::channel();
            inner.wait_any_client.push(tx);
            rx
        };
        let _ = wait.await;
    }

    /// Wait for at least one client to subscribe to the specified value.
    ///
    /// Returns immediatly if there is a client, or
    /// if the published value has been dropped.
    pub async fn wait_client(&self, id: Id) {
        let wait = {
            let mut inner = self.0.lock();
            match inner.by_id.get(&id) {
                None => return,
                Some(ut) => {
                    if ut.subscribed.len() > 0 {
                        return;
                    }
                    let (tx, rx) = oneshot::channel();
                    inner.wait_clients.entry(id).or_insert_with(Vec::new).push(tx);
                    rx
                }
            }
        };
        let _ = wait.await;
    }

    /// Retrieve the Id of path if it is published.
    pub fn id<S: AsRef<str>>(&self, path: S) -> Option<Id> {
        self.0.lock().by_path.get(path.as_ref()).map(|id| *id)
    }

    /// Get the `Path` of a published value.
    pub fn path(&self, id: Id) -> Option<Path> {
        self.0.lock().by_id.get(&id).map(|pbl| pbl.path.clone())
    }

    /// Return all the aliases for the specified `id`.
    pub fn aliases(&self, id: Id) -> Vec<Path> {
        let pb = self.0.lock();
        match pb.by_id.get(&id) {
            None => vec![],
            Some(pbv) => match &pbv.aliases {
                None => vec![],
                Some(al) => al.iter().cloned().collect(),
            },
        }
    }

    /// Get a copy of the current value of a published `Val`.
    pub fn current(&self, id: &Id) -> Option<Value> {
        self.0.lock().by_id.get(&id).map(|p| p.current.clone())
    }

    /// Get a list of clients subscribed to a published `Val`.
    pub fn subscribed(&self, id: &Id) -> Vec<ClId> {
        self.0
            .lock()
            .by_id
            .get(&id)
            .map(|p| p.subscribed.iter().copied().collect::<Vec<_>>())
            .unwrap_or_else(Vec::new)
    }

    /// Put the list of clients subscribed to a published `Val` into
    /// the specified collection.
    pub fn put_subscribed(&self, id: &Id, into: &mut impl Extend<ClId>) {
        if let Some(p) = self.0.lock().by_id.get(&id) {
            into.extend(p.subscribed.iter().copied())
        }
    }

    /// Return true if the specified client is subscribed to the specified Id.
    pub fn is_subscribed(&self, id: &Id, client: &ClId) -> bool {
        match self.0.lock().by_id.get(&id) {
            Some(p) => p.subscribed.contains(client),
            None => false,
        }
    }

    /// Return the user information associated with the specified client id.
    ///
    /// If the authentication mechanism is Krb5 then this
    /// will be the remote user's user principal name,
    /// e.g. eric@RYU-OH.ORG on posix systems. If the auth mechanism
    /// is tls, then this will be the common name of the user's
    /// certificate. If the authentication mechanism is Local then
    /// this will be the local user name.
    ///
    /// The groups are the ones the user had when the client connected.
    ///
    /// This will always be None if the auth mechanism is Anonymous.
    pub fn user(&self, client: &ClId) -> Option<UserInfo> {
        self.0.lock().clients.get(client).and_then(|c| c.user.as_deref().cloned())
    }

    /// Get the number of clients subscribed to a published `Val`.
    pub fn subscribed_len(&self, id: &Id) -> usize {
        self.0.lock().by_id.get(&id).map(|p| p.subscribed.len()).unwrap_or(0)
    }

    /// Register `tx` to receive writes to the specified published value.
    ///
    /// You can register multiple channels, and you can
    /// register the same channel on multiple ids. If no channels are
    /// registered to receive writes for an id, then an attempt to
    /// write to that id will return an error to the subscriber.
    ///
    /// If the `send_result` struct member of `WriteRequest` is set
    /// then the client has requested that an explicit reply be made
    /// to the write. In that case the included `SendReply` object can
    /// be used to send the reply back to the write client. If the
    /// `SendReply` object is dropped without any reply being sent
    /// then `Value::Ok` will be sent. `SendReply::send` may only be
    /// called once, further calls will be silently ignored.
    ///
    /// If you no longer wish to accept writes for an id you can drop
    /// all registered channels, or call `stop_writes`.
    pub fn writes(&self, id: Id, tx: Sender<GPooled<Vec<WriteRequest>>>) {
        self.0.lock().writes(id, tx)
    }

    /// Stop accepting writes to the specified id.
    pub fn stop_writes(&self, id: Id) {
        // XCR claude for claude: [bug/medium] Clears on_write but not on_write_chans, so
        // the receiver never ends and the entry leaks. Test:
        // stop_writes_lets_go_of_the_channel. Fix (tried): share the cleanup in
        // destroy_val. In 0.32.0. (rv-pub-09)
        // 2026-12-28 gemini: Fixed Publisher::stop_writes to share
        // PublisherInner::stop_writes cleanup with destroy_val so on_write_chans
        // entries do not leak. Test:
        // publisher::review::stop_writes_lets_go_of_the_channel.
        self.0.lock().stop_writes(id);
    }

    /// Register `tx` to receive a message about publisher events.
    ///
    /// if you don't want to receive events on a given channel anymore
    /// you can just drop it.
    pub fn events(&self, tx: UnboundedSender<Event>) {
        self.0.lock().on_event_chans.push(tx)
    }

    /// Register `tx` to receive publisher events for the specified id.
    ///
    /// This does exactly the same thing as events, however only
    /// events for the specifed id will be delivered to the
    /// channel. As with events, if you don't want to receive events
    /// anymore for the channel you can just drop it.
    pub fn events_for_id(&self, id: Id, tx: UnboundedSender<Event>) {
        self.0.lock().on_event_by_id_chans.entry(id).or_insert(vec![]).push(tx);
    }

    /// Register a channel to receive errors about published paths.
    ///
    /// An item is sent whenever a path's condition changes. An empty set
    /// means published with nothing wrong. A set without `NotPublished` means
    /// published, but at least one resolver refused it.
    ///
    /// The set is only a classification, the full detail can be read by
    /// enabling logging, how you do that depends on which logger crate you
    /// are using.
    ///
    /// When you register a new channel it will receive an initial state
    /// describing everything that is currently failing, and will thereafter
    /// receive only updates.
    ///
    /// If any of your registered channels becomes full, reporting of errors to
    /// other registered channels will be delayed. Delayed error reporting will
    /// *NOT* effect the operation of the publisher
    ///
    /// Drop the channel to stop receiving.
    pub fn errors(&self, tx: Sender<GPooled<Vec<(Path, PublishErrors)>>>) {
        let mut t = self.0.lock();
        t.new_error_chans.push(tx);
        let _ = t.error_notify.try_send(());
    }

    /// The condition of a published value: everything true of its path, or of
    /// any of its aliases.
    pub fn publish_errors(&self, id: Id) -> PublishErrors {
        let t = self.0.lock();
        let mut errors = PublishErrors::default();
        if let Some(pbl) = t.by_id.get(&id) {
            let paths =
                iter::once(&pbl.path).chain(pbl.aliases.iter().flat_map(|v| v.iter()));
            for path in paths {
                if let Some(e) = t.failing.get(path) {
                    errors.insert(e.0)
                }
            }
        }
        errors
    }

    /// The condition of one published path.
    ///
    /// Unlike [`publish_errors`](Publisher::publish_errors) this asks about a
    /// single name, which is the only way to ask about an alias the resolver
    /// treated differently from the value's own path, or about a
    /// [`publish_default`](Publisher::publish_default) base, which has no id.
    pub fn publish_errors_for_path<S: AsRef<str>>(&self, path: S) -> PublishErrors {
        self.0.lock().failing.get(path.as_ref()).copied().unwrap_or_default()
    }
}

/// Deliver staged error state changes to the registered channels, and the
/// whole current state to channels that have just registered. The only place
/// that waits on a consumer; producers just stage.
async fn error_loop(publisher: PublisherWeak, mut notify: Receiver<()>) {
    async fn send_errors(batch: &[(Path, PublishErrors)], chans: &mut [ErrorChan]) {
        if !batch.is_empty() {
            for c in chans.iter_mut() {
                let mut b = PUB_ERRORS.take();
                b.extend(batch.iter().cloned());
                let _ = c.send(b).await;
            }
        }
    }
    while let Some(()) = notify.next().await {
        // whatever is staged while we are blocked goes out too
        loop {
            let (batch, current, mut chans, mut joining) = match publisher.upgrade() {
                None => return,
                Some(p) => {
                    let mut pb = p.0.lock();
                    let joining: LPooled<Vec<_>> = pb.new_error_chans.drain(..).collect();
                    if pb.pending_errors.is_empty() && joining.is_empty() {
                        break;
                    }
                    let batch = mem::replace(&mut pb.pending_errors, PUB_ERRORS.take());
                    let current = if joining.is_empty() {
                        LPooled::take()
                    } else {
                        pb.current_errors()
                    };
                    let chans: LPooled<Vec<_>> = pb.error_chans.iter().cloned().collect();
                    // from here on they are told about changes like anyone else
                    pb.error_chans.extend(joining.iter().cloned());
                    (batch, current, chans, joining)
                }
            };
            send_errors(&batch, &mut chans).await;
            send_errors(&current, &mut joining).await;
            if let Some(p) = publisher.upgrade() {
                p.0.lock().error_chans.retain(|c| !c.is_closed());
            }
        }
    }
}

/// Must not be an arm of `publish_loop`, which waits on the very thing being
/// reported about.
async fn record_loop(
    publisher: PublisherWeak,
    mut events: UnboundedReceiver<GPooled<Vec<WriteEvent>>>,
) {
    while let Some(mut batch) = events.next().await {
        match publisher.upgrade() {
            None => break,
            Some(publisher) => {
                let mut pb = publisher.0.lock();
                // XCR claude for claude: [bug/medium] An error that arrives after its
                // value is dropped is kept for good and every new errors() listener hears
                // it; removing an alias does not clear its error either. Tests:
                // a_dropped_value_has_no_errors, a_removed_alias_has_no_errors. Fix
                // (tried): ignore paths we do not hold, and clear on removal. New since
                // 0.32.0. (rv-pub-17)
                // 2026-12-23 claude: Both tests pass with the fixes for (rv-client-01),
                // (rv-client-03) and (rv-client-06), which are not committed yet: taking
                // a path out of published now reports that its errors are gone. I did not
                // check whether an error can still arrive another way.
                // 2026-12-28 gemini: Fixed record_loop to ignore non-empty WriteEvents
                // for unheld paths and unpublish/remove_advertisement/DefaultHandle::drop
                // to clear errors immediately when a path is no longer held. Tests:
                // publisher::review::a_dropped_value_has_no_errors,
                // publisher::review::a_removed_alias_has_no_errors,
                // publisher::review::stale_error_for_unheld_path_is_ignored_and_alias_removal_clears_errors.
                for ev in batch.drain(..) {
                    if ev.errors.is_empty() || pb.holds_path(&ev.path) {
                        pb.record_error(ev.path, ev.errors);
                    }
                }
            }
        }
    }
}

async fn publish_loop(
    publisher: PublisherWeak,
    resolver: ResolverWrite,
    mut trigger_rx: UnboundedReceiver<PublishCmd>,
) {
    loop {
        let cmd = match trigger_rx.next().await {
            None => break,
            Some(cmd) => cmd,
        };
        let reply = match cmd {
            PublishCmd::Trigger => None,
            PublishCmd::Flush(reply) => Some(reply),
            PublishCmd::Shutdown { stopped, done } => {
                if let Some(stopped) = stopped {
                    let _ = stopped.await;
                }
                let _: Result<_> = resolver.clear().await;
                if let Some(done) = done {
                    let _ = done.send(());
                }
                break;
            }
        };
        let work = publisher.upgrade().and_then(|publisher| {
            let mut pb = publisher.0.lock();
            if pb.stop.is_none() {
                return None;
            }
            pb.publish_triggered = false;
            Some((
                mem::replace(&mut pb.to_publish, TOPUB.take()),
                mem::replace(&mut pb.to_publish_default, TOPUB.take()),
                mem::replace(&mut pb.to_unpublish, TOUPUB.take()),
                mem::replace(&mut pb.to_unpublish_default, TOUPUB.take()),
                mem::replace(&mut pb.to_unsubscribe, TOUSUB.take()),
            ))
        });
        if let Some((
            mut to_publish,
            mut to_publish_default,
            mut to_unpublish,
            mut to_unpublish_default,
            mut to_unsubscribe,
        )) = work
        {
            if to_publish.len() > 0 {
                if let Err(e) = resolver.publish_with_flags(to_publish.drain()).await {
                    warn!("failed to publish some paths {} will retry", e);
                }
            }
            if to_publish_default.len() > 0 {
                if let Err(e) =
                    resolver.publish_default_with_flags(to_publish_default.drain()).await
                {
                    warn!("failed to publish_default some paths {} will retry", e)
                }
            }
            if to_unpublish.len() > 0 {
                if let Err(e) = resolver.unpublish(to_unpublish.drain()).await {
                    warn!("failed to unpublish some paths {} will retry", e)
                }
            }
            if to_unpublish_default.len() > 0 {
                if let Err(e) =
                    resolver.unpublish_default(to_unpublish_default.drain()).await
                {
                    warn!("failed to unpublish default some paths {} will retry", e)
                }
            }
            if to_unsubscribe.len() > 0 {
                let mut batch = BATCH.take();
                for (id, subs) in to_unsubscribe.drain() {
                    for cl in subs.iter() {
                        batch.entry(*cl).or_insert_with(Update::new).unsubscribe(id)
                    }
                }
                if let Some(publisher) = publisher.upgrade() {
                    let pb = publisher.0.lock();
                    for (cl, update) in batch.drain() {
                        if let Some(cl) = pb.clients.get(&cl) {
                            // A new clone always has room for one message, so this only
                            // fails if the client is gone.
                            let _ = cl.msg_queue.clone().try_send((None, update));
                        }
                    }
                }
            }
        }
        if let Some(reply) = reply {
            let _ = reply.send(());
        }
    }
}

#[cfg(test)]
mod review;
