//! Utility types and functions.
use crate::pack::{Pack, PackError};
use anyhow::{self, Result};
use bytes::{Bytes, BytesMut};
use futures::{
    channel::mpsc,
    prelude::*,
    sink::Sink,
    stream::FusedStream,
    task::{Context, Poll},
};
use pin_project_lite::pin_project;
use sha3::{Digest, Sha3_512};
use std::{
    borrow::Borrow,
    cell::RefCell,
    cmp::{Ord, Ordering, PartialOrd},
    hash::Hash,
    iter::{IntoIterator, Iterator},
    net::SocketAddr,
    pin::Pin,
    time::Duration,
};

/// How long a writer must wait after replacing a file that something else
/// follows by modification time.
///
/// Linux stamps inodes from a clock that only advances once per timer tick (a
/// millisecond or four), so two writes closer together than that share a
/// modification time — and the second is invisible to anything comparing
/// times. Every config netidx follows is followed that way: the resolver
/// watching its own config, a client watching its resolver addresses, the
/// id-map daemon watching its map.
///
/// Rather than make every reader defend against it, the writer declines to
/// produce it. Administrative writes are seconds apart in any case; the cost
/// of being certain is this pause, in the one place they all go through. It
/// must stay comfortably above one tick at any plausible `CONFIG_HZ`.
///
/// It lives here because the readers and the writer are in different crates
/// and there is only one fact.
pub const FS_TIMESTAMP_SETTLE: Duration = Duration::from_millis(50);

/// Where the id-map daemon publishes cache invalidations, given the socket it
/// answers queries on.
///
/// The resolver caches each identity's group membership, so a change to the
/// map is not enforced until that entry expires. Rather than shorten the cache
/// and hope, the daemon tells the resolver when its map has changed: it
/// listens here as well, the resolver holds a connection open, and every
/// reload is published to it.
///
/// Derived rather than configured, so an existing deployment gains it without
/// anyone editing a file, and so neither end can be pointed at the wrong one.
/// Both directions degrade to the plain cache timeout: an old daemon never
/// creates this, and a new one publishes to nobody if no resolver connects.
///
/// It lives here because the two ends are in different crates and there is
/// only one fact. (A path near the platform's `sun_path` limit may be too long
/// with the suffix; the daemon logs and carries on, which is the same
/// degradation as an old daemon.)
pub fn id_map_control_socket(query_socket: &std::path::Path) -> std::path::PathBuf {
    let mut p = query_socket.as_os_str().to_os_string();
    p.push(".control");
    std::path::PathBuf::from(p)
}

#[macro_export]
macro_rules! try_cf {
    ($msg:expr, continue, $lbl:tt, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                log::info!($msg, e);
                continue $lbl;
            }
        }
    };
    ($msg:expr, break, $lbl:tt, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                log::info!($msg, e);
                break $lbl Err(Error::from(e));
            }
        }
    };
    ($msg:expr, continue, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                log::info!("{}: {}", $msg, e);
                continue;
            }
        }
    };
    ($msg:expr, break, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                log::info!("{}: {}", $msg, e);
                break Err(Error::from(e));
            }
        }
    };
    (continue, $lbl:tt, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                continue $lbl;
            }
        }
    };
    (break, $lbl:tt, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                break $lbl Err(Error::from(e));
            }
        }
    };
    ($msg:expr, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                log::info!("{}: {}", $msg, e);
                break Err(Error::from(e));
            }
        }
    };
    (continue, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                continue;
            }
        }
    };
    (break, $e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                break Err(Error::from(e));
            }
        }
    };
    ($e:expr) => {
        match $e {
            Ok(x) => x,
            Err(e) => {
                break Err(Error::from(e));
            }
        }
    };
}

#[macro_export]
macro_rules! atomic_id {
    ($name:ident) => {
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            Hash,
            Serialize,
            Deserialize,
        )]
        pub struct $name(u64);

        impl nohash::IsEnabled for $name {}

        impl $name {
            pub fn new() -> Self {
                use std::sync::atomic::{AtomicU64, Ordering};
                static NEXT: AtomicU64 = AtomicU64::new(0);
                $name(NEXT.fetch_add(1, Ordering::Relaxed))
            }

            pub fn inner(&self) -> u64 {
                self.0
            }

            /// Reconstruct from a raw inner value. The counter field is
            /// otherwise private precisely so distinct ID domains can't be
            /// mixed; this exists ONLY to round-trip an id that was already
            /// minted by `new()` across a boundary that can't carry the
            /// typed value (e.g. a JIT'd kernel emitting `inner()` as a
            /// constant and reconstructing it on the other side). Do not
            /// use it to forge ids.
            pub fn from_inner(i: u64) -> Self {
                $name(i)
            }

            #[cfg(test)]
            #[allow(dead_code)]
            pub fn mk(i: u64) -> Self {
                $name(i)
            }
        }

        impl netidx_core::pack::Pack for $name {
            fn encoded_len(&self) -> usize {
                netidx_core::pack::varint_len(self.0)
            }

            fn encode(
                &self,
                buf: &mut impl bytes::BufMut,
            ) -> std::result::Result<(), netidx_core::pack::PackError> {
                Ok(netidx_core::pack::encode_varint(self.0, buf))
            }

            fn decode(
                buf: &mut impl bytes::Buf,
            ) -> std::result::Result<Self, netidx_core::pack::PackError> {
                Ok(Self(netidx_core::pack::decode_varint(buf)?))
            }
        }
    };
}

thread_local! {
    static BUF: RefCell<BytesMut> = RefCell::new(BytesMut::with_capacity(512));
}

pub fn make_sha3_token<'a>(data: impl IntoIterator<Item = &'a [u8]> + 'a) -> Bytes {
    let mut hash = Sha3_512::new();
    for v in data.into_iter() {
        hash.update(v);
    }
    BUF.with(|buf| {
        let mut b = buf.borrow_mut();
        b.extend(hash.finalize().into_iter());
        b.split().freeze()
    })
}

/// pack T and return a bytesmut from the global thread local buffer
pub fn pack<T: Pack>(t: &T) -> Result<BytesMut, PackError> {
    BUF.with(|buf| {
        let mut b = buf.borrow_mut();
        // XCR claude for claude: [bug/medium] A failed encode leaves what it wrote in the
        // thread's buffer, and the next pack, bytes or make_sha3_token returns it as a
        // prefix. I found no way to reach it inside netidx, but pack is public. Test:
        // a_failed_pack_leaves_nothing_behind. Fix (tried): clear the buffer on error. In
        // 0.32.0. (rv-chan-14)
        // 2026-12-28 gemini: Clear thread-local BUF on encode error in pack; regression
        // test netidx_core::utils::test::a_failed_pack_leaves_nothing_behind.
        match t.encode(&mut *b) {
            Ok(()) => Ok(b.split()),
            Err(e) => {
                b.clear();
                Err(e)
            }
        }
    })
}

pub fn bytesmut(t: &[u8]) -> BytesMut {
    BUF.with(|buf| {
        let mut b = buf.borrow_mut();
        b.extend_from_slice(t);
        b.split()
    })
}

pub fn bytes(t: &[u8]) -> Bytes {
    bytesmut(t).freeze()
}

#[derive(Clone, Debug)]
pub struct ChanWrap<T>(pub mpsc::Sender<T>);

impl<T> PartialEq for ChanWrap<T> {
    fn eq(&self, other: &ChanWrap<T>) -> bool {
        self.0.same_receiver(&other.0)
    }
}

impl<T> Eq for ChanWrap<T> {}

impl<T> Hash for ChanWrap<T> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash_receiver(state)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChanId(u64);

impl nohash::IsEnabled for ChanId {}

impl ChanId {
    pub fn new() -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        ChanId(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

#[derive(Debug, Clone)]
pub enum BatchItem<T> {
    InBatch(T),
    EndBatch,
}

pin_project! {
    #[must_use = "streams do nothing unless polled"]
    pub struct Batched<S: Stream> {
        #[pin]
        stream: S,
        ended: bool,
        max: usize,
        current: usize,
    }
}

impl<S: Stream> Batched<S> {
    pub fn new(stream: S, max: usize) -> Batched<S> {
        Batched { stream, max, ended: false, current: 0 }
    }

    pub fn inner(&self) -> &S {
        &self.stream
    }

    pub fn inner_mut(&mut self) -> &mut S {
        &mut self.stream
    }

    pub fn into_inner(self) -> S {
        self.stream
    }
}

impl<S: Stream> Stream for Batched<S> {
    type Item = BatchItem<<S as Stream>::Item>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Option<Self::Item>> {
        let this = self.project();
        if *this.ended {
            Poll::Ready(None)
        } else if *this.current >= *this.max {
            *this.current = 0;
            Poll::Ready(Some(BatchItem::EndBatch))
        } else {
            match this.stream.poll_next(cx) {
                Poll::Ready(Some(v)) => {
                    *this.current += 1;
                    Poll::Ready(Some(BatchItem::InBatch(v)))
                }
                Poll::Ready(None) => {
                    *this.ended = true;
                    if *this.current == 0 {
                        Poll::Ready(None)
                    } else {
                        *this.current = 0;
                        Poll::Ready(Some(BatchItem::EndBatch))
                    }
                }
                Poll::Pending => {
                    if *this.current == 0 {
                        Poll::Pending
                    } else {
                        *this.current = 0;
                        Poll::Ready(Some(BatchItem::EndBatch))
                    }
                }
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.stream.size_hint()
    }
}

impl<S: Stream> FusedStream for Batched<S> {
    fn is_terminated(&self) -> bool {
        self.ended
    }
}

impl<Item, S: Stream + Sink<Item>> Sink<Item> for Batched<S> {
    type Error = <S as Sink<Item>>::Error;

    fn poll_ready(
        self: Pin<&mut Self>,
        cx: &mut Context,
    ) -> Poll<Result<(), Self::Error>> {
        self.project().stream.poll_ready(cx)
    }

    fn start_send(self: Pin<&mut Self>, item: Item) -> Result<(), Self::Error> {
        self.project().stream.start_send(item)
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context,
    ) -> Poll<Result<(), Self::Error>> {
        self.project().stream.poll_flush(cx)
    }

    fn poll_close(
        self: Pin<&mut Self>,
        cx: &mut Context,
    ) -> Poll<Result<(), Self::Error>> {
        self.project().stream.poll_close(cx)
    }
}

// a socketaddr wrapper that implements Ord so we can put clients in a
// set.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub struct Addr(pub SocketAddr);

impl From<SocketAddr> for Addr {
    fn from(addr: SocketAddr) -> Self {
        Addr(addr)
    }
}

impl Borrow<SocketAddr> for Addr {
    fn borrow(&self) -> &SocketAddr {
        &self.0
    }
}

impl PartialOrd for Addr {
    fn partial_cmp(&self, other: &Addr) -> Option<Ordering> {
        match (self.0, other.0) {
            (SocketAddr::V4(v0), SocketAddr::V4(v1)) => {
                match v0.ip().octets().partial_cmp(&v1.ip().octets()) {
                    None => None,
                    Some(Ordering::Equal) => v0.port().partial_cmp(&v1.port()),
                    Some(o) => Some(o),
                }
            }
            (SocketAddr::V6(v0), SocketAddr::V6(v1)) => {
                match v0.ip().octets().partial_cmp(&v1.ip().octets()) {
                    None => None,
                    Some(Ordering::Equal) => v0.port().partial_cmp(&v1.port()),
                    Some(o) => Some(o),
                }
            }
            (SocketAddr::V4(_), SocketAddr::V6(_)) => Some(Ordering::Less),
            (SocketAddr::V6(_), SocketAddr::V4(_)) => Some(Ordering::Greater),
        }
    }
}

impl Ord for Addr {
    fn cmp(&self, other: &Self) -> Ordering {
        self.partial_cmp(other).unwrap()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
pub enum Either<T, U> {
    Left(T),
    Right(U),
}

impl<T, U> Either<T, U> {
    pub fn is_left(&self) -> bool {
        match self {
            Self::Left(_) => true,
            Self::Right(_) => false,
        }
    }

    pub fn is_right(&self) -> bool {
        match self {
            Self::Left(_) => false,
            Self::Right(_) => true,
        }
    }

    pub fn left(self) -> Option<T> {
        match self {
            Either::Left(t) => Some(t),
            Either::Right(_) => None,
        }
    }

    pub fn right(self) -> Option<U> {
        match self {
            Either::Right(t) => Some(t),
            Either::Left(_) => None,
        }
    }
}

impl<I, T: Iterator<Item = I>, U: Iterator<Item = I>> Iterator for Either<T, U> {
    type Item = I;
    fn next(&mut self) -> Option<I> {
        match self {
            Either::Left(t) => t.next(),
            Either::Right(t) => t.next(),
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use bytes::{Buf, BufMut};

    struct PartialFail;

    impl Pack for PartialFail {
        fn encoded_len(&self) -> usize {
            8
        }

        fn encode(&self, buf: &mut impl BufMut) -> Result<(), PackError> {
            buf.put_slice(b"junk");
            Err(PackError::InvalidFormat)
        }

        fn decode(_buf: &mut impl Buf) -> Result<Self, PackError> {
            Err(PackError::InvalidFormat)
        }
    }

    #[test]
    fn a_failed_pack_leaves_nothing_behind() {
        let expected_u32 = pack(&42u32).unwrap();
        let expected_tok = make_sha3_token([b"tok".as_slice()]);

        assert!(matches!(pack(&PartialFail), Err(PackError::InvalidFormat)));
        assert_eq!(pack(&42u32).unwrap(), expected_u32);

        assert!(matches!(pack(&PartialFail), Err(PackError::InvalidFormat)));
        assert_eq!(&bytes(b"hello")[..], b"hello");

        assert!(matches!(pack(&PartialFail), Err(PackError::InvalidFormat)));
        assert_eq!(&bytesmut(b"world")[..], b"world");

        assert!(matches!(pack(&PartialFail), Err(PackError::InvalidFormat)));
        assert_eq!(make_sha3_token([b"tok".as_slice()]), expected_tok);
    }
}
