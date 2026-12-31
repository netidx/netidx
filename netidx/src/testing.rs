//! What the tests of this crate and of those built on it share.

use std::{
    net::{Ipv4Addr, TcpListener},
    sync::{
        LazyLock,
        atomic::{AtomicU16, Ordering},
    },
};

/// Below the OS ephemeral port range (32768–60999 on Linux, 49152–65535 on
/// macOS and Windows) and above netidx's conventional ports (4564, 4565,
/// 5000+), so `bind(..., 0)` and outbound sockets never steal a port while a
/// test restarts a server on it.
const PORT_BASE: u16 = 10_000;
const PORT_SPAN: u16 = 20_000;

static NEXT_PORT: LazyLock<AtomicU16> = LazyLock::new(|| {
    let start = (std::process::id().wrapping_mul(997) % u32::from(PORT_SPAN)) as u16;
    AtomicU16::new(start)
});

/// A free loopback port, for a server that has to start, or start again, on an
/// address its clients already know.
pub fn free_port() -> u16 {
    for _ in 0..PORT_SPAN {
        let offset = NEXT_PORT.fetch_add(1, Ordering::Relaxed) % PORT_SPAN;
        let port = PORT_BASE + offset;
        if TcpListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok() {
            return port;
        }
    }
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap().local_addr().unwrap().port()
}
