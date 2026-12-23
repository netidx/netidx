//! What the tests of this crate and of those built on it share.

use std::net::Ipv4Addr;
use tokio::net::TcpSocket;

/// A free loopback port, for a server that has to start, or start again, on an
/// address its clients already know.
///
/// On Linux it is this process's until it exits: nothing that asks for any
/// free port is given it, but a listener that sets `SO_REUSEADDR`, as tokio's
/// and std's do, can bind it, and while none has connections are refused.
/// Other systems don't allow that second bind, so there it can be taken before
/// the server has it.
pub fn free_port() -> u16 {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let port = socket.local_addr().unwrap().port();
    if cfg!(target_os = "linux") {
        std::mem::forget(socket)
    }
    port
}
