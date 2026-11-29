//! Network faults for tests: links that carry nothing between members.
//! Built for this crate's tests, and with the `fault-injection` feature for
//! test harnesses that partition real clusters; never in a normal build.

use std::net::SocketAddr;
use std::sync::Mutex;

static BLOCKED: Mutex<Vec<(SocketAddr, SocketAddr)>> = Mutex::new(Vec::new());

fn list() -> std::sync::MutexGuard<'static, Vec<(SocketAddr, SocketAddr)>> {
    BLOCKED.lock().unwrap_or_else(|e| e.into_inner())
}

/// Cut the link between members `a` and `b`, both ways, for nodes in this
/// process: neither dials nor sends to the other.
pub fn block(a: SocketAddr, b: SocketAddr) {
    list().push((a, b));
}

pub fn unblock(a: SocketAddr, b: SocketAddr) {
    list().retain(|&p| p != (a, b) && p != (b, a));
}

/// Replace every cut link at once.
pub fn set(pairs: Vec<(SocketAddr, SocketAddr)>) {
    *list() = pairs;
}

/// Every request between members passes here (`conn`, `rpc_direct`).
pub(crate) fn blocked(a: SocketAddr, b: SocketAddr) -> bool {
    list().iter().any(|&p| p == (a, b) || p == (b, a))
}
