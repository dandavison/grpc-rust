/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

use std::any::Any;
use std::fmt;

/// The address a [`Listener`](super::Listener) is bound to.
///
/// All implementations provide a human-readable string via [`Display`].
/// Callers needing structured data (e.g. `std::net::SocketAddr`) can
/// downcast via [`as_any`](ListenerAddress::as_any) and
/// [`downcast_ref`](Any::downcast_ref).
///
/// This is analogous to Go's `net.Addr` interface.
pub trait ListenerAddress: fmt::Display + Send + Sync + 'static {
    /// Returns the network type (e.g. `"tcp"`, `"unix"`, `"inmemory"`).
    fn network(&self) -> &str;

    /// Enables downcasting to a concrete address type.
    fn as_any(&self) -> &dyn Any;
}

// ---------------------------------------------------------------------------
// impl ListenerAddress for std::net::SocketAddr
// ---------------------------------------------------------------------------

impl ListenerAddress for std::net::SocketAddr {
    fn network(&self) -> &str {
        "tcp"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

// ---------------------------------------------------------------------------
// UnixListenerAddress
// ---------------------------------------------------------------------------

/// Address for a Unix socket listener.
pub(crate) struct UnixListenerAddress {
    path: String,
}

impl UnixListenerAddress {
    /// Creates a new Unix listener address.
    pub(crate) fn new(path: String) -> Self {
        Self { path }
    }

    /// Returns the socket path.
    pub(crate) fn path(&self) -> &str {
        &self.path
    }
}

impl ListenerAddress for UnixListenerAddress {
    fn network(&self) -> &str {
        "unix"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl fmt::Display for UnixListenerAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    // -- SocketAddr as ListenerAddress --

    #[test]
    fn socket_addr_network_is_tcp() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        assert_eq!(addr.network(), "tcp");
    }

    #[test]
    fn socket_addr_display() {
        let addr: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        assert_eq!(addr.to_string(), "127.0.0.1:8080");
    }

    #[test]
    fn socket_addr_downcast_via_as_any() {
        let addr: SocketAddr = "[::1]:443".parse().unwrap();
        let any_ref = addr.as_any();
        let downcasted = any_ref
            .downcast_ref::<SocketAddr>()
            .expect("downcast failed");
        assert_eq!(*downcasted, addr);
    }

    // -- UnixListenerAddress --

    #[test]
    fn unix_address_path() {
        let addr = UnixListenerAddress::new("/tmp/grpc.sock".to_string());
        assert_eq!(addr.path(), "/tmp/grpc.sock");
    }

    #[test]
    fn unix_address_network_is_unix() {
        let addr = UnixListenerAddress::new("/tmp/grpc.sock".to_string());
        assert_eq!(addr.network(), "unix");
    }

    #[test]
    fn unix_address_display() {
        let addr = UnixListenerAddress::new("/var/run/server.sock".to_string());
        assert_eq!(addr.to_string(), "/var/run/server.sock");
    }

    #[test]
    fn unix_address_downcast_via_as_any() {
        let addr = UnixListenerAddress::new("/tmp/test.sock".to_string());
        let any_ref = addr.as_any();
        let downcasted = any_ref
            .downcast_ref::<UnixListenerAddress>()
            .expect("downcast failed");
        assert_eq!(downcasted.path(), "/tmp/test.sock");
    }
}
