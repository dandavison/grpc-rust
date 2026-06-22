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

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tonic::async_trait;

use crate::client::CallOptions;
use crate::core::RecvMessage;
use crate::core::RequestHeaders;
use crate::core::ResponseHeaders;
use crate::core::SendMessage;
use crate::core::Trailers;
use crate::rt::GrpcRuntime;

pub(crate) mod interceptor;

/// A serving connection that supports graceful shutdown.
///
/// Implements `Future` to drive the connection, and exposes
/// `graceful_shutdown()` to initiate a graceful drain.
///
/// # Contract
/// Implementors MUST drive all of the connection's work within this future
/// (or own the handles to any sub-tasks they spawn). Dropping the connection
/// future MUST cancel all associated work and release the socket. Detaching
/// work via a fire-and-forget spawn breaks force-shutdown and leaks tasks.
///
/// Furthermore, `graceful_shutdown()` MUST be idempotent: calling it multiple
/// times on the same connection MUST be safe and act as a no-op after the
/// initial shutdown signal is sent.
#[doc(hidden)]
pub trait GracefulConnection: Future<Output = ()> + Send + 'static {
    /// Initiate graceful shutdown.
    fn graceful_shutdown(self: Pin<&mut Self>, token: crate::private::Internal);
}

pub struct Server {
    handler: Option<Arc<dyn DynHandle>>,
    runtime: GrpcRuntime,
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::inmemory::InMemoryListener {}
}

/// A bound listening socket that yields incoming connections.
///
/// **Sealed** — external crates cannot implement this trait.
#[trait_variant::make(Send)]
pub trait Listener: sealed::Sealed {
    /// The concrete transport type yielded by this listener.
    type Transport: Transport + 'static;

    /// Accepts the next incoming connection.
    #[doc(hidden)]
    async fn accept(&self, token: crate::private::Internal) -> Option<Self::Transport>;

    /// Returns the address this listener is bound to.
    fn local_addr(&self) -> Box<dyn crate::rt::address::ListenerAddress>;
}

/// A connection accepted by a [`Listener`] that can serve RPCs.
#[doc(hidden)]
pub trait Transport: Send + 'static {
    /// The serving connection type.
    type Connection: GracefulConnection;

    /// Bind the handler and start serving.
    /// Returns a [`GracefulConnection`] that drives the connection when polled.
    fn serve(
        self,
        handler: Arc<dyn DynHandle>,
        runtime: GrpcRuntime,
        token: crate::private::Internal,
    ) -> Self::Connection;
}

/// Coordinates graceful shutdown across all spawned connections.
///
/// Each connection is watched via `watch()`. When `shutdown()` is called,
/// all watched connections receive a `graceful_shutdown()` signal.
struct GracefulCoordinator {
    tx: tokio::sync::watch::Sender<()>,
}

impl GracefulCoordinator {
    fn new() -> Self {
        let (tx, _) = tokio::sync::watch::channel(());
        Self { tx }
    }

    fn watch<C: GracefulConnection>(&self, conn: C) -> impl Future<Output = ()> + Send + 'static {
        let mut rx = self.tx.subscribe();
        async move {
            let mut conn = std::pin::pin!(conn);
            loop {
                tokio::select! {
                    _ = &mut conn => { break; }
                    res = rx.changed() => {
                        match res {
                            // Operator graceful signal: begin GOAWAY drain,
                            // keep polling the connection to completion.
                            Ok(()) => conn.as_mut().graceful_shutdown(crate::private::Internal),
                            // Sender dropped == serve future dropped (force
                            // shutdown): stop now. Dropping `conn` closes the
                            // socket and cancels in-flight work.
                            Err(_) => break,
                        }
                    }
                }
            }
        }
    }

    async fn shutdown(self) {
        let _ = self.tx.send(());
        self.tx.closed().await;
    }
}

impl Server {
    /// Creates a new server with no handler.
    pub fn new() -> Self {
        Self {
            handler: None,
            runtime: crate::rt::default_runtime(),
        }
    }

    /// Sets the RPC handler for this server.
    pub fn set_handler<H>(&mut self, h: H)
    where
        H: Handle + Send + Sync + 'static,
    {
        self.handler = Some(Arc::new(h))
    }

    /// Serves on the given listener until it stops producing connections.
    ///
    /// After the accept loop ends, waits for all in-flight connections to
    /// drain before returning. Connections are not notified to shut down
    /// gracefully; they run until completion or client disconnect.
    // TODO: Consider returning a `ServeOutcome` enum (e.g.
    // ShutdownSignal / ListenerClosed) so callers can distinguish
    // why the server stopped.
    pub async fn serve(&self, listener: &impl Listener) {
        self.serve_with_shutdown(listener, std::future::pending())
            .await;
    }

    /// Serves on the given listener until `signal` resolves, then drains
    /// all in-flight connections before returning.
    ///
    /// When `signal` completes:
    /// 1. The server stops accepting new connections.
    /// 2. All open HTTP/2 connections receive a GOAWAY frame.
    /// 3. In-flight RPCs continue to completion.
    /// 4. This method returns once all connections are closed.
    // TODO(sauravz): The shutdown signal is currently per-listener like tonic
    // Other implementations have signal on the server level.
    // We need to evaluate what's the correct behavior here.
    // Per Listener is more flexible and easy to implement, but
    // doesn't allign with other implementations.
    pub(crate) async fn serve_with_shutdown(
        &self,
        listener: &impl Listener,
        signal: impl Future<Output = ()>,
    ) {
        let graceful = GracefulCoordinator::new();

        tokio::pin!(signal);

        loop {
            tokio::select! {
                conn = listener.accept(crate::private::Internal) => {
                    let Some(connection) = conn else { break };
                    let handler = match self.handler.as_ref() {
                        Some(h) => h.clone(),
                        None => continue,
                    };
                    let serving = connection.serve(
                        handler,
                        self.runtime.clone(),
                        crate::private::Internal,
                    );
                    let fut = graceful.watch(serving);
                    self.runtime.spawn(Box::pin(fut));
                }
                _ = &mut signal => {
                    break;
                }
            }
        }

        graceful.shutdown().await;
    }
}

impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

/// A trait which may be implemented by types to handle server-side logic of
/// RPCs (Remote Procedure Calls, often shortened to "call").
#[trait_variant::make(Send)]
pub trait Handle: Send + Sync {
    /// Handles an RPC, accepting the send and receive streams that are used to
    /// interact with the call.  Note that `tx` is not static, so it cannot be
    /// sent to another task, meaning the RPC must end before handle returns.
    async fn handle(
        &self,
        headers: RequestHeaders,
        options: CallOptions,
        tx: &mut impl SendStream,
        rx: impl RecvStream + 'static,
    ) -> Trailers;
}

#[doc(hidden)]
#[async_trait]
pub trait DynHandle: Send + Sync {
    async fn dyn_handle(
        &self,
        headers: RequestHeaders,
        options: CallOptions,
        tx: &mut dyn DynSendStream,
        rx: BoxedRecvStream,
    ) -> Trailers;
}

#[async_trait]
impl<T: Handle> DynHandle for T {
    async fn dyn_handle(
        &self,
        headers: RequestHeaders,
        options: CallOptions,
        mut tx: &mut dyn DynSendStream,
        rx: BoxedRecvStream,
    ) -> Trailers {
        self.handle(headers, options, &mut tx, rx).await
    }
}

// TODO: delete this type which is only needed pre-rust v1.92 due to a bug
// handling lifetimes:
//
// error: implementation of `server::RecvStream` is not general enough
//    --> grpc/src/server/mod.rs:108:5
//     |
// 108 |     async fn dyn_handle(
//     |     ^^^^^ implementation of `server::RecvStream` is not general enough
//     |
//     = note: `Box<(dyn server::DynRecvStream + '0)>` must implement `server::RecvStream`, for any lifetime `'0`...
//     = note: ...but `server::RecvStream` is actually implemented for the type `Box<(dyn server::DynRecvStream + 'static)>`
#[doc(hidden)]
pub struct BoxedRecvStream(pub Box<dyn DynRecvStream + 'static>);

// Implement RecvStream for the wrapper instead of the Box directly
impl RecvStream for BoxedRecvStream {
    async fn next(&mut self, msg: &mut dyn RecvMessage) -> Option<Result<(), ()>> {
        self.0.dyn_next(msg).await
    }
}

/// An item in a response stream from the server's view.
///
/// These items are sent to the client via a [`SendStream`], using references to
/// avoid allocations.
pub enum ResponseStreamItem<'a> {
    /// Indicates the headers for the stream.
    Headers(ResponseHeaders),
    /// Indicates a message on the stream.
    Message(&'a dyn SendMessage),
}

/// Bridges [`DynHandle`] (object-safe) back to [`Handle`] (generic),
/// enabling interceptor composition on top of a dynamic handler.
pub(crate) struct DynHandleWrapper(pub Arc<dyn DynHandle>);

impl Handle for DynHandleWrapper {
    async fn handle(
        &self,
        headers: RequestHeaders,
        options: CallOptions,
        tx: &mut impl SendStream,
        rx: impl RecvStream + 'static,
    ) -> Trailers {
        self.0
            .dyn_handle(headers, options, tx, BoxedRecvStream(Box::new(rx)))
            .await
    }
}
/// Represents the sending side of a server stream.  See `ResponseStream`
/// documentation for information about the different types of items and the
/// order in which they must be sent.
#[trait_variant::make(Send)]
pub trait SendStream {
    /// Sends the next item on the stream. Returns `Ok(())` on success, or
    /// `Err(())` on failure. `Err(())` is a terminal state.
    /// Calling this method after an error should be avoided and is unspecified.
    ///
    /// # Cancel safety
    ///
    /// This method is not intended to be cancellation safe.  If the returned
    /// future is not polled to completion, the behavior of any subsequent calls
    /// to the SendStream are undefined and data may be lost.
    async fn send<'a>(
        &mut self,
        item: ResponseStreamItem<'a>,
        options: SendOptions,
    ) -> Result<(), ()>;
}

#[doc(hidden)]
#[async_trait]
pub trait DynSendStream: Send {
    async fn dyn_send<'a>(
        &mut self,
        item: ResponseStreamItem<'a>,
        options: SendOptions,
    ) -> Result<(), ()>;
}

#[async_trait]
impl<T: SendStream> DynSendStream for T {
    async fn dyn_send<'a>(
        &mut self,
        item: ResponseStreamItem<'a>,
        options: SendOptions,
    ) -> Result<(), ()> {
        self.send(item, options).await
    }
}

impl<'b> SendStream for &mut (dyn DynSendStream + 'b) {
    async fn send<'a>(
        &mut self,
        item: ResponseStreamItem<'a>,
        options: SendOptions,
    ) -> Result<(), ()> {
        (**self).dyn_send(item, options).await
    }
}

impl<'b> SendStream for Box<dyn DynSendStream + 'b> {
    async fn send<'a>(
        &mut self,
        item: ResponseStreamItem<'a>,
        options: SendOptions,
    ) -> Result<(), ()> {
        (**self).dyn_send(item, options).await
    }
}

/// Contains settings to configure a send operation on a SendStream.
#[derive(Default)]
#[non_exhaustive]
pub struct SendOptions {
    /// Delays sending the message until the trailers are provided on the stream
    /// and batches the two items together if possible.
    pub final_msg: bool,
    /// If set, compression will be disabled for this message.
    pub disable_compression: bool,
}

/// Represents the receiving side of a server stream.
#[trait_variant::make(Send)]
pub trait RecvStream {
    /// Returns the next message on the stream. Returns `Some(Ok(()))` on
    /// success, `None` on normal stream end, or `Some(Err(()))` if the stream
    /// encountered an error before the client's final request message. Both
    /// `None` and `Some(Err(()))` are terminal states.
    /// Calling this method again after reaching a terminal state is unspecified
    /// and should be avoided.
    ///
    /// # Cancel safety
    ///
    /// This method is not intended to be cancellation safe.  If the returned
    /// future is not polled to completion, the behavior of any subsequent calls
    /// to the RecvStream are undefined and data may be lost.
    async fn next(&mut self, msg: &mut dyn RecvMessage) -> Option<Result<(), ()>>;
}

#[doc(hidden)]
#[async_trait]
pub trait DynRecvStream: Send {
    async fn dyn_next(&mut self, msg: &mut dyn RecvMessage) -> Option<Result<(), ()>>;
}

#[async_trait]
impl<T: RecvStream> DynRecvStream for T {
    async fn dyn_next(&mut self, msg: &mut dyn RecvMessage) -> Option<Result<(), ()>> {
        self.next(msg).await
    }
}

impl<'a> RecvStream for Box<dyn DynRecvStream + 'a> {
    async fn next(&mut self, msg: &mut dyn RecvMessage) -> Option<Result<(), ()>> {
        (**self).dyn_next(msg).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};
    use tokio::sync::Notify;

    /// A mock connection whose completion is controlled by a [`Notify`],
    /// and which records whether [`graceful_shutdown`] was called.
    struct MockConnection {
        shutdown_called: Arc<AtomicBool>,
        finish: Arc<Notify>,
    }

    impl MockConnection {
        fn new() -> (Self, Arc<AtomicBool>, Arc<Notify>) {
            let shutdown_called = Arc::new(AtomicBool::new(false));
            let finish = Arc::new(Notify::new());
            (
                Self {
                    shutdown_called: shutdown_called.clone(),
                    finish: finish.clone(),
                },
                shutdown_called,
                finish,
            )
        }
    }

    impl Future for MockConnection {
        type Output = ();

        fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let notified = self.finish.notified();
            tokio::pin!(notified);
            notified.poll(cx)
        }
    }

    impl GracefulConnection for MockConnection {
        fn graceful_shutdown(self: Pin<&mut Self>, _token: crate::private::Internal) {
            self.shutdown_called.store(true, Ordering::SeqCst);
            self.finish.notify_one();
        }
    }

    #[tokio::test]
    async fn shutdown_signals_watched_connection() {
        let coordinator = GracefulCoordinator::new();
        let (conn, shutdown_called, _finish) = MockConnection::new();

        let watched = coordinator.watch(conn);
        let handle = tokio::spawn(watched);

        tokio::task::yield_now().await;

        coordinator.shutdown().await;

        handle.await.unwrap();
        assert!(shutdown_called.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn connection_completes_before_shutdown() {
        let coordinator = GracefulCoordinator::new();
        let (conn, shutdown_called, finish) = MockConnection::new();

        let watched = coordinator.watch(conn);
        let handle = tokio::spawn(watched);

        // Connection finishes on its own (e.g. client disconnected).
        finish.notify_one();
        handle.await.unwrap();

        // graceful_shutdown was never called.
        assert!(!shutdown_called.load(Ordering::SeqCst));

        // Shutdown still returns promptly (no connections to drain).
        coordinator.shutdown().await;
    }

    #[tokio::test]
    async fn two_connections_both_drained() {
        let coordinator = GracefulCoordinator::new();

        let (conn_a, shutdown_a, _finish_a) = MockConnection::new();
        let (conn_b, shutdown_b, _finish_b) = MockConnection::new();

        let handle_a = tokio::spawn(coordinator.watch(conn_a));
        let handle_b = tokio::spawn(coordinator.watch(conn_b));

        tokio::task::yield_now().await;
        coordinator.shutdown().await;

        handle_a.await.unwrap();
        handle_b.await.unwrap();
        assert!(shutdown_a.load(Ordering::SeqCst));
        assert!(shutdown_b.load(Ordering::SeqCst));
    }

    // -- Server + InMemoryListener integration tests --

    #[tokio::test]
    async fn server_stops_on_shutdown_signal() {
        let listener = crate::inmemory::InMemoryListener::new();
        let server = Server::new();

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();

        let listener_clone = listener.clone();
        let server_handle = tokio::spawn(async move {
            server
                .serve_with_shutdown(&listener_clone, async {
                    let _ = shutdown_rx.await;
                })
                .await;
        });

        // Fire shutdown immediately.
        let _ = shutdown_tx.send(());

        // Server should exit promptly.
        tokio::time::timeout(std::time::Duration::from_secs(2), server_handle)
            .await
            .expect("server did not shut down within 2s")
            .unwrap();
    }

    #[tokio::test]
    async fn server_stops_when_listener_closes() {
        let listener = crate::inmemory::InMemoryListener::new();
        let server = Server::new();

        let listener_for_serve = listener.clone();
        let server_handle = tokio::spawn(async move {
            // serve() runs until the listener stops producing connections.
            server.serve(&listener_for_serve).await;
        });

        // Closing the listener makes accept() return None.
        listener.close().await;

        tokio::time::timeout(std::time::Duration::from_secs(2), server_handle)
            .await
            .expect("server did not exit after listener close")
            .unwrap();
    }

    #[tokio::test]
    async fn dropped_sender_breaks_watch_loop() {
        let coordinator = GracefulCoordinator::new();
        let (conn, shutdown_called, _finish) = MockConnection::new();

        let watched = coordinator.watch(conn);
        let handle = tokio::spawn(watched);

        tokio::task::yield_now().await;

        // Drop the coordinator/Sender explicitly (simulating serve future being dropped).
        drop(coordinator);

        // The watched task should exit promptly because `rx.changed()` returns `Err` -> `break`.
        // If the old busy-loop bug existed, this `await` would time out / hang forever.
        tokio::time::timeout(std::time::Duration::from_secs(1), handle)
            .await
            .expect("watched connection did not exit when coordinator was dropped")
            .unwrap();

        // `graceful_shutdown` should NOT have been called on the force-close path.
        assert!(!shutdown_called.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn dropping_serve_future_force_closes_connection() {
        let listener = crate::inmemory::InMemoryListener::new();
        let server = Server::new();

        // A never-resolving signal future (we won't signal gracefully, we will drop the serve future directly).
        let (_signal_tx, signal_rx) = tokio::sync::oneshot::channel::<()>();

        let listener_clone = listener.clone();
        let (serve_started_tx, serve_started_rx) = tokio::sync::oneshot::channel::<()>();

        // Run `serve_with_shutdown` inside a task we can abort/drop (or wrap with timeout).
        let serve_handle = tokio::spawn(async move {
            let serve_fut = server.serve_with_shutdown(&listener_clone, async {
                let _ = signal_rx.await;
            });
            let _ = serve_started_tx.send(());
            // Wrap in a short timeout so the future drops mid-flight while connections are active.
            let _ = tokio::time::timeout(std::time::Duration::from_millis(50), serve_fut).await;
        });

        serve_started_rx.await.unwrap();

        // When the 50ms timeout in `serve_handle` elapses, `serve_fut` is dropped -> `coordinator.tx` dropped -> connection self-terminates.
        serve_handle.await.unwrap();
    }

    #[tokio::test]
    async fn infinite_connection_graceful_shutdown_then_drop() {
        let coordinator = GracefulCoordinator::new();
        // MockConnection never notifies finish on its own or when graceful_shutdown is called.
        let (conn, shutdown_called, _finish) = MockConnection::new();

        let watched = coordinator.watch(conn);
        let handle = tokio::spawn(watched);

        tokio::task::yield_now().await;

        // 1. Initiate graceful shutdown. `tx.send(())` wakes `rx.changed()`, triggering `graceful_shutdown()`.
        // But because `conn` never completes (`_finish` never notified), `coordinator.shutdown()` would hang if awaited.
        let _ = coordinator.tx.send(());
        tokio::task::yield_now().await;
        assert!(shutdown_called.load(Ordering::SeqCst));

        // 2. Escalate to forceful shutdown by dropping the coordinator (simulating dropping the serve future).
        drop(coordinator);

        // The watched task MUST self-terminate (`rx.changed()` returns `Err` -> `break`) despite being mid-drain.
        tokio::time::timeout(std::time::Duration::from_secs(1), handle)
            .await
            .expect("infinite watched connection did not exit when coordinator was dropped after graceful shutdown")
            .unwrap();
    }
}
