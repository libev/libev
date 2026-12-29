/*
 * Copyright 2026 Ada Morgan, John Regan and the libev contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use crate::entities::channel::concrete::ThreadChannel;
use crate::handle::{self, socket};
use crate::utils::EventManagerProvider;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::{CompletableFuture, ScheduledThreadPoolExecutor};
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::{Manager, ManagerBase, ManagerType};
use socket2::SockAddr;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::vec;
use typedmap::TypedDashMap;

/// The core of libev. Acts as a manager for all channels. All parts of the API can be accessed starting from this
/// struct.
///
/// To create new instances use the [`DefaultSocketManagerBuilder`](crate::DefaultSocketManagerBuilder).
#[derive(Clone)]
pub struct SocketManager {
    threading_config: Arc<ThreadingConfig>,
    socket_config: Arc<SocketConfig>,
    provider: EventManagerProvider,
    context_map: Arc<OnceLock<TypedDashMap>>,
    channel_cache: Arc<ChannelCacheView>,
}

impl SocketManager {
    pub(crate) fn new(
        threading_config: ThreadingConfig,
        socket_config: SocketConfig,
        provider: EventManagerProvider,
    ) -> Self {
        Self {
            threading_config: Arc::new(threading_config),
            socket_config: Arc::new(socket_config),
            provider,
            context_map: Arc::default(),
            channel_cache: Arc::default(),
        }
    }

    pub(crate) fn provider(&self) -> &EventManagerProvider {
        &self.provider
    }

    /// Gets the value of the `TCP_NODELAY` option used for each connection.
    pub fn tcp_no_delay(&self) -> bool {
        self.socket_config.tcp_no_delay()
    }

    /// Used to determine whether or not the `SO_KEEPALIVE` option is set on each connection.
    pub fn is_keep_alive_enabled(&self) -> bool {
        self.socket_config.is_keep_alive_enabled()
    }

    /// This value is the idle time before the first keepalive probe, or `None` for the value of the operating system.
    pub fn keep_alive(&self) -> Option<Duration> {
        self.socket_config.keep_alive()
    }

    /// Used to determine whether or not `SO_REUSEPORT` is set on the sockets bound by [`bind`](Self::bind).
    pub fn is_address_shared(&self) -> bool {
        self.socket_config.is_address_shared()
    }

    /// Used to determine whether or not the IPv6 sockets bound by [`bind`](Self::bind) also accept IPv4 connections.
    pub fn is_fallback_enabled(&self) -> bool {
        self.socket_config.is_fallback_enabled()
    }

    /// Creates a new socket, which will be bound to the specified address, and returns its local address.
    ///
    /// Binding with a port number of 0 will request that the OS assigns a port to this socket, the returned address
    /// has it. Only the first address returned by `address` is used. The socket is handled by the
    /// [`socket_pool`](ManagerBase::socket_pool), the accepted connections by the
    /// [`worker_pool`](ManagerBase::worker_pool).
    ///
    /// # Errors
    ///
    /// Returns an error if the address could not be resolved or the socket could not be bound, and [`Deadlock`] if
    /// called on the thread of the [`socket_pool`](ManagerBase::socket_pool).
    ///
    /// [`Deadlock`]: io::ErrorKind::Deadlock
    pub fn bind<A: ToSocketAddrs>(&self, address: A) -> io::Result<SocketAddr> {
        let address = address
            .to_socket_addrs()?
            .next()
            .ok_or(io::ErrorKind::InvalidInput)?;
        let listener = socket::listener(
            &SockAddr::from(address),
            self.backlog(),
            self.is_address_shared(),
            self.is_fallback_enabled(),
        )?;
        let address = listener
            .local_addr()?
            .as_socket()
            .ok_or(io::ErrorKind::InvalidInput)?;
        let pool = self.socket_pool().provide();
        if pool.is_current() {
            return Err(io::ErrorKind::Deadlock.into());
        }
        sync(handle::bind(pool, listener, Manager::Socket(self.clone())))?;
        Ok(address)
    }

    /// Opens a TCP connection to a remote host, with a new channel.
    ///
    /// Every address that the `address` resolves to is tried in turn, until a connection is established.
    ///
    /// Returns once the connection process has started, with a [`CompletableFuture`] that tells how it ends:
    ///
    /// - When the connection is established, the future completes with `Ok(())` and a [`ChannelReadyEvent`] is fired.
    /// - If the remote side refuses the connection, is not reachable, or does not answer within the
    ///   [`connect_timeout`](ManagerBase::connect_timeout) on every address, the future fails with the error of the
    ///   last one, for example [`ConnectionRefused`] or [`TimedOut`], and the channel is closed. No event is fired, as
    ///   the channel never became ready.
    /// - If the channel is closed before the connection is established, for example because this [`SocketManager`] is
    ///   shut down, the future fails with [`ConnectionAborted`].
    ///
    /// The future does not have to be used: a connection works just the same if it is dropped. This method does not
    /// wait for the connection, so it can be called from a listener.
    ///
    /// # Errors
    ///
    /// Returns an error if the address could not be resolved or the connection process could not be started.
    ///
    /// [`ChannelReadyEvent`]: crate::events::channel::ChannelReadyEvent
    /// [`ConnectionRefused`]: io::ErrorKind::ConnectionRefused
    /// [`TimedOut`]: io::ErrorKind::TimedOut
    /// [`ConnectionAborted`]: io::ErrorKind::ConnectionAborted
    pub fn connect<A: ToSocketAddrs>(&self, address: A) -> io::Result<CompletableFuture<()>> {
        let addresses: Vec<SocketAddr> = address.to_socket_addrs()?.collect();
        let connection = CompletableFuture::new();
        self.connect_any(addresses.into_iter(), connection.clone())?;
        Ok(connection)
    }

    fn connect_any(
        &self,
        mut addresses: vec::IntoIter<SocketAddr>,
        connection: CompletableFuture<()>,
    ) -> io::Result<()> {
        let mut error = io::Error::from(io::ErrorKind::InvalidInput);
        while let Some(address) = addresses.next() {
            let attempt = CompletableFuture::new();
            let address = SockAddr::from(address);
            let data = socket::client(&address).and_then(|socket| {
                let pool = self.worker_pool().provide();
                let manager = Manager::Socket(self.clone());
                match handle::connect(pool, socket, address, manager, attempt.clone()).try_recv() {
                    Ok(Err(error)) => Err(error),
                    _ => Ok(()),
                }
            });
            match data {
                Ok(()) => {
                    attempt.on_success({
                        let connection = connection.clone();
                        move |_| {
                            connection.complete(());
                        }
                    });
                    let socket_manager = self.clone();
                    attempt.on_error(move |error| {
                        if addresses.len() == 0
                            || connection.is_done()
                            || error.kind() == io::ErrorKind::ConnectionAborted
                        {
                            connection.fail(error);
                        } else if let Err(error) =
                            socket_manager.connect_any(addresses, connection.clone())
                        {
                            connection.fail(error);
                        }
                    });
                    return Ok(());
                }
                Err(data) => error = data,
            }
        }
        Err(error)
    }
}

impl ManagerBase for SocketManager {
    fn manager_type(&self) -> ManagerType {
        ManagerType::Socket
    }

    fn worker_pool(&self) -> &ScheduledThreadPoolExecutor {
        self.threading_config.worker_pool()
    }

    fn socket_pool(&self) -> &ScheduledThreadPoolExecutor {
        self.threading_config.socket_pool()
    }

    fn backlog(&self) -> i32 {
        self.threading_config.backlog()
    }

    fn concurrency(&self) -> usize {
        self.threading_config.concurrency()
    }

    fn buffer_size(&self) -> usize {
        self.threading_config.buffer_size()
    }

    fn reconnect_delay(&self) -> Duration {
        self.threading_config.reconnect_delay()
    }

    fn max_reconnect_delay(&self) -> Duration {
        self.threading_config.max_reconnect_delay()
    }

    fn threshold(&self) -> usize {
        self.threading_config.threshold()
    }

    fn large_threshold(&self) -> usize {
        self.threading_config.large_threshold()
    }

    fn shutdown_timeout(&self) -> Duration {
        self.threading_config.shutdown_timeout()
    }

    fn chunk_limit(&self) -> usize {
        self.threading_config.chunk_limit()
    }

    fn packet_limit(&self) -> usize {
        self.threading_config.packet_limit()
    }

    fn is_power_suppressed_enabled(&self) -> bool {
        self.threading_config.is_power_suppressed_enabled()
    }

    fn close_timeout(&self) -> Option<Duration> {
        self.socket_config.close_timeout()
    }

    fn connect_timeout(&self) -> Duration {
        self.socket_config.connect_timeout()
    }

    fn afk_timeout(&self) -> Option<Duration> {
        self.socket_config.afk_timeout()
    }

    fn timeout(&self) -> Duration {
        self.socket_config.timeout()
    }

    fn context_map(&self) -> &TypedDashMap {
        self.context_map.get_or_init(TypedDashMap::new)
    }

    fn channel_cache(&self) -> &ChannelCacheView {
        &self.channel_cache
    }

    fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        self.channel_cache.to_vec()
    }

    fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        self.channel_cache.element_by_id(id)
    }

    fn shutdown(&self) {
        self.threading_config.shutdown()
    }

    fn shutdown_now(&self) -> io::Result<()> {
        self.threading_config.shutdown_now()
    }

    fn await_shutdown(&self, timeout: Duration) -> bool {
        self.threading_config.await_shutdown(timeout)
    }
}

pub(crate) fn sync(data: Receiver<io::Result<()>>) -> io::Result<()> {
    data.recv()
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?
}
