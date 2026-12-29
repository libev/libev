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
use crate::socket_manager::sync;
use crate::utils::EventManagerProvider;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::{CompletableFuture, ScheduledThreadPoolExecutor};
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::{Manager, ManagerBase, ManagerType};
use socket2::SockAddr;
use std::io;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use typedmap::TypedDashMap;

/// Acts as a manager for all channels of Unix domain sockets. All parts of the API can be accessed starting from this
/// struct.
///
/// To create new instances use the [`DefaultDirectManagerBuilder`](crate::unix::DefaultDirectManagerBuilder).
#[derive(Clone)]
pub struct DirectManager {
    threading_config: Arc<ThreadingConfig>,
    socket_config: Arc<SocketConfig>,
    provider: EventManagerProvider,
    context_map: Arc<OnceLock<TypedDashMap>>,
    channel_cache: Arc<ChannelCacheView>,
}

impl DirectManager {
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

    /// Creates a new socket, which will be bound to the specified path.
    ///
    /// The socket is handled by the [`socket_pool`](ManagerBase::socket_pool), the accepted connections by the
    /// [`worker_pool`](ManagerBase::worker_pool).
    ///
    /// # Errors
    ///
    /// Returns an error if the socket could not be bound, for example because the path already exists, and
    /// [`Deadlock`] if called on the thread of the [`socket_pool`](ManagerBase::socket_pool).
    ///
    /// [`Deadlock`]: io::ErrorKind::Deadlock
    pub fn bind<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        let listener = socket::listener(&SockAddr::unix(path)?, self.backlog(), false, false)?;
        let pool = self.socket_pool().provide();
        if pool.is_current() {
            return Err(io::ErrorKind::Deadlock.into());
        }
        sync(handle::bind(pool, listener, Manager::Unix(self.clone())))
    }

    /// Opens a connection to the socket bound to the specified path, with a new channel.
    ///
    /// Returns once the connection process has started, with a [`CompletableFuture`] that tells how it ends:
    ///
    /// - When the connection is established, the future completes with `Ok(())` and a [`ChannelReadyEvent`] is fired.
    /// - If the remote side refuses the connection, or does not answer within the
    ///   [`connect_timeout`](ManagerBase::connect_timeout), the future fails with the error, for example
    ///   [`ConnectionRefused`] or [`TimedOut`], and the channel is closed. No event is fired, as the channel never
    ///   became ready.
    /// - If the channel is closed before the connection is established, for example because this [`DirectManager`] is
    ///   shut down, the future fails with [`ConnectionAborted`].
    ///
    /// The future does not have to be used: a connection works just the same if it is dropped. This method does not
    /// wait for the connection, so it can be called from a listener.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection process could not be started.
    ///
    /// [`ChannelReadyEvent`]: crate::events::channel::ChannelReadyEvent
    /// [`ConnectionRefused`]: io::ErrorKind::ConnectionRefused
    /// [`TimedOut`]: io::ErrorKind::TimedOut
    /// [`ConnectionAborted`]: io::ErrorKind::ConnectionAborted
    pub fn connect<P: AsRef<Path>>(&self, path: P) -> io::Result<CompletableFuture<()>> {
        let address = SockAddr::unix(path)?;
        let socket = socket::client(&address)?;
        let connection = CompletableFuture::new();
        let pool = self.worker_pool().provide();
        let manager = Manager::Unix(self.clone());
        if let Ok(Err(error)) =
            handle::connect(pool, socket, address, manager, connection.clone()).try_recv()
        {
            return Err(error);
        }
        Ok(connection)
    }
}

impl ManagerBase for DirectManager {
    fn manager_type(&self) -> ManagerType {
        ManagerType::Unix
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
