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

use crate::default_socket_manager_builder::PipelineFactory;
use crate::events::Sealed;
use crate::handle::socket;
use crate::hooks::ListenerAdapter;
use crate::requests::BufferedSink;
use crate::unix::DirectManager;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::utils::{EventManager, EventManagerProvider, EventManagerProxy, InterfacedEventManager};
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

/// Used to create new instances of [`DirectManager`].
pub struct DefaultDirectManagerBuilder<P = Rc<BufferedSink>> {
    socket_pool: Option<ScheduledThreadPoolExecutor>,
    worker_pool: Option<ScheduledThreadPoolExecutor>,
    factory: PipelineFactory<P>,
    listeners: usize,
    backlog: i32,
    concurrency: usize,
    buffer_size: usize,
    reconnect_delay: Duration,
    max_reconnect_delay: Duration,
    threshold: usize,
    large_threshold: usize,
    shutdown_timeout: Duration,
    chunk_limit: usize,
    packet_limit: usize,
    is_power_suppressed_enabled: bool,
    close_timeout: Option<Duration>,
    connect_timeout: Duration,
    afk_timeout: Option<Duration>,
    timeout: Duration,
}

impl Default for DefaultDirectManagerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultDirectManagerBuilder {
    /// Creates a [`DefaultDirectManagerBuilder`] with recommended default settings.
    ///
    /// Note that these defaults can potentially change in the future.
    pub fn new() -> Self {
        Self {
            socket_pool: None,
            worker_pool: None,
            factory: Arc::new(BufferedSink::new),
            listeners: 0,
            backlog: socket::somaxconn(),
            concurrency: 32,
            buffer_size: 4096,
            reconnect_delay: Duration::from_secs(2),
            max_reconnect_delay: Duration::from_secs(900),
            threshold: 32 * 1024,
            large_threshold: 64 * 1024,
            shutdown_timeout: Duration::from_secs(15),
            chunk_limit: 16,
            packet_limit: 1024,
            is_power_suppressed_enabled: false,
            close_timeout: None,
            connect_timeout: Duration::from_secs(30),
            afk_timeout: None,
            timeout: Duration::from_secs(30),
        }
    }
}

impl<P: EventManager> DefaultDirectManagerBuilder<P> {
    /// Sets the backlog passed to `listen(2)` for the sockets bound by [`DirectManager::bind`].
    ///
    /// This is the maximum length of the queue of incoming connections that are not accepted yet.
    ///
    /// Default: the `SOMAXCONN` value of the current machine, `net.core.somaxconn` on Linux, `kern.ipc.somaxconn` on
    /// macOS, `kern.ipc.soacceptqueue` on FreeBSD and the value chosen by the service provider on Windows.
    pub fn set_backlog(mut self, backlog: i32) -> Self {
        self.backlog = backlog;
        self
    }

    /// Sets the maximum number of connections to accept per read loop.
    ///
    /// With IOCP and io_uring this is instead the number of pending accept operations.
    ///
    /// Default: `32`
    ///
    /// # Panics
    ///
    /// Panics if `concurrency` is zero.
    pub fn set_concurrency(mut self, concurrency: usize) -> Self {
        assert!(concurrency > 0, "Concurrency may not be zero");
        self.concurrency = concurrency;
        self
    }

    /// Sets the size, in bytes, of the buffer used to read messages.
    ///
    /// Every read uses at least this size. With io_uring this is the size of each buffer in the buffer ring.
    ///
    /// Default: `4096`
    pub fn set_buffer_size(mut self, buffer_size: usize) -> Self {
        self.buffer_size = buffer_size;
        self
    }

    /// Sets the amount of time that libev will wait before accepting new connections again after an error.
    ///
    /// This will use an incremental delay (timeouts are increased each time an attempt fails), up to the
    /// [`max_reconnect_delay`](Self::set_max_reconnect_delay).
    ///
    /// Default: `2` seconds
    pub fn set_reconnect_delay(mut self, reconnect_delay: Duration) -> Self {
        self.reconnect_delay = reconnect_delay;
        self
    }

    /// Sets the maximum amount of time that libev will back off to wait when attempting to accept new connections
    /// again, see [`reconnect_delay`](Self::set_reconnect_delay).
    ///
    /// Default: `900` seconds
    pub fn set_max_reconnect_delay(mut self, max_reconnect_delay: Duration) -> Self {
        self.max_reconnect_delay = max_reconnect_delay;
        self
    }

    /// Decides the total number of queued bytes at which a channel in slow mode should leave slow mode.
    ///
    /// Once the write buffer of the channel drops below this threshold, a [`ChannelUpdateSlowmodeEvent`] is fired
    /// again. See [`set_large_threshold`](Self::set_large_threshold).
    ///
    /// Default: `32768`
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    pub fn set_threshold(mut self, threshold: usize) -> Self {
        self.threshold = threshold;
        self
    }

    /// Decides the total number of queued bytes at which a channel should start to use slow mode.
    ///
    /// Once the write buffer of the channel exceeds this threshold, a [`ChannelUpdateSlowmodeEvent`] is fired.
    ///
    /// Default: `65536`
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    pub fn set_large_threshold(mut self, large_threshold: usize) -> Self {
        self.large_threshold = large_threshold;
        self
    }

    /// Sets the maximum time that [`shutdown`](crate::ManagerBase::shutdown) and a closed channel wait for pending
    /// messages, before the connections are closed and the pools are shut down. A closed channel also waits this long
    /// for the other side to close the connection.
    ///
    /// Default: `15` seconds
    pub fn set_shutdown_timeout(mut self, shutdown_timeout: Duration) -> Self {
        self.shutdown_timeout = shutdown_timeout;
        self
    }

    /// Sets the maximum number of [`buffer_size`](Self::set_buffer_size) chunks to read per read loop.
    ///
    /// Not used with io_uring.
    ///
    /// Default: `16`
    ///
    /// # Panics
    ///
    /// Panics if `chunk_limit` is zero.
    pub fn set_chunk_limit(mut self, chunk_limit: usize) -> Self {
        assert!(chunk_limit > 0, "Chunk limit may not be zero");
        self.chunk_limit = chunk_limit;
        self
    }

    /// Sets the maximum number of messages written with one gathering write (`writev` or `WSASend`).
    ///
    /// Should not be greater than `IOV_MAX`.
    ///
    /// Default: `1024`
    pub fn set_packet_limit(mut self, packet_limit: usize) -> Self {
        self.packet_limit = packet_limit;
        self
    }

    /// Sets value for the `SO_LINGER` option on each connection.
    ///
    /// The duration only has a precision of seconds and will be silently truncated. With `0` the connection is reset on
    /// close instead of a normal shutdown.
    ///
    /// Default: `None` (disabled)
    pub fn set_close_timeout(mut self, close_timeout: Duration) -> Self {
        self.close_timeout = Some(close_timeout);
        self
    }

    /// Sets the connect timeout for [`DirectManager::connect`], after which the channel is closed.
    ///
    /// Default: `30` seconds
    pub fn set_connect_timeout(mut self, connect_timeout: Duration) -> Self {
        self.connect_timeout = connect_timeout;
        self
    }

    /// Sets the AFK timeout of each channel.
    ///
    /// A [`ChannelTimeoutEvent`] is fired after each period of this length without read or write.
    ///
    /// Default: `None` (disabled)
    ///
    /// [`ChannelTimeoutEvent`]: crate::events::channel::ChannelTimeoutEvent
    pub fn set_afk_timeout(mut self, afk_timeout: Duration) -> Self {
        self.afk_timeout = Some(afk_timeout);
        self
    }

    /// Whether the system may suppress the power of the threads of the [`socket_pool`](Self::set_socket_pool) and the
    /// [`worker_pool`](Self::set_worker_pool).
    ///
    /// If `false`, Windows is asked to run these threads at full speed, so they are not moved to the efficiency cores
    /// and slowed down under load. Other platforms ignore this setting.
    ///
    /// Default: `false`
    pub fn set_power_suppressed_enabled(mut self, enable: bool) -> Self {
        self.is_power_suppressed_enabled = enable;
        self
    }

    /// Sets the maximum time that the listeners of a closed channel may still handle the remaining events.
    ///
    /// The time starts with the [`ChannelDisconnectEvent`], after it the processing is cancelled.
    ///
    /// Default: `30` seconds
    ///
    /// [`ChannelDisconnectEvent`]: crate::events::channel::ChannelDisconnectEvent
    pub fn set_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the [`ScheduledThreadPoolExecutor`] that should be used for the channels created by
    /// [`DirectManager::connect`] and for the accepted connections.
    ///
    /// Only change this pool if you know what you're doing.
    ///
    /// Default: the [`socket_pool`](Self::set_socket_pool)
    pub fn set_worker_pool(mut self, worker_pool: ScheduledThreadPoolExecutor) -> Self {
        self.worker_pool = Some(worker_pool);
        self
    }

    /// Sets the [`ScheduledThreadPoolExecutor`] that should be used for the sockets bound by [`DirectManager::bind`].
    ///
    /// Only change this pool if you know what you're doing.
    ///
    /// Default: Shared [`ScheduledThreadPoolExecutor`] with (`2 *` [`available_parallelism`]) shards.
    ///
    /// [`available_parallelism`]: std::thread::available_parallelism
    pub fn set_socket_pool(mut self, socket_pool: ScheduledThreadPoolExecutor) -> Self {
        self.socket_pool = Some(socket_pool);
        self
    }

    /// Adds the listener to the list of listeners that will be used to populate the [`DirectManager`] object.
    ///
    /// Every channel uses its own clone of the listener. Listeners are called in the order they are added.
    pub fn add_event_listener<L, O, E, N>(
        self,
        listener: L,
    ) -> DefaultDirectManagerBuilder<InterfacedEventManager<P, L, O, E, N>>
    where
        L: ListenerAdapter<P::Output, O, E, N, P::Input> + Clone + Sync + 'static,
        O: Any + Send,
        E: ?Sized + Sealed,
        N: Any + Send,
    {
        self.add_event_listener_provider::<_, L, O, E, N>(move || listener.clone())
    }

    /// Adds the provided listener provider to the list of listener providers that will be used to create listeners.
    ///
    /// On channel creation the provider must return a listener, which will be used, along all other listeners, to
    /// populate the listeners of that channel.
    pub fn add_event_listener_provider<F, L, O, E, N>(
        self,
        provider: F,
    ) -> DefaultDirectManagerBuilder<InterfacedEventManager<P, L, O, E, N>>
    where
        F: Fn() -> L + Send + Sync + 'static,
        L: ListenerAdapter<P::Output, O, E, N, P::Input> + 'static,
        O: Any + Send,
        E: ?Sized + Sealed,
        N: Any + Send,
    {
        let factory = Arc::clone(&self.factory);
        self.set_factory(Arc::new(
            move |socket_manager, buffer, thread_channel, inbound| {
                let lower = factory(socket_manager, buffer, thread_channel, inbound);
                InterfacedEventManager::new(
                    lower,
                    provider(),
                    socket_manager,
                    buffer,
                    thread_channel,
                )
            },
        ))
    }

    fn set_factory<Q>(self, factory: PipelineFactory<Q>) -> DefaultDirectManagerBuilder<Q> {
        DefaultDirectManagerBuilder {
            socket_pool: self.socket_pool,
            worker_pool: self.worker_pool,
            factory,
            listeners: self.listeners + 1,
            backlog: self.backlog,
            concurrency: self.concurrency,
            buffer_size: self.buffer_size,
            reconnect_delay: self.reconnect_delay,
            max_reconnect_delay: self.max_reconnect_delay,
            threshold: self.threshold,
            large_threshold: self.large_threshold,
            shutdown_timeout: self.shutdown_timeout,
            chunk_limit: self.chunk_limit,
            packet_limit: self.packet_limit,
            is_power_suppressed_enabled: self.is_power_suppressed_enabled,
            close_timeout: self.close_timeout,
            connect_timeout: self.connect_timeout,
            afk_timeout: self.afk_timeout,
            timeout: self.timeout,
        }
    }

    /// Builds a new [`DirectManager`] instance.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidInput`] if no listener was added, or if the default socket pool cannot be created.
    ///
    /// [`InvalidInput`]: io::ErrorKind::InvalidInput
    pub fn build(self) -> io::Result<DirectManager> {
        if self.listeners == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let factory = self.factory;
        let provider: EventManagerProvider =
            Arc::new(move |socket_manager, buffer, thread_channel, inbound| {
                Rc::new(RefCell::new(factory(
                    socket_manager,
                    buffer,
                    thread_channel,
                    inbound,
                ))) as Rc<dyn EventManagerProxy>
            });
        let socket_pool = match self.socket_pool {
            Some(socket_pool) => socket_pool,
            None => ScheduledThreadPoolExecutor::new(0, 64)?,
        };
        let worker_pool = self.worker_pool.unwrap_or_else(|| socket_pool.clone());
        let threading_config = ThreadingConfig {
            socket_pool,
            worker_pool,
            backlog: self.backlog,
            concurrency: self.concurrency,
            buffer_size: self.buffer_size,
            reconnect_delay: self.reconnect_delay,
            max_reconnect_delay: self.max_reconnect_delay,
            threshold: self.threshold,
            large_threshold: self.large_threshold,
            shutdown_timeout: self.shutdown_timeout,
            chunk_limit: self.chunk_limit,
            packet_limit: self.packet_limit,
            is_power_suppressed_enabled: self.is_power_suppressed_enabled,
        };
        #[cfg(windows)]
        for shard in threading_config
            .socket_pool()
            .shards()
            .iter()
            .chain(threading_config.worker_pool().shards())
        {
            let is_power_suppressed_enabled = threading_config.is_power_suppressed_enabled();
            shard.execute(move || {
                crate::handle::set_power_suppressed(is_power_suppressed_enabled)
            })?;
        }
        let socket_config = SocketConfig {
            tcp_no_delay: false,
            is_keep_alive_enabled: false,
            keep_alive: None,
            close_timeout: self.close_timeout,
            connect_timeout: self.connect_timeout,
            afk_timeout: self.afk_timeout,
            is_address_shared: false,
            is_fallback_enabled: false,
            timeout: self.timeout,
        };
        Ok(DirectManager::new(
            threading_config,
            socket_config,
            provider,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[should_panic(expected = "Concurrency may not be zero")]
    fn concurrency() {
        let _ = DefaultDirectManagerBuilder::new().set_concurrency(0);
    }

    #[test]
    #[should_panic(expected = "Chunk limit may not be zero")]
    fn chunk_limit() {
        let _ = DefaultDirectManagerBuilder::new().set_chunk_limit(0);
    }
}
