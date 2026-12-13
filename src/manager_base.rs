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
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use std::io;
use std::time::Duration;
use typedmap::TypedDashMap;

/// Represents the parts that every manager of libev has in common.
///
/// This interface is implemented by [`SocketManager`](crate::SocketManager),
/// [`DirectManager`](crate::unix::DirectManager) and [`Manager`](crate::Manager).
pub trait ManagerBase {
    /// The [`ManagerType`] of this manager.
    fn manager_type(&self) -> ManagerType;

    /// [`ScheduledThreadPoolExecutor`] used for the connected and the accepted channels.
    fn worker_pool(&self) -> &ScheduledThreadPoolExecutor;

    /// [`ScheduledThreadPoolExecutor`] used for the bound sockets.
    fn socket_pool(&self) -> &ScheduledThreadPoolExecutor;

    /// This value is the backlog passed to `listen(2)` for the bound sockets.
    fn backlog(&self) -> i32;

    /// This value is the maximum number of connections to accept per read loop.
    fn concurrency(&self) -> usize;

    /// This value is the size, in bytes, of the buffer used to read messages.
    fn buffer_size(&self) -> usize;

    /// This value is the amount of time that libev will wait before accepting new connections again after the first
    /// error.
    fn reconnect_delay(&self) -> Duration;

    /// This value is the maximum amount of time that libev will wait between attempts to accept new connections.
    fn max_reconnect_delay(&self) -> Duration;

    /// This value is the total number of queued bytes at which a channel in slow mode leaves slow mode.
    fn threshold(&self) -> usize;

    /// This value is the total number of queued bytes at which a channel starts to use slow mode.
    fn large_threshold(&self) -> usize;

    /// This value is the maximum time that [`shutdown`](Self::shutdown) and a closed channel wait for pending
    /// messages.
    fn shutdown_timeout(&self) -> Duration;

    /// This value is the maximum number of chunks to read per read loop.
    fn chunk_limit(&self) -> usize;

    /// This value is the maximum number of messages written with one gathering write.
    fn packet_limit(&self) -> usize;

    /// Used to determine whether or not the system may suppress the power of the pool threads.
    fn is_power_suppressed_enabled(&self) -> bool;

    /// Gets the value of the `SO_LINGER` option used for each connection, or `None` if disabled.
    fn close_timeout(&self) -> Option<Duration>;

    /// This value is the connect timeout of the connected channels.
    fn connect_timeout(&self) -> Duration;

    /// This value is the AFK timeout of each channel, or `None` if disabled.
    fn afk_timeout(&self) -> Option<Duration>;

    /// This value is the maximum time that the listeners of a closed channel may still handle the remaining events.
    fn timeout(&self) -> Duration;

    /// The data mappings to use in this manager, shared by all its channels.
    fn context_map(&self) -> &TypedDashMap;

    /// [`ChannelCacheView`] of all cached channels of this manager.
    fn channel_cache(&self) -> &ChannelCacheView;

    /// Gets all channels of this manager.
    ///
    /// This copies the backing store into a list. This means every call creates a new list with O(n) complexity. It is
    /// recommended to store this into a local variable or use [`channel_cache`](Self::channel_cache) and use its more
    /// efficient versions of handling these values.
    fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>>;

    /// Gets a channel that has the same id as the one provided.
    ///
    /// If there is no channel with an id that matches the provided one, then this returns `None`.
    fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>>;

    /// Shuts down this manager, closing all its connections.
    ///
    /// After this command is issued the manager can not be used anymore. Already enqueued messages are still going to
    /// be sent, for at most the [`shutdown_timeout`](Self::shutdown_timeout). If you want this instance to shut down
    /// without sending, use [`shutdown_now`](Self::shutdown_now).
    fn shutdown(&self);

    /// Shuts down this manager instantly, closing all its connections.
    ///
    /// This will also cancel all queued messages. If you want this instance to shut down without cancelling enqueued
    /// messages, use [`shutdown`](Self::shutdown).
    ///
    /// # Errors
    ///
    /// Returns an error if one of the shards could not be shut down.
    fn shutdown_now(&self) -> io::Result<()>;

    /// Blocks the current thread until the shutdown has completed.
    ///
    /// This will not implicitly call [`shutdown`](Self::shutdown), you are responsible to ensure that the shutdown
    /// process has started. Returns `false` if the `timeout` elapsed first.
    fn await_shutdown(&self, timeout: Duration) -> bool;
}

/// Represents the type of a manager.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ManagerType {
    /// A [`SocketManager`](crate::SocketManager), for TCP connections.
    Socket,
    /// A [`DirectManager`](crate::unix::DirectManager), for Unix domain socket connections.
    Unix,
}
