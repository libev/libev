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
use crate::unix::DirectManager;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::{Buffer, EventManagerProxy, EventQueue};
use crate::{ManagerBase, ManagerType, SocketManager};
use bytes::BytesMut;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::time::Duration;
use typedmap::TypedDashMap;

/// The manager of a channel, either a [`SocketManager`] or a [`DirectManager`].
#[derive(Clone)]
pub enum Manager {
    /// The channel is handled by a [`SocketManager`].
    Socket(SocketManager),
    /// The channel is handled by a [`DirectManager`].
    Unix(DirectManager),
}

impl Manager {
    pub(crate) fn proxy(
        &self,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<BytesMut, BytesMut>,
        inbound: &Rc<EventQueue<BytesMut>>,
    ) -> Rc<dyn EventManagerProxy> {
        let provider = match self {
            Self::Socket(manager) => manager.provider(),
            Self::Unix(manager) => manager.provider(),
        };
        provider(self, buffer, thread_channel, inbound)
    }
}

impl ManagerBase for Manager {
    fn manager_type(&self) -> ManagerType {
        match self {
            Self::Socket(manager) => manager.manager_type(),
            Self::Unix(manager) => manager.manager_type(),
        }
    }

    fn worker_pool(&self) -> &ScheduledThreadPoolExecutor {
        match self {
            Self::Socket(manager) => manager.worker_pool(),
            Self::Unix(manager) => manager.worker_pool(),
        }
    }

    fn socket_pool(&self) -> &ScheduledThreadPoolExecutor {
        match self {
            Self::Socket(manager) => manager.socket_pool(),
            Self::Unix(manager) => manager.socket_pool(),
        }
    }

    fn backlog(&self) -> i32 {
        match self {
            Self::Socket(manager) => manager.backlog(),
            Self::Unix(manager) => manager.backlog(),
        }
    }

    fn concurrency(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.concurrency(),
            Self::Unix(manager) => manager.concurrency(),
        }
    }

    fn buffer_size(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.buffer_size(),
            Self::Unix(manager) => manager.buffer_size(),
        }
    }

    fn reconnect_delay(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.reconnect_delay(),
            Self::Unix(manager) => manager.reconnect_delay(),
        }
    }

    fn max_reconnect_delay(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.max_reconnect_delay(),
            Self::Unix(manager) => manager.max_reconnect_delay(),
        }
    }

    fn threshold(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.threshold(),
            Self::Unix(manager) => manager.threshold(),
        }
    }

    fn large_threshold(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.large_threshold(),
            Self::Unix(manager) => manager.large_threshold(),
        }
    }

    fn shutdown_timeout(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.shutdown_timeout(),
            Self::Unix(manager) => manager.shutdown_timeout(),
        }
    }

    fn chunk_limit(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.chunk_limit(),
            Self::Unix(manager) => manager.chunk_limit(),
        }
    }

    fn packet_limit(&self) -> usize {
        match self {
            Self::Socket(manager) => manager.packet_limit(),
            Self::Unix(manager) => manager.packet_limit(),
        }
    }

    fn is_power_suppressed_enabled(&self) -> bool {
        match self {
            Self::Socket(manager) => manager.is_power_suppressed_enabled(),
            Self::Unix(manager) => manager.is_power_suppressed_enabled(),
        }
    }

    fn close_timeout(&self) -> Option<Duration> {
        match self {
            Self::Socket(manager) => manager.close_timeout(),
            Self::Unix(manager) => manager.close_timeout(),
        }
    }

    fn connect_timeout(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.connect_timeout(),
            Self::Unix(manager) => manager.connect_timeout(),
        }
    }

    fn afk_timeout(&self) -> Option<Duration> {
        match self {
            Self::Socket(manager) => manager.afk_timeout(),
            Self::Unix(manager) => manager.afk_timeout(),
        }
    }

    fn timeout(&self) -> Duration {
        match self {
            Self::Socket(manager) => manager.timeout(),
            Self::Unix(manager) => manager.timeout(),
        }
    }

    fn context_map(&self) -> &TypedDashMap {
        match self {
            Self::Socket(manager) => manager.context_map(),
            Self::Unix(manager) => manager.context_map(),
        }
    }

    fn channel_cache(&self) -> &ChannelCacheView {
        match self {
            Self::Socket(manager) => manager.channel_cache(),
            Self::Unix(manager) => manager.channel_cache(),
        }
    }

    fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        match self {
            Self::Socket(manager) => manager.channels(),
            Self::Unix(manager) => manager.channels(),
        }
    }

    fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        match self {
            Self::Socket(manager) => manager.channel_by_id(id),
            Self::Unix(manager) => manager.channel_by_id(id),
        }
    }

    fn shutdown(&self) {
        match self {
            Self::Socket(manager) => manager.shutdown(),
            Self::Unix(manager) => manager.shutdown(),
        }
    }

    fn shutdown_now(&self) -> io::Result<()> {
        match self {
            Self::Socket(manager) => manager.shutdown_now(),
            Self::Unix(manager) => manager.shutdown_now(),
        }
    }

    fn await_shutdown(&self, timeout: Duration) -> bool {
        match self {
            Self::Socket(manager) => manager.await_shutdown(timeout),
            Self::Unix(manager) => manager.await_shutdown(timeout),
        }
    }
}
