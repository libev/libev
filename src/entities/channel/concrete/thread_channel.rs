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

use crate::entities::Snowflake;
use crate::entities::channel::Channel;
use crate::entities::channel::middleman::BufferedChannel;
use crate::requests::sockactions::ThreadMessageCreateAction;
use crate::utils::concurrent::{Dispatcher, ScheduledExecutorService};
use std::io;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock, mpsc};

/// A [`BufferedChannel`] that can be shared with other threads.
///
/// Every method runs the same method of the [`BufferedChannel`] on the thread of the channel.
///
/// `N` is the type of messages for the next listener, `P` is the type of messages for the parent channel.
pub struct ThreadChannel<N, P> {
    id: u64,
    position: usize,
    dispatcher: Arc<Dispatcher>,
    remote_address: Arc<OnceLock<SocketAddr>>,
    local_address: Arc<OnceLock<SocketAddr>>,
    marker: PhantomData<fn() -> (N, P)>,
}

impl<N, P> Clone for ThreadChannel<N, P> {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            position: self.position,
            dispatcher: Arc::clone(&self.dispatcher),
            remote_address: Arc::clone(&self.remote_address),
            local_address: Arc::clone(&self.local_address),
            marker: PhantomData,
        }
    }
}

impl<N, P> ThreadChannel<N, P> {
    pub(crate) fn new(id: u64, position: usize, dispatcher: Arc<Dispatcher>) -> Self {
        Self {
            id,
            position,
            dispatcher,
            remote_address: Arc::new(OnceLock::new()),
            local_address: Arc::new(OnceLock::new()),
            marker: PhantomData,
        }
    }

    pub(crate) fn at_position<A, B>(&self, position: usize) -> ThreadChannel<A, B> {
        ThreadChannel {
            id: self.id,
            position,
            dispatcher: Arc::clone(&self.dispatcher),
            remote_address: Arc::clone(&self.remote_address),
            local_address: Arc::clone(&self.local_address),
            marker: PhantomData,
        }
    }

    /// The dispatcher of the thread that runs this channel.
    pub(crate) fn dispatcher(&self) -> &Dispatcher {
        &self.dispatcher
    }

    /// The address of the remote side of this channel, from any thread.
    ///
    /// It is the address that the channel was asked to connect to, or the address that its connection was accepted
    /// from. It is `None` if the socket is not connected.
    pub fn remote_address(&self) -> Option<SocketAddr> {
        self.remote_address.get().copied()
    }

    /// Sets the address of the remote side, which only the first call can do.
    pub(crate) fn set_remote_address(&self, address: SocketAddr) {
        self.remote_address.set(address).ok();
    }

    /// The local address of this channel, from any thread.
    ///
    /// It is the address that the socket is bound to, known once the channel is ready. It is `None` before that.
    pub fn local_address(&self) -> Option<SocketAddr> {
        self.local_address.get().copied()
    }

    /// Sets the local address, which only the first call can do.
    pub(crate) fn set_local_address(&self, address: SocketAddr) {
        self.local_address.set(address).ok();
    }
}

impl<N: 'static, P: Send + 'static> ThreadChannel<N, P> {
    /// Request to write a message via this channel from any thread.
    ///
    /// This does not request a flush, call [`flush`] for that. The message is written on the thread of the channel,
    /// the calling thread waits for the result.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed, [`BrokenPipe`] if the thread of the channel has been
    /// shut down and [`Deadlock`] if called on the thread of the channel.
    ///
    /// [`flush`]: Self::flush
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    /// [`BrokenPipe`]: io::ErrorKind::BrokenPipe
    /// [`Deadlock`]: io::ErrorKind::Deadlock
    pub fn write(&self, message: P) -> io::Result<()> {
        self.submit(move |channel| channel.write(message))
    }

    /// Whether this channel is in slow mode, from any thread.
    ///
    /// Slow mode starts when the queue of pending messages is larger than the [`large_threshold`], and ends when it
    /// is smaller than the [`threshold`] again. The state is read on the thread of the channel, the calling thread
    /// waits for the result.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed, [`BrokenPipe`] if the thread of the channel has been
    /// shut down and [`Deadlock`] if called on the thread of the channel.
    ///
    /// [`large_threshold`]: crate::ManagerBase::large_threshold
    /// [`threshold`]: crate::ManagerBase::threshold
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    /// [`BrokenPipe`]: io::ErrorKind::BrokenPipe
    /// [`Deadlock`]: io::ErrorKind::Deadlock
    pub fn is_locked(&self) -> io::Result<bool> {
        self.submit(|channel| Ok(channel.is_locked()))
    }

    /// Request to flush all pending messages via this channel from any thread.
    ///
    /// # Errors
    ///
    /// Returns [`BrokenPipe`] if the thread of the channel has been shut down.
    ///
    /// [`BrokenPipe`]: io::ErrorKind::BrokenPipe
    pub fn flush(&self) -> io::Result<()> {
        self.execute(|channel| channel.flush())
    }

    /// Send a message to this channel from any thread.
    ///
    /// This requires an additional step to complete the execution, for example when you call
    /// [`ThreadMessageCreateAction::queue`]. The message is written on the thread of the channel, the calling thread
    /// waits for the result. Called on the thread of the channel, the execution fails with [`Deadlock`].
    ///
    /// [`ThreadMessageCreateAction::queue`]: crate::requests::sockactions::SocketAction::queue
    /// [`Deadlock`]: io::ErrorKind::Deadlock
    pub fn send_message(&self, message: P) -> ThreadMessageCreateAction<'_, N, P> {
        ThreadMessageCreateAction::new(self, message)
    }

    /// Closes this channel from any thread, once all pending messages have been sent.
    ///
    /// # Errors
    ///
    /// Returns [`BrokenPipe`] if the thread of the channel has been shut down.
    ///
    /// [`BrokenPipe`]: io::ErrorKind::BrokenPipe
    pub fn close(&self) -> io::Result<()> {
        self.execute(|channel| channel.close())
    }

    /// Sets whether connections from this channel should be deafened, from any thread.
    ///
    /// When deafened, no more messages are read from the socket until it is undeafened.
    ///
    /// # Errors
    ///
    /// Returns [`BrokenPipe`] if the thread of the channel has been shut down.
    ///
    /// [`BrokenPipe`]: io::ErrorKind::BrokenPipe
    pub fn set_self_deafened(&self, deafened: bool) -> io::Result<()> {
        self.execute(move |channel| channel.set_self_deafened(deafened))
    }

    pub(crate) fn submit<T, F>(&self, action: F) -> io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut BufferedChannel<N, P>) -> io::Result<T> + Send + 'static,
    {
        if ScheduledExecutorService::is_current(self.dispatcher.port()) {
            return Err(io::ErrorKind::Deadlock.into());
        }
        let (sender, receiver) = mpsc::sync_channel(1);
        self.execute(move |channel| {
            sender.send(action(channel)).ok();
        })?;
        receiver
            .recv()
            .map_err(|_| io::Error::from(io::ErrorKind::NotConnected))?
    }

    pub(crate) fn execute<F: FnOnce(&mut BufferedChannel<N, P>) + Send + 'static>(
        &self,
        action: F,
    ) -> io::Result<()> {
        let (id, position) = (self.id, self.position);
        self.dispatcher.dispatch(Box::new(move |manager| {
            manager.execute_channel(id, position, action)
        }))
    }
}

impl<N, P> Snowflake for ThreadChannel<N, P> {
    fn id(&self) -> u64 {
        self.id
    }
}

impl<N: 'static, P: Send + 'static> Channel for ThreadChannel<N, P> {
    fn remote_address(&self) -> Option<SocketAddr> {
        ThreadChannel::remote_address(self)
    }

    fn local_address(&self) -> Option<SocketAddr> {
        ThreadChannel::local_address(self)
    }

    fn close(&mut self) -> io::Result<()> {
        ThreadChannel::close(self)
    }
}
