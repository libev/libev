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
use crate::entities::channel::concrete::ThreadChannel;
use crate::events::channel::update::ChannelUpdateSlowmodeEvent;
use crate::events::channel::{ChannelDisconnectEvent, ChannelReadyEvent, ChannelTimeoutEvent};
use crate::events::message::MessageReceivedEvent;
use crate::events::{Event, GenericEvent};
use crate::requests::sockactions::MessageCreateAction;
use crate::requests::{Command, Parent, WriteCompletion, send};
use crate::utils::{Buffer, FileUpload};
use crate::utils::{EventQueue, Payload};
use crate::{Manager, ManagerBase};
use futures_sink::Sink;
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use typedmap::TypedDashMap;

/// Represents a channel that can have messages sent to it.
///
/// Every registered [`ListenerAdapter`] has its own [`BufferedChannel`] with the position of the listener.
/// The `on_*` methods fire events to the next listener.
///
/// `N` is the type of messages for the next listener, `P` is the type of messages for the parent channel.
///
/// [`ListenerAdapter`]: crate::hooks::ListenerAdapter
pub struct BufferedChannel<N, P> {
    socket_manager: Manager,
    buffer: Rc<RefCell<Buffer>>,
    thread_channel: ThreadChannel<N, P>,
    next: Rc<EventQueue<N>>,
    parent: Parent<P>,
    marker: PhantomData<N>,
}

impl<N, P> Clone for BufferedChannel<N, P> {
    fn clone(&self) -> Self {
        Self {
            socket_manager: self.socket_manager.clone(),
            buffer: Rc::clone(&self.buffer),
            thread_channel: self.thread_channel.clone(),
            next: Rc::clone(&self.next),
            parent: Rc::clone(&self.parent),
            marker: PhantomData,
        }
    }
}

impl<N, P> BufferedChannel<N, P> {
    pub(crate) fn new(
        socket_manager: Manager,
        buffer: Rc<RefCell<Buffer>>,
        thread_channel: ThreadChannel<N, P>,
        next: Rc<EventQueue<N>>,
        parent: Parent<P>,
    ) -> Self {
        Self {
            socket_manager,
            buffer,
            thread_channel,
            next,
            parent,
            marker: PhantomData,
        }
    }

    /// Returns the [`Manager`] instance of this channel.
    pub fn manager(&self) -> &Manager {
        &self.socket_manager
    }

    /// Returns the [`ThreadChannel`] of this channel.
    ///
    /// The [`ThreadChannel`] can be shared with other threads to send messages to this channel.
    pub fn thread_channel(&self) -> &ThreadChannel<N, P> {
        &self.thread_channel
    }

    /// The address of the remote side of this channel.
    ///
    /// It is the address that the channel was asked to connect to by [`SocketManager::connect`], or the address that
    /// its connection was accepted from. It is `None` if the socket is not connected, or is not a TCP socket.
    ///
    /// [`SocketManager::connect`]: crate::SocketManager::connect
    pub fn remote_address(&self) -> Option<SocketAddr> {
        self.thread_channel.remote_address()
    }

    /// The local address of this channel.
    ///
    /// It is the address that the socket is bound to, known once the channel is ready. It is `None` before that, or if
    /// the socket is not a TCP socket.
    pub fn local_address(&self) -> Option<SocketAddr> {
        self.thread_channel.local_address()
    }

    /// The data mappings to use in [`Manager`], shared by all of its channels.
    pub fn context_map(&self) -> &TypedDashMap {
        self.socket_manager.context_map()
    }

    /// Handles a new [`ChannelReadyEvent`] with the next listener.
    pub fn on_ready(&mut self) {
        self.handle(ChannelReadyEvent);
    }

    /// Handles a new [`MessageReceivedEvent`] of the received message with the next listener.
    pub fn on_message_received(&mut self, message: N)
    where
        N: Any + Send,
    {
        self.next
            .push_back(Payload::Message(MessageReceivedEvent::new(message)));
    }

    /// Handles a new [`ChannelDisconnectEvent`] with the next listener.
    pub fn on_channel_disconnect(&mut self) {
        self.handle(ChannelDisconnectEvent);
    }

    /// Handles a new [`ChannelUpdateSlowmodeEvent`] with the next listener, once [`is_locked`](Self::is_locked) has
    /// changed.
    pub fn on_channel_update_slowmode(&mut self) {
        self.handle(ChannelUpdateSlowmodeEvent);
    }

    /// Handles a new [`ChannelTimeoutEvent`] with the next listener, once the [AFK timeout] is reached.
    ///
    /// [AFK timeout]: crate::DefaultSocketManagerBuilder::set_afk_timeout
    pub fn on_channel_timeout(&mut self) {
        self.handle(ChannelTimeoutEvent);
    }

    /// Handles the provided user defined [`GenericEvent`] with the next listener.
    pub fn on_generic_event(&mut self, event: Box<dyn GenericEvent>) {
        self.next.push_back(Payload::Event(0, event));
    }

    fn handle<E: Event>(&mut self, event: E) {
        self.next
            .push_back(Payload::Event(event.identifier(), Box::new(event)));
    }

    /// Request to write a message via this channel.
    ///
    /// The previous listener gets it in [`ListenerAdapter::write`], and the first one sends it to the socket as
    /// [`BytesMut`]. This does not request a flush, call [`flush`] for that.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed.
    ///
    /// [`ListenerAdapter::write`]: crate::hooks::ListenerAdapter::write
    /// [`BytesMut`]: bytes::BytesMut
    /// [`flush`]: Self::flush
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn write(&mut self, message: P) -> io::Result<()> {
        self.send(Command::Write(message, None))
    }

    /// Request to write a message via this channel, with a [`WriteCompletion`].
    ///
    /// The result is reported to the `completion` instead of closing the channel when the previous listener fails to
    /// handle the message.
    pub(crate) fn write_notify(&mut self, message: P, completion: WriteCompletion) {
        if !self.buffer.borrow().is_open() {
            completion.complete(Err(io::ErrorKind::NotConnected.into()));
        } else {
            // The previous listener reports the result to the completion, so there is no error to return here
            send(&self.parent, Command::Write(message, Some(completion))).ok();
        }
    }

    /// Request to write a file via this channel, after the messages written before it.
    ///
    /// The previous listener gets it in [`ListenerAdapter::write_file`], and the first one sends it to the socket
    /// without copying it. This does not request a flush, call [`flush`] for that.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed.
    ///
    /// [`ListenerAdapter::write_file`]: crate::hooks::ListenerAdapter::write_file
    /// [`flush`]: Self::flush
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn write_file(&mut self, file: FileUpload) -> io::Result<()> {
        self.send(Command::File(file, None))
    }

    /// Request to write a file via this channel, with a [`WriteCompletion`].
    pub(crate) fn write_file_notify(&mut self, file: FileUpload, completion: WriteCompletion) {
        if !self.buffer.borrow().is_open() {
            completion.complete(Err(io::ErrorKind::NotConnected.into()));
        } else {
            send(&self.parent, Command::File(file, Some(completion))).ok();
        }
    }

    /// Request to pass a user defined event towards the socket, in the same order as the messages written.
    ///
    /// The previous listeners get it in [`EventListener::handle_event`], so a listener can tell a listener before it
    /// to change its behavior. The socket ignores it.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed.
    ///
    /// [`EventListener::handle_event`]: crate::hooks::EventListener::handle_event
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn send_event(&mut self, event: Box<dyn GenericEvent>) -> io::Result<()> {
        self.send(Command::Event(event))
    }

    /// Whether this channel is in slow mode.
    ///
    /// Slow mode starts when the queue of pending messages is larger than the [`large_threshold`], and ends when it
    /// is smaller than the [`threshold`] again.
    ///
    /// [`large_threshold`]: ManagerBase::large_threshold
    /// [`threshold`]: ManagerBase::threshold
    pub fn is_locked(&self) -> bool {
        self.buffer.borrow().is_slowmode()
    }

    /// The current amount of queued bytes waiting to be written to the socket.
    pub fn bytes_queued(&self) -> usize {
        self.buffer.borrow().bytes_queued()
    }

    /// Request to flush all pending messages via this channel.
    ///
    /// [`MessageCreateAction::queue`] calls this method for you.
    ///
    /// [`MessageCreateAction::queue`]: crate::requests::sockactions::SocketAction::queue
    pub fn flush(&mut self) {
        send(&self.parent, Command::Flush).ok();
    }

    /// Send a message to this channel.
    ///
    /// This requires an additional step to complete the execution, for example when you call
    /// [`MessageCreateAction::queue`].
    ///
    /// [`MessageCreateAction::queue`]: crate::requests::sockactions::SocketAction::queue
    pub fn send_message(&mut self, message: P) -> MessageCreateAction<'_, N, P> {
        MessageCreateAction::new(self, Some(message))
    }

    /// Send files to this channel.
    ///
    /// The files are sent in order, without being copied into messages. Once the files are handed off, the channel
    /// closes them by itself after they were sent.
    ///
    /// This requires an additional step to complete the execution, for example when you call
    /// [`MessageCreateAction::queue`].
    ///
    /// [`MessageCreateAction::queue`]: crate::requests::sockactions::SocketAction::queue
    pub fn send_files(
        &mut self,
        files: impl IntoIterator<Item = FileUpload>,
    ) -> MessageCreateAction<'_, N, P> {
        MessageCreateAction::new(self, None).add_files(files)
    }

    /// Close down the current connection of this channel.
    ///
    /// The connection is closed after all pending messages have been sent. After it is closed the channel can not be
    /// used anymore.
    ///
    /// Data that is received after that is discarded, until the other side closes the connection or the
    /// [shutdown timeout](crate::DefaultSocketManagerBuilder::set_shutdown_timeout) has elapsed.
    pub fn close(&mut self) {
        send(&self.parent, Command::Close).ok();
    }

    /// Sets whether connections from this channel should be deafened.
    ///
    /// When deafened, no more messages are read from the socket until it is undeafened.
    pub fn set_self_deafened(&mut self, deafened: bool) {
        self.buffer.borrow_mut().set_deafened(deafened);
    }

    /// Whether connections from this channel are deafened.
    pub fn is_self_deafened(&self) -> bool {
        self.buffer.borrow().is_deafened()
    }
}

impl<N, P> Snowflake for BufferedChannel<N, P> {
    fn id(&self) -> u64 {
        self.thread_channel.id()
    }
}

impl<N, P> Channel for BufferedChannel<N, P> {
    fn remote_address(&self) -> Option<SocketAddr> {
        BufferedChannel::remote_address(self)
    }

    fn local_address(&self) -> Option<SocketAddr> {
        BufferedChannel::local_address(self)
    }

    fn close(&mut self) -> io::Result<()> {
        BufferedChannel::close(self);
        Ok(())
    }
}

impl<N, P> BufferedChannel<N, P> {
    fn send(&self, command: Command<P>) -> io::Result<()> {
        // If the buffer is shutdown we know the channel was closed and so
        // need to fail the result right away. If it is not shutdown the handling of the rest
        // will be done in execute()
        if !self.buffer.borrow().is_open() {
            Err(io::ErrorKind::NotConnected.into())
        } else {
            send(&self.parent, command)
        }
    }
}

impl<N, P> Unpin for BufferedChannel<N, P> {}

impl<N, P> Sink<P> for BufferedChannel<N, P> {
    type Error = io::Error;

    fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.buffer.borrow().is_open() {
            Poll::Ready(Err(io::ErrorKind::NotConnected.into()))
        } else {
            Poll::Ready(Ok(()))
        }
    }

    fn start_send(self: Pin<&mut Self>, message: P) -> io::Result<()> {
        self.get_mut().write(message)
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().flush();
        Poll::Ready(Ok(()))
    }

    /// Request to close this channel once all pending messages have been sent, like [`close`](BufferedChannel::close).
    ///
    /// This is ready immediately and does not wait until the channel is closed.
    fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().close();
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DefaultSocketManagerBuilder;
    use crate::hooks::{EventListener, ListenerAdapter};
    use crate::requests::BufferedSink;
    use crate::requests::sockactions::SocketAction;
    use crate::utils::EventManager;
    use crate::utils::concurrent::ScheduledThreadPoolExecutor;
    use bytes::BytesMut;

    struct GenericEventAdapter;

    impl EventListener<BytesMut, BytesMut> for GenericEventAdapter {}

    impl ListenerAdapter<BytesMut, BytesMut> for GenericEventAdapter {
        async fn on_message_received(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
            message: BytesMut,
        ) -> io::Result<()> {
            channel.on_message_received(message);
            Ok(())
        }

        async fn write(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
            message: BytesMut,
        ) -> io::Result<()> {
            channel.write(message)
        }
    }

    #[test]
    fn send() {
        let socket_manager = crate::Manager::Socket(
            DefaultSocketManagerBuilder::new()
                .set_socket_pool(ScheduledThreadPoolExecutor::new(1, 64).unwrap())
                .add_event_listener_provider(|| GenericEventAdapter)
                .build()
                .unwrap(),
        );
        let buffer = Rc::default();
        let port = std::sync::Arc::new(crate::handle::CompletionService::new_factory()(8).unwrap());
        let thread_channel = ThreadChannel::new(
            0,
            0,
            std::sync::Arc::new(crate::utils::concurrent::Dispatcher::new(&port).0),
        );
        let head = BufferedSink::new(&socket_manager, &buffer, &thread_channel, &Rc::default());
        let mut channel: BufferedChannel<BytesMut, BytesMut> = BufferedChannel::new(
            socket_manager,
            Rc::clone(&buffer),
            thread_channel,
            Rc::default(),
            head.channel(),
        );
        channel
            .send_message(BytesMut::from(&b"ping"[..]))
            .complete()
            .unwrap();
        assert_eq!(channel.bytes_queued(), 4);
        channel.close();
        assert!(channel.write(BytesMut::from(&b"pong"[..])).is_err());
        assert_eq!(buffer.borrow_mut().read(usize::MAX).len(), 1);
    }
}
