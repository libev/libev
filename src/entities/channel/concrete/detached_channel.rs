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
use crate::events::Event;
use crate::events::channel::update::ChannelUpdateSlowmodeEvent;
use crate::events::channel::{ChannelDisconnectEvent, ChannelReadyEvent};
use crate::events::message::MessageReceivedEvent;
use crate::handle::CompletionService;
use crate::requests::{Command, Parent, send};
use crate::utils::Buffer;
use crate::utils::concurrent::{Dispatcher, ScheduledThreadPoolExecutor, block_on};
use crate::utils::{EventManager, EventQueue, Payload};
use crate::{DefaultSocketManagerBuilder, Manager, ManagerBase};
use bytes::BytesMut;
use std::cell::RefCell;
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::{Arc, OnceLock};

/// A channel which is detached from any socket.
///
/// The messages pass through the same listeners as on a channel of a socket, on the current thread. The messages that
/// the listeners send to the socket are kept in this channel, see [`sent_messages`](Self::sent_messages), and
/// the messages that the last listener receives are kept too, see [`received_messages`](Self::received_messages).
///
/// The listeners are run until they have nothing left to do, so a listener that waits for something else than its
/// channel blocks the current thread.
pub struct DetachedChannel<P: EventManager> {
    socket_manager: Manager,
    buffer: Rc<RefCell<Buffer>>,
    thread_channel: ThreadChannel<BytesMut, BytesMut>,
    events: Rc<EventQueue<BytesMut>>,
    listeners: P,
    parent: Parent<P::Input>,
    messages: Vec<P::Output>,
    is_disconnected: bool,
}

impl<P: EventManager> DetachedChannel<P> {
    /// Creates a channel with the listeners of the `builder` and handles a new [`ChannelReadyEvent`].
    ///
    /// Without a [socket pool](DefaultSocketManagerBuilder::set_socket_pool), the channels share a pool of one
    /// thread, which only runs the actions of other threads on their [`ThreadChannel`].
    ///
    /// # Errors
    ///
    /// Returns an error if the [`SocketManager`](crate::SocketManager) could not be built, or the error of a listener.
    pub fn new(mut builder: DefaultSocketManagerBuilder<P>) -> io::Result<Self> {
        if builder.socket_pool.is_none() {
            builder.socket_pool = Some(socket_pool()?);
        }
        let factory = Arc::clone(&builder.factory);
        let socket_manager = Manager::Socket(builder.build()?);
        let port = Arc::new(CompletionService::new_factory()(1)?);
        let thread_channel = ThreadChannel::new(0, 0, Arc::new(Dispatcher::new(&port).0));
        let buffer = Rc::default();
        let events = Rc::default();
        let listeners = factory(&socket_manager, &buffer, &thread_channel, &events);
        let parent = listeners.channel();
        let mut channel = Self {
            socket_manager,
            buffer,
            thread_channel,
            events,
            listeners,
            parent,
            messages: Vec::new(),
            is_disconnected: false,
        };
        channel.handle(ChannelReadyEvent);
        channel.run()?;
        Ok(channel)
    }

    /// Returns the [`Manager`] instance of this channel.
    pub fn manager(&self) -> &Manager {
        &self.socket_manager
    }

    /// Handles a new [`MessageReceivedEvent`] of the message, as if it was read from the socket.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed, or the error of a listener, which closes the channel.
    ///
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn on_message_received(&mut self, message: BytesMut) -> io::Result<()> {
        if self.is_disconnected {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.events
            .push_back(Payload::Message(MessageReceivedEvent::new(message)));
        self.run()
    }

    /// Request to write a message via this channel, as the last listener writes it.
    ///
    /// This does not request a flush, call [`flush`](Self::flush) for that.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed, or the error of a listener, which closes the channel.
    ///
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn write(&mut self, message: P::Input) -> io::Result<()> {
        self.send(Command::Write(message, None))
    }

    /// Request to flush all pending messages via this channel.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed, or the error of a listener, which closes the channel.
    ///
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn flush(&mut self) -> io::Result<()> {
        self.send(Command::Flush)
    }

    /// Close down the current connection of this channel, after the listeners have handled the request.
    ///
    /// # Errors
    ///
    /// Returns [`NotConnected`] if the channel has been closed, or the error of a listener, which closes the channel.
    ///
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    pub fn close(&mut self) -> io::Result<()> {
        self.send(Command::Close)
    }

    /// Retrieves the messages that the last listener has received since the last call, in order.
    pub fn received_messages(&mut self) -> Vec<P::Output> {
        mem::take(&mut self.messages)
    }

    /// Retrieves the messages that have been flushed to the socket since the last call, in order.
    pub fn sent_messages(&mut self) -> Vec<BytesMut> {
        let mut buffer = self.buffer.borrow_mut();
        let messages = buffer.read(usize::MAX);
        let size = messages.iter().map(BytesMut::len).sum();
        buffer.skip(
            size,
            self.socket_manager.threshold(),
            self.socket_manager.large_threshold(),
        );
        messages
    }

    fn send(&mut self, command: Command<P::Input>) -> io::Result<()> {
        if self.is_disconnected {
            return Err(io::ErrorKind::NotConnected.into());
        }
        send(&self.parent, command)?;
        self.run()
    }

    fn handle<E: Event>(&self, event: E) {
        self.events
            .push_back(Payload::Event(event.identifier(), Box::new(event)));
    }

    /// Runs the listeners until they have nothing left to do, like the thread of a socket.
    fn run(&mut self) -> io::Result<()> {
        let mut data = Ok(());
        let mut is_pending = true;
        while is_pending {
            let mut result = Ok(true);
            while let Ok(true) = result {
                result = block_on(self.listeners.handle());
                self.retrieve();
            }
            if let Err(error) = result {
                self.buffer.borrow_mut().close();
                self.listeners.clear();
                data = data.and(Err(error));
            }
            is_pending = self.update();
        }
        data
    }

    /// Handles the events of the socket that have changed, and returns whether there was one.
    fn update(&mut self) -> bool {
        if self.buffer.borrow_mut().take_slowmode_change() {
            self.handle(ChannelUpdateSlowmodeEvent);
        } else if !self.buffer.borrow().is_open() && !self.is_disconnected {
            self.is_disconnected = true;
            self.handle(ChannelDisconnectEvent);
        } else {
            return false;
        }
        true
    }

    fn retrieve(&mut self) {
        while let Some(payload) = self.listeners.events().pop_front() {
            if let Payload::Message(event) = payload {
                self.messages.push(event.message());
            }
        }
    }
}

impl<P: EventManager> Snowflake for DetachedChannel<P> {
    fn id(&self) -> u64 {
        self.thread_channel.id()
    }
}

impl<P: EventManager> Channel for DetachedChannel<P> {
    fn remote_address(&self) -> Option<SocketAddr> {
        self.thread_channel.remote_address()
    }

    fn local_address(&self) -> Option<SocketAddr> {
        self.thread_channel.local_address()
    }

    fn close(&mut self) -> io::Result<()> {
        DetachedChannel::close(self)
    }
}

/// The pool shared by the channels that were built without a socket pool.
fn socket_pool() -> io::Result<ScheduledThreadPoolExecutor> {
    static SOCKET_POOL: OnceLock<ScheduledThreadPoolExecutor> = OnceLock::new();
    if let Some(socket_pool) = SOCKET_POOL.get() {
        return Ok(socket_pool.clone());
    }
    let socket_pool = ScheduledThreadPoolExecutor::new(1, 64)?;
    Ok(SOCKET_POOL.get_or_init(|| socket_pool).clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::channel::middleman::BufferedChannel;
    use crate::events::GenericEvent;
    use crate::hooks::{EventListener, ListenerAdapter};
    use crate::utils::BufferedFilter;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Passes every message on, and records the ready and disconnect events.
    #[derive(Clone, Default)]
    struct EchoAdapter {
        ready: Arc<AtomicUsize>,
        disconnect: Arc<AtomicUsize>,
    }

    impl EventListener<BytesMut, BytesMut> for EchoAdapter {}

    impl ListenerAdapter<BytesMut, BytesMut> for EchoAdapter {
        async fn on_ready(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
        ) -> io::Result<()> {
            self.ready.fetch_add(1, Ordering::Relaxed);
            channel.on_ready();
            Ok(())
        }

        async fn on_message_received(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
            message: BytesMut,
        ) -> io::Result<()> {
            if message.is_empty() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            channel.on_message_received(message);
            Ok(())
        }

        async fn on_channel_disconnect(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
        ) -> io::Result<()> {
            self.disconnect.fetch_add(1, Ordering::Relaxed);
            channel.on_channel_disconnect();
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
    fn receive() {
        let adapter = EchoAdapter::default();
        let builder = DefaultSocketManagerBuilder::new()
            .add_event_listener(adapter.clone())
            .add_event_listener(adapter.clone());
        let mut channel = DetachedChannel::new(builder).unwrap();
        assert_eq!(adapter.ready.load(Ordering::Relaxed), 2);
        channel
            .on_message_received(BytesMut::from(&b"ping"[..]))
            .unwrap();
        channel
            .on_message_received(BytesMut::from(&b"pong"[..]))
            .unwrap();
        assert_eq!(channel.received_messages(), [&b"ping"[..], &b"pong"[..]]);
        assert!(channel.received_messages().is_empty());
    }

    #[test]
    fn write() {
        let builder = DefaultSocketManagerBuilder::new().add_event_listener(EchoAdapter::default());
        let mut channel = DetachedChannel::new(builder).unwrap();
        channel.write(BytesMut::from(&b"ping"[..])).unwrap();
        assert!(channel.sent_messages().is_empty());
        channel.flush().unwrap();
        assert_eq!(channel.sent_messages(), [&b"ping"[..]]);
        assert_eq!(channel.thread_channel.id(), 0);
    }

    #[test]
    fn close() {
        let adapter = EchoAdapter::default();
        let builder = DefaultSocketManagerBuilder::new().add_event_listener(adapter.clone());
        let mut channel = DetachedChannel::new(builder).unwrap();
        Channel::close(&mut channel).unwrap();
        assert_eq!(adapter.disconnect.load(Ordering::Relaxed), 1);
        let error = channel.write(BytesMut::from(&b"ping"[..])).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotConnected);
        assert!(channel.close().is_err());
        assert_eq!(adapter.disconnect.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn fail() {
        let adapter = EchoAdapter::default();
        let builder = DefaultSocketManagerBuilder::new().add_event_listener(adapter.clone());
        let mut channel = DetachedChannel::new(builder).unwrap();
        let error = channel.on_message_received(BytesMut::new()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(adapter.disconnect.load(Ordering::Relaxed), 1);
        let error = channel
            .on_message_received(BytesMut::from(&b"ping"[..]))
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotConnected);
    }

    /// Decodes the messages to strings and encodes the lengths that are written.
    #[derive(Clone)]
    struct LengthCodec;

    impl EventListener<BytesMut, usize, dyn GenericEvent, String, BytesMut> for LengthCodec {}

    impl ListenerAdapter<BytesMut, usize, dyn GenericEvent, String, BytesMut> for LengthCodec {
        async fn on_message_received(
            &mut self,
            channel: &mut BufferedChannel<String, BytesMut>,
            message: BytesMut,
        ) -> io::Result<()> {
            channel.on_message_received(String::from_utf8_lossy(&message).into_owned());
            Ok(())
        }

        async fn write(
            &mut self,
            channel: &mut BufferedChannel<String, BytesMut>,
            message: usize,
        ) -> io::Result<()> {
            channel.write(BytesMut::from(message.to_string().as_bytes()))
        }

        fn filter(&self, _: &mut BufferedChannel<String, BytesMut>, message: &BytesMut) -> bool {
            message != &b"drop"[..]
        }
    }

    #[test]
    fn message_types() {
        let builder = DefaultSocketManagerBuilder::new().add_event_listener(LengthCodec);
        let mut channel = DetachedChannel::new(builder).unwrap();
        channel
            .on_message_received(BytesMut::from(&b"ping"[..]))
            .unwrap();
        assert_eq!(channel.received_messages(), ["ping"]);
        channel.write(4).unwrap();
        channel.flush().unwrap();
        assert_eq!(channel.sent_messages(), [&b"4"[..]]);
    }

    /// Uppercases the received messages which start with `!`, and passes the other messages on.
    #[derive(Clone)]
    struct ShoutAdapter;

    impl EventListener<BytesMut, BytesMut> for ShoutAdapter {}

    impl ListenerAdapter<BytesMut, BytesMut> for ShoutAdapter {
        async fn on_message_received(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
            message: BytesMut,
        ) -> io::Result<()> {
            channel.on_message_received(BytesMut::from(&message.to_ascii_uppercase()[..]));
            Ok(())
        }

        async fn write(
            &mut self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
            message: BytesMut,
        ) -> io::Result<()> {
            channel.write(message)
        }

        fn filter(
            &self,
            channel: &mut BufferedChannel<BytesMut, BytesMut>,
            message: &BytesMut,
        ) -> bool {
            BufferedFilter::new(|_, message: &BytesMut| message.starts_with(b"!"))
                .filter(channel, message)
        }
    }

    #[test]
    fn filter() {
        let builder = DefaultSocketManagerBuilder::new().add_event_listener(ShoutAdapter);
        let mut channel = DetachedChannel::new(builder).unwrap();
        channel
            .on_message_received(BytesMut::from(&b"!ping"[..]))
            .unwrap();
        channel
            .on_message_received(BytesMut::from(&b"pong"[..]))
            .unwrap();
        assert_eq!(channel.received_messages(), [&b"!PING"[..], &b"pong"[..]]);
    }

    #[test]
    fn filter_message_types() {
        let builder = DefaultSocketManagerBuilder::new().add_event_listener(LengthCodec);
        let mut channel = DetachedChannel::new(builder).unwrap();
        channel
            .on_message_received(BytesMut::from(&b"drop"[..]))
            .unwrap();
        channel
            .on_message_received(BytesMut::from(&b"ping"[..]))
            .unwrap();
        assert_eq!(channel.received_messages(), ["ping"]);
    }
}
