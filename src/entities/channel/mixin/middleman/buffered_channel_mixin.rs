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
use crate::entities::channel::concrete::ThreadChannel;
use crate::entities::channel::mixin::ChannelMixin;
use crate::events::Event;
use crate::events::channel::update::ChannelUpdateSlowmodeEvent;
use crate::events::channel::{ChannelDisconnectEvent, ChannelReadyEvent, ChannelTimeoutEvent};
use crate::events::message::MessageReceivedEvent;
use crate::utils::Buffer;
use crate::utils::concurrent::ScheduledExecutorService;
use crate::utils::{EventManagerProxy, EventQueue, Payload};
use crate::{Manager, ManagerBase};
use bytes::BytesMut;
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Instant;

/// The state shared by the platform specific socket channels, such as the queue of pending messages.
pub struct BufferedChannelMixin {
    socket_manager: Manager,
    buffer: Rc<RefCell<Buffer>>,
    thread_channel: ThreadChannel<BytesMut, BytesMut>,
    events: Rc<EventQueue<BytesMut>>,
    channels: Vec<Box<dyn Any>>,
    proxy: Rc<dyn EventManagerProxy>,
    is_connected: Cell<bool>,
    is_ready: Cell<bool>,
    heartbeat_start_time: Cell<Instant>,
}

impl BufferedChannelMixin {
    pub(crate) fn new(socket_manager: Manager, remote_address: Option<SocketAddr>) -> Self {
        let buffer = Rc::default();
        let thread_channel = ScheduledExecutorService::thread_channel();
        if let Some(address) = remote_address {
            thread_channel.set_remote_address(address);
        }
        let events = Rc::default();
        let proxy = socket_manager.proxy(&buffer, &thread_channel, &events);
        Self {
            socket_manager,
            buffer,
            thread_channel,
            events,
            channels: proxy.channels(),
            proxy,
            is_connected: Cell::new(false),
            is_ready: Cell::new(false),
            heartbeat_start_time: Cell::new(Instant::now()),
        }
    }

    pub(crate) fn socket_manager(&self) -> &Manager {
        &self.socket_manager
    }

    pub(crate) fn buffer(&self) -> &RefCell<Buffer> {
        &self.buffer
    }

    pub(crate) fn channels(&self) -> &[Box<dyn Any>] {
        &self.channels
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.is_connected.get()
    }

    pub(crate) fn connect(&self, is_connected: bool) {
        self.is_connected.set(is_connected);
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.is_ready.get()
    }

    pub(crate) fn ready(
        self: &Rc<Self>,
        manager: &mut ScheduledExecutorService,
        local_address: Option<SocketAddr>,
    ) {
        if let Some(address) = local_address {
            self.thread_channel.set_local_address(address);
        }
        self.is_ready.set(true);
        manager.add_channel(self.thread_channel.id(), self.clone());
        self.proxy.cache(self.socket_manager.channel_cache());
        self.handle_event(manager, ChannelReadyEvent);
        if let Some(timeout) = self.socket_manager.afk_timeout() {
            manager.setup_keep_alive(timeout);
        }
    }

    pub(crate) fn read(self: &Rc<Self>, manager: &mut ScheduledExecutorService, message: BytesMut) {
        if self.socket_manager.afk_timeout().is_some() {
            self.heartbeat_start_time.set(Instant::now());
        }
        self.events
            .push_back(Payload::Message(MessageReceivedEvent::new(message)));
        self.wake(manager);
    }

    pub(crate) fn handle_response(&self, size: usize) {
        if self.socket_manager.afk_timeout().is_some() {
            self.heartbeat_start_time.set(Instant::now());
        }
        self.buffer.borrow_mut().skip(
            size,
            self.socket_manager.threshold(),
            self.socket_manager.large_threshold(),
        );
    }

    pub(crate) fn execute(self: &Rc<Self>, manager: &mut ScheduledExecutorService) {
        while self.buffer.borrow_mut().take_slowmode_change() {
            self.handle_event(manager, ChannelUpdateSlowmodeEvent);
        }
    }

    pub(crate) fn check_expired(self: &Rc<Self>, manager: &mut ScheduledExecutorService) {
        let Some(timeout) = self.socket_manager.afk_timeout() else {
            return;
        };
        let elapsed = self.heartbeat_start_time.get().elapsed();
        if elapsed >= timeout {
            self.heartbeat_start_time.set(Instant::now());
            self.handle_event(manager, ChannelTimeoutEvent);
            manager.setup_keep_alive(timeout);
        } else {
            manager.setup_keep_alive(timeout - elapsed);
        }
    }

    pub(crate) fn close(self: &Rc<Self>, manager: &mut ScheduledExecutorService) {
        if !self.is_ready() {
            return;
        }
        manager.remove_channel(self.thread_channel.id());
        self.socket_manager
            .channel_cache()
            .remove(self.thread_channel.id());
        self.buffer.borrow_mut().close();
        self.handle_event(manager, ChannelDisconnectEvent);
        if self.is_connected() {
            manager.deadline(self.socket_manager.timeout());
        }
    }

    fn handle_event<E: Event>(self: &Rc<Self>, manager: &mut ScheduledExecutorService, event: E) {
        self.events
            .push_back(Payload::Event(event.identifier(), Box::new(event)));
        self.wake(manager);
    }

    pub(crate) fn wake(self: &Rc<Self>, manager: &mut ScheduledExecutorService) {
        if !self.is_connected() {
            self.connect(true);
            Rc::clone(&self.proxy).handle(Rc::clone(self), manager);
        }
    }
}

impl ChannelMixin for BufferedChannelMixin {
    fn channels(&self) -> &[Box<dyn Any>] {
        BufferedChannelMixin::channels(self)
    }

    fn wake(self: Rc<Self>, manager: &mut ScheduledExecutorService) {
        BufferedChannelMixin::wake(&self, manager);
    }
}
