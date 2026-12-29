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

use crate::Manager;
use crate::entities::channel::concrete::ThreadChannel;
use crate::entities::channel::mixin::middleman::BufferedChannelMixin;
use crate::events::GenericEvent;
use crate::events::message::MessageReceivedEvent;
use crate::requests::Parent;
use crate::utils::Buffer;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledExecutorService;
use bytes::BytesMut;
use log::debug;
use std::any::{Any, type_name};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

pub enum Payload<T> {
    Message(MessageReceivedEvent<T>),
    Event(usize, Box<dyn GenericEvent>),
}

type Payloads<T> = VecDeque<Payload<T>>;

/// Queues the events of a channel until its next listener handles them.
pub struct EventQueue<T> {
    events: RefCell<Payloads<T>>,
}

impl<T> EventQueue<T> {
    pub(crate) fn push_back(&self, payload: Payload<T>) {
        self.events.borrow_mut().push_back(payload);
    }

    pub(crate) fn pop_front(&self) -> Option<Payload<T>> {
        self.events.borrow_mut().pop_front()
    }

    pub(crate) fn clear(&self) {
        self.events.borrow_mut().clear();
    }
}

impl<T> Default for EventQueue<T> {
    fn default() -> Self {
        Self {
            events: RefCell::new(VecDeque::with_capacity(1)),
        }
    }
}

pub type EventManagerProvider = Arc<
    dyn Fn(
            &Manager,
            &Rc<RefCell<Buffer>>,
            &ThreadChannel<BytesMut, BytesMut>,
            &Rc<EventQueue<BytesMut>>,
        ) -> Rc<dyn EventManagerProxy>
        + Send
        + Sync,
>;

/// An interface for libev's event manager system.
#[allow(async_fn_in_trait)]
pub trait EventManager: 'static {
    type Output: Any + Send;

    type Input: Any + Send;

    fn events(&self) -> &EventQueue<Self::Output>;

    fn channel(&self) -> Parent<Self::Input>;

    fn position(&self) -> usize;

    fn channels(&self, channels: &mut Vec<Box<dyn Any>>);

    fn cache(&self, view: &ChannelCacheView);

    async fn handle(&mut self) -> io::Result<bool>;

    fn clear(&mut self);
}

pub trait EventManagerProxy {
    fn channels(&self) -> Vec<Box<dyn Any>>;

    fn cache(&self, view: &ChannelCacheView);

    fn handle(
        self: Rc<Self>,
        channel: Rc<BufferedChannelMixin>,
        manager: &mut ScheduledExecutorService,
    );
}

impl<P: EventManager> EventManagerProxy for RefCell<P> {
    fn channels(&self) -> Vec<Box<dyn Any>> {
        let mut channels = Vec::new();
        self.borrow().channels(&mut channels);
        channels
    }

    fn cache(&self, view: &ChannelCacheView) {
        self.borrow().cache(view)
    }

    #[allow(clippy::await_holding_refcell_ref)]
    fn handle(
        self: Rc<Self>,
        channel: Rc<BufferedChannelMixin>,
        manager: &mut ScheduledExecutorService,
    ) {
        manager.enqueue(async move {
            let mut data = Ok(true);
            while let Ok(true) = data {
                data = self.borrow_mut().handle().await;
                while let Some(payload) = self.borrow().events().pop_front() {
                    if let Payload::Message(_) = payload {
                        debug!(
                            "Received message with unhandled type: {}",
                            type_name::<P::Output>()
                        );
                    }
                }
            }
            if data.is_err() {
                channel.buffer().borrow_mut().close();
                self.borrow_mut().clear();
            }
            channel.connect(false);
        })
    }
}
