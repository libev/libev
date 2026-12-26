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
use crate::entities::channel::middleman::BufferedChannel;
use crate::events::Sealed;
use crate::events::channel::update::ChannelUpdateSlowmodeEvent;
use crate::events::channel::{ChannelDisconnectEvent, ChannelReadyEvent, ChannelTimeoutEvent};
use crate::events::message::MessageReceivedEvent;
use crate::hooks::ListenerAdapter;
use crate::requests::{Command, CommandQueue, Parent};
use crate::utils::Buffer;
use crate::utils::cache::ChannelCacheView;
use crate::utils::{EventManager, EventQueue, Payload};
use bytes::BytesMut;
use log::debug;
use std::any::{Any, type_name};
use std::cell::RefCell;
use std::io;
use std::marker::PhantomData;
use std::rc::Rc;

pub struct InterfacedEventManager<P: EventManager, L, O, E: ?Sized, N> {
    lower: P,
    listener: L,
    channel: BufferedChannel<N, P::Input>,
    events: Rc<EventQueue<N>>,
    outbound: Rc<CommandQueue<O>>,
    marker: PhantomData<fn(Box<E>)>,
}

impl<P: EventManager, L, O: Any + Send, E: ?Sized, N: Any + Send>
    InterfacedEventManager<P, L, O, E, N>
{
    pub(crate) fn new(
        lower: P,
        listener: L,
        socket_manager: &Manager,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<BytesMut, BytesMut>,
    ) -> Self {
        let events = Rc::<EventQueue<N>>::default();
        let channel = BufferedChannel::new(
            socket_manager.clone(),
            Rc::clone(buffer),
            thread_channel.at_position(lower.position() + 1),
            Rc::clone(&events),
            lower.channel(),
        );
        Self {
            lower,
            listener,
            channel,
            events,
            outbound: Rc::default(),
            marker: PhantomData,
        }
    }
}

impl<P, L, O, E, N> InterfacedEventManager<P, L, O, E, N>
where
    P: EventManager,
    L: ListenerAdapter<P::Output, O, E, N, P::Input> + 'static,
    O: Any + Send,
    E: ?Sized + Sealed,
    N: Any + Send,
{
    async fn handle_event(&mut self, payload: Payload<P::Output>) -> io::Result<()> {
        let (identifier, event) = match payload {
            Payload::Message(event) => return self.on_message_received(event).await,
            Payload::Event(identifier, event) => (identifier, event),
        };
        match identifier {
            ChannelReadyEvent::IDENTIFIER => self.listener.on_ready(&mut self.channel).await,
            ChannelDisconnectEvent::IDENTIFIER => {
                self.listener.on_channel_disconnect(&mut self.channel).await
            }
            ChannelUpdateSlowmodeEvent::IDENTIFIER => {
                self.listener
                    .on_channel_update_slowmode(&mut self.channel)
                    .await
            }
            ChannelTimeoutEvent::IDENTIFIER => {
                self.listener.on_channel_timeout(&mut self.channel).await
            }
            _ => match E::downcast(event) {
                Ok(event) => {
                    self.listener
                        .on_generic_event(&mut self.channel, event)
                        .await
                }
                Err(event) => {
                    self.channel.on_generic_event(event);
                    Ok(())
                }
            },
        }
    }

    async fn handle_command(&mut self, command: Command<O>) -> io::Result<()> {
        match command {
            Command::Write(message, None) => self.listener.write(&mut self.channel, message).await,
            // The writer asked for the result, so a failed write is reported to it and does not close the channel
            Command::Write(message, Some(completion)) => {
                completion.complete(self.listener.write(&mut self.channel, message).await);
                Ok(())
            }
            Command::File(file, None) => self.listener.write_file(&mut self.channel, file).await,
            Command::File(file, Some(completion)) => {
                completion.complete(self.listener.write_file(&mut self.channel, file).await);
                Ok(())
            }
            Command::Flush => {
                self.channel.flush();
                Ok(())
            }
            Command::Close => self.listener.close(&mut self.channel).await,
            Command::Event(event) => match E::downcast(event) {
                Ok(event) => self.listener.handle_event(&mut self.channel, event).await,
                Err(event) => self.channel.send_event(event),
            },
        }
    }

    async fn on_message_received(
        &mut self,
        event: MessageReceivedEvent<<P as EventManager>::Output>,
    ) -> io::Result<()> {
        let message = event.message();
        if self.listener.filter(&mut self.channel, &message) {
            return self
                .listener
                .on_message_received(&mut self.channel, message)
                .await;
        }
        let mut message = Some(message);
        match (&mut message as &mut dyn Any)
            .downcast_mut::<Option<N>>()
            .and_then(Option::take)
        {
            Some(message) => self.channel.on_message_received(message),
            None => debug!(
                "Received message with unhandled type: {}",
                type_name::<P::Output>()
            ),
        }
        Ok(())
    }
}

impl<P, L, O, E, N> EventManager for InterfacedEventManager<P, L, O, E, N>
where
    P: EventManager,
    L: ListenerAdapter<P::Output, O, E, N, P::Input> + 'static,
    O: Any + Send,
    E: ?Sized + Sealed,
    N: Any + Send,
{
    type Output = N;

    type Input = O;

    fn events(&self) -> &EventQueue<N> {
        &self.events
    }

    fn channel(&self) -> Parent<O> {
        Rc::clone(&self.outbound) as Parent<O>
    }

    fn position(&self) -> usize {
        self.lower.position() + 1
    }

    fn channels(&self, channels: &mut Vec<Box<dyn Any>>) {
        self.lower.channels(channels);
        channels.push(Box::new(self.channel.clone()));
    }

    fn cache(&self, view: &ChannelCacheView) {
        view.add(self.channel.thread_channel().clone());
    }

    async fn handle(&mut self) -> io::Result<bool> {
        let mut data = self.lower.handle().await?;
        while let Some(event) = self.lower.events().pop_front() {
            data = true;
            self.handle_event(event).await?;
        }
        while let Some(command) = self.outbound.pop_front() {
            data = true;
            self.handle_command(command).await?;
        }
        Ok(data)
    }

    fn clear(&mut self) {
        self.lower.clear();
        self.events.clear();
        self.outbound.clear();
    }
}
