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

use crate::entities::channel::middleman::BufferedChannel;
use crate::events::{GenericEvent, Sealed};
use crate::hooks::EventListener;
use crate::utils::{BufferedFilter, FileUpload};
use std::any::Any;
use std::io;

/// A trait which divides [`GenericEvent`] for you. You should override the methods provided by this trait for your
/// event listener implementation.
///
/// Register a [`ListenerAdapter`] with [`add_event_listener_provider`]. Events from the socket reach the listeners in
/// the order they were registered, and a message written by a listener passes the listeners before it on the way to
/// the socket. Every listener implements [`on_message_received`] and [`write`], by default every other method passes
/// the event or message on through the [`BufferedChannel`].
///
/// `I` is the type of the messages from the socket side, `O` is the type of the messages from the next listener, `E`
/// is the type of the specific events pushed to the [`EventListener`]. `N` is the type of the messages for the next
/// listener, by default `I`, and `P` is the type of the messages for the socket side, by default `O`.
/// If a method returns an error, the [`BufferedChannel`] is closed.
///
/// [`add_event_listener_provider`]: crate::DefaultSocketManagerBuilder::add_event_listener_provider
/// [`on_message_received`]: Self::on_message_received
/// [`write`]: Self::write
#[allow(async_fn_in_trait)]
pub trait ListenerAdapter<
    I: Any + Send,
    O: Any + Send,
    E: ?Sized + Sealed = dyn GenericEvent,
    N: Any + Send = I,
    P: Any + Send = O,
>: EventListener<I, O, E, N, P> + Send
{
    /// Handles the [`ChannelReadyEvent`], which indicates that the channel is ready to be used.
    ///
    /// [`ChannelReadyEvent`]: crate::events::channel::ChannelReadyEvent
    async fn on_ready(&mut self, channel: &mut BufferedChannel<N, P>) -> io::Result<()> {
        channel.on_ready();
        Ok(())
    }

    /// Handles the [`MessageReceivedEvent`], which indicates that a message was received in the channel.
    ///
    /// [`MessageReceivedEvent`]: crate::events::message::MessageReceivedEvent
    async fn on_message_received(
        &mut self,
        channel: &mut BufferedChannel<N, P>,
        message: I,
    ) -> io::Result<()>;

    /// Handles the [`ChannelDisconnectEvent`], which indicates that the channel has been disconnected from the remote
    /// side.
    ///
    /// [`ChannelDisconnectEvent`]: crate::events::channel::ChannelDisconnectEvent
    async fn on_channel_disconnect(
        &mut self,
        channel: &mut BufferedChannel<N, P>,
    ) -> io::Result<()> {
        channel.on_channel_disconnect();
        Ok(())
    }

    /// Handles the [`ChannelUpdateSlowmodeEvent`], which indicates that the slow mode of the channel has been updated.
    ///
    /// The new slow mode is returned by [`BufferedChannel::is_locked`].
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    async fn on_channel_update_slowmode(
        &mut self,
        channel: &mut BufferedChannel<N, P>,
    ) -> io::Result<()> {
        channel.on_channel_update_slowmode();
        Ok(())
    }

    /// Handles the [`ChannelTimeoutEvent`], which indicates that the [AFK timeout] of the channel has been reached.
    ///
    /// [`ChannelTimeoutEvent`]: crate::events::channel::ChannelTimeoutEvent
    /// [AFK timeout]: crate::DefaultSocketManagerBuilder::set_afk_timeout
    async fn on_channel_timeout(&mut self, channel: &mut BufferedChannel<N, P>) -> io::Result<()> {
        channel.on_channel_timeout();
        Ok(())
    }

    /// Handles a message from the next listener, for example to encode it.
    async fn write(&mut self, channel: &mut BufferedChannel<N, P>, message: O) -> io::Result<()>;

    /// Handles a file from the next listener, which by default is passed on as it is.
    ///
    /// A listener which changes the bytes of its messages, for example to encrypt them, has to handle the file too.
    async fn write_file(
        &mut self,
        channel: &mut BufferedChannel<N, P>,
        file: FileUpload,
    ) -> io::Result<()> {
        channel.write_file(file)
    }

    /// Handles [`BufferedChannel::close`] of the next listener.
    async fn close(&mut self, channel: &mut BufferedChannel<N, P>) -> io::Result<()> {
        channel.close();
        Ok(())
    }

    /// Decides whether the specified message from the socket side should be handled by [`on_message_received`],
    /// which by default is every message.
    ///
    /// If the message is not handled, it is passed on to the next listener when `N` is `I`, and dropped otherwise.
    ///
    /// [`on_message_received`]: Self::on_message_received
    fn filter(&self, channel: &mut BufferedChannel<N, P>, message: &I) -> bool {
        BufferedFilter::ALL.filter(channel, message)
    }
}
