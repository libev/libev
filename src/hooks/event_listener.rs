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
use std::any::Any;
use std::io;

/// libev pushes [`GenericEvent`]s to the registered [`EventListener`]s.
///
/// Every [`ListenerAdapter`] is an [`EventListener`], register it with the [`DefaultSocketManagerBuilder`].
///
/// `E` is the type of the specific events to handle, by default any [`GenericEvent`]. libev pushes every other
/// [`GenericEvent`] to the next [`EventListener`].
///
/// [`ListenerAdapter`]: crate::hooks::ListenerAdapter
/// [`DefaultSocketManagerBuilder`]: crate::DefaultSocketManagerBuilder
#[allow(async_fn_in_trait)]
pub trait EventListener<
    I: Any + Send,
    O: Any + Send,
    E: ?Sized + Sealed = dyn GenericEvent,
    N: Any + Send = I,
    P: Any + Send = O,
>
{
    /// Handles any [`GenericEvent`] of type `E` pushed by [`BufferedChannel::on_generic_event`].
    ///
    /// To get specific events with methods like [`on_message_received`] take a look at: [`ListenerAdapter`]
    ///
    /// [`on_message_received`]: crate::hooks::ListenerAdapter::on_message_received
    /// [`ListenerAdapter`]: crate::hooks::ListenerAdapter
    async fn on_generic_event(
        &mut self,
        channel: &mut BufferedChannel<N, P>,
        event: Box<E>,
    ) -> io::Result<()> {
        channel.on_generic_event(E::upcast(event));
        Ok(())
    }

    /// Handles [`BufferedChannel::send_event`] of the next listener, for example to change how this listener decodes
    /// the following messages.
    ///
    /// # Errors
    ///
    /// By default returns [`NotConnected`] if the channel has been closed.
    ///
    /// [`NotConnected`]: io::ErrorKind::NotConnected
    async fn handle_event(
        &mut self,
        channel: &mut BufferedChannel<N, P>,
        event: Box<E>,
    ) -> io::Result<()> {
        channel.send_event(E::upcast(event))
    }
}
