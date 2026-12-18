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

use crate::entities::channel::mixin::middleman::BufferedChannelMixin;
use crate::handle::SocketHandler;
use crate::handle::{BorrowedSocket, Completion, ConnectFuture, as_socket, socket};
use crate::utils::buffer::AttachedFile;
use crate::utils::concurrent::{CompletableFuture, ScheduledExecutorService};
use crate::{Manager, ManagerBase};
use bytes::BytesMut;
use log::debug;
use socket2::{SockAddr, Socket};
use std::io;
use std::net::Shutdown;
use std::rc::Rc;
use std::time::Duration;

pub(crate) struct SocketChannelState {
    pub(crate) socket: Socket,
    pub(crate) channel: Rc<BufferedChannelMixin>,
    pub(crate) socket_address: Option<SockAddr>,
    pub(crate) sending: Option<usize>,
    pub(crate) receiving: bool,
    pub(crate) closing: bool,
    connection: ConnectFuture,
}

impl SocketChannelState {
    pub(crate) fn new(
        socket: Socket,
        socket_address: Option<SockAddr>,
        socket_manager: Manager,
    ) -> Self {
        // A connection that is accepted has its peer already, a connection that is asked for has the address it is
        // connecting to
        let remote_address = match &socket_address {
            Some(address) => address.as_socket(),
            None => socket
                .peer_addr()
                .ok()
                .and_then(|address| address.as_socket()),
        };
        Self {
            socket,
            channel: Rc::new(BufferedChannelMixin::new(socket_manager, remote_address)),
            socket_address,
            sending: None,
            receiving: false,
            closing: false,
            connection: ConnectFuture::none(),
        }
    }

    /// The state of a channel that connects to the address, and completes the `connection` once it has or has not.
    pub(crate) fn connecting(
        socket: Socket,
        address: SockAddr,
        socket_manager: Manager,
        connection: CompletableFuture<()>,
    ) -> Self {
        let mut state = Self::new(socket, Some(address), socket_manager);
        state.connection = ConnectFuture::new(connection);
        state
    }

    /// Fails the connection that the channel is making, if it still is.
    pub(crate) fn connect_failed(&mut self, error: &io::Error) {
        self.connection.failed(error);
    }
}

impl Drop for SocketChannelState {
    fn drop(&mut self) {
        if self.channel.socket_manager().close_timeout() != Some(Duration::ZERO) {
            self.socket.shutdown(Shutdown::Write).ok();
        }
    }
}

/// The [`SocketHandler`] shared by the platform socket channels.
pub(crate) trait SocketChannelMixin: Sized {
    fn state(&self) -> &SocketChannelState;

    fn state_mut(&mut self) -> &mut SocketChannelState;

    fn handle_event(
        &mut self,
        manager: &mut ScheduledExecutorService,
        completion: Completion,
    ) -> io::Result<bool>;

    fn do_register(&self) -> io::Result<()> {
        Ok(())
    }

    fn do_begin_read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<()>;

    fn do_cancel_read(&mut self, _manager: &mut ScheduledExecutorService) -> io::Result<()> {
        Ok(())
    }

    fn do_write(
        &mut self,
        manager: &mut ScheduledExecutorService,
        messages: Vec<BytesMut>,
    ) -> io::Result<()>;

    fn do_close(&mut self, _manager: &mut ScheduledExecutorService) {}

    fn ready(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        let state = self.state();
        socket::init(&state.socket, state.channel.socket_manager())?;
        let local_address = state.socket.local_addr().ok();
        state.channel.ready(
            manager,
            local_address.and_then(|address| address.as_socket()),
        );
        SocketHandler::execute(self, manager)
    }

    fn upload(
        &mut self,
        manager: &mut ScheduledExecutorService,
        attachment: AttachedFile,
    ) -> io::Result<()>;

    fn send(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<()> {
        while self.state().sending.is_none() {
            let state = self.state_mut();
            let limit = state.channel.socket_manager().packet_limit();
            let (messages, attachment) = {
                let mut buffer = state.channel.buffer().borrow_mut();
                let messages = buffer.read(limit);
                let attachment = if messages.is_empty() {
                    buffer.take_file()
                } else {
                    None
                };
                (messages, attachment)
            };
            if !messages.is_empty() {
                state.sending = Some(messages.iter().map(BytesMut::len).sum());
                return self.do_write(manager, messages);
            }
            match attachment {
                Some(attachment) if attachment.remaining() == 0 => {
                    state.channel.handle_response(attachment.size());
                }
                Some(attachment) => {
                    state.sending = Some(attachment.size());
                    return self.upload(manager, attachment);
                }
                None => break,
            }
        }
        Ok(())
    }

    fn on_connected(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.state_mut().socket_address = None;
        let result = self.ready(manager);
        match &result {
            Ok(_) => self.state_mut().connection.connected(),
            Err(error) => self.state_mut().connect_failed(error),
        }
        result
    }

    fn handle_response(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        let state = self.state_mut();
        if let Some(size) = state.sending.take() {
            state.channel.handle_response(size);
        }
        SocketHandler::execute(self, manager)
    }
}

impl<T: SocketChannelMixin> SocketHandler for T {
    fn socket(&self) -> BorrowedSocket<'_> {
        as_socket(&self.state().socket)
    }

    fn on_registered(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.do_register()?;
        let state = self.state();
        match &state.socket_address {
            Some(address) => {
                // A connection that is refused right away, for example to a path that nothing is bound to, is reported
                // to the future of the connection like one that is refused later
                if let Err(error) = manager.connect(&state.socket, address) {
                    self.state_mut().connect_failed(&error);
                    return Ok(false);
                }
                let timeout = self.state().channel.socket_manager().connect_timeout();
                manager.setup_keep_alive(timeout);
                Ok(true)
            }
            None => self.ready(manager),
        }
    }

    fn handle(
        &mut self,
        manager: &mut ScheduledExecutorService,
        completion: Completion,
    ) -> io::Result<bool> {
        let result = self.handle_event(manager, completion);
        // The executor does not keep the error that closes a channel, so a connection that fails, for example because
        // it is refused, has to report it here
        if let Err(error) = &result {
            self.state_mut().connect_failed(error);
        }
        result
    }

    fn execute(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        let channel = Rc::clone(&self.state().channel);
        channel.execute(manager);
        if channel.buffer().borrow().is_input_shutdown() {
            if !channel.is_connected() {
                channel.buffer().borrow_mut().close();
            } else if !self.state().closing {
                self.state_mut().closing = true;
                manager.close_after(channel.socket_manager().shutdown_timeout());
            }
        }
        self.send(manager)?;
        let (is_open, is_deafened, is_input_shutdown) = {
            let buffer = channel.buffer().borrow();
            (
                buffer.is_open(),
                buffer.is_deafened(),
                buffer.is_input_shutdown(),
            )
        };
        if !self.state().receiving
            && !channel.is_connected()
            && is_open
            && !is_deafened
            && !is_input_shutdown
        {
            self.do_begin_read(manager)?;
            self.state_mut().receiving = true;
        } else if self.state().receiving && is_deafened {
            self.do_cancel_read(manager)?;
        }
        if !is_open && self.state().sending.is_some() && !self.state().closing {
            self.state_mut().closing = true;
            manager.close_after(channel.socket_manager().shutdown_timeout());
        }
        Ok(is_open || self.state().sending.is_some())
    }

    fn shutdown(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.state().channel.buffer().borrow_mut().close();
        self.execute(manager)
    }

    fn check_expired(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        if self.state().socket_address.is_some() {
            debug!("Socket timed out");
            let error = io::Error::new(io::ErrorKind::TimedOut, "the connection timed out");
            self.state_mut().connect_failed(&error);
            return Ok(false);
        }
        self.state().channel.check_expired(manager);
        self.execute(manager)
    }

    fn close(&mut self, manager: &mut ScheduledExecutorService) {
        self.state().channel.close(manager);
        self.do_close(manager);
    }
}
