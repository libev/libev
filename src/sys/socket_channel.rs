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
use crate::handle::event::Event;
use crate::handle::socket;
use crate::handle::{self, ConnectFuture, READABLE, WRITABLE};
use crate::utils::buffer::{self, AttachedFile};
use crate::utils::concurrent::{CompletableFuture, ScheduledExecutorService};
use crate::{Manager, ManagerBase};
use bytes::BytesMut;
use log::debug;
use socket2::{SockAddr, Socket};
use std::io::{self, IoSlice, Write};
use std::mem;
use std::net::{Shutdown, SocketAddr};
use std::os::fd::{AsFd, BorrowedFd};
use std::rc::Rc;
use std::time::Duration;

pub struct SocketChannel {
    socket: Socket,
    channel: Rc<BufferedChannelMixin>,
    socket_address: Option<SockAddr>,
    sending: usize,
    packet: Vec<BytesMut>,
    attachment: Option<AttachedFile>,
    flags: u32,
    closing: bool,
    disconnecting: bool,
    is_shutdown: bool,
    connection: ConnectFuture,
}

impl Drop for SocketChannel {
    fn drop(&mut self) {
        if self.channel.socket_manager().close_timeout() != Some(Duration::ZERO) {
            self.socket.shutdown(Shutdown::Write).ok();
        }
    }
}

impl SocketChannel {
    pub(crate) fn new(socket: Socket, socket_manager: Manager) -> Self {
        // A connection that is accepted has its peer already
        let remote_address = socket
            .peer_addr()
            .ok()
            .and_then(|address| address.as_socket());
        Self::create(
            socket,
            None,
            remote_address,
            socket_manager,
            ConnectFuture::none(),
        )
    }

    /// A channel that connects to the address, and completes the `connection` once it has or has not.
    pub(crate) fn connect(
        socket: Socket,
        address: SockAddr,
        socket_manager: Manager,
        connection: CompletableFuture<()>,
    ) -> Self {
        let remote_address = address.as_socket();
        Self::create(
            socket,
            Some(address),
            remote_address,
            socket_manager,
            ConnectFuture::new(connection),
        )
    }

    fn create(
        socket: Socket,
        socket_address: Option<SockAddr>,
        remote_address: Option<SocketAddr>,
        socket_manager: Manager,
        connection: ConnectFuture,
    ) -> Self {
        Self {
            socket,
            channel: Rc::new(BufferedChannelMixin::new(socket_manager, remote_address)),
            socket_address,
            sending: 0,
            packet: Vec::new(),
            attachment: None,
            flags: 0,
            closing: false,
            disconnecting: false,
            is_shutdown: false,
            connection,
        }
    }

    fn enable_flag(&mut self, manager: &mut ScheduledExecutorService, flag: u32) -> io::Result<()> {
        if self.flags & flag != 0 {
            // we can save a syscall if the flags did not change
            return Ok(());
        }
        self.flags |= flag;
        self.submit(manager, flag)
    }

    fn disable_flag(
        &mut self,
        manager: &mut ScheduledExecutorService,
        flag: u32,
    ) -> io::Result<()> {
        if self.flags & flag == 0 {
            // we can save a syscall if the flags did not change
            return Ok(());
        }
        self.flags &= !flag;
        self.submit(manager, flag)
    }

    fn submit(&self, manager: &mut ScheduledExecutorService, flag: u32) -> io::Result<()> {
        handle::submit(manager, &self.socket, self.flags, flag)
    }

    fn ready(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        socket::init(&self.socket, self.channel.socket_manager())?;
        let local_address = self.socket.local_addr().ok();
        self.channel.ready(
            manager,
            local_address.and_then(|address| address.as_socket()),
        );
        self.execute(manager)
    }

    fn next_packet(&mut self) {
        let mut buffer = self.channel.buffer().borrow_mut();
        let packet = buffer.read(self.channel.socket_manager().packet_limit());
        buffer.reuse(mem::replace(&mut self.packet, packet));
        self.sending = self.packet.iter().map(BytesMut::len).sum();
        if self.packet.is_empty() {
            self.attachment = buffer.take_file();
            if let Some(attachment) = &self.attachment {
                self.sending = attachment.size();
            }
        }
    }

    fn is_idle(&self) -> bool {
        self.packet.is_empty() && self.attachment.is_none()
    }

    fn send(&mut self) -> io::Result<bool> {
        if self.is_idle() {
            self.next_packet();
            if self.is_idle() {
                return Ok(false);
            }
        }
        if let Some(attachment) = &mut self.attachment {
            while attachment.remaining() > 0 {
                match socket::upload(&self.socket, attachment) {
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(error) => return Err(error),
                }
            }
            self.attachment = None;
        }
        while !self.packet.is_empty() {
            let mut slices = [IoSlice::new(&[]); 64];
            let total = slices.len().min(self.packet.len());
            for (slice, buffer) in slices.iter_mut().zip(&self.packet) {
                *slice = IoSlice::new(buffer);
            }
            let expected: usize = slices[..total].iter().map(|slice| slice.len()).sum();
            let data = if total == 1 {
                (&self.socket).write(&self.packet[0])
            } else {
                (&self.socket).write_vectored(&slices[..total])
            };
            let length = match data {
                Ok(length) => length,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(error) => return Err(error),
            };
            buffer::advance(&mut self.packet, length);
            if length != expected {
                return Ok(false);
            }
        }
        self.channel.handle_response(self.sending);
        Ok(true)
    }

    fn on_connected(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        if !socket::connected(&self.socket)? {
            return Ok(true);
        }
        self.socket_address = None;
        let result = self
            .disable_flag(manager, WRITABLE)
            .and_then(|()| self.ready(manager));
        match &result {
            Ok(_) => self.connection.connected(),
            Err(error) => self.connection.failed(error),
        }
        result
    }

    fn handle_event(
        &mut self,
        manager: &mut ScheduledExecutorService,
        data: io::Result<Event>,
    ) -> io::Result<bool> {
        let packet = data?;
        if packet.is_writable() && self.socket_address.is_some() {
            return self.on_connected(manager);
        }
        if packet.is_readable() {
            return self.read(manager);
        }
        self.execute(manager)
    }

    /// Ends the output of a closed channel, and discards what is received until the other side ends its own. A socket
    /// that is closed with data left to read resets the connection, and the data that was sent to it is lost.
    fn disconnect(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        if self.socket.shutdown(Shutdown::Write).is_err() {
            return Ok(false);
        }
        self.disconnecting = true;
        if !self.closing {
            self.closing = true;
            manager.close_after(self.channel.socket_manager().shutdown_timeout());
        }
        self.enable_flag(manager, READABLE)?;
        self.channel.close(manager);
        Ok(true)
    }

    fn read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        let buffer_size = self.channel.socket_manager().buffer_size();
        for _ in 0..self.channel.socket_manager().chunk_limit() {
            let data = {
                let buffer = &mut manager.read_buffer;
                buffer.reserve(buffer_size);
                socket::receive(&self.socket, buffer).map(|length| (length, buffer.split()))
            };
            match data {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Ok((length, _)) if length > 0 && self.disconnecting => {}
                Ok((length, message)) if length > 0 => {
                    self.channel.read(manager, message);
                    if length < buffer_size || self.channel.is_connected() || {
                        let buffer = self.channel.buffer().borrow();
                        !buffer.is_open() || buffer.is_deafened()
                    } {
                        break;
                    }
                }
                Ok((0, _)) => {
                    self.channel.buffer().borrow_mut().shutdown_input();
                    break;
                }
                _ => return Ok(false),
            }
        }
        self.execute(manager)
    }
}

impl SocketHandler for SocketChannel {
    fn execute(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        if self.disconnecting {
            return Ok(!self.is_shutdown && !self.channel.buffer().borrow().is_input_shutdown());
        }
        self.channel.execute(manager);
        if self.channel.buffer().borrow().is_input_shutdown() {
            if !self.channel.is_connected() {
                self.channel.buffer().borrow_mut().close();
            } else if !self.closing {
                self.closing = true;
                manager.close_after(self.channel.socket_manager().shutdown_timeout());
            }
        }
        while self.send()? {
            self.channel.execute(manager);
        }
        if self.is_idle() {
            self.disable_flag(manager, WRITABLE)?;
        } else {
            self.enable_flag(manager, WRITABLE)?;
        }
        let (is_open, is_readable) = {
            let buffer = self.channel.buffer().borrow();
            (
                buffer.is_open(),
                !buffer.is_input_shutdown() && !buffer.is_deafened(),
            )
        };
        if !self.channel.is_connected() && is_open && is_readable {
            self.enable_flag(manager, READABLE)?;
        } else {
            self.disable_flag(manager, READABLE)?;
        }
        if !is_open && !self.is_idle() && !self.closing {
            self.closing = true;
            manager.close_after(self.channel.socket_manager().shutdown_timeout());
        }
        if is_open || !self.is_idle() {
            return Ok(true);
        }
        // A close timeout of zero asks for the connection to be reset
        if self.is_shutdown
            || self.channel.buffer().borrow().is_input_shutdown()
            || self.channel.socket_manager().close_timeout() == Some(Duration::ZERO)
        {
            return Ok(false);
        }
        self.disconnect(manager)
    }

    fn socket(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }

    fn on_registered(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        match &self.socket_address {
            Some(address) => {
                // A connection that is refused right away, for example to a closed port of this machine on some
                // systems, is reported to the future of the connection like one that is refused later
                match socket::connect(&self.socket, address) {
                    Ok(true) => return self.on_connected(manager),
                    Ok(false) => {}
                    Err(error) => {
                        self.connection.failed(&error);
                        return Ok(false);
                    }
                }
                self.enable_flag(manager, WRITABLE)?;
                manager.setup_keep_alive(self.channel.socket_manager().connect_timeout());
                Ok(true)
            }
            None => self.ready(manager),
        }
    }

    fn handle(
        &mut self,
        manager: &mut ScheduledExecutorService,
        data: io::Result<Event>,
    ) -> io::Result<bool> {
        let result = self.handle_event(manager, data);
        // The executor does not keep the error that closes a channel, so a connection that fails, for example because
        // it is refused, has to report it here
        if let Err(error) = &result {
            self.connection.failed(error);
        }
        result
    }

    fn shutdown(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.is_shutdown = true;
        self.channel.buffer().borrow_mut().close();
        self.execute(manager)
    }

    fn check_expired(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        if self.socket_address.is_some() {
            debug!("Socket timed out");
            let error = io::Error::new(io::ErrorKind::TimedOut, "the connection timed out");
            self.connection.failed(&error);
            return Ok(false);
        }
        if self.disconnecting {
            return Ok(true);
        }
        self.channel.check_expired(manager);
        self.execute(manager)
    }

    fn close(&mut self, manager: &mut ScheduledExecutorService) {
        // A disconnecting channel has been closed for its listeners already
        if !self.disconnecting {
            self.channel.close(manager);
        }
    }
}
