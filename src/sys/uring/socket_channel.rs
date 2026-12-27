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
use crate::handle::SocketHandler;
use crate::handle::event::Event;
use crate::handle::{SocketChannelMixin, SocketChannelState};
use crate::utils::buffer::AttachedFile;
use crate::utils::concurrent::{CompletableFuture, ScheduledExecutorService};
use bytes::BytesMut;
use io_uring::opcode;
use rustix::io::Errno;
use rustix::pipe::{self, PipeFlags};
use socket2::{SockAddr, Socket};
use std::os::fd::{AsRawFd, OwnedFd};
use std::{io, mem};

/// The size of a pipe, which is the most that one splice moves through it.
const CHUNK_SIZE: u64 = 64 * 1024;

pub struct SocketChannel {
    state: SocketChannelState,
    cancelling: bool,
    attachment: Option<AttachedFile>,
    relay: Option<(OwnedFd, OwnedFd)>,
    relayed: usize,
}

impl SocketChannel {
    pub(crate) fn new(socket: Socket, socket_manager: Manager) -> Self {
        Self::create(SocketChannelState::new(socket, None, socket_manager))
    }

    pub(crate) fn connect(
        socket: Socket,
        address: SockAddr,
        socket_manager: Manager,
        connection: CompletableFuture<()>,
    ) -> Self {
        Self::create(SocketChannelState::connecting(
            socket,
            address,
            socket_manager,
            connection,
        ))
    }

    fn create(state: SocketChannelState) -> Self {
        Self {
            state,
            cancelling: false,
            attachment: None,
            relay: None,
            relayed: 0,
        }
    }

    fn read(
        &mut self,
        manager: &mut ScheduledExecutorService,
        body: Option<BytesMut>,
        more: bool,
    ) -> io::Result<bool> {
        self.state.receiving = more;
        self.cancelling &= more;
        match body {
            Some(_) if self.state.disconnecting => {}
            Some(message) => self.state.channel.read(manager, message),
            None => self.state.channel.buffer().borrow_mut().shutdown_input(),
        }
        self.execute(manager)
    }

    /// Moves the next part of the file into the pipe, or the part in the pipe to the socket.
    fn upload_chunk(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<()> {
        let (Some(attachment), Some((reader, writer))) = (&self.attachment, &self.relay) else {
            return Ok(());
        };
        if self.relayed > 0 {
            manager.upload(
                reader.as_raw_fd(),
                -1,
                self.state.socket.as_raw_fd(),
                self.relayed as u32,
            )
        } else {
            manager.upload(
                attachment.file.as_raw_fd(),
                attachment.position as i64,
                writer.as_raw_fd(),
                attachment.remaining().min(CHUNK_SIZE) as u32,
            )
        }
    }

    fn on_spliced(
        &mut self,
        manager: &mut ScheduledExecutorService,
        length: usize,
    ) -> io::Result<bool> {
        let Some(attachment) = &mut self.attachment else {
            return Ok(false);
        };
        if self.relayed > 0 {
            self.relayed -= length;
        } else if length == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        } else {
            attachment.position += length as u64;
            self.relayed = length;
        }
        if self.relayed > 0 || attachment.remaining() > 0 {
            self.upload_chunk(manager)?;
            return Ok(true);
        }
        self.attachment = None;
        self.handle_response(manager)
    }
}

impl SocketChannelMixin for SocketChannel {
    fn state(&self) -> &SocketChannelState {
        &self.state
    }

    fn state_mut(&mut self) -> &mut SocketChannelState {
        &mut self.state
    }

    fn handle_event(
        &mut self,
        manager: &mut ScheduledExecutorService,
        data: io::Result<Event>,
    ) -> io::Result<bool> {
        let packet = match data {
            Ok(Event::IoUring(packet)) => packet,
            Err(error)
                if error.raw_os_error() == Some(Errno::NOBUFS.raw_os_error())
                    || error.raw_os_error() == Some(Errno::CANCELED.raw_os_error()) =>
            {
                self.state.receiving = false;
                self.cancelling = false;
                return self.execute(manager);
            }
            // A connection that fails, for example because it is refused, is reported by the result of the request
            Err(error) => {
                self.state.connect_failed(&error);
                return Ok(false);
            }
            _ => return Ok(false),
        };
        match packet.opcode() {
            opcode::Connect::CODE => self.on_connected(manager),
            opcode::Recv::CODE => {
                let more = packet.more();
                self.read(manager, packet.into_body(), more)
            }
            opcode::Writev::CODE => self.handle_response(manager),
            opcode::Splice::CODE => self.on_spliced(manager, packet.result() as usize),
            _ => Ok(false),
        }
    }

    fn do_register(&self) -> io::Result<()> {
        self.state.socket.set_nonblocking(false)
    }

    fn do_begin_read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<()> {
        manager.read(&self.state.socket)
    }

    fn do_cancel_read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<()> {
        if manager.is_multishot_enabled() && !self.cancelling {
            self.cancelling = true;
            manager.unread()?;
        }
        Ok(())
    }

    fn do_write(
        &mut self,
        manager: &mut ScheduledExecutorService,
        messages: Vec<BytesMut>,
    ) -> io::Result<()> {
        let mut packet = manager.array.packets.pop().unwrap_or_default();
        self.state
            .channel
            .buffer()
            .borrow_mut()
            .reuse(mem::replace(&mut packet.messages, messages));
        manager.write(&self.state.socket, packet)
    }

    fn upload(
        &mut self,
        manager: &mut ScheduledExecutorService,
        attachment: AttachedFile,
    ) -> io::Result<()> {
        if self.relay.is_none() {
            self.relay = Some(pipe::pipe_with(PipeFlags::CLOEXEC)?);
        }
        self.attachment = Some(attachment);
        self.relayed = 0;
        self.upload_chunk(manager)
    }

    fn do_close(&mut self, manager: &mut ScheduledExecutorService) {
        manager.cancel(&self.state.socket).ok();
    }
}
