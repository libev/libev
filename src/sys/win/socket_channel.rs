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

use crate::handle::Completion;
use crate::handle::SocketHandler;
use crate::handle::event::Event;
use crate::handle::socket;
use crate::handle::{SocketChannelMixin, SocketChannelState};
use crate::utils::buffer::AttachedFile;
use crate::utils::concurrent::{CompletableFuture, ScheduledExecutorService};
use crate::{Manager, ManagerBase};
use bytes::BytesMut;
use socket2::{SockAddr, Socket};
use std::io;

pub struct SocketChannel {
    state: SocketChannelState,
}

impl SocketChannel {
    pub(crate) fn new(socket: Socket, socket_manager: Manager) -> Self {
        Self {
            state: SocketChannelState::new(socket, None, socket_manager),
        }
    }

    pub(crate) fn connect(
        socket: Socket,
        address: SockAddr,
        socket_manager: Manager,
        connection: CompletableFuture<()>,
    ) -> Self {
        Self {
            state: SocketChannelState::connecting(socket, address, socket_manager, connection),
        }
    }

    fn read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.state.receiving = false;
        let buffer_size = self.state.channel.socket_manager().buffer_size();
        for _ in 0..self.state.channel.socket_manager().chunk_limit() {
            let data = {
                let buffer = &mut manager.read_buffer;
                buffer.reserve(buffer_size);
                socket::receive(&self.state.socket, buffer).map(|length| (length, buffer.split()))
            };
            match data {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Ok((length, _)) if length > 0 && self.state.disconnecting => {}
                Ok((length, message)) if length > 0 => {
                    self.state.channel.read(manager, message);
                    self.send(manager)?;
                    if length < buffer_size
                        || self.state.channel.is_connected()
                        || !self.state.channel.buffer().borrow().is_open()
                        || self.state.channel.buffer().borrow().is_deafened()
                    {
                        break;
                    }
                }
                Ok((0, _)) => {
                    self.state.channel.buffer().borrow_mut().shutdown_input();
                    break;
                }
                _ => return Ok(false),
            }
        }
        self.execute(manager)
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
        completion: Completion,
    ) -> io::Result<bool> {
        let mut content = match Event::from_completion(completion) {
            Ok(content) => content,
            // A connection that fails, for example because it is refused, completes with the error
            Err(error) => {
                self.state.connect_failed(&error);
                return Ok(false);
            }
        };
        match content.opcode() {
            Event::CONNECT => {
                socket::connected(&self.state.socket)?;
                self.on_connected(manager)
            }
            Event::READ => {
                manager.array.events.push(content);
                self.read(manager)
            }
            Event::WRITE if content.advance() => {
                Ok(manager.write(&self.state.socket, content).is_ok())
            }
            Event::WRITE => {
                self.state
                    .channel
                    .buffer()
                    .borrow_mut()
                    .reuse(content.take_buffers());
                manager.array.events.push(content);
                self.handle_response(manager)
            }
            Event::FILE if content.advance_attachment()? => {
                Ok(manager.write_file(&self.state.socket, content).is_ok())
            }
            Event::FILE => {
                manager.array.events.push(content);
                self.handle_response(manager)
            }
            _ => Ok(false),
        }
    }

    fn do_begin_read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<()> {
        let event = Event::recycle(manager.array.events.pop(), Vec::new());
        manager.read(&self.state.socket, event)
    }

    fn do_write(
        &mut self,
        manager: &mut ScheduledExecutorService,
        messages: Vec<BytesMut>,
    ) -> io::Result<()> {
        let event = Event::recycle(manager.array.events.pop(), messages);
        manager.write(&self.state.socket, event)
    }

    fn upload(
        &mut self,
        manager: &mut ScheduledExecutorService,
        attachment: AttachedFile,
    ) -> io::Result<()> {
        let mut event = Event::recycle(manager.array.events.pop(), Vec::new());
        event.set_attachment(attachment);
        manager.write_file(&self.state.socket, event)
    }
}
