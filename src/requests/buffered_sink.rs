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

use crate::entities::channel::concrete::ThreadChannel;
use crate::entities::channel::middleman::BufferedChannel;
use crate::requests::{Command, Parent, Requester};
use crate::utils::cache::ChannelCacheView;
use crate::utils::{Buffer, FileUpload};
use crate::utils::{EventManager, EventQueue};
use crate::{Manager, ManagerBase};
use bytes::BytesMut;
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::rc::Rc;

pub struct BufferedSink {
    socket_manager: Manager,
    buffer: Rc<RefCell<Buffer>>,
    thread_channel: ThreadChannel<BytesMut, BytesMut>,
    events: Rc<EventQueue<BytesMut>>,
    parent: Parent<BytesMut>,
}

impl BufferedSink {
    pub(crate) fn new(
        socket_manager: &Manager,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<BytesMut, BytesMut>,
        events: &Rc<EventQueue<BytesMut>>,
    ) -> Rc<Self> {
        let socket = SocketSink {
            socket_manager: socket_manager.clone(),
            buffer: Rc::clone(buffer),
        };
        Rc::new(Self {
            socket_manager: socket_manager.clone(),
            buffer: Rc::clone(buffer),
            thread_channel: thread_channel.at_position(0),
            events: Rc::clone(events),
            parent: Rc::new(socket),
        })
    }
}

/// Writes the messages of the first listener to the socket. The socket ignores the events.
struct SocketSink {
    socket_manager: Manager,
    buffer: Rc<RefCell<Buffer>>,
}

impl SocketSink {
    fn write(&self, message: BytesMut) -> io::Result<()> {
        self.buffer.borrow_mut().write(
            message,
            self.socket_manager.threshold(),
            self.socket_manager.large_threshold(),
        )
    }

    fn write_file(&self, file: FileUpload) -> io::Result<()> {
        self.buffer.borrow_mut().write_file(
            file,
            self.socket_manager.threshold(),
            self.socket_manager.large_threshold(),
        )
    }
}

impl Requester<BytesMut> for SocketSink {
    fn request(&self, command: Command<BytesMut>) -> io::Result<()> {
        match command {
            Command::Write(message, None) => self.write(message),
            Command::Write(message, Some(completion)) => {
                completion.complete(self.write(message));
                Ok(())
            }
            Command::File(file, None) => self.write_file(file),
            Command::File(file, Some(completion)) => {
                completion.complete(self.write_file(file));
                Ok(())
            }
            Command::Flush => {
                self.buffer.borrow_mut().emit();
                Ok(())
            }
            Command::Close => {
                self.buffer.borrow_mut().close();
                Ok(())
            }
            Command::Event(_) => Ok(()),
        }
    }
}

impl EventManager for Rc<BufferedSink> {
    type Output = BytesMut;

    type Input = BytesMut;

    fn events(&self) -> &EventQueue<BytesMut> {
        &self.events
    }

    fn channel(&self) -> Parent<BytesMut> {
        Rc::clone(&self.parent)
    }

    fn position(&self) -> usize {
        0
    }

    fn channels(&self, channels: &mut Vec<Box<dyn Any>>) {
        channels.push(Box::new(BufferedChannel::new(
            self.socket_manager.clone(),
            Rc::clone(&self.buffer),
            self.thread_channel.clone(),
            Rc::clone(&self.events),
            self.channel(),
        )));
    }

    fn cache(&self, view: &ChannelCacheView) {
        view.add(self.thread_channel.clone());
    }

    async fn handle(&mut self) -> io::Result<bool> {
        Ok(false)
    }

    fn clear(&mut self) {
        self.events.clear();
    }
}
