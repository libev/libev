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

use crate::events::GenericEvent;
use crate::requests::WriteCompletion;
use crate::utils::FileUpload;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::io;
use std::rc::Rc;

/// The previous listener of a channel, which handles the requests of the channel in order.
pub type Parent<T> = Rc<dyn Requester<T>>;

/// Handles the requests of a channel in order.
pub trait Requester<T> {
    /// Handles the `command`.
    fn request(&self, command: Command<T>) -> io::Result<()>;
}

type Commands<T> = VecDeque<Command<T>>;

/// A request of a channel to its previous listener.
pub enum Command<T> {
    Write(T, Option<WriteCompletion>),
    File(FileUpload, Option<WriteCompletion>),
    Flush,
    Close,
    Event(Box<dyn GenericEvent>),
}

/// Queues the requests of a channel until its listener handles them.
pub(crate) struct CommandQueue<T> {
    commands: RefCell<Commands<T>>,
}

impl<T> CommandQueue<T> {
    pub(crate) fn pop_front(&self) -> Option<Command<T>> {
        self.commands.borrow_mut().pop_front()
    }

    pub(crate) fn clear(&self) {
        self.commands.borrow_mut().clear();
    }
}

impl<T> Default for CommandQueue<T> {
    fn default() -> Self {
        Self {
            commands: RefCell::new(VecDeque::with_capacity(1)),
        }
    }
}

impl<T> Requester<T> for CommandQueue<T> {
    fn request(&self, command: Command<T>) -> io::Result<()> {
        self.commands.borrow_mut().push_back(command);
        Ok(())
    }
}

/// Passes the `command` on to the `parent`.
pub(crate) fn send<T>(parent: &Parent<T>, command: Command<T>) -> io::Result<()> {
    parent.request(command)
}
