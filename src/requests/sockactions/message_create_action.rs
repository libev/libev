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
use crate::requests::WriteCompletion;
use crate::requests::sockactions::SocketAction;
use crate::utils::FileUpload;
use std::cell::RefCell;
use std::future::{self, IntoFuture, Ready};
use std::io;
use std::rc::Rc;

type Callback = Box<dyn FnOnce(io::Result<()>)>;

/// Specialized [`SocketAction`] used for sending messages to [`BufferedChannel`]s.
///
/// This `struct` is created by [`BufferedChannel::send_message`] and [`BufferedChannel::send_files`]. See their
/// documentation for more.
#[must_use]
pub struct MessageCreateAction<'a, N, P> {
    channel: &'a mut BufferedChannel<N, P>,
    message: Option<P>,
    files: Vec<FileUpload>,
}

impl<'a, N, P> MessageCreateAction<'a, N, P> {
    pub(crate) fn new(channel: &'a mut BufferedChannel<N, P>, message: Option<P>) -> Self {
        Self {
            channel,
            message,
            files: Vec::new(),
        }
    }

    /// Adds the provided [`FileUpload`]s, which are sent after the message.
    pub fn add_files(mut self, files: impl IntoIterator<Item = FileUpload>) -> Self {
        self.files.extend(files);
        self
    }
}

impl<N, P> SocketAction<()> for MessageCreateAction<'_, N, P> {
    fn complete(self) -> io::Result<()> {
        let mut data = match self.message {
            Some(message) => self.channel.write(message),
            None => Ok(()),
        };
        for file in self.files {
            data = data.and_then(|()| self.channel.write_file(file));
        }
        self.channel.flush();
        data
    }

    /// The result is reported once the next listener has handled the message and the files, see
    /// [`SocketAction::queue`].
    fn queue<S, F>(self, success: S, failure: F) -> io::Result<()>
    where
        S: FnOnce(()) + 'static,
        F: FnOnce(io::Error) + 'static,
    {
        let callback: Callback = Box::new(move |result| match result {
            Ok(()) => success(()),
            Err(error) => failure(error),
        });
        let count = usize::from(self.message.is_some()) + self.files.len();
        if count == 0 {
            callback(Ok(()));
            return Ok(());
        }
        let state = Rc::new(RefCell::new((count, Some(callback))));
        let completion = || {
            let state = Rc::clone(&state);
            WriteCompletion::new(move |result| {
                let callback = {
                    let mut state = state.borrow_mut();
                    state.0 -= 1;
                    if result.is_ok() && state.0 > 0 {
                        return;
                    }
                    state.1.take()
                };
                if let Some(callback) = callback {
                    callback(result);
                }
            })
        };
        if let Some(message) = self.message {
            self.channel.write_notify(message, completion());
        }
        for file in self.files {
            self.channel.write_file_notify(file, completion());
        }
        self.channel.flush();
        Ok(())
    }
}

impl<N, P> IntoFuture for MessageCreateAction<'_, N, P> {
    type Output = io::Result<()>;
    type IntoFuture = Ready<io::Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        future::ready(self.complete())
    }
}
