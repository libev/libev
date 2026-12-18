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

use std::fs::File;

/// Represents a file that is intended to be sent via a channel.
///
/// The file is sent from its start to its end, without being copied into a message. Once the file is handed off to
/// the channel, the channel closes it by itself after it was sent.
pub struct FileUpload {
    file: File,
}

impl FileUpload {
    /// Creates a [`FileUpload`] that sends the provided [`File`].
    pub fn from_data(file: File) -> Self {
        Self { file }
    }

    pub(crate) fn into_data(self) -> File {
        self.file
    }
}
