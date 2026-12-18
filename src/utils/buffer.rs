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

use crate::utils::FileUpload;
#[cfg(unix)]
use bytes::Buf;
use bytes::BytesMut;
use std::collections::VecDeque;
use std::fs::File;
use std::{io, mem};

/// Represents files that are attached to requests.
///
/// The file is sent from its `position` to its `length`.
pub(crate) struct AttachedFile {
    pub(crate) file: File,
    pub(crate) position: u64,
    pub(crate) length: u64,
}

impl AttachedFile {
    /// The size of the file as counted in the queue of the buffer.
    pub(crate) fn size(&self) -> usize {
        usize::try_from(self.length).unwrap_or(usize::MAX)
    }

    pub(crate) fn remaining(&self) -> u64 {
        self.length - self.position
    }
}

#[derive(Default)]
pub struct Buffer {
    queued: Vec<BytesMut>,
    ready: Vec<BytesMut>,
    /// The files with the number of messages that were written before each of them.
    files: VecDeque<(usize, AttachedFile)>,
    /// The number of files at the front of `files` that are flushed.
    files_ready: usize,
    message_count: usize,
    read_count: usize,
    closed: bool,
    input_shutdown: bool,
    size: usize,
    slowmode: bool,
    slowmode_changed: bool,
    deafened: bool,
}

impl Buffer {
    fn update(&mut self, threshold: usize, large_threshold: usize) {
        let slowmode = if self.slowmode {
            self.size >= threshold
        } else {
            self.size > large_threshold
        };
        self.slowmode_changed |= slowmode != self.slowmode;
        self.slowmode = slowmode;
    }

    pub fn write(
        &mut self,
        message: BytesMut,
        threshold: usize,
        large_threshold: usize,
    ) -> io::Result<()> {
        if self.closed {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.size += message.len();
        self.update(threshold, large_threshold);
        self.queued.push(message);
        self.message_count += 1;
        Ok(())
    }

    /// Queues the `file` after the messages that were written before it.
    pub fn write_file(
        &mut self,
        file: FileUpload,
        threshold: usize,
        large_threshold: usize,
    ) -> io::Result<()> {
        if self.closed {
            return Err(io::ErrorKind::NotConnected.into());
        }
        let file = file.into_data();
        let attachment = AttachedFile {
            length: file.metadata()?.len(),
            file,
            position: 0,
        };
        self.size = self.size.saturating_add(attachment.size());
        self.update(threshold, large_threshold);
        self.files.push_back((self.message_count, attachment));
        Ok(())
    }

    pub fn skip(&mut self, size: usize, threshold: usize, large_threshold: usize) {
        self.size -= size;
        self.update(threshold, large_threshold);
    }

    pub fn emit(&mut self) {
        if self.ready.is_empty() {
            mem::swap(&mut self.ready, &mut self.queued);
        } else {
            self.ready.append(&mut self.queued);
        }
        self.files_ready = self.files.len();
    }

    /// Takes at most `limit` flushed messages, up to the next file.
    pub fn read(&mut self, limit: usize) -> Vec<BytesMut> {
        let limit = match self.files.front() {
            Some((message_count, _)) => limit.min(message_count - self.read_count),
            None => limit,
        };
        let messages = if limit == 0 {
            Vec::new()
        } else if self.ready.len() <= limit {
            mem::take(&mut self.ready)
        } else {
            let rest = self.ready.split_off(limit);
            mem::replace(&mut self.ready, rest)
        };
        self.read_count += messages.len();
        messages
    }

    /// Takes the next file, if it is flushed and all the messages before it have been taken.
    pub(crate) fn take_file(&mut self) -> Option<AttachedFile> {
        match self.files.front() {
            Some((message_count, _))
                if self.files_ready > 0 && *message_count == self.read_count =>
            {
                self.files_ready -= 1;
                self.files.pop_front().map(|(_, attachment)| attachment)
            }
            _ => None,
        }
    }

    pub fn reuse(&mut self, mut packet: Vec<BytesMut>) {
        if self.queued.capacity() == 0 {
            packet.clear();
            self.queued = packet;
        }
    }

    pub fn take_slowmode_change(&mut self) -> bool {
        mem::take(&mut self.slowmode_changed)
    }

    pub fn is_slowmode(&self) -> bool {
        self.slowmode
    }

    pub fn bytes_queued(&self) -> usize {
        self.size
    }

    pub fn close(&mut self) {
        self.closed = true;
    }

    pub fn is_open(&self) -> bool {
        !self.closed
    }

    pub fn shutdown_input(&mut self) {
        self.input_shutdown = true;
    }

    pub fn is_input_shutdown(&self) -> bool {
        self.input_shutdown
    }

    pub fn set_deafened(&mut self, deafened: bool) {
        self.deafened = deafened;
    }

    pub fn is_deafened(&self) -> bool {
        self.deafened
    }
}

#[cfg(unix)]
pub(crate) fn advance(buffers: &mut Vec<BytesMut>, mut length: usize) {
    let count = buffers
        .iter()
        .take_while(|buffer| {
            let is_written = buffer.len() <= length;
            if is_written {
                length -= buffer.len();
            }
            is_written
        })
        .count();
    buffers.drain(..count);
    if let Some(buffer) = buffers.first_mut() {
        buffer.advance(length);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn advance() {
        let mut buffers = vec![BytesMut::from(&b"pi"[..]), BytesMut::from(&b"ng"[..])];
        super::advance(&mut buffers, 3);
        assert_eq!(buffers, [BytesMut::from(&b"g"[..])]);
        super::advance(&mut buffers, 1);
        assert!(buffers.is_empty());
    }

    #[test]
    fn write_file() {
        let path = std::env::temp_dir().join(format!("libev-buffer-{}.bin", std::process::id()));
        std::fs::write(&path, b"file").unwrap();
        let file = || FileUpload::from_data(File::open(&path).unwrap());
        let mut buffer = Buffer::default();
        buffer.write(BytesMut::from(&b"head"[..]), 64, 128).unwrap();
        buffer.write_file(file(), 64, 128).unwrap();
        buffer.write(BytesMut::from(&b"tail"[..]), 64, 128).unwrap();
        assert_eq!(buffer.bytes_queued(), 12);
        assert!(buffer.read(16).is_empty());
        assert!(buffer.take_file().is_none());

        buffer.emit();
        assert!(buffer.take_file().is_none());
        assert_eq!(buffer.read(16), [BytesMut::from(&b"head"[..])]);
        assert!(buffer.read(16).is_empty());
        let attachment = buffer.take_file().unwrap();
        assert_eq!((attachment.position, attachment.length), (0, 4));
        assert_eq!(buffer.read(16), [BytesMut::from(&b"tail"[..])]);

        buffer.write_file(file(), 64, 128).unwrap();
        assert!(buffer.take_file().is_none());
        buffer.emit();
        assert!(buffer.take_file().is_some());
        buffer.close();
        assert!(buffer.write_file(file(), 64, 128).is_err());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn slowmode() {
        let mut buffer = Buffer::default();
        buffer
            .write(BytesMut::zeroed(40 * 1024), 32 * 1024, 64 * 1024)
            .unwrap();
        assert!(!buffer.is_slowmode());
        buffer
            .write(BytesMut::zeroed(40 * 1024), 32 * 1024, 64 * 1024)
            .unwrap();
        assert!(buffer.is_slowmode());
        assert!(buffer.take_slowmode_change());
        assert_eq!(buffer.bytes_queued(), 80 * 1024);

        buffer.skip(40 * 1024, 32 * 1024, 64 * 1024);
        assert_eq!(buffer.bytes_queued(), 40 * 1024);
        assert!(buffer.is_slowmode());
        assert!(!buffer.take_slowmode_change());

        buffer.skip(10 * 1024, 32 * 1024, 64 * 1024);
        assert!(!buffer.is_slowmode());
        assert!(buffer.take_slowmode_change());
    }
}
