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
use bytes::BytesMut;
use futures_sink::Sink;
use libev::entities::Snowflake;
use libev::entities::channel::concrete::ThreadChannel;
use libev::entities::channel::middleman::BufferedChannel;
use libev::events::GenericEvent;
use libev::hooks::{EventListener, ListenerAdapter};
use libev::requests::sockactions::SocketAction;
use libev::utils::FileUpload;
use libev::utils::concurrent::{self, CompletableFuture, ScheduledThreadPoolExecutor};
use libev::unix::DefaultDirectManagerBuilder;
use libev::{DefaultSocketManagerBuilder, ManagerBase, ManagerType, SocketManager};
use socket2::{Domain, Socket, Type};
use std::io::{self, Read, Write};
use std::mem;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Barrier};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};
use typedmap::TypedMapKey;

#[derive(Clone)]
struct BufferForwardHandler;

impl EventListener<BytesMut, BytesMut> for BufferForwardHandler {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferForwardHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.send_message(message).await
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct TestHandler {
    callback: Sender<Vec<u8>>,
}

impl EventListener<BytesMut, BytesMut> for TestHandler {}

impl ListenerAdapter<BytesMut, BytesMut> for TestHandler {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.send_message(BytesMut::from(&b"ping"[..])).await
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        self.callback.send(message.to_vec()).ok();
        channel.close();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct SessionInvalidateAdapter;

impl EventListener<BytesMut, BytesMut> for SessionInvalidateAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for SessionInvalidateAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct ShardManagerAdapter {
    callback: Sender<usize>,
}

impl EventListener<BytesMut, BytesMut> for ShardManagerAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ShardManagerAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(channel.manager().worker_pool().shard_count()).ok();
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ChannelDisconnectAdapter {
    callback: Sender<bool>,
}

impl EventListener<BytesMut, BytesMut> for ChannelDisconnectAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ChannelDisconnectAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(true).ok();
        channel.on_ready();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn on_channel_disconnect(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(false).ok();
        channel.on_channel_disconnect();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ChannelUpdateSlowmodeAdapter {
    callback: Sender<bool>,
}

impl EventListener<BytesMut, BytesMut> for ChannelUpdateSlowmodeAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ChannelUpdateSlowmodeAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.send_message(BytesMut::zeroed(1024 * 1024)).await
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn on_channel_update_slowmode(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(channel.is_locked()).ok();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct MessageReceivedAdapter;

impl EventListener<BytesMut, BytesMut> for MessageReceivedAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for MessageReceivedAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.send_message(message).await?;
        channel.close();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ThreadListSyncHandler {
    sent: usize,
    callback: Sender<bool>,
}

impl ThreadListSyncHandler {
    async fn chunk(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        while !channel.is_locked() && self.sent < 16 * 1024 * 1024 {
            let chunk: BytesMut = (self.sent..self.sent + 64 * 1024)
                .map(|index| (index % 251) as u8)
                .collect();
            self.sent += chunk.len();
            channel.send_message(chunk).await?;
        }
        if self.sent >= 16 * 1024 * 1024 {
            channel.close();
        }
        Ok(())
    }
}

impl EventListener<BytesMut, BytesMut> for ThreadListSyncHandler {}

impl ListenerAdapter<BytesMut, BytesMut> for ThreadListSyncHandler {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.chunk(channel).await?;
        channel.on_ready();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn on_channel_update_slowmode(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(channel.is_locked()).ok();
        if !channel.is_locked() {
            self.chunk(channel).await?;
        }
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct SelfDeafenAdapter {
    undeafen: bool,
    callback: Sender<Vec<u8>>,
}

impl EventListener<BytesMut, BytesMut> for SelfDeafenAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for SelfDeafenAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.set_self_deafened(true);
        if self.undeafen {
            channel.send_message(BytesMut::zeroed(16)).await?;
        }
        Ok(())
    }

    async fn on_message_received(&mut self, _channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        self.callback.send(message.to_vec()).ok();
        Ok(())
    }

    async fn on_channel_update_slowmode(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        if !channel.is_locked() {
            channel.set_self_deafened(false);
        }
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ChannelTimeoutAdapter {
    callback: Sender<()>,
}

impl EventListener<BytesMut, BytesMut> for ChannelTimeoutAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ChannelTimeoutAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn on_channel_timeout(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(()).ok();
        channel.close();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct StringHandler;

impl EventListener<BytesMut, String, dyn GenericEvent, String, BytesMut> for StringHandler {}

impl ListenerAdapter<BytesMut, String, dyn GenericEvent, String, BytesMut> for StringHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: BytesMut) -> io::Result<()> {
        let text = String::from_utf8(message.to_vec()).map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
        channel.on_message_received(text);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: String) -> io::Result<()> {
        channel.write(BytesMut::from(message.as_bytes()))
    }
}

#[derive(Clone)]
struct TextHandler;

impl EventListener<String, String> for TextHandler {}

impl ListenerAdapter<String, String> for TextHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.send_message(message.to_uppercase()).await
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct BufferUpdateHandler;

impl EventListener<BytesMut, BytesMut> for BufferUpdateHandler {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferUpdateHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        let delay = channel.manager().worker_pool().provide().delay(Duration::from_millis(50))?;
        delay.await;
        channel.send_message(message).await
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct SessionDisconnectAdapter {
    delay: Duration,
    callback: Sender<&'static str>,
}

impl EventListener<BytesMut, BytesMut> for SessionDisconnectAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for SessionDisconnectAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, _message: BytesMut) -> io::Result<()> {
        self.callback.send("received").ok();
        channel.manager().worker_pool().provide().delay(self.delay)?.await;
        let closed = channel.send_message(BytesMut::from(&b"late"[..])).await.is_err();
        self.callback.send(if closed { "closed" } else { "open" }).ok();
        Ok(())
    }

    async fn on_channel_disconnect(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send("disconnect").ok();
        channel.on_channel_disconnect();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ErrorResponseAdapter {
    panic: bool,
}

impl EventListener<BytesMut, BytesMut> for ErrorResponseAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ErrorResponseAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, _message: BytesMut) -> io::Result<()> {
        channel.manager().worker_pool().provide().delay(Duration::from_millis(50))?.await;
        if self.panic {
            panic!();
        }
        Err(io::ErrorKind::InvalidData.into())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct MessageCreateHandler;

impl EventListener<BytesMut, BytesMut> for MessageCreateHandler {}

impl ListenerAdapter<BytesMut, BytesMut> for MessageCreateHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.manager().worker_pool().provide().delay(Duration::from_millis(50))?.await;
        channel.write(message)
    }
}

#[derive(Clone)]
struct CallbackContext {
    close: bool,
    callback: Sender<bool>,
}

impl EventListener<BytesMut, BytesMut> for CallbackContext {}

impl ListenerAdapter<BytesMut, BytesMut> for CallbackContext {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        if self.close {
            channel.close();
        }
        let success = self.callback.clone();
        let failure = self.callback.clone();
        channel.send_message(message).queue(
            move |_| {
                success.send(true).ok();
            },
            move |_| {
                failure.send(false).ok();
            },
        )
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct BufferBulkAdapter;

impl EventListener<BytesMut, BytesMut> for BufferBulkAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferBulkAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.send_message(message.clone()).queue(|_| (), |_| ())?;
        channel.send_message(message).queue(|_| (), |_| ())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct BufferHistoryAdapter {
    payload: Arc<Vec<u8>>,
    received: Vec<u8>,
    callback: Sender<Vec<u8>>,
}

impl EventListener<BytesMut, BytesMut> for BufferHistoryAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferHistoryAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        for chunk in chunks(&self.payload, 64 * 1024) {
            channel.send_message(chunk).queue(|_| (), |_| ())?;
        }
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        self.received.extend_from_slice(&message);
        if self.received.len() >= self.payload.len() {
            self.callback.send(mem::take(&mut self.received)).ok();
            channel.close();
        }
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct BufferForwardSlowmodeAdapter;

impl EventListener<BytesMut, BytesMut> for BufferForwardSlowmodeAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferForwardSlowmodeAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.send_message(message).queue(|_| (), |_| ())
    }

    async fn on_channel_update_slowmode(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.set_self_deafened(channel.is_locked());
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct SelfDeafenUpdateAdapter;

impl EventListener<BytesMut, BytesMut> for SelfDeafenUpdateAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for SelfDeafenUpdateAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.set_self_deafened(true);
        channel.send_message(message).await?;
        channel.manager().worker_pool().provide().delay(Duration::from_millis(50))?.await;
        channel.set_self_deafened(false);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ChannelDeleteAdapter {
    length: usize,
}

impl EventListener<BytesMut, BytesMut> for ChannelDeleteAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ChannelDeleteAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.send_message(BytesMut::from(&payload(self.length, 0)[..])).queue(|_| (), |_| ())?;
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct BufferReceiveAdapter {
    received: Vec<u8>,
    callback: Sender<Vec<u8>>,
}

impl EventListener<BytesMut, BytesMut> for BufferReceiveAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferReceiveAdapter {
    async fn on_message_received(&mut self, _channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        self.received.extend_from_slice(&message);
        Ok(())
    }

    async fn on_channel_disconnect(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(mem::take(&mut self.received)).ok();
        channel.on_channel_disconnect();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct SessionResumeAdapter {
    received: Vec<u8>,
    paused: bool,
    callback: Sender<Vec<u8>>,
}

impl EventListener<BytesMut, BytesMut> for SessionResumeAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for SessionResumeAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        self.received.extend_from_slice(&message);
        if !self.paused && self.received.len() >= 128 * 1024 {
            self.paused = true;
            channel.set_self_deafened(true);
            channel.manager().worker_pool().provide().delay(Duration::from_millis(750))?.await;
            channel.set_self_deafened(false);
        }
        Ok(())
    }

    async fn on_channel_disconnect(&mut self, _channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(mem::take(&mut self.received)).ok();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ChannelCloseAdapter;

impl EventListener<BytesMut, BytesMut> for ChannelCloseAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ChannelCloseAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.close();
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct BufferBulkSendAdapter;

impl EventListener<BytesMut, BytesMut> for BufferBulkSendAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferBulkSendAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.send_message(BytesMut::zeroed(4 * 1024 * 1024)).queue(|_| (), |_| ())?;
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct BufferBulkWriteAdapter {
    payload: Vec<u8>,
}

impl EventListener<BytesMut, BytesMut> for BufferBulkWriteAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferBulkWriteAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        for chunk in chunks(&self.payload, 8 * 1024) {
            channel.write(chunk)?;
        }
        channel.flush();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct FileHandler {
    path: std::path::PathBuf,
    callback: Sender<bool>,
}

impl EventListener<BytesMut, BytesMut> for FileHandler {}

impl ListenerAdapter<BytesMut, BytesMut> for FileHandler {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        let callback = self.callback.clone();
        channel
            .send_message(BytesMut::from(&b"head"[..]))
            .add_files([FileUpload::from_data(std::fs::File::open(&self.path)?)])
            .queue(
                move |()| {
                    callback.send(true).ok();
                },
                |_| (),
            )?;
        channel.send_files([FileUpload::from_data(std::fs::File::open(&self.path)?)]).await?;
        channel.send_message(BytesMut::from(&b"tail"[..])).await?;
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, _channel: &mut BufferedChannel<BytesMut, BytesMut>, _message: BytesMut) -> io::Result<()> {
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

struct BufferPayloadAdapter {
    received: Vec<u8>,
    callback: Sender<Vec<u8>>,
}

impl EventListener<BytesMut, BytesMut> for BufferPayloadAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for BufferPayloadAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        channel.send_message(BytesMut::from(&b"payload"[..])).queue(|_| (), |_| ())?;
        channel.on_ready();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        self.received.extend_from_slice(&message);
        if self.received.len() >= b"payload".len() {
            self.callback.send(mem::take(&mut self.received)).ok();
            channel.close();
        }
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[cfg(unix)]
#[derive(Clone)]
struct GuildReadyAdapter {
    id: usize,
    callback: Sender<usize>,
}

#[cfg(unix)]
impl EventListener<BytesMut, BytesMut> for GuildReadyAdapter {}

#[cfg(unix)]
impl ListenerAdapter<BytesMut, BytesMut> for GuildReadyAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(self.id).ok();
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ThreadChannelAdapter {
    callback: Sender<ThreadChannel<BytesMut, BytesMut>>,
}

impl EventListener<BytesMut, BytesMut> for ThreadChannelAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ThreadChannelAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(channel.thread_channel().clone()).ok();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct ThreadTextAdapter {
    callback: Sender<ThreadChannel<String, String>>,
}

impl EventListener<String, String> for ThreadTextAdapter {}

impl ListenerAdapter<String, String> for ThreadTextAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<String, String>) -> io::Result<()> {
        self.callback.send(channel.thread_channel().clone()).ok();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct QueueAdapter {
    callback: Sender<io::Result<()>>,
}

impl EventListener<BytesMut, BytesMut> for QueueAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for QueueAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        let (success, failure) = (self.callback.clone(), self.callback.clone());
        channel.thread_channel().send_message(BytesMut::from(&b"ping"[..])).queue(
            move |_| {
                success.send(Ok(())).ok();
            },
            move |error| {
                failure.send(Err(error)).ok();
            },
        );
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct DeadLockAdapter {
    callback: Sender<io::Result<()>>,
}

impl EventListener<BytesMut, BytesMut> for DeadLockAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for DeadLockAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        let data = channel.thread_channel().send_message(BytesMut::from(&b"ping"[..])).complete();
        self.callback.send(data).ok();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct EnqueueAdapter {
    callback: Sender<bool>,
}

impl EventListener<BytesMut, BytesMut> for EnqueueAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for EnqueueAdapter {
    async fn on_ready(&mut self, _channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        let callback = self.callback.clone();
        let future = CompletableFuture::new();
        let thread = thread::current().id();
        concurrent::enqueue({
            let future = future.clone();
            async move {
                future.await.ok();
                callback.send(thread::current().id() == thread).ok();
            }
        })?;
        thread::spawn(move || future.complete(()));
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[derive(Clone)]
struct HalfCloseAdapter;

impl EventListener<BytesMut, BytesMut> for HalfCloseAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for HalfCloseAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        let future = CompletableFuture::new();
        thread::spawn({
            let future = future.clone();
            move || {
                thread::sleep(Duration::from_millis(50));
                future.complete(())
            }
        });
        future.await?;
        channel.send_message(message).queue(|_| (), |_| ())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

fn shard_manager(shard_count: usize) -> ScheduledThreadPoolExecutor {
    ScheduledThreadPoolExecutor::new(shard_count, 64).unwrap()
}

fn payload(length: usize, seed: usize) -> Vec<u8> {
    (0..length).map(|index| ((index * 31 + seed) % 251) as u8).collect()
}

fn chunks(payload: &[u8], limit: usize) -> Vec<BytesMut> {
    let mut chunks = Vec::new();
    let mut offset = 0;
    while offset < payload.len() {
        let length = (1 + (chunks.len() * 7919) % limit).min(payload.len() - offset);
        chunks.push(BytesMut::from(&payload[offset..offset + length]));
        offset += length;
    }
    chunks
}

fn gathering(length: usize, connections: usize) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let seed = AtomicUsize::new(0);
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener_provider(move || BufferBulkWriteAdapter {
            payload: payload(length, seed.fetch_add(1, Ordering::Relaxed)),
        })
        .build()
        .unwrap();
    for _ in 0..connections {
        manager.connect(address).unwrap();
    }

    let mut seeds = Vec::new();
    for _ in 0..connections {
        let (mut server, _) = listener.accept().unwrap();
        server.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let mut received = vec![0; length];
        server.read_exact(&mut received).unwrap();
        let seed = received[0] as usize;
        assert_eq!(received, payload(length, seed));
        seeds.push(seed);
    }
    seeds.sort();
    assert_eq!(seeds, (0..connections).collect::<Vec<_>>());
}

#[test]
fn echo() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || TestHandler {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    for _ in 0..3 {
        manager.connect(address).unwrap();
    }

    for _ in 0..3 {
        assert_eq!(
            receiver.recv_timeout(Duration::from_secs(5)).unwrap(),
            b"ping"
        );
    }
}

#[test]
fn connect_completes() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || TestHandler {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    manager.connect(address).unwrap().get().unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), b"ping");
}

fn unix_path(name: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("libev-{name}-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn unix() {
    let path = unix_path("unix");
    let server = DefaultDirectManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_close_timeout(Duration::from_secs(5))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    server.bind(&path).unwrap();
    assert_eq!(server.manager_type(), ManagerType::Unix);

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultDirectManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || TestHandler {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    for _ in 0..3 {
        manager.connect(&path).unwrap().get().unwrap();
    }

    for _ in 0..3 {
        assert_eq!(
            receiver.recv_timeout(Duration::from_secs(5)).unwrap(),
            b"ping"
        );
    }
    assert!(server.bind(&path).is_err());
    server.shutdown();
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn unix_connect_fails_when_refused() {
    let path = unix_path("refused");
    let manager = DefaultDirectManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let error = match manager.connect(&path) {
        Ok(connection) => connection.get().unwrap_err(),
        Err(error) => error,
    };
    assert!(
        matches!(
            error.kind(),
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
        ),
        "{error:?}"
    );
}

#[test]
fn connect_fails_when_refused() {
    // Nothing listens on the address, as the listener is gone
    let address = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || TestHandler {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let connection = manager.connect(address).unwrap();
    assert_eq!(connection.get().unwrap_err().kind(), io::ErrorKind::ConnectionRefused);
    // The channel never became ready, so the listener has not heard of it
    assert!(receiver.recv_timeout(Duration::from_millis(200)).is_err());
    assert!(manager.channels::<BytesMut, BytesMut>().is_empty());
}

#[test]
fn connect_tries_every_address() {
    let refused = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || TestHandler {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let connection = manager.connect(&[refused, address][..]).unwrap();
    connection.get().unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), b"ping");
}

#[test]
fn connect_reports_to_callbacks() {
    let address = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let (sender, receiver) = mpsc::channel();
    manager.connect(address).unwrap().on_error(move |error| {
        sender.send(error.kind()).ok();
    });
    assert_eq!(receiver.recv_timeout(Duration::from_secs(10)).unwrap(), io::ErrorKind::ConnectionRefused);
}

#[test]
fn flush() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    client.write_all(&vec![7; 16 * 1024 * 1024]).unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert_eq!(received.len(), 16 * 1024 * 1024);
}

#[test]
fn socket_manager() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(3))
        .add_event_listener_provider(move || ShardManagerAdapter {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    manager.connect(address).unwrap();

    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), 3);
}

#[test]
fn shutdown_now() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    let mut received = [0; 4];
    client.write_all(b"ping").unwrap();
    client.read_exact(&mut received).unwrap();
    server.shutdown_now().unwrap();

    assert_eq!(client.read(&mut received).unwrap_or(0), 0);
}

#[test]
fn disconnect() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(ChannelDisconnectAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let event = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();

    drop(TcpStream::connect(address).unwrap());
    assert!(event());
    assert!(!event());

    let _client = TcpStream::connect(address).unwrap();
    assert!(event());
    server.shutdown_now().unwrap();
    assert!(!event());
    assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
}

#[test]
fn is_locked() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(ChannelUpdateSlowmodeAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    let event = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(event());
    client.read_exact(&mut vec![0; 1024 * 1024]).unwrap();
    assert!(!event());
}

#[test]
fn thread_channel() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ThreadChannelAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let channel = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    thread::spawn(move || {
        channel.write(BytesMut::from(&b"pi"[..])).unwrap();
        channel.flush().unwrap();
        let sent = channel.send_message(BytesMut::from(&b"ng"[..])).map(|_| "sent").complete();
        assert_eq!(sent.unwrap(), "sent");
        channel.set_self_deafened(true).unwrap();
        channel.close().unwrap();
        assert_eq!(channel.write(BytesMut::from(&b"pong"[..])).unwrap_err().kind(), io::ErrorKind::NotConnected);
    })
    .join()
    .unwrap();

    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert_eq!(received, b"ping");
}

#[test]
fn thread_is_locked() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_threshold(1)
        .set_large_threshold(2)
        .add_event_listener(ThreadChannelAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let channel = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    thread::spawn(move || {
        assert!(!channel.is_locked().unwrap());
        channel.write(BytesMut::from(&b"ping"[..])).unwrap();
        assert!(channel.is_locked().unwrap());
        channel.flush().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while channel.is_locked().unwrap() {
            assert!(Instant::now() < deadline);
            thread::yield_now();
        }
    })
    .join()
    .unwrap();

    client.read_exact(&mut [0; 4]).unwrap();
}

#[test]
fn bind_deadlock() {
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();

    let pool = manager.socket_pool().provide();
    pool.execute({
        let manager = manager.clone();
        move || {
            sender.send(manager.bind("127.0.0.1:0")).ok();
        }
    })
    .unwrap();
    let data = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(data.unwrap_err().kind(), io::ErrorKind::Deadlock);
}

#[test]
fn deadlock() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(DeadLockAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let _client = TcpStream::connect(address).unwrap();
    let data = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(data.unwrap_err().kind(), io::ErrorKind::Deadlock);
}

#[test]
fn connect_deadlock() {
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_worker_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let destination = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = destination.local_addr().unwrap();

    let pool = manager.worker_pool().provide();
    pool.execute({
        let manager = manager.clone();
        move || {
            sender.send(manager.connect(address)).ok();
        }
    })
    .unwrap();
    let connection = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    connection.unwrap().get().unwrap();
}

#[test]
fn thread_queue() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ThreadChannelAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let channel = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    let (callback, results) = mpsc::channel();
    let (success, failure) = (callback.clone(), callback);
    let caller = thread::current().id();
    channel.send_message(BytesMut::from(&b"ping"[..])).queue(
        move |_| {
            success.send((Ok(()), thread::current().id())).ok();
        },
        move |error| {
            failure.send((Err(error), thread::current().id())).ok();
        },
    );
    let (data, executor) = results.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(data.is_ok());
    assert_ne!(executor, caller);

    channel.close().unwrap();
    client.read_to_end(&mut Vec::new()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !server.channel_cache().is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    let (callback, results) = mpsc::channel();
    let (success, failure) = (callback.clone(), callback);
    channel.send_message(BytesMut::from(&b"pong"[..])).queue(
        move |_| {
            success.send((Ok(()), thread::current().id())).ok();
        },
        move |error| {
            failure.send((Err(error), thread::current().id())).ok();
        },
    );
    let (data, _) = results.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(data.unwrap_err().kind(), io::ErrorKind::NotConnected);
}

#[test]
fn enqueue() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .add_event_listener(EnqueueAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let _client = TcpStream::connect(address).unwrap();
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
}

#[test]
fn half_close() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(HalfCloseAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    client.write_all(b"ping").unwrap();
    client.shutdown(Shutdown::Write).unwrap();

    let mut data = Vec::new();
    client.read_to_end(&mut data).unwrap();
    assert_eq!(data, b"ping");
}

#[test]
fn thread_queue_own() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(QueueAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap().is_ok());
    let mut received = [0; 4];
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"ping");
}

#[test]
fn thread_pipeline() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(StringHandler)
        .add_event_listener(ThreadTextAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let channel = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(server.channel_by_id::<String, String>(channel.id()).is_some());
    thread::spawn(move || {
        channel.send_message(String::from("ping")).complete().unwrap();
        channel.close().unwrap();
    })
    .join()
    .unwrap();

    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert_eq!(received, b"ping");
}

#[test]
fn channel_cache() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ThreadChannelAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    assert!(server.channel_cache().is_empty());

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let channel = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(server.channel_cache().len(), 1);
    assert_eq!(server.channels::<BytesMut, BytesMut>().len(), 1);
    assert!(server.channel_by_id::<BytesMut, BytesMut>(channel.id()).is_some());
    assert!(server.channel_by_id::<String, String>(channel.id()).is_none());

    channel.close().unwrap();
    client.read_to_end(&mut Vec::new()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !server.channel_cache().is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(1));
    }
    assert!(server.channel_by_id::<BytesMut, BytesMut>(channel.id()).is_none());
}

#[test]
fn await_shutdown() {
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(MessageReceivedAdapter)
        .build()
        .unwrap();
    manager.shutdown();
    assert!(manager.await_shutdown(Duration::MAX));
}

#[test]
fn shutdown() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(ChannelUpdateSlowmodeAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
    assert!(!server.await_shutdown(Duration::ZERO));
    server.shutdown();

    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert_eq!(received.len(), 1024 * 1024);
    assert!(server.await_shutdown(Duration::from_secs(5)));
    assert!(TcpListener::bind(address).is_ok());
}

#[test]
fn close() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(SessionInvalidateAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
}

#[test]
fn close_sending() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(MessageReceivedAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    client.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    client.write_all(&payload(16 * 1024 * 1024, 0)).unwrap();
    let mut response = Vec::new();
    client.read_to_end(&mut response).unwrap();
    assert!(!response.is_empty());
}

#[test]
fn close_timeout() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .set_shutdown_timeout(Duration::from_secs(1))
        .add_event_listener(SessionInvalidateAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
    let start = Instant::now();
    while client.write_all(b"ping").is_ok() {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::sleep(Duration::from_millis(50));
    }
    assert!(start.elapsed() >= Duration::from_millis(500));
}

#[test]
fn concurrent() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(MessageReceivedAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let barrier = Arc::new(Barrier::new(1000));

    let handles: Vec<_> = (0..1000)
        .map(|_| {
            let barrier = Arc::clone(&barrier);
            let client = TcpStream::connect(address);
            thread::Builder::new()
                .stack_size(64 * 1024)
                .spawn(move || {
                    barrier.wait();
                    let mut client = client?;
                    client.set_read_timeout(Some(Duration::from_secs(10)))?;
                    client.write_all(b"ping")?;
                    let mut received = Vec::new();
                    client.read_to_end(&mut received)?;
                    Ok::<_, io::Error>(received)
                })
                .unwrap()
        })
        .collect();
    for handle in handles {
        assert_eq!(handle.join().unwrap().unwrap(), b"ping");
    }
}

#[test]
fn chunking() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(ThreadListSyncHandler { sent: 0, callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    let mut buffer = vec![0; 64 * 1024];
    let mut total = 0;
    loop {
        let length = client.read(&mut buffer).unwrap();
        if length == 0 {
            break;
        }
        for (offset, byte) in buffer[..length].iter().enumerate() {
            assert_eq!(*byte, ((total + offset) % 251) as u8);
        }
        total += length;
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(total, 16 * 1024 * 1024);
    assert!(receiver.try_iter().any(|locked| locked));
}

#[test]
fn reset() {
    let (sender, receiver) = mpsc::channel();
    let (callback, _events) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(ThreadListSyncHandler { sent: 0, callback })
        .add_event_listener(ChannelDisconnectAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.read_exact(&mut [0; 1024]).unwrap();
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
    drop(client);

    assert!(!receiver.recv_timeout(Duration::from_secs(5)).unwrap());
    assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
    server.shutdown();
    assert!(server.await_shutdown(Duration::from_secs(5)));
}

#[test]
fn deafen() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .add_event_listener(SelfDeafenAdapter { undeafen: false, callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.write_all(b"ping").unwrap();
    assert!(receiver.recv_timeout(Duration::from_millis(200)).is_err());
}

#[test]
fn undeafen() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .set_threshold(1)
        .set_large_threshold(1)
        .add_event_listener(SelfDeafenAdapter { undeafen: true, callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.write_all(b"ping").unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), b"ping");
}

#[test]
fn idle() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(1))
        .set_afk_timeout(Duration::from_secs(1))
        .add_event_listener(ChannelTimeoutAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    for _ in 0..5 {
        client.write_all(b"ping").unwrap();
        thread::sleep(Duration::from_millis(40));
    }
    assert!(receiver.try_recv().is_err());
    assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
    assert!(receiver.try_recv().is_ok());
}

#[test]
fn fallback() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("[::]:0").unwrap();

    let mut client = TcpStream::connect(("127.0.0.1", address.port())).unwrap();
    let mut received = [0; 4];
    client.write_all(b"ping").unwrap();
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"ping");
}

#[test]
fn pipeline() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(StringHandler)
        .add_event_listener(TextHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    let mut received = [0; 4];
    client.write_all(b"ping").unwrap();
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"PING");
}

struct Uppercase;

impl GenericEvent for Uppercase {}

struct Lowercase;

impl GenericEvent for Lowercase {}

/// Echoes the messages, in uppercase once the next listener asked for it with an event.
#[derive(Clone, Default)]
struct SwitchableHandler {
    uppercase: bool,
}

impl EventListener<BytesMut, String, Uppercase, String, BytesMut> for SwitchableHandler {
    async fn handle_event(&mut self, _channel: &mut BufferedChannel<String, BytesMut>, _event: Box<Uppercase>) -> io::Result<()> {
        self.uppercase = true;
        Ok(())
    }
}

impl ListenerAdapter<BytesMut, String, Uppercase, String, BytesMut> for SwitchableHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: BytesMut) -> io::Result<()> {
        let text = String::from_utf8_lossy(&message).into_owned();
        channel.on_message_received(text);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: String) -> io::Result<()> {
        let message = if self.uppercase { message.to_uppercase() } else { message };
        channel.write(BytesMut::from(message.as_bytes()))
    }
}

#[derive(Clone)]
struct SwitchingHandler;

impl EventListener<String, String> for SwitchingHandler {}

impl ListenerAdapter<String, String> for SwitchingHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.send_message(message.clone()).await?;
        channel.send_event(Box::new(Uppercase))?;
        channel.send_event(Box::new(Lowercase))?;
        channel.send_message(message).await
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn send_event() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(SwitchableHandler::default)
        .add_event_listener(SwitchingHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    let mut received = [0; 8];
    client.write_all(b"ping").unwrap();
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"pingPING");
}

/// Fires a [`Lowercase`] and an [`Uppercase`] event before every message.
#[derive(Clone)]
struct EventFiringHandler;

impl EventListener<BytesMut, String, dyn GenericEvent, String, BytesMut> for EventFiringHandler {}

impl ListenerAdapter<BytesMut, String, dyn GenericEvent, String, BytesMut> for EventFiringHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_generic_event(Box::new(Lowercase));
        channel.on_generic_event(Box::new(Uppercase));
        channel.on_message_received(String::from_utf8_lossy(&message).into_owned());
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: String) -> io::Result<()> {
        channel.write(BytesMut::from(message.as_bytes()))
    }
}

/// Passes the messages on in uppercase once it received an [`Uppercase`] event, which it does not pass on.
#[derive(Clone, Default)]
struct UppercaseHandler {
    uppercase: bool,
}

impl EventListener<String, String, Uppercase> for UppercaseHandler {
    async fn on_generic_event(&mut self, _channel: &mut BufferedChannel<String, String>, _event: Box<Uppercase>) -> io::Result<()> {
        self.uppercase = true;
        Ok(())
    }
}

impl ListenerAdapter<String, String, Uppercase> for UppercaseHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.on_message_received(if self.uppercase { message.to_uppercase() } else { message });
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.write(message)
    }
}

/// Echoes the messages, marked once it received a [`Lowercase`] event. Fails on any other event.
#[derive(Clone, Default)]
struct GenericEchoHandler {
    lowercase: bool,
}

impl EventListener<String, String> for GenericEchoHandler {
    async fn on_generic_event(&mut self, _channel: &mut BufferedChannel<String, String>, event: Box<dyn GenericEvent>) -> io::Result<()> {
        if !event.is::<Lowercase>() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.lowercase = true;
        Ok(())
    }
}

impl ListenerAdapter<String, String> for GenericEchoHandler {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        let marker = if self.lowercase { "!" } else { "?" };
        channel.send_message(message + marker).await
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn on_generic_event() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(EventFiringHandler)
        .add_event_listener_provider(UppercaseHandler::default)
        .add_event_listener_provider(GenericEchoHandler::default)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    let mut received = [0; 5];
    client.write_all(b"ping").unwrap();
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"PING!");
}

/// Echoes the message through the [`Sink`] of the channel and closes it, then reports whether it is still ready.
#[derive(Clone)]
struct SinkAdapter {
    callback: Sender<Option<io::ErrorKind>>,
}

impl EventListener<BytesMut, BytesMut> for SinkAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for SinkAdapter {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        let mut context = Context::from_waker(Waker::noop());
        let mut sink = Pin::new(channel);
        if let Poll::Ready(result) = sink.as_mut().poll_ready(&mut context) {
            result?;
        }
        sink.as_mut().start_send(message)?;
        let _ = sink.as_mut().poll_flush(&mut context);
        let _ = sink.as_mut().poll_close(&mut context);
        let closed = match sink.as_mut().poll_ready(&mut context) {
            Poll::Ready(Err(error)) => Some(error.kind()),
            _ => None,
        };
        self.callback.send(closed).ok();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn sink() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(SinkAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    client.write_all(b"ping").unwrap();
    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert_eq!(received, b"ping");
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), Some(io::ErrorKind::NotConnected));
}

/// Encodes the strings, except "bad" which it refuses to write.
#[derive(Clone)]
struct RejectingEncoder;

impl EventListener<BytesMut, String, dyn GenericEvent, String, BytesMut> for RejectingEncoder {}

impl ListenerAdapter<BytesMut, String, dyn GenericEvent, String, BytesMut> for RejectingEncoder {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(String::from_utf8_lossy(&message).into_owned());
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: String) -> io::Result<()> {
        if message == "bad" {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        channel.write(BytesMut::from(message.as_bytes()))
    }
}

fn report(callback: &Sender<Result<(), io::ErrorKind>>) -> (impl FnOnce(()) + 'static, impl FnOnce(io::Error) + 'static) {
    let (success, failure) = (callback.clone(), callback.clone());
    (
        move |_| {
            success.send(Ok(())).ok();
        },
        move |error: io::Error| {
            failure.send(Err(error.kind())).ok();
        },
    )
}

/// Writes "bad" and then "good", and reports what became of the writes it queued.
#[derive(Clone)]
struct WriteResultHandler {
    await_bad: bool,
    callback: Sender<Result<(), io::ErrorKind>>,
}

impl EventListener<String, String> for WriteResultHandler {}

impl ListenerAdapter<String, String> for WriteResultHandler {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<String, String>) -> io::Result<()> {
        if self.await_bad {
            channel.send_message(String::from("bad")).await?;
        } else {
            let (success, failure) = report(&self.callback);
            channel.send_message(String::from("bad")).queue(success, failure)?;
        }
        let (success, failure) = report(&self.callback);
        channel.send_message(String::from("good")).queue(success, failure)
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, String>, message: String) -> io::Result<()> {
        channel.write(message)
    }
}

fn write_results(await_bad: bool) -> (mpsc::Receiver<Result<(), io::ErrorKind>>, TcpStream, SocketManager) {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(RejectingEncoder)
        .add_event_listener(WriteResultHandler { await_bad, callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    (receiver, client, server)
}

#[test]
fn queue_reports_a_failed_write_and_keeps_the_channel() {
    let (receiver, mut client, server) = write_results(false);
    let result = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(result(), Err(io::ErrorKind::InvalidInput));
    assert_eq!(result(), Ok(()));
    let mut received = [0; 4];
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"good");
    server.shutdown();
}

#[test]
fn awaited_write_failure_closes_the_channel() {
    // Nobody is waiting for the result of the first write, so its failure closes the channel, and the write that is
    // still queued behind it is reported as not connected
    let (receiver, mut client, server) = write_results(true);
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), Err(io::ErrorKind::NotConnected));
    assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
    server.shutdown();
}

/// Tells the thread of the shard that runs the channel, and gives the channel away.
#[derive(Clone)]
struct ShardChannelAdapter {
    callback: Sender<(thread::ThreadId, ThreadChannel<BytesMut, BytesMut>)>,
}

impl EventListener<BytesMut, BytesMut> for ShardChannelAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ShardChannelAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send((thread::current().id(), channel.thread_channel().clone())).ok();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn shard_by_id() {
    let pool = shard_manager(4);
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(pool.clone())
        .add_event_listener_provider(move || ShardChannelAdapter { callback: sender.clone() })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    // The connections are spread over the shards, so there are channels on several threads
    let client = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    for _ in 0..8 {
        client.connect(address).unwrap().get().unwrap();
    }
    // Something to connect to, which does not have to answer
    let destination = TcpListener::bind("127.0.0.1:0").unwrap();

    let other = shard_manager(1);
    let mut threads = std::collections::HashSet::new();
    for _ in 0..8 {
        let (thread, channel) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
        threads.insert(thread);
        assert!(other.shard_id(&channel).is_none());
        let id = pool.shard_id(&channel).unwrap();
        let shard = pool.shard_by_id(id).unwrap();
        assert_eq!(shard.shard_count(), 1);
        assert!(std::ptr::eq(&pool.shards()[id], &shard.shards()[0]));

        let (sender, opened) = mpsc::channel();
        let manager = DefaultSocketManagerBuilder::new()
            .set_socket_pool(shard)
            .add_event_listener_provider(move || ShardChannelAdapter { callback: sender.clone() })
            .build()
            .unwrap();
        manager.connect(destination.local_addr().unwrap()).unwrap().get().unwrap();
        // The channel that was opened runs on the thread of the one that it was opened from, which is on the shard with the id
        assert_eq!(opened.recv_timeout(Duration::from_secs(5)).unwrap().0, thread);
    }
    assert!(threads.len() > 1, "the connections were not spread over the shards: {threads:?}");
}

#[test]
fn handler() {
    assert!(DefaultSocketManagerBuilder::new().build().is_err());
}

#[test]
fn builder() {
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .set_backlog(1)
        .set_concurrency(2)
        .set_buffer_size(3)
        .set_reconnect_delay(Duration::from_secs(4))
        .set_max_reconnect_delay(Duration::from_secs(5))
        .set_threshold(6)
        .set_large_threshold(7)
        .set_shutdown_timeout(Duration::from_secs(8))
        .set_chunk_limit(10)
        .set_packet_limit(13)
        .set_tcp_no_delay(false)
        .set_keep_alive_enabled(true)
        .set_keep_alive(Duration::from_secs(12))
        .set_close_timeout(Duration::from_secs(9))
        .set_connect_timeout(Duration::from_secs(14))
        .set_afk_timeout(Duration::from_secs(10))
        .set_address_shared(true)
        .set_fallback_enabled(false)
        .set_timeout(Duration::from_secs(11))
        .build()
        .unwrap();
    assert_eq!(manager.backlog(), 1);
    assert_eq!(manager.concurrency(), 2);
    assert_eq!(manager.buffer_size(), 3);
    assert_eq!(manager.reconnect_delay(), Duration::from_secs(4));
    assert_eq!(manager.max_reconnect_delay(), Duration::from_secs(5));
    assert_eq!(manager.threshold(), 6);
    assert_eq!(manager.large_threshold(), 7);
    assert_eq!(manager.shutdown_timeout(), Duration::from_secs(8));
    assert_eq!(manager.chunk_limit(), 10);
    assert_eq!(manager.packet_limit(), 13);
    assert!(!manager.tcp_no_delay());
    assert!(manager.is_keep_alive_enabled());
    assert_eq!(manager.keep_alive(), Some(Duration::from_secs(12)));
    assert_eq!(manager.close_timeout(), Some(Duration::from_secs(9)));
    assert_eq!(manager.connect_timeout(), Duration::from_secs(14));
    assert_eq!(manager.afk_timeout(), Some(Duration::from_secs(10)));
    assert!(manager.is_address_shared());
    assert!(!manager.is_fallback_enabled());
    assert_eq!(manager.timeout(), Duration::from_secs(11));
}

#[derive(Hash, PartialEq, Eq, Clone)]
struct TestId {
    key: String,
}

impl TestId {
    fn new(key: &str) -> Self {
        Self { key: key.to_string() }
    }
}

impl TypedMapKey for TestId {
    type Value = Arc<u32>;
}

#[test]
fn context_map() {
    let key = TestId::new("id");

    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    manager.context_map().insert(key.clone(), Arc::new(7u32));
    let value = manager.clone().context_map()
        .get(&key)
        .map(|value| Arc::clone(&*value))
        .unwrap();

    assert_eq!(*value, 7);
}

#[test]
fn context_map_supports_multiple_keys() {
    let first = TestId::new("user");
    let second = TestId::new("session");

    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    manager.context_map().insert(first.clone(), Arc::new(10u32));
    manager.context_map().insert(second.clone(), Arc::new(20u32));

    assert_eq!(context_value(&manager, &first), 10);
    assert_eq!(context_value(&manager, &second), 20);
}

fn context_value(socket_manager: &SocketManager, key: &TestId) -> u32 {
    let value = socket_manager
        .context_map()
        .get(key)
        .unwrap();

    *value.as_ref()
}

#[test]
fn delay() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferUpdateHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let start = Instant::now();
    client.write_all(b"ping").unwrap();
    let mut received = [0; 4];
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"ping");
    assert!(start.elapsed() >= Duration::from_millis(50));
}

#[test]
fn queued() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(SessionDisconnectAdapter { delay: Duration::from_millis(100), callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.write_all(b"ping").unwrap();
    let event = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(event(), "received");
    server.shutdown();
    assert_eq!(event(), "closed");
    assert_eq!(event(), "disconnect");
    assert!(server.await_shutdown(Duration::from_secs(5)));
}

#[test]
fn deadline() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(SessionDisconnectAdapter { delay: Duration::from_secs(10), callback: sender })
        .set_timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.write_all(b"ping").unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), "received");
    let start = Instant::now();
    server.shutdown();
    assert!(server.await_shutdown(Duration::from_secs(5)));
    assert!(start.elapsed() < Duration::from_secs(5));
    assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
}

#[test]
fn error() {
    for panic in [false, true] {
        let server = DefaultSocketManagerBuilder::new()
            .set_socket_pool(shard_manager(1))
            .add_event_listener(ErrorResponseAdapter { panic })
            .build()
            .unwrap();
        let address = server.bind("127.0.0.1:0").unwrap();

        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        client.write_all(b"ping").unwrap();
        let mut received = [0; 4];
        match client.read(&mut received) {
            Ok(length) => assert_eq!(length, 0),
            Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionReset),
        }
    }
}

#[test]
fn queue() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(MessageCreateHandler)
        .add_event_listener(CallbackContext { close: false, callback: sender.clone() })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    client.write_all(b"ping").unwrap();
    let mut received = [0; 4];
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"ping");
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());

    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(CallbackContext { close: true, callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(address).unwrap();
    client.write_all(b"ping").unwrap();
    assert!(!receiver.recv_timeout(Duration::from_secs(5)).unwrap());
}

#[test]
fn lock() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(MessageCreateHandler)
        .add_event_listener(BufferBulkAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    for _ in 0..2 {
        client.write_all(b"ping").unwrap();
        let mut received = [0; 8];
        client.read_exact(&mut received).unwrap();
        assert_eq!(&received, b"pingping");
    }
}

#[test]
fn bulk() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let data = Arc::new(payload(1024 * 1024, 0));
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider({
            let data = Arc::clone(&data);
            move || BufferHistoryAdapter {
                payload: Arc::clone(&data),
                received: Vec::new(),
                callback: sender.clone(),
            }
        })
        .build()
        .unwrap();
    manager.connect(address).unwrap();

    assert_eq!(receiver.recv_timeout(Duration::from_secs(10)).unwrap(), *data);
}

#[test]
fn backpressure() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_threshold(16 * 1024)
        .set_large_threshold(64 * 1024)
        .add_event_listener(BufferForwardSlowmodeAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let data = Arc::new(payload(1024 * 1024, 1));
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider({
            let data = Arc::clone(&data);
            move || BufferHistoryAdapter {
                payload: Arc::clone(&data),
                received: Vec::new(),
                callback: sender.clone(),
            }
        })
        .build()
        .unwrap();
    manager.connect(address).unwrap();

    assert_eq!(receiver.recv_timeout(Duration::from_secs(10)).unwrap(), *data);
}

#[test]
fn toggle() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(SelfDeafenUpdateAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    for message in [b"1", b"2"] {
        client.write_all(message).unwrap();
        let mut received = [0; 1];
        client.read_exact(&mut received).unwrap();
        assert_eq!(&received, message);
    }
}

#[test]
fn drain() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ChannelDeleteAdapter { length: 16 * 1024 })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_buffer_size(10)
        .set_chunk_limit(1)
        .add_event_listener(BufferReceiveAdapter { received: Vec::new(), callback: sender })
        .build()
        .unwrap();
    manager.connect(address).unwrap();

    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), payload(16 * 1024, 0));
}

#[test]
fn eof() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_buffer_size(10)
        .set_chunk_limit(1)
        .add_event_listener(BufferReceiveAdapter { received: Vec::new(), callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.write_all(&payload(100, 2)).unwrap();
    drop(client);

    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), payload(100, 2));
}

#[test]
fn paused() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let data = payload(32 * 1024 * 1024, 3);
    let server = thread::spawn({
        let data = data.clone();
        move || {
            let (mut server, _) = listener.accept().unwrap();
            for chunk in data.chunks(8 * 1024) {
                server.write_all(chunk).unwrap();
            }
            server.shutdown(Shutdown::Write).unwrap();
            server.read_to_end(&mut Vec::new()).ok();
        }
    });

    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || SessionResumeAdapter {
            received: Vec::new(),
            paused: false,
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    manager.connect(address).unwrap();

    assert_eq!(receiver.recv_timeout(Duration::from_secs(30)).unwrap(), data);
    server.join().unwrap();
}

#[test]
fn close_ready() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ChannelDisconnectAdapter { callback: sender })
        .add_event_listener(SessionInvalidateAdapter)
        .build()
        .unwrap();
    manager.connect(listener.local_addr().unwrap()).unwrap();

    let event = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(event());
    assert!(!event());
    assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
}

#[test]
fn close_twice() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ChannelDisconnectAdapter { callback: sender })
        .add_event_listener(ChannelCloseAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
    let event = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(event());
    assert!(!event());
    assert!(receiver.recv_timeout(Duration::from_millis(100)).is_err());
}

#[test]
fn close_pending() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_shutdown_timeout(Duration::from_millis(100))
        .add_event_listener(ChannelDisconnectAdapter { callback: sender })
        .add_event_listener(BufferBulkSendAdapter)
        .build()
        .unwrap();
    manager.connect(listener.local_addr().unwrap()).unwrap();

    let event = || receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(event());
    assert!(!event());
    let (mut server, _) = listener.accept().unwrap();
    server.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    if let Err(error) = server.read_to_end(&mut Vec::new()) {
        assert!(!matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut));
    }
    manager.shutdown();
    assert!(manager.await_shutdown(Duration::from_secs(5)));
}

#[test]
fn refused() {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    socket.bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into()).unwrap();
    let address = socket.local_addr().unwrap().as_socket().unwrap();
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(ChannelDisconnectAdapter { callback: sender })
        .build()
        .unwrap();
    for _ in 0..2 {
        manager.connect(address).ok();
        assert!(receiver.recv_timeout(Duration::from_millis(500)).is_err());
    }

    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    manager.connect(server.bind("127.0.0.1:0").unwrap()).unwrap();
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
}

#[test]
fn linger() {
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_close_timeout(Duration::ZERO)
        .add_event_listener(SessionInvalidateAdapter)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let data = TcpStream::connect(address).and_then(|mut client| {
        client.set_read_timeout(Some(Duration::from_secs(5)))?;
        client.read(&mut [0; 1])
    });
    assert_eq!(data.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
}

#[test]
fn gather() {
    gathering(1024 * 1024, 1);
}

#[test]
fn gather_big() {
    gathering(50 * 1024 * 1024, 1);
}

#[test]
fn gather_shared() {
    gathering(1024 * 1024, 2);
}

#[test]
fn churn() {
    let (events, server_events) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(2))
        .add_event_listener(ChannelDisconnectAdapter { callback: events })
        .add_event_listener(BufferForwardHandler)
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let (sender, receiver) = mpsc::channel();
    let (events, client_events) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .set_worker_pool(shard_manager(2))
        .add_event_listener(ChannelDisconnectAdapter { callback: events })
        .add_event_listener_provider(move || BufferPayloadAdapter {
            received: Vec::new(),
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    for _ in 0..100 {
        manager.connect(address).unwrap();
    }

    for _ in 0..100 {
        assert_eq!(receiver.recv_timeout(Duration::from_secs(10)).unwrap(), b"payload");
    }
    for events in [server_events, client_events] {
        let ready = (0..200).filter(|_| events.recv_timeout(Duration::from_secs(10)).unwrap()).count();
        assert_eq!(ready, 100);
        assert!(events.recv_timeout(Duration::from_millis(100)).is_err());
    }
}

#[test]
fn rebind() {
    let mut address = "127.0.0.1:0".parse().unwrap();
    for _ in 0..2 {
        let server = DefaultSocketManagerBuilder::new()
            .set_socket_pool(shard_manager(1))
            .add_event_listener(BufferForwardHandler)
            .build()
            .unwrap();
        address = server.bind(address).unwrap();

        let mut client = TcpStream::connect(address).unwrap();
        let mut received = [0; 4];
        client.write_all(b"ping").unwrap();
        client.read_exact(&mut received).unwrap();
        assert_eq!(&received, b"ping");
        drop(client);
        server.shutdown();
        assert!(server.await_shutdown(Duration::from_secs(5)));
    }
}

#[cfg(unix)]
#[test]
fn shared() {
    let (sender, receiver) = mpsc::channel();
    let mut address = "127.0.0.1:0".parse().unwrap();
    let mut servers = Vec::new();
    for id in 0..2 {
        let server = DefaultSocketManagerBuilder::new()
            .set_socket_pool(shard_manager(1))
            .set_address_shared(true)
            .add_event_listener(GuildReadyAdapter { id, callback: sender.clone() })
            .build()
            .unwrap();
        address = server.bind(address).unwrap();
        servers.push(server);
    }

    let mut ids = Vec::new();
    for _ in 0..64 {
        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        assert_eq!(client.read(&mut [0; 1]).unwrap(), 0);
        ids.push(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
    }
    #[cfg(any(target_os = "linux", target_os = "freebsd", windows))]
    assert!(ids.contains(&0) && ids.contains(&1));
}

struct RemoteAddressAdapter {
    callback: Sender<(Option<SocketAddr>, Option<SocketAddr>)>,
}

impl EventListener<BytesMut, BytesMut> for RemoteAddressAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for RemoteAddressAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send((channel.remote_address(), channel.thread_channel().remote_address())).ok();
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn remote_address() {
    // the peer of an accepted connection is its client
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || RemoteAddressAdapter {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(address).unwrap();
    let accepted = Some(client.local_addr().unwrap());
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), (accepted, accepted));

    // the peer of a connection that is asked for is the address it connects to
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || RemoteAddressAdapter {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    manager.connect(address).unwrap();
    assert_eq!(
        receiver.recv_timeout(Duration::from_secs(5)).unwrap(),
        (Some(address), Some(address))
    );
}

struct LocalAddressAdapter {
    callback: Sender<(Option<SocketAddr>, Option<SocketAddr>)>,
}

impl EventListener<BytesMut, BytesMut> for LocalAddressAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for LocalAddressAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send((channel.local_address(), channel.thread_channel().local_address())).ok();
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn local_address() {
    // the local address of an accepted connection is the address it was accepted on
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || LocalAddressAdapter {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(address).unwrap();
    assert_eq!(
        receiver.recv_timeout(Duration::from_secs(5)).unwrap(),
        (Some(address), Some(address))
    );

    // the local address of a connection that is asked for is the address it connects from
    let (sender, receiver) = mpsc::channel();
    let manager = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || LocalAddressAdapter {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    manager.connect(listener.local_addr().unwrap()).unwrap();
    let (_stream, connected) = listener.accept().unwrap();
    assert_eq!(
        receiver.recv_timeout(Duration::from_secs(5)).unwrap(),
        (Some(connected), Some(connected))
    );
}

struct ChannelCountAdapter {
    callback: Sender<usize>,
}

impl EventListener<BytesMut, BytesMut> for ChannelCountAdapter {}

impl ListenerAdapter<BytesMut, BytesMut> for ChannelCountAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(channel.manager().socket_pool().provide().channel_count()).ok();
        channel.close();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(message);
        Ok(())
    }

    async fn on_channel_disconnect(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>) -> io::Result<()> {
        self.callback.send(channel.manager().socket_pool().provide().channel_count()).ok();
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<BytesMut, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn channel_count() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider(move || ChannelCountAdapter {
            callback: sender.clone(),
        })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(address).unwrap();
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
    assert_eq!(receiver.recv_timeout(Duration::from_secs(5)).unwrap(), 0);
}

#[test]
fn tasks_queued() {
    let pool = shard_manager(1);
    let shard = pool.provide();
    let (started, running) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    shard
        .execute(move || {
            started.send(()).unwrap();
            released.recv().ok();
        })
        .unwrap();
    running.recv_timeout(Duration::from_secs(5)).unwrap();
    let (sender, receiver) = mpsc::channel();
    for _ in 0..2 {
        let sender = sender.clone();
        shard.execute(move || sender.send(()).unwrap()).unwrap();
    }
    assert_eq!(shard.tasks_queued(), 2);
    release.send(()).unwrap();
    for _ in 0..2 {
        receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    }
    assert_eq!(shard.tasks_queued(), 0);
}

fn file_upload_with(socket_pool: ScheduledThreadPoolExecutor, name: &str) {
    let payload = payload(4 * 1024 * 1024 + 7, 3);
    let path = std::env::temp_dir().join(format!("libev-{name}-{}.bin", std::process::id()));
    std::fs::write(&path, &payload).unwrap();
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(socket_pool)
        .add_event_listener_provider({
            let path = path.clone();
            move || FileHandler {
                path: path.clone(),
                callback: sender.clone(),
            }
        })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut received = Vec::new();
    client.read_to_end(&mut received).unwrap();
    assert_eq!(received.len(), 2 * payload.len() + 8);
    assert_eq!(&received[..4], b"head");
    assert!(received[4..4 + payload.len()] == payload[..]);
    assert!(received[4 + payload.len()..4 + 2 * payload.len()] == payload[..]);
    assert_eq!(&received[4 + 2 * payload.len()..], b"tail");
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
    server.shutdown();
    std::fs::remove_file(&path).unwrap();
}

#[test]
fn file_upload() {
    file_upload_with(shard_manager(1), "file-upload");
}

#[test]
fn unix_file_upload() {
    let payload = payload(1024 * 1024 + 7, 5);
    let file = std::env::temp_dir().join(format!("libev-unix-file-upload-{}.bin", std::process::id()));
    std::fs::write(&file, &payload).unwrap();
    let path = unix_path("unix-file-upload");
    let (sender, receiver) = mpsc::channel();
    let server = DefaultDirectManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener_provider({
            let file = file.clone();
            move || FileHandler {
                path: file.clone(),
                callback: sender.clone(),
            }
        })
        .build()
        .unwrap();
    server.bind(&path).unwrap();

    let client = Socket::new(Domain::UNIX, Type::STREAM, None).unwrap();
    client.connect(&socket2::SockAddr::unix(&path).unwrap()).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut received = Vec::new();
    (&client).read_to_end(&mut received).unwrap();
    assert_eq!(received.len(), 2 * payload.len() + 8);
    assert!(received[4..4 + payload.len()] == payload[..]);
    assert_eq!(&received[4 + 2 * payload.len()..], b"tail");
    assert!(receiver.recv_timeout(Duration::from_secs(5)).unwrap());
    server.shutdown();
    std::fs::remove_file(&path).unwrap();
    std::fs::remove_file(&file).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn file_upload_epoll() {
    let socket_pool = ScheduledThreadPoolExecutor::with_factory(
        1,
        64,
        libev::handle::CompletionService::epoll_factory(),
    )
    .unwrap();
    file_upload_with(socket_pool, "file-upload-epoll");
}

/// Decodes the messages to strings and encodes the lengths that the next listener writes.
#[derive(Clone)]
struct LengthCodec;

impl EventListener<BytesMut, usize, dyn GenericEvent, String, BytesMut> for LengthCodec {}

impl ListenerAdapter<BytesMut, usize, dyn GenericEvent, String, BytesMut> for LengthCodec {
    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: BytesMut) -> io::Result<()> {
        channel.on_message_received(String::from_utf8_lossy(&message).into_owned());
        Ok(())
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, BytesMut>, message: usize) -> io::Result<()> {
        channel.write(BytesMut::from(message.to_string().as_bytes()))
    }
}

/// Answers every string with its length.
#[derive(Clone)]
struct LengthAdapter {
    callback: Sender<ThreadChannel<String, usize>>,
}

impl EventListener<String, usize> for LengthAdapter {}

impl ListenerAdapter<String, usize> for LengthAdapter {
    async fn on_ready(&mut self, channel: &mut BufferedChannel<String, usize>) -> io::Result<()> {
        self.callback.send(channel.thread_channel().clone()).ok();
        Ok(())
    }

    async fn on_message_received(&mut self, channel: &mut BufferedChannel<String, usize>, message: String) -> io::Result<()> {
        channel.send_message(message.len()).await
    }

    async fn write(&mut self, channel: &mut BufferedChannel<String, usize>, message: usize) -> io::Result<()> {
        channel.write(message)
    }
}

#[test]
fn message_types() {
    let (sender, receiver) = mpsc::channel();
    let server = DefaultSocketManagerBuilder::new()
        .set_socket_pool(shard_manager(1))
        .add_event_listener(LengthCodec)
        .add_event_listener(LengthAdapter { callback: sender })
        .build()
        .unwrap();
    let address = server.bind("127.0.0.1:0").unwrap();

    let mut client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let channel = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut received = [0; 1];
    client.write_all(b"ping").unwrap();
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"4");
    thread::spawn(move || channel.send_message(7).complete().unwrap()).join().unwrap();
    client.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"7");
}
