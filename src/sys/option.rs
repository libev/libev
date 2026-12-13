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

use crate::{Manager, ManagerBase};
use socket2::{SockRef, Socket, TcpKeepalive};
use std::io;
use std::time::Duration;

pub(crate) fn init(stream: &Socket, manager: &Manager) -> io::Result<()> {
    match manager {
        Manager::Socket(manager) => set_options(
            SockRef::from(stream),
            manager.tcp_no_delay(),
            manager.is_keep_alive_enabled(),
            manager.keep_alive(),
            manager.close_timeout(),
        ),
        Manager::Unix(manager) => set_options(
            SockRef::from(stream),
            false,
            false,
            None,
            manager.close_timeout(),
        ),
    }
}

pub(crate) fn set_options(
    socket: SockRef<'_>,
    tcp_no_delay: bool,
    is_keep_alive_enabled: bool,
    keep_alive: Option<Duration>,
    close_timeout: Option<Duration>,
) -> io::Result<()> {
    if tcp_no_delay {
        socket.set_tcp_nodelay(true)?;
    }
    if is_keep_alive_enabled {
        match keep_alive {
            Some(time) => socket.set_tcp_keepalive(&TcpKeepalive::new().with_time(time))?,
            None => socket.set_keepalive(true)?,
        }
    }
    if close_timeout.is_some() {
        socket.set_linger(close_timeout)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{TcpListener, TcpStream};

    fn accepted() -> (TcpStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (client, server)
    }

    #[test]
    fn init() {
        let (_client, server) = accepted();
        set_options(
            SockRef::from(&server),
            true,
            true,
            Some(Duration::from_secs(60)),
            Some(Duration::from_secs(5)),
        )
        .unwrap();

        assert!(server.nodelay().unwrap());
        assert!(SockRef::from(&server).keepalive().unwrap());
        assert_eq!(
            SockRef::from(&server).linger().unwrap(),
            Some(Duration::from_secs(5))
        );
    }

    #[test]
    fn keep_alive() {
        let (_client, server) = accepted();
        set_options(
            SockRef::from(&server),
            false,
            false,
            Some(Duration::from_secs(60)),
            None,
        )
        .unwrap();
        assert!(!SockRef::from(&server).keepalive().unwrap());

        set_options(SockRef::from(&server), false, true, None, None).unwrap();
        assert!(SockRef::from(&server).keepalive().unwrap());
    }
}
