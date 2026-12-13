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
use crate::handle::event::Event;
use bytes::BytesMut;
use socket2::{Domain, SockAddr, Socket, Type};
use std::io;
use std::os::windows::io::AsRawSocket;
use std::ptr;
use std::slice;
use windows_sys::Win32::Networking::WinSock::{
    SO_EXCLUSIVEADDRUSE, SO_UPDATE_ACCEPT_CONTEXT, SO_UPDATE_CONNECT_CONTEXT, SOCKET, SOCKET_ERROR,
    SOL_SOCKET, WSAGetLastError, setsockopt,
};

pub(crate) fn somaxconn() -> i32 {
    0x7fffffff
}

pub(crate) fn listener(
    address: &SockAddr,
    backlog: i32,
    is_address_shared: bool,
    is_fallback_enabled: bool,
) -> io::Result<Socket> {
    let listener = socket(address.domain())?;
    if address.is_unix() {
    } else if is_address_shared {
        listener.set_reuse_address(true)?;
    } else {
        set_option(&listener, SO_EXCLUSIVEADDRUSE, Some(&1i32))?;
    }
    if address.is_ipv6() {
        listener.set_only_v6(!is_fallback_enabled)?;
    }
    listener.bind(address)?;
    listener.listen(backlog)?;
    Ok(listener)
}

pub(crate) fn client(address: &SockAddr) -> io::Result<Socket> {
    socket(address.domain())
}

pub(crate) fn accepted(listener: &Socket, packet: &mut Event) -> io::Result<Socket> {
    let socket = packet.take_socket().ok_or(io::ErrorKind::InvalidInput)?;
    set_option(
        &socket,
        SO_UPDATE_ACCEPT_CONTEXT,
        Some(&(listener.as_raw_socket() as SOCKET)),
    )?;
    Ok(Socket::from(socket))
}

pub(crate) fn connected(stream: &Socket) -> io::Result<()> {
    set_option::<()>(stream, SO_UPDATE_CONNECT_CONTEXT, None)
}

fn set_option<T>(socket: &impl AsRawSocket, name: i32, value: Option<&T>) -> io::Result<()> {
    let (value, length) = match value {
        Some(value) => ((value as *const T).cast(), size_of::<T>() as i32),
        None => (ptr::null(), 0),
    };
    // SAFETY: The socket is borrowed for the call, and the value is either null with the length `0`, or a `T` that is
    // valid for the length that is given.
    let data = unsafe {
        setsockopt(
            socket.as_raw_socket() as SOCKET,
            SOL_SOCKET,
            name,
            value,
            length,
        )
    };
    if data == SOCKET_ERROR {
        Err(last_error())
    } else {
        Ok(())
    }
}

pub(crate) fn socket(domain: Domain) -> io::Result<Socket> {
    Socket::new(domain, Type::STREAM, None)
}

pub(crate) fn socket_address(address: &SockAddr) -> BytesMut {
    // SAFETY: The address is initialized for its length, and it lives until the bytes are copied.
    BytesMut::from(unsafe {
        slice::from_raw_parts(address.as_ptr().cast::<u8>(), address.len() as usize)
    })
}

pub(crate) fn receive(stream: &Socket, buffer: &mut BytesMut) -> io::Result<usize> {
    let length = stream.recv(buffer.spare_capacity_mut())?;
    // SAFETY: The receive wrote `length` bytes at the start of the spare capacity, so they are initialized and fit in
    // the capacity.
    unsafe { buffer.set_len(buffer.len() + length) };
    Ok(length)
}

pub(crate) fn init(stream: &Socket, manager: &Manager) -> io::Result<()> {
    super::option::init(stream, manager)?;
    stream.set_nonblocking(true)
}

pub(crate) fn last_error() -> io::Error {
    // SAFETY: It takes no arguments, and the last error is the one of this thread.
    io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{SocketAddr, TcpListener, TcpStream};

    fn address(address: &str) -> SockAddr {
        SockAddr::from(address.parse::<SocketAddr>().unwrap())
    }

    #[test]
    fn listener() {
        let any = address("127.0.0.1:0");
        let owned = super::listener(&any, 128, false, true).unwrap();
        assert!(super::listener(&owned.local_addr().unwrap(), 128, true, true).is_err());

        let shared = super::listener(&any, 128, true, true).unwrap();
        assert!(super::listener(&shared.local_addr().unwrap(), 128, true, true).is_ok());
    }

    #[test]
    fn fallback() {
        let any = address("[::]:0");
        let dual = super::listener(&any, 128, false, true).unwrap();
        let port = dual.local_addr().unwrap().as_socket().unwrap().port();
        assert!(TcpStream::connect(("127.0.0.1", port)).is_ok());

        let single = super::listener(&any, 128, false, false).unwrap();
        assert!(single.only_v6().unwrap());
    }

    #[test]
    fn unix() {
        let path = std::env::temp_dir().join(format!("libev-socket-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let address = SockAddr::unix(&path).unwrap();
        let listener = super::listener(&address, 128, false, true).unwrap();
        let client = client(&address).unwrap();
        client.connect(&address).unwrap();
        let (server, _) = listener.accept().unwrap();
        assert!(server.local_addr().unwrap().is_unix());
        drop(listener);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn receive() {
        use std::io::Write;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let server = Socket::from(listener.accept().unwrap().0);
        client.write_all(b"hello world").unwrap();

        let mut buffer = BytesMut::with_capacity(5);
        assert_eq!(super::receive(&server, &mut buffer).unwrap(), 5);
        assert_eq!(&buffer[..], b"hello");
        buffer.reserve(16);
        assert_eq!(super::receive(&server, &mut buffer).unwrap(), 6);
        assert_eq!(&buffer[..], b"hello world");

        drop(client);
        assert_eq!(
            super::receive(&server, &mut BytesMut::with_capacity(4)).unwrap(),
            0
        );
    }
}
