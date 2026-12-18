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

use crate::utils::buffer::AttachedFile;
use bytes::BytesMut;
use rustix::io::Errno;
#[cfg(not(target_os = "macos"))]
use rustix::net::SocketFlags;
use socket2::{Domain, SockAddr, Socket, Type};
use std::io;
#[cfg(any(target_os = "macos", target_os = "freebsd"))]
use std::{os::fd::AsRawFd, ptr};

fn new_socket(domain: Domain) -> io::Result<Socket> {
    #[cfg(target_os = "macos")]
    {
        let socket = Socket::new(domain, Type::STREAM, None)?;
        socket.set_nonblocking(true)?;
        Ok(socket)
    }
    #[cfg(not(target_os = "macos"))]
    Socket::new(domain, Type::STREAM.nonblocking(), None)
}

#[cfg(target_os = "linux")]
pub(crate) fn somaxconn() -> i32 {
    std::fs::read_to_string("/proc/sys/net/core/somaxconn")
        .ok()
        .and_then(|data| data.trim().parse().ok())
        .unwrap_or(4096)
}

#[cfg(any(target_os = "macos", target_os = "freebsd"))]
pub(crate) fn somaxconn() -> i32 {
    #[cfg(target_os = "macos")]
    let name = c"kern.ipc.somaxconn";
    #[cfg(target_os = "freebsd")]
    let name = c"kern.ipc.soacceptqueue";
    let mut somaxconn: libc::c_int = 0;
    let mut length = std::mem::size_of::<libc::c_int>();
    // SAFETY: The name is a C string, the old value is a `c_int` with its size in `length`, and no new value is given.
    let data = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&raw mut somaxconn).cast(),
            &mut length,
            std::ptr::null_mut(),
            0,
        )
    };
    if data == 0 { somaxconn } else { 128 }
}

pub(crate) fn listener(
    address: &SockAddr,
    backlog: i32,
    is_address_shared: bool,
    is_fallback_enabled: bool,
) -> io::Result<Socket> {
    let listener = new_socket(address.domain())?;
    if !address.is_unix() {
        listener.set_reuse_address(true)?;
    }
    if is_address_shared {
        #[cfg(target_os = "freebsd")]
        listener.set_reuse_port_lb(true)?;
        #[cfg(not(target_os = "freebsd"))]
        listener.set_reuse_port(true)?;
    }
    if address.is_ipv6() {
        listener.set_only_v6(!is_fallback_enabled)?;
    }
    listener.bind(address)?;
    listener.listen(backlog)?;
    Ok(listener)
}

pub(crate) fn client(address: &SockAddr) -> io::Result<Socket> {
    let socket = new_socket(address.domain())?;
    if address.is_ipv6() {
        if let Err(error) = socket.set_only_v6(false) {
            if error.raw_os_error() != Some(Errno::AFNOSUPPORT.raw_os_error()) {
                return Err(error);
            }
        }
    }
    Ok(socket)
}

pub(crate) fn connect(stream: &Socket, address: &SockAddr) -> io::Result<bool> {
    loop {
        match stream.connect(address) {
            Ok(()) => return Ok(true),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.raw_os_error() == Some(Errno::INPROGRESS.raw_os_error()) => {
                return Ok(false);
            }
            Err(error) => return Err(error),
        }
    }
}

pub(crate) fn connected(stream: &Socket) -> io::Result<bool> {
    match stream.take_error()? {
        None => Ok(true),
        Some(error) if error.raw_os_error() == Some(Errno::INPROGRESS.raw_os_error()) => Ok(false),
        Some(error) => Err(error),
    }
}

pub(crate) fn accept(listener: &Socket) -> io::Result<Socket> {
    loop {
        #[cfg(target_os = "macos")]
        let data = listener.accept().and_then(|(socket, _)| {
            socket.set_nonblocking(true)?;
            socket.set_nosigpipe(true)?;
            Ok(socket)
        });
        #[cfg(not(target_os = "macos"))]
        let data = rustix::net::accept_with(listener, SocketFlags::NONBLOCK | SocketFlags::CLOEXEC)
            .map(Socket::from)
            .map_err(io::Error::from);
        match data {
            Ok(socket) => return Ok(socket),
            Err(error) if error.kind() != io::ErrorKind::Interrupted => return Err(error),
            Err(_) => {}
        }
    }
}

pub(crate) fn receive(stream: &Socket, buffer: &mut BytesMut) -> io::Result<usize> {
    loop {
        match stream.recv(buffer.spare_capacity_mut()) {
            Ok(length) => {
                // SAFETY: The receive wrote `length` bytes at the start of the spare capacity, so they are initialized
                // and fit in the capacity.
                unsafe { buffer.set_len(buffer.len() + length) };
                return Ok(length);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

/// Sends the next part of the file of the `attachment` to the `stream` without copying it, and returns its length.
pub(crate) fn upload(stream: &Socket, attachment: &mut AttachedFile) -> io::Result<usize> {
    let count = usize::try_from(attachment.remaining())
        .unwrap_or(usize::MAX)
        .min(0x7fff_f000);
    loop {
        match upload_chunk(stream, attachment, count) {
            Ok(0) if count > 0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(length) => {
                attachment.position += length as u64;
                return Ok(length);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
}

#[cfg(target_os = "linux")]
fn upload_chunk(stream: &Socket, attachment: &AttachedFile, count: usize) -> io::Result<usize> {
    let mut position = attachment.position;
    Ok(rustix::fs::sendfile(
        stream,
        &attachment.file,
        Some(&mut position),
        count,
    )?)
}

#[cfg(target_os = "macos")]
fn upload_chunk(stream: &Socket, attachment: &AttachedFile, count: usize) -> io::Result<usize> {
    let mut length = count as libc::off_t;
    // SAFETY: The descriptors are open for the whole call, and `length` is a valid `off_t` that the call writes the
    // number of sent bytes to. There are no headers or trailers.
    let result = unsafe {
        libc::sendfile(
            attachment.file.as_raw_fd(),
            stream.as_raw_fd(),
            attachment.position as libc::off_t,
            &mut length,
            ptr::null_mut(),
            0,
        )
    };
    uploaded(result, length)
}

#[cfg(target_os = "freebsd")]
fn upload_chunk(stream: &Socket, attachment: &AttachedFile, count: usize) -> io::Result<usize> {
    let mut length: libc::off_t = 0;
    // SAFETY: The descriptors are open for the whole call, and `length` is a valid `off_t` that the call writes the
    // number of sent bytes to. There are no headers or trailers.
    let result = unsafe {
        libc::sendfile(
            attachment.file.as_raw_fd(),
            stream.as_raw_fd(),
            attachment.position as libc::off_t,
            count,
            ptr::null_mut(),
            &mut length,
            0,
        )
    };
    uploaded(result, length)
}

/// The number of bytes that `sendfile` has sent, which it also reports when it was interrupted or would block.
#[cfg(any(target_os = "macos", target_os = "freebsd"))]
fn uploaded(result: libc::c_int, length: libc::off_t) -> io::Result<usize> {
    if result == 0 || length > 0 {
        Ok(length as usize)
    } else {
        Err(io::Error::last_os_error())
    }
}

pub(crate) use super::option::init;

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use socket2::SockRef;
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::os::fd::AsFd;
    use std::time::Duration;

    fn address(address: &str) -> SockAddr {
        SockAddr::from(address.parse::<SocketAddr>().unwrap())
    }

    fn local_address(socket: &Socket) -> SocketAddr {
        socket.local_addr().unwrap().as_socket().unwrap()
    }

    fn await_ready(fd: &impl AsFd, events: PollFlags) {
        let timeout = Timespec {
            tv_sec: 5,
            tv_nsec: 0,
        };
        assert_eq!(
            poll(&mut [PollFd::new(fd, events)], Some(&timeout)).unwrap(),
            1
        );
    }

    #[test]
    fn init() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        super::super::option::set_options(
            SockRef::from(&server),
            false,
            true,
            Some(Duration::from_secs(60)),
            None,
        )
        .unwrap();

        assert_eq!(
            SockRef::from(&server).tcp_keepalive_time().unwrap(),
            Duration::from_secs(60)
        );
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
        let port = local_address(&dual).port();
        assert!(TcpStream::connect(("127.0.0.1", port)).is_ok());

        let single = super::listener(&any, 128, false, false).unwrap();
        assert!(single.only_v6().unwrap());
    }

    #[test]
    fn connect() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = SockAddr::from(listener.local_addr().unwrap());
        let client = client(&address).unwrap();
        if !super::connect(&client, &address).unwrap() {
            await_ready(&client, PollFlags::OUT);
        }
        assert!(connected(&client).unwrap());
        let (server, _) = listener.accept().unwrap();
        assert_eq!(client.peer_addr().unwrap().as_socket(), address.as_socket());
        assert_eq!(server.peer_addr().unwrap(), local_address(&client));
    }

    #[test]
    fn accept() {
        let listener = super::listener(&address("127.0.0.1:0"), 128, false, true).unwrap();
        assert_eq!(
            super::accept(&listener).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let client = TcpStream::connect(local_address(&listener)).unwrap();
        await_ready(&listener, PollFlags::IN);
        let server = super::accept(&listener).unwrap();
        assert_eq!(
            server.peer_addr().unwrap().as_socket(),
            Some(client.local_addr().unwrap())
        );
    }

    #[test]
    fn unix() {
        let path = std::env::temp_dir().join(format!("libev-socket-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let address = SockAddr::unix(&path).unwrap();
        let listener = super::listener(&address, 128, false, true).unwrap();
        let client = client(&address).unwrap();
        if !super::connect(&client, &address).unwrap() {
            await_ready(&client, PollFlags::OUT);
        }
        assert!(connected(&client).unwrap());
        await_ready(&listener, PollFlags::IN);
        let server = super::accept(&listener).unwrap();
        assert!(server.local_addr().unwrap().is_unix());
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
