use pyo3::prelude::*;

use socket2::{Domain, Protocol, Socket, Type};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

#[pyclass]
#[derive(Debug)]
pub struct SocketHeld {
    pub socket: Socket,
}

#[pymethods]
impl SocketHeld {
    /// Listen on an address. A client that takes nothing of its answer for `send_timeout` seconds is disconnected.
    #[new]
    #[pyo3(signature = (ip, port, send_timeout=0))]
    pub fn new(ip: String, port: u16, send_timeout: u64) -> PyResult<SocketHeld> {
        let ip: IpAddr = ip.parse()?;
        let socket = if ip.is_ipv4() {
            Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?
        } else {
            Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?
        };
        let address = SocketAddr::new(ip, port);
        #[cfg(not(target_os = "windows"))]
        socket.set_reuse_port(true)?;
        socket.set_reuse_address(true)?;
        socket.set_nodelay(true)?;
        // The kernel ends such a connection, whether its client is gone or only does not read; nothing else would free
        // what waits for it. Zero turns this off. Accepted sockets inherit the option from one that has it when it
        // starts to listen.
        #[cfg(target_os = "linux")]
        socket.set_tcp_user_timeout(Some(Duration::from_secs(send_timeout)))?;
        socket.bind(&address.into())?;
        socket.listen(16384)?;
        socket.set_nonblocking(true)?;

        Ok(SocketHeld { socket })
    }

    pub fn try_clone(&self) -> PyResult<SocketHeld> {
        let copied = self.socket.try_clone()?;
        Ok(SocketHeld { socket: copied })
    }
}

impl SocketHeld {
    pub fn get_socket(&self) -> Socket {
        self.socket.try_clone().unwrap()
    }
}
