//! TCP connections and Unix sockets, and the PROXY protocol, with which a load balancer tells who the client is.

use anyhow::{Context, Result, bail, ensure};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::pin::Pin;
use std::task::{Context as Cx, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};

/// An address that starts with a slash is the path of a Unix socket.
pub fn is_path(address: &str) -> bool {
    address.starts_with('/')
}

pub enum Sock {
    Tcp(Tcp),
    Unix(UnixStream),
}
/// With the window that it was given, see `limit::window`.
pub struct Tcp(TcpStream, u32);
impl From<TcpStream> for Sock {
    fn from(s: TcpStream) -> Self {
        Sock::Tcp(Tcp(s, 0))
    }
}
impl std::ops::Deref for Tcp {
    type Target = TcpStream;
    fn deref(&self) -> &TcpStream {
        &self.0
    }
}
impl Tcp {
    #[cfg(target_os = "linux")]
    fn option(&self, level: i32, (name, n): (i32, u32)) {
        use std::os::fd::AsRawFd;
        let size = size_of::<u32>() as libc::socklen_t;
        // SAFETY: the option is a number of this size. If it is refused, all stays as it was.
        unsafe {
            libc::setsockopt(self.0.as_raw_fd(), level, name, (&raw const n).cast(), size);
        }
    }
    /// Not more than that waits in the system, in both directions.
    fn limited(&mut self) -> Pin<&mut TcpStream> {
        let w = crate::limit::window();
        if w != self.1 {
            self.1 = w;
            #[cfg(target_os = "linux")]
            {
                // With a size of its own, the system does not change the buffer for what arrives any more, until it is
                // told that it may (0). For what leaves, 0 is as the system is configured.
                let receive = if w > 0 { (libc::SO_RCVBUF, w) } else { (libc::SO_BUF_LOCK, 0) };
                self.option(libc::SOL_SOCKET, receive);
                self.option(libc::IPPROTO_TCP, (libc::TCP_NOTSENT_LOWAT, w));
            }
        }
        Pin::new(&mut self.0)
    }
}

macro_rules! both {
    ($self:expr, $s:ident => $e:expr) => {
        match $self {
            Sock::Tcp($s) => $e,
            Sock::Unix($s) => $e,
        }
    };
}

impl Sock {
    pub fn is_unix(&self) -> bool {
        matches!(self, Sock::Unix(_))
    }
    pub fn no_delay(&self) {
        if let Sock::Tcp(s) = self {
            let _ = s.set_nodelay(true);
        }
    }
    pub async fn readable(&self) -> io::Result<()> {
        both!(self, s => s.readable().await)
    }
    /// Look at the first byte without taking it. None = closed.
    pub async fn peek(&self) -> io::Result<Option<u8>> {
        let mut b = [0];
        match self {
            Sock::Tcp(s) => Ok((s.peek(&mut b).await? > 0).then_some(b[0])),
            // Not needed there.
            Sock::Unix(_) => Ok(Some(0)),
        }
    }
    /// Is there nothing to read, and the other side still there?
    pub fn quiet(&self) -> bool {
        matches!(both!(self, s => s.try_read(&mut [0])), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
    }
    /// The user of the operating system at the other end of a Unix socket.
    pub fn uid(&self) -> Option<u32> {
        match self {
            Sock::Unix(s) => s.peer_cred().ok().map(|c| c.uid()),
            Sock::Tcp(_) => None,
        }
    }
}

impl AsyncRead for Sock {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Cx<'_>, b: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Sock::Tcp(s) => s.limited().poll_read(cx, b),
            Sock::Unix(s) => Pin::new(s).poll_read(cx, b),
        }
    }
}
impl AsyncWrite for Sock {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Cx<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Sock::Tcp(s) => s.limited().poll_write(cx, b),
            Sock::Unix(s) => Pin::new(s).poll_write(cx, b),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Sock::Tcp(s) => Pin::new(&mut s.0).poll_flush(cx),
            Sock::Unix(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Sock::Tcp(s) => Pin::new(&mut s.0).poll_shutdown(cx),
            Sock::Unix(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub enum Listener {
    Tcp(TcpListener),
    Unix(UnixListener, #[expect(dead_code)] SocketFile),
}

/// Removed when the proxy stops.
pub struct SocketFile(String, Option<(u64, u64)>);
impl Drop for SocketFile {
    fn drop(&mut self) {
        // Another proxy may have taken over the path.
        if self.1.is_some() && inode(&self.0) == self.1 {
            let _ = std::fs::remove_file(&self.0);
        }
    }
}
fn inode(path: &str) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path).ok().map(|m| (m.dev(), m.ino()))
}

impl Listener {
    pub async fn bind(address: &str, mode: u32) -> Result<Self> {
        if !is_path(address) {
            return Ok(Listener::Tcp(TcpListener::bind(address).await?));
        }
        // Left over from a proxy that did not stop properly: nobody answers there.
        if std::fs::symlink_metadata(address).is_ok_and(|m| m.file_type().is_socket()) {
            match UnixStream::connect(address).await {
                Err(e) if e.kind() == io::ErrorKind::ConnectionRefused => std::fs::remove_file(address)?,
                _ => bail!("in use"),
            }
        }
        let l = UnixListener::bind(address)?;
        let file = SocketFile(address.into(), inode(address));
        std::fs::set_permissions(address, std::fs::Permissions::from_mode(mode)).context("setting the permissions")?;
        Ok(Listener::Unix(l, file))
    }
    pub async fn accept(&self) -> io::Result<(Sock, Peer)> {
        Ok(match self {
            Listener::Tcp(l) => {
                let (s, a) = l.accept().await?;
                (s.into(), Peer(Some(unmapped(a))))
            }
            Listener::Unix(l, _) => (Sock::Unix(l.accept().await?.0), Peer(None)),
        })
    }
}

/// IPv4 addresses arrive as ::ffff:1.2.3.4 when listening for both kinds.
fn unmapped(a: SocketAddr) -> SocketAddr {
    SocketAddr::new(a.ip().to_canonical(), a.port())
}

/// Who a client is; None = it uses a Unix socket.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Peer(pub Option<SocketAddr>);
impl std::fmt::Display for Peer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Some(a) => a.fmt(f),
            None => f.write_str("socket"),
        }
    }
}

/// An address, or a network such as 10.1.0.0/16.
#[derive(Clone, Debug, PartialEq)]
pub struct Network(IpAddr, u8);
impl std::str::FromStr for Network {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Self> {
        let (a, n) = s.split_once('/').map_or((s, None), |(a, n)| (a, Some(n)));
        let bad = || format!("{s:?} is not an address or a network such as 10.1.0.0/16");
        let ip: IpAddr = a.parse().with_context(bad)?;
        let max = if ip.is_ipv4() { 32 } else { 128 };
        let n = n.map_or(Ok(max), |n| n.parse()).with_context(bad)?;
        ensure!(n <= max, bad());
        Ok(Network(ip, n))
    }
}
impl<'d> serde::Deserialize<'d> for Network {
    fn deserialize<D: serde::Deserializer<'d>>(d: D) -> Result<Self, D::Error> {
        String::deserialize(d)?.parse().map_err(|e| serde::de::Error::custom(format!("{e:#}")))
    }
}
impl Network {
    pub fn contains(&self, ip: IpAddr) -> bool {
        // The first bits that differ, counted from the left.
        let same = match (self.0, ip.to_canonical()) {
            (IpAddr::V4(a), IpAddr::V4(b)) => (a.to_bits() ^ b.to_bits()).leading_zeros(),
            (IpAddr::V6(a), IpAddr::V6(b)) => (a.to_bits() ^ b.to_bits()).leading_zeros(),
            _ => return false,
        };
        same >= self.1 as u32
    }
}

const V2: &[u8; 12] = b"\r\n\r\n\0\r\nQUIT\n";

/// The first bytes from a load balancer: `head` has been read already. If they start a PROXY header, read the rest of it,
/// and return the client that it names (None = the balancer speaks for itself) and true.
pub async fn proxy_header(s: &mut (impl AsyncRead + Unpin), head: [u8; 4]) -> Result<Option<Option<SocketAddr>>> {
    if head == V2[..4] {
        let mut h = [0u8; 12];
        s.read_exact(&mut h).await?;
        ensure!(h[..8] == V2[4..] && h[8] >> 4 == 2, "bad PROXY header");
        let mut b = vec![0; u16::from_be_bytes([h[10], h[11]]) as usize];
        s.read_exact(&mut b).await?;
        // LOCAL: a health check of the balancer.
        if h[8] & 15 == 0 {
            return Ok(Some(None));
        }
        let port = |at: usize| u16::from_be_bytes([b[at], b[at + 1]]);
        return Ok(Some(match h[9] >> 4 {
            1 if b.len() >= 12 => Some((<[u8; 4]>::try_from(&b[..4])?, port(8)).into()),
            2 if b.len() >= 36 => Some(unmapped((<[u8; 16]>::try_from(&b[..16])?, port(32)).into())),
            _ => None,
        }));
    }
    if &head != b"PROX" {
        return Ok(None);
    }
    // At most 107 bytes. Read one by one, as the login follows.
    let mut line = head.to_vec();
    while !line.ends_with(b"\r\n") {
        ensure!(line.len() < 107, "bad PROXY header");
        line.push(s.read_u8().await?);
    }
    let line = String::from_utf8(line).context("bad PROXY header")?;
    let w: Vec<_> = line.trim_end().split(' ').collect();
    match w[..] {
        ["PROXY", "TCP4" | "TCP6", from, _, port, _] => {
            let from = (from.parse::<IpAddr>().context("bad PROXY header")?, port.parse().context("bad PROXY header")?);
            Ok(Some(Some(unmapped(from.into()))))
        }
        ["PROXY", "UNKNOWN", ..] => Ok(Some(None)),
        _ => bail!("bad PROXY header"),
    }
}

/// What tells a database server who the client is. Version 1, which all that support the protocol understand.
/// A loopback address says nothing to another machine, and there it would mean that machine itself.
pub fn proxy_line(from: Peer, to: Option<SocketAddr>) -> String {
    match (from.0, to.map(unmapped)) {
        (Some(f), Some(t)) if !f.ip().is_loopback() => {
            // Both must be of the same kind.
            let v6 = |ip: IpAddr| match ip {
                IpAddr::V4(a) => a.to_ipv6_mapped(),
                IpAddr::V6(a) => a,
            };
            match (f.ip(), t.ip()) {
                (IpAddr::V4(a), IpAddr::V4(b)) => format!("PROXY TCP4 {a} {b} {} {}\r\n", f.port(), t.port()),
                (a, b) => format!("PROXY TCP6 {} {} {} {}\r\n", v6(a), v6(b), f.port(), t.port()),
            }
        }
        _ => "PROXY UNKNOWN\r\n".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn read(b: &[u8]) -> Result<Option<Option<SocketAddr>>> {
        let mut rest = &b[4..];
        let r = proxy_header(&mut rest, b[..4].try_into().unwrap()).await;
        // Nothing of what follows is taken.
        assert!(r.is_err() || rest.is_empty() || matches!(r, Ok(None)), "{rest:?}");
        r
    }

    #[tokio::test]
    async fn headers() {
        let a = |s: &str| Some(Some(s.parse::<SocketAddr>().unwrap()));
        assert_eq!(read(b"PROXY TCP4 10.1.2.3 10.0.0.1 4711 3306\r\n").await.unwrap(), a("10.1.2.3:4711"));
        assert_eq!(read(b"PROXY TCP6 2001:db8::1 ::1 4711 3306\r\n").await.unwrap(), a("[2001:db8::1]:4711"));
        assert_eq!(read(b"PROXY TCP6 ::ffff:10.1.2.3 ::1 4711 3306\r\n").await.unwrap(), a("10.1.2.3:4711"));
        assert_eq!(read(b"PROXY UNKNOWN\r\n").await.unwrap(), Some(None));
        assert_eq!(read(b"PROXY UNKNOWN ff ff 1 2\r\n").await.unwrap(), Some(None));
        assert_eq!(read(b"\x20\0\0\x01login").await.unwrap(), None);
        for bad in [
            "PROXY TCP4 x 10.0.0.1 1 2\r\n",
            "PROXY TCP4 10.1.2.3\r\n",
            "PROX\r\n",
            "PROXY TCP4 1.1.1.1 1.1.1.1 1 99999999",
        ] {
            assert!(read(bad.as_bytes()).await.is_err(), "{bad}");
        }
        assert!(read(&[b"PROXY".as_slice(), &[b'x'; 200]].concat()).await.is_err());

        let v2 = |cmd: u8, kind: u8, b: &[u8]| [V2, &[cmd, kind][..], &(b.len() as u16).to_be_bytes(), b].concat();
        let v4 = [10, 1, 2, 3, 10, 0, 0, 1, 0x12, 0x67, 0x0c, 0xea];
        assert_eq!(read(&v2(0x21, 0x11, &v4)).await.unwrap(), a("10.1.2.3:4711"));
        // With more information behind the addresses.
        assert_eq!(read(&v2(0x21, 0x11, &[&v4[..], &[4, 0, 1, 0]].concat())).await.unwrap(), a("10.1.2.3:4711"));
        let mut v6 = [0u8; 36];
        (v6[15], v6[32], v6[33]) = (9, 0x12, 0x67);
        assert_eq!(read(&v2(0x21, 0x21, &v6)).await.unwrap(), a("[::9]:4711"));
        assert_eq!(read(&v2(0x20, 0, &[])).await.unwrap(), Some(None));
        assert!(read(&v2(0x11, 0x11, &v4)).await.is_err());
    }

    #[test]
    fn lines() {
        let p = |s: &str| Some(s.parse::<SocketAddr>().unwrap());
        assert_eq!(proxy_line(Peer(p("1.2.3.4:5")), p("6.7.8.9:10")), "PROXY TCP4 1.2.3.4 6.7.8.9 5 10\r\n");
        assert_eq!(proxy_line(Peer(p("1.2.3.4:5")), p("[::9]:10")), "PROXY TCP6 ::ffff:1.2.3.4 ::9 5 10\r\n");
        assert_eq!(proxy_line(Peer(None), p("6.7.8.9:10")), "PROXY UNKNOWN\r\n");
        assert_eq!(proxy_line(Peer(p("127.0.0.1:5")), p("6.7.8.9:10")), "PROXY UNKNOWN\r\n");
    }

    #[test]
    fn networks() {
        let within = |n: &str, a: &str| n.parse::<Network>().unwrap().contains(a.parse().unwrap());
        assert!(within("10.1.0.0/16", "10.1.255.1") && within("10.1.0.0/16", "::ffff:10.1.2.3"));
        assert!(!within("10.1.0.0/16", "10.2.0.1") && !within("10.1.0.0/16", "::1"));
        assert!(within("10.1.2.3", "10.1.2.3") && !within("10.1.2.3", "10.1.2.4"));
        assert!(within("0.0.0.0/0", "8.8.8.8") && within("2001:db8::/32", "2001:db8:1::1"));
        for bad in ["10.1.0.0/33", "host", "10.1.0.0/x", ""] {
            assert!(bad.parse::<Network>().is_err(), "{bad}");
        }
    }
}
