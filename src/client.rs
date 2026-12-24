// SPDX-License-Identifier: MIT
//! Finding a broker, connecting to a service and offering one.

use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::conn::{Bell, Connection, Memory, Options, Parts};
use crate::error::{Error, Result, Who};
use crate::floor::Floor;
use crate::layout::{DEFAULT_BUFFERS, Layout, PAGE, Side};
use crate::sys::{self, Deadline, Mapping};
use crate::wire::{Ask, Entry, Garbled, Grant, HELLO_LEN, Hello, MAX_MESSAGE, Message, PathTaken, Refusal, is_name};

/// Name of the other side for programs in a guest.
pub const HOST: &str = "host";
/// The guest broker's socket.
pub const GUEST_SOCKET: &str = "/run/oxy/link.sock";
/// Another place of the guest broker's socket, from the environment.
pub const GUEST_SOCKET_ENV: &str = "OXY_LINK_SOCKET";
/// The host broker's socket in a machine's run directory.
pub const HOST_SOCKET: &str = "link.sock";
/// Where one page of doorbells is mapped, and how far apart they are.
pub(crate) const BELL_STEP: usize = 8;
/// Accepted connections whose other side has not said its first word.
const MAX_GREETING: usize = 32;
/// Slower than this, the memory is not cached and the stream is better.
const CACHED: f64 = 1e9;

/// The broker's socket for `peer`: `host` in a guest, else a machine of this user, or the path
/// of a socket.
fn socket_of(peer: &str) -> Result<(Side, PathBuf)> {
    if peer == HOST {
        return Ok((Side::Guest, std::env::var_os(GUEST_SOCKET_ENV).map_or_else(|| GUEST_SOCKET.into(), PathBuf::from)));
    }
    if peer.contains('/') {
        return Ok((Side::Host, peer.into()));
    }
    if peer.is_empty() || peer.starts_with('.') {
        return Err(Error::Invalid(format!("`{peer}` is no machine's name")));
    }
    let var = |k: &str| std::env::var_os(k).filter(|v| !v.is_empty()).map(PathBuf::from);
    let home = var("OXY_HOME")
        .or_else(|| var("XDG_DATA_HOME").map(|d| d.join("oxy")))
        .or_else(|| var("HOME").map(|d| d.join(".local/share/oxy")))
        .ok_or_else(|| Error::Unreachable("no HOME to look for machines in".into()))?;
    let machine = home.join("machines").join(peer);
    if !machine.is_dir() {
        return Err(Error::Unreachable(format!("there is no machine `{peer}` in {}", home.display())));
    }
    // A run directory whose path is too long for sockets is a link to a short one.
    let run = machine.join("run");
    Ok((Side::Host, std::fs::read_link(&run).unwrap_or(run).join(HOST_SOCKET)))
}

struct Broker {
    side: Side,
    sock: OwnedFd,
}

fn dial(peer: &str) -> Result<Broker> {
    dial_at(socket_of(peer)?, peer)
}

fn dial_at((side, path): (Side, PathBuf), peer: &str) -> Result<Broker> {
    let sock = sys::unix_connect(&path, libc::SOCK_SEQPACKET).map_err(|e| {
        Error::Unreachable(match (side, e.kind()) {
            (Side::Guest, std::io::ErrorKind::PermissionDenied) => format!("{}: {e}", path.display()),
            (Side::Guest, _) => format!("no link to the host here ({}: {e}); it needs the guest agent, and link.enabled=true on the machine", path.display()),
            (Side::Host, _) => format!("no link to `{peer}` ({}: {e}); the machine has to run with link.enabled=true", path.display()),
        })
    })?;
    Ok(Broker { side, sock })
}

impl Broker {
    fn say(&self, m: &Message) -> Result<()> {
        sys::send(self.sock.as_fd(), &m.encode(), &[]).map(drop).map_err(Error::Io)
    }

    /// One request and its answer. A broker that says no may do so before it was asked, and
    /// hang up: its words count, not that nobody listens any more.
    fn ask(&self, m: &Message, until: Deadline) -> Result<(Message, Vec<OwnedFd>)> {
        let said = self.say(m);
        let mut heard = self.hear(until);
        if matches!(heard, Err(Error::Io(_))) {
            heard = self.hear(until);
        }
        match (said, heard) {
            (Err(e), Err(Error::Ended { .. } | Error::Io(_))) => Err(e),
            (_, r) => r,
        }
    }

    fn hear(&self, until: Deadline) -> Result<(Message, Vec<OwnedFd>)> {
        if !sys::wait_readable(self.sock.as_fd(), until)? {
            return Err(Error::Timeout);
        }
        let mut buf = vec![0; MAX_MESSAGE];
        let mut fds = Vec::new();
        let n = sys::receive(self.sock.as_fd(), &mut buf, &mut fds)?;
        if n == 0 {
            return Err(Error::Ended { by: Who::Machine, why: "the link's broker is gone".into() });
        }
        match Message::decode(&buf[..n]) {
            Ok(Message::Refused(r, why)) => Err(Error::Refused(r, why)),
            Ok(m) => Ok((m, fds)),
            Err(g) => Err(garbled(g)),
        }
    }
}

fn garbled(g: Garbled) -> Error {
    match g {
        Garbled::OtherVersion(v) => Error::Refused(Refusal::Version, format!("the other side speaks version {v} of the link, this program {}", crate::wire::VERSION)),
        Garbled::Malformed => Error::Invalid("the other side does not speak the link's language".into()),
    }
}

fn is_file(fd: &OwnedFd) -> bool {
    // SAFETY: plain data, all zero is a valid value.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: the call fills the struct.
    unsafe { libc::fstat(fd.as_raw_fd(), &mut st) == 0 && st.st_mode & libc::S_IFMT == libc::S_IFREG }
}

/// Bytes per second a copy out of the mapping reaches.
fn speed(m: &Mapping) -> f64 {
    let n = m.len().min(64 << 10);
    let mut out = vec![0u8; n];
    let mut best = f64::INFINITY;
    for _ in 0..4 {
        let t = Instant::now();
        // SAFETY: the first bytes of a mapping at least that long.
        unsafe { std::ptr::copy_nonoverlapping(m.as_ptr(), out.as_mut_ptr(), n) };
        std::hint::black_box(&mut out);
        best = best.min(t.elapsed().as_secs_f64());
    }
    n as f64 / best.max(1e-9)
}

/// A connection the brokers have made, before the programs have greeted each other.
struct Greeting {
    side: Side,
    service: String,
    stream: OwnedFd,
    memory: Option<Memory>,
    ringing: Option<OwnedFd>,
    bell: Option<Bell>,
    /// The fourth descriptor: the lease on the host, the hold in a guest.
    last: Option<OwnedFd>,
    until: Instant,
    /// What the other program has said so far.
    heard: Vec<u8>,
}

fn map(side: Side, g: &Grant, fd: &OwnedFd) -> Option<Memory> {
    let layout: Layout = g.layout(sys::size_of_file(fd.as_fd()).ok()?)?;
    let map = Mapping::new(fd.as_fd(), g.at, layout.len(), true).ok()?;
    let page = Mapping::new(fd.as_fd(), 0, PAGE, false).ok()?;
    (side == Side::Host || speed(&map) >= CACHED).then_some(Memory { map, layout, page, epoch: g.epoch })
}

impl Greeting {
    /// Maps what the broker granted and says so to the other program.
    fn start(side: Side, service: String, g: &Grant, fds: Vec<OwnedFd>, o: &Options) -> Result<Greeting> {
        let mut fds = fds.into_iter();
        let (Some(stream), Some(memory), Some(ring)) = (fds.next(), fds.next(), fds.next()) else {
            return Err(garbled(Garbled::Malformed));
        };
        let mut memory = if o.force_vsock { None } else { map(side, g, &memory) };
        let (mut ringing, mut bell) = (None, None);
        match side {
            Side::Host => ringing = Some(ring),
            Side::Guest if memory.is_some() => {
                bell = if is_file(&ring) { Mapping::new(ring.as_fd(), 0, PAGE, true).ok().map(|m| Bell::Mmio(m, g.bell as usize * BELL_STEP)) } else { Some(Bell::Event(ring)) };
                memory = memory.filter(|_| bell.is_some());
            }
            Side::Guest => {}
        }
        let hello = Hello { refused: None, shared: memory.is_some() };
        // When that fails the other side is gone, and its reason may still be there to read.
        let _ = sys::send_pieces(stream.as_fd(), &[&hello.encode()]);
        Ok(Greeting { side, service, stream, memory, ringing, bell, last: fds.next(), until: Instant::now() + o.connect_timeout, heard: Vec::new() })
    }

    /// Bytes of the other program's first word that are still to come.
    fn missing(&self) -> Result<usize> {
        let Some(head) = self.heard.first_chunk::<HELLO_LEN>() else { return Ok(HELLO_LEN - self.heard.len()) };
        let (_, _, n) = Hello::head(head).map_err(garbled)?;
        Ok(HELLO_LEN + n - self.heard.len())
    }

    /// Reads what is there of the first word and nothing after it; true when it is whole. Call
    /// it when the stream is readable.
    fn hear(&mut self) -> Result<bool> {
        let mut b = vec![0; self.missing()?];
        let n = sys::read(self.stream.as_fd(), &mut b).map_err(gone)?;
        if n == 0 {
            return Err(gone(std::io::ErrorKind::UnexpectedEof.into()));
        }
        self.heard.extend_from_slice(&b[..n]);
        Ok(self.missing()? == 0)
    }

    /// Hears the other program to the end of its first word.
    fn finish(mut self, until: Deadline, o: &Options) -> Result<Connection> {
        loop {
            if !sys::wait_readable(self.stream.as_fd(), until)? {
                return Err(Error::Timeout);
            }
            if self.hear()? {
                return self.settle(o);
            }
        }
    }

    /// Settles on the path, once everything was heard.
    fn settle(self, o: &Options) -> Result<Connection> {
        let Some((head, why)) = self.heard.split_first_chunk::<HELLO_LEN>() else { return Err(garbled(Garbled::Malformed)) };
        let (refused, shared, _) = Hello::head(head).map_err(garbled)?;
        if let Some(r) = refused {
            let why: String = String::from_utf8_lossy(why).chars().filter(|c| !c.is_control()).collect();
            return Err(Error::Refused(r, why));
        }
        let memory = self.memory.filter(|_| shared);
        let (lease, hold) = if self.side == Side::Host { (self.last, None) } else { (None, self.last) };
        if let Some(l) = &lease {
            let path = if memory.is_some() { PathTaken::Shared } else { PathTaken::Vsock };
            let _ = sys::send_pieces(l.as_fd(), &[&[path as u8]]);
        }
        let bell = self.bell.filter(|_| memory.is_some());
        Connection::new(Parts { side: self.side, stream: self.stream, memory, ringing: self.ringing, bell, lease, hold, service: self.service }, o)
    }
}

fn gone(e: std::io::Error) -> Error {
    match e.kind() {
        std::io::ErrorKind::TimedOut => Error::Timeout,
        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe => {
            Error::Unreachable("nobody answers on the other side; in a guest that is the agent's part, on the host the service's".into())
        }
        _ => Error::Io(e),
    }
}

fn named(service: &str) -> Result<()> {
    if is_name(service) { Ok(()) } else { Err(Error::Invalid(format!("`{service}` is no service's name: 1 to 64 letters, digits, dots, dashes and underscores"))) }
}

/// Connects to `service` on the other side: `peer` is `host` in a guest and the machine's name
/// on the host.
pub fn connect(peer: &str, service: &str) -> Result<Connection> {
    connect_with(peer, service, &Options::default())
}

pub fn connect_with(peer: &str, service: &str, o: &Options) -> Result<Connection> {
    connect_at(socket_of(peer)?, peer, service, o)
}

pub fn connect_at(at: (Side, PathBuf), peer: &str, service: &str, o: &Options) -> Result<Connection> {
    named(service)?;
    let ask = Ask { service: service.into(), ring: o.ring, buffers: o.buffers.unwrap_or(DEFAULT_BUFFERS).next_multiple_of(PAGE as u64), exact: o.buffers.is_some() };
    if Layout::new(ask.ring, ask.buffers).is_none() {
        return Err(Error::Invalid(format!("a ring of {} and {} bytes of buffers; a ring is a power of two from 4 KiB to 16 MiB, buffers take up to 2 GiB", o.ring, ask.buffers)));
    }
    let until = Deadline::after(Some(o.connect_timeout));
    let b = dial_at(at, peer)?;
    match b.ask(&Message::Connect(ask), until)? {
        (Message::Granted(g), fds) => Greeting::start(b.side, service.into(), &g, fds, o)?.finish(until, o),
        _ => Err(garbled(Garbled::Malformed)),
    }
}

/// Services and connections as the broker of `peer` knows them.
pub fn list(peer: &str) -> Result<Vec<Entry>> {
    let b = dial(peer)?;
    match b.ask(&Message::List, Deadline::after(Some(Duration::from_secs(10))))? {
        (Message::Entries(v), _) => Ok(v),
        _ => Err(garbled(Garbled::Malformed)),
    }
}

/// A service this program offers to the other side.
pub struct Listener {
    broker: Broker,
    service: String,
    o: Options,
    /// One thread accepts at a time; the others wait here.
    turn: Floor,
    greeting: Mutex<Vec<Greeting>>,
    closed: AtomicBool,
}

/// Offers `service` to programs of the other side: `peer` as in [`connect`].
pub fn listen(peer: &str, service: &str) -> Result<Listener> {
    listen_with(peer, service, &Options::default())
}

/// The rings and buffers of a connection are the connecting side's choice; the rest of the
/// options hold for every connection accepted.
pub fn listen_with(peer: &str, service: &str, o: &Options) -> Result<Listener> {
    listen_at(socket_of(peer)?, peer, service, o)
}

pub fn listen_at(at: (Side, PathBuf), peer: &str, service: &str, o: &Options) -> Result<Listener> {
    named(service)?;
    let broker = dial_at(at, peer)?;
    match broker.ask(&Message::Listen { service: service.into() }, Deadline::after(Some(o.connect_timeout)))? {
        (Message::Listening, _) => Ok(Listener { broker, service: service.into(), o: o.clone(), turn: Floor::default(), greeting: Mutex::default(), closed: AtomicBool::new(false) }),
        _ => Err(garbled(Garbled::Malformed)),
    }
}

impl Listener {
    pub fn service(&self) -> &str {
        &self.service
    }

    /// The next connection. One whose other side falls silent holds up nobody else. An error
    /// other than [`Error::Timeout`] means that the machine is gone or was restarted.
    pub fn accept(&self, timeout: Option<Duration>) -> Result<Connection> {
        let until = Deadline::after(timeout);
        if !self.turn.take(until, || self.is_closed()) {
            return Err(self.closed_error().unwrap_or(Error::Timeout));
        }
        let r = self.next(until);
        self.turn.leave();
        match (r, self.closed_error()) {
            (Err(_), Some(e)) => Err(e),
            (r, _) => r,
        }
    }

    /// Withdraws the service and ends every [`Listener::accept`] that waits.
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        sys::shutdown(self.broker.sock.as_fd(), libc::SHUT_RDWR);
        self.turn.stir();
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    fn closed_error(&self) -> Option<Error> {
        self.is_closed().then(|| Error::Ended { by: Who::Here, why: "this program closed the listener".into() })
    }

    fn next(&self, until: Deadline) -> Result<Connection> {
        let mut g = self.greeting.lock().unwrap();
        loop {
            g.retain(|x| Instant::now() < x.until);
            let mut fds = vec![sys::readable(self.broker.sock.as_fd())];
            fds.extend(g.iter().map(|x| sys::readable(x.stream.as_fd())));
            let next = g.iter().map(|x| x.until.saturating_duration_since(Instant::now())).min();
            let ready = sys::poll(&mut fds, next.map_or(until, |d| until.sooner(d)))?;
            if !ready && until.passed() {
                return Err(Error::Timeout);
            }
            if let Some(i) = fds[1..].iter().position(|f| f.revents != 0) {
                match g[i].hear() {
                    Ok(false) => {}
                    Ok(true) => {
                        if let Ok(c) = g.swap_remove(i).settle(&self.o) {
                            return Ok(c);
                        }
                    }
                    Err(_) => drop(g.swap_remove(i)),
                }
                continue;
            }
            if fds[0].revents == 0 {
                continue;
            }
            let (Message::Offer(grant), fds) = self.broker.hear(until)? else { continue };
            if let Ok(x) = Greeting::start(self.broker.side, self.service.clone(), &grant, fds, &self.o) {
                if g.len() >= MAX_GREETING {
                    g.remove(0);
                }
                g.push(x);
            }
        }
    }
}

impl std::os::fd::AsFd for Listener {
    /// Readable when a connection waits to be accepted, for programs with a loop of their own.
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        self.broker.sock.as_fd()
    }
}
