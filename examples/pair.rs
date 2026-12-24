// SPDX-License-Identifier: MIT
//! Both sides of a link on one computer, without a virtual machine: to try a program, and for
//! the tests here.
//!
//! `cargo run --example pair -- FOLDER` makes the sockets `host.sock` and `guest.sock` in the
//! folder. The program that plays the host's side takes the path of `host.sock` as its peer.
//! The other one runs with `OXY_LINK_SOCKET` set to the path of `guest.sock` and takes `host`.
//! There is no protection between the sides, and nothing here is as fast as it can be.

use std::io;
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use oxy_link::plumbing::layout::{CONTROL_LEN, EPOCH_AT, Layout, MAGIC, MAGIC_AT, PAGE};
use oxy_link::plumbing::mem::{Region, Shared};
use oxy_link::plumbing::sys::{self, Deadline, Mapping};
use oxy_link::plumbing::wire::{Ask, Grant, MAX_CONNECTIONS, MAX_MESSAGE, Message};
use oxy_link::{Entry, PathTaken, Refusal};

struct Service {
    guest: bool,
    name: String,
    sock: Arc<OwnedFd>,
}

struct Taken {
    grant: Grant,
    len: u64,
    /// Our ends of what both programs hold for as long as they use the region.
    lease: UnixStream,
    hold: UnixStream,
}

struct State {
    memory: OwnedFd,
    map: Mapping,
    bells: Vec<OwnedFd>,
    epoch: u64,
    services: Vec<Service>,
    taken: Vec<Taken>,
}

pub struct Pair {
    state: Arc<Mutex<State>>,
    pub host: PathBuf,
    pub guest: PathBuf,
}

impl Pair {
    pub fn start(folder: &Path, bytes: u64) -> io::Result<Pair> {
        // SAFETY: a constant name and flags.
        let memory = sys::own(unsafe { libc::memfd_create(c"pair".as_ptr(), libc::MFD_CLOEXEC) })?;
        // SAFETY: plain call on our descriptor.
        sys::check(unsafe { libc::ftruncate(memory.as_raw_fd(), bytes as i64) })?;
        let map = Mapping::new(memory.as_fd(), 0, bytes as usize, true)?;
        let bells = (0..MAX_CONNECTIONS).map(|_| sys::eventfd()).collect::<io::Result<_>>()?;
        let state = State { memory, map, bells, epoch: 1, services: Vec::new(), taken: Vec::new() };
        state.publish();
        let p = Pair { state: Arc::new(Mutex::new(state)), host: folder.join("host.sock"), guest: folder.join("guest.sock") };
        for (path, guest) in [(&p.host, false), (&p.guest, true)] {
            let l = listen(path)?;
            let state = p.state.clone();
            std::thread::spawn(move || {
                // SAFETY: plain call on our descriptor; a new one is owned at once.
                while let Ok(c) = sys::retry(|| sys::own(unsafe { libc::accept4(l.as_raw_fd(), std::ptr::null_mut(), std::ptr::null_mut(), libc::SOCK_CLOEXEC) })) {
                    let state = state.clone();
                    std::thread::spawn(move || program(&state, guest, Arc::new(c)));
                }
            });
        }
        Ok(p)
    }

    /// Ends every connection, as a machine does that is reset (1) or saved (2).
    #[allow(dead_code)]
    pub fn cut(&self, why: u8) {
        let mut s = self.state.lock().unwrap();
        s.epoch += 1;
        s.publish();
        for t in &s.taken {
            let _ = sys::send_pieces(t.lease.as_fd(), &[&[why]]);
        }
    }
}

fn listen(path: &Path) -> io::Result<OwnedFd> {
    let _ = std::fs::remove_file(path);
    let (a, n) = sys::unix_address(path)?;
    // SAFETY: plain call.
    let s = sys::own(unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC, 0) })?;
    // SAFETY: a valid address of the length given.
    sys::check(unsafe { libc::bind(s.as_raw_fd(), (&raw const a).cast(), n) })?;
    // SAFETY: our own bound socket.
    sys::check(unsafe { libc::listen(s.as_raw_fd(), 64) })?;
    Ok(s)
}

fn hung_up(s: &impl AsRawFd) -> bool {
    let mut f = [libc::pollfd { fd: s.as_raw_fd(), events: 0, revents: 0 }];
    sys::poll(&mut f, Deadline::after(Some(std::time::Duration::ZERO))).unwrap_or(false)
}

impl State {
    fn publish(&self) {
        // SAFETY: the first page of the mapping beside it.
        let page = unsafe { Region::new(self.map.as_ptr(), PAGE) };
        page.store(EPOCH_AT, self.epoch);
        page.store(MAGIC_AT, MAGIC);
    }

    /// The first gap that is large enough, and a doorbell.
    fn place(&mut self, a: &Ask) -> Option<(Grant, u64)> {
        self.taken.retain(|t| !(hung_up(&t.lease) && hung_up(&t.hold)));
        self.taken.sort_by_key(|t| t.grant.at);
        let bell = (0..self.bells.len() as u32).find(|b| self.taken.iter().all(|t| t.grant.bell != *b))?;
        let len = Layout::new(a.ring, a.buffers)?.len() as u64;
        let mut at = PAGE as u64;
        for t in &self.taken {
            if t.grant.at - at >= len {
                break;
            }
            at = t.grant.at + t.len;
        }
        let fits = at + len <= self.map.len() as u64;
        fits.then_some((Grant { at, ring: a.ring, buffers: a.buffers, bell, epoch: self.epoch }, len))
    }

    fn connect(&mut self, guest: bool, a: &Ask, from: &OwnedFd) -> io::Result<Option<(Refusal, String)>> {
        self.services.retain(|s| !hung_up(&*s.sock));
        let to = self.services.iter().find(|s| s.guest != guest && s.name == a.service).map(|s| s.sock.clone());
        let Some(to) = to else { return Ok(Some((Refusal::NoService, format!("no program offers `{}`", a.service)))) };
        let Some((grant, len)) = self.place(a) else { return Ok(Some((Refusal::NoMemory, "the memory is used up".into()))) };
        // SAFETY: inside the mapping beside it.
        let region = unsafe { Region::new(self.map.as_ptr().add(grant.at as usize), len as usize) };
        region.copy_in(0, &[0; CONTROL_LEN]);
        let bell = &self.bells[grant.bell as usize];
        let _ = sys::read(bell.as_fd(), &mut [0; 8]);
        let (ours, theirs) = UnixStream::pair()?;
        let ((lease, a_lease), (hold, a_hold)) = (UnixStream::pair()?, UnixStream::pair()?);
        let give = |sock: &OwnedFd, m: Message, stream: &UnixStream, last: &UnixStream| sys::send(sock.as_fd(), &m.encode(), &[stream.as_fd(), self.memory.as_fd(), bell.as_fd(), last.as_fd()]);
        let (mine, other) = if guest { (&a_hold, &a_lease) } else { (&a_lease, &a_hold) };
        give(&to, Message::Offer(grant), &theirs, other)?;
        give(from, Message::Granted(grant), &ours, mine)?;
        self.taken.push(Taken { grant, len, lease, hold });
        Ok(None)
    }

    fn entries(&self) -> Vec<Entry> {
        let services = self.services.iter().map(|s| Entry::Service { guest: s.guest, name: s.name.clone(), pid: 0 });
        let conns = self.taken.iter().map(|t| Entry::Connection { id: t.grant.bell, service: "pair".into(), from_guest: false, path: PathTaken::Unknown, pid: 0, seconds: 0 });
        services.chain(conns).collect()
    }
}

/// Answers one program until it goes.
fn program(state: &Mutex<State>, guest: bool, sock: Arc<OwnedFd>) {
    let mut b = vec![0; MAX_MESSAGE];
    loop {
        let n = sys::receive(sock.as_fd(), &mut b, &mut Vec::new()).unwrap_or(0);
        let mut s = state.lock().unwrap();
        if n == 0 {
            return s.services.retain(|x| !Arc::ptr_eq(&x.sock, &sock));
        }
        let answer = match Message::decode(&b[..n]) {
            Ok(Message::Connect(a)) => match s.connect(guest, &a, &sock) {
                Ok(None) => continue,
                Ok(Some((r, why))) => Message::Refused(r, why),
                Err(e) => Message::Refused(Refusal::Full, e.to_string()),
            },
            Ok(Message::Listen { service }) => {
                s.services.retain(|x| !hung_up(&*x.sock));
                if s.services.iter().any(|x| x.guest == guest && x.name == service) {
                    Message::Refused(Refusal::NameTaken, format!("another program offers `{service}` already"))
                } else {
                    s.services.push(Service { guest, name: service, sock: sock.clone() });
                    Message::Listening
                }
            }
            Ok(Message::List) => Message::Entries(s.entries()),
            _ => Message::Refused(Refusal::Malformed, "that is no request".into()),
        };
        let _ = sys::send(sock.as_fd(), &answer.encode(), &[]);
    }
}

#[allow(dead_code)]
fn main() -> io::Result<()> {
    let Some(folder) = std::env::args_os().nth(1) else {
        eprintln!("usage: pair FOLDER");
        std::process::exit(2)
    };
    let p = Pair::start(Path::new(&folder), 64 << 20)?;
    println!("host side: {}\nguest side: OXY_LINK_SOCKET={}", p.host.display(), p.guest.display());
    loop {
        std::thread::park();
    }
}
