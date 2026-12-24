// SPDX-License-Identifier: MIT
//! A connection between two programs: messages, buffers that are filled and read in place, and
//! calls, over shared memory or, where that cannot be used, over the stream under it.

use std::collections::VecDeque;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::{Acquire, Relaxed, Release}};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::blocks::Blocks;
use crate::error::{Error, Result, Who};
use crate::floor::Floor;
use crate::layout::{EPOCH_AT, Layout, PAGE, Side};
use crate::mem::{Region, Shared};
use crate::park::Park;
use crate::ring::{Broken, Consumer, GiveBack, HEADER, Header, Producer, max_record, must_wake, sleep_unless};
use crate::sys::{self, Deadline, Mapping};
use crate::wire::{PathTaken, cut};

const KIND_BYTES: u8 = 1;
const KIND_BUFFER: u8 = 2;
const KIND_CALL: u8 = 3;
const KIND_REPLY: u8 = 4;
const KIND_CLOSE: u8 = 5;
/// More of this message follows.
const FLAG_MORE: u8 = 1;
/// A reply that is an error.
const FLAG_ERROR: u8 = 2;

/// Longest name of a method.
pub const MAX_METHOD: usize = 64;
/// Longest message, and most bytes of messages kept while another kind is waited for.
pub const DEFAULT_MAX_MESSAGE: usize = 64 << 20;
const MAX_KEPT: usize = 1024;
/// Bytes of one record on the stream.
const STREAM_RECORD: usize = 128 << 10;
/// Bytes on the stream beside a shared memory: look again, and I am done.
const WAKE: u8 = 1;
const DONE: u8 = 2;
/// Most of an error's words that are kept.
const MAX_WORDS: usize = 4096;

/// Reasons the broker of the host gives on a connection's lease.
pub const CUT_RESET: u8 = 1;
pub const CUT_SAVED: u8 = 2;
pub const CUT_STOPPED: u8 = 3;

/// How a connection behaves; the same on both sides.
#[derive(Debug, Clone)]
pub struct Options {
    /// Bytes of the ring of messages in each direction, a power of two.
    pub ring: u32,
    /// Bytes for buffers on each side. Left out, 4 MiB or what the link's memory has room for.
    pub buffers: Option<u64>,
    /// Longest message this side takes.
    pub max_message: usize,
    /// How long a receiver looks again and again before it sleeps. Zero sleeps at once.
    pub spin: Duration,
    /// How long connecting may take.
    pub connect_timeout: Duration,
    /// Use the stream even where shared memory works.
    pub force_vsock: bool,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            ring: crate::layout::DEFAULT_RING,
            buffers: None,
            max_message: DEFAULT_MAX_MESSAGE,
            // With one CPU the other side cannot run while this one looks.
            spin: if sys::cpus() > 1 { Duration::from_micros(50) } else { Duration::ZERO },
            connect_timeout: Duration::from_secs(10),
            force_vsock: std::env::var_os("OXY_LINK_PATH").is_some_and(|v| v == "vsock"),
        }
    }
}

/// Numbers of one connection since it began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub path: PathTaken,
    pub sent: u64,
    pub received: u64,
    pub sent_bytes: u64,
    pub received_bytes: u64,
    /// Times this side slept, and times it woke the other.
    pub sleeps: u64,
    pub wakes: u64,
}

#[derive(Default)]
struct Counters {
    sent: AtomicU64,
    received: AtomicU64,
    sent_bytes: AtomicU64,
    received_bytes: AtomicU64,
    sleeps: AtomicU64,
    wakes: AtomicU64,
}

/// How the guest rings: a store to the device, or an eventfd where both sides are one computer.
pub(crate) enum Bell {
    Mmio(Mapping, usize),
    Event(OwnedFd),
}

/// The shared memory of one connection.
pub(crate) struct Memory {
    pub map: Mapping,
    pub layout: Layout,
    /// The broker's page, for its epoch, and the epoch the connection was made in.
    pub page: Mapping,
    pub epoch: u64,
}

pub(crate) struct Parts {
    pub side: Side,
    pub stream: OwnedFd,
    /// None: everything goes over the stream.
    pub memory: Option<Memory>,
    /// Rung by the guest, waited for by the host.
    pub ringing: Option<OwnedFd>,
    /// Rung by this side when it is the guest.
    pub bell: Option<Bell>,
    /// On the host: the broker says there why it ended a connection, and learns that this
    /// program is gone.
    pub lease: Option<OwnedFd>,
    /// In a guest: open for as long as the memory is mapped, which the broker watches.
    pub hold: Option<OwnedFd>,
    pub service: String,
}

struct Rings {
    _map: Mapping,
    m: Region,
    layout: Layout,
    page: Region,
    _page: Mapping,
    epoch: u64,
}

enum Tx {
    Ring(Producer),
    Stream,
}

enum Source {
    Ring(Consumer),
    /// Bytes read ahead from the stream, and how many were used.
    Stream { ahead: Vec<u8>, used: usize },
}

/// A message being put together from its records.
struct Partial {
    first: Header,
    bytes: Vec<u8>,
}

/// A received buffer before somebody has it. It names no connection: the connection keeps it.
enum Arrived {
    Shared(usize, usize),
    Heap(Box<[u64]>, usize),
}

impl Arrived {
    fn len(&self) -> usize {
        match self {
            Arrived::Shared(_, n) | Arrived::Heap(_, n) => *n,
        }
    }
}

enum Kept {
    Bytes(Vec<u8>),
    Buffer(Arrived),
}

/// The bytes of an answer, or the words of an error.
type Answer = std::result::Result<Vec<u8>, String>;

struct Rx {
    from: Source,
    partial: Option<Partial>,
    /// Storage of finished messages, used again for the next.
    spare: Vec<u8>,
    messages: VecDeque<Kept>,
    calls: VecDeque<(u64, u16, Vec<u8>)>,
    kept_bytes: usize,
    /// Calls that wait for their answer.
    asked: Vec<(u64, Option<Answer>)>,
    /// Calls whose caller went away; their answers may still come.
    given_up: usize,
}

impl Rx {
    fn kept(&self) -> usize {
        self.messages.len() + self.calls.len()
    }
}

struct Own {
    blocks: Blocks,
    returned: GiveBack,
}

/// A message on its way, which can take more than one call. It has the floor from its first
/// record to its last.
pub(crate) struct Out {
    h: Header,
    /// Size of the buffer it hands over.
    handed: usize,
    at: usize,
    /// Bytes of the current record that are on the stream.
    written: usize,
    floor: bool,
}

impl Out {
    fn new(h: Header, handed: usize) -> Out {
        Out { h, handed, at: 0, written: 0, floor: false }
    }

    /// The other side has a part of it.
    fn begun(&self) -> bool {
        self.floor && self.at + self.written > 0
    }
}

struct Inner {
    side: Side,
    service: String,
    rings: Option<Rings>,
    stream: OwnedFd,
    ringing: Option<OwnedFd>,
    bell: Option<Bell>,
    lease: Option<OwnedFd>,
    _hold: Option<OwnedFd>,
    /// Whose message goes out now.
    floor: Floor,
    tx: Mutex<Tx>,
    /// Answers that did not go out in their time.
    owed: Mutex<VecDeque<(Out, Vec<u8>)>>,
    rx: Mutex<Rx>,
    own: Mutex<Option<Own>>,
    give: Mutex<Option<GiveBack>>,
    park: Park,
    ended: AtomicBool,
    /// Rung once at the end, for a thread that waits for room in the stream.
    end_bell: Option<OwnedFd>,
    /// Who ended it and why. A closing record that is read later has the better words for a
    /// program that is only known to be gone.
    end: Mutex<Option<(Who, String)>>,
    closing: AtomicBool,
    next_call: AtomicU64,
    max_message: usize,
    max_spin: u32,
    /// Microseconds the next wait looks before it sleeps.
    spin: AtomicU32,
    n: Counters,
}

/// One connection. Clones are the same connection; it ends when it is closed, when the last
/// clone and buffer are gone, or when the other side or the machine ends it.
///
/// Every method may be called from several threads.
#[derive(Clone)]
pub struct Connection(Arc<Inner>, #[allow(dead_code)] Arc<Closer>);

/// Closes the connection when the last [`Connection`] goes, whoever still holds a buffer.
struct Closer(std::sync::Weak<Inner>);

impl Drop for Closer {
    fn drop(&mut self) {
        if let Some(c) = self.0.upgrade() {
            c.close("the program let go of it");
        }
    }
}

/// What [`Connection::recv`] gives.
#[derive(Debug)]
pub enum Message {
    Bytes(Vec<u8>),
    /// Data in the other side's part of the shared memory. It goes back when it is dropped.
    Buffer(Buffer),
}

/// What [`Connection::recv_into`] gives: the bytes are in the caller's vector.
#[derive(Debug)]
pub enum Received {
    Bytes,
    Buffer(Buffer),
}

enum Place {
    /// Offset in this side's buffers.
    Mine(usize),
    /// Offset in the other side's buffers.
    Theirs(usize),
    Heap(#[allow(dead_code)] Box<[u64]>),
    /// Handed over.
    Gone,
}

/// A piece of shared memory (or of plain memory on the stream path) that is written or read in
/// place.
///
/// The other side can reach the same bytes. It may change a received buffer while it is read, so
/// what must be trusted is copied out first and checked in the copy. A buffer that was sent
/// belongs to the receiver; the sender cannot reach it any more through this interface.
pub struct Buffer {
    conn: Arc<Inner>,
    place: Place,
    ptr: *mut u8,
    len: usize,
}

// SAFETY: a range of a mapping `conn` keeps alive, or of a box the buffer owns.
unsafe impl Send for Buffer {}
// SAFETY: shared access goes through raw pointers and copies only.
unsafe impl Sync for Buffer {}

impl std::fmt::Debug for Buffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Buffer({} bytes)", self.len)
    }
}

impl Buffer {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The first byte; aligned to a cache line in shared memory and to 8 bytes elsewhere.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }

    /// The bytes in place.
    ///
    /// # Safety
    /// The other side must not write to a received buffer while the slice lives. An honest one
    /// does not; use [`Buffer::read`] when that is not enough.
    pub unsafe fn as_slice(&self) -> &[u8] {
        // SAFETY: the range is valid while the buffer lives; the caller answers for the rest.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// The bytes in place, to fill before sending.
    ///
    /// # Safety
    /// As for [`Buffer::as_slice`]: nobody else may touch the bytes while the slice lives.
    pub unsafe fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: as above.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }

    fn range(&self, at: usize, n: usize) {
        assert!(at <= self.len && n <= self.len - at, "{n} bytes at {at} of a buffer of {}", self.len);
    }

    pub fn write(&mut self, at: usize, data: &[u8]) {
        self.range(at, data.len());
        // SAFETY: inside the buffer, just checked.
        unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(at), data.len()) };
    }

    pub fn read(&self, at: usize, out: &mut [u8]) {
        self.range(at, out.len());
        // SAFETY: inside the buffer, just checked.
        unsafe { std::ptr::copy_nonoverlapping(self.ptr.add(at), out.as_mut_ptr(), out.len()) };
    }

    pub fn to_vec(&self) -> Vec<u8> {
        let mut v = vec![0; self.len];
        self.read(0, &mut v);
        v
    }

    /// Send only the first `len` bytes.
    pub fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }

    fn heap(conn: &Arc<Inner>, mut b: Box<[u64]>, len: usize) -> Buffer {
        Buffer { conn: conn.clone(), ptr: b.as_mut_ptr().cast(), place: Place::Heap(b), len }
    }
}

impl Drop for Buffer {
    fn drop(&mut self) {
        match self.place {
            Place::Mine(at) => {
                if let Some(o) = self.conn.own.lock().unwrap().as_mut() {
                    o.blocks.free(at);
                }
                self.conn.park.stir();
            }
            Place::Theirs(_) if self.conn.cut() => {}
            Place::Theirs(at) => {
                let r = match (self.conn.give.lock().unwrap().as_mut(), &self.conn.rings) {
                    (Some(g), Some(r)) => g.push(&r.m, at as u64),
                    _ => Ok(()),
                };
                match r {
                    Ok(()) => self.conn.wake(),
                    Err(b) => drop(self.conn.broken(b)),
                }
            }
            Place::Heap(_) | Place::Gone => {}
        }
    }
}

/// Words of the other side, which may end up on a terminal.
fn words(b: &[u8], most: usize) -> String {
    String::from_utf8_lossy(b).chars().map(|c| if c.is_control() { ' ' } else { c }).take(most).collect()
}

/// What a receiver looks for.
#[derive(Clone, Copy, PartialEq)]
enum Want {
    Message,
    Call,
    Reply(u64),
}

enum Got {
    Bytes,
    Buffer(Buffer),
    Call(u64, u16),
    Reply(std::result::Result<(), String>),
}

impl Inner {
    fn end(&self, by: Who, why: impl Into<String>) {
        self.end.lock().unwrap().get_or_insert_with(|| (by, why.into()));
        self.tell_the_end();
    }

    /// The other program closed the connection itself and says why.
    fn end_said(&self, why: String) {
        let mut e = self.end.lock().unwrap();
        if e.as_ref().is_none_or(|(by, _)| *by == Who::Peer) {
            *e = Some((Who::Peer, why));
        }
        drop(e);
        self.tell_the_end();
    }

    /// Wakes every thread of this program that waits for anything of the connection.
    fn tell_the_end(&self) {
        self.ended.store(true, Release);
        if let Some(b) = &self.end_bell {
            let _ = sys::ring(b.as_fd());
        }
        self.park.stir();
        self.floor.stir();
    }

    fn is_over(&self) -> bool {
        self.ended.load(Acquire)
    }

    fn over(&self) -> Option<Error> {
        if !self.is_over() {
            return None;
        }
        self.end.lock().unwrap().as_ref().map(|(by, why)| Error::Ended { by: *by, why: why.clone() })
    }

    /// For the guest: whether every connection was ended since this one began. The memory may be
    /// another one by now. On the host the broker says so on the lease, and nobody gets the
    /// region while this program has it; the page is only as true as the guest.
    fn cut(&self) -> bool {
        self.lease.is_none() && self.rings.as_ref().is_some_and(|r| r.page.load(EPOCH_AT) != r.epoch)
    }

    /// Whether anything may still be sent. This costs no system call, so a side that only sends
    /// learns here that the other one is done.
    fn still_on(&self) -> Result<()> {
        if let Some(e) = self.over() {
            return Err(e);
        }
        if self.cut() {
            return Err(self.cut_off());
        }
        if self.rings.as_ref().is_some_and(|r| r.m.load(r.layout.over(self.side.other())) != 0) {
            let (by, why) = self.autopsy();
            self.end(by, why);
            return self.over().map_or(Ok(()), Err);
        }
        Ok(())
    }

    fn cut_off(&self) -> Error {
        let (by, why) = self.autopsy();
        self.end(by, why);
        self.hang_up();
        self.over().unwrap_or(Error::Timeout)
    }

    fn broken(&self, b: Broken) -> Error {
        if self.cut() {
            return self.cut_off();
        }
        self.end(Who::Peer, format!("the {} broke the rules of the shared memory: {}", self.side.other().name(), b.0));
        self.hang_up();
        self.over().unwrap_or(Error::Timeout)
    }

    /// Tells the other side that this one is done. In a guest the stream stays open for as long
    /// as the memory is mapped: its end gives the region to somebody else.
    fn hang_up(&self) {
        let Some(r) = &self.rings else { return sys::shutdown(self.stream.as_fd(), libc::SHUT_WR) };
        if self.cut() {
            return;
        }
        r.m.store(r.layout.over(self.side), 1);
        match self.side {
            Side::Host => sys::shutdown(self.stream.as_fd(), libc::SHUT_WR),
            Side::Guest => drop(sys::send_pieces(self.stream.as_fd(), &[&[DONE]])),
        }
    }

    /// Wakes the other side if it sleeps, after something was published.
    #[inline]
    fn wake(&self) {
        let Some(r) = &self.rings else { return };
        if !must_wake(&r.m, r.layout.asleep(self.side.other())) {
            return;
        }
        self.n.wakes.fetch_add(1, Relaxed);
        match &self.bell {
            // SAFETY: a word of the doorbell page, mapped for as long as the connection.
            Some(Bell::Mmio(m, at)) => unsafe { m.as_ptr().add(*at).cast::<u32>().write_volatile(1) },
            Some(Bell::Event(e)) => drop(sys::ring(e.as_fd())),
            // When the stream is full of wake-ups, the ones in it wake the other side.
            None => drop(sys::send_pieces(self.stream.as_fd(), &[&[WAKE]])),
        }
    }

    /// Why the connection ended when only its end is known.
    fn autopsy(&self) -> (Who, String) {
        if let Some(l) = &self.lease {
            // A process that dies closes one after the other.
            let why = match sys::wait_readable(l.as_fd(), Deadline::after(Some(Duration::from_millis(20)))) {
                Ok(true) => Some(sys::peek_byte(l.as_fd()).unwrap_or(CUT_STOPPED)),
                _ => None,
            };
            match why {
                Some(CUT_RESET) => return (Who::Machine, "the guest was reset".into()),
                Some(CUT_SAVED) => return (Who::Machine, "the machine was saved or snapshotted".into()),
                Some(_) => return (Who::Machine, "the machine stopped".into()),
                None => {}
            }
        } else if self.cut() {
            return (Who::Machine, "the machine was saved, snapshotted or restored".into());
        }
        (Who::Peer, format!("the program on the {} is gone", self.side.other().name()))
    }

    /// Waits for the descriptors and takes the wake-ups.
    fn poll(&self, until: Deadline) -> Result<()> {
        let mut fds = [sys::readable(self.stream.as_fd()); 4];
        fds[1].fd = self.ringing.as_ref().map_or(-1, |f| f.as_raw_fd());
        fds[2].fd = self.lease.as_ref().map_or(-1, |f| f.as_raw_fd());
        fds[3] = sys::readable(self.park.nudge());
        self.n.sleeps.fetch_add(1, Relaxed);
        if !sys::poll(&mut fds, until)? {
            return Ok(());
        }
        if let Some(r) = self.ringing.as_ref().filter(|_| fds[1].revents != 0) {
            let _ = sys::read(r.as_fd(), &mut [0; 8]);
        }
        if fds[3].revents != 0 {
            let _ = sys::read(self.park.nudge(), &mut [0; 8]);
        }
        let mut gone = fds[2].revents != 0;
        if fds[0].revents != 0 && self.rings.is_some() {
            let mut b = [0; 64];
            gone |= match sys::read(self.stream.as_fd(), &mut b) {
                Ok(n) => n == 0 || b[..n].contains(&DONE),
                Err(e) => e.kind() != std::io::ErrorKind::WouldBlock,
            };
        }
        if gone {
            let (by, why) = self.autopsy();
            self.end(by, why);
        }
        Ok(())
    }

    /// Looks until `look` finds something: at once, again for a short while, then asleep.
    fn wait<T>(&self, until: Deadline, mut look: impl FnMut() -> Result<Option<T>>) -> Result<T> {
        if let Some(t) = look()? {
            return Ok(t);
        }
        let spin = self.spin.load(Relaxed);
        if spin > 0 && self.rings.is_some() {
            let start = Instant::now();
            let limit = Duration::from_micros(spin as u64);
            loop {
                for _ in 0..16 {
                    std::hint::spin_loop();
                    if let Some(t) = look()? {
                        return Ok(t);
                    }
                }
                if start.elapsed() > limit || self.is_over() || until.passed() {
                    break;
                }
            }
        }
        let slept = Instant::now();
        // An error counts as something found, so that nobody sleeps on it.
        let mut look = || look().transpose();
        loop {
            let turn = self.park.turn();
            // Read before the last look: what came before the end is still delivered.
            let over = self.is_over();
            let last = over || until.passed();
            let mut waited = Ok(());
            let mut sleep = || waited = self.park.wait(turn, until, || self.poll(until));
            let found = match &self.rings {
                _ if last => look(),
                Some(r) => sleep_unless(&r.m, r.layout.asleep(self.side), &mut look, sleep),
                None => {
                    let found = look();
                    if found.is_none() {
                        sleep();
                    }
                    found
                }
            };
            if let Some(r) = found {
                // A sleep that was short would have been cheaper as a longer look.
                let short = slept.elapsed() < Duration::from_micros(2 * self.max_spin as u64);
                self.spin.store(if short { self.max_spin } else { spin / 2 }, Relaxed);
                return r;
            }
            if last {
                return Err(self.over().filter(|_| over).unwrap_or(Error::Timeout));
            }
            waited?;
        }
    }

    fn max_record(&self) -> usize {
        self.rings.as_ref().map_or(STREAM_RECORD, |r| max_record(r.layout.ring_size()))
    }

    /// Sends one message. Nothing was sent when this says that the time is up; a message cut
    /// off in the middle ends the connection.
    fn send(&self, h: Header, parts: [&[u8]; 2], until: Deadline) -> Result<()> {
        let mut o = Out::new(h, 0);
        self.carry(&mut o, parts, until).map_err(|e| self.give_up(&mut o, e))
    }

    /// Sends what is left of a message, as as many records as it takes. After a timeout it goes
    /// on where it was, or [`Inner::give_up`] leaves it.
    fn carry(&self, o: &mut Out, parts: [&[u8]; 2], until: Deadline) -> Result<()> {
        self.still_on()?;
        if !o.floor {
            self.take_floor(until)?;
            o.floor = true;
            self.still_on()?;
        }
        let total = parts[0].len() + parts[1].len();
        let most = self.max_record();
        let mut tx = self.tx.lock().unwrap();
        loop {
            let (at, n) = (o.at, (total - o.at).min(most));
            let cut = |from: usize, p: &'_ [u8]| -> std::ops::Range<usize> { at.saturating_sub(from).min(p.len())..(at + n).saturating_sub(from).min(p.len()) };
            let two = [&parts[0][cut(0, parts[0])], &parts[1][cut(parts[0].len(), parts[1])]];
            let more = if at + n < total { FLAG_MORE } else { 0 };
            let head = Header { len: n as u32, flags: o.h.flags | more, ..o.h };
            match &mut *tx {
                Tx::Ring(p) => {
                    let m = &self.rings.as_ref().expect("a ring has its memory").m;
                    self.wait(until, || Ok(p.push(m, &head, two).map_err(|b| self.broken(b))?.then_some(())))?;
                    self.wake();
                }
                Tx::Stream => self.write(&head, two, &mut o.written, until)?,
            }
            (o.at, o.written) = (at + n, 0);
            if o.at >= total {
                break;
            }
        }
        drop(tx);
        o.floor = false;
        self.floor.leave();
        let handed = if o.h.kind == KIND_BUFFER && self.rings.is_some() { o.handed } else { total };
        self.n.sent.fetch_add(1, Relaxed);
        self.n.sent_bytes.fetch_add(handed as u64, Relaxed);
        Ok(())
    }

    /// Leaves a message that did not go out, and says what that means for whoever sent it.
    fn give_up(&self, o: &mut Out, e: Error) -> Error {
        if !o.floor {
            return e;
        }
        let begun = o.begun();
        if begun {
            self.end(Who::Here, "a message could not be finished in time");
            self.hang_up();
        }
        o.floor = false;
        self.floor.leave();
        if begun { self.over().unwrap_or(e) } else { e }
    }

    /// Waits until no other message is on its way. One whose sender left it half out is carried
    /// on by whoever comes next.
    fn take_floor(&self, until: Deadline) -> Result<()> {
        let half = || self.owed.lock().unwrap().iter().any(|(o, _)| o.floor);
        loop {
            if self.floor.take(until, || self.is_over() || half()) {
                return Ok(());
            }
            if let Some(e) = self.over() {
                return Err(e);
            }
            if !self.pay(until, true)? && until.passed() {
                return Err(Error::Timeout);
            }
        }
    }

    /// Sends one of the answers that are late, or only one that is half out; false when there
    /// is none.
    fn pay(&self, until: Deadline, half: bool) -> Result<bool> {
        let next = {
            let mut owed = self.owed.lock().unwrap();
            let i = owed.iter().position(|(o, _)| o.floor || !half);
            i.and_then(|i| owed.remove(i))
        };
        let Some((o, bytes)) = next else { return Ok(false) };
        self.deliver(o, bytes, until).map(|()| true)
    }

    /// Sends an answer, or keeps it for [`Inner::pay`] when its time is up: the other side
    /// waits for it and would never hear.
    fn deliver(&self, mut o: Out, bytes: Vec<u8>, until: Deadline) -> Result<()> {
        let r = self.carry(&mut o, [&bytes, &[]], until);
        self.settle(o, r, || bytes)
    }

    fn settle(&self, mut o: Out, r: Result<()>, bytes: impl FnOnce() -> Vec<u8>) -> Result<()> {
        match r {
            Err(Error::Timeout) => {
                if !o.begun() {
                    self.give_up(&mut o, Error::Timeout);
                }
                self.owed.lock().unwrap().push_front((o, bytes()));
                self.floor.stir();
                Err(Error::Timeout)
            }
            Err(e) => Err(self.give_up(&mut o, e)),
            Ok(()) => Ok(()),
        }
    }

    /// Writes a record from byte `done` of it on.
    fn write(&self, h: &Header, parts: [&[u8]; 2], done: &mut usize, until: Deadline) -> Result<()> {
        let head = h.encode();
        let all: [&[u8]; 3] = [&head, parts[0], parts[1]];
        let total: usize = all.iter().map(|p| p.len()).sum();
        while *done < total {
            let mut skip = *done;
            let left = all.map(|p| {
                let n = skip.min(p.len());
                skip -= n;
                &p[n..]
            });
            match sys::send_pieces(self.stream.as_fd(), &left) {
                Ok(n) => *done += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    let over = self.end_bell.as_ref().map_or(-1, |b| b.as_raw_fd());
                    let mut fds = [libc::pollfd { fd: self.stream.as_raw_fd(), events: libc::POLLOUT, revents: 0 }, libc::pollfd { fd: over, events: libc::POLLIN, revents: 0 }];
                    if !sys::poll(&mut fds, until)? {
                        return Err(Error::Timeout);
                    }
                }
                Err(_) => {
                    let (by, why) = self.autopsy();
                    self.end(by, why);
                }
            }
            if let Some(e) = self.over() {
                return Err(e);
            }
        }
        Ok(())
    }

    /// The next record's header, if one is there whole.
    fn peek(&self, from: &mut Source) -> Result<Option<Header>> {
        match from {
            Source::Ring(c) => c.peek(&self.rings.as_ref().expect("a ring has its memory").m).map_err(|b| self.broken(b)),
            Source::Stream { ahead, used } => loop {
                let have = &ahead[*used..];
                let mut need = HEADER;
                if let Some(b) = have.first_chunk::<HEADER>() {
                    let h = Header::decode(b);
                    if h.len as usize > STREAM_RECORD {
                        return Err(self.broken(Broken("a record is longer than any may be")));
                    }
                    need += h.len as usize;
                    if have.len() >= need {
                        return Ok(Some(h));
                    }
                }
                if self.is_over() && self.end.lock().unwrap().as_ref().is_some_and(|(by, _)| *by != Who::Peer) {
                    return Ok(None);
                }
                if *used > 0 {
                    ahead.drain(..*used);
                    *used = 0;
                }
                let at = ahead.len();
                ahead.resize(need.max(at + (64 << 10)), 0);
                let r = sys::read(self.stream.as_fd(), &mut ahead[at..]);
                ahead.truncate(at + r.as_ref().map_or(0, |n| *n));
                match r {
                    Ok(0) => {
                        let (by, why) = self.autopsy();
                        self.end(by, why);
                        return Ok(None);
                    }
                    Ok(_) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => return Ok(None),
                    Err(_) => {
                        let (by, why) = self.autopsy();
                        self.end(by, why);
                        return Ok(None);
                    }
                }
            },
        }
    }

    /// Takes the record `h` that `peek` gave.
    fn take(&self, from: &mut Source, h: &Header, out: &mut Vec<u8>) {
        match from {
            Source::Ring(c) => {
                c.take(&self.rings.as_ref().expect("a ring has its memory").m, h, out);
                self.wake();
            }
            Source::Stream { ahead, used } => {
                let at = *used + HEADER;
                *used = at + h.len as usize;
                out.extend_from_slice(&ahead[at..*used]);
            }
        }
    }

    /// The buffer a finished message of that kind stands for.
    fn arrived(&self, first: &Header, body: &[u8]) -> Result<Arrived> {
        let Some(r) = &self.rings else {
            let mut b = vec![0u64; body.len().div_ceil(8)].into_boxed_slice();
            // SAFETY: the box has room for the body, rounded up to words.
            unsafe { std::ptr::copy_nonoverlapping(body.as_ptr(), b.as_mut_ptr().cast(), body.len()) };
            return Ok(Arrived::Heap(b, body.len()));
        };
        let size = r.layout.buffer_size();
        let len = body.try_into().ok().map(u64::from_le_bytes).and_then(|n| usize::try_from(n).ok());
        match (usize::try_from(first.arg).ok(), len) {
            (Some(at), Some(len)) if at <= size && len <= size - at && at % crate::blocks::GRAIN == 0 => Ok(Arrived::Shared(at, len)),
            _ => Err(self.broken(Broken("a buffer outside the shared memory"))),
        }
    }

    fn hand_out(self: &Arc<Self>, a: Arrived) -> Buffer {
        match (a, &self.rings) {
            (Arrived::Shared(at, len), Some(r)) => Buffer { conn: self.clone(), ptr: r.m.at(r.layout.buffers(self.side.other()) + at, len), place: Place::Theirs(at), len },
            (Arrived::Heap(b, len), _) => Buffer::heap(self, b, len),
            (Arrived::Shared(..), None) => unreachable!("a buffer of shared memory without the memory"),
        }
    }

    /// Reads records until what `want` says is complete; `out` then holds its bytes. Other
    /// messages are kept for whoever wants them.
    fn pull(self: &Arc<Self>, want: Want, out: &mut Vec<u8>) -> Result<Option<Got>> {
        let mut rx = self.rx.lock().unwrap();
        let rx = &mut *rx;
        match want {
            Want::Message => {
                if let Some(k) = rx.messages.pop_front() {
                    return Ok(Some(match k {
                        Kept::Bytes(b) => {
                            rx.kept_bytes -= b.len();
                            *out = b;
                            Got::Bytes
                        }
                        Kept::Buffer(b) => {
                            rx.kept_bytes -= b.len();
                            Got::Buffer(self.hand_out(b))
                        }
                    }));
                }
            }
            Want::Call => {
                if let Some((id, method, b)) = rx.calls.pop_front() {
                    rx.kept_bytes -= b.len();
                    *out = b;
                    return Ok(Some(Got::Call(id, method)));
                }
            }
            Want::Reply(id) => {
                if let Some(i) = rx.asked.iter().position(|a| a.0 == id && a.1.is_some()) {
                    return Ok(rx.asked.swap_remove(i).1.map(|r| {
                        Got::Reply(r.map(|b| {
                            *out = b;
                        }))
                    }));
                }
            }
        }
        loop {
            let Some(h) = self.peek(&mut rx.from)? else { return Ok(None) };
            if h.kind == KIND_CLOSE {
                let mut why = Vec::new();
                self.take(&mut rx.from, &h, &mut why);
                let text = words(&why, 300);
                self.end_said(format!("the program on the {} closed it: {text}", self.side.other().name()));
                return Ok(None);
            }
            let own = matches!((want, h.kind), (Want::Message, KIND_BYTES | KIND_BUFFER) | (Want::Call, KIND_CALL)) || matches!(want, Want::Reply(id) if h.kind == KIND_REPLY && h.arg == id);
            if !own && (rx.kept() >= MAX_KEPT || rx.kept_bytes >= self.max_message) && h.kind != KIND_REPLY {
                return Err(Error::Unread(rx.kept()));
            }
            // The common case touches the caller's memory only.
            if own && h.kind == KIND_BYTES && h.flags & FLAG_MORE == 0 && rx.partial.is_none() {
                if h.len as usize > self.max_message {
                    return Err(self.broken(Broken("a message is longer than this side takes")));
                }
                out.clear();
                self.take(&mut rx.from, &h, out);
                self.count(out.len());
                return Ok(Some(Got::Bytes));
            }
            let p = rx.partial.get_or_insert_with(|| {
                let mut bytes = std::mem::take(&mut rx.spare);
                bytes.clear();
                Partial { first: h, bytes }
            });
            if (p.first.kind, p.first.arg, p.first.extra) != (h.kind, h.arg, h.extra) || !(KIND_BYTES..=KIND_REPLY).contains(&h.kind) {
                return Err(self.broken(Broken("a record that belongs to no message")));
            }
            // Without an end these would keep a receiver here past its time.
            if h.len == 0 && h.flags & FLAG_MORE != 0 {
                return Err(self.broken(Broken("a part of a message with nothing in it")));
            }
            if h.len as usize > self.max_message.saturating_sub(p.bytes.len()) {
                return Err(self.broken(Broken("a message is longer than this side takes")));
            }
            self.take(&mut rx.from, &h, &mut p.bytes);
            if h.flags & FLAG_MORE != 0 {
                continue;
            }
            let Some(Partial { first, mut bytes }) = rx.partial.take() else { continue };
            if first.kind != KIND_BUFFER {
                self.count(bytes.len());
            }
            let failed = h.flags & FLAG_ERROR != 0;
            match first.kind {
                KIND_BYTES if own => {
                    std::mem::swap(out, &mut bytes);
                    rx.spare = bytes;
                    return Ok(Some(Got::Bytes));
                }
                KIND_BYTES => {
                    rx.kept_bytes += bytes.len();
                    rx.messages.push_back(Kept::Bytes(bytes));
                }
                KIND_BUFFER => {
                    let b = self.arrived(&first, &bytes)?;
                    self.count(b.len());
                    rx.spare = bytes;
                    if own {
                        return Ok(Some(Got::Buffer(self.hand_out(b))));
                    }
                    rx.kept_bytes += b.len();
                    rx.messages.push_back(Kept::Buffer(b));
                }
                KIND_CALL => {
                    let named = bytes.get(..first.extra as usize).is_some_and(|m| m.len() <= MAX_METHOD && std::str::from_utf8(m).is_ok());
                    if !named {
                        return Err(self.broken(Broken("a call without a method")));
                    }
                    if own {
                        std::mem::swap(out, &mut bytes);
                        rx.spare = bytes;
                        return Ok(Some(Got::Call(first.arg, first.extra)));
                    }
                    rx.kept_bytes += bytes.len();
                    rx.calls.push_back((first.arg, first.extra, bytes));
                }
                _ => {
                    let Some(i) = rx.asked.iter().position(|a| a.0 == first.arg && a.1.is_none()) else {
                        if rx.given_up == 0 {
                            return Err(self.broken(Broken("an answer nobody asked for")));
                        }
                        rx.given_up -= 1;
                        rx.spare = bytes;
                        continue;
                    };
                    let text = |b: &[u8]| words(b, MAX_WORDS);
                    if own {
                        rx.asked.swap_remove(i);
                        if failed {
                            return Ok(Some(Got::Reply(Err(text(&bytes)))));
                        }
                        std::mem::swap(out, &mut bytes);
                        rx.spare = bytes;
                        return Ok(Some(Got::Reply(Ok(()))));
                    }
                    rx.asked[i].1 = Some(if failed { Err(text(&bytes)) } else { Ok(bytes) });
                }
            }
            // Another thread of this program may wait for what was just kept.
            self.park.stir();
        }
    }

    fn count(&self, n: usize) {
        self.n.received.fetch_add(1, Relaxed);
        self.n.received_bytes.fetch_add(n as u64, Relaxed);
    }

    fn close(&self, why: &str) {
        if self.closing.swap(true, Relaxed) {
            return;
        }
        if !self.is_over() {
            let why = cut(why, 300);
            let h = Header { len: why.len() as u32, kind: KIND_CLOSE, ..Default::default() };
            // A message that is half out has the floor; the other side learns the end without words.
            if self.floor.try_take() {
                match (&mut *self.tx.lock().unwrap(), &self.rings) {
                    (Tx::Ring(p), Some(r)) => drop(p.push(&r.m, &h, [why, &[]])),
                    _ => drop(self.write(&h, [why, &[]], &mut 0, Deadline::after(Some(Duration::ZERO)))),
                }
                self.floor.leave();
            }
            self.end(Who::Here, "this program closed it");
            self.wake();
        }
        self.hang_up();
    }
}

impl Connection {
    pub(crate) fn new(p: Parts, o: &Options) -> Result<Connection> {
        sys::set_nonblocking(p.stream.as_fd(), true)?;
        let rings = p.memory.map(|m| {
            // SAFETY: both mappings live in the same value as the regions over them.
            let (region, page) = unsafe { (Region::new(m.map.as_ptr(), m.map.len()), Region::new(m.page.as_ptr(), PAGE)) };
            Rings { m: region, _map: m.map, layout: m.layout, page, _page: m.page, epoch: m.epoch }
        });
        let peer = p.side.other();
        let l = rings.as_ref().map(|r| r.layout);
        let max_spin = o.spin.as_micros().min(1_000_000) as u32;
        let inner = Arc::new(Inner {
            side: p.side,
            service: p.service,
            end_bell: if l.is_none() { Some(sys::eventfd()?) } else { None },
            stream: p.stream,
            ringing: p.ringing.filter(|_| l.is_some()),
            bell: p.bell,
            lease: p.lease,
            _hold: p.hold.filter(|_| l.is_some()),
            floor: Floor::default(),
            owed: Mutex::default(),
            tx: Mutex::new(l.map_or(Tx::Stream, |l| Tx::Ring(Producer::new(l.records(p.side))))),
            rx: Mutex::new(Rx {
                from: l.map_or(Source::Stream { ahead: Vec::new(), used: 0 }, |l| Source::Ring(Consumer::new(l.records(peer)))),
                partial: None,
                spare: Vec::new(),
                messages: VecDeque::new(),
                calls: VecDeque::new(),
                kept_bytes: 0,
                asked: Vec::new(),
                given_up: 0,
            }),
            own: Mutex::new(l.map(|l| Own { blocks: Blocks::new(l.buffer_size()), returned: GiveBack::new(l.give_back(peer)) })),
            give: Mutex::new(l.map(|l| GiveBack::new(l.give_back(p.side)))),
            rings,
            park: Park::new()?,
            ended: AtomicBool::new(false),
            end: Mutex::new(None),
            closing: AtomicBool::new(false),
            next_call: AtomicU64::new(1),
            max_message: o.max_message,
            max_spin,
            spin: AtomicU32::new(max_spin),
            n: Counters::default(),
        });
        let c = Arc::new(Closer(Arc::downgrade(&inner)));
        Ok(Connection(inner, c))
    }

    /// The service this connection is to or came for.
    pub fn service(&self) -> &str {
        &self.0.service
    }

    /// Copies `data` to the other side. Waits while the ring is full.
    pub fn send(&self, data: &[u8]) -> Result<()> {
        self.send_timeout(data, None)
    }

    pub fn send_timeout(&self, data: &[u8], timeout: Option<Duration>) -> Result<()> {
        self.0.send(Header { kind: KIND_BYTES, ..Default::default() }, [data, &[]], Deadline::after(timeout))
    }

    /// The next message; `None` waits for as long as it takes.
    pub fn recv(&self, timeout: Option<Duration>) -> Result<Message> {
        let mut v = Vec::new();
        Ok(match self.recv_into(&mut v, timeout)? {
            Received::Bytes => Message::Bytes(v),
            Received::Buffer(b) => Message::Buffer(b),
        })
    }

    /// [`Connection::recv`] into memory that is used again: nothing is allocated for a message
    /// that fits its capacity.
    pub fn recv_into(&self, out: &mut Vec<u8>, timeout: Option<Duration>) -> Result<Received> {
        match self.0.wait(Deadline::after(timeout), || self.0.pull(Want::Message, out))? {
            Got::Buffer(b) => Ok(Received::Buffer(b)),
            _ => Ok(Received::Bytes),
        }
    }

    /// Most bytes one buffer can have.
    pub fn buffer_space(&self) -> usize {
        match &self.0.rings {
            Some(r) => r.layout.buffer_size(),
            None => self.0.max_message,
        }
    }

    /// A buffer of `size` bytes to fill in place. Waits until the other side has given enough
    /// back. What is in it is whatever was there before.
    pub fn alloc(&self, size: usize, timeout: Option<Duration>) -> Result<Buffer> {
        let me = &self.0;
        if size > self.buffer_space() {
            return Err(Error::TooLarge(format!("a buffer of {size} bytes; this connection has {} for them", self.buffer_space())));
        }
        me.still_on()?;
        let Some(r) = &me.rings else { return Ok(Buffer::heap(me, vec![0; size.div_ceil(8)].into_boxed_slice(), size)) };
        let at = me.wait(Deadline::after(timeout), || {
            let mut own = me.own.lock().unwrap();
            let Some(o) = own.as_mut() else { return Ok(None) };
            while let Some(at) = o.returned.pop(&r.m).map_err(|b| me.broken(b))? {
                o.blocks.came_back(at).map_err(|b| me.broken(b))?;
            }
            Ok(o.blocks.take(size))
        })?;
        Ok(Buffer { conn: me.clone(), ptr: r.m.at(r.layout.buffers(me.side) + at, size), place: Place::Mine(at), len: size })
    }

    /// Hands a buffer of this connection's [`Connection::alloc`] to the other side, without a
    /// copy on the shared path.
    pub fn send_buffer(&self, b: Buffer) -> Result<()> {
        self.send_buffer_timeout(b, None)
    }

    pub fn send_buffer_timeout(&self, b: Buffer, timeout: Option<Duration>) -> Result<()> {
        self.task_buffer(b)?.step(timeout, &mut Vec::new())
    }

    /// Asks the other side's [`Connection::serve`] and waits for the answer.
    pub fn call(&self, method: &str, data: &[u8], timeout: Option<Duration>) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.call_into(method, data, &mut out, timeout)?;
        Ok(out)
    }

    /// [`Connection::call`] with the answer in memory that is used again.
    pub fn call_into(&self, method: &str, data: &[u8], out: &mut Vec<u8>, timeout: Option<Duration>) -> Result<()> {
        self.task_call(method, data)?.step(timeout, out)
    }

    pub(crate) fn task_send<'a>(&self, data: &'a [u8]) -> Task<'a> {
        Task { c: self.0.clone(), o: Out::new(Header { kind: KIND_BYTES, ..Default::default() }, 0), what: What::Bytes(data), over: false }
    }

    pub(crate) fn task_buffer(&self, b: Buffer) -> Result<Task<'static>> {
        if !Arc::ptr_eq(&self.0, &b.conn) {
            return Err(Error::Invalid("the buffer belongs to another connection".into()));
        }
        let arg = match b.place {
            Place::Mine(at) => at as u64,
            Place::Heap(_) => 0,
            Place::Theirs(_) | Place::Gone => return Err(Error::Invalid("the buffer is the other side's".into())),
        };
        let o = Out::new(Header { kind: KIND_BUFFER, arg, ..Default::default() }, b.len);
        Ok(Task { c: self.0.clone(), o, what: What::Buffer(b), over: false })
    }

    pub(crate) fn task_call<'a>(&self, method: &'a str, data: &'a [u8]) -> Result<Task<'a>> {
        if method.len() > MAX_METHOD {
            return Err(Error::TooLarge(format!("a method's name has {MAX_METHOD} bytes at most")));
        }
        let id = self.0.next_call.fetch_add(1, Relaxed);
        self.0.rx.lock().unwrap().asked.push((id, None));
        let o = Out::new(Header { kind: KIND_CALL, extra: method.len() as u16, arg: id, ..Default::default() }, 0);
        Ok(Task { c: self.0.clone(), o, what: What::Call { id, method, data, asked: false }, over: false })
    }

    /// Waits for a call of the other side, to answer it with [`Request::answer`], on another
    /// thread too. Late answers go out first, in the same time.
    pub fn next_call(&self, timeout: Option<Duration>) -> Result<Request> {
        let me = &self.0;
        let until = Deadline::after(timeout);
        while me.pay(until, false)? {}
        let mut data = Vec::new();
        let (id, method) = self.await_call(&mut data, until)?;
        let body = data.split_off(method);
        Ok(Request { c: me.clone(), id, method: String::from_utf8(data).unwrap_or_default(), data: body, answered: false })
    }

    /// Sends the answers that did not go out in their time.
    pub fn flush(&self, timeout: Option<Duration>) -> Result<()> {
        let until = Deadline::after(timeout);
        while self.0.pay(until, false)? {}
        Ok(())
    }

    /// Answers one call: `handler` gets the method, its bytes, and an empty vector for the
    /// answer.
    ///
    /// `timeout` is for the wait and once more for the answer to go out. An answer that does
    /// not go out in time is [`Error::Timeout`] and is kept: the next `serve_one`
    /// sends it before it waits for a call.
    pub fn serve_one(&self, timeout: Option<Duration>, handler: impl FnOnce(&str, &[u8], &mut Vec<u8>) -> std::result::Result<(), String>) -> Result<()> {
        self.answer(&mut Vec::new(), &mut Vec::new(), timeout, handler)
    }

    /// The number of the next call and the length of its method, which `data` begins with.
    fn await_call(&self, data: &mut Vec<u8>, until: Deadline) -> Result<(u64, usize)> {
        match self.0.wait(until, || self.0.pull(Want::Call, data))? {
            Got::Call(id, n) => Ok((id, n as usize)),
            _ => unreachable!("a call was asked for"),
        }
    }

    fn answer(&self, data: &mut Vec<u8>, out: &mut Vec<u8>, timeout: Option<Duration>, handler: impl FnOnce(&str, &[u8], &mut Vec<u8>) -> std::result::Result<(), String>) -> Result<()> {
        let me = &self.0;
        let until = Deadline::after(timeout);
        while me.pay(until, false)? {}
        let (id, n) = self.await_call(data, until)?;
        out.clear();
        let (method, body) = data.split_at(n);
        // Answers for a handler that never returns.
        let mut left = Unanswered { c: me, id, armed: true };
        let r = handler(std::str::from_utf8(method).unwrap_or_default(), body, out);
        left.armed = false;
        let mut h = Header { kind: KIND_REPLY, arg: id, ..Default::default() };
        if let Err(why) = r {
            h.flags = FLAG_ERROR;
            *out = why.into_bytes();
        }
        let mut o = Out::new(h, 0);
        let r = me.carry(&mut o, [out, &[]], Deadline::after(timeout));
        me.settle(o, r, || std::mem::take(out))
    }

    /// Answers calls until the connection ends, which is no error when the other side closed it.
    pub fn serve(&self, mut handler: impl FnMut(&str, &[u8], &mut Vec<u8>) -> std::result::Result<(), String>) -> Result<()> {
        let (mut data, mut out) = (Vec::new(), Vec::new());
        loop {
            match self.answer(&mut data, &mut out, None, &mut handler) {
                Ok(()) => {}
                Err(Error::Ended { by: Who::Peer | Who::Here, .. }) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
    }

    pub fn stats(&self) -> Stats {
        let n = &self.0.n;
        Stats {
            path: if self.0.rings.is_some() { PathTaken::Shared } else { PathTaken::Vsock },
            sent: n.sent.load(Relaxed),
            received: n.received.load(Relaxed),
            sent_bytes: n.sent_bytes.load(Relaxed),
            received_bytes: n.received_bytes.load(Relaxed),
            sleeps: n.sleeps.load(Relaxed),
            wakes: n.wakes.load(Relaxed),
        }
    }

    /// Ends the connection. What was sent before still reaches the other side, whose next call
    /// after it says that this side closed it, and why.
    pub fn close(&self, why: &str) {
        self.0.close(why);
    }

    /// The stream under the connection, for programs that wait for more than one thing.
    pub fn stream(&self) -> BorrowedFd<'_> {
        self.0.stream.as_fd()
    }
}

/// Tells the caller of a call that no answer comes.
fn no_answer(c: &Inner, id: u64) {
    let h = Header { kind: KIND_REPLY, flags: FLAG_ERROR, arg: id, ..Default::default() };
    let _ = c.deliver(Out::new(h, 0), b"the service gave no answer".to_vec(), Deadline::after(Some(Duration::ZERO)));
}

struct Unanswered<'a> {
    c: &'a Inner,
    id: u64,
    armed: bool,
}

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        if self.armed {
            no_answer(self.c, self.id);
        }
    }
}

/// A call of the other side that waits for its answer. Dropped without one, it tells the caller
/// that there is none.
pub struct Request {
    c: Arc<Inner>,
    id: u64,
    method: String,
    data: Vec<u8>,
    answered: bool,
}

impl std::fmt::Debug for Request {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Request({}, {} bytes)", self.method, self.data.len())
    }
}

impl Request {
    pub fn method(&self) -> &str {
        &self.method
    }

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// The answer, or an error in words. One that does not go out in time is
    /// [`Error::Timeout`] and is kept for [`Connection::flush`].
    pub fn answer(mut self, with: std::result::Result<&[u8], &str>, timeout: Option<Duration>) -> Result<()> {
        self.answered = true;
        let (bytes, flags) = match with {
            Ok(b) => (b, 0),
            Err(why) => (why.as_bytes(), FLAG_ERROR),
        };
        let mut o = Out::new(Header { kind: KIND_REPLY, flags, arg: self.id, ..Default::default() }, 0);
        let r = self.c.carry(&mut o, [bytes, &[]], Deadline::after(timeout));
        self.c.settle(o, r, || bytes.to_vec())
    }
}

impl Drop for Request {
    fn drop(&mut self) {
        if !self.answered {
            no_answer(&self.c, self.id);
        }
    }
}

enum What<'a> {
    Bytes(&'a [u8]),
    Buffer(Buffer),
    Call { id: u64, method: &'a str, data: &'a [u8], asked: bool },
}

/// A send or a call that may take several waits. Dropped before it is over it is given up,
/// which ends the connection when the other side has a part of the message.
pub(crate) struct Task<'a> {
    c: Arc<Inner>,
    o: Out,
    what: What<'a>,
    over: bool,
}

impl Task<'_> {
    /// Goes on for `timeout`. After [`Error::Timeout`] it can go on again; anything else is the
    /// end of it. `out` gets the answer of a call.
    pub fn step(&mut self, timeout: Option<Duration>, out: &mut Vec<u8>) -> Result<()> {
        if self.over {
            return Err(Error::Invalid("this is over".into()));
        }
        let r = self.go_on(Deadline::after(timeout), out);
        self.over = !matches!(r, Err(Error::Timeout));
        r
    }

    fn go_on(&mut self, until: Deadline, out: &mut Vec<u8>) -> Result<()> {
        let me = &self.c;
        match &mut self.what {
            What::Bytes(d) => me.carry(&mut self.o, [d, &[]], until),
            What::Buffer(b) => {
                let Place::Mine(at) = b.place else {
                    // SAFETY: memory of this buffer alone.
                    return me.carry(&mut self.o, [unsafe { b.as_slice() }, &[]], until);
                };
                let blocks = |f: &mut dyn FnMut(&mut Blocks) -> std::result::Result<bool, Broken>| me.own.lock().unwrap().as_mut().map_or(Ok(false), |o| f(&mut o.blocks));
                let _ = blocks(&mut |b| {
                    b.leaves(at);
                    Ok(false)
                });
                let r = me.carry(&mut self.o, [&(b.len as u64).to_le_bytes(), &[]], until);
                if r.is_ok() {
                    b.place = Place::Gone;
                }
                match blocks(&mut |b| b.left(at, r.is_ok())) {
                    Ok(true) => me.park.stir(),
                    Ok(false) => {}
                    Err(b) => return Err(me.broken(b)),
                }
                r
            }
            What::Call { id, method, data, asked } => {
                if !*asked {
                    me.carry(&mut self.o, [method.as_bytes(), data], until)?;
                    *asked = true;
                }
                match me.wait(until, || me.pull(Want::Reply(*id), out))? {
                    Got::Reply(Err(why)) => Err(Error::Call(why)),
                    _ => Ok(()),
                }
            }
        }
    }
}

impl Drop for Task<'_> {
    fn drop(&mut self) {
        let me = &self.c;
        me.give_up(&mut self.o, Error::Timeout);
        if let What::Call { id, asked, .. } = self.what {
            let mut rx = me.rx.lock().unwrap();
            if let Some(i) = rx.asked.iter().position(|a| a.0 == id) {
                if rx.asked.swap_remove(i).1.is_none() && asked {
                    rx.given_up += 1;
                }
            }
        }
    }
}
