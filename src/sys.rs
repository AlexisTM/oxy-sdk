// SPDX-License-Identifier: MIT
//! The system calls of the link: mappings, sockets that carry descriptors, waiting.

use std::fs::File;
use std::io;
use std::mem::{size_of, zeroed};
use std::os::fd::{AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::{Duration, Instant};

/// Most descriptors one message carries.
pub const MAX_FDS: usize = 4;

pub fn check(r: libc::c_int) -> io::Result<libc::c_int> {
    if r < 0 { Err(io::Error::last_os_error()) } else { Ok(r) }
}

pub fn own(r: libc::c_int) -> io::Result<OwnedFd> {
    // SAFETY: a call that makes a descriptor returned it just now.
    check(r).map(|fd| unsafe { OwnedFd::from_raw_fd(fd) })
}

pub fn retry<T>(mut f: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match f() {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            r => return r,
        }
    }
}

/// A shared mapping of part of a file, gone when dropped.
pub struct Mapping {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: an address range owned until Drop; users of the pointer answer for their accesses.
unsafe impl Send for Mapping {}
// SAFETY: as above.
unsafe impl Sync for Mapping {}

impl Mapping {
    pub fn new(fd: BorrowedFd<'_>, at: u64, len: usize, write: bool) -> io::Result<Mapping> {
        let prot = libc::PROT_READ | if write { libc::PROT_WRITE } else { 0 };
        let at = libc::off_t::try_from(at).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        // SAFETY: a new mapping at an address the kernel picks; the result is checked.
        let p = unsafe { libc::mmap(std::ptr::null_mut(), len, prot, libc::MAP_SHARED, fd.as_raw_fd(), at) };
        if p == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Mapping { ptr: p.cast(), len })
    }

    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    #[allow(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.len
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: our own mapping, unused from here on.
        unsafe { libc::munmap(self.ptr.cast(), self.len) };
    }
}

pub fn eventfd() -> io::Result<OwnedFd> {
    // SAFETY: plain call.
    own(unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) })
}

pub fn ring(e: BorrowedFd<'_>) -> io::Result<()> {
    let one = 1u64.to_ne_bytes();
    // SAFETY: eight valid bytes.
    let n = unsafe { libc::write(e.as_raw_fd(), one.as_ptr().cast(), 8) };
    if n < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

/// The next byte of a stream, left there; none at its end.
pub fn peek_byte(s: BorrowedFd<'_>) -> Option<u8> {
    let mut b = [0u8; 1];
    // SAFETY: the buffer is one valid byte.
    let n = unsafe { libc::recv(s.as_raw_fd(), b.as_mut_ptr().cast(), 1, libc::MSG_PEEK | libc::MSG_DONTWAIT) };
    (n == 1).then_some(b[0])
}

pub fn unix_address(path: &Path) -> io::Result<(libc::sockaddr_un, libc::socklen_t)> {
    let b = path.as_os_str().as_bytes();
    // SAFETY: plain data, all zero is a valid value.
    let mut a: libc::sockaddr_un = unsafe { zeroed() };
    if b.is_empty() || b.len() >= a.sun_path.len() || b.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{} is too long for a socket's address", path.display())));
    }
    a.sun_family = libc::AF_UNIX as _;
    for (d, s) in a.sun_path.iter_mut().zip(b) {
        *d = *s as libc::c_char;
    }
    Ok((a, (std::mem::offset_of!(libc::sockaddr_un, sun_path) + b.len() + 1) as _))
}

/// `kind` is `SOCK_STREAM` or `SOCK_SEQPACKET`.
pub fn unix_connect(path: &Path, kind: libc::c_int) -> io::Result<OwnedFd> {
    let (a, n) = unix_address(path)?;
    // SAFETY: plain call.
    let s = own(unsafe { libc::socket(libc::AF_UNIX, kind | libc::SOCK_CLOEXEC, 0) })?;
    // SAFETY: a valid address of the length given.
    retry(|| check(unsafe { libc::connect(s.as_raw_fd(), (&raw const a).cast(), n) }))?;
    Ok(s)
}

pub fn set_nonblocking(s: BorrowedFd<'_>, on: bool) -> io::Result<()> {
    // SAFETY: plain call on an open descriptor.
    let f = check(unsafe { libc::fcntl(s.as_raw_fd(), libc::F_GETFL) })?;
    let f = if on { f | libc::O_NONBLOCK } else { f & !libc::O_NONBLOCK };
    // SAFETY: as above.
    check(unsafe { libc::fcntl(s.as_raw_fd(), libc::F_SETFL, f) }).map(drop)
}

pub fn shutdown(s: BorrowedFd<'_>, how: libc::c_int) {
    // SAFETY: plain call; a socket that is gone already is none of our business.
    unsafe { libc::shutdown(s.as_raw_fd(), how) };
}

/// Aligned as control messages need it.
#[repr(C, align(8))]
struct Control([u8; 64]);

/// One message with up to [`MAX_FDS`] descriptors, without waiting.
pub fn send(s: BorrowedFd<'_>, data: &[u8], fds: &[BorrowedFd<'_>]) -> io::Result<usize> {
    assert!(fds.len() <= MAX_FDS);
    let mut iov = libc::iovec { iov_base: data.as_ptr().cast_mut().cast(), iov_len: data.len() };
    let mut c = Control([0; 64]);
    // SAFETY: plain data, all zero is a valid value.
    let mut m: libc::msghdr = unsafe { zeroed() };
    m.msg_iov = &mut iov;
    m.msg_iovlen = 1;
    if !fds.is_empty() {
        let bytes = std::mem::size_of_val(fds) as u32;
        m.msg_control = c.0.as_mut_ptr().cast();
        // SAFETY: arithmetic only; four descriptors take 32 of the 64 bytes.
        m.msg_controllen = unsafe { libc::CMSG_SPACE(bytes) } as _;
        // SAFETY: the buffer has room for this one header and its descriptors.
        unsafe {
            let h = libc::CMSG_FIRSTHDR(&m);
            (*h).cmsg_level = libc::SOL_SOCKET;
            (*h).cmsg_type = libc::SCM_RIGHTS;
            (*h).cmsg_len = libc::CMSG_LEN(bytes) as _;
            for (i, fd) in fds.iter().enumerate() {
                libc::CMSG_DATA(h).cast::<RawFd>().add(i).write_unaligned(fd.as_raw_fd());
            }
        }
    }
    retry(|| {
        // SAFETY: every pointer in the header outlives the call.
        let n = unsafe { libc::sendmsg(s.as_raw_fd(), &m, libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) };
        if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) }
    })
}

/// One message with its descriptors, or part of a stream. Zero bytes are the end.
pub fn receive(s: BorrowedFd<'_>, buf: &mut [u8], fds: &mut Vec<OwnedFd>) -> io::Result<usize> {
    let mut iov = libc::iovec { iov_base: buf.as_mut_ptr().cast(), iov_len: buf.len() };
    let mut c = Control([0; 64]);
    // SAFETY: plain data, all zero is a valid value.
    let mut m: libc::msghdr = unsafe { zeroed() };
    m.msg_iov = &mut iov;
    m.msg_iovlen = 1;
    m.msg_control = c.0.as_mut_ptr().cast();
    m.msg_controllen = c.0.len() as _;
    let n = retry(|| {
        // SAFETY: every pointer in the header outlives the call.
        let n = unsafe { libc::recvmsg(s.as_raw_fd(), &mut m, libc::MSG_CMSG_CLOEXEC) };
        if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) }
    })?;
    // SAFETY: the kernel wrote the control messages; each descriptor in them is new and ours.
    unsafe {
        let mut h = libc::CMSG_FIRSTHDR(&m);
        while !h.is_null() {
            if (*h).cmsg_level == libc::SOL_SOCKET && (*h).cmsg_type == libc::SCM_RIGHTS {
                let bytes = (*h).cmsg_len as usize - libc::CMSG_LEN(0) as usize;
                for i in 0..bytes / size_of::<RawFd>() {
                    fds.push(OwnedFd::from_raw_fd(libc::CMSG_DATA(h).cast::<RawFd>().add(i).read_unaligned()));
                }
            }
            h = libc::CMSG_NXTHDR(&m, h);
        }
    }
    if m.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "a message longer than any of the link's"));
    }
    Ok(n)
}

pub fn read(s: BorrowedFd<'_>, buf: &mut [u8]) -> io::Result<usize> {
    retry(|| {
        // SAFETY: the buffer is valid for its length.
        let n = unsafe { libc::read(s.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) }
    })
}

/// Sends several pieces as one, without waiting.
pub fn send_pieces(s: BorrowedFd<'_>, pieces: &[&[u8]]) -> io::Result<usize> {
    let mut iov = [libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 }; 4];
    let n = pieces.len().min(iov.len());
    for (v, p) in iov.iter_mut().zip(pieces) {
        *v = libc::iovec { iov_base: p.as_ptr().cast_mut().cast(), iov_len: p.len() };
    }
    // SAFETY: plain data, all zero is a valid value.
    let mut m: libc::msghdr = unsafe { zeroed() };
    m.msg_iov = iov.as_mut_ptr();
    m.msg_iovlen = n as _;
    retry(|| {
        // SAFETY: every pointer in the header outlives the call.
        let n = unsafe { libc::sendmsg(s.as_raw_fd(), &m, libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) };
        if n < 0 { Err(io::Error::last_os_error()) } else { Ok(n as usize) }
    })
}

/// A point in time to give up at, or never.
#[derive(Debug, Clone, Copy)]
pub struct Deadline(Option<Instant>);

impl Deadline {
    pub fn after(d: Option<Duration>) -> Deadline {
        Deadline(d.and_then(|d| Instant::now().checked_add(d)))
    }

    pub fn passed(&self) -> bool {
        self.0.is_some_and(|t| Instant::now() >= t)
    }

    /// What is left, never negative.
    pub fn left(&self) -> Option<Duration> {
        self.0.map(|t| t.saturating_duration_since(Instant::now()))
    }

    pub fn sooner(self, d: Duration) -> Deadline {
        let t = Instant::now() + d;
        Deadline(Some(self.0.map_or(t, |s| s.min(t))))
    }
}

/// Waits until one of `fds` is ready for its events; false when the time is up.
pub fn poll(fds: &mut [libc::pollfd], until: Deadline) -> io::Result<bool> {
    loop {
        let left = until.left().map(|d| libc::timespec { tv_sec: d.as_secs().min(1 << 30) as _, tv_nsec: d.subsec_nanos() as _ });
        let t = left.as_ref().map_or(std::ptr::null(), |t| t as *const _);
        // SAFETY: the array and the time outlive the call; no signal mask is given.
        let n = unsafe { libc::ppoll(fds.as_mut_ptr(), fds.len() as _, t, std::ptr::null()) };
        match check(n) {
            Ok(n) => return Ok(n > 0),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

pub fn readable(fd: BorrowedFd<'_>) -> libc::pollfd {
    libc::pollfd { fd: fd.as_raw_fd(), events: libc::POLLIN, revents: 0 }
}

pub fn wait_readable(fd: BorrowedFd<'_>, until: Deadline) -> io::Result<bool> {
    poll(&mut [readable(fd)], until)
}

/// Bytes behind a descriptor of the shared memory: a memory file, or a card's memory in sysfs.
pub fn size_of_file(fd: BorrowedFd<'_>) -> io::Result<u64> {
    Ok(File::from(fd.try_clone_to_owned()?).metadata()?.size())
}

pub fn cpus() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

