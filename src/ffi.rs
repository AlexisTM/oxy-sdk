// SPDX-License-Identifier: MIT
//! The C interface; `include/oxy_link.h` describes it.

use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use crate::conn::Task;
use crate::{Buffer, Connection, Error, Listener, Options, PathTaken, Received, Request};

thread_local! {
    static LAST: RefCell<CString> = RefCell::default();
}

/// A defect in this library. It is reported where panics unwind, as in liboxy_link.so.
pub const DEFECT: c_int = -1;

fn note(text: &str) {
    let text: Vec<u8> = text.bytes().filter(|b| *b != 0).collect();
    LAST.with(|l| *l.borrow_mut() = CString::new(text).unwrap_or_default());
}

/// Runs `f`, keeps its error for `oxy_link_last_error` and never unwinds into C.
fn guard(f: impl FnOnce() -> crate::Result<()>) -> c_int {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => 0,
        Ok(Err(e)) => {
            note(&e.to_string());
            e.code()
        }
        Err(_) => {
            note("a defect in the link library");
            DEFECT
        }
    }
}

fn bad(what: &str) -> Error {
    Error::Invalid(what.into())
}

/// Negative waits for ever.
fn time(ms: i64) -> Option<Duration> {
    u64::try_from(ms).ok().map(Duration::from_millis)
}

/// # Safety
/// `p` is null or a string that ends in a zero byte.
unsafe fn text<'a>(p: *const c_char) -> crate::Result<&'a str> {
    if p.is_null() {
        return Err(bad("a text is missing"));
    }
    // SAFETY: as promised by the caller.
    unsafe { CStr::from_ptr(p) }.to_str().map_err(|_| bad("a text is not UTF-8"))
}

/// # Safety
/// `p` points to `n` bytes that nobody changes meanwhile, or `n` is 0.
unsafe fn data<'a>(p: *const c_void, n: usize) -> crate::Result<&'a [u8]> {
    match (n, p.is_null()) {
        (0, _) => Ok(&[]),
        (_, true) => Err(bad("the data is missing")),
        // SAFETY: as promised by the caller.
        _ => Ok(unsafe { std::slice::from_raw_parts(p.cast(), n) }),
    }
}

/// # Safety
/// `p` is null or came from this library and was not freed.
unsafe fn this<'a, T>(p: *const T) -> crate::Result<&'a T> {
    // SAFETY: as promised by the caller.
    unsafe { p.as_ref() }.ok_or_else(|| bad("a null pointer"))
}

/// # Safety
/// `at` is null or valid for one write.
unsafe fn give<T>(at: *mut *mut T, v: T) -> crate::Result<()> {
    if at.is_null() {
        return Err(bad("nowhere to put the result"));
    }
    // SAFETY: as promised by the caller.
    unsafe { at.write(Box::into_raw(Box::new(v))) };
    Ok(())
}

/// # Safety
/// `p` is null or came from [`give`] and is not used again.
unsafe fn free<T>(p: *mut T) {
    if !p.is_null() {
        // SAFETY: as promised by the caller.
        let _ = catch_unwind(AssertUnwindSafe(|| drop(unsafe { Box::from_raw(p) })));
    }
}

#[repr(C)]
pub struct oxy_link_options {
    pub size: usize,
    pub ring_bytes: u32,
    pub flags: u32,
    pub buffer_bytes: u64,
    pub max_message: u64,
    pub spin_us: u32,
    pub connect_timeout_ms: u32,
}

pub const FLAG_FORCE_VSOCK: u32 = 1;
pub const FLAG_BUFFERS: u32 = 2;

fn plain(o: &Options) -> oxy_link_options {
    oxy_link_options {
        size: std::mem::size_of::<oxy_link_options>(),
        ring_bytes: o.ring,
        flags: if o.force_vsock { FLAG_FORCE_VSOCK } else { 0 },
        buffer_bytes: 0,
        max_message: o.max_message as u64,
        spin_us: o.spin.as_micros() as u32,
        connect_timeout_ms: o.connect_timeout.as_millis() as u32,
    }
}

/// # Safety
/// `o` is null or points to options.
unsafe fn options(o: *const oxy_link_options) -> crate::Result<Options> {
    // SAFETY: as promised by the caller.
    let Some(o) = (unsafe { o.as_ref() }) else { return Ok(Options::default()) };
    if o.size != std::mem::size_of::<oxy_link_options>() {
        return Err(bad("options that oxy_link_options_init did not fill"));
    }
    Ok(Options {
        ring: o.ring_bytes,
        buffers: (o.flags & FLAG_BUFFERS != 0).then_some(o.buffer_bytes),
        max_message: usize::try_from(o.max_message).map_err(|_| bad("max_message is too large"))?,
        spin: Duration::from_micros(o.spin_us as u64),
        connect_timeout: Duration::from_millis(o.connect_timeout_ms as u64),
        force_vsock: o.flags & FLAG_FORCE_VSOCK != 0,
    })
}

#[repr(C)]
pub struct oxy_link_stats {
    pub path: c_int,
    pub sent: u64,
    pub received: u64,
    pub sent_bytes: u64,
    pub received_bytes: u64,
    pub sleeps: u64,
    pub wakes: u64,
}

/// Bytes the library gave out.
pub struct oxy_link_bytes(Vec<u8>);

pub type oxy_link_handler = unsafe extern "C" fn(user: *mut c_void, method: *const c_char, data: *const c_void, len: usize, reply: *mut oxy_link_bytes) -> c_int;

/// # Safety
/// `abi` is null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_version(abi: *mut u32) -> *const c_char {
    if !abi.is_null() {
        // SAFETY: as promised by the caller.
        unsafe { abi.write(crate::ABI) };
    }
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

/// # Safety
/// `o` is null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_options_init(o: *mut oxy_link_options) {
    if !o.is_null() {
        // SAFETY: as promised by the caller.
        unsafe { o.write(plain(&Options::default())) };
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn oxy_link_last_error() -> *const c_char {
    LAST.with(|l| l.borrow().as_ptr())
}

/// # Safety
/// The texts, the options and the place for the result are as the header says.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_connect(peer: *const c_char, service: *const c_char, o: *const oxy_link_options, out: *mut *mut Connection) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { give(out, crate::connect_with(text(peer)?, text(service)?, &options(o)?)?) })
}

/// # Safety
/// As for [`oxy_link_connect`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_listen(peer: *const c_char, service: *const c_char, o: *const oxy_link_options, out: *mut *mut Listener) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { give(out, crate::listen_with(text(peer)?, text(service)?, &options(o)?)?) })
}

/// # Safety
/// `l` came from [`oxy_link_listen`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_accept(l: *const Listener, timeout_ms: i64, out: *mut *mut Connection) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { give(out, this(l)?.accept(time(timeout_ms))?) })
}

/// # Safety
/// `l` came from [`oxy_link_listen`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_listener_close(l: *const Listener) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        unsafe { this(l)? }.close();
        Ok(())
    })
}

/// # Safety
/// `l` is null or came from [`oxy_link_listen`] and is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_listener_free(l: *mut Listener) {
    // SAFETY: as promised by the caller.
    unsafe { free(l) }
}

/// # Safety
/// `c` is a connection and `data` has `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_send(c: *const Connection, bytes: *const c_void, len: usize, timeout_ms: i64) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { this(c)?.send_timeout(data(bytes, len)?, time(timeout_ms)) })
}

/// # Safety
/// `c` is a connection, `into` came from [`oxy_link_bytes_new`] and `buffer` takes a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_recv(c: *const Connection, timeout_ms: i64, into: *mut oxy_link_bytes, buffer: *mut *mut Buffer) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        let (c, into) = unsafe { (this(c)?, into.as_mut().ok_or_else(|| bad("a null pointer"))?) };
        if buffer.is_null() {
            return Err(bad("nowhere to put a buffer"));
        }
        // SAFETY: as promised by the caller.
        unsafe { buffer.write(std::ptr::null_mut()) };
        match c.recv_into(&mut into.0, time(timeout_ms))? {
            Received::Bytes => Ok(()),
            // SAFETY: as promised by the caller.
            Received::Buffer(b) => unsafe { give(buffer, b) },
        }
    })
}

/// # Safety
/// `c` is a connection and `out` takes a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_alloc(c: *const Connection, len: usize, timeout_ms: i64, out: *mut *mut Buffer) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { give(out, this(c)?.alloc(len, time(timeout_ms))?) })
}

/// # Safety
/// `b` is a buffer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_buffer_data(b: *mut Buffer) -> *mut c_void {
    // SAFETY: as promised by the caller.
    unsafe { b.as_mut() }.map_or(std::ptr::null_mut(), |b| b.as_mut_ptr().cast())
}

/// # Safety
/// `b` is a buffer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_buffer_len(b: *const Buffer) -> usize {
    // SAFETY: as promised by the caller.
    unsafe { b.as_ref() }.map_or(0, Buffer::len)
}

/// # Safety
/// `c` is a connection and `b` a buffer that is not used again, whatever the result.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_send_buffer(c: *const Connection, b: *mut Buffer, len: usize, timeout_ms: i64) -> c_int {
    guard(|| {
        if b.is_null() {
            return Err(bad("a null pointer"));
        }
        // SAFETY: as promised by the caller.
        let (b, c) = unsafe { (whole(b, len), this(c)?) };
        c.send_buffer_timeout(b?, time(timeout_ms))
    })
}

/// Takes a buffer over and shortens it.
///
/// # Safety
/// `b` is a buffer that is not used again.
unsafe fn whole(b: *mut Buffer, len: usize) -> crate::Result<Buffer> {
    // SAFETY: as promised by the caller.
    let mut b = unsafe { *Box::from_raw(b) };
    if len > b.len() {
        return Err(bad("more bytes than the buffer has"));
    }
    b.truncate(len);
    Ok(b)
}

/// # Safety
/// `b` is null or a buffer that is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_buffer_free(b: *mut Buffer) {
    // SAFETY: as promised by the caller.
    unsafe { free(b) }
}

#[unsafe(no_mangle)]
pub extern "C" fn oxy_link_bytes_new() -> *mut oxy_link_bytes {
    Box::into_raw(Box::new(oxy_link_bytes(Vec::new())))
}

/// # Safety
/// `b` came from [`oxy_link_bytes_new`] or is the reply of a handler.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_bytes_data(b: *const oxy_link_bytes) -> *const c_void {
    // SAFETY: as promised by the caller.
    unsafe { b.as_ref() }.map_or(std::ptr::null(), |b| b.0.as_ptr().cast())
}

/// # Safety
/// As for [`oxy_link_bytes_data`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_bytes_len(b: *const oxy_link_bytes) -> usize {
    // SAFETY: as promised by the caller.
    unsafe { b.as_ref() }.map_or(0, |b| b.0.len())
}

/// # Safety
/// As for [`oxy_link_bytes_data`], and `bytes` has `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_bytes_append(b: *mut oxy_link_bytes, bytes: *const c_void, len: usize) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        let (b, d) = unsafe { (b.as_mut().ok_or_else(|| bad("a null pointer"))?, data(bytes, len)?) };
        b.0.extend_from_slice(d);
        Ok(())
    })
}

/// # Safety
/// `b` is null or came from [`oxy_link_bytes_new`] and is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_bytes_free(b: *mut oxy_link_bytes) {
    // SAFETY: as promised by the caller.
    unsafe { free(b) }
}

/// # Safety
/// `c` is a connection, `bytes` has `len` bytes and `reply` came from [`oxy_link_bytes_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_call(c: *const Connection, method: *const c_char, bytes: *const c_void, len: usize, timeout_ms: i64, reply: *mut oxy_link_bytes) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        let (c, method, d, out) = unsafe { (this(c)?, text(method)?, data(bytes, len)?, reply.as_mut().ok_or_else(|| bad("a null pointer"))?) };
        c.call_into(method, d, &mut out.0, time(timeout_ms))
    })
}

/// # Safety
/// `c` is a connection, and `handler` may be called with `user` on this thread.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_serve_one(c: *const Connection, timeout_ms: i64, handler: Option<oxy_link_handler>, user: *mut c_void) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        let c = unsafe { this(c)? };
        let handler = handler.ok_or_else(|| bad("no handler"))?;
        c.serve_one(time(timeout_ms), |method, d, out| {
            let mut reply = oxy_link_bytes(Vec::new());
            let method = CString::new(method).map_err(|_| "the method's name has a zero byte".to_string())?;
            // SAFETY: every pointer is valid for the call; the caller answers for its handler.
            let r = unsafe { handler(user, method.as_ptr(), d.as_ptr().cast(), d.len(), &mut reply) };
            if r == 0 {
                *out = reply.0;
                return Ok(());
            }
            Err(if reply.0.is_empty() { format!("the service failed with {r}") } else { String::from_utf8_lossy(&reply.0).into_owned() })
        })
    })
}

/// # Safety
/// `c` is a connection and `s` valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_stats_get(c: *const Connection, s: *mut oxy_link_stats) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        let x = unsafe { this(c)? }.stats();
        if s.is_null() {
            return Err(bad("nowhere to put the result"));
        }
        let path = if x.path == PathTaken::Shared { 1 } else { 2 };
        // SAFETY: as promised by the caller.
        unsafe { s.write(oxy_link_stats { path, sent: x.sent, received: x.received, sent_bytes: x.sent_bytes, received_bytes: x.received_bytes, sleeps: x.sleeps, wakes: x.wakes }) };
        Ok(())
    })
}

/// # Safety
/// `c` is null or a connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_buffer_space(c: *const Connection) -> usize {
    // SAFETY: as promised by the caller.
    unsafe { c.as_ref() }.map_or(0, Connection::buffer_space)
}

/// # Safety
/// `c` is a connection and `why` null or a text.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_close(c: *const Connection, why: *const c_char) -> c_int {
    guard(|| {
        // SAFETY: as promised by the caller.
        let (c, why) = unsafe { (this(c)?, if why.is_null() { "done" } else { text(why)? }) };
        c.close(why);
        Ok(())
    })
}

/// # Safety
/// `c` is null or a connection that is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_free(c: *mut Connection) {
    // SAFETY: as promised by the caller.
    unsafe { free(c) }
}

/// A send or a call in turns, and where its answer goes.
pub struct oxy_link_task(Task<'static>, *mut oxy_link_bytes);

impl oxy_link_task {
    /// # Safety
    /// The place for the answer is null or still valid.
    unsafe fn step(&mut self, timeout_ms: i64) -> crate::Result<()> {
        let mut none = Vec::new();
        // SAFETY: as promised by the caller.
        let out = unsafe { self.1.as_mut() }.map_or(&mut none, |b| &mut b.0);
        self.0.step(time(timeout_ms), out)
    }
}

/// Runs a task for a first time and gives it out when it is not over by then.
///
/// # Safety
/// `out` is null or valid for a write, and what the task uses stays valid until it is freed.
unsafe fn begin(out: *mut *mut oxy_link_task, timeout_ms: i64, t: impl FnOnce() -> crate::Result<oxy_link_task>) -> crate::Result<()> {
    if out.is_null() {
        return Err(bad("nowhere to put the result"));
    }
    // SAFETY: as promised by the caller.
    unsafe { out.write(std::ptr::null_mut()) };
    let mut t = t()?;
    // SAFETY: as promised by the caller.
    let r = unsafe { t.step(timeout_ms) };
    if matches!(r, Err(Error::Timeout)) {
        // SAFETY: checked above.
        unsafe { give(out, t)? };
    }
    r
}

/// # Safety
/// `c` is a connection, `bytes` has `len` bytes until the task is freed, `out` takes a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_send_begin(c: *const Connection, bytes: *const c_void, len: usize, timeout_ms: i64, out: *mut *mut oxy_link_task) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { begin(out, timeout_ms, || Ok(oxy_link_task(this(c)?.task_send(data(bytes, len)?), std::ptr::null_mut()))) })
}

/// # Safety
/// `c` is a connection, `b` a buffer that is not used again, whatever the result, and `out`
/// takes a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_send_buffer_begin(c: *const Connection, b: *mut Buffer, len: usize, timeout_ms: i64, out: *mut *mut oxy_link_task) -> c_int {
    guard(|| {
        if b.is_null() {
            return Err(bad("a null pointer"));
        }
        // SAFETY: as promised by the caller.
        let b = unsafe { whole(b, len) };
        // SAFETY: as promised by the caller.
        unsafe { begin(out, timeout_ms, || Ok(oxy_link_task(this(c)?.task_buffer(b?)?, std::ptr::null_mut()))) }
    })
}

/// # Safety
/// `c` is a connection; the method, the `len` bytes and `reply` stay valid until the task is
/// freed; `out` takes a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_call_begin(c: *const Connection, method: *const c_char, bytes: *const c_void, len: usize, timeout_ms: i64, reply: *mut oxy_link_bytes, out: *mut *mut oxy_link_task) -> c_int {
    guard(|| {
        if reply.is_null() {
            return Err(bad("nowhere to put the answer"));
        }
        // SAFETY: as promised by the caller.
        unsafe { begin(out, timeout_ms, || Ok(oxy_link_task(this(c)?.task_call(text(method)?, data(bytes, len)?)?, reply))) }
    })
}

/// # Safety
/// `t` is a task that was not freed, used by one thread at a time.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_task_wait(t: *mut oxy_link_task, timeout_ms: i64) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { t.as_mut().ok_or_else(|| bad("a null pointer"))?.step(timeout_ms) })
}

/// # Safety
/// `t` is null or a task that is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_task_free(t: *mut oxy_link_task) {
    // SAFETY: as promised by the caller.
    unsafe { free(t) }
}

/// A call to answer, and its method as C reads it.
pub struct oxy_link_request(Request, CString);

/// # Safety
/// `c` is a connection and `out` takes a pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_next_call(c: *const Connection, timeout_ms: i64, out: *mut *mut oxy_link_request) -> c_int {
    guard(|| {
        if out.is_null() {
            return Err(bad("nowhere to put the result"));
        }
        // SAFETY: as promised by the caller.
        let c = unsafe { this(c)? };
        let until = std::time::Instant::now();
        loop {
            let left = time(timeout_ms).map(|t| t.saturating_sub(until.elapsed()));
            let r = c.next_call(left)?;
            match CString::new(r.method()) {
                // SAFETY: as promised by the caller.
                Ok(m) => return unsafe { give(out, oxy_link_request(r, m)) },
                Err(_) => drop(r.answer(Err("the method's name has a zero byte"), Some(Duration::ZERO))),
            }
        }
    })
}

/// # Safety
/// `r` is null or a call that was not answered.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_request_method(r: *const oxy_link_request) -> *const c_char {
    // SAFETY: as promised by the caller.
    unsafe { r.as_ref() }.map_or(std::ptr::null(), |r| r.1.as_ptr())
}

/// # Safety
/// As for [`oxy_link_request_method`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_request_data(r: *const oxy_link_request) -> *const c_void {
    // SAFETY: as promised by the caller.
    unsafe { r.as_ref() }.map_or(std::ptr::null(), |r| r.0.data().as_ptr().cast())
}

/// # Safety
/// As for [`oxy_link_request_method`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_request_len(r: *const oxy_link_request) -> usize {
    // SAFETY: as promised by the caller.
    unsafe { r.as_ref() }.map_or(0, |r| r.0.data().len())
}

/// # Safety
/// `r` is a call that is not used again, whatever the result, and `bytes` has `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_answer(r: *mut oxy_link_request, failed: c_int, bytes: *const c_void, len: usize, timeout_ms: i64) -> c_int {
    guard(|| {
        if r.is_null() {
            return Err(bad("a null pointer"));
        }
        // SAFETY: as promised by the caller.
        let (r, d) = unsafe { (*Box::from_raw(r), data(bytes, len)?) };
        let text = String::from_utf8_lossy(if failed != 0 { d } else { b"" });
        r.0.answer(if failed != 0 { Err(&text) } else { Ok(d) }, time(timeout_ms))
    })
}

/// # Safety
/// `r` is null or a call that is not used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_request_free(r: *mut oxy_link_request) {
    // SAFETY: as promised by the caller.
    unsafe { free(r) }
}

/// # Safety
/// `c` is a connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn oxy_link_flush(c: *const Connection, timeout_ms: i64) -> c_int {
    // SAFETY: as promised by the caller.
    guard(|| unsafe { this(c)? }.flush(time(timeout_ms)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_defect_has_a_code_of_its_own_and_does_not_unwind_into_c() {
        assert_eq!(guard(|| panic!("a defect")), DEFECT);
        // SAFETY: the library's own text.
        let text = unsafe { CStr::from_ptr(oxy_link_last_error()) };
        assert_eq!(text.to_str().unwrap(), "a defect in the link library");
        assert_eq!(guard(|| Ok(())), 0);
    }

    #[test]
    fn the_version_is_the_crates() {
        let mut abi = 0;
        // SAFETY: a place for the number; the text is a constant.
        let v = unsafe { CStr::from_ptr(oxy_link_version(&mut abi)) };
        assert_eq!((v.to_str().unwrap(), abi), (crate::VERSION, crate::ABI));
    }
}
