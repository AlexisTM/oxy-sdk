// SPDX-License-Identifier: MIT
//! Access to memory the other side changes at any time. Everything goes through [`Shared`], so
//! the protocol on top runs unchanged over a model of memory in the tests.

use std::sync::atomic::{AtomicU64, Ordering, fence};

/// Words and bytes at offsets of a region. Words are at multiples of eight.
pub trait Shared {
    /// Later reads and writes of this thread stay after it.
    fn load(&self, at: usize) -> u64;
    /// Earlier reads and writes of this thread stay before it.
    fn store(&self, at: usize, v: u64);
    fn swap(&self, at: usize, v: u64) -> u64;
    /// Orders everything, a store before a later load too.
    fn fence(&self);
    fn copy_in(&self, at: usize, data: &[u8]);
    /// Appends `len` bytes to `out`.
    fn copy_out(&self, at: usize, len: usize, out: &mut Vec<u8>);
}

/// A mapped region.
#[derive(Debug, Clone, Copy)]
pub struct Region {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: a plain address range; every access through it assumes that others write at the same time.
unsafe impl Send for Region {}
// SAFETY: as above.
unsafe impl Sync for Region {}

impl Region {
    /// # Safety
    /// `ptr` is aligned to eight and stays mapped for reads and writes of `len` bytes while the
    /// value or a copy of it is used.
    pub unsafe fn new(ptr: *mut u8, len: usize) -> Region {
        Region { ptr, len }
    }

    /// The address of `len` bytes at `at`; a range outside the region ends the program.
    pub fn at(&self, at: usize, len: usize) -> *mut u8 {
        assert!(at <= self.len && len <= self.len - at, "{len} bytes at {at} of {}", self.len);
        // SAFETY: inside the mapping, just checked.
        unsafe { self.ptr.add(at) }
    }

    fn word(&self, at: usize) -> &AtomicU64 {
        let p = self.at(at, 8);
        assert!(p.addr() % 8 == 0);
        // SAFETY: aligned and inside the mapping; every access to the word is atomic.
        unsafe { AtomicU64::from_ptr(p.cast()) }
    }
}

impl Shared for Region {
    #[inline]
    fn load(&self, at: usize) -> u64 {
        self.word(at).load(Ordering::Acquire)
    }

    #[inline]
    fn store(&self, at: usize, v: u64) {
        self.word(at).store(v, Ordering::Release);
    }

    #[inline]
    fn swap(&self, at: usize, v: u64) -> u64 {
        self.word(at).swap(v, Ordering::SeqCst)
    }

    #[inline]
    fn fence(&self) {
        fence(Ordering::SeqCst);
    }

    #[inline]
    fn copy_in(&self, at: usize, data: &[u8]) {
        let p = self.at(at, data.len());
        // SAFETY: the range is inside the mapping and `data` is private memory.
        unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), p, data.len()) };
    }

    #[inline]
    fn copy_out(&self, at: usize, len: usize, out: &mut Vec<u8>) {
        let p = self.at(at, len);
        out.reserve(len);
        // SAFETY: the source is inside the mapping, the target is spare room just reserved, and
        // the bytes copied are initialised whatever the other side writes meanwhile.
        unsafe {
            std::ptr::copy_nonoverlapping(p, out.as_mut_ptr().add(out.len()), len);
            out.set_len(out.len() + len);
        }
    }
}
