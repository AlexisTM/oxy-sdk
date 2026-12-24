// SPDX-License-Identifier: MIT
//! Rings of records with one producer and one consumer, and the words that keep a wake-up from
//! getting lost. Positions count bytes since the start and never wrap in practice; each side
//! keeps its own position to itself and only publishes it, so what the other side does to the
//! shared copy changes nothing here. What the other side publishes is read once and checked.

use crate::layout::{MAX_BLOCKS, RingAt};
use crate::mem::Shared;

/// The other side broke the rules of the shared memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Broken(pub &'static str);

pub const HEADER: usize = 16;
/// Records start at multiples of this.
const ALIGN: usize = 16;

/// What stands before a record's bytes, in the rings and on the stream alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Header {
    pub len: u32,
    pub kind: u8,
    pub flags: u8,
    pub extra: u16,
    pub arg: u64,
}

impl Header {
    pub fn encode(&self) -> [u8; HEADER] {
        let mut b = [0; HEADER];
        b[0..4].copy_from_slice(&self.len.to_le_bytes());
        b[4] = self.kind;
        b[5] = self.flags;
        b[6..8].copy_from_slice(&self.extra.to_le_bytes());
        b[8..16].copy_from_slice(&self.arg.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8; HEADER]) -> Header {
        let w = u64::from_le_bytes(std::array::from_fn(|i| b[i]));
        Header { len: w as u32, kind: (w >> 32) as u8, flags: (w >> 40) as u8, extra: (w >> 48) as u16, arg: u64::from_le_bytes(std::array::from_fn(|i| b[8 + i])) }
    }
}

/// Bytes a record takes in a ring.
fn space(len: usize) -> usize {
    HEADER + len.next_multiple_of(ALIGN)
}

/// Most bytes one record of a ring of `size` carries: a quarter, so that a long message flows
/// while it is read.
pub fn max_record(size: usize) -> usize {
    (size / 4 - HEADER).min(64 << 10)
}

pub struct Producer {
    at: RingAt,
    tail: u64,
    head: u64,
}

impl Producer {
    pub fn new(at: RingAt) -> Producer {
        Producer { at, tail: 0, head: 0 }
    }

    /// Writes one record, or nothing when it does not fit now.
    pub fn push(&mut self, m: &impl Shared, h: &Header, parts: [&[u8]; 2]) -> Result<bool, Broken> {
        let len = parts[0].len() + parts[1].len();
        debug_assert!(len == h.len as usize && len <= max_record(self.at.size));
        let need = space(len) as u64;
        if self.at.size as u64 - (self.tail - self.head) < need {
            let head = m.load(self.at.head);
            if head < self.head || head > self.tail || head % ALIGN as u64 != 0 {
                return Err(Broken("the reader's position is outside the ring"));
            }
            self.head = head;
            if self.at.size as u64 - (self.tail - head) < need {
                return Ok(false);
            }
        }
        let mut pos = self.tail;
        self.write(m, pos, &h.encode());
        pos += HEADER as u64;
        for p in parts {
            self.write(m, pos, p);
            pos += p.len() as u64;
        }
        self.tail += need;
        m.store(self.at.tail, self.tail);
        Ok(true)
    }

    fn write(&self, m: &impl Shared, pos: u64, data: &[u8]) {
        let from = pos as usize & (self.at.size - 1);
        let (a, b) = data.split_at(data.len().min(self.at.size - from));
        m.copy_in(self.at.data + from, a);
        if !b.is_empty() {
            m.copy_in(self.at.data, b);
        }
    }
}

pub struct Consumer {
    at: RingAt,
    head: u64,
    tail: u64,
    scratch: Vec<u8>,
}

impl Consumer {
    pub fn new(at: RingAt) -> Consumer {
        Consumer { at, head: 0, tail: 0, scratch: Vec::with_capacity(HEADER) }
    }

    /// The next record's header, copied and checked. The record stays until [`Consumer::take`].
    pub fn peek(&mut self, m: &impl Shared) -> Result<Option<Header>, Broken> {
        if self.tail == self.head {
            let tail = m.load(self.at.tail);
            if tail < self.tail || tail - self.head > self.at.size as u64 || tail % ALIGN as u64 != 0 {
                return Err(Broken("the writer's position is outside the ring"));
            }
            self.tail = tail;
            if tail == self.head {
                return Ok(None);
            }
        }
        self.scratch.clear();
        m.copy_out(self.at.data + (self.head as usize & (self.at.size - 1)), HEADER, &mut self.scratch);
        let h = Header::decode(self.scratch.as_slice().try_into().expect("sixteen bytes"));
        if h.len as usize > max_record(self.at.size) || space(h.len as usize) as u64 > self.tail - self.head {
            return Err(Broken("a record is longer than what was written"));
        }
        Ok(Some(h))
    }

    /// Appends the bytes of the record `h` that [`Consumer::peek`] gave to `out` and gives its
    /// room back.
    pub fn take(&mut self, m: &impl Shared, h: &Header, out: &mut Vec<u8>) {
        let len = h.len as usize;
        let from = (self.head as usize + HEADER) & (self.at.size - 1);
        let first = len.min(self.at.size - from);
        m.copy_out(self.at.data + from, first, out);
        if first < len {
            m.copy_out(self.at.data, len - first, out);
        }
        self.head += space(len) as u64;
        m.store(self.at.head, self.head);
    }
}

/// Offsets of buffers on their way back to their owner.
pub struct GiveBack {
    at: RingAt,
    pos: u64,
}

impl GiveBack {
    pub fn new(at: RingAt) -> GiveBack {
        GiveBack { at, pos: 0 }
    }

    fn slot(&self) -> usize {
        self.at.data + (self.pos as usize % MAX_BLOCKS) * 8
    }

    /// The owner has at most [`MAX_BLOCKS`] buffers out, so there is always room.
    pub fn push(&mut self, m: &impl Shared, offset: u64) -> Result<(), Broken> {
        let head = m.load(self.at.head);
        if head > self.pos || self.pos - head >= MAX_BLOCKS as u64 {
            return Err(Broken("more buffers came back than can be out"));
        }
        m.store(self.slot(), offset);
        self.pos += 1;
        m.store(self.at.tail, self.pos);
        Ok(())
    }

    pub fn pop(&mut self, m: &impl Shared) -> Result<Option<u64>, Broken> {
        let tail = m.load(self.at.tail);
        if tail < self.pos || tail - self.pos > MAX_BLOCKS as u64 {
            return Err(Broken("more buffers came back than can be out"));
        }
        if tail == self.pos {
            return Ok(None);
        }
        let v = m.load(self.slot());
        self.pos += 1;
        m.store(self.at.head, self.pos);
        Ok(Some(v))
    }
}

/// Says that this side sleeps, looks once more, and sleeps only when there still is nothing.
/// The word stays set when there was something: another thread of this side may rely on it, and
/// it costs one needless ring.
#[inline]
pub fn sleep_unless<T>(m: &impl Shared, asleep: usize, mut look: impl FnMut() -> Option<T>, sleep: impl FnOnce()) -> Option<T> {
    m.store(asleep, 1);
    m.fence();
    let r = look();
    if r.is_none() {
        sleep();
    }
    r
}

/// Call after publishing anything the other side may wait for: whether it has to be woken.
#[inline]
pub fn must_wake(m: &impl Shared, asleep: usize) -> bool {
    m.fence();
    m.load(asleep) != 0 && m.swap(asleep, 0) != 0
}

#[cfg(test)]
mod model;
#[cfg(test)]
mod tests;
