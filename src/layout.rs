// SPDX-License-Identifier: MIT
//! Where things are in the shared memory: a page of the broker, then one region per connection.
//!
//! A region starts with its control page (positions of the rings, the words that say who
//! sleeps and who is done, each 128 bytes from the next), then the two rings that give buffers back, the two
//! rings of records, and the two buffer areas. The host's side comes first in every pair.

pub const PAGE: usize = 4096;
/// The broker's page at the start of the memory.
pub const MAGIC: u64 = u64::from_le_bytes(*b"oxylink1");
pub const MAGIC_AT: usize = 0;
/// Changes whenever every connection ends at once: a reset, a save, a restore.
pub const EPOCH_AT: usize = 8;

/// Buffers a side may have out at a time; the rings that give them back hold as many.
pub const MAX_BLOCKS: usize = 1024;
pub const MIN_RING: u32 = 4096;
pub const MAX_RING: u32 = 16 << 20;
pub const MAX_BUFFERS: u64 = 2 << 30;
pub const DEFAULT_RING: u32 = 256 << 10;
pub const DEFAULT_BUFFERS: u64 = 4 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    Host,
    Guest,
}

impl Side {
    pub fn other(self) -> Side {
        match self {
            Side::Host => Side::Guest,
            Side::Guest => Side::Host,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Side::Host => "host",
            Side::Guest => "guest",
        }
    }
}

/// Offsets of one ring in its region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingAt {
    /// Bytes written so far, stored by the producer.
    pub tail: usize,
    /// Bytes taken so far, stored by the consumer.
    pub head: usize,
    pub data: usize,
    /// A power of two.
    pub size: usize,
}

/// The sizes of a region, checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    ring: usize,
    buffers: usize,
}

const STEP: usize = 128;
const GIVE_BYTES: usize = MAX_BLOCKS * 8;
/// The control page and the rings that give back: what a new connection finds zeroed.
pub const CONTROL_LEN: usize = PAGE + 2 * GIVE_BYTES;

impl Layout {
    /// `ring` bytes of records and `buffers` bytes of buffers for each side.
    pub fn new(ring: u32, buffers: u64) -> Option<Layout> {
        let ok = ring.is_power_of_two() && (MIN_RING..=MAX_RING).contains(&ring) && buffers <= MAX_BUFFERS && buffers % PAGE as u64 == 0;
        ok.then_some(Layout { ring: ring as usize, buffers: buffers as usize })
    }

    pub fn ring_size(&self) -> usize {
        self.ring
    }

    pub fn buffer_size(&self) -> usize {
        self.buffers
    }

    /// Bytes of the region.
    pub fn len(&self) -> usize {
        CONTROL_LEN + 2 * self.ring + 2 * self.buffers
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    /// The ring `from` writes its records to.
    pub fn records(&self, from: Side) -> RingAt {
        let n = from as usize;
        RingAt { tail: STEP * (1 + 2 * n), head: STEP * (2 + 2 * n), data: CONTROL_LEN + n * self.ring, size: self.ring }
    }

    /// The ring `from` gives the other side's buffers back with.
    pub fn give_back(&self, from: Side) -> RingAt {
        let n = from as usize;
        RingAt { tail: STEP * (5 + 2 * n), head: STEP * (6 + 2 * n), data: PAGE + n * GIVE_BYTES, size: GIVE_BYTES }
    }

    /// The word that says `side` sleeps.
    pub fn asleep(&self, side: Side) -> usize {
        STEP * (9 + side as usize)
    }

    /// The word that says that `side` is done with the connection. The broker writes the host's
    /// for a program that died.
    pub fn over(&self, side: Side) -> usize {
        STEP * (11 + side as usize)
    }

    /// Start of the buffers `side` fills.
    pub fn buffers(&self, side: Side) -> usize {
        CONTROL_LEN + 2 * self.ring + side as usize * self.buffers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_in_a_region_overlaps() {
        let l = Layout::new(8192, 4096).unwrap();
        let mut spans = vec![];
        for s in [Side::Host, Side::Guest] {
            for r in [l.records(s), l.give_back(s)] {
                spans.extend([(r.tail, 8), (r.head, 8), (r.data, r.size)]);
            }
            spans.extend([(l.asleep(s), 8), (l.over(s), 8), (l.buffers(s), 4096)]);
        }
        spans.sort();
        for w in spans.windows(2) {
            assert!(w[0].0 + w[0].1 <= w[1].0, "{w:?}");
            assert!(w[1].0 >= PAGE || w[1].0 - w[0].0 >= STEP, "two words share a pair of cache lines: {w:?}");
        }
        let (at, len) = spans.last().unwrap();
        assert_eq!(at + len, l.len());
        assert!(spans.iter().all(|(at, _)| at % 8 == 0));
    }

    #[test]
    fn sizes_are_checked() {
        for (ring, buffers) in [(0, 0), (2048, 0), (5000, 0), (32 << 20, 0), (4096, 100), (4096, MAX_BUFFERS + 4096)] {
            assert_eq!(Layout::new(ring, buffers), None, "{ring} {buffers}");
        }
        assert!(Layout::new(MIN_RING, 0).is_some() && Layout::new(MAX_RING, MAX_BUFFERS).is_some());
    }
}
