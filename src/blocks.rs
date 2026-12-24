// SPDX-License-Identifier: MIT
//! Which parts of this side's buffer area are in use. This never is in shared memory: what the
//! other side gives back is looked up here and believed only when it is out.

use crate::layout::MAX_BLOCKS;
use crate::ring::Broken;

/// Every buffer starts at a multiple of this, one cache line.
pub const GRAIN: usize = 64;

const NOT_OUT: Broken = Broken("a buffer came back that was not out");

#[derive(Debug, Clone, Copy)]
struct Block {
    at: usize,
    len: usize,
    state: State,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum State {
    /// Nobody else knows of it.
    Mine,
    /// On its way out, and whether the other side gave it back before the send returned.
    Leaving { back: bool },
    /// Sent, and not back yet.
    Out,
}

pub struct Blocks {
    size: usize,
    /// In order of `at`.
    used: Vec<Block>,
}

impl Blocks {
    pub fn new(size: usize) -> Blocks {
        Blocks { size, used: Vec::with_capacity(MAX_BLOCKS) }
    }

    /// The offset of `len` free bytes, or nothing while there is no such room.
    pub fn take(&mut self, len: usize) -> Option<usize> {
        let len = len.max(1).checked_next_multiple_of(GRAIN)?;
        if self.used.len() == MAX_BLOCKS {
            return None;
        }
        let mut at = 0;
        let mut i = 0;
        while i < self.used.len() && self.used[i].at - at < len {
            at = self.used[i].at + self.used[i].len;
            i += 1;
        }
        if self.size - at < len {
            return None;
        }
        self.used.insert(i, Block { at, len, state: State::Mine });
        Some(at)
    }

    fn find(&self, at: usize) -> Option<usize> {
        self.used.binary_search_by_key(&at, |b| b.at).ok()
    }

    /// Before the record that hands a buffer over: from then on it may come back. Its room is
    /// not free before the send is over, whatever the other side says meanwhile.
    pub fn leaves(&mut self, at: usize) {
        if let Some(i) = self.find(at) {
            self.used[i].state = State::Leaving { back: false };
        }
    }

    /// After the send, and whether the record went out. True when the room is free already.
    pub fn left(&mut self, at: usize, sent: bool) -> Result<bool, Broken> {
        let Some(i) = self.find(at) else { return Ok(false) };
        match (self.used[i].state, sent) {
            (State::Leaving { back: true }, true) => {
                self.used.remove(i);
                Ok(true)
            }
            (_, true) => {
                self.used[i].state = State::Out;
                Ok(false)
            }
            (was, false) => {
                self.used[i].state = State::Mine;
                if was == (State::Leaving { back: true }) { Err(NOT_OUT) } else { Ok(false) }
            }
        }
    }

    /// A buffer this side did not send.
    pub fn free(&mut self, at: usize) {
        if let Some(i) = self.find(at) {
            self.used.remove(i);
        }
    }

    /// A buffer the other side says it is done with.
    pub fn came_back(&mut self, at: u64) -> Result<(), Broken> {
        let i = usize::try_from(at).ok().and_then(|at| self.find(at)).ok_or(NOT_OUT)?;
        match &mut self.used[i].state {
            State::Out => drop(self.used.remove(i)),
            State::Leaving { back } if !*back => *back = true,
            _ => return Err(NOT_OUT),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn room_is_reused_and_never_given_twice() {
        let mut b = Blocks::new(1024);
        let v: Vec<usize> = std::iter::from_fn(|| b.take(100)).collect();
        assert_eq!(v, [0, 128, 256, 384, 512, 640, 768, 896]);
        b.free(256);
        b.free(384);
        assert_eq!((b.take(300), b.take(256), b.take(1)), (None, Some(256), None));
        assert_eq!(b.take(usize::MAX), None);
        let mut none = Blocks::new(0);
        assert_eq!((none.take(0), none.take(1)), (None, None));
    }

    #[test]
    fn only_what_is_out_comes_back() {
        let mut b = Blocks::new(1 << 20);
        let at = b.take(64).unwrap() as u64;
        assert!(b.came_back(at).is_err(), "it was never sent");
        b.leaves(at as usize);
        assert!(!b.left(at as usize, true).unwrap());
        for lie in [at + 64, at + 1, u64::MAX, 1 << 40] {
            assert!(b.came_back(lie).is_err(), "{lie}");
        }
        b.came_back(at).unwrap();
        assert!(b.came_back(at).is_err(), "twice");
    }

    #[test]
    fn one_that_comes_back_while_it_is_sent_is_nobody_elses_before_the_send_is_over() {
        let mut b = Blocks::new(128);
        let at = b.take(128).unwrap();
        b.leaves(at);
        b.came_back(at as u64).unwrap();
        assert!(b.came_back(at as u64).is_err(), "twice");
        assert_eq!(b.take(1), None, "the sender still has it");
        assert!(b.left(at, true).unwrap() && b.take(128) == Some(at));
        b.leaves(at);
        b.came_back(at as u64).unwrap();
        assert!(b.left(at, false).is_err(), "it never went out, so nobody can have given it back");
        assert_eq!(b.take(1), None);
        b.free(at);
        assert_eq!(b.take(1), Some(at));
    }

    #[test]
    fn the_number_of_buffers_is_bounded() {
        let mut b = Blocks::new(1 << 30);
        assert_eq!(std::iter::from_fn(|| b.take(1)).count(), MAX_BLOCKS);
    }
}
