// SPDX-License-Identifier: MIT
//! Whose turn it is. Unlike a mutex it is waited for with a time limit, and it may be kept
//! from one call to the next: a message that is half out keeps it until the rest is.

use std::sync::atomic::{AtomicU32, Ordering::{Acquire, Relaxed, Release}};
use std::sync::{Condvar, Mutex};

use crate::sys::Deadline;

const FREE: u32 = 0;
const TAKEN: u32 = 1;
/// Taken, and somebody may wait.
const AWAITED: u32 = 2;

#[derive(Default)]
pub struct Floor {
    state: AtomicU32,
    waiting: Mutex<()>,
    freed: Condvar,
}

impl Floor {
    #[inline]
    pub fn try_take(&self) -> bool {
        self.state.compare_exchange(FREE, TAKEN, Acquire, Relaxed).is_ok()
    }

    /// Waits for it. False when the time is up, or when `other` has something better to do.
    #[inline]
    pub fn take(&self, until: Deadline, other: impl Fn() -> bool) -> bool {
        self.try_take() || self.wait(until, other)
    }

    #[cold]
    fn wait(&self, until: Deadline, other: impl Fn() -> bool) -> bool {
        let mut g = self.waiting.lock().unwrap();
        loop {
            if self.state.swap(AWAITED, Acquire) == FREE {
                return true;
            }
            if other() || until.passed() {
                return false;
            }
            g = match until.left() {
                Some(d) => self.freed.wait_timeout(g, d).unwrap().0,
                None => self.freed.wait(g).unwrap(),
            };
        }
    }

    #[inline]
    pub fn leave(&self) {
        if self.state.swap(FREE, Release) == AWAITED {
            // Whoever is about to wait has this lock until it does.
            drop(self.waiting.lock().unwrap());
            self.freed.notify_one();
        }
    }

    /// Lets everybody who waits ask `other` again.
    pub fn stir(&self) {
        drop(self.waiting.lock().unwrap());
        self.freed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    #[test]
    fn one_at_a_time_and_nobody_waits_past_its_time() {
        let f = Floor::default();
        let mut n = 0u64;
        let at = &raw mut n as usize;
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..20_000 {
                        assert!(f.take(Deadline::after(None), || false));
                        // SAFETY: only who has the floor touches the number.
                        unsafe { *(at as *mut u64) += 1 };
                        f.leave();
                    }
                });
            }
        });
        assert_eq!(n, 80_000);
        assert!(f.try_take());
        let t = Instant::now();
        assert!(!f.take(Deadline::after(Some(Duration::from_millis(40))), || false));
        assert!((35..1000).contains(&t.elapsed().as_millis()), "{:?}", t.elapsed());
    }
}
