// SPDX-License-Identifier: MIT
//! Threads of one connection that wait. One of them waits in the kernel for the connection's
//! descriptors, the others for it; whoever wakes lets all of them look again.

use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::{Condvar, Mutex};

use crate::sys::{self, Deadline};

#[derive(Default)]
struct State {
    polling: bool,
    turns: u64,
}

pub struct Park {
    st: Mutex<State>,
    turned: Condvar,
    /// Reaches the one that is in the kernel.
    nudge: OwnedFd,
}

impl Park {
    pub fn new() -> std::io::Result<Park> {
        Ok(Park { st: Mutex::default(), turned: Condvar::new(), nudge: sys::eventfd()? })
    }

    /// Take this before looking, and give it to [`Park::wait`] when there was nothing.
    pub fn turn(&self) -> u64 {
        self.st.lock().unwrap().turns
    }

    /// Something changed that other threads of this program may wait for.
    pub fn stir(&self) {
        let polling = {
            let mut s = self.st.lock().unwrap();
            s.turns += 1;
            s.polling
        };
        self.turned.notify_all();
        if polling {
            let _ = sys::ring(self.nudge.as_fd());
        }
    }

    /// What `poll` of [`Park::wait`] waits for beside its own descriptors.
    pub fn nudge(&self) -> BorrowedFd<'_> {
        self.nudge.as_fd()
    }

    /// Sleeps until something may have changed since `turn`, or the time is up. `poll` waits
    /// for the descriptors and takes what woke it.
    pub fn wait<E>(&self, turn: u64, until: Deadline, poll: impl FnOnce() -> Result<(), E>) -> Result<(), E> {
        let mut s = self.st.lock().unwrap();
        if s.turns != turn {
            return Ok(());
        }
        if s.polling {
            match until.left() {
                Some(d) => drop(self.turned.wait_timeout(s, d).unwrap()),
                None => drop(self.turned.wait(s).unwrap()),
            }
            return Ok(());
        }
        s.polling = true;
        drop(s);
        let r = poll();
        let mut s = self.st.lock().unwrap();
        s.polling = false;
        s.turns += 1;
        self.turned.notify_all();
        r
    }
}
