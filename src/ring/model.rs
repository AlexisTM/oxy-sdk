// SPDX-License-Identifier: MIT
//! Every order in which two sides can run the ring and the sleep and wake protocol, over a
//! memory with store buffers as x86 has them: a store is seen by others only later, unless a
//! fence or a locked instruction waits for it. A doorbell waits in the same buffer.
//!
//! A side is a function of the values its loads return, so a state is the memory, the buffers,
//! the bells and what each side has seen so far; a side is run again from its start to learn
//! its next step, which ends the run by unwinding.

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::rc::Rc;

use super::*;
use crate::layout::{Layout, Side};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    Load(usize),
    Store(usize, u64),
    Swap(usize, u64),
    Fence,
    Ring,
    Sleep,
    Done,
}

struct Next(Step);

/// Memory as one side sees it while it runs again.
struct Replay {
    seen: Rc<Vec<u64>>,
    at: Cell<usize>,
    /// False: the program under test forgets its fences.
    fences: bool,
}

impl Replay {
    fn step(&self, s: Step) -> u64 {
        match self.seen.get(self.at.get()) {
            Some(v) => {
                self.at.set(self.at.get() + 1);
                *v
            }
            None => resume_unwind(Box::new(Next(s))),
        }
    }
}

impl Shared for Replay {
    fn load(&self, at: usize) -> u64 {
        self.step(Step::Load(at))
    }
    fn store(&self, at: usize, v: u64) {
        self.step(Step::Store(at, v));
    }
    fn swap(&self, at: usize, v: u64) -> u64 {
        self.step(Step::Swap(at, v))
    }
    fn fence(&self) {
        if self.fences {
            self.step(Step::Fence);
        }
    }
    fn copy_in(&self, at: usize, data: &[u8]) {
        for (i, w) in data.chunks(8).enumerate() {
            let mut b = [0; 8];
            b[..w.len()].copy_from_slice(w);
            self.store(at + i * 8, u64::from_le_bytes(b));
        }
    }
    fn copy_out(&self, at: usize, len: usize, out: &mut Vec<u8>) {
        for i in (0..len).step_by(8) {
            let w = self.load(at + i).to_le_bytes();
            out.extend_from_slice(&w[..(len - i).min(8)]);
        }
    }
}

type Program = fn(&Replay);

#[derive(Clone, PartialEq, Eq, Hash)]
struct State {
    memory: BTreeMap<usize, u64>,
    /// Stores and rings (address 0 is no word of a region) not yet seen by the other side.
    buffers: [VecDeque<(usize, u64)>; 2],
    bells: [bool; 2],
    seen: [Rc<Vec<u64>>; 2],
}

const BELL: usize = usize::MAX;

struct Outcome {
    states: usize,
    /// A state in which both sleep for good, as what each has done.
    stuck: Option<String>,
}

fn explore(programs: [Program; 2], fences: bool) -> Outcome {
    let start = State { memory: BTreeMap::new(), buffers: Default::default(), bells: [false; 2], seen: Default::default() };
    let mut known = HashSet::from([start.clone()]);
    let mut todo = vec![start];
    let mut next: HashMap<(usize, Rc<Vec<u64>>), Step> = HashMap::new();
    let mut stuck = None;
    while let Some(s) = todo.pop() {
        let mut moved = false;
        let mut done = 0;
        let mut go = |n: State| {
            moved = true;
            if known.insert(n.clone()) {
                todo.push(n);
            }
        };
        for me in 0..2 {
            // The oldest store of this side reaches memory.
            if let Some(&(at, v)) = s.buffers[me].front() {
                let mut n = s.clone();
                n.buffers[me].pop_front();
                if at == BELL {
                    n.bells[1 - me] = true;
                } else {
                    n.memory.insert(at, v);
                }
                go(n);
            }
            let step = *next.entry((me, s.seen[me].clone())).or_insert_with(|| {
                let r = Replay { seen: s.seen[me].clone(), at: Cell::new(0), fences };
                match catch_unwind(AssertUnwindSafe(|| programs[me](&r))) {
                    Ok(()) => Step::Done,
                    Err(e) => match e.downcast::<Next>() {
                        Ok(n) => n.0,
                        Err(e) => resume_unwind(e),
                    },
                }
            });
            let empty = s.buffers[me].is_empty();
            let value = match step {
                Step::Done => {
                    done += 1;
                    continue;
                }
                Step::Load(at) => s.buffers[me].iter().rev().find(|b| b.0 == at).map(|b| b.1).or(s.memory.get(&at).copied()).unwrap_or(0),
                Step::Swap(at, _) if empty => s.memory.get(&at).copied().unwrap_or(0),
                Step::Sleep if s.bells[me] => 0,
                Step::Fence if empty => 0,
                Step::Store(..) | Step::Ring => 0,
                Step::Swap(..) | Step::Sleep | Step::Fence => continue,
            };
            let mut n = s.clone();
            match step {
                Step::Store(at, v) => n.buffers[me].push_back((at, v)),
                Step::Ring => n.buffers[me].push_back((BELL, 0)),
                Step::Swap(at, v) => {
                    n.memory.insert(at, v);
                }
                Step::Sleep => n.bells[me] = false,
                _ => {}
            }
            Rc::make_mut(&mut n.seen[me]).push(value);
            go(n);
        }
        if !moved && done < 2 {
            stuck.get_or_insert_with(|| format!("after {} and {} steps", s.seen[0].len(), s.seen[1].len()));
        }
    }
    Outcome { states: known.len(), stuck }
}

const COUNT: u64 = 4;

/// Two records fit, so the ring fills, empties and wraps on the way.
fn small() -> (RingAt, usize, usize) {
    let l = Layout::new(4096, 0).unwrap();
    (RingAt { size: 64, ..l.records(Side::Host) }, l.asleep(Side::Host), l.asleep(Side::Guest))
}

fn wait<T>(r: &Replay, asleep: usize, mut look: impl FnMut() -> Option<T>) -> T {
    loop {
        if let Some(t) = look() {
            return t;
        }
        if let Some(t) = sleep_unless(r, asleep, &mut look, || {
            r.step(Step::Sleep);
        }) {
            return t;
        }
    }
}

fn sends(r: &Replay) {
    let (at, me, peer) = small();
    let mut tx = Producer::new(at);
    for i in 0..COUNT {
        let h = Header { len: 0, arg: i + 1, ..Default::default() };
        wait(r, me, || tx.push(r, &h, [&[], &[]]).unwrap().then_some(()));
        if must_wake(r, peer) {
            r.step(Step::Ring);
        }
    }
}

fn receives(r: &Replay) {
    let (at, peer, me) = small();
    let mut rx = Consumer::new(at);
    for i in 0..COUNT {
        let h = wait(r, me, || rx.peek(r).unwrap());
        assert_eq!((h.arg, h.len), (i + 1, 0), "a record is seen whole and in order");
        rx.take(r, &h, &mut Vec::new());
        if must_wake(r, peer) {
            r.step(Step::Ring);
        }
    }
}

/// Each side answers the other: both sleep and both ring.
fn asks(r: &Replay) {
    let l = Layout::new(4096, 0).unwrap();
    let (mut tx, mut rx) = (Producer::new(l.records(Side::Host)), Consumer::new(l.records(Side::Guest)));
    for i in 0..2 {
        assert!(tx.push(r, &Header { arg: i, ..Default::default() }, [&[], &[]]).unwrap());
        if must_wake(r, l.asleep(Side::Guest)) {
            r.step(Step::Ring);
        }
        let h = wait(r, l.asleep(Side::Host), || rx.peek(r).unwrap());
        assert_eq!(h.arg, i + 10);
        rx.take(r, &h, &mut Vec::new());
    }
}

fn answers(r: &Replay) {
    let l = Layout::new(4096, 0).unwrap();
    let (mut tx, mut rx) = (Producer::new(l.records(Side::Guest)), Consumer::new(l.records(Side::Host)));
    for i in 0..2 {
        let h = wait(r, l.asleep(Side::Guest), || rx.peek(r).unwrap());
        assert_eq!(h.arg, i);
        rx.take(r, &h, &mut Vec::new());
        assert!(tx.push(r, &Header { arg: h.arg + 10, ..Default::default() }, [&[], &[]]).unwrap());
        if must_wake(r, l.asleep(Side::Host)) {
            r.step(Step::Ring);
        }
    }
}

/// An owner out of buffers waits for one to come back.
fn lends(r: &Replay) {
    let l = Layout::new(4096, 0).unwrap();
    let mut back = GiveBack::new(l.give_back(Side::Guest));
    for i in 0..3 {
        let v = wait(r, l.asleep(Side::Host), || back.pop(r).unwrap());
        assert_eq!(v, i * 64);
    }
}

fn returns(r: &Replay) {
    let l = Layout::new(4096, 0).unwrap();
    let mut back = GiveBack::new(l.give_back(Side::Guest));
    for i in 0..3 {
        back.push(r, i * 64).unwrap();
        if must_wake(r, l.asleep(Side::Host)) {
            r.step(Step::Ring);
        }
    }
}

#[test]
fn no_order_of_steps_loses_a_wakeup() {
    for (name, programs) in [("a ring that fills", [sends as Program, receives as Program]), ("question and answer", [asks, answers]), ("buffers that come back", [lends, returns])] {
        let o = explore(programs, true);
        println!("{name}: {} states", o.states);
        assert!(o.states > 100, "{name}: the model does not run");
        assert_eq!(o.stuck, None, "{name}: both sleep");
    }
}

#[test]
fn the_model_sees_what_a_missing_fence_does() {
    assert!(explore([sends, receives], false).stuck.is_some());
}
