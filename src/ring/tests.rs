// SPDX-License-Identifier: MIT
use super::*;
use crate::layout::{Layout, Side};
use crate::mem::Region;

struct Memory {
    region: Region,
    layout: Layout,
    _bytes: Box<[u64]>,
}

fn memory(ring: u32) -> Memory {
    let layout = Layout::new(ring, 4096).unwrap();
    let mut bytes = vec![0u64; layout.len() / 8].into_boxed_slice();
    // SAFETY: the box stays where it is for as long as the region is used.
    let region = unsafe { Region::new(bytes.as_mut_ptr().cast(), layout.len()) };
    Memory { region, layout, _bytes: bytes }
}

fn bytes(seed: usize, n: usize) -> Vec<u8> {
    (0..n).map(|i| (seed * 31 + i * 7) as u8).collect()
}

#[test]
fn records_of_every_length_survive_the_wrap() {
    let m = memory(4096);
    let at = m.layout.records(Side::Host);
    let (mut tx, mut rx) = (Producer::new(at), Consumer::new(at));
    let mut out = Vec::new();
    for n in 0..5000 {
        let len = n * 13 % (max_record(4096) + 1);
        let data = bytes(n, len);
        let h = Header { len: len as u32, kind: 3, flags: 1, extra: n as u16, arg: n as u64 };
        let (a, b) = data.split_at(len / 3);
        assert!(tx.push(&m.region, &h, [a, b]).unwrap());
        assert_eq!(rx.peek(&m.region).unwrap(), Some(h));
        out.clear();
        rx.take(&m.region, &h, &mut out);
        assert!(out == data, "record {n}");
    }
    assert_eq!(rx.peek(&m.region).unwrap(), None);
}

#[test]
fn a_full_ring_takes_nothing_and_an_emptied_one_everything_again() {
    let m = memory(4096);
    let at = m.layout.records(Side::Guest);
    let (mut tx, mut rx) = (Producer::new(at), Consumer::new(at));
    let h = Header { len: 100, ..Default::default() };
    let data = bytes(1, 100);
    for _ in 0..3 {
        let mut n = 0;
        while tx.push(&m.region, &h, [&data, &[]]).unwrap() {
            n += 1;
        }
        assert_eq!(n, 4096 / 128);
        let mut out = Vec::new();
        for _ in 0..n {
            let h = rx.peek(&m.region).unwrap().unwrap();
            rx.take(&m.region, &h, &mut out);
        }
        assert_eq!((rx.peek(&m.region).unwrap(), out.len()), (None, n * 100));
    }
}

#[test]
fn positions_that_lie_are_refused() {
    let m = memory(4096);
    let at = m.layout.records(Side::Host);
    for lie in [4097, 4112, 8, u64::MAX, 1 << 63] {
        m.region.store(at.tail, lie);
        assert!(Consumer::new(at).peek(&m.region).is_err(), "tail {lie}");
    }
    m.region.store(at.tail, 0);
    let h = Header { len: 1000, ..Default::default() };
    for lie in [1, 1 << 20, u64::MAX] {
        m.region.store(at.head, 0);
        let mut tx = Producer::new(at);
        let data = bytes(0, 1000);
        for _ in 0..3 {
            assert!(tx.push(&m.region, &h, [&data, &[]]).unwrap());
        }
        tx.push(&m.region, &Header { len: 900, ..h }, [&data[..900], &[]]).unwrap();
        m.region.store(at.head, tx.tail.wrapping_add(lie));
        assert!(tx.push(&m.region, &h, [&data, &[]]).is_err(), "head {lie}");
    }
    // A position that goes back after it was believed.
    m.region.store(at.head, 0);
    m.region.store(at.tail, 0);
    let (mut tx, mut rx) = (Producer::new(at), Consumer::new(at));
    assert!(tx.push(&m.region, &Header::default(), [&[], &[]]).unwrap());
    let h = rx.peek(&m.region).unwrap().unwrap();
    rx.take(&m.region, &h, &mut Vec::new());
    m.region.store(at.tail, 0);
    assert!(rx.peek(&m.region).is_err());
}

#[test]
fn lengths_that_lie_are_refused_and_a_length_is_read_once() {
    let m = memory(4096);
    let at = m.layout.records(Side::Host);
    for lie in [17, 33, max_record(4096) as u32 + 1, u32::MAX, u32::MAX - 15] {
        m.region.copy_in(at.data, &Header { len: lie, ..Default::default() }.encode());
        m.region.store(at.tail, 32);
        assert!(Consumer::new(at).peek(&m.region).is_err(), "length {lie}");
    }
    let mut rx = Consumer::new(at);
    m.region.copy_in(at.data, &Header { len: 16, ..Default::default() }.encode());
    let h = rx.peek(&m.region).unwrap().unwrap();
    m.region.copy_in(at.data, &Header { len: u32::MAX, ..Default::default() }.encode());
    let mut out = Vec::new();
    rx.take(&m.region, &h, &mut out);
    assert_eq!(out.len(), 16, "the length that was checked is the one that is used");
}

#[test]
fn more_buffers_back_than_were_out_are_refused() {
    let m = memory(4096);
    let at = m.layout.give_back(Side::Guest);
    let (mut tx, mut rx) = (GiveBack::new(at), GiveBack::new(at));
    for round in 0..3u64 {
        for i in 0..MAX_BLOCKS as u64 {
            tx.push(&m.region, round + i).unwrap();
        }
        assert!(tx.push(&m.region, 9).is_err(), "the owner does not take them");
        for i in 0..MAX_BLOCKS as u64 {
            assert_eq!(rx.pop(&m.region).unwrap(), Some(round + i));
        }
        assert_eq!(rx.pop(&m.region).unwrap(), None);
    }
    m.region.store(at.tail, 3 * MAX_BLOCKS as u64 + 1025);
    assert!(rx.pop(&m.region).is_err());
    m.region.store(at.tail, 1);
    assert!(rx.pop(&m.region).is_err());
}

#[test]
fn a_ring_between_two_threads_keeps_every_byte() {
    let m = memory(8192);
    let at = m.layout.records(Side::Host);
    let region = m.region;
    let n = 20_000usize;
    let t = std::thread::spawn(move || {
        let mut tx = Producer::new(at);
        for i in 0..n {
            let d = bytes(i, i % 200);
            while !tx.push(&region, &Header { len: d.len() as u32, arg: i as u64, ..Default::default() }, [&d, &[]]).unwrap() {
                std::thread::yield_now();
            }
        }
    });
    let mut rx = Consumer::new(at);
    let mut out = Vec::new();
    for i in 0..n {
        let h = loop {
            match rx.peek(&m.region).unwrap() {
                Some(h) => break h,
                None => std::thread::yield_now(),
            }
        };
        out.clear();
        rx.take(&m.region, &h, &mut out);
        assert!(h.arg == i as u64 && out == bytes(i, i % 200), "record {i}");
    }
    t.join().unwrap();
}
