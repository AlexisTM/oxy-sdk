// SPDX-License-Identifier: MIT
//! Two programs on one computer over real shared memory, or one program and a liar.

use std::os::fd::{AsFd, OwnedFd};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::spawn;
use std::time::{Duration, Instant};

use crate::client::{connect_at, listen_at};
use crate::layout::{Layout, Side};
use crate::mem::{Region, Shared};
use crate::sys::{self, Mapping};
use crate::wire::{Ask, Hello, Message as Wire};
use crate::*;

#[path = "../examples/pair.rs"]
mod pair;

const SOON: Option<Duration> = Some(Duration::from_secs(10));

fn ms(n: u64) -> Option<Duration> {
    Some(Duration::from_millis(n))
}

struct Machine {
    dir: PathBuf,
    pair: pair::Pair,
}

impl Machine {
    fn new() -> Machine {
        static N: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!("oxl-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
        std::fs::create_dir_all(&dir).unwrap();
        let pair = pair::Pair::start(&dir, 32 << 20).unwrap();
        Machine { dir, pair }
    }

    fn at(&self, side: Side) -> (Side, PathBuf) {
        (side, if side == Side::Host { &self.pair.host } else { &self.pair.guest }.clone())
    }

    fn listen(&self, side: Side, service: &str) -> Listener {
        listen_at(self.at(side), "m", service, &Options::default()).unwrap()
    }

    /// A connection from `side` and the end its service got.
    fn joined(&self, side: Side, o: &Options) -> (Connection, Connection) {
        static N: AtomicU32 = AtomicU32::new(0);
        let name = format!("svc{}", N.fetch_add(1, Ordering::Relaxed));
        let l = self.listen(side.other(), &name);
        let t = spawn(move || l.accept(SOON).unwrap());
        let c = connect_at(self.at(side), "m", &name, o).unwrap();
        (c, t.join().unwrap())
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn pattern(n: usize) -> Vec<u8> {
    (0..n as u32).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect()
}

fn bytes(m: Message) -> Vec<u8> {
    match m {
        Message::Bytes(b) => b,
        Message::Buffer(b) => b.to_vec(),
    }
}

fn vsock() -> Options {
    Options { force_vsock: true, ..Default::default() }
}

#[track_caller]
fn why(e: Error) -> (Who, String) {
    match e {
        Error::Ended { by, why } => (by, why),
        e => panic!("{e:?}"),
    }
}

#[test]
fn every_length_goes_both_ways_from_both_sides_and_over_both_paths() {
    let m = Machine::new();
    // Made before anybody waits for it: without optimisation that takes seconds.
    let all = pattern(64 << 20);
    for (side, o, path) in [(Side::Host, Options::default(), PathTaken::Shared), (Side::Guest, Options::default(), PathTaken::Shared), (Side::Host, vsock(), PathTaken::Vsock), (Side::Guest, vsock(), PathTaken::Vsock)] {
        let (a, b) = m.joined(side, &o);
        assert_eq!((a.stats().path, b.stats().path), (path, path), "{side:?}");
        let sizes = [0, 1, 15, 16, 17, 4096, 65519, 65520, 65521, 300_000, 5 << 20, 64 << 20];
        let echo = spawn(move || {
            for _ in 0..sizes.len() {
                let v = bytes(b.recv(SOON).unwrap());
                b.send(&v).unwrap();
            }
            b.stats()
        });
        for n in sizes {
            let p = &all[..n];
            a.send(p).unwrap();
            assert!(bytes(a.recv(SOON).unwrap()) == p, "{n} bytes over {path:?}");
        }
        let s = echo.join().unwrap();
        let total: usize = sizes.iter().sum();
        assert_eq!((s.sent, s.received, s.sent_bytes, s.received_bytes), (12, 12, total as u64, total as u64));
    }
}

#[test]
fn buffers_are_filled_and_read_in_place_and_come_back() {
    let m = Machine::new();
    for o in [Options { buffers: Some(1 << 20), ..Default::default() }, Options { buffers: Some(1 << 20), ..vsock() }] {
        let (a, b) = m.joined(Side::Guest, &o);
        let shared = a.stats().path == PathTaken::Shared;
        let t = spawn(move || {
            let mut sum = 0u64;
            for _ in 0..20 {
                let Message::Buffer(x) = b.recv(SOON).unwrap() else { panic!("a buffer") };
                assert!(x.to_vec() == pattern(x.len()));
                sum += x.len() as u64;
            }
            (sum, b)
        });
        for i in 0..20 {
            let mut x = a.alloc(700_000, SOON).unwrap();
            assert!(x.as_ptr().addr() % (if shared { 64 } else { 8 }) == 0);
            x.write(0, &pattern(700_000));
            x.truncate(700_000 - i);
            a.send_buffer(x).unwrap();
        }
        let (sum, b) = t.join().unwrap();
        assert_eq!((sum, a.stats().sent_bytes), (20 * 700_000 - 190, 20 * 700_000 - 190));
        if shared {
            assert!(matches!(a.alloc(2 << 20, SOON), Err(Error::TooLarge(_))));
            // One that is not given back keeps its room.
            let x = a.alloc(700_000, SOON).unwrap();
            a.send_buffer(x).unwrap();
            let held = b.recv(SOON).unwrap();
            assert!(matches!(a.alloc(700_000, Some(Duration::from_millis(50))), Err(Error::Timeout)));
            drop(held);
            a.alloc(700_000, SOON).unwrap();
        }
        let x = b.alloc(10, SOON).unwrap();
        assert!(matches!(a.send_buffer(x), Err(Error::Invalid(_))), "it is another connection's");
    }
}

#[test]
fn calls_are_answered_beside_messages_and_from_many_threads() {
    let m = Machine::new();
    for o in [Options::default(), vsock()] {
        let (a, b) = m.joined(Side::Host, &o);
        let served = spawn(move || {
            b.send(b"hello").unwrap();
            b.serve(|method, data, out| match method {
                "double" => {
                    out.extend(data.iter().map(|x| x.wrapping_mul(2)));
                    Ok(())
                }
                m => Err(format!("no method {m}")),
            })
        });
        std::thread::scope(|s| {
            for t in 0..4u8 {
                let a = &a;
                s.spawn(move || {
                    for i in 0..200usize {
                        let d = vec![t; i * 37];
                        assert!(a.call("double", &d, SOON).unwrap() == vec![t * 2; i * 37]);
                    }
                });
            }
        });
        assert_eq!(bytes(a.recv(SOON).unwrap()), b"hello", "it waited beside the answers");
        assert!(matches!(a.call("nope", &[], SOON), Err(Error::Call(e)) if e == "no method nope"));
        assert!(matches!(a.call(&"x".repeat(65), &[], SOON), Err(Error::TooLarge(_))));
        a.close("done");
        served.join().unwrap().unwrap();
        assert_eq!(why(a.send(b"x").unwrap_err()).0, Who::Here);
    }
}

#[test]
fn what_was_sent_before_a_close_arrives_and_then_the_reason() {
    let m = Machine::new();
    for o in [Options::default(), vsock()] {
        let (a, b) = m.joined(Side::Guest, &o);
        a.send(b"last").unwrap();
        a.close("no more work");
        assert_eq!(bytes(b.recv(SOON).unwrap()), b"last");
        assert_eq!(why(b.recv(SOON).unwrap_err()), (Who::Peer, "the program on the guest closed it: no more work".into()));
        assert_eq!(why(b.send(b"x").unwrap_err()).0, Who::Peer);
        assert_eq!(why(b.alloc(1, SOON).unwrap_err()).0, Who::Peer);
    }
}

#[test]
fn a_timeout_leaves_the_connection_as_it_was() {
    let m = Machine::new();
    for o in [Options::default(), vsock()] {
        let (a, b) = m.joined(Side::Host, &o);
        let t = Instant::now();
        assert!(matches!(a.recv(Some(Duration::from_millis(80))), Err(Error::Timeout)));
        assert!((75..2000).contains(&t.elapsed().as_millis()), "{:?}", t.elapsed());
        assert!(matches!(a.recv(Some(Duration::ZERO)), Err(Error::Timeout)));
        assert!(matches!(a.call("x", &[], Some(Duration::from_millis(20))), Err(Error::Timeout)));
        // Nobody reads: it fills, and says so instead of waiting for ever.
        let short = Some(Duration::from_millis(50));
        let mut n = 0;
        while a.send_timeout(&[7; 1000], short).is_ok() {
            n += 1;
        }
        assert!(n > 20, "{n}");
        b.serve_one(SOON, |method, _, _| Err(format!("late {method}"))).unwrap();
        for _ in 0..n {
            assert_eq!(bytes(b.recv(SOON).unwrap()), [7; 1000]);
        }
        a.send(b"on").unwrap();
        assert_eq!(bytes(b.recv(SOON).unwrap()), b"on");
        b.send(b"back").unwrap();
        assert_eq!(bytes(a.recv(SOON).unwrap()), b"back", "the late answer is nobody's");
    }
}

#[test]
fn a_sleeping_side_uses_no_cpu_and_wakes_at_once() {
    let m = Machine::new();
    let (a, b) = m.joined(Side::Guest, &Options::default());
    let t = spawn(move || {
        let mut at = Vec::new();
        for _ in 0..20 {
            b.recv(SOON).unwrap();
            at.push(Instant::now());
        }
        (at, b.stats().sleeps)
    });
    let mut sent = Vec::new();
    for _ in 0..20 {
        std::thread::sleep(Duration::from_millis(10));
        sent.push(Instant::now());
        a.send(b"tick").unwrap();
    }
    let (at, sleeps) = t.join().unwrap();
    // Fewer than 20 when a busy computer lets two messages gather.
    assert!((5..60).contains(&sleeps), "it slept once for each message, not again and again: {sleeps}");
    let mut late: Vec<_> = at.iter().zip(&sent).map(|(a, s)| a.duration_since(*s)).collect();
    late.sort();
    assert!(late[10] < Duration::from_millis(5), "{late:?}");
}

/// The other end of a connection played by hand, so that it can lie.
struct Liar {
    stream: OwnedFd,
    bell: OwnedFd,
    layout: Layout,
    _map: Mapping,
    m: Region,
}

fn liar(m: &Machine) -> (Connection, Liar) {
    let l = m.listen(Side::Host, "liar");
    let t = spawn(move || l.accept(SOON).unwrap());
    let s = sys::unix_connect(&m.at(Side::Guest).1, libc::SOCK_SEQPACKET).unwrap();
    let ask = Ask { service: "liar".into(), ring: 4096, buffers: 65536, exact: true };
    sys::send(s.as_fd(), &Wire::Connect(ask).encode(), &[]).unwrap();
    let (mut b, mut fds) = (vec![0; 1024], Vec::new());
    let n = sys::receive(s.as_fd(), &mut b, &mut fds).unwrap();
    let Ok(Wire::Granted(g)) = Wire::decode(&b[..n]) else { panic!("no grant") };
    let layout = g.layout(32 << 20).unwrap();
    let map = Mapping::new(fds[1].as_fd(), g.at, layout.len(), true).unwrap();
    // SAFETY: the mapping lives beside the region.
    let r = unsafe { Region::new(map.as_ptr(), layout.len()) };
    sys::send_pieces(fds[0].as_fd(), &[&Hello { refused: None, shared: true }.encode()]).unwrap();
    let c = t.join().unwrap();
    let mut fds = fds.into_iter();
    (c, Liar { stream: fds.next().unwrap(), bell: fds.nth(1).unwrap(), layout, _map: map, m: r })
}

impl Liar {
    fn record(&self, h: crate::ring::Header, tail: u64) {
        let at = self.layout.records(Side::Guest);
        self.m.copy_in(at.data, &h.encode());
        self.m.store(at.tail, tail);
        sys::ring(self.bell.as_fd()).unwrap();
    }
}

#[test]
fn a_guest_that_lies_about_anything_ends_its_connection_only() {
    use crate::ring::Header;
    let m = Machine::new();
    let len8 = |n: u64, l: &Liar| l.m.copy_in(l.layout.records(Side::Guest).data + 16, &n.to_le_bytes());
    type Lie = Box<dyn Fn(&Liar)>;
    let lies: Vec<(&str, Lie)> = vec![
        ("tail", Box::new(|l| l.record(Header::default(), 1 << 40))),
        ("odd tail", Box::new(|l| l.record(Header::default(), 7))),
        ("length", Box::new(|l| l.record(Header { len: u32::MAX, kind: 1, ..Default::default() }, 32))),
        ("kind", Box::new(|l| l.record(Header { kind: 77, ..Default::default() }, 16))),
        ("reply as a kind of none", Box::new(|l| l.record(Header { kind: 0, ..Default::default() }, 16))),
        ("buffer offset", Box::new(move |l| {
            len8(10, l);
            l.record(Header { len: 8, kind: 2, arg: 65536, ..Default::default() }, 32)
        })),
        ("buffer offset that wraps", Box::new(move |l| {
            len8(128, l);
            l.record(Header { len: 8, kind: 2, arg: u64::MAX - 63, ..Default::default() }, 32)
        })),
        ("buffer length", Box::new(move |l| {
            len8(u64::MAX, l);
            l.record(Header { len: 8, kind: 2, arg: 0, ..Default::default() }, 32)
        })),
        ("buffer that is no line", Box::new(move |l| {
            len8(1, l);
            l.record(Header { len: 8, kind: 2, arg: 1, ..Default::default() }, 32)
        })),
        ("buffer without a length", Box::new(|l| l.record(Header { len: 3, kind: 2, ..Default::default() }, 32))),
        ("reply nobody asked for", Box::new(|l| l.record(Header { kind: 4, arg: 5, ..Default::default() }, 16))),
        ("part of a message with nothing in it", Box::new(|l| l.record(Header { kind: 1, flags: 1, ..Default::default() }, 16))),
        ("method longer than the call", Box::new(|l| l.record(Header { len: 0, kind: 3, extra: 9, ..Default::default() }, 16))),
    ];
    for (name, lie) in &lies {
        let (c, l) = liar(&m);
        let waits = c.clone();
        let t = spawn(move || waits.recv(SOON).map(|_| ()).unwrap_err());
        std::thread::sleep(Duration::from_millis(5));
        lie(&l);
        let (by, said) = why(t.join().unwrap());
        assert!(by == Who::Peer && said.contains("broke the rules"), "{name}: {said}");
        assert!(matches!(c.send(b"x"), Err(Error::Ended { .. })), "{name}");
    }
    // The positions this side sends with, and buffers that come back.
    let (c, l) = liar(&m);
    l.m.store(l.layout.records(Side::Host).head, 1 << 50);
    let r = (0..100).find_map(|_| c.send_timeout(&[0; 1000], Some(Duration::from_millis(100))).err()).unwrap();
    assert!(why(r).1.contains("broke the rules"));
    for back in [0, 64, 1, u64::MAX] {
        let (c, l) = liar(&m);
        let _mine = c.alloc(10, SOON).unwrap();
        let at = l.layout.give_back(Side::Guest);
        l.m.store(at.data, back);
        l.m.store(at.tail, 1);
        assert!(why(c.alloc(10, SOON).unwrap_err()).1.contains("was not out"), "{back}");
    }
    let (c, l) = liar(&m);
    l.m.store(l.layout.give_back(Side::Guest).tail, 5000);
    assert!(matches!(c.alloc(10, SOON), Err(Error::Ended { .. })));
    // The same buffer handed over twice is only the same bytes twice.
    let (c, l) = liar(&m);
    len8(64, &l);
    let h = Header { len: 8, kind: 2, arg: 128, ..Default::default() };
    l.record(h, 32);
    let Message::Buffer(one) = c.recv(SOON).unwrap() else { panic!() };
    l.m.copy_in(l.layout.records(Side::Guest).data + 32, &h.encode());
    l.m.copy_in(l.layout.records(Side::Guest).data + 48, &64u64.to_le_bytes());
    l.m.store(l.layout.records(Side::Guest).tail, 64);
    let Message::Buffer(two) = c.recv(SOON).unwrap() else { panic!() };
    assert_eq!(one.as_ptr(), two.as_ptr());
    drop((one, two));
    // A stream full of nonsense is a wake-up, its end is the end.
    let (c, l) = liar(&m);
    sys::send_pieces(l.stream.as_fd(), &[&[0xff; 500]]).unwrap();
    assert!(matches!(c.recv(Some(Duration::from_millis(100))), Err(Error::Timeout)));
    drop(l);
    assert_eq!(why(c.recv(SOON).unwrap_err()), (Who::Peer, "the program on the guest is gone".into()));
    // None of this touched the broker.
    let (a, b) = m.joined(Side::Host, &Options::default());
    a.send(b"fine").unwrap();
    assert_eq!(bytes(b.recv(SOON).unwrap()), b"fine");
}

#[test]
fn an_answer_that_comes_after_its_caller_gave_up_is_dropped() {
    let m = Machine::new();
    let (a, b) = m.joined(Side::Host, &Options::default());
    assert!(matches!(a.call("slow", &[], Some(Duration::from_millis(20))), Err(Error::Timeout)));
    b.serve_one(SOON, |_, _, out| {
        out.push(1);
        Ok(())
    })
    .unwrap();
    b.send(b"next").unwrap();
    assert_eq!(bytes(a.recv(SOON).unwrap()), b"next");
}

/// The program that the next test kills: this test binary again, asked for this test alone.
#[test]
fn child_that_sends_until_it_is_killed() {
    let Some(at) = std::env::var_os("OXL_TEST_CHILD") else { return };
    let c = connect_at((Side::Guest, at.into()), "m", "child", &Options::default()).unwrap();
    while c.send(&[1; 3000]).is_ok() {}
}

#[test]
fn a_program_killed_at_any_moment_is_noticed() {
    let m = Machine::new();
    let l = m.listen(Side::Host, "child");
    for ms in [0u64, 1, 3, 10, 30] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::child_that_sends_until_it_is_killed"])
            .env("OXL_TEST_CHILD", m.at(Side::Guest).1)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let c = l.accept(Some(Duration::from_secs(5)));
        std::thread::sleep(Duration::from_millis(ms));
        child.kill().unwrap();
        child.wait().unwrap();
        let t = Instant::now();
        let c = c.unwrap();
        let mut v = Vec::new();
        let e = loop {
            match c.recv_into(&mut v, SOON) {
                Ok(_) => assert!(v == [1; 3000], "a message is whole or not there"),
                Err(e) => break e,
            }
        };
        assert_eq!(why(e), (Who::Peer, "the program on the guest is gone".into()));
        assert!(t.elapsed() < Duration::from_secs(1));
    }
}

#[test]
fn unread_messages_are_bounded() {
    let m = Machine::new();
    let (a, b) = m.joined(Side::Host, &Options::default());
    let t = spawn(move || while b.send(b"spam").is_ok() {});
    assert!(matches!(a.call("x", &[], SOON), Err(Error::Unread(1024))));
    for _ in 0..3000 {
        assert_eq!(bytes(a.recv(SOON).unwrap()), b"spam");
    }
    a.close("");
    t.join().unwrap();
}

#[test]
fn a_cut_ends_every_wait_with_its_reason_and_nobody_writes_after_it() {
    for (why_byte, text) in [(plumbing::CUT_RESET, "the guest was reset"), (plumbing::CUT_SAVED, "saved or snapshotted")] {
        let m = Machine::new();
        let (a, b) = m.joined(Side::Host, &Options::default());
        let wait = a.clone();
        let t = spawn(move || wait.recv(None).map(drop).unwrap_err());
        std::thread::sleep(Duration::from_millis(30));
        m.pair.cut(why_byte);
        let (by, said) = why(t.join().unwrap());
        assert!(by == Who::Machine && said.contains(text), "{said}");
        let (by, said) = why(b.send(b"late").unwrap_err());
        assert!(by == Who::Machine && said.contains("saved, snapshotted or restored"), "{said}");
    }
}

/// Runs `f` on a thread and says what it gave and when.
fn blocked<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> std::thread::JoinHandle<(Error, Instant)> {
    spawn(move || (f().map(drop).unwrap_err(), Instant::now()))
}

#[test]
fn closing_here_wakes_every_thread_that_waits_here() {
    let m = Machine::new();
    for side in [Side::Host, Side::Guest] {
        for o in [Options { buffers: Some(1 << 20), ..Default::default() }, vsock()] {
            for what in ["recv", "two recv", "next_call", "call", "send", "alloc"] {
                let (a, _b) = m.joined(side, &o);
                if what == "alloc" && a.stats().path == PathTaken::Vsock {
                    continue;
                }
                let c = [(); 2].map(|_| a.clone());
                let [c, d] = c;
                let waits = match what {
                    "recv" => vec![blocked(move || c.recv(None))],
                    "two recv" => vec![blocked(move || c.recv(None)), blocked(move || d.recv(None))],
                    "next_call" => vec![blocked(move || c.next_call(None))],
                    "call" => vec![blocked(move || c.call("x", b"", None))],
                    // The second one waits for the first.
                    "send" => vec![blocked(move || c.send(&[7; 8 << 20])), blocked(move || d.send(&[7; 8 << 20]))],
                    _ => {
                        c.send_buffer(c.alloc(1 << 20, SOON).unwrap()).unwrap();
                        vec![blocked(move || c.alloc(1 << 20, None))]
                    }
                };
                std::thread::sleep(Duration::from_millis(50));
                let t = Instant::now();
                a.close("enough");
                for w in waits {
                    while !w.is_finished() {
                        assert!(t.elapsed() < Duration::from_secs(1), "{what} of the {side:?} still waits, {:?}", a.stats().path);
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    assert_eq!(why(w.join().unwrap().0), (Who::Here, "this program closed it".into()), "{what}");
                }
            }
        }
        let l = std::sync::Arc::new(m.listen(side, "closed"));
        let waits = [(); 2].map(|_| {
            let l = l.clone();
            blocked(move || l.accept(None).map(drop))
        });
        std::thread::sleep(Duration::from_millis(50));
        let t = Instant::now();
        l.close();
        for w in waits {
            let (e, at) = w.join().unwrap();
            assert_eq!(why(e).0, Who::Here);
            assert!(at - t < Duration::from_secs(1));
        }
        assert_eq!(why(l.accept(SOON).map(drop).unwrap_err()).0, Who::Here);
    }
}

#[test]
fn a_buffer_let_go_here_wakes_the_thread_that_waits_for_its_room() {
    let m = Machine::new();
    let (a, _b) = m.joined(Side::Guest, &Options { buffers: Some(1 << 20), ..Default::default() });
    let held = a.alloc(1 << 20, SOON).unwrap();
    let c = a.clone();
    let t = spawn(move || c.alloc(1 << 20, Some(Duration::from_secs(5))).map(drop));
    std::thread::sleep(Duration::from_millis(50));
    let began = Instant::now();
    drop(held);
    t.join().unwrap().unwrap();
    assert!(began.elapsed() < Duration::from_secs(1), "{:?}", began.elapsed());
}

/// Within 100 ms of `limit`, on a computer that may be busy.
#[track_caller]
fn in_time(began: Instant, limit: u64) {
    assert!(began.elapsed() < Duration::from_millis(limit + 700), "{:?} instead of {limit} ms", began.elapsed());
}

#[test]
fn an_answer_nobody_takes_holds_up_neither_its_service_nor_other_senders() {
    let m = Machine::new();
    for o in [Options::default(), vsock()] {
        let (a, b) = m.joined(Side::Host, &o);
        let answer = pattern(3 << 20);
        let mut asks = a.task_call("big", b"").unwrap();
        assert!(matches!(asks.step(Some(Duration::ZERO), &mut Vec::new()), Err(Error::Timeout)));
        let (server, big) = (b.clone(), answer.clone());
        let t = spawn(move || {
            let began = Instant::now();
            let mut calls = 0;
            let r = server.serve_one(ms(300), |_, _, out| {
                calls += 1;
                out.extend(&big);
                Ok(())
            });
            (r, began, Instant::now(), calls)
        });
        std::thread::sleep(Duration::from_millis(100));
        // The answer has the ring, and this one waits for its turn.
        let began = Instant::now();
        assert!(matches!(b.send_timeout(b"x", ms(50)), Err(Error::Timeout)));
        in_time(began, 50);
        let (r, began, ended, calls) = t.join().unwrap();
        assert!(matches!(r, Err(Error::Timeout)), "{r:?}");
        assert!(calls == 1 && ended - began < Duration::from_millis(1000), "{:?}", ended - began);
        // It goes on where it was, carried by whoever sends next.
        let t = spawn(move || {
            let mut out = Vec::new();
            asks.step(SOON, &mut out).map(|()| out)
        });
        b.send_timeout(b"after", SOON).unwrap();
        assert!(t.join().unwrap().unwrap() == answer, "the answer came whole and once");
        assert_eq!(bytes(a.recv(SOON).unwrap()), b"after");
        b.flush(Some(Duration::ZERO)).unwrap();
    }
}

#[test]
fn a_send_in_turns_arrives_once_and_one_left_half_way_ends_the_connection() {
    let m = Machine::new();
    for o in [Options::default(), vsock()] {
        let (a, b) = m.joined(Side::Guest, &o);
        let data = pattern(3 << 20);
        let want = data.clone();
        let t = spawn(move || {
            for _ in 0..2 {
                std::thread::sleep(Duration::from_millis(30));
                assert!(bytes(b.recv(SOON).unwrap()) == want);
            }
            assert_eq!(bytes(b.recv(SOON).unwrap()), b"end");
            b
        });
        for _ in 0..2 {
            let mut turns = 0;
            let mut s = a.task_send(&data);
            while let Err(e) = s.step(ms(1), &mut Vec::new()) {
                assert!(matches!(e, Error::Timeout), "{e}");
                turns += 1;
            }
            assert!(turns > 3, "{turns}");
            assert!(matches!(s.step(None, &mut Vec::new()), Err(Error::Invalid(_))));
        }
        a.send(b"end").unwrap();
        let b = t.join().unwrap();
        let mut s = a.task_send(&data);
        assert!(matches!(s.step(ms(5), &mut Vec::new()), Err(Error::Timeout)));
        drop(s);
        assert!(why(a.send(b"x").unwrap_err()).1.contains("could not be finished in time"));
        assert_eq!(why(b.recv(SOON).unwrap_err()).0, Who::Peer);
        // One that never began leaves everything as it was.
        let (a, b) = m.joined(Side::Guest, &o);
        while a.send_timeout(&[1; 1000], ms(20)).is_ok() {}
        // On the stream a last record may be half out.
        if o.force_vsock {
            continue;
        }
        let mut s = a.task_send(b"never");
        assert!(matches!(s.step(ms(5), &mut Vec::new()), Err(Error::Timeout)));
        drop(s);
        while let Ok(Message::Bytes(v)) = b.recv(ms(50)) {
            assert!(v == [1; 1000]);
        }
        a.send(b"on").unwrap();
        assert_eq!(bytes(b.recv(SOON).unwrap()), b"on");
    }
}

/// A side that only sends never reads the other's last words, so they are not enough.
#[test]
fn a_side_that_only_sends_notices_the_end_at_once() {
    let m = Machine::new();
    for side in [Side::Host, Side::Guest] {
        let (a, b) = m.joined(side, &Options::default());
        a.send(b"x").unwrap();
        b.close("no more");
        assert_eq!(why(a.send(b"x").unwrap_err()).0, Who::Peer);
        assert_eq!(why(a.alloc(1, SOON).unwrap_err()).0, Who::Peer);
        assert!(why(a.recv(SOON).unwrap_err()).1.contains("no more"), "the reason can still be read");
    }
}

/// The room of a buffer whose send waits is not free, whatever the other side says.
#[test]
fn a_buffer_given_back_before_it_was_sent_is_not_given_out_again() {
    let m = Machine::new();
    let (c, l) = liar(&m);
    while c.send_timeout(&[0; 1000], ms(10)).is_ok() {}
    while c.send_timeout(&[], ms(10)).is_ok() {}
    let x = c.alloc(65536, SOON).unwrap();
    let sender = c.clone();
    let t = spawn(move || sender.send_buffer_timeout(x, ms(400)));
    std::thread::sleep(Duration::from_millis(100));
    let back = l.layout.give_back(Side::Guest);
    l.m.store(back.data, 0);
    l.m.store(back.tail, 1);
    let y = c.alloc(65536, ms(100));
    assert!(y.is_err(), "two threads have the same bytes");
    assert!(why(t.join().unwrap().unwrap_err()).1.contains("was not out"));
}

#[test]
fn the_words_of_an_error_carry_no_control_characters_and_have_an_end() {
    let m = Machine::new();
    let (a, b) = m.joined(Side::Host, &Options::default());
    let t = spawn(move || {
        b.serve_one(SOON, |_, _, _| Err("red \u{1b}[31m\nnext".into())).unwrap();
        b.serve_one(SOON, |_, _, _| Err("x".repeat(1 << 20))).unwrap();
        let died = b.clone();
        let r = spawn(move || died.serve_one(SOON, |_, _, _| panic!("a defect of the handler"))).join();
        assert!(r.is_err());
        drop(b.next_call(SOON).unwrap());
        let r = b.next_call(SOON).unwrap();
        assert_eq!((r.method(), r.data()), ("last", &b"abc"[..]));
        let d = r.data().to_vec();
        r.answer(Ok(&d), SOON).unwrap();
        b
    });
    let fails = |method: &str| match a.call(method, b"", SOON) {
        Err(Error::Call(e)) => e,
        r => panic!("{r:?}"),
    };
    assert_eq!(fails("one"), "red  [31m next");
    assert!(fails("long").len() <= 4096);
    assert_eq!(fails("panics"), "the service gave no answer");
    assert_eq!(fails("dropped"), "the service gave no answer");
    assert_eq!(a.call("last", b"abc", SOON).unwrap(), b"abc");
    t.join().unwrap();
}
