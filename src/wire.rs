// SPDX-License-Identifier: MIT
//! What programs and brokers say to each other, and programs to programs before they begin. Every message is read from a copy, each length
//! is checked, and nothing after the last field is allowed.

use crate::layout::{Layout, PAGE};

/// Version of the messages, the layout and the records together.
pub const VERSION: u8 = 2;
/// Longest message.
pub const MAX_MESSAGE: usize = 32 << 10;
pub const MAX_NAME: usize = 64;
const MAX_TEXT: usize = 1024;
pub const MAX_CONNECTIONS: usize = 64;
pub const MAX_SERVICES: usize = 64;

/// Why a broker or a service said no.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Refusal {
    NoService = 1,
    NotAllowed = 2,
    Full = 3,
    NoMemory = 4,
    Version = 5,
    /// The service itself said no.
    Said = 6,
    NotReady = 7,
    NameTaken = 8,
    Malformed = 9,
}

impl Refusal {
    pub fn from(v: u8) -> Option<Refusal> {
        use Refusal::*;
        [NoService, NotAllowed, Full, NoMemory, Version, Said, NotReady, NameTaken, Malformed].into_iter().find(|r| *r as u8 == v)
    }
}

/// What a client asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ask {
    pub service: String,
    pub ring: u32,
    /// Bytes of buffers for each side.
    pub buffers: u64,
    /// Refuse rather than give less buffer space.
    pub exact: bool,
}

/// A region somebody may use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grant {
    pub at: u64,
    pub ring: u32,
    pub buffers: u64,
    /// Number of the connection's doorbell.
    pub bell: u32,
    pub epoch: u64,
}

impl Grant {
    /// The region's layout when it lies inside `memory` bytes, past the broker's page.
    pub fn layout(&self, memory: u64) -> Option<Layout> {
        let l = Layout::new(self.ring, self.buffers)?;
        let end = self.at.checked_add(l.len() as u64)?;
        (self.at >= PAGE as u64 && self.at % PAGE as u64 == 0 && end <= memory && (self.bell as usize) < MAX_CONNECTIONS).then_some(l)
    }
}

/// A service or a connection, as `oxy link ls` shows them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    Service { guest: bool, name: String, pid: u32 },
    Connection { id: u32, service: String, from_guest: bool, path: PathTaken, pid: u32, seconds: u64 },
}

/// How the bytes of a connection travel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PathTaken {
    /// Not settled yet.
    Unknown = 0,
    Shared = 1,
    Vsock = 2,
}

impl PathTaken {
    pub fn from(v: u8) -> PathTaken {
        match v {
            1 => PathTaken::Shared,
            2 => PathTaken::Vsock,
            _ => PathTaken::Unknown,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            PathTaken::Unknown => "connecting",
            PathTaken::Shared => "shared",
            PathTaken::Vsock => "vsock",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Message {
    /// Program to broker.
    Connect(Ask),
    Listen { service: String },
    List,
    /// Broker to program; a grant carries descriptors.
    Granted(Grant),
    Listening,
    Offer(Grant),
    Refused(Refusal, String),
    Entries(Vec<Entry>),
}

/// The first `most` bytes of a text, or fewer to end with a whole character.
pub fn cut(s: &str, most: usize) -> &[u8] {
    let mut n = s.len().min(most);
    while !s.is_char_boundary(n) {
        n -= 1;
    }
    &s.as_bytes()[..n]
}

/// Builds a message.
pub struct Writer(pub Vec<u8>);

impl Writer {
    pub fn u8(&mut self, v: u8) -> &mut Self {
        self.0.push(v);
        self
    }
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.0.extend(v.to_le_bytes());
        self
    }
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.0.extend(v.to_le_bytes());
        self
    }
    pub fn text(&mut self, s: &str) -> &mut Self {
        let b = cut(s, MAX_TEXT);
        self.0.extend((b.len() as u16).to_le_bytes());
        self.0.extend(b);
        self
    }
    pub fn ask(&mut self, a: &Ask) -> &mut Self {
        self.text(&a.service).u32(a.ring).u64(a.buffers).u8(a.exact as u8)
    }
    pub fn grant(&mut self, g: &Grant) -> &mut Self {
        self.u64(g.at).u32(g.ring).u64(g.buffers).u32(g.bell).u64(g.epoch)
    }
}

/// Takes a message apart; nothing where it is not what it should be.
pub struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n)?;
        self.0 = b;
        Some(a)
    }
    pub fn u8(&mut self) -> Option<u8> {
        self.bytes(1).map(|b| b[0])
    }
    pub fn u32(&mut self) -> Option<u32> {
        self.bytes(4)?.try_into().ok().map(u32::from_le_bytes)
    }
    pub fn u64(&mut self) -> Option<u64> {
        self.bytes(8)?.try_into().ok().map(u64::from_le_bytes)
    }
    pub fn flag(&mut self) -> Option<bool> {
        self.u8().filter(|v| *v < 2).map(|v| v == 1)
    }
    pub fn text(&mut self) -> Option<String> {
        let n = u16::from_le_bytes(self.bytes(2)?.try_into().ok()?) as usize;
        let b = self.bytes(n).filter(|_| n <= MAX_TEXT)?;
        // It ends up on a terminal.
        std::str::from_utf8(b).ok().filter(|s| !s.chars().any(char::is_control)).map(String::from)
    }
    pub fn service(&mut self) -> Option<String> {
        self.text().filter(|s| is_name(s))
    }
    pub fn ask(&mut self) -> Option<Ask> {
        Some(Ask { service: self.service()?, ring: self.u32()?, buffers: self.u64()?, exact: self.flag()? })
    }
    pub fn grant(&mut self) -> Option<Grant> {
        Some(Grant { at: self.u64()?, ring: self.u32()?, buffers: self.u64()?, bell: self.u32()?, epoch: self.u64()? })
    }
    pub fn list<T>(&mut self, most: usize, one: impl Fn(&mut Self) -> Option<T>) -> Option<Vec<T>> {
        let n = self.u32().filter(|n| *n as usize <= most)?;
        (0..n).map(|_| one(self)).collect()
    }
}

/// Names of services: 1 to 64 letters, digits, dots, dashes and underscores.
pub fn is_name(s: &str) -> bool {
    (1..=MAX_NAME).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// Why a message was not understood.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Garbled {
    OtherVersion(u8),
    Malformed,
}

impl Message {
    pub fn encode(&self) -> Vec<u8> {
        let mut w = Writer(vec![VERSION]);
        match self {
            Message::Connect(a) => w.u8(1).ask(a),
            Message::Listen { service } => w.u8(2).text(service),
            Message::List => w.u8(3),
            Message::Granted(g) => w.u8(4).grant(g),
            Message::Listening => w.u8(5),
            Message::Offer(g) => w.u8(6).grant(g),
            Message::Refused(r, why) => w.u8(7).u8(*r as u8).text(why),
            Message::Entries(v) => {
                w.u8(8).u32(v.len() as u32);
                for e in v {
                    match e {
                        Entry::Service { guest, name, pid } => w.u8(0).u8(*guest as u8).text(name).u32(*pid),
                        Entry::Connection { id, service, from_guest, path, pid, seconds } => {
                            w.u8(1).u32(*id).text(service).u8(*from_guest as u8).u8(*path as u8).u32(*pid).u64(*seconds)
                        }
                    };
                }
                &mut w
            }
        };
        w.0
    }

    pub fn decode(b: &[u8]) -> Result<Message, Garbled> {
        match b.first() {
            Some(&VERSION) => {}
            Some(&v) => return Err(Garbled::OtherVersion(v)),
            None => return Err(Garbled::Malformed),
        }
        let mut r = Reader(&b[1..]);
        let m = Self::body(&mut r).filter(|_| r.0.is_empty());
        m.ok_or(Garbled::Malformed)
    }

    fn body(r: &mut Reader<'_>) -> Option<Message> {
        Some(match r.u8()? {
            1 => Message::Connect(r.ask()?),
            2 => Message::Listen { service: r.service()? },
            3 => Message::List,
            4 => Message::Granted(r.grant()?),
            5 => Message::Listening,
            6 => Message::Offer(r.grant()?),
            7 => Message::Refused(Refusal::from(r.u8()?)?, r.text()?),
            8 => Message::Entries(r.list(2 * MAX_SERVICES + MAX_CONNECTIONS, |r| {
                Some(match r.u8()? {
                    0 => Entry::Service { guest: r.flag()?, name: r.service()?, pid: r.u32()? },
                    1 => Entry::Connection {
                        id: r.u32()?,
                        service: r.service()?,
                        from_guest: r.flag()?,
                        path: PathTaken::from(r.u8()?),
                        pid: r.u32()?,
                        seconds: r.u64()?,
                    },
                    _ => return None,
                })
            })?),
            _ => return None,
        })
    }
}

/// What each program says first on the stream of a connection: whether it wants it, and whether
/// it reaches the shared memory at full speed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hello {
    pub refused: Option<(Refusal, String)>,
    pub shared: bool,
}

pub const HELLO_LEN: usize = 8;
const HELLO_MAGIC: [u8; 3] = *b"oxl";

impl Hello {
    pub fn encode(&self) -> Vec<u8> {
        let why = self.refused.as_ref().map_or(&b""[..], |(_, s)| cut(s, MAX_TEXT));
        let mut b = HELLO_MAGIC.to_vec();
        b.push(VERSION);
        b.push(self.refused.as_ref().map_or(0, |r| r.0 as u8));
        b.push(self.shared as u8);
        b.extend((why.len() as u16).to_le_bytes());
        b.extend(why);
        b
    }

    /// From the fixed part: the verdict, the path and how many bytes of text follow.
    pub fn head(b: &[u8; HELLO_LEN]) -> Result<(Option<Refusal>, bool, usize), Garbled> {
        if b[..3] != HELLO_MAGIC {
            return Err(Garbled::Malformed);
        }
        if b[3] != VERSION {
            return Err(Garbled::OtherVersion(b[3]));
        }
        let refused = match b[4] {
            0 => None,
            v => Some(Refusal::from(v).ok_or(Garbled::Malformed)?),
        };
        let n = u16::from_le_bytes([b[6], b[7]]) as usize;
        if n > MAX_TEXT || b[5] > 1 {
            return Err(Garbled::Malformed);
        }
        Ok((refused, b[5] == 1, n))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all() -> Vec<Message> {
        let g = Grant { at: 4096, ring: 4096, buffers: 0, bell: 3, epoch: 9 };
        let a = Ask { service: "a.b-c_1".into(), ring: 8192, buffers: 4096, exact: true };
        vec![
            Message::Connect(a),
            Message::Listen { service: "x".into() },
            Message::List,
            Message::Granted(g),
            Message::Listening,
            Message::Offer(g),
            Message::Refused(Refusal::Full, "no room".into()),
            Message::Entries(vec![
                Entry::Service { guest: true, name: "s".into(), pid: 1 },
                Entry::Connection { id: 1, service: "s".into(), from_guest: false, path: PathTaken::Shared, pid: 2, seconds: 3 },
            ]),
        ]
    }

    #[test]
    fn messages_come_back_and_no_part_or_addition_passes() {
        for m in all() {
            let b = m.encode();
            assert_eq!(Message::decode(&b), Ok(m.clone()));
            for n in 0..b.len() {
                assert!(Message::decode(&b[..n]).is_err(), "{m:?} cut at {n}");
            }
            let mut more = b.clone();
            more.push(0);
            assert_eq!(Message::decode(&more), Err(Garbled::Malformed), "{m:?}");
        }
        assert_eq!(Message::decode(&[1, 3]), Err(Garbled::OtherVersion(1)));
    }

    #[test]
    fn no_bytes_make_the_decoder_fall_over() {
        let mut x = 88172645463325252u64;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..200_000 {
            let mut b: Vec<u8> = if round % 2 == 0 { all()[next() as usize % 8].encode() } else { vec![VERSION, next() as u8 % 10] };
            for _ in 0..next() % 6 {
                match next() % 3 {
                    0 => b.push(next() as u8),
                    1 => drop(b.pop()),
                    _ => {
                        let i = next() as usize % b.len().max(1);
                        if let Some(v) = b.get_mut(i) {
                            *v = next() as u8;
                        }
                    }
                }
            }
            let _ = Message::decode(&b);
            let _ = Hello::head(&std::array::from_fn(|i| b.get(i).copied().unwrap_or(0)));
        }
    }

    #[test]
    fn a_grant_outside_the_memory_is_none() {
        let g = Grant { at: 4096, ring: 4096, buffers: 4096, bell: 0, epoch: 0 };
        let n = Layout::new(4096, 4096).unwrap().len() as u64;
        assert!(g.layout(4096 + n).is_some());
        assert!(g.layout(4095 + n).is_none());
        for bad in [Grant { at: 0, ..g }, Grant { at: 4097, ..g }, Grant { at: u64::MAX - 4095, ..g }, Grant { ring: 5000, ..g }, Grant { buffers: 1, ..g }, Grant { buffers: u64::MAX, ..g }, Grant { bell: 64, ..g }] {
            assert!(bad.layout(1 << 40).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn names_and_texts_carry_no_control_characters() {
        assert!(is_name("a") && !is_name("") && !is_name("a/b") && !is_name("a b") && !is_name(&"x".repeat(65)));
        let b = Message::Refused(Refusal::Said, "red \u{1b}[31m".into()).encode();
        assert!(Message::decode(&b).is_err());
    }

    #[test]
    fn a_hello_comes_back() {
        let h = Hello { refused: Some((Refusal::Said, "busy".into())), shared: true };
        let b = h.encode();
        assert_eq!(Hello::head(&b[..8].try_into().unwrap()), Ok((Some(Refusal::Said), true, 4)));
        assert!(Hello::head(b"xxl\x02\0\0\0\0").is_err() && Hello::head(b"oxl\x01\0\0\0\0").is_err() && Hello::head(b"oxl\x02\0\0\xff\xff").is_err());
    }
}
