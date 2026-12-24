// SPDX-License-Identifier: MIT
//! Frames from one program to another through shared memory, then a question about them.
//!
//! `frames serve PEER` on one side, `frames send PEER` on the other. PEER is `host` in a guest
//! and the machine's name on the host.

use std::time::Duration;

use oxy_link::{Connection, Message, Options, Result, connect_with, listen};

const FRAMES: usize = 30;
const SIZE: usize = 1920 * 1080;

pub fn serve(peer: &str) -> Result<()> {
    let l = listen(peer, "frames")?;
    println!("ready");
    loop {
        if let Err(e) = receive(&l.accept(None)?) {
            eprintln!("{e}");
        }
    }
}

pub fn receive(c: &Connection) -> Result<()> {
    let (mut count, mut bytes) = (0, 0);
    // The frame itself, not a copy. The sender has the room back when it is dropped.
    while let Message::Buffer(frame) = c.recv(None)? {
        count += 1;
        bytes += frame.len();
    }
    c.serve_one(None, |_method, _data, answer| {
        answer.extend(format!("{count} frames, {bytes} bytes").bytes());
        Ok(())
    })
}

pub fn send(peer: &str) -> Result<String> {
    let o = Options { buffers: Some(4 * SIZE as u64), ..Default::default() };
    let c = connect_with(peer, "frames", &o)?;
    for i in 0..FRAMES {
        // Waits while the other side still has every buffer.
        let mut frame = c.alloc(SIZE, None)?;
        // SAFETY: nobody else has the buffer before it is sent.
        unsafe { frame.as_mut_slice() }.fill(i as u8);
        c.send_buffer(frame)?;
    }
    c.send(b"end")?;
    let answer = c.call("summary", &[], Some(Duration::from_secs(10)))?;
    Ok(format!("{} over {}", String::from_utf8_lossy(&answer), c.stats().path.name()))
}

#[allow(dead_code)]
fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    match a.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve", peer] => serve(peer),
        ["send", peer] => send(peer).map(|s| println!("{s}")),
        _ => {
            eprintln!("frames serve|send PEER");
            std::process::exit(2)
        }
    }
}
