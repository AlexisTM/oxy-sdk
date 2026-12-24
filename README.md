# oxy-sdk: fast communication with a guest

For programs in Rust, C and Python that talk to a virtual machine of oxy, or from inside one to the computer it runs on.

Programs in a guest and on its host exchange messages, share buffers and call each other through memory both can reach. This repository is the whole library, and it is the same on both sides. It builds and tests without oxy; only to reach a real machine do you need one.

## In five steps

1. Turn the link on for the machine: `oxy stop web`, `oxy set web link.enabled=true`, `oxy start web`.
2. Decide which side offers the service. Either can; the other one connects to it by name.
3. Build the library for your language, as below, on both sides. The two sides need not use the same language.
4. Start from the example `frames` (`examples/frames.rs`, `frames.c`, `frames.py`): it fills frames in shared memory, hands them over without a copy, and asks a question about them. Run `frames serve web` on the host and `frames send host` in the guest, or `frames serve host` in the guest and `frames send web` on the host.
5. Look at the path the program reports. `shared` is the fast one; `vsock` works the same and is slower, and "What to know" says when it is taken. `oxy link bench web` shows what each reaches on your computer.

No machine at hand? `cargo run --example pair -- FOLDER` stands in for one: it makes a socket for each side in an existing folder, and says how to run a program with it.

## Building and installing

Linux on x86_64. Rust 1.85 or newer builds it (the one of Debian 13 does), with nothing but the crates `libc` and `thiserror`.

| Language | What to do |
|---|---|
| Rust | `cargo add oxy-link --git https://github.com/AlexisTM/oxy-sdk` |
| C, C++ | `cargo build --release` gives `target/release/liboxy_link.so`. Install it and the header as below, then `cc program.c -loxy_link` |
| Python 3.9 or newer | build the library, then make a wheel that carries it, as below. NumPy is optional |

For C, on the side where the program runs and where it is compiled:

```sh
sudo install -m 755 target/release/liboxy_link.so /usr/local/lib/
sudo install -m 644 include/oxy_link.h /usr/local/include/
sudo ldconfig
cc examples/frames.c -loxy_link -o frames
```

For Python, a wheel with the library inside, which needs no Rust where it is installed:

```sh
cp target/release/liboxy_link.so python/oxy_link/
pip wheel --no-deps -w dist ./python
pip install dist/oxy_link-*.whl
```

`pip install ./python` does it in one step on the computer that built the library. Without the copy the wheel has no library, and the package looks where the system finds libraries or where `OXY_LINK_LIB` says. It refuses a library whose interface does not fit, and says so.

An installed oxy has all of it ready in `share/oxy/sdk`: `liboxy_link.so`, `oxy_link.h`, the folder `oxy_link` for the Python path, and the examples. `oxy cp` brings files into a guest.

### In a guest with an older or another C library

`liboxy_link.so` needs a glibc at least as new as the one of the system it was built on. So build it in the guest, or on the oldest system it has to run on, a container for example. Otherwise:

- **Rust**: `rustup target add x86_64-unknown-linux-musl` and `cargo build --release --target x86_64-unknown-linux-musl` give a static program that runs on any Linux.
- **C**: link the library into the program. `cargo rustc --release --lib --crate-type staticlib --target x86_64-unknown-linux-musl` gives `liboxy_link.a` for a static program made with `musl-gcc -static`.
- **Python in a guest with musl** (Alpine): build the library in that guest with its own Rust, with `RUSTFLAGS="-C target-feature=-crt-static"`.

## Turning it on

`oxy set web link.enabled=true` with the machine stopped; `link.memory` (64 MiB unless set) is what all connections of the machine share. The guest needs Linux and an `oxy-agent` as new as the `oxy` on the host (`oxy agent update web`). In the guest, root and the user made at first boot may use it; `groupadd oxy-link` and `usermod -aG oxy-link NAME` let others in.

`oxy link ls web` shows services and connections, `oxy link bench web` what the link reaches.

## The other side and its services

`connect(peer, service)` and `listen(peer, service)`. `peer` is `host` in a guest. On the host it is the machine's name (found through `OXY_HOME`, else the usual home) or the path of its `link.sock`; a service on the host is offered to one machine, so a program that serves three listens three times. A service's name has 1 to 64 letters, digits, dots, dashes and underscores; the first program that takes a name on a side has it.

`accept` gives the connections. An error other than a timeout means that the machine is gone or was restarted: listen again. `close` on the listener ends every `accept` that waits.

## Rust

```rust
use oxy_link::{connect, listen, Message, Result};

// In the guest.
fn serve() -> Result<()> {
    let c = listen("host", "greeter")?.accept(None)?;
    while let Message::Bytes(name) = c.recv(None)? {
        c.send(&[b"hello ", &name[..]].concat())?;
    }
    Ok(())
}

// On the host, for the machine `web`.
fn ask() -> Result<()> {
    let c = connect("web", "greeter")?;
    c.send(b"world")?;
    if let Message::Bytes(answer) = c.recv(None)? {
        println!("{}", String::from_utf8_lossy(&answer));
    }
    Ok(())
}
```

`cargo doc --open` has every function. `Connection::alloc` and `send_buffer` are the buffers, `call` and `serve` the calls; `recv_into` and `call_into` use your memory again. A connection can be cloned and used from several threads.

## C and Python

C: [`oxy_link.h`](include/oxy_link.h) has every function with what it takes and gives, and every code that can come back.

Python, module `oxy_link` (timeouts in seconds):

- `connect(peer, service, *, ring, buffers, max_message, spin, timeout, vsock) -> Connection`
- `listen(peer, service, *, max_message, spin, vsock) -> Listener`; `Listener.accept(timeout)`, or iterate over it; `close()`
- `Connection.send(data, timeout)` with any object that has the buffer protocol; `recv(timeout) -> bytes | Buffer`
- `Connection.alloc(size, timeout) -> Buffer`, `send_buffer(buffer, size, timeout)`; `numpy.frombuffer(buffer, dtype)` is the shared memory itself, `Buffer.view` a `memoryview` of it, `Buffer.release()` gives it back at once
- `Connection.call(method, data, timeout) -> bytes`, `serve(handler)`, `serve_one(handler, timeout)` with `handler(method, data) -> bytes`
- `Connection.stats() -> Stats`, `close(why)`; `library_version()`
- errors: `Timeout`, `Ended`, `Refused`, `Unreachable`, `TooLarge`, `Unread`, `CallFailed`, `Invalid`, all of them `LinkError`

Ctrl-C is seen in every wait; while connecting, when that is over. A `KeyboardInterrupt` or `SystemExit` in a handler gives the caller an error and is raised by `serve_one`.

A buffer that was sent or released raises `Invalid`. Python cannot take it back from what already looks at the memory, though: a NumPy array, or a `memoryview` you made of the buffer or cast from its `view`, still reads and writes memory that may be somebody else's by then. Let go of them first.

## Choosing between them

- **Messages** are copied into the ring and out of it. Right for anything small, and simple for anything up to `max_message`.
- **Buffers** are filled where the other side reads them. Right for frames, tensors and files. A buffer that was sent belongs to the receiver, who gives it back by dropping it; a sender that has all of them out waits in `alloc`. One connection has 4 MiB for each side unless `buffers` asks for more, or less when the link's memory is nearly used up; `buffer_space` tells.
- **Calls** go beside messages: one side answers them in `serve`, on a thread of its own when it also receives messages. An error of the handler arrives as the caller's error, in words.

## What to know

- The other side can change a buffer while you read it. When it is not trusted, copy first and check the copy. A program on the host has to treat everything from a guest so.
- Two programs that both send much before either receives wait for each other, as with sockets. Receive on a thread of its own.
- Messages wait for `recv` while a `call` looks for its answer. After 1024 of them, or `max_message` bytes, the call says `Unread` instead of going on.
- A timeout holds for the whole call, the wait for another thread's message included. A send that runs out of time in the middle of a long message ends the connection, since the other side has half of it. One that never started changes nothing.
- An answer that cannot go out in the time of `serve_one` is kept and goes out with the next one.
- When a connection ends, everything sent before still arrives, then every call returns the error with the side that ended it and why. `close` ends the waits of your own threads too. A saved or snapshotted machine ends its connections: connect again.
- Let go of a connection that ended, with its buffers. In a guest its part of the memory is not used for another one before that.
- `spin` is how long a wait looks before it sleeps: more of it for the shortest round trips, zero to never burn CPU.
- `stats().path` is `shared` or `vsock`. The second is taken when a guest is locked down (secure boot) or the host does not cache the memory for guests. `OXY_LINK_PATH=vsock` in the environment, or the option, forces the second, to try a program without the shared memory.

## Working on it

`cargo test` runs everything, the C and Python programs included; it needs `cc` and `python3`. The Python tests alone: `cargo build --lib --examples && python3 python/tests/test_oxy_link.py`. [`CHANGELOG.md`](CHANGELOG.md) says what changed.

## Licence

MIT, see [`LICENSE`](LICENSE). It covers everything in this repository: the library `oxy-link` and the `liboxy_link.so` built from it, the header, the Python package, the examples and the tests. oxy itself is a separate product with its own licence.
