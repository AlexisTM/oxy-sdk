# Changelog

The Rust crate, the C library and the Python package have one version. `ABI` in Rust and `OXY_LINK_ABI` in C is the number of the C interface.

## 0.2.0

The library itself is here now, for both sides, in Rust. This repository builds and tests without oxy.

It speaks version 2 of the link: the oxy on the host, its guest agent (`oxy agent update`) and the programs on both sides have to be from this version on.

### Added

- `oxy_link_version` in C, `VERSION` and `ABI` in Rust, `library_version()` in Python, whose package refuses a library that does not fit.
- `oxy_link_listener_close`, and `Listener::close` in Rust.
- `oxy_link_next_call`, `oxy_link_answer` and `oxy_link_flush` (`Connection::next_call`, `Request`, `flush`): take a call and answer it later, or on another thread.
- `oxy_link_send_begin`, `oxy_link_send_buffer_begin`, `oxy_link_call_begin` and `oxy_link_task_wait`: a send or a call in turns.
- `OXY_LINK_DEFECT` for a defect inside the library, which no longer ends the program.
- `examples/pair.rs`, which stands in for a machine.
- A Python wheel that carries the library.

### Fixed

- Closing a connection or a listener wakes the threads of the same program that wait on it. In Python, closing a listener while another thread accepted used memory that was free.
- Timeouts hold while another thread's message goes out, and for the answer of `serve_one`. An answer that is late is kept.
- Python: Ctrl-C is seen in `send`, `send_buffer`, `call` and while an answer goes out. `KeyboardInterrupt` and `SystemExit` in a handler reach the program, and the caller gets an error rather than an empty answer.
- Python: a buffer that was sent or released raises `Invalid` instead of reading memory that may be gone.
- A program that only sends notices the end of the connection at its next message.
- A buffer that a hostile program gives back before it was sent is not given out a second time.
- The words of an error from the other side carry no control characters, and have a length.
- A thread that waits in `alloc` wakes when another thread of the program lets go of a buffer it did not send.

## 0.1.0

The header, the Python package and the examples, for the library that came with oxy.
