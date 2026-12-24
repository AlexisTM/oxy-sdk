// SPDX-License-Identifier: MIT
//! Programs in a guest and on the host that talk over shared memory.
//!
//! [`connect`] and [`listen`] are the same on both sides: the other side is called `host` in a
//! guest, and by the machine's name on the host. A [`Connection`] carries messages, buffers that
//! are written and read in place, and calls. Where the shared memory cannot be used it works the
//! same over vsock, which [`Connection::stats`] tells.

// The tests use a file that is a program of its own too.
#[cfg(test)]
extern crate self as oxy_link;

mod blocks;
mod client;
mod conn;
mod error;
#[allow(non_camel_case_types)]
#[doc(hidden)]
pub mod ffi;
mod floor;
mod layout;
mod mem;
mod park;
mod ring;
mod sys;
#[cfg(test)]
mod tests;
mod wire;

pub use client::{GUEST_SOCKET, GUEST_SOCKET_ENV, HOST, HOST_SOCKET, Listener, connect, connect_with, list, listen, listen_with};
pub use conn::{Buffer, Connection, DEFAULT_MAX_MESSAGE, MAX_METHOD, Message, Options, Received, Request, Stats};
pub use error::{Error, Result, Who};
pub use wire::{Entry, PathTaken, Refusal};

/// Version of this library.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
/// Changes with every change of the C interface that an older program would not survive.
pub const ABI: u32 = 1;

/// What the two brokers of oxy share with this library: the messages, the layout of the memory
/// and system calls. It changes without notice; programs have no use for it.
#[doc(hidden)]
pub mod plumbing {
    pub use crate::client::{connect_at, listen_at};
    pub use crate::conn::{CUT_RESET, CUT_SAVED, CUT_STOPPED};
    pub mod layout {
        pub use crate::layout::*;
    }
    pub mod mem {
        pub use crate::mem::*;
    }
    pub mod sys {
        pub use crate::sys::*;
    }
    pub mod wire {
        pub use crate::wire::*;
    }
}

/// The examples of the guide compile.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
