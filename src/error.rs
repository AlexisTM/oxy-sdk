// SPDX-License-Identifier: MIT
use crate::wire::Refusal;

/// Which side something happened on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Who {
    /// This program.
    Here,
    /// The program on the other side.
    Peer,
    /// The machine: it was reset, saved or stopped.
    Machine,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the time is up")]
    Timeout,
    /// The connection is over; every later call says the same.
    #[error("the connection ended: {why}")]
    Ended { by: Who, why: String },
    #[error("{1}")]
    Refused(Refusal, String),
    /// No broker answers: no such machine, it does not run, or its link is off.
    #[error("{0}")]
    Unreachable(String),
    #[error("{0}")]
    TooLarge(String),
    /// Messages of another kind wait to be received and there is no room for more of them.
    #[error("{0} unread messages are in the way; receive them first")]
    Unread(usize),
    /// The service answered a call with this error.
    #[error("{0}")]
    Call(String),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

impl Error {
    /// Stable numbers for the C interface.
    pub fn code(&self) -> i32 {
        match self {
            Error::Timeout => 1,
            Error::Ended { .. } => 2,
            Error::Refused(..) => 3,
            Error::Unreachable(_) => 4,
            Error::TooLarge(_) => 5,
            Error::Unread(_) => 6,
            Error::Call(_) => 7,
            Error::Invalid(_) => 8,
            Error::Io(_) => 9,
        }
    }
}

pub type Result<T> = std::result::Result<T, Error>;
