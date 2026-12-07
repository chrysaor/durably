//! Outbox, inbox, deadlines and sagas on PostgreSQL, for services that run
//! as several processes that can stop at any time.
//!
//! Each part is a module behind a feature of the same name. Every feature is on by default.
//!
//! | Feature | Module | What it does |
//! | --- | --- | --- |
//! | `outbox` | [`outbox`] | Stores messages in your transaction and sends them at least once, in commit order per key. |
//! | `inbox` | [`inbox`] | Drops repeated messages, in the transaction that handles them. |
//! | `deadline` | [`deadline`] | Stores deadlines in your transaction and runs each due one through your handler. |
//! | `saga` | [`saga`] | Runs state machines whose steps each commit in one transaction with their messages and deadline. |
//!
//! | `events` | [`events`] | Appends events to streams in your transaction and reads every event in an order that never skips one. |
//!
//! Apply the `MIGRATIONS` of each part you use, in the order outbox, inbox,
//! deadline, saga, events.
#![warn(missing_docs)]

mod worker;

pub use crate::worker::{Backoff, BoxError};

#[cfg(feature = "deadline")]
pub mod deadline;
#[cfg(feature = "events")]
pub mod events;
#[cfg(feature = "inbox")]
pub mod inbox;
#[cfg(feature = "outbox")]
pub mod outbox;
#[cfg(feature = "saga")]
pub mod saga;
