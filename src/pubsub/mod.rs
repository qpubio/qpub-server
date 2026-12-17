//! In-process publish and subscribe. One project never sees another's channels.

mod conn;
mod router;
mod sublist;

pub use conn::{ConnIdx, ConnOut, Outbound};
pub use router::{Hub, PublishResult, Session};
