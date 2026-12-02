//! Serve real [`axum::Router`]s (and any compatible [`tower_service::Service`])
//! over `ureq-proto`, on a [`Transport`] of your choice.
//!
//! Ordinary Axum routes, extractors, responses, and Tower middleware work
//! unmodified. Handlers that want to use the transport's own buffers can
//! additionally opt into:
//!
//! - [`DirectBody`]: an Axum [`FromRequest`](axum::extract::FromRequest)
//!   extractor for receiving straight into the transport's buffers and
//!   explicit `Expect: 100-continue` approval (with transparent fallback to
//!   [`axum::body::Body`] when running on Hyper / `axum::serve`).
//! - [`DirectResponse`] / [`direct_response`] / [`DirectWrite`]: an Axum
//!   [`IntoResponse`](axum::response::IntoResponse) hook that writes straight
//!   to [`BodySink`] with vectored and, where the transport has them,
//!   zero-copy sends. Body-transforming middleware and other HTTP servers use
//!   a bounded standard-body fallback.
//!
//! Transports:
//!
//! - `tokio-net` feature (default): [`tokio_net::TokioTransport`], stock Tokio
//!   sockets.
//! - `multiring` feature: [`multiring::MultiRingTransport`], `io_uring` with
//!   registered buffers and zero-copy sends.

mod conn;
mod incoming;
#[cfg(feature = "multiring")]
pub mod multiring;
mod outgoing;
mod server;
#[cfg(feature = "tokio-net")]
pub mod tokio_net;
mod transport;

pub use incoming::{BodyError, DirectBody, DirectReader};
pub use outgoing::{BodySink, DirectResponse, DirectWrite, direct_response};
pub use server::{Config, Server, ZeroCopy};
pub use transport::{IoBuf, Segment, Transport};
