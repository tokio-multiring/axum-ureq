# axum-ureq

Serves an `axum::Router` (or any compatible `tower_service::Service`) over
HTTP/1.1, with [ureq-proto](https://github.com/algesten/ureq-proto)'s server
half doing the protocol work and a `Transport` of your choice doing the I/O.

Routes, extractors, responses and Tower middleware work as they do on
`axum::serve`. The difference is the I/O layer: a `Transport` takes buffers by
value and hands them back with the result, so it fits completion-based I/O
such as `io_uring` as well as readiness-based I/O.

```rust
use axum::{Router, routing::get};
use axum_ureq::{Config, Server, tokio_net::TokioTransport};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let app = Router::new().route("/", get(|| async { "hello" }));
    let listener = std::net::TcpListener::bind("127.0.0.1:3000")?;
    Server::new(TokioTransport, Config::default())?.listen(listener, app)?;
    std::future::pending().await
}
```

## Transports

- `tokio_net::TokioTransport` (feature `tokio-net`, on by default): stock Tokio
  sockets and heap buffers.
- `MultiRingTransport` in
  [tokio-multiring](https://github.com/tokio-multiring/tokio-multiring)
  (its `axum-ureq` feature): `io_uring` with registered buffers and zero-copy
  sends.

## Direct bodies

Handlers that want the transport's own buffers can opt in:

- `DirectBody<T>` is an extractor that receives a request body straight into
  buffers the handler picks, and lets it decide when to answer
  `Expect: 100-continue`.
- `DirectResponse` / `DirectWrite<T>` send a response from the handler's
  buffers, in one vectored send with the headers, or without copying where the
  transport can.

Both fall back to an ordinary `axum::body::Body` when middleware wraps or
replaces the body, or when the Router runs on another server.

## Status

Not on crates.io yet. Two things it needs are not released:

- `axum::body::Body::downcast_ref`
  ([tokio-rs/axum 4022](https://github.com/tokio-rs/axum/issues/4022)), which
  the direct bodies use to recognize the server's own body type. Until axum has
  it, build with the patched `axum-core` in `vendor/`:
  `[patch.crates-io] axum-core = { path = "vendor/axum-core" }`.
- A way to decode a request body while encoding its response, which lives on
  the `server-split` branch of
  [tokio-multiring/ureq-proto](https://github.com/tokio-multiring/ureq-proto).

HTTP/1.1 requests and responses only: no upgrades, no `ConnectInfo`, no
response trailers, no graceful shutdown, and no timeout on a slow request body
(only on an idle connection).

## Tests

```sh
cargo test --workspace
```

The tests are in `conformance/`, a crate that is generic over the transport,
and run here on `TokioTransport`. A transport kept elsewhere runs the same
tests by implementing the crate's `Backend` for itself, as tokio-multiring
does.

## License

MIT
