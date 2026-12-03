//! The conformance suite on stock Tokio sockets.

use axum_ureq::tokio_net::{HeapBuf, TokioTransport};
use axum_ureq_conformance::{Backend, transport_tests};
use tokio::runtime::{Builder, Runtime};

struct TokioNet;

impl Backend for TokioNet {
    type T = TokioTransport;
    type Pool = usize;

    fn runtime(_pool: Option<usize>) -> (Runtime, TokioTransport) {
        let mut builder = Builder::new_multi_thread();
        builder.worker_threads(2).enable_all();
        (builder.build().unwrap(), TokioTransport)
    }

    fn pool(buf_size: usize, _count: usize) -> usize {
        buf_size
    }

    async fn acquire(buf_size: &usize) -> HeapBuf {
        HeapBuf::new(*buf_size)
    }

    async fn reclaimed(bufs: Vec<HeapBuf>) -> Vec<HeapBuf> {
        bufs
    }
}

transport_tests!(TokioNet);
