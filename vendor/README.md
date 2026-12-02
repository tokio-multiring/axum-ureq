axum-core is based on crates.io 0.5.6, patched through the manifest. The patch
adds `Body::downcast_ref` and tests its behavior with wrapping and pinning. It
goes away once axum ships an equivalent.

The snapshot preserves the upstream license.
