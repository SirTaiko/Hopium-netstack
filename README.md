# Hopium-netstack

A Rust library for the application side of a transparent IP relay. Give the stack IPv4 or IPv6 packets. It accepts TCP connections, delivers validated UDP datagrams, handles local ICMP and tracks path MTU. Your program owns the interface, the clock and the connection to the remote service.

The library does not open devices or sockets, install routes, resolve names or start a runtime. TCP implements **passive open**. There is no outgoing TCP `connect` API. [Hopium-core](https://github.com/SirTaiko/Hopium-core) uses its own system sockets and proxy transports for outbound connections.

## Add the crate

Cargo can fetch the library directly from GitHub. The toolchain is pinned in [rust-toolchain.toml](rust-toolchain.toml).

```toml
[dependencies]
hopium-netstack = { git = "https://github.com/SirTaiko/Hopium-netstack.git", branch = "codex/extract-netstack", default-features = false }
```

For reproducible builds, commit the consumer’s `Cargo.lock` or replace `branch` with `rev` set to a tested commit ID. Hopium-core pins a full revision in its [manifest](https://github.com/SirTaiko/Hopium-core/blob/codex/extract-netstack/Cargo.toml).

The default `tokio` feature adds `AsyncRead`, `AsyncWrite` and `Stack::ready()`. Omit `default-features = false` to enable it. Both configurations support nonblocking streams and explicit time. No platform driver or other Hopium crate is required.

## Try it

```sh
cargo run --locked --no-default-features --example echo
```

[The example](examples/echo.rs) sends a 3,000-byte UDP message between two independent stacks in memory, at an IP MTU of 1,280. It checks the reassembled request and response. [The TCP tests](tests/packet_io.rs) drive the public API through a real SYN, SYN+ACK and ACK encoded as IP packets.

## Drive an interface

1. Create a [`Stack`](src/stack.rs) with the interface prefixes, [`Limits`](src/tcp.rs) and a monotonic `Instant`. Supply IP packets without Ethernet, PI or virtio headers. The host chooses which packets reach the stack. Prefixes determine ICMP neighbours and broadcast filtering.
2. Use `Link::new(mtu)?` for complete packets. Pass the current link on every turn, including after a live MTU change. For IPv6 use at least 1,280 bytes. Only enable `with_tcp_gso` on a device that has negotiated segmentation **and** checksum completion. Translate its metadata into [`RxOffload`](src/offload.rs) and use `input_offloaded`. A plain link rejects offload metadata.
3. Feed one frame to `Stack::input` or `input_offloaded`. An event can be a new TCP stream or one UDP datagram. A packet with no event can still produce output, for instance a SYN+ACK. Consume `Output::packets()` after each call, before reusing that output.
4. Call `Stack::poll` after input and stream I/O until it returns false, with a work limit per turn for fairness. Drain the output after each successful poll. Wait for device input, relay work or `next_deadline()`. With Tokio, select on `stack.ready()` and the device read. A cancelled wait preserves notifications. With a simulated clock, advance explicitly to the next deadline.
5. For a UDP event, inspect `payload()` while the receive slot is valid. Call `into_packet()` after admission to keep the full packet and its offset. Reassembly transfers the allocation to the caller. A separate `UdpSender` shares PMTU state and can write replies using its own output buffer.

[`SegmentWriter`](src/tcp/wire.rs) can synchronously submit a TCP header and up to two slices of an unacknowledged ring. A successful write consumes the entire packet. On backpressure the stack preserves a complete frame in `Output`. Retry it outside the lock. A frame carrying `gso: Some(mss)` requires segmentation and a final checksum on the device. Plain frames have complete checksums.

## Stream and memory rules

- `Stream::try_read` and `try_write` report `WouldBlock` when no progress is possible. Keep the unaccepted suffix after a short write. `close_write` queues FIN after the accepted bytes. Dropping an unfinished stream schedules cancellation.
- [`Stream::into_relay`](src/tcp/stream.rs) exposes borrowed ring slices and optional owned `Bytes` blocks. A writer must remove exactly the prefix it accepts from an owned block. A callback runs under the stream lock and must return immediately. Never await inside a callback.
- `Limits::default()` allows 4,096 live connections, a 512 KiB queue per direction and a shared 64 MiB buffer budget. Queue capacity is charged on growth. The cap excludes metadata, host buffers and memory a transport keeps after accepting a block. Flow control, retransmissions and TIME_WAIT are local to the stack.
- Temporary pressure on the shared budget leaves the rejected segment unacknowledged. If there is a readable prefix, both relay modes advertise a zero receive window until the application drains it. The next advertisement accounts for recoverable capacity. A borrowed ring that could never fit the requested span after draining still reports `OutOfMemory`. Allocator errors are propagated.
- TCP supports MSS and window scaling. The passive endpoint does not negotiate SACK, timestamps, ECN or TCP Fast Open. The IP layer handles bounded fragment reassembly and validated packet-too-big reports. It does not forward arbitrary ICMP to a remote host.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace
cargo test --locked --workspace --no-default-features
cargo test --locked --workspace --release
cargo tree --locked --no-default-features -e normal
cargo doc --locked --no-deps
```

Real TUN and Wintun tests live with the consumer. See [the integration guide in Hopium-core](https://github.com/SirTaiko/Hopium-core/blob/codex/extract-netstack/doc/native-stack.md).

## Origin and license

Extracted from Hopium-core. [Source files and history](UPSTREAM.md) · [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
