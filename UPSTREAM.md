# Source provenance

The original work is copyright (c) 2026 Hopium-core contributors. The [MIT](LICENSE-MIT) and [Apache-2.0](LICENSE-APACHE) texts are copied unchanged from [SirTaiko/Hopium-core](https://github.com/SirTaiko/Hopium-core/tree/f14dbb6bc1a7c5afec5bc7dbbc107f706035f2bf0762f89b0746ac020ae6a9ae), branch `codex/crate-only`, revision `f14dbb6bc1a7c5afec5bc7dbbc107f706035f2bf0762f89b0746ac020ae6a9ae`.

## File mapping

| Hopium-core | Hopium-netstack |
| --- | --- |
| `src/tun/ip.rs`, `fragments.rs`, `icmp.rs` | `src/ip.rs`, `src/fragments.rs`, `src/icmp.rs`. Added host time, fragment deadlines and bounded quotation. |
| `src/tun/tcp.rs`, `src/tun/tcp/*.rs` | `src/tcp.rs`, `src/tcp/*.rs`. Replaced engine profiles with limits and provided stream and chunk adapters. |
| `src/tun.rs` | Packet dispatch, virtual neighbour selection and UDP reply construction in `src/stack.rs`, `src/ip.rs` and `src/udp.rs`. Device ownership stays with the host. |
| `src/tun/gro.rs` | Checksum completion and device-neutral validation in `src/offload.rs`. Linux virtio headers stay in the host. |
| `src/tun/direct_mtu.rs` | Translation of socket MTU to IP MTU in `src/udp.rs`. Socket options stay in the host. |
| `src/tun/tests.rs`, `src/tun/tcp/tests.rs` | Packet and state tests in `src/tests.rs` and `src/tcp/tests.rs`. Host-specific relay tests stay in Hopium-core. |

The public interface, independent consumer tests and in-memory example were added during extraction. The original Git history remains in Hopium-core. The source repository uses SHA-256 Git object IDs. For example, from a source checkout run `git log --follow f14dbb6bc1a7 -- src/tun/tcp/stream.rs`.

## Original file identities

| Source path | Git blob at the source revision |
| --- | --- |
| `LICENSE-APACHE` | `81fbaf6d7a24a013d2c8588c428e559917d23403cf3de65ead263df54b05b851` |
| `LICENSE-MIT` | `a522d43679a0f1ee06f0cfe2b51c4bd4022e357d6a5043c6d85bbf36b84951eb` |
| `src/tun.rs` | `4e63daf994c07459ac0cf933ec7226eac1c920bff52e0b8d85d2d52d129cbaf9` |
| `src/tun/direct_mtu.rs` | `8762727d165255a8c8bf6982e6e5f32772d6a8ceadcad8aee3de8059590407ec` |
| `src/tun/fragments.rs` | `96a299167cc9822df9c060c6191e0fd3a3b1097affc7e02c4a606694b697b5fd` |
| `src/tun/gro.rs` | `697a76f06d103b39a808c1b062017a8464cb396aa7f75eef9d39a8a2afab7d2a` |
| `src/tun/icmp.rs` | `badb886b010806007e73e7c058eeccf72c2811dfc6de360378b8c3203c46f0ac` |
| `src/tun/ip.rs` | `9689013f3a46e4c02a0fb54cccef01a38114fa541a176b94cc62c3d22fc45810` |
| `src/tun/tcp.rs` | `dbadef531e47d613edeebd045add103885a7cf57938772d5229834b39a8a65c7` |
| `src/tun/tcp/receive.rs` | `fa96056d1a3fb72a4d1d1c0207f37e000be17fc04a240f5385e7ed5b03d19852` |
| `src/tun/tcp/send.rs` | `86edd7ce318b0c3cd0477204252d668d352054ec752c1e82319607ea9364d0d2` |
| `src/tun/tcp/stream.rs` | `6f7fb4453864b49f58a8e072af9dac205be168dd78af5564e9a17310c5ef5b16` |
| `src/tun/tcp/tests.rs` | `89ed8d2fff17a64b791acba73bd6c44408e07c2d94c6747dfcf9f0dad8f9c237` |
| `src/tun/tcp/upload.rs` | `3f76f76886d5c0793bb001d853f31bc47c64a55efbc9fdbbad13a02072cd75ac` |
| `src/tun/tcp/wire.rs` | `1c6150be60e45db2eda6277dd911681e8207e7e20134c3bd97388021051d4123` |
| `src/tun/tests.rs` | `a154ccf87cdf3e4815bc37f17f8841593ef252a791cfdb939531a665af6acdf0` |

## Upstream history

Commits touching the source paths up to the extraction point are listed with the author recorded in Git.

| Revision | Date | Author | Subject |
| --- | --- | --- | --- |
| [f14dbb6bc1a7](https://github.com/SirTaiko/Hopium-core/commit/f14dbb6bc1a7c5afec5bc7dbbc107f706035f2bf0762f89b0746ac020ae6a9ae) | 2026-12-19 | Codex | Expose Hopium-core as a library with a typed Rust configuration API |
| [a21474ba59e2](https://github.com/SirTaiko/Hopium-core/commit/a21474ba59e2d02c8f70f86a08c3c214b2d4e3117b9d936675e6ffbbb6ac5d41) | 2026-12-18 | Codex | Release passively closed TUN TCP connections after the final ACK |
| [aa6c59ad1d15](https://github.com/SirTaiko/Hopium-core/commit/aa6c59ad1d1531344af6465ad40c31a56c678eafc6486f88d3290d0b3adf22f5) | 2026-12-18 | Codex | Apply backpressure and reserve TUN queue space for small transfers |
| [798ece511ecf](https://github.com/SirTaiko/Hopium-core/commit/798ece511ecfd5280ec60b8120f55849785aba0f70681ff56d45e8e746ad9864) | 2026-12-18 | Codex | Sample runtime load and report TUN relay failures in debug logs |
| [7382c18edabe](https://github.com/SirTaiko/Hopium-core/commit/7382c18edabec3f472da1e5a505b11c4933a03762504389aeff3b1824c75e893) | 2026-12-18 | Codex | Select usable TUN DNS addresses across IPv4 and IPv6 prefixes |
| [9b61436072df](https://github.com/SirTaiko/Hopium-core/commit/9b61436072df9d2ffd4bbbc277c868a64c3070b2a44e82e6335e662ec4c1defe) | 2026-12-16 | Codex | Fix connection lifetimes, DNS failover and rule-set reloads |
| [a162c89378c4](https://github.com/SirTaiko/Hopium-core/commit/a162c89378c436439a8eb17d2d68e0558cca1ee16edfbc50837c1d659e89b54c) | 2026-12-16 | Codex | Fix UDP backpressure, TCP idle expiry and DNS routing, and reduce TUN copies |
| [fa36e98b9c63](https://github.com/SirTaiko/Hopium-core/commit/fa36e98b9c635a7ace8bb232f1bb44844250d2ccdf955e6982120615a15da858) | 2026-12-16 | Codex | Improve Hysteria2 path recovery, stream pooling and UDP delivery, and batch Vision TLS reads |
| [93f50198836f](https://github.com/SirTaiko/Hopium-core/commit/93f50198836fc39c93eba555b1332788820250698346e67d0fd1fab64a319638) | 2026-12-15 | Codex | Backpressure XUDP and SOCKS replies and tune Linux Hysteria2 queues and stream startup |
| [95c7e423fe36](https://github.com/SirTaiko/Hopium-core/commit/95c7e423fe365f9a847546f710ce7c64f4790f4eea6c1c5292132d092731cb34) | 2026-12-14 | Codex | Implement native Vision and XUDP and optimise Hysteria2 transfers |
| [01652ae6305f](https://github.com/SirTaiko/Hopium-core/commit/01652ae6305fe3fb616bc90fe62d0c6a8dee13611f391cf633f4cc1c854a97c1) | 2026-12-14 | Codex | Replace selectable TUN stacks with native Rust TCP and optimise Wintun and proxy relays |
| [34b3bfd182ca](https://github.com/SirTaiko/Hopium-core/commit/34b3bfd182ca9ad089513cf1cea3e404beda0411321f1872da7533d5e1a8bf0c) | 2026-12-13 | Codex | Optimise Hysteria2, Vision and TUN and add reproducible Linux PGO builds |
| [b8e7dff5ff10](https://github.com/SirTaiko/Hopium-core/commit/b8e7dff5ff102874849a779051b99ee77a6b7c9e6bded688cee825a061bf6c23) | 2026-12-10 | Codex | Enable Linux TUN GRO in server optimisation profile |
| [d1d12f3800c8](https://github.com/SirTaiko/Hopium-core/commit/d1d12f3800c8d9e7bff8a23712cdcf307526130e882ea5011cb9806e5f03aeb3) | 2026-12-10 | Codex | Select Wintun ring capacity by optimisation profile |
| [e4ec7df6d32b](https://github.com/SirTaiko/Hopium-core/commit/e4ec7df6d32b40988ad6da7feed280396df51c75e07a024bdf2fd0c559b44de4) | 2026-12-10 | Codex | Increase Wintun ring capacity for parallel traffic |
| [756d426c0667](https://github.com/SirTaiko/Hopium-core/commit/756d426c06679ac9c95cfa24054298053bb029cecb055bdd79037e075a59ad57) | 2026-12-10 | Codex | Tune proxy transport performance and add optimisation profiles |
| [19b69b81a0fb](https://github.com/SirTaiko/Hopium-core/commit/19b69b81a0fbef65cdb6b1e31289fa5add58e4f40904893fe71c7be1428d375e) | 2026-12-10 | Codex | Support live TUN updates and desktop core control |
| [abb25fdf1638](https://github.com/SirTaiko/Hopium-core/commit/abb25fdf16382322607b1efef3fcbfb65454bee05090a0c55bb692a9185e4e24) | 2026-12-10 | Codex | Fix UDP lifetimes, QUIC recovery, TUN MTU, FakeIP handoff and REALITY retry |
| [9694cbed4a4b](https://github.com/SirTaiko/Hopium-core/commit/9694cbed4a4b16496ba325adb1fc78098d2494c1a4d2fd4378663849cc3c70d7) | 2026-12-10 | Codex | Implement and verify Windows and Linux VPN compatibility |
| [b0eb0faf88af](https://github.com/SirTaiko/Hopium-core/commit/b0eb0faf88af2db41ce4e277c4a80e3fa945bd97aa79edddbfda090eecf41e75) | 2026-12-10 | Codex | Implement standalone native proxy core and interoperability suite |
