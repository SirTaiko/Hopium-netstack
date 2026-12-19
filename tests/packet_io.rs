//! Exercise the public API from a different crate, with and without Tokio.
use etherparse::{PacketBuilder, TcpOptionElement, TcpSlice};
use hopium_netstack::{Chunk, Incoming, Limits, Link, Output, Stack, Stream, UploadMode};
use std::{
    io::ErrorKind,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

fn tcp(seq: u32, ack: Option<u32>, payload: &[u8]) -> Vec<u8> {
    let builder =
        PacketBuilder::ipv4([192, 0, 2, 1], [198, 51, 100, 2], 64).tcp(12001, 443, seq, 65535);
    let mut packet = vec![];
    match ack {
        None => builder
            .syn()
            .options(&[
                TcpOptionElement::MaximumSegmentSize(1460),
                TcpOptionElement::WindowScale(4),
            ])
            .unwrap(),
        Some(n) => builder.ack(n),
    }
    .write(&mut packet, payload)
    .unwrap();
    packet
}

fn segment<'a>(out: &'a Output<'_>) -> TcpSlice<'a> {
    let mut packets = out.packets();
    let frame = packets.next().expect("expected output");
    assert!(packets.next().is_none());
    assert!(frame.gso.is_none());
    let segment = TcpSlice::from_slice(&frame.bytes[20..]).unwrap();
    assert_eq!(
        segment.checksum(),
        segment
            .calc_checksum_ipv4([198, 51, 100, 2], [192, 0, 2, 1])
            .unwrap()
    );
    segment
}

fn accept(stack: &mut Stack, link: Link, now: Instant) -> (Stream, u32) {
    let mut out = Output::default();
    assert!(
        stack
            .input(&tcp(91, None, &[]), link, now, &mut out)
            .is_none()
    );
    let syn = segment(&out);
    assert!(syn.syn() && syn.ack());
    let ack = syn.sequence_number().wrapping_add(1);
    let Some(Incoming::Tcp {
        stream,
        source,
        destination,
    }) = stack.input(&tcp(92, Some(ack), &[]), link, now, &mut out)
    else {
        panic!("no stream on final ACK")
    };
    assert_eq!(source, ([192, 0, 2, 1], 12001).into());
    assert_eq!(destination, ([198, 51, 100, 2], 443).into());
    while stack.poll(link, now, &mut out) {}
    (stream, ack)
}

#[test]
fn explicit_clock_retries_syn_then_expires_without_a_runtime() {
    let mut now = Instant::now();
    let mut stack = Stack::new(&[], Limits::default(), now).unwrap();
    let link = Link::new(1500).unwrap();
    let mut out = Output::default();
    assert!(stack.next_deadline().is_none());
    stack.input(&tcp(91, None, &[]), link, now, &mut out);
    let first = segment(&out).sequence_number();
    for delay in [1, 2, 4, 8, 16] {
        now += Duration::from_secs(delay);
        assert_eq!(stack.next_deadline(), Some(now));
        assert!(!stack.poll(link, now - Duration::from_nanos(1), &mut out));
        assert_eq!(out.packets().count(), 0);
        assert!(stack.poll(link, now, &mut out));
        if delay < 16 {
            assert_eq!(segment(&out).sequence_number(), first);
        }
    }
    assert!(stack.next_deadline().is_none());
    assert_eq!(out.packets().count(), 0);
}

#[test]
fn nonblocking_stream_backpressure_half_close_and_cancel() {
    let now = Instant::now();
    let limits = Limits {
        tx_limit: 64,
        ..Limits::default()
    };
    let mut stack = Stack::new(&[], limits, now).unwrap();
    let link = Link::new(1500).unwrap();
    let mut out = Output::default();
    let (mut stream, ack) = accept(&mut stack, link, now);
    let mut buf = [0; 16];
    assert_eq!(
        stream.try_read(&mut buf).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    stack.input(&tcp(92, Some(ack), b"request"), link, now, &mut out);
    assert_eq!(stream.try_read(&mut buf).unwrap(), 7);
    assert_eq!(&buf[..7], b"request");
    assert_eq!(stream.try_write(&[0x5a; 129]).unwrap(), 64);
    assert_eq!(
        stream.try_write(&[1]).unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    assert!(stack.poll(link, now, &mut out));
    assert_eq!(segment(&out).payload(), [0x5a; 64]);
    stack.input(
        &tcp(99, Some(ack.wrapping_add(64)), &[]),
        link,
        now,
        &mut out,
    );
    assert_eq!(stream.try_write(b"tail").unwrap(), 4);
    stream.close_write().unwrap();
    assert_eq!(
        stream.try_write(&[1]).unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    assert!(stack.poll(link, now, &mut out));
    assert!(segment(&out).fin());
    assert_eq!(segment(&out).payload(), b"tail");
    drop(stack);
    assert_eq!(
        stream.try_read(&mut buf).unwrap_err().kind(),
        ErrorKind::ConnectionReset
    );

    let mut stack = Stack::new(&[], limits, now).unwrap();
    let (abort, _) = accept(&mut stack, link, now);
    drop(abort);
    assert!(stack.poll(link, now, &mut out));
    assert!(segment(&out).rst());
    assert!(stack.next_deadline().is_none());
}

#[test]
fn owned_upload_keeps_backpressured_suffix_and_returns_bytes_in_order() {
    let now = Instant::now();
    let link = Link::new(1500).unwrap();
    let mut stack = Stack::new(&[], Limits::default(), now).unwrap();
    let mut out = Output::default();
    let (stream, ack) = accept(&mut stack, link, now);
    let mut relay = stream.into_relay(UploadMode::Owned);
    let payload: Vec<u8> = (0..1351).map(|i| (i % 251) as u8).collect();
    stack.input(&tcp(92, Some(ack), &payload), link, now, &mut out);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        relay
            .poll_upload(&mut cx, |_, chunk| {
                assert!(matches!(chunk, Chunk::Owned(_)));
                Poll::Pending
            })
            .is_pending()
    );
    let mut collected = Vec::new();
    for wanted in [13, 1040, 298] {
        let written = relay.poll_upload(&mut cx, |_, chunk| {
            let Chunk::Owned(bytes) = chunk else {
                panic!("expected a block")
            };
            collected.extend_from_slice(&bytes.split_to(wanted));
            Poll::Ready(Ok(wanted))
        });
        assert!(matches!(written,Poll::Ready(Ok(n)) if n==wanted));
    }
    assert_eq!(collected, payload);
    stack.input(&tcp(1443, Some(ack), b"tail"), link, now, &mut out);
    let tail = relay.poll_upload(&mut cx, |_, chunk| {
        let Chunk::Borrowed(bytes) = chunk else {
            panic!("short writes use the ring")
        };
        assert_eq!(bytes, b"tail");
        Poll::Ready(Ok(bytes.len()))
    });
    assert!(matches!(tail, Poll::Ready(Ok(4))));
}

#[test]
fn invalid_limits_are_rejected_before_taking_a_packet() {
    let base = Limits::default();
    assert!(Link::new(67).is_err());
    for candidate in [
        Limits {
            rx_limit: 2000,
            ..base
        },
        Limits { scale: 0, ..base },
        Limits { scale: 15, ..base },
        Limits {
            flows: usize::MAX,
            ..base
        },
        Limits { flows: 0, ..base },
        Limits {
            tx_limit: 0,
            ..base
        },
        Limits { memory: 1, ..base },
    ] {
        assert!(Stack::new(&[], candidate, Instant::now()).is_err());
    }
}

#[cfg(feature = "tokio")]
#[tokio::test(start_paused = true)]
async fn cancelled_wait_preserves_next_wakeup_and_timer() {
    fn assert_traits<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Unpin>() {}
    assert_traits::<Stream>();
    let now = tokio::time::Instant::now().into_std();
    let mut stack = Stack::new(&[], Limits::default(), now).unwrap();
    let link = Link::new(1500).unwrap();
    let mut out = Output::default();
    let (mut stream, _) = accept(&mut stack, link, now);
    {
        let mut wait = std::pin::pin!(stack.ready());
        assert!(futures_util::poll!(&mut wait).is_pending());
    }
    stream.try_write(b"ok").unwrap();
    stack.ready().await;
    stack.ready().await;
    assert!(stack.poll(link, now, &mut out));
    assert_eq!(segment(&out).payload(), b"ok");
    let due = stack.next_deadline().unwrap();
    assert!(due > now);
    stack.ready().await;
    assert!(tokio::time::Instant::now().into_std() >= due);
    assert!(stack.poll(link, due, &mut out));
    assert!(stack.poll(link, due, &mut out));
    assert_eq!(segment(&out).payload(), b"ok");
}

#[test]
fn udp_borrows_plain_frames_owns_reassembly_and_expires_fragments() {
    let now = Instant::now();
    for v6 in [false, true] {
        let (prefix, src, dst) = if v6 {
            ("fd00::1/126", "[fd00::1]:12001", "[2001:db8::2]:455")
        } else {
            ("192.0.2.1/30", "192.0.2.1:12001", "198.51.100.2:455")
        };
        let src = src.parse().unwrap();
        let dst = dst.parse().unwrap();
        let mut stack = Stack::new(&[prefix.parse().unwrap()], Limits::default(), now).unwrap();
        let mut tx = Output::default();
        let mut rx = Output::default();
        let udp = stack.udp_sender();
        let link = Link::new(1280).unwrap();
        udp.send(src, dst, b"hello", link, now, &mut tx).unwrap();
        let frame = tx.packets().next().unwrap();
        let Some(Incoming::Udp(d)) = stack.input(frame.bytes, link, now, &mut rx) else {
            panic!("missing unfragmented UDP");
        };
        assert_eq!((d.source, d.destination), (src, dst));
        assert_eq!(d.payload(), b"hello");
        assert_eq!(d.packet().as_ptr(), frame.bytes.as_ptr());
        let (held, offset) = d.into_packet();
        assert_ne!(held.as_ptr(), frame.bytes.as_ptr());
        assert_eq!(&held[offset..], b"hello");
        assert!(rx.packets().next().is_none());

        let data = vec![0xab; 6000];
        udp.send(src, dst, &data, link, now, &mut tx).unwrap();
        let frames = tx.packets().collect::<Vec<_>>();
        assert!(frames.len() > 2);
        let mut count = 0;
        for frame in frames.iter().rev() {
            if let Some(Incoming::Udp(d)) = stack.input(frame.bytes, link, now, &mut rx) {
                count += 1;
                assert_eq!(d.payload(), data);
                assert!(d.can_fragment);
                let ptr = d.packet().as_ptr();
                let (held, offset) = d.into_packet();
                assert_eq!(ptr, held.as_ptr());
                assert_eq!(&held[offset..], data);
            }
        }
        assert_eq!(count, 1);
        assert!(stack.next_deadline().is_none());
        stack.input(frames[0].bytes, link, now, &mut rx);
        let expiry = now + Duration::from_secs(60);
        assert_eq!(stack.next_deadline(), Some(expiry));
        assert!(stack.poll(link, expiry, &mut rx));
        let icmp = rx.packets().next().unwrap();
        let (h, kind) = if v6 { (40, 3) } else { (20, 11) };
        assert_eq!(&icmp.bytes[h..h + 2], [kind, 1]);
        assert!(!stack.poll(link, expiry, &mut rx));
        assert!(rx.packets().next().is_none());
        assert!(stack.next_deadline().is_none());
    }
}

#[test]
fn udp_rejects_mixed_families_and_matches_physical_mtu_to_a_quote() {
    let now = Instant::now();
    let link = Link::new(1500).unwrap();
    let stack = Stack::new(&[], Limits::default(), now).unwrap();
    let udp = stack.udp_sender();
    let mut out = Output::default();
    let src = ([192, 0, 2, 1], 1).into();
    let dst = ([198, 51, 100, 2], 2).into();
    udp.send(src, dst, &[0x11; 1400], link, now, &mut out)
        .unwrap();
    let quote = &out.packets().next().unwrap().bytes[..28];
    use hopium_netstack::udp_inner_mtu;
    assert_eq!(udp_inner_mtu(quote, 1400, false, 1280), Some(1280));
    assert_eq!(udp_inner_mtu(quote, 1400, true, 1280), Some(1260));
    assert!(udp_inner_mtu(quote, 1400, false, 1500).is_none());
    assert!(udp_inner_mtu(quote, 100, false, 1280).is_none());
    assert!(udp_inner_mtu(&quote[..27], 1400, false, 1280).is_none());
    assert!(
        udp.send(
            src,
            "[fd00::2]:2".parse().unwrap(),
            b"x",
            link,
            now,
            &mut out
        )
        .is_err()
    );
    assert!(out.packets().next().is_none());
}

#[test]
fn invalid_owned_writer_progress_terminates_only_its_stream() {
    let now = Instant::now();
    let mut stack = Stack::new(&[], Limits::default(), now).unwrap();
    let link = Link::new(1500).unwrap();
    let mut out = Output::default();
    let mut cx = Context::from_waker(Waker::noop());
    for corrupt_pending in [true, false] {
        let (stream, ack) = accept(&mut stack, link, now);
        let mut relay = stream.into_relay(UploadMode::Owned);
        stack.input(&tcp(92, Some(ack), &[7; 1400]), link, now, &mut out);
        let result = relay.poll_upload(&mut cx, |_, chunk| {
            let Chunk::Owned(data) = chunk else {
                panic!("expected a block")
            };
            if corrupt_pending {
                let _ = data.split_to(1);
                Poll::Pending
            } else {
                Poll::Ready(Ok(usize::MAX))
            }
        });
        assert!(matches!(result,Poll::Ready(Err(e)) if e.kind()==ErrorKind::InvalidData));
        assert!(stack.poll(link, now, &mut out));
        assert!(segment(&out).rst());
        assert!(stack.next_deadline().is_none());
    }
}
