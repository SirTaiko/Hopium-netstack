//! Two independent stacks exchange a fragmented UDP datagram in memory.
//! No TUN, system sockets or runtime are needed.
use hopium_netstack::{Incoming, Limits, Link, Output, Stack};
use std::{io, time::Instant};

fn main() -> io::Result<()> {
    let now = Instant::now();
    let link = Link::new(1280)?;
    let mut client = Stack::new(&[], Limits::default(), now)?;
    let mut server = Stack::new(&[], Limits::default(), now)?;
    let mut tx = Output::default();
    let mut rx = Output::default();
    let src = ([192, 0, 2, 1], 50000).into();
    let dst = ([198, 51, 100, 1], 7).into();
    let bytes = b"hello from a host-driven stack".repeat(100);
    client
        .udp_sender()
        .send(src, dst, &bytes, link, now, &mut tx)?;
    let mut received = 0;
    for frame in tx.packets() {
        if let Some(Incoming::Udp(request)) = server.input(frame.bytes, link, now, &mut rx) {
            assert_eq!(request.payload(), bytes);
            server.udp_sender().send(
                request.destination,
                request.source,
                request.payload(),
                link,
                now,
                &mut rx,
            )?;
            for reply in rx.packets() {
                if let Some(Incoming::Udp(echo)) =
                    client.input(reply.bytes, link, now, &mut Output::default())
                {
                    assert_eq!((echo.source, echo.destination), (dst, src));
                    assert_eq!(echo.payload(), bytes);
                    received += 1;
                }
            }
        }
    }
    assert_eq!(received, 1);
    println!("UDP echo verified ({} bytes, MTU 1280)", bytes.len());
    Ok(())
}
