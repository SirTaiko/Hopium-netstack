use crate::{
    Link, Output, fragments,
    icmp::UdpPaths,
    ip::{self, Ip, u16be},
};
use std::{
    borrow::Cow,
    hash::{BuildHasher, RandomState},
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Instant,
};

/// An incoming datagram. The original IP and UDP headers are retained for
/// quoting errors. No copy is needed to inspect or reject an ordinary frame.
#[derive(Debug)]
pub struct Datagram<'a> {
    /// Sender of the datagram.
    pub source: SocketAddr,
    /// Original destination of the datagram.
    pub destination: SocketAddr,
    /// Full IP packet. This owns reassembled data and borrows ordinary frames.
    pub(crate) packet: Cow<'a, [u8]>,
    /// Offset of the UDP payload within `packet`.
    pub(crate) offset: usize,
    /// Whether a relay may allow IP fragmentation for this datagram.
    pub can_fragment: bool,
}

impl Datagram<'_> {
    /// Full validated IP packet, including the header space for a relay.
    pub fn packet(&self) -> &[u8] {
        &self.packet
    }

    /// Keep the IP packet across an await and return its UDP payload offset.
    /// This copies a borrowed driver slot exactly once and transfers ownership
    /// of an already reassembled allocation. Call after queue admission.
    pub fn into_packet(self) -> (bytes::Bytes, usize) {
        let bytes = match self.packet {
            Cow::Borrowed(data) => bytes::Bytes::copy_from_slice(data),
            Cow::Owned(data) => bytes::Bytes::from(data),
        };
        (bytes, self.offset)
    }

    /// Application payload without IP and UDP headers.
    pub fn payload(&self) -> &[u8] {
        &self.packet[self.offset..]
    }
}

struct Paths {
    table: Mutex<UdpPaths>,
    next_id: AtomicU32,
}

/// A reply handle sharing one stack's UDP path MTU table and fragment IDs.
/// Can run independently of the input loop using a separate [`Output`].
#[derive(Clone)]
pub struct UdpSender(Arc<Paths>);

impl UdpSender {
    pub(crate) fn new() -> Self {
        Self(Arc::new(Paths {
            table: Mutex::default(),
            next_id: AtomicU32::new(RandomState::new().hash_one(()) as u32),
        }))
    }

    pub(crate) fn paths(&self) -> &Mutex<UdpPaths> {
        &self.0.table
    }

    fn identification(&self) -> u32 {
        self.0.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Build a UDP reply, fragmenting for the link and learned per-flow PMTU.
    /// The output is cleared even on error. Use the original destination as
    /// the source when replying to an incoming [`Datagram`].
    pub fn send(
        &self,
        source: SocketAddr,
        destination: SocketAddr,
        data: &[u8],
        link: Link,
        now: Instant,
        out: &mut Output<'_>,
    ) -> io::Result<()> {
        out.clear();
        ip::write_udp_packet(&mut out.bytes, source, destination, data).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP address families differ or payload exceeds IP limit",
            )
        })?;
        let id = self.identification();
        let mtu = self.paths().lock().unwrap().sending(
            (source, destination),
            &out.bytes,
            link.mtu,
            id,
            now,
        );
        if out.bytes.len() > mtu {
            split(out, mtu, id)?;
        }
        Ok(())
    }

    pub(crate) fn control(&self, out: &mut Output<'_>, packet: Vec<u8>, mtu: usize) {
        out.bytes = packet;
        if out.bytes.len() > mtu {
            // If headers won't fit, suppress the reply rather than emit an
            // oversized datagram or recurse into another ICMP error.
            let _ = split(out, mtu, self.identification());
        }
    }
}

fn split(out: &mut Output<'_>, mtu: usize, id: u32) -> io::Result<()> {
    let packets = fragments::split(&out.bytes, mtu, id);
    out.bytes.clear();
    out.batch = packets
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cannot fragment IP packet"))?;
    Ok(())
}

/// Translate a synchronous UDP send error into the original packet's MTU.
/// The host supplies the connected socket's path MTU and IP version. Ignore
/// delayed errors or a quote that doesn't match the submitted payload length.
pub fn udp_inner_mtu(
    quote: &[u8],
    payload: usize,
    outer_v6: bool,
    physical: usize,
) -> Option<usize> {
    let inner = Ip::parse(quote, true)?;
    let hdr = quote.get(inner.header..inner.header + 8)?;
    if inner.protocol != 17 || usize::from(u16be(&hdr[4..])) != payload.checked_add(8)? {
        return None;
    }
    let outer_header = if outer_v6 { 40 } else { 20 };
    if payload + 8 + outer_header <= physical {
        return None;
    }
    let advertised = (physical.checked_sub(outer_header)? + inner.header)
        .max(if inner.src.is_ipv4() { 68 } else { 1280 });
    (advertised < inner.length).then_some(advertised)
}
