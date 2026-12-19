use crate::{
    Datagram, IpNet, Limits, Link, Output, RxOffload, Stream, UdpSender,
    fragments::Reassembly,
    icmp::Controls,
    ip::{self, Ip},
    offload::Frame,
    tcp,
};
use std::{
    borrow::Cow,
    io,
    net::{IpAddr, SocketAddr},
    time::Instant,
};

/// An event delivered to the host. A TCP stream is returned once, after
/// the three-way handshake. UDP events may borrow the current receive slot.
pub enum Incoming<'a> {
    /// A newly established application connection.
    Tcp {
        /// Full-duplex byte stream. Drop it to cancel the relay.
        stream: Stream,
        /// Original application address.
        source: SocketAddr,
        /// Original remote address.
        destination: SocketAddr,
    },
    /// A validated UDP packet.
    Udp(Datagram<'a>),
}

/// The single owner of TCP state, fragment reassembly and ICMP processing.
/// Callers provide monotonic time and handle device backpressure. No tasks
/// are spawned. Only the stream queues and UDP paths are shared.
pub struct Stack {
    tcp: tcp::Stack,
    assembler: Reassembly,
    controls: Controls,
    udp: UdpSender,
    broadcasts: Vec<IpAddr>,
}

impl Stack {
    /// Create an endpoint. Prefixes determine virtual ICMP neighbours and
    /// directed broadcasts, not which remote addresses a relay may accept.
    /// Use an empty slice to disable neighbour replies.
    pub fn new(addresses: &[IpNet], limits: Limits, now: Instant) -> io::Result<Self> {
        limits.validate()?;
        let broadcasts = addresses
            .iter()
            .filter_map(|prefix| match prefix {
                IpNet::V4(net) if net.prefix_len() <= 30 => Some(IpAddr::V4(net.broadcast())),
                _ => None,
            })
            .collect();
        Ok(Self {
            tcp: tcp::Stack::new(limits, now),
            assembler: Reassembly::default(),
            controls: Controls::new(addresses, now),
            udp: UdpSender::new(),
            broadcasts,
        })
    }

    /// Return a handle for UDP transmission with this stack's learned MTUs.
    pub fn udp_sender(&self) -> UdpSender {
        self.udp.clone()
    }

    /// Process one complete IP packet. A reply is possible even when there
    /// is no event, for example on a SYN or a local ICMP echo request.
    /// Drain `out` before using it again, including on the next poll.
    pub fn input<'a>(
        &mut self,
        packet: &'a [u8],
        link: Link,
        now: Instant,
        out: &mut Output<'_>,
    ) -> Option<Incoming<'a>> {
        out.clear();
        self.receive(Frame::plain(packet)?, link, now, out)
    }

    /// Process a frame with host-provided offload metadata. This may complete
    /// a partial checksum in place. Incorrect or unnegotiated metadata is dropped.
    pub fn input_offloaded<'a>(
        &mut self,
        packet: &'a mut [u8],
        meta: RxOffload,
        link: Link,
        now: Instant,
        out: &mut Output<'_>,
    ) -> Option<Incoming<'a>> {
        out.clear();
        self.receive(Frame::prepare(packet, meta, link)?, link, now, out)
    }

    fn receive<'a>(
        &mut self,
        frame: Frame<'a>,
        link: Link,
        now: Instant,
        out: &mut Output<'_>,
    ) -> Option<Incoming<'a>> {
        let Frame {
            packet,
            mut ip,
            aggregate,
            partial,
        } = frame;
        if !ip::unicast(ip.src)
            || !ip::unicast(ip.dst)
            || self.broadcasts.iter().any(|b| *b == ip.src || *b == ip.dst)
        {
            return None;
        }
        if !aggregate && packet.len() > link.mtu && (ip.df || ip.src.is_ipv6()) {
            self.packet_too_big(packet, link.mtu, now, out);
            return None;
        }
        let fragmented = ip.fragment.is_some();
        let packet = if fragmented {
            let bytes = self.assembler.push(packet, ip, now)?;
            ip = Ip::parse(&bytes, false)?;
            Cow::Owned(bytes)
        } else {
            Cow::Borrowed(packet)
        };
        match ip.protocol {
            1 | 58 => {
                if let Some(reply) =
                    self.controls
                        .incoming(&packet, ip, Some(&mut self.tcp), self.udp.paths(), now)
                {
                    let mtu = if ip.src.is_ipv6() {
                        link.mtu.min(1280)
                    } else {
                        link.mtu
                    };
                    self.udp.control(out, reply, mtu);
                }
                None
            }
            17 if ip.udp_valid(&packet) => {
                let (source, destination) = ip.ports(&packet)?;
                Some(Incoming::Udp(Datagram {
                    source,
                    destination,
                    packet,
                    offset: ip.header + 8,
                    can_fragment: fragmented || ip.src.is_ipv4() && !ip.df,
                }))
            }
            6 => {
                let (stream, source, destination) =
                    self.tcp.input(ip, &packet, partial, link, now, out)?;
                Some(Incoming::Tcp {
                    stream,
                    source,
                    destination,
                })
            }
            _ => None,
        }
    }

    /// Generate a rate-limited ICMP packet-too-big reply to a quoted datagram.
    pub fn packet_too_big(&mut self, quote: &[u8], mtu: usize, now: Instant, out: &mut Output<'_>) {
        out.clear();
        if let Some(packet) = self.controls.error(quote, Some(mtu), now) {
            out.bytes = packet;
        }
    }

    /// The earliest scheduled alarm, including fragment expiry. Drain
    /// [`Self::poll`] after I/O even when this deadline lies in the future.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.tcp
            .deadline()
            .into_iter()
            .chain(self.assembler.deadline)
            .min()
    }

    /// Process one queued notification or due timer. Returns false if idle.
    /// A true result can also mean internal progress without a wire packet.
    pub fn poll(&mut self, link: Link, now: Instant, out: &mut Output<'_>) -> bool {
        out.clear();
        if self.assembler.deadline.is_some_and(|when| when <= now) {
            for quote in self.assembler.expire(now) {
                if let Some(packet) = self.controls.error(&quote, None, now) {
                    out.batch.push(packet);
                }
            }
            return true;
        }
        let Some(event) = self.tcp.immediate(now) else {
            return false;
        };
        self.tcp.drive(event, link, now, out);
        true
    }

    /// Wait for a stream notification or the next alarm on a Tokio runtime.
    /// This is cancellation-safe. Call [`Self::poll`] with the current link
    /// and clock after it returns. Use manual polling for simulated time.
    #[cfg(feature = "tokio")]
    pub async fn ready(&mut self) {
        self.tcp.wait_until_ready(self.assembler.deadline).await
    }
}
