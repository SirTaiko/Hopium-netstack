//! Device-neutral receive descriptors. Framing and negotiation stay in the host.
use crate::{
    Link,
    ip::{self, Ip},
};

/// Location of a device's partial checksum, in bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Checksum {
    /// Offset of the transport header from the start of the IP packet.
    pub start: u16,
    /// Offset of the checksum field from the start of the transport header.
    pub offset: u16,
}

/// Metadata for a TCP segmentation aggregate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TcpGso {
    /// True for TCPv6 and false for TCPv4.
    pub ipv6: bool,
    /// Maximum payload bytes in a segment.
    pub size: u16,
}

/// Receive metadata from a negotiated device. The default describes plain IP.
/// Never infer these fields from a peer's packet bytes.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RxOffload {
    /// The transport header contains a pseudo-header seed for checksum completion.
    pub checksum: Option<Checksum>,
    /// The packet may combine several TCP segments.
    pub tcp: Option<TcpGso>,
}

pub(crate) struct Frame<'a> {
    pub packet: &'a [u8],
    pub ip: Ip,
    pub aggregate: bool,
    pub partial: bool,
}

impl<'a> Frame<'a> {
    pub fn plain(packet: &'a [u8]) -> Option<Self> {
        Some(Self {
            packet,
            ip: Ip::parse(packet, false)?,
            aggregate: false,
            partial: false,
        })
    }

    pub fn prepare(packet: &'a mut [u8], meta: RxOffload, link: Link) -> Option<Self> {
        if meta == RxOffload::default() {
            return Self::plain(packet);
        }
        if link.segments <= 1 {
            return None;
        }
        let ip = Ip::parse(packet, false)?;
        let start = ip.header;
        if ip
            .fragment
            .is_some_and(|f| f.offset != 0 || f.more || meta.tcp.is_some())
        {
            return None;
        }
        if let Some(checksum) = meta.checksum {
            let offset = match ip.protocol {
                6 => 16,
                17 => 6,
                1 | 58 => 2,
                _ => return None,
            };
            if usize::from(checksum.start) != start || checksum.offset != offset {
                return None;
            }
        }
        let aggregate = if let Some(tcp) = meta.tcp {
            if ip.protocol != 6 || ip.src.is_ipv6() != tcp.ipv6 || tcp.size == 0 {
                return None;
            }
            let segment = etherparse::TcpSlice::from_slice(&packet[start..]).ok()?;
            if segment.syn() || segment.rst() || segment.payload().is_empty() {
                return None;
            }
            let size = segment.payload().len();
            // The MTU can change while a device holds a queued aggregate.
            // If even its headers no longer fit, take the ordinary PTB path.
            size > usize::from(tcp.size) && packet.len() - size < link.mtu
        } else {
            false
        };
        if !aggregate && let Some(checksum) = meta.checksum {
            let sum = ip::checksum(&packet[start..]);
            let sum = if sum == 0 && ip.protocol == 17 {
                u16::MAX
            } else {
                sum
            };
            let pos = start + usize::from(checksum.offset);
            packet
                .get_mut(pos..pos + 2)?
                .copy_from_slice(&sum.to_be_bytes());
        }
        Some(Self {
            packet,
            ip,
            aggregate,
            partial: aggregate && meta.checksum.is_some(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;

    fn tcp(ipv6: bool) -> (Vec<u8>, RxOffload) {
        let (src, dst, start) = if ipv6 {
            ("fd00::1", "fd00::2", 40)
        } else {
            ("192.0.2.1", "192.0.2.2", 20)
        };
        let mut segment = vec![0x5a; 4097 + 20];
        segment[..20].fill(0);
        segment[..4].copy_from_slice(&[0x1f, 0x90, 1, 0xbb]);
        segment[12] = 5 << 4;
        segment[13] = 0x10;
        let src: IpAddr = src.parse().unwrap();
        let dst = dst.parse().unwrap();
        let seed = !ip::transport_sum(src, dst, 6, &vec![0; segment.len()]);
        segment[16..18].copy_from_slice(&seed.to_be_bytes());
        (
            ip::base_packet(src, dst, 6, &segment),
            RxOffload {
                checksum: Some(Checksum { start, offset: 16 }),
                tcp: Some(TcpGso {
                    ipv6,
                    size: if ipv6 { 1440 } else { 1460 },
                }),
            },
        )
    }

    #[test]
    fn single_segment_and_mtu_fallback_complete_partial_sums() {
        for v6 in [false, true] {
            for single in [false, true] {
                let (mut packet, mut meta) = tcp(v6);
                let ip = Ip::parse(&packet, false).unwrap();
                let mut link = Link::new(1500).unwrap().with_tcp_gso(24);
                if single {
                    meta.tcp.as_mut().unwrap().size = 5000;
                } else {
                    link.mtu = ip.header + 20;
                }
                let frame = Frame::prepare(&mut packet, meta, link).unwrap();
                assert!(!frame.aggregate && !frame.partial);
                assert_eq!(
                    ip::transport_sum(ip.src, ip.dst, 6, &packet[ip.header..]),
                    0
                );
            }
        }
    }

    #[test]
    fn offload_rejects_bad_metadata_and_preserves_wire_checksums() {
        let (packet, meta) = tcp(false);
        let plain = Link::new(1500).unwrap();
        assert!(Frame::prepare(&mut packet.clone(), meta, plain).is_none());
        let link = plain.with_tcp_gso(24);
        for bad in [
            RxOffload {
                tcp: Some(TcpGso {
                    ipv6: true,
                    size: 1460,
                }),
                ..meta
            },
            RxOffload {
                tcp: Some(TcpGso {
                    ipv6: false,
                    size: 0,
                }),
                ..meta
            },
            RxOffload {
                checksum: Some(Checksum {
                    start: 20,
                    offset: 14,
                }),
                ..meta
            },
            RxOffload {
                checksum: Some(Checksum {
                    start: 40,
                    offset: 16,
                }),
                ..meta
            },
        ] {
            assert!(Frame::prepare(&mut packet.clone(), bad, link).is_none());
        }
        let mut wire = packet.clone();
        let frame = Frame::prepare(&mut wire, RxOffload::default(), plain).unwrap();
        assert!(!frame.aggregate && !frame.partial);
        assert_eq!(wire, packet);
        let frame = Frame::prepare(&mut wire, meta, link).unwrap();
        assert!(frame.aggregate && frame.partial);
        assert_eq!(wire, packet);
    }

    #[test]
    fn partial_udp_maps_checksum_zero_to_all_ones() {
        let src = "fd00::1".parse().unwrap();
        let dst = "fd00::2".parse().unwrap();
        let mut data = [0, 1, 0, 2, 0, 10, 0, 0, 0, 0];
        let payload = ip::transport_sum(src, dst, 17, &data);
        data[8..].copy_from_slice(&payload.to_be_bytes());
        let seed = !ip::transport_sum(src, dst, 17, &[0; 10]);
        data[6..8].copy_from_slice(&seed.to_be_bytes());
        let mut packet = ip::base_packet(src, dst, 17, &data);
        let link = Link::new(1500).unwrap().with_tcp_gso(24);
        let meta = |start| RxOffload {
            checksum: Some(Checksum { start, offset: 6 }),
            tcp: None,
        };
        let frame = Frame::prepare(&mut packet, meta(40), link).unwrap();
        assert!(!frame.aggregate && !frame.partial);
        assert_eq!(&packet[46..48], &[255, 255]);
        assert!(Ip::parse(&packet, false).unwrap().udp_valid(&packet));
        let mut atomic = ip::base_packet(
            src,
            dst,
            44,
            &[&[17, 0, 0, 0, 0, 0, 0, 1][..], &data].concat(),
        );
        Frame::prepare(&mut atomic, meta(48), link).unwrap();
        assert_eq!(atomic[48..], packet[40..]);
    }
}
