//! Conservative address classification for outbound connections.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Returns whether an address is permitted as a public outbound destination.
///
/// Special-purpose and transition ranges are rejected. All IPv4-mapped IPv6
/// addresses are rejected, even when the embedded IPv4 address is public.
pub fn global_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(ip) => global_v4(ip),
        IpAddr::V6(ip) => global_v6(ip),
    }
}

fn global_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !matches!(a, 0 | 10 | 127 | 224..=255)
        && !(a == 100 && (64..=127).contains(&b))
        && !(a == 169 && b == 254)
        && !(a == 172 && (16..=31).contains(&b))
        && !(a == 192 && (b == 168 || b == 0 || (b == 88 && c == 99)))
        && !(a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
        && !(a == 203 && b == 0 && c == 113)
}

fn global_v6(ip: Ipv6Addr) -> bool {
    if ip.to_ipv4_mapped().is_some() {
        return false;
    }
    let s = ip.segments();
    (s[0] & 0xe000) == 0x2000
        && !(s[0] == 0x2001 && (s[1] < 0x0200 || s[1] == 0x0db8))
        && s[0] != 0x2002
        && !(s[0] == 0x3fff && s[1] < 0x1000)
}

#[cfg(test)]
mod tests {
    use super::global_address;
    use std::net::IpAddr;

    #[test]
    fn public_destination_ranges() {
        for (address, expected) in [
            ("8.8.8.8", true),
            ("0.1.2.3", false),
            ("10.0.0.1", false),
            ("100.64.0.1", false),
            ("127.0.0.1", false),
            ("169.254.1.1", false),
            ("172.16.0.1", false),
            ("192.168.1.1", false),
            ("192.0.2.1", false),
            ("192.88.99.1", false),
            ("198.18.0.1", false),
            ("198.51.100.1", false),
            ("203.0.113.1", false),
            ("224.0.0.1", false),
            ("2606:4700:4700::1111", true),
            ("::1", false),
            ("::ffff:8.8.8.8", false),
            ("::ffff:127.0.0.1", false),
            ("2001:db8::1", false),
            ("2002:808:808::1", false),
            ("3fff::1", false),
            ("fc00::1", false),
        ] {
            assert_eq!(
                global_address(address.parse::<IpAddr>().unwrap()),
                expected,
                "{address}"
            );
        }
    }
}
