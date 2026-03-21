//! Resolve the real client IP when running behind a reverse proxy.
//!
//! On a VPS the server normally sits behind nginx / Caddy, so the TCP peer is
//! the proxy (e.g. `127.0.0.1`) for every client. Forwarded headers are only
//! honoured when the TCP peer is in `trusted_proxies`; a client connecting
//! directly can't spoof its IP by sending `X-Forwarded-For` itself.

use anyhow::{bail, Context, Result};
use axum::http::HeaderMap;
use std::net::IpAddr;

/// A parsed list of trusted proxy addresses / CIDR ranges.
#[derive(Debug, Clone, Default)]
pub struct TrustedProxies {
    nets: Vec<(IpAddr, u8)>,
}

impl TrustedProxies {
    /// Parse entries like `127.0.0.1`, `::1`, `10.0.0.0/8`, `fd00::/8`.
    pub fn parse(entries: &[String]) -> Result<Self> {
        let mut nets = Vec::with_capacity(entries.len());
        for raw in entries {
            let raw = raw.trim();
            let (addr, prefix) = match raw.split_once('/') {
                Some((a, p)) => (a, Some(p)),
                None => (raw, None),
            };
            let ip: IpAddr = addr
                .parse()
                .with_context(|| format!("trusted_proxies: invalid address `{raw}`"))?;
            let max = if ip.is_ipv4() { 32 } else { 128 };
            let prefix = match prefix {
                Some(p) => p
                    .parse::<u8>()
                    .with_context(|| format!("trusted_proxies: invalid prefix in `{raw}`"))?,
                None => max,
            };
            if prefix > max {
                bail!("trusted_proxies: prefix /{prefix} too long in `{raw}`");
            }
            nets.push((ip, prefix));
        }
        Ok(Self { nets })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        self.nets.iter().any(|&(net, prefix)| match (net, ip) {
            (IpAddr::V4(n), IpAddr::V4(i)) => {
                let mask = u32::MAX.checked_shl(32 - prefix as u32).unwrap_or(0);
                u32::from(n) & mask == u32::from(i) & mask
            }
            (IpAddr::V6(n), IpAddr::V6(i)) => {
                let mask = u128::MAX.checked_shl(128 - prefix as u32).unwrap_or(0);
                u128::from(n) & mask == u128::from(i) & mask
            }
            _ => false,
        })
    }

    /// The client IP for a request whose TCP peer is `peer`.
    ///
    /// If `peer` is trusted, walk `X-Forwarded-For` right-to-left and return
    /// the first address that isn't itself a trusted proxy; fall back to
    /// `X-Real-IP`, then to `peer`.
    pub fn client_ip(&self, peer: IpAddr, headers: &HeaderMap) -> IpAddr {
        let peer = peer.to_canonical();
        if !self.contains(peer) {
            return peer;
        }

        let forwarded = headers
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .filter_map(|s| s.trim().parse::<IpAddr>().ok())
            .collect::<Vec<_>>();
        if let Some(ip) = forwarded.into_iter().rev().find(|ip| !self.contains(*ip)) {
            return ip.to_canonical();
        }

        headers
            .get("x-real-ip")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<IpAddr>().ok())
            .map(|ip| ip.to_canonical())
            .unwrap_or(peer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proxies(list: &[&str]) -> TrustedProxies {
        TrustedProxies::parse(&list.iter().map(|s| s.to_string()).collect::<Vec<_>>()).unwrap()
    }

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(*k, v.parse().unwrap());
        }
        h
    }

    #[test]
    fn untrusted_peer_ignores_headers() {
        let p = proxies(&["127.0.0.1"]);
        let ip = p.client_ip(
            "203.0.113.9".parse().unwrap(),
            &headers(&[("x-forwarded-for", "1.2.3.4")]),
        );
        assert_eq!(ip, "203.0.113.9".parse::<IpAddr>().unwrap());
    }

    #[test]
    fn trusted_peer_uses_rightmost_untrusted_forwarded() {
        let p = proxies(&["127.0.0.1", "10.0.0.0/8"]);
        let ip = p.client_ip(
            "127.0.0.1".parse().unwrap(),
            &headers(&[("x-forwarded-for", "6.6.6.6, 198.51.100.7, 10.1.2.3")]),
        );
        assert_eq!(ip, "198.51.100.7".parse::<IpAddr>().unwrap());
    }

    #[test]
    fn falls_back_to_real_ip_then_peer() {
        let p = proxies(&["::1"]);
        let peer: IpAddr = "::1".parse().unwrap();
        assert_eq!(
            p.client_ip(peer, &headers(&[("x-real-ip", "198.51.100.8")])),
            "198.51.100.8".parse::<IpAddr>().unwrap()
        );
        assert_eq!(p.client_ip(peer, &HeaderMap::new()), peer);
    }

    #[test]
    fn cidr_matching() {
        let p = proxies(&["172.16.0.0/12", "fd00::/8"]);
        assert!(p.contains("172.20.0.5".parse().unwrap()));
        assert!(!p.contains("172.32.0.1".parse().unwrap()));
        assert!(p.contains("fd12::1".parse().unwrap()));
        assert!(p.contains("::ffff:172.17.0.1".parse().unwrap()));
    }

    #[test]
    fn rejects_bad_entries() {
        assert!(TrustedProxies::parse(&["nope".into()]).is_err());
        assert!(TrustedProxies::parse(&["10.0.0.0/33".into()]).is_err());
    }
}
