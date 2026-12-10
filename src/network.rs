use std::{net::IpAddr, sync::Arc};

use axum::http::HeaderMap;
use ipnet::IpNet;

fn source_networks(cidrs: &[String]) -> Result<Vec<IpNet>, String> {
    cidrs
        .iter()
        .map(|cidr| {
            let network = cidr
                .parse::<IpNet>()
                .map_err(|_| format!("invalid source CIDR {cidr:?}"))?;
            if network != network.trunc() {
                return Err(format!(
                    "source CIDR {cidr:?} must be written as {}",
                    network.trunc()
                ));
            }
            if matches!(network.addr(), IpAddr::V6(address) if address.to_ipv4_mapped().is_some()) {
                return Err(format!("use an IPv4 source CIDR instead of {cidr:?}"));
            }
            Ok(network)
        })
        .collect()
}

/// A configured source allowlist. An empty list leaves the source unrestricted.
#[derive(Clone, Default)]
pub struct AllowedSourceNetworks(Arc<[IpNet]>);

impl AllowedSourceNetworks {
    pub fn new(cidrs: &[String]) -> Result<Self, String> {
        Ok(Self(source_networks(cidrs)?.into()))
    }

    pub(crate) fn allows(&self, address: Option<IpAddr>) -> bool {
        self.0.is_empty()
            || address.is_some_and(|address| {
                let address = address.to_canonical();
                self.0.iter().any(|network| network.contains(&address))
            })
    }

    pub(crate) fn cidrs(&self) -> Vec<String> {
        self.0.iter().map(ToString::to_string).collect()
    }
}

/// Use as an Axum extension on a listener behind controlled reverse proxies.
#[derive(Clone)]
pub struct TrustedProxies(Arc<[IpNet]>);

impl TrustedProxies {
    pub fn new(cidrs: &[String]) -> Result<Self, String> {
        let networks = source_networks(cidrs)?;
        if networks.iter().any(|network| network.prefix_len() == 0) {
            return Err("trusted proxy CIDRs must identify specific proxy networks".into());
        }
        Ok(Self(networks.into()))
    }

    pub(crate) fn source_ip(&self, peer: IpAddr, headers: &HeaderMap) -> Option<IpAddr> {
        let peer = peer.to_canonical();
        if !self.contains(peer) {
            return Some(peer);
        }
        // Multiple field lines form one chain in arrival order. Ignore values left of the trust boundary.
        let fields: Vec<_> = headers.get_all("x-forwarded-for").iter().collect();
        for field in fields.into_iter().rev() {
            for value in field.to_str().ok()?.rsplit(',') {
                let address = value.trim().parse::<IpAddr>().ok()?.to_canonical();
                if !self.contains(address) {
                    return Some(address);
                }
            }
        }
        None
    }

    fn contains(&self, address: IpAddr) -> bool {
        self.0.iter().any(|network| network.contains(&address))
    }
}
