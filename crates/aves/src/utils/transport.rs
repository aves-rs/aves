//! Endpoint catalog projection, independent of MCP implementations.

use std::net::IpAddr;

use serde::Serialize;

use crate::bus::{BusRpcContext, DomainPublication};

/// One MCP domain endpoint derived from the canonical MCP registry.
#[derive(Clone, Debug, Serialize)]
pub struct DeveloperMcpEndpoint {
    /// Human-readable server name.
    pub server_name: String,
    /// Domain route segment.
    pub domain: String,
    /// Complete loopback URL.
    pub url: String,
}

/// Projects registered publications into the developer MCP endpoint catalog.
pub fn developer_mcp_endpoints<E: 'static>(
    publications: &[DomainPublication<BusRpcContext, E>],
    host: &IpAddr,
    port: u16,
) -> Vec<DeveloperMcpEndpoint> {
    publications
        .iter()
        .map(|domain| DeveloperMcpEndpoint {
            server_name: domain.server_name.to_string(),
            domain: domain.route_slug.to_string(),
            url: format!("http://{}:{port}/mcp/{}", host, domain.route_slug),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_catalog_projects_registered_publications_in_order() {
        static PUBLICATIONS: [DomainPublication<BusRpcContext, std::io::Error>; 2] = [
            DomainPublication {
                server_name: "First",
                route_slug: "first",
                operations: &[],
            },
            DomainPublication {
                server_name: "Second",
                route_slug: "second",
                operations: &[],
            },
        ];
        let endpoints = developer_mcp_endpoints(&PUBLICATIONS, &"::1".parse().unwrap(), 9000);
        assert_eq!(
            endpoints
                .iter()
                .map(|endpoint| endpoint.domain.as_str())
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        assert_eq!(
            endpoints
                .iter()
                .map(|endpoint| endpoint.server_name.as_str())
                .collect::<Vec<_>>(),
            ["First", "Second"]
        );
        assert_eq!(endpoints[0].url, "http://::1:9000/mcp/first");
        assert_eq!(
            serde_json::to_value(&endpoints[0]).unwrap(),
            serde_json::json!({ "server_name": "First", "domain": "first", "url": "http://::1:9000/mcp/first" })
        );
        assert!(developer_mcp_endpoints::<std::io::Error>(&[], &"127.0.0.1".parse().unwrap(), 9000).is_empty());
    }
}
