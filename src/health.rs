// Copyright (c) 2026 Jan Holthuis <jan.holthuis@rub.de>
//
// This program is free software: you can redistribute it and/or modify it under the terms of the
// GNU General Public License as published by the Free Software Foundation, version 3.
//
// This program is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY;
// without even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See
// the GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License along with this program. If
// not, see <https://www.gnu.org/licenses/>.
//
// SPDX-License-Identifier: GPL-3.0

//! Health check of a running bridge, for container runtimes without an HTTP client.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use clap::Parser;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::config::DEFAULT_LISTEN;
use crate::stream::HEALTH_PATH;

/// Name of the subcommand that runs the health check.
pub const SUBCOMMAND: &str = "healthcheck";

/// Time limit for the whole health check.
const TIMEOUT: Duration = Duration::from_secs(5);

/// Check whether a running bridge is healthy.
///
/// Exits with status 0 if the bridge answers on its health check endpoint.
#[derive(Debug, Parser)]
#[command(
    name = "snapcast-heos healthcheck",
    bin_name = "snapcast-heos healthcheck"
)]
pub struct HealthCheck {
    /// Address the bridge's HTTP server listens on.
    #[arg(long, env = "LISTEN_ADDRESS", default_value = DEFAULT_LISTEN)]
    pub listen: SocketAddr,
}

/// Check the health check endpoint of the bridge listening on `listen`.
pub async fn check(listen: SocketAddr) -> anyhow::Result<()> {
    tokio::time::timeout(TIMEOUT, request(target(listen)))
        .await
        .with_context(|| format!("No answer within {TIMEOUT:?}"))?
}

/// Address to connect to for a server listening on `listen`.
///
/// A server listening on all interfaces is reached through the loopback interface.
fn target(listen: SocketAddr) -> SocketAddr {
    let ip = match listen.ip() {
        IpAddr::V4(ip) if ip.is_unspecified() => Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(ip) if ip.is_unspecified() => Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    };
    SocketAddr::new(ip, listen.port())
}

/// Request the health check endpoint at `addr` and check the response status.
async fn request(addr: SocketAddr) -> anyhow::Result<()> {
    let mut conn = TcpStream::connect(addr)
        .await
        .with_context(|| format!("Failed to connect to {addr}"))?;
    let request =
        format!("GET {HEALTH_PATH} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    conn.write_all(request.as_bytes()).await?;
    let mut response = Vec::new();
    conn.read_to_end(&mut response).await?;

    let response = String::from_utf8_lossy(&response);
    let Some(status) = response.lines().next() else {
        bail!("Empty response from {addr}");
    };
    ensure!(
        status.split_whitespace().nth(1) == Some("200"),
        "Unhealthy: {status}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::*;
    use crate::stream::{self, AudioStream};

    #[test]
    fn unspecified_address_is_reached_through_loopback() {
        let cases = [
            ("0.0.0.0:8080", "127.0.0.1:8080"),
            ("[::]:8080", "[::1]:8080"),
            ("192.0.2.1:8080", "192.0.2.1:8080"),
        ];
        for (listen, expected) in cases {
            assert_eq!(target(listen.parse().unwrap()), expected.parse().unwrap());
        }
    }

    #[tokio::test]
    async fn running_bridge_is_healthy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(stream::serve(
            listener,
            AudioStream::new(),
            std::future::pending(),
        ));
        check(addr).await.unwrap();
    }

    #[tokio::test]
    async fn missing_bridge_is_unhealthy() {
        // Bind and drop a listener to find a port that nothing listens on.
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        assert!(check(addr).await.is_err());
    }

    #[tokio::test]
    async fn error_status_is_unhealthy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let _ = conn.read(&mut buf).await.unwrap();
            conn.write_all(b"HTTP/1.1 503 Service Unavailable\r\n\r\n")
                .await
                .unwrap();
        });
        let err = check(addr).await.unwrap_err();
        assert!(err.to_string().contains("503"), "{err:#}");
    }
}
