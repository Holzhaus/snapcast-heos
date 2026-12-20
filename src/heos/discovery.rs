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

//! Discovery of HEOS devices with SSDP.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

use anyhow::{Context, bail};
use tokio::net::UdpSocket;
use tokio::time::Instant;
use url::Url;

/// Multicast address and port of SSDP.
pub const SSDP_ADDR: SocketAddr =
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(239, 255, 255, 250)), 1900);

/// Search target that HEOS devices answer to.
const SEARCH_TARGET: &str = "urn:schemas-denon-com:device:ACT-Denon:1";

/// Find a HEOS device by sending an SSDP search to `target`.
///
/// Returns the IP address of the first device that answers within `timeout`.
pub async fn discover(target: SocketAddr, timeout: Duration) -> anyhow::Result<IpAddr> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))
        .await
        .context("Failed to open UDP socket")?;
    let request = format!(
        "M-SEARCH * HTTP/1.1\r\n\
         HOST: {SSDP_ADDR}\r\n\
         MAN: \"ssdp:discover\"\r\n\
         MX: {}\r\n\
         ST: {SEARCH_TARGET}\r\n\
         \r\n",
        timeout.as_secs().clamp(1, 5)
    );
    socket
        .send_to(request.as_bytes(), target)
        .await
        .context("Failed to send SSDP search")?;

    let deadline = Instant::now() + timeout;
    let mut buf = [0; 2048];
    loop {
        let Ok(received) = tokio::time::timeout_at(deadline, socket.recv_from(&mut buf)).await
        else {
            bail!("No HEOS device answered within {timeout:?}");
        };
        let (len, from) = received.context("Failed to receive SSDP response")?;
        let response = String::from_utf8_lossy(&buf[..len]);
        match device_ip(&response) {
            Some(ip) => return Ok(ip),
            None => tracing::debug!(%from, %response, "Ignoring SSDP response"),
        }
    }
}

/// IP address of the HEOS device that sent the SSDP `response`, taken from its location URL.
///
/// Returns `None` for responses of other devices.
fn device_ip(response: &str) -> Option<IpAddr> {
    let mut lines = response.lines();
    if !lines.next()?.starts_with("HTTP/1.1 200") {
        return None;
    }
    let header = |name: &str| {
        response.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim().eq_ignore_ascii_case(name).then(|| value.trim())
        })
    };
    if header("ST")? != SEARCH_TARGET {
        return None;
    }
    match Url::parse(header("LOCATION")?).ok()?.host()? {
        url::Host::Ipv4(ip) => Some(ip.into()),
        url::Host::Ipv6(ip) => Some(ip.into()),
        url::Host::Domain(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RESPONSE: &str = "HTTP/1.1 200 OK\r\n\
        CACHE-CONTROL: max-age=180\r\n\
        location: http://192.0.2.7:60006/upnp/desc/aios_device/aios_device.xml\r\n\
        ST: urn:schemas-denon-com:device:ACT-Denon:1\r\n\
        USN: uuid:0000::urn:schemas-denon-com:device:ACT-Denon:1\r\n\
        \r\n";

    #[test]
    fn device_ip_is_taken_from_location() {
        assert_eq!(device_ip(RESPONSE), Some("192.0.2.7".parse().unwrap()));
    }

    #[test]
    fn other_devices_are_ignored() {
        let other = RESPONSE.replace("ACT-Denon", "MediaRenderer");
        assert_eq!(device_ip(&other), None);
        assert_eq!(device_ip("NOTIFY * HTTP/1.1\r\n\r\n"), None);
    }

    #[tokio::test]
    async fn first_matching_answer_is_returned() {
        let responder = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = responder.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut buf = [0; 2048];
            let (len, from) = responder.recv_from(&mut buf).await.unwrap();
            let other = RESPONSE.replace("ACT-Denon", "MediaRenderer");
            responder.send_to(other.as_bytes(), from).await.unwrap();
            responder.send_to(RESPONSE.as_bytes(), from).await.unwrap();
            String::from_utf8(buf[..len].to_vec()).unwrap()
        });
        let ip = discover(target, Duration::from_secs(5)).await.unwrap();
        assert_eq!(ip, "192.0.2.7".parse::<IpAddr>().unwrap());
        let request = task.await.unwrap();
        assert!(request.starts_with("M-SEARCH * HTTP/1.1\r\n"), "{request}");
        assert!(
            request.contains(&format!("ST: {SEARCH_TARGET}\r\n")),
            "{request}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_answer_times_out() {
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let err = discover(silent.local_addr().unwrap(), Duration::from_secs(1))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("No HEOS device"), "{err:#}");
    }
}
