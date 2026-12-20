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

//! Playback through the UPnP media renderer of a HEOS device.
//!
//! Unlike streams started over the HEOS CLI, which HEOS shows as `Url Stream`, UPnP playback
//! shows the track metadata sent along with the stream URL.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use url::Url;

use crate::stream::Metadata;

/// TCP port of the UPnP HTTP server of HEOS devices.
pub const PORT: u16 = 60006;

/// Path of the device description of HEOS devices.
const DESCRIPTION_PATH: &str = "/upnp/desc/aios_device/aios_device.xml";

/// UPnP service that controls playback.
const AV_TRANSPORT: &str = "urn:schemas-upnp-org:service:AVTransport:1";

/// Title shown if the track title and the Snapcast stream are unknown.
const DEFAULT_TITLE: &str = "Snapcast";

/// Largest HTTP response accepted from the device.
const MAX_RESPONSE_LEN: u64 = 1 << 20;

/// The media renderer of a HEOS device.
#[derive(Debug, Clone)]
pub struct Renderer {
    addr: SocketAddr,
    control_path: String,
    timeout: Duration,
}

impl Renderer {
    /// Find the media renderer of the device whose UPnP server listens on `addr`.
    pub async fn connect(addr: SocketAddr, timeout: Duration) -> anyhow::Result<Self> {
        let request =
            format!("GET {DESCRIPTION_PATH} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        let description = http(addr, request.as_bytes(), timeout)
            .await
            .context("Failed to read UPnP device description")?;
        let control_path =
            control_path(&description).context("The HEOS device has no UPnP media renderer")?;
        Ok(Self {
            addr,
            control_path,
            timeout,
        })
    }

    /// Replace what the renderer plays with the stream at `url`.
    pub async fn set_uri(&self, url: &Url, metadata: &Metadata) -> anyhow::Result<()> {
        let didl = didl(url, metadata);
        self.call(
            "SetAVTransportURI",
            &[("CurrentURI", url.as_str()), ("CurrentURIMetaData", &didl)],
        )
        .await
    }

    /// Play the stream at `url` once the current one ends.
    pub async fn set_next_uri(&self, url: &Url, metadata: &Metadata) -> anyhow::Result<()> {
        let didl = didl(url, metadata);
        self.call(
            "SetNextAVTransportURI",
            &[("NextURI", url.as_str()), ("NextURIMetaData", &didl)],
        )
        .await
    }

    /// Start playback.
    pub async fn play(&self) -> anyhow::Result<()> {
        self.call("Play", &[("Speed", "1")]).await
    }

    /// Stop playback.
    pub async fn stop(&self) -> anyhow::Result<()> {
        self.call("Stop", &[]).await
    }

    /// Call an action of the AVTransport service.
    async fn call(&self, action: &str, args: &[(&str, &str)]) -> anyhow::Result<()> {
        let args: String = std::iter::once(("InstanceID", "0"))
            .chain(args.iter().copied())
            .map(|(name, value)| format!("<{name}>{}</{name}>", escape(value)))
            .collect();
        let body = format!(
            r#"<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:{action} xmlns:u="{AV_TRANSPORT}">{args}</u:{action}></s:Body></s:Envelope>"#
        );
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: text/xml; charset=\"utf-8\"\r\n\
             SOAPACTION: \"{AV_TRANSPORT}#{action}\"\r\nContent-Length: {len}\r\n\
             Connection: close\r\n\r\n{body}",
            path = self.control_path,
            addr = self.addr,
            len = body.len(),
        );
        http(self.addr, request.as_bytes(), self.timeout)
            .await
            .with_context(|| format!("UPnP action {action} failed"))?;
        Ok(())
    }
}

/// Send an HTTP `request` to `addr` and return the body of a successful response.
async fn http(addr: SocketAddr, request: &[u8], timeout: Duration) -> anyhow::Result<String> {
    let exchange = async {
        let mut conn = TcpStream::connect(addr)
            .await
            .with_context(|| format!("Failed to connect to {addr}"))?;
        conn.write_all(request).await?;
        let mut response = Vec::new();
        (&mut conn)
            .take(MAX_RESPONSE_LEN)
            .read_to_end(&mut response)
            .await?;
        anyhow::Ok(response)
    };
    let response = tokio::time::timeout(timeout, exchange)
        .await
        .map_err(|_| anyhow::anyhow!("no answer within {timeout:?}"))??;
    let response = String::from_utf8_lossy(&response);
    let (head, body) = response
        .split_once("\r\n\r\n")
        .context("Invalid HTTP response")?;
    let status = head.lines().next().unwrap_or_default();
    let chunked = head.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.trim().eq_ignore_ascii_case("transfer-encoding")
                && value.trim().eq_ignore_ascii_case("chunked")
        })
    });
    let body = if chunked {
        dechunk(body)?
    } else {
        body.to_owned()
    };
    if status.split_whitespace().nth(1) != Some("200") {
        let detail = tag(&body, "errorDescription")
            .or_else(|| tag(&body, "faultstring"))
            .unwrap_or_default();
        bail!("{status} {detail}");
    }
    Ok(body)
}

/// Decode a body with chunked transfer encoding.
fn dechunk(mut body: &str) -> anyhow::Result<String> {
    let mut decoded = String::new();
    loop {
        let (size, rest) = body.split_once("\r\n").context("Invalid chunk")?;
        let size = usize::from_str_radix(size.split(';').next().unwrap_or_default().trim(), 16)
            .context("Invalid chunk size")?;
        if size == 0 {
            return Ok(decoded);
        }
        let chunk = rest.get(..size).context("Truncated chunk")?;
        decoded.push_str(chunk);
        body = rest
            .get(size..)
            .unwrap_or_default()
            .trim_start_matches("\r\n");
    }
}

/// Text of the first `<name>` element in `xml`, without unescaping.
fn tag<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&format!("</{name}>"))?;
    Some(&xml[start..start + end])
}

/// Path of the AVTransport control URL in a device `description`.
fn control_path(description: &str) -> Option<String> {
    let service = &description[description.find(AV_TRANSPORT)?..];
    let service = &service[..service.find("</service>").unwrap_or(service.len())];
    let url = tag(service, "controlURL")?.trim();
    if url.starts_with('/') {
        return Some(url.to_owned());
    }
    match Url::parse(url) {
        Ok(url) => Some(url.path().to_owned()),
        Err(_) => Some(format!("/{url}")),
    }
}

/// DIDL-Lite description of the stream at `url` with `metadata`.
///
/// The Snapcast stream name stands in for an unknown title and album.
fn didl(url: &Url, metadata: &Metadata) -> String {
    let station = metadata.station.as_deref().unwrap_or(DEFAULT_TITLE);
    let or_station = |value: &str| {
        if value.is_empty() {
            station.to_owned()
        } else {
            value.to_owned()
        }
    };
    let title = escape(&or_station(&metadata.title));
    let album = escape(&or_station(&metadata.album));
    let artist = escape(&metadata.artist);
    let url = escape(url.as_str());
    format!(
        r#"<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/"><item id="1" parentID="0" restricted="1"><dc:title>{title}</dc:title><dc:creator>{artist}</dc:creator><upnp:artist>{artist}</upnp:artist><upnp:album>{album}</upnp:album><upnp:class>object.item.audioItem.musicTrack</upnp:class><res protocolInfo="http-get:*:audio/wav:*">{url}</res></item></DIDL-Lite>"#
    )
}

/// Escape `value` for use as XML text or attribute value.
fn escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            // Not allowed in XML 1.0.
            c if c.is_control() && !matches!(c, '\t' | '\n' | '\r') => escaped.push(' '),
            c => escaped.push(c),
        }
    }
    escaped
}

#[cfg(test)]
pub(super) mod tests {
    use tokio::io::{AsyncBufReadExt, BufReader};
    use tokio::net::TcpListener;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(5);

    /// Description with the services in the order of a HEOS device.
    pub(in crate::heos) const DESCRIPTION: &str = "<root><device><serviceList>\
        <service><serviceType>urn:schemas-denon-com:service:ACT:1</serviceType>\
        <controlURL>/ACT/control</controlURL></service>\
        <service><serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>\
        <SCPDURL>/upnp/scpd/renderer_dvc/AVTransport.xml</SCPDURL>\
        <controlURL>/upnp/control/renderer_dvc/AVTransport</controlURL></service>\
        </serviceList></device></root>";

    fn metadata() -> Metadata {
        Metadata {
            station: Some("Spotify".into()),
            title: "Größe <über> Öl".into(),
            artist: "Tom & Jerry".into(),
            album: String::new(),
        }
    }

    /// Start a fake UPnP server that answers each connection with the next response and returns
    /// the requests it received.
    pub(in crate::heos) async fn fake_server(
        responses: Vec<String>,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for response in responses {
                let (conn, _) = listener.accept().await.unwrap();
                let mut conn = BufReader::new(conn);
                let mut request = String::new();
                let mut len = 0;
                loop {
                    let mut line = String::new();
                    conn.read_line(&mut line).await.unwrap();
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        len = value.trim().parse().unwrap();
                    }
                    request.push_str(&line);
                    if line == "\r\n" {
                        break;
                    }
                }
                let mut body = vec![0; len];
                conn.read_exact(&mut body).await.unwrap();
                request.push_str(&String::from_utf8(body).unwrap());
                requests.push(request);
                conn.get_mut().write_all(response.as_bytes()).await.unwrap();
            }
            requests
        });
        (addr, task)
    }

    pub(in crate::heos) fn ok(body: &str) -> String {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    }

    #[test]
    fn control_path_of_av_transport() {
        assert_eq!(
            control_path(DESCRIPTION).as_deref(),
            Some("/upnp/control/renderer_dvc/AVTransport")
        );
        let absolute = DESCRIPTION.replace(
            "<controlURL>/upnp",
            "<controlURL>http://192.0.2.1:60006/upnp",
        );
        assert_eq!(
            control_path(&absolute).as_deref(),
            Some("/upnp/control/renderer_dvc/AVTransport")
        );
        assert_eq!(control_path("<root/>"), None);
    }

    #[test]
    fn didl_is_escaped_and_falls_back_to_the_station() {
        let url = Url::parse("http://192.0.2.2:8080/stream.wav?track=1&x=y").unwrap();
        let didl = didl(&url, &metadata());
        assert!(
            didl.contains("<dc:title>Größe &lt;über&gt; Öl</dc:title>"),
            "{didl}"
        );
        assert!(
            didl.contains("<upnp:artist>Tom &amp; Jerry</upnp:artist>"),
            "{didl}"
        );
        assert!(didl.contains("<upnp:album>Spotify</upnp:album>"), "{didl}");
        assert!(
            didl.contains(">http://192.0.2.2:8080/stream.wav?track=1&amp;x=y</res>"),
            "{didl}"
        );

        let unknown = super::didl(&url, &Metadata::default());
        assert!(
            unknown.contains("<dc:title>Snapcast</dc:title>"),
            "{unknown}"
        );
    }

    #[test]
    fn control_characters_are_replaced() {
        assert_eq!(escape("a\u{1}b\tc"), "a b\tc");
    }

    #[test]
    fn chunked_body_is_decoded() {
        assert_eq!(
            dechunk("4\r\nWiki\r\n5;x=y\r\npedia\r\n0\r\n\r\n").unwrap(),
            "Wikipedia"
        );
        assert!(dechunk("9\r\nshort\r\n").is_err());
    }

    #[tokio::test]
    async fn stream_is_played_with_metadata() {
        let (addr, server) = fake_server(vec![
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{DESCRIPTION}\r\n0\r\n\r\n",
                DESCRIPTION.len()
            ),
            ok("<s:Envelope/>"),
            ok("<s:Envelope/>"),
            ok("<s:Envelope/>"),
            ok("<s:Envelope/>"),
        ])
        .await;
        let renderer = Renderer::connect(addr, TIMEOUT).await.unwrap();
        let url = Url::parse("http://192.0.2.2:8080/stream.wav?track=1").unwrap();
        renderer.set_uri(&url, &metadata()).await.unwrap();
        renderer.play().await.unwrap();
        renderer.set_next_uri(&url, &metadata()).await.unwrap();
        renderer.stop().await.unwrap();

        let requests = server.await.unwrap();
        assert!(requests[0].starts_with(&format!("GET {DESCRIPTION_PATH} HTTP/1.1\r\n")));
        let set_uri = &requests[1];
        assert!(set_uri.starts_with("POST /upnp/control/renderer_dvc/AVTransport HTTP/1.1\r\n"));
        assert!(
            set_uri.contains(
                "SOAPACTION: \"urn:schemas-upnp-org:service:AVTransport:1#SetAVTransportURI\""
            ),
            "{set_uri}"
        );
        assert!(set_uri.contains("<InstanceID>0</InstanceID><CurrentURI>http://192.0.2.2:8080/stream.wav?track=1</CurrentURI>"), "{set_uri}");
        // The DIDL-Lite document is escaped once more as the argument value.
        assert!(
            set_uri.contains("<CurrentURIMetaData>&lt;DIDL-Lite"),
            "{set_uri}"
        );
        assert!(set_uri.contains("Tom &amp;amp; Jerry"), "{set_uri}");
        assert!(requests[2].contains("<u:Play "), "{}", requests[2]);
        assert!(requests[2].contains("<Speed>1</Speed>"), "{}", requests[2]);
        assert!(
            requests[3].contains("<NextURI>http://192.0.2.2:8080/stream.wav?track=1</NextURI>"),
            "{}",
            requests[3]
        );
        let stop = &requests[4];
        assert!(stop.contains("#Stop\""), "{stop}");
        assert!(
            stop.contains("<InstanceID>0</InstanceID></u:Stop>"),
            "{stop}"
        );
    }

    #[tokio::test]
    async fn soap_fault_is_reported() {
        let fault = "<s:Envelope><s:Body><s:Fault><faultstring>UPnPError</faultstring>\
            <detail><UPnPError><errorCode>716</errorCode>\
            <errorDescription>Resource not found</errorDescription></UPnPError></detail>\
            </s:Fault></s:Body></s:Envelope>";
        let (addr, _server) = fake_server(vec![
            ok(DESCRIPTION),
            format!(
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\n\r\n{fault}",
                fault.len()
            ),
        ])
        .await;
        let renderer = Renderer::connect(addr, TIMEOUT).await.unwrap();
        let err = renderer.play().await.unwrap_err();
        let err = format!("{err:#}");
        assert!(err.contains("Play failed"), "{err}");
        assert!(
            err.contains("500 Internal Server Error Resource not found"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn device_without_renderer_is_reported() {
        let (addr, _server) = fake_server(vec![ok("<root/>")]).await;
        let err = Renderer::connect(addr, TIMEOUT).await.unwrap_err();
        assert!(err.to_string().contains("no UPnP media renderer"), "{err}");
    }
}
