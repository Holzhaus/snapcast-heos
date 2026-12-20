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

//! Track metadata from the JSON-RPC control interface of the Snapcast server.
//!
//! The audio connection carries no metadata, so the bridge asks the server which stream its
//! client plays and what that stream's current track is.

use std::future::Future;
use std::time::Duration;

use anyhow::{Context, bail};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::stream::{AudioStream, Metadata};

/// Default port of the JSON-RPC control interface.
pub const DEFAULT_CONTROL_PORT: u16 = 1705;

/// Time limit for connecting to the control interface.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Delays between reconnection attempts.
const MIN_RETRY_DELAY: Duration = Duration::from_secs(1);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Notifications after which the server status is requested again: the client may have moved to
/// another group or stream, or the track changed.
const REFRESH_ON: &[&str] = &[
    "Client.OnConnect",
    "Group.OnStreamChanged",
    "Server.OnUpdate",
    "Stream.OnProperties",
    "Stream.OnUpdate",
];

/// How the bridge's own client is found in the server status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientMatch {
    /// The client ID, which is the host ID the client reported.
    Id(String),
    /// The client name the client reported, used if the host ID is the unknown MAC address.
    Name(String),
}

/// Keep the metadata of `audio` up to date until `shutdown` completes.
///
/// Errors are logged and retried, since metadata is not essential for playback.
pub async fn run(
    host: String,
    port: u16,
    client: ClientMatch,
    audio: AudioStream,
    shutdown: impl Future<Output = ()>,
) {
    tokio::pin!(shutdown);
    let mut delay = MIN_RETRY_DELAY;
    loop {
        let result = tokio::select! {
            () = &mut shutdown => return,
            result = session(&host, port, &client, &audio, &mut delay) => result,
        };
        if let Err(err) = result {
            tracing::warn!("Snapcast control connection failed, retrying in {delay:?}: {err:#}");
        }
        tokio::select! {
            () = &mut shutdown => return,
            () = tokio::time::sleep(delay) => {}
        }
        delay = (delay * 2).min(MAX_RETRY_DELAY);
    }
}

/// Follow the metadata over one connection to the control interface.
///
/// `delay` is reset once the connection works.
async fn session(
    host: &str,
    port: u16,
    client: &ClientMatch,
    audio: &AudioStream,
    delay: &mut Duration,
) -> anyhow::Result<()> {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host, port)))
        .await
        .map_err(|_| anyhow::anyhow!("no answer within {CONNECT_TIMEOUT:?}"))?
        .with_context(|| format!("Failed to connect to {host}:{port}"))?;
    let (reader, mut writer) = stream.into_split();
    let mut lines = BufReader::new(reader).lines();

    let mut next_id = 0u64;
    let mut request_status = async |writer: &mut tokio::net::tcp::OwnedWriteHalf| {
        next_id += 1;
        let request = json!({"id": next_id, "jsonrpc": "2.0", "method": "Server.GetStatus"});
        writer.write_all(format!("{request}\r\n").as_bytes()).await
    };
    request_status(&mut writer).await?;

    while let Some(line) = lines.next_line().await? {
        let message: Value =
            serde_json::from_str(&line).with_context(|| format!("Invalid message: {line}"))?;
        if let Some(method) = message["method"].as_str() {
            if REFRESH_ON.contains(&method) {
                request_status(&mut writer).await?;
            }
            continue;
        }
        if let Some(error) = message.get("error") {
            bail!("Server.GetStatus failed: {error}");
        }
        if let Some(server) = message["result"].get("server") {
            *delay = MIN_RETRY_DELAY;
            audio.set_metadata(find_metadata(server, client).unwrap_or_default());
        }
    }
    bail!("Snapcast server closed the control connection")
}

/// Metadata of the stream that `client` plays, according to the `server` status.
///
/// Returns `None` if the client is not known to the server.
fn find_metadata(server: &Value, client: &ClientMatch) -> Option<Metadata> {
    let groups = server["groups"].as_array()?;
    let matches = |c: &Value| match client {
        ClientMatch::Id(id) => c["id"] == id.as_str(),
        ClientMatch::Name(name) => c["snapclient"]["name"] == name.as_str(),
    };
    // Prefer a connected client if a former client with the same name is still listed.
    let candidates = || {
        groups.iter().flat_map(|group| {
            group["clients"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|c| matches(c))
                .map(move |c| (group, c))
        })
    };
    let (group, _) = candidates()
        .find(|(_, c)| c["connected"] == true)
        .or_else(|| candidates().next())?;

    let stream_id = group["stream_id"].as_str()?;
    let stream = server["streams"]
        .as_array()?
        .iter()
        .find(|stream| stream["id"] == stream_id)?;
    Some(Metadata {
        station: Some(stream_id.to_owned()),
        title: track_title(&stream["properties"]["metadata"]),
    })
}

/// Title of a track in the form `Artist - Title`, from Snapcast's stream metadata.
fn track_title(metadata: &Value) -> String {
    let text = |value: &Value| value.as_str().map(str::trim).unwrap_or_default().to_owned();
    // MPRIS metadata has a list of artists, but some streams set a single string.
    let artist = match &metadata["artist"] {
        Value::Array(artists) => artists
            .iter()
            .map(text)
            .filter(|artist| !artist.is_empty())
            .collect::<Vec<_>>()
            .join(", "),
        other => text(other),
    };
    let title = text(&metadata["title"]);
    match (artist.is_empty(), title.is_empty()) {
        (false, false) => format!("{artist} - {title}"),
        (false, true) => artist,
        (true, _) => title,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn status() -> Value {
        json!({
            "groups": [
                {
                    "stream_id": "Radio",
                    "clients": [
                        {"id": "kitchen", "connected": true, "snapclient": {"name": "Snapclient"}},
                        {"id": "old", "connected": false, "snapclient": {"name": "snapcast-heos"}},
                    ],
                },
                {
                    "stream_id": "Spotify",
                    "clients": [
                        {"id": "heos", "connected": true, "snapclient": {"name": "snapcast-heos"}},
                    ],
                },
            ],
            "streams": [
                {"id": "Radio", "properties": {"metadata": {"title": "News"}}},
                {"id": "Spotify", "properties": {"metadata": {
                    "title": "Song", "artist": ["Artist A", "Artist B"], "album": "Album",
                }}},
            ],
        })
    }

    #[test]
    fn metadata_of_the_client_group_stream() {
        let expected = Metadata {
            station: Some("Spotify".into()),
            title: "Artist A, Artist B - Song".into(),
        };
        let by_id = find_metadata(&status(), &ClientMatch::Id("heos".into()));
        assert_eq!(by_id.as_ref(), Some(&expected));
        // The disconnected client with the same name is ignored.
        let by_name = find_metadata(&status(), &ClientMatch::Name("snapcast-heos".into()));
        assert_eq!(by_name.as_ref(), Some(&expected));
    }

    #[test]
    fn unknown_client_has_no_metadata() {
        assert_eq!(find_metadata(&status(), &ClientMatch::Id("x".into())), None);
        assert_eq!(
            find_metadata(&Value::Null, &ClientMatch::Id("x".into())),
            None
        );
    }

    #[test]
    fn track_title_variants() {
        assert_eq!(track_title(&json!({"artist": "A", "title": "T"})), "A - T");
        assert_eq!(
            track_title(&json!({"artist": ["A", " "], "title": ""})),
            "A"
        );
        assert_eq!(track_title(&json!({"title": "T"})), "T");
        assert_eq!(track_title(&json!({})), "");
        assert_eq!(track_title(&Value::Null), "");
    }

    #[tokio::test]
    async fn metadata_follows_notifications() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (conn, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = conn.into_split();
            let mut lines = BufReader::new(reader).lines();
            let mut status = status();
            for title in ["Song", "Next Song"] {
                let request: Value =
                    serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
                assert_eq!(request["method"], "Server.GetStatus");
                status["streams"][1]["properties"]["metadata"]["title"] = title.into();
                let response = json!({"id": request["id"], "jsonrpc": "2.0",
                    "result": {"server": status}});
                writer
                    .write_all(format!("{response}\r\n").as_bytes())
                    .await
                    .unwrap();
                let notification = json!({"jsonrpc": "2.0", "method": "Stream.OnProperties",
                    "params": {"id": "Spotify"}});
                writer
                    .write_all(format!("{notification}\r\n").as_bytes())
                    .await
                    .unwrap();
            }
            // Keep the connection open until the client is done.
            lines.next_line().await.ok();
        });

        let audio = AudioStream::new();
        let mut metadata = audio.subscribe_metadata();
        let client = tokio::spawn(run(
            addr.ip().to_string(),
            addr.port(),
            ClientMatch::Id("heos".into()),
            audio.clone(),
            std::future::pending(),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            metadata
                .wait_for(|m| m.title == "Artist A, Artist B - Next Song")
                .await
                .unwrap();
        })
        .await
        .expect("metadata should be updated");
        assert_eq!(metadata.borrow().station.as_deref(), Some("Spotify"));
        client.abort();
        server.abort();
    }
}
