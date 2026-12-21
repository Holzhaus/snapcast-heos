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

//! Control of a HEOS player.

mod discovery;
mod protocol;
mod upnp;

use std::future::Future;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::time::Duration;

use anyhow::{Context, bail};
use serde_json::Value;
use url::Url;

use protocol::{Command, CommandError, Connection, unescape};
use upnp::Renderer;

use crate::stream::Metadata;

/// TCP port of the HEOS CLI.
const HEOS_PORT: u16 = 1255;

/// How long to wait for HEOS devices to answer an SSDP search.
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Time limit for connecting to a HEOS device and for each command.
///
/// Commands sent on a connection that broke, for example because the device restarted, are
/// never answered.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

/// A player that can play the audio stream.
pub trait Player: Send {
    /// IP address of the HEOS device this player is controlled through.
    fn device_ip(&self) -> IpAddr;

    /// Play the stream at `url`, showing `metadata` if the player supports it.
    fn play(
        &mut self,
        url: &Url,
        metadata: &Metadata,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Play the stream at `url` with `metadata` once the current stream ends.
    ///
    /// Does nothing if the player shows no metadata.
    fn play_next(
        &mut self,
        url: &Url,
        metadata: &Metadata,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Stop playback.
    fn stop(&mut self) -> impl Future<Output = anyhow::Result<()>> + Send;

    /// Set the volume in percent and the mute state.
    fn set_volume(
        &mut self,
        percent: u16,
        muted: bool,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;
}

/// Creates connections to a [`Player`].
pub trait Connector: Send + Sync {
    /// Type of the connected player.
    type Player: Player;

    /// Connect to the player.
    fn connect(&self) -> impl Future<Output = anyhow::Result<Self::Player>> + Send;
}

/// A player of a HEOS system.
#[derive(Debug)]
pub struct HeosPlayer {
    connection: Connection,
    device_ip: IpAddr,
    id: i64,
    /// Media renderer of the player's device, to play streams with metadata.
    renderer: Option<Renderer>,
}

impl HeosPlayer {
    /// Play the stream at `url` over the HEOS CLI, replacing the queue of the player.
    ///
    /// HEOS devices append streams to the queue, so the stream would only start after the queued
    /// tracks.
    async fn play_stream(&mut self, url: &Url) -> anyhow::Result<()> {
        self.clear_queue().await?;
        let command = Command::new("browse/play_stream")
            .param("pid", self.id)
            .url(url);
        self.connection
            .send(&command)
            .await
            .context("Failed to play stream")?;
        Ok(())
    }
}

impl HeosPlayer {
    /// Remove all tracks from the queue of the player.
    async fn clear_queue(&mut self) -> anyhow::Result<()> {
        let command = Command::new("player/clear_queue").param("pid", self.id);
        match self.connection.send(&command).await {
            Ok(_) => Ok(()),
            // HEOS refuses to clear an empty queue. Streams played over UPnP never enter it.
            Err(err)
                if err
                    .downcast_ref::<CommandError>()
                    .is_some_and(|err| err.eid == Some(CommandError::NO_DATA)) =>
            {
                Ok(())
            }
            Err(err) => Err(err.context("Failed to clear queue")),
        }
    }
}

impl Player for HeosPlayer {
    fn device_ip(&self) -> IpAddr {
        self.device_ip
    }

    /// Play the stream at `url`.
    ///
    /// Over UPnP, the player shows `metadata`. Over the HEOS CLI, it shows `Url Stream`.
    async fn play(&mut self, url: &Url, metadata: &Metadata) -> anyhow::Result<()> {
        match &self.renderer {
            Some(renderer) => {
                renderer.set_uri(url, metadata).await?;
                renderer.play().await
            }
            None => self.play_stream(url).await,
        }
    }

    async fn play_next(&mut self, url: &Url, metadata: &Metadata) -> anyhow::Result<()> {
        match &self.renderer {
            Some(renderer) => renderer.set_next_uri(url, metadata).await,
            None => Ok(()),
        }
    }

    /// Stop playback and clear the queue.
    ///
    /// A stopped stream stays in the queue as `Url Stream`, which HEOS keeps showing as the
    /// current track.
    async fn stop(&mut self) -> anyhow::Result<()> {
        if let Some(renderer) = &self.renderer {
            renderer.stop().await?;
        } else {
            let command = Command::new("player/set_play_state")
                .param("pid", self.id)
                .param("state", "stop");
            self.connection
                .send(&command)
                .await
                .context("Failed to stop playback")?;
        }
        self.clear_queue().await
    }

    async fn set_volume(&mut self, percent: u16, muted: bool) -> anyhow::Result<()> {
        let command = Command::new("player/set_volume")
            .param("pid", self.id)
            .param("level", percent.min(100));
        self.connection
            .send(&command)
            .await
            .context("Failed to set volume")?;
        let command = Command::new("player/set_mute")
            .param("pid", self.id)
            .param("state", if muted { "on" } else { "off" });
        self.connection
            .send(&command)
            .await
            .context("Failed to set mute state")?;
        Ok(())
    }
}

/// Connects to a HEOS player, optionally through a fixed HEOS device.
#[derive(Debug, Clone)]
pub struct HeosConnector {
    host: Option<IpAddr>,
    port: u16,
    player: Option<String>,
    /// Port of the UPnP server of the player's device, if streams are played over UPnP.
    upnp_port: Option<u16>,
}

impl HeosConnector {
    /// Create a connector.
    ///
    /// It connects to the HEOS device at `host`, or discovers one with SSDP if not set. `player`
    /// is the name or ID of the player and only needed if the system has more than one player.
    pub fn new(host: Option<IpAddr>, player: Option<String>) -> Self {
        Self {
            host,
            port: HEOS_PORT,
            player,
            upnp_port: None,
        }
    }

    /// Play streams over the UPnP media renderer of the player's device, which shows track
    /// metadata, instead of over the HEOS CLI.
    #[must_use]
    pub fn upnp(mut self, enabled: bool) -> Self {
        self.upnp_port = enabled.then_some(upnp::PORT);
        self
    }

    /// IP address of the configured HEOS device, or of a discovered one.
    async fn device_ip(&self) -> anyhow::Result<IpAddr> {
        if let Some(ip) = self.host {
            return Ok(ip);
        }
        tracing::info!("Searching for HEOS devices");
        let ip = discovery::discover(discovery::SSDP_ADDR, DISCOVERY_TIMEOUT)
            .await
            .context("HEOS device discovery failed")?;
        tracing::info!(%ip, "Found HEOS device");
        Ok(ip)
    }
}

impl Connector for HeosConnector {
    type Player = HeosPlayer;

    async fn connect(&self) -> anyhow::Result<HeosPlayer> {
        let device_ip = self.device_ip().await?;
        let mut connection =
            Connection::connect(SocketAddr::new(device_ip, self.port), COMMAND_TIMEOUT)
                .await
                .with_context(|| format!("Failed to connect to HEOS device at {device_ip}"))?;
        let response = connection
            .send(&Command::new("player/get_players"))
            .await
            .context("Failed to list HEOS players")?;
        let players = parse_players(&response.payload)?;
        let player = select_player(&players, self.player.as_deref())?;
        tracing::info!(name = %player.name, id = player.id, "Using HEOS player");
        let renderer = match self.upnp_port {
            Some(port) => {
                // The player may belong to another device than the one controlled.
                let ip = player.ip.unwrap_or(device_ip);
                let renderer = Renderer::connect(SocketAddr::new(ip, port), COMMAND_TIMEOUT)
                    .await
                    .with_context(|| format!("Failed to use UPnP on the HEOS device at {ip}"))?;
                Some(renderer)
            }
            None => None,
        };
        Ok(HeosPlayer {
            id: player.id,
            connection,
            device_ip,
            renderer,
        })
    }
}

/// A player as listed by `player/get_players`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PlayerInfo {
    name: String,
    id: i64,
    /// IP address of the player's device.
    ip: Option<IpAddr>,
}

/// Parse the payload of `player/get_players`.
fn parse_players(payload: &Value) -> anyhow::Result<Vec<PlayerInfo>> {
    let players = payload
        .as_array()
        .with_context(|| format!("Invalid list of HEOS players: {payload}"))?;
    players
        .iter()
        .map(|player| {
            Ok(PlayerInfo {
                name: unescape(player["name"].as_str().unwrap_or_default()),
                id: player["pid"]
                    .as_i64()
                    .with_context(|| format!("HEOS player without ID: {player}"))?,
                ip: player["ip"].as_str().and_then(|ip| ip.parse().ok()),
            })
        })
        .collect()
}

/// Select the player matching `selector` (a name or a player ID).
///
/// Without a selector, the only player of the system is selected.
fn select_player<'a>(
    players: &'a [PlayerInfo],
    selector: Option<&str>,
) -> anyhow::Result<&'a PlayerInfo> {
    let names = || {
        players
            .iter()
            .map(|player| format!("{} (pid {})", player.name, player.id))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let Some(selector) = selector else {
        return match players {
            [player] => Ok(player),
            [] => bail!("The HEOS system has no players"),
            _ => bail!(
                "The HEOS system has several players, select one of: {}",
                names()
            ),
        };
    };

    players
        .iter()
        .find(|player| player.id.to_string() == selector)
        .or_else(|| {
            players
                .iter()
                .find(|player| player.name.eq_ignore_ascii_case(selector))
        })
        .with_context(|| {
            format!(
                "No HEOS player named {selector:?}, choose one of: {}",
                names()
            )
        })
}

/// Local IP address that is used to reach `remote`.
///
/// No packets are sent: connecting a UDP socket only selects the route.
pub fn local_ip_towards(remote: IpAddr) -> std::io::Result<IpAddr> {
    let unspecified: IpAddr = match remote {
        IpAddr::V4(_) => std::net::Ipv4Addr::UNSPECIFIED.into(),
        IpAddr::V6(_) => std::net::Ipv6Addr::UNSPECIFIED.into(),
    };
    let socket = UdpSocket::bind((unspecified, 0))?;
    socket.connect((remote, HEOS_PORT))?;
    Ok(socket.local_addr()?.ip())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn player(name: &str, id: i64) -> PlayerInfo {
        PlayerInfo {
            name: name.into(),
            id,
            ip: None,
        }
    }

    #[test]
    fn players_are_parsed() {
        let payload = serde_json::json!([
            {"name": "Kitchen", "pid": 1, "model": "HEOS Drive", "ip": "192.0.2.1"},
            {"name": "Tom %26 Jerry", "pid": -2},
        ]);
        let kitchen = PlayerInfo {
            ip: Some("192.0.2.1".parse().unwrap()),
            ..player("Kitchen", 1)
        };
        assert_eq!(
            parse_players(&payload).unwrap(),
            [kitchen, player("Tom & Jerry", -2)]
        );
        assert!(parse_players(&serde_json::json!([{"name": "No ID"}])).is_err());
        assert!(parse_players(&Value::Null).is_err());
    }

    #[test]
    fn single_player_is_selected_without_selector() {
        let players = [player("Kitchen", 1)];
        assert_eq!(select_player(&players, None).unwrap().name, "Kitchen");
    }

    #[test]
    fn selector_is_required_for_several_players() {
        let players = [player("Kitchen", 1), player("Living Room", 2)];
        let err = select_player(&players, None).unwrap_err().to_string();
        assert!(err.contains("Kitchen (pid 1)"), "{err}");
        assert!(err.contains("Living Room (pid 2)"), "{err}");
    }

    #[test]
    fn empty_system_is_an_error() {
        assert!(select_player(&[], None).is_err());
    }

    #[test]
    fn player_is_selected_by_name_or_id() {
        let players = [player("Kitchen", 1), player("Living Room", 2)];
        assert_eq!(
            select_player(&players, Some("living room")).unwrap().name,
            "Living Room"
        );
        assert_eq!(select_player(&players, Some("1")).unwrap().name, "Kitchen");
        assert!(select_player(&players, Some("Bathroom")).is_err());
    }

    #[test]
    fn id_takes_precedence_over_name() {
        let players = [player("2", 1), player("Living Room", 2)];
        assert_eq!(
            select_player(&players, Some("2")).unwrap().name,
            "Living Room"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unresponsive_device_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept connections, but never answer.
        tokio::spawn(async move {
            let mut connections = Vec::new();
            loop {
                connections.push(listener.accept().await.unwrap());
            }
        });

        let connector = HeosConnector {
            port: addr.port(),
            ..HeosConnector::new(Some(addr.ip()), None)
        };
        let err = connector.connect().await.expect_err("connect should fail");
        assert!(format!("{err:#}").contains("no answer"), "{err:#}");
    }

    /// Start a fake HEOS device that answers each command with the next response, and returns
    /// the received commands when the connection closes.
    async fn fake_device(
        responses: &'static [&'static str],
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (conn, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = conn.into_split();
            let mut lines = BufReader::new(reader).lines();
            let mut received = Vec::new();
            for response in responses {
                let Some(line) = lines.next_line().await.unwrap() else {
                    break;
                };
                received.push(line);
                writer.write_all(response.as_bytes()).await.unwrap();
                writer.write_all(b"\r\n").await.unwrap();
            }
            received
        });
        (addr, task)
    }

    #[tokio::test]
    async fn player_is_controlled_over_one_connection() {
        let (addr, device) = fake_device(&[
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1}, {"name": "Living Room", "pid": -42}]}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "success", "message": "pid=-42"}}"#,
            r#"{"heos": {"command": "browse/play_stream", "result": "success", "message": "pid=-42&url=x"}}"#,
            r#"{"heos": {"command": "player/set_volume", "result": "success", "message": "pid=-42&level=20"}}"#,
            r#"{"heos": {"command": "player/set_mute", "result": "success", "message": "pid=-42&state=on"}}"#,
            r#"{"heos": {"command": "player/set_play_state", "result": "success", "message": "pid=-42&state=stop"}}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "success", "message": "pid=-42"}}"#,
        ])
        .await;
        let connector = HeosConnector {
            port: addr.port(),
            ..HeosConnector::new(Some(addr.ip()), Some("Living Room".into()))
        };
        let mut player = connector.connect().await.unwrap();
        assert_eq!(player.device_ip(), addr.ip());
        let url = Url::parse("http://192.0.2.1:8080/stream.wav").unwrap();
        player.play(&url, &Metadata::default()).await.unwrap();
        // Without UPnP, there is no next stream to announce.
        player.play_next(&url, &Metadata::default()).await.unwrap();
        player.set_volume(20, true).await.unwrap();
        player.stop().await.unwrap();
        drop(player);
        assert_eq!(
            device.await.unwrap(),
            [
                "heos://player/get_players",
                "heos://player/clear_queue?pid=-42",
                "heos://browse/play_stream?pid=-42&url=http://192.0.2.1:8080/stream.wav",
                "heos://player/set_volume?pid=-42&level=20",
                "heos://player/set_mute?pid=-42&state=on",
                "heos://player/set_play_state?pid=-42&state=stop",
                "heos://player/clear_queue?pid=-42",
            ]
        );
    }

    #[tokio::test]
    async fn upnp_player_is_stopped_over_upnp_and_queue_is_cleared() {
        let (upnp_addr, upnp) = upnp::tests::fake_server(vec![
            upnp::tests::ok(upnp::tests::DESCRIPTION),
            upnp::tests::ok("<s:Envelope/>"),
        ])
        .await;
        let (addr, device) = fake_device(&[
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1, "ip": "127.0.0.1"}]}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "success", "message": "pid=1"}}"#,
        ])
        .await;
        let connector = HeosConnector {
            port: addr.port(),
            upnp_port: Some(upnp_addr.port()),
            ..HeosConnector::new(Some(addr.ip()), None)
        };
        let mut player = connector.connect().await.unwrap();
        player.stop().await.unwrap();
        drop(player);
        assert_eq!(
            device.await.unwrap(),
            [
                "heos://player/get_players",
                "heos://player/clear_queue?pid=1",
            ]
        );
        let requests = upnp.await.unwrap();
        assert!(requests[1].contains("#Stop\""), "{}", requests[1]);
    }

    #[tokio::test]
    async fn upnp_player_with_empty_queue_is_stopped() {
        let (upnp_addr, _upnp) = upnp::tests::fake_server(vec![
            upnp::tests::ok(upnp::tests::DESCRIPTION),
            upnp::tests::ok("<s:Envelope/>"),
        ])
        .await;
        let (addr, _device) = fake_device(&[
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1, "ip": "127.0.0.1"}]}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "fail", "message": "eid=4&text=Requested data not available"}}"#,
        ])
        .await;
        let connector = HeosConnector {
            port: addr.port(),
            upnp_port: Some(upnp_addr.port()),
            ..HeosConnector::new(Some(addr.ip()), None)
        };
        let mut player = connector.connect().await.unwrap();
        player.stop().await.unwrap();
    }

    #[tokio::test]
    async fn stream_is_played_with_empty_queue() {
        let (addr, device) = fake_device(&[
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1}]}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "fail", "message": "eid=4&text=Requested data not available"}}"#,
            r#"{"heos": {"command": "browse/play_stream", "result": "success", "message": "pid=1&url=x"}}"#,
        ])
        .await;
        let connector = HeosConnector {
            port: addr.port(),
            ..HeosConnector::new(Some(addr.ip()), None)
        };
        let mut player = connector.connect().await.unwrap();
        let url = Url::parse("http://192.0.2.1:8080/stream.wav").unwrap();
        player.play(&url, &Metadata::default()).await.unwrap();
        drop(player);
        assert_eq!(
            device.await.unwrap().last().unwrap(),
            "heos://browse/play_stream?pid=1&url=http://192.0.2.1:8080/stream.wav"
        );
    }

    #[tokio::test]
    async fn other_clear_queue_errors_are_reported() {
        let (addr, _device) = fake_device(&[
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1}]}"#,
            r#"{"heos": {"command": "player/set_play_state", "result": "success", "message": "pid=1&state=stop"}}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "fail", "message": "eid=2&text=ID Not Valid"}}"#,
        ])
        .await;
        let connector = HeosConnector {
            port: addr.port(),
            ..HeosConnector::new(Some(addr.ip()), None)
        };
        let mut player = connector.connect().await.unwrap();
        let err = player.stop().await.unwrap_err();
        assert_eq!(
            format!("{err:#}"),
            "Failed to clear queue: HEOS device refused the command: ID Not Valid (error 2)"
        );
    }

    #[tokio::test]
    async fn refused_stream_is_reported() {
        let (addr, _device) = fake_device(&[
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1}]}"#,
            r#"{"heos": {"command": "player/clear_queue", "result": "success", "message": "pid=1"}}"#,
            r#"{"heos": {"command": "browse/play_stream", "result": "fail", "message": "eid=2&text=ID Not Valid"}}"#,
        ])
        .await;
        let connector = HeosConnector {
            port: addr.port(),
            ..HeosConnector::new(Some(addr.ip()), None)
        };
        let mut player = connector.connect().await.unwrap();
        let url = Url::parse("http://192.0.2.1:8080/stream.wav").unwrap();
        let err = player.play(&url, &Metadata::default()).await.unwrap_err();
        assert!(format!("{err:#}").contains("ID Not Valid"), "{err:#}");
    }

    #[test]
    fn local_ip_towards_loopback() {
        let ip = local_ip_towards("127.0.0.1".parse().unwrap()).unwrap();
        assert!(ip.is_loopback());
    }
}
