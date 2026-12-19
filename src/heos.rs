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

use std::future::Future;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::time::Duration;

use anyhow::{Context, bail};
use heos::channel::{Channel, TcpChannel};
use heos::command::browse::PlayUrl;
use heos::command::player::{GetPlayers, SetMute, SetVolume};
use heos::data::common::{MuteState, Volume};
use heos::data::player::{PlayerId, PlayerInfo};
use heos::{AdHoc, HeosConnection};
use tokio_stream::StreamExt;
use url::Url;

/// TCP port of the HEOS CLI.
const HEOS_PORT: u16 = 1255;

/// How long to wait for HEOS devices to answer an SSDP search.
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Time limit for connecting to a HEOS device and for each command.
///
/// Commands sent on a connection that broke, for example because the device restarted, are
/// never answered.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

/// Await `future` for at most [`COMMAND_TIMEOUT`], adding `failure` as context to errors.
async fn timed<T, E>(
    failure: impl Into<String>,
    future: impl Future<Output = Result<T, E>>,
) -> anyhow::Result<T>
where
    E: std::error::Error + Send + Sync + 'static,
{
    let failure = failure.into();
    match tokio::time::timeout(COMMAND_TIMEOUT, future).await {
        Ok(result) => result.context(failure),
        Err(_) => bail!("{failure}: no answer within {COMMAND_TIMEOUT:?}"),
    }
}

/// A player that can play the audio stream.
pub trait Player: Send {
    /// IP address of the HEOS device this player is controlled through.
    fn device_ip(&self) -> IpAddr;

    /// Play the stream at `url`.
    fn play_url(&mut self, url: &Url) -> impl Future<Output = anyhow::Result<()>> + Send;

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
pub struct HeosPlayer {
    connection: HeosConnection<AdHoc>,
    device_ip: IpAddr,
    id: PlayerId,
}

impl Player for HeosPlayer {
    fn device_ip(&self) -> IpAddr {
        self.device_ip
    }

    async fn play_url(&mut self, url: &Url) -> anyhow::Result<()> {
        let command = PlayUrl {
            player_id: self.id,
            url: url.clone(),
        };
        timed("Failed to play stream", self.connection.command(command)).await
    }

    async fn set_volume(&mut self, percent: u16, muted: bool) -> anyhow::Result<()> {
        let level = Volume::new(percent.min(Volume::MAX))?;
        let command = SetVolume {
            player_id: self.id,
            level,
        };
        timed("Failed to set volume", self.connection.command(command)).await?;
        let state = if muted { MuteState::On } else { MuteState::Off };
        let command = SetMute {
            player_id: self.id,
            state,
        };
        timed("Failed to set mute state", self.connection.command(command)).await
    }
}

/// Connects to a HEOS player, optionally through a fixed HEOS device.
#[derive(Debug, Clone)]
pub struct HeosConnector {
    host: Option<IpAddr>,
    port: u16,
    player: Option<String>,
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
        }
    }

    /// Connect to the configured HEOS device or discover one.
    async fn connect_device(&self) -> anyhow::Result<(HeosConnection<AdHoc>, IpAddr)> {
        if let Some(ip) = self.host {
            let channel = timed(
                format!("Failed to connect to HEOS device at {ip}"),
                Channel::new(TcpChannel::new(SocketAddr::new(ip, self.port))),
            )
            .await?;
            let connection = timed(
                "Failed to initialize HEOS connection",
                HeosConnection::from_channel(channel),
            )
            .await?;
            return Ok((connection, ip));
        }

        tracing::info!("Searching for HEOS devices");
        let device = HeosConnection::scan(DISCOVERY_TIMEOUT)
            .await
            .context("HEOS device discovery failed")?
            .next()
            .await
            .context("No HEOS device found")?;
        let ip = device.ip();
        tracing::info!(%ip, "Found HEOS device");
        let connection = timed(
            format!("Failed to connect to HEOS device at {ip}"),
            device.connect(),
        )
        .await?;
        Ok((connection, ip))
    }
}

impl Connector for HeosConnector {
    type Player = HeosPlayer;

    async fn connect(&self) -> anyhow::Result<HeosPlayer> {
        let (connection, device_ip) = self.connect_device().await?;
        let players = timed(
            "Failed to list HEOS players",
            connection.command(GetPlayers::default()),
        )
        .await?;
        let player = select_player(&players, self.player.as_deref())?;
        tracing::info!(name = %player.name, id = %player.player_id, "Using HEOS player");
        Ok(HeosPlayer {
            id: player.player_id,
            connection,
            device_ip,
        })
    }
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
            .map(|player| format!("{} (pid {})", player.name, player.player_id))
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
        .find(|player| player.player_id.to_string() == selector)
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

    fn player(name: &str, pid: i64) -> PlayerInfo {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "pid": pid,
            "model": "HEOS Drive",
            "version": "1.0",
            "ip": "192.0.2.1",
            "network": "wired",
            "lineout": 1,
        }))
        .expect("player info should deserialize")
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
        let err = connector
            .connect()
            .await
            .err()
            .expect("connect should fail");
        assert!(err.to_string().contains("no answer"), "{err:#}");
    }

    #[test]
    fn local_ip_towards_loopback() {
        let ip = local_ip_towards("127.0.0.1".parse().unwrap()).unwrap();
        assert!(ip.is_loopback());
    }
}
