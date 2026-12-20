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

//! Command-line and environment configuration.

use std::net::{IpAddr, SocketAddr};

use clap::Parser;
use clap::builder::BoolishValueParser;
use url::Url;

use crate::metadata::{ClientMatch, DEFAULT_CONTROL_PORT};

/// Default Snapcast stream port.
const DEFAULT_SNAPSERVER_PORT: u16 = 1704;

/// Prefix of all environment variables.
#[cfg(test)]
const ENV_PREFIX: &str = "SH_";

/// Default address of the HTTP server.
pub const DEFAULT_LISTEN: &str = "0.0.0.0:8080";

/// Bridge a Snapcast stream to a HEOS player.
///
/// Every option can also be set through the environment variable shown in its help text. All of
/// them start with `SH_`.
#[derive(Debug, Clone, Parser)]
#[command(
    version,
    about,
    after_help = "Run `snapcast-heos healthcheck` to check whether a running bridge is healthy."
)]
pub struct Config {
    /// Hostname or IP address of the Snapcast server.
    #[arg(long, env = "SH_SNAPSERVER_HOST")]
    pub snapserver_host: String,

    /// Stream port of the Snapcast server.
    #[arg(long, env = "SH_SNAPSERVER_PORT", default_value_t = DEFAULT_SNAPSERVER_PORT)]
    pub snapserver_port: u16,

    /// Port of the JSON-RPC control interface of the Snapcast server.
    ///
    /// The bridge reads the title of the current track from it and passes it to the HEOS player.
    #[arg(long, env = "SH_SNAPSERVER_CONTROL_PORT", default_value_t = DEFAULT_CONTROL_PORT)]
    pub snapserver_control_port: u16,
    /// Do not read track metadata from the Snapcast server.
    #[arg(long, env = "SH_DISABLE_METADATA")]
    pub disable_metadata: bool,
    /// Client name reported to the Snapcast server.
    #[arg(long, env = "SH_CLIENT_NAME", default_value = "snapcast-heos")]
    pub client_name: String,

    /// Unique client ID reported to the Snapcast server.
    ///
    /// Snapcast identifies clients by this ID. It defaults to the MAC address, which changes
    /// whenever a container is recreated, so set it to keep the client's group and volume
    /// settings.
    #[arg(long, env = "SH_HOST_ID")]
    pub host_id: Option<String>,

    /// IP address of a HEOS device. Discovered with SSDP if not set.
    ///
    /// Any HEOS device on the network can control all players, so this does not have to be the
    /// device of the target player.
    #[arg(long, env = "SH_HEOS_HOST")]
    pub heos_host: Option<IpAddr>,

    /// Name or player ID (pid) of the HEOS player to play on.
    ///
    /// May be omitted if the HEOS system has exactly one player.
    #[arg(long, env = "SH_HEOS_PLAYER")]
    pub heos_player: Option<String>,

    /// Address the HTTP audio stream server listens on.
    #[arg(long, env = "SH_LISTEN", default_value = DEFAULT_LISTEN)]
    pub listen: SocketAddr,

    /// URL under which the HEOS player can reach the audio stream.
    ///
    /// Defaults to `http://<ip>:<port>/stream.wav`, where `<ip>` is the local address used to
    /// reach the HEOS device and `<port>` the listen port. Set this when the bridge runs behind
    /// NAT, for example in a container without host networking.
    #[arg(long, env = "SH_STREAM_URL")]
    pub stream_url: Option<Url>,

    /// Play the stream over UPnP, so that the HEOS player shows the current track.
    ///
    /// Every track is played as a stream of its own, and the player switches to the next one
    /// without a gap. With `false`, the stream is started with the HEOS CLI, and the player shows
    /// `Url Stream`.
    #[arg(
        long,
        env = "SH_UPNP_STREAM",
        default_value_t = true,
        action = clap::ArgAction::Set,
        value_parser = BoolishValueParser::new(),
        value_name = "BOOL"
    )]
    pub upnp_stream: bool,

    /// Apply the volume set in Snapcast to the HEOS player.
    ///
    /// Muting the client stops playback in any case.
    #[arg(long, env = "SH_SYNC_VOLUME")]
    pub sync_volume: bool,

    /// HEOS volume in percent that a Snapcast volume of 100% is mapped to.
    ///
    /// Snapcast volumes are scaled to the range from 0 to this value, so that the HEOS player can
    /// never be turned up further. Only used with `--sync-volume`.
    #[arg(
        long,
        env = "SH_SYNC_VOLUME_MAX",
        default_value_t = 100,
        value_parser = clap::value_parser!(u16).range(1..=100)
    )]
    pub sync_volume_max: u16,
}

impl Config {
    /// How the bridge's client is found in the status of the Snapcast server.
    pub fn client_match(&self) -> ClientMatch {
        match &self.host_id {
            Some(id) => ClientMatch::Id(id.clone()),
            None => ClientMatch::Name(self.client_name.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_cli() {
        use clap::CommandFactory;
        Config::command().debug_assert();
    }

    /// Kubernetes sets `<SERVICE>_PORT`, `<SERVICE>_PORT_*` and `<SERVICE>_SERVICE_*` for every
    /// service in the namespace, and a service named `sh` must not configure the bridge.
    #[test]
    fn environment_variables_are_prefixed() {
        use clap::CommandFactory;
        let command = Config::command();
        let variables: Vec<_> = command
            .get_arguments()
            .filter_map(|arg| arg.get_env()?.to_str())
            .collect();
        assert!(!variables.is_empty());
        for variable in variables {
            let option = variable
                .strip_prefix(ENV_PREFIX)
                .unwrap_or_else(|| panic!("{variable} lacks the prefix {ENV_PREFIX}"));
            assert!(
                option != "PORT" && !option.starts_with("PORT_") && !option.starts_with("SERVICE_"),
                "{variable} clashes with a Kubernetes service variable"
            );
        }
    }

    #[test]
    fn defaults() {
        let config = Config::try_parse_from(["snapcast-heos", "--snapserver-host", "snap"])
            .expect("minimal arguments should parse");
        assert_eq!(config.snapserver_host, "snap");
        assert_eq!(config.snapserver_port, DEFAULT_SNAPSERVER_PORT);
        assert_eq!(config.snapserver_control_port, DEFAULT_CONTROL_PORT);
        assert!(!config.disable_metadata);
        assert_eq!(
            config.client_match(),
            ClientMatch::Name("snapcast-heos".into())
        );
        assert_eq!(config.listen, "0.0.0.0:8080".parse().unwrap());
        assert!(config.heos_host.is_none());
        assert!(config.stream_url.is_none());
        assert!(!config.sync_volume);
        assert_eq!(config.sync_volume_max, 100);
        assert!(config.upnp_stream);
    }

    #[test]
    fn upnp_stream_can_be_turned_off() {
        let parse = |value| {
            Config::try_parse_from([
                "snapcast-heos",
                "--snapserver-host",
                "snap",
                "--upnp-stream",
                value,
            ])
        };
        assert!(!parse("false").unwrap().upnp_stream);
        assert!(!parse("0").unwrap().upnp_stream);
        assert!(parse("true").unwrap().upnp_stream);
        assert!(parse("maybe").is_err());
    }

    #[test]
    fn client_is_matched_by_host_id_if_set() {
        let config = Config::try_parse_from([
            "snapcast-heos",
            "--snapserver-host",
            "snap",
            "--host-id",
            "living-room",
        ])
        .unwrap();
        assert_eq!(config.client_match(), ClientMatch::Id("living-room".into()));
    }

    #[test]
    fn sync_volume_max_is_a_percentage() {
        let parse = |max| {
            Config::try_parse_from([
                "snapcast-heos",
                "--snapserver-host",
                "snap",
                "--sync-volume-max",
                max,
            ])
        };
        assert_eq!(parse("40").unwrap().sync_volume_max, 40);
        assert!(parse("0").is_err());
        assert!(parse("101").is_err());
    }
}
