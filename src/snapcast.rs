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

//! Snapcast client that feeds the received audio into the [`AudioStream`].

use std::future::Future;
use std::time::Duration;

use snapcast_client::{AudioFrame, ClientCommand, ClientConfig, ClientEvent, SnapClient};
use tokio::sync::mpsc;

use crate::config::Config;
use crate::stream::AudioStream;
use crate::wav::Format;

/// How long the client may take to stop before it is aborted.
const STOP_TIMEOUT: Duration = Duration::from_secs(1);

/// Events from the Snapcast side that the rest of the bridge reacts to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event {
    /// Audio started to flow, after startup, a reconnect or a format change.
    AudioStarted(Format),
    /// The Snapcast server changed this client's volume.
    Volume {
        /// Volume in percent.
        percent: u16,
        /// Whether the client is muted.
        muted: bool,
    },
}

/// Build the Snapcast client configuration.
pub fn client_config(config: &Config) -> ClientConfig {
    ClientConfig {
        host: config.snapserver_host.clone(),
        port: config.snapserver_port,
        client_name: config.client_name.clone(),
        host_id: config.host_id.clone().unwrap_or_default(),
        ..ClientConfig::default()
    }
}

/// Format of the samples in `frame`.
fn frame_format(frame: &AudioFrame) -> Format {
    Format {
        sample_rate: frame.sample_rate,
        channels: frame.channels,
    }
}

/// Detects when audio (re)starts, so that playback on the HEOS player can be started.
#[derive(Debug, Default)]
struct StartDetector {
    format: Option<Format>,
}

impl StartDetector {
    /// Register a received frame. Returns whether audio (re)started with this frame.
    fn frame(&mut self, format: Format) -> bool {
        self.format.replace(format) != Some(format)
    }

    /// Register a disconnect from the server.
    fn disconnected(&mut self) {
        self.format = None;
    }
}

/// Run the Snapcast client until `shutdown` completes.
///
/// The client reconnects to the server on its own, so this only returns on shutdown or on a
/// fatal error.
pub async fn run(
    config: ClientConfig,
    audio: AudioStream,
    events: mpsc::Sender<Event>,
    shutdown: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    let (mut client, mut client_events, mut frames) = SnapClient::new(config);
    let commands = client.command_sender();
    let mut client_task = tokio::spawn(async move { client.run().await });
    tokio::pin!(shutdown);

    let mut detector = StartDetector::default();
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            Some(frame) = frames.recv() => {
                let format = frame_format(&frame);
                if detector.frame(format) {
                    tracing::info!(?format, "Receiving audio from Snapcast");
                    let _ = events.send(Event::AudioStarted(format)).await;
                }
                audio.push(format, &frame.samples);
            }
            Some(event) = client_events.recv() => match event {
                ClientEvent::Connected { host, port } => {
                    tracing::info!(%host, port, "Connected to Snapcast server");
                }
                ClientEvent::Disconnected { reason } => {
                    tracing::warn!(%reason, "Disconnected from Snapcast server");
                    detector.disconnected();
                }
                // The initial volume is only reported as part of the server settings.
                ClientEvent::ServerSettings { volume, muted, .. }
                | ClientEvent::VolumeChanged { volume, muted } => {
                    // Waiting for a busy bridge would stall the audio. Losing a volume change
                    // is harmless, the current volume is applied again on the next one.
                    if events.try_send(Event::Volume { percent: volume, muted }).is_err() {
                        tracing::debug!(volume, muted, "Bridge is busy, dropping volume change");
                    }
                }
                event => tracing::debug!(?event, "Snapcast event"),
            },
            else => break,
        }
    }

    // The client only handles the stop command while it is connected, not while it waits to
    // reconnect.
    let _ = commands.send(ClientCommand::Stop).await;
    match tokio::time::timeout(STOP_TIMEOUT, &mut client_task).await {
        Ok(result) => result?,
        Err(_) => {
            tracing::debug!("Snapcast client did not stop, aborting it");
            client_task.abort();
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FORMAT: Format = Format {
        sample_rate: 48_000,
        channels: 2,
    };

    #[test]
    fn frame_format_is_taken_from_frame() {
        let frame = AudioFrame {
            samples: vec![0.0; 2],
            sample_rate: 48_000,
            channels: 2,
            timestamp_usec: 0,
        };
        assert_eq!(frame_format(&frame), FORMAT);
    }

    #[test]
    fn start_is_detected_once_per_format() {
        let mut detector = StartDetector::default();
        assert!(detector.frame(FORMAT));
        assert!(!detector.frame(FORMAT));

        let other = Format {
            sample_rate: 44_100,
            channels: 2,
        };
        assert!(detector.frame(other));
        assert!(!detector.frame(other));
    }

    #[test]
    fn start_is_detected_after_reconnect() {
        let mut detector = StartDetector::default();
        assert!(detector.frame(FORMAT));
        detector.disconnected();
        assert!(detector.frame(FORMAT));
    }

    #[tokio::test]
    async fn shutdown_while_reconnecting() {
        // Nothing listens on port 1, so the client keeps reconnecting.
        let config = ClientConfig {
            host: "127.0.0.1".into(),
            port: 1,
            ..ClientConfig::default()
        };
        let (events, _events_rx) = mpsc::channel(8);
        let shutdown = tokio::time::sleep(Duration::from_millis(100));
        tokio::time::timeout(
            Duration::from_secs(5),
            run(config, AudioStream::new(), events, shutdown),
        )
        .await
        .expect("client should stop")
        .unwrap();
    }

    #[test]
    fn host_id_defaults_to_empty() {
        use clap::Parser;
        let config =
            Config::try_parse_from(["snapcast-heos", "--snapserver-host", "snap"]).unwrap();
        let client = client_config(&config);
        assert_eq!(client.host, "snap");
        assert_eq!(client.port, 1704);
        assert_eq!(client.client_name, "snapcast-heos");
        // An empty ID makes the client use the MAC address.
        assert_eq!(client.host_id, "");
    }
}
