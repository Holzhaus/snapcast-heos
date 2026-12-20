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

//! Bridge a Snapcast stream to a HEOS player.

use anyhow::Context;
use clap::Parser;
use snapcast_heos::bridge::Bridge;
use snapcast_heos::config::Config;
use snapcast_heos::health::{self, HealthCheck};
use snapcast_heos::heos::HeosConnector;
use snapcast_heos::metadata;
use snapcast_heos::snapcast;
use snapcast_heos::stream::{self, AudioStream};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// Number of Snapcast events buffered for the bridge.
const EVENT_BUFFER: usize = 16;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Dispatched before parsing the options, which are required for the bridge but not for the
    // health check, and which a container passes to both through the environment.
    if std::env::args().nth(1).as_deref() == Some(health::SUBCOMMAND) {
        let args = HealthCheck::parse_from(std::env::args().skip(1));
        return health::check(args.listen).await;
    }

    let config = Config::parse();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(tracing::Level::INFO.into())
                .from_env_lossy(),
        )
        .init();

    let shutdown = CancellationToken::new();
    let audio = AudioStream::new();
    tokio::spawn({
        let shutdown = shutdown.clone();
        let audio = audio.clone();
        async move {
            wait_for_signal().await;
            tracing::info!("Shutting down");
            audio.close();
            shutdown.cancel();
        }
    });

    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("Failed to listen on {}", config.listen))?;
    tracing::info!(address = %config.listen, "Serving audio stream");

    let (events_tx, events_rx) = mpsc::channel(EVENT_BUFFER);
    let connector =
        HeosConnector::new(config.heos_host, config.heos_player.clone()).upnp(config.upnp_stream);
    let bridge = Bridge::new(
        connector,
        audio.clone(),
        config.stream_url.clone(),
        config.listen.port(),
    )
    .sync_volume(config.sync_volume)
    .max_volume(config.sync_volume_max)
    .tracks(config.upnp_stream);

    let result = tokio::try_join!(
        async {
            stream::serve(listener, audio.clone(), shutdown.clone().cancelled_owned())
                .await
                .context("HTTP server failed")
        },
        async {
            snapcast::run(
                snapcast::client_config(&config),
                audio.clone(),
                events_tx,
                shutdown.clone().cancelled_owned(),
            )
            .await
            .context("Snapcast client failed")
        },
        async {
            bridge
                .run(events_rx, shutdown.clone().cancelled_owned())
                .await;
            Ok(())
        },
        async {
            if !config.disable_metadata {
                metadata::run(
                    config.snapserver_host.clone(),
                    config.snapserver_control_port,
                    config.client_match(),
                    audio.clone(),
                    shutdown.clone().cancelled_owned(),
                )
                .await;
            }
            Ok(())
        },
    );
    result.map(|_| ())
}

/// Wait for SIGINT or, on Unix, SIGTERM.
async fn wait_for_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::error!("Failed to wait for Ctrl-C: {err}");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(err) => {
                tracing::error!("Failed to wait for SIGTERM: {err}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}
