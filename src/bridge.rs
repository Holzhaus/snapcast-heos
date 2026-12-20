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

//! Starts playback on the HEOS player whenever Snapcast audio starts, and stops it while the
//! Snapcast client is muted.
//!
//! Over UPnP, every track gets a stream URL of its own. When the metadata changes, the next URL
//! is announced to the player together with the new metadata, and the stream server ends the
//! current track as soon as the player requests the next one.

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use anyhow::Context;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
use url::Url;

use crate::heos::{self, Connector, Player};
use crate::snapcast::Event;
use crate::stream::{AudioStream, Metadata, STREAM_PATH};
use crate::wav::Format;

/// Delay before the first retry of a failed playback start.
const MIN_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Highest volume of a HEOS player in percent.
const MAX_VOLUME: u16 = 100;

/// Maximum delay between retries of a failed playback start.
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);

/// How long metadata has to stay the same before it is announced as the next track.
///
/// Snapcast sometimes reports a track change in several steps, which would each end a track.
const NEXT_TRACK_DELAY: Duration = Duration::from_millis(500);

/// Connects Snapcast events to a HEOS player.
pub struct Bridge<C: Connector> {
    connector: C,
    player: Option<C::Player>,
    audio: AudioStream,
    stream_url: Option<Url>,
    listen_port: u16,
    /// Format of the stream the player was last told to play.
    playing: Option<Format>,
    /// Format of the stream that still has to be started on the player.
    pending: Option<Format>,
    retry_delay: Duration,
    /// Whether Snapcast volume changes are applied to the player.
    sync_volume: bool,
    /// Last volume in percent and mute state received from Snapcast.
    volume: Option<(u16, bool)>,
    /// HEOS volume in percent that a Snapcast volume of 100% is mapped to.
    max_volume: u16,
    /// Whether every track is played as a stream of its own, which needs UPnP.
    tracks: bool,
    /// Number of the last track that was played or announced.
    track: u64,
    /// URL of the stream without track number, once known.
    base_url: Option<Url>,
    /// What is playing according to Snapcast.
    metadata: watch::Receiver<Metadata>,
    /// Whether the metadata changed since the last track was played or announced.
    metadata_changed: bool,
    /// Format of the Snapcast audio, once it started.
    format: Option<Format>,
}

impl<C: Connector> Bridge<C> {
    /// Create a bridge.
    ///
    /// The player plays `stream_url` if set. Otherwise the URL is derived from the local address
    /// used to reach the HEOS device and `listen_port`.
    pub fn new(
        connector: C,
        audio: AudioStream,
        stream_url: Option<Url>,
        listen_port: u16,
    ) -> Self {
        Self {
            connector,
            player: None,
            metadata: audio.subscribe_metadata(),
            audio,
            stream_url,
            listen_port,
            playing: None,
            pending: None,
            retry_delay: MIN_RETRY_DELAY,
            sync_volume: false,
            volume: None,
            max_volume: MAX_VOLUME,
            tracks: false,
            track: 0,
            base_url: None,
            metadata_changed: false,
            format: None,
        }
    }

    /// Whether the Snapcast client is muted.
    fn muted(&self) -> bool {
        self.volume.is_some_and(|(_, muted)| muted)
    }

    /// Play every track as a stream of its own, so that the player shows its metadata.
    ///
    /// The connector has to connect to players that support this.
    #[must_use]
    pub fn tracks(mut self, enabled: bool) -> Self {
        self.tracks = enabled;
        self
    }

    /// Apply the volume and mute state of the Snapcast client to the player.
    #[must_use]
    pub fn sync_volume(mut self, enabled: bool) -> Self {
        self.sync_volume = enabled;
        self
    }

    /// Map a Snapcast volume of 100% to `percent` on the player, scaling all other volumes.
    #[must_use]
    pub fn max_volume(mut self, percent: u16) -> Self {
        self.max_volume = percent.min(MAX_VOLUME);
        self
    }

    /// Handle `events` until the channel closes or `shutdown` completes.
    pub async fn run(
        mut self,
        mut events: mpsc::Receiver<Event>,
        shutdown: impl Future<Output = ()>,
    ) {
        tokio::pin!(shutdown);
        let retry = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(retry);
        let next_track = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(next_track);

        loop {
            tokio::select! {
                () = &mut shutdown => break,
                event = events.recv() => match event {
                    Some(Event::AudioStarted(format)) => {
                        self.format = Some(format);
                        if self.muted() {
                            tracing::info!("Snapcast client is muted, not starting playback");
                            continue;
                        }
                        self.pending = Some(format);
                        self.retry_delay = MIN_RETRY_DELAY;
                        retry.as_mut().reset(Instant::now());
                    }
                    Some(Event::Volume { percent, muted }) => {
                        // Snapcast reports the same volume repeatedly, for example in the server
                        // settings and as a volume change.
                        if self.volume == Some((percent, muted)) {
                            continue;
                        }
                        let was_muted = self.muted();
                        self.volume = Some((percent, muted));
                        if muted != was_muted {
                            if muted {
                                self.pending = None;
                                if self.playing.is_some() {
                                    tokio::select! {
                                        () = self.stop() => {}
                                        () = &mut shutdown => break,
                                    }
                                }
                            } else if let Some(format) = self.format {
                                tracing::info!("Snapcast client was unmuted");
                                self.pending = Some(format);
                                self.retry_delay = MIN_RETRY_DELAY;
                                retry.as_mut().reset(Instant::now());
                            }
                        } else if self.sync_volume && self.playing.is_some() {
                            tokio::select! {
                                () = self.apply_volume() => {}
                                () = &mut shutdown => break,
                            }
                        }
                    }
                    None => break,
                },
                // The sender lives in `self.audio`, so this never fails.
                Ok(()) = self.metadata.changed(), if self.tracks => {
                    self.metadata_changed = true;
                    next_track.as_mut().reset(Instant::now() + NEXT_TRACK_DELAY);
                }
                () = &mut next_track, if self.metadata_changed && self.pending.is_none() => {
                    self.metadata_changed = false;
                    if self.playing.is_some() {
                        tokio::select! {
                            () = self.announce_next_track() => {}
                            () = &mut shutdown => break,
                        }
                    }
                }
                () = &mut retry, if self.pending.is_some() => {
                    let Some(format) = self.pending else { continue };
                    // Starting can take a while if the HEOS device does not answer.
                    let started = tokio::select! {
                        started = self.start(format) => started,
                        () = &mut shutdown => break,
                    };
                    match started {
                        Ok(()) => self.pending = None,
                        Err(err) => {
                            tracing::warn!(
                                "Failed to start playback, retrying in {:?}: {err:#}",
                                self.retry_delay
                            );
                            retry.as_mut().reset(Instant::now() + self.retry_delay);
                            self.retry_delay = (self.retry_delay * 2).min(MAX_RETRY_DELAY);
                        }
                    }
                }
            }
        }
    }

    /// Make sure the player plays the stream in `format`.
    async fn start(&mut self, format: Format) -> anyhow::Result<()> {
        if self.playing == Some(format) && self.audio.listeners() > 0 {
            tracing::debug!("Player is still listening to the stream");
            return Ok(());
        }

        let player = match &mut self.player {
            Some(player) => player,
            None => self.player.insert(self.connector.connect().await?),
        };
        let base_url = match &self.stream_url {
            Some(url) => url.clone(),
            None => default_stream_url(player.device_ip(), self.listen_port)?,
        };
        let url = if self.tracks {
            self.track += 1;
            track_url(&base_url, self.track)
        } else {
            base_url.clone()
        };
        self.base_url = Some(base_url);
        self.metadata_changed = false;
        let metadata = self.metadata.borrow_and_update().clone();

        tracing::info!(%url, "Starting playback");
        if let Err(err) = player.play(&url, &metadata).await {
            // The connection may be broken, so reconnect on the next attempt.
            self.player = None;
            return Err(err);
        }
        self.playing = Some(format);
        self.apply_volume().await;
        Ok(())
    }

    /// Announce the current metadata as the next track, which the player switches to at once.
    ///
    /// Failures are only logged: the player keeps playing the current track.
    async fn announce_next_track(&mut self) {
        let Some(base_url) = &self.base_url else {
            return;
        };
        // A player that was switched to another source would switch back to the stream once the
        // other source's track ends.
        if self.audio.listeners() == 0 {
            tracing::debug!("Not announcing the next track, nobody is listening");
            return;
        }
        let url = track_url(base_url, self.track + 1);
        let player = match &mut self.player {
            Some(player) => player,
            None => match self.connector.connect().await {
                Ok(player) => self.player.insert(player),
                Err(err) => {
                    tracing::warn!("Failed to announce the next track: {err:#}");
                    return;
                }
            },
        };
        let metadata = self.metadata.borrow_and_update().clone();
        tracing::info!(%url, "Announcing next track");
        match player.play_next(&url, &metadata).await {
            Ok(()) => self.track += 1,
            Err(err) => {
                tracing::warn!("Failed to announce the next track: {err:#}");
                self.player = None;
            }
        }
    }

    /// Stop playback, because the Snapcast client was muted.
    ///
    /// Failures are only logged: the player keeps playing until the client is muted again.
    async fn stop(&mut self) {
        tracing::info!("Snapcast client was muted, stopping playback");
        self.playing = None;
        let player = match &mut self.player {
            Some(player) => player,
            None => match self.connector.connect().await {
                Ok(player) => self.player.insert(player),
                Err(err) => {
                    tracing::warn!("Failed to stop playback: {err:#}");
                    return;
                }
            },
        };
        if let Err(err) = player.stop().await {
            tracing::warn!("Failed to stop playback: {err:#}");
            self.player = None;
        }
    }

    /// Apply the last received Snapcast volume to the connected player, if enabled.
    ///
    /// Failures are only logged: the volume is applied again on the next change or start.
    async fn apply_volume(&mut self) {
        if !self.sync_volume {
            return;
        }
        let (Some((percent, muted)), Some(player)) = (self.volume, &mut self.player) else {
            return;
        };
        let level = scale_volume(percent, self.max_volume);
        tracing::info!(snapcast = percent, heos = level, muted, "Setting volume");
        if let Err(err) = player.set_volume(level, muted).await {
            tracing::warn!("Failed to set volume: {err:#}");
            self.player = None;
        }
    }
}

/// Scale a Snapcast volume in percent to the range from 0 to `max`, rounding to the nearest step.
fn scale_volume(percent: u16, max: u16) -> u16 {
    let scaled = (u32::from(percent.min(MAX_VOLUME)) * u32::from(max) + 50) / 100;
    u16::try_from(scaled).unwrap_or(max)
}

/// URL of `track` of the stream at `base`.
fn track_url(base: &Url, track: u64) -> Url {
    let mut url = base.clone();
    url.query_pairs_mut()
        .append_pair("track", &track.to_string());
    url
}

/// URL of the stream on the local address used to reach `device_ip`.
fn default_stream_url(device_ip: IpAddr, port: u16) -> anyhow::Result<Url> {
    let ip = heos::local_ip_towards(device_ip)
        .with_context(|| format!("Failed to find local address towards {device_ip}"))?;
    let url = format!("http://{}{STREAM_PATH}", SocketAddr::new(ip, port));
    Url::parse(&url).with_context(|| format!("Invalid stream URL {url}"))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    const FORMAT: Format = Format {
        sample_rate: 48_000,
        channels: 2,
    };

    /// Log of the calls made to fake players, shared with the test.
    #[derive(Debug, Default, Clone)]
    struct Log(Arc<Mutex<Vec<String>>>);

    impl Log {
        fn push(&self, entry: String) {
            self.0.lock().unwrap().push(entry);
        }

        fn entries(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    struct FakePlayer {
        log: Log,
        fail: bool,
    }

    /// ` (title)` for metadata with a title, for the log of a fake player.
    fn describe(metadata: &Metadata) -> String {
        if metadata.title.is_empty() {
            String::new()
        } else {
            format!(" ({})", metadata.title)
        }
    }

    impl Player for FakePlayer {
        fn device_ip(&self) -> IpAddr {
            IpAddr::from([127, 0, 0, 1])
        }

        async fn play(&mut self, url: &Url, metadata: &Metadata) -> anyhow::Result<()> {
            self.log.push(format!("play {url}{}", describe(metadata)));
            if self.fail {
                anyhow::bail!("play failed");
            }
            Ok(())
        }

        async fn play_next(&mut self, url: &Url, metadata: &Metadata) -> anyhow::Result<()> {
            self.log.push(format!("next {url}{}", describe(metadata)));
            Ok(())
        }

        async fn stop(&mut self) -> anyhow::Result<()> {
            self.log.push("stop".into());
            Ok(())
        }

        async fn set_volume(&mut self, percent: u16, muted: bool) -> anyhow::Result<()> {
            self.log.push(format!("volume {percent} muted={muted}"));
            Ok(())
        }
    }

    /// Connector whose first `failures` connects (or plays) fail.
    struct FakeConnector {
        log: Log,
        failures: Mutex<usize>,
        fail_play: bool,
    }

    impl Connector for FakeConnector {
        type Player = FakePlayer;

        async fn connect(&self) -> anyhow::Result<FakePlayer> {
            self.log.push("connect".into());
            let mut failures = self.failures.lock().unwrap();
            let fail = *failures > 0;
            *failures = failures.saturating_sub(1);
            if fail && !self.fail_play {
                anyhow::bail!("connect failed");
            }
            Ok(FakePlayer {
                log: self.log.clone(),
                fail,
            })
        }
    }

    /// Start a bridge with the given connector failures and return its log and event sender.
    fn start(
        failures: usize,
        fail_play: bool,
        stream_url: Option<&str>,
    ) -> (Log, mpsc::Sender<Event>, AudioStream) {
        start_with_sync(failures, fail_play, stream_url, None)
    }

    /// Start a bridge that syncs the volume up to `max_volume`, if set.
    fn start_with_sync(
        failures: usize,
        fail_play: bool,
        stream_url: Option<&str>,
        max_volume: Option<u16>,
    ) -> (Log, mpsc::Sender<Event>, AudioStream) {
        start_bridge(failures, fail_play, stream_url, max_volume, false)
    }

    /// Start a bridge that plays every track as a stream of its own.
    fn start_with_tracks() -> (Log, mpsc::Sender<Event>, AudioStream) {
        start_bridge(0, false, None, None, true)
    }

    fn start_bridge(
        failures: usize,
        fail_play: bool,
        stream_url: Option<&str>,
        max_volume: Option<u16>,
        tracks: bool,
    ) -> (Log, mpsc::Sender<Event>, AudioStream) {
        let log = Log::default();
        let connector = FakeConnector {
            log: log.clone(),
            failures: Mutex::new(failures),
            fail_play,
        };
        let audio = AudioStream::new();
        let bridge = Bridge::new(
            connector,
            audio.clone(),
            stream_url.map(|url| url.parse().unwrap()),
            8080,
        )
        .sync_volume(max_volume.is_some())
        .max_volume(max_volume.unwrap_or(MAX_VOLUME))
        .tracks(tracks);
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(bridge.run(rx, std::future::pending()));
        (log, tx, audio)
    }

    /// Let the bridge process everything that is due within `duration`.
    async fn advance(duration: Duration) {
        tokio::time::sleep(duration).await;
        tokio::task::yield_now().await;
    }

    #[tokio::test(start_paused = true)]
    async fn playback_starts_with_derived_url() {
        let (log, tx, _audio) = start(0, false, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://127.0.0.1:8080/stream.wav"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn configured_url_is_used() {
        let (log, tx, _audio) = start(0, false, Some("http://bridge.example:1234/stream.wav"));
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://bridge.example:1234/stream.wav"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn connect_is_retried_with_backoff() {
        let (log, tx, _audio) = start(2, false, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(log.entries(), ["connect"]);
        advance(MIN_RETRY_DELAY).await;
        assert_eq!(log.entries(), ["connect", "connect"]);
        // The second retry waits twice as long.
        advance(MIN_RETRY_DELAY).await;
        assert_eq!(log.entries(), ["connect", "connect"]);
        advance(MIN_RETRY_DELAY).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "connect",
                "connect",
                "play http://127.0.0.1:8080/stream.wav"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failed_play_reconnects() {
        let (log, tx, _audio) = start(1, true, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(MIN_RETRY_DELAY + Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav",
                "connect",
                "play http://127.0.0.1:8080/stream.wav"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn restart_without_listener_plays_again() {
        let (log, tx, _audio) = start(0, false, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav",
                "play http://127.0.0.1:8080/stream.wav"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn restart_with_listener_is_ignored() {
        let (log, tx, audio) = start(0, false, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;

        let _listener = audio.subscribe();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://127.0.0.1:8080/stream.wav"]
        );

        // A new format needs a new stream, even with a listener.
        let other = Format {
            sample_rate: 44_100,
            channels: 2,
        };
        tx.send(Event::AudioStarted(other)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(log.entries().len(), 3);
    }

    const VOLUME: Event = Event::Volume {
        percent: 30,
        muted: false,
    };

    #[tokio::test(start_paused = true)]
    async fn volume_is_ignored_without_sync() {
        let (log, tx, _audio) = start(0, false, None);
        tx.send(VOLUME).await.unwrap();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        tx.send(VOLUME).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://127.0.0.1:8080/stream.wav"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn volume_is_applied_on_start_and_change() {
        let (log, tx, _audio) = start_with_sync(0, false, None, Some(MAX_VOLUME));
        // Before playback starts, the volume is only remembered.
        tx.send(VOLUME).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert!(log.entries().is_empty());

        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        // Repeated volumes are only applied once.
        tx.send(VOLUME).await.unwrap();
        tx.send(Event::Volume {
            percent: 40,
            muted: false,
        })
        .await
        .unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav",
                "volume 30 muted=false",
                "volume 40 muted=false"
            ]
        );
    }

    /// Connector to a device that never answers.
    struct HangingConnector;

    impl Connector for HangingConnector {
        type Player = FakePlayer;

        async fn connect(&self) -> anyhow::Result<FakePlayer> {
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn shutdown_interrupts_start() {
        let bridge = Bridge::new(HangingConnector, AudioStream::new(), None, 8080);
        let (tx, rx) = mpsc::channel(8);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(bridge.run(rx, async {
            let _ = stopped.await;
        }));

        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        stop.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("bridge should stop")
            .unwrap();
    }

    #[test]
    fn volume_is_scaled_to_maximum() {
        assert_eq!(scale_volume(100, 100), 100);
        assert_eq!(scale_volume(37, 100), 37);
        assert_eq!(scale_volume(100, 40), 40);
        assert_eq!(scale_volume(50, 40), 20);
        assert_eq!(scale_volume(0, 40), 0);
        // Rounded to the nearest step.
        assert_eq!(scale_volume(1, 40), 0);
        assert_eq!(scale_volume(2, 40), 1);
        // Out-of-range input never exceeds the maximum.
        assert_eq!(scale_volume(150, 40), 40);
    }

    #[tokio::test(start_paused = true)]
    async fn synced_volume_is_limited() {
        let (log, tx, _audio) = start_with_sync(0, false, None, Some(40));
        tx.send(Event::Volume {
            percent: 100,
            muted: false,
        })
        .await
        .unwrap();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        tx.send(Event::Volume {
            percent: 50,
            muted: false,
        })
        .await
        .unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav",
                "volume 40 muted=false",
                "volume 20 muted=false"
            ]
        );
    }

    fn titled(title: &str) -> Metadata {
        Metadata {
            title: title.into(),
            ..Metadata::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_changes_are_announced_as_next_tracks() {
        let (log, tx, audio) = start_with_tracks();
        let listener = audio.subscribe();
        audio.set_metadata(titled("First"));
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav?track=1 (First)"
            ]
        );

        // Changes in quick succession are announced once, after they settle.
        audio.set_metadata(titled("Sec"));
        advance(NEXT_TRACK_DELAY / 2).await;
        audio.set_metadata(titled("Second"));
        advance(NEXT_TRACK_DELAY / 2).await;
        assert_eq!(log.entries().len(), 2);
        advance(NEXT_TRACK_DELAY).await;
        assert_eq!(
            log.entries()[2..],
            ["next http://127.0.0.1:8080/stream.wav?track=2 (Second)"]
        );

        // A restart continues the track numbers.
        drop(listener);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries()[3..],
            ["play http://127.0.0.1:8080/stream.wav?track=3 (Second)"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_before_playback_is_not_announced() {
        let (log, tx, audio) = start_with_tracks();
        audio.set_metadata(titled("Early"));
        advance(NEXT_TRACK_DELAY * 2).await;
        assert!(log.entries().is_empty());

        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(NEXT_TRACK_DELAY * 2).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav?track=1 (Early)"
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn next_track_is_not_announced_without_listener() {
        let (log, tx, audio) = start_with_tracks();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        audio.set_metadata(titled("Song"));
        advance(NEXT_TRACK_DELAY * 2).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://127.0.0.1:8080/stream.wav?track=1"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_changes_are_ignored_without_tracks() {
        let (log, tx, audio) = start(0, false, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        audio.set_metadata(titled("Song"));
        advance(NEXT_TRACK_DELAY * 2).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://127.0.0.1:8080/stream.wav"]
        );
    }

    #[test]
    fn track_number_is_added_to_the_query() {
        let base = Url::parse("http://192.0.2.1:8080/stream.wav").unwrap();
        assert_eq!(
            track_url(&base, 3).as_str(),
            "http://192.0.2.1:8080/stream.wav?track=3"
        );
        let with_query = Url::parse("http://192.0.2.1/proxy/stream.wav?token=x").unwrap();
        assert_eq!(
            track_url(&with_query, 4).as_str(),
            "http://192.0.2.1/proxy/stream.wav?token=x&track=4"
        );
    }

    fn volume(percent: u16, muted: bool) -> Event {
        Event::Volume { percent, muted }
    }

    #[tokio::test(start_paused = true)]
    async fn mute_stops_and_unmute_restarts_playback() {
        let (log, tx, _audio) = start(0, false, None);
        tx.send(volume(30, false)).await.unwrap();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        tx.send(volume(30, true)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        // Volume changes while muted change nothing.
        tx.send(volume(40, true)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        tx.send(volume(40, false)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav",
                "stop",
                "play http://127.0.0.1:8080/stream.wav",
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn muted_client_does_not_start_playback() {
        let (log, tx, _audio) = start(0, false, None);
        tx.send(volume(30, true)).await.unwrap();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_secs(10)).await;
        assert!(log.entries().is_empty());

        tx.send(volume(30, false)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            ["connect", "play http://127.0.0.1:8080/stream.wav"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unmute_before_audio_starts_nothing() {
        let (log, tx, _audio) = start(0, false, None);
        tx.send(volume(30, true)).await.unwrap();
        tx.send(volume(30, false)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert!(log.entries().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn mute_cancels_a_pending_start() {
        let (log, tx, _audio) = start(1, false, None);
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(log.entries(), ["connect"]);
        tx.send(volume(30, true)).await.unwrap();
        advance(MAX_RETRY_DELAY).await;
        assert_eq!(log.entries(), ["connect"]);
    }

    #[tokio::test(start_paused = true)]
    async fn synced_volume_never_mutes_the_player() {
        let (log, tx, _audio) = start_with_sync(0, false, None, Some(MAX_VOLUME));
        tx.send(volume(30, false)).await.unwrap();
        tx.send(Event::AudioStarted(FORMAT)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        tx.send(volume(30, true)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        tx.send(volume(30, false)).await.unwrap();
        advance(Duration::from_millis(1)).await;
        assert_eq!(
            log.entries(),
            [
                "connect",
                "play http://127.0.0.1:8080/stream.wav",
                "volume 30 muted=false",
                "stop",
                "play http://127.0.0.1:8080/stream.wav",
                "volume 30 muted=false",
            ]
        );
    }
}
