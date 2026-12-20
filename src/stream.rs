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

//! HTTP server that serves the live audio as WAV streams.
//!
//! `/stream.wav` is an endless stream. Players that ask for it get the title of the current track
//! as ICY metadata in it.
//!
//! `/stream.wav?track=N` is the stream split into tracks, for players that show the metadata of
//! each track they play: requesting track `N` ends all lower tracks at that point of the audio,
//! and track `N` continues seamlessly from there. A player announced as next track keeps playing
//! without a gap.

use std::convert::Infallible;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use futures_util::stream;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::icy;
use crate::wav::{self, Format};

/// Path under which the audio stream is served.
pub const STREAM_PATH: &str = "/stream.wav";

/// Path of the health check endpoint.
pub const HEALTH_PATH: &str = "/healthz";

/// Number of packets buffered for each listener before it starts losing audio.
const BUFFER_PACKETS: usize = 512;

/// Station name announced to players if the Snapcast stream is unknown.
const DEFAULT_STATION: &str = "Snapcast";

/// Request header with which players ask for ICY metadata.
const ICY_METADATA: HeaderName = HeaderName::from_static("icy-metadata");

/// Response header with the number of audio bytes between two metadata blocks.
const ICY_METAINT: HeaderName = HeaderName::from_static("icy-metaint");

/// Response header with the station name.
const ICY_NAME: HeaderName = HeaderName::from_static("icy-name");

/// Query parameter that selects a track of the split stream.
const TRACK_PARAM: &str = "track";

/// Number of track starts remembered to end the tracks before them.
const MAX_TRACK_STARTS: usize = 16;

/// Information about what is playing. Empty strings stand for unknown values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    /// Name of the Snapcast stream, shown as the station name.
    pub station: Option<String>,
    /// Title of the current track.
    pub title: String,
    /// Artists of the current track, separated by commas.
    pub artist: String,
    /// Album of the current track.
    pub album: String,
}

impl Metadata {
    /// Title in the form `Artist - Title`, as internet radio stations send it.
    pub fn stream_title(&self) -> String {
        match (self.artist.is_empty(), self.title.is_empty()) {
            (false, false) => format!("{} - {}", self.artist, self.title),
            (false, true) => self.artist.clone(),
            (true, _) => self.title.clone(),
        }
    }
}

/// A piece of encoded audio together with its format and position in the stream.
#[derive(Debug, Clone)]
struct Packet {
    format: Format,
    data: Bytes,
    /// Number of the packet, counted from the start of the stream.
    seq: u64,
}

/// Where the tracks of the split stream start.
#[derive(Debug, Default)]
struct Tracks {
    /// Number of the next packet.
    next_seq: u64,
    /// Highest track requested so far.
    latest: Option<u64>,
    /// Track numbers with the first packet of each, oldest first.
    starts: Vec<(u64, u64)>,
}

impl Tracks {
    /// Whether `track` ends before the packet `seq`, because a later track starts there.
    fn has_ended(&self, track: u64, seq: u64) -> bool {
        self.starts
            .iter()
            .any(|&(other, start)| other > track && seq >= start)
    }
}

/// Fan-out of live audio to all connected HTTP listeners.
#[derive(Debug, Clone)]
pub struct AudioStream {
    tx: broadcast::Sender<Packet>,
    metadata: watch::Sender<Metadata>,
    tracks: Arc<Mutex<Tracks>>,
    closed: CancellationToken,
}

/// Why a track cannot be streamed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TrackEnded;

impl Default for AudioStream {
    fn default() -> Self {
        Self::new()
    }
}

impl AudioStream {
    /// Create a stream without listeners.
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(BUFFER_PACKETS);
        Self {
            tx,
            metadata: watch::Sender::new(Metadata::default()),
            tracks: Arc::default(),
            closed: CancellationToken::new(),
        }
    }

    fn tracks(&self) -> std::sync::MutexGuard<'_, Tracks> {
        self.tracks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Send interleaved samples to all listeners.
    ///
    /// Samples are only encoded if somebody is listening.
    pub fn push(&self, format: Format, samples: &[f32]) {
        if self.tx.receiver_count() == 0 {
            return;
        }
        let data = Bytes::from(wav::encode_samples(samples));
        // Numbered and sent under the lock, so that a new track starts exactly at the first
        // packet its listener receives.
        let mut tracks = self.tracks();
        let seq = tracks.next_seq;
        tracks.next_seq += 1;
        // Sending only fails if all listeners disconnected in the meantime.
        let _ = self.tx.send(Packet { format, data, seq });
    }

    /// Announce what is playing, to the bridge and as ICY metadata.
    pub fn set_metadata(&self, metadata: Metadata) {
        self.metadata.send_if_modified(|current| {
            if *current == metadata {
                return false;
            }
            tracing::info!(
                station = ?metadata.station,
                title = %metadata.stream_title(),
                album = %metadata.album,
                "Now playing"
            );
            *current = metadata;
            true
        });
    }

    /// Follow what is playing.
    pub fn subscribe_metadata(&self) -> watch::Receiver<Metadata> {
        self.metadata.subscribe()
    }

    /// End the streams of all listeners, and of those that connect later.
    ///
    /// The streams never end on their own, so the HTTP server cannot shut down gracefully
    /// without this.
    pub fn close(&self) {
        self.closed.cancel();
    }

    /// Number of connected listeners.
    pub fn listeners(&self) -> usize {
        self.tx.receiver_count()
    }

    /// Register a listener that receives nothing, until it is dropped.
    #[cfg(test)]
    pub(crate) fn subscribe(&self) -> impl Sized {
        self.tx.subscribe()
    }

    /// Start listening to `track` of the split stream, or to the endless stream if `None`.
    ///
    /// A new track ends all lower tracks. Tracks that ended cannot be streamed again, but the
    /// latest one can, for example if the player reconnects.
    fn subscribe_track(
        &self,
        track: Option<u64>,
    ) -> Result<broadcast::Receiver<Packet>, TrackEnded> {
        let mut tracks = self.tracks();
        if let Some(track) = track {
            match tracks.latest {
                Some(latest) if track < latest => return Err(TrackEnded),
                Some(latest) if track == latest => {}
                _ => {
                    tracing::debug!(track, "Starting track");
                    tracks.latest = Some(track);
                    let start = tracks.next_seq;
                    tracks.starts.push((track, start));
                    if tracks.starts.len() > MAX_TRACK_STARTS {
                        tracks.starts.remove(0);
                    }
                }
            }
        }
        Ok(self.tx.subscribe())
    }

    /// Build the HTTP body for a new listener that receives from `rx`.
    ///
    /// The body starts with a WAV header for the format of the first packet and ends when the
    /// format changes, since a WAV stream cannot switch formats, or when a later track starts.
    /// With `icy`, metadata blocks are inserted into the body.
    fn body(
        &self,
        rx: broadcast::Receiver<Packet>,
        track: Option<u64>,
        icy: Option<icy::Encoder>,
    ) -> Body {
        struct Listener {
            rx: broadcast::Receiver<Packet>,
            audio: AudioStream,
            track: Option<u64>,
            metadata: watch::Receiver<Metadata>,
            icy: Option<icy::Encoder>,
            closed: CancellationToken,
            format: Option<Format>,
        }

        let listener = Listener {
            rx,
            audio: self.clone(),
            track,
            metadata: self.metadata.subscribe(),
            icy,
            closed: self.closed.clone(),
            format: None,
        };
        let chunks = stream::unfold(listener, |mut listener| async move {
            loop {
                let received = tokio::select! {
                    biased;
                    () = listener.closed.cancelled() => return None,
                    received = listener.rx.recv() => received,
                };
                let packet = match received {
                    Ok(packet) => packet,
                    Err(RecvError::Lagged(skipped)) => {
                        tracing::warn!(skipped, "Listener is too slow, dropping audio");
                        continue;
                    }
                    Err(RecvError::Closed) => return None,
                };
                if let Some(track) = listener.track
                    && listener.audio.tracks().has_ended(track, packet.seq)
                {
                    tracing::debug!(track, "Track ended");
                    return None;
                }
                let chunk = match listener.format {
                    None => {
                        tracing::debug!(format = ?packet.format, "Starting WAV stream");
                        listener.format = Some(packet.format);
                        let mut chunk = Vec::with_capacity(wav::HEADER_LEN + packet.data.len());
                        chunk.extend_from_slice(&wav::header(packet.format));
                        chunk.extend_from_slice(&packet.data);
                        Bytes::from(chunk)
                    }
                    Some(format) if format == packet.format => packet.data,
                    Some(format) => {
                        tracing::info!(
                            old = ?format,
                            new = ?packet.format,
                            "Audio format changed, ending stream"
                        );
                        return None;
                    }
                };
                let chunk = match &mut listener.icy {
                    Some(encoder) => {
                        let title = listener.metadata.borrow().stream_title();
                        encoder.encode(&chunk, &title)
                    }
                    None => chunk,
                };
                return Some((Ok::<_, Infallible>(chunk), listener));
            }
        });
        Body::from_stream(chunks)
    }
}

/// Track number in the query of `uri`, if any.
fn requested_track(uri: &Uri) -> Result<Option<u64>, StatusCode> {
    let Some(query) = uri.query() else {
        return Ok(None);
    };
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(name, _)| *name == TRACK_PARAM)
        .map(|(_, value)| value.parse().map_err(|_| StatusCode::BAD_REQUEST))
        .transpose()
}

/// Handle a request for the audio stream.
async fn serve_stream(State(audio): State<AudioStream>, uri: Uri, request: HeaderMap) -> Response {
    let track = match requested_track(&uri) {
        Ok(track) => track,
        Err(status) => return status.into_response(),
    };
    let icy = request
        .get(ICY_METADATA)
        .is_some_and(|value| value.as_bytes().trim_ascii() == b"1");
    let Ok(rx) = audio.subscribe_track(track) else {
        tracing::info!(track, "Refused request for a track that has ended");
        return StatusCode::GONE.into_response();
    };
    tracing::info!(
        listeners = audio.listeners(),
        track,
        icy,
        "Listener connected"
    );

    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("audio/wav"));
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-store"),
    );
    let station = audio.metadata.borrow().station.clone();
    let station = station.as_deref().unwrap_or(DEFAULT_STATION);
    if let Ok(name) = HeaderValue::from_bytes(station.as_bytes()) {
        headers.insert(ICY_NAME, name);
    }
    let encoder = icy.then(|| {
        headers.insert(ICY_METAINT, HeaderValue::from(icy::METADATA_INTERVAL));
        icy::Encoder::new(icy::METADATA_INTERVAL)
    });
    (headers, audio.body(rx, track, encoder)).into_response()
}

/// Build the HTTP router.
pub fn router(audio: AudioStream) -> Router {
    Router::new()
        .route(STREAM_PATH, get(serve_stream))
        .route(HEALTH_PATH, get(|| async { "ok" }))
        .with_state(audio)
}

/// Serve the audio stream on `listener` until `shutdown` completes.
pub async fn serve(
    listener: TcpListener,
    audio: AudioStream,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router(audio))
        .with_graceful_shutdown(shutdown)
        .await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

    const FORMAT: Format = Format {
        sample_rate: 48_000,
        channels: 2,
    };

    /// Start a server on a random port and return the stream and the server address.
    async fn start() -> (AudioStream, std::net::SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let audio = AudioStream::new();
        tokio::spawn(serve(listener, audio.clone(), std::future::pending()));
        (audio, addr)
    }

    /// Request the stream and return the connection once the server has registered it.
    async fn connect(audio: &AudioStream, addr: std::net::SocketAddr) -> TcpStream {
        connect_to(audio, addr, "/stream.wav").await
    }

    /// Request `path` and return the connection once the server has registered a new listener.
    async fn connect_to(audio: &AudioStream, addr: std::net::SocketAddr, path: &str) -> TcpStream {
        let before = audio.listeners();
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(format!("GET {path} HTTP/1.1\r\nHost: test\r\n\r\n").as_bytes())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while audio.listeners() == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("listener should connect");
        conn
    }

    /// Read from `conn` until it is closed, returning everything read.
    async fn read_to_end(conn: &mut TcpStream) -> Vec<u8> {
        let mut received = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), conn.read_to_end(&mut received))
            .await
            .expect("connection should close")
            .unwrap();
        received
    }

    /// Whether `haystack` contains `needle`.
    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    /// Read from `conn` until `needle` was received, returning everything read.
    async fn read_until(conn: &mut TcpStream, needle: &[u8]) -> Vec<u8> {
        let mut received = Vec::new();
        let mut buf = [0u8; 4096];
        tokio::time::timeout(Duration::from_secs(5), async {
            while !received.windows(needle.len()).any(|w| w == needle) {
                let n = conn.read(&mut buf).await.unwrap();
                assert_ne!(n, 0, "connection closed early");
                received.extend_from_slice(&buf[..n]);
            }
        })
        .await
        .expect("expected data should arrive");
        received
    }

    #[test]
    fn push_without_listeners_is_a_no_op() {
        AudioStream::new().push(FORMAT, &[0.5; 4]);
    }

    #[tokio::test]
    async fn health_check_is_not_a_listener() {
        let (audio, addr) = start().await;
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"GET /healthz HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        conn.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
        assert!(response.ends_with("ok"), "{response}");
        assert_eq!(audio.listeners(), 0);
    }

    #[tokio::test]
    async fn listener_receives_header_and_audio() {
        let (audio, addr) = start().await;
        let mut conn = connect(&audio, addr).await;

        audio.push(FORMAT, &[0.5, -0.5]);
        let received = read_until(&mut conn, &wav::encode_samples(&[0.5, -0.5])).await;

        let text = String::from_utf8_lossy(&received);
        assert!(text.starts_with("HTTP/1.1 200 OK"));
        assert!(text.contains("content-type: audio/wav"));
        let header = wav::header(FORMAT);
        assert!(received.windows(header.len()).any(|w| w == header));
    }

    #[tokio::test]
    async fn icy_metadata_is_sent_on_request() {
        let (audio, addr) = start().await;
        audio.set_metadata(Metadata {
            station: Some("Spotify".into()),
            title: "Song".into(),
            artist: "Artist".into(),
            album: String::new(),
        });
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"GET /stream.wav HTTP/1.1\r\nHost: test\r\nIcy-MetaData: 1\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while audio.listeners() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("listener should connect");

        // Enough audio for the first metadata block.
        let samples = vec![0.0; icy::METADATA_INTERVAL / 2];
        audio.push(FORMAT, &samples);
        let received = read_until(&mut conn, b"StreamTitle='Artist - Song';").await;
        let text = String::from_utf8_lossy(&received);
        assert!(
            text.contains(&format!("icy-metaint: {}", icy::METADATA_INTERVAL)),
            "{text}"
        );
        assert!(text.contains("icy-name: Spotify"), "{text}");
    }

    #[tokio::test]
    async fn icy_metadata_is_not_sent_unasked() {
        let (audio, addr) = start().await;
        audio.set_metadata(Metadata {
            title: "Song".into(),
            artist: "Artist".into(),
            ..Metadata::default()
        });
        let mut conn = connect(&audio, addr).await;
        let samples = vec![0.0; icy::METADATA_INTERVAL / 2];
        audio.push(FORMAT, &samples);
        audio.push(FORMAT, &[0.5, -0.5]);
        let received = read_until(&mut conn, &wav::encode_samples(&[0.5, -0.5])).await;
        let text = String::from_utf8_lossy(&received);
        assert!(!text.contains("icy-metaint"), "{text}");
        assert!(!text.contains("StreamTitle"), "{text}");
        assert!(text.contains("icy-name: Snapcast"), "{text}");
    }

    #[tokio::test]
    async fn close_ends_stream() {
        let (audio, addr) = start().await;
        let mut conn = connect(&audio, addr).await;

        audio.push(FORMAT, &[0.25, 0.25]);
        read_until(&mut conn, &wav::encode_samples(&[0.25, 0.25])).await;

        audio.close();
        read_until(&mut conn, b"0\r\n\r\n").await;
    }

    #[tokio::test]
    async fn format_change_ends_stream() {
        let (audio, addr) = start().await;
        let mut conn = connect(&audio, addr).await;

        audio.push(FORMAT, &[0.25, 0.25]);
        read_until(&mut conn, &wav::encode_samples(&[0.25, 0.25])).await;

        let other = Format {
            sample_rate: 44_100,
            channels: 2,
        };
        audio.push(other, &[0.25, 0.25]);
        // The chunked response is terminated with an empty chunk.
        read_until(&mut conn, b"0\r\n\r\n").await;
    }

    #[tokio::test]
    async fn next_track_ends_previous_track_without_gap_or_overlap() {
        let (audio, addr) = start().await;
        let mut first = connect_to(&audio, addr, "/stream.wav?track=1").await;
        audio.push(FORMAT, &[0.125, 0.125]);
        read_until(&mut first, &wav::encode_samples(&[0.125, 0.125])).await;

        let mut second = connect_to(&audio, addr, "/stream.wav?track=2").await;
        audio.push(FORMAT, &[0.25, 0.25]);
        audio.push(FORMAT, &[0.375, 0.375]);

        // The first track ends before the first packet of the second track.
        let first = read_until(&mut first, b"0\r\n\r\n").await;
        assert!(first.ends_with(b"0\r\n\r\n"));
        assert!(!contains(&first, &wav::encode_samples(&[0.25, 0.25])));
        // The second track starts with its own WAV header and gets everything after the cut.
        let second = read_until(&mut second, &wav::encode_samples(&[0.375, 0.375])).await;
        assert!(contains(&second, &wav::header(FORMAT)));
        assert!(contains(&second, &wav::encode_samples(&[0.25, 0.25])));
        assert!(!contains(&second, &wav::encode_samples(&[0.125, 0.125])));
    }

    #[tokio::test]
    async fn ended_track_is_refused_and_latest_track_can_reconnect() {
        let (audio, addr) = start().await;
        let _second = connect_to(&audio, addr, "/stream.wav?track=2").await;

        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(
            b"GET /stream.wav?track=1 HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
        )
        .await
        .unwrap();
        let response = String::from_utf8(read_to_end(&mut conn).await).unwrap();
        assert!(response.starts_with("HTTP/1.1 410"), "{response}");

        let mut again = connect_to(&audio, addr, "/stream.wav?track=2").await;
        audio.push(FORMAT, &[0.5, 0.5]);
        read_until(&mut again, &wav::encode_samples(&[0.5, 0.5])).await;
    }

    #[tokio::test]
    async fn endless_stream_is_not_ended_by_tracks() {
        let (audio, addr) = start().await;
        let mut endless = connect(&audio, addr).await;
        let _track = connect_to(&audio, addr, "/stream.wav?track=1").await;
        audio.push(FORMAT, &[0.5, 0.5]);
        read_until(&mut endless, &wav::encode_samples(&[0.5, 0.5])).await;
    }

    #[test]
    fn track_is_read_from_the_query() {
        let track = |uri: &str| requested_track(&uri.parse().unwrap());
        assert_eq!(track("/stream.wav"), Ok(None));
        assert_eq!(track("/stream.wav?track=7"), Ok(Some(7)));
        assert_eq!(track("/stream.wav?token=x&track=7"), Ok(Some(7)));
        assert_eq!(track("/stream.wav?track=x"), Err(StatusCode::BAD_REQUEST));
    }

    #[test]
    fn stream_title_combines_artist_and_title() {
        let metadata = |artist: &str, title: &str| Metadata {
            artist: artist.into(),
            title: title.into(),
            ..Metadata::default()
        };
        assert_eq!(metadata("A", "T").stream_title(), "A - T");
        assert_eq!(metadata("A", "").stream_title(), "A");
        assert_eq!(metadata("", "T").stream_title(), "T");
        assert_eq!(metadata("", "").stream_title(), "");
    }
}
