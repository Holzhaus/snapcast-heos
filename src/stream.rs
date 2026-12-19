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

//! HTTP server that serves the live audio as an endless WAV stream.

use std::convert::Infallible;
use std::future::Future;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use bytes::Bytes;
use futures_util::stream;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;

use crate::wav::{self, Format};

/// Path under which the audio stream is served.
pub const STREAM_PATH: &str = "/stream.wav";

/// Path of the health check endpoint.
pub const HEALTH_PATH: &str = "/healthz";

/// Number of packets buffered for each listener before it starts losing audio.
const BUFFER_PACKETS: usize = 512;

/// A piece of encoded audio together with its format.
#[derive(Debug, Clone)]
struct Packet {
    format: Format,
    data: Bytes,
}

/// Fan-out of live audio to all connected HTTP listeners.
#[derive(Debug, Clone)]
pub struct AudioStream {
    tx: broadcast::Sender<Packet>,
    closed: CancellationToken,
}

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
            closed: CancellationToken::new(),
        }
    }

    /// Send interleaved samples to all listeners.
    ///
    /// Samples are only encoded if somebody is listening.
    pub fn push(&self, format: Format, samples: &[f32]) {
        if self.tx.receiver_count() == 0 {
            return;
        }
        let data = Bytes::from(wav::encode_samples(samples));
        // Sending only fails if all listeners disconnected in the meantime.
        let _ = self.tx.send(Packet { format, data });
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

    /// Build the HTTP body for a new listener.
    ///
    /// The body starts with a WAV header for the format of the first packet and ends when the
    /// format changes, since a WAV stream cannot switch formats.
    fn body(&self) -> Body {
        struct Listener {
            rx: broadcast::Receiver<Packet>,
            closed: CancellationToken,
            format: Option<Format>,
        }

        let listener = Listener {
            rx: self.tx.subscribe(),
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
                return Some((Ok::<_, Infallible>(chunk), listener));
            }
        });
        Body::from_stream(chunks)
    }
}

/// Handle a request for the audio stream.
async fn serve_stream(State(audio): State<AudioStream>) -> impl IntoResponse {
    tracing::info!(listeners = audio.listeners() + 1, "Listener connected");
    (
        [
            (header::CONTENT_TYPE, "audio/wav"),
            (header::CACHE_CONTROL, "no-cache, no-store"),
        ],
        audio.body(),
    )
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
        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"GET /stream.wav HTTP/1.1\r\nHost: test\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while audio.listeners() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("listener should connect");
        conn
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
}
