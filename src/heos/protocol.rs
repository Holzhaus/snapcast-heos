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

//! The HEOS CLI protocol: commands and JSON responses, one per line, over TCP.

use std::fmt::{self, Display};
use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, bail};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use url::Url;

/// The error a HEOS device answered a command with.
#[derive(Debug)]
pub struct CommandError {
    /// Error ID, such as [`CommandError::NO_DATA`], if the device sent a valid one.
    pub eid: Option<u32>,
    /// Description of the error.
    pub text: String,
}

impl CommandError {
    /// Error ID for "Requested data not available".
    pub const NO_DATA: u32 = 4;
}

impl Display for CommandError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HEOS device refused the command: {} (error ", self.text)?;
        match self.eid {
            Some(eid) => write!(f, "{eid})"),
            None => f.write_str("?)"),
        }
    }
}

impl std::error::Error for CommandError {}

/// A command of the HEOS CLI, such as `player/set_volume?pid=1&level=20`.
#[derive(Debug, Clone)]
pub struct Command {
    path: &'static str,
    params: Vec<(&'static str, String)>,
    url: Option<String>,
}

impl Command {
    /// Create a command with `path`, such as `player/get_players`.
    pub fn new(path: &'static str) -> Self {
        Self {
            path,
            params: Vec::new(),
            url: None,
        }
    }

    /// Add a parameter. Parameters are sent in the order they are added.
    #[must_use]
    pub fn param(mut self, name: &'static str, value: impl Display) -> Self {
        self.params.push((name, value.to_string()));
        self
    }

    /// Add a `url` parameter.
    ///
    /// HEOS devices take everything after `url=` as the URL, unescaped, so it is always sent last
    /// and as is. A percent-encoded URL is accepted, but never played.
    #[must_use]
    pub fn url(mut self, url: &Url) -> Self {
        self.url = Some(url.to_string());
        self
    }

    /// Path of the command, which HEOS repeats in its response.
    pub fn path(&self) -> &'static str {
        self.path
    }
}

impl Display for Command {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "heos://{}", self.path)?;
        let params = self
            .params
            .iter()
            .map(|(name, value)| (*name, escape(value)))
            .chain(self.url.iter().map(|url| ("url", url.into())));
        for (i, (name, value)) in params.enumerate() {
            let separator = if i == 0 { '?' } else { '&' };
            write!(f, "{separator}{name}={value}")?;
        }
        Ok(())
    }
}

/// Escape the characters that separate parameters in a parameter value.
fn escape(value: &str) -> String {
    value
        .replace('%', "%25")
        .replace('&', "%26")
        .replace('=', "%3D")
}

/// Reverse [`escape`], as HEOS escapes values in responses the same way.
pub fn unescape(value: &str) -> String {
    value
        .replace("%26", "&")
        .replace("%3D", "=")
        .replace("%25", "%")
}

/// A successful response to a [`Command`].
#[derive(Debug, Clone)]
pub struct Response {
    /// The `payload` field, or `null` if the response has none.
    pub payload: Value,
}

/// Parse the parameters of a `message` field.
fn parse_message(message: &str) -> Vec<(String, String)> {
    message
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| match part.split_once('=') {
            Some((name, value)) => (unescape(name), unescape(value)),
            None => (unescape(part), String::new()),
        })
        .collect()
}

/// A connection to a HEOS device.
///
/// Commands are sent one at a time. After an error, including a timeout, a response may still
/// arrive later, so the connection should not be used anymore.
#[derive(Debug)]
pub struct Connection {
    lines: Lines<BufReader<OwnedReadHalf>>,
    writer: OwnedWriteHalf,
    timeout: Duration,
}

impl Connection {
    /// Connect to the HEOS device at `addr`, waiting at most `timeout` for it and for each
    /// command.
    pub async fn connect(addr: SocketAddr, timeout: Duration) -> anyhow::Result<Self> {
        let stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| anyhow::anyhow!("no answer within {timeout:?}"))?
            .context("connection failed")?;
        let (reader, writer) = stream.into_split();
        Ok(Self {
            lines: BufReader::new(reader).lines(),
            writer,
            timeout,
        })
    }

    /// Send `command` and wait for its response.
    pub async fn send(&mut self, command: &Command) -> anyhow::Result<Response> {
        let timeout = self.timeout;
        tokio::time::timeout(timeout, self.exchange(command))
            .await
            .map_err(|_| anyhow::anyhow!("no answer within {timeout:?}"))?
    }

    async fn exchange(&mut self, command: &Command) -> anyhow::Result<Response> {
        let line = format!("{command}\r\n");
        tracing::trace!(command = %command, "Sending HEOS command");
        self.writer.write_all(line.as_bytes()).await?;

        while let Some(line) = self.lines.next_line().await? {
            tracing::trace!(%line, "Received HEOS message");
            let mut response: Value =
                serde_json::from_str(&line).with_context(|| format!("invalid response: {line}"))?;
            let heos = &response["heos"];
            let path = heos["command"].as_str().unwrap_or_default();
            // Change events can arrive at any time if they were enabled.
            if path.starts_with("event/") {
                continue;
            }
            if path != command.path() {
                tracing::debug!(%line, "Ignoring response to another command");
                continue;
            }
            let message = heos["message"].as_str().unwrap_or_default();
            // Some commands are acknowledged first and answered when they are done.
            if message.starts_with("command under process") {
                continue;
            }
            let message = parse_message(message);
            match heos["result"].as_str() {
                Some("success") => {
                    return Ok(Response {
                        payload: response["payload"].take(),
                    });
                }
                _ => {
                    let field = |name| {
                        message
                            .iter()
                            .find(|(n, _)| n == name)
                            .map(|(_, v)| v.as_str())
                    };
                    return Err(CommandError {
                        eid: field("eid").and_then(|eid| eid.parse().ok()),
                        text: field("text").unwrap_or("?").to_owned(),
                    }
                    .into());
                }
            }
        }
        bail!("HEOS device closed the connection")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn command_escapes_values() {
        let command = Command::new("browse/search")
            .param("sid", 1)
            .param("search", "Tom & Jerry = 100%");
        assert_eq!(
            command.to_string(),
            "heos://browse/search?sid=1&search=Tom %26 Jerry %3D 100%25"
        );
    }

    #[test]
    fn command_without_params() {
        assert_eq!(
            Command::new("player/get_players").to_string(),
            "heos://player/get_players"
        );
    }

    #[test]
    fn url_is_last_and_not_escaped() {
        let url = Url::parse("http://192.0.2.1:8080/stream.wav?a=1&b=2").unwrap();
        let command = Command::new("browse/play_stream")
            .url(&url)
            .param("pid", -42);
        assert_eq!(
            command.to_string(),
            "heos://browse/play_stream?pid=-42&url=http://192.0.2.1:8080/stream.wav?a=1&b=2"
        );
    }

    #[test]
    fn message_is_parsed_and_unescaped() {
        assert_eq!(
            parse_message("pid=1&text=A %26 B&flag"),
            [
                ("pid".into(), "1".into()),
                ("text".into(), "A & B".into()),
                ("flag".into(), String::new()),
            ]
        );
        assert!(parse_message("").is_empty());
    }

    /// Start a fake HEOS device that answers each received line with the next group of
    /// `responses`, and returns the received lines when the connection closes.
    async fn fake_device(
        responses: Vec<Vec<&'static str>>,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (conn, _) = listener.accept().await.unwrap();
            let (reader, mut writer) = conn.into_split();
            let mut lines = BufReader::new(reader).lines();
            let mut received = Vec::new();
            let mut responses = responses.into_iter();
            while let Some(line) = lines.next_line().await.unwrap() {
                received.push(line);
                let Some(group) = responses.next() else { break };
                for response in group {
                    writer.write_all(response.as_bytes()).await.unwrap();
                    writer.write_all(b"\r\n").await.unwrap();
                }
            }
            received
        });
        (addr, task)
    }

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn events_and_acknowledgements_are_skipped() {
        let (addr, device) = fake_device(vec![vec![
            r#"{"heos": {"command": "event/players_changed", "message": ""}}"#,
            r#"{"heos": {"command": "player/get_volume", "result": "success", "message": "pid=9"}}"#,
            r#"{"heos": {"command": "player/set_volume", "result": "success", "message": "command under process&pid=1"}}"#,
            r#"{"heos": {"command": "player/set_volume", "result": "success", "message": "pid=1&level=20"}}"#,
        ]])
        .await;
        let mut conn = Connection::connect(addr, TIMEOUT).await.unwrap();
        let command = Command::new("player/set_volume")
            .param("pid", 1)
            .param("level", 20);
        let response = conn.send(&command).await.unwrap();
        assert!(response.payload.is_null());
        drop(conn);
        assert_eq!(
            device.await.unwrap(),
            ["heos://player/set_volume?pid=1&level=20"]
        );
    }

    #[tokio::test]
    async fn payload_is_returned() {
        let (addr, _device) = fake_device(vec![vec![
            r#"{"heos": {"command": "player/get_players", "result": "success", "message": ""}, "payload": [{"name": "Kitchen", "pid": 1}]}"#,
        ]])
        .await;
        let mut conn = Connection::connect(addr, TIMEOUT).await.unwrap();
        let response = conn
            .send(&Command::new("player/get_players"))
            .await
            .unwrap();
        assert_eq!(response.payload[0]["name"], "Kitchen");
    }

    #[tokio::test]
    async fn failure_is_reported() {
        let (addr, _device) = fake_device(vec![vec![
            r#"{"heos": {"command": "browse/play_stream", "result": "fail", "message": "eid=2&text=ID Not Valid"}}"#,
        ]])
        .await;
        let mut conn = Connection::connect(addr, TIMEOUT).await.unwrap();
        let err = conn
            .send(&Command::new("browse/play_stream").param("pid", 1))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("ID Not Valid"), "{err}");
        assert!(err.contains("error 2"), "{err}");
    }

    #[tokio::test]
    async fn closed_connection_is_reported() {
        let (addr, _device) = fake_device(vec![]).await;
        let mut conn = Connection::connect(addr, TIMEOUT).await.unwrap();
        let err = conn
            .send(&Command::new("player/get_players"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("closed"), "{err}");
    }

    #[tokio::test(start_paused = true)]
    async fn unanswered_command_times_out() {
        let (addr, _device) = fake_device(vec![vec![]]).await;
        let mut conn = Connection::connect(addr, TIMEOUT).await.unwrap();
        let err = conn
            .send(&Command::new("player/get_players"))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no answer"), "{err}");
    }
}
