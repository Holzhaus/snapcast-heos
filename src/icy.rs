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

//! ICY (SHOUTcast/Icecast) metadata, interleaved with the audio of an HTTP stream.
//!
//! A player that sends `Icy-MetaData: 1` gets the interval in the `icy-metaint` response header.
//! After every interval of audio bytes, a metadata block follows: one length byte `n`, then
//! `16 * n` bytes of text such as `StreamTitle='Artist - Title';`, padded with zeros. A block of
//! length 0 means that the metadata did not change.

use bytes::Bytes;

/// Number of audio bytes between two metadata blocks.
pub const METADATA_INTERVAL: usize = 16_000;

/// Largest metadata text that fits into a block.
const MAX_TEXT_LEN: usize = 255 * 16;

/// Interleaves metadata blocks with the audio of one HTTP stream.
#[derive(Debug, Clone)]
pub struct Encoder {
    interval: usize,
    remaining: usize,
    sent: Option<String>,
}

impl Encoder {
    /// Create an encoder that inserts a metadata block after every `interval` audio bytes.
    pub fn new(interval: usize) -> Self {
        assert!(interval > 0, "metadata interval must not be zero");
        Self {
            interval,
            remaining: interval,
            sent: None,
        }
    }

    /// Insert metadata blocks into the next piece of audio, announcing `title`.
    ///
    /// The title is only sent in the first block and when it changed.
    pub fn encode(&mut self, mut audio: &[u8], title: &str) -> Bytes {
        let blocks = (audio.len() + self.interval - self.remaining) / self.interval;
        let mut out = Vec::with_capacity(audio.len() + blocks * (MAX_TEXT_LEN + 1));
        while !audio.is_empty() {
            let len = self.remaining.min(audio.len());
            out.extend_from_slice(&audio[..len]);
            audio = &audio[len..];
            self.remaining -= len;
            if self.remaining == 0 {
                self.remaining = self.interval;
                self.write_block(&mut out, title);
            }
        }
        Bytes::from(out)
    }

    fn write_block(&mut self, out: &mut Vec<u8>, title: &str) {
        if self.sent.as_deref() == Some(title) {
            out.push(0);
            return;
        }
        let text = format!("StreamTitle='{}';", sanitize(title));
        let blocks = text.len().div_ceil(16);
        // The title was shortened so that the text always fits.
        out.push(u8::try_from(blocks).unwrap_or(u8::MAX));
        out.extend_from_slice(text.as_bytes());
        out.resize(out.len() + blocks * 16 - text.len(), 0);
        self.sent = Some(title.to_owned());
    }
}

/// Remove characters that would end the metadata text early, and shorten the title so that the
/// text fits into a block.
fn sanitize(title: &str) -> String {
    let limit = MAX_TEXT_LEN - "StreamTitle='';".len();
    let mut sanitized = String::new();
    let mut previous = None;
    for c in title.chars() {
        let c = if c.is_control() { ' ' } else { c };
        // Players look for `';` to find the end of the title.
        let separate = previous == Some('\'') && c == ';';
        if sanitized.len() + usize::from(separate) + c.len_utf8() > limit {
            break;
        }
        if separate {
            sanitized.push(' ');
        }
        sanitized.push(c);
        previous = Some(c);
    }
    sanitized
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Split an encoded stream into audio and metadata blocks.
    fn decode(mut data: &[u8], interval: usize) -> (Vec<u8>, Vec<String>) {
        let mut audio = Vec::new();
        let mut blocks = Vec::new();
        while !data.is_empty() {
            let len = interval.min(data.len());
            audio.extend_from_slice(&data[..len]);
            data = &data[len..];
            if data.is_empty() {
                break;
            }
            let size = usize::from(data[0]) * 16;
            let text = String::from_utf8(data[1..=size].to_vec()).unwrap();
            blocks.push(text.trim_end_matches('\0').to_owned());
            data = &data[1 + size..];
        }
        (audio, blocks)
    }

    #[test]
    fn blocks_follow_every_interval_across_pieces() {
        let mut encoder = Encoder::new(4);
        let mut stream = Vec::new();
        stream.extend_from_slice(&encoder.encode(b"abc", "A - B"));
        stream.extend_from_slice(&encoder.encode(b"defgh", "A - B"));
        stream.extend_from_slice(&encoder.encode(b"ijkl", "C - D"));
        let (audio, blocks) = decode(&stream, 4);
        assert_eq!(audio, b"abcdefghijkl");
        assert_eq!(blocks, ["StreamTitle='A - B';", "", "StreamTitle='C - D';"]);
    }

    #[test]
    fn block_is_padded_to_multiple_of_16() {
        let mut encoder = Encoder::new(1);
        let encoded = encoder.encode(b"x", "Title");
        let text = b"StreamTitle='Title';";
        assert_eq!(encoded[1], 2);
        assert_eq!(encoded.len(), 1 + 1 + 32);
        assert_eq!(&encoded[2..2 + text.len()], text);
        assert!(encoded[2 + text.len()..].iter().all(|&b| b == 0));
    }

    #[test]
    fn empty_title_is_sent_once() {
        let mut encoder = Encoder::new(1);
        let (_, blocks) = decode(&encoder.encode(b"xy", ""), 1);
        assert_eq!(blocks, ["StreamTitle='';", ""]);
    }

    #[test]
    fn long_title_is_shortened_on_char_boundary() {
        let mut encoder = Encoder::new(1);
        let title = "ä".repeat(5000);
        let encoded = encoder.encode(b"x", &title);
        assert_eq!(encoded[1], 255);
        assert_eq!(encoded.len(), 2 + MAX_TEXT_LEN);
        let text = std::str::from_utf8(&encoded[2..]).unwrap();
        assert!(text.trim_end_matches('\0').ends_with("ä';"), "{text}");
    }

    #[test]
    fn title_cannot_end_text_early() {
        assert_eq!(sanitize("Rock';n\nRoll"), "Rock' ;n Roll");
    }
}
