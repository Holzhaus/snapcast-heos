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

//! Encoding of a live PCM stream as WAV.
//!
//! The stream has no end, so the RIFF and data chunk sizes in the header are set to the maximum
//! value, which players treat as "read until the connection closes".

/// Bits per sample of the encoded stream.
const BITS_PER_SAMPLE: u16 = 16;

/// Size of a chunk whose length is unknown.
const UNKNOWN_SIZE: u32 = u32::MAX;

/// Size of the WAV header in bytes.
pub const HEADER_LEN: usize = 44;

/// Format of the PCM audio in a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Format {
    /// Sample rate in Hz.
    pub sample_rate: u32,
    /// Number of interleaved channels.
    pub channels: u16,
}

impl Format {
    /// Number of bytes per frame (one sample for every channel).
    fn block_align(self) -> u16 {
        self.channels * (BITS_PER_SAMPLE / 8)
    }

    /// Number of bytes per second of audio.
    fn byte_rate(self) -> u32 {
        self.sample_rate * u32::from(self.block_align())
    }
}

/// Build the header for a 16-bit PCM WAV stream of unknown length.
pub fn header(format: Format) -> [u8; HEADER_LEN] {
    let mut header = [0u8; HEADER_LEN];
    let fields: [&[u8]; 13] = [
        b"RIFF",
        &UNKNOWN_SIZE.to_le_bytes(),
        b"WAVE",
        b"fmt ",
        &16u32.to_le_bytes(), // Size of the fmt chunk.
        &1u16.to_le_bytes(),  // Audio format: integer PCM.
        &format.channels.to_le_bytes(),
        &format.sample_rate.to_le_bytes(),
        &format.byte_rate().to_le_bytes(),
        &format.block_align().to_le_bytes(),
        &BITS_PER_SAMPLE.to_le_bytes(),
        b"data",
        &UNKNOWN_SIZE.to_le_bytes(),
    ];
    let mut offset = 0;
    for field in fields {
        header[offset..offset + field.len()].copy_from_slice(field);
        offset += field.len();
    }
    debug_assert_eq!(offset, HEADER_LEN);
    header
}

/// Convert interleaved f32 samples in the range [-1.0, 1.0] to 16-bit little-endian PCM.
///
/// Samples outside of the range are clipped.
pub fn encode_samples(samples: &[f32]) -> Vec<u8> {
    samples
        .iter()
        .flat_map(|&sample| {
            // The cast saturates, and NaN becomes 0.
            #[expect(clippy::cast_possible_truncation, reason = "the value is clamped")]
            let value = (sample.clamp(-1.0, 1.0) * f32::from(i16::MAX)) as i16;
            value.to_le_bytes()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const CD: Format = Format {
        sample_rate: 44_100,
        channels: 2,
    };

    fn u16_at(bytes: &[u8], offset: usize) -> u16 {
        u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
    }

    fn u32_at(bytes: &[u8], offset: usize) -> u32 {
        u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
    }

    #[test]
    fn header_layout() {
        let header = header(CD);
        assert_eq!(&header[0..4], b"RIFF");
        assert_eq!(u32_at(&header, 4), u32::MAX);
        assert_eq!(&header[8..16], b"WAVEfmt ");
        assert_eq!(u32_at(&header, 16), 16);
        assert_eq!(u16_at(&header, 20), 1);
        assert_eq!(u16_at(&header, 22), 2);
        assert_eq!(u32_at(&header, 24), 44_100);
        assert_eq!(u32_at(&header, 28), 44_100 * 4);
        assert_eq!(u16_at(&header, 32), 4);
        assert_eq!(u16_at(&header, 34), 16);
        assert_eq!(&header[36..40], b"data");
        assert_eq!(u32_at(&header, 40), u32::MAX);
    }

    #[test]
    fn samples_are_scaled_and_clipped() {
        let encoded = encode_samples(&[0.0, 1.0, -1.0, 2.0, -2.0, 0.5, f32::NAN]);
        let values: Vec<i16> = encoded
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&bytes| i16::from_le_bytes(bytes))
            .collect();
        assert_eq!(values, [0, 32767, -32767, 32767, -32767, 16383, 0]);
    }
}
