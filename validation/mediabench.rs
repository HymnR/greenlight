// SPDX-License-Identifier: GPL-3.0-or-later
//! Repeatable host test for indexing 5,000 tracks. No file I/O in the timer.
use greenlight_media::{
    metadata::{AudioFormat, TrackMetadata},
    player::MediaLibrary,
};
use std::{hint::black_box, path::PathBuf, time::Instant};

fn main() {
    let tracks: Vec<_> = (0..5000)
        .map(|i| {
            let n = (i * 7919) % 5000;
            TrackMetadata {
                path: PathBuf::from(format!("/media/test/{n}.wav")),
                file_name: format!("{n:05}.wav"),
                format: AudioFormat::Wav,
                title: format!("Song {:05}", n / 2),
                artist: "Artist".into(),
                album: format!("{}lbum {:05}", if i % 2 == 0 { "a" } else { "A" }, n / 12),
                track_number: (n / 12 % 3 != 0).then_some((n % 12 + 1) as u16),
                year: Some(2022),
                sample_rate_hz: 48000,
                channels: 2,
                bits_per_sample: 16,
                bitrate_kbps: Some(1536),
                duration_ms: 120000,
                format_badge: "16-BIT WAV".into(),
            }
        })
        .collect();
    let mut timings = Vec::new();
    for round in 0..11 {
        let input = tracks.clone();
        let root = PathBuf::from("/media/test");
        let mut library = MediaLibrary::new();
        let start = Instant::now();
        library.upsert_mount(root, input);
        let us = start.elapsed().as_micros();
        if round >= 2 {
            timings.push(us);
        }
        assert_eq!(black_box(library.tracks()).len(), tracks.len());
        if round == 0 {
            for row in library.tracks() {
                println!("{}", row.file_name);
            }
        }
    }
    timings.sort_unstable();
    eprintln!("INDEX_US {}", timings[4]);
}
