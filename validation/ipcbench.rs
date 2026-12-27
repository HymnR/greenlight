// SPDX-License-Identifier: GPL-3.0-or-later
//! Compare event preparation and local socket delivery. No vehicle interaction.
use mzd_protocol::{hal::PreparedHalFrame, HalClient, HalEvent, HalFrame, HalServer};
use std::{hint::black_box, time::Instant};

fn main() {
    let dir = std::env::temp_dir().join(format!("mzbench-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("test.sock");
    let event = HalEvent::Display {
        backlight_pct: 50,
        scrim_alpha: 0,
        night_mode: false,
        screen_off: false,
        drm_failover: false,
        reverse_override: false,
        last_wake: Some("sample".into()),
    };
    let server = HalServer::bind(&path).unwrap();
    for count in [1, 4] {
        let mut clients = Vec::new();
        let mut peers = Vec::new();
        for _ in 0..count {
            clients.push(HalClient::connect(&path).unwrap());
            peers.push(server.accept_nonblocking().unwrap().unwrap());
        }
        let expected = HalFrame::Event(event.clone()).encode().unwrap();
        let mut times = [Vec::new(), Vec::new()];
        for round in 0..23 {
            for which in [round % 2, 1 - round % 2] {
                let start = Instant::now();
                for i in 0..1500 {
                    if which == 0 {
                        let frame = HalFrame::Event(black_box(&event).clone());
                        for peer in &peers {
                            peer.send_frame(&frame).unwrap();
                        }
                    } else {
                        let packet = PreparedHalFrame::from_event(black_box(&event)).unwrap();
                        for peer in &peers {
                            packet.send_to(peer).unwrap();
                        }
                    }
                    for client in &mut clients {
                        let got = client.recv().unwrap();
                        if i == 0 {
                            assert_eq!(got.encode().unwrap(), expected);
                        }
                        black_box(got);
                    }
                }
                if round >= 2 {
                    times[which].push(start.elapsed().as_nanos() / 1500);
                }
            }
        }
        for samples in &mut times {
            samples.sort_unstable();
        }
        println!(
            "IPC_NS peers={count} original={} prepared={}",
            times[0][10], times[1][10]
        );
    }
    drop(server);
    std::fs::remove_dir_all(dir).unwrap();
}
