//! Native USB Audio Library, Metadata Cache & Real-Time Silk-Wave RMS Player (`#20`, `#35`).
//!
//! Replaces the legacy `aplay <path>` stub with `crates/greenlight-media`:
//! - Zero-brick removable USB scanner (`UsbMountWatcher` + `scan_mount_root`, strictly rejecting
//!   internal CMU flash `/dev/mmcblk*`, `/dev/mtd*`, `/dev/ubi*`, enforcing `O_NOFOLLOW`,
//!   distinct mount boundary, and bounded WAV/FLAC/ID3v2 metadata reads).
//! - Non-blocking background pump thread (`gl-usb-media`) driving `PlaybackController`
//!   (streaming 48 kHz stereo PCM, zero-alloc resampling, software-only Q15 polite ducking,
//!   real-time `SilkRmsAnalyzer` -> Kodo `ExternalAudioRms`, and leak-free `yield_to_projection`
//!   for CarPlay / Android Auto).
//! - Lock-free 60 Hz compositor telemetry (`poll()`, `live_rms()`, `is_playing()`) with zero
//!   disk I/O, zero mutex blocking, and zero heap allocations on the render thread.

#![cfg_attr(not(target_os = "linux"), allow(dead_code))]

use greenlight_kodo::state::{UsbDriveState, UsbTrack};
use greenlight_media::metadata::{AudioFormat, TrackMetadata};
use greenlight_media::pcm::PcmSourceFactory;
use greenlight_media::player::{
    MAX_HAL_COMMAND_QUEUE, MediaFocusState, MediaLibrary, PlaybackController, PlaybackState,
    PumpOutcome,
};
use greenlight_media::scanner::ScannerConfig;
#[cfg(target_os = "linux")]
use greenlight_media::scanner::UsbMountWatcher;
#[cfg(any(target_os = "linux", test))]
use greenlight_media::scanner::scan_mount_root;
#[cfg(any(target_os = "linux", test))]
use greenlight_media::scanner::{MountDelta, MountEntry};
use greenlight_media::sink::{AlsaConfig, AlsaPipeSink, AudioOutSink};
use mzd_protocol::HalCommand;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// Standard 20 ms chunk pacing (960 stereo frames @ 48 kHz).
const DEFAULT_PUMP_INTERVAL: Duration = Duration::from_millis(20);
/// Hard cap on queued transport commands in the background mailbox.
const MAX_PENDING_MEDIA_CMDS: usize = 64;
/// Sentinel `u32` bit pattern representing `live_rms() == None` (idle / yielded).
const RMS_NONE_SENTINEL: u32 = u32::MAX;

#[allow(dead_code)]
pub fn lookup_fm_station(khz: u32) -> &'static str {
    match khz {
        88700 => "WERN · Wisconsin Public Radio",
        89900 => "WORT · Community Radio Madison",
        91700 => "WSUM · UW-Madison Student Radio",
        94100 => "WJJO · Solid Rock 94.1",
        96300 => "WMAD · Star Country",
        101500 => "WIBA-FM · Classic Rock",
        105500 => "WMMM · Triple M Madison",
        _ => "FM Stereo · Open Car HAL Tuner",
    }
}

/// One complete generation for the player and UI. Only the scanner builds snapshots.
pub(crate) struct UsbUpdate {
    pub tracks: Vec<TrackMetadata>,
    pub state: UsbDriveState,
    pub ui_tracks: Vec<UsbTrack>,
}

#[cfg(any(target_os = "linux", test))]
fn usb_update(library: &MediaLibrary, mounted_count: usize) -> UsbUpdate {
    let raw_tracks = library.tracks();
    let state = if !raw_tracks.is_empty() {
        UsbDriveState::Ready
    } else if mounted_count > 0 {
        UsbDriveState::MountedEmpty
    } else {
        UsbDriveState::Unplugged
    };
    let ui_tracks = raw_tracks
        .iter()
        .map(|t| {
            let title = if t.title.trim().is_empty() {
                t.file_name.as_str()
            } else {
                t.title.trim()
            };
            let artist = if t.artist.trim().is_empty() {
                "USB Audio"
            } else {
                t.artist.trim()
            };
            let album = if t.album.trim().is_empty() {
                "USB Drive"
            } else {
                t.album.trim()
            };
            let fmt = match t.format {
                AudioFormat::Wav => "WAV",
                AudioFormat::Flac => "FLAC",
                AudioFormat::Mp3 => "MP3",
            };
            let dur_s = ((t.duration_ms + 500) / 1000) as f32;
            UsbTrack::new(title, artist, album, fmt, dur_s, 0.0, 0.55, 1.0)
        })
        .collect();
    UsbUpdate {
        tracks: raw_tracks.to_vec(),
        state,
        ui_tracks,
    }
}

/// Single producer, single consumer. No filesystem or string work under this lock.
#[derive(Default)]
pub(crate) struct UsbUpdates(Mutex<Option<UsbUpdate>>);

impl UsbUpdates {
    #[cfg(any(target_os = "linux", test))]
    fn publish(&self, update: UsbUpdate) {
        let old = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(update);
        drop(old);
    }

    pub(crate) fn take(&self) -> Option<UsbUpdate> {
        self.0.try_lock().ok()?.take()
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn scan_usb_forever(updates: Arc<UsbUpdates>) {
    let cfg = ScannerConfig::mazda_default();
    let mut watcher = UsbMountWatcher::new(cfg.clone());
    let mut library = MediaLibrary::new();
    let mut retry = Vec::new();
    loop {
        if let Err(err) = refresh_usb(&mut watcher, &mut library, &cfg, &updates, &mut retry) {
            gl_warn!("GREENLIGHT_MEDIA_REFRESH_ERR: {err}");
        }
        thread::sleep(Duration::from_secs(2));
    }
}

#[cfg(target_os = "linux")]
fn refresh_usb(
    watcher: &mut UsbMountWatcher,
    library: &mut MediaLibrary,
    cfg: &ScannerConfig,
    updates: &UsbUpdates,
    retry: &mut Vec<MountEntry>,
) -> std::io::Result<()> {
    // Stage the mount set. Never acknowledge a change until the corresponding
    // generation is ready. A replug during indexing retries on the next poll.
    let mut next = watcher.clone();
    let delta = next.poll_system_mounts()?;
    let changed = !delta.mounted.is_empty() || !delta.unmounted.is_empty();
    if !changed && retry.is_empty() {
        return Ok(());
    }
    let (additions, failed) = scan_changes(&delta, retry, |entry| {
        scan_mount_root(&entry.mount_point, cfg).map(|report| report.tracks)
    });
    if (!additions.is_empty() || !failed.is_empty())
        && next.poll_system_mounts()?.active != delta.active
    {
        return Ok(());
    }
    *retry = failed;
    if !changed && additions.is_empty() {
        return Ok(());
    }
    for removed in delta.unmounted {
        library.remove_mount(&removed.mount_point);
    }
    for (entry, tracks) in additions {
        library.upsert_mount(entry.mount_point, tracks);
    }
    updates.publish(usb_update(library, delta.active.len()));
    *watcher = next;
    Ok(())
}

/// Retry transient read errors without re-indexing healthy drives. An identical
/// failed mount stays pending until success or removal. Log only the first failure.
#[cfg(any(target_os = "linux", test))]
fn scan_changes(
    delta: &MountDelta,
    retry: &[MountEntry],
    mut scan: impl FnMut(&MountEntry) -> std::io::Result<Vec<TrackMetadata>>,
) -> (Vec<(MountEntry, Vec<TrackMetadata>)>, Vec<MountEntry>) {
    let mut additions = Vec::new();
    let mut failed = Vec::new();
    for entry in &delta.active {
        let first = delta.mounted.contains(entry);
        if !first && !retry.contains(entry) {
            continue;
        }
        match scan(entry) {
            Ok(tracks) => additions.push((entry.clone(), tracks)),
            Err(err) => {
                if first {
                    gl_warn!(
                        "GREENLIGHT_MEDIA_SCAN_ERR: {}: {err}",
                        entry.mount_point.display()
                    );
                }
                failed.push(entry.clone());
            }
        }
    }
    (additions, failed)
}

#[derive(Debug)]
enum MediaCmd {
    LoadTracks(Vec<TrackMetadata>),
    PlayIndex(usize),
    Pause,
    Stop,
    TransientFocusLost,
    TransientFocusRegained,
    YieldToProjection,
}

impl MediaCmd {
    fn is_preemption(&self) -> bool {
        matches!(
            self,
            Self::Stop | Self::Pause | Self::TransientFocusLost | Self::YieldToProjection
        )
    }

    fn is_protected(&self) -> bool {
        matches!(self, Self::LoadTracks(_)) || self.is_preemption()
    }
}

struct MediaMailbox {
    queue: VecDeque<MediaCmd>,
    shutdown: bool,
}

impl MediaMailbox {
    fn push(&mut self, cmd: MediaCmd) {
        if self.shutdown {
            return;
        }
        if cmd.is_preemption() {
            // High-priority stop/pause/yield supersedes stale pending transport requests
            // and can never be dropped even under a rapid knob burst.
            self.queue
                .retain(|pending| matches!(pending, MediaCmd::LoadTracks(_)));
            self.queue.push_back(cmd);
            return;
        }
        if matches!(cmd, MediaCmd::LoadTracks(_)) {
            // Newer library snapshots supersede older queued LoadTracks commands so hot-plug
            // bursts cannot fill the queue or evict pending preemption commands.
            self.queue
                .retain(|pending| !matches!(pending, MediaCmd::LoadTracks(_)));
            if self.queue.len() >= MAX_PENDING_MEDIA_CMDS {
                if let Some(pos) = self.queue.iter().position(|p| !p.is_protected()) {
                    self.queue.remove(pos);
                } else {
                    self.queue.pop_front();
                }
            }
            self.queue.push_back(cmd);
            return;
        }
        if self.queue.len() >= MAX_PENDING_MEDIA_CMDS {
            // Evict only the oldest non-protected transport command so queued LoadTracks
            // or preemption commands are never silently lost under a rapid knob burst.
            if let Some(pos) = self.queue.iter().position(|p| !p.is_protected()) {
                self.queue.remove(pos);
            } else {
                return;
            }
        }
        self.queue.push_back(cmd);
    }
}

struct SharedPlayerState {
    playing: AtomicBool,
    progress_bits: AtomicU32,
    rms_bits: AtomicU32,
    duck_db: AtomicU8,
    hal_outbox: Mutex<VecDeque<HalCommand>>,
}

impl SharedPlayerState {
    fn new() -> Self {
        Self {
            playing: AtomicBool::new(false),
            progress_bits: AtomicU32::new(0.0_f32.to_bits()),
            rms_bits: AtomicU32::new(RMS_NONE_SENTINEL),
            duck_db: AtomicU8::new(0),
            hal_outbox: Mutex::new(VecDeque::with_capacity(16)),
        }
    }

    fn publish<S: AudioOutSink, F: PcmSourceFactory>(&self, ctrl: &mut PlaybackController<S, F>) {
        let snap = ctrl.snapshot();
        let is_playing = snap.state == PlaybackState::Playing;
        self.playing.store(is_playing, Ordering::Release);
        self.progress_bits
            .store(snap.progress.clamp(0.0, 1.0).to_bits(), Ordering::Release);
        let rms_encoded = match snap.rms_level {
            Some(r) if r.is_finite() => r.clamp(0.0, 1.0).to_bits(),
            _ => RMS_NONE_SENTINEL,
        };
        self.rms_bits.store(rms_encoded, Ordering::Release);

        let cmds = ctrl.drain_hal_commands();
        if !cmds.is_empty()
            && let Ok(mut out) = self.hal_outbox.lock()
        {
            for cmd in cmds {
                if out.len() >= MAX_HAL_COMMAND_QUEUE {
                    out.pop_front();
                }
                out.push_back(cmd);
            }
        }
    }
}

/// Non-blocking native USB Audio player backed by `crates/greenlight-media`.
///
/// All USB file reads, PCM decoding/resampling, Q15 software ducking, `SilkRmsAnalyzer` RMS
/// metering, and ALSA `aplay` streaming run on a dedicated `gl-usb-media` background thread so
/// the 60 Hz DRM/KMS compositor loop never blocks on storage or ALSA I/O.
pub struct UsbAudioPlayer {
    mailbox: Arc<(Mutex<MediaMailbox>, Condvar)>,
    shared: Arc<SharedPlayerState>,
    worker: Option<JoinHandle<()>>,
}

impl UsbAudioPlayer {
    /// Spawn the production Mazda Gen-1 USB audio player (`AlsaPipeSink` on `hw:0,0` +
    /// zero-brick `BuiltinWavDecoder` enforcing `ScannerConfig::mazda_default()`).
    pub fn new() -> Self {
        let sink = AlsaPipeSink::new(AlsaConfig::mazda_tlv320())
            .expect("static AlsaConfig::mazda_tlv320 is valid");
        let ctrl =
            PlaybackController::with_builtin_wav_config(sink, ScannerConfig::mazda_default());
        Self::with_controller(ctrl, DEFAULT_PUMP_INTERVAL)
    }

    /// Spawn a player around any `PlaybackController<S, F>` (used by deterministic unit tests
    /// with `MockAudioSink` + `StaticPcmSource` / `BuiltinWavDecoder`).
    pub fn with_controller<S, F>(ctrl: PlaybackController<S, F>, pump_interval: Duration) -> Self
    where
        S: AudioOutSink + 'static,
        F: PcmSourceFactory + 'static,
    {
        let mailbox = Arc::new((
            Mutex::new(MediaMailbox {
                queue: VecDeque::with_capacity(16),
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let shared = Arc::new(SharedPlayerState::new());

        let mb_bg = Arc::clone(&mailbox);
        let sh_bg = Arc::clone(&shared);
        let worker = thread::Builder::new()
            .name("gl-usb-media".to_string())
            .spawn(move || {
                #[cfg(target_os = "linux")]
                unsafe {
                    let _ = libc::setpriority(libc::PRIO_PROCESS, 0, 0);
                }
                run_media_worker(ctrl, pump_interval, mb_bg, sh_bg);
            })
            .ok();

        Self {
            mailbox,
            shared,
            worker,
        }
    }

    fn enqueue(&self, cmd: MediaCmd) {
        let (lock, cvar) = &*self.mailbox;
        if let Ok(mut mb) = lock.lock() {
            if mb.shutdown {
                return;
            }
            mb.push(cmd);
            cvar.notify_one();
        }
    }

    /// Replace the player's track library (called automatically when `UsbMountWatcher` detects
    /// a newly mounted or unmounted USB drive).
    pub fn load_tracks(&self, tracks: Vec<TrackMetadata>) {
        self.enqueue(MediaCmd::LoadTracks(tracks));
    }

    /// Start or resume playback of track `index` in the current library.
    pub fn play_index(&self, index: usize) {
        self.enqueue(MediaCmd::PlayIndex(index));
    }

    /// Pause playback while retaining exact millisecond track position and smoothly decaying
    /// the Kodo Silk-Wave RMS meter to silence.
    pub fn pause(&self) {
        self.enqueue(MediaCmd::Pause);
    }

    /// Stop playback completely and release `AudioStream::Media` focus.
    pub fn stop(&mut self) {
        self.shared.playing.store(false, Ordering::Release);
        self.shared
            .rms_bits
            .store(RMS_NONE_SENTINEL, Ordering::Release);
        self.enqueue(MediaCmd::Stop);
    }

    /// Configure software-only polite ducking attenuation (`0..=60` dB) applied strictly to USB
    /// PCM frames (never modifies TLV320 master hardware volume). Lock-free & coalesced.
    #[allow(dead_code)]
    pub fn set_polite_duck_db(&self, duck_db: u8) {
        self.shared.duck_db.store(duck_db, Ordering::Release);
        let (_, cvar) = &*self.mailbox;
        cvar.notify_one();
    }

    /// Pause USB playback cleanly when a transient interruption (HFP call / Siri) arrives,
    /// marking it for automatic resume once the transient stream ends.
    pub fn on_transient_focus_lost(&self) {
        self.shared.playing.store(false, Ordering::Release);
        self.enqueue(MediaCmd::TransientFocusLost);
    }

    /// Automatically resume USB playback after a transient HFP call / Siri interruption ends.
    pub fn on_transient_focus_regained(&self) {
        self.enqueue(MediaCmd::TransientFocusRegained);
    }

    /// Yield `AudioStream::Media` cleanly to CarPlay or Wireless Android Auto without emitting
    /// `ReleaseFocus(AudioStream::Media)` (so incoming projection audio focus is never killed!).
    pub fn yield_to_projection(&self) {
        self.shared.playing.store(false, Ordering::Release);
        self.shared
            .rms_bits
            .store(RMS_NONE_SENTINEL, Ordering::Release);
        self.enqueue(MediaCmd::YieldToProjection);
    }

    /// Lock-free playing indicator (O(1), safe on 60 Hz render loop).
    #[inline]
    pub fn is_playing(&self) -> bool {
        self.shared.playing.load(Ordering::Acquire)
    }

    /// Lock-free live smoothed Silk-Wave RMS envelope (`0.0..=1.0`), or `None` when idle/yielded.
    /// Feed directly into `KodoInput::ExternalAudioRms`.
    #[inline]
    pub fn live_rms(&self) -> Option<f32> {
        let bits = self.shared.rms_bits.load(Ordering::Acquire);
        if bits == RMS_NONE_SENTINEL {
            None
        } else {
            let v = f32::from_bits(bits);
            if v.is_finite() {
                Some(v.clamp(0.0, 1.0))
            } else {
                None
            }
        }
    }

    /// Lock-free `(is_playing, progress_0_to_1)` snapshot for the 60 Hz compositor loop.
    #[inline]
    pub fn poll(&mut self) -> (bool, f32) {
        let playing = self.is_playing();
        let prog = f32::from_bits(self.shared.progress_bits.load(Ordering::Acquire));
        (
            playing,
            if prog.is_finite() {
                prog.clamp(0.0, 1.0)
            } else {
                0.0
            },
        )
    }

    /// Drain pending `mzd_protocol::HalCommand` focus commands emitted by `PlaybackController`.
    pub fn drain_hal_commands(&self) -> Vec<HalCommand> {
        self.shared
            .hal_outbox
            .try_lock()
            .ok()
            .map(|mut q| q.drain(..).collect())
            .unwrap_or_default()
    }
}

impl Default for UsbAudioPlayer {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for UsbAudioPlayer {
    fn drop(&mut self) {
        let (lock, cvar) = &*self.mailbox;
        if let Ok(mut mb) = lock.lock() {
            mb.shutdown = true;
            mb.queue.clear();
            cvar.notify_all();
        }
        if let Some(handle) = self.worker.take() {
            let _ = handle.join();
        }
    }
}

fn handle_media_cmd<S: AudioOutSink, F: PcmSourceFactory>(
    ctrl: &mut PlaybackController<S, F>,
    cmd: MediaCmd,
) {
    match cmd {
        MediaCmd::LoadTracks(tracks) => {
            ctrl.load_tracks(tracks);
        }
        MediaCmd::PlayIndex(idx) => {
            let same_paused = ctrl.current_track_index() == Some(idx)
                && ctrl.state() == PlaybackState::Paused
                && ctrl.focus_state() != MediaFocusState::YieldedToProjection;
            let res = if same_paused {
                ctrl.play()
            } else {
                ctrl.select_track(idx, true)
            };
            if let Err(err) = res {
                gl_warn!("GREENLIGHT_MEDIA_PLAY_ERR(idx={idx}): {err}");
            } else if let Some(track) = ctrl.snapshot().track {
                gl_log!(
                    "GREENLIGHT_AUDIO_PLAY: {} ({:.1}s, {})",
                    track.path.display(),
                    track.duration_ms as f32 / 1000.0,
                    track.format_badge
                );
            }
        }
        MediaCmd::Pause => {
            ctrl.pause();
        }
        MediaCmd::Stop => {
            ctrl.stop();
        }
        MediaCmd::TransientFocusLost => {
            ctrl.on_transient_focus_lost();
        }
        MediaCmd::TransientFocusRegained => {
            if let Err(err) = ctrl.on_transient_focus_regained() {
                gl_warn!("GREENLIGHT_MEDIA_REGAIN_ERR: {err}");
            }
        }
        MediaCmd::YieldToProjection => {
            ctrl.yield_to_projection();
        }
    }
}

fn run_media_worker<S: AudioOutSink, F: PcmSourceFactory>(
    mut ctrl: PlaybackController<S, F>,
    pump_interval: Duration,
    mailbox: Arc<(Mutex<MediaMailbox>, Condvar)>,
    shared: Arc<SharedPlayerState>,
) {
    let mut next_deadline = Instant::now();
    loop {
        // 1. Apply any lock-free software polite ducking update
        let desired_duck = shared.duck_db.load(Ordering::Acquire);
        if ctrl.duck_db() != desired_duck {
            ctrl.set_polite_duck_db(desired_duck);
        }

        // 2. Drain all pending transport commands immediately
        let mut drained = Vec::new();
        {
            let (lock, _) = &*mailbox;
            let Ok(mut mb) = lock.lock() else {
                break;
            };
            if mb.shutdown {
                break;
            }
            drained.extend(mb.queue.drain(..));
        }
        for cmd in drained {
            handle_media_cmd(&mut ctrl, cmd);
            next_deadline = Instant::now();
        }

        // 3. Pump one 20 ms 48 kHz stereo chunk (or smooth RMS decay when paused)
        let active_work = match ctrl.pump_chunk() {
            Ok(
                PumpOutcome::Rendered { .. }
                | PumpOutcome::TrackEnded {
                    advanced_to: Some(_),
                },
            ) => true,
            Ok(PumpOutcome::Silent { rms_level: Some(_) }) => true,
            Ok(
                PumpOutcome::Silent { rms_level: None }
                | PumpOutcome::TrackEnded { advanced_to: None },
            ) => false,
            Err(err) => {
                gl_warn!("GREENLIGHT_MEDIA_PUMP_ERR: {err}");
                false
            }
        };

        shared.publish(&mut ctrl);

        // 4. Pace next chunk or park on Condvar with 0% CPU until the next command arrives
        let (lock, cvar) = &*mailbox;
        let Ok(mut mb) = lock.lock() else {
            break;
        };
        if mb.shutdown {
            break;
        }
        if !mb.queue.is_empty() {
            continue;
        }
        if !active_work {
            let Ok(guard) = cvar.wait(mb) else {
                break;
            };
            mb = guard;
            if mb.shutdown {
                break;
            }
            next_deadline = Instant::now();
        } else if !pump_interval.is_zero() {
            next_deadline += pump_interval;
            let now = Instant::now();
            if now < next_deadline {
                let wait_dur = next_deadline - now;
                let _ = cvar.wait_timeout(mb, wait_dur);
            } else {
                // ALSA backpressure already paced us; realign deadline to prevent catch-up burst.
                next_deadline = now;
            }
        }
    }

    // Ensure sink is cleanly closed & reaped before thread exits
    ctrl.stop();
    shared.publish(&mut ctrl);
}

#[cfg(test)]
mod tests {
    use super::*;
    use greenlight_media::pcm::{PcmSource, StaticPcmSource};
    use greenlight_media::rms::RmsConfig;
    use greenlight_media::sink::MockAudioSink;
    use mzd_protocol::{AudioStream, HalCommand};
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::AtomicU64;

    static MEDIA_TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    #[test]
    fn transient_scan_error_retries_only_the_still_mounted_drive() {
        let entry = |name: &str| MountEntry {
            device: format!("/dev/{name}"),
            mount_point: PathBuf::from(format!("/media/{name}")),
            fs_type: "vfat".to_string(),
            read_only: true,
        };
        let a = entry("sda1");
        let b = entry("sdb1");
        let mut delta = MountDelta {
            mounted: vec![a.clone(), b.clone()],
            unmounted: Vec::new(),
            active: vec![a.clone(), b.clone()],
        };
        let (ready, failed) = scan_changes(&delta, &[], |drive| {
            if drive == &a {
                Err(io::ErrorKind::Interrupted.into())
            } else {
                Ok(Vec::new())
            }
        });
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, b);
        assert_eq!(failed, vec![a.clone()]);
        delta.mounted.clear();
        let (ready, remaining) = scan_changes(&delta, &failed, |_| Ok(Vec::new()));
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].0, a);
        assert!(remaining.is_empty());
        delta.active = vec![b];
        let (_, remaining) = scan_changes(&delta, &failed, |_| panic!("drive was removed"));
        assert!(remaining.is_empty());
    }

    #[test]
    fn usb_poll_is_nonblocking_and_consumes_each_update_once() {
        let updates = UsbUpdates::default();
        let mut lib = MediaLibrary::new();
        lib.set_tracks(vec![make_track(1, "River", 5000)]);
        updates.publish(usb_update(&lib, 1));
        let lock = updates.0.lock().unwrap();
        assert!(updates.take().is_none());
        drop(lock);
        let update = updates.take().unwrap();
        assert_eq!(update.state, UsbDriveState::Ready);
        assert_eq!(update.tracks[0].title, "River");
        assert_eq!(update.ui_tracks.len(), 1);
        assert!(updates.take().is_none());
    }

    #[test]
    fn unplug_supersedes_pending_usb_generation() {
        let updates = UsbUpdates::default();
        let mut lib = MediaLibrary::new();
        assert_eq!(usb_update(&lib, 1).state, UsbDriveState::MountedEmpty);
        lib.set_tracks(vec![make_track(1, "River", 5000)]);
        updates.publish(usb_update(&lib, 1));
        lib.clear();
        updates.publish(usb_update(&lib, 0));
        let update = updates.take().unwrap();
        assert_eq!(update.state, UsbDriveState::Unplugged);
        assert!(update.ui_tracks.is_empty() && update.tracks.is_empty());
    }

    struct SineTrackFactory;

    impl PcmSourceFactory for SineTrackFactory {
        fn open(&self, track: &TrackMetadata) -> io::Result<Box<dyn PcmSource>> {
            let freq = if track.title.contains("Two") {
                880.0
            } else {
                440.0
            };
            Ok(Box::new(StaticPcmSource::sine(
                48_000,
                track.duration_ms.max(2_000),
                freq,
                0.75,
            )))
        }
    }

    fn make_track(idx: usize, title: &str, duration_ms: u64) -> TrackMetadata {
        TrackMetadata {
            path: PathBuf::from(format!("/mnt/usb/0{idx}_{title}.wav")),
            file_name: format!("0{idx}_{title}.wav"),
            format: AudioFormat::Wav,
            title: title.into(),
            artist: "Test Artist".into(),
            album: "Test Album".into(),
            track_number: Some(idx as u16),
            year: Some(2026),
            sample_rate_hz: 48_000,
            channels: 2,
            bits_per_sample: 16,
            bitrate_kbps: Some(1536),
            duration_ms,
            format_badge: "16-BIT · WAV".into(),
        }
    }

    fn wait_until(timeout_ms: u64, mut cond: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            thread::sleep(Duration::from_millis(2));
        }
        cond()
    }

    fn write_minimal_wav(path: &Path, frames: usize) {
        let sample_rate = 48_000u32;
        let channels = 2u16;
        let bits = 16u16;
        let data_bytes = (frames * usize::from(channels) * 2) as u32;
        let mut out = Vec::with_capacity(44 + data_bytes as usize);
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&(36 + data_bytes).to_le_bytes());
        out.extend_from_slice(b"WAVE");
        out.extend_from_slice(b"fmt ");
        out.extend_from_slice(&16u32.to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes());
        out.extend_from_slice(&channels.to_le_bytes());
        out.extend_from_slice(&sample_rate.to_le_bytes());
        out.extend_from_slice(&(sample_rate * 4).to_le_bytes());
        out.extend_from_slice(&4u16.to_le_bytes());
        out.extend_from_slice(&bits.to_le_bytes());
        out.extend_from_slice(b"data");
        out.extend_from_slice(&data_bytes.to_le_bytes());
        for i in 0..frames {
            let s = ((i as f64 * 440.0 * std::f64::consts::TAU / 48_000.0).sin() * 20_000.0) as i16;
            out.extend_from_slice(&s.to_le_bytes());
            out.extend_from_slice(&s.to_le_bytes());
        }
        std::fs::write(path, out).unwrap();
    }

    #[test]
    fn usb_player_streams_pcm_emits_live_silk_rms_and_yields_cleanly_to_carplay() {
        let ctrl = PlaybackController::new(
            MockAudioSink::default(),
            SineTrackFactory,
            RmsConfig::default(),
        );
        let mut player = UsbAudioPlayer::with_controller(ctrl, Duration::from_millis(2));
        player.load_tracks(vec![
            make_track(1, "Track One", 20_000),
            make_track(2, "Track Two", 20_000),
        ]);
        player.play_index(0);

        assert!(
            wait_until(500, || player.is_playing()
                && player.live_rms().is_some_and(|r| r > 0.1 && r <= 1.0)),
            "expected live playback and Silk-Wave RMS > 0.1"
        );
        let (playing, _prog) = player.poll();
        assert!(playing);

        // Drain initial RequestFocus(Media) command
        let initial_cmds = player.drain_hal_commands();
        assert!(initial_cmds.contains(&HalCommand::SetAudioFocus {
            stream: AudioStream::Media,
            active: true,
        }));

        // Switch tracks via production play_index() and apply software polite ducking
        player.play_index(1);
        player.set_polite_duck_db(12);
        assert!(wait_until(500, || player.is_playing()
            && player.live_rms().is_some_and(|r| r > 0.01 && r <= 1.0)));

        // Yield cleanly to CarPlay -> pauses playback, clears RMS, NEVER emits ReleaseFocus(Media)!
        player.drain_hal_commands();
        player.yield_to_projection();
        assert!(wait_until(500, || !player.is_playing() && player.live_rms().is_none()));
        thread::sleep(Duration::from_millis(20));
        let post_yield_cmds = player.drain_hal_commands();
        assert!(
            !post_yield_cmds.contains(&HalCommand::SetAudioFocus {
                stream: AudioStream::Media,
                active: false,
            }),
            "yield_to_projection must never kill CarPlay focus: {post_yield_cmds:?}"
        );
    }

    #[test]
    fn transient_focus_pause_and_resume_preserves_exact_track_position() {
        let ctrl = PlaybackController::new(
            MockAudioSink::default(),
            SineTrackFactory,
            RmsConfig::default(),
        );
        let mut player = UsbAudioPlayer::with_controller(ctrl, Duration::from_millis(2));
        player.load_tracks(vec![make_track(1, "Roadtrip", 2_000)]);
        player.play_index(0);
        assert!(wait_until(500, || {
            let (playing, prog) = player.poll();
            playing && prog >= 0.35
        }));

        // HFP call / Siri interrupts -> pauses cleanly
        player.on_transient_focus_lost();
        assert!(wait_until(500, || !player.is_playing()));
        let (_, paused_prog) = player.poll();
        assert!(
            paused_prog >= 0.35,
            "paused progress must be preserved: {paused_prog}"
        );

        // Call ends -> resumes automatically from preserved position (immediate check rules out reset-to-0!)
        player.on_transient_focus_regained();
        assert!(wait_until(500, || player.is_playing()));
        let (_, resumed_prog) = player.poll();
        assert!(
            resumed_prog >= paused_prog,
            "resumed progress must not reset to 0: resumed={resumed_prog}, paused={paused_prog}"
        );
        assert!(wait_until(500, || {
            let (playing, prog) = player.poll();
            playing && prog > resumed_prog
        }));
    }

    #[test]
    fn real_wav_scanner_and_builtin_decoder_play_safely_and_reject_symlinks() {
        let seq = MEDIA_TEST_SEQ.fetch_add(1, Ordering::Relaxed);
        let root =
            std::env::temp_dir().join(format!("gl_daemon_media_test_{}_{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();

        let wav_path = root.join("01_test_tone.wav");
        write_minimal_wav(&wav_path, 48_000); // 1.0 s 48 kHz stereo 440 Hz tone
        #[cfg(unix)]
        {
            let link_path = root.join("02_evil_link.wav");
            std::os::unix::fs::symlink(&wav_path, &link_path).unwrap();
        }

        let cfg = ScannerConfig::for_test_root(&root);
        let mut lib = MediaLibrary::new();
        if let Ok(report) = scan_mount_root(&root, &cfg) {
            lib.upsert_mount(root.clone(), report.tracks);
        }
        let tracks = lib.tracks().to_vec();
        assert_eq!(
            tracks.len(),
            1,
            "symlink must be rejected; only real WAV indexed"
        );
        assert_eq!(tracks[0].format, AudioFormat::Wav);
        assert_eq!(tracks[0].sample_rate_hz, 48_000);

        let ctrl = PlaybackController::with_builtin_wav_config(MockAudioSink::default(), cfg);
        let mut player = UsbAudioPlayer::with_controller(ctrl, Duration::from_millis(2));
        player.load_tracks(tracks);
        player.play_index(0);

        assert!(
            wait_until(500, || player.is_playing()
                && player.live_rms().is_some_and(|r| r > 0.05)),
            "real WAV file must decode via BuiltinWavDecoder and emit Silk-Wave RMS"
        );
        player.stop();
        assert!(wait_until(500, || !player.is_playing()));

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn mailbox_eviction_preserves_load_tracks_and_preemption_under_transport_burst() {
        let mut mb = MediaMailbox {
            queue: VecDeque::with_capacity(MAX_PENDING_MEDIA_CMDS),
            shutdown: false,
        };
        mb.push(MediaCmd::LoadTracks(vec![make_track(1, "Alpha", 10_000)]));
        mb.push(MediaCmd::YieldToProjection);

        // Flood with more than MAX_PENDING_MEDIA_CMDS transport commands before worker wakes
        for i in 0..(MAX_PENDING_MEDIA_CMDS + 40) {
            mb.push(MediaCmd::PlayIndex(i));
        }

        assert_eq!(mb.queue.len(), MAX_PENDING_MEDIA_CMDS);
        assert!(
            matches!(mb.queue.front(), Some(MediaCmd::LoadTracks(v)) if v.len() == 1 && v[0].title == "Alpha"),
            "LoadTracks must never be evicted by transport bursts"
        );
        assert!(
            matches!(mb.queue.get(1), Some(MediaCmd::YieldToProjection)),
            "queued preemption must never be evicted by transport bursts"
        );
        // Most recent PlayIndex is retained at the tail
        assert!(matches!(
            mb.queue.back(),
            Some(MediaCmd::PlayIndex(idx)) if *idx == MAX_PENDING_MEDIA_CMDS + 39
        ));

        // A newer LoadTracks coalesces the stale one while keeping YieldToProjection intact
        mb.push(MediaCmd::LoadTracks(vec![make_track(2, "Beta", 12_000)]));
        assert_eq!(mb.queue.len(), MAX_PENDING_MEDIA_CMDS);
        assert_eq!(
            mb.queue
                .iter()
                .filter(|c| matches!(c, MediaCmd::LoadTracks(_)))
                .count(),
            1
        );
        assert!(
            mb.queue
                .iter()
                .any(|c| matches!(c, MediaCmd::YieldToProjection))
        );
        assert!(matches!(
            mb.queue.back(),
            Some(MediaCmd::LoadTracks(v)) if v.len() == 1 && v[0].title == "Beta"
        ));

        // Stop preemption clears stale transport/prior preemptions while preserving latest LoadTracks
        mb.push(MediaCmd::Stop);
        assert_eq!(mb.queue.len(), 2);
        assert!(matches!(mb.queue.front(), Some(MediaCmd::LoadTracks(_))));
        assert!(matches!(mb.queue.back(), Some(MediaCmd::Stop)));
    }
}
