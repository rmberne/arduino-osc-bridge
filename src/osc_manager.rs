use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rosc::{OscBundle, OscMessage, OscPacket, OscType};
use serde::{Deserialize, Serialize};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

pub const REAPER_ADDR: &str = "127.0.0.1:8000";
pub const FEEDBACK_ADDR: &str = "127.0.0.1:9000";

const ACTION_PLAY_STOP: &str = "/action/40044";
const ACTION_TOGGLE_MUTE: &str = "/action/6";
const ACTION_NEXT_TAB: &str = "/action/40861";
const ACTION_PREV_TAB: &str = "/action/40862";
const ADDR_TEMPO: &str = "/tempo/raw";
const ADDR_PLAY: &str = "/play";
const ADDR_STOP: &str = "/stop";
const ADDR_PROJECT_NAME: &str = "/project/name";
/// Open project tabs and the active tab index as a JSON string, sent by
/// `send_project_name.lua` (`{"tabs":[...],"active":0}`).
const ADDR_PROJECT_TABS: &str = "/project/tabs";
const ADDR_TITLE: &str = "/title";
/// Full project track list as a JSON string, sent by the
/// `send_project_tracks.lua` ReaScript (Reaper's OSC surface lacks routing,
/// color and folder info, and is limited to [`TRACK_COUNT`] tracks).
const ADDR_PROJECT_TRACKS: &str = "/project/tracks";
/// Sent by `send_project_tracks.lua` when its script instance ends, which
/// includes REAPER quitting.
const ADDR_REAPER_QUIT: &str = "/reaper/quit";

/// REAPER is considered gone after this long without any OSC from it.
/// `send_project_tracks.lua` re-sends its track list every 5 s, so this
/// tolerates a couple of missed heartbeats.
pub const REAPER_TIMEOUT: Duration = Duration::from_secs(12);
/// How often the inbound task checks for [`REAPER_TIMEOUT`].
const LIVENESS_CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// Sets how many tracks the OSC surface reports at once (its bank size),
/// overriding `DEVICE_TRACK_COUNT` from the pattern config.
const ADDR_DEVICE_TRACK_COUNT: &str = "/device/track/count";
/// Selects the surface's track bank (1-based).
const ADDR_DEVICE_TRACK_BANK_SELECT: &str = "/device/track/bank/select";
/// "Control surface: Refresh all surfaces": makes Reaper re-send its full
/// feedback state (track names, volumes, tempo, ...).
const ACTION_REFRESH_SURFACES: &str = "/action/41743";

/// Number of tracks the bridge asks Reaper's OSC surface to report at once
/// (`/device/track/count`, sent with every refresh). With bank 1 selected,
/// slot `N` in `/track/N/...` is project track `N`, so the whole mixer is
/// visible without bank switching; the web UI pages through it instead.
pub const TRACK_COUNT: usize = 64;

pub type PlayState = Arc<AtomicBool>;

pub fn new_play_state() -> PlayState {
    Arc::new(AtomicBool::new(false))
}

/// Domain-level transport event derived from Reaper's `/play` and `/stop`
/// feedback. This is intentionally hardware-agnostic: `osc_manager` knows
/// nothing about serial bytes, Arduinos, or any other downstream protocol.
/// It's up to consumers (e.g. [`crate::arduino_manager`]) to translate this
/// into whatever wire format their hardware expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportState {
    Playing,
    Stopped,
}

/// Whether REAPER is reachable and has a project open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReaperStatus {
    /// No OSC from REAPER yet, it quit, or it went silent for
    /// [`REAPER_TIMEOUT`].
    #[default]
    Offline,
    /// REAPER is running but no project is open.
    NoProject,
    Ready,
}

/// Maps Reaper's current project tab information
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectState {
    pub name: String,
    pub tabs: Vec<String>,
    pub active_tab: Option<usize>,
    pub bpm: f32,
    pub is_playing: bool,
    pub reaper: ReaperStatus,
}

impl Default for ProjectState {
    fn default() -> Self {
        Self {
            name: "Untitled Project".to_string(),
            tabs: Vec::new(),
            active_tab: None,
            bpm: 120.0,
            is_playing: false,
            reaper: ReaperStatus::Offline,
        }
    }
}

/// One slot of Reaper's mixer, as reported by `/track/@/...` feedback.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TrackState {
    /// Track name (`/track/@/name`). Empty when the slot has no track.
    pub name: String,
    /// Absolute track number as a string (`/track/@/number/str`).
    pub number: String,
    /// Normalized fader position in `0.0..=1.0` (`/track/@/volume`).
    pub volume: f32,
    /// Human-readable volume, e.g. `"-3.20dB"` (`/track/@/volume/str`).
    pub volume_str: String,
    /// `/track/@/mute`.
    pub muted: bool,
    /// `/track/@/solo`.
    pub soloed: bool,
    /// Peak meter level as a normalized meter position in `0.0..=1.0`
    /// (`/track/@/vu`). REAPER's OSC surface has no loudness (LUFS) feedback.
    pub vu: f32,
}

/// The first [`TRACK_COUNT`] tracks of the project, indexed by slot
/// (0-based, i.e. track number - 1).
#[derive(Debug, Clone, PartialEq)]
pub struct MixerState {
    /// Always [`TRACK_COUNT`] entries.
    pub tracks: Vec<TrackState>,
    /// Number of tracks in the project, from `send_project_tracks.lua`.
    /// REAPER reports slots past the last track as placeholder tracks
    /// ("Track 25", -inf), indistinguishable from real unnamed tracks, so
    /// only the first `track_count` slots are real. `None` until known.
    pub track_count: Option<usize>,
}

impl Default for MixerState {
    fn default() -> Self {
        Self {
            tracks: vec![TrackState::default(); TRACK_COUNT],
            track_count: None,
        }
    }
}

/// A hardware output a track is routed to (1-based first channel).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HardwareOutput {
    pub first: u32,
    pub count: u32,
}

/// One track of the project, as reported by `send_project_tracks.lua`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectTrack {
    /// Absolute 1-based track number.
    pub number: u32,
    pub name: String,
    /// Folder nesting depth (0 = top level).
    pub depth: u32,
    pub is_folder: bool,
    /// Custom track color as `#rrggbb`, if set.
    pub color: Option<String>,
    pub muted: bool,
    /// Fader volume in dB; `None` means -inf.
    pub volume_db: Option<f32>,
    /// Whether the track feeds its parent / the master.
    pub main_send: bool,
    pub outputs: Vec<HardwareOutput>,
}

/// Payload of `/project/tabs`.
#[derive(Debug, Deserialize)]
struct ProjectTabsPayload {
    tabs: Vec<String>,
    active: Option<usize>,
}

/// Payload of `/project/tracks`.
#[derive(Debug, Deserialize)]
struct ProjectTracksPayload {
    /// `false` when REAPER shows an empty, never-saved project (e.g. after
    /// closing the last project tab).
    project_open: bool,
    tracks: Vec<ProjectTrack>,
}

/// The full track list of the current project. `tracks` is `None` until
/// the first list is received.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct TrackList {
    pub tracks: Option<Vec<ProjectTrack>>,
}

/// Mixer control requests coming from the web UI, to be relayed to Reaper.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum MixerCommand {
    /// Make sure Reaper reports tracks 1..=[`TRACK_COUNT`], then ask it to
    /// re-send its full feedback state.
    Refresh,
    /// Set the fader of slot `slot` (1-based) to a normalized value.
    SetVolume { slot: usize, value: f32 },
    /// Mute or unmute slot `slot` (1-based).
    SetMute { slot: usize, muted: bool },
    /// Solo or unsolo slot `slot` (1-based).
    SetSolo { slot: usize, soloed: bool },
    /// Switch project tabs by a signed offset (`> 0` = next tab, `< 0` = previous tab).
    SwitchTab { steps: isize },
}

impl MixerCommand {
    /// The OSC packet to send to Reaper. Multi-message commands (`Refresh`,
    /// multi-step `SwitchTab`) are bundles so their messages arrive together
    /// and in order.
    pub fn to_packet(self) -> OscPacket {
        let (addr, args) = match self {
            MixerCommand::Refresh => {
                return OscPacket::Bundle(OscBundle {
                    timetag: (0, 1).into(), // "immediately"
                    content: [
                        (ADDR_DEVICE_TRACK_COUNT, OscType::Int(TRACK_COUNT as i32)),
                        (ADDR_DEVICE_TRACK_BANK_SELECT, OscType::Int(1)),
                        (ACTION_REFRESH_SURFACES, OscType::Float(1.0)),
                    ]
                    .into_iter()
                    .map(|(addr, arg)| {
                        OscPacket::Message(OscMessage {
                            addr: addr.to_string(),
                            args: vec![arg],
                        })
                    })
                    .collect(),
                });
            }
            MixerCommand::SetVolume { slot, value } => (
                format!("/track/{slot}/volume"),
                vec![OscType::Float(value.clamp(0.0, 1.0))],
            ),
            MixerCommand::SetMute { slot, muted } => (
                format!("/track/{slot}/mute"),
                vec![OscType::Float(if muted { 1.0 } else { 0.0 })],
            ),
            MixerCommand::SetSolo { slot, soloed } => (
                format!("/track/{slot}/solo"),
                vec![OscType::Float(if soloed { 1.0 } else { 0.0 })],
            ),
            MixerCommand::SwitchTab { steps } => {
                let addr = if steps >= 0 {
                    ACTION_NEXT_TAB
                } else {
                    ACTION_PREV_TAB
                };
                let count = steps.unsigned_abs();
                let make_msg = || OscMessage {
                    addr: addr.to_string(),
                    args: vec![OscType::Float(1.0)],
                };
                if count == 1 {
                    return OscPacket::Message(make_msg());
                }
                return OscPacket::Bundle(OscBundle {
                    timetag: (0, 1).into(), // "immediately"
                    content: (0..count).map(|_| OscPacket::Message(make_msg())).collect(),
                });
            }
        };
        OscPacket::Message(OscMessage { addr, args })
    }
}

/// A piece of per-track feedback, parsed from a `/track/<slot>/<field>`
/// address. `slot` is 0-based.
#[derive(Debug, Clone, PartialEq)]
enum TrackUpdate {
    Name(usize, String),
    Number(usize, String),
    Volume(usize, f32),
    VolumeStr(usize, String),
    Mute(usize, bool),
    Solo(usize, bool),
    Vu(usize, f32),
}

fn parse_track_update(msg: &OscMessage) -> Option<TrackUpdate> {
    let rest = msg.addr.strip_prefix("/track/")?;
    let (slot, field) = rest.split_once('/')?;
    let slot: usize = slot.parse().ok()?;
    if !(1..=TRACK_COUNT).contains(&slot) {
        return None;
    }
    let slot = slot - 1;
    let arg = msg.args.first()?;
    match (field, arg) {
        ("name", OscType::String(s)) => Some(TrackUpdate::Name(slot, s.clone())),
        ("number/str", OscType::String(s)) => Some(TrackUpdate::Number(slot, s.clone())),
        ("volume/str", OscType::String(s)) => Some(TrackUpdate::VolumeStr(slot, s.clone())),
        ("volume", OscType::Float(v)) if v.is_finite() => {
            Some(TrackUpdate::Volume(slot, v.clamp(0.0, 1.0)))
        }
        ("vu", OscType::Float(v)) if v.is_finite() => {
            Some(TrackUpdate::Vu(slot, v.clamp(0.0, 1.0)))
        }
        ("mute", arg) => osc_bool(arg).map(|b| TrackUpdate::Mute(slot, b)),
        ("solo", arg) => osc_bool(arg).map(|b| TrackUpdate::Solo(slot, b)),
        _ => None,
    }
}

/// Reads a REAPER binary (`b`) feedback value: any positive number is on.
fn osc_bool(arg: &OscType) -> Option<bool> {
    match *arg {
        OscType::Float(v) if v.is_finite() => Some(v > 0.0),
        OscType::Int(v) => Some(v > 0),
        OscType::Bool(b) => Some(b),
        _ => None,
    }
}

fn apply_track_update(state: &mut MixerState, update: TrackUpdate) -> bool {
    fn set<T: PartialEq>(field: &mut T, value: T) -> bool {
        if *field == value {
            false
        } else {
            *field = value;
            true
        }
    }
    match update {
        TrackUpdate::Name(i, v) => set(&mut state.tracks[i].name, v),
        TrackUpdate::Number(i, v) => set(&mut state.tracks[i].number, v),
        TrackUpdate::Volume(i, v) => set(&mut state.tracks[i].volume, v),
        TrackUpdate::VolumeStr(i, v) => set(&mut state.tracks[i].volume_str, v),
        TrackUpdate::Mute(i, v) => set(&mut state.tracks[i].muted, v),
        TrackUpdate::Solo(i, v) => set(&mut state.tracks[i].soloed, v),
        TrackUpdate::Vu(i, v) => set(&mut state.tracks[i].vu, v),
    }
}

/// Maps a single-character Arduino command to the OSC address(es) and
/// arguments that should be sent to Reaper.
///
/// Transport state (play/stop) is no longer tracked optimistically here:
/// `'s'` always triggers Reaper's play/stop toggle action and the actual
/// transport state is learned back from Reaper's `/play` and `/stop`
/// feedback (see [`run_inbound`]).
pub fn command_to_osc(command: char) -> Vec<(&'static str, Vec<OscType>)> {
    match command {
        's' => vec![(ACTION_PLAY_STOP, vec![OscType::Float(1.0)])],
        'm' => vec![(ACTION_TOGGLE_MUTE, vec![OscType::Float(1.0)])],
        'n' => vec![(ACTION_NEXT_TAB, vec![OscType::Float(1.0)])],
        'p' => vec![(ACTION_PREV_TAB, vec![OscType::Float(1.0)])],
        _ => vec![],
    }
}

pub fn build_osc_packets(command: char) -> Vec<OscPacket> {
    command_to_osc(command)
        .into_iter()
        .map(|(addr, args)| {
            OscPacket::Message(OscMessage {
                addr: addr.to_string(),
                args,
            })
        })
        .collect()
}

pub fn extract_tempo(msg: &OscMessage) -> Option<f32> {
    if msg.addr != ADDR_TEMPO {
        return None;
    }
    msg.args
        .first()
        .cloned()
        .and_then(OscType::float)
        .filter(|bpm| bpm.is_finite() && *bpm > 0.0)
}

pub fn beat_interval_ms(bpm: f32) -> f32 {
    60_000.0 / bpm
}

/// Returns `true` if `msg` carries a float argument greater than `0.0`,
/// which is how Reaper signals a "triggered" boolean-style OSC message.
fn is_positive_trigger(msg: &OscMessage) -> bool {
    msg.args
        .first()
        .cloned()
        .and_then(OscType::float)
        .map(|value| value > 0.0)
        .unwrap_or(false)
}

pub async fn run_outbound(
    mut rx: mpsc::Receiver<char>,
    target_addr: SocketAddr,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    info!(target = %target_addr, "OSC outbound socket ready");

    loop {
        tokio::select! {
            maybe_command = rx.recv() => {
                let Some(command) = maybe_command else {
                    info!("Command channel closed, stopping OSC outbound task");
                    break;
                };
                send_command(&socket, target_addr, command).await;
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    info!("Shutdown signal received, stopping OSC outbound task");
                    break;
                }
            }
        }
    }

    Ok(())
}

async fn send_command(socket: &UdpSocket, target_addr: SocketAddr, command: char) {
    let packets = build_osc_packets(command);
    if packets.is_empty() {
        warn!(command = %command, "Received unmapped Arduino command, ignoring");
        return;
    }

    for packet in packets {
        if send_packet(socket, target_addr, &packet).await {
            debug!(command = %command, target = %target_addr, "Forwarded command to Reaper");
        }
    }
}

/// Encodes and sends `packet`, logging failures. Returns `true` on success.
async fn send_packet(socket: &UdpSocket, target_addr: SocketAddr, packet: &OscPacket) -> bool {
    match rosc::encoder::encode(packet) {
        Ok(buf) => match socket.send_to(&buf, target_addr).await {
            Ok(_) => true,
            Err(e) => {
                error!(error = %e, "Failed to send OSC packet to Reaper");
                false
            }
        },
        Err(e) => {
            error!(error = ?e, "Failed to encode OSC packet");
            false
        }
    }
}

/// Relays [`MixerCommand`]s (from the web UI) to Reaper as OSC messages.
pub async fn run_mixer_outbound(
    mut rx: mpsc::Receiver<MixerCommand>,
    target_addr: SocketAddr,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let socket = UdpSocket::bind("0.0.0.0:0").await?;
    info!(target = %target_addr, "OSC mixer outbound socket ready");

    loop {
        tokio::select! {
            maybe_command = rx.recv() => {
                let Some(command) = maybe_command else {
                    info!("Mixer command channel closed, stopping OSC mixer outbound task");
                    break;
                };
                if matches!(command, MixerCommand::SwitchTab { steps: 0 }) {
                    continue;
                }
                let packet = command.to_packet();
                if send_packet(&socket, target_addr, &packet).await {
                    debug!(?command, target = %target_addr, "Forwarded mixer command to Reaper");
                }
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    info!("Shutdown signal received, stopping OSC mixer outbound task");
                    break;
                }
            }
        }
    }

    Ok(())
}

/// Listens for OSC feedback from Reaper and reacts to it:
/// - `/tempo/raw` updates the displayed BPM and logs the beat interval.
/// - `/project/name` and `/title` update the displayed project name.
/// - `/project/tabs` (JSON string) replaces the list of open project tabs,
///   highlights the active tab, and syncs the displayed project name.
/// - `/play` (with a positive float arg) marks the transport as playing and
///   emits [`TransportState::Playing`] on `state_tx` and updates display state.
/// - `/stop` (with a positive float arg) marks the transport as stopped and
///   emits [`TransportState::Stopped`] on `state_tx` and updates display state.
///
/// - `/track/<slot>/{name,number/str,volume,volume/str,mute,solo,vu}` update the
///   [`MixerState`].
/// - `/project/tracks` (JSON string) replaces the project's [`TrackList`].
///
/// `state_tx` carries domain-level events only; this module has no notion
/// of how (or whether) those events get relayed to any hardware.
pub async fn run_inbound(
    listen_addr: SocketAddr,
    reaper_addr: SocketAddr,
    outputs: FeedbackOutputs,
    shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    run_inbound_with_timeout(listen_addr, reaper_addr, outputs, REAPER_TIMEOUT, shutdown).await
}

/// Owned versions of everything REAPER feedback updates.
pub struct FeedbackOutputs {
    pub play_state: PlayState,
    pub state_tx: mpsc::Sender<TransportState>,
    pub display_tx: watch::Sender<ProjectState>,
    pub mixer_tx: watch::Sender<MixerState>,
    pub tracks_tx: watch::Sender<TrackList>,
}

async fn run_inbound_with_timeout(
    listen_addr: SocketAddr,
    reaper_addr: SocketAddr,
    outputs: FeedbackOutputs,
    reaper_timeout: Duration,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let FeedbackOutputs {
        play_state,
        state_tx,
        display_tx,
        mixer_tx,
        tracks_tx,
    } = outputs;
    let socket = UdpSocket::bind(listen_addr).await?;
    info!(addr = %listen_addr, "Listening for OSC feedback from Reaper");

    let sinks = FeedbackSinks {
        play_state: &play_state,
        state_tx: &state_tx,
        display_tx: &display_tx,
        mixer_tx: &mixer_tx,
        tracks_tx: &tracks_tx,
    };
    // Full refreshes produce large bundles; size for the max UDP payload.
    let mut buf = vec![0u8; 65_536];
    let mut last_packet = tokio::time::Instant::now();
    let mut liveness = tokio::time::interval(LIVENESS_CHECK_INTERVAL.min(reaper_timeout / 4));
    liveness.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            result = socket.recv_from(&mut buf) => {
                let (size, src) = result?;
                debug!(bytes = size, from = %src, "Received UDP packet");
                match rosc::decoder::decode_udp(&buf[..size]) {
                    Ok((_, packet)) => {
                        last_packet = tokio::time::Instant::now();
                        if !contains_address(&packet, ADDR_REAPER_QUIT) && mark_alive(&sinks) {
                            // Repopulate tempo, transport and mixer state.
                            request_refresh(&socket, reaper_addr).await;
                        }
                        handle_packet(packet, &sinks).await;
                    }
                    Err(e) => warn!(error = ?e, "Failed to decode OSC packet from Reaper"),
                }
            }
            _ = liveness.tick() => {
                if last_packet.elapsed() >= reaper_timeout
                    && sinks.display_tx.borrow().reaper != ReaperStatus::Offline
                {
                    warn!(timeout = ?reaper_timeout, "No OSC from REAPER, marking it offline");
                    set_reaper_status(ReaperStatus::Offline, &sinks).await;
                }
            }
            result = shutdown.changed() => {
                if result.is_err() || *shutdown.borrow() {
                    info!("Shutdown signal received, stopping OSC inbound task");
                    break;
                }
            }
        }
    }

    Ok(())
}

/// Returns `true` if `packet` (or any message nested in it) targets `addr`.
fn contains_address(packet: &OscPacket, addr: &str) -> bool {
    match packet {
        OscPacket::Message(msg) => msg.addr == addr,
        OscPacket::Bundle(bundle) => bundle.content.iter().any(|p| contains_address(p, addr)),
    }
}

/// Called for every packet from REAPER. Returns `true` if REAPER just came
/// back online, in which case the caller should request a full refresh.
pub(crate) fn mark_alive(sinks: &FeedbackSinks<'_>) -> bool {
    let came_online = sinks.display_tx.send_if_modified(|state| {
        if state.reaper == ReaperStatus::Offline {
            // Assume a project until send_project_tracks.lua says otherwise.
            state.reaper = ReaperStatus::Ready;
            true
        } else {
            false
        }
    });
    if came_online {
        info!("REAPER is online");
    }
    came_online
}

async fn request_refresh(socket: &UdpSocket, reaper_addr: SocketAddr) {
    let packet = MixerCommand::Refresh.to_packet();
    if send_packet(socket, reaper_addr, &packet).await {
        debug!("Requested a full state refresh from REAPER");
    }
}

/// Updates [`ReaperStatus`]. Leaving [`ReaperStatus::Ready`] clears all
/// project-derived state so no view keeps showing stale data, and stops the
/// transport so hardware doesn't stay in "playing".
pub(crate) async fn set_reaper_status(status: ReaperStatus, sinks: &FeedbackSinks<'_>) {
    let previous = sinks.display_tx.borrow().reaper;
    if previous == status {
        return;
    }
    info!(?previous, ?status, "REAPER status changed");

    if status == ReaperStatus::Ready {
        sinks.display_tx.send_modify(|state| state.reaper = status);
        return;
    }

    let was_playing = sinks.display_tx.borrow().is_playing;
    sinks.display_tx.send_replace(ProjectState {
        reaper: status,
        ..ProjectState::default()
    });
    sinks.mixer_tx.send_replace(MixerState::default());
    sinks.tracks_tx.send_replace(TrackList::default());
    sinks.play_state.store(false, Ordering::Relaxed);
    if was_playing {
        send_transport_state(sinks.state_tx, TransportState::Stopped).await;
    }
}

/// Everything Reaper feedback can update.
pub(crate) struct FeedbackSinks<'a> {
    pub play_state: &'a PlayState,
    pub state_tx: &'a mpsc::Sender<TransportState>,
    pub display_tx: &'a watch::Sender<ProjectState>,
    pub mixer_tx: &'a watch::Sender<MixerState>,
    pub tracks_tx: &'a watch::Sender<TrackList>,
}

fn handle_packet<'a>(
    packet: OscPacket,
    sinks: &'a FeedbackSinks<'a>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        match packet {
            OscPacket::Message(msg) => handle_message(msg, sinks).await,
            OscPacket::Bundle(bundle) => {
                for nested in bundle.content {
                    handle_packet(nested, sinks).await;
                }
            }
        }
    })
}

pub(crate) async fn handle_message(msg: OscMessage, sinks: &FeedbackSinks<'_>) {
    let FeedbackSinks {
        play_state,
        state_tx,
        display_tx,
        mixer_tx,
        tracks_tx,
    } = sinks;

    if let Some(update) = parse_track_update(&msg) {
        // Only notify SSE subscribers when something actually changed.
        mixer_tx.send_if_modified(|state| apply_track_update(state, update));
        return;
    }

    match msg.addr.as_str() {
        ADDR_TEMPO => match extract_tempo(&msg) {
            Some(bpm) => {
                let interval = beat_interval_ms(bpm);
                info!(
                    bpm,
                    beat_interval_ms = interval,
                    "Received tempo update from Reaper"
                );
                display_tx.send_modify(|state| state.bpm = bpm);
            }
            None => {
                warn!(addr = %msg.addr, "Received /tempo/raw message without a positive finite float")
            }
        },
        ADDR_PLAY if is_positive_trigger(&msg) => {
            play_state.store(true, Ordering::Relaxed);
            display_tx.send_modify(|state| state.is_playing = true);
            send_transport_state(state_tx, TransportState::Playing).await;
        }
        ADDR_STOP if is_positive_trigger(&msg) => {
            play_state.store(false, Ordering::Relaxed);
            display_tx.send_modify(|state| state.is_playing = false);
            send_transport_state(state_tx, TransportState::Stopped).await;
        }
        ADDR_PROJECT_NAME | ADDR_TITLE => {
            if let Some(OscType::String(name)) = msg.args.first() {
                display_tx.send_modify(|state| state.name.clone_from(name));
            }
        }
        ADDR_PROJECT_TABS => match msg.args.first() {
            Some(OscType::String(json)) => match serde_json::from_str::<ProjectTabsPayload>(json) {
                Ok(ProjectTabsPayload { tabs, active }) => {
                    let active_tab = active.filter(|&i| i < tabs.len());
                    let active_name = active_tab.and_then(|i| tabs.get(i)).cloned();
                    // The script re-sends periodically; only notify on change.
                    display_tx.send_if_modified(|state| {
                        let name_changed = active_name.as_deref().is_some_and(|n| state.name != n);
                        if state.tabs == tabs && state.active_tab == active_tab && !name_changed {
                            false
                        } else {
                            debug!(
                                count = tabs.len(),
                                active_tab = ?active_tab,
                                "Received project tabs"
                            );
                            if let Some(name) = active_name {
                                state.name = name;
                            }
                            state.tabs = tabs;
                            state.active_tab = active_tab;
                            true
                        }
                    });
                }
                Err(e) => warn!(error = %e, "Ignoring malformed /project/tabs payload"),
            },
            _ => warn!("Received /project/tabs message without a string payload"),
        },
        ADDR_REAPER_QUIT => set_reaper_status(ReaperStatus::Offline, sinks).await,
        ADDR_PROJECT_TRACKS => match msg.args.first() {
            Some(OscType::String(json)) => match serde_json::from_str::<ProjectTracksPayload>(json)
            {
                Ok(ProjectTracksPayload {
                    project_open,
                    tracks,
                }) => {
                    let status = if project_open {
                        ReaperStatus::Ready
                    } else {
                        ReaperStatus::NoProject
                    };
                    set_reaper_status(status, sinks).await;
                    let count = tracks.len();
                    mixer_tx.send_if_modified(|state| {
                        let changed = state.track_count != Some(count);
                        state.track_count = Some(count);
                        changed
                    });
                    // The script re-sends periodically; only notify on change.
                    tracks_tx.send_if_modified(|list| {
                        if list.tracks.as_ref() == Some(&tracks) {
                            false
                        } else {
                            debug!(count = tracks.len(), "Received project track list");
                            list.tracks = Some(tracks);
                            true
                        }
                    });
                }
                Err(e) => warn!(error = %e, "Ignoring malformed /project/tracks payload"),
            },
            _ => warn!("Received /project/tracks message without a string payload"),
        },
        _ => debug!(addr = %msg.addr, args = ?msg.args, "Received unhandled OSC message"),
    }
}

async fn send_transport_state(state_tx: &mpsc::Sender<TransportState>, state: TransportState) {
    if state_tx.send(state).await.is_err() {
        warn!(?state, "Transport state channel closed, dropping event");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rosc::{OscMessage, OscPacket, OscType};

    /// Feeds `msg` through [`handle_message`] with a throwaway mixer state.
    async fn feed_message(
        msg: OscMessage,
        play_state: &PlayState,
        state_tx: &mpsc::Sender<TransportState>,
        display_tx: &watch::Sender<ProjectState>,
    ) {
        let (mixer_tx, _) = watch::channel(MixerState::default());
        let (tracks_tx, _) = watch::channel(TrackList::default());
        let sinks = FeedbackSinks {
            play_state,
            state_tx,
            display_tx,
            mixer_tx: &mixer_tx,
            tracks_tx: &tracks_tx,
        };
        handle_message(msg, &sinks).await;
    }

    /// Feeds `packet` through [`handle_packet`] with a throwaway mixer state.
    async fn feed_packet(
        packet: OscPacket,
        play_state: &PlayState,
        state_tx: &mpsc::Sender<TransportState>,
        display_tx: &watch::Sender<ProjectState>,
    ) {
        let (mixer_tx, _) = watch::channel(MixerState::default());
        let (tracks_tx, _) = watch::channel(TrackList::default());
        let sinks = FeedbackSinks {
            play_state,
            state_tx,
            display_tx,
            mixer_tx: &mixer_tx,
            tracks_tx: &tracks_tx,
        };
        handle_packet(packet, &sinks).await;
    }

    fn msg(addr: &str, arg: OscType) -> OscMessage {
        OscMessage {
            addr: addr.to_string(),
            args: vec![arg],
        }
    }

    /// Unwraps a single-message packet.
    fn single(packet: OscPacket) -> OscMessage {
        match packet {
            OscPacket::Message(m) => m,
            other => panic!("expected a single message, got {other:?}"),
        }
    }

    /// The bundle `MixerCommand::Refresh` sends: 64-track bank, bank 1, refresh.
    fn refresh_messages() -> Vec<OscPacket> {
        vec![
            OscPacket::Message(msg("/device/track/count", OscType::Int(64))),
            OscPacket::Message(msg("/device/track/bank/select", OscType::Int(1))),
            OscPacket::Message(msg("/action/41743", OscType::Float(1.0))),
        ]
    }

    #[test]
    fn mixer_commands_map_to_reaper_osc() {
        match MixerCommand::Refresh.to_packet() {
            OscPacket::Bundle(bundle) => assert_eq!(bundle.content, refresh_messages()),
            other => panic!("refresh should be a bundle, got {other:?}"),
        }
        assert_eq!(
            single(
                MixerCommand::SetVolume {
                    slot: 3,
                    value: 0.5
                }
                .to_packet()
            ),
            msg("/track/3/volume", OscType::Float(0.5))
        );
        assert_eq!(
            single(
                MixerCommand::SetVolume {
                    slot: 64,
                    value: 0.5
                }
                .to_packet()
            ),
            msg("/track/64/volume", OscType::Float(0.5))
        );
    }

    #[test]
    fn set_volume_clamps_to_normalized_range() {
        let high = MixerCommand::SetVolume {
            slot: 1,
            value: 1.5,
        };
        assert_eq!(single(high.to_packet()).args, vec![OscType::Float(1.0)]);
        let low = MixerCommand::SetVolume {
            slot: 1,
            value: -0.2,
        };
        assert_eq!(single(low.to_packet()).args, vec![OscType::Float(0.0)]);
    }

    #[test]
    fn parses_track_feedback_for_all_slots() {
        assert_eq!(
            parse_track_update(&msg("/track/1/name", OscType::String("Kick".into()))),
            Some(TrackUpdate::Name(0, "Kick".into()))
        );
        assert_eq!(
            parse_track_update(&msg("/track/8/number/str", OscType::String("16".into()))),
            Some(TrackUpdate::Number(7, "16".into()))
        );
        assert_eq!(
            parse_track_update(&msg("/track/2/volume", OscType::Float(0.716))),
            Some(TrackUpdate::Volume(1, 0.716))
        );
        assert_eq!(
            parse_track_update(&msg(
                "/track/2/volume/str",
                OscType::String("-3.20dB".into())
            )),
            Some(TrackUpdate::VolumeStr(1, "-3.20dB".into()))
        );
        assert_eq!(
            parse_track_update(&msg("/track/64/name", OscType::String("Last".into()))),
            Some(TrackUpdate::Name(63, "Last".into()))
        );
    }

    #[test]
    fn parses_mute_solo_and_vu_feedback() {
        assert_eq!(
            parse_track_update(&msg("/track/1/mute", OscType::Float(1.0))),
            Some(TrackUpdate::Mute(0, true))
        );
        assert_eq!(
            parse_track_update(&msg("/track/2/mute", OscType::Int(0))),
            Some(TrackUpdate::Mute(1, false))
        );
        assert_eq!(
            parse_track_update(&msg("/track/8/solo", OscType::Float(1.0))),
            Some(TrackUpdate::Solo(7, true))
        );
        assert_eq!(
            parse_track_update(&msg("/track/3/vu", OscType::Float(0.42))),
            Some(TrackUpdate::Vu(2, 0.42))
        );
        assert_eq!(
            parse_track_update(&msg("/track/3/vu", OscType::Float(1.7))),
            Some(TrackUpdate::Vu(2, 1.0))
        );
    }

    #[test]
    fn mute_and_solo_commands_map_to_reaper_osc() {
        assert_eq!(
            single(
                MixerCommand::SetMute {
                    slot: 2,
                    muted: true
                }
                .to_packet()
            ),
            msg("/track/2/mute", OscType::Float(1.0))
        );
        assert_eq!(
            single(
                MixerCommand::SetMute {
                    slot: 2,
                    muted: false
                }
                .to_packet()
            ),
            msg("/track/2/mute", OscType::Float(0.0))
        );
        assert_eq!(
            single(
                MixerCommand::SetSolo {
                    slot: 8,
                    soloed: true
                }
                .to_packet()
            ),
            msg("/track/8/solo", OscType::Float(1.0))
        );
        assert_eq!(
            single(
                MixerCommand::SetSolo {
                    slot: 8,
                    soloed: false
                }
                .to_packet()
            ),
            msg("/track/8/solo", OscType::Float(0.0))
        );
    }

    #[test]
    fn ignores_unsupported_or_out_of_range_track_feedback() {
        for m in [
            msg("/track/0/name", OscType::String("x".into())),
            msg("/track/65/name", OscType::String("x".into())),
            msg("/track/name", OscType::String("x".into())),
            msg("/track/1/pan", OscType::Float(0.3)),
            msg("/track/1/vu", OscType::Float(f32::NAN)),
            msg("/track/1/mute", OscType::String("on".into())),
            msg("/track/1/volume", OscType::String("loud".into())),
            msg("/track/1/volume", OscType::Float(f32::NAN)),
            msg("/track/x/name", OscType::String("x".into())),
        ] {
            assert_eq!(parse_track_update(&m), None, "{}", m.addr);
        }
    }

    const TRACKS_JSON: &str = r##"{"project_open":true,"tracks":[
        {"number":1,"name":"_Drums","depth":0,"is_folder":true,"color":"#ff0000","muted":false,
         "volume_db":0.0,"main_send":true,"outputs":[]},
        {"number":2,"name":"Kick","depth":1,"is_folder":false,"color":null,"muted":true,
         "volume_db":null,"main_send":false,"outputs":[{"first":3,"count":2}]}
    ]}"##;

    /// Owns every sink so tests can build [`FeedbackSinks`] and inspect state.
    struct Harness {
        play_state: PlayState,
        state_tx: mpsc::Sender<TransportState>,
        state_rx: mpsc::Receiver<TransportState>,
        display_tx: watch::Sender<ProjectState>,
        mixer_tx: watch::Sender<MixerState>,
        tracks_tx: watch::Sender<TrackList>,
    }

    impl Harness {
        fn new(initial: ProjectState) -> Self {
            let (state_tx, state_rx) = mpsc::channel(4);
            Self {
                play_state: new_play_state(),
                state_tx,
                state_rx,
                display_tx: watch::channel(initial).0,
                mixer_tx: watch::channel(MixerState::default()).0,
                tracks_tx: watch::channel(TrackList::default()).0,
            }
        }

        fn sinks(&self) -> FeedbackSinks<'_> {
            FeedbackSinks {
                play_state: &self.play_state,
                state_tx: &self.state_tx,
                display_tx: &self.display_tx,
                mixer_tx: &self.mixer_tx,
                tracks_tx: &self.tracks_tx,
            }
        }

        /// A "ready" harness with REAPER playing and every view populated.
        async fn populated() -> Self {
            let h = Self::new(ProjectState {
                name: "Live Set".into(),
                tabs: vec!["Intro".into(), "Live Set".into()],
                active_tab: Some(1),
                bpm: 98.0,
                is_playing: true,
                reaper: ReaperStatus::Ready,
            });
            h.play_state.store(true, Ordering::Relaxed);
            h.mixer_tx.send_modify(|m| m.tracks[0].name = "Bass".into());
            handle_message(
                msg("/project/tracks", OscType::String(TRACKS_JSON.into())),
                &h.sinks(),
            )
            .await;
            assert!(h.tracks_tx.borrow().tracks.is_some());
            h
        }

        fn assert_cleared(&mut self, status: ReaperStatus) {
            assert_eq!(
                *self.display_tx.borrow(),
                ProjectState {
                    reaper: status,
                    ..ProjectState::default()
                }
            );
            assert_eq!(self.mixer_tx.borrow().tracks, MixerState::default().tracks);
            assert!(!self.play_state.load(Ordering::Relaxed));
            assert_eq!(self.state_rx.try_recv(), Ok(TransportState::Stopped));
        }
    }

    #[tokio::test]
    async fn reaper_quit_clears_all_state_and_stops_transport() {
        let mut h = Harness::populated().await;
        handle_message(msg("/reaper/quit", OscType::String("".into())), &h.sinks()).await;
        h.assert_cleared(ReaperStatus::Offline);
        assert_eq!(*h.tracks_tx.borrow(), TrackList::default());
    }

    #[tokio::test]
    async fn closed_project_clears_state_and_reports_no_project() {
        let mut h = Harness::populated().await;
        let payload = r#"{"project_open":false,"tracks":[]}"#;
        handle_message(
            msg("/project/tracks", OscType::String(payload.into())),
            &h.sinks(),
        )
        .await;
        h.assert_cleared(ReaperStatus::NoProject);
        assert_eq!(h.tracks_tx.borrow().tracks, Some(vec![]));
        assert_eq!(h.mixer_tx.borrow().track_count, Some(0));

        // Opening a project again makes REAPER ready.
        handle_message(
            msg("/project/tracks", OscType::String(TRACKS_JSON.into())),
            &h.sinks(),
        )
        .await;
        assert_eq!(h.display_tx.borrow().reaper, ReaperStatus::Ready);
    }

    #[tokio::test]
    async fn going_offline_while_stopped_emits_no_transport_event() {
        let mut h = Harness::new(ProjectState {
            reaper: ReaperStatus::Ready,
            ..ProjectState::default()
        });
        set_reaper_status(ReaperStatus::Offline, &h.sinks()).await;
        assert_eq!(h.display_tx.borrow().reaper, ReaperStatus::Offline);
        assert!(h.state_rx.try_recv().is_err());
    }

    #[test]
    fn first_packet_after_offline_marks_reaper_ready_once() {
        let h = Harness::new(ProjectState::default());
        assert!(
            mark_alive(&h.sinks()),
            "offline -> ready requests a refresh"
        );
        assert_eq!(h.display_tx.borrow().reaper, ReaperStatus::Ready);
        assert!(!mark_alive(&h.sinks()), "already ready");

        let h = Harness::new(ProjectState {
            reaper: ReaperStatus::NoProject,
            ..ProjectState::default()
        });
        assert!(
            !mark_alive(&h.sinks()),
            "packets don't imply an open project"
        );
        assert_eq!(h.display_tx.borrow().reaper, ReaperStatus::NoProject);
    }

    #[test]
    fn detects_quit_message_inside_bundles() {
        let bundle = OscPacket::Bundle(rosc::OscBundle {
            timetag: (0, 1).into(),
            content: vec![
                OscPacket::Message(msg("/tempo/raw", OscType::Float(120.0))),
                OscPacket::Message(msg("/reaper/quit", OscType::String("".into()))),
            ],
        });
        assert!(contains_address(&bundle, ADDR_REAPER_QUIT));
        assert!(!contains_address(
            &OscPacket::Message(msg("/play", OscType::Float(1.0))),
            ADDR_REAPER_QUIT
        ));
    }

    #[tokio::test]
    async fn inbound_task_goes_online_requests_refresh_and_times_out() {
        // Fake REAPER: receives the bridge's refresh request.
        let reaper = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let listen_addr: SocketAddr = {
            let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            probe.local_addr().unwrap()
        };
        let (state_tx, _state_rx) = mpsc::channel(4);
        let (display_tx, mut display_rx) = watch::channel(ProjectState::default());
        let (mixer_tx, _) = watch::channel(MixerState::default());
        let (tracks_tx, _) = watch::channel(TrackList::default());
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let timeout = Duration::from_millis(300);
        let task = tokio::spawn(run_inbound_with_timeout(
            listen_addr,
            reaper.local_addr().unwrap(),
            FeedbackOutputs {
                play_state: new_play_state(),
                state_tx,
                display_tx,
                mixer_tx,
                tracks_tx,
            },
            timeout,
            shutdown_rx,
        ));

        let packet = rosc::encoder::encode(&OscPacket::Message(msg(
            "/tempo/raw",
            OscType::Float(120.0),
        )))
        .unwrap();
        // The task may not be bound yet; retry until it answers.
        let mut buf = [0u8; 512];
        let size = loop {
            reaper.send_to(&packet, listen_addr).await.unwrap();
            if let Ok(Ok((size, _))) =
                tokio::time::timeout(Duration::from_millis(50), reaper.recv_from(&mut buf)).await
            {
                break size;
            }
        };
        let (_, refresh) = rosc::decoder::decode_udp(&buf[..size]).unwrap();
        match refresh {
            OscPacket::Bundle(bundle) => assert_eq!(bundle.content, refresh_messages()),
            other => panic!("expected the refresh bundle, got {other:?}"),
        }
        assert_eq!(display_rx.borrow_and_update().reaper, ReaperStatus::Ready);

        // Silence for longer than the timeout marks REAPER offline.
        tokio::time::timeout(timeout * 4, display_rx.changed())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(display_rx.borrow().reaper, ReaperStatus::Offline);

        shutdown_tx.send(true).unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn project_tracks_payload_replaces_track_list_only_when_changed() {
        let play_state = new_play_state();
        let (state_tx, _state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, _) = watch::channel(ProjectState::default());
        let (mixer_tx, mut mixer_rx) = watch::channel(MixerState::default());
        let (tracks_tx, mut tracks_rx) = watch::channel(TrackList::default());
        let sinks = FeedbackSinks {
            play_state: &play_state,
            state_tx: &state_tx,
            display_tx: &display_tx,
            mixer_tx: &mixer_tx,
            tracks_tx: &tracks_tx,
        };
        let payload = msg("/project/tracks", OscType::String(TRACKS_JSON.into()));

        tracks_rx.mark_unchanged();
        handle_message(payload.clone(), &sinks).await;
        assert!(tracks_rx.has_changed().unwrap());
        {
            let list = tracks_rx.borrow_and_update();
            let tracks = list.tracks.as_ref().unwrap();
            assert_eq!(tracks.len(), 2);
            assert_eq!(
                tracks[1],
                ProjectTrack {
                    number: 2,
                    name: "Kick".into(),
                    depth: 1,
                    is_folder: false,
                    color: None,
                    muted: true,
                    volume_db: None,
                    main_send: false,
                    outputs: vec![HardwareOutput { first: 3, count: 2 }],
                }
            );
        }

        // The mixer learns how many slots hold real tracks.
        assert_eq!(mixer_rx.borrow_and_update().track_count, Some(2));

        // Periodic re-sends of the same list must not wake SSE subscribers.
        handle_message(payload, &sinks).await;
        assert!(!tracks_rx.has_changed().unwrap());
        assert!(!mixer_rx.has_changed().unwrap());
    }

    #[tokio::test]
    async fn malformed_project_tracks_payload_keeps_last_list() {
        let play_state = new_play_state();
        let (state_tx, _state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, _) = watch::channel(ProjectState::default());
        let (mixer_tx, _) = watch::channel(MixerState::default());
        let (tracks_tx, tracks_rx) = watch::channel(TrackList::default());
        let sinks = FeedbackSinks {
            play_state: &play_state,
            state_tx: &state_tx,
            display_tx: &display_tx,
            mixer_tx: &mixer_tx,
            tracks_tx: &tracks_tx,
        };
        handle_message(
            msg("/project/tracks", OscType::String(TRACKS_JSON.into())),
            &sinks,
        )
        .await;
        let before = tracks_rx.borrow().clone();

        for bad in [
            msg("/project/tracks", OscType::String("not json".into())),
            msg(
                "/project/tracks",
                OscType::String(r#"[{"number":1}]"#.into()),
            ),
            msg("/project/tracks", OscType::Float(1.0)),
        ] {
            handle_message(bad, &sinks).await;
        }
        assert_eq!(*tracks_rx.borrow(), before);
    }

    #[tokio::test]
    async fn track_feedback_updates_mixer_state_only_when_changed() {
        let play_state = new_play_state();
        let (state_tx, _state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());
        let (mixer_tx, mut mixer_rx) = watch::channel(MixerState::default());
        let (tracks_tx, _) = watch::channel(TrackList::default());
        let sinks = FeedbackSinks {
            play_state: &play_state,
            state_tx: &state_tx,
            display_tx: &display_tx,
            mixer_tx: &mixer_tx,
            tracks_tx: &tracks_tx,
        };

        let bundle = OscPacket::Bundle(rosc::OscBundle {
            timetag: (0, 1).into(),
            content: vec![
                OscPacket::Message(msg("/track/1/name", OscType::String("Vox".into()))),
                OscPacket::Message(msg("/track/1/number/str", OscType::String("9".into()))),
                OscPacket::Message(msg("/track/1/volume", OscType::Float(0.5))),
                OscPacket::Message(msg(
                    "/track/1/volume/str",
                    OscType::String("-6.00dB".into()),
                )),
                OscPacket::Message(msg("/track/3/name", OscType::String("_Click".into()))),
            ],
        });
        mixer_rx.mark_unchanged();
        handle_packet(bundle, &sinks).await;

        assert!(mixer_rx.has_changed().unwrap());
        {
            let state = mixer_rx.borrow_and_update();
            assert_eq!(
                state.tracks[0],
                TrackState {
                    name: "Vox".into(),
                    number: "9".into(),
                    volume: 0.5,
                    volume_str: "-6.00dB".into(),
                    ..TrackState::default()
                }
            );
            assert_eq!(state.tracks[2].name, "_Click");
            assert_eq!(state.tracks[1], TrackState::default());
        }
        assert!(!display_rx.has_changed().unwrap());

        // Re-sending identical values must not wake SSE subscribers.
        handle_message(msg("/track/1/volume", OscType::Float(0.5)), &sinks).await;
        assert!(!mixer_rx.has_changed().unwrap());
    }

    #[test]
    fn maps_play_stop_command_with_float_arg() {
        let messages = command_to_osc('s');
        assert_eq!(
            messages,
            vec![(ACTION_PLAY_STOP, vec![OscType::Float(1.0)])]
        );
    }

    #[test]
    fn maps_mute_command_with_float_arg() {
        let messages = command_to_osc('m');
        assert_eq!(
            messages,
            vec![(ACTION_TOGGLE_MUTE, vec![OscType::Float(1.0)])]
        );
    }

    #[test]
    fn maps_next_tab_command_with_float_arg() {
        let messages = command_to_osc('n');
        assert_eq!(messages, vec![(ACTION_NEXT_TAB, vec![OscType::Float(1.0)])]);
    }

    #[test]
    fn maps_previous_tab_command_with_float_arg() {
        let messages = command_to_osc('p');
        assert_eq!(messages, vec![(ACTION_PREV_TAB, vec![OscType::Float(1.0)])]);
    }

    #[test]
    fn rejects_unmapped_commands() {
        assert!(command_to_osc('z').is_empty());
        assert!(command_to_osc('1').is_empty());
        assert!(command_to_osc(' ').is_empty());
    }

    #[test]
    fn builds_one_packet_per_mapped_command() {
        let packets = build_osc_packets('s');
        assert_eq!(packets.len(), 1);
        match &packets[0] {
            OscPacket::Message(msg) => {
                assert_eq!(msg.addr, ACTION_PLAY_STOP);
                assert_eq!(msg.args, vec![OscType::Float(1.0)]);
            }
            _ => panic!("expected an OSC message packet"),
        }
    }

    #[test]
    fn builds_no_packets_for_unmapped_commands() {
        assert!(build_osc_packets('z').is_empty());
    }

    #[test]
    fn decodes_tempo_message_from_mock_bytes() {
        let packet = OscPacket::Message(OscMessage {
            addr: "/tempo/raw".to_string(),
            args: vec![OscType::Float(128.0)],
        });
        let bytes = rosc::encoder::encode(&packet).expect("encoding should succeed");

        let (_, decoded) = rosc::decoder::decode_udp(&bytes).expect("decoding should succeed");
        match decoded {
            OscPacket::Message(msg) => {
                let bpm = extract_tempo(&msg).expect("bpm should be present");
                assert!((bpm - 128.0).abs() < f32::EPSILON);
                assert!((beat_interval_ms(bpm) - 468.75).abs() < 0.01);
            }
            _ => panic!("expected an OSC message packet"),
        }
    }

    #[test]
    fn extract_tempo_ignores_other_addresses() {
        let msg = OscMessage {
            addr: "/play".to_string(),
            args: vec![OscType::Float(1.0)],
        };
        assert_eq!(extract_tempo(&msg), None);
    }

    #[test]
    fn extract_tempo_ignores_normalized_tempo_address() {
        let msg = OscMessage {
            addr: "/tempo".to_string(),
            args: vec![OscType::Float(0.3125)],
        };
        assert_eq!(extract_tempo(&msg), None);
    }

    #[test]
    fn extract_tempo_handles_missing_argument() {
        let msg = OscMessage {
            addr: "/tempo/raw".to_string(),
            args: vec![],
        };
        assert_eq!(extract_tempo(&msg), None);
    }

    #[test]
    fn extract_tempo_handles_wrong_argument_type() {
        let msg = OscMessage {
            addr: "/tempo/raw".to_string(),
            args: vec![OscType::String("not-a-float".to_string())],
        };
        assert_eq!(extract_tempo(&msg), None);
    }

    #[test]
    fn beat_interval_matches_known_values() {
        assert!((beat_interval_ms(120.0) - 500.0).abs() < f32::EPSILON);
        assert!((beat_interval_ms(60.0) - 1000.0).abs() < f32::EPSILON);
    }

    #[tokio::test]
    async fn play_feedback_sets_play_state_and_emits_playing_event() {
        let play_state = new_play_state();
        let (state_tx, mut state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());

        let msg = OscMessage {
            addr: "/play".to_string(),
            args: vec![OscType::Float(1.0)],
        };
        feed_message(msg, &play_state, &state_tx, &display_tx).await;

        assert!(play_state.load(Ordering::Relaxed));
        assert_eq!(state_rx.recv().await, Some(TransportState::Playing));
        assert!(display_rx.borrow().is_playing);
    }

    #[tokio::test]
    async fn stop_feedback_clears_play_state_and_emits_stopped_event() {
        let play_state = new_play_state();
        play_state.store(true, Ordering::Relaxed);
        let (state_tx, mut state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState {
            is_playing: true,
            ..ProjectState::default()
        });

        let msg = OscMessage {
            addr: "/stop".to_string(),
            args: vec![OscType::Float(1.0)],
        };
        feed_message(msg, &play_state, &state_tx, &display_tx).await;

        assert!(!play_state.load(Ordering::Relaxed));
        assert_eq!(state_rx.recv().await, Some(TransportState::Stopped));
        assert!(!display_rx.borrow().is_playing);
    }

    #[tokio::test]
    async fn play_feedback_with_non_positive_value_is_ignored() {
        let play_state = new_play_state();
        let (state_tx, mut state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());

        let msg = OscMessage {
            addr: "/play".to_string(),
            args: vec![OscType::Float(0.0)],
        };
        feed_message(msg, &play_state, &state_tx, &display_tx).await;

        assert!(!play_state.load(Ordering::Relaxed));
        assert!(!display_rx.borrow().is_playing);
        drop(state_tx);
        assert_eq!(state_rx.recv().await, None);
    }

    #[tokio::test]
    async fn project_feedback_updates_name_tempo_and_transport_in_nested_bundles() {
        let play_state = new_play_state();
        let (transport_tx, mut transport_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());
        let packet = OscPacket::Bundle(rosc::OscBundle {
            timetag: (0, 1).into(),
            content: vec![
                OscPacket::Message(OscMessage {
                    addr: ADDR_PROJECT_NAME.to_string(),
                    args: vec![OscType::String("Project Name".to_string())],
                }),
                OscPacket::Bundle(rosc::OscBundle {
                    timetag: (0, 1).into(),
                    content: vec![
                        OscPacket::Message(OscMessage {
                            addr: "/tempo/raw".to_string(),
                            args: vec![OscType::Float(134.5)],
                        }),
                        OscPacket::Message(OscMessage {
                            addr: ADDR_TITLE.to_string(),
                            args: vec![OscType::String("Window Title".to_string())],
                        }),
                        OscPacket::Message(OscMessage {
                            addr: ADDR_PLAY.to_string(),
                            args: vec![OscType::Float(1.0)],
                        }),
                    ],
                }),
            ],
        });

        feed_packet(packet, &play_state, &transport_tx, &display_tx).await;

        assert_eq!(
            *display_rx.borrow(),
            ProjectState {
                name: "Window Title".to_string(),
                tabs: Vec::new(),
                active_tab: None,
                bpm: 134.5,
                is_playing: true,
                reaper: ReaperStatus::Offline,
            }
        );
        assert_eq!(transport_rx.recv().await, Some(TransportState::Playing));
    }

    #[tokio::test]
    async fn malformed_or_invalid_project_feedback_preserves_last_valid_state() {
        let play_state = new_play_state();
        let (transport_tx, mut transport_rx) = mpsc::channel::<TransportState>(4);
        let initial = ProjectState {
            name: "Existing Project".to_string(),
            tabs: vec!["Existing Project".to_string()],
            active_tab: Some(0),
            bpm: 110.0,
            is_playing: false,
            reaper: ReaperStatus::Ready,
        };
        let (display_tx, display_rx) = watch::channel(initial.clone());

        for msg in [
            OscMessage {
                addr: ADDR_PROJECT_NAME.to_string(),
                args: vec![OscType::Int(7)],
            },
            OscMessage {
                addr: ADDR_TITLE.to_string(),
                args: vec![],
            },
            OscMessage {
                addr: "/tempo/raw".to_string(),
                args: vec![OscType::String("fast".to_string())],
            },
            OscMessage {
                addr: "/tempo/raw".to_string(),
                args: vec![OscType::Float(0.0)],
            },
            OscMessage {
                addr: "/tempo/raw".to_string(),
                args: vec![OscType::Float(f32::NAN)],
            },
            OscMessage {
                addr: ADDR_PLAY.to_string(),
                args: vec![OscType::String("playing".to_string())],
            },
        ] {
            feed_message(msg, &play_state, &transport_tx, &display_tx).await;
        }

        assert_eq!(*display_rx.borrow(), initial);
        assert!(!play_state.load(Ordering::Relaxed));
        drop(transport_tx);
        assert_eq!(transport_rx.recv().await, None);
    }

    #[tokio::test]
    async fn raw_tempo_feedback_wins_over_normalized_and_string_values() {
        let play_state = new_play_state();
        let (transport_tx, _transport_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());
        let packet = OscPacket::Bundle(rosc::OscBundle {
            timetag: (0, 1).into(),
            content: vec![
                OscPacket::Message(OscMessage {
                    addr: "/tempo".to_string(),
                    args: vec![OscType::Float(0.3125)],
                }),
                OscPacket::Message(OscMessage {
                    addr: "/tempo/raw".to_string(),
                    args: vec![OscType::Float(120.0)],
                }),
                OscPacket::Message(OscMessage {
                    addr: "/tempo/str".to_string(),
                    args: vec![OscType::String("120".to_string())],
                }),
            ],
        });

        feed_packet(packet, &play_state, &transport_tx, &display_tx).await;
        assert_eq!(display_rx.borrow().bpm, 120.0);

        let reversed_packet = OscPacket::Bundle(rosc::OscBundle {
            timetag: (0, 1).into(),
            content: vec![
                OscPacket::Message(OscMessage {
                    addr: "/tempo/raw".to_string(),
                    args: vec![OscType::Float(120.5)],
                }),
                OscPacket::Message(OscMessage {
                    addr: "/tempo".to_string(),
                    args: vec![OscType::Float(0.5)],
                }),
            ],
        });
        feed_packet(reversed_packet, &play_state, &transport_tx, &display_tx).await;
        assert_eq!(display_rx.borrow().bpm, 120.5);

        feed_message(
            OscMessage {
                addr: "/tempo".to_string(),
                args: vec![OscType::Float(0.75)],
            },
            &play_state,
            &transport_tx,
            &display_tx,
        )
        .await;
        assert_eq!(display_rx.borrow().bpm, 120.5);
    }

    #[tokio::test]
    async fn project_tabs_payload_updates_tabs_active_and_name_only_when_changed() {
        let play_state = new_play_state();
        let (state_tx, _state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, mut display_rx) = watch::channel(ProjectState::default());

        let payload = msg(
            "/project/tabs",
            OscType::String(r#"{"tabs":["Intro","Verse","Chorus"],"active":1}"#.into()),
        );
        display_rx.mark_unchanged();
        feed_message(payload.clone(), &play_state, &state_tx, &display_tx).await;

        assert!(display_rx.has_changed().unwrap());
        {
            let state = display_rx.borrow_and_update();
            assert_eq!(state.tabs, vec!["Intro", "Verse", "Chorus"]);
            assert_eq!(state.active_tab, Some(1));
            assert_eq!(state.name, "Verse");
        }

        // Periodic heartbeats with identical tabs must not wake SSE subscribers.
        feed_message(payload, &play_state, &state_tx, &display_tx).await;
        assert!(!display_rx.has_changed().unwrap());

        // Switching active tab updates active_tab and name.
        feed_message(
            msg(
                "/project/tabs",
                OscType::String(r#"{"tabs":["Intro","Verse","Chorus"],"active":2}"#.into()),
            ),
            &play_state,
            &state_tx,
            &display_tx,
        )
        .await;
        assert!(display_rx.has_changed().unwrap());
        {
            let state = display_rx.borrow_and_update();
            assert_eq!(state.active_tab, Some(2));
            assert_eq!(state.name, "Chorus");
        }
    }

    #[tokio::test]
    async fn project_tabs_out_of_bounds_active_index_becomes_none() {
        let play_state = new_play_state();
        let (state_tx, _state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());

        feed_message(
            msg(
                "/project/tabs",
                OscType::String(r#"{"tabs":["Only Tab"],"active":5}"#.into()),
            ),
            &play_state,
            &state_tx,
            &display_tx,
        )
        .await;

        let state = display_rx.borrow();
        assert_eq!(state.tabs, vec!["Only Tab"]);
        assert_eq!(state.active_tab, None);
    }

    #[tokio::test]
    async fn malformed_project_tabs_payload_keeps_last_state() {
        let play_state = new_play_state();
        let (state_tx, _state_rx) = mpsc::channel::<TransportState>(4);
        let (display_tx, display_rx) = watch::channel(ProjectState::default());

        feed_message(
            msg(
                "/project/tabs",
                OscType::String(r#"{"tabs":["A","B"],"active":0}"#.into()),
            ),
            &play_state,
            &state_tx,
            &display_tx,
        )
        .await;
        let before = display_rx.borrow().clone();

        for bad in [
            msg("/project/tabs", OscType::String("not json".into())),
            msg("/project/tabs", OscType::String(r#"{"active":0}"#.into())),
            msg("/project/tabs", OscType::Float(1.0)),
        ] {
            feed_message(bad, &play_state, &state_tx, &display_tx).await;
        }
        assert_eq!(*display_rx.borrow(), before);
    }

    #[test]
    fn switch_tab_command_maps_to_next_and_prev_tab_actions() {
        assert_eq!(
            single(MixerCommand::SwitchTab { steps: 1 }.to_packet()),
            msg(ACTION_NEXT_TAB, OscType::Float(1.0))
        );
        assert_eq!(
            single(MixerCommand::SwitchTab { steps: -1 }.to_packet()),
            msg(ACTION_PREV_TAB, OscType::Float(1.0))
        );

        match (MixerCommand::SwitchTab { steps: 3 }).to_packet() {
            OscPacket::Bundle(bundle) => assert_eq!(
                bundle.content,
                vec![
                    OscPacket::Message(msg(ACTION_NEXT_TAB, OscType::Float(1.0))),
                    OscPacket::Message(msg(ACTION_NEXT_TAB, OscType::Float(1.0))),
                    OscPacket::Message(msg(ACTION_NEXT_TAB, OscType::Float(1.0))),
                ]
            ),
            other => panic!("expected bundle, got {other:?}"),
        }

        match (MixerCommand::SwitchTab { steps: -2 }).to_packet() {
            OscPacket::Bundle(bundle) => assert_eq!(
                bundle.content,
                vec![
                    OscPacket::Message(msg(ACTION_PREV_TAB, OscType::Float(1.0))),
                    OscPacket::Message(msg(ACTION_PREV_TAB, OscType::Float(1.0))),
                ]
            ),
            other => panic!("expected bundle, got {other:?}"),
        }
    }
}
