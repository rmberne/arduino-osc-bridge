use crate::osc_manager::{
    MixerCommand, MixerState, ProjectState, ReaperStatus, TrackList, TrackState, TRACK_COUNT,
};
use axum::extract::{FromRef, Path};
use axum::http::{header, StatusCode};
use axum::response::sse::{Event, KeepAlive};
use axum::{
    extract::State,
    response::{Html, Sse},
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::WatchStream;
use tokio_stream::{Stream, StreamExt};
use tracing::{info, warn};

const INDEX_HTML: &str = include_str!("../static/index.html");
const MIXER_HTML: &str = include_str!("../static/mixer.html");
const TRACKS_HTML: &str = include_str!("../static/tracks.html");
/// `<reaper-status>` web component shared by every view.
const REAPER_STATUS_JS: &str = include_str!("../static/reaper-status.js");
/// Minimum spacing between mixer SSE events. Meter (`/vu`) feedback changes
/// many times per second; intermediate states are coalesced so clients only
/// ever get the latest one, at most ~20 times per second.
const MIXER_EVENT_INTERVAL: Duration = Duration::from_millis(50);

/// Shared state for all routes.
#[derive(Clone)]
pub struct AppState {
    pub display_rx: watch::Receiver<ProjectState>,
    pub mixer_rx: watch::Receiver<MixerState>,
    pub tracks_rx: watch::Receiver<TrackList>,
    pub mixer_cmd_tx: mpsc::Sender<MixerCommand>,
}

impl FromRef<AppState> for watch::Receiver<ProjectState> {
    fn from_ref(state: &AppState) -> Self {
        state.display_rx.clone()
    }
}

impl FromRef<AppState> for watch::Receiver<MixerState> {
    fn from_ref(state: &AppState) -> Self {
        state.mixer_rx.clone()
    }
}

impl FromRef<AppState> for watch::Receiver<TrackList> {
    fn from_ref(state: &AppState) -> Self {
        state.tracks_rx.clone()
    }
}

impl FromRef<AppState> for mpsc::Sender<MixerCommand> {
    fn from_ref(state: &AppState) -> Self {
        state.mixer_cmd_tx.clone()
    }
}

#[derive(Serialize)]
struct DisplayStateDTO<'a> {
    name: &'a str,
    tabs: &'a [String],
    active_tab: Option<usize>,
    bpm: f32,
    is_playing: bool,
    reaper: ReaperStatus,
}

impl<'a> From<&'a ProjectState> for DisplayStateDTO<'a> {
    fn from(state: &'a ProjectState) -> Self {
        let name = &state.name;
        Self {
            name: name.rfind('.').map_or(name, |idx| &name[..idx]),
            tabs: &state.tabs,
            active_tab: state.active_tab,
            bpm: state.bpm,
            is_playing: state.is_playing,
            reaper: state.reaper,
        }
    }
}

#[derive(Serialize)]
struct TrackDTO<'a> {
    /// 1-based slot (= track number), used to address the track in commands.
    slot: usize,
    name: &'a str,
    number: &'a str,
    volume: f32,
    volume_str: &'a str,
    muted: bool,
    soloed: bool,
    /// Peak meter level, normalized `0.0..=1.0`.
    vu: f32,
}

#[derive(Serialize)]
struct MixerStateDTO<'a> {
    tracks: Vec<TrackDTO<'a>>,
}

impl<'a> From<&'a MixerState> for MixerStateDTO<'a> {
    fn from(state: &'a MixerState) -> Self {
        // Slots without a real track (empty, or REAPER's placeholders past
        // the project's last track) are skipped; this also keeps the
        // frequent meter events small. Other filtering (e.g. hidden `_`
        // tracks) is the UI's job.
        let tracks = state
            .tracks
            .iter()
            .take(state.track_count.unwrap_or(TRACK_COUNT))
            .enumerate()
            .filter(|(_, t)| !t.name.is_empty() || !t.number.is_empty())
            .map(|(i, t): (usize, &'a TrackState)| TrackDTO {
                slot: i + 1,
                name: &t.name,
                number: &t.number,
                volume: t.volume,
                volume_str: &t.volume_str,
                muted: t.muted,
                soloed: t.soloed,
                vu: t.vu,
            })
            .collect();
        Self { tracks }
    }
}

#[derive(Deserialize)]
struct VolumeRequest {
    /// Normalized fader position in `0.0..=1.0`.
    value: f32,
}

#[derive(Deserialize)]
struct ToggleRequest {
    value: bool,
}

async fn ping() -> &'static str {
    "pong"
}

async fn index_html() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn mixer_html() -> Html<&'static str> {
    Html(MIXER_HTML)
}

async fn tracks_html() -> Html<&'static str> {
    Html(TRACKS_HTML)
}

async fn reaper_status_js() -> ([(header::HeaderName, &'static str); 1], &'static str) {
    (
        [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
        REAPER_STATUS_JS,
    )
}

fn sse_from_watch<T, F>(
    rx: watch::Receiver<T>,
    to_json: F,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>>
where
    T: Clone + Send + Sync + 'static,
    F: Fn(&T) -> String + Send + 'static,
{
    let stream = WatchStream::new(rx).map(move |state| Ok(Event::default().data(to_json(&state))));
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

async fn sse_handler(
    State(rx): State<watch::Receiver<ProjectState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    sse_from_watch(rx, |state| {
        serde_json::to_string(&DisplayStateDTO::from(state)).unwrap_or_default()
    })
}

async fn mixer_sse_handler(
    State(rx): State<watch::Receiver<MixerState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // `throttle` doesn't poll the watch stream until the interval elapses,
    // and a watch stream always yields the latest value, so bursts collapse.
    let stream = WatchStream::new(rx)
        .throttle(MIXER_EVENT_INTERVAL)
        .map(|state| {
            Ok(Event::default()
                .data(serde_json::to_string(&MixerStateDTO::from(&state)).unwrap_or_default()))
        });
    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

/// Streams the full project track list, including `_` tracks (the tracks
/// view shows them all).
async fn tracks_sse_handler(
    State(rx): State<watch::Receiver<TrackList>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    sse_from_watch(rx, |list| serde_json::to_string(list).unwrap_or_default())
}

async fn send_mixer_command(tx: &mpsc::Sender<MixerCommand>, command: MixerCommand) -> StatusCode {
    match tx.send(command).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(_) => {
            warn!(?command, "Mixer command channel closed, dropping command");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

async fn refresh(State(tx): State<mpsc::Sender<MixerCommand>>) -> StatusCode {
    send_mixer_command(&tx, MixerCommand::Refresh).await
}

async fn set_volume(
    State(tx): State<mpsc::Sender<MixerCommand>>,
    Path(slot): Path<usize>,
    Json(req): Json<VolumeRequest>,
) -> StatusCode {
    if !(1..=TRACK_COUNT).contains(&slot) || !(0.0..=1.0).contains(&req.value) {
        return StatusCode::UNPROCESSABLE_ENTITY;
    }
    send_mixer_command(
        &tx,
        MixerCommand::SetVolume {
            slot,
            value: req.value,
        },
    )
    .await
}

async fn set_mute(
    State(tx): State<mpsc::Sender<MixerCommand>>,
    Path(slot): Path<usize>,
    Json(req): Json<ToggleRequest>,
) -> StatusCode {
    if !(1..=TRACK_COUNT).contains(&slot) {
        return StatusCode::UNPROCESSABLE_ENTITY;
    }
    send_mixer_command(
        &tx,
        MixerCommand::SetMute {
            slot,
            muted: req.value,
        },
    )
    .await
}

async fn set_solo(
    State(tx): State<mpsc::Sender<MixerCommand>>,
    Path(slot): Path<usize>,
    Json(req): Json<ToggleRequest>,
) -> StatusCode {
    if !(1..=TRACK_COUNT).contains(&slot) {
        return StatusCode::UNPROCESSABLE_ENTITY;
    }
    send_mixer_command(
        &tx,
        MixerCommand::SetSolo {
            slot,
            soloed: req.value,
        },
    )
    .await
}

async fn switch_tab(
    State(display_rx): State<watch::Receiver<ProjectState>>,
    State(tx): State<mpsc::Sender<MixerCommand>>,
    Path(index): Path<usize>,
) -> StatusCode {
    let steps = {
        let state = display_rx.borrow();
        if state.reaper != ReaperStatus::Ready || state.is_playing {
            return StatusCode::CONFLICT;
        }
        let Some(active) = state.active_tab else {
            return StatusCode::UNPROCESSABLE_ENTITY;
        };
        if index >= state.tabs.len() {
            return StatusCode::UNPROCESSABLE_ENTITY;
        }
        index as isize - active as isize
    };

    if steps == 0 {
        return StatusCode::NO_CONTENT;
    }

    send_mixer_command(&tx, MixerCommand::SwitchTab { steps }).await
}

fn create_app(state: AppState) -> Router {
    Router::new()
        .route("/", get(index_html))
        .route("/events", get(sse_handler))
        .route("/mixer", get(mixer_html))
        .route("/mixer/events", get(mixer_sse_handler))
        .route("/tracks", get(tracks_html))
        .route("/tracks/events", get(tracks_sse_handler))
        .route("/reaper-status.js", get(reaper_status_js))
        .route("/api/mixer/refresh", post(refresh))
        .route("/api/mixer/tracks/{slot}/volume", post(set_volume))
        .route("/api/mixer/tracks/{slot}/mute", post(set_mute))
        .route("/api/mixer/tracks/{slot}/solo", post(set_solo))
        .route("/api/project/tabs/{index}", post(switch_tab))
        .route("/ping", get(ping))
        .with_state(state)
}

pub async fn run_web_server(
    mut shutdown: watch::Receiver<bool>,
    state: AppState,
) -> std::io::Result<()> {
    let app = create_app(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], 3000));
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!(addr = %addr, "Web server listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
            info!("Stopping web server");
        })
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::osc_manager::{
        handle_message, new_play_state, FeedbackSinks, HardwareOutput, ProjectTrack, TransportState,
    };
    use axum::{
        body::Body,
        http::{header, Request, StatusCode},
    };
    use rosc::{OscMessage, OscType};
    use tokio::sync::mpsc;
    use tower::ServiceExt; // Provides the `oneshot` method on `Router`

    #[tokio::test]
    async fn serves_reaper_status_component_used_by_every_view() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let app = test_app(display_rx);

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/reaper-status.js")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/javascript; charset=utf-8"
        );
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("customElements.define(\"reaper-status\""));

        for page in ["/", "/mixer", "/tracks"] {
            let (status, html) = get_body(app.clone(), page).await;
            assert_eq!(status, StatusCode::OK);
            assert!(
                html.contains(r#"<script src="/reaper-status.js">"#),
                "{page}"
            );
            assert!(html.contains("<reaper-status"), "{page}");
        }
    }

    /// Builds an [`AppState`] around `display_rx`, returning the mixer
    /// state sender and mixer command receiver for inspection.
    fn app_state(
        display_rx: watch::Receiver<ProjectState>,
    ) -> (
        AppState,
        watch::Sender<MixerState>,
        mpsc::Receiver<MixerCommand>,
    ) {
        let (state, mixer_tx, _tracks_tx, mixer_cmd_rx) = full_app_state(display_rx);
        (state, mixer_tx, mixer_cmd_rx)
    }

    fn full_app_state(
        display_rx: watch::Receiver<ProjectState>,
    ) -> (
        AppState,
        watch::Sender<MixerState>,
        watch::Sender<TrackList>,
        mpsc::Receiver<MixerCommand>,
    ) {
        let (mixer_tx, mixer_rx) = watch::channel(MixerState::default());
        let (tracks_tx, tracks_rx) = watch::channel(TrackList::default());
        let (mixer_cmd_tx, mixer_cmd_rx) = mpsc::channel(8);
        (
            AppState {
                display_rx,
                mixer_rx,
                tracks_rx,
                mixer_cmd_tx,
            },
            mixer_tx,
            tracks_tx,
            mixer_cmd_rx,
        )
    }

    fn test_app(display_rx: watch::Receiver<ProjectState>) -> Router {
        create_app(app_state(display_rx).0)
    }

    async fn get_body(app: Router, uri: &str) -> (StatusCode, String) {
        let response = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn serves_tracks_html_with_navigation_to_mixer() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (status, body) = get_body(test_app(display_rx), "/tracks").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("<title>Tracks</title>"));
        assert!(body.contains(r#"href="/mixer""#));
    }

    #[tokio::test]
    async fn mixer_html_links_to_tracks_view() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (_, body) = get_body(test_app(display_rx), "/mixer").await;
        assert!(body.contains(r#"href="/tracks""#));
    }

    #[tokio::test]
    async fn tracks_events_stream_pending_then_full_list() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (state, _mixer_tx, tracks_tx, _cmd_rx) = full_app_state(display_rx);
        let response = create_app(state)
            .oneshot(
                Request::builder()
                    .uri("/tracks/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body().into_data_stream();

        let initial = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(initial.as_ref(), b"data: {\"tracks\":null}\n\n");

        tracks_tx.send_replace(TrackList {
            tracks: Some(vec![ProjectTrack {
                number: 1,
                name: "_Click".into(),
                depth: 0,
                is_folder: false,
                color: Some("#00ff00".into()),
                muted: false,
                volume_db: Some(-6.0),
                main_send: false,
                outputs: vec![HardwareOutput { first: 7, count: 1 }],
            }]),
        });
        let updated = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let updated = String::from_utf8(updated.to_vec()).unwrap();
        assert!(updated.contains(
            r##"{"number":1,"name":"_Click","depth":0,"is_folder":false,"color":"#00ff00","muted":false,"volume_db":-6.0,"main_send":false,"outputs":[{"first":7,"count":1}]}"##
        ));
    }

    fn post_json(uri: &str, body: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    #[tokio::test]
    async fn serves_mixer_html() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let response = test_app(display_rx)
            .oneshot(
                Request::builder()
                    .uri("/mixer")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("<title>Mixer</title>"));
    }

    #[tokio::test]
    async fn mixer_events_stream_occupied_slots_including_hidden_tracks() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (state, mixer_tx, _cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/mixer/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body().into_data_stream();
        let initial = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let initial = String::from_utf8(initial.to_vec()).unwrap();
        // No tracks yet: empty slots are not sent.
        assert!(initial.contains(r#"{"tracks":[]}"#), "{initial}");

        mixer_tx.send_modify(|s| {
            s.tracks[0].name = "Bass".into();
            s.tracks[0].number = "1".into();
            s.tracks[0].volume = 0.25;
            s.tracks[0].volume_str = "-12.00dB".into();
            s.tracks[0].muted = true;
            s.tracks[0].vu = 0.5;
            s.tracks[1].name = "_Click".into();
            s.tracks[63].number = "64".into();
        });
        let updated = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let updated = String::from_utf8(updated.to_vec()).unwrap();
        assert!(updated.contains(
            r#"{"slot":1,"name":"Bass","number":"1","volume":0.25,"volume_str":"-12.00dB","muted":true,"soloed":false,"vu":0.5}"#
        ));
        // Filtering hidden tracks is the UI's job; the stream carries them.
        assert!(updated.contains(r#""name":"_Click""#));
        assert!(updated.contains(r#""slot":64"#));
        assert_eq!(updated.matches(r#""slot":"#).count(), 3);

        // Once the project's track count is known, REAPER's placeholder
        // tracks past the end (here slot 64) are dropped.
        mixer_tx.send_modify(|s| s.track_count = Some(2));
        let counted = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let counted = String::from_utf8(counted.to_vec()).unwrap();
        assert_eq!(counted.matches(r#""slot":"#).count(), 2, "{counted}");
        assert!(!counted.contains(r#""slot":64"#));
    }

    #[tokio::test]
    async fn mixer_endpoints_forward_commands() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (state, _mixer_tx, mut cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        for (uri, expected) in [("/api/mixer/refresh", MixerCommand::Refresh)] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT, "{uri}");
            assert_eq!(cmd_rx.recv().await, Some(expected));
        }

        let response = app
            .clone()
            .oneshot(post_json("/api/mixer/tracks/4/volume", r#"{"value":0.75}"#))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            cmd_rx.recv().await,
            Some(MixerCommand::SetVolume {
                slot: 4,
                value: 0.75
            })
        );

        for (uri, body, expected) in [
            (
                "/api/mixer/tracks/2/mute",
                r#"{"value":true}"#,
                MixerCommand::SetMute {
                    slot: 2,
                    muted: true,
                },
            ),
            (
                "/api/mixer/tracks/2/mute",
                r#"{"value":false}"#,
                MixerCommand::SetMute {
                    slot: 2,
                    muted: false,
                },
            ),
            (
                "/api/mixer/tracks/64/solo",
                r#"{"value":true}"#,
                MixerCommand::SetSolo {
                    slot: 64,
                    soloed: true,
                },
            ),
        ] {
            let response = app.clone().oneshot(post_json(uri, body)).await.unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT, "{uri} {body}");
            assert_eq!(cmd_rx.recv().await, Some(expected));
        }
    }

    #[tokio::test]
    async fn mute_and_solo_reject_invalid_slot() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (state, _mixer_tx, mut cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        for uri in [
            "/api/mixer/tracks/0/mute",
            "/api/mixer/tracks/65/mute",
            "/api/mixer/tracks/0/solo",
            "/api/mixer/tracks/65/solo",
        ] {
            let response = app
                .clone()
                .oneshot(post_json(uri, r#"{"value":true}"#))
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY, "{uri}");
        }
        assert!(cmd_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn mixer_events_coalesce_rapid_meter_updates() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (state, mixer_tx, _cmd_rx) = app_state(display_rx);
        let response = create_app(state)
            .oneshot(
                Request::builder()
                    .uri("/mixer/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let mut body = response.into_body().into_data_stream();
        let _initial = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap();

        mixer_tx.send_modify(|s| s.tracks[0].number = "1".into());
        for i in 1..=50 {
            mixer_tx.send_modify(|s| s.tracks[0].vu = i as f32 / 50.0);
        }
        let next = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        // Only the latest value is delivered, not each intermediate one.
        assert!(String::from_utf8_lossy(&next).contains(r#""vu":1.0"#));
    }

    #[tokio::test]
    async fn set_volume_rejects_invalid_slot_or_value() {
        let (_, display_rx) = watch::channel(ProjectState::default());
        let (state, _mixer_tx, mut cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        for (uri, body) in [
            ("/api/mixer/tracks/0/volume", r#"{"value":0.5}"#),
            ("/api/mixer/tracks/65/volume", r#"{"value":0.5}"#),
            ("/api/mixer/tracks/1/volume", r#"{"value":1.5}"#),
            ("/api/mixer/tracks/1/volume", r#"{"value":-0.1}"#),
        ] {
            let response = app.clone().oneshot(post_json(uri, body)).await.unwrap();
            assert_eq!(
                response.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "{uri} {body}"
            );
        }
        assert!(cmd_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn serves_index_html() {
        let (_, state_rx) = watch::channel(ProjectState::default());
        let app = test_app(state_rx);

        let response = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );

        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body_str = String::from_utf8(body_bytes.to_vec()).unwrap();
        assert!(body_str.contains("<title>Stage Monitor</title>"));
    }

    #[tokio::test]
    async fn ping_returns_200_and_correct_body() {
        let (_, state_rx) = watch::channel(ProjectState::default());
        let app = test_app(state_rx);

        // Build a mock HTTP GET request to "/ping"
        let response = app
            .oneshot(Request::builder().uri("/ping").body(Body::empty()).unwrap())
            .await
            .unwrap();

        // Assert HTTP status code
        assert_eq!(response.status(), StatusCode::OK);

        // Convert the response body to bytes and assert string content
        let body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();

        assert_eq!(&body_bytes[..], b"pong");
    }

    #[tokio::test]
    async fn events_streams_initial_and_updated_project_state() {
        let (state_tx, state_rx) = watch::channel(ProjectState::default());
        let app = test_app(state_rx);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/event-stream"
        );

        let mut body = response.into_body().into_data_stream();
        let initial = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let initial = String::from_utf8(initial.to_vec()).unwrap();
        assert!(initial.contains(r#""name":"Untitled Project""#));
        assert!(initial.contains(r#""bpm":120.0"#));
        assert!(initial.contains(r#""is_playing":false"#));

        state_tx
            .send(ProjectState {
                name: "Updated Project".to_string(),
                tabs: vec!["First".to_string(), "Updated Project".to_string()],
                active_tab: Some(1),
                bpm: 128.0,
                is_playing: true,
                reaper: ReaperStatus::Ready,
            })
            .unwrap();

        let updated = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let updated = String::from_utf8(updated.to_vec()).unwrap();
        assert!(updated.contains(r#""name":"Updated Project""#));
        assert!(updated.contains(r#""tabs":["First","Updated Project"]"#));
        assert!(updated.contains(r#""active_tab":1"#));
        assert!(updated.contains(r#""bpm":128.0"#));
        assert!(updated.contains(r#""is_playing":true"#));
    }

    #[tokio::test]
    async fn sse_handler_streams_exact_events_and_ends_when_sender_closes() {
        let (state_tx, state_rx) = watch::channel(ProjectState::default());
        let response =
            axum::response::IntoResponse::into_response(sse_handler(State(state_rx)).await);
        let mut body = response.into_body().into_data_stream();

        let initial = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            initial.as_ref(),
            b"data: {\"name\":\"Untitled Project\",\"tabs\":[],\"active_tab\":null,\"bpm\":120.0,\"is_playing\":false,\"reaper\":\"offline\"}\n\n"
        );

        state_tx
            .send(ProjectState {
                name: "Studio \"A\"".to_string(),
                tabs: vec!["Intro".to_string(), "Studio \"A\"".to_string()],
                active_tab: Some(1),
                bpm: 128.0,
                is_playing: true,
                reaper: ReaperStatus::Ready,
            })
            .unwrap();

        let updated = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            updated.as_ref(),
            b"data: {\"name\":\"Studio \\\"A\\\"\",\"tabs\":[\"Intro\",\"Studio \\\"A\\\"\"],\"active_tab\":1,\"bpm\":128.0,\"is_playing\":true,\"reaper\":\"ready\"}\n\n"
        );

        drop(state_tx);
        let stream_end = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap();
        assert!(stream_end.is_none());
    }

    #[tokio::test]
    async fn osc_feedback_is_published_through_the_events_endpoint() {
        let (display_tx, display_rx) = watch::channel(ProjectState::default());
        let play_state = new_play_state();
        let (transport_tx, mut transport_rx) = mpsc::channel::<TransportState>(4);

        for (addr, args) in [
            (
                "/project/name",
                vec![OscType::String("Live Project".to_string())],
            ),
            ("/tempo/raw", vec![OscType::Float(126.0)]),
            ("/play", vec![OscType::Float(1.0)]),
        ] {
            let (mixer_tx, _) = watch::channel(MixerState::default());
            let (tracks_tx, _) = watch::channel(TrackList::default());
            let sinks = FeedbackSinks {
                play_state: &play_state,
                state_tx: &transport_tx,
                display_tx: &display_tx,
                mixer_tx: &mixer_tx,
                tracks_tx: &tracks_tx,
            };
            handle_message(
                OscMessage {
                    addr: addr.to_string(),
                    args,
                },
                &sinks,
            )
            .await;
        }

        assert_eq!(transport_rx.recv().await, Some(TransportState::Playing));

        let app = test_app(display_rx);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let mut body = response.into_body().into_data_stream();
        let event = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let event = String::from_utf8(event.to_vec()).unwrap();

        assert!(event.contains(r#""name":"Live Project""#));
        assert!(event.contains(r#""bpm":126.0"#));
        assert!(event.contains(r#""is_playing":true"#));
    }

    #[tokio::test]
    async fn project_tabs_feedback_is_published_through_the_events_endpoint() {
        let (display_tx, display_rx) = watch::channel(ProjectState::default());
        let play_state = new_play_state();
        let (transport_tx, _transport_rx) = mpsc::channel::<TransportState>(4);
        let (mixer_tx, _) = watch::channel(MixerState::default());
        let (tracks_tx, _) = watch::channel(TrackList::default());
        let sinks = FeedbackSinks {
            play_state: &play_state,
            state_tx: &transport_tx,
            display_tx: &display_tx,
            mixer_tx: &mixer_tx,
            tracks_tx: &tracks_tx,
        };
        handle_message(
            OscMessage {
                addr: "/project/tabs".to_string(),
                args: vec![OscType::String(
                    r#"{"tabs":["Song 1","Song 2","Song 3"],"active":1}"#.to_string(),
                )],
            },
            &sinks,
        )
        .await;

        let app = test_app(display_rx);
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let mut body = response.into_body().into_data_stream();
        let event = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let event = String::from_utf8(event.to_vec()).unwrap();

        assert!(event.contains(r#""name":"Song 2""#));
        assert!(event.contains(r#""tabs":["Song 1","Song 2","Song 3"]"#));
        assert!(event.contains(r#""active_tab":1"#));
    }

    fn post_empty(uri: &str) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri(uri)
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn switch_tab_forwards_relative_steps_when_stopped() {
        let (_display_tx, display_rx) = watch::channel(ProjectState {
            name: "Song 2".to_string(),
            tabs: vec![
                "Song 1".to_string(),
                "Song 2".to_string(),
                "Song 3".to_string(),
                "Song 4".to_string(),
            ],
            active_tab: Some(1),
            bpm: 120.0,
            is_playing: false,
            reaper: ReaperStatus::Ready,
        });
        let (state, _mixer_tx, mut cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        // Forward 2 tabs (index 1 -> 3)
        let response = app
            .clone()
            .oneshot(post_empty("/api/project/tabs/3"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            cmd_rx.recv().await,
            Some(MixerCommand::SwitchTab { steps: 2 })
        );

        // Backward 1 tab (index 1 -> 0)
        let response = app
            .clone()
            .oneshot(post_empty("/api/project/tabs/0"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            cmd_rx.recv().await,
            Some(MixerCommand::SwitchTab { steps: -1 })
        );

        // Same tab (index 1 -> 1): no-op, no OSC sent
        let response = app
            .oneshot(post_empty("/api/project/tabs/1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert!(cmd_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn switch_tab_rejects_while_playing_or_not_ready() {
        let (display_tx, display_rx) = watch::channel(ProjectState {
            name: "Song 1".to_string(),
            tabs: vec!["Song 1".to_string(), "Song 2".to_string()],
            active_tab: Some(0),
            bpm: 120.0,
            is_playing: true,
            reaper: ReaperStatus::Ready,
        });
        let (state, _mixer_tx, mut cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        // Playing -> 409 Conflict
        let response = app
            .clone()
            .oneshot(post_empty("/api/project/tabs/1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(cmd_rx.try_recv().is_err());

        // Offline -> 409 Conflict
        display_tx.send_modify(|s| {
            s.is_playing = false;
            s.reaper = ReaperStatus::Offline;
        });
        let response = app
            .clone()
            .oneshot(post_empty("/api/project/tabs/1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(cmd_rx.try_recv().is_err());

        // NoProject -> 409 Conflict
        display_tx.send_modify(|s| s.reaper = ReaperStatus::NoProject);
        let response = app
            .oneshot(post_empty("/api/project/tabs/1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert!(cmd_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn switch_tab_rejects_out_of_bounds_or_unknown_active_tab() {
        let (display_tx, display_rx) = watch::channel(ProjectState {
            name: "Song 1".to_string(),
            tabs: vec!["Song 1".to_string(), "Song 2".to_string()],
            active_tab: Some(0),
            bpm: 120.0,
            is_playing: false,
            reaper: ReaperStatus::Ready,
        });
        let (state, _mixer_tx, mut cmd_rx) = app_state(display_rx);
        let app = create_app(state);

        let response = app
            .clone()
            .oneshot(post_empty("/api/project/tabs/2"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

        display_tx.send_modify(|s| s.active_tab = None);
        let response = app
            .oneshot(post_empty("/api/project/tabs/1"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(cmd_rx.try_recv().is_err());
    }
}
