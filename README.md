# Arduino OSC Bridge (`arduino-osc-bridge`)

A lightweight, asynchronous Rust daemon that bridges an external Arduino hardware controller with **REAPER DAW** using
**Open Sound Control (OSC)** over UDP.

It provides zero-configuration USB auto-detection, reliable hardware reconnection, and bidirectional transport state
synchronization so status LEDs stay completely in sync with REAPER.

---

## Features

- **Bidirectional Transport Sync:** Tracks actual REAPER transport state (`/play` and `/stop` feedback) rather than
  relying on optimistic local state. Works seamlessly when playback is toggled via laptop keyboard or UI clicks.
- **Project Display Updates:** Shares open REAPER project tabs (`/project/tabs`), project name (`/project/name` or `/title`), tempo (`/tempo/raw`) and
  transport (`/play` / `/stop`) feedback with the web display in real time.
- **Mixer View (`/mixer`):** A landscape fader view for mixer engineers, 8 tracks at a time with bank navigation.
  Tracks whose name starts with `_` are hidden, and every bank is filled with visible tracks. Faders are locked by
  default (see [Mixer view](#mixer-view)).
- **Tracks View (`/tracks`):** A read-only overview of every track in the project (folders, colors, hardware outputs,
  mute state, volume and mixer bank), so engineers know what to expect before the show. Shows all tracks, including
  `_` ones hidden from the mixer. Requires the `send_project_tracks.lua` ReaScript (see [Tracks view](#tracks-view)).
- **Dynamic Serial Auto-Detection:** Automatically scans `/dev` for Arduino devices (`cu.usbmodem*`, `cu.usbserial*`,
  `ttyACM*`, `ttyUSB*`) with continuous background polling (3s interval) to recover gracefully from unplugged cables or
  board resets.
- **DTR/RTS Hardware Pulse:** Automatically pulses reset lines on serial connection to initialize Arduino boards
  cleanly.
- **Decoupled Architecture:** Clean Separation of Concerns (SoC)—the OSC manager deals strictly with DAW domain events
  (`TransportState`), while the Arduino manager handles hardware wire protocols (`b'1'`, `b'0'`).
- **Low Latency & Async Core:** Built on `tokio`, `rosc`, and `tokio-serial` for non-blocking I/O and minimal overhead.

---

## Control Mapping

### Hardware to REAPER (Outbound UDP `127.0.0.1:8000`)

| Arduino Command | REAPER Action / OSC Address | Description                        | Float Arg |
|:---------------:|:----------------------------|:-----------------------------------|:---------:|
|     **`s`**     | `/action/40044`             | Transport: Play/stop toggle        |   `1.0`   |
|     **`m`**     | `/action/6`                 | Track: Mute/unmute selected tracks |   `1.0`   |
|     **`n`**     | `/action/40861`             | Project tabs: Next project tab     |   `1.0`   |
|     **`p`**     | `/action/40862`             | Project tabs: Previous project tab |   `1.0`   |

### REAPER to Hardware (Inbound UDP `127.0.0.1:9000` & Serial Downlink)

 | Incoming OSC Address | Payload / Type | Internal Event                             | Arduino Serial Downlink |
|:---------------------|:---------------|:-------------------------------------------|:-----------------------:|
| `/play`              | Float > `0.0`  | `TransportState::Playing`                  |       Byte `b'1'`       |
| `/stop`              | Float > `0.0`  | `TransportState::Stopped`                  |       Byte `b'0'`       |
| `/tempo/raw`         | Positive Float (BPM) | Updates displayed BPM & logs beat interval (ms) |            —            |
| `/tempo`             | Normalized Float | Ignored; REAPER's `/tempo` feedback is not BPM |            —            |
| `/project/name`      | String         | Updates displayed project name             |            —            |
| `/project/tabs`      | String (JSON tab list & active index) | Updates open project tabs, active tab highlight, and project name (`/events`); sent by `send_project_name.lua` | — |
| `/title`             | String         | Updates displayed project name             |            —            |
| `/track/<1-64>/name`, `/number/str`, `/volume`, `/volume/str`, `/mute`, `/solo`, `/vu` | String / normalized Float | Updates the mixer state (`/mixer/events`) | — |
| `/project/tracks`    | String (JSON track list) | Replaces the project track list (`/tracks/events`); sent by `send_project_tracks.lua` | — |

### Web UI to REAPER (Outbound UDP `127.0.0.1:8000`)

| HTTP endpoint                                | OSC sent to REAPER          | Description                          |
|:---------------------------------------------|:----------------------------|:-------------------------------------|
| `POST /api/mixer/refresh`                    | Bundle: `/device/track/count 64`, `/device/track/bank/select 1`, `/action/41743` | Report tracks 1–64, then refresh all surfaces (resend state) |
| `POST /api/mixer/tracks/<1-64>/volume` `{"value": 0.0–1.0}` | `/track/<1-64>/volume` | Set normalized fader position |
| `POST /api/mixer/tracks/<1-64>/mute` `{"value": bool}` | `/track/<1-64>/mute` | Mute / unmute a track |
| `POST /api/mixer/tracks/<1-64>/solo` `{"value": bool}` | `/track/<1-64>/solo` | Solo / unsolo a track |
| `POST /api/project/tabs/<index>` | `/action/40861` or `/action/40862` (× offset) | Switch to open project tab `<index>` (0-based); rejected (`409`) while playing or not ready |

The bridge also sends the refresh bundle by itself whenever REAPER comes online.

---

## REAPER Setup

1. Open **REAPER Preferences** (`Cmd + ,` on macOS / `Ctrl + P` on Windows).
2. Navigate to **Control/OSC/Web** and click **Add** (or **Edit** an existing entry).
3. Configure the following settings:
    - **Control surface mode:** `OSC (Open Sound Control)`
    - **Pattern config:** `Default`
    - **Mode:** `Configure device IP+port`
    - **Listen port:** `8000` *(Where REAPER listens for commands sent by this daemon)*
    - **Device IP:** `127.0.0.1`
    - **Device port:** `9000` *(Where REAPER sends feedback to this daemon)*
4. Check **Allow binding messages to actions**.
5. Click **OK** and **Apply**.

---

## Tracks view

Open `http://<host>:3000/tracks` for a read-only list of every track in the current project: number, name (indented
by folder), track color, hardware outputs, whether it feeds the master/parent, mute state, volume, and which mixer bank
it is in. Unlike the mixer it shows every track, including those whose name starts with `_`; their Bank column shows
"—" because the mixer skips them. Use the **Tracks / Mixer** switcher in the
header to move between the two views.

REAPER's OSC surface doesn't report folders, colors or routing, and the mixer only covers the first 64 tracks, so the
full list comes from the `reascripts/send_project_tracks.lua` ReaScript instead.

The macOS `.pkg` installs and updates these scripts automatically (see
[REAPER scripts (macOS package install)](#reaper-scripts-macos-package-install)). Otherwise, copy all three files from
`reascripts/` (`__startup.lua`, `send_project_name.lua`, `send_project_tracks.lua`) into REAPER's `Scripts` folder
(`~/Library/Application Support/REAPER/Scripts` on macOS). REAPER runs `__startup.lua`
automatically at launch, and it starts the other two. Each launch appends to `Scripts/__startup.log` (e.g.
`started send_project_tracks.lua`), so you can confirm the scripts were started. Errors also show in REAPER's console. The script checks the project once a second, sends
`/project/tracks` whenever something changes, and re-sends every 5 s so a restarted bridge catches up.

---

## When REAPER or the project closes

Every view (`/`, `/mixer`, `/tracks`) shows a full overlay instead of stale data when:

| Overlay                   | Trigger                                                                                                                   |
|:--------------------------|:--------------------------------------------------------------------------------------------------------------------------|
| **REAPER is not running** | `send_project_tracks.lua` sends `/reaper/quit` as REAPER exits, or nothing is heard from REAPER for 12 s (e.g. a crash). |
| **No project open**       | The current project has no file and no tracks (what REAPER shows after closing the last project).                        |
| **Connection lost**       | The browser can't reach the bridge.                                                                                       |

The bridge also clears the project name, tempo, mixer bank and track list, and sends "stopped" to the Arduino if REAPER
was playing. When REAPER talks again, the bridge asks it to resend everything (`/action/41743`). The 12 s timeout
relies on the script's 5 s heartbeat, so `send_project_tracks.lua` should always be installed.

The overlay is the `<reaper-status>` web component in `static/reaper-status.js`, served at `/reaper-status.js`.

---

## Mixer view

Open `http://<host>:3000/mixer` in landscape orientation. It shows 8 faders at a time. Tracks whose name starts with
`_` (click, cues, folders, ...) are skipped, and every bank is filled with the next visible tracks, so a bank never has
gaps. The last bank is aligned to the end, so it may repeat a few tracks of the previous one. Use the **Bank** buttons
to move between banks; they only change what the page shows.

The mixer covers the first 64 tracks of the project. The bridge has REAPER's OSC surface report all of them at once
(`/device/track/count 64`, sent on every refresh), so no REAPER setting needs to change. For slots past the project's last
track REAPER reports placeholder tracks ("Track 25" at -inf); the bridge drops them using the track count from
`send_project_tracks.lua`, so keep that script running (without it, the placeholders show up).

The faders are built so the live mix can't be changed by accident:

- Faders are **locked** by default. To unlock them, **press and hold** the lock button for 1 second.
- They **relock automatically** after 15 s without fader activity, and also when you change bank, when the page goes
  to the background, when the connection drops, or when tracks added/removed/renamed in REAPER shift a different track
  under a fader. Tap the button to relock immediately.
- You can only move a fader by **dragging its cap**. Clicking the rail does nothing, the cap never jumps to the
  pointer, and small movements (under 6 px) are ignored.
- Hold **Shift** (or **Alt**) while dragging for fine control.

---

## Building and Running

### Prerequisites

- Rust toolchain (`stable` channel)
- REAPER DAW running locally

### Running in Development

```zsh
RUST_LOG=info cargo run
```

---

## Building for Production

```zsh
cargo build --release
./target/release/arduino-osc-bridge
```

### Command-line options

| Flag              | Effect                                                                                                                                                  |
|:------------------|:--------------------------------------------------------------------------------------------------------------------------------------------------------|
| `--no-arduino`    | Do not start the Arduino serial manager (no serial connection, no hardware commands forwarded to REAPER). REAPER feedback is still received and logged. |
| `--no-web-server` | Do not start the HTTP web server on port `3000`.                                                                                                        |
| `-h`, `--help`    | Print usage and exit.                                                                                                                                   |

Example: `cargo run -- --no-arduino` or `./target/release/arduino-osc-bridge --no-web-server`.

## REAPER scripts (macOS package install)

The `.pkg` also installs the ReaScripts, because the bridge needs them. It stages a copy in
`/Library/Application Support/arduino-osc-bridge/reascripts/`, then copies them into
`~/Library/Application Support/REAPER/Scripts/` for the logged-in user (creating the folder if REAPER hasn't been run
yet) and for every other user who already has a REAPER folder. Reinstalling or upgrading the package updates them.

- `send_project_name.lua` and `send_project_tracks.lua` are always overwritten.
- `__startup.lua` is installed if it's missing, and updated if it's the bridge's own launcher (it contains the
  `@arduino-osc-bridge-launcher@` marker).
- An older, manually copied launcher without the marker is backed up as `__startup.lua.bak.<timestamp>` and replaced.
- Any other `__startup.lua` is left as it is: the launcher is installed as `arduino_osc_bridge_startup.lua` and a small
  block between `-- >>> arduino-osc-bridge >>>` and `-- <<< arduino-osc-bridge <<<` is appended once to run it.

If REAPER is running during the install, restart it to load the new scripts.

## Logs (macOS package install)

The `.pkg` installs a launchd daemon (`/Library/LaunchDaemons/com.example.arduino-osc-bridge.plist`)
that redirects stdout and stderr to:

```
/var/log/arduino-osc-bridge.log
```

The file is appended to across restarts, reboots and reinstalls. To follow it:

```zsh
tail -f /var/log/arduino-osc-bridge.log
```

## Unit testing

Run the test suite to verify command mappings, OSC packet encoding/decoding, and domain state event dispatch:

```zsh
cargo test
```
