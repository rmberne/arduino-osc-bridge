# Arduino OSC Bridge (`arduino-osc-bridge`)

A lightweight, asynchronous Rust daemon that bridges an external Arduino hardware controller with **REAPER DAW** using
**Open Sound Control (OSC)** over UDP.

It provides zero-configuration USB auto-detection, reliable hardware reconnection, and bidirectional transport state
synchronization so status LEDs stay completely in sync with REAPER.

---

## Features

- **Bidirectional Transport Sync:** Tracks actual REAPER transport state (`/play` and `/stop` feedback) rather than
  relying on optimistic local state. Works seamlessly when playback is toggled via laptop keyboard or UI clicks.
- **Project Display Updates:** Shares REAPER project name (`/project/name` or `/title`), tempo (`/tempo/raw`) and
  transport (`/play` / `/stop`) feedback with the web display in real time.
- **Mixer View (`/mixer`):** A landscape fader view of the current REAPER bank (8 tracks) for mixer engineers, with
  bank navigation. Tracks whose name starts with `_` are hidden. Faders are locked by default (see
  [Mixer view](#mixer-view)).
- **Tracks View (`/tracks`):** A read-only overview of every track in the project (folders, colors, hardware outputs,
  mute state, volume and mixer bank), so engineers know what to expect before the show. Tracks whose name starts with
  `_` are hidden. Requires the `send_project_tracks.lua` ReaScript (see [Tracks view](#tracks-view)).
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
| `/title`             | String         | Updates displayed project name             |            —            |
| `/track/<1-8>/name`, `/number/str`, `/volume`, `/volume/str` | String / normalized Float | Updates the mixer bank state (`/mixer/events`) | — |
| `/project/tracks`    | String (JSON track list) | Replaces the project track list (`/tracks/events`); sent by `send_project_tracks.lua` | — |

### Web UI to REAPER (Outbound UDP `127.0.0.1:8000`)

| HTTP endpoint                                | OSC sent to REAPER          | Description                          |
|:---------------------------------------------|:----------------------------|:-------------------------------------|
| `POST /api/mixer/bank/next`                  | `/device/track/bank/+`      | Next bank of 8 tracks                |
| `POST /api/mixer/bank/prev`                  | `/device/track/bank/-`      | Previous bank of 8 tracks            |
| `POST /api/mixer/refresh`                    | `/action/41743`             | Refresh all surfaces (resend state)  |
| `POST /api/mixer/tracks/<1-8>/volume` `{"value": 0.0–1.0}` | `/track/<1-8>/volume` | Set normalized fader position |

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
it is in. Tracks whose name starts with `_` are hidden, as in the mixer. Use the **Tracks / Mixer** switcher in the
header to move between the two views.

REAPER's OSC surface only reports one bank of 8 tracks, so the full list comes from the
`reascripts/send_project_tracks.lua` ReaScript instead.

Copy all three files from `reascripts/` (`__startup.lua`, `send_project_name.lua`, `send_project_tracks.lua`) into
REAPER's `Scripts` folder (`~/Library/Application Support/REAPER/Scripts` on macOS). REAPER runs `__startup.lua`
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

Open `http://<host>:3000/mixer` in landscape orientation. It shows one fader per track in REAPER's current OSC bank
(8 tracks, per the `Default` pattern config), skipping tracks whose name starts with `_`. Use the **Bank** buttons to
move between banks.

The faders are built so the live mix can't be changed by accident:

- Faders are **locked** by default. To unlock them, **press and hold** the lock button for 1 second.
- They **relock automatically** after 15 s without fader activity, and also when you change bank, when the page goes
  to the background, or when the connection drops. Tap the button to relock immediately.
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
