-- send_project_tracks.lua (Lua 5.4 / Native macOS Execution)
--
-- Sends the full track list of the current project to arduino-osc-bridge as a
-- single OSC message: `/project/tracks` with one JSON string argument,
-- `{"project_open": bool, "tracks": [...]}`. When the script ends (including
-- REAPER quitting) it sends `/reaper/quit` so the bridge can clear its views.
-- REAPER's OSC control surface only reports one bank of 8 tracks at a time,
-- which isn't enough for the bridge's read-only `/tracks` overview.
--
-- The list is rebuilt every POLL_INTERVAL seconds and sent when it changes,
-- plus every HEARTBEAT_INTERVAL seconds so a restarted bridge catches up.
--
-- Written to also run under LuaJIT (no bitwise operators) for testing.

local HOST = "127.0.0.1"
local PORT = 9000
local POLL_INTERVAL = 1.0
local HEARTBEAT_INTERVAL = 5.0
-- Stay below the max UDP payload (65507) with room for OSC framing.
local MAX_PAYLOAD_BYTES = 60000

-- Construct 4-byte aligned OSC 1.0 packet string
local function pad_osc_string(str)
    str = tostring(str or "")
    local val = str .. "\0"
    local pad = (4 - (#val % 4)) % 4
    return val .. string.rep("\0", pad)
end

local function build_osc_packet(address, value)
    return pad_osc_string(address) .. ",s\0\0" .. pad_osc_string(value)
end

-- wait_ms: -1 returns immediately; a positive value waits up to that long
-- for perl to exit.
local function send_osc_udp(address, value, wait_ms)
    local payload = build_osc_packet(address, value)

    -- Convert payload bytes to plain hex digits for perl's pack("H*", ...)
    local hex_bytes = {}
    for i = 1, #payload do
        hex_bytes[i] = string.format("%02X", string.byte(payload, i))
    end

    local cmd = string.format(
        '/usr/bin/perl -MIO::Socket::INET -e \'IO::Socket::INET->new(PeerAddr=>"%s:%d",Proto=>"udp")->send(pack("H*","%s"))\'',
        HOST, PORT, table.concat(hex_bytes)
    )

    -- Default -1: don't wait for perl to exit, so REAPER's UI thread never blocks.
    reaper.ExecProcess(cmd, wait_ms or -1)
end

---------------------------------------------------------------------------
-- JSON encoding (only what we need)
---------------------------------------------------------------------------

local function json_string(s)
    s = tostring(s or "")
    s = s:gsub('[%c"\\]', function(c)
        if c == '"' then return '\\"' end
        if c == "\\" then return "\\\\" end
        return string.format("\\u%04x", string.byte(c))
    end)
    return '"' .. s .. '"'
end

local function json_bool(b)
    return b and "true" or "false"
end

---------------------------------------------------------------------------
-- Track info
---------------------------------------------------------------------------

local function bit_set(value, bit_value)
    return math.floor(value / bit_value) % 2 == 1
end

-- "#rrggbb" or null when the track uses the theme's default color.
local function track_color(track)
    local native = math.floor(reaper.GetMediaTrackInfo_Value(track, "I_CUSTOMCOLOR"))
    if not bit_set(native, 0x1000000) then
        return "null"
    end
    local r, g, b = reaper.ColorFromNative(native % 0x1000000)
    return string.format('"#%02x%02x%02x"', r, g, b)
end

-- Volume in dB, or null for -inf.
local function track_volume_db(track)
    local gain = reaper.GetMediaTrackInfo_Value(track, "D_VOL")
    if gain <= 0.0000000298 then -- below ~-150 dB, REAPER shows -inf
        return "null"
    end
    return string.format("%.2f", 20 * math.log(gain) / math.log(10))
end

-- Hardware output sends as [{"first":3,"count":2}, ...] (1-based channels).
local function track_outputs(track)
    local parts = {}
    for i = 0, reaper.GetTrackNumSends(track, 1) - 1 do
        local src = math.floor(reaper.GetTrackSendInfo_Value(track, 1, i, "I_SRCCHAN"))
        local dst = math.floor(reaper.GetTrackSendInfo_Value(track, 1, i, "I_DSTCHAN"))
        if src >= 0 and dst >= 0 then
            -- I_SRCCHAN: index & 1023, (index >> 10) = channel count code
            -- (0 = stereo, 1 = mono, n >= 2 = 2n channels).
            -- I_DSTCHAN: index & 1023, & 1024 = mono.
            local code = math.floor(src / 1024)
            local count
            if code == 1 or bit_set(dst, 1024) then
                count = 1
            elseif code == 0 then
                count = 2
            else
                count = code * 2
            end
            parts[#parts + 1] = string.format('{"first":%d,"count":%d}', dst % 1024 + 1, count)
        end
    end
    return "[" .. table.concat(parts, ",") .. "]"
end

local function build_tracks_json(proj, proj_path)
    local count = reaper.CountTracks(proj)
    -- After closing the last project REAPER shows an empty, never-saved one.
    local project_open = (proj_path ~= nil and proj_path ~= "") or count > 0
    local items = {}
    for i = 0, count - 1 do
        local track = reaper.GetTrack(proj, i)
        local _, name = reaper.GetSetMediaTrackInfo_String(track, "P_NAME", "", false)
        items[#items + 1] = string.format(
            '{"number":%d,"name":%s,"depth":%d,"is_folder":%s,"color":%s,'
                .. '"muted":%s,"volume_db":%s,"main_send":%s,"outputs":%s}',
            i + 1,
            json_string(name),
            math.max(0, reaper.GetTrackDepth(track)),
            json_bool(reaper.GetMediaTrackInfo_Value(track, "I_FOLDERDEPTH") == 1),
            track_color(track),
            json_bool(reaper.GetMediaTrackInfo_Value(track, "B_MUTE") == 1),
            track_volume_db(track),
            json_bool(reaper.GetMediaTrackInfo_Value(track, "B_MAINSEND") == 1),
            track_outputs(track)
        )
    end
    return string.format('{"project_open":%s,"tracks":[%s]}',
        json_bool(project_open), table.concat(items, ","))
end

---------------------------------------------------------------------------
-- Main loop
---------------------------------------------------------------------------

local last_payload = nil
local last_sent = -math.huge
local last_poll = -math.huge
local warned_too_large = false
local last_error = nil

local function check_and_send_tracks()
    local now = reaper.time_precise()
    if now - last_poll >= POLL_INTERVAL then
        last_poll = now
        local ok, err = pcall(function()
            local proj, proj_path = reaper.EnumProjects(-1)
            local payload = build_tracks_json(proj, proj_path)
            if payload == last_payload and now - last_sent < HEARTBEAT_INTERVAL then
                return
            end
            if #payload > MAX_PAYLOAD_BYTES then
                if not warned_too_large then
                    warned_too_large = true
                    reaper.ShowConsoleMsg("send_project_tracks.lua: track list too large to send ("
                        .. #payload .. " bytes)\n")
                end
                return
            end
            warned_too_large = false
            send_osc_udp("/project/tracks", payload)
            last_payload = payload
            last_sent = now
        end)
        -- Report each distinct error once: the console popping up every
        -- second would be disruptive during a show.
        if not ok and tostring(err) ~= last_error then
            last_error = tostring(err)
            reaper.ShowConsoleMsg("send_project_tracks.lua: " .. last_error .. "\n")
        elseif ok then
            last_error = nil
        end
    end

    reaper.defer(check_and_send_tracks)
end

-- Runs when this script instance ends, including when REAPER quits. Wait
-- briefly for perl so the message goes out before REAPER exits.
reaper.atexit(function()
    send_osc_udp("/reaper/quit", "", 1000)
end)

check_and_send_tracks()
