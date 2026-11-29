-- send_project_name.lua (Lua 5.4 / Native macOS Execution)
--
-- Sends all open project tabs and the active tab index to arduino-osc-bridge
-- as a single OSC message: `/project/tabs` with one JSON string argument,
-- `{"tabs": ["Song A", "Song B"], "active": 0}`.
--
-- Checked on every defer tick for instant updates when switching tabs, and
-- re-sent every HEARTBEAT_INTERVAL seconds so a restarted bridge catches up.
--
-- Written to also run under LuaJIT (no bitwise operators) for testing.

local HOST = "127.0.0.1"
local PORT = 9000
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

local function send_osc_udp(address, value, wait_ms)
    local payload = build_osc_packet(address, value)

    -- Convert payload bytes to plain hex digits ("2F70...") for perl's pack("H*", ...)
    local hex_bytes = {}
    for i = 1, #payload do
        hex_bytes[i] = string.format("%02X", string.byte(payload, i))
    end

    -- Invoke /usr/bin/perl directly without zsh or nc
    local cmd = string.format(
        '/usr/bin/perl -MIO::Socket::INET -e \'IO::Socket::INET->new(PeerAddr=>"%s:%d",Proto=>"udp")->send(pack("H*","%s"))\'',
        HOST, PORT, table.concat(hex_bytes)
    )

    -- Default -1: don't wait for perl to exit, so REAPER's UI thread never blocks.
    reaper.ExecProcess(cmd, wait_ms or -1)
end

local function json_string(s)
    s = tostring(s or "")
    s = s:gsub('[%c"\\]', function(c)
        if c == '"' then return '\\"' end
        if c == "\\" then return "\\\\" end
        return string.format("\\u%04x", string.byte(c))
    end)
    return '"' .. s .. '"'
end

local function format_project_name(proj_path)
    local name = "Unsaved Project"
    if proj_path and type(proj_path) == "string" and proj_path ~= "" then
        local filename = proj_path:match("([^/\\]+)$")
        if filename and filename ~= "" then
            name = filename:gsub("%.[Rr][Pp][Pp]$", "")
            -- Strip the "BT - " prefix (plain-text match, no Lua patterns)
            local prefix = "BT - "
            if name:sub(1, #prefix) == prefix then
                name = name:sub(#prefix + 1)
            end
        end
    end
    return name
end

local function build_tabs_json()
    local active_proj = reaper.EnumProjects(-1)
    local tabs = {}
    local active_index = nil

    local idx = 0
    while true do
        local proj, proj_path = reaper.EnumProjects(idx)
        if not proj then
            break
        end
        tabs[#tabs + 1] = json_string(format_project_name(proj_path))
        if proj == active_proj then
            active_index = idx
        end
        idx = idx + 1
    end

    local active_json = active_index ~= nil and tostring(active_index) or "null"
    return string.format('{"tabs":[%s],"active":%s}', table.concat(tabs, ","), active_json)
end

local last_payload = nil
local last_sent = -math.huge
local warned_too_large = false
local last_error = nil

local function check_and_send_project_tabs()
    local now = reaper.time_precise()
    local ok, err = pcall(function()
        local payload = build_tabs_json()
        if payload == last_payload and now - last_sent < HEARTBEAT_INTERVAL then
            return
        end
        if #payload > MAX_PAYLOAD_BYTES then
            if not warned_too_large then
                warned_too_large = true
                reaper.ShowConsoleMsg("send_project_name.lua: project tab list too large to send ("
                    .. #payload .. " bytes)\n")
            end
            return
        end
        warned_too_large = false
        send_osc_udp("/project/tabs", payload)
        last_payload = payload
        last_sent = now
    end)
    if not ok and tostring(err) ~= last_error then
        last_error = tostring(err)
        reaper.ShowConsoleMsg("send_project_name.lua: " .. last_error .. "\n")
    elseif ok then
        last_error = nil
    end

    reaper.defer(check_and_send_project_tabs)
end

check_and_send_project_tabs()
