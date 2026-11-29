-- send_project_name.lua (Lua 5.4 / Native macOS Execution)
local HOST = "127.0.0.1"
local PORT = 9000
local last_project_name = ""

-- Construct 4-byte aligned OSC 1.0 packet string
local function pad_osc_string(str)
    -- Ensure str is a valid string
    str = tostring(str or "")
    local val = str .. "\0"
    local pad = (4 - (#val % 4)) % 4
    return val .. string.rep("\0", pad)
end

local function send_osc_udp(address, value)
    local osc_addr = pad_osc_string(address)
    local osc_type = ",s\0\0"
    local osc_val  = pad_osc_string(value)
    local payload  = osc_addr .. osc_type .. osc_val

    -- Convert payload bytes to plain hex digits ("2F70...") for perl's pack("H*", ...)
    local hex_bytes = {}
    for i = 1, #payload do
        hex_bytes[i] = string.format("%02X", string.byte(payload, i))
    end
    local hex_payload = table.concat(hex_bytes)

    -- Invoke /usr/bin/perl directly without zsh or nc
    local cmd = string.format(
        '/usr/bin/perl -MIO::Socket::INET -e \'IO::Socket::INET->new(PeerAddr=>"%s:%d",Proto=>"udp")->send(pack("H*","%s"))\'',
        HOST, PORT, hex_payload
    )

    reaper.ExecProcess(cmd, 0)
end

local function check_and_send_project_name()
    pcall(function()
        local proj, proj_path = reaper.EnumProjects(-1)
        local current_name = "Unsaved Project"

        if proj_path and type(proj_path) == "string" and proj_path ~= "" then
            current_name = proj_path:match("^.+[/\\](.+)%.rpp$") or proj_path:match("^.+[/\\](.+)$") or "Unsaved Project"
            -- Strip the "BT - " prefix (plain-text match, no Lua patterns)
            local prefix = "BT - "
            if current_name:sub(1, #prefix) == prefix then
                current_name = current_name:sub(#prefix + 1)
            end
        end

        if current_name ~= last_project_name then
            last_project_name = current_name
            send_osc_udp("/project/name", current_name)
        end
    end)

    reaper.defer(check_and_send_project_name)
end

check_and_send_project_name()
