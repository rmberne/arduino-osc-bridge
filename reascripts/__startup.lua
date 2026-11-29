-- __startup.lua
--
-- REAPER runs <ResourcePath>/Scripts/__startup.lua automatically at launch.
-- Each script is loaded in its own pcall: they share this script instance,
-- and an uncaught error would stop every loop started from here.
--
-- Progress is written to <ResourcePath>/Scripts/__startup.log so it's easy
-- to confirm the scripts were started.
--
-- @arduino-osc-bridge-launcher@ (marker used by the .pkg installer to
-- recognise and update this file; keep it when editing).

local scripts_dir = reaper.GetResourcePath() .. "/Scripts/"
local log_path = scripts_dir .. "__startup.log"

local function log(message)
    local file = io.open(log_path, "a")
    if file then
        file:write(os.date("%Y-%m-%d %H:%M:%S "), message, "\n")
        file:close()
    end
end

log("__startup.lua running")

for _, name in ipairs({ "send_project_name.lua", "send_project_tracks.lua" }) do
    local ok, err = pcall(dofile, scripts_dir .. name)
    if ok then
        log("started " .. name)
    else
        log("FAILED " .. name .. ": " .. tostring(err))
        reaper.ShowConsoleMsg("__startup.lua: failed to start " .. name .. ": " .. tostring(err) .. "\n")
    end
end
