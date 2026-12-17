-- SPDX-License-Identifier: BUSL-1.1
-- Benchmark only, loaded on a fresh single-threaded proxy. The client
-- creates connections serially and authenticates each before the next.
local sample = require("proxy_clock")
local lane = -1
local Timing = { id = "TowerDB timings", flags = 0 }
Timing.__index = Timing

function Timing:new()
    lane = lane + 1
    return setmetatable({ lane = lane }, self)
end

function Timing:start_analyze(txn, channel)
    if self.lane > 0 then
        filter.register_data_filter(self, channel)
    end
end

function Timing:tcp_payload(txn, channel)
    local n = channel:input()
    if n > 0 then
        sample(self.lane, channel:is_resp(), n)
    end
end

core.register_filter("tower_clock", Timing, function(f) return f end)
