"""Execute the rendered gateway Lua with a mock Envoy request handle.

Requires a Lua interpreter for the runtime test (Lua, LuaJIT or LuaTeX).
Helm render tests separately check the manifests on all environments.
"""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import yaml

from test_render import render


LUA = next((path for name in ("lua", "luajit", "texlua") if (path := shutil.which(name))), None)

HARNESS = r'''
local function check(session_header, value, count, queue, schedule, eligible, status, expected)
  local fields = {
    [":method"] = "POST", [":path"] = eligible and "/v1/chat/completions" or "/health",
    ["content-length"] = "2", ["authorization"] = "Bearer secret",
    ["x-sfe-api-key"] = "secret", ["x-business-id"] = "business", ["x-inference-tier"] = "high",
    ["x-llm-d-inference-fairness-id"] = "opaque-fairness"
  }
  fields[session_header] = value
  if session_header ~= "x-session-id" then fields["x-session-id"] = "not-selected" end
  -- Field iteration matches Envoy, with methods resolved separately (Lua 5.1+).
  local headers = setmetatable(fields, {__index = {
    get = function(_, key) return fields[key] end,
    getNumValues = function(_, key)
      assert(key == session_header)
      return count
    end,
    remove = function(_, key) fields[key] = nil end,
  }})
  local calls, override = 0, nil
  local policy = {schedule = schedule, queue = queue, override = true, timeout_ms = 2000}
  local handle = {
    headers = function() return headers end,
    metadata = function() return {get = function(_, key) return policy[key] end} end,
    body = function()
      return {length = function() return 2 end, getBytes = function() return "{}" end}
    end,
    httpCall = function(_, cluster, request, body, timeout)
      calls = calls + 1
      assert(cluster == "epp-pick" and body == "{}" and timeout == 2000)
      assert(request[session_header] == expected)
      assert(request["authorization"] == nil and request["x-sfe-api-key"] == nil)
      if session_header ~= "x-session-id" then assert(request["x-session-id"] == nil) end
      assert(request["x-inference-tier"] == (queue and "high" or nil))
      assert(request["x-llm-d-inference-fairness-id"] == (queue and "opaque-fairness" or nil))
      return {[":status"] = status, ["x-gateway-destination-endpoint"] = "10.0.0.1:8000"}
    end,
    setUpstreamOverrideHost = function(_, endpoint, strict)
      assert(strict == false)
      override = endpoint
    end
  }
  envoy_on_request(handle)
  if ENABLED then assert(fields[session_header] == nil)
  else assert(fields[session_header] == value) end
  assert(fields["authorization"] == "Bearer secret" and fields["x-sfe-api-key"] == "secret")
  assert(fields["x-business-id"] == "business")
  if session_header ~= "x-session-id" then assert(fields["x-session-id"] == "not-selected") end
  assert(fields["x-inference-tier"] == nil and fields["x-llm-d-inference-fairness-id"] == nil)
  assert(calls == (schedule and eligible and 1 or 0))
  assert(override == (schedule and eligible and status == "204" and "10.0.0.1:8000" or nil))
end

check(HEADER, "opaque-A_1.2", 1, false, true, true, "204", ENABLED and "opaque-A_1.2" or nil)
check(HEADER, "opaque-A", 1, true, true, true, "503", ENABLED and "opaque-A" or nil)
check(HEADER, nil, 0, false, true, true, "204", nil)
check(HEADER, "", 1, false, true, true, "204", nil)
check(HEADER, "duplicate", 2, false, true, true, "204", nil)
check(HEADER, "joined,values", 1, false, true, true, "204", nil)
check(HEADER, "bad key", 1, false, true, true, "204", nil)
check(HEADER, string.rep("x", 129), 1, false, true, true, "204", nil)
check(HEADER, string.rep("x", 128), 1, false, true, true, "204", ENABLED and string.rep("x",128) or nil)
check(HEADER, "opaque-A", 1, false, false, true, "204", nil)
check(HEADER, "opaque-A", 1, false, true, false, "204", nil)
'''


class SessionLuaTests(unittest.TestCase):
    @unittest.skipUnless(LUA, "Lua interpreter unavailable")
    def test_rendered_picker_header_forwarding(self):
        for enabled, header in [(False, "x-session-id"), (True, "x-session-id"),
                                (True, "x-app-session-key")]:
            with self.subTest(enabled=enabled, header=header):
                settings = ["routing.strategy=weighted"]
                if enabled:
                    settings += ["routing.weights.session_affinity=1",
                                 "routing.session_affinity.header=" + header]
                docs = render(*settings)
                config = next(yaml.safe_load(d["data"]["envoy.yaml"]) for d in docs
                              if "envoy.yaml" in d.get("data", {}))
                filters = config["static_resources"]["listeners"][0]["filter_chains"][0]["filters"][0]
                script = filters["typed_config"]["http_filters"][-2]["typed_config"]["default_source_code"]["inline_string"]
                with tempfile.TemporaryDirectory() as tmp:
                    path = Path(tmp) / "session.lua"
                    path.write_text(script + "\nlocal ENABLED = " + str(enabled).lower()
                                    + "\nlocal HEADER = " + repr(header) + "\n" + HARNESS)
                    result = subprocess.run([LUA, str(path)], capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
