# -*- coding: utf-8 -*-
"""Step 16e (plan acm-edge-upgrade): the AGENT path must import with fastapi/starlette/pydantic
unavailable.

Why: the Android in-app edge runs `EdgeAgent` in a Chaquopy Python process that cannot install
FastAPI / pydantic-core and has no HTTP module. Commit 6c2e374 made `mqtt_consumer` import
`warn_unusable_quality` from `node_api` (which imports fastapi), so `manager`, `mqtt_consumer` and
`scheduler` could no longer be imported there. The fix moved `warn_unusable_quality` into
`quality.py` (stdlib only).

How: a fresh subprocess installs a sys.meta_path finder that raises ImportError for fastapi /
starlette / pydantic / pydantic_core / uvicorn, then imports every agent-path module. A second
check proves the blocker really works (importing `edge_collector.node_api` there must FAIL), so
the guard cannot pass vacuously. Modules that legitimately belong to the HTTP layer (`app`,
`node_api`, `inbound_api`, `ops_api`, `settings_api`, `__main__`) are NOT in the list and must
stay HTTP-only.

Limit: this proves import-time only; a lazy `import fastapi` inside a function body is not caught.
No network, no device, no real DB: only imports run in the child."""
import json
import logging
import subprocess
import sys
from pathlib import Path

import pytest

import edge_collector.mqtt_consumer as mqtt_consumer_mod
import edge_collector.node_api as node_api
import edge_collector.quality as quality_mod

REPO = Path(__file__).resolve().parent.parent

BLOCKED = ("fastapi", "starlette", "pydantic", "pydantic_core", "uvicorn")

# Everything the in-app (non-HTTP) edge may import. Drivers included: SourceManager loads them.
AGENT_PATH_MODULES = [
    "edge_collector.quality",
    "edge_collector.node_intake",       # step 16f: FastAPI-free core of /node/v1/measurements
    "edge_collector.config",
    "edge_collector.store",
    "edge_collector.manager",
    "edge_collector.scheduler",
    "edge_collector.mqtt_consumer",
    "edge_collector.acm_uplink",
    "edge_collector.acm_rows",
    "edge_collector.acm_nodes",
    "edge_collector.acm_drain",
    "edge_collector.acm_down",
    "edge_collector.acm_config",
    "edge_collector.acm_client",
    "edge_collector.acm_hub",
    "edge_collector.acm_hub_link",
    "edge_collector.acm_identity",
    "edge_collector.smt_uplink",
    "edge_collector.smt_client",
    "edge_collector.odoo_client",
    "edge_collector.command_exec",
    "edge_collector.printer",
    "edge_collector.drivers.base",
    "edge_collector.drivers.mqtt",
    "edge_collector.drivers.sim",
    "edge_collector.drivers.modbus",
    "edge_collector.drivers.opcua",
    "edge_collector.drivers.serial_ascii",
]

# argv: [repo_root, mode, module...]. Prints one JSON line:
#   {"failures": {module: "ExcType: msg"}, "leaked": [blocked names found in sys.modules]}
_CHILD = r"""
import importlib, importlib.abc, json, sys
sys.path.insert(0, sys.argv[1])
BLOCK = %(block)r

class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name.split(".")[0] in BLOCK:
            raise ImportError("blocked: " + name)

sys.meta_path.insert(0, Block())
failures = {}
for mod in sys.argv[3:]:
    try:
        importlib.import_module(mod)
    except BaseException as e:
        failures[mod] = "%%s: %%s" %% (type(e).__name__, e)
leaked = sorted(m for m in sys.modules if m.split(".")[0] in BLOCK)
print(json.dumps({"failures": failures, "leaked": leaked,
                  "node_api_loaded": "edge_collector.node_api" in sys.modules}))
""" % {"block": BLOCKED}


def _run_blocked(*modules):
    proc = subprocess.run([sys.executable, "-I", "-c", _CHILD, str(REPO), "x", *modules],
                          capture_output=True, text=True, timeout=120, cwd=str(REPO / "tests"))
    assert proc.returncode == 0, proc.stderr
    return json.loads(proc.stdout.strip().splitlines()[-1])


# ======================================================================
# 1. the agent path imports with the web stack blocked
# ======================================================================

def test_agent_path_modules_import_without_fastapi_starlette_or_pydantic():
    out = _run_blocked(*AGENT_PATH_MODULES)

    assert out["failures"] == {}
    assert out["leaked"] == []
    assert out["node_api_loaded"] is False


# ======================================================================
# 2. the blocker is real (the guard above cannot pass vacuously)
# ======================================================================

def test_blocker_really_refuses_the_http_layer_and_the_web_stack():
    out = _run_blocked("edge_collector.node_api", "fastapi", "starlette", "pydantic",
                       "pydantic_core", "uvicorn")

    assert set(out["failures"]) == {"edge_collector.node_api", "fastapi", "starlette",
                                    "pydantic", "pydantic_core", "uvicorn"}
    assert out["failures"]["edge_collector.node_api"] == "ImportError: blocked: fastapi"
    for name in ("fastapi", "starlette", "pydantic", "pydantic_core", "uvicorn"):
        assert out["failures"][name] == "ImportError: blocked: %s" % name
    assert out["leaked"] == []          # blocked BEFORE the module was created


def test_a_broken_agent_module_is_reported_by_name_not_silently_passed():
    """The child reports a failing import per module, so a regression names its culprit."""
    out = _run_blocked("edge_collector.quality", "edge_collector.node_api",
                       "edge_collector.mqtt_consumer")

    assert list(out["failures"]) == ["edge_collector.node_api"]


# ======================================================================
# 3. public names kept, logger name kept
# ======================================================================

def test_node_api_keeps_the_public_quality_names_as_the_same_objects():
    assert node_api.warn_unusable_quality is quality_mod.warn_unusable_quality
    assert node_api.parse_quality is quality_mod.parse_quality
    assert node_api.QUALITY_NAMES is quality_mod.QUALITY_NAMES
    assert node_api._QUALITY_NAMES is quality_mod.QUALITY_NAMES


def test_mqtt_consumer_takes_its_quality_helpers_from_quality_not_node_api():
    assert mqtt_consumer_mod.warn_unusable_quality is quality_mod.warn_unusable_quality
    assert mqtt_consumer_mod.parse_quality is quality_mod.parse_quality


def test_unusable_quality_warning_still_logs_under_the_node_api_logger_name(monkeypatch, caplog):
    monkeypatch.setattr(quality_mod, "_unusable_q_logged_at", float("-inf"))
    caplog.set_level(logging.WARNING, logger="edge.node_api")

    quality_mod.warn_unusable_quality("NODE9", 4)

    recs = [r for r in caplog.records if r.levelname == "WARNING"]
    assert [r.name for r in recs] == ["edge.node_api"]
    msg = recs[0].getMessage()
    assert "'NODE9'" in msg and " 4 " in msg and "60" in msg
