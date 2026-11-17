"""Live tests against kosa8 Cloud.

Skipped unless KOSA8_API_KEY is set. Each test creates a sandbox (template
from KOSA8_TEMPLATE, default ``python``, deleted by kosa8 Cloud after 10
minutes at the latest) and deletes it at the end.
"""

from __future__ import annotations

import os

import pytest
from praisonaiagents.sandbox import ResourceLimits, SandboxConfig, SandboxManager, SandboxStatus

from praisonai_kosa8 import Kosa8Sandbox

pytestmark = pytest.mark.skipif(not os.environ.get("KOSA8_API_KEY"), reason="KOSA8_API_KEY is not set")

TEMPLATE = os.environ.get("KOSA8_TEMPLATE", "python")


def config(**kw: object) -> SandboxConfig:
    return SandboxConfig(sandbox_type="kosa8", metadata={"kosa8_template": TEMPLATE, "kosa8_ttl_s": 600}, **kw)


async def test_manager_runs_code() -> None:
    res = await SandboxManager(config()).run_code("print(6 * 7)")
    assert res.success, res.error or res.stderr
    assert res.stdout.strip() == "42"


async def test_commands_files_and_egress() -> None:
    sb = Kosa8Sandbox(config())
    await sb.start()
    try:
        assert sb.sandbox_id
        res = await sb.run_command("echo hi | tr a-z A-Z")
        assert res.stdout.strip() == "HI"
        assert await sb.write_file("notes/a.txt", "hello")
        assert await sb.read_file("notes/a.txt") == "hello"
        assert "/workspace/notes/a.txt" in await sb.list_files("notes")
        data = bytes(range(256))
        assert await sb.write_file("/tmp/b.bin", data)
        assert await sb.read_file("/tmp/b.bin") == data
        # The network is off by default.
        net = await sb.execute(
            "import urllib.request\ntry:\n    urllib.request.urlopen('https://example.com', timeout=5)\n    print('open')\n"
            "except Exception as e:\n    print('blocked')",
            limits=ResourceLimits(timeout_seconds=30),
        )
        assert net.stdout.strip() == "blocked"
        t = await sb.run_command("sleep 10", limits=ResourceLimits(timeout_seconds=2))
        assert t.status == SandboxStatus.TIMEOUT
    finally:
        await sb.stop()


async def test_network_enabled() -> None:
    sb = Kosa8Sandbox(config(), network_enabled=True)
    try:
        res = await sb.execute(
            "import urllib.request\nprint(urllib.request.urlopen('https://example.com', timeout=10).status)",
            limits=ResourceLimits(timeout_seconds=30),
        )
        assert res.stdout.strip() == "200", res.stderr
    finally:
        await sb.stop()
