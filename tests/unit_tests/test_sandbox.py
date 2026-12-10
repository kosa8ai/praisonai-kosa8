"""Unit tests for Kosa8Sandbox against the fake kosa8 Cloud API (no network)."""

from __future__ import annotations

from importlib.metadata import entry_points
from pathlib import Path

import pytest
from praisonaiagents.sandbox import ResourceLimits, SandboxConfig, SandboxProtocol, SandboxStatus, SecurityPolicy

import praisonai_kosa8
from praisonai_kosa8 import AsyncKosa8Client, Kosa8Sandbox
from tests.fake_cloud import FakeCloud


@pytest.fixture(params=[True, False], ids=["files-api", "exec-files"])
def cloud(request: pytest.FixtureRequest, tmp_path: Path) -> FakeCloud:
    return FakeCloud(files_api=request.param, files_root=str(tmp_path))


def make(cloud: FakeCloud, tmp_path: Path, config: SandboxConfig | None = None, **kw: object) -> Kosa8Sandbox:
    client = AsyncKosa8Client(api_key=cloud.api_key, http_client=cloud.async_client(), files_root=str(tmp_path))
    config = config or SandboxConfig(sandbox_type="kosa8")
    config.working_dir = str(tmp_path)
    return Kosa8Sandbox(config, api_key=cloud.api_key, async_client=client, workspace=str(tmp_path), persist_dirs=(), **kw)


@pytest.fixture
async def sandbox(cloud: FakeCloud, tmp_path: Path):
    sb = make(cloud, tmp_path)
    await sb.start()
    yield sb
    await sb.stop()


def creates(cloud: FakeCloud) -> list[dict]:
    return [body for method, path, body in cloud.requests if method == "POST" and path == "/v1/sandboxes"]


# Registration ------------------------------------------------------------------


def test_exports() -> None:
    assert praisonai_kosa8.Kosa8Sandbox is Kosa8Sandbox
    assert praisonai_kosa8.__version__ == "0.1.2"


def test_entry_point_registered() -> None:
    eps = {ep.name: ep for ep in entry_points(group="praisonai.sandbox")}
    assert "kosa8" in eps
    assert eps["kosa8"].load() is Kosa8Sandbox


def test_praisonai_resolves_the_name() -> None:
    from praisonaiagents.sandbox._sandbox_bridge import resolve_sandbox_class

    assert resolve_sandbox_class("kosa8") is Kosa8Sandbox


def test_tools_run_on_accepts_the_name() -> None:
    from praisonaiagents.managed._compute_bridge import available_providers, resolve_compute

    assert "kosa8" in available_providers()
    adapter = resolve_compute("kosa8")
    assert adapter.provider_name == "kosa8"


def test_satisfies_protocol(cloud: FakeCloud, tmp_path: Path) -> None:
    sb = make(cloud, tmp_path)
    assert isinstance(sb, SandboxProtocol)
    assert sb.sandbox_type == "kosa8"
    assert sb.is_available


def test_unavailable_without_key(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KOSA8_API_KEY", raising=False)
    sb = Kosa8Sandbox()
    assert not sb.is_available
    assert sb.get_status()["api_key_set"] is False


async def test_start_without_key_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KOSA8_API_KEY", raising=False)
    with pytest.raises(RuntimeError, match="KOSA8_API_KEY"):
        await Kosa8Sandbox().start()


# Create body: template, lifetime, egress -----------------------------------------


async def test_default_create_blocks_egress(cloud: FakeCloud, tmp_path: Path) -> None:
    sb = make(cloud, tmp_path)
    await sb.start()
    body = creates(cloud)[-1]
    assert body["egress"] == {"internet": False}
    assert body["template"] == "python"
    assert body["ttl_s"] == 3600
    assert sb.sandbox_id and sb.sandbox_id.startswith("sbx_")
    await sb.stop()


@pytest.mark.parametrize(
    "config",
    [
        SandboxConfig(sandbox_type="kosa8", resource_limits=ResourceLimits(network_enabled=True)),
        SandboxConfig(sandbox_type="kosa8", security_policy=SecurityPolicy(allow_network=True)),
    ],
    ids=["limits", "policy"],
)
async def test_network_enabled_leaves_egress_open(cloud: FakeCloud, tmp_path: Path, config: SandboxConfig) -> None:
    sb = make(cloud, tmp_path, config)
    await sb.start()
    assert "egress" not in creates(cloud)[-1]
    await sb.stop()


async def test_explicit_egress_and_options(cloud: FakeCloud, tmp_path: Path) -> None:
    policy = {"allow": ["pypi.org", "files.pythonhosted.org"]}
    sb = make(cloud, tmp_path, egress=policy, template="node", region="eu-hel1", ttl_s=600, sleep_after_s=0)
    await sb.start()
    body = creates(cloud)[-1]
    assert body == {"template": "node", "region": "eu-hel1", "ttl_s": 600, "sleep_after_s": 0, "egress": policy}
    await sb.stop()


async def test_metadata_options(cloud: FakeCloud, tmp_path: Path) -> None:
    config = SandboxConfig(sandbox_type="kosa8", metadata={"kosa8_template": "base", "kosa8_ttl_s": 120})
    sb = make(cloud, tmp_path, config)
    await sb.start()
    body = creates(cloud)[-1]
    assert body["template"] == "base" and body["ttl_s"] == 120
    await sb.stop()


def test_bad_ttl_rejected() -> None:
    with pytest.raises(ValueError, match="ttl_s"):
        Kosa8Sandbox(ttl_s=5)


# Lifecycle ---------------------------------------------------------------------


async def test_stop_deletes_created_sandbox(cloud: FakeCloud, tmp_path: Path) -> None:
    sb = make(cloud, tmp_path)
    await sb.start()
    sid = sb.sandbox_id
    await sb.stop()
    assert cloud.sandboxes[sid]["state"] == "deleted"
    assert sb.sandbox_id is None and not sb.get_status()["running"]


async def test_attached_sandbox_is_not_deleted(cloud: FakeCloud, tmp_path: Path) -> None:
    owner = make(cloud, tmp_path)
    await owner.start()
    sid = owner.sandbox_id
    attached = make(cloud, tmp_path, sandbox_id=sid)
    await attached.start()
    assert len(creates(cloud)) == 1
    res = await attached.run_command("echo hi")
    assert res.stdout.strip() == "hi"
    await attached.stop()
    assert cloud.sandboxes[sid]["state"] == "running"
    await owner.stop()


async def test_reset_makes_a_new_sandbox(sandbox: Kosa8Sandbox, cloud: FakeCloud) -> None:
    first = sandbox.sandbox_id
    await sandbox.reset()
    assert sandbox.sandbox_id != first
    assert cloud.sandboxes[first]["state"] == "deleted"


async def test_cold_create_is_polled(tmp_path: Path) -> None:
    cloud = FakeCloud(files_root=str(tmp_path), boot_polls=2)
    sb = make(cloud, tmp_path)
    await sb.start()
    assert cloud.sandboxes[sb.sandbox_id]["state"] == "running"
    await sb.stop()


async def test_execute_starts_lazily(cloud: FakeCloud, tmp_path: Path) -> None:
    sb = make(cloud, tmp_path)
    res = await sb.execute("print(6 * 7)")
    assert res.success and res.stdout.strip() == "42"
    await sb.stop()


# Execution ---------------------------------------------------------------------


async def test_execute_python(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.execute("import sys\nprint('out')\nprint('err', file=sys.stderr)")
    assert res.status == SandboxStatus.COMPLETED
    assert res.exit_code == 0
    assert res.stdout.strip() == "out"
    assert res.stderr.strip() == "err"
    assert res.metadata["platform"] == "kosa8"
    assert res.metadata["sandbox_id"] == sandbox.sandbox_id


async def test_execute_large_code_goes_through(sandbox: Kosa8Sandbox) -> None:
    code = "x = " + repr("a" * 100_000) + "\nprint(len(x))"
    res = await sandbox.execute(code)
    assert res.success, res.error or res.stderr
    assert res.stdout.strip() == "100000"


async def test_execute_bash(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.execute("echo $((2 + 3))", language="bash")
    assert res.stdout.strip() == "5"


async def test_execute_failure(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.execute("raise SystemExit(3)")
    assert res.status == SandboxStatus.FAILED
    assert res.exit_code == 3


async def test_execute_unsupported_language(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.execute("x", language="cobol")
    assert res.status == SandboxStatus.FAILED
    assert "unsupported language" in (res.error or "")


async def test_timeout(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.run_command("sleep 5", limits=ResourceLimits(timeout_seconds=1))
    assert res.status == SandboxStatus.TIMEOUT
    assert "timeout" in (res.error or "").lower()


async def test_run_command_shell_and_list(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.run_command("echo a > f.txt && cat f.txt | tr a b")
    assert res.stdout.strip() == "b"
    res = await sandbox.run_command(["printf", "%s|", "two words", "$HOME"])
    assert res.stdout == "two words|$HOME|"


async def test_run_command_shell_kwarg(sandbox: Kosa8Sandbox) -> None:
    # PraisonAI's compute adapter calls run_command(command, shell=True).
    res = await sandbox.run_command("echo ok", shell=True)
    assert res.stdout.strip() == "ok"


async def test_env_and_working_dir(cloud: FakeCloud, tmp_path: Path) -> None:
    config = SandboxConfig(sandbox_type="kosa8", env={"A": "1", "B": "config"})
    sb = make(cloud, tmp_path, config)
    (tmp_path / "sub").mkdir()
    res = await sb.run_command('echo "$A $B" && pwd', env={"B": "call"}, working_dir="sub")
    lines = res.stdout.splitlines()
    assert lines[0] == "1 call"
    assert lines[1].endswith("/sub")
    await sb.stop()


async def test_payment_required_is_reported(sandbox: Kosa8Sandbox, cloud: FakeCloud) -> None:
    cloud.fail_exec_with = (402, {"error": "payment_required", "message": "pay", "agent_message": "Add a card first."})
    res = await sandbox.run_command("echo hi")
    assert res.status == SandboxStatus.FAILED
    assert res.error == "Add a card first."


async def test_api_error_is_a_failed_result(sandbox: Kosa8Sandbox, cloud: FakeCloud) -> None:
    cloud.fail_exec_with = (500, {"error": "internal", "message": "boom"})
    res = await sandbox.run_command("echo hi")
    assert res.status == SandboxStatus.FAILED
    assert res.error


# Files -------------------------------------------------------------------------


async def test_write_read_file(sandbox: Kosa8Sandbox, tmp_path: Path) -> None:
    assert await sandbox.write_file("dir/a.txt", "héllo")
    assert (tmp_path / "dir" / "a.txt").read_text() == "héllo"
    assert await sandbox.read_file("dir/a.txt") == "héllo"
    assert await sandbox.read_file(str(tmp_path / "dir" / "a.txt")) == "héllo"


async def test_binary_file(sandbox: Kosa8Sandbox) -> None:
    data = bytes(range(256)) * 10
    assert await sandbox.write_file("b.bin", data)
    assert await sandbox.read_file("b.bin") == data


async def test_read_missing_file(sandbox: Kosa8Sandbox) -> None:
    assert await sandbox.read_file("nope.txt") is None


async def test_list_files(sandbox: Kosa8Sandbox, tmp_path: Path) -> None:
    await sandbox.write_file("x/one.txt", "1")
    await sandbox.write_file("x/.hidden", "2")
    files = await sandbox.list_files("x")
    assert sorted(files) == sorted([f"{tmp_path}/x/one.txt", f"{tmp_path}/x/.hidden"])
    assert await sandbox.list_files("missing") == []


async def test_execute_file(sandbox: Kosa8Sandbox, tmp_path: Path) -> None:
    local = tmp_path.parent / f"{tmp_path.name}-script.py"
    local.write_text("import sys\nprint(' '.join(sys.argv[1:]))\n")
    try:
        res = await sandbox.execute_file(str(local), args=["a b", "c"])
    finally:
        local.unlink()
    assert res.success, res.stderr
    assert res.stdout.strip() == "a b c"


async def test_execute_missing_file(sandbox: Kosa8Sandbox) -> None:
    res = await sandbox.execute_file("/definitely/not/here.py")
    assert res.status == SandboxStatus.FAILED


# PraisonAI's compute adapter (tools_run_on="kosa8") ------------------------------


async def test_compute_adapter_runs_commands(cloud: FakeCloud, tmp_path: Path) -> None:
    from praisonaiagents.managed._sandbox_adapter import wrap_sandbox_instance

    sb = make(cloud, tmp_path)
    adapter = wrap_sandbox_instance(sb)
    assert adapter.provider_name == "kosa8"
    info = await adapter.provision(None)
    out = await adapter.execute(info.instance_id, "echo piped | tr a-z A-Z")
    assert out == {"stdout": "PIPED\n", "stderr": "", "exit_code": 0}
    sid = sb.sandbox_id
    await adapter.shutdown(info.instance_id)
    assert cloud.sandboxes[sid]["state"] == "deleted"
