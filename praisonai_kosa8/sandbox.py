"""kosa8 Cloud sandbox backend for PraisonAI.

``Kosa8Sandbox`` implements PraisonAI's ``SandboxProtocol``. It is registered
under the ``praisonai.sandbox`` entry-point group as ``kosa8``, so once this
package is installed both of these use it:

* ``SandboxManager(SandboxConfig(sandbox_type="kosa8"))``
* ``Agent(..., tools_run_on="kosa8")`` (PraisonAI wraps a sandbox backend in
  its one-environment compute adapter)

Each ``Kosa8Sandbox`` is one kosa8 Cloud microVM. ``start()`` creates it,
``stop()`` deletes it. The network is cut off (``egress: {internet: false}``)
unless the config allows it (``ResourceLimits.network_enabled`` or
``SecurityPolicy.allow_network``) or ``network_enabled=True`` is passed.
"""

from __future__ import annotations

import asyncio
import os
import posixpath
import shlex
import time
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from praisonaiagents.sandbox import ResourceLimits, SandboxConfig, SandboxResult, SandboxStatus

from praisonai_kosa8._kosa8 import (
    CREATE_POLL_S,
    CREATE_WAIT_S,
    DEFAULT_PERSIST_DIRS,
    DEFAULT_WORKSPACE,
    AsyncKosa8Client,
    ExecOutput,
    Kosa8Error,
    Kosa8PaymentRequiredError,
    Kosa8TimeoutError,
    SandboxSession,
    _check_lifetime,
    _resolve_api_key,
    adownload,
    adrive,
    afiles_put,
    aupload,
)

DEFAULT_TEMPLATE = "python"
"""The ``python`` template has ``python3``, which ``execute()`` uses for Python code."""

DEFAULT_TTL_S = 3600
"""kosa8 Cloud deletes the sandbox after this many seconds even if ``stop()`` never runs."""

TIMEOUT_EXIT_CODE = 124

# Interpreter per language for execute(): the code goes in on stdin.
_INTERPRETERS: dict[str, str] = {
    "python": "python3 -",
    "python3": "python3 -",
    "py": "python3 -",
    "bash": "bash -s",
    "sh": "sh -s",
    "shell": "sh -s",
    "javascript": "node -",
    "js": "node -",
    "node": "node -",
}

_FILE_INTERPRETERS: dict[str, str] = {".py": "python3", ".sh": "sh", ".bash": "bash", ".js": "node", ".mjs": "node"}


def _read_local(path: str) -> bytes:
    with open(path, "rb") as fh:
        return fh.read()


def _meta(config: SandboxConfig | None, key: str, default: Any = None) -> Any:
    meta = getattr(config, "metadata", None) or {}
    return meta.get(key, default)


class Kosa8Sandbox:
    """A kosa8 Cloud microVM as a PraisonAI sandbox.

    Example:
        ```python
        from praisonaiagents.sandbox import SandboxConfig, SandboxManager

        manager = SandboxManager(SandboxConfig(sandbox_type="kosa8"))
        result = await manager.run_code("print(6 * 7)")  # KOSA8_API_KEY from the environment
        print(result.stdout)
        ```
    """

    #: How PraisonAI names this place in messages.
    display_name = "a kosa8 Cloud microVM"

    def __init__(
        self,
        config: SandboxConfig | None = None,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        template: str | None = None,
        region: str | None = None,
        ttl_s: int | None = None,
        sleep_after_s: int | None = None,
        network_enabled: bool | None = None,
        egress: Mapping[str, Any] | None = None,
        sandbox_id: str | None = None,
        async_client: AsyncKosa8Client | None = None,
        workspace: str = DEFAULT_WORKSPACE,
        persist_dirs: Sequence[str] = DEFAULT_PERSIST_DIRS,
        stream: bool | None = None,
        files_api: bool = True,
    ) -> None:
        """Configure a kosa8 Cloud sandbox; nothing is created until ``start()``.

        Args:
            config: PraisonAI ``SandboxConfig``. ``env``, ``working_dir``,
                ``resource_limits`` (timeout, network) and
                ``security_policy.allow_network`` are used. ``metadata`` may set
                ``kosa8_template``, ``kosa8_region``, ``kosa8_ttl_s`` and
                ``kosa8_egress``.
            api_key: kosa8 Cloud API key. Defaults to ``KOSA8_API_KEY``.
            base_url: API address. Defaults to ``KOSA8_CLOUD_URL`` or
                ``https://api.kosa8.com``.
            template: Template key (``GET /v1/templates``). Defaults to ``python``.
            region: Region id, or None for the org default.
            ttl_s: Seconds until kosa8 Cloud deletes the sandbox (60 s to 90
                days). Defaults to one hour, as a backstop to ``stop()``.
            sleep_after_s: Idle seconds before the sandbox sleeps (0 = never).
            network_enabled: Overrides the config. False (the default unless the
                config allows the network) creates the sandbox with
                ``egress: {internet: false}``.
            egress: A full kosa8 egress policy (``{internet, allow, deny,
                presets}``), sent as is; overrides ``network_enabled``.
            sandbox_id: Use an existing sandbox instead of creating one. It is
                not deleted by ``stop()``.
            async_client: An ``AsyncKosa8Client`` to use.
            workspace: The workspace directory (the files API reaches it).
            persist_dirs: Directories kept on the workspace disk on hosts that
                start each command in a fresh container.
            stream: ``None`` to stream exec output when the host offers it.
            files_api: ``False`` moves every file through exec.
        """
        self.config = config or SandboxConfig(sandbox_type="kosa8")
        self._api_key = api_key
        self._base_url = base_url
        self._template = template or _meta(config, "kosa8_template") or DEFAULT_TEMPLATE
        self._region = region or _meta(config, "kosa8_region")
        self._ttl_s = ttl_s if ttl_s is not None else _meta(config, "kosa8_ttl_s", DEFAULT_TTL_S)
        self._sleep_after_s = sleep_after_s
        _check_lifetime(self._ttl_s, None)
        if network_enabled is None:
            limits = getattr(self.config, "resource_limits", None)
            policy = getattr(self.config, "security_policy", None)
            network_enabled = bool(getattr(limits, "network_enabled", False) or getattr(policy, "allow_network", False))
        self._network_enabled = network_enabled
        self._egress = dict(egress) if egress is not None else _meta(config, "kosa8_egress")
        self._sandbox_id = sandbox_id
        self._owns_sandbox = sandbox_id is None
        self._stream = stream
        self._files_api = None if files_api else False
        self._async_client = async_client
        if async_client is not None and not files_api:
            async_client.files_api = False
        # An httpx.AsyncClient's connections belong to the loop that opened
        # them, so a client this backend made is remade on a new loop.
        self._owns_async_client = async_client is None
        self._async_loop: asyncio.AbstractEventLoop | None = None
        self._session = SandboxSession(workspace=workspace, persist_dirs=tuple(persist_dirs))
        wd = getattr(self.config, "working_dir", None) or workspace
        self._working_dir = wd if wd.startswith("/") else posixpath.join(workspace, wd)
        self._is_running = False

    # Identity ----------------------------------------------------------------

    @property
    def is_available(self) -> bool:
        """True when an API key is configured (``api_key`` or ``KOSA8_API_KEY``)."""
        try:
            _resolve_api_key(self._api_key)
        except Kosa8Error:
            return False
        return True

    @property
    def sandbox_type(self) -> str:
        return "kosa8"

    @property
    def sandbox_id(self) -> str | None:
        """The kosa8 sandbox id (``sbx_...``) once started."""
        return self._sandbox_id

    @property
    def async_client(self) -> AsyncKosa8Client:
        try:
            loop: asyncio.AbstractEventLoop | None = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        stale = self._owns_async_client and loop is not None and self._async_loop not in (None, loop)
        if self._async_client is None or stale:
            self._async_client = AsyncKosa8Client(self._api_key, base_url=self._base_url, stream=self._stream, files_api=self._files_api)
        if self._owns_async_client and loop is not None:
            self._async_loop = loop
        return self._async_client

    # Lifecycle ---------------------------------------------------------------

    def _create_body(self) -> dict[str, Any]:
        body: dict[str, Any] = {"template": self._template}
        if self._region:
            body["region"] = self._region
        if self._ttl_s is not None:
            body["ttl_s"] = self._ttl_s
        if self._sleep_after_s is not None:
            body["sleep_after_s"] = self._sleep_after_s
        if self._egress is not None:
            body["egress"] = self._egress
        elif not self._network_enabled:
            body["egress"] = {"internet": False}
        return body

    async def _create(self) -> str:
        client = self.async_client
        # The egress policy goes in the create itself, so the sandbox has no
        # network from its first frame (the shared client's create_sandbox
        # takes no egress, hence this request).
        r = await client._request("POST", "/v1/sandboxes", self._create_body(), timeout=max(client.timeout, 90.0))
        box = r["sandbox"]
        deadline = time.monotonic() + CREATE_WAIT_S
        try:
            while box.get("state") == "creating":
                if time.monotonic() >= deadline:
                    raise Kosa8TimeoutError(f"kosa8 sandbox {box['id']} was still starting after {CREATE_WAIT_S:.0f} s")
                await asyncio.sleep(CREATE_POLL_S)
                box = await client.get_sandbox(box["id"])
            if box.get("state") != "running":
                raise Kosa8Error(f"kosa8 sandbox {box['id']} did not start: {box.get('last_error') or box.get('state')}")
        except BaseException:
            try:
                await client.delete_sandbox(box["id"])
            except Kosa8Error:
                pass
            raise
        return str(box["id"])

    async def start(self) -> None:
        """Create the sandbox (or attach to ``sandbox_id``)."""
        if self._is_running:
            return
        if not self.is_available:
            raise RuntimeError("kosa8 Cloud needs an API key: set KOSA8_API_KEY or pass api_key=. Get one at https://app.kosa8.com/signup?utm_source=praisonai-kosa8 (plans from $1 a month)")
        if self._sandbox_id is None:
            self._sandbox_id = await self._create()
            self._owns_sandbox = True
        self._is_running = True
        if self._working_dir != self._session.workspace:
            out = await self._run(f"mkdir -p {shlex.quote(self._working_dir)}", cwd=self._session.workspace, timeout=60)
            if out.exit_code != 0:
                raise RuntimeError(f"could not create the working directory {self._working_dir}: {out.stderr.strip()}")

    async def stop(self) -> None:
        """Delete the sandbox if this object created it."""
        sid, owned = self._sandbox_id, self._owns_sandbox
        self._is_running = False
        if sid is not None and owned:
            self._sandbox_id = None
            await self.async_client.delete_sandbox(sid)

    async def cleanup(self) -> None:
        await self.stop()

    async def reset(self) -> None:
        """Delete the sandbox and start a fresh one (an attached sandbox is reattached)."""
        await self.stop()
        await self.start()

    def get_status(self) -> dict[str, Any]:
        return {
            "available": self.is_available,
            "type": self.sandbox_type,
            "running": self._is_running,
            "sandbox_id": self._sandbox_id,
            "template": self._template,
            "network_enabled": self._network_enabled if self._egress is None else None,
            "egress": self._egress,
            "working_dir": self._working_dir,
            "api_key_set": self.is_available,
        }

    # Execution ---------------------------------------------------------------

    def _timeout(self, limits: ResourceLimits | None) -> int | None:
        limits = limits or getattr(self.config, "resource_limits", None)
        t = getattr(limits, "timeout_seconds", None)
        return int(t) if t and t > 0 else None

    def _env(self, env: Mapping[str, str] | None) -> dict[str, str]:
        return {**(getattr(self.config, "env", None) or {}), **(env or {})}

    async def _run(
        self,
        command: str,
        *,
        cwd: str | None = None,
        env: Mapping[str, str] | None = None,
        timeout: int | None = None,
        stdin: bytes | None = None,
    ) -> ExecOutput:
        client = self.async_client
        sid = self._sandbox_id
        assert sid is not None
        op = self._session.command_op(command, cwd=cwd or self._working_dir, env=env, timeout=timeout, stdin=stdin)
        return await adrive(op, lambda req: client.exec(sid, req), afiles_put(client, self._session, sid))

    async def _result(
        self,
        command: str,
        *,
        limits: ResourceLimits | None,
        env: Mapping[str, str] | None,
        working_dir: str | None,
        stdin: bytes | None = None,
        meta: dict[str, Any] | None = None,
    ) -> SandboxResult:
        execution_id = str(uuid.uuid4())
        started = time.time()
        timeout = self._timeout(limits)
        metadata = {"platform": "kosa8", **(meta or {})}

        def done(**kw: Any) -> SandboxResult:
            now = time.time()
            if self._sandbox_id:
                metadata["sandbox_id"] = self._sandbox_id
            return SandboxResult(
                execution_id=execution_id,
                started_at=started,
                completed_at=now,
                duration_seconds=now - started,
                metadata=metadata,
                **kw,
            )

        try:
            if not self._is_running:
                await self.start()
            cwd = working_dir if working_dir is None or working_dir.startswith("/") else posixpath.join(self._working_dir, working_dir)
            out = await self._run(command, cwd=cwd, env=self._env(env), timeout=timeout, stdin=stdin)
        except Kosa8TimeoutError as e:
            return done(status=SandboxStatus.TIMEOUT, exit_code=TIMEOUT_EXIT_CODE, error=str(e))
        except Kosa8PaymentRequiredError as e:
            return done(status=SandboxStatus.FAILED, error=e.agent_message or str(e))
        except (Kosa8Error, ValueError, RuntimeError) as e:
            return done(status=SandboxStatus.FAILED, error=str(e))
        if out.truncated:
            metadata["truncated"] = True
        if out.timed_out:
            return done(
                status=SandboxStatus.TIMEOUT,
                exit_code=out.exit_code if out.exit_code is not None else TIMEOUT_EXIT_CODE,
                stdout=out.stdout,
                stderr=out.stderr,
                error=f"Execution exceeded timeout of {timeout}s",
            )
        status = SandboxStatus.COMPLETED if out.exit_code == 0 else SandboxStatus.FAILED
        return done(status=status, exit_code=out.exit_code, stdout=out.stdout, stderr=out.stderr)

    async def execute(
        self,
        code: str,
        language: str = "python",
        limits: ResourceLimits | None = None,
        env: dict[str, str] | None = None,
        working_dir: str | None = None,
    ) -> SandboxResult:
        """Run code in the sandbox. Python, bash/sh and JavaScript (node) are
        supported; the code is passed on stdin, so it has no length limit."""
        interp = _INTERPRETERS.get((language or "python").lower())
        if interp is None:
            now = time.time()
            return SandboxResult(
                status=SandboxStatus.FAILED,
                error=f"kosa8 sandbox: unsupported language {language!r}; use one of {sorted(set(_INTERPRETERS))}",
                started_at=now,
                completed_at=now,
                metadata={"platform": "kosa8", "language": language},
            )
        return await self._result(
            interp, limits=limits, env=env, working_dir=working_dir, stdin=code.encode("utf-8"), meta={"language": language}
        )

    async def execute_file(
        self,
        file_path: str,
        args: list[str] | None = None,
        limits: ResourceLimits | None = None,
        env: dict[str, str] | None = None,
    ) -> SandboxResult:
        """Upload a local file into the sandbox and run it with its interpreter
        (by extension: .py, .sh, .bash, .js, .mjs; others are run directly)."""
        try:
            data = await asyncio.to_thread(_read_local, file_path)
        except OSError as e:
            now = time.time()
            return SandboxResult(
                status=SandboxStatus.FAILED,
                error=f"Could not read file {file_path!r}: {e}",
                started_at=now,
                completed_at=now,
                metadata={"platform": "kosa8", "file": file_path},
            )
        if not self._is_running:
            try:
                await self.start()
            except (Kosa8Error, RuntimeError) as e:
                now = time.time()
                return SandboxResult(
                    status=SandboxStatus.FAILED, error=str(e), started_at=now, completed_at=now, metadata={"platform": "kosa8"}
                )
        name = os.path.basename(file_path) or "script"
        remote = f"{self._session.workspace.rstrip('/')}/.praisonai/{uuid.uuid4().hex[:8]}-{name}"
        if not await self.write_file(remote, data):
            now = time.time()
            return SandboxResult(
                status=SandboxStatus.FAILED,
                error=f"Could not upload {file_path!r} to the sandbox",
                started_at=now,
                completed_at=now,
                metadata={"platform": "kosa8", "file": file_path},
            )
        interp = _FILE_INTERPRETERS.get(os.path.splitext(name)[1].lower())
        argv = ([interp] if interp else []) + [remote] + list(args or [])
        if interp is None:
            argv = ["sh", "-c", 'chmod +x "$0" && exec "$0" "$@"', *argv]
        return await self._result(
            shlex.join(argv), limits=limits, env=env, working_dir=None, meta={"file": file_path, "remote_path": remote}
        )

    async def run_command(
        self,
        command: str | list[str],
        limits: ResourceLimits | None = None,
        env: dict[str, str] | None = None,
        working_dir: str | None = None,
        shell: bool = True,
    ) -> SandboxResult:
        """Run a command. A string runs through the shell (pipes, redirects and
        ``&&`` work); a list is quoted argument by argument."""
        if isinstance(command, (list, tuple)):
            command = shlex.join([str(a) for a in command])
        return await self._result(command, limits=limits, env=env, working_dir=working_dir)

    # Files -------------------------------------------------------------------

    def _abs(self, path: str) -> str:
        return path if path.startswith("/") else posixpath.join(self._working_dir, path)

    async def write_file(self, path: str, content: str | bytes) -> bool:
        """Write a file (parent directories are created). Relative paths are
        under the working directory."""
        if not self._is_running:
            await self.start()
        data = content.encode("utf-8") if isinstance(content, str) else bytes(content)
        sid = self._sandbox_id
        assert sid is not None
        try:
            err = await aupload(self.async_client, self._session, sid, self._abs(path), data)
        except (Kosa8Error, ValueError):
            return False
        return err is None

    async def read_file(self, path: str) -> str | bytes | None:
        """Read a file: ``str`` when it is UTF-8, else ``bytes``; None when it
        cannot be read."""
        if not self._is_running:
            await self.start()
        sid = self._sandbox_id
        assert sid is not None
        try:
            res = await adownload(self.async_client, self._session, sid, self._abs(path))
        except (Kosa8Error, ValueError):
            return None
        if res.content is None:
            return None
        try:
            return res.content.decode("utf-8")
        except UnicodeDecodeError:
            return res.content

    async def list_files(self, path: str = "/") -> list[str]:
        """Absolute paths of the entries in a directory (not recursive)."""
        if not self._is_running:
            await self.start()
        target = self._abs(path)
        script = (
            f"cd {shlex.quote(target)} 2>/dev/null || exit 2; "
            'for f in * .[!.]* ..?*; do [ -e "$f" ] || [ -L "$f" ] && printf "%s\\n" "$f"; done; exit 0'
        )
        try:
            out = await self._run(script, cwd="/", timeout=60)
        except (Kosa8Error, ValueError):
            return []
        if out.exit_code != 0:
            return []
        base = target.rstrip("/") or ""
        return [f"{base}/{name}" for name in out.stdout.splitlines() if name]
