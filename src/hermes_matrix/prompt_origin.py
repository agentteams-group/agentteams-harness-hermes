"""Keep the Hermes terminal principal separate from the live Matrix relay."""

import asyncio
from contextlib import asynccontextmanager, nullcontext
from contextvars import ContextVar
from itertools import count
import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
from threading import Event


SIGNER_ENV = "AGENTTEAMS_HERMES_PROMPT_ORIGIN_SIGNER"
SOCKET_ENV = "AGENTTEAMS_PROMPT_ORIGIN_SOCKET"
_principal = ContextVar("hermes_prompt_origin", default=None)
_serial = asyncio.Lock()
_uids = count(20000)


@asynccontextmanager
async def terminal_turn(event_id):
    signer = os.getenv(SIGNER_ENV)
    if not signer:
        yield
        return
    info = Path(signer).stat()
    home = Path(os.environ["AGENTTEAMS_WORKER_HOME"]).resolve()
    if (os.geteuid() != 0 or not stat.S_ISSOCK(info.st_mode) or info.st_uid != 0
            or info.st_mode & 0o077 or home.is_relative_to("/root")):
        raise RuntimeError("Protected Hermes requires a dedicated home and a root-only signer")
    async with _serial, _native_turn(home, signer, event_id):
        yield


@asynccontextmanager
async def _native_turn(home, signer, event_id):
    uid = next(_uids)
    if uid >= 60000:
        raise RuntimeError("Protected Hermes exhausted its per-turn principals")
    home.chmod(0o755)
    if home.parent.is_relative_to("/opt/agent-data"):
        home.parent.chmod(0o755)
    workspace = home / "workspace"
    cache = Path(os.environ["HERMES_HOME"]) / "cache" / "terminal"
    for directory in (workspace, cache):
        directory.mkdir(parents=True, exist_ok=True)
        for parent in directory.parents:
            if not parent.is_relative_to(home):
                break
            parent.chmod(0o755)
        for _, dirs, files, fd in os.fwalk(directory, follow_symlinks=False):
            os.fchown(fd, uid, 1000)
            for child in (*dirs, *files):
                os.chown(child, uid, 1000, dir_fd=fd, follow_symlinks=False)
    revoked = Event()
    agent = os.getenv("AGENTTEAMS_WORKER_CR_NAME") or os.environ["AGENTTEAMS_WORKER_NAME"]
    from agentteams_prompt_origin import prompt_origin_relay
    relay = (prompt_origin_relay(signer, agent, event_id, uid, active=lambda: not revoked.is_set())
             if event_id else nullcontext())
    with TemporaryDirectory(prefix="at-hermes-terminal-", dir="/tmp") as private, relay as socket:
        directory = Path(private)
        directory.chmod(0o711)
        token = directory / "token"
        token.write_bytes(Path(os.getenv("AGENTTEAMS_AUTH_TOKEN_FILE") or "/var/run/secrets/agentteams/token").read_bytes())
        os.chown(token, uid, 1000)
        token.chmod(0o400)
        state = _principal.set((uid, str(token), socket, revoked))
        try:
            yield
        finally:
            revoked.set()
            _principal.reset(state)


def revoke():
    if launch := _principal.get():
        launch[3].set()


def terminal_child(args, environment):
    if not os.getenv(SIGNER_ENV):
        return args, environment
    launch = _principal.get()
    if not launch:
        raise RuntimeError("Hermes terminal requires a native turn principal")
    uid, token, socket, _ = launch
    environment.pop(SIGNER_ENV, None)
    environment.pop("AGENTTEAMS_AUTH_TOKEN", None)
    environment.update(AGENTTEAMS_AUTH_TOKEN_FILE=token, AGENTTEAMS_PROMPT_ORIGIN_SOCKET=socket or "")
    return ["setpriv", "--reuid", str(uid), "--regid", "1000", "--clear-groups",
            "--no-new-privs", *args], environment
