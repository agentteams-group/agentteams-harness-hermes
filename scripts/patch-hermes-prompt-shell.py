"""Extend the pinned Hermes local terminal for per-turn identity and explicit stops."""

from pathlib import Path


anchor = """        args = [bash, *(["-l"] if login else []), "-c", cmd_string]
        self._recover_cwd()
"""
replacement = anchor + """        from hermes_matrix.prompt_origin import terminal_child
        args, run_env = terminal_child(args, run_env)
"""
snapshot = """    def _run_bash(self, cmd_string: str, *, login: bool = False, timeout: int = 120,
"""
excluded = """    def _snapshot_excluded_passthrough_names(self):
        names = super()._snapshot_excluded_passthrough_names()
        if os.getenv("AGENTTEAMS_HERMES_PROMPT_ORIGIN_SIGNER"):
            names = (*names, "AGENTTEAMS_PROMPT_ORIGIN_SOCKET", "AGENTTEAMS_AUTH_TOKEN_FILE")
        return names

"""
# TERM can let the shell run its next statement when a child exits first.
# Only an explicit interruption of an owned local shell requests a hard
# stop. Keep the native PGID ownership checks, wait and descendant sweep.
interrupt = """                    trace.interrupted()
                    _kill_and_join()
"""
mark = """                    trace.interrupted()
                    if getattr(proc, "_hermes_owned_pgid", None) is not None:
                        proc._agentteams_interrupted = True
                    _kill_and_join()
"""
terminate = "            os.killpg(pgid, signal.SIGTERM)"
stop = """            hard_stop = getattr(proc, "_agentteams_interrupted", False) and getattr(proc, "_hermes_owned_pgid", None) == pgid
            os.killpg(pgid, signal.SIGKILL if hard_stop else signal.SIGTERM)"""


def patch(directory):
    path = directory / "local.py"
    base = directory / "base.py"
    source = path.read_text()
    wait = base.read_text()
    if "args, run_env = terminal_child(args, run_env)" not in source:
        if source.count(anchor) != 1 or source.count(snapshot) != 1:
            raise RuntimeError("Unexpected native Hermes local terminal")
        source = source.replace(anchor, replacement).replace(snapshot, excluded + snapshot)
    if mark not in wait or stop not in source:
        if wait.count(interrupt) != 1 or source.count(terminate) != 1:
            raise RuntimeError("Unexpected native Hermes interrupt handling")
        wait = wait.replace(interrupt, mark)
        source = source.replace(terminate, stop)
    path.write_text(source)
    base.write_text(wait)


if __name__ == "__main__":
    patch(Path("/opt/hermes-src/tools/environments"))
