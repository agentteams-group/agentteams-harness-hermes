"""Extend the pinned Hermes local terminal with a per-turn process principal."""

from pathlib import Path


path = Path("/opt/hermes-src/tools/environments/local.py")
source = path.read_text()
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
if "args, run_env = terminal_child(args, run_env)" not in source:
    if source.count(anchor) != 1 or source.count(snapshot) != 1:
        raise RuntimeError("Unexpected native Hermes local terminal")
    path.write_text(source.replace(anchor, replacement).replace(snapshot, excluded + snapshot))
