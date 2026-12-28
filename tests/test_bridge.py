"""Tests for hermes worker config bridging."""

from __future__ import annotations

import tempfile
from unittest.mock import patch
from pathlib import Path

import yaml
import pytest

import hermes_worker.bridge as bridge_module
from hermes_worker.bridge import bridge_openclaw_to_hermes


@pytest.fixture(autouse=True)
def isolated_runtime_projection(monkeypatch):
    with patch.dict(bridge_module.os.environ):
        monkeypatch.delenv("TEAMHARNESS_RUNTIME_CONFIG", raising=False)
        yield


def test_standalone_workspace_gets_reporting_rules_without_team_or_stale_identity(tmp_path):
    runtime = tmp_path / 'runtime/runtime.yaml'
    runtime.parent.mkdir()
    runtime.write_text(yaml.safe_dump({'member': {'runtime': 'hermes', 'role': 'standalone'},
                                       'desired': {'promptSource': 'workspace-v1'}}))
    home = tmp_path / '.hermes'
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), home, soul='stale identity')
    prompt = (home / 'SOUL.md').read_text()
    assert 'agt time --room' in prompt and '--sender' in prompt
    assert 'trusted Matrix' in prompt
    assert 'stale identity' not in prompt


def test_agent_approval_mode_maps_to_native_settings(tmp_path, monkeypatch):
    home = tmp_path / '.hermes'
    runtime = tmp_path / 'runtime/runtime.yaml'
    runtime.parent.mkdir()
    for mode, native in [('allow', 'off'), ('ask', 'manual')]:
        runtime.write_text(yaml.safe_dump({'member': {'runtime': 'hermes'}, 'desired': {'approvalMode': mode}}))
        bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), home)
        config = yaml.safe_load((home / 'config.yaml').read_text())
        assert config['approvals']['mode'] == native
        assert 'HERMES_YOLO_MODE="0"' in (home / '.env').read_text()


def test_native_home_channel_is_projected_without_a_no_home_onboarding_tip():
    config = _make_openclaw_cfg(vision=False)
    assert bridge_module._matrix_env(config)["MATRIX_HOME_CHANNEL"] == "disabled"
    config["channels"]["matrix"]["homeRoomId"] = "!personal:test"
    assert bridge_module._matrix_env(config)["MATRIX_HOME_CHANNEL"] == "!personal:test"


def _make_openclaw_cfg(*, vision: bool) -> dict:
    model_input = ["text", "image"] if vision else ["text"]
    return {
        "channels": {
            "matrix": {
                "homeserver": "http://agentteams-controller:6167",
                "accessToken": "tok",
                "userId": "@alice:matrix.local",
            }
        },
        "models": {
            "providers": {
                "gw": {
                    "baseUrl": "http://aigw:8080/v1",
                    "apiKey": "key123",
                    "models": [
                        {
                            "id": "qwen3.5-plus",
                            "name": "qwen3.5-plus",
                            "contextWindow": 200000,
                            "input": model_input,
                        }
                    ],
                }
            }
        },
        "agents": {
            "defaults": {
                "model": {
                    "primary": "gw/qwen3.5-plus",
                }
            }
        },
    }


def _bridge_and_read(openclaw_cfg: dict, initial_config: dict | None = None) -> dict:
    with tempfile.TemporaryDirectory() as tmpdir:
        hermes_home = Path(tmpdir) / ".hermes"
        hermes_home.mkdir(parents=True, exist_ok=True)
        if initial_config is not None:
            (hermes_home / "config.yaml").write_text(
                yaml.safe_dump(initial_config, sort_keys=False)
            )
        bridge_openclaw_to_hermes(openclaw_cfg, hermes_home)
        return yaml.safe_load((hermes_home / "config.yaml").read_text())


def test_matrix_delegation_returns_before_the_originating_message_closes():
    config = _bridge_and_read(_make_openclaw_cfg(vision=False), {"delegation": {"max_depth": 2}})
    assert config["delegation"] == {"max_depth": 2, "gateway_mode": "inline"}


def test_team_task_tools_use_projected_scope_and_actual_process(tmp_path, monkeypatch):
    monkeypatch.delenv("TEAMHARNESS_RUNTIME_CONFIG", raising=False)
    runtime = tmp_path / "runtime/runtime.yaml"
    runtime.parent.mkdir()
    runtime.write_text(yaml.safe_dump({"member": {"runtime": "hermes", "role": "worker"}, "team": {"name": "team-a"}}))
    monkeypatch.setenv("AGENTTEAMS_PROCESS_ID", "actual-start")
    monkeypatch.setenv("AGENTTEAMS_AGENT_ROLE", "standalone")
    home = tmp_path / ".hermes"
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), home)
    config = yaml.safe_load((home / "config.yaml").read_text())
    server = config["mcp_servers"]["teamharness"]
    assert server["env"]["AGENTTEAMS_PROCESS_ID"] == "actual-start"
    assert server["env"]["AGENTTEAMS_AGENT_ROLE"] == "worker"
    assert server["env"]["TEAMHARNESS_RUNTIME_CONFIG"] == str(runtime)

    assert bridge_module.os.environ["TEAMHARNESS_RUNTIME_CONFIG"] == str(runtime)
    assert server["env"]["TEAMHARNESS_SHARED_DIR"] == str(tmp_path / "shared")
    config["mcp_servers"]["custom"] = {"command": "custom-mcp"}
    (home / "config.yaml").write_text(yaml.safe_dump(config))
    runtime.write_text(yaml.safe_dump({"member": {"runtime": "hermes", "role": "standalone"}}))
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), home)
    config = yaml.safe_load((home / "config.yaml").read_text())
    files = config["mcp_servers"]["teamharness"]
    assert files["tools"] == {"include": ["artifact", "filesync"]}
    assert files["env"]["TEAMHARNESS_SHARED_DIR"] == str(tmp_path / "shared")
    assert config["mcp_servers"]["custom"] == {"command": "custom-mcp"}


def test_manager_has_common_task_tools_without_team_membership(tmp_path, monkeypatch):
    monkeypatch.delenv("TEAMHARNESS_RUNTIME_CONFIG", raising=False)
    runtime = tmp_path / "runtime/runtime.yaml"
    runtime.parent.mkdir()
    runtime.write_text(yaml.safe_dump({"member": {"runtime": "hermes", "role": "manager"}}))
    home = tmp_path / ".hermes"
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), home)
    config = yaml.safe_load((home / "config.yaml").read_text())
    assert config["mcp_servers"]["teamharness"]["env"]["AGENTTEAMS_AGENT_ROLE"] == "manager"
    assert config["mcp_servers"]["teamharness"]["env"]["TEAMHARNESS_RUNTIME_CONFIG"] == str(runtime)


def test_managed_terminal_uses_worker_workspace_instead_of_private_runtime_directory(tmp_path):
    runtime = tmp_path / "runtime/runtime.yaml"
    runtime.parent.mkdir()
    runtime.write_text(yaml.safe_dump({"member": {"runtime": "hermes", "role": "worker"}}))
    home = tmp_path / ".hermes"
    home.mkdir()
    (home / "config.yaml").write_text(yaml.safe_dump({"terminal": {"cwd": "/old-harness/private", "timeout": 123}}))
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), home)
    terminal = yaml.safe_load((home / "config.yaml").read_text())["terminal"]
    assert terminal["cwd"] == str(tmp_path)
    assert terminal["timeout"] == 123


def test_manager_role_is_bound_to_native_system_prompt(tmp_path, monkeypatch):
    monkeypatch.setenv("AGENTTEAMS_AGENT_ROLE", "manager")
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), tmp_path,
                             soul="Your administrator prefers concise answers.",
                             agents_md="You are the TeamHarness Manager. Delegate team work to the Leader.")
    soul = (tmp_path / "SOUL.md").read_text()
    assert "You are the TeamHarness Manager." in soul
    assert "Your administrator prefers concise answers." in soul
    bridge_openclaw_to_hermes(_make_openclaw_cfg(vision=False), tmp_path, soul=soul,
                             agents_md="You are the TeamHarness Manager. Delegate team work to the Leader.")
    assert (tmp_path / "SOUL.md").read_text() == soul


def test_native_transport_receives_group_members_without_expanding_dm_access(tmp_path, monkeypatch):
    from hermes_matrix.policies import DualAllowList
    config = _make_openclaw_cfg(vision=False)
    config["channels"]["matrix"]["dm"] = {"allowFrom": ["@admin:matrix.local"]}
    config["channels"]["matrix"]["groupAllowFrom"] = ["@leader:matrix.local"]
    bridge_openclaw_to_hermes(config, tmp_path)
    for key, value in bridge_module._read_env_file(tmp_path / ".env").items():
        monkeypatch.setenv(key, value)
    policy = DualAllowList.from_env()
    assert policy.permits("@leader:matrix.local", is_dm=False)
    assert not policy.permits("@leader:matrix.local", is_dm=True)
    assert "@leader:matrix.local" in bridge_module._read_env_file(tmp_path / ".env")["MATRIX_ALLOWED_USERS"]


def test_bridge_writes_auxiliary_vision_config(monkeypatch) -> None:
    monkeypatch.setattr(bridge_module, "_is_in_container", lambda: False)

    config = _bridge_and_read(
        _make_openclaw_cfg(vision=True),
        initial_config={
            "auxiliary": {
                "vision": {
                    "timeout": 42,
                    "download_timeout": 7,
                }
            }
        },
    )

    vision = config["auxiliary"]["vision"]
    assert vision["provider"] == "custom"
    assert vision["model"] == "qwen3.5-plus"
    assert vision["base_url"] == "http://aigw:18080/v1"
    assert vision["api_key"] == "key123"
    assert vision["timeout"] == 42
    assert vision["download_timeout"] == 7


def test_bridge_explicit_responses_transport_uses_named_provider(monkeypatch):
    monkeypatch.setattr(bridge_module, "_is_in_container", lambda: False)
    monkeypatch.setenv("HERMES_API_MODE", "codex_responses")
    config = _bridge_and_read(_make_openclaw_cfg(vision=False), initial_config={
        "providers": {"personal": {"api": "https://personal.example/v1"}},
    })
    assert config["model"]["provider"] == "custom:agentteams-gateway"
    assert config["providers"]["agentteams-gateway"] == {
        "api": "http://aigw:18080/v1", "transport": "codex_responses",
        "key_env": "OPENAI_API_KEY", "default_model": "qwen3.5-plus",
    }
    assert config["providers"]["personal"]["api"] == "https://personal.example/v1"


def test_bridge_skips_auxiliary_vision_for_text_only_model(monkeypatch) -> None:
    monkeypatch.setattr(bridge_module, "_is_in_container", lambda: False)

    config = _bridge_and_read(_make_openclaw_cfg(vision=False))

    assert "auxiliary" not in config or "vision" not in config["auxiliary"]


def test_bridge_enables_debug_logging_when_matrix_debug_set(monkeypatch) -> None:
    monkeypatch.setenv("AGENTTEAMS_MATRIX_DEBUG", "1")

    config = _bridge_and_read(
        _make_openclaw_cfg(vision=False),
        initial_config={
            "logging": {
                "max_size_mb": 12,
                "backup_count": 9,
            }
        },
    )

    assert config["logging"]["level"] == "DEBUG"
    assert config["logging"]["max_size_mb"] == 12
    assert config["logging"]["backup_count"] == 9


def test_bridge_enables_agentteams_matrix_plugin() -> None:
    config = _bridge_and_read(
        _make_openclaw_cfg(vision=False),
        initial_config={
            "plugins": {
                "enabled": ["other-plugin"],
                "disabled": ["platforms/matrix", "matrix-platform", "legacy-plugin"],
            }
        },
    )

    assert config["plugins"]["enabled"] == ["other-plugin", "platforms/matrix"]
    assert config["plugins"]["disabled"] == ["legacy-plugin"]


def test_gpt_tool_transport_respects_explicit_mode(monkeypatch):
    monkeypatch.delenv("HERMES_API_MODE", raising=False)
    config = _make_openclaw_cfg(vision=False)
    config["agents"]["defaults"]["model"]["primary"] = "gw/gpt-6.3-astra"
    config["models"]["providers"]["gw"]["models"][0]["id"] = "gpt-6.3-astra"
    assert _bridge_and_read(config)["model"]["provider"] == "custom:agentteams-gateway"
    monkeypatch.setenv("HERMES_API_MODE", "chat_completions")
    assert _bridge_and_read(config)["model"]["provider"] == "custom"
