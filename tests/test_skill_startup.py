from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from hermes_worker.config import WorkerConfig
from hermes_worker.worker import Worker


def test_one_invalid_skill_does_not_prevent_healthy_skill_copy(tmp_path):
    worker = Worker(WorkerConfig("test-worker", "http://unused", "key", "secret", install_dir=tmp_path))
    worker.sync = SimpleNamespace(local_dir=worker.config.workspace_dir, list_skills=lambda: ["broken", "healthy", "missing"])
    for name, content in [("broken", "---\nname: [broken\n---\n"), ("healthy", "# Healthy\n")]:
        path = worker.sync.local_dir / "skills" / name / "SKILL.md"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    with patch("hermes_worker.worker.report_warnings") as report:
        worker._sync_skills()
    assert (worker._hermes_home / "skills/healthy/SKILL.md").read_text() == "# Healthy\n"
    assert not (worker._hermes_home / "skills/broken").exists()
    assert len(report.call_args.args[0]) == 2
    for name in ["broken", "missing"]:
        path = worker.sync.local_dir / "skills" / name / "SKILL.md"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# Repaired\n")
    with patch("hermes_worker.worker.report_warnings") as report:
        worker._sync_skills()
    assert report.call_args.args[0] == []
    assert (worker._hermes_home / "skills/broken/SKILL.md").is_file()


def test_skill_listing_outage_does_not_escape_initialization(tmp_path):
    worker = Worker(WorkerConfig("test-worker", "http://unused", "key", "secret", install_dir=tmp_path))
    def unavailable():
        raise OSError("unavailable")
    worker.sync = SimpleNamespace(list_skills=unavailable)
    with patch("hermes_worker.worker.report_warnings") as report:
        worker._sync_skills()
    assert "Skill sync failed" in report.call_args.args[0][0]


def test_explicit_assignment_removal_keeps_published_and_local_skills(tmp_path):
    worker = Worker(WorkerConfig("test-worker", "http://unused", "key", "secret", install_dir=tmp_path))
    worker.sync = SimpleNamespace(local_dir=worker.config.workspace_dir, list_skills=lambda: ["builtin", "assigned"])
    for name in ("builtin", "assigned"):
        source = worker.sync.local_dir / "skills" / name / "SKILL.md"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text(f"# {name}\n")
    native = worker._hermes_home / "skills"
    (native / "local-only").mkdir(parents=True)
    runtime = worker.sync.local_dir / "runtime/runtime.yaml"
    runtime.parent.mkdir(parents=True)
    runtime.write_text("member: {runtime: hermes}\ndesired: {skills: [assigned]}\n")

    with patch("hermes_worker.worker.report_warnings"):
        assert worker._sync_skills()
        assert (native / "assigned/SKILL.md").is_file()
        runtime.write_text("member: {runtime: hermes}\ndesired: {}\n")
        assert worker._sync_skills()
        assert worker._sync_skills()

    assert (native / "builtin/SKILL.md").is_file()
    assert (native / "local-only").is_dir()
    assert not (native / "assigned").exists()
    assert (worker.sync.local_dir / "skills/assigned/SKILL.md").is_file()
