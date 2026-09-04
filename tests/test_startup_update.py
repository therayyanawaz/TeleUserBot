from __future__ import annotations

from types import SimpleNamespace

import main


def _completed(*, stdout: str = "", stderr: str = "", returncode: int = 0):
    return SimpleNamespace(stdout=stdout, stderr=stderr, returncode=returncode)


def test_startup_pull_disabled_by_config(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", False, raising=False)

    calls: list[list[str]] = []

    def fake_run(cmd, **_kwargs):
        calls.append(list(cmd))
        return _completed()

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is False
    assert calls == []


def test_startup_pull_skipped_on_dirty_working_tree(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", True, raising=False)

    calls: list[list[str]] = []

    def fake_run(cmd, **_kwargs):
        calls.append(list(cmd))
        if cmd[1] == "status":
            return _completed(stdout=" M main.py\n?? scratch.py\n")
        return _completed(stdout="Already up to date.")

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is False
    assert calls == [["git", "status", "--porcelain"]]


def test_startup_pull_runs_on_clean_tree_and_reports_update(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", True, raising=False)

    calls: list[list[str]] = []

    def fake_run(cmd, **_kwargs):
        calls.append(list(cmd))
        if cmd[1] == "status":
            return _completed(stdout="")
        return _completed(stdout="Updating abc123..def456\nFast-forward\n 1 file changed")

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is True
    assert calls == [["git", "status", "--porcelain"], ["git", "pull", "origin", "main"]]


def test_startup_pull_clean_tree_already_up_to_date(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", True, raising=False)

    def fake_run(cmd, **_kwargs):
        if cmd[1] == "status":
            return _completed(stdout="")
        return _completed(stdout="Already up to date.")

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is False


def test_startup_pull_clean_tree_pull_failure_returns_false(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", True, raising=False)

    def fake_run(cmd, **_kwargs):
        if cmd[1] == "status":
            return _completed(stdout="")
        return _completed(stderr="error: merge conflict", returncode=1)

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is False


def test_startup_pull_handles_missing_git(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", True, raising=False)

    def fake_run(_cmd, **_kwargs):
        raise FileNotFoundError("git not found")

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is False


def test_startup_pull_ignores_venv_noise_in_status(monkeypatch):
    monkeypatch.setattr(main.config, "AUTO_UPDATE_ON_STARTUP", True, raising=False)

    calls: list[list[str]] = []

    def fake_run(cmd, **_kwargs):
        calls.append(list(cmd))
        if cmd[1] == "status":
            return _completed(stdout=" M .venv/pyvenv.cfg\n")
        return _completed(stdout="Already up to date.")

    monkeypatch.setattr(main.subprocess, "run", fake_run)

    assert main._pull_latest_repo_version_on_startup() is False
    assert calls == [["git", "status", "--porcelain"], ["git", "pull", "origin", "main"]]
