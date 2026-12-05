"""Provisioning refuses dirty sources and never replaces a runtime."""

import os
import subprocess
import sys
from pathlib import Path

SCRIPT = (
    Path(__file__).resolve().parents[1] / "resources/dagster/macos/provision_runtime.py"
)


def test_provision_rebases_checkout_paths_and_protects_runtime(tmp_path):
    src = tmp_path / "source with spaces"
    src.mkdir()

    def git(*args):
        subprocess.run(["git", *args], cwd=src, check=True, capture_output=True)

    git("init")
    (src / "resources/dagster").mkdir(parents=True)
    (src / "resources/dagster/dagster.yaml").write_text("telemetry: {}\n")
    (src / "config").mkdir()
    (src / "config/config.yaml").write_text("private: test\n")
    git("add", ".")
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.invalid",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.invalid",
    }
    subprocess.run(
        ["git", "commit", "-m", "test"],
        cwd=src,
        env=env,
        check=True,
        capture_output=True,
    )
    (src / ".venv/bin").mkdir(parents=True)
    (src / ".venv/lib/python3.12/site-packages").mkdir(parents=True)
    (src / ".venv/bin/tool").write_text(str(src) + "/.venv/bin/python\n")
    (src / ".venv/lib/python3.12/site-packages/example.pth").write_text(
        str(src) + "/src\n"
    )
    (src / "worker.env").write_text("ROOT=" + str(src) + "\n")
    (src / ".env").write_text("ROOT=" + str(src) + "\n")
    # Model normally ignored local runtime files.
    git("config", "core.excludesFile", str(tmp_path / "excludes"))
    (tmp_path / "excludes").write_text(".venv/\nworker.env\n.env\n")
    target = tmp_path / "runtime destination"
    args = [sys.executable, str(SCRIPT), "--source", str(src), "--target", str(target)]
    result = subprocess.run(args, text=True, capture_output=True)
    assert result.returncode == 0, result.stderr
    assert str(target) in (target / ".venv/bin/tool").read_text()
    assert str(target) in (target / "worker.env").read_text()
    assert (target / "worker.env").stat().st_mode & 0o777 == 0o600
    assert (target / ".dagster/dagster.yaml").is_file()
    assert subprocess.run(args, capture_output=True).returncode != 0


def test_rejects_runtime_inside_source(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    args = [
        sys.executable,
        str(SCRIPT),
        "--source",
        str(source),
        "--target",
        str(source / "runtime"),
    ]
    assert subprocess.run(args, capture_output=True).returncode != 0
    assert not (source / "runtime").exists()
