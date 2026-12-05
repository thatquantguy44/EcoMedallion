import plistlib
import subprocess
import sys
from pathlib import Path

SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "resources/dagster/macos/generate_monitor_agent.py"
)


def test_monitor_agent_is_configurable_and_does_not_overwrite(tmp_path):
    root = tmp_path / "runtime with spaces"
    (root / ".dagster").mkdir(parents=True)
    (root / ".venv/bin").mkdir(parents=True)
    (root / ".venv/bin/python").touch()
    (root / "resources/dagster/macos").mkdir(parents=True)
    (root / "resources/dagster/macos/check_macro_run.py").touch()
    output = tmp_path / "monitor.plist"
    args = [
        sys.executable,
        str(SCRIPT),
        "--root",
        str(root),
        "--output",
        str(output),
        "--zone",
        "Europe/London",
        "--deadline-hour",
        "11",
        "--interval",
        "900",
        "--not-before",
        "2026-12-06",
    ]
    assert subprocess.run(args, capture_output=True).returncode == 0
    data = plistlib.loads(output.read_bytes())
    assert data["StartInterval"] == 900
    assert "Europe/London" in data["ProgramArguments"]
    assert "2026-12-06" in data["ProgramArguments"]
    assert str(root / ".dagster") in data["ProgramArguments"]
    assert subprocess.run(args, capture_output=True).returncode != 0
