"""macOS service generation is portable and never installs or replaces agents."""

import importlib.util
import plistlib
from pathlib import Path
import pytest

SPEC = importlib.util.spec_from_file_location(
    "agent_generator",
    Path(__file__).resolve().parents[1]
    / "resources/dagster/macos/generate_launch_agents.py",
)
generator = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(generator)


def test_generated_agents_have_local_paths_and_no_credentials(tmp_path):
    root = tmp_path / "Example Project"
    (root / "resources/dagster/macos").mkdir(parents=True)
    (root / "resources/dagster/macos/dagster-service.sh").touch()
    (root / ".venv/bin").mkdir(parents=True)
    (root / ".venv/bin/dagster-daemon").touch()
    home = tmp_path / "Dagster Home"
    home.mkdir()
    (home / "dagster.yaml").touch()
    out = tmp_path / "agents"
    generator.generate(root, home, out, 3333)
    for role in ("daemon", "webserver"):
        path = out / f"org.ecomedallion.dagster.{role}.plist"
        payload = plistlib.loads(path.read_bytes())
        assert payload["ProgramArguments"] == [
            "/bin/bash",
            str(root / "resources/dagster/macos/dagster-service.sh"),
            role,
        ]
        assert payload["EnvironmentVariables"] == {
            "ECOMEDALLION_ROOT": str(root),
            "DAGSTER_HOME": str(home),
            "DAGSTER_WEB_PORT": "3333",
        }
        assert payload["KeepAlive"] and payload["RunAtLoad"]
        assert path.stat().st_mode & 0o777 == 0o600
    with pytest.raises(FileExistsError):
        generator.generate(root, home, out, 3333)
