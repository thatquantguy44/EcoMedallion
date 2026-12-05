"""Generate, but do not install, portable macOS user launch agents."""

import argparse
import os
import plistlib
from pathlib import Path


def generate(root: Path, dagster_home: Path, out: Path, port: int):
    root, dagster_home, out = (
        p.expanduser().resolve() for p in (root, dagster_home, out)
    )
    if not 1 <= port <= 65535:
        raise ValueError("Port must be between 1 and 65535")
    wrapper = root / "resources/dagster/macos/dagster-service.sh"
    if not wrapper.is_file() or not (root / ".venv/bin/dagster-daemon").is_file():
        raise ValueError(
            "Expected an EcoMedallion checkout and Dagster virtual environment"
        )
    if not dagster_home.is_dir() or not (dagster_home / "dagster.yaml").is_file():
        raise ValueError("Expected an existing Dagster home with dagster.yaml")
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    for role in ("daemon", "webserver"):
        label = f"org.ecomedallion.dagster.{role}"
        data = {
            "Label": label,
            "ProgramArguments": ["/bin/bash", str(wrapper), role],
            "RunAtLoad": True,
            "KeepAlive": True,
            "ThrottleInterval": 30,
            "WorkingDirectory": str(root),
            "EnvironmentVariables": {
                "ECOMEDALLION_ROOT": str(root),
                "DAGSTER_HOME": str(dagster_home),
                "DAGSTER_WEB_PORT": str(port),
            },
            "StandardOutPath": str(dagster_home / f"{label}.out.log"),
            "StandardErrorPath": str(dagster_home / f"{label}.err.log"),
        }
        path = out / f"{label}.plist"
        # Fail rather than replacing an existing host configuration.
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, "wb") as f:
            plistlib.dump(data, f)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--dagster-home", required=True, type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--port", type=int, default=3000)
    args = parser.parse_args()
    generate(args.root, args.dagster_home, args.out, args.port)


if __name__ == "__main__":
    main()
