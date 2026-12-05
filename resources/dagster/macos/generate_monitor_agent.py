"""Generate an opt-in local missed-run monitor launch agent."""

import argparse
import os
import plistlib
from pathlib import Path
from datetime import date


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--zone", default="America/New_York")
    p.add_argument("--deadline-hour", type=int, default=10, choices=range(24))
    p.add_argument("--interval", type=int, default=1800)
    p.add_argument("--not-before", type=date.fromisoformat)
    a = p.parse_args()
    root = a.root.expanduser().resolve(strict=True)
    home = root / ".dagster"
    script = root / "resources/dagster/macos/check_macro_run.py"
    python = root / ".venv/bin/python"
    if (
        not home.is_dir()
        or not script.is_file()
        or not python.is_file()
        or a.interval < 300
    ):
        raise SystemExit("Invalid runtime or monitor interval")
    label = "org.ecomedallion.dagster.monitor"
    body = {
        "Label": label,
        "ProgramArguments": [
            str(python),
            str(script),
            "--dagster-home",
            str(home),
            "--zone",
            a.zone,
            "--deadline-hour",
            str(a.deadline_hour),
            "--notify",
        ],
        "RunAtLoad": True,
        "StartInterval": a.interval,
        "StandardOutPath": str(home / (label + ".out.log")),
        "StandardErrorPath": str(home / (label + ".err.log")),
    }
    if a.not_before is not None:
        body["ProgramArguments"].extend(["--not-before", a.not_before.isoformat()])
    fd = os.open(a.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as f:
        plistlib.dump(body, f)
    print("Monitor agent generated but not installed.")


if __name__ == "__main__":
    main()
