"""Provision a standalone configurable local Dagster runtime without modifying its source checkout."""

import argparse
import io
import os
import shutil
import subprocess
import tarfile
from pathlib import Path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, required=True)
    p.add_argument("--target", type=Path, required=True)
    a = p.parse_args()
    source = a.source.expanduser().resolve(strict=True)
    target = a.target.expanduser().resolve()
    if source == target or source in target.parents or target in source.parents:
        raise SystemExit("Source and target must not contain one another")
    if target.exists() or target.is_symlink():
        raise SystemExit("Target already exists; refusing to overwrite")
    status = subprocess.run(
        ["git", "status", "--porcelain"],
        cwd=source,
        check=True,
        capture_output=True,
        text=True,
    )
    if status.stdout.strip():
        raise SystemExit(
            "Source checkout has uncommitted changes; refusing to omit them"
        )
    archive = subprocess.run(
        ["git", "archive", "HEAD"], cwd=source, check=True, capture_output=True
    ).stdout
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    target.mkdir(mode=0o700)
    try:
        with tarfile.open(fileobj=io.BytesIO(archive), mode="r:") as tar:
            tar.extractall(target, filter="data")
        shutil.copytree(
            source / "config", target / "config", dirs_exist_ok=True, symlinks=True
        )
        shutil.copytree(source / ".venv", target / ".venv", symlinks=True)
        for name in ("worker.env", ".env"):
            src = source / name
            if src.is_file():
                data = src.read_bytes().replace(
                    os.fsencode(str(source)), os.fsencode(str(target))
                )
                dst = target / name
                fd = os.open(dst, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                with os.fdopen(fd, "wb") as f:
                    f.write(data)
        for name in (
            "config.yaml",
            "alerting.local.yaml",
            "powerbi_exports.local.yaml",
        ):
            f = target / "config" / name
            if f.exists():
                f.chmod(0o600)
        old, new = os.fsencode(str(source)), os.fsencode(str(target))
        for directory, patterns in (
            (target / ".venv/bin", ("*",)),
            (
                target / ".venv/lib/python3.12/site-packages",
                ("*.pth", "__editable__*.py"),
            ),
        ):
            for pattern in patterns:
                for f in directory.glob(pattern):
                    if not f.is_file() or f.is_symlink():
                        continue
                    raw = f.read_bytes()
                    if b"\x00" not in raw and old in raw:
                        f.write_bytes(raw.replace(old, new))
        (target / ".dagster").mkdir(mode=0o700)
        shutil.copy2(
            target / "resources/dagster/dagster.yaml", target / ".dagster/dagster.yaml"
        )
        (target / ".dagster/dagster.yaml").chmod(0o600)
        (target / "data").mkdir(mode=0o700, exist_ok=True)
    except BaseException:
        shutil.rmtree(target)
        raise
    print("Created standalone runtime; original checkout and database are unchanged.")
    print("Dagster state is new and schedules are stopped by default.")


if __name__ == "__main__":
    main()
