#!/usr/bin/env python3
"""Install a pre-push checkpoint hook, chaining any existing hook verbatim."""

import argparse
from pathlib import Path
import subprocess
import sys

from check_handoff import Invalid, atomic, main as check_handoff, require


MARKER = "# canonical-handoff pre-push wrapper v1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("action", choices=("install", "pre-push"))
    parser.add_argument("remote", nargs="?", default="origin")
    parser.add_argument("url", nargs="?", default="")
    args = parser.parse_args()
    root = args.root.resolve()
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--git-path", "hooks"],
            capture_output=True,
            text=True,
            check=True,
        )
        hooks = Path(proc.stdout.strip())
        if not hooks.is_absolute():
            hooks = root / hooks
        require(
            hooks.resolve().is_relative_to(root),
            "Hooks directory is outside this project; configure a project-local core.hooksPath before installing.",
        )
        hook = hooks / "pre-push"
        previous = hooks / "pre-push.handoff-previous"
        if args.action == "install":
            require(
                not hook.is_symlink(),
                "Refusing to replace a symlink hook; install the wrapper manually.",
            )
            if hook.exists() and MARKER not in hook.read_text():
                require(
                    not previous.exists(),
                    "Previous hook backup already exists; reconcile hooks manually.",
                )
                hook.rename(previous)
            wrapper = (
                "#!/bin/sh\n" + MARKER + "\n"
                "root=$(git rev-parse --show-toplevel) || exit 1\n"
                'exec "${HANDOFF_PYTHON:-python3}" "$root/scripts/install_handoff_hooks.py" '
                '--root "$root" pre-push "$@"\n'
            )
            atomic(hook, wrapper.encode())
            hook.chmod(0o755)
            print(
                "Installed pre-push wrapper; existing hook retained at "
                + str(previous.name)
            )
            return 0
        # pre-commit's pre-push stage consumes stdin, so use a wrapper that
        # forwards the original four-field records to both validators.
        records = sys.stdin.read()
        from io import StringIO

        original_stdin = sys.stdin
        try:
            sys.stdin = StringIO(records)
            result = check_handoff(
                ["--root", str(root), "pre-push", args.remote, args.url]
            )
        finally:
            sys.stdin = original_stdin
        if result:
            return result
        if previous.exists():
            return subprocess.run(
                [str(previous), args.remote, args.url],
                cwd=root,
                input=records,
                text=True,
            ).returncode
        return 0
    except (Invalid, OSError, subprocess.CalledProcessError) as exc:
        print("Handoff hook failed: " + str(exc), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
