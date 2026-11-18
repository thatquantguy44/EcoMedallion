#!/usr/bin/env python3
"""Dependency-free canonical handoff validation for Git and filesystem projects."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import uuid


POLICY = "handoff-policy.json"
START = "<!-- handoff-context:start -->"
END = "<!-- handoff-context:end -->"
FIELDS = (
    "Work performed",
    "Stopping point",
    "Highest priority",
    "Next pickup",
    "Verification",
)
SECTIONS = ("Current state", "Next up", "Generated context", "Checkpoint history")


class Invalid(Exception):
    """An actionable checkpoint validation failure."""


def require(condition, message):
    if not condition:
        raise Invalid(message)


def canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, separators=(",", ":")
    ).encode()


def digest(value):
    return hashlib.sha256(value).hexdigest()


def stamp():
    return (
        datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    )


def relative(value):
    p = Path(value)
    require(
        not p.is_absolute() and ".." not in p.parts and value not in ("", "."),
        f"Policy paths must be project-relative: {value!r}",
    )
    return p.as_posix()


def policy(raw):
    p = json.loads(raw)
    require(isinstance(p, dict), "Policy must be a versioned JSON object.")
    require(
        p.get("version") == 1,
        "Incompatible policy version; explicit migration required.",
    )
    for key in ("master", "state_dir"):
        p[key] = relative(p[key])
    require(p["master"] != POLICY, "Master and policy must have different paths.")
    for key in ("include", "exclude"):
        require(
            isinstance(p.get(key), list) and all(isinstance(x, str) for x in p[key]),
            f"Policy {key} must be a list of path patterns.",
        )
    require(bool(p["include"]), "At least one filesystem inclusion rule is required.")
    require(
        p.get("bootstrap_parent") is None
        or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", p["bootstrap_parent"]),
        "Bootstrap parent must be an actual full commit SHA or null for a root repository.",
    )
    return p


def split_context(text):
    require(
        text.count(START) == text.count(END) == 1,
        "Master needs exactly one generated-context marker pair.",
    )
    before, tail = text.split(START)
    context, after = tail.split(END)
    return before, context, after


def reviewed(text):
    before, _, after = split_context(text)
    return digest((before + START + END + after).encode())


def sections(text):
    result = {}
    prose = text.split("<!-- pre-policy history -->\n", 1)[0]
    for name in SECTIONS:
        matches = list(re.finditer(r"^## " + re.escape(name) + r"[ \t]*$", prose, re.M))
        require(len(matches) == 1, f"Require exactly one '{name}' section.")
        start = matches[0].end() + 1
        stop = re.search(r"^## ", text[start:], re.M)
        # History may contain a verbatim legacy document with its own headings.
        result[name] = (
            text[start:]
            if name == "Checkpoint history"
            else text[start : start + stop.start()]
            if stop
            else text[start:]
        )
    return result


def fields(text):
    values = {}
    for field in FIELDS:
        found = re.findall(r"^" + re.escape(field) + r":[ \t]*([^\n]*)$", text, re.M)
        require(len(found) == 1, f"Require exactly one meaningful '{field}' field.")
        value = found[0].strip()
        require(
            len(value) >= 8
            and not re.search(
                r"(?i)\b(todo|tbd|placeholder|fixme|lorem ipsum)\b|^n/?a\.?$|^none\.?$|<[^>]+>|\[insert",
                value,
            ),
            f"'{field}' is empty or a template placeholder.",
        )
        values[field] = value
    pickup = values["Next pickup"]
    if re.match(r"(?i)(no (active )?(pickup|work|task)|nothing|none)\b", pickup):
        require(
            len(pickup) >= 30
            and re.search(r"(?i)\b(because|until|awaiting|pending|complete)\b", pickup),
            "Explain why no active pickup exists and what would resume work.",
        )
    return values


def history_parts(text):
    history = sections(text)["Checkpoint history"]
    legacy_marker = "<!-- pre-policy history -->\n"
    if legacy_marker in history:
        entries, legacy = history.split(legacy_marker, 1)
        legacy = legacy_marker + legacy
    else:
        # Fixtures and exported projects can retain an unstructured initial tail.
        entries, legacy = history, ""
    chunks = re.split(r"(?=^### Checkpoint )", entries, flags=re.M)
    chunks = [c for c in chunks if c.strip()]
    return chunks, legacy


def validate_document(text):
    s = sections(text)
    split_context(text)
    current = fields(s["Current state"])
    entries, _ = history_parts(text)
    require(
        entries
        and re.match(
            r"### Checkpoint \d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ \| .+\n", entries[0]
        ),
        "Prepend a dated '### Checkpoint <UTC timestamp> | <id>' entry.",
    )
    newest = fields(entries[0])
    headings = []
    for entry in entries:
        match = re.match(r"### Checkpoint (\S+) \| (.+)\n", entry)
        require(
            match is not None,
            "Every checkpoint requires a dated heading and explicit identity.",
        )
        datetime.strptime(match[1], "%Y-%m-%dT%H:%M:%SZ")
        headings.append(match[0])
        fields(entry)
    require(
        len(set(headings)) == len(headings),
        "Duplicate checkpoint identities are not allowed.",
    )
    require(
        current == newest, "Current state must agree with the newest checkpoint fields."
    )
    priorities = re.findall(r"^([0-9]+)\. ([^\n]+)", s["Next up"], re.M)
    require(
        priorities
        and [int(n) for n, _ in priorities] == list(range(1, len(priorities) + 1)),
        "Next up must contain a consecutively ordered list starting with item 1.",
    )
    require(
        current["Highest priority"] == priorities[0][1].strip(),
        "Highest priority must exactly match the title of Next up item 1.",
    )


def preserve(new, old, *, new_entry=True):
    try:
        old_entries, old_legacy = history_parts(old)
    except Invalid:
        require(
            new.endswith(old),
            "Bootstrap must preserve the previous master verbatim as history.",
        )
        return
    new_entries, new_legacy = history_parts(new)
    require(
        new_legacy == old_legacy,
        "Pre-policy history was modified; record corrections in a new entry.",
    )
    cursor = 0
    for entry in old_entries:
        while cursor < len(new_entries) and new_entries[cursor] != entry:
            cursor += 1
        require(
            cursor < len(new_entries), "Checkpoint history was modified or discarded."
        )
        cursor += 1
    if new_entry:
        require(
            new_entries[0] not in old_entries,
            "Prepend a complete new checkpoint for this change.",
        )


class Git:
    def __init__(self, root):
        self.root = root

    def run(self, *args, allow=False, data=None):
        proc = subprocess.run(
            ["git", "-C", str(self.root), *args],
            input=data,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if not allow:
            require(
                proc.returncode == 0,
                f"Git failed ({' '.join(args[:2])}): {proc.stderr.decode(errors='replace').strip()}. Fetch missing history and retry.",
            )
        return proc

    def text(self, *args):
        return self.run(*args).stdout.decode()

    def exists(self, ref):
        return self.run("cat-file", "-e", ref + "^{commit}", allow=True).returncode == 0

    def head(self):
        return self.text("rev-parse", "HEAD").strip() if self.exists("HEAD") else None

    def blob(self, ref, path, optional=False):
        proc = self.run("show", f"{ref}:{path}", allow=optional)
        return proc.stdout.decode() if proc.returncode == 0 else None

    def ancestor(self, a, b):
        return self.run("merge-base", "--is-ancestor", a, b, allow=True).returncode == 0

    def complete(self):
        require(
            self.text("rev-parse", "--is-shallow-repository").strip() == "false",
            "Shallow history cannot be verified; git fetch --unshallow before retrying.",
        )

    def snapshot(self, ref, master):
        if ref == "":
            records = self.run("ls-files", "--stage", "-z").stdout.split(b"\0")
            result = []
            for record in filter(None, records):
                info, path = record.split(b"\t", 1)
                mode, oid, stage = info.split()
                require(stage == b"0", "Resolve index conflicts before checkpointing.")
                if path.decode() != master:
                    result.append([path.decode(), mode.decode(), oid.decode()])
        else:
            records = self.run("ls-tree", "-r", "-z", ref).stdout.split(b"\0")
            result = []
            for record in filter(None, records):
                info, path = record.split(b"\t", 1)
                mode, _, oid = info.split()
                if path.decode() != master:
                    result.append([path.decode(), mode.decode(), oid.decode()])
        return sorted(result)

    def context(self, ref, p, master, prior):
        if prior:
            require(
                self.exists(prior),
                f"Unknown prior HEAD {prior}; fetch its history before validation.",
            )
        recent = (
            self.text("log", "-5", "--format=%H %s", prior).splitlines()
            if prior
            else []
        )
        if ref == "":
            args = ["diff", "--cached", "--name-only", "-z"] + (
                [prior] if prior else []
            )
        elif prior:
            args = ["diff", "--name-only", "-z", prior, ref]
        else:
            args = ["ls-tree", "-r", "--name-only", "-z", ref]
        changed = sorted(x.decode() for x in self.run(*args).stdout.split(b"\0") if x)
        return {
            "version": 1,
            "mode": "git",
            "prior_head": prior,
            "recent_commits": recent,
            "changed_paths": changed,
            "master_mode": next(
                (row[1] for row in self.snapshot(ref, None) if row[0] == p["master"]),
                None,
            ),
            "project_digest": digest(canonical(self.snapshot(ref, p["master"]))),
            "reviewed_digest": reviewed(master),
        }


def generated(text):
    context = json.loads(split_context(text)[1])
    require(
        isinstance(context, dict),
        "Generated context must be a JSON object; refresh it explicitly.",
    )
    return context


def refresh_file(path, text, context):
    before, _, after = split_context(text)
    updated = (
        before
        + START
        + "\n"
        + json.dumps(context, indent=2, sort_keys=True)
        + "\n"
        + END
        + after
    )
    require(
        path.read_text() == text,
        "Master changed during refresh; retry after reviewing edits.",
    )
    atomic(path, updated.encode())


def git_check(g, p, ref="", parent=None):
    master = g.blob(ref, p["master"])
    validate_document(master)
    context = generated(master)
    require(
        context.get("mode") == "git",
        "Expected Git context; run refresh-context and explicitly restage the master.",
    )
    prior = context.get("prior_head")
    require(
        context == g.context(ref, p, master, prior),
        "Stale staged context; review prose, stage project files, run refresh-context, then explicitly restage the master.",
    )
    if parent:
        old = g.blob(parent, p["master"], optional=True)
        if old:
            carry = g.snapshot(ref, None) == g.snapshot(parent, None)
            preserve(master, old, new_entry=not carry)
    return master, prior


def transported(g, p, ref, master, prior):
    sources = g.text("log", "--all", "--format=%H", "--", p["master"]).splitlines()
    for source in sources:
        if source == ref or g.blob(source, p["master"], optional=True) != master:
            continue
        if g.snapshot(source, None) == g.snapshot(ref, None):
            parents = g.text("show", "-s", "--format=%P", source).split()
            if prior == (parents[0] if parents else None):
                git_check(g, p, source, prior)
                return True
    return False


def validate_history(g, p, head, published=None):
    g.complete()
    require(g.exists(head), f"Unknown head {head}; fetch history first.")
    anchor = p.get("bootstrap_parent")
    if anchor:
        require(
            g.exists(anchor),
            "Policy bootstrap parent is unavailable; fetch full history.",
        )
        require(
            not g.text("log", "-1", "--format=%H", anchor, "--", POLICY).strip(),
            "Bootstrap parent cannot skip earlier policy history; restore the original anchor.",
        )
    if published:
        require(
            g.exists(published),
            f"Unknown remote/base history {published}; fetch it before validation.",
        )
        old = g.blob(published, p["master"], optional=True)
        if old:
            preserve(g.blob(head, p["master"]), old, new_entry=False)
    exclusions = ["^" + anchor] if anchor else []
    commits = g.text(
        "rev-list", "--reverse", "--topo-order", head, *exclusions
    ).splitlines()
    checked = 0
    for commit in commits:
        cp = policy(g.blob(commit, POLICY))
        require(
            cp.get("bootstrap_parent") == p.get("bootstrap_parent")
            and cp["master"] == p["master"],
            f"{commit}: policy bootstrap/master cannot be silently replaced.",
        )
        parents = g.text("show", "-s", "--format=%P", commit).split()
        if parents and g.text("rev-parse", commit + "^{tree}") == g.text(
            "rev-parse", parents[0] + "^{tree}"
        ):
            continue  # A genuinely empty commit has no invented work.
        master, prior = git_check(g, cp, commit, parents[0] if parents else None)
        if prior != (parents[0] if parents else None):
            # Unchanged reviewed snapshots can be transported by merge/squash.
            # Require the original enclosing checkpoint object, not invented metadata.
            require(
                transported(g, cp, commit, master, prior),
                f"{commit}: integration changed the snapshot or original checkpoint is unavailable; fetch source history or refresh a new checkpoint.",
            )
        for parent in parents[1:]:
            old = g.blob(parent, cp["master"], optional=True)
            if old:
                preserve(master, old, new_entry=False)
        checked += 1
    return checked


def pre_push(g, p, lines, remote):
    updates = [line.split() for line in lines.splitlines() if line.strip()]
    require(
        all(len(x) == 4 for x in updates),
        "Malformed pre-push input; expected four fields per ref.",
    )
    count = 0
    for local_ref, local_sha, remote_ref, remote_sha in updates:
        if set(local_sha) == {"0"} or not remote_ref.startswith("refs/heads/"):
            continue  # Deletions and tags do not introduce branch commits.
        g.complete()
        if set(remote_sha) == {"0"}:
            # Remote-tracking refs alone may be stale: inspect advertised heads.
            heads = g.text("ls-remote", "--heads", remote).splitlines()
            for row in heads:
                sha = row.split()[0]
                require(
                    g.exists(sha),
                    f"Unknown remote history {sha}; git fetch {remote} before pushing a new branch.",
                )
            count += validate_history(g, p, local_sha)
        else:
            count += validate_history(g, p, local_sha, remote_sha)
    return count


def atomic(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".checkpoint-", dir=path.parent)
    try:
        if path.exists():
            os.chmod(temporary, path.stat().st_mode & 0o777)
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def fs_snapshot(root, p):
    result = {}
    exclusions = [
        *p["exclude"],
        p["state_dir"],
        p["state_dir"] + "/**",
        ".git",
        ".git/**",
    ]
    for directory, dirs, files in os.walk(root, followlinks=False):
        base = Path(directory)

        def excluded(path):
            rel = path.relative_to(root).as_posix()
            return any(
                fnmatch.fnmatchcase(rel, x) or fnmatch.fnmatchcase(rel + "/", x)
                for x in exclusions
            )

        dirs[:] = sorted(d for d in dirs if not excluded(base / d))
        for name in sorted(files + [d for d in dirs if (base / d).is_symlink()]):
            path = base / name
            rel = path.relative_to(root).as_posix()
            if (
                rel == p["master"]
                or excluded(path)
                or not any(fnmatch.fnmatchcase(rel, x) for x in p["include"])
            ):
                continue
            payload = (
                os.readlink(path).encode() if path.is_symlink() else path.read_bytes()
            )
            result[rel] = {
                "sha256": digest(payload),
                "kind": "symlink" if path.is_symlink() else "file",
                "executable": bool(path.stat(follow_symlinks=False).st_mode & 0o111),
            }
    return result


def read_state(path):
    require(
        path.is_file(),
        "Missing filesystem baseline; restore accepted state or explicitly run init --recover <reason>.",
    )
    try:
        state = json.loads(path.read_bytes())
        require(
            isinstance(state, dict),
            "Damaged filesystem baseline; explicit recovery required.",
        )
        checksum = state.pop("checksum")
        require(
            checksum == digest(canonical(state)),
            "Filesystem baseline checksum mismatch; explicit recovery required.",
        )
        require(
            state["version"] == 1
            and state["mode"] == "filesystem"
            and re.fullmatch(r"[0-9a-f]{32}", state["id"])
            and isinstance(state["timestamp"], str)
            and isinstance(state["files"], dict)
            and reviewed(state["master"]) == state["reviewed_digest"],
            "Incompatible or damaged filesystem baseline; explicit recovery required.",
        )
        return state
    except (KeyError, ValueError, TypeError) as exc:
        raise Invalid(
            "Damaged filesystem baseline; restore it or use explicit init --recover <reason>."
        ) from exc


@contextmanager
def state_lock(directory):
    directory.mkdir(parents=True, exist_ok=True)
    lock = directory / "lock"
    try:
        lock.mkdir()
    except FileExistsError as exc:
        raise Invalid(
            "Filesystem checkpoint is locked. Confirm no command is running before removing the stale lock."
        ) from exc
    try:
        yield
    finally:
        lock.rmdir()


def fs_context(files, master, baseline):
    old = baseline["files"] if baseline else {}
    return {
        "version": 1,
        "mode": "filesystem",
        "baseline_id": baseline["id"] if baseline else None,
        "changed_paths": sorted(
            k for k in old.keys() | files.keys() if old.get(k) != files.get(k)
        ),
        "project_digest": digest(canonical(files)),
        "reviewed_digest": reviewed(master),
    }


def filesystem(root, p, action, recovery=None):
    directory = root / p["state_dir"]
    path = directory / "baseline.json"
    master_path = root / p["master"]
    require(
        directory.resolve().is_relative_to(root)
        and master_path.resolve().is_relative_to(root),
        "Master and filesystem state must remain inside the project; remove external symlinks.",
    )
    master = master_path.read_text()
    validate_document(master)
    files = fs_snapshot(root, p)
    if action == "init":
        require(
            (not directory.exists() and generated(master).get("mode") != "filesystem")
            or bool(recovery),
            "Existing/missing/damaged baseline state requires explicit init --recover <reason>; never reset it silently.",
        )
        with state_lock(directory):
            if path.exists():
                atomic(
                    directory / ("recovery-" + uuid.uuid4().hex + ".json"),
                    path.read_bytes(),
                )
            refresh_file(master_path, master, fs_context(files, master, None))
            master = master_path.read_text()
            require(
                fs_snapshot(root, p) == files,
                "Project changed during initialization; explicit recovery required.",
            )
            accept_state(path, files, master, recovery)
        return "filesystem: initialized explicit baseline (no Git/CI claim)"
    state = read_state(path)
    changed = files != state["files"] or reviewed(master) != state["reviewed_digest"]
    if action == "refresh-context" and not changed:
        return "filesystem: no project changes; context and baseline unchanged"
    if action == "refresh-context":
        with state_lock(directory):
            refresh_file(master_path, master, fs_context(files, master, state))
        return "filesystem: refreshed generated context; baseline unchanged"
    if not changed:
        require(
            master == state["master"],
            "Accepted generated context changed without project work; restore it from the accepted baseline.",
        )
        return "filesystem: no project changes; baseline unchanged"
    preserve(master, state["master"])
    require(
        generated(master) == fs_context(files, master, state),
        "Stale filesystem context; review prose and run refresh-context before checkpoint.",
    )
    if action == "checkpoint":
        with state_lock(directory):
            require(
                read_state(path) == state
                and fs_snapshot(root, p) == files
                and master_path.read_text() == master,
                "Project/baseline changed while accepting checkpoint; review and retry.",
            )
            accept_state(path, files, master)
        return "filesystem: accepted checkpoint " + read_state(path)["id"]
    return "filesystem: complete pending checkpoint verified; baseline unchanged"


def accept_state(path, files, master, recovery=None):
    state = {
        "version": 1,
        "mode": "filesystem",
        "id": uuid.uuid4().hex,
        "timestamp": stamp(),
        "files": files,
        "master": master,
        "reviewed_digest": reviewed(master),
        "recovery": recovery,
    }
    state["checksum"] = digest(canonical(state))
    atomic(path, json.dumps(state, indent=2, sort_keys=True).encode() + b"\n")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--mode", choices=("auto", "git", "filesystem"), default="auto")
    commands = parser.add_subparsers(dest="action", required=True)
    for name in ("check", "refresh-context", "checkpoint"):
        commands.add_parser(name)
    init = commands.add_parser("init")
    init.add_argument("--recover", metavar="REASON")
    history = commands.add_parser("validate-history")
    history.add_argument("--head", default="HEAD")
    history.add_argument("--base", default=None)
    push = commands.add_parser("pre-push")
    push.add_argument("remote", nargs="?", default="origin")
    push.add_argument("url", nargs="?")
    args = parser.parse_args(argv)
    try:
        root = args.root.resolve()
        g = Git(root)
        marker = any((d / ".git").exists() for d in (root, *root.parents))
        available = shutil.which("git") is not None
        valid = (
            available
            and g.run("rev-parse", "--show-toplevel", allow=True).returncode == 0
        )
        require(
            not marker or valid,
            "Git metadata exists but Git is unavailable/invalid; restore Git instead of switching to filesystem mode.",
        )
        require(
            not valid or args.mode != "filesystem",
            "A valid Git repository must use Git mode; filesystem mode cannot bypass it.",
        )
        require(
            valid or args.mode != "git",
            "Git mode requires an available valid Git repository.",
        )
        if valid:
            require(
                Path(g.text("rev-parse", "--show-toplevel").strip()).resolve() == root,
                "Run the checker from the repository root.",
            )
            raw = (
                g.blob("", POLICY)
                if args.action in ("check", "refresh-context")
                else (root / POLICY).read_text()
            )
            p = policy(raw)
            if args.action == "check":
                # No-op commits must not fabricate work or rewrite the handoff.
                if g.run("diff", "--cached", "--quiet", allow=True).returncode == 0:
                    print("git: no staged changes; checkpoint unnecessary")
                    return 0
                g.complete()
                master, prior = git_check(g, p, parent=g.head())
                require(
                    prior == g.head() or transported(g, p, "", master, prior),
                    "Staged checkpoint prior HEAD is stale; refresh-context and restage.",
                )
                print("git: staged checkpoint verified")
            elif args.action == "refresh-context":
                g.complete()
                master = g.blob("", p["master"])
                validate_document(master)
                path = root / p["master"]
                work = path.read_text()
                require(
                    reviewed(work) == reviewed(master),
                    "Unstaged handoff prose differs; review and stage it explicitly before refresh.",
                )
                refresh_file(path, work, g.context("", p, master, g.head()))
                print(
                    "git: generated context refreshed; explicitly git add "
                    + p["master"]
                )
            elif args.action == "validate-history":
                print(
                    f"git: verified {validate_history(g, p, args.head, args.base)} policy-era commits"
                )
            elif args.action == "pre-push":
                print(
                    f"git: verified {pre_push(g, p, sys.stdin.read(), args.remote)} outgoing checkpoint commits"
                )
            else:
                raise Invalid(
                    "Git mode uses refresh-context/check and Git commits; init/checkpoint are filesystem-only."
                )
        else:
            require(
                args.action not in ("validate-history", "pre-push"),
                "Filesystem mode cannot satisfy Git history, push or CI checks.",
            )
            p = policy((root / POLICY).read_text())
            print(filesystem(root, p, args.action, getattr(args, "recover", None)))
        return 0
    except (Invalid, OSError, ValueError, KeyError, TypeError) as exc:
        print(f"Handoff check failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
