"""Exercise checkpoint commands against real indexes, objects and hook processes."""

import json
import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts/check_handoff.py"


@pytest.fixture(autouse=True)
def isolate_git_configuration(monkeypatch):
    # Real repositories must not inherit a developer's global hook templates.
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")


def git(root, *args, ok=True, **kwargs):
    result = subprocess.run(
        ["git", "-C", str(root), *args], capture_output=True, text=True, **kwargs
    )
    if ok:
        assert result.returncode == 0, result.stderr
    return result


def cli(root, action, *args, ok=True, env=None, input=None):
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root), action, *args],
        capture_output=True,
        text=True,
        env=env,
        input=input,
    )
    if ok:
        assert result.returncode == 0, result.stdout + result.stderr
    else:
        assert result.returncode != 0, result.stdout
    return result


def handoff(label="Implement checkpoint validation", previous="Legacy record.\n"):
    fields = (
        f"Work performed: {label}.\n"
        "Stopping point: Parser implementation is ready for review.\n"
        "Highest priority: Verify checkpoint enforcement\n"
        "Next pickup: Run the temporary repository scenarios.\n"
        "Verification: Temporary repository tests run for this change.\n"
    )
    return (
        "# Canonical handoff\n\n## Current state\n"
        + fields
        + "\n## Next up\n1. Verify checkpoint enforcement\n\n"
        "## Generated context\n<!-- handoff-context:start -->\n{}\n"
        "<!-- handoff-context:end -->\n\n## Checkpoint history\n"
        f"### Checkpoint 2026-11-17T12:00:00Z | {label}\n" + fields + "\n" + previous
    )


def configure(root, anchor=None):
    (root / "docs").mkdir(exist_ok=True)
    (root / "handoff-policy.json").write_text(
        json.dumps(
            {
                "version": 1,
                "master": "docs/handoff.md",
                "bootstrap_parent": anchor,
                "state_dir": ".handoff-state",
                "include": ["**"],
                "exclude": [".git/**", ".handoff-state/**", "build/**", "vendor/**"],
            }
        )
    )
    (root / "docs/handoff.md").write_text(handoff())


@pytest.fixture
def repo(tmp_path):
    git(tmp_path, "init", "-b", "main")
    git(tmp_path, "config", "user.name", "Checkpoint Test")
    git(tmp_path, "config", "user.email", "test@example.invalid")
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs/handoff.md").write_text("Legacy record.\n")
    git(tmp_path, "add", ".")
    git(tmp_path, "commit", "-m", "legacy")
    configure(tmp_path, git(tmp_path, "rev-parse", "HEAD").stdout.strip())
    return tmp_path


def accept_git(root):
    git(root, "add", ".")
    cli(root, "refresh-context")
    git(root, "add", "docs/handoff.md")
    cli(root, "check")
    git(root, "commit", "-m", "complete checkpoint")
    return git(root, "rev-parse", "HEAD").stdout.strip()


def next_handoff(root, label="Add the next increment"):
    old = (root / "docs/handoff.md").read_text().split("## Checkpoint history\n", 1)[1]
    (root / "docs/handoff.md").write_text(handoff(label, old))


def test_git_refresh_requires_explicit_restage_and_preserves_unstaged_prose(repo):
    git(repo, "add", ".")
    mode = (repo / "docs/handoff.md").stat().st_mode
    cli(repo, "refresh-context")
    assert (repo / "docs/handoff.md").stat().st_mode == mode
    cli(repo, "check", ok=False)
    git(repo, "add", "docs/handoff.md")
    cli(repo, "check")
    p = repo / "docs/handoff.md"
    p.write_text(
        p.read_text().replace("Parser implementation", "Reviewed implementation")
    )
    before = p.read_bytes()
    cli(repo, "refresh-context", ok=False)
    assert p.read_bytes() == before
    cli(repo, "check")  # Checks the index, not the unstaged prose.


def test_stale_project_and_historical_rewrites_fail(repo):
    accept_git(repo)
    (repo / "code.py").write_text("answer = 42\n")
    next_handoff(repo)
    git(repo, "add", ".")
    cli(repo, "refresh-context")
    git(repo, "add", "docs/handoff.md")
    (repo / "code.py").write_text("answer = 43\n")
    git(repo, "add", "code.py")
    cli(repo, "check", ok=False)
    cli(repo, "refresh-context")
    git(repo, "add", "docs/handoff.md")
    p = repo / "docs/handoff.md"
    p.write_text(p.read_text().replace("Legacy record.", "Rewritten history."))
    git(repo, "add", "docs/handoff.md")
    cli(repo, "refresh-context")
    git(repo, "add", "docs/handoff.md")
    assert "history" in cli(repo, "check", ok=False).stderr.lower()


@pytest.mark.parametrize(
    "old,new",
    [
        ("Work performed: Implement checkpoint validation.", "Work performed: TODO"),
        (
            "Highest priority: Verify checkpoint enforcement",
            "Highest priority: Other work",
        ),
        ("Next pickup: Run the temporary repository scenarios.", "Next pickup: N/A"),
    ],
)
def test_required_fields(repo, old, new):
    p = repo / "docs/handoff.md"
    p.write_text(p.read_text().replace(old, new))
    git(repo, "add", ".")
    cli(repo, "refresh-context", ok=False)


def test_filesystem_without_git_read_only_and_atomic_baseline(tmp_path):
    configure(tmp_path)
    env = {**os.environ, "PATH": ""}
    cli(tmp_path, "init", env=env)
    state = tmp_path / ".handoff-state/baseline.json"
    initial = state.read_bytes()
    cli(tmp_path, "check", env=env)
    assert state.read_bytes() == initial
    (tmp_path / "new.txt").write_text("new content")
    cli(tmp_path, "check", env=env, ok=False)
    next_handoff(tmp_path)
    cli(tmp_path, "refresh-context", env=env)
    (tmp_path / "new.txt").write_text("changed after review")
    cli(tmp_path, "checkpoint", env=env, ok=False)
    assert state.read_bytes() == initial
    cli(tmp_path, "refresh-context", env=env)
    cli(tmp_path, "checkpoint", env=env)
    cli(tmp_path, "check", env=env)
    state.write_text("damaged")
    cli(tmp_path, "check", env=env, ok=False)
    cli(tmp_path, "init", env=env, ok=False)


def test_missing_checkpoint_and_bypassed_intermediate_commit(repo):
    first = accept_git(repo)
    (repo / "code.py").write_text("changed = True\n")
    git(repo, "add", "code.py")
    cli(repo, "check", ok=False)
    git(repo, "commit", "--no-verify", "-m", "bypass checkpoint")
    next_handoff(repo)
    accept_git(repo)
    result = cli(repo, "validate-history", "--base", first, ok=False)
    assert "Stale" in result.stderr or "checkpoint" in result.stderr


def test_partial_staging_uses_only_index_content(repo):
    accept_git(repo)
    next_handoff(repo)
    code = repo / "code.py"
    code.write_text("staged = True\n")
    git(repo, "add", ".")
    code.write_text("staged = True\nunstaged = True\n")
    cli(repo, "refresh-context")
    git(repo, "add", "docs/handoff.md")
    cli(repo, "check")
    assert "unstaged" in code.read_text()


def test_root_commit_and_empty_commit(tmp_path):
    git(tmp_path, "init", "-b", "main")
    git(tmp_path, "config", "user.name", "Test")
    git(tmp_path, "config", "user.email", "test@example.invalid")
    configure(tmp_path)
    accept_git(tmp_path)
    cli(tmp_path, "validate-history")
    git(tmp_path, "commit", "--allow-empty", "-m", "empty")
    cli(tmp_path, "validate-history")


def test_shallow_repository_requires_recovery(repo, tmp_path):
    accept_git(repo)
    clone = tmp_path / "shallow"
    git(repo, "clone", "--depth", "1", repo.as_uri(), str(clone))
    assert "Shallow" in cli(clone, "validate-history", ok=False).stderr


def test_force_rewind_preserves_published_history(repo):
    first = accept_git(repo)
    next_handoff(repo)
    last = accept_git(repo)
    cli(repo, "validate-history", "--head", first, "--base", last, ok=False)
    cli(repo, "validate-history", "--base", "f" * 40, ok=False)


def test_multiple_push_refs_and_branch_deletion(repo, tmp_path):
    valid = accept_git(repo)
    remote = tmp_path / "remote.git"
    git(repo, "init", "--bare", str(remote))
    git(repo, "remote", "add", "origin", str(remote))
    zero = "0" * 40
    line = f"refs/heads/main {valid} refs/heads/main {zero}\n"
    cli(repo, "pre-push", input=line)
    cli(repo, "pre-push", input=f"(delete) {zero} refs/heads/old {valid}\n")
    cli(repo, "pre-push", input=f"refs/tags/v1 {valid} refs/tags/v1 {zero}\n")
    (repo / "code").write_text("missing checkpoint")
    git(repo, "add", "code")
    git(repo, "commit", "--no-verify", "-m", "invalid")
    invalid = git(repo, "rev-parse", "HEAD").stdout.strip()
    cli(
        repo,
        "pre-push",
        input=line + f"refs/heads/bad {invalid} refs/heads/bad {zero}\n",
        ok=False,
    )


def test_merge_and_squash_transport_unchanged_snapshot(repo):
    base = accept_git(repo)
    git(repo, "switch", "-c", "feature")
    next_handoff(repo)
    (repo / "code").write_text("feature")
    feature = accept_git(repo)
    next_handoff(repo, "Finish the feature increment")
    (repo / "code").write_text("finished feature")
    feature = accept_git(repo)
    git(repo, "switch", "main")
    git(repo, "merge", "--no-ff", "feature", "-m", "merge snapshot")
    cli(repo, "validate-history")
    git(repo, "reset", "--hard", base)
    git(repo, "merge", "--squash", "feature")
    cli(repo, "check")
    git(repo, "commit", "--no-verify", "-m", "squashed snapshot")
    cli(repo, "validate-history")
    assert feature != git(repo, "rev-parse", "HEAD").stdout.strip()


def test_filesystem_added_deleted_renamed_and_excluded_files(tmp_path):
    configure(tmp_path)
    cli(tmp_path, "init")
    (tmp_path / "build").mkdir()
    (tmp_path / "build/ignored").write_text("generated")
    cli(tmp_path, "check")
    (tmp_path / "a").write_text("data")
    next_handoff(tmp_path, "Add first source file")
    cli(tmp_path, "refresh-context")
    cli(tmp_path, "checkpoint")
    (tmp_path / "a").rename(tmp_path / "b")
    next_handoff(tmp_path, "Rename first source file")
    cli(tmp_path, "refresh-context")
    text = (tmp_path / "docs/handoff.md").read_text()
    assert '"a"' in text and '"b"' in text
    cli(tmp_path, "checkpoint")
    (tmp_path / "b").unlink()
    cli(tmp_path, "check", ok=False)


def test_filesystem_mode_cannot_bypass_git(repo):
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--root",
            str(repo),
            "--mode",
            "filesystem",
            "init",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "bypass" in result.stderr


def test_empty_field_cannot_consume_next_field(repo):
    p = repo / "docs/handoff.md"
    p.write_text(
        p.read_text().replace(
            "Work performed: Implement checkpoint validation.", "Work performed: "
        )
    )
    git(repo, "add", ".")
    cli(repo, "refresh-context", ok=False)


def test_legacy_headings_are_preserved_verbatim(repo):
    old = "# Prior master\n\n## Current state\nPrior truthful state.\n"
    git(repo, "reset", "--hard", "HEAD")
    p = repo / "docs/handoff.md"
    p.write_text(old)
    git(repo, "add", "docs/handoff.md")
    git(repo, "commit", "-m", "legacy headings")
    configure(repo, git(repo, "rev-parse", "HEAD").stdout.strip())
    p.write_text(handoff(previous="<!-- pre-policy history -->\n" + old))
    accept_git(repo)
    assert p.read_text().endswith(old)


def test_real_commit_hook_rejects_missing_checkpoint(repo):
    accept_git(repo)
    hook = repo / ".git/hooks/pre-commit"
    hook.write_text(
        f'#!/bin/sh\nexec "{sys.executable}" "{SCRIPT}" --root "$PWD" check\n'
    )
    hook.chmod(0o755)
    (repo / "code").write_text("no handoff update")
    git(repo, "add", "code")
    assert git(repo, "commit", "-m", "must reject", ok=False).returncode != 0
    next_handoff(repo)
    accept_git(repo)


def test_installed_push_hook_preserves_existing_hook(repo, tmp_path):
    scripts = repo / "scripts"
    scripts.mkdir()
    for name in ("check_handoff.py", "install_handoff_hooks.py"):
        shutil.copyfile(SCRIPT.parent / name, scripts / name)
    hook = repo / ".git/hooks/pre-push"
    original = "#!/bin/sh\ncat > .git/previous-hook-input\nexit 7\n"
    hook.write_text(original)
    hook.chmod(0o755)
    subprocess.run(
        [
            sys.executable,
            str(scripts / "install_handoff_hooks.py"),
            "--root",
            str(repo),
            "install",
        ],
        check=True,
        capture_output=True,
    )
    assert (repo / ".git/hooks/pre-push.handoff-previous").read_text() == original
    sha = accept_git(repo)
    remote = tmp_path / "remote.git"
    git(repo, "init", "--bare", str(remote))
    git(repo, "remote", "add", "origin", str(remote))
    result = git(repo, "push", "origin", "main", ok=False)
    assert result.returncode != 0
    assert sha in (repo / ".git/previous-hook-input").read_text()
    assert git(remote, "show-ref", ok=False).returncode != 0


def test_unknown_new_branch_remote_history_requires_fetch(repo, tmp_path):
    accept_git(repo)
    remote = tmp_path / "remote.git"
    git(repo, "init", "--bare", str(remote))
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "origin", "main")
    other = tmp_path / "other"
    git(repo, "clone", str(remote), str(other))
    git(other, "config", "user.name", "Test")
    git(other, "config", "user.email", "test@example.invalid")
    git(other, "switch", "-c", "foreign")
    (other / "foreign.txt").write_text("unfetched remote work")
    git(other, "add", ".")
    git(other, "commit", "-m", "foreign commit")
    git(other, "push", "origin", "foreign")
    head = git(repo, "rev-parse", "HEAD").stdout.strip()
    result = cli(
        repo,
        "pre-push",
        input=f"refs/heads/new {head} refs/heads/new {'0' * 40}\n",
        ok=False,
    )
    assert "fetch" in result.stderr


def test_filesystem_missing_state_and_explicit_recovery(tmp_path):
    configure(tmp_path)
    cli(tmp_path, "init")
    shutil.rmtree(tmp_path / ".handoff-state")
    cli(tmp_path, "check", ok=False)
    cli(tmp_path, "init", ok=False)
    cli(
        tmp_path,
        "init",
        "--recover",
        "Accepted state was lost; history is manually reviewed.",
    )
    cli(tmp_path, "check")


def test_filesystem_noop_refresh_does_not_change_files(tmp_path):
    configure(tmp_path)
    cli(tmp_path, "init")
    before = {str(p): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    cli(tmp_path, "refresh-context")
    cli(tmp_path, "checkpoint")
    cli(tmp_path, "check")
    assert before == {
        str(p): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()
    }


def test_filesystem_rejects_historical_edits_even_after_refresh(tmp_path):
    configure(tmp_path)
    cli(tmp_path, "init")
    next_handoff(tmp_path)
    p = tmp_path / "docs/handoff.md"
    p.write_text(p.read_text().replace("Legacy record.", "Changed legacy record."))
    cli(tmp_path, "refresh-context")
    assert "history" in cli(tmp_path, "checkpoint", ok=False).stderr.lower()


def test_filesystem_atomic_replace_failure_preserves_baseline(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("handoff_checker", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    configure(tmp_path)
    cli(tmp_path, "init")
    state = tmp_path / ".handoff-state/baseline.json"
    before = state.read_bytes()
    (tmp_path / "code").write_text("new work")
    next_handoff(tmp_path)
    cli(tmp_path, "refresh-context")

    def fail_replace(*args):
        raise OSError("injected replace failure")

    with monkeypatch.context() as patch:
        patch.setattr(module.os, "replace", fail_replace)
        with pytest.raises(OSError, match="injected"):
            module.filesystem(
                tmp_path,
                json.loads((tmp_path / "handoff-policy.json").read_text()),
                "checkpoint",
            )
    assert state.read_bytes() == before
    assert not (state.parent / "lock").exists()
    assert not list(state.parent.glob(".checkpoint-*"))
    cli(tmp_path, "checkpoint")
    cli(tmp_path, "check")


def test_inclusion_rules_and_no_active_pickup_explanation(tmp_path):
    configure(tmp_path)
    p = tmp_path / "handoff-policy.json"
    policy = json.loads(p.read_text())
    policy["include"] = ["*.py", "handoff-policy.json"]
    p.write_text(json.dumps(policy))
    cli(tmp_path, "init")
    (tmp_path / "ignored.txt").write_text("excluded by inclusion rules")
    cli(tmp_path, "check")
    (tmp_path / "included.py").write_text("changed = True")
    cli(tmp_path, "check", ok=False)
    next_handoff(tmp_path)
    master = tmp_path / "docs/handoff.md"
    master.write_text(
        master.read_text().replace(
            "Next pickup: Run the temporary repository scenarios.",
            "Next pickup: No active pickup.",
        )
    )
    cli(tmp_path, "refresh-context", ok=False)


def test_master_mode_change_requires_fresh_context(repo):
    accept_git(repo)
    p = repo / "docs/handoff.md"
    p.chmod(0o755)
    git(repo, "add", "docs/handoff.md")
    cli(repo, "check", ok=False)
