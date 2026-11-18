# Canonical handoff checkpoints

[The master](../handoff.md) owns current project state, completed work, stopping
point, ordered priorities, verification and next pickup. Contributors manually
review these claims. Specifications remain authoritative for requirements;
other handoffs and task plans defer to the master's project ordering.

## Document ownership

Exactly one `Current state`, `Next up`, `Generated context` and `Checkpoint
history` section is required. Current state and the newest entry must each have
one meaningful, single-line value for `Work performed`, `Stopping point`,
`Highest priority`, `Next pickup` and `Verification`. Their values must agree.
The highest priority exactly matches the title of ordered item 1 in `Next up`.
An unchanged priority can be reaffirmed explicitly in the work/verification
explanation. When no active pickup exists, explain why and what decision would
resume work; do not write `N/A`, `none`, placeholders or empty fields.

Prepend entries headed `### Checkpoint 2026-11-17T12:00:00Z | unique-identity`.
Keep all earlier entries verbatim and in order. Corrections belong in a new
entry. The pre-policy master is retained verbatim after the marked legacy
history boundary. The checker exempts genuine pre-policy Git ancestry; it does
not invent checkpoints for old commits or empty commits.

Only the contents between `handoff-context:start` and `handoff-context:end`
are machine-owned. Refresh never summarizes work, chooses priorities, modifies
human explanations, stages files or rewrites commits.

## Mode selection

Run commands from the project root. `python scripts/check_handoff.py check`
prints `git:` or `filesystem:`. An available valid Git repository always uses
Git, even without a remote/network. Git metadata with unavailable/broken Git,
conflicts, unknown history or a shallow clone fails closed. Explicit mode
selection cannot use filesystem mode to bypass a valid repository. A source
archive without `.git` can use filesystem mode without Git installed.

## Git workflow and hook activation

This repository already has author/committer and commit-message checks in
`.githooks`. Preserve those files and activate the complete set:

```bash
git config core.hooksPath .githooks
```

The existing pre-commit runner keeps all formatting, linting, staleness and
author checks and adds `Validate staged canonical handoff`. The tracked
pre-push wrapper validates the original four-field ref-update stream. If using
an alternative project-local hooks directory, run
`python scripts/install_handoff_hooks.py install`; it preserves an existing
pre-push hook as `pre-push.handoff-previous` and forwards the original arguments,
input and failure status. It refuses to write outside the project. Set
`HANDOFF_PYTHON` for a different Python executable. Existing author policy
activation remains your responsibility with a custom hooks directory.

For every nonempty commit, including docs/config/tooling changes:

```bash
# Edit human-owned status, Next up and a new checkpoint first.
git add <intended-files> docs/handoff.md
python scripts/check_handoff.py refresh-context
# Explicitly review and restage the generated context.
git add docs/handoff.md
python scripts/check_handoff.py check
git commit -m "type: explain the change"
python scripts/check_handoff.py validate-history
```

The checker reads index objects, preserving partial staging and ignoring
unstaged code/prose for commit validation. Refresh refuses to overwrite
unstaged prose: review and stage it first. Changing staged files or prose after
refresh makes context stale. Restage the master explicitly after each refresh.
The digest includes staged paths, blob IDs and executable/submodule modes. The
master is excluded from that project digest and its reviewed content is hashed
separately to avoid circular hashes. Actual preceding HEAD, recent commit
subjects and changed paths come from Git objects. A commit cannot contain its
own SHA; use Git history to identify the enclosing checkpoint.

Pre-push checks every reachable policy-era commit for each outgoing branch,
including intermediate commits created with `--no-verify`. It checks force
updates against the actual advertised old commit and rejects discarded
published handoff history. New branches query advertised remote heads and
require their objects locally; fetch unknown history instead of assuming an
empty remote. Root repositories are supported with a null bootstrap parent.
Branch deletions and tag-only updates introduce no branch commits and are
ignored. Shallow repositories must fetch full history.

Unchanged complete snapshots can travel through merge/squash operations if
their original checkpoint object is available and the project and master
snapshots match exactly. Integration that changes the snapshot needs a fresh
checkpoint and refreshed context. Divergent histories must be reconciled by
retaining each branch's entries verbatim, in their original order, beneath a
new entry. Fetch the source branch before squash validation when necessary;
do not bypass a missing-object failure.

## Filesystem workflow

Configuration is in [handoff-policy.json](../../handoff-policy.json). Git mode
checks all tracked project paths; filesystem mode uses the explicit include
and exclude patterns there. Dependencies, build outputs, local secrets, data,
state and vendored dependencies are excluded. Paths are project-relative;
files, executable modes and symbolic-link targets have SHA-256 content records.
Renames appear as removal/addition. Symlinks are not followed outside the tree.

In a source archive with no Git metadata:

```bash
python scripts/check_handoff.py init
# Edit project files and manually prepend/review a complete master checkpoint.
python scripts/check_handoff.py refresh-context
python scripts/check_handoff.py check
python scripts/check_handoff.py checkpoint
python scripts/check_handoff.py check
```

`init` explicitly accepts the first reviewed snapshot. `check` is read-only;
it validates either the accepted snapshot or a complete pending checkpoint.
Only `checkpoint` accepts subsequent changes. No-op checks/checkpoints leave
the state unchanged. Context records mode, baseline identity, changed paths and
digests. `.handoff-state/baseline.json` stores version, checkpoint ID, UTC time,
project hashes, the complete accepted handoff and a corruption checksum.
Keep this ignored directory locally; back it up with the project archive.
State acceptance uses an exclusive lock and an atomic replace, rechecking
the project before acceptance. A failed acceptance retains the old baseline.

Missing, incompatible or damaged state fails. Restore the last accepted state
from a backup, or explicitly acknowledge loss of historical assurance:

```bash
python scripts/check_handoff.py init --recover "Explain loss and manual history review"
```

Recovery retains an existing damaged baseline as a recovery file and records
the reason. It establishes a new baseline; it does not prove missing history.
A stale lock requires confirming no checkpoint command is running before
manual removal. File changes after refresh require renewed review and refresh.
Filesystem enforcement runs only when these explicit commands execute; it
cannot block arbitrary edits or claim to satisfy Git commits, pushes or CI.

## CI, validation and recovery

The existing GitHub Actions workflow adds the exact check **Handoff
checkpoints**, with full-depth checkout, pull-request source objects retained
for squash validation, and published/base history validation.
Administrators should require that check in branch protection. This change
does not modify branch protection or merge anything. Local hooks can be
bypassed; CI checks each policy-era ancestor so a later good checkpoint cannot
excuse a bad intermediate commit. Repository administrators remain responsible
for protecting the workflow and bootstrap policy against deliberate bypass.

Run `python -m pytest -q tests/test_handoff_checkpoints.py` for real repository,
hook and filesystem scenarios; run `python -m pytest` for the project suite.
For missing objects, fetch the specific remote/source history, then retry.
For stale context, review/stage prose and project changes, refresh and restage.
For rewritten history, restore the exact old text and add a correcting entry.
Repair invalid unpublished commits individually (for example with interactive
rebase), regenerating their actual context. Do not add a final checkpoint and
pretend earlier invalid commits passed. Published invalid history needs an
explicit maintainer-led policy/recovery decision; it is never silently exempted.

There is no configured documentation site or strict documentation builder in
this repository. Markdown links/anchors and master structure are checked for
the changed documents during this task; ingestion tests remain the project
authority. These checks enforce integrity, freshness and consistency. Humans
remain responsible for accuracy, honest verification and priorities.
