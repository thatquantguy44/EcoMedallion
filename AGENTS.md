# Project Agent Guidance

## Canonical project pickup

Start work by reading [the master handoff](docs/handoff.md), including its
current state and newest checkpoint. It owns project status, stopping point,
ordered priorities, verification limitations and next pickup. Other plans and
handoffs defer to that ordering; specifications retain authority over contracts.

Every nonempty project commit requires a complete new master checkpoint.
Review the human fields, stage the intended snapshot, run
`python scripts/check_handoff.py refresh-context`, then explicitly restage the
master before committing. Preserve old entries verbatim. Do not automatically
stage generated context or invent verification evidence. See the
[checkpoint workflow](docs/development/handoff_checkpoints.md) for Git hooks,
filesystem mode, recovery and CI. Local filesystem checkpoints do not satisfy
Git commit, push or CI checks.

## Pinned engineering workflow library

The complete agent workflow library is pinned as a Git submodule at
`vendor/agent-skills`. Initialize it after cloning with:

```bash
git submodule update --init --recursive
```

For non-trivial build, support, debugging, review, documentation, or release
work, first read `vendor/agent-skills/skills/using-agent-skills/SKILL.md`, then
read only the `SKILL.md` files it routes to for the current task. Do not load
all skills into context. Apply the library incrementally because this is an
established codebase: preserve repository conventions, characterize existing
behavior before risky changes, and use the project's own tests and runbooks as
the final authority.

The library's root `AGENTS.md` governs maintenance inside the submodule only;
it is not a project-wide instruction file. User, system, developer, and this
repository's instructions take precedence over vendored guidance.

Do not edit vendored files from the parent repository. Pin upgrades by moving
the submodule commit in a dedicated reviewed change, following
`docs/development/agent_library.md`.

## Portable documentation

Keep documentation and examples independent of any maintainer's GitHub
account or workstation. Use repository-relative links for project files and
generic placeholders for repository owners, addresses, and local paths.
Keep genuine third-party source links and attribution when relevant.
