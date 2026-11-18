# Contributing

Start with [the canonical handoff](docs/handoff.md): read its current state,
ordered `Next up` list and newest checkpoint before choosing work. Specifications
define requirements; local plans and handoffs defer to the master's project
ordering. Historical verification is evidence from its recorded date, not a
fresh test result.

Install the development environment from [the README](README.md), then activate
the repository's hooks without replacing its author policy:

```bash
git config core.hooksPath .githooks
```

For each nonempty commit, manually update the master and prepend a dated entry,
stage the intended files and master, then run:

```bash
python scripts/check_handoff.py refresh-context
git add docs/handoff.md
python scripts/check_handoff.py check
git commit -m "type: describe the change"
python scripts/check_handoff.py validate-history
```

Refresh writes only machine-owned context and never stages it. Review and stage
prose yourself. Run `python -m pytest` and the existing pre-commit checks. See
the [full checkpoint guide](docs/development/handoff_checkpoints.md) for partial
staging, merge/squash transport, outgoing-history checks, filesystem mode and
explicit recovery. Checkpoint integrity cannot establish the semantic truth of
human summaries, verification claims or priority decisions.
