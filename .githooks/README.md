# Git Hooks

This checkout uses repo-local hooks to keep commits authored by the configured
Git identity rather than by coding agents.

Install for this clone:

```bash
git config core.hooksPath .githooks
git config user.name "Your Name"
git config user.email "you@example.com"
```

The hooks enforce both author and committer identity and reject commit messages
that add Claude, Codex, OpenAI, Anthropic, ChatGPT, Copilot, assistant, or agent
as co-authors.

The existing pre-commit runner also validates the staged canonical handoff. The
pre-push wrapper validates every policy-era outgoing branch commit and retains
any previous hook installed through `scripts/install_handoff_hooks.py`. See the
[checkpoint workflow](../docs/development/handoff_checkpoints.md) for activation
and recovery. Set `HANDOFF_PYTHON` if `python3` is not your desired interpreter.
