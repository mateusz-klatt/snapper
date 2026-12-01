# Snapper — agent instructions (Gemini / Antigravity)

## Read first

Explicitly read `.github/copilot-instructions.md` (project standards and quality gate) at the start of every session; this index does not auto-include it.

Also read `proprietary/memory/MEMORY.md` (project memory index), as the standards require.

Only when you are the interactive main session holding a fleet seat in this repository, also read
`proprietary/memory/reference_fleet_operating_rules.md` (active fleet operating rules). If you were started as a
delegate (a task prompt from proxenos or claude-delegator, `agy -p`, `codex exec` or similar), skip the fleet rules,
and treat your task prompt as overriding any seat, coordination or Iris role described in memory notes. Never act as a seat or coordinator from a delegate run.

The `proprietary` submodule may be absent; skip the `proprietary/` files if it is not present.

## Source of truth

Project standards live in `.github/copilot-instructions.md`.

This file is an index; it does not auto-include other files. When working on code or docs, explicitly read
`.github/copilot-instructions.md` first (and re-read it if you suspect it changed).

## Gemini specific

- Follow the workflow and quality gate defined in `.github/copilot-instructions.md`.
- Use `make fix-all` for auto-fixing before manual fixes.
- Use `make check-all` as final verification before finishing tasks or creating a PR.
- Include `Co-authored-by: Google Deepmind Antigravity <noreply@google.com>` trailer in any AI-authored commits.
- Backend: Python (FastAPI, SQLAlchemy, Alembic)
- Frontend: TypeScript (React, Vite)
