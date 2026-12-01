# Snapper — agent instructions (Codex)

## Read first

Explicitly read these files at the start of every session (this index does not auto-include them):

- `.github/copilot-instructions.md` — project standards and quality gate;
- `proprietary/memory/reference_fleet_operating_rules.md` — active fleet operating rules;
- `proprietary/memory/MEMORY.md` — project memory index.

The `proprietary` submodule may be absent; skip the `proprietary/` files if it is not present.

## Source of truth

Project standards live in `.github/copilot-instructions.md`.

This file is an index; it does not auto-include other files. When working on code or docs, explicitly read
`.github/copilot-instructions.md` first (and re-read it if you suspect it changed).

## Working protocol

Follow the workflow and quality gate defined in `.github/copilot-instructions.md` (including running `make check-all`
before finishing tasks, where applicable).
