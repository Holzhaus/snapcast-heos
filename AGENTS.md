# AGENTS.md

Instructions for AI coding agents working on this repository.

## Follow CONTRIBUTING.md

Read [CONTRIBUTING.md](CONTRIBUTING.md) first. Everything in it applies to agents as well. The
rules below are additional, agent-specific requirements; where they are stricter, they win.

## Git hooks

- Use `prek` if it is installed, otherwise `pre-commit`.
- Before your first commit, check that both the `pre-commit` and the `commit-msg` hooks are
  installed, and install them if they are not (see CONTRIBUTING.md).
- **Never** bypass hooks: no `--no-verify`, `-n`, `SKIP=...` or `PREK_ALLOW_NO_CONFIG`, and no
  edits to `.pre-commit-config.yaml` or tool configuration whose purpose is to silence a failure.
  If you cannot fix a failure, stop and report it to the user.
- A failed hook means the commit did not happen. Fix the issue and create the commit again; do
  not `--amend` the previous commit instead.
- Run `prek run --all-files` (or `pre-commit run --all-files`) before you report a task as
  done, and report any failure.

## Scope

- Do not change the pinned toolchain in `rust-toolchain.toml`, the hook configuration or the
  license unless the user asks for it.
- Do not commit, push or rewrite history unless the user asks for it.

## Real hardware

Never send commands (play, stop, volume, etc.) to a real HEOS device or Snapcast server on the
local network without explicit approval from the user for that specific session. These devices
are in active use. Read-only discovery (SSDP) is fine. Prefer mocks and tests behind the crate's
own traits.
