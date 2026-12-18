# Contributing to snapcast-heos

Thanks for your interest in contributing! These guidelines apply to everyone working on this
repository, human or AI.

## Project overview

`snapcast-heos` is a Rust service that bridges a [Snapcast](https://github.com/badaix/snapcast)
stream to a Denon/Marantz HEOS device. It is licensed under GPL-3.0 and is meant to be deployed
as a container image.

- Single binary crate, Rust edition 2024.
- The toolchain is pinned in `rust-toolchain.toml`; `rustup` picks it up automatically.
- User-facing documentation (README) focuses on `docker` / `docker compose`.

By contributing, you agree that your contributions are licensed under the GPL-3.0.

## Git hooks

This repository uses [prek](https://github.com/j178/prek) (a drop-in replacement for
[pre-commit](https://pre-commit.com/)) with hooks configured in `.pre-commit-config.yaml`. Both the
`pre-commit` and the `commit-msg` hooks must run for every commit.

1. Install `prek` or `pre-commit`. The commands are the same for both.

2. Install both hook types once after cloning:

   ```sh
   prek install --hook-type pre-commit --hook-type commit-msg
   # or: pre-commit install --hook-type pre-commit --hook-type commit-msg
   ```

3. Before opening a pull request, run the hooks on the whole tree:

   ```sh
   prek run --all-files
   ```

4. Do not skip hooks (`--no-verify`, `-n`, `SKIP=...`) or weaken the hook configuration to make a
   failure go away. Fix the cause instead.

5. If a hook modifies files (for example `end-of-file-fixer`, `trailing-whitespace`,
   `rumdl-fmt`, `ryl-format` or `sourceheaders`), the commit is aborted. Review the change, stage
   it and commit again.

## Commit messages

Commit messages are checked by `gitlint` in the `commit-msg` hook.

- Use [Conventional Commits](https://www.conventionalcommits.org/) with a capitalized subject,
  for example `feat(heos): Add volume control` or `ci(pre-commit): Add hooks`.
- Keep the subject line at 72 characters or less, with no trailing period.
- Keep messages brief. The body explains *why* the change is made: the problem, motivation or
  trade-off. Do not paraphrase the diff or list the files touched; the code shows what changed.
  Leave the body out if the subject already says everything.
- Separate the body from the subject with a blank line and wrap it at 72 characters.
- One logical change per commit.

## Code style and checks

- Format with `cargo fmt --all`.
- Code must pass
  `cargo clippy --locked --workspace --all-features --all-targets -- -D warnings`.
- Run `cargo test --locked` when you change code.
- Every source file starts with the GPL-3.0 license header. The `sourceheaders` hook adds it
  automatically; do not remove or alter existing headers.
- Markdown is formatted by `rumdl`, YAML is linted and formatted by `ryl`, and spelling is
  checked by `codespell`. Add genuine false positives to `.codespellignore`.

## Dependencies

- Pin new dependencies and keep `Cargo.lock` committed. Use `--locked` for cargo commands.
- Update dependencies in dedicated commits of type `chore(deps)`, for example
  `chore(deps): Update tokio to 1.50.0`, separate from feature or fix commits. Code changes that
  an update requires belong in the same commit. Adding a new dependency for a feature belongs in
  that feature's commit.
- Hook revisions in `.pre-commit-config.yaml` are pinned to commit SHAs with a
  `# frozen: vX.Y.Z` comment. Keep that format when updating (`prek autoupdate --freeze`), and
  commit hook updates as `chore(deps)` as well.

## Security

- Never commit secrets, credentials or local configuration. `gitleaks` and
  `detect-private-key` run as hooks, but do not rely on them.
- The container image must stay hardened: minimal/distroless base, non-root user, compatible
  with a read-only root filesystem and with all capabilities dropped.
