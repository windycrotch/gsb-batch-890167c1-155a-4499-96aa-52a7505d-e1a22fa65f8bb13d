# Project instructions

Read README.md for project context.

`.agents/skills` contains the repository's own skills. `.claude` is a committed symlink to `.agents`, so Claude Code and Codex can discover them. The repository does not import Niteo rules or skills. Developers may provide them globally.

Use `plugins/passlet-dev/skills/passlet/SKILL.md` for authenticated GitHub operations.

Before v1.0, do not preserve backward compatibility. Remove obsolete commands, aliases, and formats instead of keeping compatibility paths.

Workflow `uses:` lines carry version tags, and `.github/workflows/actions.lock` records the commit each one runs. Never edit `actions.lock` by hand. After any `uses:` change or a new workflow, run `gh actions-lock` to regenerate it; install the version `verify-lockfile.yml` pins, with `gh extension install github/gh-actions-lock --pin <version>`. The `Verify GitHub Actions lockfile` check fails a pull request until the lockfile matches.
