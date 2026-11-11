# GitHub Setup

How this repository is wired to GitHub and the Claude GitHub Actions integration.

## Remotes

| Remote | URL | Purpose |
|---|---|---|
| `origin` | `https://github.com/CanyonAtwood/finally.git` | Personal private repo. Push here. |
| `upstream` | `https://github.com/ed-donner/finally` | Course repo. Pull course updates from here. |

Pull course updates:

```bash
git fetch upstream
git merge upstream/main
```

## Claude GitHub Actions

| Workflow | File | Trigger |
|---|---|---|
| Claude Code | `.github/workflows/claude.yml` | `@claude` mentioned in an issue, issue comment, PR review or PR review comment |
| Claude Code Review | `.github/workflows/claude-code-review.yml` | Pull request opened or updated |

Requirements (all done):

- The Claude GitHub App is installed on the `CanyonAtwood` account with access to this repo.
- The repository secret `CLAUDE_CODE_OAUTH_TOKEN` is set. It was generated with `claude setup-token`.
  To rotate it, run `claude setup-token` and then `gh secret set CLAUDE_CODE_OAUTH_TOKEN -R CanyonAtwood/finally`.

The workflows grant Claude **read-only** repository permissions, so it can comment but not push.
Change `contents`, `pull-requests` and `issues` to `write` in `claude.yml` to let it push commits
and open PRs.

## WSL notes

The repo lives on the Windows drive (`/mnt/c/...`), which causes a few WSL-specific problems:

- **`/install-github-app` fails from WSL.** It needs the `gh` CLI, and only Windows `gh.exe` is
  installed. Run it from Claude Code in PowerShell instead, or do the manual setup above.
- **WSL `git` can't write `.git/config`** (`could not lock config file`). The files are owned by
  Windows. Use Windows git (`"/mnt/c/Program Files/Git/cmd/git.exe"`) or PowerShell for remote
  and config changes.
- **Line endings:** the working tree is checked out with CRLF, and the repository stores LF. Stage
  with `git -c core.autocrlf=input add <files>` from WSL to avoid whole-file diffs.
