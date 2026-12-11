# hcom checkout and installation

The source refs and installed command below were checked on 2026-12-11.
`~/Projects/hcom` is the active source checkout and holds the common Git directory.

| Purpose | Ref | Verified commit |
| --- | --- | --- |
| Pristine upstream | [`upstream/main`](https://github.com/aannoo/hcom/tree/main) | `de33e31` (`v0.7.31`) |
| Maintained downstream | [`origin/patches/upstream-de33e31`](https://github.com/Enferlain/hcom/tree/patches/upstream-de33e31) | `bc426b0` |
| Older fork lineage | [`origin/main`](https://github.com/Enferlain/hcom/tree/main) | `9edca22` |

The local `patches/upstream-de33e31` branch tracks the matching branch on `origin`. Use `upstream/main` to inspect pristine source from the same Git repository.

```sh
cd ~/Projects/hcom
git fetch upstream --tags
git fetch origin
git log --oneline upstream/main..HEAD
git diff --stat upstream/main...HEAD
python3 scripts/fork-check.py --verify-series
```

The [patch manifest](fork-patches.json) records the original 11 patches and the OpenShell entries, their dependencies, and the contracts supplied by upstream. The [maintenance guide](fork-patches.md) gives the replay procedure for a new upstream revision. The [series validation record](fork-validation.md) describes the October qualification and its test scope.

The maintained source includes the opt-in [OpenShell sandbox implementation](fork-patches.md#openshell-patch-dependencies).
The [OpenSpec checklist](../openspec/changes/add-openshell-sandbox-mode/tasks.md)
is complete. [Live acceptance](openshell-live-acceptance.md) records the managed
Claude Code, Codex, OMP, OpenCode, and Hermes runs and the tested fault cases.
The patched OpenShell 0.1.11 Linux VM runtime was used for final qualification.
The managed Hermes guest uses its private gateway. Shared host Hermes launch
binding is tracked in `hcom-zff`.

The legacy isolated-workspace implementation, standalone Hermes bridge/dashboard,
older rebuild, and abandoned integration remain historical references.

## Installed command

| What | Location |
| --- | --- |
| Command on `PATH` | `~/.local/bin/hcom`, reports `hcom 0.7.31` |
| Resolved executable | `~/.local/share/hcom/releases/local-sandbox-0.7.31-bc426b0/hcom` |
| `dev_root` override from hcom state | Unset |
| Default runtime state | `~/.hcom` |
| Qualified OpenShell VM runtime | `~/.local/share/openshell/releases/vm-0.1.11-38edc8ed/bin/` |

The installed hcom is a locked release build from `bc426b0`. Its adjacent
`source.json` records the commit, binary digest, and rollback directory.
Before activation, the build opened a copy of the active database and
preserved schema 20, the event cursor, and the instance count. A disposable
OMP worker on the installed OpenShell runtime completed both the initial
request and a later idle request on local Strata. hcom observed delivery,
collected a Git artifact, and confirmed VM absence after cleanup.

OpenShell on PATH still reports `0.1.3`. Sandbox profiles can select the
qualified runtime by absolute path. The smoke test used a temporary
loopback gateway and launch profile. Configure a gateway and profile for
ongoing use according to the [launch guide](openshell-launch-profiles.md).

Check the effective hcom binary with `command -v hcom`,
`readlink -f "$(command -v hcom)"`, `hcom --version`, and `hcom status`.
Use `hcom config dev_root` to check the stored override.

The messaging skill is distributed separately. See the
[skill installation guide](../skills/hcom-agent-messaging/references/setup.md#install-the-optional-skill)
for per-harness discovery paths.

## Historical references

| Reference | What to recover |
| --- | --- |
| [Legacy design archive](https://github.com/Enferlain/hcom/tree/archive/legacy-design-20261120) at `9edca22` | Isolated-workspace design and scaffolding, earlier Hermes backend integration, worker-model notes, and legacy issue history. Start with [isolated worker workspaces](https://github.com/Enferlain/hcom/blob/9edca2213ea81a7ec2e237d80b0c0135e3bb4e86/docs/isolated-worker-workspaces.md). |
| [Upstream rebuild](https://github.com/Enferlain/hcom/tree/rebuild/upstream-f687a9c) at `c34bb9f` | Earlier upstream-based port and its [validation record](https://github.com/Enferlain/hcom/blob/c34bb9f/docs/fork-validation.json). |
| [Abandoned October integration](https://github.com/Enferlain/hcom/tree/archive/oct2-integration) at `379092d` | Attempted integration into the older fork lineage. |
| [Standalone Hermes plugin archive](https://github.com/Enferlain/hcom/tree/archive/hermes-standalone-plugin/src/hermes_plugin) at `0f6fd5e` | Exact standalone bridge, tests, and desktop dashboard source. |

Fetch the archival refs with `git fetch origin 'refs/tags/archive/*:refs/tags/archive/*'`. Inspect an archived file directly with `git show <ref>:<path>`.

Private local evidence is under `~/.local/state/hcom/checkout-archive/2026-11-20/`. It includes raw patch/rebuild evidence, the saved `.opencode` deletions from the retired patch worktree, the legacy agent/Beads configuration backup, and the original standalone Hermes folder. Local agent and Beads configuration still lives in the canonical checkout, excluded through `.git/info/exclude`.
