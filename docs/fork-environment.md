# hcom checkout and installation

The source refs and installed command below were checked on 2027-01-02.
`~/Projects/hcom` is the active source checkout and holds the common Git directory.

| Purpose | Ref | Verified commit |
| --- | --- | --- |
| Pristine upstream | [`upstream/main`](https://github.com/aannoo/hcom/tree/main) | `de33e31` (`v0.7.31`) |
| Maintained downstream | [`patches/upstream-de33e31`](https://github.com/Enferlain/hcom/tree/patches/upstream-de33e31) | `5064816` |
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
| Resolved executable | `~/.local/share/hcom/releases/local-sandbox-0.7.31-5064816/hcom` |
| Rollback executable | `~/.local/share/hcom/releases/local-sandbox-0.7.31-fa529ae/hcom` |
| `dev_root` override from hcom state | Unset |
| Default runtime state | `~/.hcom` |
| Qualified OpenShell VM runtime | `~/.local/share/openshell/releases/vm-0.1.11-38edc8ed/bin/` |

The installed hcom is a locked release build from `5064816` (`sha256: 26f5b43b2d1def17cf3f30b91f5ae869de2b642c64ce53cd4fbccb6e25ffa5f0`).
Its adjacent `source.json` records the commit, binary digest, and rollback
directory (`local-sandbox-0.7.31-fa529ae`). Before activation, the build opened
a copy of the active database cleanly (`hcom status`).

### Post-OpenShell downstream fixes

The [patch manifest](fork-patches.json) currently ends at the OpenShell series
(`dffbdc6`). The following subsequent fixes are included in the installed build:

- **`5064816` (`hcom-bfe`) — Streaming disk-backed sandbox base bundles:**
  - Widened `TransferManifest.base_bytes`, `FrameBody::ArtifactFetch.offset`, `FrameBody::ArtifactChunk.offset`, and `resolve_base_bundle_limit_bytes` to `u64`, and raised `HARD_MAX_BASE_BUNDLE_MIB` to `65536` (64 GiB; default remains 64 MiB).
  - Replaced full-file `Vec<u8>` base bundle reads with 64 KiB streaming header/SHA-256 inspection and chunk reads (`open_base`, `inspect_base_file`, `read_base_chunk`, `link_or_stream_copy`, `verify_base_path`, `verify_staged_files`).
  - Migrated `sandbox_verified_bundles` to nullable `base_bundle` plus `base_bundle_path`, `base_bytes`, and `base_sha256` while preserving `sandbox_host_validation` / `sandbox_artifact_grants` foreign keys and legacy BLOB read fallback. Deduplicates retained base bundles under `<hcom_dir>/sandbox-runs/base-bundles/<sha256>.bundle` via hard link (streaming copy on `EXDEV`).
  - Removed the hardcoded `1012924416` ceiling from `sandbox_guest_artifact_intake` and streamed guest artifact staging directly to disk. Both host and newly provisioned guest VMs must run this build.
- **`be07cf8` (`hcom-csq`) — Configurable sandbox base bundle cap:**
  - Added optional `max_base_bundle_mib` in `sandbox-profiles.toml` and `HCOM_SANDBOX_MAX_BASE_BUNDLE_MIB` env fallback (default 64 MiB, initially clamped at 950 MiB under SQLite's BLOB limit and raised to 65536 MiB by `hcom-bfe`). Scaled Git `RLIMIT_FSIZE`, `RLIMIT_AS` (Linux), and timeout with base bundle size, and passed the resolved limit to `sandbox-guest-source`.
- **Deferred follow-up:** `hcom-4mp` (secondary Dolt/MySQL TCP access from OpenShell VMs) deferred in favor of coordinator-owned `bd` on the host; revisit only with read-only host-brokered `bd` RPC over the existing `hcom` bridge if needed.

- **`fa529ae` (`hcom-7s7`) — Live sandbox team directory pushes:**
  - Added host→guest `FrameBody::UpdateDirectory` with shared `validate_directory` checks (direction-gated to host→guest after `Hello`).
  - Added `Peer::poll_directory` (250ms cadence, max 1 in-flight write, rotation-safe, skips unchanged snapshots and `Some -> None` teardown) and checked/queued directory updates in `Peer::poll_outbox` strictly before outbound `Deliver`/`DeliverAssignment` frames so guests learn about newly joined senders before receiving mail from them.
  - Verified with Rust `sandbox::`, `send_delivery`, and `worker_results` tests plus a 2-guest subprocess E2E test against `target/release/hcom sandbox-guest-bridge` (late join, bidirectional `PING`/`PONG`, and retirement). Both host and newly provisioned guest VMs must run this build to speak `UpdateDirectory`.

- **`6c62097` (`hcom-2s7`, `hcom-xcz`, `hcom-vcy`, `hcom-snh`) — Antigravity hook & DB fixes:**
  - Switched Antigravity hook injection to nested `injectSteps[*].systemMessage.systemMessage` (replacing deprecated `ephemeralMessage`) and `PreToolUse` `UpdateInput` to `{"decision": "allow", "overwrite": ...}`.
  - Stopped duplicating persisted `systemMessage` bootstrap on repeated `PreInvocation` calls for the same `conversationId`, and reset `name_announced` when the same Antigravity process switches `conversationId` (`A -> B`).
  - Deferred Antigravity `PreInvocation` `name_announced` commit to `delivery_ack` after stdout flush succeeds via `prepare_bootstrap_once` (without overwriting `ST_LISTENING`/`"start"`).
  - Fixed `ensure_private_db` TOCTOU race on SQLite `-wal`/`-shm` sidecars by handling `NotFound` directly from `set_private`.
  - Documented Antigravity skill directories (`~/.gemini/config/skills/` and `.agents/skills/`) in [`setup.md`](../skills/hcom-agent-messaging/references/setup.md).
- **`283c803` (`hcom-co8`) — PID-namespace sandbox reaping guard:**
  - Recorded Linux `pid_ns` (`/proc/self/ns/pid`) alongside `pid_identity` in `launch_context` without changing `pid_identity`'s format.
  - Guarded `reap_if_process_gone`, `reap_dead_processes_throttled`, `cleanup_stale_instances`, and `InstanceRow::pid_reused` against cross-PID-namespace mismatches and sandboxed callers (`is_sandboxed()`), preventing Codex's PID-namespace sandbox from falsely reaping live host agents as `process_exit`.
- **Related Antigravity tracking:** `hcom-a34` closed (VS Code extension sessions stay manual via `hcom start` + `hcom listen`); `hcom-orm` deferred (upstream `agy 1.6.4` Turn-1 hook reload startup race).

The prior `bc426b0` release completed the disposable OMP OpenShell smoke test
on the qualified VM runtime (delivery, Git artifact collection, and VM absence
after cleanup). OpenShell on PATH still reports `0.1.3`; sandbox profiles can
select the qualified runtime by absolute path. Configure a gateway and profile
for ongoing use according to the [launch guide](openshell-launch-profiles.md).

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
