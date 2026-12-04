# Maintaining the downstream patch series

See [hcom checkout and installation](fork-environment.md) for the current source refs, installed executable, and historical archives.

The foundation is upstream `de33e31a0cdbba4c5863f7cc050d8b79aa50bcdf` (0.7.31). The accepted previous rebuild is reference material, not a replacement source tree. The machine-readable [manifest](fork-patches.json) assigns each retained contract to a patch or to upstream, records dependencies and focused checks, and defines the intended behavior. Beads tracks implementation progress; this document describes the maintenance contract.

Upstream supplies Hermes provider registration, detection, plugin/backend ownership, installation, launch/resume/configuration and launched-session bootstrap. It also supplies the generic `events --follow` stream. Keep these implementations. Add only missing participation/search and observation/result behavior. Six shared Hermes contracts received no legacy implementation port: pristine-upstream Hermes Rust tests (32 passed, one ignored), its Python plugin suite (71 passed), and two adapted retained conformance tests passed. Four upstream generic-follow integration tests also passed. These checks establish the exercised behavior, not exhaustive equivalence.

## Patch inventory

New single-commit patches carry a `Fork-Patch: <id>` trailer and list contract IDs in their bodies. Supporting conformance and documentation commits need no feature trailer. The sandbox work already landed incrementally, so its entries use inclusive `commit_range` endpoints pinned to full Git object IDs. The verifier checks linear ancestry and prints each member in replay order under its patch ID. Dependencies determine stacking order, and a patch may touch the same upstream file as another patch.

When sandbox production code changes, extend its pinned range if the new commits are contiguous. Otherwise add a manifest entry and a feature trailer. Update the manifest as part of the same change so replay includes the follow-up.

| Patch | Contracts | Depends on |
| --- | --- | --- |
| transcript-diagnostics | `transcript-path-diagnostic` | — |
| messaging | `explicit-send-policy`, `targeted-recipient-wake`, `request-ack-result-separation`, `thread-membership-lifetime` | — |
| approval-ownership | `approval-owner-race-safety` | — |
| antigravity-banner | `antigravity-idle-mode-banner` | — |
| antigravity-survey | `antigravity-feedback-survey` | approval-ownership |
| connection-signal | `subagent-connected-signal` | — |
| filtered-observation | `filtered-listen-isolation`, `events-wait-boundaries` | — |
| worker-progress | `durable-events-stream`, `compact-progress-stream` | messaging, filtered-observation |
| worker-results | `correlated-result-outcomes`, `provider-result-recovery`, `typed-launch-blockers` | messaging, approval-ownership, worker-progress |
| native-participation | `claude-native-session-start-adoption`, `codex-wrapperless-vscode-adoption`, `codex-thread-sender-resolution`, `tool-family-authoritative-binding`, `recent-kimi-bind-safety`, `hermes-session-attribution`, `hermes-session-adoption` | approval-ownership, connection-signal |
| hermes-extensions | `hermes-hook-dispatch`, `hermes-transcript` | native-participation |
| sandbox-core-openshell | `sandbox-durable-team-routing`, `sandbox-final-reports-and-artifacts`, `openshell-managed-vm-workers` | messaging, worker-results, native-participation, hermes-extensions |
| sandbox-fork-integration | `sandbox-fork-result-and-progress-adapters` | sandbox-core-openshell, worker-progress, worker-results |
| sandbox-claude-idle-delivery | `openshell-claude-pty-idle-delivery` | sandbox-core-openshell |
| sandbox-opencode-candidate | `openshell-opencode-managed-bootstrap` | sandbox-claude-idle-delivery |
| sandbox-opencode-delivery-evidence | `openshell-opencode-admitted-delivery` | sandbox-opencode-candidate |
| sandbox-profile-provider-route | `openshell-profile-selected-provider-route` | sandbox-opencode-candidate |
| sandbox-guest-tool-rules | `openshell-managed-guest-tool-rules` | sandbox-profile-provider-route |

Corrected retained transcript tests also pass upstream's session-scoped tracked search, while exposing four extension gaps: recorded-profile discovery under `--all`, tracked corrupt-database failure reporting, and two partial-error cases under `--all` (including a reached result limit). The local search extension covers those gaps; blank session attribution never broadens to the whole shared database.

Ordinary Hermes session ownership and explicit `hcom start` share the native participation binding layer. The later Hermes extension adds plugin hook discovery/delivery and recorded-profile transcript search, while retaining upstream gateway and parser implementations. Compact progress omits raw messages and command text; projected file paths remain untrusted input.

Waits without `--after-id` arm at the current durable cursor, including unfiltered waits; they do not retain upstream's 10-second quick lookback. Capture `events --cursor` before launching work and pass that cursor to include an event that arrives before the wait begins. Unfiltered waits retain the one-time unread preview, while filtered or explicit-cursor waits leave unrelated messages out of their output. `events --cursor` suppresses after-command inbox delivery to keep stdout machine-readable, leaving messages unread. One-shot wait and result output may add `data.message` as an alias of `data.text`, including with `--full`; it is not an exact stored-event representation.

## OpenShell patch dependencies

The opt-in OpenShell mode is the worker isolation scope of this series. The [checkout and installation guide](fork-environment.md#historical-references) indexes the historical isolation and Hermes work.

- **Core and OpenShell runtime adapter.** The range `fe8f4e2^..6c532e5` contains the protocol, directory, durable queues and report ledger, plus OpenShell exec, provisioning, lifecycle and views. The runtime adapter uses the core's captured bindings and durable state. The core wire and ledger code build without an OpenShell SDK. The landed range hooks into the fork's messaging and native lifecycle code, including its start/rebind paths, and protects the Hermes extension's recorded-profile transcript search from guest paths. Its early result-wait wiring in `deb8cab` and `0b25ef8` also touches the fork waiter. The existing worker-results chain brings in worker-progress and approval ownership on this checkout. The [isolated upstream replay](openshell-upstream-replay.md) records the adaptations for applying the same core on the pinned base.
- **Fork CLI adapter.** Commit `1f40e5c` consolidates sandbox result wait wiring in `src/commands/events/sandbox_adapter.rs` and adds sandbox compact views. It uses the sandbox ledger and authenticated activity snapshots together with the existing result-wait and compact stream contracts.
- **External runtime.** The Linux VM path requires a qualified OpenShell CLI, gateway and VM driver. Transport and launch fixtures used the patched 0.1.7 evaluation runtime. Stop, start and delete require an endpoint that enforces the captured sandbox ID and a CLI exposing `--expected-sandbox-id`. The lifecycle fixture used 0.1.11 at `2b03ec2d43c574ebe8df85426ddb7ceb98fc50c2` plus local VM generation and lifecycle fencing changes. See the [runtime and launch guide](openshell-launch-profiles.md) and [lifecycle qualification notes](../openspec/changes/add-openshell-sandbox-mode/design.md#8-lifecycle-and-cleanup-preserve-unresolved-work).

## Checking a checkout

```sh
python3 scripts/fork-check.py
python3 scripts/fork-check.py --verify-series
python3 scripts/fork-check.py --test worker-results
python3 scripts/fork-check.py --test sandbox-core-openshell
python3 scripts/fork-check.py --test sandbox-fork-integration
```

The manifest's focused checks run against the complete checkout. When creating a series, build and run the relevant checks at each single-commit patch and at the end of each patch range to catch dependencies on later patches. Run serial Rust tests, formatting, strict all-target Clippy, locked release build, and relevant upstream plugin/type checks at the completed series. Record independent review and unrun platform/provider checks in the validation record. Do not claim a live-provider check from a fixture-only test.

Task 7.2 verification on `1f40e5c` mapped 62 commits in order. The 11 original trailer commits precede 50 core and OpenShell commits from `fe8f4e2` through `6c532e5` and the fork adapter at `1f40e5c`. Both sandbox manifest test sets passed (188 tests passed and two opt-in tests skipped). These checks ran in the fork checkout. Task 7.3 covers replay against pristine upstream.

## Updating upstream

1. Fetch upstream and choose an exact revision R.
2. Run conformance checks for any behavior upstream may now cover. Adapt tests to the current public behavior; an obsolete internal API or screen glyph is not evidence that upstream lacks the feature.
3. Start the next candidate branch at R. Carry the supporting manifest, checker and useful conformance tests too, adapting their registration to R. Replay the commits listed by `--verify-series` in order, including every commit in each retained range. Repository-local `rerere` is enabled. Review every reused resolution.
4. Resolve conflicts against the behavior contracts and current upstream implementation. If upstream covers a contract, remove its local implementation and keep useful conformance tests. If it covers part, retain only the missing extension. Preserve upstream thread persistence and Hermes plugin/parser/gateway handling.
5. Run focused checks at each replayed patch, then the complete gates and independent review. Update manifest ownership, dependencies, checks, pinned range endpoints, and `last_checked_upstream` values.
6. Qualify a candidate executable before changing the installed release. Preserve a working rollback and current messages. Publication, main-branch migration, installation and removal of reference worktrees follow the user's authorized scope.

This avoids reviewing every upstream commit individually. It cannot eliminate conflicts where both implementations deliberately change the same behavior.

## Database compatibility

Approval-owner state is an additive column managed by `db/fork_schema.rs`; it does not consume upstream migration numbers. Both current upstream databases and the installed older fork must retain rows, messages and cursor state. The older fork used schema version 19 for this column, while upstream used 19 for an FTS repair. A narrow compatibility path reapplies that upstream repair when upgrading the older fork. Keep migration/concurrency regression tests with the approval patch.

## Files and installation

Source, regression tests, the manifest, this procedure and portable validation summaries belong in Git. `.patch-artifacts/` holds ignored reference copies, pristine-source test snapshots, raw review output, logs and executable candidates. `target/` is regenerable Cargo output. Provider/model preferences and user workflow scripts remain external assets.

The maintained branch is checked out in `~/Projects/hcom`, which holds the common Git directory. Use a temporary linked worktree when a pristine build or replay candidate needs its own working files. Remove it through `git worktree remove` after preserving any local changes and validation evidence. Candidate builds produce artifacts under `target/`; installation is a separate step.
