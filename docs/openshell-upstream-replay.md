# OpenShell replay on hcom upstream 0.7.31

Task 7.3 starts from upstream `de33e31a0cdbba4c5863f7cc050d8b79aa50bcdf`. The trial uses an isolated Git worktree and a source delta generated from this repository's `fe8f4e2^..6c532e5` range. The delta selects Cargo files, Rust sources and the upstream CLI and delivery test targets. It leaves out the early fork result-wait hunks in `src/commands/events.rs` and `src/commands/events/result.rs`, and the later fork adapter at `1f40e5c`.

The resulting tree retains upstream's events command and excludes the fork compact progress, result-wait CLI and approval-ownership patches. The sandbox result ledger and artifact checks are present. The trial exercises them through the portable reader, including progress, ambiguity, worker retirement, and required artifacts.

## Required adaptations

| Conflict | Resolution |
| --- | --- |
| `src/commands/send.rs` | Compose sandbox routing with upstream target resolution and ordinary broadcast preview. Add explicit `--broadcast` for sandbox guest fan-out and retain upstream's implicit ordinary sends. Keep sandbox report and initial-request checks on their bound routes. |
| `src/db/instances.rs` | Record sandbox delivery evidence in the same transaction as upstream's forward-only, generation-checked hook acknowledgement. Keep upstream's announcement update. |
| `src/notify/mod.rs` and `src/notify/wake.rs` | Wake the intended inbox endpoints and upstream's `events_wait` and `listen_filter` observers for sandbox delivery. Preserve the existing wake path for ordinary sends. |
| `src/commands/list.rs` | Add OpenShell placement to upstream's existing list payload and rendering. |
| `src/commands/transcript.rs` | Keep guest path filtering and authenticated guest transcript reads. Apply the filters at upstream's existing readers and leave the fork Hermes recorded-profile discovery out of the replay. |

The sandbox inbox tests call `ReportWait` directly in this tree. Its public sandbox types let a later command adapter use the same ledger. The observer tests register upstream's event wake kind. The ordinary launch fixture initializes its database with `events --last 1` on this base. The trial preserves normal local launch and send entry points alongside the optional sandbox mode.

## Verified snapshot

The local ref `trial/openshell-upstream-de33e31` pins `dfa4d4f9d305a8c8c6b8c04c12224c15cf431014`, a single commit whose parent is the pristine base. The resolved binary patch was also applied to a fresh Git index seeded from that base. It produced the same tree, `628460e036f22b7ed55285c2b56fcc5af0f84dca`. The events implementation matches upstream, and an isolated CLI help check confirmed that fork result and compact flags are absent.

| Check on the isolated Linux checkout | Result |
| --- | --- |
| `cargo build --locked` | Passed |
| `cargo test --locked --bin hcom sandbox:: -- --test-threads=1` | 114 passed, 2 opt-in tests skipped |
| `cargo test --locked --bin hcom commands::launch -- --test-threads=1` | 41 passed |
| `cargo test --locked --bin hcom commands::send -- --test-threads=1` | 50 passed |
| `cargo test --locked --test cli_smoke --test send_delivery -- --test-threads=1` | 56 CLI and 25 delivery tests passed |
| `cargo clippy --locked --bin hcom --test cli_smoke --test send_delivery -- -D warnings` | Passed |

The ordinary launch, send and sandbox tests use fixtures. Live VM and provider acceptance remains in Section 8. Raw logs and the resolved patch are in the local `.patch-artifacts/openshell-upstream.BnmFbi/` directory.
