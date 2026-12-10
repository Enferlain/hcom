# OpenShell live acceptance evidence

The 8.1 and 8.2 records come from the disposable December 3 fixture `run.q0vONy`. See the [acceptance summary](../openshell-live-acceptance.md) for the workflow and environment. The original workspace under `.patch-artifacts/openshell-section8/` also holds runtime fingerprints and broader diagnostics.

- [8.1](evidence81/) preserves the workflow, original receipt and ready report, and an allowlisted export from `host-hcom/hcom.db` for request 14 and final 15. The final's ledger row carries the worker-reported descriptor. The ready report carries the verified transfer. The successful harness checked `artifacts_pending` immediately before collection, then checked the same final and its transfer ID after collection. The pending command's stdout was held in memory.
- [8.2](evidence82/) preserves the canonical workflow unchanged. Its two assignment records include distinct delivery receipts, and the handoff record includes the guest B staging response and its checked filename. The allowlisted export from `host-hcom82-final/hcom.db` retains both final events and their exact request links. Cleanup records in both workflows were written only after the paginated-list guard, captured ID absence, and driver state directory absence checks passed.
- The preservation JSON records distinguish the successful in-memory equality assertions from retained values. For 8.1 the dedicated Hermes transcript records the same session ID at enrollment, the successful assignment tool call, and the ensuing assistant response. The final hcom instance row was removed by stale cleanup. The historical before-and-after checkout values were never serialized. The reported base identifies the fixture HEAD used in the run. The later fixture HEAD, porcelain status, and index SHA-256 are separate observations.
- [Failed attempts](failed/) retains the native idle-delivery failure, the retry receipts and detached-HEAD bundle rejection, and the stale-directory and refresh-timeout evidence. The Z.ai concurrent-turn `429 [1302]` was observed during the deadline attempt in `run6.log`. The provider response itself was not saved in that log. The original fixture and its broader logs remain local.

The [December 4 OpenCode evidence](evidence83-opencode/verified/) includes
successful provider inference, the startup final, observed idle delivery,
pending and ready results, before-and-after checkout snapshots, both Git
bundles, and cleanup. The same parent directory retains the earlier
OpenCode failures.

The [December 10 Codex](evidence83-codex/) and [OMP](evidence83-omp/)
evidence use the local Strata model through a loopback relay. Each
includes inference, startup and idle finals, delivery receipts, pending
and ready results, checkout snapshots, both Git bundles, and cleanup.

The [8.4 fault evidence](evidence84/) holds the fault fixture, per-fault
results, the interrupted workflow's reports, checkout snapshots and cleanup
records. The relay token and the encrypted MQTT traffic capture stay in the
local fixture directory.

## Check the transferred result

Each evidence directory contains the original base and incremental result bundle from the named transfer row in the fixture's `sandbox_verified_bundles` table. Use a disposable Git repository to inspect them. From this directory, the following verifies the 8.2 receipt's checksum and commit IDs and displays the transferred paths.

```bash
(
  set -eu
  evidence="$PWD/evidence82"
  staging=$(mktemp -d)
  trap 'rm -rf -- "$staging"' EXIT
  artifact=$(jq -e '.[] | select(.stage == "two-worker-handoff-ready") | .artifact' "$evidence/workflow.json")
  printf '%s  %s\n' "$(jq -r '.sha256' <<<"$artifact")" "$evidence/result.bundle" | sha256sum --check
  git init --bare --quiet "$staging"
  git -C "$staging" fetch --quiet "$evidence/base.bundle" 'refs/heads/*:refs/heads/*'
  git -C "$staging" fetch --quiet "$evidence/result.bundle" 'refs/heads/*:refs/heads/*'
  base=$(jq -r '.base_commit' <<<"$artifact")
  result=$(jq -r '.result_commit' <<<"$artifact")
  git -C "$staging" merge-base --is-ancestor "$base" "$result"
  git -C "$staging" diff --name-only "$base" "$result"
)
```

The expected output from the diff is `shared-result.txt`.
