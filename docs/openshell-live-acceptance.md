# OpenShell live acceptance

## 8.1 Hermes request, idle delivery, and Git handoff

The December 3 fixture first enrolled a real local Hermes session as an ordinary hcom identity by running `hcom start` from its terminal tool. It used a dedicated Hermes profile and hcom database. Only then did it launch the disposable Linux VM. Hermes Agent reported upstream `d29f6663`. The worker image pinned Claude Code 2.1.263 and Z.ai GLM 5.3 Flash. The CLI, gateway and VM driver were the patched OpenShell 0.1.11 evaluation binaries. The exact runtime fingerprint and a 4 MiB stdin measurement are retained alongside the fixture.

- Request event 14 came from the enrolled Hermes identity and waited in the host outbox while the controller was disabled. Re-enabling the controller woke idle Claude. The receipt recorded `transport=accepted` and `agent_delivery=observed` for the captured worker generation.
- Claude produced final event 15 for that assignment. The guest transcript reported `glm-5.3-flash`. The correlated wait reported `artifacts_pending` before collection and returned the same final event as ready after Git verification.
- The result commit was `e457ff1821ce09298bc31de2ca35dcd4c79d6b2e`, based on fixture commit `08af975167abc6bca932ab8a92af616a9fba0e57`. Collection recorded transfer `2e908f58ec2ba2543780351f73dc43033502071c82e74ee13cdd8eaabafcc246`. The Hermes session ID stayed the same, and the host and fixture checkouts kept their HEAD, index hash and worktree status.
- The test VMs were removed by captured ID and their driver state directories were absent before gateway shutdown.

An earlier attempt reached the Claude PTY but its native idle mod never connected. Managed guest launch now pins PTY injection in the existing launcher. A second attempt proved observed idle delivery and exposed Z.ai `429 [1302]` when both agents' turns overlapped. Retrying once yielded a report, but the collector rejected the fixture's detached-`HEAD` bundle. The successful run serialized the provider turns and advertised one named branch in the incremental bundle.

The [retained 8.1 evidence](openshell-live-evidence/evidence81/) includes the workflow, delivery receipt, original final-event ledger entry, ready report, and verified Git bundles. The ledger retains the worker-reported artifact descriptor before verification. The successful harness asserted the exact `artifacts_pending` outcome before collection, but did not save that wait response. The [preservation record](openshell-live-evidence/evidence81/preservation.json) retains the Hermes transcript session IDs and fixture observations with their provenance. The exact before-and-after checkout snapshots were compared in memory and were not saved.

## 8.2 Two-worker isolation and Git handoff

The same local Hermes session enrolled in a fresh fixture database and launched two Claude Code VMs on one team. The final run used stripped copies of the patched OpenShell 0.1.11 binaries with freshly recorded hashes and a measured 4 MiB stdin allowance.

- Each VM wrote a different marker at matching checkout, Claude profile and hcom state paths. Each read only its own values. The test driver sent the targeted question and correlated reply through the guest identities, and the scoped broadcast reached the peer guest and the enrolled Hermes identity.
- Hermes assigned work to idle Claude workers A and B. Both delivery receipts reported `observed`. A's progress event preceded its exact final. Request 7 resolved to final 9 and request 10 resolved to final 11.
- A's completed report advanced from `artifacts_pending` to ready after host collection. B requested and staged transfer `e126e83b6adba0064c4d68c32ca4cdb8868afe470d33dfe17beb9df6ced38485`. The staged repository had result commit `aa2fc37cf404093aab68049067b4bde74ec48bfc`. Its diff from the recorded base contained only `shared-result.txt`, and B's private markers still had its original values.
- The Hermes session ID, host checkout and fixture checkout were preserved. Both captured worker VM IDs and their driver state directories were absent at cleanup.

The first run saw a directory snapshot attached before the second worker registered. Two prior runs timed out refreshing both bridge routes with the full debug runtime binaries. The final run refreshed both directories on controller restart with the stripped binaries and a longer bound.

The [canonical 8.2 workflow](openshell-live-evidence/evidence82/workflow.json) retains both delivery receipts, the A-to-B staging receipt, cleanup results, and the harness preservation assertions. The [retained evidence](openshell-live-evidence/evidence82/) also includes the correlated ledger entries and the original base and result bundles so the diff can be checked independently. The [failed-attempt records](openshell-live-evidence/failed/) retain the earlier fixture snapshots and diagnostics.

## 8.3 Executable preflight and candidate launch

Codex CLI 0.163.0, OMP 18.12.6 and OpenCode 2.2.6 ran their version commands in a provider-free OpenShell VM. The December 3 preflight image copied a staged Codex executable from the 0.163.0 standalone host release into `/usr/local/bin/codex`. The current host launcher `~/.local/bin/codex` resolved to the 0.174.0 standalone release during qualification. A separate local OCI smoke check started the packaged Hermes executable from `d29f6663` with networking disabled. [Codex binary provenance](openshell-live-evidence/evidence83-codex/codex-binary-provenance.json)

On December 10, managed Codex 0.174.0 completed two turns against the local
Strata model `qwen4-35b-a3b-gsq-rco-iq3_xxs` on the patched OpenShell 0.1.11
VM. Startup request 3 resolved to final 4. The independent idle request 7
had an observed delivery receipt and resolved to final 8. The correlated
result moved from `artifacts_pending` to `ready` after collection. The
independently replayed bundles advanced to commit
`efc15c9b4fcaf2158cba824778ae1c29e445aed1` and changed only
`qualification.txt`. The bundle uses the shared fixture's
`section83-opencode-result` ref name. Host and fixture HEAD, index SHA-256, and status
matched across the run. Both captured VMs and driver state directories
were absent after cleanup. [Verified Codex records](openshell-live-evidence/evidence83-codex/)

The Codex fixture uses the guest's writable `/tmp` for SQLite temporary
files and a loopback-only relay for `POST /v1/responses`. The relay sends
the host header Strata expects. OpenShell independently enforces the
exact guest executable and relay endpoint. The guest image contained
the earlier launch candidate. The final CLI argument checks were verified
with focused tests. [Fixture settings](openshell-live-evidence/evidence83-codex/fixture-profile.json) and [earlier attempts](openshell-live-evidence/evidence83-codex/earlier-attempts.json)

On December 10, managed OMP 18.12.6 completed two turns against the same
local Strata model on the patched OpenShell 0.1.11 VM. The guest session
recorded three `bash` tool calls by that model. Startup request 3 resolved
to final 4. The independent idle request 7 had an observed plugin delivery
receipt and resolved to final 8. The OMP plugin's admission ACK now carries
the exact delivered event IDs, matching OpenCode and Kilo. The correlated
result moved from `artifacts_pending` to `ready` after collection. The
independently replayed bundles advanced to commit
`87962fefa14cd7fb0efc38b5d735c8bf1a945b15` on
`section83-omp-result` and changed only `qualification.txt`. Host and
fixture HEAD, index SHA-256, and status matched across the run. Both
captured VMs and driver state directories were absent after cleanup.
[Verified OMP records](openshell-live-evidence/evidence83-omp/)

The OMP fixture uses a loopback-only relay for `POST /v1/chat/completions`.
The guest executable is the host Nix OMP 18.12.6 package, rewritten on
December 3 to load its libraries from `/opt/hcom/omp-lib`.
[OMP binary provenance](openshell-live-evidence/evidence83-omp/omp-binary-provenance.json)
The harness did not save the startup receipt during the run. The retained
receipt was read afterwards from a copy of the host state, so its bridge
shows `disconnected` and its agent delivery is `unknown`. Its transport
is `accepted` for the same guest generation. Only the idle receipt is
`observed`. The run used the working-tree build that this change commits.
Managed OMP rejects `--hcom-system-prompt` because its launch path has no
system-prompt channel. [Fixture settings](openshell-live-evidence/evidence83-omp/fixture-profile.json)

On December 4, the managed OpenCode 2.2.6 profile passed on the patched
OpenShell 0.1.11 VM. The guest session recorded successful GLM 5.3 inference
via its explicit Z.ai provider. Startup request 3 resolved to final 4. After
the worker returned to idle, the separate artifact-required request 7
received an observed plugin delivery receipt and resolved to final 8. The
correlated wait advanced from `artifacts_pending` to `ready` after collection.
The verified transfer was `56c6d0a92f9e5ffa1774bdb3342f55f6c2826c84ea01951c4b41bf91aa9831e3`.
The original bundles reproduced result commit
`91eab8f6e79a5d6ae52c1e05cb7c184b2be136d3` with only `qualification.txt`
changed. The before-and-after HEAD, index SHA-256, and status matched for
both checkouts. Both captured VMs and their driver state directories were
absent after cleanup. [Verified OpenCode records](openshell-live-evidence/evidence83-opencode/verified/)

The earlier attempts retain the no-prompt timeout, ignored image environment
configuration, Z.ai `429 [1308]` quota response, and harness expectation of
an artifact on the startup prompt. A subsequent idle request returned the
exact final and artifact descriptor while its receipt remained `unknown`.
The plugin previously advanced its inbox cursor without recording the IDs
admitted to the tool. Acknowledgements now persist the exact admitted IDs
with the cursor and retain the same generation check. [Earlier OpenCode records](openshell-live-evidence/evidence83-opencode/)

A separate managed replay imported the same Z.ai provider definition under
the ID `fixture-renamed` and selected it through `provider_route`. It
completed GLM 5.3 inference, observed idle delivery, and verified Git
handoff. The captured VMs were absent after cleanup.
[Renamed provider replay](openshell-live-evidence/evidence83-opencode/renamed-provider-replay.json)

A rebuilt guest image replayed the same OpenCode workflow after the tool
startup and readiness rules moved into `src/sandbox/guest_tool.rs`. The
replay observed idle delivery and verified the Git result before removing
both fixture VMs. [Guest tool replay](openshell-live-evidence/evidence83-opencode/guest-tool-replay.json)

Evidence is under `.patch-artifacts/openshell-section8/run.q0vONy/evidence83/`, including `vm-binaries.log` and `hermes-version.log`.

On December 11, managed Hermes v2026.9.24+44324.g0f7467b completed two turns
on the local Strata model. The private gateway bound its new classic CLI
session through the session-open hook. Startup request 3 resolved to final
4. Idle request 7 had an observed delivery receipt and resolved to final
8. The result moved from `artifacts_pending` to `ready`. Independent Git
replay reproduced commit `90420020ef88ab912950284fb5cfbeb5bd023646` with only
`qualification.txt` changed. The VM used its own `/sandbox/.hermes` profile
and identity. The guest could not access the host Hermes home, database,
session directory, or configuration. Both captured VMs and driver state
directories were removed. The host and fixture checkout snapshots matched.
[Hermes acceptance evidence](openshell-live-evidence/evidence83-hermes/)

Earlier attempts reached inference before binding was implemented, exceeded
one image provisioning deadline, and timed out in Hermes's package manager
when enabling the plugin during launch. The qualified image enables hcom
and grants gateway injection in its disposable profile before launch.
Binding through a shared host Hermes gateway remains tracked in `hcom-zff`.

## 8.4 Complete workflow under faults

On December 10, one managed OMP 18.12.6 worker on the local Strata model
ran the complete workflow under faults on the patched OpenShell 0.1.11 VM.
A local MQTT relay ran alongside it. The fixture drove the agent workflow
through hcom and the guest-side faults through `openshell sandbox exec`.
The run used the three fixes described below.
[Fault fixture](openshell-live-evidence/evidence84/fault-fixture.py) and
[results](openshell-live-evidence/evidence84/faults.json)

The December 10 follow-up replay passed the full workflow with a throttled
host reader on the live OpenShell bridge's stdout. The reader consumed up
to 8 KiB/s and the 4 KiB pipe filled while the controller stayed healthy.
The host count held at two while throttled. After reads resumed and the
controller recovered from a subsequent interruption, all fourteen reverse
messages arrived exactly once. The fixture again verified storage limits,
worker-exit handling, relay isolation, checkout preservation, and cleanup.
The interrupted Git handoff independently replayed to a
`qualification.txt`-only diff. [Throttled-reader replay](openshell-live-evidence/evidence84/throttled-reader/)

- **Launching-terminal closure.** The headless launch ran in its own PTY
  session and exited once the worker was ready. That session was then closed.
  The controller ran in a separate session and kept the same PID. The launcher
  had already exited, so this shows the controller outlives the launching
  terminal. It does not test a hang-up while a launch is in progress.
- **Bridge interruption.** The controller was killed with SIGKILL right after
  an artifact request was sent. The requester's result wait restarted it.
  The fixture asserted the restart and recorded its time as 1.0 seconds.
  Request 13 resolved to exactly one final 15, which the waiter returned. The guest inbox held one copy of the request, and the
  artifact was collected.
- **Earlier sustained reverse output run.** The guest sent fourteen
  180 KiB messages to the host while the fixture froze the host controller
  with SIGSTOP for 20 seconds. After SIGCONT it was killed mid-stream and
  recovered. Each message arrived exactly once.
- **Input rotation.** Fourteen 180 KiB host messages reached the live
  worker's guest inbox exactly once. The bridge epoch moved from 17 to 18.
- **Valid-frame flooding and bounded storage.** The guest sent 450 small
  messages in under ten seconds. Its pending queue peaked at exactly the
  256-message budget. The other 163 sends failed immediately with `sandbox
  pending queue quota exhausted`. The host admitted the 287 queued messages
  under pacing with no duplicates, and the guest queue then held nothing.
  The fixture asserted these bounds:
  - The pending-queue cap held, and every overflow failed explicitly.
  - Host sandbox usage stayed at 307 messages and 6.0 MB, within the run,
    team and host budgets.
  - The flood produced 8 route warnings and the host log reached 21 KB.
  - The guest database stayed under 64 MiB, ending at 13.8 MB.

  The 90-second drain and the host database size (6.0 MB after the flood,
  14 MB at the end) were recorded only.
  [Storage bounds](openshell-live-evidence/evidence84/faults.json)
- **Denied access and host control.** Guest connections to Strata directly, to
  the provider relay from an unapproved executable, to 1.1.1.1:443 and to the
  WSL resolver all failed with `PermissionError`. The host home was absent.
  Shell syntax in a message stayed inert text. Escape bytes reached the host
  as `\u001b`. `hcom kill` in the guest could not reach the host requester
  because the guest has no such identity (`No agent named`). The worker's own
  messages were the only route to the host.
- **Artifact failure.** A final naming a base other than the launch snapshot
  was rejected at admission. The rejection shows only as `rejected` in the
  guest outbox. A final with the right base and a mismatched bundle was
  recorded as final 20. Collection failed, the result wait reported
  `artifacts_failed`, and the host checkout was unchanged.
- **Worker termination before result.** After the guest OMP process was
  killed, the guest bridge kept answering and reported the worker `stopped`.
  The open request reported `missing_result` without an operator stop. Mail
  sent afterwards was accepted into the guest inbox with delivery `unknown`.
  `hcom sandbox stop` left the outcome unchanged.
- **Relay coexistence.** A second hcom state joined the relay group. It
  imported the host's local control message and its two local identities.
  None of the sandbox messages, worker names, sandbox names or generation IDs
  reached it.

Host and fixture checkouts matched their before snapshots, and both captured
VMs were absent after cleanup.
[Preservation](openshell-live-evidence/evidence84/preservation.json) and
[workflow](openshell-live-evidence/evidence84/workflow.json)

Earlier full runs led to three fixes, each verified by the run above:

- **Exited guest worker (`hcom-981.5`, a specification gap).** A killed
  guest agent left its request pending until an operator stopped the
  sandbox, because the guest bridge refused to start without the worker's
  instance row. The guest now answers for an exited worker. It reports
  `stopped` once its outbox has no unsettled sends, so a final sent just
  before exit is accepted first. It declines new assignments and keeps
  ordinary mail. The host resolves the open request as missing on that
  report.
- **Controller restart (`hcom-981.2`).** A killed controller restarted only
  on a host send into a sandbox or on `controller recover`. A sandbox result
  wait now also restarts it. [Restart replay](openshell-live-evidence/evidence84/controller-restart-replay.json)
- **Pacing backoff (`hcom-981.3`).** Each pacing exhaustion closed the route
  and grew its reconnect backoff to a minute. A flood drained at about six
  messages per ten seconds, and a valid final waited minutes behind it. A
  pacing failure now retries when the ten-second window reopens, without
  growing the backoff.

Host-rejected finals used to show only as `rejected` in the guest outbox
(`hcom-981.4`). After this run, the guest posts a system notice to its
worker on a best-effort basis, and the host logs `final.rejected` with the
reason. Rejection settlement and notice insertion are separate operations.
A crash between them can leave a settled rejection without a notice.
Bridge tests cover both rejection cases. A shortened live replay
showed one notice to the worker and the host reason `completed artifact
report names a different launch snapshot base`.
[Rejection notice replay](openshell-live-evidence/evidence84/rejection-notice-replay.json) The requester's request
stays pending, as the specification allows.

[Earlier attempts](openshell-live-evidence/evidence84/earlier-attempts.json)
record how each was found. Earlier complete runs were superseded because
they predate a fix or lacked the asserted storage bounds. The `relay` entry in the results searched
encrypted MQTT payloads and is superseded by `relay_peer`.

## Quality gates at the 8.1 checkpoint

The post-fix Linux run passed formatting, 3,041 serial binary tests, 134 integration tests across CLI, messaging, delivery, event observation, progress and results, strict all-target Clippy and a locked build. Three binary tests were opt-in. The live result above covers the named Claude image and Z.ai route. Other guest tool profiles, non-Linux hosts and the remaining multi-worker and fault scenarios need their own evidence.

## 8.6 Final review and validation record

On December 10, `review-mcp` was requested with diff target `43fabf0`, the
commit before this work, together with the `add-openshell-sandbox-mode`
change folder and an implementation summary. It failed before reviewing
anything: the review server had no GLM API key (`AI_API_KEY`,
`ZHIPU_API_KEY` or `GLM_API_KEY`). As the task requires, no other review
route was used in its place. A later `review-mcp` pass reviewed the changes
from `a55344c` through `e9c4808` and flagged result-wait latency during
controller recovery.

`a55344c` was reviewed by the earlier Codex session's review agent. A Sonnet subagent
reviewed each later commit before it landed, except `b28f20d`, which only
adds documentation. `37efc17` was reviewed after it landed, and this
section was corrected as a result.

The binary suite passed 3,050 tests with none failing on code identical to
`0b5bdac` and `b28f20d`; its three opt-in tests did not run. The later
validation passed 122 sandbox tests, 56 CLI smoke tests, eight event
observation tests, 13 worker-result tests, 26 plugin delivery tests, and
74 Hermes plugin tests. Formatting, strict all-target Clippy, a locked
build, and strict OpenSpec validation also passed. The result-wait
regression commits a final and then a guest stop between the two reads and
verifies that one poll uses a single database snapshot.
[Earlier final regression](openshell-live-evidence/evidence84/final-head-regression.json)

**Achieved boundary.** The following ran on Linux under WSL2, on the
patched OpenShell 0.1.11 VM driver:

- Claude Code 2.1.263 (8.1 and 8.2), OpenCode 2.2.6, Codex 0.174.0,
  OMP 18.12.6, and Hermes v2026.9.24+44324.g0f7467b ran as managed guests.
- Each guest was verified for launch, idle delivery, correlated results and
  Git handoff.
- The 8.4 fault behaviors were verified with OMP on the local Strata model:
  interruption and restart, throttled bridge reads, rotation, pacing and storage bounds, denied
  access, artifact failure, worker exit and relay isolation.

**Remaining limitations.**

- Hermes qualification covers a private per-VM profile and gateway.
  Binding a worker through a shared host Hermes gateway remains open.
  The managed guest binds the first classic CLI session its gateway
  creates. A `/new` in that session starts a session hcom does not follow.
  Nothing retries binding if the gateway opens the session before the
  plugin loads.
- Fault behaviors were tested only with OMP. The other guest tools were
  tested for the normal workflow only.
- Inference came from Z.ai GLM and a local Strata model through a loopback
  relay. No other providers were qualified.
- macOS, native Windows and non-VM OpenShell drivers were not tested.
- Remaining checks include a hang-up during an in-progress launch and the
  opt-in binary tests. Host database size and drain time were recorded
  separately from the asserted storage limits.
- A requester whose guest final is rejected keeps waiting. Only the worker
  gets a notice.
