# OpenShell launch profiles

Place named profiles in `$HCOM_DIR/sandbox-profiles.toml` (normally
`~/.hcom/sandbox-profiles.toml`). Replace the example paths and image digest
with values for your OpenShell VM environment. Provider entries name
OpenShell provider bindings. When a binding is present, `provider_route`
declares the provider definition ID and the exact binary and network destination
approved for the selected image. hcom compares it with the resolved binding
and effective VM policy. Configure inference in the harness and pass its native
model options through guest arguments. Store credentials in the OpenShell
provider. The [Z.ai reference profile](openshell-claude-zai/README.md) shows
the guest image inputs, credential binding, and policy for one deployment.

```toml
[profiles.coding]
openshell = "/opt/openshell/bin/openshell"
gateway = "local-vm"
workspace = "default"
driver = "vm"
image = "registry.example/coding@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
policy = "/etc/hcom/openshell-coding.yaml"
runtime = "/etc/hcom/openshell-runtime.json"
providers = ["coding-egress"]
provider_route = { provider_type = "coding-inference", binary = "/usr/local/bin/claude-code", host = "inference.example", port = 443 }
guest_tool = "claude"
guest_args = ["--dangerously-skip-permissions"]
source = "committed-only"
vm = { vcpus = 2, mem_mib = 4096 }
provision_timeout_secs = 180
guest_env = { LANG = "C.UTF-8", TZ = "UTC" }
```

For an existing profile with `providers = ["…"]`, add the expected
`provider_route` from its approved provider definition before launching.
Profiles with `providers = []` omit `provider_route` and require zero
outbound endpoints. Managed provider routes use an enforced REST rule and
require Landlock.

Preview the selection without provisioning.

```sh
hcom claude --hcom-sandbox coding --headless --dir /path/to/repo
```

The reference launch shape is headless Claude Code on a Linux host.
The [OpenCode 2 profile](openshell-opencode-zai/README.md) uses a separate
profile and requires an initial `--hcom-prompt`.
For a new managed Codex session, select a profile with `guest_tool = "codex"`
and supply startup text via `--hcom-prompt`. Provide native Codex options
such as `--model` or `-c key=value` as guest arguments. Install Codex and
its provider configuration in the approved guest image. The Codex
qualification records include the exact image, binary, and endpoint.
[Codex profile used for qualification](openshell-live-evidence/evidence83-codex/fixture-profile.json)
For a new managed OMP session, select a profile with `guest_tool = "omp"`.
Provide native OMP options such as `--model` as guest arguments. hcom rejects
modes such as `--mode=rpc` that disable the interactive extension host used
for delivery. Install OMP and its `models.yml` in the approved guest image.
[OMP profile used for qualification](openshell-live-evidence/evidence83-omp/fixture-profile.json)

For managed Hermes, select `guest_tool = "hermes"` and supply an initial
`--hcom-prompt` to open a new classic CLI session. Install Hermes and its
inference settings in a private guest profile. In that profile, include
`hcom` in `plugins.enabled`, set `plugins.isolation: in_process`, and set
`plugins.entries.hcom.allow_gateway_injection: true`. The guest starts its
own gateway and binds to the session that gateway opens. [Qualified Hermes profile](openshell-live-evidence/evidence83-hermes/fixture-profile.json)

Use `--hcom-sandbox-source HEAD` or a full commit ID to select committed
input, and `--hcom-sandbox-team <id>` to reuse an authorized team. Add
`--go` to provision. Add `--json` for one handle or error per worker.
A terminal launch without a local hcom identity can create an empty team
and receives a private controller capability file. Launch prompts and
joins to an existing team require a registered local hcom identity.

```sh
hcom 2 claude --name requester --hcom-sandbox coding --headless --dir /path/to/repo \
  --hcom-prompt "Run the focused checks" --go --json
```

The runtime JSON contains `profile` and `qualification` objects. Use
the runtime adapter's measured capability record. The profile includes the
absolute CLI, gateway and driver executables, the gateway endpoint,
workspace, configuration root, state root, and gateway configuration file.
The qualification contains the version and digest fingerprint and measured
stdin allowance. The executable, gateway and workspace must match the launch
profile. The selected image must provide `/usr/local/bin/hcom` with the
same bridge protocol as the host, Git and the profile's tool on the guest PATH,
a writable `/sandbox`, and the usual guest PTY devices.

Each batch retains its source bundle, policy SHA-256, runtime and source
provenance, and per-attempt diagnostics in `$HCOM_DIR/sandbox-runs`. The
request is durable before guest execution. A successful handle requires
authenticated enrollment, the exact guest session and its tool-specific
delivery endpoint. If an attempt fails after provisioning, use its retained
sandbox ID and stage to diagnose it. A failed attempt can coexist with
successful handles in the same batch.

On the host, run `hcom sandbox status <canonical-worker>` with the worker
name from the launch handle. It reports the gateway's current phase for the
captured sandbox ID, the host run state, and the last bridge observation
separately. The lookup leaves controller forwarding state untouched.
For attempts that failed before route registration, use the retained
attempt record. If the gateway is unavailable, the output keeps the
host and bridge observations with a null gateway phase and a diagnostic.
A different sandbox ID or workspace fails the lookup.

## Stop, reconnect, and clean up a worker

Mutating lifecycle commands require an OpenShell CLI supporting atomic
`--expected-sandbox-id` fencing (qualified on OpenShell 0.1.11):

- `hcom stop <canonical-worker>`, `hcom kill <canonical-worker>`, and
  `hcom sandbox stop <canonical-worker>` stop the owned sandbox by captured
  gateway, workspace, sandbox ID, and worker generation without signalling
  any host PID. Pending requests without an accepted final report become
  visibly unresolved (`missing`).
- `hcom r <canonical-worker>` and `hcom sandbox start <canonical-worker>`
  reconnect to an already-running guest worker without spawning a duplicate
  process, or explicitly reject unsupported guest session restoration and
  fork (`hcom f`).
- `hcom sandbox cleanup <canonical-worker> [--timeout <secs>]` deletes the
  owned sandbox by captured ID and polls until confirmed absent (`Deleting`
  is never treated as absent; timeouts retain captured IDs). Normal cleanup
  is blocked if pending requests, unresolved required artifacts, or pending
  outbox traffic remain; accepted reports and verified Git artifacts survive
  in `hcom.db`. Pass `--discard` to force destructive cleanup and report the
  exact unresolved work lost. For partially provisioned attempts without a
  registered route, use `hcom sandbox cleanup --attempt <attempt.json> --runtime <runtime.json>`.

## Observe a worker

Use the canonical worker name from the launch handle. `hcom list` shows
the OpenShell bridge state, and `hcom list <worker> --json` includes the
gateway, workspace, sandbox ID, worker generation, and bridge observation
under `openshell`. `hcom status --json` includes the same information in
`openshell_workers` when sandbox projections exist. These overview
commands read the host's records. Use `hcom sandbox status <worker>` to
query the live gateway phase.

- `hcom sandbox view <worker> logs` reads up to 16 KiB from the guest PTY
  log tail.
- `hcom transcript <worker>` reads up to 16 KiB of the guest Claude JSONL
  transcript. Use it without transcript range or formatting options.
  Host-wide transcript search and timeline skip OpenShell guest files.
- `hcom term <worker>` reads a bounded snapshot of the guest PTY. It also
  accepts `--clean` and `--json`. The corresponding `sandbox view` kinds
  are `terminal`, `terminal-clean`, and `terminal-json`. Terminal input
  injection is unavailable.

Views require a Ready sandbox and a matching guest build. Each request
verifies the qualified runtime and captured placement, then authenticates
a fresh response from the guest.
Output is capped at 64 KiB, and terminal control characters are escaped.
Unavailable resources report an error. Views leave controller forwarding
state untouched.

In the fork, use `hcom events stream --follow <worker> --compact --after-id <cursor>`
to observe the captured worker generation. It emits live phase snapshots and,
with `--heartbeat <seconds>`, quiet heartbeats while the phase is known.
Provisioning and stop come from the host run record. Running activity requires
a current authenticated bridge observation. Snapshots retain the supplied
cursor and carry no file, command, or message payload. Use the ordinary event interface to replay durable events from a saved cursor.

Use `hcom events --wait <seconds> --after-id <cursor> --thread <thread> --result-from <worker>`
to await the durable final report. Capture the cursor before sending the
request and use the exact worker name. The cursor and thread must identify
one assignment. Required artifacts must be available before the wait succeeds.
Artifact state changes are picked up on the next bounded poll.

The VM fields set per-worker ceilings for the qualified gateway allocation.
The provisioning deadline is per worker and must be between 1 and 1800
seconds. The optional guest environment accepts `LANG`, `LC_ALL`, and `TZ`.
Use image configuration or an explicit provider binding for tool setup.
The preview displays the VM ceilings and deadline without printing guest
arguments or environment values.

Visible, nested, remote-device, resume and fork sandbox launches are outside
this launch path. Use `--` to end hcom option parsing. The tool-owned
`--sandbox` flag remains a tool argument.

## Pause and re-enable forwarding

Run `hcom sandbox controller stop` to disable forwarding and controller
autostart. You can continue using local hcom commands. Sandbox-targeted
sends stay queued until forwarding resumes or their deadline expires.
Use `hcom sandbox receipt <event-id>` to check a queued send and
`hcom sandbox controller start` to re-enable forwarding.

Stopping the controller leaves the OpenShell VMs and their run records
in place. Preserve `$HCOM_DIR/sandbox-runs` and confirm any needed final
reports and artifacts are available on the host before arranging VM
cleanup. The retained attempts record the gateway, workspace, and
sandbox ID for checking the resource with the OpenShell operator.

If the controller process exits unexpectedly while forwarding is enabled,
the next sandbox-targeted send starts a new one. A sandbox result wait
(`hcom events --wait ... --result-from <worker>`) also restarts it, so a
pending final report still arrives. Otherwise guest messages wait in the
guest. Run `hcom sandbox controller recover` to restart it directly.
`hcom sandbox controller status` shows whether it is alive.

## Committed source input

An implicit source selects the current `HEAD` of a clean Git worktree. If
there are tracked changes or non-ignored untracked files, select
`--hcom-sandbox-source HEAD` or a full commit ID to acknowledge that the
launch will exclude local work. Hidden index entries and submodule checkouts
also require explicit selection. Only recorded gitlinks travel, so the guest
must provision any submodule contents separately.

The source bundle contains one ref and the selected commit's reachable
history. Review that history for anything sensitive already committed to
Git. Local Git settings, hooks, unrelated refs, and untracked files stay on
the host. The guest verifies the bundle digest and checks out the selected
commit in a fresh repository. The source bundle limit is 64 MiB. Linked
worktrees sharing a Git common directory share the same opaque host
repository ID. Clones in other locations receive separate IDs.

Use the repository root or a directory inside it. In either case the
guest starts at the root of the selected repository. Source preparation
requires complete history and bounds Git commands, status output, and
individual staged files. A shallow clone needs to be completed first.
