# OpenShell worker workflow

Check `hcom help sandbox` and the selected harness's launch help, such as
`hcom help claude`, for the effective binary.
The downstream sandbox feature needs a qualified Linux OpenShell VM runtime
and an operator-approved profile in `$HCOM_DIR/sandbox-profiles.toml`.
See the [launch profile guide](https://github.com/Enferlain/hcom/blob/patches/upstream-de33e31/docs/openshell-launch-profiles.md)
for image and runtime setup on the downstream branch. Each worker gets its own VM and committed Git
snapshot. The guest harness selects its model with native configuration or
arguments, and the OpenShell policy controls egress.

## Launch and assign work

Preview with an approved profile whose `guest_tool` matches the harness.
Replace the example profile and checkout path. For harnesses that require
startup text, supply an authorized, non-empty assignment with
`--hcom-prompt` at preview and launch.

```bash
hcom claude --hcom-sandbox coding --headless --dir /absolute/project/path
```

Add `--go --json` to provision and capture the worker handle. Use the exact
worker name it returns. If the launcher already assigned the work through
an initial prompt, use that request and its thread when checking the final.
For a separate assignment, capture the cursor before sending a request,
then use a unique thread and the captured name.

```bash
cursor=$(hcom events --cursor)
hcom send "@$worker" --thread "$thread" --intent request -- "Do the bounded task."
hcom events --wait 180 --after-id "$cursor" --thread "$thread" --result-from "$worker"
```

Use `hcom sandbox receipt <event-id>` to check a send's delivery and
`hcom sandbox status "$worker"` for VM and bridge state. To report an outcome,
the guest uses `hcom send` with `--result` set to `completed`, `failed`, or
`cancelled`. It supplies the request's event ID with `--reply-to` and its thread
with `--thread`. A worker that exits before reporting a final can leave the
request in `missing_result`.

## Collect and clean up

If Git handoff is required, set `--result-artifacts required` on the request.
An `artifacts_pending` report still needs host collection. Follow the
[Git handoff guide](https://github.com/Enferlain/hcom/blob/patches/upstream-de33e31/docs/openshell-artifact-handoff.md)
to collect the artifact and check the exact base and result commits before
applying any changes. Keep the route available until collection finishes.

`hcom sandbox stop "$worker"` stops the VM. Use
`hcom sandbox cleanup "$worker"` to remove it after the required reports and
artifacts are retained. Cleanup can refuse while work is unresolved. Use
`hcom help sandbox` for the recovery and failed-attempt cleanup commands.
