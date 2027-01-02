# OpenShell Git artifact handoff

## Collect and verify

The guest's incremental bundle must advertise exactly one branch reference
at the result commit. For a detached guest checkout, create an output ref
and bundle the range from the launch base.

```sh
git update-ref refs/heads/hcom-artifact-result HEAD
git bundle create "$request_bundle_path" "$base_commit..refs/heads/hcom-artifact-result"
```

On the host, select the accepted completed report event from the correlated
result wait. Use a sandbox-enabled hcom build and the same host hcom state
directory as the controller. Check the effective build with `hcom help sandbox`.
Run collection with the original base bundle retained by the operator who
provisioned that worker. Use its absolute local path with any symlinks
resolved on the host, including in parent directories. Keep the
worker's registered OpenShell route running until collection finishes.

```sh
hcom sandbox artifact collect "$report_event" "$absolute_input_bundle"
```

For a snapshot-bound run, the completed report must include an authenticated
artifact descriptor matching the launch base commit. The collector checks the
original input bundle's digest and receives the incremental bundle from the
fixed request slot. The base bundle limit defaults to 64 MiB and can be adjusted per profile via
`max_base_bundle_mib` (`1..=65536`) in `sandbox-profiles.toml` (or via
`HCOM_SANDBOX_MAX_BASE_BUNDLE_MIB` when unset in the profile); the result bundle
limit is 16 MiB. Base bundles are streamed directly from disk (and deduplicated
under `<hcom_dir>/sandbox-runs/base-bundles/<sha256>.bundle` via hard link on
the same filesystem) rather than buffered in memory or stored as SQLite BLOBs.
Legacy `base_bundle` BLOB rows remain readable after automatic schema migration.
Git staging scales per-file (`max(128 MiB, 2×base)`) and, on
Linux, virtual address space (`max(512 MiB, 4×base)`) limits with the base
bundle size. The JSON receipt contains the transfer ID, base and result commits,
result bundle digest, and the host-recorded repository ID for a snapshot-bound
run. The correlated wait can
then return the report as ready. A retry with the same inputs returns the
recorded transfer even after the worker retires.

For retained reports from before snapshot binding, use the self-contained base
bundle you independently trust for that worker. A retained report without a
descriptor requires the explicit form below. When a descriptor exists, these
arguments must agree with it.

```sh
hcom sandbox artifact collect "$report_event" "$bytes" "$sha256" \
  "$absolute_input_bundle" "$base_commit" "$result_commit"
```

## Inspect and apply separately

Collection leaves the host checkout and index intact. It stores the verified
objects in the host artifact ledger. The guest workflow below retrieves a
transfer directly into a teammate's sandbox.

Once you have retrieved the pair, inspect the exact base and result in a fresh
bare repository. Use absolute local bundle paths and set `object_format` to
`sha1` for 40-character IDs or `sha256` for 64-character IDs.

```sh
git init --bare --template= --object-format="$object_format" "$review_repo"
git -C "$review_repo" bundle unbundle "$absolute_base_bundle"
git -C "$review_repo" bundle unbundle "$absolute_result_bundle"
git -C "$review_repo" diff "$base_commit" "$result_commit" --
```

After review, an authorized operator can fast-forward a clean integration
worktree at the recorded base. The exact commit comes from the local review
repository.

```sh
test -z "$(git -C "$integration_worktree" status --porcelain)" &&
  test "$(git -C "$integration_worktree" rev-parse HEAD)" = "$base_commit" &&
  git -C "$review_repo" update-ref refs/heads/hcom-verified-result "$result_commit" &&
  git -C "$integration_worktree" fetch --no-tags "$review_repo" refs/heads/hcom-verified-result &&
  git -C "$integration_worktree" merge --ff-only "$result_commit"
```

For a diverged integration branch, follow your usual review and integration
workflow. The transfer receipt establishes availability and Git object
identity. Review and any tests you run establish their own evidence.

## Request a transfer from a guest

From the enrolled worker in the destination guest, submit the transfer ID
returned by collection.

```sh
hcom sandbox artifact request "$transfer_id" --name "$guest_name"
hcom sandbox artifact request-status "$transfer_id" --name "$guest_name"
hcom sandbox artifact stage "$transfer_id" --name "$guest_name"
```

`pending` means the guest has saved the request. `authorized` means the host
has approved delivery to this worker generation. It approves only a ready
transfer from another worker on the same team with the same host-recorded
repository ID. `receiving` means transfer is in progress. `received` confirms
the bundle pair is in the private guest database. `denied` reports an
unavailable or unauthorized transfer. If eligibility changes after bytes
arrive, `interrupted` preserves the partial download. Submitting the same ID
again retries authorization and resumes from the last saved offset.

After `received`, run `stage` in the guest. It requires Git in the guest.
The command verifies the stored digests and Git objects, then returns a
`staged` receipt with the bare repository path and exact commit IDs. The
repository has `hcom-base` and `hcom-result` refs for inspection. It lives in
the guest's hcom state directory, separate from the worker's checkout.
If staging detects damaged bundle bytes, `hcom sandbox artifact refetch
<transfer-id>` discards the downloaded bytes and requests them again.

Delivery uses bridge protocol v8 on both endpoints. Update the staged guest
binary or reprovision older guests before reconnecting them. An authorized
request occupies one host grant slot until the destination generation retires.
At the host-wide capacity, new requests
receive a denial. Retiring finished destination generations frees their
slots. Each guest retains up to 16 requests for its generation. Received
and interrupted transfers keep their slots so their data stays available.

## Record a host check

After independently checking the verified result commit, an enrolled host
teammate can attach a record to its ready transfer. Set `check_json` to a JSON
object with `commit` (the full result commit), `environment` (an identifier
for the host test environment), and `summary` (the check and its outcome).

```sh
hcom sandbox artifact record-validation "$transfer_id" "$check_json" --name "$host_name"
```

An identical submission by the same host identity returns the same record
ID. The ready transfer can receive checks after the worker retires. When a
transfer reaches 16 checks or the host reaches 4,096 records, new checks fail
and existing records remain available. Rerun the correlated result wait to
see `host_validation` alongside the original worker-reported `validation`.
Host records include the observer's identity and generation and the time of
recording.
