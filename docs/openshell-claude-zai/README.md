# Claude Code on Z.ai in an OpenShell VM

This reference uses a private Claude profile inside each VM. The image
wrapper selects GLM 5.3 Flash for primary and auxiliary inference via the
Z.ai Anthropic-compatible endpoint. The OpenShell provider supplies the
credential through its proxy. The base sandbox policy grants no network
endpoints, and the provider adds only the enforced REST route for
`api.z.ai:443` for `/usr/local/bin/claude-code`. Policy proposals require
an operator decision. The wrapper seeds unattended Claude permissions and
trust for the guest checkout at `/sandbox/hcom-run/checkout`.
Managed guests use hcom PTY injection for idle delivery, which also works
with the reference Claude Code version before native mod support.
[Z.ai Claude Code setup](https://docs.z.ai/devpack/tool/claude)

## Prepare the guest image

Stage the [Containerfile](Containerfile) and [Claude wrapper](claude) in a
build directory. Add Linux executables named `hcom`, `git`, and
`claude-code`, with any required portable runtime libraries in `lib/`.
The host and guest hcom binaries must agree on the bridge protocol.
Use a pinned OCI base with the guest tools' runtime dependencies.
For nonstandard loader paths, configure the executables at build time
to resolve the staged libraries in `/opt/hcom/lib`. Check the image's
three executable versions. Record the image manifest digest and use it
in `sandbox-profiles.toml`. Keep credentials and local config outside
the image build context.

## Register the gateway provider

Load [provider.yaml](provider.yaml) in the selected OpenShell workspace.
Use your existing Z.ai Coding Plan key from the environment, with the
credential lookup flag accepting the variable name.

```sh
openshell --gateway local-vm --workspace default provider profile import -f provider.yaml
ANTHROPIC_AUTH_TOKEN="$GLM_API_KEY" \
  openshell --gateway local-vm --workspace default provider create \
    --name zai --type zai-claude --credential ANTHROPIC_AUTH_TOKEN
```

In the [launch profile](../openshell-launch-profiles.md), point `policy`
at [policy.yaml](policy.yaml) and supply the binding and expected route.

```toml
providers = ["zai"]
provider_route = { provider_type = "zai-claude", binary = "/usr/local/bin/claude-code", host = "api.z.ai", port = 443 }
guest_args = ["--dangerously-skip-permissions"]
```

The underlying Linux VM
policy requires Landlock and grants access to the guest PTY devices so
hcom can launch its detached worker.

The launcher verifies the provider type and effective network policy before
starting Claude. A mismatch with the approved type or effective policy reports an error. A profile with an empty provider list requires an effective policy
without any outbound endpoints. Host Claude settings and permissions are
independent of these profiles.

## Check the run

A ready launch handle verifies the guest session and hcom delivery endpoint.
Check the guest transcript for a successful response and reported model.
The retained run identifies the image, policy digest, and gateway runtime
fingerprint. When Claude reports a terminal provider error, the bridge
projects an error activity through `hcom sandbox receipt <request-event>`.
The guest PTY log retains the provider diagnostic.
