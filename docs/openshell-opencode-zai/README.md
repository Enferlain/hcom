# OpenCode on Z.ai in an OpenShell VM

The OpenCode 2.2.6 profile passed managed launch, observed idle delivery,
exact final correlation, and verified Git handoff on the patched OpenShell
0.1.11 VM. Use matching host and guest hcom builds with plugin receipt
support. See the [acceptance record](../openshell-live-acceptance.md) for
the tested image and runtime.

Stage the Linux OpenCode binary as `/usr/local/bin/opencode` with its
portable dependencies. Start with the same base Linux VM prerequisites as
the [Claude example](../openshell-claude-zai/README.md), including the matching
guest hcom build, Git, the sandbox user, and writable guest PTY devices.
Copy [opencode.json](opencode.json) to
`/sandbox/.config/opencode/opencode.json`, owned by the sandbox user. The
OpenShell VM in this test used `/sandbox` as its home and did not retain the
image environment configuration. The file selects GLM 5.3 through Z.ai
and allows unattended tools inside the VM. It references the provider
variable without including its value.

Import [provider.yaml](provider.yaml) in the selected workspace. Bind the
Z.ai Coding Plan key through the gateway's provider credential. Use the
base [VM policy](../openshell-claude-zai/policy.yaml). The provider adds
one enforced REST endpoint at `api.z.ai:443` for the OpenCode binary.

```sh
openshell --gateway local-vm --workspace default provider profile import -f provider.yaml
ZAI_API_KEY="$GLM_API_KEY" \
  openshell --gateway local-vm --workspace default provider create \
    --name zai-opencode --type zai-opencode --credential ZAI_API_KEY
```

In the [launch profile](../openshell-launch-profiles.md), point to the
pinned image and VM runtime and supply the binding and expected route.

```toml
guest_tool = "opencode"
providers = ["zai-opencode"]
provider_route = { provider_type = "zai-opencode", binary = "/usr/local/bin/opencode", host = "api.z.ai", port = 443 }
guest_args = []
```

A registered requester supplies
`--hcom-prompt` so OpenCode 2 creates a session. The managed worker becomes
ready once that session binds and its plugin delivery endpoint is registered.

```sh
hcom opencode --name requester --hcom-sandbox opencode-zai --headless \
  --dir /path/to/repo --hcom-prompt "Run the focused checks" --go --json
```
