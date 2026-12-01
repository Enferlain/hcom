# OpenShell launch profiles

Place named profiles in `$HCOM_DIR/sandbox-profiles.toml` (normally
`~/.hcom/sandbox-profiles.toml`). Replace the example paths and image digest
with values for your OpenShell VM environment. Provider entries name
OpenShell provider bindings. Store credentials in the provider, outside this
file.

```toml
[profiles.coding]
openshell = "/opt/openshell/bin/openshell"
gateway = "local-vm"
workspace = "default"
driver = "vm"
image = "registry.example/coding@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
policy = "/etc/hcom/openshell-coding.yaml"
providers = ["zai"]
guest_tool = "claude"
guest_args = []
source = "committed-only"
vm = { vcpus = 2, mem_mib = 4096 }
provision_timeout_secs = 180
guest_env = { LANG = "C.UTF-8", TZ = "UTC" }
```

Preview the selection before provisioning is available.

```sh
hcom claude --hcom-sandbox coding --headless --dir /path/to/repo
```

The first supported launch shape is headless Claude Code on a Linux host.
Use `--hcom-sandbox-source HEAD` or a full commit ID to select committed
input, and `--hcom-sandbox-team <id>` to name an existing team. Snapshot
creation, team authorization and provisioning are separate implementation
steps. At this stage, `--go` reports that provisioning is unavailable.

The VM fields set per-worker ceilings for the qualified gateway allocation.
The provisioning deadline is per worker and must be between 1 and 1800
seconds. The optional guest environment accepts `LANG`, `LC_ALL`, and `TZ`.
Use image configuration or an explicit provider binding for tool setup.
The preview displays the VM ceilings and deadline without printing guest
arguments or environment values.

Visible, nested, remote-device, resume and fork sandbox launches are outside
this launch path. Use `--` to end hcom option parsing. The tool-owned
`--sandbox` flag remains a tool argument.
