# Design

## Per-launch mechanisms only

Each supported harness can select a provider per launch without touching its
own configuration. Each mechanism below completed a turn against a local
OpenAI- and Anthropic-compatible server:

| Harness | Mechanism |
|---|---|
| Claude Code | `ANTHROPIC_BASE_URL`, `ANTHROPIC_AUTH_TOKEN`, `ANTHROPIC_MODEL` |
| Codex | `-c model_providers.hcom.*`, `-c model_provider=hcom`, `-m`; key via `env_key` |
| OpenCode | `OPENCODE_CONFIG_CONTENT` provider, which hcom's plugin injection merges |
| OMP | `LLAMA_CPP_BASE_URL` with `--model llama.cpp/<model>` (built-in discovery) |
| Hermes | `--provider custom --base-url … -m …`, key in `OPENAI_API_KEY` |

A recipe is therefore a list of arguments and a table of environment values.
hcom writes no files. Its rendering code knows nothing about any particular
harness.

## Placeholders and validation

- `{openai_url}` defaults to `<url>/v1`. `{anthropic_url}` defaults to
  `<url>`. Each can be set explicitly for providers with other paths.
- `{model}` comes from the launch flag.
- `{api_key}` comes from the endpoint's `api_key_env`. Without one it is
  `hcom-local`, a placeholder that keyless local servers accept.

Values are validated before rendering, so templates need no escaping: model
IDs use a restricted character set, URLs must be `http(s)` without quotes,
whitespace or braces, and keys must be printable and whitespace-free. A
recipe that puts `{api_key}` in its arguments is rejected, so secrets never
reach a process command line. Text in braces that is not one of these
placeholders, such as OpenCode's `{env:…}`, is left unchanged.

## Credentials

Recipe values reach the harness as environment variables on every launch
path. Generated launch scripts, PTY runners, plain terminal, background and
print launches alike, show only `HCOM_*` values. Everything else goes to a
private file (mode 0600) that the script loads and deletes. A launch that
fails before running its script deletes that file. Recipe variables may not
start with `HCOM_`, and `{api_key}` may not appear in arguments. On Windows,
the private file relies on the launch folder's permissions.

## Recipe capabilities

A recipe may declare `replaces`, the harness's own model and provider flags
it already sets. hcom refuses to launch when one of those flags is also
given, matching exact, `--flag=value` and joined short forms before any
`--`. `api_key = false` marks a recipe that cannot hand over a key, and hcom
refuses endpoints that declare one. hcom code has no per-harness branches.

## Scope

hcom configures harnesses. It does not contact providers. URLs are checked
for shape only: `http(s)://host[:port][/path]`, without credentials, query
or fragment. Provider availability, model existence and quota are reported
by the harness, and observing them is a separate follow-up.

## Precedence and resume

An explicit `--hcom-model` wins. For the variables its recipe sets, the
recipe's values replace inherited, configured and caller values. A
successful launch records the spec in the instance's `launch_context`. Stopped
snapshots carry it as `launch_model`. `hcom r` reapplies the model of the
exact stop it resumes, unless a new flag is given. A fork of a live agent
uses the agent's current launch context. Older snapshots without the field
resume without a model. Recipe arguments are added after the launcher freezes
the arguments it saves for resume, so a resume never replays them twice.
`--hcom-model` is refused for remote launches and remote resumes, since
endpoints are defined on the machine that runs the agent. A missing or
repeated value is an error.
