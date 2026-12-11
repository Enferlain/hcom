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

## Precedence and resume

Explicit `--hcom-model` wins. The launcher records the selected spec for each
instance. `hcom r` reapplies it when no new flag is given. Recipe flags are
added after the launcher freezes the arguments it saves for resume, so a
resume never replays them twice. The caller's environment wins over recipe
environment values.
