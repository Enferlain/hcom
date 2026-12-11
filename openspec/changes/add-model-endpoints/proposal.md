# Proposal

## Why

Pointing a supported harness at a different model provider, such as a local
server, currently means editing that harness's own configuration, or building
custom fixtures for sandbox runs. Each harness has its own provider format, so
every CLI and endpoint combination becomes a one-off setup. Users should be
able to name an endpoint once and launch any supported harness against one of
its models with a single flag. hcom must not hardcode per-CLI or per-model
knowledge.

## What Changes

- Add named model endpoints in `$HCOM_DIR/endpoints.toml`. Each entry holds
  a server URL, with optional OpenAI- and Anthropic-compatible base URLs and
  the name of an environment variable that holds the API key.
- Add per-harness model recipes as data files. A recipe states which flags
  and environment variables point that harness at an endpoint, as templates
  over `{openai_url}`, `{anthropic_url}`, `{model}` and `{api_key}`. hcom
  embeds default recipes for Claude Code, Codex, OpenCode, OMP and Hermes. A
  file in `$HCOM_DIR/model-recipes/<tool>.toml` overrides or adds one,
  without changes to hcom.
- Add `--hcom-model <endpoint>/<model>` to launches. hcom renders the
  harness's recipe into that launch's flags and environment only, and never
  edits the user's own tool configuration. Resume reapplies the same model
  unless a new `--hcom-model` is given.
- Keep API keys out of command lines. A key reaches the harness only through
  recipe environment values.

Sandbox profile wiring, endpoint probing and model listing are follow-ups.
They are outside this change.

## Capabilities

### New Capabilities

- `model-endpoints`: Named endpoints, data-defined harness recipes, and
  per-launch model selection that survives resume.

### Modified Capabilities

None.
