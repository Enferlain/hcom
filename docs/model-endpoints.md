# Model endpoints

Point a supported agent at a model server with `--hcom-model`. This covers a
local server such as llama.cpp, LM Studio, Ollama or vLLM, or a hosted
provider. hcom changes only that launch: your own Claude, Codex, OpenCode,
OMP or Hermes configuration is left as it is.

## 1. Name the endpoint once

Add the server to `endpoints.toml` in your hcom directory (`~/.hcom` unless
`HCOM_DIR` is set):

```toml
[local]
url = "http://127.0.0.1:8080"
```

That is enough for a server that serves the OpenAI API under `/v1` and the
Anthropic API at its root. For other layouts, or a server that needs a key,
add any of these:

```toml
[zai]
url = "https://api.z.ai"
openai_url = "https://api.z.ai/api/paas/v4"
anthropic_url = "https://api.z.ai/api/anthropic"
api_key_env = "ZAI_API_KEY"
```

`api_key_env` names the environment variable that holds the key. The key
itself is never written to this file and never placed on a command line.
Without a key, hcom passes a placeholder that keyless local servers accept.

## 2. Launch with it

```sh
hcom codex --hcom-model local/qwen3-coder-30b
hcom claude --hcom-model zai/glm-5
```

The part after the first `/` is the model ID your server expects. An agent
resumed with `hcom r` keeps the model it was launched with. Pass
`--hcom-model` again to change it.

## How each agent is pointed at the endpoint

A recipe file describes this for each agent, and hcom ships one for Claude
Code, Codex, OpenCode, OMP and Hermes:

| Agent | Endpoint API it uses |
|---|---|
| Claude Code | Anthropic Messages (`anthropic_url`) |
| Codex | OpenAI Responses (`openai_url`) |
| OpenCode | OpenAI chat completions (`openai_url`) |
| OMP | OpenAI chat completions, through its llama.cpp provider. It takes no key. |
| Hermes | OpenAI chat completions (`openai_url`) |

Your server needs to serve the API that agent uses.

To change a recipe, or add one for another agent, put a file in
`model-recipes/<agent>.toml` in your hcom directory. It replaces the built-in
recipe of the same name. A recipe lists launch arguments and environment
values. In them, `{openai_url}`, `{anthropic_url}`, `{model}` and `{api_key}`
are replaced for the launch:

```toml
args = ["--model", "{model}"]

[env]
EXAMPLE_BASE_URL = "{openai_url}"
EXAMPLE_API_KEY = "{api_key}"
```

`{api_key}` may appear only in `[env]`. The built-in recipes are in
[`src/model_recipes/`](../src/model_recipes/) to copy from.

Recipe variables must not start with `HCOM_`. hcom writes those into its
launch script, where a key would be visible.

## Current limits

- A model flag of your own, such as Codex's `-m`, is passed along too, and
  the agent decides which one wins. Environment values set by whatever starts
  hcom take priority over a recipe's.
- `--hcom-model` is not available with `--hcom-sandbox` or `--device`.
- hcom does not yet list an endpoint's models or check them before launch. A
  wrong model ID shows up as an error in the agent.
