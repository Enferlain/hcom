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

`api_key_env` names the environment variable that holds the key, so the key
is not stored in this file. It never appears on a command line or in the
visible launch script. To reach the agent, it briefly passes through a
private file in hcom's launch folder that only you can read. The launch
script loads that file and deletes it, and a launch that fails also deletes
it. On Windows that file's privacy depends on the folder's permissions.
Without a key, hcom passes a placeholder that keyless local servers accept.

Endpoint URLs must look like `http(s)://host[:port][/path]`, without
credentials, a query or a fragment. hcom only checks this shape. It does not
contact the server: whether the server is running and has the model is
between the agent and the server.

## 2. Launch with it

```sh
hcom codex --hcom-model local/qwen3-coder-30b
hcom claude --hcom-model zai/glm-5
```

The part after the first `/` is the model ID your server expects.
`--hcom-model local/m` and `--hcom-model=local/m` both work. Give the flag
once.

Resuming with `hcom r` uses the model that session was launched with,
including when you resume an earlier stopped session. Pass `--hcom-model`
again to change it. Sessions from before this feature resume without one.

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

`{api_key}` may appear only in `[env]`. Recipe variables must not start with
`HCOM_`, because hcom writes those into its visible launch script.

Two optional fields describe what the agent can do:

```toml
# The agent's own flags this recipe already sets. hcom refuses to launch if
# you also pass one of them, rather than letting the agent pick a winner.
# A two-character flag such as -m also matches a joined value like -mgpt.
replaces = ["-m", "--model"]
# Set to false when the agent cannot be given a key this way. hcom then
# refuses endpoints that have api_key_env.
api_key = false
```

The built-in recipes are in [`src/model_recipes/`](../src/model_recipes/) to
copy from.

## Current limits

- `--hcom-model` takes priority. For each variable its recipe sets, the
  recipe's value replaces one from your shell, hcom's configuration or the
  program that started hcom.
- `--hcom-model` is not available with `--hcom-sandbox`, with `--device`, or
  when resuming an agent on another device. That agent resumes with its own
  model there.
- hcom does not check the endpoint or the model before launch. If the server
  is down or the model is unknown, the agent reports it.
