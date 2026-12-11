//! `--hcom-model <endpoint>/<model>`: point a supported harness at a named
//! model endpoint for one launch.
//!
//! Endpoints live in `endpoints.toml` in the hcom directory. How a harness is
//! pointed at an endpoint is data, not code: a recipe lists launch arguments
//! and environment values as templates. Built-in recipes are embedded from
//! `src/model_recipes/`. A file in `<hcom dir>/model-recipes/<tool>.toml`
//! replaces one or adds a recipe for another harness. Nothing here knows about
//! a particular harness or provider.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde::Deserialize;

/// Key passed to harnesses when an endpoint declares none. Keyless local
/// servers accept any value, and several harnesses refuse to start without one.
const KEYLESS_PLACEHOLDER: &str = "hcom-local";

const BUILTIN_RECIPES: &[(&str, &str)] = &[
    ("claude", include_str!("model_recipes/claude.toml")),
    ("codex", include_str!("model_recipes/codex.toml")),
    ("hermes", include_str!("model_recipes/hermes.toml")),
    ("omp", include_str!("model_recipes/omp.toml")),
    ("opencode", include_str!("model_recipes/opencode.toml")),
];

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    url: String,
    openai_url: Option<String>,
    anthropic_url: Option<String>,
    api_key_env: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recipe {
    #[serde(default)]
    args: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
    /// The harness's own model or provider flags this recipe already sets.
    /// They cannot also be passed with --hcom-model.
    #[serde(default)]
    replaces: Vec<String>,
    /// Whether the recipe can hand the harness an API key.
    #[serde(default = "default_true")]
    api_key: bool,
}

fn default_true() -> bool {
    true
}

/// What one launch adds to the harness's arguments and environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ModelLaunch {
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
}

/// Resolve `<endpoint>/<model>` for `tool` from the hcom directory. API keys
/// are read from the launching environment. `args` are the harness arguments
/// the launch already has, checked against the recipe's own flags.
pub(crate) fn resolve(tool: &str, spec: &str, args: &[String]) -> Result<ModelLaunch> {
    resolve_in(&crate::paths::hcom_dir(), tool, spec, args, |name| {
        std::env::var(name).ok()
    })
}

fn resolve_in(
    dir: &Path,
    tool: &str,
    spec: &str,
    args: &[String],
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<ModelLaunch> {
    let (name, model) = spec
        .split_once('/')
        .filter(|(name, model)| !name.is_empty() && !model.is_empty())
        .with_context(|| format!("--hcom-model expects <endpoint>/<model>, got `{spec}`"))?;
    ensure!(
        !model.starts_with('-')
            && model.len() <= 200
            && model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._:@/+-".contains(&b)),
        "model `{model}` may contain only letters, digits and . _ : @ / + -, and may not start with -"
    );
    let endpoints = load_endpoints(dir)?;
    let endpoint = endpoints.get(name).ok_or_else(|| {
        let known: Vec<&str> = endpoints.keys().map(String::as_str).collect();
        anyhow!(
            "unknown model endpoint `{name}`. Defined in {}: {}",
            dir.join("endpoints.toml").display(),
            if known.is_empty() {
                "none".into()
            } else {
                known.join(", ")
            }
        )
    })?;
    let base = endpoint.url.trim_end_matches('/');
    let openai_url = endpoint
        .openai_url
        .clone()
        .unwrap_or_else(|| format!("{base}/v1"));
    let anthropic_url = endpoint
        .anthropic_url
        .clone()
        .unwrap_or_else(|| base.to_string());
    for url in [base, &openai_url, &anthropic_url] {
        validate_url(name, url)?;
    }
    let api_key = match &endpoint.api_key_env {
        Some(var) => lookup(var).filter(|key| !key.is_empty()).with_context(|| {
            format!("model endpoint `{name}` reads its API key from ${var}, which is not set")
        })?,
        None => KEYLESS_PLACEHOLDER.to_string(),
    };
    ensure!(
        api_key
            .bytes()
            .all(|b| b.is_ascii_graphic() && !b"\"'\\`".contains(&b)),
        "the API key for model endpoint `{name}` must be printable text without spaces, quotes, backslashes or backticks"
    );

    let recipe = load_recipe(dir, tool)?;
    if endpoint.api_key_env.is_some() && !recipe.api_key {
        bail!(
            "the {tool} model recipe cannot pass an API key, but endpoint `{name}` needs one. \
             Use a keyless endpoint, or give {tool} a recipe that passes keys"
        );
    }
    if let Some(flag) = recipe.replaces.iter().find(|flag| {
        args.iter()
            .take_while(|arg| *arg != "--")
            .any(|arg| sets_flag(arg, flag))
    }) {
        bail!(
            "--hcom-model already sets {tool}'s {flag}; remove {flag} from the {tool} arguments \
             (it may come from `hcom config {tool}_args`)"
        );
    }
    // hcom writes HCOM_* variables into the visible launch script, so a recipe
    // value there could expose a key on disk. Other variables stay private.
    if let Some(key) = recipe.env.keys().find(|key| key.starts_with("HCOM_")) {
        bail!("the {tool} model recipe sets {key}; recipe variables must not start with HCOM_");
    }
    ensure!(
        !recipe.args.iter().any(|arg| arg.contains("{api_key}")),
        "the {tool} model recipe puts {{api_key}} in launch arguments; keys may only appear in [env]"
    );
    // Values are validated above and carry no placeholder of their own, so
    // plain substitution needs no escaping. Unknown {…} text is left as is.
    let render = |template: &str| {
        template
            .replace("{openai_url}", &openai_url)
            .replace("{anthropic_url}", &anthropic_url)
            .replace("{model}", model)
            .replace("{api_key}", &api_key)
    };
    Ok(ModelLaunch {
        args: recipe.args.iter().map(|arg| render(arg)).collect(),
        env: recipe
            .env
            .iter()
            .map(|(key, value)| (key.clone(), render(value)))
            .collect(),
    })
}

/// `arg` sets `flag`: exactly, as `--flag=value`, or as a joined short flag
/// such as `-mvalue`.
fn sets_flag(arg: &str, flag: &str) -> bool {
    arg == flag
        || arg.strip_prefix(flag).is_some_and(|rest| {
            rest.starts_with('=') || (!flag.starts_with("--") && flag.len() == 2)
        })
}

fn load_endpoints(dir: &Path) -> Result<BTreeMap<String, Endpoint>> {
    let path = dir.join("endpoints.toml");
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => bail!(
            "no model endpoints are defined. Add one to {}, for example:\n\n\
             [local]\nurl = \"http://127.0.0.1:8080\"",
            path.display()
        ),
        Err(error) => {
            return Err(error).with_context(|| format!("cannot read {}", path.display()));
        }
    };
    let endpoints: BTreeMap<String, Endpoint> =
        toml::from_str(&text).with_context(|| format!("invalid {}", path.display()))?;
    for name in endpoints.keys() {
        ensure!(
            name.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
            "model endpoint name `{name}` may contain only letters, digits and . _ -"
        );
    }
    Ok(endpoints)
}

fn load_recipe(dir: &Path, tool: &str) -> Result<Recipe> {
    let path = dir.join("model-recipes").join(format!("{tool}.toml"));
    let (text, source) = match std::fs::read_to_string(&path) {
        Ok(text) => (text, path.display().to_string()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let Some((_, text)) = BUILTIN_RECIPES.iter().find(|(name, _)| *name == tool) else {
                bail!(
                    "{tool} has no model recipe. Describe how to point it at an endpoint in {}",
                    path.display()
                );
            };
            (text.to_string(), format!("built-in {tool} recipe"))
        }
        Err(error) => {
            return Err(error).with_context(|| format!("cannot read {}", path.display()));
        }
    };
    toml::from_str(&text).with_context(|| format!("invalid {source}"))
}

/// Structural check only, no network access: accept `http(s)://host[:port][/path]`.
/// Credentials, queries and fragments are refused, so no secret can travel in
/// a URL placeholder, and the rendered value needs no escaping.
fn validate_url(name: &str, url: &str) -> Result<()> {
    let invalid = || {
        anyhow!(
            "model endpoint `{name}` URL `{url}` must look like http(s)://host[:port][/path], \
             without credentials, a query or a fragment"
        )
    };
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .ok_or_else(invalid)?;
    let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let (host, port) = if let Some(inner) = authority.strip_prefix('[') {
        let (host, after) = inner.split_once(']').ok_or_else(invalid)?;
        ensure!(
            !host.is_empty()
                && host
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.'),
            invalid()
        );
        (host, after.strip_prefix(':'))
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    ensure!(
        !host.is_empty()
            && (authority.starts_with('[')
                || host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')),
        invalid()
    );
    if let Some(port) = port {
        ensure!(port.parse::<u16>().is_ok_and(|port| port > 0), invalid());
    }
    ensure!(
        path.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._~-%".contains(&b)),
        invalid()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir_with(endpoints: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("endpoints.toml"), endpoints).unwrap();
        dir
    }

    const LOCAL: &str = "[local]\nurl = \"http://127.0.0.1:8080/\"\n";

    #[test]
    fn every_builtin_recipe_parses_and_keeps_keys_out_of_arguments() {
        let dir = dir_with(LOCAL);
        for (tool, _) in BUILTIN_RECIPES {
            let launch = resolve_in(dir.path(), tool, "local/qwen-7b", &[], |_| None).unwrap();
            assert!(
                !launch.args.iter().any(|arg| arg.contains("hcom-local")),
                "{tool}"
            );
            assert!(
                launch
                    .args
                    .iter()
                    .chain(launch.env.values())
                    .all(|value| !value.contains("{model}")
                        && !value.contains("{openai_url}")
                        && !value.contains("{anthropic_url}")
                        && !value.contains("{api_key}")),
                "{tool}"
            );
        }
    }

    #[test]
    fn local_endpoint_renders_derived_urls_and_placeholder_key() {
        let dir = dir_with(LOCAL);
        let claude = resolve_in(dir.path(), "claude", "local/qwen-7b", &[], |_| None).unwrap();
        assert_eq!(claude.env["ANTHROPIC_BASE_URL"], "http://127.0.0.1:8080");
        assert_eq!(claude.env["ANTHROPIC_AUTH_TOKEN"], KEYLESS_PLACEHOLDER);
        assert_eq!(claude.env["ANTHROPIC_MODEL"], "qwen-7b");
        let hermes = resolve_in(dir.path(), "hermes", "local/org/qwen-7b", &[], |_| None).unwrap();
        assert_eq!(
            hermes.args,
            [
                "--provider",
                "custom",
                "--base-url",
                "http://127.0.0.1:8080/v1",
                "-m",
                "org/qwen-7b"
            ]
        );
        let opencode = resolve_in(dir.path(), "opencode", "local/qwen-7b", &[], |_| None).unwrap();
        let config: serde_json::Value =
            serde_json::from_str(&opencode.env["OPENCODE_CONFIG_CONTENT"]).unwrap();
        assert_eq!(config["model"], "hcom/qwen-7b");
        assert_eq!(
            config["provider"]["hcom"]["options"]["apiKey"],
            "{env:MODEL_ENDPOINT_API_KEY}"
        );
    }

    #[test]
    fn explicit_urls_and_environment_key_are_used() {
        let dir = dir_with(
            "[zai]\nurl = \"https://api.z.ai\"\nopenai_url = \"https://api.z.ai/api/paas/v4\"\n\
             anthropic_url = \"https://api.z.ai/api/anthropic\"\napi_key_env = \"ZAI_KEY\"\n",
        );
        let lookup = |name: &str| (name == "ZAI_KEY").then(|| "sk-123".to_string());
        let codex = resolve_in(dir.path(), "codex", "zai/glm-5", &[], lookup).unwrap();
        assert!(codex.args.contains(
            &"model_providers.hcom.base_url=\"https://api.z.ai/api/paas/v4\"".to_string()
        ));
        assert_eq!(codex.env["MODEL_ENDPOINT_API_KEY"], "sk-123");
        let claude = resolve_in(dir.path(), "claude", "zai/glm-5", &[], lookup).unwrap();
        assert_eq!(
            claude.env["ANTHROPIC_BASE_URL"],
            "https://api.z.ai/api/anthropic"
        );
        let missing = resolve_in(dir.path(), "codex", "zai/glm-5", &[], |_| None).unwrap_err();
        assert!(missing.to_string().contains("$ZAI_KEY"), "{missing}");
    }

    #[test]
    fn user_recipe_overrides_or_adds_a_harness() {
        let dir = dir_with(LOCAL);
        std::fs::create_dir(dir.path().join("model-recipes")).unwrap();
        std::fs::write(
            dir.path().join("model-recipes/gemini.toml"),
            "args = [\"--model\", \"{model}\"]\n[env]\nGEMINI_BASE = \"{openai_url}\"\n",
        )
        .unwrap();
        let gemini = resolve_in(dir.path(), "gemini", "local/m", &[], |_| None).unwrap();
        assert_eq!(gemini.args, ["--model", "m"]);
        assert_eq!(gemini.env["GEMINI_BASE"], "http://127.0.0.1:8080/v1");
        std::fs::write(
            dir.path().join("model-recipes/omp.toml"),
            "args = [\"--x\"]\n",
        )
        .unwrap();
        assert_eq!(
            resolve_in(dir.path(), "omp", "local/m", &[], |_| None)
                .unwrap()
                .args,
            ["--x"]
        );
    }

    #[test]
    fn urls_are_parsed_strictly() {
        for good in [
            "http://127.0.0.1:8080",
            "https://api.example.com/api/v4",
            "http://[::1]:8080/v1",
            "http://localhost",
        ] {
            assert!(validate_url("e", good).is_ok(), "{good}");
        }
        for bad in [
            "http://user:secret@host",
            "http://host/v1?key=secret",
            "http://host/v1#frag",
            "ftp://host",
            "http://",
            "http://host:99999",
            "http://host:0",
            "http://ho st",
            "http://[zz]:1",
        ] {
            assert!(validate_url("e", bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn recipes_declare_key_support_and_their_own_flags() {
        let keyed = dir_with("[k]\nurl = \"http://127.0.0.1:1\"\napi_key_env = \"K\"\n");
        let error =
            resolve_in(keyed.path(), "omp", "k/m", &[], |_| Some("sk-1".into())).unwrap_err();
        assert!(
            error.to_string().contains("cannot pass an API key"),
            "{error}"
        );
        let dir = dir_with(LOCAL);
        let args = |list: &[&str]| list.iter().map(|arg| arg.to_string()).collect::<Vec<_>>();
        for given in [
            &["-m", "gpt"][..],
            &["--model=gpt"],
            &["-mgpt"],
            &["--model", "x"],
        ] {
            let error =
                resolve_in(dir.path(), "codex", "local/m", &args(given), |_| None).unwrap_err();
            assert!(
                error.to_string().contains("already sets"),
                "{given:?}: {error}"
            );
        }
        for allowed in [
            &["--", "-m", "text"][..],
            &["--max-tokens", "5"],
            &["-c", "x=1"],
        ] {
            assert!(
                resolve_in(dir.path(), "codex", "local/m", &args(allowed), |_| None).is_ok(),
                "{allowed:?}"
            );
        }
    }

    #[test]
    fn errors_name_what_to_fix() {
        let dir = dir_with(LOCAL);
        let message = |tool: &str, spec: &str| {
            resolve_in(dir.path(), tool, spec, &[], |_| None)
                .unwrap_err()
                .to_string()
        };
        assert!(message("codex", "nolocal").contains("<endpoint>/<model>"));
        assert!(
            message("codex", "other/m").contains("Defined in")
                && message("codex", "other/m").contains("local")
        );
        assert!(message("codex", "local/bad model").contains("may contain only"));
        assert!(message("codex", "local/-x").contains("may contain only"));
        assert!(message("grok", "local/m").contains("model-recipes"));
        std::fs::create_dir(dir.path().join("model-recipes")).unwrap();
        std::fs::write(
            dir.path().join("model-recipes/codex.toml"),
            "args = [\"--key\", \"{api_key}\"]\n",
        )
        .unwrap();
        assert!(message("codex", "local/m").contains("only appear in [env]"));
        std::fs::write(
            dir.path().join("model-recipes/codex.toml"),
            "[env]\nHCOM_LEAK = \"{api_key}\"\n",
        )
        .unwrap();
        assert!(message("codex", "local/m").contains("must not start with HCOM_"));
        let quoted = dir_with("[k]\nurl = \"http://h\"\napi_key_env = \"K\"\n");
        let error =
            resolve_in(quoted.path(), "claude", "k/m", &[], |_| Some("a\"b".into())).unwrap_err();
        assert!(error.to_string().contains("quotes"), "{error}");
        let empty = tempfile::tempdir().unwrap();
        let none = resolve_in(empty.path(), "codex", "local/m", &[], |_| None).unwrap_err();
        assert!(none.to_string().contains("[local]"), "{none}");
        let bad = dir_with("[x]\nurl = \"ftp://h\"\n");
        assert!(resolve_in(bad.path(), "codex", "x/m", &[], |_| None).is_err());
    }
}
