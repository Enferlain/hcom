use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use crate::sandbox::launch_profile::GuestTool;

use super::{Adapter, ROUTE_LOOKUP_TIMEOUT, probe};

fn provider_route(tool: GuestTool) -> (&'static str, &'static str) {
    match tool {
        GuestTool::Claude => ("zai-claude", "/usr/local/bin/claude-code"),
        GuestTool::OpenCode => ("zai-opencode", "/usr/local/bin/opencode"),
    }
}
const INFERENCE_HOST: &str = "api.z.ai";

#[derive(Deserialize)]
struct EffectivePolicy {
    version: u64,
    landlock: Option<Landlock>,
    #[serde(default)]
    network_policies: std::collections::BTreeMap<String, NetworkPolicy>,
}

#[derive(Deserialize)]
struct Landlock {
    compatibility: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NetworkPolicy {
    #[serde(rename = "name")]
    _name: String,
    binaries: Vec<Binary>,
    endpoints: Vec<Endpoint>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binary {
    path: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    host: String,
    port: u16,
    protocol: String,
    enforcement: String,
    access: String,
}

impl Adapter {
    pub(in crate::sandbox) fn verify_launch_provider(
        &self,
        providers: &[String],
        tool: GuestTool,
    ) -> Result<()> {
        let provider = match providers {
            [] => return Ok(()),
            [provider] => provider,
            _ => anyhow::bail!("sandbox requires at most one provider binding"),
        };
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command.args(["provider", "get", provider]);
        let output = probe::output(
            command,
            "sandbox provider lookup",
            ROUTE_LOOKUP_TIMEOUT,
            None,
        )?;
        let provider_type = output
            .lines()
            .find_map(|line| line.trim().strip_prefix("Type:").map(str::trim));
        let (expected_type, _) = provider_route(tool);
        ensure!(
            provider_type == Some(expected_type),
            "unsupported sandbox provider; expected a Z.ai {expected_type} binding"
        );
        Ok(())
    }
}

pub(super) fn check_network_policy(
    policy: serde_json::Value,
    provider_tool: Option<GuestTool>,
) -> Result<()> {
    let policy: EffectivePolicy =
        serde_json::from_value(policy).context("missing or invalid effective OpenShell policy")?;
    ensure!(
        policy.version == 1,
        "unsupported effective OpenShell policy version"
    );
    let Some(tool) = provider_tool else {
        ensure!(
            policy.network_policies.is_empty(),
            "a sandbox without a provider must have no outbound endpoints"
        );
        return Ok(());
    };

    ensure!(
        policy
            .landlock
            .is_some_and(|landlock| landlock.compatibility == "hard_requirement"),
        "the Z.ai provider requires an enforced Landlock filesystem policy"
    );
    let rules = policy.network_policies.into_values().collect::<Vec<_>>();
    let [rule] = rules.as_slice() else {
        anyhow::bail!("a sandbox must have exactly one Z.ai network rule")
    };
    let [binary] = rule.binaries.as_slice() else {
        anyhow::bail!("the Z.ai network rule must name only the qualified tool binary")
    };
    let [endpoint] = rule.endpoints.as_slice() else {
        anyhow::bail!("the sandbox network rule must have exactly one Z.ai endpoint")
    };
    let (_, expected_binary) = provider_route(tool);
    ensure!(
        binary.path == expected_binary
            && endpoint.host == INFERENCE_HOST
            && endpoint.port == 443
            && endpoint.protocol == "rest"
            && endpoint.enforcement == "enforce"
            && endpoint.access == "read-write",
        "effective OpenShell policy differs from the qualified Z.ai route"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn only_the_qualified_zai_binary_and_endpoint_are_allowed() {
        let good = json!({"version":1,"landlock":{"compatibility":"hard_requirement"},"network_policies":{"provider":{
            "name":"provider",
            "binaries":[{"path":provider_route(GuestTool::Claude).1}],
            "endpoints":[{"host":INFERENCE_HOST,"port":443,"protocol":"rest","access":"read-write","enforcement":"enforce"}],
        }}});
        assert!(check_network_policy(good.clone(), Some(GuestTool::Claude)).is_ok());
        assert!(check_network_policy(good.clone(), None).is_err());
        assert!(check_network_policy(json!({"version":1,"network_policies":{}}), None).is_ok());
        assert!(check_network_policy(serde_json::Value::Null, None).is_err());
        for (field, invalid) in [
            ("host", "api.anthropic.com"),
            ("host", "*.z.ai"),
            ("enforcement", "audit"),
        ] {
            let mut changed = good.clone();
            changed["network_policies"]["provider"]["endpoints"][0][field] = json!(invalid);
            assert!(check_network_policy(changed, Some(GuestTool::Claude)).is_err());
        }
        assert!(check_network_policy(good.clone(), Some(GuestTool::OpenCode)).is_err());
        let mut opencode = good.clone();
        opencode["network_policies"]["provider"]["binaries"][0]["path"] =
            json!(provider_route(GuestTool::OpenCode).1);
        assert!(check_network_policy(opencode.clone(), Some(GuestTool::OpenCode)).is_ok());
        assert!(check_network_policy(opencode, Some(GuestTool::Claude)).is_err());
        let mut changed = good;
        changed["network_policies"]["other"] = changed["network_policies"]["provider"].clone();
        assert!(check_network_policy(changed, Some(GuestTool::Claude)).is_err());
    }
}
