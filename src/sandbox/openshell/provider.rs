use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use crate::sandbox::launch_profile::{LaunchProfile, ProviderRoute};

use super::{Adapter, ROUTE_LOOKUP_TIMEOUT, probe};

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
    pub(in crate::sandbox) fn verify_launch_provider(&self, profile: &LaunchProfile) -> Result<()> {
        let (provider, expected) = match (profile.providers.as_slice(), &profile.provider_route) {
            ([], None) => return Ok(()),
            ([provider], Some(route)) => (provider, route),
            _ => anyhow::bail!("sandbox provider binding and expected route do not match"),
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
        ensure!(
            provider_type == Some(expected.provider_type.as_str()),
            "sandbox provider type differs from the profile's expected type {}",
            expected.provider_type
        );
        Ok(())
    }
}

pub(super) fn check_network_policy(
    policy: serde_json::Value,
    expected_route: Option<&ProviderRoute>,
) -> Result<()> {
    let policy: EffectivePolicy =
        serde_json::from_value(policy).context("missing or invalid effective OpenShell policy")?;
    ensure!(
        policy.version == 1,
        "unsupported effective OpenShell policy version"
    );
    let Some(route) = expected_route else {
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
        "an attached provider requires an enforced Landlock filesystem policy"
    );
    let rules = policy.network_policies.into_values().collect::<Vec<_>>();
    let [rule] = rules.as_slice() else {
        anyhow::bail!("a sandbox must have exactly one provider network rule")
    };
    let [binary] = rule.binaries.as_slice() else {
        anyhow::bail!("the provider network rule must name only the approved executable")
    };
    let [endpoint] = rule.endpoints.as_slice() else {
        anyhow::bail!("the sandbox network rule must have exactly one provider endpoint")
    };
    ensure!(
        binary.path == route.binary
            && endpoint.host == route.host
            && endpoint.port == route.port
            && endpoint.protocol == "rest"
            && endpoint.enforcement == "enforce"
            && endpoint.access == "read-write",
        "effective OpenShell policy differs from the approved provider route"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn only_the_approved_provider_route_is_allowed() {
        let route = ProviderRoute {
            provider_type: "operator-defined".into(),
            binary: "/opt/tools/agent".into(),
            host: "inference.example".into(),
            port: 8443,
        };
        let good = json!({
            "version": 1,
            "landlock": {"compatibility": "hard_requirement"},
            "network_policies": {"provider": {
                "name": "provider",
                "binaries": [{"path": route.binary}],
                "endpoints": [{
                    "host": route.host, "port": route.port,
                    "protocol": "rest", "access": "read-write", "enforcement": "enforce"
                }]
            }}
        });
        assert!(check_network_policy(good.clone(), Some(&route)).is_ok());
        assert!(check_network_policy(good.clone(), None).is_err());
        assert!(check_network_policy(json!({"version": 1}), None).is_ok());
        assert!(check_network_policy(json!({"version": 1}), Some(&route)).is_err());
        assert!(check_network_policy(serde_json::Value::Null, None).is_err());
        for (field, invalid) in [
            ("host", json!("other.example")),
            ("host", json!("*.example")),
            ("port", json!(443)),
            ("protocol", json!("tcp")),
            ("enforcement", json!("audit")),
            ("access", json!("read-only")),
        ] {
            let mut changed = good.clone();
            changed["network_policies"]["provider"]["endpoints"][0][field] = invalid;
            assert!(check_network_policy(changed, Some(&route)).is_err());
        }
        let mut changed = good.clone();
        changed["landlock"]["compatibility"] = json!("best_effort");
        assert!(check_network_policy(changed, Some(&route)).is_err());
        let mut changed = good.clone();
        changed["network_policies"]["provider"]["binaries"][0]["path"] = json!("/bin/other");
        assert!(check_network_policy(changed, Some(&route)).is_err());
        let mut changed = good;
        changed["network_policies"]["other"] = changed["network_policies"]["provider"].clone();
        assert!(check_network_policy(changed, Some(&route)).is_err());
    }
}
