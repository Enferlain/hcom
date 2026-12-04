use std::{path::Path, time::Instant};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

use crate::sandbox::{
    guest_launch,
    launch_profile::{LaunchProfile, ProviderRoute},
    provision::remaining,
};

use super::{Adapter, ROUTE_LOOKUP_TIMEOUT, probe, validate_routable_name};

const ANNOTATION: &str = "hcom-launch";

#[derive(Deserialize)]
pub(in crate::sandbox) struct Created {
    pub id: String,
    pub name: String,
    pub workspace: String,
    phase: String,
    annotations: std::collections::BTreeMap<String, String>,
    policy: Option<serde_json::Value>,
}

impl Adapter {
    pub(in crate::sandbox) fn verify_launch_capabilities(&self) -> Result<()> {
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command.args(["sandbox", "create", "--help"]);
        let help = probe::output(command, "sandbox create help", ROUTE_LOOKUP_TIMEOUT, None)?;
        for required in [
            "--from",
            "--policy",
            "--provider",
            "--no-auto-providers",
            "--approval-mode",
            "--output",
            "--annotation",
            "--detach",
            "--no-tty",
            "--env",
        ] {
            ensure!(
                help.lines().any(|line| {
                    let mut words = line.split_whitespace();
                    let Some(first) = words.next() else {
                        return false;
                    };
                    first == required
                        || (first.starts_with('-')
                            && first.ends_with(',')
                            && words.next() == Some(required))
                }),
                "OpenShell sandbox create lacks required option {required}"
            );
        }
        Ok(())
    }

    pub(in crate::sandbox) fn create_scratch(
        &self,
        profile: &LaunchProfile,
        name: &str,
        nonce: &str,
        policy: &Path,
        deadline: Instant,
    ) -> Result<Created> {
        validate_routable_name(name)?;
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command
            .args([
                "sandbox",
                "create",
                "--name",
                name,
                "--detach",
                "--no-tty",
                "--no-auto-providers",
                "--approval-mode",
                "manual",
                "--output",
                "json",
                "--from",
                &profile.image,
                "--annotation",
                &format!("{ANNOTATION}={nonce}"),
                "--policy",
            ])
            .arg(policy);
        for provider in &profile.providers {
            command.args(["--provider", provider]);
        }
        for (key, value) in &profile.guest_env {
            command.args(["--env", &format!("{key}={value}")]);
        }
        command.args(["--", "/usr/bin/sleep", "infinity"]);
        let route: Created = serde_json::from_str(&probe::output(
            command,
            "sandbox create",
            remaining(deadline)?,
            None,
        )?)
        .context("invalid OpenShell sandbox create response")?;
        self.check_created(&route, name, nonce)?;
        ensure!(
            route.phase == "Ready",
            "created OpenShell sandbox is not Ready"
        );
        Ok(route)
    }

    pub(in crate::sandbox) fn find_created(&self, name: &str, nonce: &str) -> Result<Created> {
        validate_routable_name(name)?;
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command.args(["sandbox", "get", "--output", "json", name]);
        let route = serde_json::from_str(&probe::output(
            command,
            "sandbox placement",
            ROUTE_LOOKUP_TIMEOUT,
            None,
        )?)
        .context("invalid OpenShell launch placement response")?;
        self.check_created(&route, name, nonce)?;
        Ok(route)
    }

    pub(in crate::sandbox) fn confirm_created(
        &self,
        expected: &Created,
        nonce: &str,
    ) -> Result<()> {
        self.owned_ready(expected, nonce).map(|_| ())
    }

    pub(in crate::sandbox) fn verify_launch_policy(
        &self,
        route: &Created,
        nonce: &str,
        expected_route: Option<&ProviderRoute>,
    ) -> Result<()> {
        let confirmed = self.owned_ready(route, nonce)?;
        super::provider::check_network_policy(
            confirmed
                .policy
                .context("OpenShell did not report the effective policy")?,
            expected_route,
        )
    }

    fn owned_ready(&self, expected: &Created, nonce: &str) -> Result<Created> {
        let observed = self.find_created(&expected.name, nonce)?;
        ensure!(
            observed.id == expected.id,
            "OpenShell sandbox name was reused during launch"
        );
        ensure!(
            observed.phase == "Ready",
            "owned OpenShell sandbox is not Ready"
        );
        Ok(observed)
    }

    fn check_created(&self, route: &Created, name: &str, nonce: &str) -> Result<()> {
        crate::sandbox::protocol::validate_identifier(&route.id)?;
        ensure!(
            route.name == name
                && route.workspace == self.profile.workspace
                && route
                    .annotations
                    .get(ANNOTATION)
                    .is_some_and(|value| value == nonce),
            "OpenShell sandbox does not match this launch attempt"
        );
        Ok(())
    }

    pub(in crate::sandbox) fn upload_for_launch(
        &self,
        route: &Created,
        nonce: &str,
        local: &Path,
        remote: &str,
        deadline: Instant,
    ) -> Result<()> {
        ensure!(
            [
                guest_launch::BUNDLE,
                guest_launch::MANIFEST,
                guest_launch::TASK
            ]
            .contains(&remote),
            "invalid sandbox launch upload path",
        );
        self.confirm_created(route, nonce)?;
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command
            .args(["sandbox", "upload", "--no-git-ignore", &route.name])
            .arg(local)
            .arg(remote);
        probe::capture(
            command,
            "sandbox launch upload",
            remaining(deadline)?,
            None,
            128 * 1024,
        )?;
        self.confirm_created(route, nonce)?;
        Ok(())
    }
}
