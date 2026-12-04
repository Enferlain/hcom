//! Operator-owned input for OpenShell launch selection.

use std::{
    collections::BTreeMap,
    fs::OpenOptions,
    io::Read,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::tool::Tool;

use super::openshell::{validate_arg_label, validate_routable_name};
use super::protocol::{validate_identifier, validate_transfer_id};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LaunchProfile {
    pub openshell: PathBuf,
    pub gateway: String,
    pub workspace: String,
    pub driver: String,
    pub image: String,
    pub policy: PathBuf,
    pub providers: Vec<String>,
    pub provider_route: Option<ProviderRoute>,
    pub guest_tool: GuestTool,
    pub guest_args: Vec<String>,
    #[serde(default)]
    pub guest_env: BTreeMap<String, String>,
    pub source: SourcePolicy,
    pub vm: VmLimits,
    pub provision_timeout_secs: u64,
    pub runtime: Option<PathBuf>,
}

/// The operator's expected network grant for the selected provider binding.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProviderRoute {
    pub provider_type: String,
    pub binary: String,
    pub host: String,
    pub port: u16,
}

impl ProviderRoute {
    fn validate(&self) -> Result<()> {
        validate_arg_label(&self.provider_type).context("invalid sandbox provider type")?;
        ensure!(
            self.binary.strip_prefix('/').is_some_and(|path| {
                path.split('/').all(|part| {
                    !matches!(part, "" | "." | "..")
                        && part
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || b"_.+-".contains(&byte))
                })
            }),
            "sandbox provider binary must be a literal absolute guest path"
        );
        ensure!(
            self.port != 0
                && self.host.len() <= 253
                && self.host.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
                }),
            "sandbox provider endpoint requires a literal hostname and nonzero port"
        );
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum GuestTool {
    #[default]
    Claude,
    OpenCode,
}

impl GuestTool {
    pub(crate) fn from_tool(tool: Tool) -> Result<Self> {
        match tool {
            Tool::Claude => Ok(Self::Claude),
            Tool::OpenCode => Ok(Self::OpenCode),
            _ => anyhow::bail!("sandbox launch currently supports Claude Code and OpenCode only"),
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn is_claude(&self) -> bool {
        *self == Self::Claude
    }

    pub(crate) fn tool(self) -> Tool {
        match self {
            Self::Claude => Tool::Claude,
            Self::OpenCode => Tool::OpenCode,
        }
    }

    pub(crate) fn validate_launch(
        self,
        args: &[String],
        system_prompt: Option<&str>,
    ) -> Result<()> {
        let tool = self.tool().into();
        ensure!(
            !crate::commands::launch::is_background_from_args(&tool, args),
            "sandbox launch requires the Claude PTY; --print is unsupported"
        );
        ensure!(
            self == Self::Claude || system_prompt.is_none(),
            "OpenCode sandbox launch does not support --hcom-system-prompt"
        );
        ensure!(
            self != Self::OpenCode
                || !args
                    .iter()
                    .any(|arg| arg == "--server" || arg.starts_with("--server=")),
            "--server is not supported with managed OpenCode"
        );
        let errors = crate::launcher::validate_tool_args(&tool, args);
        ensure!(errors.is_empty(), "{}", errors.join("\n"));
        Ok(())
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VmLimits {
    pub vcpus: u8,
    pub mem_mib: u32,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum SourcePolicy {
    CommittedOnly,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    profiles: BTreeMap<String, LaunchProfile>,
}

impl LaunchProfile {
    pub(crate) fn load(path: &Path, name: &str) -> Result<Self> {
        validate_arg_label(name).context("invalid sandbox profile name")?;
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK);
        }
        let file = options
            .open(path)
            .with_context(|| format!("open sandbox profiles at {}", path.display()))?;
        ensure!(
            file.metadata()?.is_file(),
            "sandbox profile file must be regular"
        );
        let mut bytes = Vec::new();
        file.take(256 * 1024 + 1).read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() <= 256 * 1024,
            "sandbox profile file exceeds 256 KiB"
        );
        let mut config: ProfileFile =
            toml::from_str(std::str::from_utf8(&bytes)?).map_err(|error| {
                anyhow::anyhow!(
                    "invalid sandbox-profiles.toml at byte range {:?}",
                    error.span()
                )
            })?;
        let profile = config
            .profiles
            .remove(name)
            .with_context(|| format!("unknown sandbox profile {name}"))?;
        profile.validate()?;
        Ok(profile)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.openshell.is_absolute()
                && self.policy.is_absolute()
                && self
                    .runtime
                    .as_ref()
                    .is_none_or(|runtime| runtime.is_absolute()),
            "sandbox executable, policy and runtime file require absolute paths"
        );
        validate_arg_label(&self.gateway).context("invalid sandbox gateway")?;
        validate_routable_name(&self.workspace).context("invalid sandbox workspace")?;
        ensure!(
            self.driver == "vm",
            "sandbox launch requires the OpenShell VM driver"
        );
        let (image, digest) = self
            .image
            .split_once("@sha256:")
            .context("sandbox image requires a SHA-256 digest")?;
        ensure!(
            image
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
                && image
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/._:-".contains(&b)),
            "invalid sandbox image reference"
        );
        validate_transfer_id(digest).context("invalid sandbox image digest")?;
        ensure!(
            self.providers.len() <= 1,
            "sandbox profiles support at most one provider binding"
        );
        for provider in &self.providers {
            validate_arg_label(provider).context("invalid sandbox provider reference")?;
        }
        ensure!(
            self.providers.is_empty() == self.provider_route.is_none(),
            "a sandbox provider binding requires an explicit provider_route, and vice versa"
        );
        if let Some(route) = &self.provider_route {
            route.validate()?;
        }
        ensure!(
            self.guest_args.iter().all(|arg| !arg.contains('\0')),
            "invalid sandbox guest argument"
        );
        for (key, value) in &self.guest_env {
            ensure!(
                matches!(key.as_str(), "LANG" | "LC_ALL" | "TZ")
                    && (1..=64).contains(&value.len())
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"/_+.-".contains(&b))
                    && !value.starts_with('/')
                    && !value.split('/').any(|part| matches!(part, "." | ".." | "")),
                "invalid sandbox guest environment; only locale and timezone settings are supported"
            );
        }
        ensure!(
            self.vm.vcpus > 0 && self.vm.mem_mib > 0,
            "sandbox VM limits must be positive"
        );
        ensure!(
            (1..=1800).contains(&self.provision_timeout_secs),
            "sandbox provisioning timeout must be between 1 and 1800 seconds"
        );
        Ok(())
    }
}

pub(crate) fn check_host_role(db: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    ensure!(
        !db.with_file_name(super::guest_launch::GUEST_ROLE_FILE)
            .try_exists()?,
        "nested sandbox launches are not supported"
    );
    match db.metadata() {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        result => {
            result?;
        }
    }
    let conn =
        rusqlite::Connection::open_with_flags(db, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let directory: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'sandbox_guest_directory' AND type = 'table')",
        [], |row| row.get(0),
    )?;
    if directory {
        let enrolled: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sandbox_guest_directory)",
            [],
            |row| row.get(0),
        )?;
        ensure!(!enrolled, "nested sandbox launches are not supported");
    }
    Ok(())
}

pub(crate) fn validate_team_id(team: &str) -> Result<()> {
    validate_identifier(team).context("invalid sandbox team ID")
}
