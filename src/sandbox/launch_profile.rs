//! Operator-owned input for OpenShell launch selection.

use std::{
    collections::BTreeMap,
    fs::OpenOptions,
    io::Read,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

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
    pub guest_tool: String,
    pub guest_args: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProfileFile {
    profiles: BTreeMap<String, LaunchProfile>,
}

impl LaunchProfile {
    pub(crate) fn load(path: &Path, name: &str) -> Result<Self> {
        validate_identifier(name).context("invalid sandbox profile name")?;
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
            self.openshell.is_absolute() && self.policy.is_absolute(),
            "sandbox executable and policy require absolute paths"
        );
        validate_identifier(&self.gateway).context("invalid sandbox gateway")?;
        validate_identifier(&self.workspace).context("invalid sandbox workspace")?;
        ensure!(
            self.driver == "vm",
            "sandbox launch requires the OpenShell VM driver"
        );
        let (image, digest) = self
            .image
            .split_once("@sha256:")
            .context("sandbox image requires a SHA-256 digest")?;
        ensure!(
            !image.is_empty()
                && image
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/._:-".contains(&b)),
            "invalid sandbox image reference"
        );
        validate_transfer_id(digest).context("invalid sandbox image digest")?;
        validate_identifier(&self.guest_tool).context("invalid sandbox guest tool")?;
        for provider in &self.providers {
            validate_identifier(provider).context("invalid sandbox provider reference")?;
        }
        ensure!(
            self.guest_args.iter().all(|arg| !arg.contains('\0')),
            "invalid sandbox guest argument"
        );
        Ok(())
    }
}

pub(crate) fn check_host_role(db: &Path) -> Result<()> {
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
