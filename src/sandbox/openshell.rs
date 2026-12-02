//! Profile-bound OpenShell CLI invocations for the Linux VM runtime.

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::AtomicBool;
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::directory::Worker;
use super::protocol::{MAX_ENCODED_FRAME, validate_identifier};

pub(super) mod probe;
#[cfg(target_os = "linux")]
mod provider;
#[cfg(target_os = "linux")]
mod provision;

pub const ROTATION_BYTES: u64 = 2 * 1024 * 1024;
pub const CONTROL_HEADROOM_BYTES: u64 = 64 * 1024;
const MIN_INPUT_BYTES: u64 = ROTATION_BYTES + MAX_ENCODED_FRAME as u64 + CONTROL_HEADROOM_BYTES;
const ROUTE_LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub cli: PathBuf,
    pub gateway: String,
    pub endpoint: String,
    pub workspace: String,
    pub config_root: PathBuf,
    pub state_root: PathBuf,
    pub gateway_binary: PathBuf,
    pub driver_binary: PathBuf,
    pub gateway_config: PathBuf,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Fingerprint {
    pub cli_sha256: String,
    pub gateway_sha256: String,
    pub driver_sha256: String,
    pub configuration_sha256: String,
    pub gateway: String,
    pub endpoint: String,
    pub workspace: String,
    pub cli_version: String,
    pub gateway_version: String,
    pub driver_name: String,
    pub driver_version: String,
    pub vm: VmAllocation,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct VmAllocation {
    pub vcpus: u8,
    pub mem_mib: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Qualification {
    pub fingerprint: Fingerprint,
    pub measured_stdin_bytes: Option<u64>,
}

pub struct Adapter {
    profile: Profile,
    cli_stamp: FileStamp,
    stdin_bytes: u64,
}

#[derive(Deserialize)]
struct SandboxRoute {
    id: String,
    name: String,
    workspace: String,
    phase: String,
}

#[derive(Debug, thiserror::Error)]
#[error("OpenShell sandbox name no longer resolves to the owned ID and workspace")]
pub(super) struct PlacementMismatch;

#[derive(Debug, thiserror::Error)]
#[error(
    "OpenShell sandbox deletion timed out while {sandbox_id} in {gateway}/{workspace} remained in phase {phase}; captured IDs retained"
)]
pub(super) struct DeleteTimeout {
    pub phase: String,
    pub sandbox_id: String,
    pub gateway: String,
    pub workspace: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum OwnedState {
    Present {
        phase: String,
    },
    Replaced {
        actual_id: String,
        actual_workspace: String,
    },
    Absent,
}

impl Adapter {
    pub fn preflight(profile: Profile, qualification: &Qualification) -> Result<Self> {
        Self::preflight_until(profile, qualification, None)
    }

    pub(super) fn preflight_until(
        profile: Profile,
        qualification: &Qualification,
        stop: Option<&AtomicBool>,
    ) -> Result<Self> {
        let stdin_bytes = qualification
            .measured_stdin_bytes
            .context("unknown OpenShell stdin allowance")?;
        ensure!(
            stdin_bytes >= MIN_INPUT_BYTES,
            "qualified OpenShell stdin allowance has insufficient headroom"
        );
        profile.validate()?;
        let cli_stamp = file_stamp(&profile.cli)?;
        let expected = &qualification.fingerprint;
        ensure!(
            profile.gateway == expected.gateway
                && profile.endpoint == expected.endpoint
                && profile.workspace == expected.workspace,
            "OpenShell qualification belongs to another gateway or workspace"
        );
        ensure!(
            hash_file(&profile.cli)? == expected.cli_sha256,
            "OpenShell CLI digest differs from qualification"
        );
        ensure!(
            hash_file(&profile.gateway_binary)? == expected.gateway_sha256,
            "OpenShell gateway digest differs from qualification"
        );
        ensure!(
            hash_file(&profile.driver_binary)? == expected.driver_sha256,
            "OpenShell driver digest differs from qualification"
        );
        let config = read_config(&profile.gateway_config)?;
        ensure!(
            hash_bytes(&config) == expected.configuration_sha256,
            "OpenShell gateway configuration differs from qualification"
        );
        let vm = vm_allocation(&config, &profile.endpoint)?;
        ensure!(
            vm == expected.vm,
            "OpenShell VM allocation differs from qualification"
        );
        ensure!(
            file_stamp(&profile.cli)? == cli_stamp,
            "OpenShell executable changed during fingerprinting"
        );
        // Gateway info reports runtime versions and driver identity. The
        // artifact hashes above cover the operator-supplied local files.
        probe::check(&profile, expected, stop)?;
        ensure!(
            file_stamp(&profile.cli)? == cli_stamp,
            "OpenShell executable changed during preflight"
        );
        Ok(Self {
            profile,
            cli_stamp,
            stdin_bytes,
        })
    }

    pub fn measured_stdin_bytes(&self) -> u64 {
        self.stdin_bytes
    }

    /// The pinned CLI resolves an exec name again when starting the command.
    /// This check catches stale placement records before any bridge data is sent.
    pub fn verify_owned_target(&self, name: &str, worker: &Worker) -> Result<()> {
        self.verify_owned_target_until(name, worker, None)
    }

    pub(super) fn verify_owned_target_until(
        &self,
        name: &str,
        worker: &Worker,
        stop: Option<&AtomicBool>,
    ) -> Result<()> {
        ensure!(
            self.owned_phase(name, worker, stop)? == "Ready",
            "owned OpenShell sandbox is not Ready"
        );
        Ok(())
    }

    pub(super) fn owned_phase(
        &self,
        name: &str,
        worker: &Worker,
        stop: Option<&AtomicBool>,
    ) -> Result<String> {
        validate_routable_name(name)?;
        ensure!(
            worker.gateway == self.profile.gateway && worker.workspace == self.profile.workspace,
            "OpenShell adapter does not match the owned gateway and workspace"
        );
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command.args(["sandbox", "get", "--output", "json", name]);
        let response = probe::output(command, "owned sandbox lookup", ROUTE_LOOKUP_TIMEOUT, stop)?;
        let route: SandboxRoute =
            serde_json::from_str(&response).context("invalid OpenShell sandbox lookup response")?;
        ensure!(
            route.id == worker.binding.sandbox
                && route.name == name
                && route.workspace == worker.workspace,
            PlacementMismatch
        );
        validate_identifier(&route.phase).context("invalid OpenShell sandbox phase")?;
        Ok(route.phase)
    }

    pub(super) fn probe_owned_state(
        &self,
        name: &str,
        gateway: &str,
        workspace: &str,
        expected_id: &str,
        stop: Option<&AtomicBool>,
    ) -> Result<OwnedState> {
        validate_routable_name(name)?;
        validate_identifier(expected_id)?;
        ensure!(
            gateway == self.profile.gateway && workspace == self.profile.workspace,
            "OpenShell adapter does not match the owned gateway and workspace"
        );
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command.args(["sandbox", "get", "--output", "json", name]);
        if let Ok(response) =
            probe::output(command, "owned sandbox lookup", ROUTE_LOOKUP_TIMEOUT, stop)
        {
            let route: SandboxRoute = serde_json::from_str(&response)
                .context("invalid OpenShell sandbox lookup response")?;
            if route.id == expected_id && route.name == name && route.workspace == workspace {
                validate_identifier(&route.phase).context("invalid OpenShell sandbox phase")?;
                return Ok(OwnedState::Present { phase: route.phase });
            }
            return Ok(OwnedState::Replaced {
                actual_id: route.id,
                actual_workspace: route.workspace,
            });
        }
        // Confirm gateway reachability and verify the captured ID is absent
        // rather than treating a transient transport error as absence.
        let mut list = self.profile.command();
        list.args(["sandbox", "list", "--output", "json"]);
        let response = probe::output(
            list,
            "owned sandbox absence check",
            ROUTE_LOOKUP_TIMEOUT,
            stop,
        )?;
        let parsed: serde_json::Value =
            serde_json::from_str(&response).context("invalid OpenShell sandbox list response")?;
        let sandboxes = parsed
            .get("sandboxes")
            .and_then(serde_json::Value::as_array)
            .context("OpenShell sandbox list returned no sandboxes array")?;
        for entry in sandboxes {
            let id = entry
                .get("id")
                .or_else(|| entry.get("metadata").and_then(|m| m.get("id")))
                .and_then(serde_json::Value::as_str);
            if id == Some(expected_id) {
                let phase = entry
                    .get("phase")
                    .or_else(|| entry.get("status").and_then(|s| s.get("phase")))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("Unknown");
                validate_identifier(phase).context("invalid OpenShell sandbox phase")?;
                return Ok(OwnedState::Present {
                    phase: phase.to_owned(),
                });
            }
        }
        Ok(OwnedState::Absent)
    }

    pub(super) fn verify_fenced_lifecycle_capability(&self, subcommand: &str) -> Result<()> {
        self.check_cli_stamp()?;
        let mut command = self.profile.base_command();
        command.args(["sandbox", subcommand, "--help"]);
        let help = probe::output(
            command,
            "fenced lifecycle capability",
            ROUTE_LOOKUP_TIMEOUT,
            None,
        )?;
        let supported = help.lines().any(|line| {
            let mut columns = line.split_whitespace();
            let Some(first) = columns.next() else {
                return false;
            };
            first == "--expected-sandbox-id"
                || (first.starts_with('-')
                    && first.ends_with(',')
                    && columns.next() == Some("--expected-sandbox-id"))
        });
        ensure!(
            supported,
            "OpenShell sandbox {subcommand} lacks required option --expected-sandbox-id"
        );
        Ok(())
    }

    /// Stop an owned sandbox atomically using `--expected-sandbox-id` and wait
    /// until the gateway confirms the captured ID reached `Stopped`.
    pub(super) fn stop_owned_with_poll(
        &self,
        name: &str,
        worker: &Worker,
        timeout: Duration,
        poll: Duration,
    ) -> Result<String> {
        validate_routable_name(name)?;
        validate_identifier(&worker.binding.sandbox)?;
        ensure!(
            worker.gateway == self.profile.gateway && worker.workspace == self.profile.workspace,
            "OpenShell adapter does not match the owned gateway and workspace"
        );
        self.verify_fenced_lifecycle_capability("stop")?;
        let deadline = Instant::now() + timeout;
        let mut command = self.profile.command();
        command.args([
            "sandbox",
            "stop",
            "--expected-sandbox-id",
            &worker.binding.sandbox,
            name,
        ]);
        probe::output(command, "fenced sandbox stop", timeout, None)?;
        loop {
            match self.probe_owned_state(
                name,
                &worker.gateway,
                &worker.workspace,
                &worker.binding.sandbox,
                None,
            )? {
                OwnedState::Present { phase } if phase == "Stopped" => return Ok(phase),
                OwnedState::Present { phase } => {
                    if Instant::now() >= deadline {
                        bail!(
                            "owned OpenShell sandbox {} did not reach Stopped before timeout (last phase: {phase})",
                            worker.binding.sandbox
                        );
                    }
                }
                OwnedState::Replaced { .. } => return Err(PlacementMismatch.into()),
                OwnedState::Absent => {
                    bail!(
                        "owned OpenShell sandbox {} disappeared during stop",
                        worker.binding.sandbox
                    );
                }
            }
            thread::sleep(poll);
        }
    }

    /// Start an owned sandbox atomically using `--expected-sandbox-id` and wait
    /// until the gateway confirms the captured ID reached `Ready`.
    pub(super) fn start_owned_with_poll(
        &self,
        name: &str,
        worker: &Worker,
        timeout: Duration,
        poll: Duration,
    ) -> Result<String> {
        validate_routable_name(name)?;
        validate_identifier(&worker.binding.sandbox)?;
        ensure!(
            worker.gateway == self.profile.gateway && worker.workspace == self.profile.workspace,
            "OpenShell adapter does not match the owned gateway and workspace"
        );
        self.verify_fenced_lifecycle_capability("start")?;
        let deadline = Instant::now() + timeout;
        let mut command = self.profile.command();
        command.args([
            "sandbox",
            "start",
            "--expected-sandbox-id",
            &worker.binding.sandbox,
            name,
        ]);
        probe::output(command, "fenced sandbox start", timeout, None)?;
        loop {
            match self.probe_owned_state(
                name,
                &worker.gateway,
                &worker.workspace,
                &worker.binding.sandbox,
                None,
            )? {
                OwnedState::Present { phase } if phase == "Ready" => return Ok(phase),
                OwnedState::Present { phase } => {
                    if Instant::now() >= deadline {
                        bail!(
                            "owned OpenShell sandbox {} did not reach Ready before timeout (last phase: {phase})",
                            worker.binding.sandbox
                        );
                    }
                }
                OwnedState::Replaced { .. } => return Err(PlacementMismatch.into()),
                OwnedState::Absent => {
                    bail!(
                        "owned OpenShell sandbox {} disappeared during start",
                        worker.binding.sandbox
                    );
                }
            }
            thread::sleep(poll);
        }
    }

    /// Delete an owned sandbox atomically using `--expected-sandbox-id` and poll
    /// until the gateway confirms the captured ID is absent (never treating
    /// `Deleting` as absent).
    pub(super) fn delete_owned_with_poll(
        &self,
        name: &str,
        gateway: &str,
        workspace: &str,
        expected_id: &str,
        timeout: Duration,
        poll: Duration,
    ) -> Result<()> {
        validate_routable_name(name)?;
        validate_identifier(expected_id)?;
        ensure!(
            gateway == self.profile.gateway && workspace == self.profile.workspace,
            "OpenShell adapter does not match the owned gateway and workspace"
        );
        self.verify_fenced_lifecycle_capability("delete")?;
        let deadline = Instant::now() + timeout;
        match self.probe_owned_state(name, gateway, workspace, expected_id, None)? {
            OwnedState::Absent => return Ok(()),
            OwnedState::Replaced { .. } => return Err(PlacementMismatch.into()),
            OwnedState::Present { .. } => {}
        }
        let mut command = self.profile.command();
        command.args([
            "sandbox",
            "delete",
            "--expected-sandbox-id",
            expected_id,
            name,
        ]);
        if let Err(error) = probe::output(command, "fenced sandbox delete", timeout, None) {
            if matches!(
                self.probe_owned_state(name, gateway, workspace, expected_id, None),
                Ok(OwnedState::Absent)
            ) {
                return Ok(());
            }
            return Err(error);
        }
        loop {
            match self.probe_owned_state(name, gateway, workspace, expected_id, None)? {
                OwnedState::Absent | OwnedState::Replaced { .. } => return Ok(()),
                OwnedState::Present { phase } => {
                    if Instant::now() >= deadline {
                        return Err(DeleteTimeout {
                            phase,
                            sandbox_id: expected_id.to_owned(),
                            gateway: gateway.to_owned(),
                            workspace: workspace.to_owned(),
                        }
                        .into());
                    }
                }
            }
            thread::sleep(poll);
        }
    }

    /// The lifecycle layer resolves and confirms the owned sandbox ID before
    /// supplying its current name. The argument vector is owned by the host.
    pub fn managed_exec(
        &self,
        sandbox_name: &str,
        guest_program: &str,
        args: &[OsString],
    ) -> Result<Command> {
        self.managed_exec_with_env(sandbox_name, guest_program, args, &[])
    }

    pub(super) fn managed_exec_with_env(
        &self,
        sandbox_name: &str,
        guest_program: &str,
        args: &[OsString],
        guest_env: &[(&str, &str)],
    ) -> Result<Command> {
        validate_routable_name(sandbox_name)?;
        ensure!(
            guest_program.starts_with('/') && !guest_program.chars().any(char::is_control),
            "managed OpenShell executable must be an absolute guest path"
        );
        self.check_cli_stamp()?;
        let mut command = self.profile.command();
        command.args([
            "sandbox",
            "exec",
            "--no-tty",
            "--no-login-shell",
            "--env",
            "BASH_ENV=",
            "--env",
            "ENV=",
            "--name",
            sandbox_name,
        ]);
        for (key, value) in guest_env {
            command.args(["--env", &format!("{key}={value}")]);
        }
        command
            .args(["--", guest_program])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        Ok(command)
    }

    #[cfg(unix)]
    pub(super) fn receive_bundle(
        &self,
        worker: &Worker,
        sandbox_name: &str,
        guest_hcom: &str,
        slot: &str,
        expected: (usize, &str),
    ) -> Result<Vec<u8>> {
        use super::artifact_export::{COMMAND, validate_hash, validate_size};
        let (size, digest) = expected;
        validate_hash(slot)?;
        validate_hash(digest)?;
        validate_size(size)?;
        self.verify_owned_target(sandbox_name, worker)?;
        let command = self.managed_exec(
            sandbox_name,
            guest_hcom,
            &[
                COMMAND.into(),
                slot.into(),
                size.to_string().into(),
                digest.into(),
            ],
        )?;
        let content = probe::capture(
            command,
            "artifact export",
            Duration::from_secs(30),
            None,
            size,
        )?;
        self.verify_owned_target(sandbox_name, worker)?;
        ensure!(
            content.len() == size && hash_bytes(&content) == digest,
            "sandbox artifact bytes differ from their declaration"
        );
        Ok(content)
    }

    fn check_cli_stamp(&self) -> Result<()> {
        ensure!(
            file_stamp(&self.profile.cli)? == self.cli_stamp,
            "OpenShell executable changed after preflight"
        );
        Ok(())
    }
}

impl Profile {
    fn validate(&self) -> Result<()> {
        validate_arg_label(&self.gateway)?;
        validate_routable_name(&self.workspace)?;
        let authority = self
            .endpoint
            .strip_prefix("https://")
            .or_else(|| self.endpoint.strip_prefix("http://"))
            .context("OpenShell endpoint must use HTTPS or the qualified loopback fixture")?;
        ensure!(
            !authority.is_empty()
                && !authority
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || "/\\@?#".contains(c)),
            "OpenShell endpoint must be an authority without credentials or a URL path"
        );
        if self.endpoint.starts_with("http://") {
            ensure!(
                authority
                    .parse::<SocketAddr>()
                    .is_ok_and(|address| address.ip().is_loopback() && address.port() != 0),
                "plaintext OpenShell is limited to explicit loopback fixtures"
            );
        }
        for path in [
            &self.cli,
            &self.gateway_binary,
            &self.driver_binary,
            &self.gateway_config,
        ] {
            ensure!(
                path.is_absolute() && path.is_file(),
                "OpenShell runtime path must name an absolute regular file: {}",
                path.display()
            );
        }
        for path in [&self.config_root, &self.state_root] {
            ensure!(
                path.is_absolute() && path.is_dir(),
                "OpenShell CLI root must be an absolute directory: {}",
                path.display()
            );
        }
        Ok(())
    }

    fn base_command(&self) -> Command {
        let mut command = Command::new(&self.cli);
        command
            .env_clear()
            .env("XDG_CONFIG_HOME", &self.config_root)
            .env("XDG_CONFIG_DIRS", &self.config_root)
            .env("XDG_STATE_HOME", &self.state_root)
            .env("XDG_CACHE_HOME", &self.state_root)
            .env("OPENSHELL_TELEMETRY_ENABLED", "false")
            .env("LANG", "C")
            .current_dir(&self.state_root);
        command
    }

    fn command(&self) -> Command {
        let mut command = self.base_command();
        command.args([
            "--gateway",
            &self.gateway,
            "--gateway-endpoint",
            &self.endpoint,
            "--workspace",
            &self.workspace,
            "--color",
            "never",
        ]);
        command
    }
}

pub(super) fn validate_arg_label(label: &str) -> Result<()> {
    validate_identifier(label)?;
    ensure!(
        label.as_bytes()[0].is_ascii_alphanumeric(),
        "invalid OpenShell argument name"
    );
    Ok(())
}

pub(super) fn validate_routable_name(name: &str) -> Result<()> {
    let is_alnum = |byte: &u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let bytes = name.as_bytes();
    ensure!(
        bytes.len() <= 19
            && bytes.first().is_some_and(is_alnum)
            && bytes.last().is_some_and(is_alnum)
            && bytes.iter().all(|b| is_alnum(b) || *b == b'-'),
        "invalid OpenShell routable name"
    );
    Ok(())
}

#[derive(PartialEq, Eq)]
struct FileStamp {
    identity: u64,
    len: u64,
    modified: std::time::SystemTime,
}

fn file_stamp(path: &Path) -> Result<FileStamp> {
    let metadata = fs::metadata(path)?;
    let identity = crate::sys::fs::file_id(path);
    ensure!(
        metadata.is_file() && identity != 0,
        "could not identify OpenShell executable"
    );
    Ok(FileStamp {
        identity,
        len: metadata.len(),
        modified: metadata.modified()?,
    })
}

fn hash_file(path: &Path) -> Result<String> {
    let mut sha = Sha256::new();
    let mut file = File::open(path)?;
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        sha.update(&buffer[..count]);
    }
    Ok(sha
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

pub(super) fn hash_bytes(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn read_config(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= 1024 * 1024,
        "OpenShell gateway configuration exceeds 1 MiB"
    );
    Ok(bytes)
}

#[derive(Deserialize)]
struct GatewayConfigFile {
    openshell: GatewayConfig,
}

#[derive(Deserialize)]
struct GatewayConfig {
    gateway: GatewaySelection,
    drivers: VmDrivers,
}

#[derive(Deserialize)]
struct GatewaySelection {
    compute_driver: String,
    #[serde(default)]
    disable_tls: bool,
}

#[derive(Deserialize)]
struct VmDrivers {
    vm: VmAllocation,
}

fn vm_allocation(bytes: &[u8], endpoint: &str) -> Result<VmAllocation> {
    let config: GatewayConfigFile = toml::from_str(std::str::from_utf8(bytes)?).map_err(|_| {
        anyhow::anyhow!("OpenShell gateway configuration must pin a VM driver and allocation")
    })?;
    ensure!(
        config.openshell.gateway.compute_driver == "vm",
        "OpenShell gateway configuration selects a different driver"
    );
    ensure!(
        config.openshell.gateway.disable_tls == endpoint.starts_with("http://"),
        "OpenShell gateway transport differs from its configuration"
    );
    let vm = config.openshell.drivers.vm;
    ensure!(
        vm.vcpus > 0 && vm.mem_mib > 0,
        "OpenShell gateway VM allocation must be positive"
    );
    Ok(vm)
}

#[cfg(test)]
mod tests;
