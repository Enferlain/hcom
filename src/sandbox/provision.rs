//! Coordinate an opt-in launch. Retain the host's immutable input and each
//! attempt's placement before sending work across the OpenShell boundary.

use std::{
    ffi::OsString,
    fs::OpenOptions,
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::{
    db::HcomDb,
    messages::{MessageEnvelope, MessageIntent},
    shared::SenderIdentity,
};

use super::{
    bridge::GuestManifest,
    controller::{self, BridgePlan, RunState},
    directory::{Access, HostIdentity, Placement, Worker},
    guest_launch::{self, Task},
    launch_profile::LaunchProfile,
    openshell::{Adapter, Profile, Qualification, hash_bytes, probe::capture_provision},
    outgoing,
    source_snapshot::PreparedSource,
    store::Store,
};

const SMALL_FILE: usize = 256 * 1024;
const GUEST_HCOM: &str = "/usr/local/bin/hcom";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Runtime {
    profile: Profile,
    qualification: Qualification,
}

pub(crate) struct Request<'a> {
    pub profile_name: &'a str,
    pub source: &'a Path,
    pub selection: Option<&'a str>,
    pub team: Option<&'a str>,
    pub alias: Option<&'a str>,
    pub count: usize,
    pub tool_args: Vec<String>,
    pub initial_prompt: Option<&'a str>,
    pub system_prompt: Option<String>,
    pub caller: Option<&'a str>,
}

#[derive(Serialize)]
pub(crate) struct Batch {
    team: String,
    retained_run: PathBuf,
    handles: Vec<Attempt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    controller_capability_file: Option<PathBuf>,
}

impl Batch {
    pub(crate) fn report(&self, as_json: bool) -> Result<i32> {
        if as_json {
            println!("{}", serde_json::to_string(self)?);
        } else {
            println!(
                "OpenShell team {} retained at {}",
                self.team,
                self.retained_run.display()
            );
            if let Some(path) = &self.controller_capability_file {
                println!("Controller capability kept at {}", path.display());
            }
            for handle in &self.handles {
                match &handle.error {
                    Some(error) => println!(
                        "{} failed at {}: {error}",
                        handle.sandbox_name, handle.stage
                    ),
                    None => println!(
                        "{} ready in {}",
                        handle.worker.as_deref().unwrap_or(&handle.sandbox_name),
                        handle.sandbox_id.as_deref().unwrap_or("unknown")
                    ),
                }
            }
        }
        Ok(i32::from(
            self.handles.iter().any(|attempt| attempt.error.is_some()),
        ))
    }
}

#[derive(Serialize)]
struct Attempt {
    sandbox_name: String,
    launch_nonce: String,
    gateway: String,
    workspace: String,
    sandbox_id: Option<String>,
    worker: Option<String>,
    generation: Option<String>,
    request_event: Option<i64>,
    stage: &'static str,
    error: Option<String>,
}

pub(crate) fn launch(profile: LaunchProfile, request: Request<'_>) -> Result<Batch> {
    let runtime_file = profile
        .runtime
        .as_ref()
        .context("sandbox profile requires a qualified runtime file")?;
    let runtime: Runtime =
        read_json(runtime_file, SMALL_FILE).context("read qualified OpenShell runtime")?;
    ensure!(
        runtime.profile.cli == profile.openshell
            && runtime.profile.gateway == profile.gateway
            && runtime.profile.workspace == profile.workspace,
        "sandbox runtime differs from selected executable, gateway, or workspace",
    );
    let vm = runtime.qualification.fingerprint.vm;
    ensure!(
        vm.vcpus <= profile.vm.vcpus && vm.mem_mib <= profile.vm.mem_mib,
        "qualified OpenShell VM allocation exceeds profile ceilings"
    );
    let adapter = Adapter::preflight(runtime.profile.clone(), &runtime.qualification)?;
    adapter.verify_launch_capabilities()?;
    adapter.verify_launch_provider(&profile)?;
    let mut args = profile.guest_args.clone();
    args.extend(request.tool_args.iter().cloned());
    let task = Task {
        guest_tool: profile.guest_tool,
        args,
        system_prompt: request.system_prompt.clone(),
        timeout_seconds: profile.provision_timeout_secs,
    };
    guest_launch::validate_task(&task)?;
    let alias = request.alias.unwrap_or(profile.guest_tool.tool().as_str());
    super::directory::validate_worker_alias(alias)?;
    let db = HcomDb::open()?;
    let launch_context = crate::shared::HcomContext::from_os();
    let sender = if request.caller.is_some()
        || launch_context.process_id.is_some()
        || launch_context.is_inside_ai_tool()
    {
        Some(crate::identity::resolve_identity(
            &db,
            request.caller,
            None,
            None,
            launch_context.process_id.as_deref(),
            launch_context.codex_thread_id.as_deref(),
        )?)
    } else {
        None
    };
    let host = sender
        .as_ref()
        .map(|sender| HostIdentity::capture(&db, sender))
        .transpose()?;
    ensure!(
        request.initial_prompt.is_none() || host.is_some(),
        "sandbox initial prompts require a registered local hcom requester"
    );
    if let Some(prompt) = request.initial_prompt {
        outgoing::wire_text(prompt)?;
    }
    let store = Store::initialize(&db)?;
    let root = crate::paths::hcom_dir().join("sandbox-runs");
    crate::paths::ensure_private_directory(&root)?;
    let retained_run = tempfile::Builder::new()
        .prefix("launch-")
        .tempdir_in(&root)?
        .keep();
    let max_base_bytes =
        super::protocol::resolve_base_bundle_limit_bytes(profile.max_base_bundle_mib)?;
    let source = PreparedSource::prepare_with_limit(
        request.source,
        request.selection,
        &retained_run,
        max_base_bytes,
    )?;
    let policy =
        read_file(&profile.policy, SMALL_FILE).context("read selected OpenShell policy")?;
    let policy_path = retained_run.join("policy.yaml");
    create_private(&policy_path, &policy)?;

    let new_team = if request.team.is_none() {
        Some(store.create_team(host.as_ref())?)
    } else {
        None
    };
    let team = request
        .team
        .or(new_team.as_ref().map(|team| team.id.as_str()))
        .context("missing team")?;
    let external = new_team
        .as_ref()
        .and_then(|team| team.external_controller.as_ref());
    let access = match (host.as_ref(), external) {
        (Some(host), _) => Access::Host(host),
        (None, Some(capability)) => Access::Controller(capability),
        _ => anyhow::bail!("joining a sandbox team requires an authorized local hcom requester"),
    };
    store.check_launch_access(team, access)?;
    let controller_capability_file = external
        .map(|capability| -> Result<_> {
            let path = retained_run.join("controller-capability");
            create_private(&path, capability.token.as_bytes())?;
            Ok(path)
        })
        .transpose()?;
    create_private(
        &retained_run.join("run.json"),
        &serde_json::to_vec_pretty(&serde_json::json!({
            "team": team, "profile": request.profile_name, "image": profile.image,
            "gateway": profile.gateway, "workspace": profile.workspace, "policy_sha256": hash_bytes(&policy),
            "providers": profile.providers, "provider_route": profile.provider_route,
            "guest_tool": profile.guest_tool,
            "qualification": runtime.qualification, "source": source.provenance,
        }))?,
    )?;

    let mut batch = Batch {
        team: team.to_owned(),
        retained_run,
        handles: Vec::new(),
        controller_capability_file,
    };
    for _ in 0..request.count {
        let nonce = Uuid::new_v4().simple().to_string();
        let sandbox_name = format!("hcom-{}", &nonce[..14]);
        let worker_dir = batch.retained_run.join(&sandbox_name);
        crate::paths::ensure_private_directory(&worker_dir)?;
        let mut attempt = Attempt {
            sandbox_name,
            launch_nonce: nonce.clone(),
            gateway: profile.gateway.clone(),
            workspace: profile.workspace.clone(),
            sandbox_id: None,
            worker: None,
            generation: None,
            request_event: None,
            stage: "create",
            error: None,
        };
        let mut owned_worker = None;
        let result = provision_worker(
            Provision {
                adapter: &adapter,
                profile: &profile,
                runtime: &runtime,
                task: &task,
                request: &request,
                source: &source,
                policy: &policy_path,
                db: &db,
                store: &store,
                access,
                team,
                sender: sender.as_ref(),
                alias,
                worker_dir: &worker_dir,
                nonce: &nonce,
            },
            &mut attempt,
            &mut owned_worker,
        );
        if let Err(error) = result {
            if let Some(worker) = owned_worker {
                store
                    .set_run_work(&worker.binding.worker.generation, RunState::Unknown, false)
                    .context("record incomplete sandbox launch")?;
            }
            attempt.error = Some(format!("{error:#}"));
        }
        replace_attempt(&worker_dir, &attempt)?;
        batch.handles.push(attempt);
    }
    Ok(batch)
}

struct Provision<'a, 'db> {
    adapter: &'a Adapter,
    profile: &'a LaunchProfile,
    runtime: &'a Runtime,
    task: &'a Task,
    request: &'a Request<'a>,
    source: &'a PreparedSource,
    policy: &'a Path,
    db: &'db HcomDb,
    store: &'a Store<'db>,
    access: Access<'a>,
    team: &'a str,
    sender: Option<&'a SenderIdentity>,
    alias: &'a str,
    worker_dir: &'a Path,
    nonce: &'a str,
}

fn provision_worker(
    p: Provision<'_, '_>,
    attempt: &mut Attempt,
    owned_worker: &mut Option<Worker>,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(p.task.timeout_seconds);
    replace_attempt(p.worker_dir, attempt)?;
    let target = p.adapter.create_scratch(
        p.profile,
        &attempt.sandbox_name,
        p.nonce,
        p.policy,
        deadline,
    );
    let route = match target {
        Ok(route) => route,
        Err(error) => {
            if let Ok(route) = p.adapter.find_created(&attempt.sandbox_name, p.nonce) {
                attempt.sandbox_id = Some(route.id);
            }
            return Err(error);
        }
    };
    attempt.sandbox_id = Some(route.id.clone());
    attempt.stage = "effective network policy";
    replace_attempt(p.worker_dir, attempt)?;
    p.adapter
        .verify_launch_policy(&route, p.nonce, p.profile.provider_route.as_ref())?;
    attempt.stage = "guest identity";
    replace_attempt(p.worker_dir, attempt)?;
    let exec = |operation: &str, args: &[&str], extra_env: &[(&str, &str)]| {
        p.adapter.confirm_created(&route, p.nonce)?;
        let args = args.iter().map(OsString::from).collect::<Vec<_>>();
        let mut env = vec![("HCOM_DIR", guest_launch::ROOT)];
        env.extend_from_slice(extra_env);
        let command = p
            .adapter
            .managed_exec_with_env(&route.name, GUEST_HCOM, &args, &env)?;
        let bytes = capture_provision(
            command,
            operation,
            remaining(deadline)?,
            &p.worker_dir.join(format!("{operation}.stderr")),
        )?;
        p.adapter.confirm_created(&route, p.nonce)?;
        Ok::<_, anyhow::Error>(bytes)
    };
    let identity: guest_launch::Identity = serde_json::from_slice(&exec(
        "guest-identity",
        &[guest_launch::COMMAND, "identity"],
        &[],
    )?)
    .context("invalid guest identity response")?;
    let worker = p.store.reserve_worker(
        p.team,
        p.access,
        p.alias,
        p.profile.guest_tool.tool(),
        Placement {
            gateway: &p.profile.gateway,
            workspace: &route.workspace,
            sandbox: &route.id,
            incarnation: &identity.incarnation,
        },
    )?;
    *owned_worker = Some(worker.clone());
    let generation = &worker.binding.worker.generation;
    attempt.worker = Some(worker.binding.worker.worker.clone());
    attempt.generation = Some(generation.clone());
    attempt.stage = "stage source and assignment";
    replace_attempt(p.worker_dir, attempt)?;
    p.store
        .set_run_work(generation, RunState::Provisioning, false)?;
    let initial_request = if let Some(prompt) = p.request.initial_prompt {
        let envelope = MessageEnvelope {
            intent: Some(MessageIntent::Request),
            thread: Some(format!("launch-{generation}")),
            ..Default::default()
        };
        let queued = outgoing::queue_assignment(
            p.db,
            p.sender.context("missing sandbox requester")?,
            &worker,
            prompt,
            &envelope,
            true,
            None,
        )?;
        attempt.request_event = Some(queued.event_id);
        Some(
            queued
                .initial_request
                .context("initial sandbox assignment is missing")?,
        )
    } else {
        None
    };
    replace_attempt(p.worker_dir, attempt)?;
    let startup_key = rand::random::<[u8; 32]>();
    let manifest = GuestManifest {
        binding: worker.binding.clone(),
        database: Path::new(guest_launch::ROOT).join("hcom.db"),
        local_worker: Some(identity.local_worker),
        initial_request,
        startup_key: Some(startup_key),
    };
    let private = tempfile::tempdir_in(p.worker_dir)?;
    let launch_manifest = private.path().join("manifest.json");
    create_private(&launch_manifest, &serde_json::to_vec(&manifest)?)?;
    let task_file = private.path().join("task.json");
    create_private(&task_file, &serde_json::to_vec(p.task)?)?;
    for (local, remote) in [
        (&p.source.bundle, guest_launch::BUNDLE),
        (&launch_manifest, guest_launch::MANIFEST),
        (&task_file, guest_launch::TASK),
    ] {
        p.adapter
            .upload_for_launch(&route, p.nonce, local, remote, deadline)?;
    }
    exec("guest-manifest", &[guest_launch::COMMAND, "seal"], &[])?;
    let max_base_arg =
        p.source
            .provenance
            .base_bytes
            .max(super::protocol::resolve_base_bundle_limit_bytes(
                p.profile.max_base_bundle_mib,
            )?);
    let max_base_arg = max_base_arg.to_string();
    exec(
        "guest-source",
        &[
            super::source_snapshot::GUEST_COMMAND,
            guest_launch::BUNDLE,
            &p.source.provenance.base_commit,
            &p.source.provenance.base_sha256,
            guest_launch::CHECKOUT,
            &max_base_arg,
        ],
        &[],
    )?;
    p.store.register_bridge(
        &worker,
        &BridgePlan {
            profile: p.runtime.profile.clone(),
            qualification: p.runtime.qualification.clone(),
            sandbox_name: route.name.clone(),
            guest_hcom: GUEST_HCOM.into(),
            guest_manifest: guest_launch::MANIFEST.into(),
            startup_key,
        },
        &p.source.snapshot,
    )?;
    attempt.stage = "guest PTY readiness";
    replace_attempt(p.worker_dir, attempt)?;
    p.store.set_run_work(generation, RunState::Running, false)?;
    controller::ensure_after_launch(p.store)?;
    // The guest launches a PTY even though the provisioning exec has no TTY.
    let result: serde_json::Value = serde_json::from_slice(&exec(
        "guest-pty",
        &[guest_launch::COMMAND, "launch"],
        &[("TERM", "xterm-256color")],
    )?)?;
    ensure!(
        result["ready"] == true,
        "guest worker PTY did not report readiness"
    );
    attempt.stage = "ready";
    Ok(())
}

pub(super) fn remaining(deadline: Instant) -> Result<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    ensure!(!left.is_zero(), "sandbox provisioning deadline elapsed");
    Ok(left)
}

pub(super) fn read_json<T: DeserializeOwned>(path: &Path, limit: usize) -> Result<T> {
    serde_json::from_slice(&read_file(path, limit)?).map_err(|error| {
        anyhow::anyhow!(
            "invalid sandbox JSON at line {}, column {}",
            error.line(),
            error.column()
        )
    })
}

fn read_file(path: &Path, limit: usize) -> Result<Vec<u8>> {
    ensure!(
        path.is_absolute(),
        "sandbox input file path must be absolute"
    );
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)?;
    ensure!(
        file.metadata()?.is_file(),
        "sandbox input must be a regular file"
    );
    let mut bytes = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= limit, "sandbox input file exceeds its limit");
    Ok(bytes)
}

fn create_private(path: &Path, data: &[u8]) -> Result<()> {
    crate::sys::fs::create_private_new(path)?.write_all(data)?;
    Ok(())
}

fn replace_attempt(directory: &Path, attempt: &Attempt) -> Result<()> {
    let mut file = tempfile::NamedTempFile::new_in(directory)?;
    serde_json::to_writer_pretty(&mut file, attempt)?;
    file.as_file().sync_all()?;
    file.persist(directory.join("attempt.json"))?;
    Ok(())
}
