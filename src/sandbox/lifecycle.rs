//! Host-only OpenShell worker lifecycle and retained-run cleanup.
//!
//! All mutating operations bind the captured gateway, workspace, immutable
//! sandbox ID, and worker generation rather than relying on reusable display
//! names or local PIDs.

use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, params};
use serde::Serialize;

use crate::db::HcomDb;
use crate::shared::time::now_epoch_i64;

use super::directory::Worker;

#[cfg(unix)]
use super::{
    controller::{self, BridgePlan, load_status_route},
    openshell::{Adapter, OwnedState, PlacementMismatch, Profile, Qualification},
    store::Store,
};

pub(crate) const DEFAULT_LIFECYCLE_TIMEOUT: Duration = Duration::from_secs(60);
pub(crate) const DEFAULT_DELETE_TIMEOUT: Duration = Duration::from_secs(60);
#[cfg(unix)]
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct PendingRequest {
    pub request_event: i64,
    pub thread: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct UnresolvedSummary {
    pub pending_requests: Vec<PendingRequest>,
    pub unresolved_artifacts: Vec<PendingRequest>,
    pub pending_outbox_messages: i64,
}

impl UnresolvedSummary {
    pub(crate) fn is_empty(&self) -> bool {
        self.pending_requests.is_empty()
            && self.unresolved_artifacts.is_empty()
            && self.pending_outbox_messages == 0
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct StopOutcome {
    pub worker: String,
    pub generation: String,
    pub gateway: String,
    pub workspace: String,
    pub sandbox_id: String,
    pub gateway_phase: String,
    pub run_state: &'static str,
    pub pending_requests: Vec<PendingRequest>,
}

#[derive(Debug, Serialize)]
pub(crate) struct ResumeOutcome {
    pub worker: String,
    pub generation: String,
    pub gateway: String,
    pub workspace: String,
    pub sandbox_id: String,
    pub gateway_phase: String,
    pub action: &'static str,
    pub controller_ready: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct CleanupOutcome {
    pub target: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<String>,
    pub gateway: String,
    pub workspace: String,
    pub sandbox_id: String,
    pub absent: bool,
    pub discarded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lost: Option<UnresolvedSummary>,
    pub retained_reports: i64,
    pub retained_artifacts: i64,
}

/// Stop an owned OpenShell worker through its captured gateway, workspace,
/// immutable sandbox ID, and worker generation. Never signals local PIDs and
/// preserves run metadata, reports, and verified artifacts.
pub(crate) fn stop_worker(db: &HcomDb, name: &str) -> Result<StopOutcome> {
    #[cfg(unix)]
    {
        stop_worker_with_timing(db, name, DEFAULT_LIFECYCLE_TIMEOUT, DEFAULT_POLL_INTERVAL)
    }
    #[cfg(not(unix))]
    {
        let _ = (db, name);
        bail!("OpenShell worker lifecycle requires a Unix host")
    }
}

#[cfg(unix)]
fn stop_worker_with_timing(
    db: &HcomDb,
    name: &str,
    timeout: Duration,
    poll: Duration,
) -> Result<StopOutcome> {
    let _store = Store::initialize(db)?;
    let (worker, plan) = load_status_route(db.conn(), name)?;
    let adapter = Adapter::preflight(plan.profile.clone(), &plan.qualification)?;
    let phase = adapter.stop_owned_with_poll(&plan.sandbox_name, &worker, timeout, poll)?;

    let pending_requests = db.with_immediate_transaction(|tx| {
        ensure!(
            load_status_route(tx, name)? == (worker.clone(), plan),
            "OpenShell worker placement changed during stop"
        );
        // Preserve artifact_pending atomically without overwriting concurrent updates.
        tx.execute(
            "INSERT INTO sandbox_controller_work VALUES (?1, 'stopped', 0)
             ON CONFLICT (run_key) DO UPDATE SET state = 'stopped'",
            [&worker.binding.worker.generation],
        )?;
        query_pending_requests(tx, &serde_json::to_string(&worker.binding)?)
    })?;

    Ok(StopOutcome {
        worker: worker.binding.worker.worker,
        generation: worker.binding.worker.generation,
        gateway: worker.gateway,
        workspace: worker.workspace,
        sandbox_id: worker.binding.sandbox,
        gateway_phase: phase,
        run_state: "stopped",
        pending_requests,
    })
}

/// Reconnect to an owned OpenShell worker without launching a second worker
/// process, or reject unsupported restoration explicitly.
pub(crate) fn resume_worker(
    db: &HcomDb,
    name: &str,
    extra_args: &[String],
) -> Result<ResumeOutcome> {
    #[cfg(target_os = "linux")]
    {
        resume_worker_with_timing(
            db,
            name,
            extra_args,
            DEFAULT_LIFECYCLE_TIMEOUT,
            DEFAULT_POLL_INTERVAL,
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (db, name, extra_args);
        bail!("OpenShell worker resume requires a Linux host")
    }
}

#[cfg(target_os = "linux")]
fn resume_worker_with_timing(
    db: &HcomDb,
    name: &str,
    extra_args: &[String],
    timeout: Duration,
    poll: Duration,
) -> Result<ResumeOutcome> {
    resume_worker_inner(db, name, extra_args, timeout, poll, |store| {
        controller::ensure_after_launch(store).map(|_| ())
    })
}

#[cfg(target_os = "linux")]
fn resume_worker_inner(
    db: &HcomDb,
    name: &str,
    extra_args: &[String],
    timeout: Duration,
    poll: Duration,
    ensure_controller: impl FnOnce(&Store<'_>) -> Result<()>,
) -> Result<ResumeOutcome> {
    ensure!(
        extra_args.is_empty(),
        "OpenShell sandbox resume does not accept additional launch arguments"
    );
    let store = Store::initialize(db)?;
    let (worker, plan) = load_status_route(db.conn(), name)?;
    let deleting: bool = db.conn().query_row(
        "SELECT EXISTS(SELECT 1 FROM sandbox_cleanup_fences WHERE generation = ?)",
        [&worker.binding.worker.generation],
        |row| row.get(0),
    )?;
    ensure!(
        !deleting,
        "cannot resume OpenShell worker '{name}' while cleanup is in progress"
    );
    let adapter = Adapter::preflight(plan.profile.clone(), &plan.qualification)?;

    let phase = match adapter.probe_owned_state(
        &plan.sandbox_name,
        &worker.gateway,
        &worker.workspace,
        &worker.binding.sandbox,
        None,
    )? {
        OwnedState::Replaced { .. } => return Err(PlacementMismatch.into()),
        OwnedState::Absent => bail!(
            "owned OpenShell sandbox {} is absent; restoring a deleted sandbox is unsupported",
            worker.binding.sandbox
        ),
        OwnedState::Present { phase } if phase == "Ready" => phase,
        OwnedState::Present { phase } if phase == "Stopped" => {
            adapter.start_owned_with_poll(&plan.sandbox_name, &worker, timeout, poll)?
        }
        OwnedState::Present { phase } => {
            bail!(
                "cannot resume OpenShell sandbox {} in phase {phase}",
                worker.binding.sandbox
            );
        }
    };

    let alive = probe_guest_worker_alive(&adapter, &worker, &plan)?;
    ensure!(
        alive,
        "owned OpenShell sandbox {} is Ready, but its guest worker process is not running; restoring a stopped guest session is unsupported",
        worker.binding.sandbox
    );

    db.with_immediate_transaction(|tx| {
        ensure!(
            load_status_route(tx, name)? == (worker.clone(), plan),
            "OpenShell worker placement changed during resume"
        );
        let deleting: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sandbox_cleanup_fences WHERE generation = ?)",
            [&worker.binding.worker.generation],
            |row| row.get(0),
        )?;
        ensure!(
            !deleting,
            "cannot resume OpenShell worker '{name}' while cleanup is in progress"
        );
        tx.execute(
            "INSERT INTO sandbox_controller_work VALUES (?1, 'running', 0)
             ON CONFLICT (run_key) DO UPDATE SET state = 'running'",
            [&worker.binding.worker.generation],
        )?;
        Ok(())
    })?;
    ensure_controller(&store)?;

    Ok(ResumeOutcome {
        worker: worker.binding.worker.worker,
        generation: worker.binding.worker.generation,
        gateway: worker.gateway,
        workspace: worker.workspace,
        sandbox_id: worker.binding.sandbox,
        gateway_phase: phase,
        action: "reconnected",
        controller_ready: true,
    })
}

#[cfg(target_os = "linux")]
fn probe_guest_worker_alive(adapter: &Adapter, worker: &Worker, plan: &BridgePlan) -> Result<bool> {
    adapter.verify_owned_target(&plan.sandbox_name, worker)?;
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let args = [
        super::guest_launch::COMMAND.into(),
        "probe".into(),
        nonce.as_str().into(),
    ];
    let command = adapter.managed_exec_with_env(
        &plan.sandbox_name,
        &plan.guest_hcom,
        &args,
        &[("HCOM_DIR", super::guest_launch::ROOT)],
    )?;
    let bytes = super::openshell::probe::capture(
        command,
        "sandbox guest probe",
        Duration::from_secs(15),
        None,
        4096 + 32,
    )
    .context("guest worker liveness probe failed in the owned sandbox")?;
    let probe =
        super::guest_launch::decode_probe(&bytes, &plan.startup_key, &nonce, &worker.binding)?;
    Ok(probe.alive)
}

/// Inspect unresolved host-side work for an owned worker generation.
fn inspect_unresolved_route(conn: &Connection, route: &str, now: i64) -> Result<UnresolvedSummary> {
    let pending_requests = query_pending_requests(conn, route)?;
    let unresolved_artifacts = query_unresolved_artifacts(conn, route)?;
    let pending_outbox_messages: i64 = conn.query_row(
        "SELECT count(*) FROM sandbox_outbox
         WHERE route = ?1 AND accepted = 0 AND expires_at > ?2",
        params![route, now],
        |row| row.get(0),
    )?;
    Ok(UnresolvedSummary {
        pending_requests,
        unresolved_artifacts,
        pending_outbox_messages,
    })
}

fn query_pending_requests(conn: &Connection, route: &str) -> Result<Vec<PendingRequest>> {
    let mut stmt = conn.prepare(
        "SELECT r.request_event, r.thread
         FROM sandbox_result_requests r
         WHERE r.route = ?1
           AND r.final_event IS NULL
           AND NOT EXISTS (
               SELECT 1 FROM sandbox_outbox o
               WHERE o.route = r.route AND o.event_id = r.request_event AND o.rejected = 1
           )
         ORDER BY r.request_event",
    )?;
    let rows = stmt
        .query_map([route], |row| {
            Ok(PendingRequest {
                request_event: row.get(0)?,
                thread: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn query_unresolved_artifacts(conn: &Connection, route: &str) -> Result<Vec<PendingRequest>> {
    let mut stmt = conn.prepare(
        "SELECT r.request_event, r.thread
         FROM sandbox_result_artifacts a
         JOIN sandbox_result_requests r ON r.route = a.route AND r.request = a.request
         WHERE a.route = ?1
           AND a.required = 1
           AND NOT EXISTS (
               SELECT 1 FROM sandbox_verified_bundles v
               WHERE v.request = a.request AND v.route = a.route AND v.id = a.transfer_id
           )
           AND (r.final_event IS NULL OR r.outcome = 'completed')
           AND NOT EXISTS (
               SELECT 1 FROM sandbox_outbox o
               WHERE o.route = a.route AND o.event_id = r.request_event AND o.rejected = 1
           )
         ORDER BY r.request_event",
    )?;
    let rows = stmt
        .query_map([route], |row| {
            Ok(PendingRequest {
                request_event: row.get(0)?,
                thread: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn count_retained_outputs(conn: &Connection, route: &str) -> Result<(i64, i64)> {
    let reports: i64 = conn.query_row(
        "SELECT count(*) FROM sandbox_result_requests
         WHERE route = ?1 AND final_event IS NOT NULL",
        [route],
        |row| row.get(0),
    )?;
    let artifacts: i64 = conn.query_row(
        "SELECT count(*) FROM sandbox_verified_bundles WHERE route = ?1",
        [route],
        |row| row.get(0),
    )?;
    Ok((reports, artifacts))
}

/// Clean up an owned OpenShell worker sandbox by captured ID with bounded
/// asynchronous deletion polling. Blocks automatic cleanup when unresolved
/// requests, required artifacts, or pending outbox traffic exist unless
/// `discard` is explicitly requested (in which case the exact loss is reported).
pub(crate) fn cleanup_worker(
    db: &HcomDb,
    name: &str,
    discard: bool,
    timeout: Duration,
) -> Result<CleanupOutcome> {
    #[cfg(unix)]
    {
        cleanup_worker_with_timing(db, name, discard, timeout, DEFAULT_POLL_INTERVAL)
    }
    #[cfg(not(unix))]
    {
        let _ = (db, name, discard, timeout);
        bail!("OpenShell worker cleanup requires a Unix host")
    }
}

#[cfg(unix)]
fn cleanup_worker_with_timing(
    db: &HcomDb,
    name: &str,
    discard: bool,
    timeout: Duration,
    poll: Duration,
) -> Result<CleanupOutcome> {
    let _store = Store::initialize(db)?;
    let (worker, plan) = load_status_route(db.conn(), name)?;
    let route = serde_json::to_string(&worker.binding)?;
    let adapter = Adapter::preflight(plan.profile.clone(), &plan.qualification)?;

    // Transactionally check unresolved work and fence new admission BEFORE
    // issuing irreversible deletion. Once fenced, directory::check_route
    // rejects new assignments, sends, and bridge attaches for this generation.
    db.with_immediate_transaction(|tx| {
        let (cur_worker, cur_plan) = load_status_route(tx, name)?;
        ensure!(
            cur_worker == worker && cur_plan == plan,
            "OpenShell worker placement changed before cleanup"
        );
        let unresolved = inspect_unresolved_route(tx, &route, now_epoch_i64())?;
        if !discard && !unresolved.is_empty() {
            bail!(
                "cannot clean up OpenShell worker '{name}' with unresolved data (pending_requests={}, unresolved_artifacts={}, pending_outbox={}); collect/finish work first or pass --discard to force destructive cleanup",
                unresolved.pending_requests.len(),
                unresolved.unresolved_artifacts.len(),
                unresolved.pending_outbox_messages
            );
        }
        tx.execute(
            "INSERT OR IGNORE INTO sandbox_cleanup_fences VALUES (?)",
            [&worker.binding.worker.generation],
        )?;
        tx.execute(
            "INSERT INTO sandbox_controller_work VALUES (?1, 'stopped', 0)
             ON CONFLICT (run_key) DO UPDATE SET state = 'stopped'",
            [&worker.binding.worker.generation],
        )?;
        Ok(())
    })?;

    adapter.delete_owned_with_poll(
        &plan.sandbox_name,
        &worker.gateway,
        &worker.workspace,
        &worker.binding.sandbox,
        timeout,
        poll,
    )?;

    // Deletion is confirmed absent. Re-check unresolved state and retire
    // atomically in one transaction; reports and verified artifacts stay
    // intact in hcom.db.
    let (lost, retained_reports, retained_artifacts) = db.with_immediate_transaction(|tx| {
        let final_unresolved = inspect_unresolved_route(tx, &route, now_epoch_i64())?;
        if !discard && !final_unresolved.is_empty() {
            bail!(
                "unresolved data remained during cleanup of '{name}'; pass --discard to retire with loss"
            );
        }
        super::directory::retire_worker_row(tx, &worker.binding)?;
        let (retained_reports, retained_artifacts) = count_retained_outputs(tx, &route)?;
        let lost = if discard && !final_unresolved.is_empty() {
            Some(final_unresolved)
        } else {
            None
        };
        Ok((lost, retained_reports, retained_artifacts))
    })?;

    Ok(CleanupOutcome {
        target: worker.binding.worker.worker,
        generation: Some(worker.binding.worker.generation),
        gateway: worker.gateway,
        workspace: worker.workspace,
        sandbox_id: worker.binding.sandbox,
        absent: true,
        discarded: discard,
        lost,
        retained_reports,
        retained_artifacts,
    })
}

/// Clean up a partially-provisioned attempt from its retained `attempt.json`
/// and qualified runtime JSON file when launch failed before route registration.
#[cfg(unix)]
pub(crate) fn cleanup_attempt(
    attempt_path: &std::path::Path,
    runtime_path: &std::path::Path,
    timeout: Duration,
) -> Result<CleanupOutcome> {
    cleanup_attempt_with_timing(attempt_path, runtime_path, timeout, DEFAULT_POLL_INTERVAL)
}

#[cfg(unix)]
fn cleanup_attempt_with_timing(
    attempt_path: &std::path::Path,
    runtime_path: &std::path::Path,
    timeout: Duration,
    poll: Duration,
) -> Result<CleanupOutcome> {
    #[derive(serde::Deserialize)]
    struct RetainedAttempt {
        sandbox_name: String,
        gateway: String,
        workspace: String,
        sandbox_id: Option<String>,
        worker: Option<String>,
        generation: Option<String>,
    }
    #[derive(serde::Deserialize)]
    struct RuntimeFile {
        profile: Profile,
        qualification: Qualification,
    }

    let attempt: RetainedAttempt =
        serde_json::from_slice(&std::fs::read(attempt_path).context("read attempt.json")?)
            .context("invalid retained attempt JSON")?;
    let sandbox_id = attempt
        .sandbox_id
        .context("retained attempt has no captured sandbox_id to clean up")?;
    let runtime: RuntimeFile =
        serde_json::from_slice(&std::fs::read(runtime_path).context("read runtime JSON")?)
            .context("invalid qualified runtime JSON")?;
    ensure!(
        runtime.profile.gateway == attempt.gateway
            && runtime.profile.workspace == attempt.workspace,
        "qualified runtime does not match the retained attempt gateway and workspace"
    );
    let adapter = Adapter::preflight(runtime.profile, &runtime.qualification)?;
    adapter.delete_owned_with_poll(
        &attempt.sandbox_name,
        &attempt.gateway,
        &attempt.workspace,
        &sandbox_id,
        timeout,
        poll,
    )?;

    Ok(CleanupOutcome {
        target: attempt.worker.unwrap_or(attempt.sandbox_name),
        generation: attempt.generation,
        gateway: attempt.gateway,
        workspace: attempt.workspace,
        sandbox_id,
        absent: true,
        discarded: true,
        lost: None,
        retained_reports: 0,
        retained_artifacts: 0,
    })
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use crate::messages::{MessageEnvelope, MessageIntent};
    use crate::sandbox::{
        controller::{BridgePlan, LaunchSnapshot, RunState},
        directory::{Access, HostIdentity, Placement},
        openshell::{DeleteTimeout, Fingerprint, VmAllocation, hash_bytes},
        outgoing,
        results::{ArtifactPolicy, ReportState, ReportWait},
    };
    use crate::shared::{SenderIdentity, SenderKind};
    use crate::tool::Tool;

    struct FakeOpenShell {
        dir: tempfile::TempDir,
        profile: Profile,
        qualification: Qualification,
        state_file: std::path::PathBuf,
    }

    impl FakeOpenShell {
        fn new(initial_phase: &str, sandbox_id: &str, guest_alive: bool) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let cli = dir.path().join("openshell");
            let gw = dir.path().join("gateway");
            let drv = dir.path().join("driver");
            let cfg = dir.path().join("gateway.toml");
            let state_file = dir.path().join("sandbox.state");
            let guest_bin = dir.path().join("guest-hcom");
            fs::write(&gw, b"gw").unwrap();
            fs::write(&drv, b"drv").unwrap();
            fs::write(
                &cfg,
                b"[openshell.gateway]\ncompute_driver = 'vm'\ndisable_tls = true\n[openshell.drivers.vm]\nvcpus = 2\nmem_mib = 2048\n",
            )
            .unwrap();
            // State file format: "<sandbox_id> <workspace> <phase> <delete_ticks_remaining>"
            fs::write(
                &state_file,
                format!("{sandbox_id} default {initial_phase} 0\n"),
            )
            .unwrap();
            fs::write(&guest_bin, if guest_alive { "alive" } else { "dead" }).unwrap();

            let binding_file = dir.path().join("binding.json");
            let probe_cmd = if guest_alive {
                format!(
                    r#"NONCE=$(printf '%s\n' "$*" | awk '{{print $NF}}')
    python3 -c 'import hashlib,hmac,sys; key=bytes([7]*32); nonce=sys.argv[1].encode(); binding=open(sys.argv[2],"rb").read(); body=b"{{\"alive\":true,\"status\":\"active\",\"status_context\":\"\"}}"; msg=b"hcom sandbox probe v1\0"+nonce+binding+b"\0"+body; sys.stdout.buffer.write(hmac.new(key,msg,hashlib.sha256).digest()+body)' "$NONCE" "{}" "#,
                    binding_file.display()
                )
            } else {
                "exit 1".into()
            };

            let script = format!(
                r#"#!/bin/sh
set -eu
STATE="{state}"
case "$*" in
  --version) printf 'openshell 0.1.11\n';;
  'gateway info --help') printf '%s\n' --gateway --gateway-endpoint --workspace --output;;
  'sandbox exec --help') printf '%s\n' --no-tty --no-login-shell --name --env;;
  'sandbox upload --help') printf '%s\n' --no-git-ignore;;
  'sandbox download --help') printf '%s\n' --workspace;;
  'sandbox stop --help'|'sandbox start --help'|'sandbox delete --help')
    printf '  --expected-sandbox-id <ID>\n';;
  '--color never gateway list --output json')
    printf '%s' '[{{"name":"pinned","endpoint":"http://127.0.0.1:8799","auth":"plaintext"}}]';;
  *'gateway info --output json')
    printf '%s' '{{"gateway":"pinned","server":"http://127.0.0.1:8799","status":"healthy","version":"0.1.11","compute_drivers":[{{"name":"vm","capabilities":{{"driver_name":"openshell-driver-vm","driver_version":"0.1.11"}}}}]}}';;
  *'sandbox list --page-size 1 --output json')
    printf '%s' '{{"sandboxes":[]}}';;
  *'sandbox list --output json')
    if [ ! -f "$STATE" ]; then
      printf '%s' '{{"sandboxes":[]}}'
      exit 0
    fi
    read -r SID WS PHASE TICKS < "$STATE"
    if [ "$PHASE" = "Deleting" ] && [ "$TICKS" -gt 0 ]; then
      NEXT=$((TICKS - 1))
      if [ "$NEXT" -eq 0 ]; then
        rm -f "$STATE"
      else
        printf '%s %s Deleting %s\n' "$SID" "$WS" "$NEXT" > "$STATE"
      fi
    fi
    printf '{{"sandboxes":[{{"id":"%s","name":"hcom-worker","workspace":"%s","phase":"%s"}}]}}' "$SID" "$WS" "$PHASE";;
  *'sandbox get --output json hcom-worker')
    if [ ! -f "$STATE" ]; then
      echo "sandbox not found" >&2
      exit 1
    fi
    read -r SID WS PHASE TICKS < "$STATE"
    if [ "$PHASE" = "Deleting" ] && [ "$TICKS" -gt 0 ]; then
      NEXT=$((TICKS - 1))
      if [ "$NEXT" -eq 0 ]; then
        rm -f "$STATE"
      else
        printf '%s %s Deleting %s\n' "$SID" "$WS" "$NEXT" > "$STATE"
      fi
    fi
    printf '{{"id":"%s","name":"hcom-worker","workspace":"%s","phase":"%s"}}' "$SID" "$WS" "$PHASE";;
  *'sandbox stop --expected-sandbox-id '*)
    if [ ! -f "$STATE" ]; then echo "not found" >&2; exit 1; fi
    read -r SID WS PHASE TICKS < "$STATE"
    EXP=$(printf '%s\n' "$*" | sed 's/.*--expected-sandbox-id \([^ ]*\) .*/\1/')
    if [ "$EXP" != "$SID" ]; then echo "Aborted: expected_sandbox_id mismatch" >&2; exit 1; fi
    printf '%s %s Stopped 0\n' "$SID" "$WS" > "$STATE";;
  *'sandbox start --expected-sandbox-id '*)
    if [ ! -f "$STATE" ]; then echo "not found" >&2; exit 1; fi
    read -r SID WS PHASE TICKS < "$STATE"
    EXP=$(printf '%s\n' "$*" | sed 's/.*--expected-sandbox-id \([^ ]*\) .*/\1/')
    if [ "$EXP" != "$SID" ]; then echo "Aborted: expected_sandbox_id mismatch" >&2; exit 1; fi
    printf '%s %s Ready 0\n' "$SID" "$WS" > "$STATE";;
  *'sandbox delete --expected-sandbox-id '*)
    if [ ! -f "$STATE" ]; then echo "not found" >&2; exit 1; fi
    read -r SID WS PHASE TICKS < "$STATE"
    EXP=$(printf '%s\n' "$*" | sed 's/.*--expected-sandbox-id \([^ ]*\) .*/\1/')
    if [ "$EXP" != "$SID" ]; then echo "Aborted: expected_sandbox_id mismatch" >&2; exit 1; fi
    if [ "$TICKS" -gt 0 ]; then
      printf '%s %s Deleting %s\n' "$SID" "$WS" "$TICKS" > "$STATE"
    else
      rm -f "$STATE"
    fi;;
  *'sandbox exec '*' probe '*)
    {probe_cmd};;
  *) exit 3;;
esac
"#,
                state = state_file.display(),
                probe_cmd = probe_cmd,
            );
            fs::write(&cli, script).unwrap();
            fs::set_permissions(&cli, fs::Permissions::from_mode(0o700)).unwrap();

            let profile = Profile {
                cli: cli.clone(),
                gateway_binary: gw.clone(),
                driver_binary: drv.clone(),
                gateway_config: cfg.clone(),
                gateway: "pinned".into(),
                endpoint: "http://127.0.0.1:8799".into(),
                workspace: "default".into(),
                config_root: dir.path().to_path_buf(),
                state_root: dir.path().to_path_buf(),
            };
            let qualification = Qualification {
                fingerprint: Fingerprint {
                    cli_sha256: hash_bytes(&fs::read(&cli).unwrap()),
                    gateway_sha256: hash_bytes(&fs::read(&gw).unwrap()),
                    driver_sha256: hash_bytes(&fs::read(&drv).unwrap()),
                    configuration_sha256: hash_bytes(&fs::read(&cfg).unwrap()),
                    gateway: "pinned".into(),
                    endpoint: "http://127.0.0.1:8799".into(),
                    workspace: "default".into(),
                    cli_version: "openshell 0.1.11".into(),
                    gateway_version: "0.1.11".into(),
                    driver_name: "openshell-driver-vm".into(),
                    driver_version: "0.1.11".into(),
                    vm: VmAllocation {
                        vcpus: 2,
                        mem_mib: 2048,
                    },
                },
                measured_stdin_bytes: Some(4 * 1024 * 1024),
            };
            Self {
                dir,
                profile,
                qualification,
                state_file,
            }
        }

        fn set_state(&self, id: &str, phase: &str, delete_ticks: u32) {
            fs::write(
                &self.state_file,
                format!("{id} default {phase} {delete_ticks}\n"),
            )
            .unwrap();
        }
    }

    fn setup_worker(
        db: &HcomDb,
        fake: &FakeOpenShell,
        sandbox_id: &str,
        register_route: bool,
    ) -> (SenderIdentity, Worker) {
        let mut map = std::collections::HashMap::new();
        map.insert("name".into(), serde_json::json!("host"));
        map.insert("tool".into(), serde_json::json!("claude"));
        map.insert("created_at".into(), serde_json::json!(100.0));
        map.insert("status".into(), serde_json::json!("active"));
        db.save_instance(&map).unwrap();
        let data: serde_json::Map<String, serde_json::Value> = map.into_iter().collect();
        let sender = SenderIdentity {
            kind: SenderKind::Instance,
            name: "host".into(),
            instance_data: Some(serde_json::Value::Object(data)),
            session_id: None,
        };
        let host = HostIdentity::capture(db, &sender).unwrap();
        let store = Store::initialize(db).unwrap();
        let team = store.create_team(Some(&host)).unwrap();
        let worker = store
            .reserve_worker(
                &team.id,
                Access::Host(&host),
                "worker",
                Tool::Claude,
                Placement {
                    gateway: "pinned",
                    workspace: "default",
                    sandbox: sandbox_id,
                    incarnation: &uuid::Uuid::new_v4().to_string(),
                },
            )
            .unwrap();
        if register_route {
            store
                .register_bridge(
                    &worker,
                    &BridgePlan {
                        profile: fake.profile.clone(),
                        qualification: fake.qualification.clone(),
                        sandbox_name: "hcom-worker".into(),
                        guest_hcom: "/usr/local/bin/hcom".into(),
                        guest_manifest: "/sandbox/hcom-run/manifest.json".into(),
                        startup_key: [7; 32],
                    },
                    &LaunchSnapshot::capture(
                        "repo-1",
                        &"a".repeat(40),
                        format!(
                            "# v2 git bundle\n{} refs/heads/main\n\nPACK",
                            "a".repeat(40)
                        )
                        .as_bytes(),
                    )
                    .unwrap(),
                )
                .unwrap();
            store
                .set_run_work(&worker.binding.worker.generation, RunState::Running, false)
                .unwrap();
        }
        (sender, worker)
    }

    fn write_binding_fixture(fake: &FakeOpenShell, worker: &Worker) {
        fs::write(
            fake.dir.path().join("binding.json"),
            serde_json::to_vec(&worker.binding).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn stop_fences_reused_name_and_marks_pending_request_missing() {
        let fake = FakeOpenShell::new("Ready", "sb-id-1", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (sender, worker) = setup_worker(&db, &fake, "sb-id-1", true);

        let envelope = MessageEnvelope {
            intent: Some(MessageIntent::Request),
            thread: Some("t-pending".into()),
            ..Default::default()
        };
        outgoing::queue_assignment(
            &db,
            &sender,
            &worker,
            "do work",
            &envelope,
            false,
            Some(ArtifactPolicy::None),
        )
        .unwrap();

        // Simulate same-name replacement before stop: stop must fail and leave replacement Ready.
        fake.set_state("sb-id-replacement", "Ready", 0);
        let err = stop_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(err.to_string().contains("fenced sandbox stop"), "{err:#}");
        assert!(
            fs::read_to_string(&fake.state_file)
                .unwrap()
                .contains("sb-id-replacement default Ready")
        );

        // Restore original ID: stop succeeds and surfaces the pending request as Missing.
        fake.set_state("sb-id-1", "Ready", 0);
        let stopped = stop_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap();
        assert_eq!(stopped.gateway_phase, "Stopped");
        assert_eq!(stopped.pending_requests.len(), 1);
        assert_eq!(stopped.pending_requests[0].thread, "t-pending");

        let wait = ReportWait::resolve(
            &db,
            &worker.binding.worker.worker,
            "t-pending",
            0,
            Some(&sender),
        )
        .unwrap()
        .unwrap();
        assert!(matches!(wait.poll(&db).unwrap(), ReportState::Missing));
    }

    #[test]
    fn partial_provisioning_rejected_on_stop_and_resume() {
        let fake = FakeOpenShell::new("Ready", "sb-partial", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (_sender, worker) = setup_worker(&db, &fake, "sb-partial", false);

        let stop_err = stop_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(
            stop_err.to_string().contains("partially provisioned"),
            "{stop_err:#}"
        );
        assert!(stop_err.to_string().contains("sb-partial"));

        let resume_err = resume_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            &[],
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(
            resume_err.to_string().contains("partially provisioned"),
            "{resume_err:#}"
        );
    }

    #[test]
    fn cleanup_blocks_unresolved_handles_deleting_and_timeout_and_preserves_reports() {
        let fake = FakeOpenShell::new("Ready", "sb-clean-1", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (sender, worker) = setup_worker(&db, &fake, "sb-clean-1", true);

        let envelope = MessageEnvelope {
            intent: Some(MessageIntent::Request),
            thread: Some("t-clean".into()),
            ..Default::default()
        };
        let queued = outgoing::queue_assignment(
            &db,
            &sender,
            &worker,
            "build artifact",
            &envelope,
            false,
            Some(ArtifactPolicy::Required),
        )
        .unwrap();

        // Normal cleanup is blocked while request & required artifact are unresolved.
        let blocked = cleanup_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            false,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(
            blocked.to_string().contains("unresolved data"),
            "{blocked:#}"
        );
        assert!(fake.state_file.exists());

        // Accept the outbox message, submit a completed report, and record a verified bundle.
        let store = Store::initialize(&db).unwrap();
        let route = serde_json::to_string(&worker.binding).unwrap();
        db.conn()
            .execute(
                "UPDATE sandbox_outbox SET accepted = 1 WHERE event_id = ?",
                [queued.event_id],
            )
            .unwrap();
        let request_id: String = db
            .conn()
            .query_row(
                "SELECT request FROM sandbox_result_requests WHERE request_event = ?",
                [queued.event_id],
                |row| row.get(0),
            )
            .unwrap();
        let final_id = crate::sandbox::protocol::MessageId {
            origin: worker.binding.worker.clone(),
            sequence: 1,
        };
        // Insert a verified report & bundle directly to exercise cleanup retention.
        db.conn()
            .execute(
                "UPDATE sandbox_result_requests SET final_id = ?1, final_event = 999, outcome = 'completed'
                 WHERE request_event = ?2",
                params![serde_json::to_string(&final_id).unwrap(), queued.event_id],
            )
            .unwrap();
        db.conn()
            .execute(
                "UPDATE sandbox_result_artifacts SET transfer_id = 'xfer-1'
                 WHERE request = ?1 AND route = ?2",
                params![request_id, route],
            )
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO sandbox_verified_bundles (id, request, route, base_commit, result_commit, sha256, base_bundle, result_bundle)
                 VALUES ('xfer-1', ?1, ?2, ?3, ?4, ?5, X'01', X'02')",
                params![request_id, route, "a".repeat(40), "b".repeat(40), hash_bytes(b"diff")],
            )
            .unwrap();

        // Simulate asynchronous Deleting that outlasts timeout: must NOT report absent and must retain captured IDs.
        fake.set_state("sb-clean-1", "Ready", 999);
        let timed_out = cleanup_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            false,
            Duration::from_millis(40),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(timed_out.is::<DeleteTimeout>(), "{timed_out:#}");
        // Worker route and captured IDs are still retained after timeout.
        assert!(load_status_route(db.conn(), &worker.binding.worker.worker).is_ok());

        // Now allow Deleting to complete after 2 polls -> confirmed absent, reports & artifacts survive!
        fake.set_state("sb-clean-1", "Ready", 2);
        let cleaned = cleanup_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            false,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap();
        assert!(cleaned.absent);
        assert!(!cleaned.discarded);
        assert!(cleaned.lost.is_none());
        assert_eq!(cleaned.retained_reports, 1);
        assert_eq!(cleaned.retained_artifacts, 1);
        // Worker is retired, but verified bundle still exists in host DB.
        assert!(load_status_route(db.conn(), &worker.binding.worker.worker).is_err());
        let bundle_count: i64 = db
            .conn()
            .query_row("SELECT count(*) FROM sandbox_verified_bundles", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(bundle_count, 1);
        drop(store);
    }

    #[test]
    fn explicit_discard_deletes_and_reports_unresolved_loss() {
        let fake = FakeOpenShell::new("Ready", "sb-discard-1", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (sender, worker) = setup_worker(&db, &fake, "sb-discard-1", true);

        let envelope = MessageEnvelope {
            intent: Some(MessageIntent::Request),
            thread: Some("t-lost".into()),
            ..Default::default()
        };
        outgoing::queue_assignment(
            &db,
            &sender,
            &worker,
            "unfinished task",
            &envelope,
            false,
            Some(ArtifactPolicy::Required),
        )
        .unwrap();

        let outcome = cleanup_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            true,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap();
        assert!(outcome.absent);
        assert!(outcome.discarded);
        let lost = outcome.lost.expect("discard must report unresolved loss");
        assert_eq!(lost.pending_requests.len(), 1);
        assert_eq!(lost.unresolved_artifacts.len(), 1);
        assert_eq!(lost.pending_outbox_messages, 1);
    }

    #[test]
    fn resume_rejects_unsupported_restoration_extra_args_and_replaced_sandbox() {
        let fake = FakeOpenShell::new("Stopped", "sb-res-1", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (_sender, worker) = setup_worker(&db, &fake, "sb-res-1", true);

        // Extra launch args are rejected before touching the gateway.
        let arg_err = resume_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            &["--model".into(), "other".into()],
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(
            arg_err.to_string().contains("additional launch arguments"),
            "{arg_err:#}"
        );

        // Same-name replacement is rejected with PlacementMismatch.
        fake.set_state("sb-res-other", "Ready", 0);
        let race_err = resume_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            &[],
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(race_err.is::<PlacementMismatch>(), "{race_err:#}");

        // Absent sandbox is rejected as unsupported restoration.
        fs::remove_file(&fake.state_file).unwrap();
        let absent_err = resume_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            &[],
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(
            absent_err
                .to_string()
                .contains("restoring a deleted sandbox is unsupported"),
            "{absent_err:#}"
        );
    }

    #[test]
    fn cleanup_attempt_deletes_partially_provisioned_sandbox_by_captured_id() {
        let fake = FakeOpenShell::new("Ready", "sb-half-1", false);
        let attempt_path = fake.dir.path().join("attempt.json");
        let runtime_path = fake.dir.path().join("runtime.json");
        fs::write(
            &attempt_path,
            serde_json::to_vec(&serde_json::json!({
                "sandbox_name": "hcom-worker",
                "gateway": "pinned",
                "workspace": "default",
                "sandbox_id": "sb-half-1",
                "worker": null,
                "generation": null
            }))
            .unwrap(),
        )
        .unwrap();
        fs::write(
            &runtime_path,
            serde_json::to_vec(&serde_json::json!({
                "profile": fake.profile,
                "qualification": fake.qualification
            }))
            .unwrap(),
        )
        .unwrap();

        let cleaned = cleanup_attempt_with_timing(
            &attempt_path,
            &runtime_path,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap();
        assert!(cleaned.absent);
        assert_eq!(cleaned.sandbox_id, "sb-half-1");
        assert!(!fake.state_file.exists());
    }

    #[test]
    fn cleanup_fences_admission_during_async_deletion() {
        let fake = FakeOpenShell::new("Ready", "sb-fence-1", false);
        let db_path = fake.dir.path().join("hcom.db");
        let db = HcomDb::open_at(&db_path).unwrap();
        let (sender, worker) = setup_worker(&db, &fake, "sb-fence-1", true);

        // Keep deletion in Deleting for several ticks so a second connection can race it.
        fake.set_state("sb-fence-1", "Ready", 15);
        let worker_name = worker.binding.worker.worker.clone();
        let db_path_bg = db_path.clone();
        let handle = std::thread::spawn(move || {
            let bg_db = HcomDb::open_at(&db_path_bg).unwrap();
            cleanup_worker_with_timing(
                &bg_db,
                &worker_name,
                false,
                Duration::from_secs(5),
                Duration::from_millis(20),
            )
        });

        // Wait until the cleanup fence is persisted in SQLite while deletion is still polling.
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        loop {
            let fenced: bool = db
                .conn()
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM sandbox_cleanup_fences WHERE generation = ?)",
                    [&worker.binding.worker.generation],
                    |row| row.get(0),
                )
                .unwrap();
            if fenced {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "cleanup fence was never set"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        // Admission from a second connection during deletion MUST be rejected.
        let envelope = MessageEnvelope {
            intent: Some(MessageIntent::Request),
            thread: Some("t-mid-delete".into()),
            ..Default::default()
        };
        let err = outgoing::queue_assignment(
            &db,
            &sender,
            &worker,
            "late work",
            &envelope,
            false,
            Some(ArtifactPolicy::None),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("retired, deleting"),
            "expected admission fence error, got: {err:#}"
        );

        let cleaned = handle.join().unwrap().unwrap();
        assert!(cleaned.absent);
        assert!(!cleaned.discarded);
        assert!(cleaned.lost.is_none());
    }

    #[test]
    fn cleanup_is_idempotent_after_crash_on_already_absent_sandbox() {
        let fake = FakeOpenShell::new("Ready", "sb-crash-1", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (_sender, worker) = setup_worker(&db, &fake, "sb-crash-1", true);

        // Simulate host crash after gateway deleted the sandbox but before DB retirement.
        fs::remove_file(&fake.state_file).unwrap();

        let cleaned = cleanup_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            false,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap();
        assert!(cleaned.absent);
        assert!(load_status_route(db.conn(), &worker.binding.worker.worker).is_err());
    }

    #[test]
    fn stop_fails_explicitly_when_sandbox_is_absent() {
        let fake = FakeOpenShell::new("Ready", "sb-gone-1", false);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (_sender, worker) = setup_worker(&db, &fake, "sb-gone-1", true);

        fs::remove_file(&fake.state_file).unwrap();
        let err = stop_worker_with_timing(
            &db,
            &worker.binding.worker.worker,
            Duration::from_secs(2),
            Duration::from_millis(10),
        )
        .unwrap_err();
        assert!(err.to_string().contains("fenced sandbox stop"), "{err:#}");
    }

    #[test]
    fn resume_reconnects_live_guest_worker_without_launching_duplicate() {
        let fake = FakeOpenShell::new("Ready", "sb-live-1", true);
        let db = HcomDb::open_at(&fake.dir.path().join("hcom.db")).unwrap();
        let (_sender, worker) = setup_worker(&db, &fake, "sb-live-1", true);
        write_binding_fixture(&fake, &worker);

        // Mark run_state stopped (e.g. controller was disabled while VM stayed Ready).
        db.conn()
            .execute(
                "UPDATE sandbox_controller_work SET state = 'stopped' WHERE run_key = ?",
                [&worker.binding.worker.generation],
            )
            .unwrap();

        let mut controller_ensured = false;
        let outcome = resume_worker_inner(
            &db,
            &worker.binding.worker.worker,
            &[],
            Duration::from_secs(2),
            Duration::from_millis(10),
            |_| {
                controller_ensured = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(controller_ensured);
        assert_eq!(outcome.action, "reconnected");
        assert_eq!(outcome.gateway_phase, "Ready");
        assert!(outcome.controller_ready);

        let state: String = db
            .conn()
            .query_row(
                "SELECT state FROM sandbox_controller_work WHERE run_key = ?",
                [&worker.binding.worker.generation],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(state, "running");
    }
}
