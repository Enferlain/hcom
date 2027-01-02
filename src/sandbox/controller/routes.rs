use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::db::HcomDb;
use crate::sandbox::admission::QuotaExceeded;
use crate::sandbox::bridge::{self, ExecTarget, HostInbox, Session};
use crate::sandbox::directory::{Worker, current_worker};
use crate::sandbox::observation;
use crate::sandbox::openshell::{Adapter, PlacementMismatch, Profile, Qualification, hash_bytes};
use crate::sandbox::protocol::{ArtifactDescriptor, Binding};

use super::{Owner, Store};

const RETRY: Duration = Duration::from_secs(2);
const MAX_RETRY: Duration = Duration::from_secs(60);
/// One default guest pacing window (`Limits::pace_seconds`).
const PACING_RETRY: Duration = Duration::from_secs(10);
// Leave time for the controller to release its lock before stop's five-second wait.
const DRAIN: Duration = Duration::from_secs(4);
pub(super) const STEP: Duration = Duration::from_millis(5);

/// Read the gateway phase for a captured worker without starting forwarding
/// or inferring the state of the guest process from the gateway.
pub(super) fn show_worker_status(name: &str) -> Result<()> {
    let path = crate::paths::hcom_dir().join("hcom.db");
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(Duration::from_secs(2))?;
    let view = worker_status(&conn, name)?;
    println!("{}", serde_json::to_string(&view)?);
    Ok(())
}

fn worker_status(conn: &Connection, name: &str) -> Result<serde_json::Value> {
    let (worker, plan) = load_status_route(conn, name)?;
    let observation = Adapter::preflight(plan.profile.clone(), &plan.qualification)
        .and_then(|adapter| adapter.owned_phase(&plan.sandbox_name, &worker, None));
    let (phase, gateway_error) = match observation {
        Ok(phase) => (Some(phase), None),
        Err(error) if error.is::<PlacementMismatch>() => return Err(error),
        Err(error) => (None, Some(error.to_string())),
    };

    // The local name might have moved while preflight or the query was running.
    // Discard the observation instead of presenting it for a new generation.
    let view = conn.unchecked_transaction()?;
    ensure!(
        load_status_route(&view, name)? == (worker.clone(), plan),
        "OpenShell worker placement changed during status lookup"
    );
    let state: Option<String> = view
        .query_row(
            "SELECT state FROM sandbox_controller_work WHERE run_key = ?",
            [&worker.binding.worker.generation],
            |row| row.get(0),
        )
        .optional()?;
    let mut result = serde_json::to_value(observation::placement(&view, &worker)?)?;
    result["gateway_phase"] = serde_json::json!(phase);
    result["gateway_error"] = serde_json::json!(gateway_error);
    result["run_state"] = serde_json::json!(state);
    Ok(result)
}

pub(in crate::sandbox) fn load_status_route(
    conn: &Connection,
    name: &str,
) -> Result<(Worker, BridgePlan)> {
    let worker = match current_worker(conn, name)? {
        Some(worker) => worker,
        None => {
            if crate::sandbox::directory::known_worker_name(conn, name)? {
                anyhow::bail!("OpenShell worker '{name}' is already retired");
            }
            anyhow::bail!("no owned OpenShell worker with that name");
        }
    };
    let plan: Option<String> = conn
        .query_row(
            "SELECT plan FROM sandbox_controller_routes WHERE generation = ?",
            [&worker.binding.worker.generation],
            |row| row.get(0),
        )
        .optional()?;
    let Some(plan) = plan else {
        anyhow::bail!(
            "no captured OpenShell route for partially provisioned worker '{name}' (gateway={}, workspace={}, sandbox_id={}, generation={}); see the retained attempt",
            worker.gateway,
            worker.workspace,
            worker.binding.sandbox,
            worker.binding.worker.generation
        );
    };
    let plan: BridgePlan =
        serde_json::from_str(&plan).context("invalid stored sandbox execution plan")?;
    plan.check(&worker)?;
    Ok((worker, plan))
}

#[cfg(target_os = "linux")]
pub(in crate::sandbox) fn read_guest_view(
    db: &HcomDb,
    name: &str,
    view: observation::View,
) -> Result<String> {
    let (worker, plan) = load_status_route(db.conn(), name)?;
    let adapter = Adapter::preflight(plan.profile.clone(), &plan.qualification)?;
    adapter.verify_owned_target(&plan.sandbox_name, &worker)?;
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let args = [
        crate::sandbox::guest_launch::COMMAND.into(),
        "observe".into(),
        view.label().into(),
        nonce.as_str().into(),
    ];
    let command = adapter.managed_exec_with_env(
        &plan.sandbox_name,
        &plan.guest_hcom,
        &args,
        &[("HCOM_DIR", crate::sandbox::guest_launch::ROOT)],
    )?;
    let bytes = crate::sandbox::openshell::probe::capture(
        command,
        "sandbox guest view",
        Duration::from_secs(15),
        None,
        observation::MAX_VIEW + 32,
    )
    .context("requested view is unavailable in the owned sandbox")?;
    let content =
        observation::decode_view(&bytes, &plan.startup_key, &nonce, &worker.binding, view)?;
    ensure!(
        load_status_route(db.conn(), name)? == (worker, plan),
        "OpenShell worker placement changed during observation"
    );
    Ok(content)
}

/// Probe the transport for a required artifact without publishing a handoff.
/// The caller supplies the expected bytes and digest, never a path or URL.
pub(super) fn probe_artifact(event: i64, size: usize, digest: &str) -> Result<()> {
    use crate::sandbox::artifact_export::{validate_hash, validate_size};

    validate_hash(digest)?;
    validate_size(size)?;
    let db = HcomDb::open()?;
    let store = Store::initialize(&db)?;
    let pinned = store.resolve_artifact_probe(event)?;
    let content = receive_artifact(&store, event, &pinned, (size, digest))?;

    println!(
        "{}",
        serde_json::json!({"report_event": event, "bytes": content.len(), "sha256": crate::sandbox::openshell::hash_bytes(&content)})
    );
    Ok(())
}

type ArtifactPin = (String, (Worker, BridgePlan));

fn receive_artifact(
    store: &Store<'_>,
    event: i64,
    pinned: &ArtifactPin,
    expected: (usize, &str),
) -> Result<Vec<u8>> {
    let (request, (worker, plan)) = pinned;
    let slot = crate::sandbox::openshell::hash_bytes(request.as_bytes());
    let adapter = Adapter::preflight(plan.profile.clone(), &plan.qualification)?;
    ensure!(
        &store.resolve_artifact_probe(event)? == pinned,
        "the report worker route changed during artifact preflight"
    );
    let content = adapter.receive_bundle(
        worker,
        &plan.sandbox_name,
        &plan.guest_hcom,
        &slot,
        expected,
    )?;
    ensure!(
        &store.resolve_artifact_probe(event)? == pinned,
        "the report worker route changed during artifact receipt"
    );
    Ok(content)
}

fn retain_base_bundle(
    source: &std::path::Path,
    base_id: &str,
    expected_sha256: &str,
) -> Result<(
    std::path::PathBuf,
    crate::sandbox::artifact_git::BaseBundleInfo,
)> {
    let dir = crate::paths::hcom_dir()
        .join("sandbox-runs")
        .join("base-bundles");
    crate::paths::ensure_private_directory(&dir)?;
    let target = dir.join(format!("{expected_sha256}.bundle"));
    let max_bytes = crate::sandbox::protocol::MAX_BASE_BUNDLE_BYTES;
    if target.exists() {
        let info =
            crate::sandbox::artifact_git::inspect_base_with_limit(&target, base_id, max_bytes)?;
        ensure!(
            info.sha256 == expected_sha256,
            "retained base bundle digest mismatch"
        );
        return Ok((target, info));
    }
    let temp = tempfile::Builder::new()
        .prefix(".stage-")
        .tempfile_in(&dir)?
        .into_temp_path();
    let staged = temp.to_path_buf();
    let _ = std::fs::remove_file(&staged);
    let info =
        crate::sandbox::artifact_git::link_or_stream_copy(source, &staged, base_id, max_bytes)?;
    ensure!(
        info.sha256 == expected_sha256,
        "trusted base bundle changed while staging"
    );
    match std::fs::hard_link(&staged, &target) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing =
                crate::sandbox::artifact_git::inspect_base_with_limit(&target, base_id, max_bytes)?;
            ensure!(
                existing.sha256 == expected_sha256,
                "retained base bundle digest mismatch"
            );
        }
        Err(err) => return Err(err).context("publish retained base bundle"),
    }
    Ok((target, info))
}

pub(super) fn collect_artifact(
    event: i64,
    base: &std::path::Path,
    supplied: Option<ArtifactDescriptor>,
) -> Result<()> {
    let db = HcomDb::open()?;
    let store = Store::initialize(&db)?;
    let (descriptor, snapshot) = store.collection_descriptor(event, supplied)?;
    if let Some(snapshot) = &snapshot {
        snapshot.check_base_commit(&descriptor.base_commit)?;
    }
    let ArtifactDescriptor {
        base_commit,
        result_commit,
        bytes,
        sha256,
    } = &descriptor;
    let (base_id, result_id, size, digest) = (
        base_commit.as_str(),
        result_commit.as_str(),
        *bytes as usize,
        sha256.as_str(),
    );
    let base_info = crate::sandbox::artifact_git::inspect_base_with_limit(
        base,
        base_id,
        crate::sandbox::protocol::MAX_BASE_BUNDLE_BYTES,
    )?;
    if let Some(snapshot) = &snapshot {
        snapshot.check_base_digest(&base_info.sha256)?;
    }
    if let Some(id) =
        store.find_verified_bundle(event, (base_id, result_id), &base_info, (size, digest))?
    {
        print_collected_artifact(event, &id, &descriptor, snapshot.as_ref());
        return Ok(());
    }
    let pinned = store.resolve_artifact_probe(event)?;
    let mut failure = "artifact receipt failed";
    let outcome = (|| {
        let bundle = receive_artifact(&store, event, &pinned, (size, digest))?;
        failure = "artifact Git verification failed";
        let (retained_base, retained_info) = retain_base_bundle(base, base_id, &base_info.sha256)?;
        let verified_info = crate::sandbox::artifact_git::verify_base_path(
            &retained_base,
            &bundle,
            base_id,
            result_id,
            crate::sandbox::protocol::MAX_BASE_BUNDLE_BYTES,
        )?;
        ensure!(
            verified_info == retained_info,
            "trusted base bundle changed during verification"
        );
        failure = "verified artifact publication failed";
        store.commit_bundle(
            event,
            &pinned,
            (base_id, result_id),
            &retained_base,
            &verified_info,
            &bundle,
        )
    })();
    match outcome {
        Ok(id) => {
            crate::notify::wake_observers(&db);
            print_collected_artifact(event, &id, &descriptor, snapshot.as_ref());
            Ok(())
        }
        Err(error) => {
            if let Err(record_error) = store.fail_bundle(event, &pinned, failure) {
                return Err(error.context(format!(
                    "could not record artifact failure: {record_error:#}"
                )));
            }
            crate::notify::wake_observers(&db);
            Err(error)
        }
    }
}

fn print_collected_artifact(
    event: i64,
    id: &str,
    descriptor: &ArtifactDescriptor,
    snapshot: Option<&LaunchSnapshot>,
) {
    let mut receipt = serde_json::json!({ "report_event": event, "transfer_id": id,
        "base_commit": descriptor.base_commit, "result_commit": descriptor.result_commit,
        "sha256": descriptor.sha256 });
    if let Some(snapshot) = snapshot {
        receipt["repository_id"] = serde_json::json!(snapshot.repository_id);
    }
    println!("{receipt}");
}

/// Trusted host provenance for the exact committed bundle used to provision a worker.
#[derive(Debug, PartialEq, Eq)]
pub struct LaunchSnapshot {
    repository_id: String,
    base_commit: String,
    base_sha256: String,
}

impl LaunchSnapshot {
    pub fn from_digest(repository_id: &str, base_commit: &str, base_sha256: &str) -> Result<Self> {
        crate::sandbox::protocol::validate_identifier(repository_id)?;
        crate::sandbox::artifact_git::validate_commit(base_commit)?;
        crate::sandbox::protocol::validate_transfer_id(base_sha256)?;
        Ok(Self {
            repository_id: repository_id.into(),
            base_commit: base_commit.into(),
            base_sha256: base_sha256.into(),
        })
    }

    #[cfg(test)]
    pub fn capture(repository_id: &str, base_commit: &str, base: &[u8]) -> Result<Self> {
        crate::sandbox::protocol::validate_identifier(repository_id)?;
        crate::sandbox::artifact_git::check_base(base, base_commit)?;
        Ok(Self {
            repository_id: repository_id.into(),
            base_commit: base_commit.into(),
            base_sha256: hash_bytes(base),
        })
    }

    fn check_base_commit(&self, commit: &str) -> Result<()> {
        ensure!(
            self.base_commit == commit,
            "artifact base commit differs from the launch snapshot"
        );
        Ok(())
    }

    fn check_base_digest(&self, digest: &str) -> Result<()> {
        ensure!(
            self.base_sha256 == digest,
            "trusted base bundle differs from the launch snapshot"
        );
        Ok(())
    }

    fn from_row(row: &rusqlite::Row<'_>, column: usize) -> rusqlite::Result<Option<Self>> {
        Ok(match row.get::<_, Option<String>>(column)? {
            Some(repository_id) => Some(Self {
                repository_id,
                base_commit: row.get(column + 1)?,
                base_sha256: row.get(column + 2)?,
            }),
            None => None,
        })
    }

    fn for_generation(conn: &rusqlite::Connection, generation: &str) -> Result<Option<Self>> {
        Ok(conn
            .query_row(
                "SELECT repository_id, base_commit, base_sha256
                 FROM sandbox_launch_snapshots WHERE generation = ?",
                [generation],
                |row| Self::from_row(row, 0),
            )
            .optional()?
            .flatten())
    }
}

/// Captured by trusted provisioning. Only the controller reads the key.
#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BridgePlan {
    pub profile: Profile,
    pub qualification: Qualification,
    pub sandbox_name: String,
    pub guest_hcom: String,
    pub guest_manifest: String,
    pub startup_key: [u8; 32],
}

impl BridgePlan {
    fn check(&self, worker: &Worker) -> Result<()> {
        ensure!(
            self.profile.gateway == worker.gateway && self.profile.workspace == worker.workspace,
            "sandbox execution plan belongs to another gateway or workspace"
        );
        ensure!(
            bridge::absolute_guest_path(&self.guest_hcom)
                && bridge::absolute_guest_path(&self.guest_manifest)
                && self.startup_key.iter().any(|&byte| byte != 0),
            "invalid sandbox execution paths or startup key"
        );
        Ok(())
    }

    fn target(&self) -> ExecTarget<'_> {
        ExecTarget {
            sandbox_name: &self.sandbox_name,
            guest_hcom: &self.guest_hcom,
            guest_manifest: &self.guest_manifest,
            startup_key: Some(&self.startup_key),
        }
    }
}

impl Store<'_> {
    fn collection_descriptor(
        &self,
        event: i64,
        supplied: Option<ArtifactDescriptor>,
    ) -> Result<(ArtifactDescriptor, Option<LaunchSnapshot>)> {
        let (stored, report_event, snapshot) = self
            .connection()?
            .query_one(
                "SELECT d.descriptor, d.report_event, s.repository_id, s.base_commit, s.base_sha256
             FROM sandbox_result_requests r
             JOIN sandbox_result_artifacts a ON a.request = r.request AND a.route = r.route
             LEFT JOIN sandbox_reported_artifacts d ON d.request = r.request AND d.route = r.route
             LEFT JOIN sandbox_workers w ON w.binding = r.route
             LEFT JOIN sandbox_launch_snapshots s ON s.generation = w.generation
             WHERE r.final_event = ? AND r.outcome = 'completed' AND a.required = 1 LIMIT 2",
                [event],
                |row| {
                    Ok((
                        row.get::<_, Option<String>>(0)?,
                        row.get::<_, Option<i64>>(1)?,
                        LaunchSnapshot::from_row(row, 2)?,
                    ))
                },
            )
            .context("expected one completed report with a required artifact")?;
        let descriptor = if let Some(encoded) = stored {
            ensure!(
                report_event == Some(event),
                "artifact descriptor belongs to a different report"
            );
            let reported: ArtifactDescriptor = serde_json::from_str(&encoded)?;
            ensure!(
                supplied
                    .as_ref()
                    .is_none_or(|expected| expected == &reported),
                "operator-supplied artifact differs from the authenticated report"
            );
            reported
        } else {
            ensure!(
                snapshot.is_none(),
                "the snapshot-bound report has no authenticated artifact descriptor"
            );
            supplied.context("the completed report has no authenticated artifact descriptor")?
        };
        descriptor.validate()?;
        Ok((descriptor, snapshot))
    }

    fn find_verified_bundle(
        &self,
        event: i64,
        commits: (&str, &str),
        base: &crate::sandbox::artifact_git::BaseBundleInfo,
        expected: (usize, &str),
    ) -> Result<Option<String>> {
        let row = self
            .connection()?
            .query_one(
                "SELECT v.id,
                        v.base_commit = ?2 AND v.result_commit = ?3
                          AND (v.base_sha256 = ?4
                               OR (v.base_sha256 IS NULL AND length(v.base_bundle) = ?5))
                          AND length(v.result_bundle) = ?6 AND v.sha256 = ?7,
                        v.base_sha256,
                        CASE WHEN v.base_sha256 IS NULL THEN v.base_bundle ELSE NULL END
             FROM sandbox_verified_bundles v
             JOIN sandbox_result_requests r ON r.request = v.request AND r.route = v.route
             JOIN sandbox_result_artifacts a ON a.request = v.request AND a.route = v.route
             WHERE r.final_event = ?1 AND a.transfer_id = v.id LIMIT 2",
                params![
                    event,
                    commits.0,
                    commits.1,
                    &base.sha256,
                    i64::try_from(base.bytes)?,
                    i64::try_from(expected.0)?,
                    expected.1
                ],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<Vec<u8>>>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((id, exact, saved_base_sha, legacy_base)) = row {
            let base_matches = if saved_base_sha.is_some() {
                true
            } else {
                legacy_base
                    .as_deref()
                    .is_some_and(|blob| hash_bytes(blob) == base.sha256)
            };
            ensure!(
                exact && base_matches,
                "this report already has a different verified artifact"
            );
            return Ok(Some(id));
        }
        Ok(None)
    }

    fn resolve_artifact_probe(&self, event: i64) -> Result<ArtifactPin> {
        self.resolve_artifact_on(self.connection()?, event)
    }

    fn resolve_artifact_on(&self, conn: &rusqlite::Connection, event: i64) -> Result<ArtifactPin> {
        let (request, generation): (String, String) = conn.query_one(
            "SELECT r.request, w.generation FROM sandbox_result_requests r
             JOIN sandbox_result_artifacts a ON a.request = r.request AND a.route = r.route
             JOIN sandbox_workers w ON w.binding = r.route
             WHERE r.final_event = ? AND r.outcome = 'completed' AND a.required = 1 AND w.retired = 0
             LIMIT 2",
            [event],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).context("expected one owned completed report with a required artifact")?;
        let owned = self
            .load_running_bridge_on(conn, &generation)?
            .context("the report worker has no running sandbox route")?;
        Ok((request, owned))
    }

    fn commit_bundle(
        &self,
        event: i64,
        pinned: &ArtifactPin,
        commits: (&str, &str),
        base_path: &std::path::Path,
        base_info: &crate::sandbox::artifact_git::BaseBundleInfo,
        bundle: &[u8],
    ) -> Result<String> {
        let (request, (worker, _)) = pinned;
        let route = serde_json::to_string(&worker.binding)?;
        let digest = hash_bytes(bundle);
        let base_digest = &base_info.sha256;
        let base_path_str = base_path
            .to_str()
            .context("retained base bundle path must be UTF-8")?;
        let id = hash_bytes(&serde_json::to_vec(&(
            request,
            &route,
            commits,
            base_digest,
            &digest,
        ))?);
        self.write(|tx| {
            ensure!(
                &self.resolve_artifact_on(tx, event)? == pinned,
                "artifact report route changed"
            );
            if let Some(snapshot) =
                LaunchSnapshot::for_generation(tx, &worker.binding.worker.generation)?
            {
                snapshot.check_base_commit(commits.0)?;
                snapshot.check_base_digest(base_digest)?;
            }
            if let Some((existing, published)) = tx
                .query_row(
                    "SELECT v.id, a.transfer_id FROM sandbox_verified_bundles v
                 JOIN sandbox_result_artifacts a ON a.request = v.request AND a.route = v.route
                 WHERE v.request = ? AND v.route = ?",
                    params![request, route],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
                )
                .optional()?
            {
                ensure!(
                    existing == id,
                    "this report already has a different verified artifact"
                );
                ensure!(
                    published.as_deref() == Some(id.as_str()),
                    "verified artifact was not published"
                );
                return Ok(existing);
            }
            let used: i64 = tx.query_row(
                "SELECT COALESCE(sum(COALESCE(length(base_bundle), 0) + length(result_bundle)), 0)
                 FROM sandbox_verified_bundles",
                [],
                |row| row.get(0),
            )?;
            const SQLITE_BLOB_BUDGET: i64 = 2 * 1024 * 1024 * 1024;
            ensure!(
                used + bundle.len() as i64 <= SQLITE_BLOB_BUDGET,
                "host verified bundle storage is full"
            );
            tx.execute(
                "INSERT INTO sandbox_verified_bundles
                    (id, request, route, base_commit, result_commit, sha256,
                     base_bundle, base_bundle_path, base_bytes, base_sha256, result_bundle)
                 VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?)",
                params![
                    id,
                    request,
                    route,
                    commits.0,
                    commits.1,
                    digest,
                    base_path_str,
                    i64::try_from(base_info.bytes)?,
                    base_digest,
                    bundle
                ],
            )?;
            let changed = tx.execute(
                "UPDATE sandbox_result_artifacts SET transfer_id = ?, failure = NULL
                 WHERE request = ? AND route = ? AND transfer_id IS NULL",
                params![id, request, route],
            )?;
            ensure!(changed == 1, "artifact handoff changed before publication");
            Ok(id)
        })
    }

    fn fail_bundle(&self, event: i64, pinned: &ArtifactPin, reason: &str) -> Result<()> {
        let (request, (worker, _)) = pinned;
        self.write(|tx| {
            ensure!(
                &self.resolve_artifact_on(tx, event)? == pinned,
                "artifact report route changed"
            );
            tx.execute(
                "UPDATE sandbox_result_artifacts SET failure = ?
                 WHERE request = ? AND route = ? AND transfer_id IS NULL",
                params![reason, request, serde_json::to_string(&worker.binding)?],
            )?;
            Ok(())
        })
    }

    /// Freeze the placement and exact input snapshot together before activation.
    /// Retiring the worker drops the bridge key while retaining its provenance.
    pub fn register_bridge(
        &self,
        worker: &Worker,
        plan: &BridgePlan,
        snapshot: &LaunchSnapshot,
    ) -> Result<()> {
        plan.check(worker)?;
        let encoded = serde_json::to_string(plan)?;
        self.write(|tx| {
            ensure!(
                current_worker(tx, &worker.binding.worker.worker)?.as_ref() == Some(worker),
                "sandbox execution plan has no active owned worker"
            );
            let generation = &worker.binding.worker.generation;
            let saved: Option<String> = tx
                .query_row(
                    "SELECT plan FROM sandbox_controller_routes WHERE generation = ?",
                    [generation],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(saved) = saved {
                ensure!(
                    saved == encoded
                        && LaunchSnapshot::for_generation(tx, generation)?.as_ref()
                            == Some(snapshot),
                    "sandbox execution plan or snapshot already differs for this worker generation"
                );
                return Ok(());
            }
            let state: Option<String> = tx
                .query_row(
                    "SELECT state FROM sandbox_controller_work WHERE run_key = ?",
                    [generation],
                    |row| row.get(0),
                )
                .optional()?;
            ensure!(
                state.as_deref().is_none_or(|state| state == "provisioning"),
                "sandbox execution plan must be registered before activation"
            );
            tx.execute(
                "INSERT INTO sandbox_controller_routes VALUES (?1, ?2)",
                params![generation, encoded],
            )?;
            tx.execute(
                "INSERT INTO sandbox_launch_snapshots VALUES (?1, ?2, ?3, ?4)",
                params![
                    generation,
                    snapshot.repository_id,
                    snapshot.base_commit,
                    snapshot.base_sha256
                ],
            )?;
            Ok(())
        })
    }

    fn running_bridges(&self) -> Result<Vec<String>> {
        let conn = self.connection()?;
        let mut query = conn.prepare_cached(
            "SELECT r.generation FROM sandbox_controller_routes r
             JOIN sandbox_workers w USING (generation)
             JOIN sandbox_controller_work s ON s.run_key = r.generation
             WHERE w.retired = 0 AND s.state = 'running'
             ORDER BY r.generation COLLATE BINARY",
        )?;
        Ok(query
            .query_map([], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    fn load_running_bridge(&self, generation: &str) -> Result<Option<(Worker, BridgePlan)>> {
        self.load_running_bridge_on(self.connection()?, generation)
    }

    fn load_running_bridge_on(
        &self,
        conn: &rusqlite::Connection,
        generation: &str,
    ) -> Result<Option<(Worker, BridgePlan)>> {
        let row: Option<(String, String)> = conn
            .query_row(
                "SELECT w.name, r.plan FROM sandbox_controller_routes r
             JOIN sandbox_workers w USING (generation)
             JOIN sandbox_controller_work s ON s.run_key = r.generation
             WHERE r.generation = ? AND w.retired = 0 AND s.state = 'running'",
                [generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((name, plan)) = row else {
            return Ok(None);
        };
        let Some(worker) = current_worker(conn, &name)?
            .filter(|worker| worker.binding.worker.generation == generation)
        else {
            return Ok(None);
        };
        let plan: BridgePlan =
            serde_json::from_str(&plan).context("invalid stored sandbox execution plan")?;
        plan.check(&worker)?;
        Ok(Some((worker, plan)))
    }
}

struct Active<'store, 'db> {
    binding: Binding,
    session: Session<'store, 'db>,
    stopping: Option<Instant>,
    ready_since: Option<Instant>,
}

struct Retry {
    until: Instant,
    delay: Duration,
}

struct Probe {
    generation: String,
    cancel: Arc<AtomicBool>,
    result: Option<JoinHandle<Result<Prepared>>>,
}

struct Prepared {
    worker: Worker,
    plan: BridgePlan,
    adapter: Arc<Adapter>,
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
    }
}

#[derive(Default)]
pub(super) struct Routes<'store, 'db> {
    active: BTreeMap<String, Active<'store, 'db>>,
    adapters: BTreeMap<String, Arc<Adapter>>,
    retry: BTreeMap<String, Retry>,
    desired: Vec<String>,
    probe: Option<Probe>,
    last_attempt: Option<String>,
}

impl<'store, 'db> Routes<'store, 'db> {
    pub(super) fn refresh(&mut self, store: &Store<'_>) -> Result<()> {
        self.desired = store.running_bridges()?;
        let desired = &self.desired;
        self.active.retain(|generation, active| {
            if desired.binary_search(generation).is_ok() {
                return true;
            }
            if !active.session.ready() {
                return false;
            }
            active
                .stopping
                .get_or_insert_with(|| Instant::now() + DRAIN);
            true
        });
        self.adapters
            .retain(|generation, _| desired.binary_search(generation).is_ok());
        self.retry
            .retain(|generation, _| desired.binary_search(generation).is_ok());
        if let Some(probe) = &self.probe
            && desired.binary_search(&probe.generation).is_err()
        {
            probe.cancel.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    pub(super) fn is_active(&self) -> bool {
        !self.active.is_empty()
    }

    pub(super) fn poll(&mut self, db: &HcomDb, owner: &'store Owner<'_, 'db>) {
        let store = owner.store();
        self.active.retain(|generation, active| {
            if active
                .stopping
                .is_some_and(|deadline| Instant::now() >= deadline)
            {
                return false;
            }
            match active.session.poll(
                active.stopping.is_some(),
                &mut HostInbox::new(db, store, &active.binding),
            ) {
                Ok(None) => {
                    if self.retry.contains_key(generation)
                        && active.session.ready()
                        && active.stopping.is_none()
                    {
                        let now = Instant::now();
                        let ready_since = active.ready_since.get_or_insert(now);
                        // A guest can handshake and immediately retry the same
                        // inadmissible head on every connection.
                        if now.duration_since(*ready_since) >= MAX_RETRY {
                            self.retry.remove(generation);
                        }
                    }
                    true
                }
                Ok(Some(_)) => false,
                Err(error) => {
                    // A local admission limit does not invalidate the runtime
                    // fingerprint. The next probe still verifies placement.
                    if !error.is::<QuotaExceeded>() {
                        self.adapters.remove(generation);
                    }
                    if active.stopping.is_none() {
                        failed(&mut self.retry, generation, error);
                    }
                    false
                }
            }
        });
        if let Some(probe) = &self.probe
            && probe.result.as_ref().is_some_and(JoinHandle::is_finished)
        {
            let mut probe = self.probe.take().expect("finished probe");
            let generation = &probe.generation;
            let checked = probe
                .result
                .take()
                .expect("probe handle")
                .join()
                .map_err(|_| anyhow::anyhow!("sandbox gateway probe panicked"))
                .and_then(|result| result);
            if !probe.cancel.load(Ordering::Relaxed)
                && self.desired.binary_search(generation).is_ok()
            {
                let started = checked.and_then(
                    |Prepared {
                         worker,
                         plan,
                         adapter,
                     }| {
                        let current = store
                            .load_running_bridge(generation)?
                            .context("sandbox route is no longer running")?;
                        ensure!(
                            current.0 == worker && current.1 == plan,
                            "sandbox route changed during gateway probe"
                        );
                        let session = bridge::start_verified(
                            owner,
                            &adapter,
                            plan.target(),
                            &worker.binding,
                        )?;
                        self.adapters.insert(generation.clone(), adapter);
                        Ok(Active {
                            binding: worker.binding,
                            session,
                            stopping: None,
                            ready_since: None,
                        })
                    },
                );
                match started {
                    Ok(active) => {
                        self.active.insert(generation.clone(), active);
                    }
                    Err(error) => {
                        self.adapters.remove(generation);
                        failed(&mut self.retry, generation, error);
                    }
                }
            }
        }
        if self.probe.is_none() {
            let now = Instant::now();
            for generation in probe_order(&self.desired, self.last_attempt.as_deref()) {
                if self.active.contains_key(generation)
                    || self
                        .retry
                        .get(generation)
                        .is_some_and(|retry| retry.until > now)
                {
                    continue;
                }
                self.last_attempt = Some(generation.clone());
                match start_probe(store, generation, self.adapters.get(generation).cloned()) {
                    Ok(Some(probe)) => {
                        self.probe = Some(probe);
                        break;
                    }
                    Ok(None) => {}
                    Err(error) => failed(&mut self.retry, generation, error),
                }
            }
        }
    }

    pub(super) fn drain(&mut self, db: &HcomDb, store: &Store<'_>) {
        if let Some(probe) = &self.probe {
            probe.cancel.store(true, Ordering::Relaxed);
        }
        self.active.retain(|_, active| active.session.ready());
        let deadline = Instant::now() + DRAIN;
        while (!self.active.is_empty()
            || self
                .probe
                .as_ref()
                .and_then(|probe| probe.result.as_ref())
                .is_some_and(|result| !result.is_finished()))
            && Instant::now() < deadline
        {
            self.active.retain(|_, active| {
                matches!(
                    active
                        .session
                        .poll(true, &mut HostInbox::new(db, store, &active.binding)),
                    Ok(None)
                )
            });
            thread::sleep(STEP);
        }
        self.active.clear();
        if let Some(mut probe) = self.probe.take()
            && probe.result.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(result) = probe.result.take()
        {
            let _ = result.join();
        }
    }
}

fn probe_order<'a>(
    desired: &'a [String],
    last_attempt: Option<&str>,
) -> impl Iterator<Item = &'a String> + use<'a> {
    let pivot = last_attempt.map_or(0, |last| {
        desired.partition_point(|entry| entry.as_str() <= last)
    });
    desired[pivot..].iter().chain(&desired[..pivot])
}

fn start_probe(
    store: &Store<'_>,
    generation: &str,
    adapter: Option<Arc<Adapter>>,
) -> Result<Option<Probe>> {
    let Some((worker, plan)) = store.load_running_bridge(generation)? else {
        return Ok(None);
    };
    let cancel = Arc::new(AtomicBool::new(false));
    let stop = Arc::clone(&cancel);
    let result = thread::Builder::new()
        .name("sandbox-route-probe".into())
        .spawn(move || {
            let adapter = match adapter {
                Some(adapter) => adapter,
                None => Arc::new(Adapter::preflight_until(
                    plan.profile.clone(),
                    &plan.qualification,
                    Some(&stop),
                )?),
            };
            adapter.verify_owned_target_until(&plan.sandbox_name, &worker, Some(&stop))?;
            Ok(Prepared {
                worker,
                plan,
                adapter,
            })
        })?;
    Ok(Some(Probe {
        generation: generation.into(),
        cancel,
        result: Some(result),
    }))
}

fn failed(retry: &mut BTreeMap<String, Retry>, generation: &str, error: anyhow::Error) {
    // Pacing closes a working connection until its window reopens. Retry then,
    // without growing the backoff that guards against inadmissible traffic.
    let paced = error
        .downcast_ref::<QuotaExceeded>()
        .is_some_and(QuotaExceeded::is_pacing);
    let (wait, delay) = if paced {
        (PACING_RETRY, RETRY)
    } else {
        let delay = retry
            .get(generation)
            .map_or(RETRY, |retry| (retry.delay * 2).min(MAX_RETRY));
        (delay, delay)
    };
    retry.insert(
        generation.into(),
        Retry {
            until: Instant::now() + wait,
            delay,
        },
    );
    crate::log::log_warn(
        "sandbox",
        "bridge.route",
        &format!("{generation}: {error:#}"),
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::controller::RunState;
    use crate::sandbox::directory::{Access, Placement};
    use crate::sandbox::openshell::{Fingerprint, VmAllocation};

    #[test]
    fn pacing_failures_retry_after_the_window_without_growing_the_backoff() {
        let mut retry = BTreeMap::new();
        let paced = || anyhow::Error::from(QuotaExceeded::pacing()).context("route");
        for _ in 0..4 {
            let before = Instant::now();
            failed(&mut retry, "g", paced());
            let entry = &retry["g"];
            assert_eq!(entry.delay, RETRY);
            assert!(entry.until >= before + PACING_RETRY);
            assert!(entry.until <= Instant::now() + PACING_RETRY);
        }
        failed(&mut retry, "g", anyhow::anyhow!("exec failed"));
        assert_eq!(retry["g"].delay, RETRY * 2);
        failed(&mut retry, "g", anyhow::anyhow!("exec failed"));
        assert_eq!(retry["g"].delay, RETRY * 4);
        failed(&mut retry, "g", paced());
        assert_eq!(retry["g"].delay, RETRY);
    }

    #[test]
    fn eligible_probes_continue_after_the_last_attempt_even_if_earlier_retries_are_due() {
        let desired = ["a".into(), "c".into(), "d".into()];
        let order = |last| {
            probe_order(&desired, last)
                .map(String::as_str)
                .collect::<Vec<_>>()
        };
        assert_eq!(order(None), ["a", "c", "d"]);
        assert_eq!(order(Some("a")), ["c", "d", "a"]);
        assert_eq!(order(Some("b")), ["c", "d", "a"]);
        assert_eq!(order(Some("d")), ["a", "c", "d"]);
    }

    #[test]
    fn controller_routes_require_an_unchanged_plan_and_running_owner_generation() {
        let root = tempfile::tempdir().unwrap();
        let db = HcomDb::open_at(&root.path().join("hcom.db")).unwrap();
        let store = Store::initialize(&db).unwrap();
        let team = store.create_team(None).unwrap();
        let access = Access::Controller(team.external_controller.as_ref().unwrap());
        let worker = store
            .reserve_worker(
                &team.id,
                access,
                "worker",
                crate::tool::Tool::Claude,
                Placement {
                    gateway: "gateway",
                    workspace: "default",
                    sandbox: "vm-id",
                    incarnation: &uuid::Uuid::new_v4().to_string(),
                },
            )
            .unwrap();
        let generation = &worker.binding.worker.generation;
        let mut plan = BridgePlan {
            profile: Profile {
                gateway: "gateway".into(),
                workspace: "default".into(),
                endpoint: "http://127.0.0.1:8791".into(),
                cli: "/fixture/openshell".into(),
                gateway_binary: "/fixture/gateway".into(),
                gateway_config: "/fixture/gateway.toml".into(),
                driver_binary: "/fixture/driver".into(),
                config_root: "/fixture/config".into(),
                state_root: "/fixture/state".into(),
            },
            qualification: Qualification {
                fingerprint: Fingerprint {
                    gateway: "gateway".into(),
                    workspace: "default".into(),
                    endpoint: "http://127.0.0.1:8791".into(),
                    cli_sha256: String::new(),
                    gateway_sha256: String::new(),
                    driver_sha256: String::new(),
                    configuration_sha256: String::new(),
                    cli_version: "openshell 0.1.7".into(),
                    gateway_version: "0.1.7".into(),
                    driver_name: "openshell-driver-vm".into(),
                    driver_version: "0.1.7".into(),
                    vm: VmAllocation {
                        vcpus: 3,
                        mem_mib: 2560,
                    },
                },
                measured_stdin_bytes: Some(4 * 1024 * 1024),
            },
            sandbox_name: "fixture".into(),
            guest_hcom: "/fixture/hcom".into(),
            guest_manifest: "/fixture/manifest.json".into(),
            startup_key: [7; 32],
        };
        let base_id = "a".repeat(40);
        let base = format!("# v2 git bundle\n{base_id} refs/heads/main\n\nPACK fixture");
        let snapshot = LaunchSnapshot::capture("fixture-repo", &base_id, base.as_bytes()).unwrap();
        let other_snapshot =
            LaunchSnapshot::capture("other-repo", &base_id, base.as_bytes()).unwrap();
        let name = &worker.binding.worker.worker;
        let error = worker_status(db.conn(), name).unwrap_err();
        assert!(error.to_string().contains("see the retained attempt"));
        store
            .set_run_work(generation, RunState::Running, false)
            .unwrap();
        assert!(store.register_bridge(&worker, &plan, &snapshot).is_err());
        store
            .set_run_work(generation, RunState::Provisioning, false)
            .unwrap();
        store.register_bridge(&worker, &plan, &snapshot).unwrap();
        store.register_bridge(&worker, &plan, &snapshot).unwrap();
        let (captured_worker, captured_plan) = load_status_route(db.conn(), name).unwrap();
        assert_eq!(captured_worker, worker);
        assert!(captured_plan == plan);
        let view = worker_status(db.conn(), name).unwrap();
        assert_eq!(view["worker"], *name);
        assert_eq!(view["run_state"], "provisioning");
        assert!(view["gateway_phase"].is_null());
        assert!(view["gateway_error"].is_string());
        assert_eq!(view["bridge"]["connection"], "unknown");
        assert!(
            store
                .register_bridge(&worker, &plan, &other_snapshot)
                .is_err()
        );
        assert!(store.running_bridges().unwrap().is_empty());
        let route = serde_json::to_string(&worker.binding).unwrap();
        db.conn()
            .execute(
                "INSERT INTO sandbox_result_requests
                 (request, route, requester, requester_generation, thread, request_event,
                  final_event, outcome)
             VALUES ('request', ?1, 'owner', 'host', 'work', 1, 2, 'completed'),
                    ('other', ?1, 'owner', 'host', 'work', 3, 4, 'failed')",
                [&route],
            )
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO sandbox_result_artifacts (request, route, required)
             VALUES ('request', ?1, 1), ('other', ?1, 1)",
                [&route],
            )
            .unwrap();
        assert!(
            store.resolve_artifact_probe(2).is_err(),
            "worker is not running"
        );

        store
            .set_run_work(generation, RunState::Running, false)
            .unwrap();
        let pin = store.resolve_artifact_probe(2).unwrap();
        assert_eq!(pin.0, "request");
        let descriptor = ArtifactDescriptor {
            base_commit: "a".repeat(40),
            result_commit: "b".repeat(40),
            bytes: 100,
            sha256: "c".repeat(64),
        };
        let mut different = descriptor.clone();
        different.bytes += 1;
        assert!(store.collection_descriptor(2, None).is_err());
        assert!(
            store
                .collection_descriptor(2, Some(descriptor.clone()))
                .is_err()
        );
        db.conn()
            .execute(
                "INSERT INTO sandbox_reported_artifacts VALUES ('request', ?, 3, ?)",
                params![route, serde_json::to_string(&descriptor).unwrap()],
            )
            .unwrap();
        assert!(
            store
                .collection_descriptor(2, Some(different.clone()))
                .is_err()
        );
        db.conn()
            .execute(
                "UPDATE sandbox_reported_artifacts SET report_event = 2 WHERE request = 'request'",
                [],
            )
            .unwrap();
        assert_eq!(
            store.collection_descriptor(2, None).unwrap(),
            (descriptor.clone(), Some(snapshot))
        );
        assert_eq!(
            store
                .collection_descriptor(2, Some(descriptor.clone()))
                .unwrap()
                .0,
            descriptor
        );
        assert!(store.collection_descriptor(2, Some(different)).is_err());
        db.conn()
            .execute(
                "UPDATE sandbox_result_requests SET final_event = 2, outcome = 'completed'
             WHERE request = 'other'",
                [],
            )
            .unwrap();
        assert!(
            store.resolve_artifact_probe(2).is_err(),
            "ambiguous report event"
        );
        assert!(store.collection_descriptor(2, Some(descriptor)).is_err());
        db.conn()
            .execute(
                "UPDATE sandbox_result_requests SET final_event = 4, outcome = 'failed'
             WHERE request = 'other'",
                [],
            )
            .unwrap();
        assert!(store.resolve_artifact_probe(4).is_err(), "failed report");
        assert!(
            store.resolve_artifact_probe(3).is_err(),
            "request instead of report"
        );
        db.conn()
            .execute(
                "UPDATE sandbox_result_artifacts SET required = 0 WHERE request = 'request'",
                [],
            )
            .unwrap();
        assert!(
            store.resolve_artifact_probe(2).is_err(),
            "report requires no artifact"
        );
        db.conn()
            .execute(
                "UPDATE sandbox_result_artifacts SET required = 1
             WHERE request = 'request'",
                [],
            )
            .unwrap();
        assert_eq!(
            store.running_bridges().unwrap().as_slice(),
            std::slice::from_ref(generation)
        );
        assert!(
            store
                .load_running_bridge(generation)
                .unwrap()
                .is_some_and(|saved| saved.0 == worker && saved.1 == plan)
        );
        let snapshot = LaunchSnapshot::for_generation(db.conn(), generation)
            .unwrap()
            .unwrap();
        store.register_bridge(&worker, &plan, &snapshot).unwrap();
        plan.startup_key[0] = 8;
        assert!(store.register_bridge(&worker, &plan, &snapshot).is_err());
        assert!(store.resolve_artifact_probe(2).unwrap() == pin);
        store.fail_bundle(2, &pin, "fixture failure").unwrap();
        let commits = (base_id.as_str(), "result");
        let base_bytes = base.as_bytes();
        let base_path = root.path().join("base.bundle");
        let base_info = crate::sandbox::artifact_git::BaseBundleInfo {
            bytes: base_bytes.len() as u64,
            sha256: hash_bytes(base_bytes),
        };
        let other_base_info = crate::sandbox::artifact_git::BaseBundleInfo {
            bytes: b"other-base-bundle".len() as u64,
            sha256: hash_bytes(b"other-base-bundle"),
        };
        let diff_base_info = crate::sandbox::artifact_git::BaseBundleInfo {
            bytes: b"different".len() as u64,
            sha256: hash_bytes(b"different"),
        };
        assert!(
            store
                .commit_bundle(
                    2,
                    &pin,
                    ("wrong-base", "result"),
                    &base_path,
                    &base_info,
                    b"result bundle"
                )
                .is_err()
        );
        assert!(
            store
                .commit_bundle(
                    2,
                    &pin,
                    commits,
                    &base_path,
                    &other_base_info,
                    b"result bundle"
                )
                .is_err()
        );
        let digest = crate::sandbox::openshell::hash_bytes(b"result bundle");
        let expected = (b"result bundle".len(), digest.as_str());
        let transfer_id = store
            .commit_bundle(2, &pin, commits, &base_path, &base_info, b"result bundle")
            .unwrap();
        assert_eq!(
            store
                .commit_bundle(2, &pin, commits, &base_path, &base_info, b"result bundle")
                .unwrap(),
            transfer_id
        );
        assert!(
            store
                .commit_bundle(2, &pin, commits, &base_path, &base_info, b"different")
                .is_err()
        );
        store.fail_bundle(2, &pin, "fixture failure").unwrap();

        store
            .set_run_work(generation, RunState::Stopped, false)
            .unwrap();
        assert!(store.load_running_bridge(generation).unwrap().is_none());
        store
            .set_run_work(generation, RunState::Running, true)
            .unwrap();
        store.retire_worker(access, &worker.binding).unwrap();
        assert!(store.resolve_artifact_probe(2).is_err(), "retired worker");
        assert_eq!(
            LaunchSnapshot::for_generation(db.conn(), generation)
                .unwrap()
                .as_ref(),
            Some(&snapshot)
        );
        assert_eq!(
            store
                .find_verified_bundle(2, commits, &base_info, expected)
                .unwrap(),
            Some(transfer_id)
        );
        assert!(
            store
                .find_verified_bundle(2, commits, &diff_base_info, expected)
                .is_err()
        );
        assert!(
            store.fail_bundle(2, &pin, "fixture failure").is_err(),
            "retired worker cannot change the result"
        );
        assert!(store.running_bridges().unwrap().is_empty());
        assert_eq!(
            db.conn()
                .query_row(
                    "SELECT count(*) FROM sandbox_controller_routes",
                    [],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        assert!(store.register_bridge(&worker, &plan, &snapshot).is_err());
        let work: (String, bool) = db
            .conn()
            .query_row(
                "SELECT state, artifact_pending FROM sandbox_controller_work WHERE run_key = ?",
                [generation],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(work, ("terminal".into(), true));
        assert!(
            store
                .set_run_work(generation, RunState::Running, false)
                .is_err()
        );
    }
}
