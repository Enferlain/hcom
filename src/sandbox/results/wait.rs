//! Read the host's authenticated reservation ledger for result waits.

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, params};
use serde_json::{Value, json};

use crate::db::HcomDb;
use crate::sandbox::directory::{HostIdentity, host_recipient_generation, known_worker_name};
use crate::sandbox::protocol::{Binding, MessageId, validate_identifier};
use crate::sandbox::store::{Store, ensure_current_database};
use crate::shared::SenderIdentity;

pub(crate) struct ReportWait {
    binding: Binding,
    request: MessageId,
    request_event: i64,
}

pub(crate) enum ReportState {
    Pending,
    AssignmentDeclined,
    Missing,
    ArtifactsPending(Value),
    ArtifactsFailed(Value),
    Accepted(Value),
}

impl ReportWait {
    /// The caller checks the worker name first, so no missing assignment may
    /// redirect a sandbox wait into ordinary provider recovery.
    pub(crate) fn resolve(
        db: &HcomDb,
        worker: &str,
        thread: &str,
        after_id: i64,
        requester: Option<&SenderIdentity>,
    ) -> Result<Option<Self>> {
        if !known_worker_name(db.conn(), worker)? {
            return Ok(None);
        }
        ensure_current_database(db)?;
        let has_artifact_schema: bool = db.conn().query_row(
            "SELECT count(*) = 4 FROM sqlite_schema WHERE type = 'table'
               AND name IN ('sandbox_result_artifacts', 'sandbox_verified_bundles',
                            'sandbox_launch_snapshots', 'sandbox_host_validation')",
            [],
            |row| row.get(0),
        )?;
        if !has_artifact_schema {
            // Upgrade retained assignments before their first wait on this build.
            Store::initialize(db)?;
        }
        let requester_generation = requester
            .map(|identity| {
                let host = HostIdentity::capture(db, identity)?;
                host_recipient_generation(db.conn(), host.name(), host.created_at())
            })
            .transpose()?;
        let mut stmt = db.conn().prepare(
            "SELECT r.route, r.request, r.request_event
             FROM sandbox_workers w
             JOIN sandbox_result_requests r ON r.route = w.binding
             WHERE w.name = ?1 AND r.thread = ?2 AND r.request_event > ?3
               AND (?4 IS NULL OR (r.requester = ?4 AND r.requester_generation = ?5))
             ORDER BY r.request_event LIMIT 2",
        )?;
        let mut rows = stmt.query(params![
            worker,
            thread,
            after_id,
            requester.map(|identity| &identity.name),
            requester_generation,
        ])?;
        let row = rows
            .next()?
            .context("no sandbox assignment matches this worker, thread, and attempt cursor")?;
        let route: String = row.get(0)?;
        let request: String = row.get(1)?;
        let request_event = row.get(2)?;
        ensure!(
            rows.next()?.is_none(),
            "multiple sandbox assignments match this attempt; use an exclusive cursor for one request"
        );
        let binding: Binding = serde_json::from_str(&route)?;
        binding.validate()?;
        ensure_current_database(db)?;
        Ok(Some(Self {
            binding,
            request: serde_json::from_str(&request)?,
            request_event,
        }))
    }

    pub(crate) fn correlation(&self) -> Value {
        json!({
            "worker": self.binding.worker.worker,
            "generation": self.binding.worker.generation,
            "request": self.request,
            "request_event": self.request_event,
        })
    }

    pub(crate) fn poll(&self, db: &HcomDb) -> Result<ReportState> {
        ensure_current_database(db)?;
        // The guest can report a stop immediately after forwarding a final.
        // Both reads must use the same snapshot to preserve final precedence.
        let view = db.conn().unchecked_transaction()?;
        let route = serde_json::to_string(&self.binding)?;
        let request = serde_json::to_string(&self.request)?;
        let (stopped, declined, final_event, final_id, timestamp, data, artifact) = view
            .query_row(
                "SELECT w.retired OR COALESCE(c.state IN ('stopped', 'terminal'), 0),
                        EXISTS(SELECT 1 FROM sandbox_outbox o
                               WHERE o.event_id = r.request_event AND o.route = r.route
                                 AND o.rejected = 1),
                        r.final_event, r.final_id, e.timestamp, e.data,
                        COALESCE(a.required, 0), v.id,
                        COALESCE(a.failure, CASE WHEN a.transfer_id IS NOT NULL AND v.id IS NULL
                              THEN 'the verified artifact is unavailable in host storage' END),
                        v.base_commit, v.result_commit, v.sha256, s.repository_id,
                        COALESCE((SELECT json_group_array(json_object(
                            'commit', v.result_commit, 'environment', h.environment, 'summary', h.summary,
                            'observer', h.observer, 'observer_created_at', h.observer_created_at,
                            'observed_at', h.observed_at) ORDER BY h.id)
                         FROM sandbox_host_validation h WHERE h.transfer_id = v.id), '[]')
                 FROM sandbox_result_requests r
                 JOIN sandbox_workers w ON w.binding = r.route
                 LEFT JOIN sandbox_controller_work c ON c.run_key = w.generation
                 LEFT JOIN sandbox_launch_snapshots s ON s.generation = w.generation
                 LEFT JOIN events e ON e.id = r.final_event AND e.type = 'message'
                                  AND e.instance = w.name
                 LEFT JOIN sandbox_result_artifacts a ON a.route = r.route AND a.request = r.request
                 LEFT JOIN sandbox_verified_bundles v ON v.route = a.route AND v.request = a.request
                                                     AND v.id = a.transfer_id
                 WHERE r.route = ? AND r.request = ? AND r.request_event = ?",
                params![route, request, self.request_event],
                |row| {
                    Ok((
                        row.get::<_, bool>(0)?,
                        row.get::<_, bool>(1)?,
                        row.get::<_, Option<i64>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        (
                            row.get::<_, bool>(6)?,
                            row.get::<_, Option<String>>(7)?,
                            row.get::<_, Option<String>>(8)?,
                            row.get::<_, Option<String>>(9)?,
                            row.get::<_, Option<String>>(10)?,
                            row.get::<_, Option<String>>(11)?,
                            row.get::<_, Option<String>>(12)?,
                            row.get::<_, String>(13)?,
                        ),
                    ))
                },
            )
            .optional()?
            .context("sandbox request reservation disappeared")?;
        ensure_current_database(db)?;
        let Some(id) = final_event else {
            return Ok(if declined {
                ReportState::AssignmentDeclined
            } else if stopped || crate::sandbox::receipts::guest_reported_stopped(&view, &route)? {
                ReportState::Missing
            } else {
                ReportState::Pending
            });
        };
        let final_id: MessageId =
            serde_json::from_str(&final_id.context("missing sandbox final report ID")?)?;
        let mut data: Value = serde_json::from_str(&data.context("missing sandbox report event")?)?;
        ensure!(
            final_id.origin == self.binding.worker
                && data["_sandbox"]["id"] == json!(final_id)
                && data["_sandbox"]["result"].is_string(),
            "sandbox final report event disagrees with its reservation"
        );
        let text = data["text"].clone();
        data["message"] = text;
        let (required, transfer, failure, base, result, sha256, repository_id, checks) = artifact;
        let (handoff, project): (Value, fn(Value) -> ReportState) =
            if !required || data["_sandbox"]["result"] != "completed" {
                (json!({ "state": "not_required" }), ReportState::Accepted)
            } else if let Some(transfer_id) = transfer {
                validate_identifier(&transfer_id)?;
                let mut ready = json!({ "state": "ready", "transfer_id": transfer_id,
                    "base_commit": base, "result_commit": result, "sha256": sha256 });
                if let Some(repository_id) = repository_id {
                    ready["repository_id"] = json!(repository_id);
                }
                let checks: Vec<Value> = serde_json::from_str(&checks)?;
                if !checks.is_empty() {
                    data["_sandbox"]["host_validation"] =
                        json!({ "source": "host_observed", "checks": checks });
                }
                (ready, ReportState::Accepted)
            } else if let Some(failure) = failure {
                (
                    json!({ "state": "failed", "detail": failure }),
                    ReportState::ArtifactsFailed,
                )
            } else {
                (json!({ "state": "pending" }), ReportState::ArtifactsPending)
            };
        data["_sandbox"]["artifacts"] = handoff;
        let report = json!({
            "id": id,
            "ts": timestamp.context("missing sandbox report timestamp")?,
            "type": "message",
            "instance": self.binding.worker.worker,
            "data": data,
        });
        Ok(project(report))
    }
}
