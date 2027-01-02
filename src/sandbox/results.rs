//! Durable final-report reservations for requests assigned by a host.

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, Transaction, params};

use super::admission::{Limits, record_bytes};
use super::protocol::{Binding, Intent, MAX_FINAL_FRAME, Message};

mod validation;
mod wait;
pub(super) use validation::record_host_check;
pub(crate) use wait::{ReportState, ReportWait};

pub(super) const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS sandbox_result_requests (
        request TEXT NOT NULL,
        route TEXT NOT NULL,
        requester TEXT NOT NULL,
        requester_generation TEXT NOT NULL,
        thread TEXT NOT NULL,
        request_event INTEGER NOT NULL,
        final_id TEXT,
        final_event INTEGER,
        outcome TEXT,
        PRIMARY KEY (request, route)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_initial_requests (
        route TEXT PRIMARY KEY NOT NULL,
        request TEXT NOT NULL
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_result_expected (
        request TEXT NOT NULL,
        route TEXT NOT NULL,
        reporter TEXT NOT NULL,
        reporter_generation TEXT NOT NULL,
        thread TEXT NOT NULL,
        final_event INTEGER,
        PRIMARY KEY (request, route)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_result_artifacts (
        request TEXT NOT NULL,
        route TEXT NOT NULL,
        required INTEGER NOT NULL CHECK (required IN (0, 1)),
        transfer_id TEXT,
        failure TEXT,
        CHECK (transfer_id IS NULL OR (length(transfer_id) BETWEEN 1 AND 128
                                       AND transfer_id NOT GLOB '*[^A-Za-z0-9_.-]*')),
        CHECK (failure IS NULL OR length(CAST(failure AS BLOB)) BETWEEN 1 AND 1024),
        CHECK (transfer_id IS NULL OR failure IS NULL),
        CHECK (required = 1 OR (transfer_id IS NULL AND failure IS NULL)),
        FOREIGN KEY (request, route) REFERENCES sandbox_result_requests (request, route)
            DEFERRABLE INITIALLY DEFERRED,
        PRIMARY KEY (request, route)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_verified_bundles (
        id TEXT PRIMARY KEY NOT NULL,
        request TEXT NOT NULL,
        route TEXT NOT NULL,
        base_commit TEXT NOT NULL,
        result_commit TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        base_bundle BLOB,
        base_bundle_path TEXT,
        base_bytes INTEGER CHECK (base_bytes IS NULL OR base_bytes > 0),
        base_sha256 TEXT,
        result_bundle BLOB NOT NULL,
        CHECK (
            base_bundle IS NOT NULL
            OR (base_bundle_path IS NOT NULL AND base_bytes IS NOT NULL AND base_sha256 IS NOT NULL)
        ),
        UNIQUE (request, route),
        FOREIGN KEY (request, route) REFERENCES sandbox_result_artifacts (request, route)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_reported_artifacts (
        request TEXT NOT NULL,
        route TEXT NOT NULL,
        report_event INTEGER NOT NULL UNIQUE,
        descriptor TEXT NOT NULL,
        PRIMARY KEY (request, route),
        FOREIGN KEY (request, route) REFERENCES sandbox_result_artifacts (request, route)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_host_validation (
        id INTEGER PRIMARY KEY,
        transfer_id TEXT NOT NULL REFERENCES sandbox_verified_bundles(id) ON DELETE CASCADE,
        observer TEXT NOT NULL,
        observer_created_at REAL NOT NULL,
        observed_at INTEGER NOT NULL,
        environment TEXT NOT NULL,
        summary TEXT NOT NULL,
        UNIQUE (transfer_id, observer, observer_created_at, environment, summary)
    ) STRICT;
";

pub(super) fn ensure_schema(tx: &Transaction<'_>) -> Result<()> {
    let table_exists: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
         WHERE type = 'table' AND name = 'sandbox_verified_bundles')",
        [],
        |row| row.get(0),
    )?;
    let needs_migration = if table_exists {
        !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('sandbox_verified_bundles')
             WHERE name = 'base_bundle_path')",
            [],
            |row| row.get::<_, bool>(0),
        )?
    } else {
        false
    };
    if !needs_migration {
        tx.execute_batch(SCHEMA)?;
        return Ok(());
    }
    let has_validation: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
         WHERE type = 'table' AND name = 'sandbox_host_validation')",
        [],
        |row| row.get(0),
    )?;
    let has_grants: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
         WHERE type = 'table' AND name = 'sandbox_artifact_grants')",
        [],
        |row| row.get(0),
    )?;
    if has_validation {
        tx.execute_batch(
            "ALTER TABLE sandbox_host_validation RENAME TO sandbox_host_validation_legacy;",
        )?;
    }
    if has_grants {
        tx.execute_batch(
            "ALTER TABLE sandbox_artifact_grants RENAME TO sandbox_artifact_grants_legacy;",
        )?;
    }
    tx.execute_batch(
        "ALTER TABLE sandbox_verified_bundles RENAME TO sandbox_verified_bundles_legacy;",
    )?;
    tx.execute_batch(SCHEMA)?;
    tx.execute_batch(
        "INSERT INTO sandbox_verified_bundles
            (id, request, route, base_commit, result_commit, sha256,
             base_bundle, base_bundle_path, base_bytes, base_sha256, result_bundle)
         SELECT id, request, route, base_commit, result_commit, sha256,
                base_bundle, NULL,
                CASE WHEN length(base_bundle) > 0 THEN length(base_bundle) ELSE NULL END,
                NULL, result_bundle
         FROM sandbox_verified_bundles_legacy;",
    )?;
    if has_validation {
        tx.execute_batch(
            "INSERT INTO sandbox_host_validation
                (id, transfer_id, observer, observer_created_at, observed_at, environment, summary)
             SELECT id, transfer_id, observer, observer_created_at, observed_at, environment, summary
             FROM sandbox_host_validation_legacy;
             DROP TABLE sandbox_host_validation_legacy;",
        )?;
    }
    if has_grants {
        #[cfg(unix)]
        tx.execute_batch(super::artifact_requests::GRANTS_SCHEMA)?;
        #[cfg(not(unix))]
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS sandbox_artifact_grants (
                destination TEXT NOT NULL REFERENCES sandbox_workers(generation),
                transfer_id TEXT NOT NULL REFERENCES sandbox_verified_bundles(id) ON DELETE CASCADE,
                PRIMARY KEY (destination, transfer_id)
            ) STRICT;",
        )?;
        tx.execute_batch(
            "INSERT INTO sandbox_artifact_grants (destination, transfer_id)
             SELECT destination, transfer_id FROM sandbox_artifact_grants_legacy;
             DROP TABLE sandbox_artifact_grants_legacy;",
        )?;
    }
    tx.execute_batch("DROP TABLE sandbox_verified_bundles_legacy;")?;
    Ok(())
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub(crate) enum ArtifactPolicy {
    None,
    Required,
}

impl ArtifactPolicy {
    pub(super) fn required(self) -> bool {
        matches!(self, Self::Required)
    }
}

pub(super) fn declare_artifacts(
    tx: &Transaction<'_>,
    binding: &Binding,
    message: &Message,
    policy: ArtifactPolicy,
) -> Result<()> {
    ensure!(
        message.payload.assigned_result,
        "artifact policy needs a reserved request"
    );
    tx.execute(
        "INSERT INTO sandbox_result_artifacts (request, route, required) VALUES (?, ?, ?)",
        params![
            serde_json::to_string(&message.id)?,
            serde_json::to_string(binding)?,
            policy.required()
        ],
    )?;
    Ok(())
}

pub(super) fn requires_retention(tx: &Transaction<'_>, route: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM sandbox_result_artifacts a
             JOIN sandbox_result_requests r ON r.route = a.route AND r.request = a.request
             WHERE a.route = ? AND a.required = 1
               AND NOT EXISTS (
                   SELECT 1 FROM sandbox_verified_bundles v
                   WHERE v.request = a.request AND v.route = a.route AND v.id = a.transfer_id
               )
               AND (r.final_event IS NULL OR r.outcome = 'completed')
               AND NOT EXISTS (
                   SELECT 1 FROM sandbox_outbox o
                   WHERE o.route = a.route AND o.event_id = r.request_event AND o.rejected = 1
               )
         )",
        [route],
        |row| row.get(0),
    )?)
}

// Count the complete encoded report, the local journal projection, and the
// request/result ledger metadata. The charge stays fixed through acceptance
// and retention, even when the report is smaller.
const RESERVED_BYTES: i64 = (2 * MAX_FINAL_FRAME + 4096) as i64;

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(super) struct InvalidFinal(pub &'static str);

#[derive(Debug, thiserror::Error)]
#[error("sandbox peer result has no matching open inbox reservation")]
pub(super) struct MissingReturnReservation;

#[derive(Debug, thiserror::Error)]
#[error("sandbox worker already has an initial request")]
pub(super) struct InitialRequestExists;

pub(super) fn register_initial(
    tx: &Transaction<'_>,
    binding: &Binding,
    message: &Message,
) -> Result<()> {
    ensure!(
        message.payload.assigned_result && message.payload.reply_to.is_none(),
        "sandbox initial prompt must be a new assigned request"
    );
    let inserted = tx.execute(
        "INSERT INTO sandbox_initial_requests VALUES (?, ?) ON CONFLICT(route) DO NOTHING",
        params![
            serde_json::to_string(binding)?,
            serde_json::to_string(&message.id)?
        ],
    )?;
    ensure!(inserted == 1, InitialRequestExists);
    Ok(())
}

pub(super) fn add_report_metadata(sandbox: &mut serde_json::Value, message: &Message) {
    let Some(outcome) = message.payload.result else {
        return;
    };
    sandbox["result"] = serde_json::json!(outcome);
    if !message.payload.validation.is_empty() {
        sandbox["validation"] = serde_json::json!({
            "source": "worker_reported",
            "claims": message.payload.validation,
        });
    }
    if let Some(descriptor) = &message.payload.artifact {
        sandbox["reported_artifact"] = serde_json::json!({
            "source": "worker_reported",
            "descriptor": descriptor,
        });
    }
}

/// Reserve before the assignment is visible, on the host at enqueue and on
/// the worker when the authenticated host request reaches its private inbox.
pub(super) fn reserve(
    tx: &Transaction<'_>,
    limits: Limits,
    binding: &Binding,
    message: &Message,
    event_id: i64,
) -> Result<()> {
    let payload = &message.payload;
    if !payload.assigned_result && !payload.expects_result {
        return Ok(());
    }
    let (Intent::Request, Some(thread)) = (payload.intent, &payload.thread) else {
        anyhow::bail!("sandbox result assignment is missing request metadata");
    };
    let requester_generation = if payload.expects_result {
        &message.id.origin.generation
    } else {
        payload
            .sender_routing_generation
            .as_ref()
            .context("sandbox requester generation is missing")?
    };
    limits.charge_history(tx, binding, RESERVED_BYTES)?;
    tx.execute(
        "INSERT INTO sandbox_result_requests
          (request, route, requester, requester_generation, thread, request_event)
         VALUES (?, ?, ?, ?, ?, ?)",
        params![
            serde_json::to_string(&message.id)?,
            serde_json::to_string(binding)?,
            message.id.origin.worker,
            requester_generation,
            thread,
            event_id,
        ],
    )?;
    Ok(())
}

/// The requesting guest prepays the local inbox leg before publishing its send.
pub(super) fn expect_return(
    tx: &Transaction<'_>,
    limits: Limits,
    binding: &Binding,
    message: &Message,
) -> Result<()> {
    if !message.payload.expects_result {
        return Ok(());
    }
    ensure!(
        message.id.origin == binding.worker,
        "sandbox peer request sender mismatch"
    );
    limits.charge_history(tx, binding, RESERVED_BYTES)?;
    tx.execute(
        "INSERT INTO sandbox_result_expected (request, route, reporter, reporter_generation, thread)
         VALUES (?, ?, ?, ?, ?)",
        params![
            serde_json::to_string(&message.id)?,
            serde_json::to_string(binding)?,
            message.payload.target,
            message.payload.target_generation,
            message.payload.thread,
        ],
    )?;
    Ok(())
}

pub(super) fn reserve_forwarded(
    tx: &Transaction<'_>,
    limits: Limits,
    source: &Binding,
    destination: &Binding,
    message: &Message,
    event_id: i64,
) -> Result<()> {
    if message.payload.expects_result {
        reserve(tx, limits, destination, message, event_id)?;
        // Prepay the return hop on the host under the requester's route.
        limits.charge_history(tx, source, RESERVED_BYTES)?;
    }
    Ok(())
}

pub(super) fn accept_return(
    tx: &Transaction<'_>,
    binding: &Binding,
    message: &Message,
    event_id: i64,
    wire_bytes: i64,
) -> Result<()> {
    ensure!(
        message.payload.addresses(&binding.worker),
        MissingReturnReservation
    );
    check_size(tx, wire_bytes, event_id)?;
    let changed = tx.execute(
        "UPDATE sandbox_result_expected SET final_event = ?
         WHERE request = ? AND route = ? AND reporter = ? AND reporter_generation = ?
           AND thread = ? AND final_event IS NULL",
        params![
            event_id,
            serde_json::to_string(&message.payload.reply_to)?,
            serde_json::to_string(binding)?,
            message.id.origin.worker,
            message.id.origin.generation,
            message.payload.thread,
        ],
    )?;
    ensure!(changed == 1, MissingReturnReservation);
    Ok(())
}

pub(super) fn check_size(tx: &Transaction<'_>, wire_bytes: i64, event_id: i64) -> Result<()> {
    ensure!(
        record_bytes(tx, wire_bytes, event_id)? <= RESERVED_BYTES,
        InvalidFinal("sandbox final report exceeds its reservation")
    );
    Ok(())
}

fn submitted_event(
    tx: &Transaction<'_>,
    binding: &Binding,
    message: &Message,
) -> Result<Option<i64>> {
    let payload = &message.payload;
    ensure!(
        message.id.origin == binding.worker,
        InvalidFinal("sandbox final report sender is not the assigned worker")
    );
    let existing = tx
        .query_row(
            "SELECT r.final_event FROM sandbox_result_requests r
             WHERE r.request = ? AND r.route = ? AND r.requester = ? AND r.requester_generation = ?
               AND r.thread = ?
               AND NOT EXISTS (SELECT 1 FROM sandbox_outbox o
                 WHERE o.event_id = r.request_event AND o.route = r.route AND o.rejected = 1)",
            params![
                serde_json::to_string(&payload.reply_to)?,
                serde_json::to_string(binding)?,
                payload.target,
                payload.target_generation,
                payload.thread,
            ],
            |row| row.get(0),
        )
        .optional()?;
    existing.ok_or_else(|| {
        InvalidFinal("sandbox final report has no matching request reservation").into()
    })
}

pub(super) fn check(tx: &Transaction<'_>, binding: &Binding, message: &Message) -> Result<()> {
    ensure!(
        submitted_event(tx, binding, message)?.is_none(),
        InvalidFinal("sandbox request already has an accepted final report")
    );
    let payload = &message.payload;
    if payload.artifact.is_some() || payload.result == Some(super::protocol::Outcome::Completed) {
        let (required, base): (bool, Option<String>) = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM sandbox_result_artifacts
                           WHERE request = ?1 AND route = ?2 AND required = 1),
                    (SELECT base_commit FROM sandbox_launch_snapshots WHERE generation = ?3)",
            params![
                serde_json::to_string(&payload.reply_to)?,
                serde_json::to_string(binding)?,
                binding.worker.generation,
            ],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        ensure!(
            payload.artifact.is_none() || required,
            InvalidFinal("sandbox artifact was not required by the host request")
        );
        if let (true, Some(base)) = (required, base) {
            let artifact = payload.artifact.as_ref().ok_or(InvalidFinal(
                "completed artifact report must include an authenticated artifact descriptor",
            ))?;
            ensure!(
                artifact.base_commit == base,
                InvalidFinal("completed artifact report names a different launch snapshot base")
            );
        }
    }
    Ok(())
}

pub(super) fn record_reported_artifact(
    tx: &Transaction<'_>,
    binding: &Binding,
    message: &Message,
    event_id: i64,
) -> Result<()> {
    if let Some(descriptor) = &message.payload.artifact {
        tx.execute(
            "INSERT INTO sandbox_reported_artifacts (request, route, report_event, descriptor)
             VALUES (?, ?, ?, ?)",
            params![
                serde_json::to_string(&message.payload.reply_to)?,
                serde_json::to_string(binding)?,
                event_id,
                serde_json::to_string(descriptor)?
            ],
        )?;
    }
    Ok(())
}

/// Retain a rejected attempt in ordinary history before reusing the slot.
pub(super) fn prepare_submission(
    tx: &Transaction<'_>,
    limits: Limits,
    binding: &Binding,
    message: &Message,
) -> Result<()> {
    let Some(event_id) = submitted_event(tx, binding, message)? else {
        return Ok(());
    };
    let route = serde_json::to_string(binding)?;
    let bytes: i64 = tx
        .query_row(
            "SELECT wire_bytes FROM sandbox_outbox
         WHERE route = ? AND event_id = ? AND final_report = 1 AND rejected = 1",
            params![route, event_id],
            |row| row.get(0),
        )
        .optional()?
        .context("sandbox request already has a pending or accepted final report")?;
    limits
        .record(tx, binding, bytes, event_id, None)
        .context("cannot retain the rejected final and queue a correction")?;
    let changed = tx.execute(
        "UPDATE sandbox_result_requests SET final_id = NULL, final_event = NULL, outcome = NULL
         WHERE request = ? AND route = ?
           AND NOT EXISTS (
                SELECT 1 FROM sandbox_verified_bundles v
                WHERE v.request = sandbox_result_requests.request
                  AND v.route = sandbox_result_requests.route
           )",
        params![serde_json::to_string(&message.payload.reply_to)?, route],
    )?;
    ensure!(
        changed == 1,
        InvalidFinal("a verified artifact pins the final report")
    );
    Ok(())
}

/// Called after authorization in the same write transaction. Normal inbox
/// replay is resolved before reaching this operation.
pub(super) fn settle(
    tx: &Transaction<'_>,
    binding: &Binding,
    message: &Message,
    event_id: i64,
    wire_bytes: i64,
) -> Result<()> {
    let outcome = message.payload.result.expect("final report");
    check_size(tx, wire_bytes, event_id)?;
    let changed = tx.execute(
        "UPDATE sandbox_result_requests SET final_id = ?, final_event = ?, outcome = ?
         WHERE request = ? AND route = ? AND requester = ? AND requester_generation = ?
           AND thread = ? AND final_event IS NULL",
        params![
            serde_json::to_string(&message.id)?,
            event_id,
            outcome.as_str(),
            serde_json::to_string(&message.payload.reply_to)?,
            serde_json::to_string(binding)?,
            message.payload.target,
            message.payload.target_generation,
            message.payload.thread,
        ],
    )?;
    ensure!(changed == 1, "sandbox final report reservation changed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn migrates_legacy_verified_bundles_and_preserves_foreign_keys() {
        let mut conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE sandbox_workers (generation TEXT PRIMARY KEY NOT NULL) STRICT;
             CREATE TABLE sandbox_result_requests (
                 request TEXT NOT NULL, route TEXT NOT NULL, requester TEXT NOT NULL,
                 requester_generation TEXT NOT NULL, thread TEXT NOT NULL,
                 request_event INTEGER NOT NULL, final_id TEXT, final_event INTEGER, outcome TEXT,
                 PRIMARY KEY (request, route)
             ) STRICT;
             CREATE TABLE sandbox_result_artifacts (
                 request TEXT NOT NULL, route TEXT NOT NULL, required INTEGER NOT NULL,
                 transfer_id TEXT, failure TEXT,
                 PRIMARY KEY (request, route)
             ) STRICT;
             CREATE TABLE sandbox_verified_bundles (
                 id TEXT PRIMARY KEY NOT NULL,
                 request TEXT NOT NULL,
                 route TEXT NOT NULL,
                 base_commit TEXT NOT NULL,
                 result_commit TEXT NOT NULL,
                 sha256 TEXT NOT NULL,
                 base_bundle BLOB NOT NULL,
                 result_bundle BLOB NOT NULL,
                 UNIQUE (request, route),
                 FOREIGN KEY (request, route) REFERENCES sandbox_result_artifacts (request, route)
             ) STRICT;
             CREATE TABLE sandbox_host_validation (
                 id INTEGER PRIMARY KEY,
                 transfer_id TEXT NOT NULL REFERENCES sandbox_verified_bundles(id) ON DELETE CASCADE,
                 observer TEXT NOT NULL,
                 observer_created_at REAL NOT NULL,
                 observed_at INTEGER NOT NULL,
                 environment TEXT NOT NULL,
                 summary TEXT NOT NULL,
                 UNIQUE (transfer_id, observer, observer_created_at, environment, summary)
             ) STRICT;
             CREATE TABLE sandbox_artifact_grants (
                 destination TEXT NOT NULL REFERENCES sandbox_workers(generation),
                 transfer_id TEXT NOT NULL REFERENCES sandbox_verified_bundles(id) ON DELETE CASCADE,
                 PRIMARY KEY (destination, transfer_id)
             ) STRICT;
             INSERT INTO sandbox_workers VALUES ('dest-gen');
             INSERT INTO sandbox_result_artifacts VALUES ('req-1', 'route-1', 1, 'legacy-id', NULL);
             INSERT INTO sandbox_result_artifacts VALUES ('req-2', 'route-2', 1, 'disk-id', NULL);
             INSERT INTO sandbox_verified_bundles VALUES
                 ('legacy-id', 'req-1', 'route-1', 'aaa', 'bbb', 'ccc', x'0102', x'0304');
             INSERT INTO sandbox_host_validation VALUES
                 (1, 'legacy-id', 'obs', 1.0, 2, 'env', 'ok');
             INSERT INTO sandbox_artifact_grants VALUES ('dest-gen', 'legacy-id');",
        )
        .unwrap();

        let tx = conn.transaction().unwrap();
        ensure_schema(&tx).unwrap();
        // Idempotent second call.
        ensure_schema(&tx).unwrap();
        tx.commit().unwrap();

        // Legacy row & both FK children survive intact.
        let legacy: (Vec<u8>, Option<String>, Option<i64>) = conn
            .query_row(
                "SELECT base_bundle, base_bundle_path, base_bytes FROM sandbox_verified_bundles WHERE id = 'legacy-id'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(legacy, (vec![1, 2], None, Some(2)));
        let grants: i64 = conn
            .query_row("SELECT count(*) FROM sandbox_artifact_grants", [], |r| {
                r.get(0)
            })
            .unwrap();
        let validations: i64 = conn
            .query_row("SELECT count(*) FROM sandbox_host_validation", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!((grants, validations), (1, 1));

        // Verify foreign_keys still point to sandbox_verified_bundles (not _legacy).
        let bad_fk: Vec<String> = conn
            .prepare("SELECT sql FROM sqlite_schema WHERE name IN ('sandbox_host_validation', 'sandbox_artifact_grants')")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(bad_fk.iter().all(|sql| !sql.contains("_legacy")));

        // New disk-backed row with NULL base_bundle succeeds.
        conn.execute(
            "INSERT INTO sandbox_verified_bundles
                (id, request, route, base_commit, result_commit, sha256,
                 base_bundle, base_bundle_path, base_bytes, base_sha256, result_bundle)
             VALUES ('disk-id', 'req-2', 'route-2', 'aaa', 'bbb', 'ddd',
                     NULL, '/tmp/base.bundle', 2000000000, 'eee', x'05')",
            [],
        )
        .unwrap();

        // Row with neither base_bundle nor base_bundle_path fails CHECK.
        assert!(
            conn.execute(
                "INSERT INTO sandbox_verified_bundles
                    (id, request, route, base_commit, result_commit, sha256,
                     base_bundle, base_bundle_path, base_bytes, base_sha256, result_bundle)
                 VALUES ('bad-id', 'req-2', 'route-2', 'aaa', 'bbb', 'ddd',
                         NULL, NULL, NULL, NULL, x'05')",
                [],
            )
            .is_err()
        );
    }
}
