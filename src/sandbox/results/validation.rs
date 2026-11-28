use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, params};

use crate::db::HcomDb;
use crate::sandbox::directory::{HostIdentity, check_sender};
use crate::sandbox::protocol::{ValidationClaim, validate_identifier};
use crate::sandbox::store::Store;
use crate::shared::time::now_epoch_i64;

const MAX_CHECKS_PER_TRANSFER: i64 = 16;
const MAX_HOST_CHECKS: i64 = 4096;

pub(in crate::sandbox) fn record_host_check(
    name: Option<&str>,
    transfer_id: &str,
    check: &str,
) -> Result<()> {
    let check: ValidationClaim = check.parse().map_err(anyhow::Error::msg)?;
    let db = HcomDb::open()?;
    let identity = crate::identity::resolve_identity(&db, name, None, None, None, None)?;
    let observer = HostIdentity::capture(&db, &identity)?;
    let store = Store::initialize(&db)?;
    let id = store.record_validation(&observer, transfer_id, &check)?;
    println!(
        "{}",
        serde_json::json!({ "transfer_id": transfer_id, "validation_id": id, "source": "host_observed" })
    );
    Ok(())
}

impl Store<'_> {
    /// Record a host participant's check of the exact result commit. The
    /// artifact ledger establishes availability, independent of this record.
    pub(in crate::sandbox) fn record_validation(
        &self,
        observer: &HostIdentity,
        transfer_id: &str,
        check: &ValidationClaim,
    ) -> Result<i64> {
        validate_identifier(transfer_id)?;
        check.validate()?;
        self.write(|tx| {
            let (team, commit): (String, String) = tx
                .query_row(
                    "SELECT w.team, v.result_commit FROM sandbox_verified_bundles v
                     JOIN sandbox_result_artifacts a ON a.request = v.request AND a.route = v.route
                                                     AND a.transfer_id = v.id
                     JOIN sandbox_result_requests r ON r.request = a.request AND r.route = a.route
                     JOIN sandbox_workers w ON w.binding = r.route
                     JOIN sandbox_team_hosts h ON h.team = w.team AND h.name = ?2 AND h.created_at = ?3
                     WHERE v.id = ?1 AND a.required = 1 AND r.outcome = 'completed'
                                     AND r.final_event IS NOT NULL",
                    params![transfer_id, observer.name(), observer.created_at()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?
                // Give the same response for an unavailable or out-of-team transfer.
                .context("no ready transfer for this sandbox team")?;
            check_sender(tx, &team, observer)?;
            ensure!(commit == check.commit, "validation commit differs from the verified result");

            // The transfer already pins the tested commit.
            let fields = params![
                transfer_id,
                observer.name(),
                observer.created_at(),
                check.environment,
                check.summary
            ];
            if let Some(id) = tx
                .query_row(
                    "SELECT id FROM sandbox_host_validation
                     WHERE transfer_id = ?1 AND observer = ?2 AND observer_created_at = ?3
                       AND environment = ?4 AND summary = ?5",
                    fields,
                    |row| row.get(0),
                )
                .optional()?
            {
                return Ok(id);
            }
            let (per_transfer, total): (i64, i64) = tx.query_row(
                "SELECT (SELECT count(*) FROM sandbox_host_validation WHERE transfer_id = ?),
                        (SELECT count(*) FROM sandbox_host_validation)",
                [transfer_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            ensure!(
                per_transfer < MAX_CHECKS_PER_TRANSFER && total < MAX_HOST_CHECKS,
                "sandbox host validation storage is full"
            );
            Ok(tx.query_row(
                "INSERT INTO sandbox_host_validation
                 (transfer_id, observer, observer_created_at, environment, summary, observed_at)
                 VALUES (?, ?, ?, ?, ?, ?) RETURNING id",
                params![
                    transfer_id,
                    observer.name(),
                    observer.created_at(),
                    check.environment,
                    check.summary,
                    now_epoch_i64()
                ],
                |row| row.get(0),
            )?)
        })
    }
}
