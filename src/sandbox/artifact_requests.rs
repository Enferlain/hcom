//! Authorize a transfer on the destination's authenticated bridge. A grant
//! records eligibility to deliver the bundles, independently of delivery.

use anyhow::{Context, Result, ensure};
use rusqlite::{OptionalExtension, Transaction, params};

use crate::db::HcomDb;
use crate::shared::SenderIdentity;

use super::guest_send::enrolled_binding;
use super::protocol::{Binding, validate_transfer_id};
use super::store::Store;

const MAX_GUEST_REQUESTS: i64 = 16;
const MAX_GRANTS_PER_WORKER: i64 = 16;
const MAX_HOST_GRANTS: i64 = 4096;

pub(super) const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS sandbox_guest_artifact_requests (
        binding TEXT NOT NULL,
        transfer_id TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('pending', 'authorized', 'denied')),
        PRIMARY KEY (binding, transfer_id)
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_artifact_grants (
        destination TEXT NOT NULL REFERENCES sandbox_workers(generation),
        transfer_id TEXT NOT NULL REFERENCES sandbox_verified_bundles(id) ON DELETE CASCADE,
        PRIMARY KEY (destination, transfer_id)
    ) STRICT;
";

pub(super) fn run_guest_request(transfer: &str, name: Option<&str>, enqueue: bool) -> Result<()> {
    validate_transfer_id(transfer)?;
    let db = HcomDb::open()?;
    let sender = crate::identity::resolve_identity(&db, name, None, None, None, None)?;
    enrolled_binding(db.conn(), &sender)?;
    let store = Store::initialize(&db)?;
    let state = store.guest_artifact_request(&sender, transfer, enqueue)?;
    println!(
        "{}",
        serde_json::json!({ "transfer_id": transfer, "state": state })
    );
    Ok(())
}

impl Store<'_> {
    pub(super) fn guest_artifact_request(
        &self,
        sender: &SenderIdentity,
        transfer: &str,
        enqueue: bool,
    ) -> Result<String> {
        validate_transfer_id(transfer)?;
        self.write(|tx| {
            let binding = enrolled_binding(tx, sender)?;
            ensure!(
                binding.worker.incarnation == self.incarnation(),
                "sandbox artifact request belongs to a different guest database"
            );
            let route = serde_json::to_string(&binding)?;
            let saved: Option<String> = tx
                .query_row(
                    "SELECT state FROM sandbox_guest_artifact_requests
                     WHERE binding = ? AND transfer_id = ?",
                    params![route, transfer],
                    |row| row.get(0),
                )
                .optional()?;
            if !enqueue || saved.as_deref().is_some_and(|state| state != "denied") {
                return saved.context("no local request for this sandbox transfer");
            }
            if saved.is_none() {
                let count: i64 = tx.query_row(
                    "SELECT count(*) FROM sandbox_guest_artifact_requests WHERE binding = ?",
                    [&route],
                    |row| row.get(0),
                )?;
                if count >= MAX_GUEST_REQUESTS {
                    let pruned = tx.execute(
                        "DELETE FROM sandbox_guest_artifact_requests WHERE rowid = (
                         SELECT rowid FROM sandbox_guest_artifact_requests
                         WHERE binding = ? AND state = 'denied' ORDER BY rowid LIMIT 1)",
                        [&route],
                    )?;
                    ensure!(pruned == 1, "sandbox artifact request queue is full");
                }
            }
            tx.execute(
                "INSERT INTO sandbox_guest_artifact_requests VALUES (?, ?, 'pending')
                 ON CONFLICT (binding, transfer_id) DO UPDATE SET state = 'pending'",
                params![route, transfer],
            )?;
            Ok("pending".into())
        })
    }

    pub(super) fn pending_artifact_request(&self, binding: &Binding) -> Result<Option<String>> {
        let pending: Option<(String, bool)> = self
            .connection()?
            .query_row(
                "SELECT r.transfer_id, i.name IS NOT NULL FROM sandbox_guest_artifact_requests r
                 LEFT JOIN sandbox_guest_directory d ON d.binding = r.binding
                 LEFT JOIN instances i ON i.name = d.local_name AND i.created_at = d.local_created_at
                                       AND COALESCE(i.origin_device_id, '') = ''
                 WHERE r.binding = ? AND r.state = 'pending' ORDER BY r.rowid LIMIT 1",
                [serde_json::to_string(binding)?],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((transfer, enrolled)) = pending else {
            return Ok(None);
        };
        ensure!(
            enrolled,
            "pending artifact request has no current enrolled guest instance"
        );
        Ok(Some(transfer))
    }

    pub(super) fn settle_artifact_authorization(
        &self,
        binding: &Binding,
        transfer: &str,
        authorized: bool,
    ) -> Result<()> {
        self.write(|tx| {
            self.check_binding(tx, binding)?;
            let changed = tx.execute(
                "UPDATE sandbox_guest_artifact_requests SET state = ?3
                 WHERE binding = ?1 AND transfer_id = ?2 AND state = 'pending'",
                params![
                    serde_json::to_string(binding)?,
                    transfer,
                    if authorized { "authorized" } else { "denied" },
                ],
            )?;
            ensure!(
                changed == 1,
                "sandbox artifact request is no longer pending"
            );
            Ok(())
        })
    }
}

pub(super) fn authorize(tx: &Transaction<'_>, binding: &Binding, transfer: &str) -> Result<bool> {
    let generation = &binding.worker.generation;
    // The destination is the current connection, never an ID or path supplied
    // by the request. The source's retained transfer survives its retirement.
    let eligible: bool = tx.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM sandbox_verified_bundles v
            JOIN sandbox_result_artifacts a ON a.request = v.request AND a.route = v.route
                                            AND a.transfer_id = v.id AND a.required = 1
            JOIN sandbox_result_requests r ON r.request = a.request AND r.route = a.route
                                          AND r.outcome = 'completed' AND r.final_event IS NOT NULL
            JOIN sandbox_workers source ON source.binding = v.route
            JOIN sandbox_launch_snapshots ss ON ss.generation = source.generation
                                             AND ss.base_commit = v.base_commit
            JOIN sandbox_workers dest ON dest.team = source.team AND dest.generation != source.generation
                                     AND dest.binding = ?2 AND dest.retired = 0
            JOIN sandbox_launch_snapshots ds ON ds.generation = dest.generation
                                             AND ds.repository_id = ss.repository_id
            JOIN sandbox_controller_routes plan ON plan.generation = dest.generation
            JOIN sandbox_controller_work work ON work.run_key = dest.generation AND work.state = 'running'
            WHERE v.id = ?1
        )",
        params![transfer, serde_json::to_string(binding)?],
        |row| row.get(0),
    )?;
    if !eligible {
        return Ok(false);
    }
    let (existing, worker_grants, total): (bool, i64, i64) = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sandbox_artifact_grants WHERE destination = ?1 AND transfer_id = ?2),
                (SELECT count(*) FROM sandbox_artifact_grants WHERE destination = ?1),
                (SELECT count(*) FROM sandbox_artifact_grants)",
        params![generation, transfer],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    if existing {
        return Ok(true);
    }
    if worker_grants >= MAX_GRANTS_PER_WORKER || total >= MAX_HOST_GRANTS {
        return Ok(false);
    }
    tx.execute(
        "INSERT INTO sandbox_artifact_grants VALUES (?, ?)",
        params![generation, transfer],
    )?;
    Ok(true)
}
