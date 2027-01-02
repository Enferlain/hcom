//! Authorize a transfer on the destination's authenticated bridge. A grant
//! records eligibility to deliver the bundles, independently of delivery.

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{OptionalExtension, Transaction, params};

use crate::db::HcomDb;
use crate::shared::SenderIdentity;

use super::guest_send::enrolled_binding;
use super::protocol::{
    ArtifactDescriptor, Binding, TransferChunk, TransferManifest, validate_transfer_id,
};
use super::store::Store;

const MAX_GUEST_REQUESTS: i64 = 16;
const MAX_GRANTS_PER_WORKER: i64 = 16;
const MAX_HOST_GRANTS: i64 = 4096;

pub(super) const GRANTS_SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS sandbox_artifact_grants (
        destination TEXT NOT NULL REFERENCES sandbox_workers(generation),
        transfer_id TEXT NOT NULL REFERENCES sandbox_verified_bundles(id) ON DELETE CASCADE,
        PRIMARY KEY (destination, transfer_id)
    ) STRICT;
";

const SCHEMA: &str = "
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
    CREATE TABLE IF NOT EXISTS sandbox_guest_artifact_intake (
        binding TEXT NOT NULL,
        transfer_id TEXT NOT NULL,
        manifest TEXT NOT NULL,
        received INTEGER NOT NULL CHECK (received > 0),
        total INTEGER NOT NULL CHECK (total >= received),
        PRIMARY KEY (binding, transfer_id),
        FOREIGN KEY (binding, transfer_id)
            REFERENCES sandbox_guest_artifact_requests(binding, transfer_id) ON DELETE CASCADE
    ) STRICT;
    CREATE TABLE IF NOT EXISTS sandbox_guest_artifact_chunks (
        binding TEXT NOT NULL,
        transfer_id TEXT NOT NULL,
        offset INTEGER NOT NULL CHECK (offset >= 0),
        data BLOB NOT NULL CHECK (length(data) BETWEEN 1 AND 131072),
        PRIMARY KEY (binding, transfer_id, offset),
        FOREIGN KEY (binding, transfer_id)
            REFERENCES sandbox_guest_artifact_intake(binding, transfer_id) ON DELETE CASCADE
    ) STRICT;
";

pub(super) fn ensure_schema(tx: &Transaction<'_>) -> Result<()> {
    let old_limit: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema
         WHERE type = 'table' AND name = 'sandbox_guest_artifact_intake'
           AND (instr(sql, '33554432') > 0 OR instr(sql, '83886080') > 0 OR instr(sql, '1012924416') > 0))",
        [],
        |row| row.get(0),
    )?;
    if old_limit {
        tx.execute_batch(
            "ALTER TABLE sandbox_guest_artifact_chunks RENAME TO sandbox_artifact_chunks_v7;
             ALTER TABLE sandbox_guest_artifact_intake RENAME TO sandbox_artifact_intake_v7;",
        )?;
    }
    tx.execute_batch(SCHEMA)?;
    if old_limit {
        tx.execute_batch(
            "INSERT INTO sandbox_guest_artifact_intake SELECT * FROM sandbox_artifact_intake_v7;
             INSERT INTO sandbox_guest_artifact_chunks SELECT * FROM sandbox_artifact_chunks_v7;
             DROP TABLE sandbox_artifact_chunks_v7;
             DROP TABLE sandbox_artifact_intake_v7;",
        )?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ArtifactPull {
    pub transfer_id: String,
    pub offset: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum GuestRequestAction {
    Request,
    Status,
    Refetch,
}

pub(super) fn run_guest_request(
    transfer: &str,
    name: Option<&str>,
    action: GuestRequestAction,
) -> Result<()> {
    validate_transfer_id(transfer)?;
    let db = HcomDb::open()?;
    let sender = crate::identity::resolve_identity(&db, name, None, None, None, None)?;
    enrolled_binding(db.conn(), &sender)?;
    let store = Store::initialize(&db)?;
    let state = store.guest_artifact_request(&sender, transfer, action)?;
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
        action: GuestRequestAction,
    ) -> Result<String> {
        validate_transfer_id(transfer)?;
        self.write(|tx| {
            let binding = enrolled_binding(tx, sender)?;
            ensure!(
                binding.worker.incarnation == self.incarnation(),
                "sandbox artifact request belongs to a different guest database"
            );
            let route = serde_json::to_string(&binding)?;
            let saved: Option<(String, String)> = tx
                .query_row(
                    "SELECT r.state, CASE WHEN r.state = 'denied' AND i.received > 0 THEN 'interrupted'
                                         WHEN r.state != 'authorized' THEN r.state
                                         WHEN i.received = i.total THEN 'received'
                                         WHEN i.received > 0 THEN 'receiving' ELSE r.state END
                     FROM sandbox_guest_artifact_requests r
                     LEFT JOIN sandbox_guest_artifact_intake i USING (binding, transfer_id)
                     WHERE r.binding = ? AND r.transfer_id = ?",
                    params![route, transfer],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            match action {
                GuestRequestAction::Status => return saved.map(|(_, status)| status)
                    .context("no local request for this sandbox transfer"),
                GuestRequestAction::Request => {
                    if let Some((state, status)) = &saved && state != "denied" {
                        return Ok(status.clone());
                    }
                }
                GuestRequestAction::Refetch => {
                    ensure!(
                        saved.as_ref().is_some_and(|(_, status)| matches!(status.as_str(), "received" | "interrupted")),
                        "refetch requires a received or interrupted artifact"
                    );
                    tx.execute(
                        "DELETE FROM sandbox_guest_artifact_intake WHERE binding = ? AND transfer_id = ?",
                        params![route, transfer],
                    )?;
                }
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
                         WHERE binding = ? AND state = 'denied'
                           AND NOT EXISTS (SELECT 1 FROM sandbox_guest_artifact_intake i
                               WHERE i.binding = sandbox_guest_artifact_requests.binding
                                 AND i.transfer_id = sandbox_guest_artifact_requests.transfer_id)
                         ORDER BY rowid LIMIT 1)",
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

    pub(super) fn pending_artifact_request(
        &self,
        binding: &Binding,
    ) -> Result<Option<ArtifactPull>> {
        let pending = self
            .connection()?
            .query_row(
                "SELECT r.transfer_id, CASE WHEN r.state = 'authorized' THEN COALESCE(a.received, 0) END,
                        i.name IS NOT NULL
                 FROM sandbox_guest_artifact_requests r
                 LEFT JOIN sandbox_guest_artifact_intake a USING (binding, transfer_id)
                 LEFT JOIN sandbox_guest_directory d ON d.binding = r.binding
                 LEFT JOIN instances i ON i.name = d.local_name AND i.created_at = d.local_created_at
                                       AND COALESCE(i.origin_device_id, '') = ''
                 WHERE r.binding = ? AND (r.state = 'pending' OR
                   (r.state = 'authorized' AND (a.received IS NULL OR a.received < a.total)))
                 ORDER BY r.state = 'pending' DESC, r.rowid LIMIT 1",
                [serde_json::to_string(binding)?],
                |row| {
                    let offset = row
                        .get::<_, Option<i64>>(1)?
                        .map(|value| u64::try_from(value).map_err(|e| {
                            rusqlite::Error::FromSqlConversionFailure(
                                1,
                                rusqlite::types::Type::Integer,
                                Box::new(e),
                            )
                        }))
                        .transpose()?;
                    Ok((
                        ArtifactPull {
                            transfer_id: row.get(0)?,
                            offset,
                        },
                        row.get::<_, bool>(2)?,
                    ))
                },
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

    pub(super) fn accept_artifact_chunk(
        &self,
        binding: &Binding,
        transfer: &str,
        offset: u64,
        chunk: Option<TransferChunk>,
    ) -> Result<()> {
        self.write(|tx| {
            self.check_binding(tx, binding)?;
            let route = serde_json::to_string(binding)?;
            let (state, saved, received): (String, Option<String>, u64) = tx
                .query_one(
                    "SELECT r.state, i.manifest, COALESCE(i.received, 0)
                 FROM sandbox_guest_artifact_requests r
                 LEFT JOIN sandbox_guest_artifact_intake i USING (binding, transfer_id)
                 WHERE r.binding = ? AND r.transfer_id = ?",
                    params![route, transfer],
                    |row| {
                        let received = u64::try_from(row.get::<_, i64>(2)?).map_err(|e| {
                            rusqlite::Error::FromSqlConversionFailure(
                                2,
                                rusqlite::types::Type::Integer,
                                Box::new(e),
                            )
                        })?;
                        Ok((row.get(0)?, row.get(1)?, received))
                    },
                )
                .context("artifact chunk has no local request")?;
            ensure!(
                state == "authorized",
                "artifact chunk has no authorized local request"
            );
            ensure!(offset == received, "unexpected artifact chunk offset");
            let Some(chunk) = chunk else {
                tx.execute(
                    "UPDATE sandbox_guest_artifact_requests SET state = 'denied'
                            WHERE binding = ? AND transfer_id = ?",
                    params![route, transfer],
                )?;
                return Ok(());
            };
            chunk.manifest.validate()?;
            let manifest = serde_json::to_string(&chunk.manifest)?;
            ensure!(
                saved.as_ref().is_none_or(|saved| *saved == manifest),
                "artifact manifest changed mid-transfer"
            );
            let data = STANDARD
                .decode(chunk.data)
                .context("invalid artifact chunk encoding")?;
            let length = chunk.manifest.chunk_len(offset);
            ensure!(
                length > 0 && data.len() == length as usize,
                "invalid artifact chunk bytes"
            );
            tx.execute(
                "INSERT INTO sandbox_guest_artifact_intake VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (binding, transfer_id) DO UPDATE SET received = excluded.received",
                params![
                    route,
                    transfer,
                    manifest,
                    i64::try_from(
                        offset
                            .checked_add(u64::from(length))
                            .context("artifact offset overflow")?
                    )?,
                    i64::try_from(chunk.manifest.total())?,
                ],
            )?;
            tx.execute(
                "INSERT INTO sandbox_guest_artifact_chunks VALUES (?, ?, ?, ?)",
                params![route, transfer, i64::try_from(offset)?, data],
            )?;
            Ok(())
        })
    }
}

fn eligible(tx: &Transaction<'_>, binding: &Binding, transfer: &str) -> Result<bool> {
    // The destination is the current connection, never an ID or path supplied
    // by the request. The source's retained transfer survives its retirement.
    Ok(tx.query_row(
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
    )?)
}

pub(super) fn authorize(tx: &Transaction<'_>, binding: &Binding, transfer: &str) -> Result<bool> {
    let generation = &binding.worker.generation;
    if !eligible(tx, binding, transfer)? {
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

pub(super) fn fetch(
    tx: &Transaction<'_>,
    binding: &Binding,
    transfer: &str,
    offset: u64,
) -> Result<Option<TransferChunk>> {
    let granted: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sandbox_artifact_grants WHERE destination = ? AND transfer_id = ?)",
        params![binding.worker.generation, transfer], |row| row.get(0),
    )?;
    if !granted || !eligible(tx, binding, transfer)? {
        return Ok(None);
    }
    let (manifest, base_bundle_path): (TransferManifest, Option<String>) = tx.query_one(
        "SELECT s.repository_id, COALESCE(v.base_bytes, length(v.base_bundle)), s.base_sha256,
                v.base_commit, v.result_commit, length(v.result_bundle), v.sha256, v.base_bundle_path
         FROM sandbox_verified_bundles v JOIN sandbox_workers w ON w.binding = v.route
         JOIN sandbox_launch_snapshots s ON s.generation = w.generation WHERE v.id = ?",
        [transfer],
        |row| {
            Ok((
                TransferManifest {
                    repository_id: row.get(0)?,
                    base_bytes: u64::try_from(row.get::<_, i64>(1)?).unwrap_or(0),
                    base_sha256: row.get(2)?,
                    result: ArtifactDescriptor {
                        base_commit: row.get(3)?,
                        result_commit: row.get(4)?,
                        bytes: row.get(5)?,
                        sha256: row.get(6)?,
                    },
                },
                row.get(7)?,
            ))
        },
    )?;
    manifest.validate()?;
    let length = manifest.chunk_len(offset);
    ensure!(
        length > 0,
        "artifact fetch offset exceeds the verified transfer"
    );
    let data: Vec<u8> = if offset < manifest.base_bytes
        && let Some(path) = base_bundle_path.as_deref()
    {
        super::artifact_git::read_base_chunk(
            std::path::Path::new(path),
            offset,
            length,
            manifest.base_bytes,
        )?
    } else if offset < manifest.base_bytes {
        tx.query_one(
            "SELECT substr(base_bundle, ?2 + 1, ?3) FROM sandbox_verified_bundles WHERE id = ?1",
            params![transfer, i64::try_from(offset)?, length],
            |row| row.get(0),
        )?
    } else {
        tx.query_one(
            "SELECT substr(result_bundle, ?2 - ?3 + 1, ?4) FROM sandbox_verified_bundles WHERE id = ?1",
            params![
                transfer,
                i64::try_from(offset)?,
                i64::try_from(manifest.base_bytes)?,
                length,
            ],
            |row| row.get(0),
        )?
    };
    ensure!(
        data.len() == length as usize,
        "stored artifact chunk length changed"
    );
    Ok(Some(TransferChunk {
        manifest,
        data: STANDARD.encode(data),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widens_saved_v7_intake_without_dropping_chunks() {
        for legacy in ["33554432", "83886080", "1012924416"] {
            let mut connection = rusqlite::Connection::open_in_memory().unwrap();
            connection.execute_batch("PRAGMA foreign_keys=ON;").unwrap();
            let legacy_schema = SCHEMA
                .replace(
                    "received INTEGER NOT NULL CHECK (received > 0)",
                    &format!(
                        "received INTEGER NOT NULL CHECK (received > 0 AND received <= {legacy})"
                    ),
                )
                .replace(
                    "total INTEGER NOT NULL CHECK (total >= received)",
                    &format!(
                        "total INTEGER NOT NULL CHECK (total >= received AND total <= {legacy})"
                    ),
                );
            connection.execute_batch(&legacy_schema).unwrap();
            connection.execute_batch(
                "INSERT INTO sandbox_guest_artifact_requests VALUES ('binding', 'transfer', 'authorized');
                 INSERT INTO sandbox_guest_artifact_intake VALUES ('binding', 'transfer', '{}', 2, 3);
                 INSERT INTO sandbox_guest_artifact_chunks VALUES ('binding', 'transfer', 0, x'01ff');",
            ).unwrap();

            let tx = connection.transaction().unwrap();
            ensure_schema(&tx).unwrap();
            ensure_schema(&tx).unwrap();
            let data: Vec<u8> = tx
                .query_row(
                    "SELECT data FROM sandbox_guest_artifact_chunks",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(data, [1, 255]);
            let cursor: (i64, i64) = tx
                .query_row(
                    "SELECT received, total FROM sandbox_guest_artifact_intake",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!(cursor, (2, 3));
            let over_1gib = (2u64 * 1024 * 1024 * 1024) as i64;
            tx.execute(
                "UPDATE sandbox_guest_artifact_intake SET total = ?",
                [over_1gib],
            )
            .unwrap();
            assert!(
                tx.execute("UPDATE sandbox_guest_artifact_intake SET total = -1", [])
                    .is_err()
            );
            tx.commit().unwrap();
        }
    }
}
