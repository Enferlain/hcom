//! Fork-only CLI adapters for the portable sandbox result and observation state.

use super::*;
use crate::core::compact::{CompactClassifier, CompactStreamConfig};
use crate::core::progress::{CompactRecord, LifecyclePhase};
use crate::sandbox::directory::{self, Location, Worker};
use crate::sandbox::observation::activity_snapshot;
use crate::shared::time::now_iso;
use std::time::Instant;

pub(super) fn require_ordinary_result_worker(db: &HcomDb, worker: &str) -> Result<(), String> {
    if directory::known_worker_name(db.conn(), worker).map_err(|error| error.to_string())? {
        return Err("use the exact sandbox worker name from the launch receipt".into());
    }
    Ok(())
}

/// How often a sandbox result wait makes sure enabled forwarding has a live
/// controller.
const FORWARDING_RECHECK: std::time::Duration = std::time::Duration::from_secs(15);

pub(super) fn result_wait(
    db: &HcomDb,
    args: &EventsArgs,
    filters: &HashMap<String, Vec<String>>,
    requester: Option<&crate::shared::SenderIdentity>,
) -> Result<Option<i32>, String> {
    use crate::sandbox::{ReportState, ReportWait};

    let (Some(worker), Some(timeout)) = (args.result_from.as_deref(), args.wait) else {
        return Ok(None);
    };
    let after_id = result::validate_result_options(args, filters)?;
    let thread = &args.filters.thread[0];
    let Some(wait) = ReportWait::resolve(db, worker, thread, after_id, requester)
        .map_err(|error| error.to_string())?
    else {
        return Ok(None);
    };
    crate::cli_context::claim_inline_delivery();
    let listener = EventListener::new(
        db,
        EventListenerOptions {
            after_id: Some(after_id),
            instance_name: requester.map(|identity| identity.name.as_str()),
            endpoint_kind: EVENTS_WAIT_ENDPOINT_KIND,
        },
    );
    let start = Instant::now();
    // A crashed controller otherwise restarts only on the next sandbox send,
    // leaving guest finals queued while this waits for one.
    // Best effort: a disabled controller stays disabled.
    let forwarding_store = crate::sandbox::store::Store::initialize(db).ok();
    let mut forwarding_checked: Option<Instant> = None;
    loop {
        if forwarding_checked.is_none_or(|at| at.elapsed() >= FORWARDING_RECHECK) {
            forwarding_checked = Some(Instant::now());
            if let Some(store) = &forwarding_store {
                let _ = crate::sandbox::controller::forwarding_after_commit(store);
            }
        }
        let (outcome, detail, report, exit_code) = match wait
            .poll(db)
            .map_err(|error| error.to_string())?
        {
            ReportState::Accepted(event) => {
                let output = if args.full {
                    event
                } else {
                    streamline_event(&event, filters)
                };
                println!("{output}");
                return Ok(Some(0));
            }
            ReportState::AssignmentDeclined => (
                "assignment_declined",
                Some("sandbox declined the exact request assignment"),
                None,
                crate::core::result_wait::RESULT_UNAVAILABLE_EXIT,
            ),
            ReportState::Missing => (
                "missing_result",
                Some(
                    "sandbox worker stopped without a durable final report; guest transcript recovery is unavailable",
                ),
                None,
                crate::core::result_wait::RESULT_UNAVAILABLE_EXIT,
            ),
            ReportState::ArtifactsFailed(report) => (
                "artifacts_failed",
                Some("the durable report requires artifacts whose transfer failed"),
                Some(report),
                crate::core::result_wait::RESULT_UNAVAILABLE_EXIT,
            ),
            state @ (ReportState::Pending | ReportState::ArtifactsPending(_)) => {
                let remaining = Duration::from_secs(timeout).saturating_sub(start.elapsed());
                if !remaining.is_zero() {
                    listener.wait_tick(
                        listener.bounded_recheck_duration(Some(remaining.min(FORWARDING_RECHECK))),
                    );
                    continue;
                }
                match state {
                    ReportState::ArtifactsPending(report) => {
                        ("artifacts_pending", None, Some(report), 1)
                    }
                    _ => ("deadline", None, None, 1),
                }
            }
        };
        let mut output = wait.correlation();
        output["outcome"] = json!(outcome);
        output["thread"] = json!(thread);
        output["attempt_after_id"] = json!(after_id);
        if let Some(detail) = detail {
            output["detail"] = json!(detail);
        }
        if let Some(report) = report {
            output["report"] = if args.full {
                report
            } else {
                streamline_event(&report, filters)
            };
        }
        println!("{output}");
        return Ok(Some(exit_code));
    }
}

pub(super) fn require_ordinary_compact_worker(db: &HcomDb, name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !crate::sandbox::observation::is_sandbox(db, name)?,
        "use the exact active sandbox worker name from the launch receipt"
    );
    Ok(())
}

pub(super) struct CompactFollow {
    worker: Worker,
    cursor: i64,
    classifier: CompactClassifier,
}

impl CompactFollow {
    pub(super) fn attach(
        db: &HcomDb,
        name: &str,
        cursor: i64,
        config: CompactStreamConfig,
    ) -> anyhow::Result<Option<Self>> {
        let Some(row) = db.get_instance_full(name)? else {
            anyhow::ensure!(
                !directory::known_worker_name(db.conn(), name)?,
                "no active OpenShell worker with that name"
            );
            return Ok(None);
        };
        let Location::OpenShell(worker) = directory::location(db, &row)? else {
            return Ok(None);
        };
        let classifier = CompactClassifier::new(worker.binding.worker.generation.clone(), config);
        Ok(Some(Self {
            worker,
            cursor,
            classifier,
        }))
    }

    /// Compact sandbox observations are live snapshots. Keep the requested
    /// cursor as the anchor because these observations have no event ID.
    pub(super) fn poll(&mut self, db: &HcomDb) -> anyhow::Result<(Option<CompactRecord>, bool)> {
        let phase = match activity_snapshot(db, &self.worker)? {
            Some(snapshot) => match (snapshot.run_state.as_deref(), snapshot.activity.as_deref()) {
                (Some("stopped" | "terminal"), _) => Some(LifecyclePhase::Stopped),
                (Some("provisioning"), _) => Some(LifecyclePhase::Launching),
                (Some("running"), Some("launching")) => Some(LifecyclePhase::Launching),
                (Some("running"), Some("active")) => Some(LifecyclePhase::Active),
                (Some("running"), Some("listening")) => Some(LifecyclePhase::Listening),
                (Some("running"), Some("blocked")) => Some(LifecyclePhase::Blocked),
                _ => None,
            },
            // The captured binding is retired. Never follow a replacement.
            None => Some(LifecyclePhase::Stopped),
        };
        let record = self
            .classifier
            .observe_snapshot(self.cursor, &now_iso(), phase)
            .or_else(|| self.classifier.poll_heartbeat());
        Ok((record, phase == Some(LifecyclePhase::Stopped)))
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::core::progress::ProgressActivity;
    use crate::sandbox::controller::RunState;
    use crate::sandbox::directory::{Access, Placement};
    use crate::sandbox::store::Store;
    use crate::shared::time::{monotonic_seconds, now_epoch_i64};
    use rusqlite::params;
    use std::sync::{Arc, Mutex};

    #[test]
    fn compact_progress_tracks_only_the_captured_sandbox_binding() {
        let temp = tempfile::tempdir().unwrap();
        let db = HcomDb::open_at(&temp.path().join("hcom.db")).unwrap();
        let store = Store::initialize(&db).unwrap();
        let team = store.create_team(None).unwrap();
        let access = Access::Controller(team.external_controller.as_ref().unwrap());
        let reserve = |sandbox| {
            store
                .reserve_worker(
                    &team.id,
                    access,
                    "worker",
                    crate::tool::Tool::Claude,
                    Placement {
                        gateway: "gateway",
                        workspace: "workspace",
                        sandbox,
                        incarnation: &uuid::Uuid::new_v4().to_string(),
                    },
                )
                .unwrap()
        };
        let worker = reserve("first-vm");
        let name = &worker.binding.worker.worker;
        let generation = &worker.binding.worker.generation;
        let set_state = |state| store.set_run_work(generation, state, false).unwrap();
        set_state(RunState::Provisioning);

        let now = Arc::new(Mutex::new(Instant::now()));
        let clock = Arc::clone(&now);
        let mut follow = CompactFollow::attach(
            &db,
            name,
            12,
            CompactStreamConfig {
                heartbeat: Some(Duration::from_secs(1)),
                clock: Arc::new(move || *clock.lock().unwrap()),
            },
        )
        .unwrap()
        .unwrap();
        let (record, stopped) = follow.poll(&db).unwrap();
        assert!(!stopped);
        let record = record.unwrap();
        assert_eq!(record.generation, *generation);
        assert_eq!(record.cursor, 12);
        assert_eq!(
            record.activity,
            ProgressActivity::Phase {
                phase: LifecyclePhase::Launching
            }
        );

        // A local projection or name-matching event cannot claim guest activity.
        db.conn()
            .execute(
                "UPDATE instances SET status = 'blocked' WHERE name = ?1",
                [name],
            )
            .unwrap();
        db.insert_event_row(
            "status",
            name,
            &json!({"status": "blocked", "detail": "host-only"}),
            None,
        )
        .unwrap();
        set_state(RunState::Running);
        assert_eq!(follow.poll(&db).unwrap(), (None, false));

        let route = serde_json::to_string(&worker.binding).unwrap();
        db.conn()
            .execute("INSERT INTO sandbox_bridge_epochs VALUES (?1, 1)", [&route])
            .unwrap();
        db.conn()
            .execute(
                "INSERT INTO sandbox_bridge_activity VALUES (?1, 1, ?2, ?3, 'listening', 0, 0)",
                params![route, now_epoch_i64(), monotonic_seconds().unwrap()],
            )
            .unwrap();
        let (record, _) = follow.poll(&db).unwrap();
        assert_eq!(
            record.unwrap().activity,
            ProgressActivity::Phase {
                phase: LifecyclePhase::Listening
            }
        );
        *now.lock().unwrap() += Duration::from_secs(1);
        assert_eq!(
            follow.poll(&db).unwrap().0.unwrap().activity,
            ProgressActivity::Heartbeat {
                phase: LifecyclePhase::Listening
            }
        );

        db.conn()
            .execute(
                "UPDATE sandbox_bridge_epochs SET epoch = 2 WHERE route = ?1",
                [&route],
            )
            .unwrap();
        *now.lock().unwrap() += Duration::from_secs(1);
        assert_eq!(
            follow.poll(&db).unwrap(),
            (None, false),
            "stale epoch suppresses the last phase and heartbeat"
        );

        store.retire_worker(access, &worker.binding).unwrap();
        let replacement = reserve("second-vm");
        assert_eq!(replacement.binding.worker.worker, *name);
        assert_ne!(replacement.binding.worker.generation, *generation);
        let (record, stopped) = follow.poll(&db).unwrap();
        assert!(stopped);
        let record = record.unwrap();
        assert_eq!(record.generation, *generation);
        assert_eq!(
            record.activity,
            ProgressActivity::Phase {
                phase: LifecyclePhase::Stopped
            }
        );
    }
}
