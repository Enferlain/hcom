//! Read-only host observations. Guest resources are resolved only inside the VM.

use anyhow::{Result, ensure};
use serde::Serialize;
use serde_json::Value;

use crate::db::{HcomDb, InstanceRow};

use super::directory::{self, Location, PROJECTION_PREFIX, Worker};

#[derive(Serialize)]
pub(crate) struct Placement {
    pub worker: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub gateway: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub workspace: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sandbox_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub generation: String,
    pub bridge: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Placement {
    pub(crate) fn connection(&self) -> &str {
        self.bridge["connection"].as_str().unwrap_or("unknown")
    }
}

pub(crate) fn is_projection(row: &InstanceRow) -> bool {
    row.origin_device_id
        .as_deref()
        .is_some_and(|id| id.starts_with(PROJECTION_PREFIX))
}

pub(crate) fn describe(db: &HcomDb, row: &InstanceRow) -> Option<Placement> {
    if !is_projection(row) {
        return None;
    }
    let view = match directory::location(db, row) {
        Ok(Location::OpenShell(worker)) => placement(db.conn(), &worker),
        Ok(_) => return None,
        Err(error) => Err(error),
    };
    Some(view.unwrap_or_else(|error| Placement {
        worker: row.name.clone(),
        gateway: String::new(),
        workspace: String::new(),
        sandbox_id: String::new(),
        generation: String::new(),
        bridge: serde_json::json!({"connection": "unavailable", "last_activity": null}),
        error: Some(error.to_string()),
    }))
}

pub(super) fn placement(conn: &rusqlite::Connection, worker: &Worker) -> Result<Placement> {
    Ok(Placement {
        worker: worker.binding.worker.worker.clone(),
        gateway: worker.gateway.clone(),
        workspace: worker.workspace.clone(),
        sandbox_id: worker.binding.sandbox.clone(),
        generation: worker.binding.worker.generation.clone(),
        bridge: super::receipts::bridge_activity(
            conn,
            &serde_json::to_string(&worker.binding)?,
            crate::shared::time::monotonic_seconds()?,
        )?,
        error: None,
    })
}

pub(crate) struct ActivitySnapshot {
    pub run_state: Option<String>,
    pub activity: Option<String>,
}

/// Read run state and current authenticated bridge activity for one binding.
pub(crate) fn activity_snapshot(
    db: &HcomDb,
    expected: &Worker,
) -> Result<Option<ActivitySnapshot>> {
    use rusqlite::OptionalExtension;

    let view = db.conn().unchecked_transaction()?;
    let origin = &expected.binding.worker;
    let Some(current) = directory::current_worker(&view, &origin.worker)? else {
        return Ok(None);
    };
    if &current != expected {
        return Ok(None);
    }
    let projection: Option<String> = view
        .query_row(
            "SELECT origin_device_id FROM instances WHERE name = ?1",
            [&origin.worker],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    ensure!(
        projection.as_deref() == Some(&format!("{PROJECTION_PREFIX}{}", origin.generation)),
        "sandbox projection no longer matches its owned generation"
    );
    let run_state = view
        .query_row(
            "SELECT state FROM sandbox_controller_work WHERE run_key = ?1",
            [&origin.generation],
            |row| row.get(0),
        )
        .optional()?;
    let placement = placement(&view, &current)?;
    let activity = if placement.connection() == "connected" {
        placement.bridge["last_activity"]
            .as_str()
            .map(str::to_owned)
    } else {
        None
    };
    view.commit()?;
    Ok(Some(ActivitySnapshot {
        run_state,
        activity,
    }))
}

/// Check active ownership first. Also recognize stale projections so a missing
/// route or retired generation cannot cause a host file or port fallback.
pub(crate) fn is_sandbox(db: &HcomDb, name: &str) -> Result<bool> {
    if directory::current_worker(db.conn(), name)?.is_some() {
        return Ok(true);
    }
    let row = db.get_instance_full(name)?;
    Ok(match row {
        Some(row) => is_projection(&row),
        None => directory::known_worker_name(db.conn(), name)?,
    })
}

#[derive(Clone, Copy)]
pub(crate) enum View {
    Logs,
    Transcript,
    Terminal { json: bool, clean: bool },
}

impl View {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Logs => "logs",
            Self::Transcript => "transcript",
            Self::Terminal { json: true, .. } => "terminal-json",
            Self::Terminal { clean: true, .. } => "terminal-clean",
            Self::Terminal { .. } => "terminal",
        }
    }

    pub(crate) fn parse(text: &str) -> Result<Self> {
        Ok(match text {
            "logs" => Self::Logs,
            "transcript" => Self::Transcript,
            "terminal" => Self::Terminal {
                json: false,
                clean: false,
            },
            "terminal-json" => Self::Terminal {
                json: true,
                clean: false,
            },
            "terminal-clean" => Self::Terminal {
                json: false,
                clean: true,
            },
            _ => anyhow::bail!("unsupported sandbox view '{text}'"),
        })
    }
}

pub(crate) fn read(db: &HcomDb, worker: &str, view: View) -> Result<String> {
    ensure!(
        is_sandbox(db, worker)?,
        "no owned OpenShell worker with that name"
    );
    #[cfg(target_os = "linux")]
    return super::controller::read_guest_view(db, worker, view);
    #[cfg(not(target_os = "linux"))]
    {
        anyhow::bail!(
            "OpenShell worker {} views require a Linux host",
            view.label()
        );
    }
}

#[cfg(target_os = "linux")]
pub(super) const MAX_VIEW: usize = 64 * 1024;

#[cfg(target_os = "linux")]
fn signed_view(
    nonce: &str,
    binding: &super::protocol::Binding,
    view: View,
    response: &[u8],
) -> Result<Vec<u8>> {
    let mut message = b"hcom sandbox observation v1\0".to_vec();
    message.extend_from_slice(nonce.as_bytes());
    serde_json::to_writer(&mut message, binding)?;
    message.extend_from_slice(view.label().as_bytes());
    message.push(0);
    message.extend_from_slice(response);
    Ok(message)
}

#[cfg(target_os = "linux")]
pub(super) fn view_mac(
    key: &[u8; 32],
    nonce: &str,
    binding: &super::protocol::Binding,
    view: View,
    response: &[u8],
) -> Result<ring::hmac::Tag> {
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    Ok(ring::hmac::sign(
        &key,
        &signed_view(nonce, binding, view, response)?,
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn decode_view(
    bytes: &[u8],
    key: &[u8; 32],
    nonce: &str,
    binding: &super::protocol::Binding,
    view: View,
) -> Result<String> {
    use std::fmt::Write;
    let (tag, body) = bytes
        .split_at_checked(32)
        .ok_or_else(|| anyhow::anyhow!("missing sandbox view proof"))?;
    ensure!(
        body.len() <= MAX_VIEW,
        "sandbox view exceeds the output limit"
    );
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    ring::hmac::verify(&key, &signed_view(nonce, binding, view, body)?, tag)
        .map_err(|_| anyhow::anyhow!("sandbox view did not authenticate the owned worker"))?;
    let body = std::str::from_utf8(body)?;
    let mut escaped = String::new();
    if matches!(view, View::Terminal { json: true, .. }) {
        let screen: Value = serde_json::from_str(body)?;
        ensure!(screen.is_object(), "invalid guest PTY screen");
        for ch in serde_json::to_string(&screen)?.chars() {
            if ch.is_control() {
                write!(escaped, "\\u{:04x}", u32::from(ch))?;
            } else {
                escaped.push(ch);
            }
        }
    } else {
        for ch in body.replace("\r\n", "\n").chars() {
            if ch.is_control() && !matches!(ch, '\n' | '\t') {
                write!(escaped, "\\u{:04x}", u32::from(ch))?;
            } else {
                escaped.push(ch);
            }
        }
    }
    ensure!(
        escaped.len() <= MAX_VIEW,
        "sandbox view exceeds the display limit"
    );
    Ok(escaped)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::sandbox::directory::{Access, Placement as Target};
    use crate::sandbox::protocol::Activity;
    use crate::sandbox::store::Store;

    #[test]
    fn authenticated_views_and_observations_stay_with_the_owned_generation() {
        let temp = tempfile::tempdir().unwrap();
        let db = HcomDb::open_at(&temp.path().join("hcom.db")).unwrap();
        let store = Store::initialize(&db).unwrap();
        let team = store.create_team(None).unwrap();
        let worker = store
            .reserve_worker(
                &team.id,
                Access::Controller(team.external_controller.as_ref().unwrap()),
                "worker",
                crate::tool::Tool::Claude,
                Target {
                    gateway: "gateway",
                    workspace: "workspace",
                    sandbox: "vm-id",
                    incarnation: &uuid::Uuid::new_v4().to_string(),
                },
            )
            .unwrap();
        let binding = &worker.binding;
        let old = store.attach_bridge(binding, 1).unwrap();
        old.record_bridge_observation(binding, 1, None, false, Some(Activity::Active))
            .unwrap();
        let new = store.attach_bridge(binding, 2).unwrap();
        new.record_bridge_observation(binding, 2, None, false, None)
            .unwrap();
        assert!(
            activity_snapshot(&db, &worker)
                .unwrap()
                .unwrap()
                .activity
                .is_none()
        );
        new.record_bridge_observation(binding, 2, None, false, Some(Activity::Listening))
            .unwrap();
        assert!(
            old.record_bridge_observation(binding, 1, None, false, Some(Activity::Active))
                .is_err()
        );
        assert!(old.finish_bridge_observation(binding, 1, false).is_err());
        let name = &binding.worker.worker;
        let row = db.get_instance_full(name).unwrap().unwrap();
        let view = describe(&db, &row).unwrap();
        assert_eq!(view.bridge["epoch"], 2);
        assert_eq!(view.bridge["last_activity"], "listening");
        assert_eq!(view.connection(), "connected");
        let mut stale = row;
        stale.origin_device_id = Some("openshell:stale".into());
        let stale_view = describe(&db, &stale).unwrap();
        assert_eq!(stale_view.connection(), "unavailable");
        assert!(stale_view.error.is_some());
        assert!(
            serde_json::to_value(stale_view)
                .unwrap()
                .get("sandbox_id")
                .is_none()
        );

        let fake_path = temp.path().join("host-file.jsonl");
        std::fs::write(&fake_path, "host-only fixture").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        db.conn()
            .execute(
                "UPDATE instances SET transcript_path = ?1 WHERE name = ?2",
                rusqlite::params![fake_path.to_str().unwrap(), name],
            )
            .unwrap();
        db.register_inject_port(name, listener.local_addr().unwrap().port())
            .unwrap();
        assert!(crate::commands::transcript::exact_instance_transcript(&db, name).is_none());
        assert!(crate::commands::term::read_instance_screen(&db, name, false, false).is_err());
        assert!(
            crate::commands::term::inject_text_remote_result(&db, name, "fixture", false).is_err()
        );
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );

        let key = [7; 32];
        let body = b"safe\n\x1bterminal";
        let view = View::Logs;
        let tag = view_mac(&key, "nonce", binding, view, body).unwrap();
        let mut signed = [tag.as_ref(), body].concat();
        let content = decode_view(&signed, &key, "nonce", binding, view).unwrap();
        assert!(!content.contains('\x1b'));
        assert!(content.starts_with("safe\n"));
        assert!(decode_view(&signed, &key, "other", binding, view).is_err());
        assert!(decode_view(&signed, &key, "nonce", binding, View::Transcript).is_err());
        let mut replacement = binding.clone();
        replacement.worker.generation = "replaced".into();
        assert!(decode_view(&signed, &key, "nonce", &replacement, view).is_err());
        signed.push(b'!');
        assert!(decode_view(&signed, &key, "nonce", binding, view).is_err());
        signed.resize(MAX_VIEW + 33, 0);
        assert!(decode_view(&signed, &key, "nonce", binding, view).is_err());

        let terminal = View::Terminal {
            json: true,
            clean: false,
        };
        let screen = "{\"lines\":[\"\u{009b}screen\"]}";
        let tag = view_mac(&key, "nonce", binding, terminal, screen.as_bytes()).unwrap();
        let signed = [tag.as_ref(), screen.as_bytes()].concat();
        let output = decode_view(&signed, &key, "nonce", binding, terminal).unwrap();
        assert!(output.contains("\\u009b"));
        assert!(!output.contains('\u{009b}'));
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap()["lines"][0],
            "\u{009b}screen"
        );
    }
}
