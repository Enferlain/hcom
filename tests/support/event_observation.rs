//! Shared fixtures for the downstream observation contract suites.
#![allow(dead_code)]
use crate::support::Hcom;
use rusqlite::Connection;
use serde_json::Value;
pub fn db(h: &Hcom) -> Connection {
    Connection::open(h.path().join("hcom.db")).unwrap()
}

pub fn seed_test_event(h: &Hcom, event_type: &str, instance: &str, data: Value) -> i64 {
    let conn = db(h);
    conn.execute(
        "INSERT INTO events (timestamp, type, instance, data)
         VALUES (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), ?1, ?2, ?3)",
        rusqlite::params![event_type, instance, data.to_string()],
    )
    .unwrap();
    conn.last_insert_rowid()
}

pub fn parse_first_json_line(stdout: &str) -> Value {
    let line = stdout
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with('{'))
        .unwrap_or_else(|| panic!("expected JSON line in output:\n{stdout}"));
    serde_json::from_str(line).unwrap_or_else(|e| panic!("invalid JSON line '{line}': {e}"))
}

#[cfg(target_os = "linux")]
pub fn seed_sandbox_worker(h: &Hcom) -> (&'static str, String) {
    let (code, _, stderr) = h.run(["sandbox", "controller", "stop"]);
    assert_eq!(code, 0, "stderr={stderr}");
    let conn = db(h);
    let name = "worker.realm";
    conn.execute(
        "INSERT INTO sandbox_teams VALUES ('team', 'realm', NULL, NULL, 'token')",
        [],
    )
    .unwrap();
    // The ledger uses the production binding serialization as its route key.
    let incarnation = uuid::Uuid::new_v4();
    let binding = format!(
        r#"{{"team":"team","sandbox":"vm","worker":{{"worker":"{name}","generation":"generation","incarnation":"{incarnation}"}}}}"#
    );
    conn.execute(
        "INSERT INTO sandbox_workers
         VALUES ('generation', 'team', 'worker', ?1, ?2, 'gateway', 'workspace', 0)",
        rusqlite::params![name, binding],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO instances(name, created_at, status, origin_device_id)
         VALUES (?1, 1, 'active', 'openshell:generation')",
        [name],
    )
    .unwrap();
    (name, binding)
}
