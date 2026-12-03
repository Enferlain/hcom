//! Prepare a private guest identity before opening the bridge or launching a worker.

use std::{
    path::Path,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use super::{
    bridge::{LocalWorker, initial_prompt, read_manifest},
    launch_profile::GuestTool,
    provision::read_json,
    store::Store,
};
use crate::{
    db::HcomDb,
    launcher::{self, LaunchParams},
};

pub(super) const HOME: &str = "/sandbox/hcom-run";
pub(super) const ROOT: &str = "/sandbox/hcom-run/state";
pub(super) const CHECKOUT: &str = "/sandbox/hcom-run/checkout";
pub(super) const BUNDLE: &str = "/sandbox/hcom-run/base.bundle";
pub(super) const MANIFEST: &str = "/sandbox/hcom-run/manifest.json";
pub(super) const TASK: &str = "/sandbox/hcom-run/task.json";
pub(super) const GUEST_ROLE_FILE: &str = "sandbox-guest";

pub(crate) const COMMAND: &str = "sandbox-guest-provision";

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Identity {
    pub incarnation: String,
    pub local_worker: LocalWorker,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Task {
    // Preserve the original task wire format for existing Claude images.
    #[serde(default, skip_serializing_if = "GuestTool::is_claude")]
    pub guest_tool: GuestTool,
    pub args: Vec<String>,
    pub system_prompt: Option<String>,
    pub timeout_seconds: u64,
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    ensure!(
        crate::paths::hcom_dir() == Path::new(ROOT),
        "managed guest requires a private hcom state path"
    );
    match args {
        [op] if op == "identity" => prepare_identity(),
        [op] if op == "seal" => seal_manifest(),
        [op] if op == "launch" => launch(),
        [op, view, nonce] if op == "observe" => observe(view, nonce),
        [op, nonce] if op == "probe" => probe_worker(nonce),
        _ => bail!("invalid sandbox guest provision operation"),
    }
}

fn prepare_identity() -> Result<()> {
    // A reused or preloaded hcom state directory cannot bind a fresh guest.
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(HOME)
        .context("create fresh guest run directory")?;
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(ROOT)
        .context("create fresh guest state directory")?;
    crate::sys::fs::create_private_new(&Path::new(ROOT).join(GUEST_ROLE_FILE))?;
    let db = HcomDb::open()?;
    let store = Store::initialize(&db)?;
    let name = crate::instance_names::reserve_generated_name(&db)?;
    let row = db
        .get_instance_full(&name)?
        .context("missing reserved guest instance")?;
    db.conn().execute(
        "INSERT INTO sandbox_guest_preparation VALUES (1, ?1, ?2, NULL)",
        rusqlite::params![name, row.created_at],
    )?;
    println!(
        "{}",
        serde_json::to_string(&Identity {
            incarnation: store.incarnation().to_owned(),
            local_worker: LocalWorker {
                name,
                created_at: row.created_at
            },
        })?
    );
    Ok(())
}

fn seal_manifest() -> Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(MANIFEST)?;
    ensure!(
        file.metadata()?.is_file(),
        "sandbox launch manifest must be a regular file"
    );
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

pub(super) fn validate_task(task: &Task) -> Result<()> {
    ensure!(
        (1..=1800).contains(&task.timeout_seconds),
        "invalid guest launch deadline"
    );
    ensure!(
        serde_json::to_vec(task)?.len() <= 128 * 1024,
        "sandbox guest arguments exceed 128 KiB"
    );
    task.guest_tool
        .validate_launch(&task.args, task.system_prompt.as_deref())
}

fn launch() -> Result<()> {
    let task: Task = read_json(Path::new(TASK), 128 * 1024)?;
    validate_task(&task)?;
    let manifest = read_manifest(MANIFEST)?;
    ensure!(
        manifest.database == crate::paths::db_path(),
        "sandbox manifest does not match guest state path"
    );
    let worker = manifest
        .local_worker
        .as_ref()
        .context("missing local guest worker")?;
    let db = HcomDb::open()?;
    let store = Store::initialize(&db)?;
    ensure!(
        store.incarnation() == manifest.binding.worker.incarnation,
        "guest incarnation changed"
    );
    ensure!(
        manifest.startup_key.is_some(),
        "sandbox guest launch requires managed startup"
    );
    let binding = serde_json::to_string(&manifest.binding)?;
    let deadline = Instant::now() + Duration::from_secs(task.timeout_seconds);
    loop {
        let enrolled: bool = db.conn().query_row(
            "SELECT EXISTS(SELECT 1 FROM sandbox_guest_directory WHERE binding = ?1
                          AND local_name = ?2 AND local_created_at = ?3)",
            rusqlite::params![binding, worker.name, worker.created_at],
            |row| row.get(0),
        )?;
        if enrolled {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "guest bridge did not enroll before deadline"
        );
        thread::sleep(Duration::from_millis(100));
    }
    let prompt = if manifest.initial_request.is_some() {
        Some(loop {
            if let Ok(prompt) = initial_prompt(&store, &db, &manifest) {
                break prompt.prompt;
            }
            ensure!(
                Instant::now() < deadline,
                "assigned request did not reach guest bootstrap before deadline"
            );
            thread::sleep(Duration::from_millis(100));
        })
    } else {
        None
    };
    crate::sys::fs::create_private_new(&Path::new(ROOT).join("worker-started"))
        .context("sandbox guest already attempted worker launch")?;
    // Give the PTY its own launch clock without changing the generation
    // already authenticated by the bridge and bound to the initial request.
    let updated = db.conn().execute(
        "UPDATE sandbox_guest_preparation SET started_at = ?1
         WHERE local_name = ?2 AND local_created_at = ?3 AND started_at IS NULL
           AND EXISTS(SELECT 1 FROM instances WHERE name = ?2 AND created_at = ?3
             AND session_id IS NULL AND status = 'pending' AND status_context = 'new')",
        rusqlite::params![
            crate::shared::time::now_epoch_i64(),
            worker.name,
            worker.created_at
        ],
    )?;
    ensure!(
        updated == 1,
        "prepared sandbox guest placeholder is unavailable"
    );
    // Launch through the ordinary detached backend with the approved profile
    // arguments and explicit invocation.
    let mut args = task.args;
    if let Some(system_prompt) = task.system_prompt {
        crate::hooks::runtime::insert_before_separator(
            &mut args,
            ["--append-system-prompt".into(), system_prompt],
        );
    }
    let launch_tool = match task.guest_tool {
        GuestTool::Claude => launcher::LaunchTool::CLAUDE_PTY,
        GuestTool::OpenCode => task.guest_tool.tool().into(),
    };
    // Preserve PTY delivery for reference images predating Claude's native mod.
    let env = (task.guest_tool == GuestTool::Claude).then(|| {
        [(
            crate::hooks::claude_mod::DELIVERY_ENV.into(),
            "inject".into(),
        )]
        .into()
    });
    let started = launcher::launch(
        &db,
        LaunchParams {
            tool: launch_tool.as_str().into(),
            name: Some(worker.name.clone()),
            cwd: Some(CHECKOUT.into()),
            args,
            initial_prompt: prompt,
            env,
            background: true,
            run_here: Some(false),
            append_reply_handoff: false,
            ..Default::default()
        },
    )?;
    ensure!(
        started.launched == 1 && started.failed == 0,
        "guest worker PTY launch failed"
    );
    // A worker can already be processing its assigned prompt before the
    // normal empty-prompt readiness event. Require the exact session binding
    // and delivery endpoint, which are independent of provider latency.
    let delivery_kind = match task.guest_tool {
        GuestTool::Claude => "inject",
        GuestTool::OpenCode => "plugin",
    };
    loop {
        let row = db
            .get_instance_full(&worker.name)?
            .context("guest worker disappeared")?;
        ensure!(
            row.created_at == worker.created_at,
            "guest worker generation changed"
        );
        ensure!(
            row.status_context != "launch_failed" && !row.status_context.starts_with("exit:"),
            "guest worker PTY exited before readiness"
        );
        if row.tool == task.guest_tool.tool().as_str()
            && row.session_id.is_some()
            && matches!(row.status.as_str(), "active" | "listening")
            && db.has_notify_endpoint_kind(&worker.name, delivery_kind)
        {
            break;
        }
        ensure!(
            Instant::now() < deadline,
            "guest worker PTY did not bind a session and delivery endpoint"
        );
        thread::sleep(Duration::from_millis(100));
    }
    println!("{}", serde_json::json!({"ready": true}));
    Ok(())
}

fn observe(view: &str, nonce: &str) -> Result<()> {
    use super::observation::{MAX_VIEW, View, view_mac};
    use std::io::Write;

    let view = View::parse(view)?;
    let parsed = uuid::Uuid::parse_str(nonce)?;
    ensure!(
        parsed.simple().to_string() == nonce,
        "invalid sandbox observation nonce"
    );
    let manifest = read_manifest(MANIFEST)?;
    ensure!(
        manifest.database == crate::paths::db_path(),
        "sandbox manifest does not match guest state path"
    );
    let key = manifest
        .startup_key
        .context("sandbox observation requires a managed guest")?;
    let worker = manifest
        .local_worker
        .context("missing local guest worker")?;
    let conn = rusqlite::Connection::open_with_flags(
        manifest.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    conn.busy_timeout(Duration::from_secs(2))?;
    let tx = conn.unchecked_transaction()?;
    let incarnation: String = tx.query_row(
        "SELECT incarnation FROM sandbox_identity WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;
    ensure!(
        incarnation == manifest.binding.worker.incarnation,
        "guest incarnation changed"
    );
    let (log, transcript, session, tool): (Option<String>, Option<String>, Option<String>, String) =
        tx.query_row(
            "SELECT background_log_file, transcript_path, session_id, tool FROM instances
         WHERE name = ?1 AND created_at = ?2",
            rusqlite::params![worker.name, worker.created_at],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .context("guest worker generation is unavailable")?;

    let content = match view {
        View::Logs => {
            let path = log
                .filter(|path| !path.is_empty())
                .context("guest worker log is unavailable")?;
            let root = Path::new(ROOT)
                .join(crate::paths::LOGS_DIR)
                .canonicalize()?;
            let path = Path::new(&path).canonicalize()?;
            ensure!(
                root.starts_with(ROOT) && path.starts_with(root),
                "guest log is outside its run directory"
            );
            file_tail(&path)?
        }
        View::Transcript => {
            ensure!(
                tool == "claude",
                "transcript view is unavailable for this guest tool"
            );
            let path = transcript
                .filter(|path| !path.is_empty())
                .context("guest worker transcript is unavailable")?;
            let session = session.context("guest worker has no session")?;
            let path = Path::new(&path).canonicalize()?;
            ensure!(
                (path.starts_with("/sandbox") || path.starts_with("/home/sandbox/.claude"))
                    && path.components().any(|part| part.as_os_str() == "projects")
                    && path.file_name().and_then(|name| name.to_str())
                        == Some(&format!("{session}.jsonl")),
                "guest transcript is outside its session path"
            );
            file_tail(&path)?
        }
        View::Terminal { json, clean } => {
            let port = tx
                .query_row(
                    "SELECT port FROM notify_endpoints WHERE instance = ? AND kind = 'inject'",
                    [&worker.name],
                    |row| row.get(0),
                )
                .context("guest PTY endpoint is unavailable")?;
            crate::commands::term::guest_screen(port, json, clean, MAX_VIEW)?
        }
    };
    ensure!(
        content.len() <= MAX_VIEW,
        "guest observation exceeds its output limit"
    );
    let auth = view_mac(&key, nonce, &manifest.binding, view, content.as_bytes())?;
    let mut out = std::io::stdout().lock();
    out.write_all(auth.as_ref())?;
    out.write_all(content.as_bytes())?;
    Ok(())
}

fn file_tail(path: &Path) -> Result<String> {
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::fs::OpenOptionsExt;

    // Leave room for lossy UTF-8 conversion of the bounded bytes.
    const LIMIT: u64 = 16 * 1024;
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(path)?;
    let metadata = file.metadata()?;
    ensure!(metadata.is_file(), "guest view requires a regular file");
    let start = metadata.len().saturating_sub(LIMIT);
    file.seek(SeekFrom::Start(start))?;
    let mut data = Vec::new();
    file.take(LIMIT).read_to_end(&mut data)?;
    let data = if start != 0 {
        data.iter()
            .position(|byte| *byte == b'\n')
            .map(|index| &data[index + 1..])
            .context("guest view contains no complete lines in its bounded tail")?
    } else {
        &data[..]
    };
    Ok(String::from_utf8_lossy(data).into_owned())
}

#[derive(Deserialize, Serialize)]
pub(super) struct ProbeResult {
    pub alive: bool,
    pub status: String,
    pub status_context: String,
}

fn signed_probe(
    nonce: &str,
    binding: &super::protocol::Binding,
    response: &[u8],
) -> Result<Vec<u8>> {
    let mut message = b"hcom sandbox probe v1\0".to_vec();
    message.extend_from_slice(nonce.as_bytes());
    serde_json::to_writer(&mut message, binding)?;
    message.push(0);
    message.extend_from_slice(response);
    Ok(message)
}

pub(super) fn decode_probe(
    bytes: &[u8],
    key: &[u8; 32],
    nonce: &str,
    binding: &super::protocol::Binding,
) -> Result<ProbeResult> {
    let (tag, body) = bytes
        .split_at_checked(32)
        .ok_or_else(|| anyhow::anyhow!("missing sandbox probe proof"))?;
    ensure!(body.len() <= 4096, "sandbox probe exceeds its output limit");
    let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key);
    ring::hmac::verify(&key, &signed_probe(nonce, binding, body)?, tag)
        .map_err(|_| anyhow::anyhow!("sandbox probe did not authenticate the owned worker"))?;
    Ok(serde_json::from_slice(body)?)
}

fn probe_worker(nonce: &str) -> Result<()> {
    use rusqlite::OptionalExtension;
    use std::io::Write;

    let parsed = uuid::Uuid::parse_str(nonce)?;
    ensure!(
        parsed.simple().to_string() == nonce,
        "invalid sandbox probe nonce"
    );
    let manifest = read_manifest(MANIFEST)?;
    ensure!(
        manifest.database == crate::paths::db_path(),
        "sandbox manifest does not match guest state path"
    );
    let key = manifest
        .startup_key
        .context("sandbox probe requires a managed guest")?;
    let worker = manifest
        .local_worker
        .context("missing local guest worker")?;
    let conn = rusqlite::Connection::open_with_flags(
        manifest.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    conn.busy_timeout(Duration::from_secs(2))?;
    let tx = conn.unchecked_transaction()?;
    let incarnation: String = tx.query_row(
        "SELECT incarnation FROM sandbox_identity WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;
    ensure!(
        incarnation == manifest.binding.worker.incarnation,
        "guest incarnation changed"
    );
    let row: Option<(String, String, Option<i64>)> = tx
        .query_row(
            "SELECT status, status_context, pid FROM instances
             WHERE name = ?1 AND created_at = ?2",
            rusqlite::params![worker.name, worker.created_at],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let (status, status_context, pid) =
        row.unwrap_or_else(|| ("absent".into(), String::new(), None));
    let inject_port: Option<u16> = tx
        .query_row(
            "SELECT port FROM notify_endpoints WHERE instance = ? AND kind = 'inject'",
            [&worker.name],
            |row| row.get(0),
        )
        .optional()?;
    let pid_alive = pid
        .and_then(|p| u32::try_from(p).ok())
        .is_some_and(crate::sys::process::is_alive);
    let pty_reachable = inject_port.is_some_and(|port| {
        std::net::TcpStream::connect_timeout(
            &std::net::SocketAddr::from(([127, 0, 0, 1], port)),
            Duration::from_millis(500),
        )
        .is_ok()
    });
    let alive = matches!(status.as_str(), "active" | "listening" | "blocked")
        && !status_context.starts_with("exit:")
        && (pid_alive || pty_reachable);
    let body = serde_json::to_vec(&ProbeResult {
        alive,
        status,
        status_context,
    })?;
    let hmac_key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &key);
    let auth = ring::hmac::sign(&hmac_key, &signed_probe(nonce, &manifest.binding, &body)?);
    let mut out = std::io::stdout().lock();
    out.write_all(auth.as_ref())?;
    out.write_all(&body)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guest_task_preserves_legacy_claude_wire_format() {
        let legacy = serde_json::json!({
            "args": [], "system_prompt": null, "timeout_seconds": 180
        });
        let mut task: Task = serde_json::from_value(legacy.clone()).unwrap();
        assert_eq!(task.guest_tool, GuestTool::Claude);
        assert_eq!(serde_json::to_value(&task).unwrap(), legacy);

        task.guest_tool = GuestTool::OpenCode;
        let encoded = serde_json::to_value(&task).unwrap();
        assert_eq!(encoded["guest_tool"], "opencode");
        assert_eq!(
            serde_json::from_value::<Task>(encoded).unwrap().guest_tool,
            GuestTool::OpenCode
        );
    }
}
