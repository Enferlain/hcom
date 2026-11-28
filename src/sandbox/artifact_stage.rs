//! Materialize a received artifact in a private bare repository inside the guest.

use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use rusqlite::params;

use crate::db::HcomDb;

use super::artifact_git::verify_in;
use super::guest_send::enrolled_binding;
use super::openshell::hash_bytes;
use super::protocol::{TransferManifest, validate_transfer_id};
use super::store::Store;

const RECEIPT: &str = "hcom-artifact.json";

pub(super) fn run(transfer: &str, name: Option<&str>) -> Result<()> {
    validate_transfer_id(transfer)?;
    let db = HcomDb::open()?;
    let sender = crate::identity::resolve_identity(&db, name, None, None, None, None)?;
    enrolled_binding(db.conn(), &sender)?;
    let store = Store::initialize(&db)?;
    let (manifest, base, result) = store.write(|tx| {
        let binding = enrolled_binding(tx, &sender)?;
        ensure!(binding.worker.incarnation == store.incarnation(), "artifact belongs to a different guest database");
        let route = serde_json::to_string(&binding)?;
        let encoded: String = tx.query_one(
            "SELECT i.manifest FROM sandbox_guest_artifact_intake i
             JOIN sandbox_guest_artifact_requests r USING (binding, transfer_id)
             WHERE i.binding = ? AND i.transfer_id = ? AND i.received = i.total AND r.state = 'authorized'",
            params![route, transfer], |row| row.get(0),
        ).context("the requested artifact has not been received")?;
        let manifest: TransferManifest = serde_json::from_str(&encoded)?;
        manifest.validate()?;
        let mut base = Vec::with_capacity(manifest.base_bytes as usize);
        let mut result = Vec::with_capacity(manifest.result.bytes as usize);
        let mut query = tx.prepare(
            "SELECT offset, data FROM sandbox_guest_artifact_chunks
             WHERE binding = ? AND transfer_id = ? ORDER BY offset",
        )?;
        let mut rows = query.query(params![route, transfer])?;
        while let Some(row) = rows.next()? {
            let offset: u32 = row.get(0)?;
            let data: Vec<u8> = row.get(1)?;
            ensure!(
                offset as usize == base.len() + result.len()
                    && !data.is_empty() && data.len() == manifest.chunk_len(offset) as usize,
                "received artifact has inconsistent chunks"
            );
            if offset < manifest.base_bytes {
                base.extend_from_slice(&data);
            } else {
                result.extend_from_slice(&data);
            }
        }
        Ok((manifest, base, result))
    })?;
    let directory = store
        .path()
        .parent()
        .context("guest database has no state directory")?;
    let path = stage(directory, transfer, &manifest, &base, &result)?;
    println!(
        "{}",
        serde_json::json!({
            "transfer_id": transfer, "state": "staged", "repository": path,
            "repository_id": manifest.repository_id, "base_commit": manifest.result.base_commit,
            "result_commit": manifest.result.result_commit,
        })
    );
    Ok(())
}

pub(super) fn stage(
    state_directory: &Path,
    transfer: &str,
    manifest: &TransferManifest,
    base: &[u8],
    result: &[u8],
) -> Result<PathBuf> {
    ensure!(
        base.len() == manifest.base_bytes as usize
            && hash_bytes(base) == manifest.base_sha256
            && result.len() == manifest.result.bytes as usize
            && hash_bytes(result) == manifest.result.sha256,
        "received Git bundles differ from the verified transfer"
    );
    let root = state_directory.canonicalize()?.join("sandbox-artifacts");
    match DirBuilder::new().mode(0o700).create(&root) {
        Ok(()) => {}
        Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error.into()),
    }
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(&root)
        .context("open private guest artifact directory")?;
    ensure!(
        directory.metadata()?.permissions().mode() & 0o077 == 0,
        "guest artifact directory must be private"
    );
    ensure!(
        crate::sys::fs::try_lock_exclusive(&directory)?,
        "guest artifact staging is busy"
    );
    let leaf = format!("{transfer}.git");
    let target = root.join(&leaf);
    let receipt = serde_json::to_vec(&(transfer, manifest))?;
    let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    match openat(&directory, leaf.as_str(), flags, Mode::empty()) {
        Ok(repo) => {
            // Use the guest's already-open state directory. A sandbox may
            // deny opening filesystem root even when this path is readable.
            // The receipt records completed staging. Guest edits made later
            // are outside the host's artifact verification boundary.
            let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
            let prior = File::from(openat(repo, RECEIPT, flags, Mode::empty())?);
            ensure!(
                prior.metadata()?.is_file(),
                "guest staging receipt is not a regular file"
            );
            let mut saved = Vec::new();
            prior
                .take(receipt.len() as u64 + 1)
                .read_to_end(&mut saved)?;
            ensure!(saved == receipt, "guest staging receipt differs");
            return Ok(target);
        }
        Err(Errno::ENOENT) => {}
        Err(error) => return Err(error).context("open guest staging target"),
    }
    let temp = tempfile::tempdir_in(&root)?;
    verify_in(
        temp.path(),
        base,
        result,
        &manifest.result.base_commit,
        &manifest.result.result_commit,
    )?;
    let repo = temp.path().join("stage.git");
    let mut record = crate::sys::fs::create_private_new(&repo.join(RECEIPT))?;
    record.write_all(&receipt)?;
    record.sync_all()?;
    fs::rename(&repo, &target)?;
    directory.sync_all()?;
    Ok(target)
}
