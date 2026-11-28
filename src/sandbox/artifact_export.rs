//! Guest-side export of one fixed-path artifact. The host independently
//! verifies ownership, caps its own read, and validates the received bytes.

use std::fs::File;
use std::io::{IsTerminal, Read, Write};
use std::os::fd::AsFd;

use super::openshell::hash_bytes;
use anyhow::{Context, Result, ensure};
use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::Mode;

pub(crate) const COMMAND: &str = "sandbox-guest-bundle";
use super::protocol::MAX_ARTIFACT_BYTES;
const DIR_FLAGS: OFlag = OFlag::O_RDONLY
    .union(OFlag::O_DIRECTORY)
    .union(OFlag::O_NOFOLLOW)
    .union(OFlag::O_CLOEXEC);

pub(super) fn validate_hash(value: &str) -> Result<()> {
    ensure!(
        value.len() == 64
            && value
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "expected a lowercase SHA-256 digest"
    );
    Ok(())
}

pub(super) fn validate_size(bytes: usize) -> Result<()> {
    ensure!(
        (1..=MAX_ARTIFACT_BYTES).contains(&bytes),
        "sandbox artifact size exceeds the allowed range"
    );
    Ok(())
}

fn read_bundle(sandbox: impl AsFd, slot: &str, bytes: usize, hash: &str) -> Result<Vec<u8>> {
    validate_hash(slot).context("invalid sandbox artifact slot")?;
    validate_hash(hash).context("invalid sandbox artifact digest")?;
    validate_size(bytes)?;
    let staging = openat(sandbox, "hcom-artifacts", DIR_FLAGS, Mode::empty())
        .context("open managed sandbox artifact directory")?;
    let name = format!("{slot}.bundle");
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = File::from(
        openat(staging, name.as_str(), flags, Mode::empty())
            .context("open staged sandbox artifact")?,
    );
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "sandbox artifact must be a regular file"
    );
    ensure!(
        metadata.len() == bytes as u64,
        "sandbox artifact size differs from its declaration"
    );
    let mut content = Vec::with_capacity(bytes + 1);
    file.take(bytes as u64 + 1).read_to_end(&mut content)?;
    ensure!(
        content.len() == bytes && hash_bytes(&content) == hash,
        "sandbox artifact bytes differ from its declaration"
    );
    Ok(content)
}

pub(crate) fn run(args: &[String]) -> Result<()> {
    let [slot, size, hash] = args else {
        anyhow::bail!("usage: {COMMAND} <request-slot> <byte-count> <sha256>");
    };
    let stdout = std::io::stdout();
    ensure!(
        !stdout.is_terminal(),
        "sandbox artifact export requires piped stdout"
    );
    let size: usize = size
        .parse()
        .context("invalid sandbox artifact byte count")?;
    let sandbox =
        open("/sandbox", DIR_FLAGS, Mode::empty()).context("open managed sandbox directory")?;
    let content = read_bundle(sandbox, slot, size, hash)?;
    stdout.lock().write_all(&content)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::symlink;

    #[test]
    fn exports_only_exact_regular_file_from_fixed_slot() {
        let temp = tempfile::tempdir().unwrap();
        let staging = temp.path().join("sandbox/hcom-artifacts");
        fs::create_dir_all(&staging).unwrap();
        let root = File::open(temp.path().join("sandbox")).unwrap();
        let slot = "a".repeat(64);
        let path = staging.join(format!("{slot}.bundle"));
        let content = b"bundle bytes";
        let hash = hash_bytes(content);
        fs::write(&path, content).unwrap();
        assert_eq!(
            read_bundle(&root, &slot, content.len(), &hash).unwrap(),
            content
        );
        for (key, count, digest) in [
            ("../wrong", content.len(), hash.as_str()),
            ("https://example.test", content.len(), hash.as_str()),
            (&slot, content.len() - 1, hash.as_str()),
            (&slot, MAX_ARTIFACT_BYTES + 1, hash.as_str()),
            (&slot, content.len(), slot.as_str()),
        ] {
            assert!(read_bundle(&root, key, count, digest).is_err());
        }
        fs::rename(&path, staging.join("target")).unwrap();
        symlink("target", &path).unwrap();
        assert!(read_bundle(&root, &slot, content.len(), &hash).is_err());

        fs::rename(&staging, temp.path().join("moved")).unwrap();
        symlink(temp.path().join("moved"), &staging).unwrap();
        assert!(read_bundle(&root, &slot, content.len(), &hash).is_err());
    }
}
