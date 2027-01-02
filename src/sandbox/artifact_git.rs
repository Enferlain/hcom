//! Verify one bundle against a host-selected base in disposable bare staging.

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use nix::errno::Errno;
use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::Mode;
use sha2::{Digest, Sha256};

use super::artifact_export::validate_size;
use super::openshell::probe::capture;
#[cfg(test)]
use super::protocol::MAX_BASE_BUNDLE_BYTES;

const MAX_HEADER: usize = 64 * 1024;
const MIN_GIT_FILE: libc::rlim_t = 128 * 1024 * 1024;
#[cfg(target_os = "linux")]
const MIN_GIT_AS: libc::rlim_t = 512 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct BaseBundleInfo {
    pub bytes: u64,
    pub sha256: String,
}

pub(super) fn open_base(path: &Path) -> Result<File> {
    ensure!(
        path.is_absolute() && !path.components().any(|part| part == Component::ParentDir),
        "the trusted base bundle must be an absolute local path"
    );
    let mut parts = path.components();
    parts.next(); // The path is absolute.
    let mut parts = parts.peekable();
    let dir_flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
    let mut dir = open("/", dir_flags, Mode::empty()).context("open host filesystem root")?;
    let file = loop {
        let part = parts
            .next()
            .context("missing trusted base bundle filename")?;
        if parts.peek().is_none() {
            let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
            break File::from(
                openat(dir, part.as_os_str(), flags, Mode::empty())
                    .context("open trusted base bundle")?,
            );
        }
        dir = openat(dir, part.as_os_str(), dir_flags, Mode::empty())
            .context("open trusted base bundle directory")?;
    };
    Ok(file)
}

#[cfg(test)]
pub(super) fn read_base(path: &Path) -> Result<Vec<u8>> {
    read_base_with_limit(path, MAX_BASE_BUNDLE_BYTES)
}

#[cfg(test)]
pub(super) fn read_base_with_limit(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    let file = open_base(path)?;
    read_base_file_with_limit(file, max_bytes)
}

#[cfg(test)]
pub(super) fn read_base_file_with_limit(file: File, max_bytes: u64) -> Result<Vec<u8>> {
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "the trusted base bundle must be a regular file"
    );
    let bytes = metadata.len();
    validate_base_size(bytes, max_bytes)?;
    let len = usize::try_from(bytes)?;
    let mut data = Vec::with_capacity(len + 1);
    file.take(bytes + 1).read_to_end(&mut data)?;
    ensure!(
        data.len() == len,
        "the trusted base bundle changed during read"
    );
    Ok(data)
}

/// Stream a base bundle file to validate size, header, and SHA-256 without
/// buffering the entire file in memory.
pub(super) fn inspect_base_file(
    file: &mut File,
    base_id: &str,
    max_bytes: u64,
    mut copy_to: Option<&mut File>,
) -> Result<BaseBundleInfo> {
    validate_commit(base_id)?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "the trusted base bundle must be a regular file"
    );
    let bytes = metadata.len();
    validate_base_size(bytes, max_bytes)?;
    file.seek(SeekFrom::Start(0))?;

    let mut hasher = Sha256::new();
    let mut header = Vec::with_capacity(MAX_HEADER.min(bytes as usize));
    let mut buf = vec![0u8; MAX_HEADER];
    let mut read_bytes: u64 = 0;
    let mut limited = file.take(bytes.saturating_add(1));
    loop {
        let n = limited.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let chunk = &buf[..n];
        if header.len() < MAX_HEADER {
            let take = (MAX_HEADER - header.len()).min(chunk.len());
            header.extend_from_slice(&chunk[..take]);
        }
        hasher.update(chunk);
        if let Some(out) = copy_to.as_deref_mut() {
            out.write_all(chunk)?;
        }
        read_bytes = read_bytes.saturating_add(n as u64);
        ensure!(
            read_bytes <= bytes,
            "the trusted base bundle changed during read"
        );
    }
    ensure!(
        read_bytes == bytes,
        "the trusted base bundle changed during read"
    );
    check_header_prefix(&header, bytes, base_id, None, max_bytes)?;
    Ok(BaseBundleInfo {
        bytes,
        sha256: hex_lower(&hasher.finalize()),
    })
}

pub(super) fn inspect_base_with_limit(
    path: &Path,
    base_id: &str,
    max_bytes: u64,
) -> Result<BaseBundleInfo> {
    let mut file = open_base(path)?;
    inspect_base_file(&mut file, base_id, max_bytes, None)
}

/// Read one bounded chunk from a verified disk-backed base bundle.
pub(super) fn read_base_chunk(
    path: &Path,
    offset: u64,
    length: u32,
    expected_bytes: u64,
) -> Result<Vec<u8>> {
    let mut file = open_base(path)?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "the trusted base bundle must be a regular file"
    );
    ensure!(
        metadata.len() == expected_bytes,
        "stored base bundle size changed"
    );
    ensure!(
        offset.checked_add(u64::from(length)) <= Some(expected_bytes),
        "base bundle chunk exceeds stored file size"
    );
    file.seek(SeekFrom::Start(offset))?;
    let mut data = vec![0u8; length as usize];
    file.read_exact(&mut data)
        .context("read stored base bundle chunk")?;
    Ok(data)
}

pub(super) fn hex_lower(digest: &[u8]) -> String {
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn validate_base_size(bytes: u64, max_bytes: u64) -> Result<()> {
    let max_mib = max_bytes / (1024 * 1024);
    ensure!(
        (1..=max_bytes).contains(&bytes),
        "sandbox base bundle must be between 1 byte and {max_mib} MiB (got {bytes} bytes); adjust max_base_bundle_mib in sandbox-profiles.toml or HCOM_SANDBOX_MAX_BASE_BUNDLE_MIB (up to {} MiB)",
        super::protocol::HARD_MAX_BASE_BUNDLE_MIB
    );
    Ok(())
}

pub(super) fn validate_commit(id: &str) -> Result<()> {
    ensure!(
        matches!(id.len(), 40 | 64) && id.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')),
        "expected a full lowercase Git object ID"
    );
    Ok(())
}

#[cfg(test)]
pub(super) fn check_base(base: &[u8], base_id: &str) -> Result<()> {
    check_base_with_limit(base, base_id, MAX_BASE_BUNDLE_BYTES)
}

#[cfg(test)]
pub(super) fn check_base_with_limit(base: &[u8], base_id: &str, max_bytes: u64) -> Result<()> {
    validate_commit(base_id)?;
    check_header_prefix(base, base.len() as u64, base_id, None, max_bytes)
}

pub(super) fn check_header_prefix(
    data: &[u8],
    total_bytes: u64,
    head: &str,
    prerequisite: Option<&str>,
    max_base_bytes: u64,
) -> Result<()> {
    if prerequisite.is_some() {
        validate_size(usize::try_from(total_bytes)?)?;
    } else {
        validate_base_size(total_bytes, max_base_bytes)?;
    }
    let format = if head.len() == 40 { "sha1" } else { "sha256" };
    let end = data[..data.len().min(MAX_HEADER)]
        .windows(2)
        .position(|pair| pair == b"\n\n")
        .context("missing or oversized Git bundle header")?;
    let mut lines = std::str::from_utf8(&data[..end])?.lines();
    match lines.next() {
        Some("# v2 git bundle") if format == "sha1" => {}
        Some("# v3 git bundle") => ensure!(
            lines.next() == Some(format!("@object-format={format}").as_str()),
            "unexpected Git bundle capabilities"
        ),
        _ => anyhow::bail!("unsupported Git bundle format"),
    }
    if let Some(base) = prerequisite {
        let line = lines
            .next()
            .context("Git bundle has no base prerequisite")?;
        ensure!(
            line.split_once(' ').map(|(object, _)| object) == Some(format!("-{base}").as_str()),
            "Git bundle prerequisite differs from the trusted base"
        );
    }
    let line = lines
        .next()
        .context("Git bundle has no advertised result")?;
    let (commit, reference) = line
        .split_once(' ')
        .context("invalid advertised Git reference")?;
    ensure!(
        commit == head && reference.starts_with("refs/heads/") && lines.next().is_none(),
        "Git bundle must advertise exactly the expected commit"
    );
    Ok(())
}

pub(super) fn git_executable() -> Result<PathBuf> {
    let path = std::env::var_os("PATH").context("locate the host Git executable")?;
    std::env::split_paths(&path)
        .filter(|dir| dir.is_absolute())
        .filter_map(|dir| fs::canonicalize(dir.join("git")).ok())
        .find(|exe| {
            exe.metadata()
                .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
        })
        .context("no executable Git found on the host PATH")
}

pub(super) fn git_file_limit(max_base_bytes: u64) -> libc::rlim_t {
    MIN_GIT_FILE.max((max_base_bytes as libc::rlim_t).saturating_mul(2))
}

#[cfg(target_os = "linux")]
pub(super) fn git_as_limit(max_base_bytes: u64) -> libc::rlim_t {
    MIN_GIT_AS.max((max_base_bytes as libc::rlim_t).saturating_mul(4))
}

pub(super) fn controlled_git_for_base(
    git: &Path,
    root: &Path,
    directory: &Path,
    max_base_bytes: u64,
) -> Result<Command> {
    let git_directory = git
        .parent()
        .context("Git executable has no parent directory")?;
    let mut cmd = Command::new(git);
    cmd.env_clear()
        .env("PATH", git_directory)
        .env("HOME", root)
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root)
        .env("GIT_CONFIG_SYSTEM", "/dev/null")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .current_dir(directory)
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "pack.threads=1",
            "-c",
            "core.packedGitWindowSize=16m",
            "-c",
            "core.packedGitLimit=64m",
            "-c",
            "pack.deltaCacheSize=32m",
            "-c",
            "pack.windowMemory=64m",
        ]);
    let file_limit = git_file_limit(max_base_bytes);
    #[cfg(target_os = "linux")]
    let as_limit = git_as_limit(max_base_bytes);
    // Only the child is limited. Git may expand a thin pack with base objects.
    unsafe {
        cmd.pre_exec(move || {
            let limit = libc::rlimit {
                rlim_cur: file_limit,
                rlim_max: file_limit,
            };
            if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            #[cfg(target_os = "linux")]
            {
                let memory = libc::rlimit {
                    rlim_cur: as_limit,
                    rlim_max: as_limit,
                };
                if libc::setrlimit(libc::RLIMIT_AS, &memory) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    cmd.env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(["-c", "core.fsmonitor=false"]);
    Ok(cmd)
}

/// Verify a disk-backed base bundle and incremental result bundle without
/// reading the base bundle into memory.
pub(super) fn verify_base_path(
    base_path: &Path,
    bundle: &[u8],
    base_id: &str,
    result_id: &str,
    max_base_bytes: u64,
) -> Result<BaseBundleInfo> {
    let staging = tempfile::tempdir()?;
    let staged_base = staging.path().join("base.bundle");
    let info = link_or_stream_copy(base_path, &staged_base, base_id, max_base_bytes)?;
    let staged_result = staging.path().join("result.bundle");
    fs::write(&staged_result, bundle)?;
    verify_staged_files(
        staging.path(),
        info.bytes,
        base_id,
        result_id,
        max_base_bytes,
    )?;
    Ok(info)
}

/// Hard-link `source` into `dest` when on the same filesystem (falling back to
/// streaming copy on `EXDEV`), and validate size, header, and SHA-256 on the
/// staged file.
pub(super) fn link_or_stream_copy(
    source: &Path,
    dest: &Path,
    base_id: &str,
    max_base_bytes: u64,
) -> Result<BaseBundleInfo> {
    let mut file = open_base(source)?;
    match fs::hard_link(source, dest) {
        Ok(()) => {
            let mut staged = open_base(dest)?;
            inspect_base_file(&mut staged, base_id, max_base_bytes, None)
        }
        Err(err) if err.raw_os_error() == Some(Errno::EXDEV as i32) => {
            let mut out = crate::sys::fs::create_private_new(dest)?;
            let info = inspect_base_file(&mut file, base_id, max_base_bytes, Some(&mut out))?;
            out.sync_all()?;
            Ok(info)
        }
        Err(err) => Err(err).context("stage trusted base bundle"),
    }
}

/// Populate and verify `stage.git` in `root` using `base.bundle` and
/// `result.bundle` already written inside `root`.
pub(super) fn verify_staged_files(
    root: &Path,
    base_bytes: u64,
    base_id: &str,
    result_id: &str,
    max_base_bytes: u64,
) -> Result<()> {
    validate_commit(base_id)?;
    validate_commit(result_id)?;
    ensure!(
        base_id.len() == result_id.len() && base_id != result_id,
        "invalid Git base/result pair"
    );
    validate_base_size(base_bytes, max_base_bytes)?;
    let result_path = root.join("result.bundle");
    let result_len = result_path.metadata()?.len();
    let mut prefix = vec![0u8; MAX_HEADER.min(result_len as usize)];
    File::open(&result_path)?.read_exact(&mut prefix)?;
    check_header_prefix(
        &prefix,
        result_len,
        result_id,
        Some(base_id),
        max_base_bytes,
    )?;

    let git = git_executable()?;
    let run = |args: &[&str]| -> Result<Vec<u8>> {
        let mut cmd = controlled_git_for_base(&git, root, root, base_bytes)?;
        cmd.args(args);
        let mib = base_bytes / (1024 * 1024);
        let timeout = Duration::from_secs(30).max(Duration::from_secs((mib / 4).min(600)));
        capture(cmd, "Git artifact staging", timeout, None, 128 * 1024)
    };
    let format = if base_id.len() == 40 {
        "--object-format=sha1"
    } else {
        "--object-format=sha256"
    };
    run(&["init", "--bare", "--template=", format, "stage.git"])?;
    for item in ["base.bundle", "result.bundle"] {
        let path = format!("../{item}");
        run(&["-C", "stage.git", "bundle", "verify", &path])?;
        run(&["-C", "stage.git", "bundle", "unbundle", &path])?;
    }
    for id in [base_id, result_id] {
        ensure!(
            run(&["-C", "stage.git", "cat-file", "-t", id])? == b"commit\n",
            "Git artifact identity must name a commit"
        );
    }
    run(&[
        "-C",
        "stage.git",
        "merge-base",
        "--is-ancestor",
        base_id,
        result_id,
    ])?;
    run(&["-C", "stage.git", "fsck", "--strict", result_id])?;
    run(&[
        "-C",
        "stage.git",
        "update-ref",
        "refs/heads/hcom-base",
        base_id,
    ])?;
    run(&[
        "-C",
        "stage.git",
        "update-ref",
        "refs/heads/hcom-result",
        result_id,
    ])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_extra_bundle_headers_and_unexpected_refs() {
        let base = "a".repeat(64);
        let head = "b".repeat(64);
        let header = format!("# v3 git bundle\n@object-format=sha256\n-{base} base\n");
        for (prefix, refs) in [
            (header.clone(), format!("{head} refs/tags/output")),
            (
                format!("{header}-{head} extra\n"),
                format!("{head} refs/heads/main"),
            ),
            (
                header.replace(
                    "@object-format=sha256\n",
                    "@object-format=sha256\n@filter=blob:none\n",
                ),
                format!("{head} refs/heads/main"),
            ),
            (
                header.replace("v3", "v2"),
                format!("{head} refs/heads/main"),
            ),
            (
                format!("{header}{}", " ".repeat(MAX_HEADER)),
                format!("{head} refs/heads/main"),
            ),
        ] {
            let data = format!("{prefix}{refs}\n\n");
            assert!(
                check_header_prefix(
                    data.as_bytes(),
                    data.len() as u64,
                    &head,
                    Some(&base),
                    MAX_BASE_BUNDLE_BYTES,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn verifies_exact_incremental_bundle_and_rejects_wrong_identity_or_corruption() {
        for object_format in ["--object-format=sha1", "--object-format=sha256"] {
            verify_fixture(object_format);
        }
    }

    fn verify_fixture(object_format: &str) {
        let root = tempfile::tempdir().unwrap();
        let git = git_executable().unwrap();
        let run = |args: &[&str]| {
            let output = Command::new(&git)
                .env_clear()
                .env("HOME", root.path())
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .current_dir(root.path())
                .args([
                    "-c",
                    "user.name=fixture",
                    "-c",
                    "user.email=fixture@localhost",
                ])
                .args(args)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap().trim().to_owned()
        };
        run(&[
            "init",
            "--template=",
            object_format,
            "--initial-branch=main",
        ]);
        fs::write(root.path().join("content"), b"base").unwrap();
        run(&["add", "content"]);
        run(&["commit", "-m", "base"]);
        let base_id = run(&["rev-parse", "HEAD"]);
        run(&["bundle", "create", "base.bundle", "refs/heads/main"]);
        fs::write(root.path().join("content"), b"result").unwrap();
        run(&["commit", "-am", "result"]);
        let result_id = run(&["rev-parse", "HEAD"]);
        let range = format!("{base_id}..refs/heads/main");
        run(&["bundle", "create", "output.bundle", &range]);
        let base_path = root.path().join("base.bundle");
        let bundle_path = root.path().join("output.bundle");
        let base = read_base(&base_path).unwrap();
        let bundle = read_base(&bundle_path).unwrap();
        let index = fs::read(root.path().join(".git/index")).unwrap();
        let info = verify_base_path(
            &base_path,
            &bundle,
            &base_id,
            &result_id,
            MAX_BASE_BUNDLE_BYTES,
        )
        .unwrap();
        assert_eq!(info.bytes, base.len() as u64);
        assert_eq!(info.sha256, crate::sandbox::openshell::hash_bytes(&base));
        let manifest = crate::sandbox::protocol::TransferManifest {
            repository_id: "fixture".into(),
            base_bytes: base.len() as u64,
            base_sha256: crate::sandbox::openshell::hash_bytes(&base),
            result: crate::sandbox::protocol::ArtifactDescriptor {
                base_commit: base_id.clone(),
                result_commit: result_id.clone(),
                bytes: bundle.len() as u32,
                sha256: crate::sandbox::openshell::hash_bytes(&bundle),
            },
        };
        let transfer = "f".repeat(64);
        let stage = || {
            super::super::artifact_stage::stage(root.path(), &transfer, &manifest, &base, &bundle)
        };
        let repo = stage().unwrap();
        assert_eq!(stage().unwrap(), repo);
        let repo = repo.to_str().unwrap();
        assert_eq!(
            run(&["-C", repo, "rev-parse", "refs/heads/hcom-base"]),
            base_id
        );
        assert_eq!(
            run(&["-C", repo, "rev-parse", "refs/heads/hcom-result"]),
            result_id
        );
        assert_eq!(
            run(&["-C", repo, "rev-parse", "--is-bare-repository"]),
            "true"
        );
        let mut corrupted = bundle.clone();
        corrupted[0] ^= 1;
        assert!(
            super::super::artifact_stage::stage(
                root.path(),
                &"0".repeat(64),
                &manifest,
                &base,
                &corrupted,
            )
            .is_err()
        );
        assert_eq!(fs::read(root.path().join(".git/index")).unwrap(), index);
        assert_eq!(fs::read(root.path().join("content")).unwrap(), b"result");
        assert!(
            verify_base_path(
                &base_path,
                &bundle,
                &base_id,
                &"0".repeat(result_id.len()),
                MAX_BASE_BUNDLE_BYTES,
            )
            .is_err()
        );
        assert!(
            verify_base_path(
                &base_path,
                &base,
                &base_id,
                &result_id,
                MAX_BASE_BUNDLE_BYTES
            )
            .is_err()
        );
        assert!(
            verify_base_path(
                &base_path,
                &bundle[..bundle.len() - 1],
                &base_id,
                &result_id,
                MAX_BASE_BUNDLE_BYTES,
            )
            .is_err()
        );
        let link = root.path().join("link.bundle");
        std::os::unix::fs::symlink("base.bundle", &link).unwrap();
        assert!(read_base(&link).is_err());
        let linked_dir = root.path().join("linked-dir");
        std::os::unix::fs::symlink(root.path(), &linked_dir).unwrap();
        assert!(read_base(&linked_dir.join("base.bundle")).is_err());
        assert!(read_base(&root.path().join("../base.bundle")).is_err());
        assert!(read_base(Path::new("https://example.test/base.bundle")).is_err());
    }

    #[test]
    fn git_resource_limits_scale_above_defaults() {
        assert_eq!(
            git_file_limit(64 * 1024 * 1024),
            128 * 1024 * 1024 as libc::rlim_t
        );
        assert_eq!(
            git_file_limit(512 * 1024 * 1024),
            1024 * 1024 * 1024 as libc::rlim_t
        );
        #[cfg(target_os = "linux")]
        {
            assert_eq!(
                git_as_limit(64 * 1024 * 1024),
                512 * 1024 * 1024 as libc::rlim_t
            );
            assert_eq!(
                git_as_limit(512 * 1024 * 1024),
                2048 * 1024 * 1024 as libc::rlim_t
            );
            assert_eq!(
                git_as_limit(2u64 * 1024 * 1024 * 1024),
                8u64 * 1024 * 1024 * 1024 as libc::rlim_t
            );
        }
    }

    #[test]
    fn streams_base_inspection_and_chunk_reads_without_full_buffer() {
        let dir = tempfile::tempdir().unwrap();
        let base_id = "a".repeat(40);
        let mut content = format!("# v2 git bundle\n{base_id} refs/heads/main\n\n").into_bytes();
        content.extend(vec![0x5a; 200 * 1024]); // > MAX_HEADER (64 KiB)
        let path = dir.path().join("base.bundle");
        fs::write(&path, &content).unwrap();

        let info = inspect_base_with_limit(&path, &base_id, MAX_BASE_BUNDLE_BYTES).unwrap();
        assert_eq!(info.bytes, content.len() as u64);
        assert_eq!(info.sha256, crate::sandbox::openshell::hash_bytes(&content));

        let mid = 100 * 1024u64;
        let chunk = read_base_chunk(&path, mid, 4096, info.bytes).unwrap();
        assert_eq!(chunk, content[mid as usize..mid as usize + 4096]);
        assert!(read_base_chunk(&path, info.bytes - 10, 20, info.bytes).is_err());
        assert!(read_base_chunk(&path, 0, 10, info.bytes + 1).is_err());
    }
}
