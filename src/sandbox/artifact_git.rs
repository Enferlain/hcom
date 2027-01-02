//! Verify one bundle against a host-selected base in disposable bare staging.

use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use nix::fcntl::{OFlag, open, openat};
use nix::sys::stat::Mode;

use super::artifact_export::validate_size;
use super::openshell::probe::capture;
use super::protocol::MAX_BASE_BUNDLE_BYTES;

const MAX_HEADER: usize = 64 * 1024;
const MIN_GIT_FILE: libc::rlim_t = 128 * 1024 * 1024;
#[cfg(target_os = "linux")]
const MIN_GIT_AS: libc::rlim_t = 512 * 1024 * 1024;

pub(super) fn read_base(path: &Path) -> Result<Vec<u8>> {
    read_base_with_limit(path, MAX_BASE_BUNDLE_BYTES)
}

pub(super) fn read_base_with_limit(path: &Path, max_bytes: usize) -> Result<Vec<u8>> {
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
    read_base_file_with_limit(file, max_bytes)
}

pub(super) fn read_base_file_with_limit(file: File, max_bytes: usize) -> Result<Vec<u8>> {
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file(),
        "the trusted base bundle must be a regular file"
    );
    let bytes = usize::try_from(metadata.len())?;
    validate_base_size(bytes, max_bytes)?;
    let mut data = Vec::with_capacity(bytes + 1);
    file.take(bytes as u64 + 1).read_to_end(&mut data)?;
    ensure!(
        data.len() == bytes,
        "the trusted base bundle changed during read"
    );
    Ok(data)
}

fn validate_base_size(bytes: usize, max_bytes: usize) -> Result<()> {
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

pub(super) fn check_base(base: &[u8], base_id: &str) -> Result<()> {
    check_base_with_limit(base, base_id, MAX_BASE_BUNDLE_BYTES)
}

pub(super) fn check_base_with_limit(base: &[u8], base_id: &str, max_bytes: usize) -> Result<()> {
    validate_commit(base_id)?;
    check_header(base, base_id, None, max_bytes)
}

fn check_header(
    data: &[u8],
    head: &str,
    prerequisite: Option<&str>,
    max_base_bytes: usize,
) -> Result<()> {
    if prerequisite.is_some() {
        validate_size(data.len())?;
    } else {
        validate_base_size(data.len(), max_base_bytes)?;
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

pub(super) fn git_file_limit(max_base_bytes: usize) -> libc::rlim_t {
    MIN_GIT_FILE.max((max_base_bytes as libc::rlim_t).saturating_mul(2))
}

#[cfg(target_os = "linux")]
pub(super) fn git_as_limit(max_base_bytes: usize) -> libc::rlim_t {
    MIN_GIT_AS.max((max_base_bytes as libc::rlim_t).saturating_mul(4))
}

pub(super) fn controlled_git_for_base(
    git: &Path,
    root: &Path,
    directory: &Path,
    max_base_bytes: usize,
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

pub(super) fn verify(base: &[u8], bundle: &[u8], base_id: &str, result_id: &str) -> Result<()> {
    let staging = tempfile::tempdir()?;
    verify_in(staging.path(), base, bundle, base_id, result_id)
}

/// Populate and verify stage.git in a fresh private directory.
pub(super) fn verify_in(
    root: &Path,
    base: &[u8],
    bundle: &[u8],
    base_id: &str,
    result_id: &str,
) -> Result<()> {
    check_base(base, base_id)?;
    validate_commit(result_id)?;
    ensure!(
        base_id.len() == result_id.len() && base_id != result_id,
        "invalid Git base/result pair"
    );
    check_header(bundle, result_id, Some(base_id), MAX_BASE_BUNDLE_BYTES)?;

    let git = git_executable()?;
    fs::write(root.join("base.bundle"), base)?;
    fs::write(root.join("result.bundle"), bundle)?;
    let run = |args: &[&str]| -> Result<Vec<u8>> {
        let mut cmd = controlled_git_for_base(&git, root, root, base.len())?;
        cmd.args(args);
        capture(
            cmd,
            "Git artifact staging",
            Duration::from_secs(30),
            None,
            128 * 1024,
        )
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
                check_header(data.as_bytes(), &head, Some(&base), MAX_BASE_BUNDLE_BYTES).is_err()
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
        let base = read_base(&root.path().join("base.bundle")).unwrap();
        let bundle = read_base(&root.path().join("output.bundle")).unwrap();
        let index = fs::read(root.path().join(".git/index")).unwrap();
        verify(&base, &bundle, &base_id, &result_id).unwrap();
        let manifest = crate::sandbox::protocol::TransferManifest {
            repository_id: "fixture".into(),
            base_bytes: base.len() as u32,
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
        assert!(verify(&base, &bundle, &base_id, &"0".repeat(result_id.len())).is_err());
        assert!(verify(&base, &base, &base_id, &result_id).is_err());
        assert!(verify(&base, &bundle[..bundle.len() - 1], &base_id, &result_id).is_err());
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
        }
    }
}
