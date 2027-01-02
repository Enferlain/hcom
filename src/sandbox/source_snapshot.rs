//! Prepare an immutable Git-only launch input before allocating any VM.

use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::os::unix::{ffi::OsStrExt, fs::OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use nix::{
    fcntl::{OFlag, openat},
    sys::stat::Mode,
};
use serde::Serialize;

use super::artifact_git::{
    check_base_with_limit, controlled_git_for_base, git_executable, read_base_file_with_limit,
    read_base_with_limit, validate_commit,
};
use super::controller::LaunchSnapshot;
use super::openshell::{hash_bytes, probe::capture};
use super::protocol::{
    DEFAULT_MAX_BASE_BUNDLE_BYTES, HARD_MAX_BASE_BUNDLE_MIB, MAX_BASE_BUNDLE_BYTES,
    resolve_base_bundle_limit_bytes, validate_transfer_id,
};

const GIT_TIMEOUT: Duration = Duration::from_secs(30);
const STATUS_LIMIT: usize = 4 * 1024 * 1024;
const REFERENCE: &str = "refs/heads/hcom-input";
pub(crate) const GUEST_COMMAND: &str = "sandbox-guest-source";

fn git_timeout_for_base(max_base_bytes: usize) -> Duration {
    let mib = (max_base_bytes / (1024 * 1024)) as u64;
    GIT_TIMEOUT.max(Duration::from_secs((mib / 4).min(300)))
}

#[derive(Serialize)]
pub struct SourceProvenance {
    pub repository_id: String,
    pub base_commit: String,
    pub base_sha256: String,
    pub base_bytes: usize,
    pub explicit_selection: bool,
    pub local_changes_excluded: bool,
}

pub struct PreparedSource {
    pub provenance: SourceProvenance,
    pub snapshot: LaunchSnapshot,
    pub bundle: PathBuf,
}

impl PreparedSource {
    /// The caller supplies its new private run directory. Reads the source
    /// through Git and writes only into that run directory and private staging.
    #[cfg(test)]
    pub fn prepare(source: &Path, selection: Option<&str>, run_dir: &Path) -> Result<Self> {
        Self::prepare_with_limit(
            source,
            selection,
            run_dir,
            resolve_base_bundle_limit_bytes(None)?,
        )
    }

    pub fn prepare_with_limit(
        source: &Path,
        selection: Option<&str>,
        run_dir: &Path,
        max_base_bytes: usize,
    ) -> Result<Self> {
        let git = git_executable()?;
        let run_dir = run_dir
            .canonicalize()
            .context("resolve private run directory")?;
        let temp = tempfile::tempdir_in(&run_dir).context("create private source staging")?;
        let temp = temp.path();
        let source = source
            .canonicalize()
            .context("resolve sandbox source directory")?;
        let run = |args: &[&str]| {
            run_git_with_limit(&git, temp, &source, args, STATUS_LIMIT, max_base_bytes)
        };
        ensure!(
            run(&["rev-parse", "--is-inside-work-tree"])? == b"true\n",
            "sandbox source must be inside a Git working tree"
        );
        ensure!(
            run(&["rev-parse", "--is-shallow-repository"])? == b"false\n",
            "sandbox source requires complete Git history; shallow clones are unsupported"
        );
        let revision = selection.unwrap_or("HEAD");
        if revision != "HEAD" {
            validate_commit(revision)?;
        }
        let base_commit = resolve_commit(&run, revision)?;
        if revision != "HEAD" {
            ensure!(
                base_commit == revision,
                "sandbox source ID must name a commit directly"
            );
        }
        let common = git_path(&run(&[
            "rev-parse",
            "--path-format=absolute",
            "--git-common-dir",
        ])?)?;
        let repository_id = hash_bytes(common.as_os_str().as_bytes());
        let objects = git_path(&run(&[
            "rev-parse",
            "--path-format=absolute",
            "--git-path",
            "objects",
        ])?)?;
        let local_changes_excluded = dirty(&git, temp, &source, &run)?;
        ensure!(
            !local_changes_excluded || selection.is_some(),
            "sandbox source has local work that would be excluded; use --hcom-sandbox-source HEAD or a full commit ID to acknowledge"
        );
        if revision == "HEAD" {
            ensure!(
                base_commit == resolve_commit(&run, revision)?,
                "sandbox source HEAD changed during snapshot preparation; retry"
            );
        }

        // Git packs only the objects reachable from this one staged ref. The
        // source object directory is read through an alternate, never copied.
        let stage = temp.join("stage.git");
        let run_staged = |args: &[&str]| {
            run_git_with_limit(&git, temp, &stage, args, STATUS_LIMIT, max_base_bytes)
        };
        run_git(
            &git,
            temp,
            temp,
            &[
                "init",
                "--bare",
                "--template=",
                object_format(&base_commit),
                "stage.git",
            ],
            STATUS_LIMIT,
        )?;
        let mut alternate = objects.as_os_str().as_bytes().to_vec();
        ensure!(
            !alternate.contains(&b'\n'),
            "unsupported newline in Git object path"
        );
        alternate.push(b'\n');
        fs::write(stage.join("objects/info/alternates"), alternate)?;
        run_staged(&["update-ref", REFERENCE, &base_commit])?;
        run_staged(&["bundle", "create", "../input.bundle", REFERENCE])?;

        let staged_bundle = temp.join("input.bundle");
        let bytes = read_base_with_limit(&staged_bundle, max_base_bytes)?;
        let snapshot = LaunchSnapshot::capture(&repository_id, &base_commit, &bytes)?;
        // Verify the self-contained pack with no alternate before publication.
        import(
            &git,
            temp,
            &staged_bundle,
            &base_commit,
            "verify.git",
            true,
            max_base_bytes,
        )?;
        let provenance = SourceProvenance {
            repository_id,
            base_commit,
            base_sha256: hash_bytes(&bytes),
            base_bytes: bytes.len(),
            explicit_selection: selection.is_some(),
            local_changes_excluded,
        };
        let bundle = run_dir.join("base.bundle");
        fs::hard_link(&staged_bundle, &bundle).context("publish retained source bundle")?;
        Ok(Self {
            provenance,
            snapshot,
            bundle,
        })
    }
}

pub(crate) fn guest_main(args: &[String]) -> Result<()> {
    let (bundle, commit, digest, checkout, max_base_bytes) = match args {
        [bundle, commit, digest, checkout] => (
            bundle,
            commit,
            digest,
            checkout,
            resolve_base_bundle_limit_bytes(None)?,
        ),
        [bundle, commit, digest, checkout, limit] => {
            let parsed = limit
                .parse::<usize>()
                .context("invalid sandbox guest base bundle limit")?;
            ensure!(
                (1..=MAX_BASE_BUNDLE_BYTES).contains(&parsed),
                "sandbox guest base bundle limit must be between 1 byte and {HARD_MAX_BASE_BUNDLE_MIB} MiB"
            );
            (bundle, commit, digest, checkout, parsed)
        }
        _ => anyhow::bail!(
            "usage: hcom sandbox-guest-source <bundle> <commit> <sha256> <checkout> [max_base_bytes]"
        ),
    };
    install_guest_source(
        Path::new(bundle),
        commit,
        digest,
        Path::new(checkout),
        max_base_bytes,
    )
}

/// Install a checked copy into a new guest-local checkout. The guest verifies
/// the exact host-selected bytes and commit before it materializes any files.
fn install_guest_source(
    bundle: &Path,
    commit: &str,
    digest: &str,
    checkout: &Path,
    max_base_bytes: usize,
) -> Result<()> {
    for path in [bundle, checkout] {
        ensure!(
            path.is_absolute()
                && path.file_name().is_some()
                && !path
                    .components()
                    .any(|part| matches!(part, Component::ParentDir)),
            "sandbox guest source paths must be absolute with no parent components"
        );
    }
    let parent = checkout.parent().context("missing guest checkout parent")?;
    ensure!(
        bundle.parent() == Some(parent),
        "guest source bundle must be next to its checkout"
    );
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(parent)?;
    ensure!(
        crate::sys::fs::try_lock_exclusive(&directory)?,
        "guest source setup is already running"
    );
    match checkout.symlink_metadata() {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(err.into()),
        Ok(_) => anyhow::bail!("guest checkout path already exists"),
    }
    validate_commit(commit)?;
    validate_transfer_id(digest)?;
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let input = openat(
        &directory,
        bundle.file_name().context("missing guest bundle name")?,
        flags,
        Mode::empty(),
    )?;
    let bytes = read_base_file_with_limit(File::from(input), max_base_bytes)?;
    ensure!(
        hash_bytes(&bytes) == digest,
        "sandbox input bundle digest mismatch"
    );
    check_base_with_limit(&bytes, commit, max_base_bytes)?;

    let temp = tempfile::tempdir_in(parent)?;
    let git = git_executable()?;
    let copy = temp.path().join("input.bundle");
    fs::write(&copy, bytes)?;
    import(
        &git,
        temp.path(),
        &copy,
        commit,
        "checkout",
        false,
        max_base_bytes,
    )?;

    // The private parent and its lock serialize provisioning attempts.
    fs::rename(temp.path().join("checkout"), checkout).context("publish guest checkout")?;
    Ok(())
}

fn git_path(output: &[u8]) -> Result<PathBuf> {
    let path = Path::new(OsStr::from_bytes(
        output.strip_suffix(b"\n").context("invalid Git path")?,
    ));
    ensure!(path.is_absolute(), "Git path is not absolute");
    Ok(path.canonicalize()?)
}

fn resolve_commit(run: &impl Fn(&[&str]) -> Result<Vec<u8>>, revision: &str) -> Result<String> {
    let output = run(&[
        "rev-parse",
        "--verify",
        "--end-of-options",
        &format!("{revision}^{{commit}}"),
    ])
    .context("resolve selected sandbox source commit")?;
    let commit = std::str::from_utf8(&output)?.trim();
    validate_commit(commit)?;
    Ok(commit.to_owned())
}

fn dirty(
    git: &Path,
    root: &Path,
    source: &Path,
    run: &impl Fn(&[&str]) -> Result<Vec<u8>>,
) -> Result<bool> {
    // A worktree with hidden index entries or gitlinks requires an explicit
    // selection. Inspect them without running Git inside nested repositories.
    let index = run(&["ls-files", "-v", "-z", "--full-name", "--", ":/"])?;
    if index
        .split(|&b| b == 0)
        .filter_map(|line| line.first())
        .any(|&b| b == b'S' || b.is_ascii_lowercase())
    {
        return Ok(true);
    }
    let modes = run(&[
        "ls-files",
        "--format=%(objectmode)",
        "--full-name",
        "--",
        ":/",
    ])?;
    if modes.split(|&b| b == b'\n').any(|mode| mode == b"160000") {
        return Ok(true);
    }
    let keys = run(&["config", "--null", "--name-only", "--list"])?;
    let mut filters = std::collections::BTreeSet::new();
    for key in std::str::from_utf8(&keys)?.split('\0') {
        if let Some((filter, _)) = key
            .strip_prefix("filter.")
            .and_then(|key| key.rsplit_once('.'))
        {
            filters.insert(filter);
        }
    }
    let mut command = controlled_git_for_base(git, root, source, DEFAULT_MAX_BASE_BUNDLE_BYTES)?;
    let mut index = 0;
    for filter in filters {
        for (setting, value) in [
            ("process", ""),
            ("clean", ""),
            ("smudge", ""),
            ("required", "false"),
        ] {
            command
                .env(
                    format!("GIT_CONFIG_KEY_{index}"),
                    format!("filter.{filter}.{setting}"),
                )
                .env(format!("GIT_CONFIG_VALUE_{index}"), value);
            index += 1;
        }
    }
    command.env("GIT_CONFIG_COUNT", index.to_string());
    command.args([
        "status",
        "--porcelain=v1",
        "--untracked-files=normal",
        "--ignore-submodules=all",
        "-z",
    ]);
    Ok(!capture(
        command,
        "Git source status",
        GIT_TIMEOUT,
        None,
        STATUS_LIMIT,
    )?
    .is_empty())
}

fn run_git(
    git: &Path,
    root: &Path,
    directory: &Path,
    args: &[&str],
    cap: usize,
) -> Result<Vec<u8>> {
    run_git_with_limit(
        git,
        root,
        directory,
        args,
        cap,
        DEFAULT_MAX_BASE_BUNDLE_BYTES,
    )
}

fn run_git_with_limit(
    git: &Path,
    root: &Path,
    directory: &Path,
    args: &[&str],
    cap: usize,
    max_base_bytes: usize,
) -> Result<Vec<u8>> {
    let mut command: Command = controlled_git_for_base(git, root, directory, max_base_bytes)?;
    command.args(args);
    capture(
        command,
        "Git source snapshot",
        git_timeout_for_base(max_base_bytes),
        None,
        cap,
    )
}

fn object_format(commit: &str) -> &str {
    if commit.len() == 40 {
        "--object-format=sha1"
    } else {
        "--object-format=sha256"
    }
}

fn import(
    git: &Path,
    root: &Path,
    bundle: &Path,
    commit: &str,
    destination: &str,
    bare: bool,
    max_base_bytes: usize,
) -> Result<()> {
    let mut args = vec!["init", "--template=", object_format(commit)];
    if bare {
        args.push("--bare");
    }
    args.push(destination);
    run_git_with_limit(git, root, root, &args, STATUS_LIMIT, max_base_bytes)?;
    let repo = root.join(destination);
    let bundle = bundle.to_str().context("Git bundle path must be UTF-8")?;
    let run =
        |args: &[&str]| run_git_with_limit(git, root, &repo, args, STATUS_LIMIT, max_base_bytes);
    run(&["bundle", "unbundle", bundle])?;
    ensure!(
        run(&["cat-file", "-t", commit])? == b"commit\n",
        "sandbox source is not a commit"
    );
    run(&["fsck", "--strict", commit])?;
    if !bare {
        run(&["checkout", "--detach", commit])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_snapshot_and_guest_checkout_leave_dirty_host_unchanged() {
        for format in ["--object-format=sha1", "--object-format=sha256"] {
            let fixture = tempfile::tempdir().unwrap();
            let root = fixture.path();
            let source = root.join("source");
            let git = git_executable().unwrap();
            run_git(
                &git,
                root,
                root,
                &["init", "--template=", format, "source"],
                STATUS_LIMIT,
            )
            .unwrap();
            let run =
                |cwd: &Path, args: &[&str]| run_git(&git, root, cwd, args, STATUS_LIMIT).unwrap();
            let commit = |message: &str| {
                run(&source, &["add", "tracked"]);
                run(
                    &source,
                    &[
                        "-c",
                        "user.name=fixture",
                        "-c",
                        "user.email=fixture@localhost",
                        "commit",
                        "-m",
                        message,
                    ],
                );
            };
            fs::write(source.join("tracked"), "committed").unwrap();
            commit("base");
            let base = resolve_commit(&|args| Ok(run(&source, args)), "HEAD").unwrap();
            run(&source, &["branch", "keep-base"]);
            fs::write(source.join("tracked"), "unrelated").unwrap();
            commit("another history");
            let unrelated = resolve_commit(&|args| Ok(run(&source, args)), "HEAD").unwrap();
            run(&source, &["checkout", "keep-base"]);
            run(
                &source,
                &["config", "remote.origin.url", "file:///operator-credential"],
            );
            fs::create_dir(source.join(".git/hooks")).unwrap();
            fs::write(source.join(".git/hooks/fixture"), "host hook").unwrap();

            let clean = root.join("clean");
            fs::create_dir(&clean).unwrap();
            let prepared = PreparedSource::prepare(&source, None, &clean).unwrap();
            assert_eq!(prepared.provenance.base_commit, base);
            assert!(!prepared.provenance.local_changes_excluded);
            assert!(!prepared.provenance.explicit_selection);

            fs::write(source.join("untracked"), "private").unwrap();
            let dirty = root.join("dirty");
            fs::create_dir(&dirty).unwrap();
            let rejected = PreparedSource::prepare(&source, None, &dirty)
                .err()
                .unwrap();
            assert!(rejected.to_string().contains("local work"));
            assert!(!dirty.join("base.bundle").exists());
            fs::write(source.join("tracked"), "staged").unwrap();
            run(&source, &["add", "tracked"]);
            fs::write(source.join("tracked"), "unstaged").unwrap();
            let index = fs::read(source.join(".git/index")).unwrap();
            let dirty_snapshot = PreparedSource::prepare(&source, Some(&base), &dirty).unwrap();
            assert!(dirty_snapshot.provenance.local_changes_excluded);
            assert!(dirty_snapshot.provenance.explicit_selection);
            assert_eq!(prepared.snapshot, dirty_snapshot.snapshot);
            assert_eq!(fs::read(source.join(".git/index")).unwrap(), index);
            assert_eq!(fs::read(source.join("untracked")).unwrap(), b"private");
            let too_small = root.join("too-small");
            fs::create_dir(&too_small).unwrap();
            let err = PreparedSource::prepare_with_limit(&source, Some(&base), &too_small, 1)
                .err()
                .unwrap();
            assert!(
                err.to_string().contains("max_base_bundle_mib"),
                "unexpected limit error: {err:#}"
            );
            assert!(!too_small.join("base.bundle").exists());
            assert_eq!(fs::read(source.join("tracked")).unwrap(), b"unstaged");

            let guest = dirty.join("guest");
            assert!(
                install_guest_source(
                    &dirty_snapshot.bundle,
                    &base,
                    &"0".repeat(64),
                    &guest,
                    DEFAULT_MAX_BASE_BUNDLE_BYTES,
                )
                .is_err()
            );
            assert!(!guest.exists());
            let install = || {
                install_guest_source(
                    &dirty_snapshot.bundle,
                    &base,
                    &dirty_snapshot.provenance.base_sha256,
                    &guest,
                    DEFAULT_MAX_BASE_BUNDLE_BYTES,
                )
            };
            install().unwrap();
            assert!(install().is_err());
            assert_eq!(
                resolve_commit(&|args| Ok(run(&guest, args)), "HEAD").unwrap(),
                base
            );
            assert_eq!(fs::read(guest.join("tracked")).unwrap(), b"committed");
            assert!(!guest.join("untracked").exists());
            assert!(!guest.join(".git/hooks/fixture").exists());
            assert!(run(&guest, &["for-each-ref"]).is_empty());
            assert!(run(&guest, &["remote"]).is_empty());
            assert!(
                run_git(
                    &git,
                    root,
                    &guest,
                    &["cat-file", "-e", &unrelated],
                    STATUS_LIMIT
                )
                .is_err()
            );
        }
    }
}
