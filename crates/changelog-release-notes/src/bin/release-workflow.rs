use anyhow::{Context, Result, bail};
use changelog_release_notes::{
    check_fragments, git, published_changelog_release_notes,
    range::release_notes,
    release::{Release, ReleaseGroup, Workspace},
};
use clap::{Parser, Subcommand};
use semver::Version;
use serde::Deserialize;
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
};

#[derive(Parser)]
#[command(about = "Rust workspace release workflow operations")]
struct Cli {
    #[arg(long, global = true, default_value = ".")]
    repo: PathBuf,
    #[command(subcommand)]
    command: Operation,
}

#[derive(Subcommand)]
enum Operation {
    ValidateBranch {
        #[arg(long)]
        git_ref: String,
    },
    Notes {
        #[arg(long)]
        output_dir: PathBuf,
    },
    Publish {
        #[arg(long)]
        packages: String,
    },
    Tag {
        #[arg(long)]
        commit: String,
        #[arg(long)]
        remote: String,
    },
    Draft {
        #[arg(long)]
        tag: String,
        #[arg(long)]
        notes_dir: PathBuf,
    },
}

fn validate_branch(git_ref: &str, sdk: &Version) -> Result<()> {
    if git_ref == "refs/heads/main" {
        return Ok(());
    }
    if let Some(line) = git_ref
        .strip_prefix("refs/heads/releases/")
        .and_then(|s| s.strip_suffix(".x"))
    {
        let expected = format!("{}.{}", sdk.major, sdk.minor);
        if line == expected {
            return Ok(());
        }
    }
    bail!(
        "publishing SDK {sdk} requires main or releases/{}.{}.x, got {git_ref}",
        sdk.major,
        sdk.minor
    )
}

fn previous_tag(tags: &str, release: &Release) -> Result<Option<String>> {
    let version = &release.version;
    let prefix = release.tag_prefix();
    Ok(tags
        .lines()
        .filter_map(|tag| {
            let candidate = Version::parse(tag.strip_prefix(&prefix)?).ok()?;
            (&candidate < version).then_some((candidate, tag))
        })
        .max_by(|a, b| a.0.cmp(&b.0))
        .map(|(_, tag)| tag.to_owned()))
}

fn generate_notes(repo: &Path, releases: &[Release], output_dir: &Path) -> Result<()> {
    let tags = git(repo, &["tag", "--merged", "HEAD"])?;
    let mut notes = Vec::new();
    for release in releases {
        let text = if release.group == ReleaseGroup::Core {
            let previous = if let Some(previous) = previous_tag(&tags, release)? {
                previous
            } else {
                let sdk = releases
                    .iter()
                    .find(|r| r.package == "temporalio-sdk")
                    .context("workspace is missing the SDK release")?;
                previous_tag(&tags, sdk)?.context("no previous Core or SDK release tag")?
            };
            format!(
                "{}\n",
                release_notes(
                    repo,
                    &previous,
                    "HEAD",
                    release
                        .changelog
                        .to_str()
                        .context("invalid changelog path")?
                )?
                .join("\n")
            )
        } else {
            let pending = check_fragments(repo, &release.fragments, None, "HEAD", false)?;
            if !pending.is_empty() {
                bail!("{} has pending changelog fragments", release.package);
            }
            published_changelog_release_notes(
                repo,
                &release.changelog,
                &release.version.to_string(),
                None,
            )?
        };
        notes.push((release.notes_path(output_dir), text));
    }
    fs::create_dir_all(output_dir)?;
    for (path, text) in notes {
        fs::write(path, text)?;
    }
    Ok(())
}

fn publish_args(packages: &str) -> Result<Vec<String>> {
    let packages: Vec<String> =
        serde_json::from_str(packages).context("expected a JSON array of package names")?;
    let mut args = Vec::new();
    for name in packages {
        if !name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        {
            bail!("invalid package name: {name:?}");
        }
        args.extend(["--package".to_owned(), name]);
    }
    Ok(args)
}

fn validate_tags(
    releases: &[Release],
    existing: &HashMap<String, String>,
    commit: &str,
) -> Result<()> {
    for release in releases {
        if let Some(target) = existing.get(&release.tag())
            && target != commit
        {
            bail!(
                "existing tag {} identifies {target}, not {commit}",
                release.tag()
            );
        }
    }
    Ok(())
}

fn remote_tag_targets(advertised: &str) -> Result<HashMap<String, String>> {
    let mut targets = HashMap::new();
    for line in advertised.lines() {
        let (object, reference) = line
            .split_once('\t')
            .context("invalid remote tag advertisement")?;
        let tag = reference
            .strip_prefix("refs/tags/")
            .context("unexpected remote tag ref")?;
        if let Some(tag) = tag.strip_suffix("^{}") {
            targets.insert(tag.to_owned(), object.to_owned());
        } else {
            targets
                .entry(tag.to_owned())
                .or_insert_with(|| object.to_owned());
        }
    }
    Ok(targets)
}

fn create_tags(repo: &Path, releases: &[Release], commit: &str, remote: &str) -> Result<()> {
    let commit = git(
        repo,
        &["rev-parse", "--verify", &format!("{commit}^{{commit}}")],
    )?
    .trim()
    .to_owned();
    let mut existing = HashMap::new();
    let refs = git(
        repo,
        &["for-each-ref", "--format=%(refname:strip=2)", "refs/tags"],
    )?;
    for tag in refs.lines() {
        if !releases.iter().any(|r| r.tag() == tag) {
            continue;
        }
        let target = git(
            repo,
            &[
                "rev-parse",
                "--verify",
                &format!("refs/tags/{tag}^{{commit}}"),
            ],
        )?;
        existing.insert(tag.to_owned(), target.trim().to_owned());
    }
    validate_tags(releases, &existing, &commit)?;
    let advertised = git(repo, &["ls-remote", "--tags", "--", remote])?;
    let remote_tags = remote_tag_targets(&advertised)?;
    validate_tags(releases, &remote_tags, &commit)
        .context("destination remote has conflicting release tags")?;
    let mut refspecs = Vec::new();
    for release in releases {
        if remote_tags.contains_key(&release.tag()) {
            continue;
        }
        let source = if existing.contains_key(&release.tag()) {
            format!("refs/tags/{}", release.tag())
        } else {
            commit.clone()
        };
        refspecs.push(format!("{source}:refs/tags/{}", release.tag()));
    }
    if !refspecs.is_empty() {
        let mut args = vec![
            "push".to_owned(),
            "--atomic".into(),
            "--".into(),
            remote.to_owned(),
        ];
        args.extend(refspecs);
        git(repo, &args.iter().map(String::as_str).collect::<Vec<_>>())?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct ExistingRelease {
    tag_name: String,
}

fn draft_args(
    release: &Release,
    previous: Option<&str>,
    notes_dir: &Path,
    exists: bool,
) -> Option<Vec<String>> {
    if exists {
        return None;
    }
    let mut args = vec![
        "release".to_owned(),
        "create".to_owned(),
        release.tag(),
        "--verify-tag".to_owned(),
        "--draft".to_owned(),
        "--title".to_owned(),
        format!("{} {}", release.package, release.tag()),
        "--notes-file".to_owned(),
        release.notes_path(notes_dir).to_string_lossy().into_owned(),
    ];
    if release.group == ReleaseGroup::Sdk {
        args.push("--generate-notes".to_owned());
        if let Some(previous) = previous {
            args.extend(["--notes-start-tag".to_owned(), previous.to_owned()]);
        }
    } else {
        args.push("--latest=false".to_owned());
    }
    Some(args)
}

fn gh(repo: &Path, args: &[String]) -> Result<String> {
    let output = Command::new("gh")
        .args(args)
        .current_dir(repo)
        .output()
        .context("failed to run gh")?;
    if !output.status.success() {
        bail!(
            "gh {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    String::from_utf8(output.stdout).context("gh output is not UTF-8")
}

fn create_draft(repo: &Path, releases: &[Release], tag: &str, notes_dir: &Path) -> Result<()> {
    let release = releases
        .iter()
        .find(|r| r.tag() == tag)
        .context("tag is not a workspace release")?;
    git(
        repo,
        &[
            "rev-parse",
            "--verify",
            &format!("refs/tags/{tag}^{{commit}}"),
        ],
    )?;
    let tags = git(repo, &["tag", "--merged", "HEAD"])?;
    let previous = previous_tag(&tags, release)?;
    let existing: Vec<Vec<ExistingRelease>> = serde_json::from_str(&gh(
        repo,
        &[
            "api".into(),
            "--paginate".into(),
            "--slurp".into(),
            "repos/{owner}/{repo}/releases".into(),
        ],
    )?)?;
    let exists = existing.into_iter().flatten().any(|r| r.tag_name == tag);
    if let Some(args) = draft_args(release, previous.as_deref(), notes_dir, exists) {
        if !release.notes_path(notes_dir).is_file() {
            bail!("missing release notes for {tag}");
        }
        print!("{}", gh(repo, &args)?);
    }
    Ok(())
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let repo = cli.repo.canonicalize()?;
    let workspace = Workspace::read(&repo)?;
    match cli.command {
        Operation::ValidateBranch { git_ref } => {
            let sdk = workspace.package("temporalio-sdk")?;
            validate_branch(&git_ref, &sdk.version)?;
        }
        Operation::Notes { output_dir } => {
            generate_notes(&repo, &workspace.releases()?, &output_dir)?
        }
        Operation::Publish { packages } => {
            let args = publish_args(&packages)?;
            if !args.is_empty() {
                let status = Command::new("cargo")
                    .arg("publish")
                    .args(args)
                    .current_dir(&repo)
                    .status()
                    .context("failed to run cargo publish")?;
                if !status.success() {
                    bail!("cargo publish failed with {status}");
                }
            }
        }
        Operation::Tag { commit, remote } => {
            create_tags(&repo, &workspace.releases()?, &commit, &remote)?
        }
        Operation::Draft { tag, notes_dir } => {
            create_draft(&repo, &workspace.releases()?, &tag, &notes_dir)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    use support::Repo;
    use tempfile::TempDir;

    fn release(package: &str, version: &str, prefix: &str) -> Release {
        Release {
            package: package.into(),
            version: Version::parse(version).unwrap(),
            group: match prefix {
                "v" => ReleaseGroup::Sdk,
                "core-v" => ReleaseGroup::Core,
                _ => ReleaseGroup::Independent,
            },
            changelog: "CHANGELOG.md".into(),
            fragments: "changelog".into(),
        }
    }

    #[test]
    fn restricts_publishing_to_matching_release_branches() {
        let sdk = Version::parse("1.4.2").unwrap();
        for git_ref in ["refs/heads/main", "refs/heads/releases/1.4.x"] {
            validate_branch(git_ref, &sdk).unwrap();
        }
        for git_ref in [
            "refs/tags/v1.4.2",
            "refs/heads/releases/1.5.x",
            "refs/heads/releases/01.4.x",
            "refs/heads/feature",
            "refs/heads/releases/1.4.x/extra",
        ] {
            assert!(validate_branch(git_ref, &sdk).is_err(), "{git_ref}");
        }
    }

    #[test]
    fn previous_tags_are_numeric_older_and_scoped_to_the_package() {
        let tags = "v1.9.0\nv1.10.0\nv1.11.0\nv2.0.0\ncore-v0.13.0\ndriver-v0.2.0\ndriver-v0.3.0\nvgarbage\n";
        assert_eq!(
            previous_tag(tags, &release("temporalio-sdk", "1.11.0", "v"))
                .unwrap()
                .as_deref(),
            Some("v1.10.0")
        );
        assert_eq!(
            previous_tag(tags, &release("driver", "0.3.0", "driver-v"))
                .unwrap()
                .as_deref(),
            Some("driver-v0.2.0")
        );
        assert!(
            previous_tag(tags, &release("first", "0.1.0", "first-v"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn publication_rejects_invalid_json_and_names_but_allows_retries_with_nothing_to_publish() {
        assert!(publish_args("[]").unwrap().is_empty());
        assert_eq!(
            publish_args("[\"sdk\", \"driver\"]").unwrap(),
            ["--package", "sdk", "--package", "driver"]
        );
        for input in ["null", "[1]", "[\"\"]", "[\"--all\"]", "[\"sdk;other\"]"] {
            assert!(publish_args(input).is_err(), "{input}");
        }
    }

    #[test]
    fn drafts_use_existing_tags_and_package_notes_and_skip_existing_releases() {
        let sdk = release("temporalio-sdk", "1.4.2", "v");
        let args = draft_args(&sdk, Some("v1.4.1"), Path::new("notes"), false).unwrap();
        assert!(args.contains(&"--verify-tag".into()));
        assert!(
            args.windows(2)
                .any(|w| w == ["--notes-start-tag", "v1.4.1"])
        );
        let driver = release("driver", "0.3.0", "driver-v");
        let args = draft_args(&driver, None, Path::new("notes"), false).unwrap();
        assert!(args.contains(&"--latest=false".into()));
        assert!(!args.contains(&"--generate-notes".into()));
        assert!(
            args.iter()
                .any(|a| Path::new(a) == Path::new("notes/driver-v0.3.0.md"))
        );
        assert!(draft_args(&sdk, None, Path::new("notes"), true).is_none());
    }

    #[test]
    fn tag_creation_can_resume_and_rejects_conflicts_before_pushing_any_tags() {
        let temp = TempDir::new().unwrap();
        let fixture = Repo::new();
        let repo = fixture.root.clone();
        let remote = temp.path().join("remote");
        fs::create_dir_all(&remote).unwrap();
        git(&remote, &["init", "--bare", "-q"]).unwrap();
        fixture.write("file", "initial");
        let commit = fixture.commit();
        let releases = [release("driver", "0.3.0", "driver-v")];
        create_tags(&repo, &releases, &commit, remote.to_str().unwrap()).unwrap();
        create_tags(&repo, &releases, &commit, remote.to_str().unwrap()).unwrap();
        assert_eq!(
            git(&remote, &["rev-parse", "refs/tags/driver-v0.3.0"])
                .unwrap()
                .trim(),
            commit
        );
        git(
            &repo,
            &[
                "tag",
                "-a",
                "annotated-v0.1.0",
                "-m",
                "Annotated release",
                &commit,
            ],
        )
        .unwrap();
        let annotated = [release("annotated", "0.1.0", "annotated-v")];
        create_tags(&repo, &annotated, &commit, remote.to_str().unwrap()).unwrap();
        create_tags(&repo, &annotated, &commit, remote.to_str().unwrap()).unwrap();
        assert_eq!(
            git(&remote, &["rev-parse", "refs/tags/annotated-v0.1.0"]).unwrap(),
            git(&repo, &["rev-parse", "refs/tags/annotated-v0.1.0"]).unwrap()
        );
        let annotated_object = git(&remote, &["rev-parse", "refs/tags/annotated-v0.1.0"]).unwrap();
        git(&repo, &["tag", "-d", "annotated-v0.1.0"]).unwrap();
        create_tags(&repo, &annotated, &commit, remote.to_str().unwrap()).unwrap();
        assert_eq!(
            git(&remote, &["rev-parse", "refs/tags/annotated-v0.1.0"]).unwrap(),
            annotated_object
        );
        let conflict = HashMap::from([(releases[0].tag(), "different-commit".into())]);
        assert!(validate_tags(&releases, &conflict, &commit).is_err());
        git(&repo, &["tag", "driver-v0.3.0", &commit]).unwrap();
        fixture.write("file", "changed");
        fixture.commit();
        let releases = [
            release("new", "0.1.0", "new-v"),
            release("driver", "0.3.0", "driver-v"),
        ];
        assert!(create_tags(&repo, &releases, "HEAD", remote.to_str().unwrap()).is_err());
        assert!(git(&remote, &["rev-parse", "--verify", "refs/tags/new-v0.1.0"]).is_err());
    }

    #[test]
    fn remote_only_conflicts_are_rejected_before_any_tags_are_pushed() {
        for annotated in [false, true] {
            let fixture = Repo::new();
            let remote = TempDir::new().unwrap();
            git(remote.path(), &["init", "--bare", "-q"]).unwrap();
            let destination = remote.path().to_str().unwrap();
            fixture.write("file", "initial");
            let old_commit = fixture.commit();
            if annotated {
                git(
                    &fixture.root,
                    &["tag", "-a", "z-v0.1.0", "-m", "Old release"],
                )
                .unwrap();
                git(&fixture.root, &["push", destination, "refs/tags/z-v0.1.0"]).unwrap();
                git(&fixture.root, &["tag", "-d", "z-v0.1.0"]).unwrap();
            } else {
                git(
                    &fixture.root,
                    &[
                        "push",
                        destination,
                        &format!("{old_commit}:refs/tags/z-v0.1.0"),
                    ],
                )
                .unwrap();
            }
            fixture.write("file", "changed");
            let commit = fixture.commit();
            let releases = [release("a", "0.1.0", "a-v"), release("z", "0.1.0", "z-v")];
            let error = create_tags(&fixture.root, &releases, &commit, destination).unwrap_err();
            assert!(
                format!("{error:#}").contains("destination remote has conflicting release tags")
            );
            assert!(
                git(
                    remote.path(),
                    &["rev-parse", "--verify", "refs/tags/a-v0.1.0"]
                )
                .is_err()
            );
            assert_eq!(
                git(remote.path(), &["rev-parse", "refs/tags/z-v0.1.0^{commit}"])
                    .unwrap()
                    .trim(),
                old_commit
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn rejected_atomic_push_leaves_all_release_tags_unchanged() {
        let fixture = Repo::new();
        let remote = TempDir::new().unwrap();
        git(remote.path(), &["init", "--bare", "-q"]).unwrap();
        let hook = remote.path().join("hooks/update");
        fs::write(
            &hook,
            "#!/bin/sh\ncase \"$1\" in refs/tags/z-v0.1.0) exit 1;; esac\nexit 0\n",
        )
        .unwrap();
        fs::set_permissions(&hook, fs::Permissions::from_mode(0o755)).unwrap();
        fixture.write("file", "initial");
        let commit = fixture.commit();
        let releases = [release("a", "0.1.0", "a-v"), release("z", "0.1.0", "z-v")];
        assert!(
            create_tags(
                &fixture.root,
                &releases,
                &commit,
                remote.path().to_str().unwrap()
            )
            .is_err()
        );
        assert!(
            git(
                remote.path(),
                &["for-each-ref", "--format=%(refname)", "refs/tags"]
            )
            .unwrap()
            .is_empty()
        );
    }

    #[test]
    fn notes_use_scoped_changelogs_and_prefer_core_tags_with_sdk_fallback() {
        let fixture = Repo::new();
        let repo = fixture.root.as_path();
        fixture.write(
            "CHANGELOG.md",
            "# Changelog\n\n## [1.4.1] - 2026-01-01\n\nSDK fix.\n",
        );
        let core_changelog = "crates/sdk-core/CHANGELOG.md";
        fixture.write(core_changelog, "# Changelog\n\n## Unreleased\n");
        fixture.write(
            "contrib/driver/CHANGELOG.md",
            "# Changelog\n\n## [0.3.0] - 2026-01-01\n\nDriver fix.\n",
        );
        fixture.commit();
        fixture.tag("v1.4.0", "HEAD");
        fixture.write(
            core_changelog,
            "# Changelog\n\n## Unreleased\n\n### Fixed\n* Older Core fix.\n",
        );
        let core_baseline = fixture.commit();
        fixture.write(
            core_changelog,
            "# Changelog\n\n## Unreleased\n\n### Fixed\n* Older Core fix.\n* New Core fix.\n",
        );
        fixture.commit();
        fixture.tag("v1.4.1", "HEAD");
        fixture.tag("core-v0.13.1", "HEAD");
        let sdk = release("temporalio-sdk", "1.4.1", "v");
        let mut core = release("temporalio-sdk-core", "0.13.1", "core-v");
        core.changelog = "crates/sdk-core/CHANGELOG.md".into();
        let mut driver = release("driver", "0.3.0", "driver-v");
        driver.changelog = "contrib/driver/CHANGELOG.md".into();
        driver.fragments = "contrib/driver/changelog".into();
        let releases = [sdk, core, driver];
        let output = repo.join("notes");
        generate_notes(repo, &releases, &output).unwrap();
        let notes = fs::read_to_string(output.join("core-v0.13.1.md")).unwrap();
        assert!(notes.contains("Older Core fix."));
        assert!(notes.contains("New Core fix."));
        assert!(
            !fs::read_to_string(output.join("v1.4.1.md"))
                .unwrap()
                .contains("Driver fix.")
        );
        assert!(
            !fs::read_to_string(output.join("driver-v0.3.0.md"))
                .unwrap()
                .contains("SDK fix.")
        );

        fixture.tag("core-v0.13.0", &core_baseline);
        generate_notes(repo, &releases, &output).unwrap();
        let notes = fs::read_to_string(output.join("core-v0.13.1.md")).unwrap();
        assert!(!notes.contains("Older Core fix."));
        assert!(notes.contains("New Core fix."));
        fixture.write(
            "contrib/driver/changelog/fixed/late-heron.md",
            "Late fix.\n",
        );
        let blocked_output = repo.join("blocked-notes");
        assert!(generate_notes(repo, &releases, &blocked_output).is_err());
        assert!(!blocked_output.exists());
    }

    #[test]
    fn invalid_notes_do_not_write_a_partial_set_of_release_files() {
        let fixture = Repo::new();
        let repo = fixture.root.as_path();
        fixture.write(
            "CHANGELOG.md",
            "# Changelog\n\n## [1.4.2] - 2026-01-01\n\nSDK fix.\n",
        );
        fixture.commit();
        let sdk = release("temporalio-sdk", "1.4.2", "v");
        let driver = release("driver", "0.3.0", "driver-v");
        let output = repo.join("notes");
        assert!(generate_notes(repo, &[sdk, driver], &output).is_err());
        assert!(!output.exists());
    }
}
