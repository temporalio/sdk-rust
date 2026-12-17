use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use anyhow::{Context, Result, bail};
use changelog_release_notes::{
    CATEGORIES, PreparedChangelog, ReleaseOptions, collect_fragments, git,
    release::{ReleaseGroup, Workspace},
};
use chrono::{NaiveDate, Utc};
use clap::{Parser, ValueEnum};
use semver::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Bump {
    Minor,
    Patch,
}

impl Bump {
    fn apply(self, version: &Version) -> Result<Version> {
        if !version.pre.is_empty() || !version.build.is_empty() {
            bail!(
                "expected a released version without prerelease or build metadata, found {version}"
            );
        }
        let mut next = version.clone();
        match self {
            Self::Minor => {
                next.minor = next
                    .minor
                    .checked_add(1)
                    .context("minor version overflow")?;
                next.patch = 0;
            }
            Self::Patch => {
                next.patch = next
                    .patch
                    .checked_add(1)
                    .context("patch version overflow")?
            }
        }
        Ok(next)
    }
}

#[derive(Parser)]
#[command(about = "Prepare SDK, Core/Protos, and independently versioned releases")]
struct Args {
    #[arg(value_enum)]
    bump: Bump,
    #[arg(long, default_value_os_t = workspace_root())]
    repo: PathBuf,
    #[arg(
        long,
        help = "Validate and preview version updates without changing files"
    )]
    dry_run: bool,
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[derive(Debug, PartialEq, Eq)]
struct VersionUpdate {
    package: String,
    version: Version,
}

struct ReleasePlan {
    version_updates: Vec<VersionUpdate>,
    changelogs: Vec<PreparedChangelog>,
}

impl ReleasePlan {
    fn build(workspace: &Workspace, bump: Bump, date: NaiveDate) -> Result<Self> {
        let root = &workspace.workspace_root;
        let mut version_updates = Vec::new();
        let mut changelogs = Vec::new();
        for package in &workspace.packages {
            let Some(group) = package.group(root)? else {
                continue;
            };
            let current = &package.version;
            if group != ReleaseGroup::Sdk && current.major != 0 {
                bail!("{} must remain 0.x, found {current}", package.name);
            }
            if let Some(representative) = group.representative() {
                let expected = &workspace.package(representative)?.version;
                if current != expected {
                    bail!(
                        "{} is out of lockstep: expected {expected}, found {current}",
                        package.name
                    );
                }
            }
            let version = bump.apply(current)?;
            let has_changelog = group
                .representative()
                .is_none_or(|name| name == package.name);
            if has_changelog {
                let directory = match group {
                    ReleaseGroup::Sdk => Path::new(""),
                    ReleaseGroup::Core | ReleaseGroup::Independent => package.directory(root)?,
                };
                let path = directory.join("CHANGELOG.md");
                if group == ReleaseGroup::Core {
                    let text = fs::read_to_string(root.join(&path))
                        .with_context(|| format!("failed to read {}", path.display()))?;
                    changelogs.push(PreparedChangelog {
                        path,
                        contents: turn_over_core_changelog(&text, &version, date)?,
                        consumed_fragments: Vec::new(),
                    });
                } else {
                    let fragments = directory.join("changelog");
                    let pending = collect_fragments(root, &fragments)?;
                    if group == ReleaseGroup::Independent
                        && bump == Bump::Patch
                        && pending
                            .iter()
                            .any(|f| CATEGORIES[f.category].0 == "breaking-changes")
                    {
                        bail!(
                            "{} has breaking changes; use prepare-release minor",
                            package.name
                        );
                    }
                    let text = fs::read_to_string(root.join(&path))
                        .with_context(|| format!("failed to read {}", path.display()))?;
                    changelogs.push(
                        PreparedChangelog::assemble(
                            &path,
                            &text,
                            pending,
                            &ReleaseOptions {
                                version: &version.to_string(),
                                date,
                            },
                        )
                        .with_context(|| format!("{} changelog", package.name))?,
                    );
                }
            }
            version_updates.push(VersionUpdate {
                package: package.name.clone(),
                version,
            });
        }
        Ok(Self {
            version_updates,
            changelogs,
        })
    }

    fn update_versions(&self, root: &Path, dry_run: bool) -> Result<()> {
        for update in &self.version_updates {
            let mut command = Command::new("cargo");
            command
                .args([
                    "set-version",
                    "--package",
                    &update.package,
                    &update.version.to_string(),
                ])
                .current_dir(root);
            if dry_run {
                command.args(["--dry-run", "--locked"]);
            }
            let status = command
                .status()
                .with_context(|| format!("failed to update {} version", update.package))?;
            if !status.success() {
                bail!(
                    "cargo set-version for {} failed with {status}",
                    update.package
                );
            }
        }
        Ok(())
    }

    fn apply(self, root: &Path) -> Result<()> {
        self.update_versions(root, false)?;
        refresh_nested_lockfiles(root)?;
        for changelog in self.changelogs {
            changelog.apply(root)?;
        }
        Ok(())
    }
}

// The WASM fixtures and examples are separate Cargo workspaces with path dependencies on the
// workspace crates. `cargo set-version` changes only the root lockfile. Without this step, their
// lockfiles continue to record the old versions until the WASM tests change them.
fn refresh_nested_lockfiles(root: &Path) -> Result<()> {
    for lockfile in git(root, &["ls-files", "--", "*/Cargo.lock"])?.lines() {
        let status = Command::new("cargo")
            .args(["update", "--workspace", "--manifest-path"])
            .arg(Path::new(lockfile).with_file_name("Cargo.toml"))
            .current_dir(root)
            .status()
            .with_context(|| format!("failed to refresh {lockfile}"))?;
        if !status.success() {
            bail!("cargo update for {lockfile} failed with {status}");
        }
    }
    Ok(())
}

fn turn_over_core_changelog(changelog: &str, version: &Version, date: NaiveDate) -> Result<String> {
    let release_prefix = format!("## [{version}]");
    if changelog
        .lines()
        .any(|line| line.starts_with(&release_prefix))
    {
        bail!("CHANGELOG.md already contains {release_prefix}");
    }
    let header = "## Unreleased";
    let header_start = changelog
        .match_indices(header)
        .find_map(|(index, _)| {
            let at_line_start = index == 0 || changelog.as_bytes().get(index - 1) == Some(&b'\n');
            let after = index + header.len();
            let at_line_end = matches!(changelog.as_bytes().get(after), None | Some(b'\n'));
            (at_line_start && at_line_end).then_some(index)
        })
        .context("CHANGELOG.md is missing an `## Unreleased` section")?;
    let body_start = header_start + header.len();
    let following = &changelog[body_start..];
    let next_heading = following
        .find("\n## ")
        .context("CHANGELOG.md is missing a released-version section")?;
    let body = following[..next_heading].trim();
    let previous_releases = &following[next_heading + 1..];
    let mut output = String::from(&changelog[..header_start]);
    output.push_str(header);
    output.push_str("\n\n");
    output.push_str(&format!("## [{version}] - {date}"));
    if !body.is_empty() {
        output.push_str("\n\n");
        output.push_str(body);
    }
    output.push_str("\n\n");
    output.push_str(previous_releases.trim_start_matches('\n'));
    Ok(output)
}

fn main() -> Result<()> {
    let args = Args::parse();
    let workspace = Workspace::read(&args.repo)?;
    let plan = ReleasePlan::build(&workspace, args.bump, Utc::now().date_naive())?;
    plan.update_versions(&args.repo, true)?;
    if !args.dry_run {
        plan.apply(&args.repo)?;
        println!("Prepared {:?} releases", args.bump);
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/support/mod.rs"]
mod support;

#[cfg(test)]
mod tests {
    use super::*;
    use support::Repo;

    fn date() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 8, 27).unwrap()
    }

    fn workspace() -> Repo {
        let repo = Repo::new();
        repo.write("Cargo.toml", "[workspace]\nmembers = [\"crates/sdk\", \"crates/common\", \"crates/sdk-core\", \"crates/protos\", \"contrib/driver\", \"crates/streams\"]\nresolver = \"3\"\n");
        for (directory, name, version, publish) in [
            ("crates/sdk", "temporalio-sdk", "1.4.2", true),
            ("crates/common", "temporalio-common", "1.4.2", true),
            ("crates/sdk-core", "temporalio-sdk-core", "0.13.2", true),
            ("crates/protos", "temporalio-protos", "0.13.2", true),
            ("contrib/driver", "driver", "0.3.5", true),
            ("crates/streams", "temporalio-streams", "0.1.0", false),
        ] {
            repo.add_package(directory, name, version, publish);
        }
        for directory in ["", "contrib/driver", "crates/streams"] {
            repo.write(Path::new(directory).join("CHANGELOG.md"), "# Changelog\n");
            repo.write(
                Path::new(directory).join("changelog/fixed/happy-heron.md"),
                "A fix.\n",
            );
        }
        repo.write("crates/sdk-core/CHANGELOG.md", "# Changelog\n\n## Unreleased\n\n### Fixed\n* A Core fix.\n\n## [0.13.2] - 2026-01-01\n");
        repo
    }

    #[test]
    fn plans_all_groups_and_applies_the_prepared_changelogs_without_rereading() {
        let repo = workspace();
        let workspace = Workspace::read(&repo.root).unwrap();
        for (bump, sdk, core, driver, streams) in [
            (Bump::Minor, "1.5.0", "0.14.0", "0.4.0", "0.2.0"),
            (Bump::Patch, "1.4.3", "0.13.3", "0.3.6", "0.1.1"),
        ] {
            let plan = ReleasePlan::build(&workspace, bump, date()).unwrap();
            let expected = [
                ("temporalio-sdk", sdk),
                ("temporalio-common", sdk),
                ("temporalio-sdk-core", core),
                ("temporalio-protos", core),
                ("driver", driver),
                ("temporalio-streams", streams),
            ];
            for (name, version) in expected {
                assert!(plan.version_updates.contains(&VersionUpdate {
                    package: name.into(),
                    version: Version::parse(version).unwrap()
                }));
            }
            assert_eq!(plan.changelogs.len(), 4);
            assert!(
                repo.root
                    .join("contrib/driver/changelog/fixed/happy-heron.md")
                    .exists()
            );
            assert_eq!(
                fs::read_to_string(repo.root.join("CHANGELOG.md")).unwrap(),
                "# Changelog\n"
            );
            if bump == Bump::Patch {
                repo.write(
                    "contrib/driver/changelog/fixed/happy-heron.md",
                    "Changed after planning.\n",
                );
                for changelog in plan.changelogs {
                    changelog.apply(&repo.root).unwrap();
                }
                let text =
                    fs::read_to_string(repo.root.join("contrib/driver/CHANGELOG.md")).unwrap();
                assert!(text.contains("A fix."));
                assert!(!text.contains("Changed after planning."));
                assert!(
                    !repo
                        .root
                        .join("contrib/driver/changelog/fixed/happy-heron.md")
                        .exists()
                );
                let streams_notes =
                    fs::read_to_string(repo.root.join("crates/streams/CHANGELOG.md")).unwrap();
                assert!(streams_notes.contains(&format!("## [{streams}]")));
                assert!(
                    !repo
                        .root
                        .join("crates/streams/changelog/fixed/happy-heron.md")
                        .exists()
                );
            }
        }
    }

    #[test]
    fn rejects_invalid_plans_without_writing_any_release_files() {
        let repo = workspace();
        repo.write(
            "crates/streams/changelog/breaking-changes/badger.md",
            "Breaking.\n",
        );
        let mut workspace = Workspace::read(&repo.root).unwrap();
        let error = ReleasePlan::build(&workspace, Bump::Patch, date())
            .err()
            .unwrap();
        assert!(error.to_string().contains("breaking changes"));
        assert_eq!(
            fs::read_to_string(repo.root.join("CHANGELOG.md")).unwrap(),
            "# Changelog\n"
        );
        workspace
            .packages
            .iter_mut()
            .find(|p| p.name == "temporalio-common")
            .unwrap()
            .version = Version::new(1, 4, 1);
        assert!(
            ReleasePlan::build(&workspace, Bump::Minor, date())
                .err()
                .unwrap()
                .to_string()
                .contains("out of lockstep")
        );
        workspace
            .packages
            .iter_mut()
            .find(|p| p.name == "temporalio-common")
            .unwrap()
            .version = Version::new(1, 4, 2);
        workspace
            .packages
            .iter_mut()
            .find(|p| p.name == "temporalio-sdk-core")
            .unwrap()
            .version = Version::new(1, 0, 0);
        assert!(
            ReleasePlan::build(&workspace, Bump::Minor, date())
                .err()
                .unwrap()
                .to_string()
                .contains("must remain 0.x")
        );
        workspace
            .packages
            .iter_mut()
            .find(|p| p.name == "temporalio-sdk-core")
            .unwrap()
            .version = Version::new(0, 13, 2);
        repo.write(
            "contrib/driver/CHANGELOG.md",
            "# Changelog\n\n## [0.4.0] - 2026-01-01\n",
        );
        assert!(
            format!(
                "{:#}",
                ReleasePlan::build(&workspace, Bump::Minor, date())
                    .err()
                    .unwrap()
            )
            .contains("already contains")
        );
    }

    #[test]
    fn refreshes_nested_lockfiles_after_version_bumps() {
        let repo = Repo::new();
        repo.write(
            "Cargo.toml",
            "[workspace]\nmembers = [\"crates/common\"]\nresolver = \"3\"\n",
        );
        repo.add_package("crates/common", "temporalio-common", "1.4.2", true);
        repo.write("fixtures/wasm/src/lib.rs", "");
        repo.write(
            "fixtures/wasm/Cargo.toml",
            "[package]\nname = \"fixture\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n[dependencies]\ntemporalio-common = { path = \"../../crates/common\" }\n\n[workspace]\n",
        );
        let status = Command::new("cargo")
            .args(["generate-lockfile", "--offline", "--manifest-path"])
            .arg(repo.root.join("fixtures/wasm/Cargo.toml"))
            .status()
            .unwrap();
        assert!(status.success());
        git(&repo.root, &["add", "."]).unwrap();
        repo.add_package("crates/common", "temporalio-common", "1.5.0", true);

        refresh_nested_lockfiles(&repo.root).unwrap();

        let lockfile = fs::read_to_string(repo.root.join("fixtures/wasm/Cargo.lock")).unwrap();
        assert!(lockfile.contains("name = \"temporalio-common\"\nversion = \"1.5.0\""));
    }

    #[test]
    fn turns_over_core_changelogs_and_rejects_duplicate_versions() {
        for body in ["", "### Fixed\n* Fix.\n\n"] {
            let text = format!("# Changelog\n\n## Unreleased\n\n{body}## [0.13.2] - 2026-01-01\n");
            let output = turn_over_core_changelog(&text, &Version::new(0, 14, 0), date()).unwrap();
            assert_eq!(
                output,
                format!(
                    "# Changelog\n\n## Unreleased\n\n## [0.14.0] - 2026-08-27\n\n{body}## [0.13.2] - 2026-01-01\n"
                )
            );
            assert!(turn_over_core_changelog(&output, &Version::new(0, 14, 0), date()).is_err());
        }
    }
}
