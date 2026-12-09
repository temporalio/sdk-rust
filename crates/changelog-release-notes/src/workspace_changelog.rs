use crate::{
    check_changelog, check_fragments, git,
    release::{ReleaseGroup, Workspace, independent_release_directory},
};
use anyhow::{Context, Result};
use std::{fs, path::Path};

pub fn changed_paths(repo: &Path, base: &str, head: &str) -> Result<Vec<String>> {
    Ok(git(
        repo,
        &[
            "diff",
            "--name-only",
            "--no-renames",
            "-z",
            base,
            head,
            "--",
        ],
    )?
    .split('\0')
    .filter(|path| !path.is_empty())
    .map(str::to_owned)
    .collect())
}

#[derive(Debug, PartialEq, Eq)]
pub struct ChangelogChecks {
    pub sdk: bool,
    pub core: bool,
}

pub fn select_checks(changed: &[String]) -> ChangelogChecks {
    let core = changed.iter().any(|p| p == "crates/sdk-core/CHANGELOG.md");
    let sdk_fragments = changed
        .iter()
        .any(|p| Path::new(p).starts_with("changelog"));
    let independent_fragments = changed.iter().any(|p| {
        let parts: Vec<_> = p.split('/').collect();
        parts.len() > 3
            && parts[2] == "changelog"
            && independent_release_directory(&Path::new(parts[0]).join(parts[1]))
    });
    ChangelogChecks {
        sdk: sdk_fragments || !(core || independent_fragments),
        core,
    }
}

pub fn check_independent(repo: &Path, base: Option<&str>, head: &str) -> Result<()> {
    let workspace = Workspace::read(repo)?;
    let root = &workspace.workspace_root;
    let changed = base
        .map(|base| changed_paths(repo, base, head))
        .transpose()?;
    for package in &workspace.packages {
        if package.group(root)? != Some(ReleaseGroup::Independent) {
            continue;
        }
        let directory = package.directory(root)?;
        let require_new = changed
            .as_ref()
            .is_some_and(|paths| paths.iter().any(|p| Path::new(p).starts_with(directory)));
        let changelog = directory.join("CHANGELOG.md");
        check_changelog(
            &fs::read_to_string(repo.join(&changelog))
                .with_context(|| format!("failed to read {}", changelog.display()))?,
        )?;
        check_fragments(repo, &directory.join("changelog"), base, head, require_new)
            .with_context(|| format!("{} changelog", package.name))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Repo;

    #[test]
    fn selects_only_the_changelog_checks_with_entries() {
        for (paths, expected) in [
            (vec!["crates/sdk/src/lib.rs"], (true, false)),
            (vec!["crates/sdk-core/CHANGELOG.md"], (false, true)),
            (
                vec!["contrib/driver/changelog/fixed/happy-heron.md"],
                (false, false),
            ),
            (
                vec!["crates/streams/changelog/fixed/happy-heron.md"],
                (false, false),
            ),
            (
                vec![
                    "crates/streams/changelog/fixed/happy-heron.md",
                    "crates/sdk-core/CHANGELOG.md",
                ],
                (false, true),
            ),
            (
                vec![
                    "contrib/driver/changelog/fixed/happy-heron.md",
                    "changelog/added/happy-heron.md",
                ],
                (true, false),
            ),
            (
                vec![
                    "crates/sdk-core/CHANGELOG.md",
                    "changelog/fixed/happy-heron.md",
                ],
                (true, true),
            ),
            (vec!["contrib/driver/src/lib.rs"], (true, false)),
        ] {
            assert_eq!(
                select_checks(&paths.into_iter().map(str::to_owned).collect::<Vec<_>>()),
                ChangelogChecks {
                    sdk: expected.0,
                    core: expected.1
                }
            );
        }
    }

    #[test]
    fn requires_new_fragments_for_changed_independent_crates_in_both_directories() {
        let fixture = Repo::new();
        let repo = fixture.root.as_path();
        fixture.write(
            "Cargo.toml",
            "[workspace]\nmembers = [\"contrib/driver\", \"crates/streams\"]\nresolver = \"3\"\n",
        );
        for (path, name) in [
            ("contrib/driver", "driver"),
            ("crates/streams", "temporalio-streams"),
        ] {
            let directory = repo.join(path);
            fixture.add_package(path, name, "0.1.0", false);
            fixture.write(directory.join("CHANGELOG.md"), "# Changelog\n");
            fixture.write(
                directory.join("changelog/fixed/existing-heron.md"),
                "An existing fix.\n",
            );
        }
        let base = fixture.commit();
        assert!(check_independent(repo, Some(&base), "HEAD").is_ok());

        fs::write(
            repo.join("contrib/driver/src/lib.rs"),
            "pub fn changed() {}\n",
        )
        .unwrap();
        fixture.commit();
        let error = check_independent(repo, Some(&base), "HEAD").unwrap_err();
        assert!(format!("{error:#}").contains("add a new changelog fragment"));

        fs::write(
            repo.join("contrib/driver/changelog/fixed/existing-heron.md"),
            "An edited fix.\n",
        )
        .unwrap();
        fixture.commit();
        assert!(check_independent(repo, Some(&base), "HEAD").is_err());

        fs::write(
            repo.join("contrib/driver/changelog/fixed/new-heron.md"),
            "A new fix.\n",
        )
        .unwrap();
        fixture.commit();
        check_independent(repo, Some(&base), "HEAD").unwrap();
        fixture.write("crates/streams/src/lib.rs", "pub fn changed() {}\n");
        fixture.commit();
        let error = check_independent(repo, Some(&base), "HEAD").unwrap_err();
        assert!(format!("{error:#}").contains("temporalio-streams changelog"));
        fixture.write(
            "crates/streams/changelog/fixed/new-heron.md",
            "A streams fix.\n",
        );
        fixture.commit();
        check_independent(repo, Some(&base), "HEAD").unwrap();
        fs::write(
            repo.join("crates/streams/changelog/fixed/existing-heron.md"),
            "",
        )
        .unwrap();
        assert!(check_independent(repo, Some(&base), "HEAD").is_err());
        assert!(changed_paths(repo, "invalid-revision", "HEAD").is_err());
    }
}
