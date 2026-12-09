//! Release groups for this Rust workspace, separate from the shared SDK changelog format.

use anyhow::{Context, Result, bail};
use semver::Version;
use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
use std::{
    path::{Path, PathBuf},
    process::Command,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseGroup {
    Sdk,
    Core,
    Independent,
}

impl ReleaseGroup {
    pub fn representative(self) -> Option<&'static str> {
        match self {
            Self::Sdk => Some("temporalio-sdk"),
            Self::Core => Some("temporalio-sdk-core"),
            Self::Independent => None,
        }
    }
}

pub fn independent_release_directory(directory: &Path) -> bool {
    directory.starts_with("contrib") || directory == Path::new("crates/streams")
}

#[derive(Debug, Deserialize)]
pub struct Workspace {
    pub packages: Vec<Package>,
    pub workspace_root: PathBuf,
}

#[derive(Debug, Deserialize)]
pub struct Package {
    pub name: String,
    pub version: Version,
    pub manifest_path: PathBuf,
    pub publish: Option<Vec<String>>,
}

impl Package {
    pub fn publishable(&self) -> bool {
        self.publish
            .as_ref()
            .is_none_or(|registries| registries.iter().any(|registry| registry == "crates-io"))
    }

    pub fn directory<'a>(&'a self, root: &Path) -> Result<&'a Path> {
        self.manifest_path
            .parent()
            .context("manifest has no parent")?
            .strip_prefix(root)
            .context("package is outside the workspace")
    }

    pub fn group(&self, root: &Path) -> Result<Option<ReleaseGroup>> {
        Ok(if independent_release_directory(self.directory(root)?) {
            Some(ReleaseGroup::Independent)
        } else if !self.publishable() {
            None
        } else if matches!(
            self.name.as_str(),
            "temporalio-sdk-core" | "temporalio-protos"
        ) {
            Some(ReleaseGroup::Core)
        } else {
            Some(ReleaseGroup::Sdk)
        })
    }
}

#[derive(Debug)]
pub struct Release {
    pub package: String,
    pub version: Version,
    pub group: ReleaseGroup,
    pub changelog: PathBuf,
    pub fragments: PathBuf,
}

impl Release {
    pub fn tag_prefix(&self) -> String {
        match self.group {
            ReleaseGroup::Sdk => "v".into(),
            ReleaseGroup::Core => "core-v".into(),
            ReleaseGroup::Independent => format!("{}-v", self.package),
        }
    }

    pub fn tag(&self) -> String {
        format!("{}{}", self.tag_prefix(), self.version)
    }

    pub fn notes_path(&self, directory: &Path) -> PathBuf {
        directory.join(format!("{}.md", self.tag()))
    }
}

impl Serialize for Release {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut output = serializer.serialize_struct("Release", 6)?;
        output.serialize_field("package", &self.package)?;
        output.serialize_field("version", &self.version)?;
        output.serialize_field("tag", &self.tag())?;
        output.serialize_field(
            "changelog",
            &self.changelog.to_string_lossy().replace('\\', "/"),
        )?;
        output.serialize_field(
            "fragments",
            &self.fragments.to_string_lossy().replace('\\', "/"),
        )?;
        output.serialize_field("core", &(self.group == ReleaseGroup::Core))?;
        output.end()
    }
}

impl Workspace {
    pub fn read(root: &Path) -> Result<Self> {
        let output = Command::new("cargo")
            .args(["metadata", "--format-version", "1", "--no-deps", "--locked"])
            .current_dir(root)
            .output()
            .context("failed to run cargo metadata")?;
        if !output.status.success() {
            bail!(
                "cargo metadata failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        serde_json::from_slice(&output.stdout).context("failed to parse cargo metadata")
    }

    pub fn releases(&self) -> Result<Vec<Release>> {
        let root = &self.workspace_root;
        let mut releases = Vec::new();
        for package in &self.packages {
            if !package.publishable() {
                continue;
            }
            let Some(group) = package.group(root)? else {
                continue;
            };
            if group
                .representative()
                .is_some_and(|name| name != package.name)
            {
                continue;
            }
            let directory = match group {
                ReleaseGroup::Sdk => Path::new(""),
                ReleaseGroup::Core | ReleaseGroup::Independent => package.directory(root)?,
            };
            releases.push(Release {
                package: package.name.clone(),
                version: package.version.clone(),
                group,
                changelog: directory.join("CHANGELOG.md"),
                fragments: directory.join("changelog"),
            });
        }
        releases.sort_by(|a, b| a.package.cmp(&b.package));
        Ok(releases)
    }

    pub fn package(&self, name: &str) -> Result<&Package> {
        self.packages
            .iter()
            .find(|p| p.name == name)
            .with_context(|| format!("workspace is missing {name}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn releases_have_separate_notes_and_tags_but_skip_private_and_lockstep_packages() {
        let mut workspace: Workspace = serde_json::from_value(serde_json::json!({
            "workspace_root": "/repo",
            "packages": [
                {"name": "temporalio-sdk", "version": "1.4.0", "manifest_path": "/repo/crates/sdk/Cargo.toml"},
                {"name": "temporalio-common", "version": "1.4.0", "manifest_path": "/repo/crates/common/Cargo.toml"},
                {"name": "temporalio-sdk-core", "version": "0.13.0", "manifest_path": "/repo/crates/sdk-core/Cargo.toml"},
                {"name": "temporalio-protos", "version": "0.13.0", "manifest_path": "/repo/crates/protos/Cargo.toml"},
                {"name": "driver", "version": "0.3.0", "manifest_path": "/repo/contrib/driver/Cargo.toml"},
                {"name": "private", "version": "0.1.0", "manifest_path": "/repo/contrib/private/Cargo.toml", "publish": []},
                {"name": "temporalio-streams", "version": "0.1.0", "manifest_path": "/repo/crates/streams/Cargo.toml", "publish": []}
            ]
        })).unwrap();
        let releases = workspace.releases().unwrap();
        assert_eq!(releases.len(), 3);
        assert_eq!(releases[0].tag(), "driver-v0.3.0");
        assert_eq!(
            releases[0].changelog,
            Path::new("contrib/driver/CHANGELOG.md")
        );
        assert_eq!(releases[0].fragments, Path::new("contrib/driver/changelog"));
        assert_eq!(releases[1].tag(), "v1.4.0");
        assert_eq!(releases[1].changelog, Path::new("CHANGELOG.md"));
        assert_eq!(releases[2].tag(), "core-v0.13.0");
        assert_eq!(releases[2].group, ReleaseGroup::Core);
        let output = serde_json::to_value(&releases[0]).unwrap();
        assert_eq!(
            output,
            serde_json::json!({
                "package": "driver", "version": "0.3.0", "tag": "driver-v0.3.0",
                "changelog": "contrib/driver/CHANGELOG.md", "fragments": "contrib/driver/changelog", "core": false,
            })
        );
        assert_eq!(
            workspace
                .package("temporalio-streams")
                .unwrap()
                .group(&workspace.workspace_root)
                .unwrap(),
            Some(ReleaseGroup::Independent)
        );
        workspace
            .packages
            .iter_mut()
            .find(|p| p.name == "temporalio-streams")
            .unwrap()
            .publish = None;
        let releases = workspace.releases().unwrap();
        let streams = releases
            .iter()
            .find(|r| r.package == "temporalio-streams")
            .unwrap();
        assert_eq!(streams.tag(), "temporalio-streams-v0.1.0");
        assert_eq!(streams.changelog, Path::new("crates/streams/CHANGELOG.md"));
    }
}
