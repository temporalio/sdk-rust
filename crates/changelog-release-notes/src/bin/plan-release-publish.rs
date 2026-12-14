use std::{path::Path, time::Duration};

use anyhow::{Context, Result, bail};
use changelog_release_notes::release::{Package, Workspace};
use reqwest::{StatusCode, blocking::Client};
use serde::Deserialize;

const CRATES_IO_SPARSE_INDEX: &str = "https://index.crates.io";
const USER_AGENT: &str =
    "temporalio/sdk-rust release planner (https://github.com/temporalio/sdk-rust)";

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct IndexEntry {
    vers: String,
}

fn sparse_index_path(name: &str) -> String {
    let name = name.to_ascii_lowercase();
    // See https://doc.rust-lang.org/cargo/reference/registry-index.html#index-files
    match name.len() {
        1 => format!("1/{name}"),
        2 => format!("2/{name}"),
        3 => format!("3/{}/{name}", &name[..1]),
        _ => format!("{}/{}/{name}", &name[..2], &name[2..4]),
    }
}

fn version_in_index(index: &str, version: &str) -> Result<bool> {
    for line in index.lines() {
        let entry: IndexEntry =
            serde_json::from_str(line).context("failed to parse sparse index entry")?;
        if entry.vers == version {
            return Ok(true);
        }
    }
    Ok(false)
}

fn version_is_published(client: &Client, package: &Package) -> Result<bool> {
    let url = format!(
        "{CRATES_IO_SPARSE_INDEX}/{}",
        sparse_index_path(&package.name)
    );
    let response = client
        .get(&url)
        .send()
        .with_context(|| format!("failed to check {}@{}", package.name, package.version))?;
    match response.status() {
        StatusCode::OK => {
            let index = response
                .text()
                .context("failed to read sparse index entry")?;
            version_in_index(&index, &package.version.to_string())
                .with_context(|| format!("failed to check {}@{}", package.name, package.version))
        }
        StatusCode::NOT_FOUND => Ok(false),
        status => bail!(
            "failed to check {}@{}: sparse index returned unexpected HTTP status {status}",
            package.name,
            package.version
        ),
    }
}

fn main() -> Result<()> {
    let client = Client::builder()
        .user_agent(USER_AGENT)
        .timeout(Duration::from_secs(30))
        .build()
        .context("failed to create crates.io client")?;

    let workspace = Workspace::read(Path::new("."))?;
    let releases = workspace.releases()?;
    let mut unpublished = Vec::new();
    for package in workspace.packages.into_iter().filter(Package::publishable) {
        if version_is_published(&client, &package)? {
            eprintln!(
                "{}@{} is already published; skipping.",
                package.name, package.version
            );
        } else {
            unpublished.push(package.name);
        }
    }
    println!("packages={}", serde_json::to_string(&unpublished)?);
    println!("releases={}", serde_json::to_string(&releases)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selects_packages_publishable_to_crates_io() {
        let packages = Workspace::read(Path::new("."))
            .expect("workspace metadata")
            .packages
            .into_iter()
            .filter(Package::publishable)
            .map(|package| package.name)
            .collect::<Vec<_>>();

        assert!(packages.iter().any(|package| package == "temporalio-sdk"));
        assert!(
            !packages
                .iter()
                .any(|package| package == "temporalio-sdk-core-c-bridge")
        );
    }

    #[test]
    fn builds_sparse_index_paths() {
        assert_eq!(sparse_index_path("temporalio-sdk"), "te/mp/temporalio-sdk");
    }

    #[test]
    fn finds_versions_in_sparse_index_entries() {
        let index = r#"{"vers":"0.7.0","yanked":true}
{"vers":"0.8.0","yanked":false}"#;

        assert!(version_in_index(index, "0.7.0").unwrap());
        assert!(version_in_index(index, "0.8.0").unwrap());
        assert!(!version_in_index(index, "0.9.0").unwrap());
        assert!(version_in_index("not json", "0.7.0").is_err());
    }
}
