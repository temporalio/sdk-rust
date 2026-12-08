#![allow(dead_code)]

use super::git;
use std::{
    fs,
    path::{Path, PathBuf},
};
use tempfile::TempDir;

pub(crate) struct Repo {
    _temp: TempDir,
    pub(crate) root: PathBuf,
}

impl Repo {
    pub(crate) fn new() -> Self {
        let temp = TempDir::new().unwrap();
        let root = temp.path().to_path_buf();
        git(&root, &["init", "-q"]).unwrap();
        git(&root, &["config", "user.email", "test@example.com"]).unwrap();
        git(&root, &["config", "user.name", "Test"]).unwrap();
        Self { _temp: temp, root }
    }

    pub(crate) fn write(&self, path: impl AsRef<Path>, contents: &str) {
        let path = self.root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    pub(crate) fn commit(&self) -> String {
        git(&self.root, &["add", "."]).unwrap();
        git(&self.root, &["commit", "-qm", "Test change"]).unwrap();
        git(&self.root, &["rev-parse", "HEAD"])
            .unwrap()
            .trim()
            .to_owned()
    }

    pub(crate) fn tag(&self, name: &str, revision: &str) {
        git(&self.root, &["tag", name, revision]).unwrap();
    }

    pub(crate) fn add_package(&self, directory: &str, name: &str, version: &str, publish: bool) {
        self.write(Path::new(directory).join("src/lib.rs"), "");
        self.write(Path::new(directory).join("Cargo.toml"), &format!(
            "[package]\nname = \"{name}\"\nversion = \"{version}\"\nedition = \"2024\"\npublish = {publish}\n"
        ));
    }
}
