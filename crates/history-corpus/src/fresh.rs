use crate::{corpus::verify_case, enrollment::Recipe};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .with_context(|| format!("Missing fresh-gate field: {key}"))
}

fn array<'a>(value: &'a Value, key: &str) -> Result<&'a [Value]> {
    value[key]
        .as_array()
        .map(Vec::as_slice)
        .with_context(|| format!("Missing fresh-gate array: {key}"))
}

fn export_paths(root: &Path) -> Result<BTreeSet<PathBuf>> {
    fn walk(
        root: &Path,
        manifests: &mut BTreeSet<PathBuf>,
        histories: &mut BTreeSet<PathBuf>,
    ) -> Result<()> {
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            ensure!(
                !entry.file_type()?.is_symlink()
                    && !entry.file_name().to_string_lossy().starts_with(".staging-"),
                "Fresh export contains a symlink or unfinished staging directory"
            );
            if entry.file_type()?.is_dir() {
                walk(&entry.path(), manifests, histories)?;
            } else if entry.file_name() == "manifest.json" {
                manifests.insert(root.to_owned());
            } else if entry.file_name() == "history.json" {
                histories.insert(root.to_owned());
            }
        }
        Ok(())
    }
    let mut manifests = BTreeSet::new();
    let mut histories = BTreeSet::new();
    walk(root, &mut manifests, &mut histories)?;
    ensure!(
        !manifests.is_empty() && manifests == histories,
        "Fresh export is empty or has an incomplete history/manifest pair"
    );
    Ok(manifests)
}

/// Check exact local capture/replay receipts, not a publication or expected-failure policy.
pub(crate) fn validate(
    exports: &Path,
    capture: &Value,
    replay: &Value,
    revision: &str,
    recipes: &[&Recipe],
) -> Result<Value> {
    ensure!(!recipes.is_empty(), "Fresh gate has no enrolled producers");
    ensure!(
        capture["passed"] == true
            && capture["producing_release"] == false
            && text(capture, "runtime_revision")? == revision
            && text(capture, "factory_source_revision")? == revision,
        "Fresh capture did not pass on the committed checkout"
    );
    let mut declarations = BTreeMap::new();
    for recipe in recipes {
        ensure!(
            declarations.insert(recipe.id.as_str(), *recipe).is_none(),
            "Duplicate fresh recipe"
        );
    }
    let mut instances = BTreeMap::new();
    let mut per_recipe = BTreeMap::<&str, usize>::new();
    for instance in array(capture, "parameter_instances")? {
        let id = text(instance, "test_id")?;
        let factory = text(instance, "replay_factory")?;
        let recipe = declarations
            .get(factory)
            .context("Unknown captured recipe")?;
        let base = recipe.test_id();
        ensure!(
            (id == base || id.starts_with(&format!("{base}::")))
                && instance["expected_initial_roots"].as_u64() == Some(recipe.initial_roots as u64)
                && instances.insert(id, factory).is_none(),
            "Duplicate or mismatched captured parameter instance"
        );
        *per_recipe.entry(factory).or_default() += 1;
    }
    for recipe in recipes {
        ensure!(
            per_recipe.get(recipe.id.as_str()).copied() == Some(recipe.instances),
            "Fresh gate did not execute every declared instance of {}",
            recipe.id
        );
    }
    let mut passing = BTreeSet::new();
    for value in array(capture, "passing_test_instances")? {
        ensure!(
            passing.insert(value.as_str().context("Invalid passing instance")?),
            "Duplicate passing test outcome"
        );
    }
    ensure!(
        passing == instances.keys().copied().collect(),
        "Fresh capture has missing or unexpected passing test outcomes"
    );

    let mut observed = BTreeSet::new();
    let mut roots = BTreeMap::<&str, BTreeSet<(String, String, String)>>::new();
    let mut account = |metadata: &Value| -> Result<()> {
        let instance = text(metadata, "parameter_instance")?;
        ensure!(
            instances.get(instance).copied() == Some(text(metadata, "replay_factory")?),
            "Fresh record belongs to an unknown parameter instance or recipe"
        );
        let execution = (
            text(metadata, "namespace")?.to_owned(),
            text(metadata, "workflow_id")?.to_owned(),
            text(metadata, "run_id")?.to_owned(),
        );
        let instance = *instances.get_key_value(instance).unwrap().0;
        observed.insert(instance);
        if metadata["initial_root"] == true {
            roots.entry(instance).or_default().insert(execution);
        }
        Ok(())
    };
    let exports = fs::canonicalize(exports)?;
    let paths = export_paths(&exports)?;
    let mut expected = BTreeMap::new();
    for path in paths {
        let (manifest, checksum) = verify_case(&path)?;
        ensure!(
            manifest["producing_release"] == false
                && text(&manifest, "source_revision")? == revision
                && text(&manifest, "runtime_revision")? == revision
                && text(&manifest, "factory_source_revision")? == revision
                && manifest["environment"] == "local-server"
                && manifest["exclusion"].is_null()
                && path.file_name().and_then(|name| name.to_str()) == Some(checksum.as_str()),
            "Fresh case is not an unchanged export of this checkout"
        );
        account(&manifest)?;
        ensure!(
            expected.insert(checksum, path).is_none(),
            "Duplicate fresh case"
        );
    }
    let mut excluded = BTreeSet::new();
    for exclusion in array(capture, "exclusions")? {
        ensure!(
            exclusion["exclusion"] == "no completed workflow task"
                && excluded.insert(serde_json::to_string(exclusion)?),
            "Unknown or duplicate non-producer exclusion"
        );
        account(exclusion)?;
    }
    ensure!(
        capture["histories"].as_u64() == Some(expected.len() as u64),
        "Fresh capture count does not match every exported case"
    );
    ensure!(
        observed == instances.keys().copied().collect(),
        "A passing test produced neither history nor an explicit non-producer"
    );
    for (instance, factory) in &instances {
        ensure!(
            roots.get(instance).map_or(0, BTreeSet::len) == declarations[factory].initial_roots,
            "Fresh initial-root count mismatch for {instance}"
        );
    }

    ensure!(
        replay["passed"] == true && text(replay, "runtime_revision")? == revision,
        "Strict fresh replay did not pass against the checkout build"
    );
    let sessions = array(replay, "sessions")?;
    ensure!(
        !sessions.is_empty()
            && sessions
                .iter()
                .all(|session| session["failure_phase"].is_null()),
        "Fresh replay has no successful native session"
    );
    let mut outcomes = BTreeSet::new();
    for outcome in array(replay, "cases")? {
        let checksum = text(outcome, "case_sha256")?;
        let path = expected
            .get(checksum)
            .context("Unexpected replay outcome")?;
        ensure!(
            outcomes.insert(checksum.to_owned())
                && outcome["passed"] == true
                && outcome["phase"] == "replay"
                && outcome["error"].is_null()
                && outcome["skipped"].is_null()
                && outcome["expected_failure"].is_null()
                && Path::new(text(outcome, "case")?) == path,
            "Duplicate, skipped, failed or mismatched fresh replay outcome"
        );
    }
    ensure!(
        outcomes == expected.keys().cloned().collect(),
        "Fresh replay did not report exactly one strict pass for every export"
    );
    Ok(json!({
        "passed":true,"runtime_revision":revision,"histories":expected.len(),
        "test_definitions":recipes.len(),"parameter_instances":instances.len(),
        "explicit_non_producers":array(capture,"exclusions")?,
        "deduplication":false,"mode":"fresh checkout capture and strict replay",
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::corpus::digest;
    use tempfile::TempDir;

    const REVISION: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    struct Fixture {
        area: TempDir,
        recipe: Recipe,
        capture: Value,
        replay: Value,
        path: PathBuf,
    }

    impl Fixture {
        fn new() -> Self {
            let area = tempfile::tempdir().unwrap();
            let mut recipe: Recipe = serde_json::from_value(json!({
                "id":"fixture","factory":"factory_fixture","workflows":["Fixture"],
                "capture":{"kind":"default"},"instances":1,"initial_roots":1,
            }))
            .unwrap();
            recipe.source = "crates/sdk-core/tests/integ_tests/workflow_tests/timers.rs".to_owned();
            recipe.test = "fixture".to_owned();
            let instance = recipe.test_id();
            let history = br#"{"events":[{"event_type":7}]}"#;
            let manifest = json!({
                "schema_version":2,"sdk":"temporalio-sdk","producing_release":false,
                "source_revision":REVISION,"runtime_revision":REVISION,
                "factory_source_revision":REVISION,"environment":"local-server",
                "replay_factory":"fixture","parameter_instance":instance,
                "namespace":"default","workflow_id":"fixture","run_id":"run",
                "initial_root":true,"exclusion":null,"history_sha256":digest(history),
            });
            let manifest = serde_json::to_vec(&manifest).unwrap();
            let checksum = digest(&[manifest.as_slice(), history].concat());
            let path = area.path().join("1.4.0").join(&checksum);
            fs::create_dir_all(&path).unwrap();
            fs::write(path.join("manifest.json"), manifest).unwrap();
            fs::write(path.join("history.json"), history).unwrap();
            let path = fs::canonicalize(path).unwrap();
            let capture = json!({
                "passed":true,"producing_release":false,"runtime_revision":REVISION,
                "factory_source_revision":REVISION,"histories":1,"exclusions":[],
                "parameter_instances":[{"test_id":instance,"replay_factory":"fixture","expected_initial_roots":1}],
                "passing_test_instances":[instance],
            });
            let replay = json!({
                "passed":true,"runtime_revision":REVISION,"sessions":[{"failure_phase":null}],
                "cases":[{"case":path,"case_sha256":checksum,"phase":"replay","passed":true,"error":null}],
            });
            Self {
                area,
                recipe,
                capture,
                replay,
                path,
            }
        }

        fn validate(&self) -> Result<Value> {
            validate(
                self.area.path(),
                &self.capture,
                &self.replay,
                REVISION,
                &[&self.recipe],
            )
        }
    }

    #[test]
    fn every_export_and_explicit_non_producer_must_be_accounted_for() {
        let mut fixture = Fixture::new();
        assert_eq!(fixture.validate().unwrap()["histories"], 1);
        fixture.recipe.instances = 2;
        let second = format!("{}::no_completed_task", fixture.recipe.test_id());
        fixture.capture["parameter_instances"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "test_id":second,"replay_factory":"fixture","expected_initial_roots":1,
            }));
        fixture.capture["passing_test_instances"]
            .as_array_mut()
            .unwrap()
            .push(json!(second));
        assert!(fixture.validate().is_err());
        fixture.capture["exclusions"] = json!([{
            "parameter_instance":second,"replay_factory":"fixture","namespace":"default",
            "workflow_id":"non-producer","run_id":"other-run","initial_root":true,
            "exclusion":"no completed workflow task",
        }]);
        assert_eq!(
            fixture.validate().unwrap()["explicit_non_producers"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        fixture.capture["exclusions"][0]["exclusion"] = json!("expected failure");
        assert!(fixture.validate().is_err());
    }

    #[test]
    fn replay_receipt_cannot_hide_empty_partial_duplicate_skipped_or_failed_results() {
        let fixture = Fixture::new();
        for fault in [
            "empty",
            "duplicate",
            "skipped",
            "failed",
            "error",
            "compile",
            "session",
            "runtime",
            "checksum",
        ] {
            let mut replay = fixture.replay.clone();
            match fault {
                "empty" => replay["cases"] = json!([]),
                "duplicate" => {
                    let row = replay["cases"][0].clone();
                    replay["cases"].as_array_mut().unwrap().push(row);
                }
                "skipped" => replay["cases"][0]["skipped"] = json!(true),
                "failed" => replay["cases"][0]["passed"] = json!(false),
                "error" => replay["cases"][0]["error"] = json!("nondeterminism"),
                "compile" => replay["cases"][0]["phase"] = json!("compile"),
                "session" => replay["sessions"] = json!([]),
                "runtime" => replay["runtime_revision"] = json!("another-checkout"),
                "checksum" => replay["cases"][0]["case_sha256"] = json!("unknown"),
                _ => unreachable!(),
            }
            assert!(
                validate(
                    fixture.area.path(),
                    &fixture.capture,
                    &replay,
                    REVISION,
                    &[&fixture.recipe]
                )
                .is_err(),
                "{fault}"
            );
        }
    }

    #[test]
    fn capture_receipt_and_export_bytes_fail_closed() {
        for fault in [
            "count",
            "passing",
            "duplicate",
            "roots",
            "empty",
            "orphan",
            "tamper",
            "staging",
        ] {
            let mut fixture = Fixture::new();
            match fault {
                "count" => fixture.capture["histories"] = json!(2),
                "passing" => fixture.capture["passing_test_instances"] = json!([]),
                "duplicate" => {
                    let row = fixture.capture["parameter_instances"][0].clone();
                    fixture.capture["parameter_instances"]
                        .as_array_mut()
                        .unwrap()
                        .push(row);
                }
                "roots" => fixture.recipe.initial_roots = 2,
                "empty" => fs::remove_dir_all(&fixture.path).unwrap(),
                "orphan" => {
                    let path = fixture.area.path().join("orphan");
                    fs::create_dir(&path).unwrap();
                    fs::write(path.join("history.json"), b"{}").unwrap();
                }
                "tamper" => fs::write(fixture.path.join("history.json"), b"{}").unwrap(),
                "staging" => {
                    fs::create_dir(fixture.area.path().join(".staging-incomplete")).unwrap()
                }
                _ => unreachable!(),
            }
            assert!(fixture.validate().is_err(), "{fault}");
        }
    }
}
