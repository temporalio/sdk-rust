use crate::corpus::{digest, verify_case};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
};

fn read(path: &Path) -> Result<Value> {
    serde_json::from_slice(&fs::read(path)?).with_context(|| path.display().to_string())
}

fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .with_context(|| format!("Missing {key}"))
}

fn blob(root: &Path, revision: &str, path: &str) -> Result<String> {
    ensure!(
        !path.starts_with('/') && !path.split('/').any(|part| part == ".."),
        "Invalid release source path"
    );
    let output = Command::new("git")
        .current_dir(root)
        .args(["show", &format!("{revision}:{path}")])
        .output()?;
    ensure!(
        output.status.success(),
        "Missing pinned release source: {path}"
    );
    Ok(String::from_utf8(output.stdout)?)
}

fn source_evidence(
    root: &Path,
    revision: &str,
    path: &str,
    start: usize,
    end: usize,
) -> Result<Value> {
    let source = blob(root, revision, path)?;
    let lines: Vec<_> = source.split_inclusive('\n').collect();
    ensure!(
        start > 0 && end >= start && end <= lines.len(),
        "Invalid evidence range: {path}:{start}-{end}"
    );
    let excerpt = lines[start - 1..end].concat();
    Ok(json!({"path":path,"line":start,"end_line":end,"sha256":digest(excerpt.as_bytes())}))
}

fn refresh(ledger: &mut Value) -> Result<()> {
    let mut counts = BTreeMap::<String, usize>::new();
    let mut instance_counts = BTreeMap::<String, usize>::new();
    for row in ledger["tests"]
        .as_array_mut()
        .context("Missing ledger tests")?
    {
        let reviewed = row["review"]["status"].as_str();
        ensure!(
            reviewed.is_none_or(|status| ["no-producer", "scope-excluded", "blocked"].contains(&status)),
            "Invalid review disposition"
        );
        let applicable = row["applicable_instances"]
            .as_array()
            .context("Missing applicable instances")?;
        let observed: BTreeSet<_> = row["validated_cases"]
            .as_array()
            .context("Missing validated cases")?
            .iter()
            .filter_map(|case| case["parameter_instance"].as_str())
            .collect();
        let complete = !applicable.is_empty()
            && applicable.iter().all(|instance| {
                instance
                    .as_str()
                    .is_some_and(|name| observed.contains(name))
            });
        ensure!(
            !(complete && reviewed.is_some()),
            "Review conflicts with complete validation: {}",
            row["key"]
        );
        let status = if complete {
            "validated"
        } else {
            reviewed.unwrap_or("unreviewed")
        }
        .to_owned();
        *counts.entry(status.clone()).or_default() += 1;
        *instance_counts.entry(status.clone()).or_default() += applicable.len();
        row["status"] = json!(status);
    }
    ledger["summary"] = json!({
        "definitions":ledger["tests"].as_array().unwrap().len(),
        "by_status":counts,
        "listed_main_harness_instances_by_status":instance_counts,
        "complete":counts.get("unreviewed").copied().unwrap_or_default()==0,
        "instances_note":"Main integration instances are exact compiled names; other targets retain original parameter/source evidence and are not inferred from a heuristic inventory classification."
    });
    Ok(())
}

fn write(path: &Path, ledger: &mut Value) -> Result<()> {
    refresh(ledger)?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut bytes = serde_json::to_vec_pretty(ledger)?;
    bytes.push(b'\n');
    fs::write(path, bytes)?;
    println!("{}", serde_json::to_string_pretty(&ledger["summary"])?);
    Ok(())
}

pub(crate) fn reconcile(
    root: &Path,
    inventory_path: &Path,
    output: &Path,
    harness_path: Option<&Path>,
    sets_path: &Path,
) -> Result<()> {
    let inventory = read(inventory_path)?;
    let revision = text(&inventory, "source_revision")?;
    ensure!(
        revision.len() == 40 && revision.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "Inventory needs a full immutable source revision"
    );
    let original = inventory["tests"]
        .as_array()
        .context("Missing inventory tests")?;
    ensure!(
        inventory["test_definition_rows"].as_u64() == Some(original.len() as u64),
        "Inventory row count mismatch"
    );
    let old = if output.exists() {
        read(output)?
    } else {
        json!({"source_revision":revision,"tests":[]})
    };
    ensure!(
        old["source_revision"] == revision,
        "Cannot reuse reviews from another release"
    );
    let old_rows: BTreeMap<_, _> = old["tests"]
        .as_array()
        .context("Missing old ledger rows")?
        .iter()
        .map(|row| (row["key"].as_str().unwrap_or_default(), row))
        .collect();
    let harness = harness_path
        .map(fs::read_to_string)
        .transpose()?
        .unwrap_or_default();
    let instances: BTreeSet<_> = harness
        .lines()
        .filter_map(|line| line.trim().strip_suffix(": test"))
        .map(str::to_owned)
        .collect();
    let mut mapped = BTreeSet::new();
    let mut keys = BTreeSet::new();
    let mut rows = Vec::new();
    for definition in original {
        let key = text(definition, "source_revision_test_id")?;
        ensure!(
            keys.insert(key.to_owned()),
            "Duplicate inventory definition: {key}"
        );
        let source = &definition["source"];
        let proof = source_evidence(
            root,
            revision,
            text(source, "path")?,
            source["line"].as_u64().context("Missing source line")? as usize,
            source["end_line"].as_u64().context("Missing end line")? as usize,
        )?;
        let id = text(definition, "definition_id")?;
        let applicable: Vec<_> = if definition["target"] == "integ_tests" {
            instances
                .iter()
                .filter(|instance| *instance == id || instance.starts_with(&format!("{id}::")))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        mapped.extend(applicable.iter().cloned());
        let previous = old_rows.get(key);
        if let Some(previous) = previous {
            ensure!(
                previous["source"] == proof,
                "Pinned source changed beneath review: {key}"
            );
        }
        rows.push(json!({
            "key":key,"definition_id":id,"target":definition["target"],"package":definition["package"],
            "source":proof,"inventory_priority_only":definition["classification"],
            "original_attributes":definition["attributes"],
            "original_parameter_evidence":definition["source_parameter_cases"],
            "applicable_instances":applicable,
            "instance_accounting":if definition["target"]=="integ_tests" && harness_path.is_some() {"compiled-release-harness"} else {"source-only; not enumerated"},
            "review":previous.map_or(Value::Null,|row|row["review"].clone()),
            "review_history":previous.map_or(json!([]),|row|row.get("review_history").cloned().unwrap_or(json!([]))),
            "validated_cases":[],
        }));
    }
    ensure!(
        mapped == instances,
        "Compiled release instances are missing source definitions: {:?}",
        instances.difference(&mapped).collect::<Vec<_>>()
    );
    let mut ledger = json!({
        "schema_version":1,"release":"v1.4.0","source_revision":revision,
        "inventory_sha256":digest(&fs::read(inventory_path)?),
        "harness_list_sha256":harness_path.map(fs::read).transpose()?.map(|bytes|digest(&bytes)),
        "policy":"Inventory classifications are priorities, never dispositions. Only exact reviewed release source or matching immutable producing/current replay receipts can account for a row.",
        "tests":rows,"validation_sets":[],
    });
    let sets = read(sets_path)?;
    for set in sets.as_array().context("Expected validation-set array")? {
        let producing_path = Path::new(text(set, "producing")?);
        let current_path = Path::new(text(set, "current")?);
        let producing = read(producing_path)?;
        let current = read(current_path)?;
        ensure!(
            producing["passed"] == true
                && current["passed"] == true
                && producing["runtime_revision"] == revision,
            "Validation reports must pass and producer must be the exact release"
        );
        let successes = |report: &Value| -> Result<BTreeSet<String>> {
            report["cases"]
                .as_array()
                .context("Missing replay cases")?
                .iter()
                .map(|case| {
                    ensure!(
                        case["passed"] == true,
                        "Replay report contains a failed case"
                    );
                    Ok(text(case, "case_sha256")?.to_owned())
                })
                .collect()
        };
        let producer_successes = successes(&producing)?;
        let current_successes = successes(&current)?;
        let set_index = ledger["validation_sets"].as_array().unwrap().len();
        ledger["validation_sets"].as_array_mut().unwrap().push(json!({
            "corpus":set["corpus"],"producing":set["producing"],"current":set["current"],
            "producing_report_sha256":digest(&fs::read(producing_path)?),
            "current_report_sha256":digest(&fs::read(current_path)?),
            "producing_runtime":producing["runtime_revision"],"current_runtime":current["runtime_revision"],
        }));
        let mut directories = vec![Path::new(text(set, "corpus")?).to_path_buf()];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(&directory)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    directories.push(entry.path());
                }
            }
            if !directory.join("manifest.json").is_file() {
                continue;
            }
            let (manifest, checksum) = verify_case(&directory)?;
            ensure!(
                manifest["source_revision"] == revision && manifest["producing_release"] == true,
                "Not an original producing release case"
            );
            ensure!(
                producer_successes.contains(&checksum) && current_successes.contains(&checksum),
                "No exact producing/current receipt for {}",
                directory.display()
            );
            let raw_id = text(&manifest, "test_id")?;
            let id = raw_id
                .strip_prefix("integ_tests::integ_tests::")
                .map_or_else(|| raw_id.to_owned(), |rest| format!("integ_tests::{rest}"));
            let matching: Vec<_> = ledger["tests"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .filter(|row| row["definition_id"] == id && row["target"] == "integ_tests")
                .collect();
            ensure!(
                matching.len() == 1,
                "Unknown/ambiguous producing release definition: {id}"
            );
            let row = matching.into_iter().next().unwrap();
            let instance = text(&manifest, "parameter_instance")?;
            if harness_path.is_some() {
                ensure!(
                    row["applicable_instances"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|value| value == instance),
                    "Unknown producing parameter instance: {instance}"
                );
            }
            row["validated_cases"].as_array_mut().unwrap().push(json!({
                "case_sha256":checksum,"history_sha256":manifest["history_sha256"],
                "parameter_instance":instance,"namespace":manifest["namespace"],
                "workflow_id":manifest["workflow_id"],"run_id":manifest["run_id"],
                "root_run_id":manifest["root_run_id"],"validation_set":set_index,
            }));
        }
    }
    write(output, &mut ledger)
}

pub(crate) fn review(
    root: &Path,
    path: &Path,
    tests: &[String],
    status: &str,
    reason: &str,
    evidence: &[String],
) -> Result<()> {
    ensure!(
        ["no-producer", "scope-excluded", "blocked", "unreviewed"].contains(&status),
        "Unknown review status"
    );
    ensure!(
        !reason.trim().is_empty() && !evidence.is_empty(),
        "A review needs a specific reason and pinned source evidence"
    );
    let mut ledger = read(path)?;
    let revision = text(&ledger, "source_revision")?.to_owned();
    let mut proofs = Vec::new();
    for specification in evidence {
        let parts: Vec<_> = specification.rsplitn(3, ':').collect();
        ensure!(parts.len() == 3, "Evidence must be path:start:end");
        proofs.push(source_evidence(
            root,
            &revision,
            parts[2],
            parts[1].parse()?,
            parts[0].parse()?,
        )?);
    }
    let selected: BTreeSet<_> = tests.iter().map(String::as_str).collect();
    ensure!(selected.len() == tests.len(), "Duplicate review selection");
    let mut found = BTreeSet::new();
    for row in ledger["tests"].as_array_mut().context("Missing tests")? {
        if selected.contains(text(row, "key")?) {
            found.insert(text(row, "key")?.to_owned());
            if status == "unreviewed" {
                let previous = row["review"].clone();
                if row.get("review_history").is_none() {
                    row["review_history"] = json!([]);
                }
                row["review_history"]
                    .as_array_mut()
                    .context("Invalid review history")?
                    .push(json!({"previous":previous,"resolution":reason,"evidence":proofs}));
                row["review"] = Value::Null;
            } else {
                row["review"] = json!({"status":status,"reason":reason,"evidence":proofs});
            }
        }
    }
    ensure!(found.len() == selected.len(), "Unknown review test key");
    write(path, &mut ledger)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inventory_priority_never_accounts_for_a_test_or_partial_parameter_coverage() {
        let mut ledger = json!({"tests":[{"key":"example","inventory_priority_only":"synthetic-or-mocked",
            "review":null,"applicable_instances":["example::one","example::two"],
            "validated_cases":[{"parameter_instance":"example::one"}]}]});
        refresh(&mut ledger).unwrap();
        assert_eq!(ledger["tests"][0]["status"], "unreviewed");
        ledger["tests"][0]["validated_cases"]
            .as_array_mut()
            .unwrap()
            .push(json!({"parameter_instance":"example::two"}));
        refresh(&mut ledger).unwrap();
        assert_eq!(ledger["tests"][0]["status"], "validated");
        ledger["tests"][0]["review"] = json!({"status":"scope-excluded"});
        assert!(refresh(&mut ledger).is_err());
    }

    #[test]
    fn reopening_a_resolved_blocker_retains_its_original_evidence() {
        let area = tempfile::tempdir().unwrap();
        let git = |arguments: &[&str]| {
            let output = Command::new("git")
                .current_dir(area.path())
                .args(arguments)
                .output()
                .unwrap();
            assert!(output.status.success());
            String::from_utf8(output.stdout).unwrap()
        };
        git(&["init", "--quiet"]);
        fs::write(area.path().join("fixture.rs"), "fn original_fixture() {}\n").unwrap();
        git(&["add", "fixture.rs"]);
        git(&[
            "-c",
            "user.name=Ledger tests",
            "-c",
            "user.email=ledger@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "Original fixture",
        ]);
        let revision = git(&["rev-parse", "HEAD"]);
        let path = area.path().join("ledger.json");
        let previous = json!({"status":"blocked","reason":"Original source dependency missing",
            "evidence":[{"sha256":"original-proof"}]});
        fs::write(
            &path,
            serde_json::to_vec(&json!({"source_revision":revision.trim(),
            "tests":[{"key":"fixture","review":previous,"validated_cases":[],
                "applicable_instances":[]}]}))
            .unwrap(),
        )
        .unwrap();
        review(
            area.path(),
            &path,
            &["fixture".to_owned()],
            "unreviewed",
            "Original dependency extraction implemented; strict replay still required",
            &["fixture.rs:1:1".to_owned()],
        )
        .unwrap();
        let updated = read(&path).unwrap();
        assert!(updated["tests"][0]["review"].is_null());
        assert_eq!(updated["tests"][0]["status"], "unreviewed");
        assert_eq!(
            updated["tests"][0]["review_history"][0]["previous"],
            previous
        );
        assert_eq!(
            updated["tests"][0]["review_history"][0]["evidence"][0]["sha256"],
            digest(b"fn original_fixture() {}\n")
        );
    }
}
