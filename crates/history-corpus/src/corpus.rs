use crate::{
    process,
    sources::{self, ACTIVITIES, HELPER, TEMPLATE},
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

pub(crate) struct Corpus {
    pub(crate) root: PathBuf,
    pub(crate) recipes: Vec<crate::enrollment::Recipe>,
    pub(crate) native_build_dir: Option<PathBuf>,
}

pub(crate) fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn field<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .with_context(|| format!("Missing string field: {key}"))
}

fn read_json(path: &Path) -> Result<Value> {
    serde_json::from_slice(&fs::read(path)?).with_context(|| path.display().to_string())
}

fn json_bytes(value: &Value) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    Ok(bytes)
}

fn write_json(path: &Path, value: &Value) -> Result<()> {
    if let Some(parent) = path.parent().filter(|path| !path.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, json_bytes(value)?)?;
    Ok(())
}

pub(crate) fn verify_case(path: &Path) -> Result<(Value, String)> {
    let mut manifest_bytes = fs::read(path.join("manifest.json"))?;
    let manifest: Value = serde_json::from_slice(&manifest_bytes)?;
    ensure!(
        (manifest["schema_version"] == 1 || manifest["schema_version"] == 2)
            && manifest["sdk"] == "temporalio-sdk",
        "Unsupported case: {}",
        path.display()
    );
    ensure!(
        !field(&manifest, "replay_factory")?.is_empty(),
        "Missing replay factory"
    );
    ensure!(
        !field(&manifest, "run_id")?.is_empty(),
        "Empty concrete run ID"
    );
    let history = fs::read(path.join("history.json"))?;
    ensure!(
        digest(&history) == field(&manifest, "history_sha256")?,
        "History checksum mismatch: {}",
        path.display()
    );
    manifest_bytes.extend(history);
    Ok((manifest, digest(&manifest_bytes)))
}

fn cases(directory: &Path) -> Result<Vec<PathBuf>> {
    fn walk(directory: &Path, result: &mut Vec<PathBuf>) -> Result<()> {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_name().to_string_lossy().starts_with(".staging-") {
                continue;
            }
            if entry.file_type()?.is_dir() {
                walk(&entry.path(), result)?;
            } else if entry.file_name() == "manifest.json" {
                result.push(directory.to_owned());
            }
        }
        Ok(())
    }
    let mut result = Vec::new();
    walk(directory, &mut result)?;
    result.sort();
    ensure!(
        !result.is_empty(),
        "No history cases in {}",
        directory.display()
    );
    Ok(result)
}

fn configuration_key(manifest: &Value) -> Result<String> {
    let fields = [
        "sdk",
        "environment",
        "workflow_source_sha256",
        "factory_source_sha256",
        "replay_factory",
    ];
    let mut values: Vec<_> = fields
        .iter()
        .map(|key| field(manifest, key))
        .collect::<Result<_>>()?;
    if manifest["schema_version"] == 2 {
        values.push(field(manifest, "enrollment_sha256")?);
    }
    Ok(serde_json::to_string(&values)?)
}

fn commit_sha(value: &str) -> Result<&str> {
    ensure!(
        value.len() == 40
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && value.bytes().any(|byte| byte != b'0'),
        "Expected a full, nonzero lowercase Git commit SHA"
    );
    Ok(value)
}

impl Corpus {
    pub(crate) async fn fresh(&self, output: &Path) -> Result<()> {
        let revision = self.revision("HEAD")?;
        let selected: Vec<_> = self.recipes.iter().collect();
        ensure!(!selected.is_empty(), "Fresh selection is empty");
        let output = std::path::absolute(output)?;
        ensure!(!output.exists(), "Fresh gate requires a new output path");
        fs::create_dir_all(&output)?;
        let report_path = output.join("fresh.json");
        let exports = output.join("exports");
        let replay_path = output.join("replay.json");
        let capture_path = exports.join(format!("capture-revision-{}.json", &revision[..12]));
        let mut status = json!({
            "passed":false,"phase":"capture","runtime_revision":revision,
            "selection":"all-enrolled","deduplication":false,
        });
        write_json(&report_path, &status)?;
        let result = async {
            ensure!(
                self.capture(&revision, false, &exports, false, false, &[])
                    .await?,
                "Fresh export failed; no cases may be deduplicated or accepted"
            );
            status["phase"] = json!("replay");
            write_json(&report_path, &status)?;
            ensure!(
                self.replay(&exports, &revision, &replay_path, None).await?,
                "Strict fresh replay failed"
            );
            status["phase"] = json!("accounting");
            write_json(&report_path, &status)?;
            crate::fresh::validate(
                &exports,
                &read_json(&capture_path)?,
                &read_json(&replay_path)?,
                &revision,
                &selected,
            )
        }
        .await;
        match result {
            Ok(summary) => {
                status
                    .as_object_mut()
                    .unwrap()
                    .extend(summary.as_object().unwrap().clone());
                status["phase"] = json!("complete");
                write_json(&report_path, &status)?;
                println!("{}", serde_json::to_string_pretty(&status)?);
                Ok(())
            }
            Err(error) => {
                status["error"] = json!(format!("{error:#}"));
                write_json(&report_path, &status)?;
                Err(error)
            }
        }
    }

    pub(crate) fn verify_sources(&self, directory: &Path, report: &Path) -> Result<()> {
        let mut checked = Vec::new();
        for path in cases(&fs::canonicalize(directory)?)? {
            let (manifest, checksum) = verify_case(&path)?;
            self.proven_configuration(&manifest)?;
            checked.push(json!({"case":path,"case_sha256":checksum,
                "schema_version":manifest["schema_version"],"passed":true}));
        }
        write_json(
            report,
            &json!({"passed":true,"mode":"Original Git workflow/factory/declaration reconstruction; no SDK build or replay",
            "cases":checked}),
        )
    }
    fn recorded_enrollment(&self, manifest: &Value) -> Result<crate::enrollment::Recipe> {
        ensure!(
            manifest["schema_version"] == 2,
            "This case predates test-local enrollment"
        );
        let path = field(manifest, "enrollment_source_path")?;
        let source =
            String::from_utf8(self.blob(field(manifest, "factory_source_revision")?, path)?)?;
        let mut matches = crate::enrollment::parse_source(&source, path)?
            .into_iter()
            .filter(|recipe| manifest["replay_factory"] == recipe.id)
            .collect::<Vec<_>>();
        ensure!(
            matches.len() == 1,
            "Missing or ambiguous recorded test-local enrollment"
        );
        let recipe = matches.pop().unwrap();
        ensure!(
            digest(recipe.declaration.as_bytes()) == field(manifest, "enrollment_sha256")?
                && manifest["enrollment_test_id"] == recipe.test_id(),
            "Recorded enrollment identity/checksum mismatch"
        );
        Ok(recipe)
    }
    pub(crate) fn write_enrollments(&self, output: &Path) -> Result<()> {
        let mut entries: Vec<_> = self
            .recipes
            .iter()
            .map(|recipe| {
                json!({
                    "id":recipe.id,"test_id":recipe.test_id(),"source":recipe.source_path(),
                    "instances":recipe.instances,"initial_roots":recipe.initial_roots,
                    "factory":recipe.factory,"workflows":recipe.workflows,
                    "capture":recipe.capture,"workflow_sources":recipe.workflow_sources,
                })
            })
            .collect();
        entries.sort_by_key(|entry| entry["id"].as_str().unwrap().to_owned());
        write_json(
            output,
            &json!({"schema_version":1,"enrollments":entries,
                "definitions":self.recipes.len(),
                "instances":self.recipes.iter().map(|recipe|recipe.instances).sum::<usize>(),
                "initial_roots":self.recipes.iter().map(|recipe|recipe.instances*recipe.initial_roots).sum::<usize>(),
            }),
        )
    }
    pub(crate) fn inventory_snapshot(&self, reference: &str) -> Result<(PathBuf, String)> {
        let revision = self.revision(reference)?;
        Ok((self.archive(&revision, "inventory-")?, revision))
    }

    pub(crate) fn approved_ref(&self, trusted_revision: &str) -> Result<String> {
        commit_sha(trusted_revision)?;
        let pin =
            String::from_utf8(self.blob(trusted_revision, ".github/history-corpus-revision")?)?;
        Ok(commit_sha(pin.trim())?.to_owned())
    }

    pub(crate) fn fetch_sources(&self, directory: &Path) -> Result<()> {
        let mut revisions = BTreeSet::new();
        for path in cases(&fs::canonicalize(directory)?)? {
            let (manifest, _) = verify_case(&path)?;
            for key in ["source_revision", "factory_source_revision"] {
                revisions.insert(commit_sha(field(&manifest, key)?)?.to_owned());
            }
        }
        for revision in revisions {
            if self.revision(&revision).is_err() {
                self.git(&["fetch", "--no-tags", "origin", &revision])
                    .with_context(|| format!("Recorded SDK source {revision} is unavailable; publish its documented durable SDK ref before enabling corpus replay"))?;
            }
            ensure!(
                self.revision(&revision)? == revision,
                "Fetched SDK source identity mismatch"
            );
            println!("Available recorded SDK source: {revision}");
        }
        Ok(())
    }

    pub(crate) fn from_current_directory(load_enrollments: bool) -> Result<Self> {
        let output = Command::new("git")
            .args(["rev-parse", "--show-toplevel"])
            .output()?;
        ensure!(
            output.status.success(),
            "Run cargo history-corpus from the SDK repository"
        );
        let root = PathBuf::from(String::from_utf8(output.stdout)?.trim());
        ensure!(
            root.join("crates/sdk/Cargo.toml").is_file(),
            "Not an SDK Rust repository"
        );
        let recipes = if load_enrollments {
            let recipes = crate::enrollment::discover(&root)?;
            crate::enrollment::validate_factories(
                &recipes,
                &fs::read_to_string(root.join(TEMPLATE))?,
            )?;
            recipes
        } else {
            Vec::new()
        };
        Ok(Self {
            root,
            recipes,
            native_build_dir: None,
        })
    }

    fn git(&self, args: &[&str]) -> Result<Vec<u8>> {
        let output = Command::new("git")
            .arg("-C")
            .arg(&self.root)
            .args(args)
            .output()?;
        ensure!(
            output.status.success(),
            "Git failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(output.stdout)
    }

    fn revision(&self, reference: &str) -> Result<String> {
        Ok(String::from_utf8(self.git(&[
            "rev-parse",
            "--verify",
            &format!("{reference}^{{commit}}"),
        ])?)?
        .trim()
        .to_owned())
    }

    fn blob(&self, reference: &str, path: &str) -> Result<Vec<u8>> {
        self.git(&["show", &format!("{reference}:{path}")])
    }

    fn identity(&self, reference: &str) -> Result<Value> {
        let revision = self.revision(reference)?;
        let sdk: toml::Value = toml::from_str(&String::from_utf8(
            self.blob(&revision, "crates/sdk/Cargo.toml")?,
        )?)?;
        let core: toml::Value = toml::from_str(&String::from_utf8(
            self.blob(&revision, "crates/sdk-core/Cargo.toml")?,
        )?)?;
        Ok(json!({
            "sdk": "temporalio-sdk",
            "sdk_version": sdk["package"]["version"].as_str().context("Missing SDK version")?,
            "core_version": core["package"]["version"].as_str().context("Missing Core version")?,
            "runtime_revision": revision,
        }))
    }

    fn area(&self) -> PathBuf {
        self.root.join("build/history-corpus")
    }

    fn archive(&self, reference: &str, label: &str) -> Result<PathBuf> {
        fs::create_dir_all(self.area())?;
        let directory = tempfile::Builder::new()
            .prefix(label)
            .tempdir_in(self.area())?
            .keep();
        let tar = tempfile::tempfile_in(self.area())?;
        let status = Command::new("git")
            .arg("-C")
            .arg(&self.root)
            .args(["archive", &self.revision(reference)?])
            .stdout(Stdio::from(tar.try_clone()?))
            .status()?;
        ensure!(status.success(), "Cannot archive runtime source");
        // Reopen the descriptor at offset zero after Git has written through its clone.
        let mut tar = tar;
        std::io::Seek::rewind(&mut tar)?;
        tar::Archive::new(tar).unpack(&directory)?;
        // Archived commit mtimes can predate artifacts from a different runtime in the
        // shared target. Cargo must inspect/rebuild this archive's actual workspace inputs.
        fn refresh_inputs(directory: &Path, now: std::time::SystemTime) -> Result<()> {
            for entry in fs::read_dir(directory)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    refresh_inputs(&entry.path(), now)?;
                } else if entry.file_type()?.is_file() {
                    // Windows requires a writable handle for timestamp updates; do not truncate.
                    fs::OpenOptions::new()
                        .write(true)
                        .open(entry.path())?
                        .set_modified(now)?;
                }
            }
            Ok(())
        }
        refresh_inputs(&directory, std::time::SystemTime::now())?;
        let configuration = directory.join(".cargo/config.toml");
        let original = fs::read_to_string(&configuration)?;
        fs::write(&configuration, sources::normalize_cargo_aliases(&original)?)?;
        let mut file = fs::OpenOptions::new().append(true).open(configuration)?;
        writeln!(
            file,
            "\n[build]\ntarget-dir = {}\njobs = 2",
            serde_json::to_string(&match &self.native_build_dir {
                Some(base) => {
                    let base = std::path::absolute(base)?;
                    fs::create_dir_all(&base)?;
                    let marker = base.join("history-runtime-revision");
                    let revision = self.revision(reference)?;
                    if marker.exists() {
                        ensure!(
                            fs::read_to_string(&marker)?.trim() == revision,
                            "Native build directory belongs to another runtime; use a separate directory"
                        );
                    } else {
                        fs::write(marker, format!("{revision}\n"))?;
                    }
                    base.join("isolated-target")
                }
                None => self.root.join("target"),
            })?
        )?;
        if let Some(base) = &self.native_build_dir {
            writeln!(
                file,
                "build-dir = {}\nrustc-wrapper = \"\"\nrustc-workspace-wrapper = \"\"\nincremental = false",
                serde_json::to_string(&std::path::absolute(base)?.join("isolated-build"))?
            )?;
        }
        Ok(directory)
    }

    pub(crate) async fn capture(
        &self,
        reference: &str,
        released: bool,
        output: &Path,
        resolve_dependencies: bool,
        msrv_fallback: bool,
        requested_recipes: &[String],
    ) -> Result<bool> {
        let selected_recipes: Vec<_> = self
            .recipes
            .iter()
            .filter(|recipe| {
                requested_recipes.is_empty() || requested_recipes.iter().any(|id| id == &recipe.id)
            })
            .collect();
        ensure!(
            !selected_recipes.is_empty()
                && requested_recipes
                    .iter()
                    .all(|id| selected_recipes.iter().any(|recipe| &recipe.id == id)),
            "Capture batch contains an unknown recipe ID"
        );
        let producing = self.identity(reference)?;
        if released {
            ensure!(
                reference == format!("v{}", field(&producing, "sdk_version")?),
                "--release must name the producing Rust SDK's exact release tag"
            );
        }
        let release = released.then_some(reference);
        let label = if released {
            reference.to_owned()
        } else {
            format!("revision-{}", &field(&producing, "runtime_revision")?[..12])
        };
        let tooling = self.revision("HEAD")?;
        let mut paths = vec![
            TEMPLATE.to_owned(),
            "crates/history-corpus".to_owned(),
            "Cargo.toml".to_owned(),
            ".cargo/config.toml".to_owned(),
            HELPER.to_owned(),
            ACTIVITIES.to_owned(),
            "crates/sdk-core/tests/common/mod.rs".to_owned(),
        ];
        paths.extend(
            sources::items(&self.recipes)
                .into_iter()
                .map(|(_, path)| path),
        );
        paths.extend(self.recipes.iter().map(|recipe| recipe.source_path()));
        paths.extend(
            sources::dependencies(&self.recipes)?
                .into_iter()
                .map(|item| item.path),
        );
        let mut status = vec!["status", "--porcelain", "--untracked-files=all", "--"];
        status.extend(paths.iter().map(String::as_str));
        ensure!(
            self.git(&status)?.is_empty(),
            "Commit capture/replay plumbing before capture"
        );
        let directory = self.archive(field(&producing, "runtime_revision")?, "capture-")?;
        sources::install(
            &directory,
            &self.blob(&tooling, HELPER)?,
            &selected_recipes,
            &self.recipes,
        )?;
        let staging = directory.join("history-staging");
        fs::create_dir(&staging)?;
        let environment = BTreeMap::from([(
            "TEMPORAL_TEST_HISTORY_STAGING_DIR".to_owned(),
            staging.display().to_string(),
        )]);
        let output = std::path::absolute(output)?;
        fs::create_dir_all(&output)?;
        let mut report = producing.clone();
        report.as_object_mut().unwrap().extend(
            json!({
                "release": release, "producing_release": released, "factory_source_revision": tooling,
                "definitions": sources::items(&self.recipes).into_iter().filter(|(name, _)| selected_recipes.iter().any(|recipe| recipe.workflows.contains(name))).map(|(name, path)| {
                    json!({"name": name, "source_path": path})
                }).collect::<Vec<_>>(),
                "parameter_instances": [], "passing_test_instances": [],
                "histories": 0, "exclusions": [], "workspace": directory, "passed": false,
                "timeout_mechanism": "rust-process-group-watchdog",
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        let report_path = output.join(format!("capture-{label}.json"));
        report["failure_phase"] = json!("preparation");
        write_json(&report_path, &report)?;
        let compiler_version = process::compiler_version(&directory)?;
        report["producing_compiler"] = json!(compiler_version);
        let lock_path = directory.join("Cargo.lock");
        let resolver_policy = if lock_path.exists() {
            "committed-lock"
        } else if msrv_fallback {
            "incompatible-rust-versions=fallback"
        } else {
            "original-cargo-default"
        };
        report["dependency_resolver"] = json!(resolver_policy);
        let dependency_policy = if lock_path.exists() {
            "committed-source-lock"
        } else {
            if !resolve_dependencies {
                report["failure_phase"] = json!("dependency-policy");
                report["error"] = json!(
                    "This source revision did not commit Cargo.lock; explicitly use --resolve-dependencies or supply an authenticated original lock"
                );
                write_json(&report_path, &report)?;
                anyhow::bail!(
                    "Missing committed Cargo.lock; dependency resolution requires explicit approval"
                );
            }
            let mut command = process::cargo_command(&directory)?;
            command.push("generate-lockfile".to_owned());
            if msrv_fallback {
                command.extend([
                    "--config".to_owned(),
                    "resolver.incompatible-rust-versions=\"fallback\"".to_owned(),
                ]);
            }
            report["dependency_policy"] = json!("resolved-from-original-manifests");
            if !process::run(
                &directory,
                &command,
                &BTreeMap::new(),
                &directory.join("resolve-dependencies.log"),
                None,
            )
            .await?
            {
                report["failure_phase"] = json!("dependency-resolution");
                write_json(&report_path, &report)?;
                return Ok(false);
            }
            "resolved-from-original-manifests"
        };
        let dependency_hash = digest(&fs::read(&lock_path)?);
        report["dependency_policy"] = json!(dependency_policy);
        report["cargo_lock_sha256"] = json!(dependency_hash);
        fs::copy(&lock_path, output.join(format!("Cargo-{label}.lock")))?;
        for recipe in &selected_recipes {
            let base = recipe.test_id();
            let instances = if sources::has_parameters(&directory, recipe)? {
                let mut command = process::cargo_command(&directory)?;
                command.extend(
                    [
                        "integ-test",
                        "-s",
                        "external",
                        "-c=--locked",
                        "-c=--jobs=2",
                        "--",
                    ]
                    .map(str::to_owned),
                );
                command.extend([base.clone(), "--list".to_owned()]);
                let log = directory.join(format!("instances-{}.log", recipe.id));
                let list_environment = BTreeMap::from([
                    ("CARGO_BUILD_JOBS".to_owned(), "2".to_owned()),
                    (
                        "CARGO_TARGET_DIR".to_owned(),
                        self.root.join("target").display().to_string(),
                    ),
                ]);
                ensure!(
                    process::run(&directory, &command, &list_environment, &log, None).await?,
                    "Cannot enumerate original parameter instances for {}",
                    recipe.id
                );
                ensure!(
                    digest(&fs::read(&lock_path)?) == dependency_hash,
                    "Parameter discovery changed original dependency lockfile"
                );
                let instances: Vec<_> = fs::read_to_string(log)?
                    .lines()
                    .filter_map(|line| line.strip_suffix(": test"))
                    .filter(|id| *id == base || id.starts_with(&format!("{base}::")))
                    .map(str::to_owned)
                    .collect();
                ensure!(
                    !instances.is_empty(),
                    "Original parameterized test has no listed cases: {base}"
                );
                instances
            } else {
                vec![base]
            };
            ensure!(
                instances.len() == recipe.instances,
                "Parameter-instance count changed for {}: declared {}, discovered {}",
                recipe.id,
                recipe.instances,
                instances.len()
            );
            for (ordinal, instance) in instances.iter().enumerate() {
                report["parameter_instances"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({
                        "test": recipe.test, "test_id": instance, "replay_factory": recipe.id,
                        "expected_initial_roots":recipe.initial_roots,
                    }));
                let mut case_environment = environment.clone();
                case_environment.insert(
                    "TEMPORAL_HISTORY_CASE_DECLARATION".to_owned(),
                    recipe.declaration.clone(),
                );
                case_environment.insert(
                    "TEMPORAL_HISTORY_TEST_INSTANCE".to_owned(),
                    instance.clone(),
                );
                case_environment.insert(
                    "TEMPORAL_HISTORY_TEST_ID".to_owned(),
                    format!("integ_tests::{}", recipe.test_id()),
                );
                let args = vec!["--".to_owned(), instance.clone(), "--exact".to_owned()];
                report["failure_phase"] = json!("execution-or-capture-validation");
                report["failed_test_instance"] = json!(instance);
                write_json(&report_path, &report)?;
                let failure = process::integration(
                    &directory,
                    &self.root.join("target"),
                    case_environment,
                    &args,
                    &directory.join(format!("capture-{}-{}", recipe.id, ordinal + 1)),
                )
                .await;
                let failure = match failure {
                    Ok(failure) => failure,
                    Err(error) => {
                        report["error"] = json!(format!("{error:#}"));
                        write_json(&report_path, &report)?;
                        return Err(error);
                    }
                };
                if let Some(failure) = failure {
                    report["failure_phase"] = json!(failure);
                    report["failed_test_instance"] = json!(instance);
                    write_json(&report_path, &report)?;
                    return Ok(false);
                }
                report["passing_test_instances"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!(instance));
                write_json(&report_path, &report)?;
            }
        }
        let selection: Vec<_> = sources::items(&self.recipes)
            .into_iter()
            .map(|(name, _)| name.to_owned())
            .collect();
        let source_revision = field(&producing, "runtime_revision")?;
        let dependencies = sources::dependencies(&self.recipes)?;
        let source_paths: Vec<_> = sources::items(&self.recipes)
            .into_iter()
            .map(|(_, path)| path)
            .chain(dependencies.iter().map(|item| item.path.clone()))
            .collect();
        let source = sources::bundle_with_dependencies(
            |path| self.blob(source_revision, path),
            Some(&selection),
            &source_paths,
            &dependencies,
        )?;
        let template = self.blob(&tooling, TEMPLATE)?;
        let mut observed = BTreeSet::new();
        let mut observed_instances = BTreeSet::new();
        let mut initial_roots = BTreeMap::<String, BTreeSet<(String, String, String)>>::new();
        let mut count = 0;
        let mut entries = fs::read_dir(&staging)?.collect::<std::io::Result<Vec<_>>>()?;
        entries.sort_by_key(|entry| entry.path());
        for entry in entries {
            let metadata = read_json(&entry.path().join("capture.json"))?;
            observed.insert(field(&metadata, "replay_factory")?.to_owned());
            if let Some(instance) = metadata["parameter_instance"].as_str() {
                observed_instances.insert(instance.to_owned());
                if metadata["initial_root"] == true {
                    initial_roots
                        .entry(instance.to_owned())
                        .or_default()
                        .insert((
                            field(&metadata, "namespace")?.to_owned(),
                            field(&metadata, "workflow_id")?.to_owned(),
                            field(&metadata, "run_id")?.to_owned(),
                        ));
                }
            }
            let recipe = selected_recipes
                .iter()
                .find(|recipe| metadata["replay_factory"] == recipe.id)
                .context("Staging contains a case from an undeclared recipe")?;
            if !metadata["exclusion"].is_null() {
                report["exclusions"].as_array_mut().unwrap().push(metadata);
                continue;
            }
            let history = fs::read(entry.path().join("history.json"))?;
            let mut manifest = metadata;
            if manifest.get("parameter_instance").is_none() {
                manifest["parameter_instance"] = json!("default");
            }
            manifest
                .as_object_mut()
                .unwrap()
                .extend(producing.as_object().unwrap().clone());
            let mut source_paths: BTreeSet<_> = sources::items(&self.recipes)
                .into_iter()
                .map(|(_, path)| path)
                .chain(dependencies.iter().map(|item| item.path.clone()))
                .collect();
            source_paths.insert(ACTIVITIES.to_owned());
            manifest.as_object_mut().unwrap().extend(
                json!({
                    "schema_version": 2, "release_tag": release, "producing_release": released,
                    "source_revision": source_revision, "workflow_items": selection,
                    "workflow_dependencies":dependencies,
                    "workflow_source_paths": source_paths,
                    "workflow_source_sha256": digest(source.as_bytes()),
                    "factory_source_revision": tooling, "factory_source_path": TEMPLATE,
                    "factory_source_sha256": digest(&template),
                    "capture_plumbing_sha256": digest(&self.blob(&tooling, HELPER)?),
                    "enrollment_source_path":recipe.source_path(),
                    "enrollment_sha256":digest(recipe.declaration.as_bytes()),
                    "enrollment_test_id":recipe.test_id(),
                    "expected_initial_roots":recipe.initial_roots,
                    "environment": "local-server", "history_sha256": digest(&history),
                    "dependency_policy": dependency_policy, "cargo_lock_sha256": dependency_hash,
                    "dependency_resolver": resolver_policy, "producing_compiler": compiler_version,
                })
                .as_object()
                .unwrap()
                .clone(),
            );
            let manifest_bytes = json_bytes(&manifest)?;
            let mut fingerprint = manifest_bytes.clone();
            fingerprint.extend_from_slice(&history);
            let destination = output
                .join(field(&producing, "sdk_version")?)
                .join(digest(&fingerprint));
            if destination.exists() {
                ensure!(
                    fs::read(destination.join("manifest.json"))? == manifest_bytes
                        && fs::read(destination.join("history.json"))? == history,
                    "Immutable case collision: {}",
                    destination.display()
                );
            } else {
                let temporary = tempfile::Builder::new()
                    .prefix(".staging-")
                    .tempdir_in(&output)?;
                fs::write(temporary.path().join("manifest.json"), manifest_bytes)?;
                fs::write(temporary.path().join("history.json"), history)?;
                fs::create_dir_all(destination.parent().unwrap())?;
                fs::rename(temporary.path(), destination)?;
            }
            count += 1;
        }
        let accounting = (|| -> Result<()> {
            let missing_instances: Vec<_> = report["parameter_instances"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|instance| instance["test_id"].as_str())
                .filter(|instance| !observed_instances.contains(*instance))
                .collect();
            ensure!(
                missing_instances.is_empty(),
                "Successful test instances produced neither history nor an explicit exclusion: {missing_instances:?}"
            );
            ensure!(
                observed
                    == selected_recipes
                        .iter()
                        .map(|recipe| recipe.id.to_owned())
                        .collect()
                    && count > 0,
                "Selected tests produced no capture for every factory"
            );
            for instance in report["parameter_instances"].as_array().unwrap() {
                let id = field(instance, "test_id")?;
                ensure!(
                    initial_roots.get(id).map_or(0, BTreeSet::len)
                        == instance["expected_initial_roots"].as_u64().unwrap() as usize,
                    "Initial-root count mismatch for {id}"
                );
            }
            Ok(())
        })();
        if let Err(error) = accounting {
            report["failure_phase"] = json!("capture-accounting");
            report["retained_capture_records"] = json!(count);
            report["error"] = json!(format!("{error:#}"));
            write_json(&report_path, &report)?;
            return Err(error);
        }
        let lock = fs::read(directory.join("Cargo.lock"))?;
        fs::write(output.join(format!("Cargo-{label}.lock")), &lock)?;
        report["cargo_lock_sha256"] = json!(digest(&lock));
        report["histories"] = json!(count);
        report["passed"] = json!(true);
        for key in ["failure_phase", "failed_test_instance", "error"] {
            report.as_object_mut().unwrap().remove(key);
        }
        write_json(&report_path, &report)?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        Ok(true)
    }

    pub(crate) async fn replay(
        &self,
        corpus: &Path,
        runtime: &str,
        report_path: &Path,
        dependency_lockfile: Option<&Path>,
    ) -> Result<bool> {
        let mut report = self.identity(runtime)?;
        let runtime_revision = field(&report, "runtime_revision")?.to_owned();
        type Group = (String, String, Option<Vec<String>>);
        let mut groups: BTreeMap<Group, Vec<(PathBuf, Value, String)>> = BTreeMap::new();
        for path in cases(&fs::canonicalize(corpus)?)? {
            let (manifest, checksum) = verify_case(&path)?;
            let items: Option<Vec<String>> = manifest
                .get("workflow_items")
                .map(|items| serde_json::from_value(items.clone()))
                .transpose()?;
            let key = (
                field(&manifest, "source_revision")?.to_owned(),
                field(&manifest, "factory_source_revision")?.to_owned(),
                items,
            );
            groups
                .entry(key)
                .or_default()
                .push((path, manifest, checksum));
        }
        let mut records = Vec::new();
        let mut sessions = Vec::new();
        for ((revision, tooling, items), group) in groups {
            let directory = self.archive(&runtime_revision, "replay-")?;
            report["runtime_compiler"] = json!(process::compiler_version(&directory)?);
            let lock_path = directory.join("Cargo.lock");
            let dependency_policy = if lock_path.exists() {
                if let Some(provided) = dependency_lockfile {
                    ensure!(
                        fs::read(provided)? == fs::read(&lock_path)?,
                        "A supplied lockfile cannot replace a committed runtime lockfile"
                    );
                }
                "committed-source-lock"
            } else {
                let provided = dependency_lockfile.context(
                    "This runtime did not commit Cargo.lock; provide the retained snapshot with --dependency-lockfile"
                )?;
                fs::copy(provided, &lock_path)?;
                "resolved-from-original-manifests"
            };
            let dependency_hash = digest(&fs::read(&lock_path)?);
            for (_, manifest, _) in &group {
                if manifest["runtime_revision"] == runtime_revision
                    && let Some(expected) = manifest.get("cargo_lock_sha256")
                {
                    ensure!(
                        expected.as_str() == Some(dependency_hash.as_str()),
                        "Producing replay must use the exact captured dependency lockfile"
                    );
                }
            }
            report["dependency_policy"] = json!(dependency_policy);
            report["cargo_lock_sha256"] = json!(dependency_hash);
            let source_paths: Vec<String> = serde_json::from_value(
                group[0]
                    .1
                    .get("workflow_source_paths")
                    .cloned()
                    .unwrap_or(json!([])),
            )?;
            let source = sources::bundle_with_dependencies(
                |path| self.blob(&revision, path),
                items.as_deref(),
                &source_paths,
                &serde_json::from_value::<Vec<crate::enrollment::SourceDependency>>(
                    group[0]
                        .1
                        .get("workflow_dependencies")
                        .cloned()
                        .unwrap_or(json!([])),
                )?,
            )?;
            let template = self.blob(&tooling, TEMPLATE)?;
            for (_, manifest, _) in &group {
                ensure!(
                    digest(source.as_bytes()) == field(manifest, "workflow_source_sha256")?
                        && digest(&template) == field(manifest, "factory_source_sha256")?,
                    "Historical workflow or factory checksum mismatch"
                );
            }
            let template = crate::replay_environment::bind(&String::from_utf8(template)?)?;
            report["replay_environment_policy"] =
                json!("captured-namespace-and-original-start-task-queue");
            ensure!(
                template.matches("// HISTORY_WORKFLOWS").count() == 1,
                "Invalid replay template"
            );
            let mut generated = template.replace("// HISTORY_WORKFLOWS", &source);
            if generated.contains("// HISTORY_FACTORY_BINDINGS") {
                ensure!(
                    generated.matches("// HISTORY_FACTORY_BINDINGS").count() == 1,
                    "Ambiguous generated factory dispatch"
                );
                let mut declarations = Vec::new();
                for (_, manifest, _) in &group {
                    let recipe = self.recorded_enrollment(manifest)?;
                    declarations.push(recipe);
                }
                let dispatch = crate::enrollment::dispatch(&declarations, &template)?;
                generated = generated.replace("// HISTORY_FACTORY_BINDINGS", &dispatch);
            } else {
                ensure!(
                    group
                        .iter()
                        .all(|(_, manifest, _)| manifest["schema_version"] == 1),
                    "New enrollment requires its committed dispatch-capable factory template"
                );
                for (_, manifest, _) in &group {
                    crate::enrollment::validate_legacy_factory(
                        &template,
                        field(manifest, "replay_factory")?,
                    )?;
                }
            }
            if source.contains("assert_matches!")
                && !template.contains("use assert_matches::assert_matches")
            {
                // The original integration harness imports this macro at crate scope.
                generated.insert_str(0, "use assert_matches::assert_matches;\n");
            }
            if source.contains("DEFAULT_WORKFLOW_TYPE")
                && !template.contains("replay::DEFAULT_WORKFLOW_TYPE")
            {
                // Older frozen factory templates predate workflows using this original import.
                generated.insert_str(
                    0,
                    "use temporalio_sdk_core::replay::DEFAULT_WORKFLOW_TYPE;\n",
                );
            }
            if !template.contains("CancellableFuture") {
                // Frozen templates can omit the trait that original workflow modules use for cancel().
                generated.insert_str(0, "use temporalio_sdk::CancellableFuture as _;\n");
            }
            if source.contains("WorkflowActivation") && !template.contains("WorkflowActivation") {
                // Original worker-interceptor dependencies retain this module-level type import.
                generated.insert_str(0, "use temporalio_common::protos::coresdk::workflow_activation::WorkflowActivation;\n");
            }
            if source.contains("TemporalTransfer") && !template.contains("TemporalTransfer") {
                // This derive exists only in newer original source trees.
                generated.insert_str(0, "use temporalio_macros::TemporalTransfer;\n");
            }
            fs::write(
                directory.join("crates/sdk-core/tests/history_corpus_replay.rs"),
                generated,
            )?;
            fs::OpenOptions::new().append(true).open(directory.join("crates/sdk-core/Cargo.toml"))?
                .write_all(b"\n[[test]]\nname = \"history_corpus_replay\"\npath = \"tests/history_corpus_replay.rs\"\ntest = false\n")?;
            let paths = directory.join("case-list.json");
            let results = directory.join("replay-results.json");
            write_json(
                &paths,
                &json!(group.iter().map(|(path, _, _)| path).collect::<Vec<_>>()),
            )?;
            let environment = BTreeMap::from([
                (
                    "TEMPORAL_HISTORY_CASE_LIST".to_owned(),
                    paths.display().to_string(),
                ),
                (
                    "TEMPORAL_HISTORY_REPLAY_RESULTS".to_owned(),
                    results.display().to_string(),
                ),
            ]);
            let args = [
                "-t",
                "history_corpus_replay",
                "-s",
                "external",
                "--",
                "replay_history_corpus",
                "--exact",
                "--nocapture",
            ]
            .map(str::to_owned);
            let failure = process::integration(
                &directory,
                &self.root.join("target"),
                environment,
                &args,
                &directory.join("replay"),
            )
            .await?;
            let outcomes: Vec<Value> = if results.exists() {
                serde_json::from_slice(&fs::read(results)?)?
            } else {
                Vec::new()
            };
            let reported_paths: Option<BTreeSet<PathBuf>> = outcomes
                .iter()
                .map(|outcome| outcome["case"].as_str().map(PathBuf::from))
                .collect();
            let complete = outcomes.len() == group.len()
                && reported_paths.as_ref()
                    == Some(&group.iter().map(|(path, _, _)| path.clone()).collect())
                && outcomes.iter().all(|outcome| {
                    outcome["passed"].is_boolean()
                        && outcome["skipped"].is_null()
                        && outcome["expected_failure"].is_null()
                        && (outcome["passed"] != true || outcome["error"].is_null())
                });
            let failure = failure.or(if complete {
                None
            } else {
                Some("outcome-accounting")
            });
            sessions.push(json!({"workspace": directory, "failure_phase": failure}));
            for (path, _, checksum) in group {
                let outcome = outcomes
                    .iter()
                    .find(|outcome| outcome["case"] == json!(path));
                records.push(json!({
                    "case": path, "case_sha256": checksum,
                    "passed": failure.is_none() && outcome.is_some_and(|outcome| outcome["passed"] == true),
                    "phase": failure.unwrap_or("replay"),
                    "error": outcome.map_or_else(|| json!(format!("No result; phase={failure:?}")), |outcome| outcome["error"].clone()),
                    "workspace": directory,
                }));
            }
        }
        let passed = records.iter().all(|case| case["passed"] == true)
            && sessions
                .iter()
                .all(|session| session["failure_phase"].is_null());
        report.as_object_mut().unwrap().extend(
            json!({
                "cases": records, "sessions": sessions, "passed": passed,
                "timeout_mechanism": "rust-process-group-watchdog",
            })
            .as_object()
            .unwrap()
            .clone(),
        );
        write_json(report_path, &report)?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        Ok(passed)
    }

    fn proven_configuration(&self, manifest: &Value) -> Result<String> {
        // proc_macro2 retains span offsets in thread-local storage even after the AST is
        // dropped. Large corpora must not accumulate every reconstruction on one thread.
        std::thread::scope(|scope| {
            scope
                .spawn(|| self.reconstruct_configuration(manifest))
                .join()
                .map_err(|_| anyhow::anyhow!("Source verification parser thread panicked"))?
        })
    }

    fn reconstruct_configuration(&self, manifest: &Value) -> Result<String> {
        let items: Option<Vec<String>> = manifest
            .get("workflow_items")
            .map(|items| serde_json::from_value(items.clone()))
            .transpose()?;
        let source = sources::bundle_with_dependencies(
            |path| self.blob(field(manifest, "source_revision")?, path),
            items.as_deref(),
            &serde_json::from_value::<Vec<String>>(
                manifest
                    .get("workflow_source_paths")
                    .cloned()
                    .unwrap_or(json!([])),
            )?,
            &serde_json::from_value::<Vec<crate::enrollment::SourceDependency>>(
                manifest
                    .get("workflow_dependencies")
                    .cloned()
                    .unwrap_or(json!([])),
            )?,
        )?;
        ensure!(
            field(manifest, "factory_source_path")? == TEMPLATE,
            "Unknown factory source path"
        );
        let factory = self.blob(field(manifest, "factory_source_revision")?, TEMPLATE)?;
        if manifest["schema_version"] == 2 {
            let recipe = self.recorded_enrollment(manifest)?;
            crate::enrollment::validate_factories(&[recipe], &String::from_utf8(factory.clone())?)?;
        } else {
            crate::enrollment::validate_legacy_factory(
                &String::from_utf8(factory.clone())?,
                field(manifest, "replay_factory")?,
            )?;
        }
        ensure!(
            digest(source.as_bytes()) == field(manifest, "workflow_source_sha256")?
                && digest(&factory) == field(manifest, "factory_source_sha256")?,
            "Recorded source/configuration checksums do not match immutable Git objects"
        );
        configuration_key(manifest)
    }

    pub(crate) fn dedup(
        &self,
        corpus: &Path,
        against: Option<&Path>,
        validation: &Path,
        output: &Path,
        core_history: Option<&Path>,
    ) -> Result<()> {
        let validation = read_json(validation)?;
        ensure!(
            validation["passed"] == true,
            "Publication planning requires successful replay"
        );
        let validated: BTreeSet<_> = validation["cases"]
            .as_array()
            .context("Missing validation cases")?
            .iter()
            .filter(|case| case["passed"] == true)
            .map(|case| field(case, "case_sha256").map(str::to_owned))
            .collect::<Result<_>>()?;
        let mut baseline_cases = Vec::new();
        let mut unresolved = Vec::new();
        if let Some(against) = against {
            for path in cases(&fs::canonicalize(against)?)? {
                match verify_case(&path) {
                    Ok((manifest, checksum)) => baseline_cases.push((path, manifest, checksum)),
                    Err(error) => {
                        unresolved.push(json!({"case": path, "reason": error.to_string()}))
                    }
                }
            }
        }
        let mut fresh = Vec::new();
        for path in cases(&fs::canonicalize(corpus)?)? {
            let (manifest, checksum) = verify_case(&path)?;
            ensure!(
                validated.contains(&checksum),
                "Case changed or not replay-validated: {}",
                path.display()
            );
            fresh.push((path, manifest, checksum));
        }
        let histories: Vec<_> = baseline_cases
            .iter()
            .chain(&fresh)
            .map(|(path, _, _)| path.join("history.json"))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let fingerprints =
            core_history.map(|binary| crate::fingerprints::collect(binary, &histories));
        let key = |path: &Path, manifest: &Value| -> Result<String> {
            let configuration = self
                .proven_configuration(manifest)
                .context("Source/configuration equivalence is unproven")?;
            let history = if let Some(fingerprints) = &fingerprints {
                fingerprints
                    .values
                    .get(&path.join("history.json"))
                    .context("Comparator did not report this history")?
                    .as_ref()
                    .map_err(|error| anyhow::anyhow!("{error}"))?
                    .clone()
            } else {
                field(manifest, "history_sha256")?.to_owned()
            };
            Ok(serde_json::to_string(&(configuration, history))?)
        };
        let mut representatives = BTreeMap::new();
        for (path, manifest, checksum) in baseline_cases {
            match key(&path, &manifest) {
                Ok(key) => {
                    representatives.entry(key).or_insert(
                        json!({"case": path, "case_sha256": checksum, "origin": "baseline"}),
                    );
                }
                Err(error) => unresolved.push(json!({
                    "case": path, "scope": "baseline", "reason": format!("{error:#}"),
                })),
            }
        }
        let before = fresh.len();
        let exact_groups = fresh
            .iter()
            .map(|(_, manifest, _)| field(manifest, "history_sha256"))
            .collect::<Result<BTreeSet<_>>>()?
            .len();
        let mut proven_groups = BTreeSet::new();
        let mut unproven = 0;
        let mut retained = 0;
        let mut decisions = Vec::new();
        for (path, manifest, checksum) in fresh {
            let analyzed = key(&path, &manifest);
            let (representative, mut reason) = match &analyzed {
                Ok(key) => {
                    proven_groups.insert(key.clone());
                    (
                        representatives.get(key).cloned(),
                        if core_history.is_some() {
                            "Shared Core fingerprint and proven identical source/configuration"
                        } else {
                            "Identical original history bytes and proven source/configuration"
                        }
                        .to_owned(),
                    )
                }
                Err(error) => {
                    unproven += 1;
                    let reason = format!("{error:#}");
                    unresolved.push(json!({"case": path, "scope": "fresh", "reason": reason}));
                    (None, format!("Retain: {reason}"))
                }
            };
            if representative.is_none() {
                retained += 1;
                if let Ok(key) = analyzed {
                    reason = "Retain the first validated representative of this source/configuration and history group".to_owned();
                    representatives.insert(
                        key,
                        json!({
                            "case": path, "case_sha256": checksum, "origin": "fresh",
                        }),
                    );
                }
            }
            decisions.push(json!({
                "case": path, "case_sha256": checksum,
                "decision": if representative.is_none() { "retain" } else if core_history.is_some() {
                    "structural-duplicate"
                } else { "exact-duplicate" },
                "representative": representative,
                "reason": reason,
            }));
        }
        write_json(
            output,
            &json!({
                "schema_version": 1, "decisions": decisions, "unresolved": unresolved,
                "analysis": "Immutable source/configuration equality; no Rust semantic interpreter",
                "comparator": fingerprints.as_ref().map(|fingerprints| &fingerprints.receipt),
                "grouping": {
                    "before": before, "exact_history_groups": exact_groups,
                    "proven_groups": proven_groups.len(), "unproven_cases_retained": unproven,
                    "planned_retained_cases": retained, "duplicates": before - retained,
                },
            }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn app() -> Corpus {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_owned();
        Corpus {
            recipes: crate::enrollment::discover(&root).unwrap(),
            root,
            native_build_dir: None,
        }
    }

    fn case(root: &Path, name: &str) -> PathBuf {
        let path = root.join(name);
        fs::create_dir_all(&path).unwrap();
        let history = br#"{"events":[{"eventType":"EVENT_TYPE_WORKFLOW_TASK_COMPLETED"}]}"#;
        fs::write(path.join("history.json"), history).unwrap();
        write_json(
            &path.join("manifest.json"),
            &json!({
                "schema_version": 1, "sdk": "temporalio-sdk", "run_id": "concrete",
                "environment": "local-server", "replay_factory": "timers.single",
                "history_sha256": digest(history), "workflow_source_sha256": "source",
                "factory_source_sha256": "factory",
            }),
        )
        .unwrap();
        path
    }

    #[test]
    fn corpus_pin_comes_from_trusted_commit_not_working_tree() {
        let directory = tempfile::tempdir().unwrap();
        let app = Corpus {
            root: directory.path().to_owned(),
            recipes: Vec::new(),
            native_build_dir: None,
        };
        app.git(&["init", "--quiet"]).unwrap();
        fs::create_dir(directory.path().join(".github")).unwrap();
        let pin = directory.path().join(".github/history-corpus-revision");
        fs::write(&pin, format!("{}\n", "a".repeat(40))).unwrap();
        app.git(&["add", ".github/history-corpus-revision"])
            .unwrap();
        app.git(&[
            "-c",
            "user.name=Corpus tests",
            "-c",
            "user.email=corpus@example.invalid",
            "commit",
            "--quiet",
            "-m",
            "Trusted pin",
        ])
        .unwrap();
        let trusted = app.revision("HEAD").unwrap();
        fs::write(&pin, format!("{}\n", "b".repeat(40))).unwrap();
        assert_eq!(app.approved_ref(&trusted).unwrap(), "a".repeat(40));
        assert!(app.approved_ref("HEAD").is_err());
        for invalid in ["--upload-pack=unsafe", "../private", "abc", &"0".repeat(40)] {
            assert!(commit_sha(invalid).is_err(), "accepted {invalid}");
        }
    }

    #[test]
    #[ignore = "requires historical release Git objects; run explicitly with --include-ignored"]
    fn isolated_native_cache_rejects_another_runtime_revision() {
        let mut app = app();
        let cache = tempfile::tempdir().unwrap();
        app.native_build_dir = Some(cache.path().to_owned());
        let archive = app.archive("v1.4.0", "isolated-cache-check-").unwrap();
        let configuration: toml::Value =
            toml::from_str(&fs::read_to_string(archive.join(".cargo/config.toml")).unwrap())
                .unwrap();
        assert_eq!(
            configuration["build"]["build-dir"].as_str().unwrap(),
            cache.path().join("isolated-build").to_str().unwrap()
        );
        assert_eq!(
            fs::read(archive.join("crates/sdk/src/lib.rs")).unwrap(),
            app.blob("v1.4.0", "crates/sdk/src/lib.rs").unwrap()
        );
        assert!(app.archive("HEAD", "rejected-cache-check-").is_err());
    }

    #[test]
    #[ignore = "requires historical release Git objects; run explicitly with --include-ignored"]
    fn released_sources_survive_capture_backports_byte_for_byte() {
        let app = app();
        for (tag, sdk, core) in [
            ("v1.0.0", "1.0.0", "0.9.0"),
            ("v1.2.0", "1.2.0", "0.11.0"),
            ("v1.3.0", "1.3.0", "0.12.0"),
            ("v1.4.0", "1.4.0", "0.13.0"),
        ] {
            let identity = app.identity(tag).unwrap();
            assert_eq!(identity["sdk_version"], sdk);
            assert_eq!(identity["core_version"], core);
            let baseline = [
                "TimerWf",
                "ParallelTimerWf",
                "OneActivityWorkflow",
                "UntypedActivityWorkflow",
                "OneLocalActivityWf",
                "ContinueAsNewWf",
                "ChildWf",
                "HappyParent",
            ]
            .map(str::to_owned);
            let baseline_source = sources::bundle(
                |path| app.blob(tag, path),
                Some(&baseline),
                &sources::items(&app.recipes)
                    .into_iter()
                    .map(|(_, path)| path)
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let expected = if tag == "v1.0.0" {
                "8abae2f98f50f7d3ee9e0ac231dbc3a2b550ee6bdc5c62100d20f8ef540b4fe3"
            } else {
                "791e7880e97ea3261e19b50f8b642cb2dca8810cfd2646b548355303e3a12689"
            };
            assert_eq!(digest(baseline_source.as_bytes()), expected, "{tag}");
            let area = tempfile::tempdir().unwrap();
            let mut originals = BTreeMap::new();
            for path in sources::items(&app.recipes)
                .into_iter()
                .map(|(_, path)| path)
                .chain(app.recipes.iter().map(|recipe| recipe.source_path()))
                .chain([
                    ACTIVITIES.to_owned(),
                    "crates/sdk-core/tests/common/mod.rs".to_owned(),
                    "crates/sdk-core/tests/runner.rs".to_owned(),
                ])
                .collect::<BTreeSet<_>>()
            {
                let source = app.blob(tag, &path).unwrap();
                let destination = area.path().join(&path);
                fs::create_dir_all(destination.parent().unwrap()).unwrap();
                fs::write(destination, &source).unwrap();
                originals.insert(path, source);
            }
            sources::install(
                area.path(),
                &fs::read(app.root.join(HELPER)).unwrap(),
                &app.recipes.iter().collect::<Vec<_>>(),
                &app.recipes,
            )
            .unwrap();
            for (path, original) in originals {
                if path.ends_with("/tests/runner.rs") {
                    let installed = fs::read_to_string(area.path().join(&path)).unwrap();
                    assert_eq!(
                        installed.replace(
                            "integ_dev_server_config(vec![], true)",
                            r#"integ_dev_server_config(vec!["--http-port".to_string(), "7243".to_string()], true)"#
                        ).as_bytes(),
                        original,
                        "Only the fixed HTTP argument may change in the canonical runner"
                    );
                    continue;
                }
                if path.ends_with("/common/mod.rs") {
                    let installed = fs::read_to_string(area.path().join(&path)).unwrap();
                    assert!(
                        installed.starts_with("//!"),
                        "The capture declaration must not precede the module's inner docs"
                    );
                    assert_eq!(
                        installed
                            .replacen("mod history_corpus;\n", "", 1)
                            .replacen(
                                "pub(crate) type HistoryCase = history_corpus::Case;\n",
                                "",
                                1
                            )
                            .as_bytes(),
                        original,
                    );
                    continue;
                }
                let mut actual = fs::read_to_string(area.path().join(&path)).unwrap();
                for recipe in app
                    .recipes
                    .iter()
                    .filter(|recipe| path == recipe.source_path())
                {
                    let start = actual.find(&format!("async fn {}(", recipe.test)).unwrap();
                    let end = actual[start..].find("\n}\n").unwrap() + start;
                    let mut body = actual[start..end].to_owned();
                    let (edits, hook) = sources::plumbing(recipe);
                    if !hook.is_empty() {
                        assert_eq!(body.matches(&hook).count(), 1);
                        body = body.replace(&hook, "");
                    }
                    body = body.replacen(&sources::declaration_statement(recipe), "", 1);
                    for (from, to) in edits.into_iter().rev() {
                        assert_eq!(body.matches(&to).count(), 1);
                        body = body.replacen(&to, &from, 1);
                    }
                    actual = format!("{}{body}{}", &actual[..start], &actual[end..]);
                }
                assert_eq!(actual.as_bytes(), original, "{tag}:{path}");
            }
        }
    }

    #[test]
    fn source_bundle_preserves_workflow_items_and_activity_dependencies() {
        let app = app();
        let items = sources::items(&app.recipes);
        let names: Vec<_> = items.iter().map(|(name, _)| (*name).to_owned()).collect();
        let dependencies = sources::dependencies(&app.recipes).unwrap();
        let bundle = sources::bundle_with_dependencies(
            |path| Ok(fs::read(app.root.join(path))?),
            Some(&names),
            &items
                .iter()
                .map(|(_, path)| path.clone())
                .collect::<Vec<_>>(),
            &dependencies,
        )
        .unwrap();
        for (name, path) in items {
            let source = fs::read_to_string(app.root.join(path)).unwrap();
            for part in sources::workflow_parts(&source, &name).unwrap() {
                assert!(bundle.contains(part), "{name}");
            }
            assert!(sources::workflow_parts(&format!("{source}{source}"), &name).is_err());
        }
        for dependency in dependencies {
            let source = fs::read_to_string(app.root.join(&dependency.path)).unwrap();
            for item in sources::named_items(&source, &dependency.name, dependency.scope.as_deref())
                .unwrap()
            {
                assert!(
                    bundle.contains(item),
                    "Original supporting item/impl changed: {}",
                    dependency.name
                );
            }
        }
        assert!(bundle.contains(&fs::read_to_string(app.root.join(ACTIVITIES)).unwrap()));
    }

    #[test]
    fn checksums_and_concrete_ids_fail_closed() {
        let area = tempfile::tempdir().unwrap();
        let path = case(area.path(), "case");
        let mut manifest = read_json(&path.join("manifest.json")).unwrap();
        manifest["run_id"] = json!("");
        write_json(&path.join("manifest.json"), &manifest).unwrap();
        assert!(
            verify_case(&path)
                .unwrap_err()
                .to_string()
                .contains("run ID")
        );
        manifest["run_id"] = json!("concrete");
        write_json(&path.join("manifest.json"), &manifest).unwrap();
        fs::write(path.join("history.json"), b"tampered").unwrap();
        assert!(
            verify_case(&path)
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );
    }

    #[test]
    fn source_reconstruction_rechecks_hashes_and_enrollment_after_a_success() {
        let app = app();
        let revision = app.revision("HEAD").unwrap();
        let recipe = app
            .recipes
            .iter()
            .find(|recipe| recipe.id == "timers.single")
            .unwrap();
        let paths = vec![sources::TIMERS.to_owned(), ACTIVITIES.to_owned()];
        let items = vec!["TimerWf".to_owned()];
        let source = sources::bundle_with_dependencies(
            |path| app.blob(&revision, path),
            Some(&items),
            &paths,
            &[],
        )
        .unwrap();
        let mut manifest = json!({
            "schema_version":2,"sdk":"temporalio-sdk","environment":"local-server",
            "source_revision":revision,"workflow_items":items,"workflow_source_paths":paths,
            "workflow_source_sha256":digest(source.as_bytes()),
            "factory_source_revision":revision,"factory_source_path":TEMPLATE,
            "factory_source_sha256":digest(&app.blob(&revision,TEMPLATE).unwrap()),
            "enrollment_source_path":sources::TIMERS,"enrollment_test_id":recipe.test_id(),
            "enrollment_sha256":digest(recipe.declaration.as_bytes()),
            "replay_factory":recipe.id,
        });
        let expected = configuration_key(&manifest).unwrap();
        assert_eq!(app.proven_configuration(&manifest).unwrap(), expected);
        manifest["workflow_source_sha256"] = json!("changed");
        assert!(
            app.proven_configuration(&manifest)
                .unwrap_err()
                .to_string()
                .contains("checksums")
        );
        manifest["workflow_source_sha256"] = json!(digest(source.as_bytes()));
        manifest["enrollment_sha256"] = json!("changed");
        assert!(
            app.proven_configuration(&manifest)
                .unwrap_err()
                .to_string()
                .contains("enrollment identity/checksum")
        );
    }

    #[test]
    fn publication_requires_validation_and_preserves_fresh_bytes() {
        let area = tempfile::tempdir().unwrap();
        let fresh = case(area.path(), "fresh");
        let baseline = case(area.path(), "baseline");
        let (_, checksum) = verify_case(&fresh).unwrap();
        let receipt = area.path().join("validation.json");
        write_json(
            &receipt,
            &json!({
                "passed": true, "cases": [{"passed": true, "case_sha256": checksum}],
            }),
        )
        .unwrap();
        let output = area.path().join("plan.json");
        let before = fs::read(fresh.join("history.json")).unwrap();
        app()
            .dedup(&fresh, Some(&baseline), &receipt, &output, None)
            .unwrap();
        assert_eq!(
            read_json(&output).unwrap()["decisions"][0]["decision"],
            "retain"
        );
        fs::write(baseline.join("history.json"), b"invalid-baseline").unwrap();
        app()
            .dedup(&fresh, Some(&baseline), &receipt, &output, None)
            .unwrap();
        let plan = read_json(&output).unwrap();
        assert_eq!(plan["decisions"][0]["decision"], "retain");
        assert_eq!(plan["unresolved"].as_array().unwrap().len(), 2);
        assert!(
            plan["unresolved"]
                .as_array()
                .unwrap()
                .iter()
                .any(|case| { case["reason"].as_str().unwrap().contains("checksum") })
        );
        assert_eq!(fs::read(fresh.join("history.json")).unwrap(), before);
        let mut manifest = read_json(&fresh.join("manifest.json")).unwrap();
        manifest["closed"] = json!(true);
        write_json(&fresh.join("manifest.json"), &manifest).unwrap();
        assert!(app().dedup(&fresh, None, &receipt, &output, None).is_err());
    }

    #[test]
    fn unknown_source_layout_and_incomplete_staging_are_not_cases() {
        assert!(sources::item("struct Renamed;", "TimerWf").is_err());
        let area = tempfile::tempdir().unwrap();
        case(area.path(), ".staging-incomplete");
        assert!(cases(area.path()).is_err());
    }
}
