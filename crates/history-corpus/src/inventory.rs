use crate::enrollment::Recipe;
use anyhow::{Context, Result, ensure};
use proc_macro2::Span;
use quote::ToTokens;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    path::{Path, PathBuf},
    process::Command,
};
use syn::{
    spanned::Spanned,
    visit::{self, Visit},
};

#[derive(Clone)]
struct Site {
    name: String,
    line: usize,
    qualified: bool,
}

struct Function {
    path: String,
    package: String,
    target: String,
    id: String,
    file: String,
    line: usize,
    end_line: usize,
    test: bool,
    ignored: bool,
    cases: Vec<Value>,
    attributes: Vec<String>,
    calls: Vec<Site>,
    workflows: BTreeSet<String>,
}

#[derive(Default)]
struct Calls {
    sites: Vec<Site>,
    workflows: BTreeSet<String>,
}

impl<'ast> Visit<'ast> for Calls {
    fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
        if let syn::Expr::Path(path) = node.func.as_ref() {
            self.sites.push(Site {
                name: path
                    .path
                    .segments
                    .iter()
                    .map(|segment| segment.ident.to_string())
                    .collect::<Vec<_>>()
                    .join("::"),
                line: node.span().start().line,
                qualified: true,
            });
        }
        for argument in &node.args {
            if let syn::Expr::Path(path) = argument {
                self.sites.push(Site {
                    name: path
                        .path
                        .segments
                        .iter()
                        .map(|segment| segment.ident.to_string())
                        .collect::<Vec<_>>()
                        .join("::"),
                    line: path.span().start().line,
                    qualified: true,
                });
            }
        }
        visit::visit_expr_call(self, node);
    }

    fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
        let name = node.method.to_string();
        if name.starts_with("register_workflow") {
            if let Some(arguments) = &node.turbofish {
                for argument in &arguments.args {
                    if let syn::GenericArgument::Type(ty) = argument {
                        self.workflows.insert(ty.to_token_stream().to_string());
                    }
                }
            }
        }
        self.sites.push(Site {
            name,
            line: node.span().start().line,
            qualified: false,
        });
        for argument in &node.args {
            if let syn::Expr::Path(path) = argument {
                self.sites.push(Site {
                    name: path
                        .path
                        .segments
                        .iter()
                        .map(|segment| segment.ident.to_string())
                        .collect::<Vec<_>>()
                        .join("::"),
                    line: path.span().start().line,
                    qualified: true,
                });
            }
        }
        visit::visit_expr_method_call(self, node);
    }
}

struct Collector<'a> {
    file: &'a str,
    package: &'a str,
    target: &'a str,
    namespace: Vec<String>,
    functions: &'a mut Vec<Function>,
    workflow_types: &'a mut Vec<Value>,
}

fn attr_name(attribute: &syn::Attribute) -> String {
    attribute
        .path()
        .segments
        .last()
        .map(|segment| segment.ident.to_string())
        .unwrap_or_default()
}

impl Collector<'_> {
    fn function(
        &mut self,
        attributes: &[syn::Attribute],
        signature: &syn::Signature,
        block: &syn::Block,
        span: Span,
    ) {
        let test = attributes.iter().any(|attribute| {
            matches!(
                attr_name(attribute).as_str(),
                "test" | "rstest" | "test_case" | "test_matrix"
            )
        });
        let mut calls = Calls::default();
        calls.visit_block(block);
        let mut namespace = self.namespace.clone();
        namespace.push(signature.ident.to_string());
        let cases = attributes.iter().filter(|attribute| {
            matches!(attr_name(attribute).as_str(), "case" | "test_case")
                || attribute.path().segments.first().is_some_and(|segment| segment.ident == "case")
        }).enumerate().map(|(index, attribute)| {
            let suffix = attribute.path().segments.iter().skip(1)
                .map(|segment| segment.ident.to_string()).collect::<Vec<_>>().join("::");
            json!({
                "ordinal": index + 1,
                "source_label": if suffix.is_empty() { format!("case_{}", index + 1) } else { suffix },
                "source_line": attribute.span().start().line,
            })
        }).collect();
        self.functions.push(Function {
            path: namespace.join("::"),
            package: self.package.to_owned(),
            target: self.target.to_owned(),
            id: namespace.join("::"),
            file: self.file.to_owned(),
            line: span.start().line,
            end_line: span.end().line,
            test,
            ignored: attributes
                .iter()
                .any(|attribute| attr_name(attribute) == "ignore"),
            cases,
            attributes: attributes
                .iter()
                .filter(|attribute| {
                    matches!(
                        attr_name(attribute).as_str(),
                        "cfg" | "ignore" | "cloud_test_exclusion"
                    )
                })
                .map(|attribute| attribute.to_token_stream().to_string())
                .collect(),
            calls: calls.sites,
            workflows: calls.workflows,
        });
    }
}

impl<'ast> Visit<'ast> for Collector<'_> {
    fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
        if let Some((_, items)) = &node.content {
            self.namespace.push(node.ident.to_string());
            for item in items {
                self.visit_item(item);
            }
            self.namespace.pop();
        }
    }

    fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
        self.function(&node.attrs, &node.sig, &node.block, node.span());
        self.namespace.push(node.sig.ident.to_string());
        self.visit_block(&node.block);
        self.namespace.pop();
    }

    fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
        let owner = if let syn::Type::Path(path) = node.self_ty.as_ref() {
            path.path
                .segments
                .last()
                .map(|segment| segment.ident.to_string())
                .unwrap_or_default()
        } else {
            node.self_ty.to_token_stream().to_string()
        };
        self.namespace.push(owner);
        for item in &node.items {
            if let syn::ImplItem::Fn(method) = item {
                self.function(&method.attrs, &method.sig, &method.block, method.span());
                self.namespace.push(method.sig.ident.to_string());
                self.visit_block(&method.block);
                self.namespace.pop();
            }
        }
        self.namespace.pop();
    }

    fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
        if node
            .attrs
            .iter()
            .any(|attribute| attr_name(attribute) == "workflow")
        {
            self.workflow_types.push(json!({
                "name": node.ident.to_string(), "file": self.file,
                "line": node.span().start().line,
                "default": node.attrs.iter().any(|attribute| {
                    attr_name(attribute) == "derive" && attribute.to_token_stream().to_string().contains("Default")
                }),
                "fields": node.fields.iter().enumerate().map(|(index, field)| json!({
                    "name": field.ident.as_ref().map_or_else(|| index.to_string(), ToString::to_string),
                    "type": field.ty.to_token_stream().to_string(),
                })).collect::<Vec<_>>(),
            }));
        }
    }
}

fn rust_files(directory: &Path, output: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        if matches!(
            name.to_str(),
            Some(
                "target"
                    | "build"
                    | ".git"
                    | "fixtures"
                    | "activities_trybuild"
                    | "fsm_trybuild"
                    | "workflows_trybuild"
            )
        ) {
            continue;
        }
        if entry.file_type()?.is_dir() {
            rust_files(&entry.path(), output)?;
        } else if entry
            .path()
            .extension()
            .is_some_and(|extension| extension == "rs")
        {
            output.push(entry.path());
        }
    }
    Ok(())
}

fn identity(root: &Path, file: &Path) -> Result<(String, String, Vec<String>)> {
    let mut directory = file.parent().context("Source has no directory")?;
    while !directory.join("Cargo.toml").is_file() {
        directory = directory
            .parent()
            .context("Source has no package manifest")?;
    }
    let manifest: toml::Value = toml::from_str(&fs::read_to_string(directory.join("Cargo.toml"))?)?;
    let package = manifest["package"]["name"]
        .as_str()
        .context("Missing package name")?
        .to_owned();
    let relative = file.strip_prefix(directory)?;
    let components: Vec<_> = relative
        .iter()
        .map(|part| part.to_string_lossy().into_owned())
        .collect();
    let stem = file.file_stem().unwrap().to_string_lossy().into_owned();
    let (target, namespace) = if components.first().is_some_and(|part| part == "tests") {
        if components.len() == 2 {
            let target = manifest
                .get("test")
                .and_then(toml::Value::as_array)
                .into_iter()
                .flatten()
                .find(|target| {
                    target.get("path").and_then(toml::Value::as_str) == relative.to_str()
                })
                .and_then(|target| target.get("name"))
                .and_then(toml::Value::as_str)
                .unwrap_or(if stem == "main" { "integ_tests" } else { &stem })
                .to_owned();
            (target, Vec::new())
        } else {
            let mut namespace = components[1..components.len() - 1].to_vec();
            if stem != "mod" {
                namespace.push(stem);
            }
            let target = if namespace.first().is_some_and(|part| part == "heavy_tests") {
                "heavy_tests"
            } else if namespace
                .first()
                .is_some_and(|part| part == "cloud_namespace")
            {
                "integ_runner"
            } else {
                "integ_tests"
            };
            (target.to_owned(), namespace)
        }
    } else {
        let mut namespace = components
            .iter()
            .skip(1)
            .take(components.len().saturating_sub(2))
            .cloned()
            .collect::<Vec<_>>();
        if !matches!(stem.as_str(), "lib" | "mod" | "main") {
            namespace.push(stem);
        }
        (format!("unit:{package}"), namespace)
    };
    ensure!(
        file.starts_with(root),
        "Inventory source is outside the SDK repository"
    );
    Ok((package, target, namespace))
}

const ROOT_METHODS: &[&str] = &[
    "submit_workflow",
    "submit_wf",
    "start_workflow",
    "start_wf",
    "start_wf_with_id",
    "start_with_worker",
    "signal_with_start_workflow",
    "execute_update_with_start_workflow",
    "start_update_with_start_workflow",
    "reset_workflow_execution",
    "create_schedule",
    "create_workflow",
    "execute_workflow",
    "update_with_start_workflow",
];
const LIVE_HELPERS: &[&str] = &[
    "get_integ_client",
    "get_integ_connection",
    "get_cloud_client",
    "get_cloud_or_local_client",
    "init_core_and_create_wf",
    "new_cloud_or_local",
    "start_local",
    "start_cli",
];
fn local_name(path: &str) -> &str {
    path.rsplit("::").next().unwrap_or(path)
}

fn reviewed_nonproducer(function: &Function) -> Option<&'static str> {
    let name = local_name(&function.id);
    if function.file == "crates/sdk/src/workflow_future.rs"
        && name == "jobless_activations_do_not_drive_clock_conditions"
    {
        return Some(
            "Runs the SDK's in-process start_workflow future with literal namespace/task-queue/run IDs and an unbounded activation channel; InitializeWorkflow, QueryWorkflow and SignalWorkflow activations are fabricated locally, not obtained from a server. No server history exists to export.",
        );
    }
    if function.file.ends_with("/standalone_activity_tests.rs") {
        return Some(
            "This module starts standalone Activities, not Workflow executions; activity run IDs are not workflow histories",
        );
    }
    if function.file.ends_with("/client_tests.rs") {
        return match name {
            "can_use_retry_client" => {
                Some("Only ListNamespaces RPCs are issued; no Workflow start")
            }
            "can_use_retry_raw_client"
            | "per_call_timeout_respected_whole_client"
            | "per_call_timeout_respected_one_call" => {
                Some("Only DescribeNamespace RPC behavior is exercised; no Workflow start")
            }
            "calls_get_system_info" => Some("GetSystemInfo/capabilities only; no Workflow start"),
            "cloud_ops_test" => Some(
                "Cloud Operations GetNamespace control-plane call; no Workflow execution and credentials remain out of scope",
            ),
            _ => None,
        };
    }
    if function.file.ends_with("/visibility_tests.rs")
        && matches!(
            name,
            "client_create_namespace" | "client_describe_namespace"
        )
    {
        return Some("Namespace management only; no Workflow execution is created");
    }
    if function.file.ends_with("/worker_tests.rs") && name == "test_default_build_id" {
        return Some("Checks constructed WorkerOptions/build ID; no server Workflow execution");
    }
    if function.file.ends_with("/ephemeral_server_tests.rs")
        && name != "test_workflow_environment_local"
    {
        return Some("Server startup/shutdown/port reuse only; no Workflow start");
    }
    None
}

fn reachable(
    start: usize,
    functions: &[Function],
    index: &BTreeMap<String, Vec<usize>>,
) -> Vec<usize> {
    let mut visited = BTreeSet::new();
    let mut pending = VecDeque::from([(start, 0)]);
    while let Some((next, depth)) = pending.pop_front() {
        if !visited.insert(next) || depth >= 12 {
            continue;
        }
        let function = &functions[next];
        for call in &function.calls {
            if !call.qualified {
                continue;
            }
            if matches!(local_name(&call.name), "new" | "default" | "from" | "clone")
                && !call.name.contains("::")
            {
                continue;
            }
            if let Some(candidates) = index.get(local_name(&call.name)) {
                let mut candidates: Vec<_> = candidates
                    .iter()
                    .copied()
                    .filter(|candidate| {
                        let candidate = &functions[*candidate];
                        candidate.package == function.package
                            && !candidate.test
                            && (!call.name.contains("::") || candidate.path.ends_with(&call.name))
                    })
                    .collect();
                if candidates.len() > 1 {
                    let same_file: Vec<_> = candidates
                        .iter()
                        .copied()
                        .filter(|candidate| functions[*candidate].file == function.file)
                        .collect();
                    if !same_file.is_empty() {
                        candidates = same_file;
                    }
                }
                if candidates.len() <= 8 {
                    pending.extend(
                        candidates
                            .into_iter()
                            .map(|candidate| (candidate, depth + 1)),
                    );
                }
            }
        }
    }
    visited.into_iter().collect()
}

fn receipts(directory: &Path, output: &mut Vec<Value>) -> Result<()> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            receipts(&entry.path(), output)?;
        } else if entry.file_name() == "manifest.json" {
            let path = entry.path();
            let value: Value = serde_json::from_slice(&fs::read(&path)?)?;
            output.push(json!({
                "test_id": value["test_id"], "replay_factory": value["replay_factory"],
                "sdk_version": value["sdk_version"], "source_revision": value["source_revision"],
                "manifest": path, "run_id": value["run_id"], "workflow_type": value["workflow_type"],
            }));
        }
    }
    Ok(())
}

pub(crate) fn run(
    root: &Path,
    output: &Path,
    harness_list: Option<&Path>,
    receipt_roots: &[PathBuf],
    source_revision: Option<&str>,
    recipes: &[Recipe],
) -> Result<()> {
    let mut files = Vec::new();
    ensure!(
        root.join("crates").is_dir(),
        "Inventory requires an SDK source tree"
    );
    let source_roots: Vec<_> = ["crates", "contrib"]
        .into_iter()
        .filter(|directory| root.join(directory).is_dir())
        .collect();
    for directory in &source_roots {
        rust_files(&root.join(directory), &mut files)?;
    }
    files.sort();
    let mut functions = Vec::new();
    let mut workflow_types = Vec::new();
    let mut warnings = Vec::new();
    for file in files {
        let relative = file.strip_prefix(root)?.to_string_lossy().into_owned();
        let parsed = syn::parse_file(&fs::read_to_string(&file)?);
        let ast = match parsed {
            Ok(ast) => ast,
            Err(error) => {
                warnings.push(json!({"source": relative, "error": error.to_string()}));
                continue;
            }
        };
        let Ok((package, target, namespace)) = identity(root, &file) else {
            continue;
        };
        Collector {
            file: &relative,
            package: &package,
            target: &target,
            namespace,
            functions: &mut functions,
            workflow_types: &mut workflow_types,
        }
        .visit_file(&ast);
    }
    let mut index: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (offset, function) in functions.iter().enumerate() {
        index
            .entry(local_name(&function.path).to_owned())
            .or_default()
            .push(offset);
    }
    let listed: Vec<String> = harness_list
        .map(fs::read_to_string)
        .transpose()?
        .unwrap_or_default()
        .lines()
        .filter_map(|line| line.strip_suffix(": test").map(str::to_owned))
        .collect();
    let mut captured = Vec::new();
    for directory in receipt_roots {
        receipts(directory, &mut captured)?;
    }
    let mut rows = Vec::new();
    let mut matched = BTreeSet::new();
    for (offset, function) in functions
        .iter()
        .enumerate()
        .filter(|(_, function)| function.test)
    {
        let reached = reachable(offset, &functions, &index);
        let mut evidence = Vec::new();
        let mut live = false;
        let mut synthetic = false;
        let mut core = false;
        let mut starts = false;
        let mut cloud = function.target == "cloud_tests";
        let mut time_skipping = false;
        let mut registered = BTreeSet::new();
        let mut harness_defaults = BTreeSet::new();
        let mut configuration = BTreeSet::new();
        for reached in reached {
            let reached = &functions[reached];
            if reached.file.ends_with("/tests/common/mod.rs") {
                harness_defaults.extend(reached.workflows.iter().cloned());
            } else {
                registered.extend(reached.workflows.iter().cloned());
            }
            for call in &reached.calls {
                let name = local_name(&call.name);
                let root = ROOT_METHODS.contains(&name);
                let connector =
                    LIVE_HELPERS.contains(&name) || call.name.contains("CoreWfStarter::new");
                let fake = [
                    "MockPollCfg",
                    "TestHistoryBuilder",
                    "canned_histories",
                    "build_fake",
                    "mock_worker",
                    "init_core_replay",
                ]
                .iter()
                .any(|marker| call.name.contains(marker));
                live |= connector;
                starts |= root;
                synthetic |= fake;
                core |= matches!(
                    name,
                    "poll_workflow_activation"
                        | "complete_workflow_activation"
                        | "complete_execution"
                        | "init_core_and_create_wf"
                );
                cloud |= name.contains("cloud_client") || name == "new_cloud_or_local";
                time_skipping |=
                    name.contains("time_skipping") || call.name.contains("TestServerConfig");
                if root
                    || connector
                    || fake
                    || matches!(
                        name,
                        "poll_workflow_activation" | "complete_workflow_activation"
                    )
                {
                    evidence.push(json!({
                        "call": call.name, "source": reached.file, "line": call.line,
                        "via": reached.id, "direct": reached.path == function.path && reached.file == function.file,
                    }));
                }
                if [
                    "converter",
                    "codec",
                    "interceptor",
                    "plugin",
                    "factory",
                    "tuner",
                    "deployment",
                    "cache",
                ]
                .iter()
                .any(|marker| name.contains(marker))
                {
                    configuration.insert(format!("{}:{}:{name}", reached.file, call.line));
                }
            }
        }
        let language = !registered.is_empty();
        let declared_no_server = function
            .attributes
            .iter()
            .any(|attribute| attribute.contains("DoesNotUseServer"));
        let reviewed = reviewed_nonproducer(function);
        let category = if reviewed.is_some() {
            "reviewed-non-workflow-producer"
        } else if declared_no_server || (synthetic && !live && !starts) {
            "synthetic-or-mocked"
        } else if core && !language && (live || starts) {
            "core-only-manual-real-server-candidate"
        } else if core && language && (live || starts) {
            "mixed-core-and-language-real-server-candidate"
        } else if language && (live || starts) {
            "language-real-server-candidate"
        } else if starts {
            "client-or-indirect-real-server-candidate"
        } else if synthetic {
            "synthetic-or-mocked"
        } else if live {
            "real-server-setup-without-observed-root"
        } else {
            "no-history-root-evidence"
        };
        let recipe = recipes
            .iter()
            .find(|recipe| function.id == recipe.test_id());
        let heavy = function.target == "heavy_tests" || function.file.contains("/heavy_tests/");
        let (status, blocker) = if recipe.is_some() {
            (
                "export-enabled",
                format!(
                    "Explicit committed factory {}",
                    recipe.map_or("requires source review", |recipe| recipe.id.as_str())
                ),
            )
        } else if let Some(reason) = reviewed {
            ("accounted-no-workflow-history", reason.to_owned())
        } else if heavy {
            ("excluded-scope", "Heavy/load harness is source-inventoried only; agents must not execute heavy_tests".to_owned())
        } else if time_skipping {
            (
                "excluded-scope",
                "Uses time-skipping/test-server setup; real local-server capture required"
                    .to_owned(),
            )
        } else if cloud {
            ("blocked-local-target-proof", "Cloud-capable setup is not an approved exclusion: prove and preserve this test's local-only target configuration before capture".to_owned())
        } else if category == "core-only-manual-real-server-candidate" {
            ("excluded-core-scope", "Original approved corpus scope is Rust language workflow implementations, not manual Core activation/command drivers".to_owned())
        } else if category == "synthetic-or-mocked" {
            ("excluded-synthetic", "Source uses synthetic/canned histories or mock pollers; not a passing real-server capture".to_owned())
        } else if language || starts {
            (
                "blocked-factory-or-root-accounting",
                format!(
                    "No committed export factory/root accounting for registered types [{}]; specific configuration and root evidence attached",
                    registered.iter().cloned().collect::<Vec<_>>().join(", ")
                ),
            )
        } else {
            ("source-reviewed-no-root-found", "No root-producing API found in the bounded local helper graph; source-only result, not an execution proof".to_owned())
        };
        let instances: Vec<_> = if function.target == "integ_tests" {
            listed
                .iter()
                .filter(|id| *id == &function.id || id.starts_with(&format!("{}::", function.id)))
                .map(|id| {
                    matched.insert(id.clone());
                    json!({"test_id": id, "discovery": "compiled-harness-list"})
                })
                .collect()
        } else {
            Vec::new()
        };
        let evidence_receipts: Vec<_> = captured
            .iter()
            .filter(|receipt| {
                receipt["test_id"].as_str().is_some_and(|id| {
                    id == function.id
                        || id
                            .strip_prefix("integ_tests::")
                            .is_some_and(|id| id == function.id)
                })
            })
            .collect();
        let type_evidence: Vec<_> = workflow_types
            .iter()
            .filter(|ty| {
                ty["name"].as_str().is_some_and(|name| {
                    registered.iter().any(|registered| {
                        registered == name || registered.ends_with(&format!(":: {name}"))
                    })
                })
            })
            .collect();
        let mut blockers = Vec::new();
        if recipe.is_none() && (language || starts || live) {
            if evidence
                .iter()
                .any(|site| site["call"] == "create_schedule")
            {
                blockers.push(json!({"kind": "indirect-schedule-roots", "detail": "Schedule-created executions require execution discovery and the original workflow/configuration factory"}));
            }
            if !configuration.is_empty() {
                blockers.push(json!({"kind": "configuration", "detail": "Original converter/codec/interceptor/plugin/factory/worker settings must be reproduced; default-only replay is not assumed", "source_sites": configuration}));
            }
            for ty in &type_evidence {
                if ty["fields"]
                    .as_array()
                    .is_some_and(|fields| !fields.is_empty())
                {
                    blockers.push(json!({"kind": "workflow-state", "workflow": ty["name"], "source": ty["file"], "line": ty["line"], "fields": ty["fields"], "detail": "Original state construction and external synchronization require a reproducible committed factory"}));
                }
            }
            blockers.push(json!({"kind": "missing-export-factory", "workflows": registered, "detail": "No committed export call/factory for this exact source definition; root and configuration evidence is attached"}));
        }
        rows.push(json!({
            "package": function.package, "target": function.target,
            "definition_id": function.id, "source_revision_test_id": format!("{}:{}", function.file, function.id),
            "source": {"path": function.file, "line": function.line, "end_line": function.end_line},
            "classification": category, "status": status, "reason": blocker,
            "ignored": function.ignored, "attributes": function.attributes,
            "source_parameter_cases": function.cases,
            "listed_instances": instances,
            "registered_workflows": registered, "workflow_type_evidence": type_evidence,
            "harness_default_workflows": harness_defaults,
            "configuration_evidence": configuration, "blockers": blockers,
            "root_evidence": evidence, "capture_receipts": evidence_receipts,
            "direct_api_calls": function.calls.iter().map(|call| json!({
                "call": call.name, "source": function.file, "line": call.line,
            })).collect::<Vec<_>>(),
            "export_factory": recipe.map(|recipe| recipe.id.as_str()),
        }));
    }
    for id in listed.iter().filter(|id| !matched.contains(*id)) {
        rows.push(json!({
            "package": "temporalio-sdk-core", "target": "integ_tests", "definition_id": id,
            "source": {"path": "crates/sdk-core/tests/main.rs", "line": 1},
            "classification": "generated-or-unmapped-listed-test",
            "status": "blocked-source-mapping",
            "reason": "Compiled test ID has no source AST definition match; generated/module alias mapping requires review",
            "listed_instances": [{"test_id": id, "discovery": "compiled-harness-list"}],
        }));
    }
    let mut summary = BTreeMap::<String, usize>::new();
    for row in &rows {
        *summary
            .entry(row["classification"].as_str().unwrap().to_owned())
            .or_default() += 1;
    }
    let revision = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(["rev-parse", "HEAD"])
        .output()?;
    ensure!(
        revision.status.success(),
        "Cannot identify inventory revision"
    );
    let instances: Vec<_> = rows.iter().flat_map(|row| {
        row["listed_instances"].as_array().into_iter().flatten().map(|instance| {
            json!({
                "test_id": instance["test_id"], "definition_id": row["definition_id"],
                "target": row["target"], "source": row["source"],
                "classification": row["classification"], "status": row["status"],
                "reason": row["reason"], "blockers": row["blockers"],
                "export_factory": row["export_factory"], "capture_receipts": row["capture_receipts"],
                "root_evidence": row["root_evidence"], "configuration_evidence": row["configuration_evidence"],
                "discovery": "compiled-harness-list",
            })
        })
    }).collect();
    let revision = String::from_utf8(revision.stdout)?;
    let inventory = json!({
        "schema_version": 1, "source_revision": source_revision.unwrap_or(revision.trim()),
        "discovery": {
            "source_roots": source_roots,
            "method": "Rust AST plus bounded named local-helper call graph; conservative source candidates are not execution proof",
            "max_helper_depth": 12, "harness_list": harness_list,
            "listed_instance_count": listed.len(), "matched_listed_instances": matched.len(),
            "skipped_directories": ["target", "build", ".git", "fixtures", "*_trybuild"],
            "parameter_values": "Names/ordinals and source references only; argument values are not copied",
        },
        "summary": summary, "test_definition_rows": rows.len(),
        "parse_warnings": warnings, "tests": rows, "instances": instances,
    });
    if let Some(parent) = output.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(output, serde_json::to_vec_pretty(&inventory)?)?;
    println!(
        "Inventory: {} rows, {} listed test instances; {}",
        inventory["test_definition_rows"],
        listed.len(),
        output.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect(source: &str) -> Vec<Function> {
        let mut functions = Vec::new();
        let mut workflows = Vec::new();
        Collector {
            file: "crates/sdk-core/tests/integ_tests/example.rs",
            package: "temporalio-sdk-core",
            target: "integ_tests",
            namespace: vec!["integ_tests".to_owned(), "example".to_owned()],
            functions: &mut functions,
            workflow_types: &mut workflows,
        }
        .visit_file(&syn::parse_file(source).unwrap());
        functions
    }

    #[test]
    fn discovers_parameterized_tests_and_indirect_setup_with_source_locations() {
        let functions = collect(
            r#"
            async fn setup() { CoreWfStarter::new("test"); }
            #[rstest]
            #[case::first(1)]
            #[case::second(2)]
            #[tokio::test]
            async fn producer(#[case] value: usize) { setup().await; }
        "#,
        );
        let producer = functions.iter().position(|function| function.test).unwrap();
        assert_eq!(functions[producer].id, "integ_tests::example::producer");
        assert_eq!(functions[producer].cases.len(), 2);
        let index = BTreeMap::from([("setup".to_owned(), vec![0])]);
        let reached = reachable(producer, &functions, &index);
        assert!(reached.iter().any(|index| {
            functions[*index]
                .calls
                .iter()
                .any(|site| site.name == "CoreWfStarter::new" && site.line > 0)
        }));
    }

    #[test]
    fn ambiguous_receiver_methods_do_not_import_an_unrelated_live_harness() {
        let functions = collect(
            r#"
            struct Live;
            impl Live { async fn worker(&self) { CoreWfStarter::new("live"); } }
            #[tokio::test]
            async fn synthetic() { mock_worker().worker().await; }
        "#,
        );
        let test = functions.iter().position(|function| function.test).unwrap();
        let index = BTreeMap::from([("worker".to_owned(), vec![0])]);
        assert_eq!(reachable(test, &functions, &index), vec![test]);
    }
}
