use anyhow::{Context, Result, bail, ensure};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};
use syn::{spanned::Spanned, visit::Visit};

pub(crate) const DIRECTORY: &str = "crates/sdk-core/tests/integ_tests/workflow_tests";
pub(crate) const TIMERS: &str = "crates/sdk-core/tests/integ_tests/workflow_tests/timers.rs";
pub(crate) const ACTIVITIES: &str = "crates/sdk-core/tests/common/activity_functions.rs";
pub(crate) const HELPER: &str = "crates/sdk-core/tests/common/history_corpus.rs";
pub(crate) const TEMPLATE: &str = "etc/history-corpus/replay.rs";

pub(crate) fn normalize_cargo_aliases(source: &str) -> Result<String> {
    let mut configuration: toml::Value = toml::from_str(source)?;
    let mut changed = false;
    if let Some(aliases) = configuration
        .get_mut("alias")
        .and_then(toml::Value::as_table_mut)
    {
        for (name, value) in aliases {
            if let Some(arguments) = value.as_array() {
                let arguments = arguments
                    .iter()
                    .map(|value| {
                        let argument = value.as_str().context("Non-string Cargo alias argument")?;
                        ensure!(
                            !argument.is_empty()
                                && !argument
                                    .chars()
                                    .any(|c| c.is_whitespace() || matches!(c, '"' | '\'' | '\\')),
                            "Cargo alias {name} needs explicit quoting review"
                        );
                        Ok(argument)
                    })
                    .collect::<Result<Vec<_>>>()?;
                *value = toml::Value::String(arguments.join(" "));
                changed = true;
            }
        }
    }
    Ok(if changed {
        toml::to_string(&configuration)?
    } else {
        source.to_owned()
    })
}

use crate::enrollment::SourceDependency;
pub(crate) use crate::enrollment::{Capture, Recipe};

pub(crate) fn dependencies(recipes: &[Recipe]) -> Result<Vec<SourceDependency>> {
    let mut items = BTreeMap::new();
    for dependency in recipes
        .iter()
        .flat_map(|recipe| &recipe.source_dependencies)
    {
        dependency.validate()?;
        if let Some(previous) = items.insert(dependency.name.clone(), dependency.clone()) {
            ensure!(
                previous == *dependency,
                "Ambiguous named original dependency {}",
                dependency.name
            );
        }
    }
    Ok(items.into_values().collect())
}

pub(crate) fn bundle_with_dependencies(
    mut read: impl FnMut(&str) -> Result<Vec<u8>>,
    selection: Option<&[String]>,
    paths: &[String],
    dependencies: &[SourceDependency],
) -> Result<String> {
    let mut source = bundle(&mut read, selection, paths)?;
    let mut names = BTreeSet::new();
    for dependency in dependencies {
        dependency.validate()?;
        ensure!(
            names.insert(&dependency.name)
                && !selection.is_some_and(|items| items.contains(&dependency.name)),
            "Duplicate supporting dependency"
        );
        let original = String::from_utf8(read(&dependency.path)?)?;
        let items = named_items_with_presence(
            &original,
            &dependency.name,
            dependency.scope.as_deref(),
            dependency.if_present,
        )?;
        if let Ok(existing) = named_items(&source, &dependency.name, None) {
            ensure!(
                existing == items,
                "Conflicting original supporting item {}",
                dependency.name
            );
            continue;
        }
        for item in items {
            source.push_str("\n\n");
            source.push_str(item);
        }
    }
    Ok(source)
}

pub(crate) fn items(recipes: &[Recipe]) -> Vec<(String, String)> {
    let mut seen = BTreeSet::new();
    recipes
        .iter()
        .flat_map(|recipe| {
            recipe.workflows.iter().map(|name| {
                (
                    name.clone(),
                    recipe
                        .workflow_sources
                        .get(name)
                        .cloned()
                        .unwrap_or_else(|| recipe.source_path()),
                )
            })
        })
        .filter(|(name, _)| seen.insert(name.clone()))
        .collect()
}

pub(crate) fn item<'a>(source: &'a str, name: &str) -> Result<&'a str> {
    if name == "AsyncCompletionWorkflow" {
        let parts = named_items(source, name, Some("async_activity_completions"))?;
        ensure!(
            parts.len() == 2,
            "Expected original nested workflow declaration and implementation"
        );
        let start = parts[0].as_ptr() as usize - source.as_ptr() as usize;
        let end = parts[1].as_ptr() as usize - source.as_ptr() as usize + parts[1].len();
        return Ok(&source[start..end]);
    }
    let declarations = [format!("struct {name};"), format!("struct {name} {{")];
    let implementation = format!("#[workflow_methods]\nimpl {name} {{");
    if !source.contains(&implementation) {
        struct Scope<'a> {
            name: &'a str,
            current: Option<String>,
            found: Vec<Option<String>>,
        }
        impl<'ast> Visit<'ast> for Scope<'_> {
            fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
                let previous = self.current.replace(node.sig.ident.to_string());
                syn::visit::visit_item_fn(self, node);
                self.current = previous;
            }
            fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
                if node.ident == self.name {
                    self.found.push(self.current.clone());
                }
                syn::visit::visit_item_struct(self, node);
            }
        }
        let mut scope = Scope {
            name,
            current: None,
            found: Vec::new(),
        };
        scope.visit_file(&syn::parse_file(source)?);
        ensure!(
            scope.found.len() == 1,
            "Missing or ambiguous original workflow scope: {name}"
        );
        let fixture = scope.found.pop().unwrap();
        let parts = named_items(source, name, fixture.as_deref())?;
        ensure!(
            parts.len() == 2
                && parts[0].contains("#[workflow]")
                && parts[1].contains("#[workflow_methods"),
            "Missing or ambiguous original nested workflow: {name}"
        );
        let start = parts[0].as_ptr() as usize - source.as_ptr() as usize;
        let end = parts[1].as_ptr() as usize - source.as_ptr() as usize + parts[1].len();
        let block = &source[start..end];
        ensure!(
            block.matches("#[workflow]").count() == 1 && !block.contains("#[tokio::test]"),
            "Ambiguous original workflow enclosure: {name}"
        );
        return Ok(block);
    }
    ensure!(
        declarations
            .iter()
            .map(|declaration| source.matches(declaration).count())
            .sum::<usize>()
            == 1
            && source.matches(&implementation).count() == 1,
        "Unsupported original workflow item: {name}"
    );
    let declaration = declarations
        .iter()
        .find_map(|declaration| source.find(declaration))
        .unwrap();
    let start = source[..declaration]
        .rfind("#[workflow]\n#[derive(Default)]\n")
        .context("Unsupported original workflow attributes")?;
    let impl_start = source[declaration..]
        .find(&implementation)
        .context("Missing original workflow implementation")?
        + declaration;
    let end = source[impl_start..]
        .find("\n}\n")
        .context("Missing original workflow boundary")?
        + impl_start
        + 3;
    let block = &source[start..end];
    ensure!(
        !block.contains("#[tokio::test]") && block.matches("#[workflow]").count() == 1,
        "Ambiguous original workflow boundaries: {name}"
    );
    Ok(block)
}

pub(crate) fn workflow_parts<'a>(source: &'a str, name: &str) -> Result<Vec<&'a str>> {
    if let Ok(block) = item(source, name) {
        // Existing case fingerprints include the original contiguous enclosure.
        return Ok(vec![block]);
    }
    let parts = named_items(source, name, None)?;
    ensure!(
        parts.len() == 2,
        "Ambiguous original workflow parts: {name}"
    );
    let declaration: syn::ItemStruct = syn::parse_str(parts[0])?;
    let implementation: syn::ItemImpl = syn::parse_str(parts[1])?;
    ensure!(
        declaration
            .attrs
            .iter()
            .any(|attr| attr.path().is_ident("workflow"))
            && implementation
                .attrs
                .iter()
                .any(|attr| attr.path().is_ident("workflow_methods")),
        "Missing original workflow attributes: {name}"
    );
    Ok(parts)
}

pub(crate) fn named_items<'a>(
    source: &'a str,
    name: &str,
    test: Option<&str>,
) -> Result<Vec<&'a str>> {
    named_items_with_presence(source, name, test, false)
}

fn named_items_with_presence<'a>(
    source: &'a str,
    name: &str,
    test: Option<&str>,
    allow_absent: bool,
) -> Result<Vec<&'a str>> {
    struct Finder<'a> {
        name: &'a str,
        test: Option<&'a str>,
        scope: Option<String>,
        declarations: Vec<proc_macro2::Span>,
        implementations: Vec<proc_macro2::Span>,
    }
    impl<'ast> Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            let previous = self.scope.replace(node.sig.ident.to_string());
            syn::visit::visit_item_fn(self, node);
            self.scope = previous;
        }
        fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
            if node.ident == self.name && self.scope.as_deref() == self.test {
                self.declarations.push(node.span());
            }
            syn::visit::visit_item_struct(self, node);
        }
        fn visit_item_enum(&mut self, node: &'ast syn::ItemEnum) {
            if node.ident == self.name && self.scope.as_deref() == self.test {
                self.declarations.push(node.span());
            }
            syn::visit::visit_item_enum(self, node);
        }
        fn visit_item_const(&mut self, node: &'ast syn::ItemConst) {
            if node.ident == self.name && self.scope.as_deref() == self.test {
                self.declarations.push(node.span());
            }
            syn::visit::visit_item_const(self, node);
        }
        fn visit_item_static(&mut self, node: &'ast syn::ItemStatic) {
            if node.ident == self.name && self.scope.as_deref() == self.test {
                self.declarations.push(node.span());
            }
            syn::visit::visit_item_static(self, node);
        }
        fn visit_item_impl(&mut self, node: &'ast syn::ItemImpl) {
            if let syn::Type::Path(path) = node.self_ty.as_ref()
                && path
                    .path
                    .segments
                    .last()
                    .is_some_and(|segment| segment.ident == self.name)
                && self.scope.as_deref() == self.test
            {
                self.implementations.push(node.span());
            }
            syn::visit::visit_item_impl(self, node);
        }
    }
    let ast = syn::parse_file(source)?;
    let mut finder = Finder {
        name,
        test,
        scope: None,
        declarations: Vec::new(),
        implementations: Vec::new(),
    };
    finder.visit_file(&ast);
    if allow_absent && finder.declarations.is_empty() {
        ensure!(
            finder.implementations.is_empty(),
            "Supporting item {name} has implementations but no declaration"
        );
        return Ok(Vec::new());
    }
    ensure!(
        finder.declarations.len() == 1,
        "Ambiguous or missing original item {name} in {test:?}"
    );
    let offset = |position: proc_macro2::LineColumn| {
        source
            .split_inclusive('\n')
            .take(position.line - 1)
            .map(str::len)
            .sum::<usize>()
            + position.column
    };
    Ok(finder
        .declarations
        .into_iter()
        .chain(finder.implementations)
        .map(|span| &source[offset(span.start())..offset(span.end())])
        .collect())
}

pub(crate) fn bundle(
    mut read: impl FnMut(&str) -> Result<Vec<u8>>,
    selection: Option<&[String]>,
    paths: &[String],
) -> Result<String> {
    let mut blocks = Vec::new();
    let Some(selection) = selection else {
        let source = String::from_utf8(read(TIMERS)?)?;
        // The initial two-timer artifacts remain replayable with their recorded factories.
        for (name, test) in [
            ("TimerWf", "timer_workflow_workflow_driver"),
            ("ParallelTimerWf", "parallel_timers"),
        ] {
            let visibility = if name == "TimerWf" { "pub(crate) " } else { "" };
            let start = format!("#[workflow]\n#[derive(Default)]\n{visibility}struct {name};");
            let end = format!("\n#[tokio::test]\nasync fn {test}(");
            ensure!(
                source.matches(&start).count() == 1 && source.matches(&end).count() == 1,
                "Unsupported original timer layout"
            );
            blocks
                .push(source[source.find(&start).unwrap()..source.find(&end).unwrap()].to_owned());
        }
        return Ok(blocks.join("\n"));
    };
    let selected: BTreeSet<_> = selection.iter().map(String::as_str).collect();
    ensure!(
        !selected.is_empty() && selected.len() == selection.len() && !paths.is_empty(),
        "Unsupported recorded workflow/dependency selection"
    );
    let dependency = String::from_utf8(read(ACTIVITIES)?)?;
    blocks.push(format!(
        "mod original_activity_functions {{\n{dependency}\n}}\n"
    ));
    blocks.push("use original_activity_functions::StdActivities;\n".to_owned());
    if selected.contains("ChangesWf") {
        let source = String::from_utf8(read(&format!("{DIRECTORY}/patches.rs"))?)?;
        let constants: Vec<_> = source
            .lines()
            .filter(|line| line.starts_with("const MY_PATCH_ID:"))
            .collect();
        ensure!(
            constants.len() == 1 && constants[0].ends_with(';'),
            "Unsupported original patch constant"
        );
        blocks.push(format!("{}\n", constants[0]));
    }
    if selected.contains("CancelledWithDetailsWf") {
        let source = String::from_utf8(read(&format!("{DIRECTORY}/cancel_wf.rs"))?)?;
        blocks.extend(
            named_items(&source, "CancellationDetails", None)?
                .into_iter()
                .map(str::to_owned),
        );
    }
    for (enabled, path, declarations) in [
        (
            selected.contains("SignalSender"),
            format!("{DIRECTORY}/signals.rs"),
            vec!["const RECEIVER_WFID:"],
        ),
        (
            selected.contains("MemoUpserter"),
            format!("{DIRECTORY}/modify_wf_properties.rs"),
            vec![
                "static FIELD_A:",
                "static FIELD_B:",
                "static REMOVED_FIELD:",
            ],
        ),
        (
            selected.contains("SearchAttrUpdater"),
            format!("{DIRECTORY}/upsert_search_attrs.rs"),
            vec!["const SA_INT:", "const SA_TXT:"],
        ),
        (
            selected.contains("SearchAttrUpdater"),
            "crates/sdk-core/tests/common/mod.rs".to_owned(),
            vec![
                "pub(crate) static SEARCH_ATTR_INT:",
                "pub(crate) static SEARCH_ATTR_TXT:",
            ],
        ),
    ] {
        if enabled {
            let source = String::from_utf8(read(&path)?)?;
            for declaration in declarations {
                let matches: Vec<_> = source
                    .lines()
                    .filter(|line| line.starts_with(declaration))
                    .collect();
                ensure!(
                    matches.len() == 1 && matches[0].ends_with(';'),
                    "Unsupported original dependency {declaration}"
                );
                blocks.push(format!("{}\n", matches[0]));
            }
        }
    }
    let mut original_files = std::collections::BTreeMap::new();
    let mut locations = std::collections::BTreeMap::<String, Vec<String>>::new();
    for path in paths.iter().collect::<BTreeSet<_>>() {
        let source = String::from_utf8(read(path)?)?;
        struct Declared {
            names: Vec<String>,
        }
        impl<'ast> Visit<'ast> for Declared {
            fn visit_item_struct(&mut self, node: &'ast syn::ItemStruct) {
                if node
                    .attrs
                    .iter()
                    .any(|attr| attr.path().is_ident("workflow"))
                {
                    self.names.push(node.ident.to_string());
                }
                syn::visit::visit_item_struct(self, node);
            }
        }
        let mut declared = Declared { names: Vec::new() };
        declared.visit_file(&syn::parse_file(&source)?);
        for name in declared.names {
            locations.entry(name).or_default().push(path.clone());
        }
        original_files.insert(path.clone(), source);
    }
    for name in selection {
        let candidates = locations
            .get(name)
            .context("Missing original workflow dependency")?;
        ensure!(
            candidates.len() == 1,
            "Ambiguous original workflow source: {name}"
        );
        let source = &original_files[&candidates[0]];
        if name == "AsyncCompletionWorkflow" {
            let mut scoped = Vec::new();
            for node in syn::parse_file(source)?.items {
                if let syn::Item::Use(node) = node
                    && !matches!(&node.tree, syn::UseTree::Path(path) if path.ident == "crate" || path.ident == "rstest")
                {
                    let offset = |position: proc_macro2::LineColumn| {
                        source
                            .split_inclusive('\n')
                            .take(position.line - 1)
                            .map(str::len)
                            .sum::<usize>()
                            + position.column
                    };
                    scoped.push(
                        source[offset(node.span().start())..offset(node.span().end())].to_owned(),
                    );
                }
            }
            for (dependency, scope) in [
                ("Outcome", None),
                ("SharedActivityInfo", Some("async_activity_completions")),
                ("AsyncActivities", Some("async_activity_completions")),
            ] {
                scoped.extend(
                    named_items(source, dependency, scope)?
                        .into_iter()
                        .map(str::to_owned),
                );
            }
            scoped.push(item(source, "AsyncCompletionWorkflow")?.to_owned());
            blocks.push(format!(
                "mod original_async_activity_completions {{\n{}\npub(super) fn replay_options() -> anyhow::Result<temporalio_sdk::workflow_replayer::WorkflowReplayerOptions> {{ Ok(temporalio_sdk::workflow_replayer::WorkflowReplayerOptions::new().register_workflow::<AsyncCompletionWorkflow>()?.build()) }}\n}}\n",
                scoped.join("\n")
            ));
            continue;
        }
        blocks.extend(workflow_parts(source, name)?.into_iter().map(str::to_owned));
    }
    Ok(blocks.join("\n"))
}

pub(crate) fn plumbing(recipe: &Recipe) -> (Vec<(String, String)>, String) {
    let mut edits = Vec::new();
    let mut handles = Vec::new();
    let mut roots = Vec::new();
    let mut loop_root = None;
    match &recipe.capture {
        Capture::Inline {
            edits: declarations,
        } => {
            edits.extend(declarations.iter().cloned());
        }
        Capture::DefaultRoot => handles.push(None),
        Capture::Handle { handle } => handles.push(Some(handle.as_str())),
        Capture::Handles {
            handles: names,
            edits: bindings,
        } => {
            edits.extend(bindings.iter().cloned());
            handles.extend(names.iter().map(|name| Some(name.as_str())))
        }
        Capture::Submitted { additional } => {
            edits.push((
                "\n    worker\n".to_owned(),
                "\n    let capture_handle = worker\n".to_owned(),
            ));
            handles.push(Some("capture_handle"));
            handles.extend(additional.iter().map(|handle| Some(handle.as_str())));
        }
        Capture::Executions {
            edits: declarations,
            roots: executions,
        } => {
            edits.extend(
                declarations
                    .iter()
                    .map(|(from, to)| (from.clone(), to.clone())),
            );
            roots.extend(
                executions
                    .iter()
                    .map(|(id, run)| (id.as_str(), run.as_str())),
            );
        }
        Capture::ExecutionLoop {
            edits: declarations,
            iterator,
            binding,
            workflow_id,
            run_id,
        } => {
            edits.extend(
                declarations
                    .iter()
                    .map(|(from, to)| (from.clone(), to.clone())),
            );
            loop_root = Some((
                iterator.as_str(),
                binding.as_str(),
                workflow_id.as_str(),
                run_id.as_str(),
            ));
        }
    }
    let mut hook = String::new();
    for handle in handles {
        let root = handle.map_or_else(
            || "None".to_owned(),
            |handle| format!("Some({handle}.info())"),
        );
        hook.push_str(&format!(
            "\n    history_case.export(&starter, {root}).await.unwrap();",
        ));
    }
    for (workflow_id, run_id) in roots {
        hook.push_str(&format!(
            "\n    history_case.export_for_id(&starter, &({workflow_id}), &({run_id})).await.unwrap();",
        ));
    }
    if let Some((iterator, binding, workflow_id, run_id)) = loop_root {
        hook.push_str(&format!(
            "\n    for {binding} in {iterator} {{ history_case.export_for_id(&starter, &({workflow_id}), &({run_id})).await.unwrap(); }}",
        ));
    }
    (edits, hook)
}

pub(crate) fn has_parameters(directory: &Path, recipe: &Recipe) -> Result<bool> {
    struct Finder<'a> {
        name: &'a str,
        parameters: Option<bool>,
    }
    impl<'ast> Visit<'ast> for Finder<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            if node.sig.ident == self.name {
                self.parameters = Some(!node.sig.inputs.is_empty());
            }
            syn::visit::visit_item_fn(self, node);
        }
    }
    let ast = syn::parse_file(&fs::read_to_string(directory.join(recipe.source_path()))?)?;
    let mut finder = Finder {
        name: &recipe.test,
        parameters: None,
    };
    finder.visit_file(&ast);
    finder
        .parameters
        .context("Missing original test definition")
}

pub(crate) fn declaration_statement(recipe: &Recipe) -> String {
    format!(
        "\n    let history_case = crate::common::HistoryCase::new(r###\"{}\"###);",
        recipe.declaration
    )
}

pub(crate) fn install(
    directory: &Path,
    helper: &[u8],
    recipes: &[&Recipe],
    all: &[Recipe],
) -> Result<()> {
    let common = directory.join("crates/sdk-core/tests/common/mod.rs");
    let source = fs::read_to_string(&common)?;
    if !source.contains("mod history_corpus;") {
        let declaration = "pub(crate) mod activity_functions;";
        ensure!(
            source.matches(declaration).count() == 1,
            "Unsupported common module layout"
        );
        fs::write(
            common,
            source.replacen(
                declaration,
                &format!("mod history_corpus;\npub(crate) type HistoryCase = history_corpus::Case;\n{declaration}"),
                1,
            ),
        )?;
    }
    fs::write(directory.join(HELPER), helper)?;
    let selection: Vec<_> = items(all)
        .into_iter()
        .map(|(name, _)| name.to_owned())
        .collect();
    let paths: Vec<_> = items(all).into_iter().map(|(_, path)| path).collect();
    let dependencies = dependencies(all)?;
    let original = bundle_with_dependencies(
        |path| Ok(fs::read(directory.join(path))?),
        Some(&selection),
        &paths,
        &dependencies,
    )?;
    for recipe in recipes {
        let path = directory.join(recipe.source_path());
        let source = fs::read_to_string(&path)?;
        ensure!(
            source
                .matches(&format!("async fn {}(", recipe.test))
                .count()
                == 1,
            "Missing or ambiguous original test identity: {}",
            recipe.test_id()
        );
        let start = source
            .find(&format!("async fn {}(", recipe.test))
            .with_context(|| format!("Missing original test: {}", recipe.test))?;
        let end = source[start..]
            .find("\n}\n")
            .context("Missing test boundary")?
            + start;
        let mut body = source[start..end].to_owned();
        if body.contains("HistoryCase::new") {
            let existing = crate::enrollment::parse_source(&source, &recipe.source_path())?;
            ensure!(
                existing
                    .iter()
                    .any(|found| found.id == recipe.id && found.declaration == recipe.declaration),
                "Existing test declaration differs from the selected enrollment"
            );
            continue;
        }
        let declaration_at = body.find('{').context("Missing original test body")? + 1;
        body.insert_str(declaration_at, &declaration_statement(recipe));
        let (edits, hook) = plumbing(recipe);
        for (from, to) in edits {
            ensure!(
                body.matches(&from).count() == 1,
                "Unsupported start plumbing for {}",
                recipe.id
            );
            body = body.replacen(&from, &to, 1);
        }
        fs::write(
            path,
            format!("{}{body}{hook}{}", &source[..start], &source[end..]),
        )?;
    }
    let actual = bundle_with_dependencies(
        |path| Ok(fs::read(directory.join(path))?),
        Some(&selection),
        &paths,
        &dependencies,
    )?;
    if actual != original {
        bail!("Capture plumbing changed original workflow/dependency source");
    }
    let runner = directory.join("crates/sdk-core/tests/runner.rs");
    let source = fs::read_to_string(&runner)?;
    let fixed_http =
        r#"integ_dev_server_config(vec!["--http-port".to_string(), "7243".to_string()], true)"#;
    ensure!(
        source.matches(fixed_http).count() == 1,
        "Unsupported capture runner port configuration"
    );
    // The CLI's default HTTP port is random; the release runner's fixed port
    // otherwise conflicts with independent SDK jobs on the same host.
    fs::write(
        runner,
        source.replacen(fixed_http, "integ_dev_server_config(vec![], true)", 1),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_supporting_items_allow_only_a_genuinely_absent_declaration() {
        let original = "#[derive(Clone)]\nstruct Supporting(u32);\nimpl Supporting { fn original(&self) -> u32 { self.0 } }\n";
        let items = named_items_with_presence(original, "Supporting", None, true).unwrap();
        assert_eq!(items.len(), 2);
        assert!(items.iter().all(|item| original.contains(*item)));
        assert!(
            named_items_with_presence("struct Older;", "Supporting", None, true)
                .unwrap()
                .is_empty()
        );
        assert!(named_items("struct Older;", "Supporting", None).is_err());
        for invalid in [
            format!("{original}{original}"),
            "impl Supporting { fn orphan() {} }".to_owned(),
            "struct Supporting {".to_owned(),
        ] {
            assert!(named_items_with_presence(&invalid, "Supporting", None, true).is_err());
        }
    }

    #[test]
    fn unique_nested_workflows_keep_the_original_body_and_reject_name_collisions() {
        let source = r#"fn fixture() {
    #[workflow]
    #[derive(Default)]
    struct Nested;
    #[workflow_methods]
    impl Nested {
        async fn run() { original_operation().await; }
    }
}
"#;
        let original = item(source, "Nested").unwrap();
        assert!(original.starts_with("#[workflow]"));
        assert!(original.contains("async fn run() { original_operation().await; }"));
        assert!(!original.contains("fn fixture"));
        assert!(source.contains(original));
        assert!(item(&format!("{source}{source}"), "Nested").is_err());
    }

    #[test]
    fn supporting_constants_and_statics_are_copied_without_reexpression() {
        let source = "const NAME: &str = \"literal\";\nstatic TYPE: &str = NAME;\n";
        assert_eq!(
            named_items(source, "NAME", None).unwrap(),
            ["const NAME: &str = \"literal\";"]
        );
        assert_eq!(
            named_items(source, "TYPE", None).unwrap(),
            ["static TYPE: &str = NAME;"]
        );
        assert!(named_items(&format!("{source}{source}"), "TYPE", None).is_err());
    }

    #[test]
    fn separated_workflow_parts_do_not_capture_intervening_workflows_or_tests() {
        let declaration = "#[workflow]\n#[derive(Default)]\nstruct Original;";
        let implementation = "#[workflow_methods]\nimpl Original {\n    #[run]\n    async fn run() { original_logic().await; }\n}\n";
        let source = format!(
            "{declaration}\n#[workflow]\nstruct Unrelated;\n#[tokio::test]\nasync fn unrelated_test() {{}}\n{implementation}"
        );
        assert_eq!(
            workflow_parts(&source, "Original").unwrap(),
            vec![declaration, implementation.trim_end()]
        );
        assert!(workflow_parts(&format!("{source}{source}"), "Original").is_err());
    }

    #[test]
    fn nested_items_keep_source_bytes_and_do_not_cross_fixture_scopes() {
        let source = r#"
enum Outcome { Original }
fn first() {
    #[derive(Clone)]
    struct Shared { payload: String }
    impl Shared {
        fn original(&self) -> &str { &self.payload }
    }
}
fn second() {
    struct Shared { other: u64 }
    impl Shared {
        fn wrong(&self) -> u64 { self.other }
    }
}
"#;
        let parts = named_items(source, "Shared", Some("first")).unwrap();
        assert_eq!(parts.len(), 2);
        assert_eq!(
            parts[0],
            "#[derive(Clone)]\n    struct Shared { payload: String }"
        );
        assert!(parts[1].contains("fn original(&self) -> &str { &self.payload }"));
        assert!(!parts.iter().any(|part| part.contains("wrong")));
        assert!(named_items(source, "Shared", None).is_err());
        assert!(named_items(source, "Shared", Some("missing")).is_err());
        assert_eq!(
            named_items(source, "Outcome", None).unwrap(),
            ["enum Outcome { Original }"]
        );
    }

    #[test]
    fn old_alias_arrays_preserve_arguments_without_parent_array_merging() {
        let source = "[alias]\ninteg-test = ['test', '--features', 'a/b', '--test', 'integ_runner', '--']\n[env]\nCLI_VERSION_OVERRIDE = 'original-version'\n";
        let normalized = normalize_cargo_aliases(source).unwrap();
        let configuration: toml::Value = toml::from_str(&normalized).unwrap();
        assert_eq!(
            configuration["alias"]["integ-test"]
                .as_str()
                .unwrap()
                .split_whitespace()
                .collect::<Vec<_>>(),
            ["test", "--features", "a/b", "--test", "integ_runner", "--"],
        );
        assert_eq!(
            configuration["env"]["CLI_VERSION_OVERRIDE"].as_str(),
            Some("original-version")
        );
        assert!(
            normalize_cargo_aliases("[alias]\nrun = ['test', 'argument with spaces']\n").is_err()
        );
    }
}
