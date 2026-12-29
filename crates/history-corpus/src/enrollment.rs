use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};
use syn::visit::Visit;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Recipe {
    pub id: String,
    pub factory: String,
    pub workflows: Vec<String>,
    #[serde(default)]
    pub workflow_sources: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_dependencies: Vec<SourceDependency>,
    pub capture: Capture,
    pub instances: usize,
    pub initial_roots: usize,
    #[serde(skip)]
    pub source: String,
    #[serde(skip)]
    pub test: String,
    #[serde(skip)]
    pub declaration: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceDependency {
    pub name: String,
    #[serde(default)]
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub if_present: bool,
}

impl SourceDependency {
    pub(crate) fn validate(&self) -> Result<()> {
        syn::parse_str::<syn::Ident>(&self.name).context("Invalid source dependency name")?;
        if let Some(scope) = &self.scope {
            syn::parse_str::<syn::Ident>(scope)
                .context("Invalid source dependency fixture scope")?;
        }
        ensure!(
            self.path.starts_with("crates/sdk-core/tests/")
                && self.path.ends_with(".rs")
                && !self.path.split('/').any(|part| part == ".."),
            "Invalid original dependency source path"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", deny_unknown_fields)]
pub(crate) enum Capture {
    #[serde(rename = "default")]
    DefaultRoot,
    #[serde(rename = "handle")]
    Handle { handle: String },
    #[serde(rename = "handles")]
    Handles {
        handles: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        edits: Vec<(String, String)>,
    },
    #[serde(rename = "submitted")]
    Submitted { additional: Vec<String> },
    #[serde(rename = "executions")]
    Executions {
        edits: Vec<(String, String)>,
        roots: Vec<(String, String)>,
    },
    #[serde(rename = "loop")]
    ExecutionLoop {
        edits: Vec<(String, String)>,
        iterator: String,
        binding: String,
        workflow_id: String,
        run_id: String,
    },
    #[serde(rename = "inline")]
    Inline { edits: Vec<(String, String)> },
}

impl Recipe {
    pub(crate) fn source_path(&self) -> String {
        self.source.clone()
    }

    pub(crate) fn test_id(&self) -> String {
        let module = self
            .source
            .strip_prefix("crates/sdk-core/tests/")
            .and_then(|path| path.strip_suffix(".rs"))
            .expect("Discovery validated the test source path");
        format!("{}::{}", module.replace('/', "::"), self.test)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.id.is_empty()
                && self.id.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || b"._-".contains(&byte)),
            "Invalid recipe ID"
        );
        let factory: syn::Path =
            syn::parse_str(&self.factory).context("Invalid named replay factory path")?;
        ensure!(
            factory
                .segments
                .iter()
                .all(|segment| matches!(segment.arguments, syn::PathArguments::None)),
            "Factory binding must be a named function path"
        );
        ensure!(
            self.instances > 0 && self.initial_roots > 0,
            "Expected instance/root counts must be positive"
        );
        ensure!(
            !self.workflows.is_empty()
                && self.workflows.iter().collect::<BTreeSet<_>>().len() == self.workflows.len(),
            "Missing or duplicate workflow dependencies"
        );
        for name in &self.workflows {
            syn::parse_str::<syn::Ident>(name).context("Invalid workflow dependency name")?;
        }
        for (name, path) in &self.workflow_sources {
            ensure!(
                self.workflows.contains(name)
                    && path.starts_with("crates/sdk-core/tests/")
                    && path.ends_with(".rs")
                    && !path.split('/').any(|part| part == ".."),
                "Unknown workflow source override or invalid source path"
            );
        }
        ensure!(
            self.source_dependencies
                .iter()
                .map(|item| &item.name)
                .collect::<BTreeSet<_>>()
                .len()
                == self.source_dependencies.len(),
            "Duplicate named source dependencies"
        );
        for dependency in &self.source_dependencies {
            dependency.validate()?;
            ensure!(
                !self.workflows.contains(&dependency.name),
                "Workflow repeated as supporting dependency"
            );
        }
        let count = match &self.capture {
            Capture::DefaultRoot | Capture::Handle { .. } => Some(1),
            Capture::Handles { handles, .. } => Some(handles.len()),
            Capture::Submitted { additional } => Some(additional.len() + 1),
            Capture::Executions { roots, .. } => Some(roots.len()),
            Capture::ExecutionLoop { .. } | Capture::Inline { .. } => None,
        };
        ensure!(
            count.is_none_or(|count| count == self.initial_roots),
            "Declared initial-root count disagrees with explicit capture recipe"
        );
        Ok(())
    }
}

pub(crate) fn parse_source(source: &str, path: &str) -> Result<Vec<Recipe>> {
    ensure!(
        path.starts_with("crates/sdk-core/tests/")
            && path.ends_with(".rs")
            && !path.split('/').any(|part| part == ".."),
        "Invalid enrollment source path"
    );
    struct Calls {
        literals: Vec<Result<String>>,
        captures: usize,
        legacy: usize,
    }
    impl<'ast> Visit<'ast> for Calls {
        fn visit_expr_call(&mut self, node: &'ast syn::ExprCall) {
            if let syn::Expr::Path(path) = node.func.as_ref() {
                let names: Vec<_> = path
                    .path
                    .segments
                    .iter()
                    .map(|part| part.ident.to_string())
                    .collect();
                if names.ends_with(&["HistoryCase".to_owned(), "new".to_owned()]) {
                    let value = match (node.args.len(), node.args.first()) {
                        (
                            1,
                            Some(syn::Expr::Lit(syn::ExprLit {
                                lit: syn::Lit::Str(value),
                                ..
                            })),
                        ) => Ok(value.value()),
                        _ => Err(anyhow::anyhow!(
                            "HistoryCase::new requires one literal declaration"
                        )),
                    };
                    self.literals.push(value);
                }
            }
            syn::visit::visit_expr_call(self, node);
        }
        fn visit_expr_method_call(&mut self, node: &'ast syn::ExprMethodCall) {
            if matches!(node.receiver.as_ref(),syn::Expr::Path(path) if path.path.is_ident("history_case"))
                && (node.method == "export"
                    || node.method == "export_for_id"
                    || node.method == "export_client")
            {
                self.captures += 1;
            }
            if node.method == "export_history" || node.method == "export_history_for_id" {
                self.legacy += 1;
            }
            syn::visit::visit_expr_method_call(self, node);
        }
    }
    struct Functions<'a> {
        path: &'a str,
        result: Vec<Recipe>,
        errors: Vec<String>,
    }
    impl<'ast> Visit<'ast> for Functions<'_> {
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            let mut calls = Calls {
                literals: Vec::new(),
                captures: 0,
                legacy: 0,
            };
            calls.visit_block(&node.block);
            let is_test = node.attrs.iter().any(|attr| {
                attr.path()
                    .segments
                    .last()
                    .is_some_and(|part| part.ident == "test")
            });
            if !is_test && !calls.literals.is_empty() {
                self.errors.push(format!(
                    "{}::{}: declaration must belong to a concrete test",
                    self.path, node.sig.ident
                ));
            }
            if is_test && (!calls.literals.is_empty() || calls.captures > 0 || calls.legacy > 0) {
                let parsed = (|| -> Result<Recipe> {
                    ensure!(
                        matches!(node.block.stmts.first(),Some(syn::Stmt::Local(local))
                        if matches!(&local.pat,syn::Pat::Ident(binding) if binding.ident=="history_case")),
                        "Declare history_case directly at the start of the original test"
                    );
                    ensure!(
                        calls.literals.len() == 1,
                        "Missing or duplicate test-local HistoryCase declaration"
                    );
                    ensure!(
                        calls.captures > 0 && calls.legacy == 0,
                        "Missing explicit capture or legacy repeated-ID capture call"
                    );
                    let literal = calls.literals.remove(0)?;
                    let value: serde_json::Value = serde_json::from_str(&literal)?;
                    ensure!(
                        !["source", "test", "declaration"]
                            .iter()
                            .any(|key| value.get(key).is_some()),
                        "Test identity/source fields must be discovered, not restated"
                    );
                    let mut recipe: Recipe = serde_json::from_str(&literal)?;
                    recipe.source = self.path.to_owned();
                    recipe.test = node.sig.ident.to_string();
                    recipe.declaration = literal;
                    for dependency in &mut recipe.source_dependencies {
                        if dependency.path.is_empty() {
                            dependency.path = self.path.to_owned();
                        }
                    }
                    recipe.validate()?;
                    let cases = node
                        .attrs
                        .iter()
                        .filter(|attr| {
                            attr.path()
                                .segments
                                .first()
                                .is_some_and(|part| part.ident == "case")
                        })
                        .count()
                        .max(1);
                    let mut variants = cases;
                    for argument in &node.sig.inputs {
                        if let syn::FnArg::Typed(argument) = argument {
                            for attr in &argument.attrs {
                                if attr.path().is_ident("values") {
                                    variants *=
                                        attr
                                            .parse_args_with(
                                                syn::punctuated::Punctuated::<
                                                    syn::Expr,
                                                    syn::Token![,],
                                                >::parse_terminated,
                                            )?
                                            .len();
                                }
                            }
                        }
                    }
                    ensure!(
                        variants == recipe.instances,
                        "Declared instance count disagrees with original parameter attributes"
                    );
                    Ok(recipe)
                })();
                match parsed {
                    Ok(recipe) => self.result.push(recipe),
                    Err(error) => self
                        .errors
                        .push(format!("{}::{}: {error:#}", self.path, node.sig.ident)),
                }
            }
            syn::visit::visit_item_fn(self, node);
        }
    }
    let mut functions = Functions {
        path,
        result: Vec::new(),
        errors: Vec::new(),
    };
    functions.visit_file(&syn::parse_file(source).context("Cannot parse enrollment source")?);
    ensure!(
        functions.errors.is_empty(),
        "Invalid enrollments:\n{}",
        functions.errors.join("\n")
    );
    Ok(functions.result)
}

pub(crate) fn discover(root: &Path) -> Result<Vec<Recipe>> {
    fn files(root: &Path, result: &mut Vec<std::path::PathBuf>) -> Result<()> {
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                files(&entry.path(), result)?;
            } else if entry
                .path()
                .extension()
                .is_some_and(|extension| extension == "rs")
            {
                result.push(entry.path());
            }
        }
        Ok(())
    }
    let mut paths = Vec::new();
    files(&root.join("crates/sdk-core/tests"), &mut paths)?;
    paths.sort();
    let mut result = Vec::new();
    let mut ids = BTreeSet::new();
    let mut tests = BTreeSet::new();
    let mut workflows = BTreeMap::new();
    for path in paths {
        let relative = path
            .strip_prefix(root)?
            .to_string_lossy()
            .replace('\\', "/");
        for recipe in parse_source(&fs::read_to_string(path)?, &relative)? {
            ensure!(
                ids.insert(recipe.id.clone()),
                "Duplicate recipe ID: {}",
                recipe.id
            );
            ensure!(
                tests.insert(recipe.test_id()),
                "Duplicate/ambiguous enrolled test: {}",
                recipe.test_id()
            );
            for name in &recipe.workflows {
                let path = recipe
                    .workflow_sources
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| recipe.source_path());
                if let Some(previous) = workflows.insert(name.clone(), path.clone()) {
                    ensure!(previous == path, "Ambiguous source for workflow {name}");
                }
            }
            result.push(recipe);
        }
    }
    Ok(result)
}

pub(crate) fn validate_factories(recipes: &[Recipe], source: &str) -> Result<()> {
    struct Functions {
        scope: Vec<String>,
        names: BTreeSet<String>,
        duplicates: BTreeSet<String>,
    }
    impl<'ast> Visit<'ast> for Functions {
        fn visit_item_mod(&mut self, node: &'ast syn::ItemMod) {
            self.scope.push(node.ident.to_string());
            syn::visit::visit_item_mod(self, node);
            self.scope.pop();
        }
        fn visit_item_fn(&mut self, node: &'ast syn::ItemFn) {
            let mut name = self.scope.clone();
            name.push(node.sig.ident.to_string());
            let name = name.join("::");
            if !self.names.insert(name.clone()) {
                self.duplicates.insert(name);
            }
        }
    }
    let mut functions = Functions {
        scope: Vec::new(),
        names: BTreeSet::new(),
        duplicates: BTreeSet::new(),
    };
    functions.visit_file(&syn::parse_file(source)?);
    ensure!(
        functions.duplicates.is_empty(),
        "Ambiguous duplicate factory functions: {:?}",
        functions.duplicates
    );
    for recipe in recipes {
        ensure!(
            functions.names.contains(&recipe.factory),
            "Unknown replay factory {} for {}",
            recipe.factory,
            recipe.id
        );
    }
    Ok(())
}

pub(crate) fn validate_legacy_factory(source: &str, id: &str) -> Result<()> {
    struct Bindings<'a> {
        id: &'a str,
        matches: usize,
    }
    impl<'ast> Visit<'ast> for Bindings<'_> {
        fn visit_expr_match(&mut self, node: &'ast syn::ExprMatch) {
            fn contains(pattern: &syn::Pat, id: &str) -> bool {
                match pattern {
                    syn::Pat::Lit(value) => {
                        matches!(&value.lit,syn::Lit::Str(value) if value.value()==id)
                    }
                    syn::Pat::Or(choices) => {
                        choices.cases.iter().any(|choice| contains(choice, id))
                    }
                    _ => false,
                }
            }
            if matches!(node.expr.as_ref(),syn::Expr::Path(path) if path.path.is_ident("id")) {
                self.matches += node
                    .arms
                    .iter()
                    .filter(|arm| contains(&arm.pat, self.id))
                    .count();
            }
            syn::visit::visit_expr_match(self, node);
        }
    }
    let mut bindings = Bindings { id, matches: 0 };
    bindings.visit_file(&syn::parse_file(source)?);
    ensure!(
        bindings.matches == 1,
        "Unknown or ambiguous factory in the original schema-1 template: {id}"
    );
    Ok(())
}

pub(crate) fn dispatch(recipes: &[Recipe], source: &str) -> Result<String> {
    validate_factories(recipes, source)?;
    let mut bindings = BTreeMap::new();
    for recipe in recipes {
        if let Some(previous) = bindings.insert(recipe.id.clone(), recipe.factory.clone()) {
            ensure!(
                previous == recipe.factory,
                "Conflicting recorded factory bindings for {}",
                recipe.id
            );
        }
    }
    Ok(bindings
        .iter()
        .map(|(id, factory)| format!("{id:?} => {factory}()?,"))
        .collect::<Vec<_>>()
        .join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    const SOURCE: &str = "crates/sdk-core/tests/integ_tests/example.rs";
    fn declaration() -> String {
        r#"{"id":"example.case","factory":"make_replayer","workflows":["Original"],"capture":{"kind":"handle","handle":"handle"},"instances":1,"initial_roots":1}"#.to_owned()
    }
    fn test_source(metadata: &str) -> String {
        format!(
            "#[tokio::test]\nasync fn original() {{ let history_case = crate::common::HistoryCase::new(r###\"{metadata}\"###); history_case.export(&starter,Some(handle.info())).await.unwrap(); }}"
        )
    }
    #[test]
    fn direct_client_exports_remain_bound_to_the_declaring_case() {
        let source = test_source(&declaration()).replace(
            "export(&starter,Some(handle.info()))",
            "export_client(&client,handle.info())",
        );
        assert_eq!(parse_source(&source, SOURCE).unwrap().len(), 1);
        assert!(
            parse_source(
                &source.replace("history_case.export_client", "unbound.export_client"),
                SOURCE
            )
            .is_err()
        );
    }
    #[test]
    fn named_dependencies_inherit_only_the_declaring_source_and_reject_escapes() {
        let mut metadata: serde_json::Value = serde_json::from_str(&declaration()).unwrap();
        metadata["source_dependencies"] = serde_json::json!([{"name":"OriginalInput"}]);
        let recipes = parse_source(&test_source(&metadata.to_string()), SOURCE).unwrap();
        assert_eq!(recipes[0].source_dependencies[0].path, SOURCE);
        metadata["source_dependencies"][0]["path"] = serde_json::json!("../private.rs");
        assert!(parse_source(&test_source(&metadata.to_string()), SOURCE).is_err());
        metadata["source_dependencies"] =
            serde_json::json!([{"name":"OriginalInput"},{"name":"OriginalInput"}]);
        assert!(parse_source(&test_source(&metadata.to_string()), SOURCE).is_err());
    }
    #[test]
    fn identity_is_derived_and_factory_binding_is_validated() {
        let recipes = parse_source(&test_source(&declaration()), SOURCE).unwrap();
        assert_eq!(recipes[0].test_id(), "integ_tests::example::original");
        assert_eq!(recipes[0].source_path(), SOURCE);
        validate_factories(&recipes, "fn make_replayer() {}").unwrap();
        assert!(validate_factories(&recipes, "fn different_factory() {}").is_err());
        assert!(
            validate_factories(&recipes, "fn make_replayer() {} fn make_replayer() {}").is_err()
        );
    }
    #[test]
    fn malformed_unknown_duplicate_or_missing_declarations_fail_closed() {
        let valid = test_source(&declaration());
        for invalid in [
            valid.replace("\"factory\":\"make_replayer\",", ""),
            valid.replace("\"instances\":1", "\"instances\":1,\"extra\":true"),
            valid.replace("\"instances\":1", "\"instances\":1,\"instances\":2"),
            valid.replace("\"kind\":\"handle\"", "\"kind\":\"unknown\""),
            valid.replace(
                "\"factory\":\"make_replayer\"",
                "\"factory\":\"make_replayer()\"",
            ),
            valid.replace(
                "let history_case =",
                "let extra = crate::common::HistoryCase::new(\"{}\"); let history_case =",
            ),
            "#[tokio::test] async fn original(){history_case.export(&starter,None).await;}"
                .to_owned(),
            valid.replace(
                "history_case.export(&starter,Some(handle.info())).await.unwrap();",
                "",
            ),
            valid.replace(
                "history_case.export(&starter,Some(handle.info()))",
                "starter.export_history(\"repeated\",\"example.case\",None)",
            ),
        ] {
            assert!(
                parse_source(&invalid, SOURCE).is_err(),
                "accepted {invalid}"
            );
        }
    }
    #[test]
    fn duplicate_recipe_ids_and_test_names_fail_discovery() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join(SOURCE);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let first = test_source(&declaration());
        fs::write(
            &path,
            format!("{first}\n{}", first.replace("fn original", "fn second")),
        )
        .unwrap();
        assert!(discover(root.path()).is_err());
        fs::write(
            &path,
            format!(
                "{first}\n{}",
                first.replace("example.case", "different.case")
            ),
        )
        .unwrap();
        assert!(discover(root.path()).is_err());
    }
    #[test]
    fn expected_parameter_and_root_counts_are_checked() {
        let base = test_source(&declaration());
        assert!(
            parse_source(
                &base.replace("\"initial_roots\":1", "\"initial_roots\":2"),
                SOURCE
            )
            .is_err()
        );
        assert!(
            parse_source(
                &base.replace(
                    "fn original()",
                    "fn original(#[values(false,true)] flag:bool)"
                ),
                SOURCE
            )
            .is_err()
        );
        let parameterized = base
            .replace(
                "fn original()",
                "fn original(#[values(false,true)] flag:bool)",
            )
            .replace("\"instances\":1", "\"instances\":2");
        assert_eq!(
            parse_source(&parameterized, SOURCE).unwrap()[0].instances,
            2
        );
    }

    #[test]
    fn retained_untyped_handles_do_not_require_a_pinned_run_id_in_the_handle() {
        let mut metadata: serde_json::Value = serde_json::from_str(&declaration()).unwrap();
        metadata["initial_roots"] = serde_json::json!(2);
        metadata["capture"] = serde_json::json!({
            "kind":"handles","handles":["first","second"],
            "edits":[["let _ = starter","let first = starter"]]
        });
        let recipes = parse_source(&test_source(&metadata.to_string()), SOURCE).unwrap();
        let (_, hook) = crate::sources::plumbing(&recipes[0]);
        assert_eq!(hook.matches(".export(").count(), 2);
        assert!(hook.contains("Some(first.info())"));
        assert!(hook.contains("Some(second.info())"));
        assert!(!hook.contains("run_id"));
    }

    #[test]
    fn schema_one_factory_support_comes_from_the_recorded_template() {
        let original = r#"fn replay_factory(id:&str){match id {"one"|"two"=>make(),_=>fail()}}"#;
        validate_legacy_factory(original, "one").unwrap();
        validate_legacy_factory(original, "two").unwrap();
        assert!(validate_legacy_factory(original, "unknown").is_err());
        assert!(
            validate_legacy_factory(
                r#"fn replay_factory(id:&str){match id {"one"=>a(),"one"=>b(),_=>c()}}"#,
                "one"
            )
            .is_err()
        );
    }

    #[test]
    fn generated_dispatch_uses_only_declared_named_bindings() {
        let recipes = parse_source(&test_source(&declaration()), SOURCE).unwrap();
        let source = "fn make_replayer() {} fn alternative() {}";
        assert_eq!(
            dispatch(&recipes, source).unwrap(),
            "\"example.case\" => make_replayer()?,"
        );
        let mut conflicting = recipes.clone();
        conflicting[0].factory = "alternative".to_owned();
        conflicting.extend(recipes);
        assert!(dispatch(&conflicting, source).is_err());
    }
}
