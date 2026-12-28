use anyhow::{Result, ensure};

const ENVIRONMENT: &str = r#"
fn original_replay_environment(
    path: &std::path::Path,
    manifest: &serde_json::Value,
) -> anyhow::Result<(String, String)> {
    let namespace = manifest["namespace"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow::anyhow!("Missing captured replay namespace"))?;
    let original: temporalio_common::protos::temporal::api::history::v1::History =
        serde_json::from_slice(&std::fs::read(path.join("history.json"))?)?;
    let Some(temporalio_common::protos::temporal::api::history::v1::history_event::Attributes::WorkflowExecutionStartedEventAttributes(start)) =
        original.events.first().and_then(|event| event.attributes.as_ref())
    else {
        anyhow::bail!("Replay requires an original workflow start event");
    };
    let task_queue = start.task_queue.as_ref()
        .map(|queue| queue.name.as_str())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow::anyhow!("Missing original replay task queue"))?;
    Ok((namespace.to_owned(), task_queue.to_owned()))
}
"#;

// Frozen factories keep their checksummed registrations and configuration; the
// execution adapter must also restore the environment their workflow code sees.
pub(crate) fn bind(template: &str) -> Result<String> {
    let mut generated = template.to_owned();
    for (from, to) in [
        (
            "fn replay_factory(id: &str) -> anyhow::Result<WorkflowReplayer> {",
            "fn replay_factory(id: &str, namespace: &str, task_queue: &str) -> anyhow::Result<WorkflowReplayer> {",
        ),
        (
            "    let options = match id {",
            "    let mut options = match id {",
        ),
        (
            "    Ok(WorkflowReplayer::new(options)?)",
            "    options.namespace = namespace.to_owned();\n    options.task_queue = task_queue.to_owned();\n    Ok(WorkflowReplayer::new(options)?)",
        ),
        (
            "            replay_factory(factory)?.replay_workflow(history).await?;",
            "            let (namespace, task_queue) = original_replay_environment(&path, &manifest)?;\n            replay_factory(factory, &namespace, &task_queue)?.replay_workflow(history).await?;",
        ),
    ] {
        ensure!(
            generated.matches(from).count() == 1,
            "Unsupported replay environment binding boundary: {from}"
        );
        generated = generated.replacen(from, to, 1);
    }
    generated.insert_str(0, ENVIRONMENT);
    Ok(generated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_factory_execution_restores_environment_without_changing_registrations() {
        let template = include_str!("../../../etc/history-corpus/replay.rs");
        let generated = bind(template).unwrap();
        assert!(generated.contains("options.namespace = namespace.to_owned()"));
        assert!(generated.contains("options.task_queue = task_queue.to_owned()"));
        assert!(generated.contains("original.events.first()"));
        assert!(generated.contains("// HISTORY_FACTORY_BINDINGS"));
        assert!(generated.contains("// HISTORY_WORKFLOWS"));
        let factories = template.split("fn factory_timers_single()").nth(1).unwrap();
        assert!(generated.ends_with(factories));
        assert!(bind(&template.replace("replay_factory(id:", "unknown_factory(id:")).is_err());
        assert!(bind(&format!("{template}\n{template}")).is_err());
    }
}
