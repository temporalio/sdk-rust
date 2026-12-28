use super::CoreWfStarter;
use anyhow::{Context, bail};
use serde_json::json;
use std::{collections::HashSet, env, path::PathBuf};
use temporalio_client::{Client, NamespacedClient, WorkflowExecutionInfo, grpc::WorkflowService};
use temporalio_common::protos::temporal::api::{
    common::v1::WorkflowExecution,
    enums::v1::EventType,
    history::v1::{History, history_event::Attributes},
    workflowservice::v1::DescribeWorkflowExecutionRequest,
};
use tonic::IntoRequest;
use uuid::Uuid;

pub(crate) struct Case {
    declaration: &'static str,
}

impl Case {
    pub(crate) const fn new(declaration: &'static str) -> Self {
        Self { declaration }
    }

    fn context(&self) -> anyhow::Result<Option<(String, String)>> {
        if env::var_os("TEMPORAL_TEST_HISTORY_STAGING_DIR").is_none() {
            return Ok(None);
        }
        if env::var("TEMPORAL_HISTORY_CASE_DECLARATION").as_deref() != Ok(self.declaration) {
            bail!("Capture declaration does not match the launcher's selected test");
        }
        let expected = env::var("TEMPORAL_HISTORY_TEST_INSTANCE")
            .context("Capture requires a selected concrete test instance")?;
        if std::thread::current().name() != Some(expected.as_str()) {
            bail!("Capture came from a different test instance");
        }
        let value: serde_json::Value = serde_json::from_str(self.declaration)?;
        Ok(Some((
            env::var("TEMPORAL_HISTORY_TEST_ID").context("Missing discovered test identity")?,
            value["id"]
                .as_str()
                .context("Missing recipe ID")?
                .to_owned(),
        )))
    }

    pub(crate) async fn export(
        &self,
        starter: &CoreWfStarter,
        root: Option<&WorkflowExecutionInfo>,
    ) -> anyhow::Result<()> {
        if let Some((test, id)) = self.context()? {
            starter.export_history(&test, &id, root).await?;
        }
        Ok(())
    }

    pub(crate) async fn export_for_id(
        &self,
        starter: &CoreWfStarter,
        workflow_id: &str,
        run_id: &str,
    ) -> anyhow::Result<()> {
        if let Some((test, id)) = self.context()? {
            starter
                .export_history_for_id(&test, &id, workflow_id, run_id)
                .await?;
        }
        Ok(())
    }
    pub(crate) async fn export_client(
        &self,
        client: &Client,
        root: &WorkflowExecutionInfo,
    ) -> anyhow::Result<()> {
        if let Some((test, id)) = self.context()? {
            if root.run_id.as_deref().is_none_or(str::is_empty) {
                bail!("Direct-client capture requires a concrete producing run ID");
            }
            export_history_from_client(client.clone(), &test, &id, root.clone()).await?;
        }
        Ok(())
    }
}

impl CoreWfStarter {
    pub(crate) async fn export_history_for_id(
        &self,
        test_id: &str,
        replay_factory: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> anyhow::Result<()> {
        if env::var_os("TEMPORAL_TEST_HISTORY_STAGING_DIR").is_none() {
            return Ok(());
        }
        let namespace = self
            .initted_worker
            .get()
            .context("History capture requires an initialized worker")?
            .client
            .namespace();
        let root = WorkflowExecutionInfo::builder()
            .namespace(namespace)
            .workflow_id(workflow_id)
            .run_id(run_id)
            .build();
        self.export_history(test_id, replay_factory, Some(&root))
            .await
    }

    pub(crate) async fn export_history(
        &self,
        test_id: &str,
        replay_factory: &str,
        root: Option<&WorkflowExecutionInfo>,
    ) -> anyhow::Result<()> {
        if env::var_os("TEMPORAL_TEST_HISTORY_STAGING_DIR").is_none() {
            return Ok(());
        }
        let client = self
            .initted_worker
            .get()
            .context("History capture requires an initialized worker")?
            .client
            .clone();
        let root = root.cloned().unwrap_or_else(|| {
            WorkflowExecutionInfo::builder()
                .namespace(client.namespace())
                .workflow_id(self.get_wf_id())
                .build()
        });
        export_history_from_client(client, test_id, replay_factory, root).await
    }
}

async fn export_history_from_client(
    mut client: Client,
    test_id: &str,
    replay_factory: &str,
    root: WorkflowExecutionInfo,
) -> anyhow::Result<()> {
    let Some(destination) = env::var_os("TEMPORAL_TEST_HISTORY_STAGING_DIR") else {
        return Ok(());
    };
    // The launcher publishes staging only after the integration harness succeeds.
    if env::var_os("INTEG_TEMPORAL_DEV_SERVER_ON").is_none()
        || env::var_os("INTEG_TEST_SERVER_ON").is_some()
    {
        bail!("History capture requires cargo integ-test's local Temporal CLI server");
    }
    let destination = PathBuf::from(destination);
    let namespace = root.namespace;
    let execution = if let Some(run_id) = root.run_id {
        WorkflowExecution {
            workflow_id: root.workflow_id,
            run_id,
        }
    } else {
        client
            .describe_workflow_execution(
                DescribeWorkflowExecutionRequest {
                    namespace: namespace.clone(),
                    execution: Some(WorkflowExecution {
                        workflow_id: root.workflow_id,
                        run_id: String::new(),
                    }),
                }
                .into_request(),
            )
            .await?
            .into_inner()
            .workflow_execution_info
            .and_then(|info| info.execution)
            .context("DescribeWorkflowExecution did not return a concrete execution")?
    };
    let initial_run_id = execution.run_id.clone();
    let mut pending = vec![(namespace, execution)];
    let mut seen = HashSet::new();
    while let Some((namespace, execution)) = pending.pop() {
        if execution.run_id.is_empty() {
            bail!("History capture refuses an empty run ID");
        }
        if !seen.insert((namespace.clone(), execution.run_id.clone())) {
            continue;
        }
        let history = History {
            events: WorkflowExecutionInfo::builder()
                .namespace(namespace.clone())
                .workflow_id(execution.workflow_id.clone())
                .run_id(execution.run_id.clone())
                .build()
                .bind_untyped(client.clone())
                .fetch_history(Default::default())
                .into_events()
                .await?,
        };
        for event in &history.events {
            let successor = match event.attributes.as_ref() {
                Some(Attributes::ChildWorkflowExecutionStartedEventAttributes(attrs)) => {
                    if let Some(child) = &attrs.workflow_execution {
                        pending.push((attrs.namespace.clone(), child.clone()));
                    }
                    None
                }
                Some(Attributes::WorkflowExecutionCompletedEventAttributes(attrs)) => {
                    Some(&attrs.new_execution_run_id)
                }
                Some(Attributes::WorkflowExecutionFailedEventAttributes(attrs)) => {
                    Some(&attrs.new_execution_run_id)
                }
                Some(Attributes::WorkflowExecutionTimedOutEventAttributes(attrs)) => {
                    Some(&attrs.new_execution_run_id)
                }
                Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(attrs)) => {
                    Some(&attrs.new_execution_run_id)
                }
                _ => None,
            };
            if let Some(run_id) = successor.filter(|id| !id.is_empty()) {
                pending.push((
                    namespace.clone(),
                    WorkflowExecution {
                        workflow_id: execution.workflow_id.clone(),
                        run_id: run_id.clone(),
                    },
                ));
            }
        }
        let has_completed_task = history
            .events
            .iter()
            .any(|event| event.event_type() == EventType::WorkflowTaskCompleted);
        let closed = history.events.iter().any(|event| {
            matches!(
                event.event_type(),
                EventType::WorkflowExecutionCompleted
                    | EventType::WorkflowExecutionFailed
                    | EventType::WorkflowExecutionCanceled
                    | EventType::WorkflowExecutionTerminated
                    | EventType::WorkflowExecutionTimedOut
                    | EventType::WorkflowExecutionContinuedAsNew
            )
        });
        let workflow_type = history.events.iter().find_map(|event| {
            if let Some(Attributes::WorkflowExecutionStartedEventAttributes(attrs)) =
                &event.attributes
            {
                attrs.workflow_type.as_ref().map(|kind| kind.name.clone())
            } else {
                None
            }
        });
        let case_dir = destination.join(Uuid::new_v4().to_string());
        tokio::fs::create_dir_all(&case_dir).await?;
        let metadata = json!({
            "test_id": test_id,
            "parameter_instance": std::thread::current().name().unwrap_or(test_id),
            "replay_factory": replay_factory,
            "namespace": namespace,
            "workflow_id": execution.workflow_id,
            "run_id": execution.run_id,
            "initial_root": execution.run_id == initial_run_id,
            "root_run_id": initial_run_id,
            "workflow_type": workflow_type,
            "closed": closed,
            "exclusion": if has_completed_task { None } else {
                Some("no completed workflow task")
            },
        });
        if has_completed_task {
            tokio::fs::write(case_dir.join("history.json"), serde_json::to_vec(&history)?).await?;
        }
        tokio::fs::write(
            case_dir.join("capture.json"),
            serde_json::to_vec_pretty(&metadata)?,
        )
        .await?;
    }
    Ok(())
}
