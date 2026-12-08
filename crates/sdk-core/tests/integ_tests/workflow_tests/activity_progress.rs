use crate::common::{
    CoreWfStarter, activity_functions::StdActivities, eventually, get_integ_server_options,
};
use anyhow::anyhow;
use std::{
    env,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use temporalio_client::{
    Client, ClientOptions, Connection, NamespacedClient, UntypedWorkflow, grpc::WorkflowService,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::temporal::api::{
        enums::v1::EventType,
        workflowservice::v1::{
            DescribeWorkerDeploymentRequest, SetWorkerDeploymentCurrentVersionRequest,
        },
    },
    worker::{VersioningBehavior, WorkerDeploymentOptions, WorkerDeploymentVersion},
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityOptions, WorkflowContext, WorkflowResult,
    activities::{ActivityContext, ActivityError},
};
use tokio::{join, sync::Notify};
use tonic::IntoRequest;

struct HeldPrecommitActivity {
    started: Arc<Notify>,
    release: Arc<Notify>,
    executions: Arc<std::sync::atomic::AtomicUsize>,
}

#[activities]
impl HeldPrecommitActivity {
    #[activity]
    async fn held(self: Arc<Self>, ctx: ActivityContext) -> Result<(), ActivityError> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        ctx.record_heartbeat("before handoff").await?;
        self.started.notify_one();
        self.release.notified().await;
        ctx.record_heartbeat("after handoff").await?;
        Ok(())
    }
}

#[workflow]
#[derive(Default)]
struct CachedProgressActivityChain;

#[workflow_methods]
impl CachedProgressActivityChain {
    #[run(name = "cached_progress_activity_chain")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.try_execute_locally(async {
            ctx.execute_activity(
                HeldPrecommitActivity::held,
                (),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30)).build(),
            )
            .await?;
            let result = ctx
                .execute_activity(
                    StdActivities::echo,
                    "B".to_owned(),
                    ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30)).build(),
                )
                .await?;
            assert_eq!(result, "B");
            ctx.timer(Duration::from_millis(25)).await;
            Ok(())
        })
        .await
    }
}

#[workflow]
#[derive(Default)]
struct OrdinaryProgressActivityChain;

#[workflow_methods]
impl OrdinaryProgressActivityChain {
    #[run(name = "ordinary_progress_activity_chain")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.execute_activity(
            HeldPrecommitActivity::held,
            (),
            ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30)).build(),
        )
        .await?;
        let result = ctx
            .execute_activity(
                StdActivities::echo,
                "B".to_owned(),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30)).build(),
            )
            .await?;
        assert_eq!(result, "B");
        Ok(())
    }
}

#[tokio::test]
async fn ordinary_activity_progress_uses_worker_option_without_workflow_scope() {
    if env::var("TEMPORAL_PROGRESS_SERVER").is_err() {
        return;
    }
    cached_activity_progress_chain(None, true, false).await;
}

#[tokio::test]
async fn activity_progress_takes_precedence_over_speculative_activities_and_timers() {
    if env::var("TEMPORAL_PROGRESS_SERVER").is_err() {
        return;
    }
    cached_activity_progress_chain(None, true, true).await;
}

#[tokio::test]
async fn cached_activity_progress_is_disabled_by_namespace() {
    let Ok(namespace) = env::var("TEMPORAL_PROGRESS_DISABLED_NAMESPACE") else {
        return;
    };
    cached_activity_progress_chain(Some(namespace), true, true).await;
}

#[tokio::test]
async fn cached_activity_progress_is_disabled_by_worker() {
    if env::var("TEMPORAL_PROGRESS_SERVER").is_err() {
        return;
    }
    cached_activity_progress_chain(None, false, true).await;
}

async fn cached_activity_progress_chain(
    disabled_namespace: Option<String>,
    worker_opted_in: bool,
    scoped: bool,
) {
    let wf_name = if scoped {
        "cached_progress_activity_chain"
    } else {
        "ordinary_progress_activity_chain"
    };
    let namespace_disabled = disabled_namespace.is_some();
    let client = if let Some(namespace) = disabled_namespace {
        let connection = Connection::connect(get_integ_server_options())
            .await
            .unwrap();
        Some(Client::new(connection, ClientOptions::new(namespace).build()).unwrap())
    } else {
        None
    };
    let mut starter = CoreWfStarter::new_with_overrides(wf_name, None, client);
    starter.workflow_options.task_timeout = Some(Duration::from_secs(3));
    let deployment_name = format!("deployment-{}", starter.get_task_queue());
    let version = WorkerDeploymentVersion::builder()
        .deployment_name(deployment_name.clone())
        .build_id("progress-test".to_owned())
        .build();
    starter.sdk_config.deployment_options = WorkerDeploymentOptions::new(version)
        .use_worker_versioning(true)
        .default_versioning_behavior(VersioningBehavior::Pinned)
        .build();
    starter
        .sdk_config
        .speculative_workflow_task_on_activity_completion = worker_opted_in;
    starter.sdk_config.use_workflow_task_lease = worker_opted_in;
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    starter
        .sdk_config
        .register_activities(HeldPrecommitActivity {
            started: started.clone(),
            release: release.clone(),
            executions: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        })
        .register_activities(StdActivities)
        .register_workflow::<CachedProgressActivityChain>()
        .unwrap()
        .register_workflow::<OrdinaryProgressActivityChain>()
        .unwrap();
    let mut worker = starter.worker().await;
    let client = starter.get_core_client().await;
    let shutdown = worker.inner_mut().shutdown_handle();
    let driver = async {
        let deployment = eventually(
            async || {
                client
                    .connection()
                    .clone()
                    .describe_worker_deployment(
                        DescribeWorkerDeploymentRequest {
                            namespace: client.namespace(),
                            deployment_name: deployment_name.clone(),
                        }
                        .into_request(),
                    )
                    .await
            },
            Duration::from_secs(10),
        )
        .await
        .unwrap()
        .into_inner();
        #[allow(deprecated)]
        client
            .connection()
            .clone()
            .set_worker_deployment_current_version(
                SetWorkerDeploymentCurrentVersionRequest {
                    namespace: client.namespace(),
                    deployment_name: deployment_name.clone(),
                    version: format!("{deployment_name}.progress-test"),
                    conflict_token: deployment.conflict_token,
                    ..Default::default()
                }
                .into_request(),
            )
            .await
            .unwrap();
        client
            .start_workflow(
                UntypedWorkflow::new(wf_name),
                RawValue::new(vec![]),
                starter.workflow_options.clone(),
            )
            .await
            .unwrap();
        let handle = client.get_workflow_handle::<UntypedWorkflow>(starter.get_wf_id());
        tokio::time::timeout(Duration::from_secs(10), started.notified())
            .await
            .expect("progress activity A did not start");
        eventually(
            || async {
                let events = handle
                    .fetch_history(Default::default())
                    .into_events()
                    .await?;
                events
                    .iter()
                    .any(|event| event.event_type() == EventType::WorkflowTaskCompleted)
                    .then_some(())
                    .ok_or_else(|| anyhow!("initial Workflow Task has not completed"))
            },
            Duration::from_secs(15),
        )
        .await
        .unwrap();
        release.notify_one();
        tokio::time::timeout(
            Duration::from_secs(10),
            starter.wait_for_default_wf_finish(),
        )
        .await
        .expect("progress workflow did not finish")
        .unwrap();
        shutdown();
    };
    let ((), result) = tokio::time::timeout(Duration::from_secs(30), async {
        join!(driver, worker.inner_mut().run())
    })
    .await
    .unwrap();
    result.unwrap();
    let history = starter.get_history().await;
    let types: Vec<_> = history
        .events
        .iter()
        .map(|event| event.event_type())
        .collect();
    if worker_opted_in {
        let initial_completion = types
            .iter()
            .position(|&t| t == EventType::WorkflowTaskCompleted);
        let first_activity = types
            .iter()
            .position(|&t| t == EventType::ActivityTaskScheduled);
        assert!(
            matches!((initial_completion, first_activity), (Some(wft), Some(activity)) if wft < activity)
        );
    }
    if namespace_disabled || !worker_opted_in {
        assert!(
            types
                .iter()
                .filter(|event| **event == EventType::WorkflowTaskCompleted)
                .count()
                > 1,
            "a disabled namespace or worker should process activity results through Workflow Tasks: {types:?}"
        );
        return;
    }
    let expected = if scoped {
        vec![
            EventType::WorkflowExecutionStarted,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
            EventType::WorkflowTaskCompleted,
            EventType::ActivityTaskScheduled,
            EventType::ActivityTaskStarted,
            EventType::ActivityTaskCompleted,
            EventType::ActivityTaskScheduled,
            EventType::ActivityTaskStarted,
            EventType::ActivityTaskCompleted,
            EventType::TimerStarted,
            EventType::TimerFired,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
            EventType::WorkflowTaskCompleted,
            EventType::WorkflowExecutionCompleted,
        ]
    } else {
        vec![
            EventType::WorkflowExecutionStarted,
            EventType::WorkflowTaskScheduled,
            EventType::WorkflowTaskStarted,
            EventType::WorkflowTaskCompleted,
            EventType::ActivityTaskScheduled,
            EventType::ActivityTaskStarted,
            EventType::ActivityTaskCompleted,
            EventType::ActivityTaskScheduled,
            EventType::ActivityTaskStarted,
            EventType::ActivityTaskCompleted,
            EventType::WorkflowExecutionCompleted,
        ]
    };
    assert_eq!(types, expected);
    assert_eq!(history.events[7].last_processed_event_id, 7);
    assert_eq!(history.events[10].last_processed_event_id, 10);
}
