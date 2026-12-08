use crate::common::{CoreWfStarter, eventually};
use futures_util::future::join_all;
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use temporalio_client::{
    NamespacedClient, UntypedWorkflow, WorkflowStartOptions, grpc::WorkflowService,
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
use tokio::join;
use tonic::IntoRequest;

struct BenchmarkActivity {
    completed: Arc<AtomicUsize>,
}

#[activities]
impl BenchmarkActivity {
    #[activity]
    async fn run(self: Arc<Self>, _ctx: ActivityContext) -> Result<(), ActivityError> {
        self.completed.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[workflow]
#[derive(Default)]
struct HundredActivityWorkflow;

#[workflow_methods]
impl HundredActivityWorkflow {
    #[run(name = "hundred_activity_db_benchmark")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        for _ in 0..100 {
            ctx.execute_activity(
                BenchmarkActivity::run,
                (),
                ActivityOptions::with_start_to_close_timeout(Duration::from_secs(30)).build(),
            )
            .await?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn hundred_activity_db_load_benchmark() {
    let Ok(workflow_count) = env::var("TEMPORAL_PROGRESS_BENCHMARK_WORKFLOWS") else {
        return;
    };
    let workflow_count: usize = workflow_count
        .parse()
        .expect("workflow count must be an integer");
    assert!(workflow_count > 0);
    let concurrency: usize = env::var("TEMPORAL_PROGRESS_BENCHMARK_CONCURRENCY")
        .unwrap_or_else(|_| "8".to_owned())
        .parse()
        .expect("concurrency must be an integer");
    assert!(concurrency > 0);
    let speculative = match env::var("TEMPORAL_PROGRESS_BENCHMARK_SPECULATIVE").as_deref() {
        Ok("true") => true,
        Ok("false") => false,
        _ => panic!("TEMPORAL_PROGRESS_BENCHMARK_SPECULATIVE must be true or false"),
    };

    let mut starter = CoreWfStarter::new("hundred_activity_db_benchmark");
    starter.workflow_options.task_timeout = Some(Duration::from_secs(1));
    starter.workflow_options.execution_timeout = Some(Duration::from_secs(180));
    let deployment_name = format!("deployment-{}", starter.get_task_queue());
    let version = WorkerDeploymentVersion::builder()
        .deployment_name(deployment_name.clone())
        .build_id("db-benchmark".to_owned())
        .build();
    starter.sdk_config.deployment_options = WorkerDeploymentOptions::new(version)
        .use_worker_versioning(true)
        .default_versioning_behavior(VersioningBehavior::Pinned)
        .build();
    starter
        .sdk_config
        .speculative_workflow_task_on_activity_completion = speculative;
    let completed = Arc::new(AtomicUsize::new(0));
    starter
        .sdk_config
        .register_activities(BenchmarkActivity {
            completed: completed.clone(),
        })
        .register_workflow::<HundredActivityWorkflow>()
        .unwrap();
    let mut worker = starter.worker().await;
    println!(
        "namespace_progress_capability={}",
        starter
            .get_core_worker()
            .await
            .get_namespace_capabilities()
            .workflow_progress_commit()
    );
    let client = starter.get_core_client().await;
    let shutdown = worker.inner_mut().shutdown_handle();
    let started_at = Instant::now();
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
                    version: format!("{deployment_name}.db-benchmark"),
                    conflict_token: deployment.conflict_token,
                    ..Default::default()
                }
                .into_request(),
            )
            .await
            .unwrap();

        let mut sample_id = None;
        for batch_start in (0..workflow_count).step_by(concurrency) {
            let mut workflow_ids = Vec::with_capacity(concurrency);
            for index in batch_start..(batch_start + concurrency).min(workflow_count) {
                let workflow_id = format!("{}-{index}", starter.get_wf_id());
                let mut options: WorkflowStartOptions = starter.workflow_options.clone();
                options.workflow_id = workflow_id.clone();
                client
                    .start_workflow(
                        UntypedWorkflow::new("hundred_activity_db_benchmark"),
                        RawValue::new(vec![]),
                        options,
                    )
                    .await
                    .unwrap();
                workflow_ids.push(workflow_id);
            }
            if sample_id.is_none() {
                sample_id = workflow_ids.first().cloned();
            }
            tokio::time::timeout(
                Duration::from_secs(60),
                join_all(workflow_ids.into_iter().map(|workflow_id| {
                    let client = client.clone();
                    async move {
                        client
                            .get_workflow_handle::<UntypedWorkflow>(&workflow_id)
                            .get_result(Default::default())
                            .await
                            .unwrap();
                    }
                })),
            )
            .await
            .expect("benchmark batch did not finish");
        }
        let history = client
            .get_workflow_handle::<UntypedWorkflow>(&sample_id.unwrap())
            .fetch_history(Default::default())
            .into_events()
            .await
            .unwrap();
        let workflow_tasks = history
            .iter()
            .filter(|event| event.event_type() == EventType::WorkflowTaskStarted)
            .count();
        assert!(
            if speculative {
                workflow_tasks == 1
            } else {
                workflow_tasks == 101
            },
            "unexpected Workflow Task count for speculative={speculative}: {workflow_tasks}"
        );
        println!("sample_workflow_tasks={workflow_tasks}");
        shutdown();
    };
    let ((), worker_result) = tokio::time::timeout(Duration::from_secs(240), async {
        join!(driver, worker.inner_mut().run())
    })
    .await
    .expect("benchmark did not finish");
    worker_result.unwrap();
    assert_eq!(completed.load(Ordering::Relaxed), workflow_count * 100);
    println!(
        "benchmark mode={} workflows={} activities={} elapsed_seconds={:.3}",
        if speculative { "on" } else { "off" },
        workflow_count,
        workflow_count * 100,
        started_at.elapsed().as_secs_f64()
    );
}
