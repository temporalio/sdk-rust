mod service;

use anyhow::Context;
use service::{GreetingInput, GreetingOutput, GreetingService};
use std::time::Duration;
use temporalio_client::{
    Client, ClientOptions, Connection, WorkflowGetResultOptions, WorkflowStartOptions,
    envconfig::LoadClientConfigProfileOptions,
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    Runtime, Worker, WorkerOptions, WorkflowContext, WorkflowResult,
    nexus::{NexusOperationOptions, NexusServiceClientOptions},
};
use uuid::Uuid;

const ENDPOINT: &str = "hello-nexus-endpoint";
const TASK_QUEUE: &str = "hello-nexus-caller";

#[workflow]
#[derive(Default)]
struct CallerWorkflow;

#[workflow_methods]
impl CallerWorkflow {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        name: String,
    ) -> WorkflowResult<(GreetingOutput, GreetingOutput)> {
        let client = ctx.nexus_client(
            GreetingService,
            NexusServiceClientOptions::new(ENDPOINT).build(),
        );
        let input = GreetingInput {
            greeting_id: ctx.workflow_id().to_owned(),
            name,
        };
        let options = NexusOperationOptions::builder()
            .schedule_to_close_timeout(Duration::from_secs(30))
            .build();

        let sync_result = client
            .execute(GreetingService::greet_sync, input.clone(), options.clone())
            .await?;
        let handle = client
            .start(GreetingService::greet_with_workflow, input, options)
            .await?;
        let workflow_result = handle.result().await?;

        Ok((sync_result, workflow_result))
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let (conn_opts, client_opts) =
        ClientOptions::load_from_config(LoadClientConfigProfileOptions::default())?;
    let connection = Connection::connect(conn_opts).await?;
    let client = Client::new(connection, client_opts)?;

    let worker_options = WorkerOptions::new(TASK_QUEUE)
        .register_workflow::<CallerWorkflow>()?
        .build();
    let worker = Worker::new(&runtime, client.clone(), worker_options)?;
    let handle = client
        .start_workflow(
            CallerWorkflow::run,
            "world".to_owned(),
            WorkflowStartOptions::new(TASK_QUEUE, format!("hello-nexus-caller-{}", Uuid::new_v4()))
                .build(),
        )
        .await?;

    let mut result = None;
    worker
        .run_until(async {
            result = Some(handle.get_result(WorkflowGetResultOptions::default()).await);
        })
        .await?;
    let (sync_result, workflow_result) =
        result.context("caller worker shut down before the workflow finished")??;
    println!("{}", sync_result.message);
    println!("{}", workflow_result.message);
    Ok(())
}
