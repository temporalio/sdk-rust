mod service;

use service::{GreetingInput, GreetingOutput, GreetingService};
use temporalio_client::{
    Client, ClientOptions, Connection, envconfig::LoadClientConfigProfileOptions,
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    Runtime, Worker, WorkerOptions, WorkflowContext, WorkflowResult,
    nexus::{
        NexusContext, TemporalNexusClient, TemporalOperationError, TemporalOperationResult,
        temporal_nexus_service_handler,
    },
};

const TASK_QUEUE: &str = "hello-nexus-handler";

struct GreetingHandlers;

#[temporal_nexus_service_handler(service = GreetingService)]
impl GreetingHandlers {
    #[temporal_operation]
    async fn greet_sync(
        &self,
        _ctx: NexusContext,
        _client: TemporalNexusClient,
        input: GreetingInput,
    ) -> Result<TemporalOperationResult<GreetingOutput>, TemporalOperationError> {
        Ok(TemporalOperationResult::Sync(GreetingOutput {
            message: format!("Hello {} from sync operation!", input.name),
        }))
    }

    #[temporal_operation]
    async fn greet_with_workflow(
        &self,
        _ctx: NexusContext,
        client: TemporalNexusClient,
        input: GreetingInput,
    ) -> Result<TemporalOperationResult<GreetingOutput>, TemporalOperationError> {
        // The greeting ID stays stable across retries without using the same workflow ID
        // for separate greetings to the same person.
        let workflow_id = format!("hello-nexus-greeting-{}", input.greeting_id);
        client
            .start_workflow(
                GreetingWorkflow::run,
                input,
                client.workflow_start_options(workflow_id).build(),
            )
            .await
    }
}

#[workflow]
#[derive(Default)]
struct GreetingWorkflow;

#[workflow_methods]
impl GreetingWorkflow {
    #[run]
    async fn run(
        _ctx: &mut WorkflowContext<Self>,
        input: GreetingInput,
    ) -> WorkflowResult<GreetingOutput> {
        Ok(GreetingOutput {
            message: format!("Hello {} from workflow run operation!", input.name),
        })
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
        .register_nexus_service(GreetingHandlers)?
        .register_workflow::<GreetingWorkflow>()?
        .build();
    let mut worker = Worker::new(&runtime, client, worker_options)?;
    println!("Handler worker started on task queue: {TASK_QUEUE}");
    worker.run().await?;
    Ok(())
}
