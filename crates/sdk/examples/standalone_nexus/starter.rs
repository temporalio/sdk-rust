#[path = "../hello_nexus/service.rs"]
mod service;

use futures::TryStreamExt;
use service::{GreetingInput, GreetingOutput, GreetingService};
use std::time::Duration;
use temporalio_client::{
    Client, ClientOptions, Connection, envconfig::LoadClientConfigProfileOptions,
    nexus::NexusOperationStartOptions,
};
use uuid::Uuid;

const ENDPOINT: &str = "standalone-nexus-endpoint";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (conn_opts, client_opts) =
        ClientOptions::load_from_config(LoadClientConfigProfileOptions::default())?;
    let connection = Connection::connect(conn_opts).await?;
    let client = Client::new(connection, client_opts)?;
    let nexus = client.nexus_client(GreetingService, ENDPOINT);

    let greeting_id = Uuid::new_v4();
    let input = GreetingInput {
        greeting_id: greeting_id.to_string(),
        name: "world".to_owned(),
    };
    let sync_id = format!("standalone-nexus-sync-{greeting_id}");
    let result = nexus
        .execute(
            GreetingService::greet_sync,
            input.clone(),
            NexusOperationStartOptions::new(&sync_id)
                .schedule_to_close_timeout(Duration::from_secs(30))
                .build(),
        )
        .await?;
    println!("Synchronous result: {}", result.message);

    let existing = client.get_nexus_operation_handle::<GreetingOutput>(sync_id, None)?;
    println!(
        "Result from existing handle: {}",
        existing.result().await?.message
    );

    let handle = nexus
        .start(
            GreetingService::greet_with_workflow,
            input,
            NexusOperationStartOptions::new(format!("standalone-nexus-workflow-{greeting_id}"))
                .schedule_to_close_timeout(Duration::from_secs(30))
                .build(),
        )
        .await?;
    println!(
        "Started workflow-backed operation: {}",
        handle.operation_id()
    );
    println!("Workflow-backed result: {}", handle.result().await?.message);

    let query = format!("Endpoint = '{ENDPOINT}'");
    let mut operations = client.list_nexus_operations(&query, Default::default());
    println!("Visible operations:");
    while let Some(operation) = operations.try_next().await? {
        println!("  {}: {:?}", operation.operation_id(), operation.status());
    }
    let count = client
        .count_nexus_operations(&query, Default::default())
        .await?;
    println!("Total visible Nexus operations: {}", count.count);
    Ok(())
}
