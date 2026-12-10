mod workflows;

use std::env;
use temporalio_aws_lambda_worker::{LambdaWorker, otel::LambdaOpenTelemetryOptions};
use temporalio_common::worker::WorkerDeploymentVersion;
use workflows::{GreetingActivities, GreetingWorkflow};

#[tokio::main]
async fn main() -> Result<(), lambda_runtime::Error> {
    lambda_runtime::tracing::init_default_subscriber();
    let version = WorkerDeploymentVersion::builder()
        .deployment_name(env::var("TEMPORAL_DEPLOYMENT_NAME")?)
        .build_id(env::var("TEMPORAL_BUILD_ID")?)
        .build();
    let mut options = LambdaWorker::worker_options("");
    options
        .register_workflow::<GreetingWorkflow>()?
        .register_activities(GreetingActivities);
    LambdaWorker::builder(version, options)
        .open_telemetry(LambdaOpenTelemetryOptions::default())
        .build()?
        .run()
        .await
}
