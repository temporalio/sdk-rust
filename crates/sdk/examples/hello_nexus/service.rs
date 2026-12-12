use nexus_rpc::service;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct GreetingInput {
    pub(crate) greeting_id: String,
    pub(crate) name: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct GreetingOutput {
    pub(crate) message: String,
}

#[service(name = "GreetingService")]
pub(crate) trait GreetingService {
    #[operation(name = "greet-sync")]
    fn greet_sync(input: GreetingInput) -> GreetingOutput;

    #[operation(name = "greet-with-workflow")]
    fn greet_with_workflow(input: GreetingInput) -> GreetingOutput;
}
