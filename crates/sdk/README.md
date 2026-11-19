# Temporal Rust SDK

[![crates.io](https://img.shields.io/crates/v/temporalio-sdk.svg)](https://crates.io/crates/temporalio-sdk)
[![docs.rs](https://docs.rs/temporalio-sdk/badge.svg)](https://docs.rs/temporalio-sdk)

This crate contains the Temporal Rust SDK. The SDK is built on top of Core and provides a native
Rust experience for writing Temporal workflows and activities.

## Quick Start

### Activities

Activities are defined using the `#[activities]` and `#[activity]` macros:

```rust
use temporalio_macros::activities;
use temporalio_sdk::activities::{ActivityContext, ActivityError};
use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};

struct MyActivities {
    counter: AtomicUsize,
}

#[activities]
impl MyActivities {
    #[activity]
    pub async fn greet(_ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
        Ok(format!("Hello, {}!", name))
    }

    // Activities can also use shared state via Arc<Self>
    #[activity]
    pub async fn increment(self: Arc<Self>, _ctx: ActivityContext) -> Result<u32, ActivityError> {
        Ok(self.counter.fetch_add(1, Ordering::Relaxed) as u32)
    }
}
```

### Workflows

Workflows are defined using the `#[workflow]` and `#[workflow_methods]` macros:

```rust
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{WorkflowContext, WorkflowContextView, WorkflowResult};
use std::time::Duration;

#[workflow]
pub struct GreetingWorkflow {
    name: String,
}

#[workflow_methods]
impl GreetingWorkflow {
    #[init]
    fn new(_ctx: &WorkflowContextView, name: String) -> Self {
        Self { name }
    }

    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
        let name = ctx.state(|s| s.name.clone());

        // Execute an activity
        let greeting = ctx.execute_activity(
            MyActivities::greet,
            name,
            ActivityOptions::start_to_close_timeout(Duration::from_secs(10))
        )?.await?;

        Ok(greeting)
    }
}
```

### Running a Worker

The simplest way to configure a connection is with environment variables and/or a `temporal.toml`
config file. See the [`envconfig` module docs](https://docs.rs/temporalio-client/latest/temporalio_client/envconfig/) for supported variables and
the TOML format.

```rust
use temporalio_client::{Client, ClientOptions, Connection, envconfig::LoadClientConfigProfileOptions};
use temporalio_sdk::{Runtime, Worker, WorkerOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = Runtime::from_current_tokio(Default::default())?;
    let (conn_options, client_options) = ClientOptions::load_from_config(
        LoadClientConfigProfileOptions::default()
    )?;
    let connection = Connection::connect(conn_options).await?;
    let client = Client::new(connection, client_options)?;

    let worker_options = WorkerOptions::new("my-task-queue")
        .register_activities(MyActivities { counter: Default::default() })
        .register_workflow::<GreetingWorkflow>()?
        .build();

    Worker::new(&runtime, client, worker_options)?.run().await?;
    Ok(())
}
```

### Testing

Enable the `testing` feature to run activities directly or start an isolated Temporal CLI dev
server for workflow tests.

Activity test inputs and outputs are ordinary Rust values. Register an activity implementer when
testing an instance activity:

```rust
let env = ActivityEnvironment::builder()
    .register_activities(MyActivities { counter: Default::default() })
    .build();

assert_eq!(env.run(MyActivities::greet, "Rust".to_owned()).await?, "Hello, Rust!");
```

Workflow tests can use a local server with the normal client and worker APIs. Local environments
own their server and expose a consuming shutdown method:

```rust
let env = WorkflowEnvironment::start_local(LocalWorkflowEnvironmentOptions::default()).await?;
let client = env.client().clone();
// Construct workflow starters and workers with `client`.
env.shutdown().await?;
```

## Crate Features

The SDK enables a few convenience integrations by default. Users who want a smaller dependency
graph can disable defaults and opt back into the integrations they use.

- `envconfig`: Support for loading connection settings from environment variables and `temporal.toml` files. |
- `prometheus`: The Prometheus metrics exporter for `temporalio_common::telemetry`. |
- `otel`: The OpenTelemetry metrics exporter for `temporalio_common::telemetry`. |
- `opentelemetry`: Experimental OpenTelemetry tracing and cross-SDK W3C trace-context propagation. Requires the `experimental` feature. |
- `experimental`: Rust SDK, client, and Workflow APIs that are still under development and may change or be removed. |
- `testing`: The `testing` module, direct activity test support, and local Temporal CLI dev-server lifecycle management. |
- `dynamic-tls`: Dynamic mTLS client-certificate resolution for transparent certificate rotation. |
- `wasm-workflows`: Experimental support for WebAssembly workflow components through Wasmtime for workers and workflow replay. Requires Rust 1.97 or later; the SDK otherwise supports Rust 1.92. |

### OpenTelemetry tracing

Enable both the `experimental` and `opentelemetry` features. Configure an OpenTelemetry tracer
provider. Add the plugin to the Temporal client. Workers that use the client automatically get the
worker interceptors.

```rust,no_run
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::SdkTracerProvider;
use temporalio_client::ClientOptions;
use temporalio_sdk::opentelemetry::{OpenTelemetryPlugin, WorkflowIdGenerator};

let tracer_provider = SdkTracerProvider::builder()
    .with_id_generator(WorkflowIdGenerator::default())
    .build();
let plugin = OpenTelemetryPlugin::builder()
    .tracer(tracer_provider.tracer("temporalio-sdk"))
    .build();

let client_options = ClientOptions::new("default")
    .plugin(plugin)
    .build();
# let _ = client_options;
# tracer_provider.shutdown().unwrap();
```

By default, the plugin uses the OpenTelemetry global tracer. It propagates W3C Trace Context and W3C
Baggage in the cross-SDK `_tracer-data` Temporal header. The application controls the tracer
provider and exporters. The application is also responsible for flushing and shutting down these
components. Use `OpenTelemetryPlugin::builder()` to set a tracer or propagator for this plugin.
The builder returns a `SimplePlugin` when you call `build()`.

Use `WorkflowIdGenerator` in the tracer provider for Workflow spans. If application Workflow code
creates spans, also wrap each span processor in `WorkflowSpanProcessor`. These types keep span IDs
the same during execution and replay. They do not export application spans that start during
replay.

The integration traces client calls, Workflow execution, Workflow message handlers, and Activity
execution. It also traces Workflow calls to Activities, local Activities, child Workflows, and
Signals. The integration propagates context through Continue-as-New.

## Workflows in detail

Workflows are the core abstraction in Temporal. They are defined as structs with associated methods:

- **`#[init]`** (optional) - Constructor that receives initial input
- **`#[run]`** (required) - Main workflow logic, must be async
- **`#[signal]`** - Handlers for external signals (sync or async)
- **`#[query]`** - Read-only handlers for querying workflow state (must be sync)
- **`#[update]`** - Handlers that can mutate state and return a result (sync or async)

`#[run]`, `#[signal]`, `#[query]`, and `#[update]` all accept an optional `name` parameter to specify the name of the method. If not specified, the name of the method will be used.

Sync signals and updates are able to mutate state directly. Async methods must mutate state through
the context with `state()` or `state_mut()`.

```rust
#[workflow]
pub struct MyWorkflow {
    values: Vec<u32>,
}

#[workflow_methods]
impl MyWorkflow {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<Vec<u32>> {
        // Wait until we have at least 3 values
        ctx.wait_condition(|s| s.values.len() >= 3)
            .await?;
        Ok(ctx.state(|s| s.values.clone()))
    }

    #[signal(name = "add_value")]
    fn push_value(&mut self, _ctx: &mut WorkflowContext<Self>, value: u32) {
        self.values.push(value);
    }

    #[query]
    fn get_values(&self, _ctx: &WorkflowContextView) -> Vec<u32> {
        self.values.clone()
    }

    #[update]
    async fn add_wait_return(ctx: &mut WorkflowContext<Self>, value: u32) -> Vec<u32> {
        ctx.state_mut(|s| s.values.push(value));
        ctx.timer(Duration::from_secs(1)).await;
        ctx.state(|s| s.values.clone())
    }
}
```

### Workflow Logic Constraints

Workflow code must be deterministic. This means:

- No direct I/O operations (use activities instead)
- No threading or random number generation
- No access to system time (use `ctx.workflow_time()` instead)
- No global mutable state
- **Do not use `tokio` or `futures` concurrency primitives directly in workflow code.** Many of them
  (e.g. `tokio::select!`, `tokio::spawn`, `futures::select!`) introduce nondeterministic behavior
  that will break workflow replay. Instead, use the deterministic wrappers provided in
  `temporalio_sdk::workflows`:
  - `select!` — deterministic select (polls in declaration order)
  - `join!` — deterministic join for a fixed number of futures
  - `join_all` — deterministic join for a dynamic collection of futures

### Runtime Nondeterminism Detection

The Rust SDK includes a runtime nondeterminism detector that monitors async wake sources inside
workflow code. It is **enabled by default** and can be disabled via
`WorkerOptions::detect_nondeterministic_futures(false)`.

**How it works:** The SDK tracks which async wake-ups originate from SDK-provided primitives (timers,
activities, child workflows, etc.) versus external sources. When a non-SDK wake is detected, the
workflow task is failed with a descriptive error.

**What it catches:**

- `tokio::time::sleep` / `tokio::time::interval` -- use `ctx.timer()` instead
- `tokio::net` / `tokio::fs` / any async IO -- perform IO in activities, not workflows
- `tokio::spawn` -- do not spawn tasks from workflow code
- `std::thread::spawn` with async channels -- all cross-thread wakes are flagged
- Direct use of `tokio::sync` channels (oneshot, mpsc, watch) -- use `ctx.state_mut()` +
  `ctx.wait_condition()` for inter-future coordination instead

**Detection timing:** Detection is based on observing non-SDK wake sources. Because these wakes fire
asynchronously (e.g., a tokio timer fires after the activation that started it), the failure is
typically reported on the *next* workflow task, not the one that introduced the nondeterministic
code. The workflow task that started the operation completes normally; the subsequent task fails
with the detection error. The server then retries from that point.

**What it does NOT catch:**

- `futures::select!` without `biased` -- randomizes poll order within a single poll. Use
  `workflows::select!` or `futures::select! { biased; ... }` for deterministic ordering
- Any combinator that only affects the order in which ready futures are polled
- Purely synchronous nondeterminism (e.g., `std::time::SystemTime::now()`, `rand::random()`)

**Disabling detection:** Set `detect_nondeterministic_futures(false)` on `WorkerOptions`. This may
be useful during migration or for advanced users who understand the determinism constraints and want
to use patterns that trigger false positives.

### Timers

```rust
// Wait for a duration
ctx.timer(Duration::from_secs(60)).await;
```

### Child Workflows

```rust
let started = ctx
    .start_child_workflow(
        MyChildWorkflow::run,
        "input",
        ChildWorkflowOptions::workflow_id("child-1".to_string()),
    )
    .await?;
let result = started.result().await?;
```

### Continue-As-New

```rust
// To continue as new, use the workflow context helper and propagate the termination
ctx.continue_as_new(&new_input, ContinueAsNewOptions::default())?;
```

### Patching (Versioning)

Use patching to safely evolve workflow logic:

```rust
if ctx.patched("my-patch-id") {
    // New code path
} else {
    // Old code path (for existing workflows)
}
```

### Nexus Operations

Enable the `experimental` feature to call Nexus services from workflows with typed input and output.
Service definitions use the [Nexus Rust SDK](https://crates.io/crates/nexus-rpc).
Add it as a dependency:

```toml
nexus-rpc = "0.1.0"
```

```rust
use nexus_rpc::service;
use temporalio_sdk::nexus::{
    NexusOperationOptions, NexusServiceClientOptions,
};

#[service(name = "payments")]
pub trait PaymentService {
    #[operation(name = "charge")]
    fn charge(input: String) -> String;
}

let payments = ctx.nexus_client(
    PaymentService,
    NexusServiceClientOptions::new("payments-endpoint").build(),
);

let receipt: String = payments
    .execute(PaymentService::charge, input, NexusOperationOptions::default())
    .await?;

let handle = payments
    .start(PaymentService::charge, another_input, NexusOperationOptions::default())
    .await?;
handle.cancel();
let receipt = handle.result().await?;
```

The `nexus_client` call returns a `NexusServiceClient` bound to the service and endpoint.
The `#[service]` macro generates the `PaymentService::charge` value passed to `execute` or `start`.
It identifies the operation and its service, input, and output types, so mismatched calls are rejected
at compile time. `start` waits for the operation to be acknowledged; the handle exposes
`operation_token()` (`None` for synchronous operations),
`cancel()`, and a typed `result()`. Cancellation can race with completion. Options include timeouts,
cancellation behavior, and a cancellation token; absent a token, workflow cancellation is inherited.
Nexus request headers can be set by workflow interceptors, not by the typed call options.

Calls use the workflow's payload and failure converters, with payload codecs applied at the worker
boundary. Service and operation wire names are recorded in history, so changing them in existing
workflow code requires the same replay-safe versioning as other command changes.
`NexusOperationError::Failed` retains a `NexusOperationFailureError`; use `operation_failure()` to
inspect its metadata and normalized reason, and `as_cancelled()` / `as_timeout()` to classify it.
`NexusOperationError::Serialization` reports input or result conversion errors.
The endpoint must already exist in the server's endpoint registry.

#### Serving a Nexus service

Register a handler to serve Nexus tasks on a worker. Handler method names refer to the typed
operation markers on the service, including any wire-name overrides in its definition.

```rust
use temporalio_sdk::nexus::{
    NexusContext, TemporalNexusClient, TemporalOperationError, TemporalOperationResult,
    temporal_nexus_service_handler,
};

struct PaymentHandlers;

#[temporal_nexus_service_handler(service = PaymentService)]
impl PaymentHandlers {
    #[temporal_operation]
    async fn charge(
        &self,
        _ctx: NexusContext,
        client: TemporalNexusClient,
        input: String,
    ) -> Result<TemporalOperationResult<String>, TemporalOperationError> {
        let workflow_id = format!("charge-{input}");
        client
            .start_workflow(
                ChargeWorkflow::run,
                input,
                client.workflow_start_options(workflow_id).build(),
            )
            .await
    }
}

let options = WorkerOptions::new("payments")
    .register_nexus_service(PaymentHandlers)?
    .register_workflow::<ChargeWorkflow>()?
    .build();
```

Request metadata, including headers, request ID, deadline, and cancellation, is available on the
`NexusInfo` returned by `ctx.info()`. Return `TemporalOperationResult::Sync(output)`
for a synchronous result, or use `client.start_workflow`
to attach the Nexus completion callback to a typed workflow. `client.workflow_start_options`
uses the task queue of the worker serving the Nexus request. To start on a different queue,
build the options with `WorkflowStartOptions::new(task_queue, workflow_id)` instead.
Nexus polling is enabled only when services are registered.

To wrap start and cancel requests across services, register a `NexusOperationInboundInterceptor`
with `WorkerOptions::nexus_operation_inbound_interceptor`.

Return `nexus_rpc::OperationError::failed(...)` or `OperationError::canceled(...)` through
`TemporalOperationError` for terminal operation outcomes. Both support `with_source` to preserve an
application cause and its details. `nexus_rpc::HandlerError` retains its error type, optional cause,
and retry override. Unexpected implementation errors are retryable handler failures; direct
application failures retain their non-retryable override as `INTERNAL` handler failures.

## Activities in detail

Use Activities to perform side effects like I/O operations, API calls, or any non-deterministic
work.

### Error Handling

Activities return `Result<T, ActivityError>` with the following error types:

- **`ActivityError::Application`** - Application failure metadata is carried by `ApplicationFailure`
- **`ActivityError::Cancelled`** - Activity was cancelled
- **`ActivityError::WillCompleteAsync`** - Activity will complete asynchronously

### Local Activities

For short-lived activities that you want to run on the same worker as the workflow:

```rust
ctx.execute_local_activity(
    MyActivities::quick_operation,
    input,
    LocalActivityOptions {
        schedule_to_close_timeout: Some(Duration::from_secs(5)),
        ..Default::default()
    }
)?.await?;
```

## Cancellation

Workflow operations inherit the workflow's root cancellation token by default. This includes
timers, activities, local activities, child workflows, signals, Nexus operations, and wait
conditions. Long-running activities should heartbeat with `ctx.record_heartbeat(...)` to ensure they
receive cancellation notifications and report progress.

```rust
// Condition waits inherit workflow cancellation.
ctx.wait_condition(|state| state.ready).await?;

// A child token cancels a related group of operations together.
let group = ctx.cancellation_token().child_token();
let timer = ctx.timer(TimerOptions {
    duration: Duration::from_secs(60),
    cancellation_token: Some(group.clone()),
    ..Default::default()
});
group.cancel_with_reason("no longer needed");

// A newly-created token is detached, which is useful for cleanup after workflow cancellation.
let cleanup_token = WorkflowCancellationToken::new();
let mut cleanup_options = ActivityOptions::start_to_close_timeout(Duration::from_secs(10));
cleanup_options.cancellation_token = Some(cleanup_token);
ctx.execute_activity(MyActivities::cleanup, (), cleanup_options).await?;
```

## Worker Configuration

Workers can be configured with various options:

```rust
let worker_options = WorkerOptions::new("task-queue")
    .max_cached_workflows(1000)           // Workflow cache size
    .workflow_task_poller_behavior(...)   // Polling configuration
    .activity_task_poller_behavior(...)
    .graceful_shutdown_period(Duration::from_secs(30))
    .register_activities(my_activities)
    .register_workflow::<MyWorkflow>()?
    .build();
```

## Workflow Replay

`WorkflowReplayer` checks whether workflow code remains compatible with recorded workflow
histories. Histories can come from directly from a workflow handle or from JSON:

```rust
use temporalio_client::WorkflowHistory;
use temporalio_sdk::workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions};

let replayer = WorkflowReplayer::new(
    WorkflowReplayerOptions::new()
        .register_workflow::<MyWorkflow>()?
        .build(),
)?;
let saved_history = std::fs::read("workflow-history.json")?;
let history = WorkflowHistory::from_json(&saved_history)?;

replayer.replay_workflow(history).await?;
```


## Using the Client

The `temporalio_client` crate provides a client for interacting with the Temporal service. You can
use it to start workflows and communicate with running workflows via signals, queries, and updates,
among other operations.

### Connecting and Starting Workflows

```rust
use temporalio_client::{
    Client, ClientOptions, Connection,
    envconfig::LoadClientConfigProfileOptions,
    WorkflowOptions, GetWorkflowResultOptions,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (conn_options, client_options) = ClientOptions::load_from_config(
        LoadClientConfigProfileOptions::default()
    )?;
    let connection = Connection::connect(conn_options).await?;
    let client = Client::new(connection, client_options);

    // Start a workflow
    let handle = client.start_workflow(
        GreetingWorkflow::run,
        "World".to_string(),
        WorkflowOptions::new("my-task-queue", "greeting-workflow-1").build()
    ).await?;

    // Wait for the result
    let result = handle.get_result(GetWorkflowResultOptions::default()).await?;

    Ok(())
}
```

### Signals, Queries, and Updates

Once you have a workflow handle, you can interact with the running workflow:

```rust
use temporalio_client::{
    SignalOptions, QueryOptions, UpdateOptions,
    StartUpdateOptions,
    UntypedSignal,
};
use temporalio_common::data_converters::{PayloadConverter, RawValue};

// Get a handle to an existing workflow (or use one from start_workflow)
let handle = client.get_workflow_handle::<MyWorkflow>("workflow-id");

// --- Signals (fire-and-forget messages) ---
handle.signal(MyWorkflow::push_value, 42, SignalOptions::default()).await?;

// --- Queries (read workflow state) ---
let values = handle
    .query(MyWorkflow::get_values, (), QueryOptions::default())
    .await?;

// --- Updates (modify state and get a result) ---
let values = handle
    .execute_update(MyWorkflow::add_wait_return, 100, UpdateOptions::default())
    .await?;

// Start an update and wait for acceptance only
let update_handle = handle
    .start_update(
        MyWorkflow::add_wait_return,
        50,
        StartUpdateOptions::default()
    )
    .await?;
update_handle.get_result().await?;

// --- Untyped interactions (when types aren't known at compile time) ---
let pc = PayloadConverter::serde_json();
handle
    .signal(
        UntypedSignal::new("increment"),
        RawValue::from_value(&25i32, &pc),
        SignalOptions::default(),
    )
    .await?;
// UntypedQuery and UntypedUpdate work similarly
```

### Cancelling and Terminating Workflows

```rust
use temporalio_client::{CancelWorkflowOptions, TerminateWorkflowOptions};

// Request cancellation (workflow can handle this gracefully)
handle.cancel(CancelWorkflowOptions::builder().reason("No longer needed").build()).await?;

// Terminate immediately (workflow cannot intercept this)
handle.terminate(TerminateWorkflowOptions::builder().reason("Emergency shutdown").build()).await?;
```

### Listing Workflows

```rust
use temporalio_client::ListWorkflowsOptions;
use futures_util::StreamExt;

let mut stream = client.list_workflows(
    "WorkflowType = 'GreetingWorkflow'",
    ListWorkflowsOptions::builder().limit(10).build()
);

while let Some(result) = stream.next().await {
    let execution = result?;
    println!("Workflow: {} ({})", execution.id(), execution.workflow_type());
}
```

## Transfer types

Use a transfer type to give a model an application-friendly API while serializing a different
representation. Declare one canonical transfer type and implement standard `From` or `TryFrom`
conversions in each direction:

```rust
use temporalio_macros::TemporalTransfer;

#[derive(TemporalTransfer)]
#[temporal(transfer_type = String)]
struct UserId(u64);

impl From<&UserId> for String {
    fn from(id: &UserId) -> Self {
        id.0.to_string()
    }
}

impl TryFrom<String> for UserId {
    type Error = std::num::ParseIntError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse().map(Self)
    }
}
```

Workflow and activity signatures can use `UserId` directly. The derive implements
`HasTransferType`, `TemporalSerializable`, and `TemporalDeserializable`; no converter registration,
value wrappers, or call-site hints are required. Encoding borrows the model, so the model does not
need to implement `Clone`. Each direction can use its own error type; conversion errors must
implement `std::error::Error + Send + Sync + 'static`.

The SDK converts the model to its transfer value before passing that value to the configured
payload serializer. Decoding reverses those steps. In this example, the default JSON serializer
encodes `UserId(42)` as the JSON string `"42"`, not the number `42`. A transfer representation can
also use a non-Serde serialization path, such as `ProstSerializable<Message>` for binary protobuf.
The mapping must be deterministic, safe to call concurrently, and perform no I/O or workflow commands.

Transfer conversion runs once per top-level payload value. It does not recursively inspect
fields or collection elements, and it does not apply another transfer mapping to the intermediate
transfer type. Each argument in `MultiArgs2` and the other multi-argument wrappers is a separate
top-level value. Direct payload-converter access uses the same transfer behavior as the SDK.
Codecs and external storage retain their normal processing order.

Failure detail values participate in transfer conversion. Memo values do not: memos require
native serialization support for the stored type. The model itself must not implement the
corresponding Serde traits alongside this derive, because Serde's blanket Temporal implementations
would conflict. The transfer type may implement Serde.

## Failure Conversion and Error Wrapping

The default failure converter preserves Temporal failure types when errors cross workflow or
activity boundaries.

This matters when Rust error propagation wraps Temporal SDK error types, e.g. `anyhow::Error`.
When an `ApplicationFailure` is created from an error whose source is a known Temporal SDK error, the
converter skips the outer error for the failure cause and encodes the known Temporal error
directly. The application failure's own message and metadata are still preserved.

This keeps the Rust SDK's `Failure`s aligned with other Temporal SDKs: SDK error types
remain represented as Temporal failure types, while unknown Rust error types are encoded as
application failures.
