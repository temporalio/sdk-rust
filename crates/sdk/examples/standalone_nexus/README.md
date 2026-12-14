# Standalone Nexus Operations

This sample calls Nexus Operations directly from a Temporal Client, without a caller Workflow or
Worker. [`service.rs`](service.rs) defines the same wire contract as [Hello Nexus](../hello_nexus/),
so its existing handler Worker can serve the same synchronous and Workflow-backed operations to
either kind of caller.

[`starter.rs`](starter.rs) uses `execute` to wait for the synchronous result, then retrieves it
again using the operation ID. For the Workflow-backed operation, it uses `start` to get a handle
before awaiting `result`. Finally, it lists and counts standalone operations for the endpoint
in the caller's Namespace.

## Run the sample

Use Temporal CLI v1.10.0 or later. Start a local server with separate caller and handler Namespaces:

```bash
temporal server start-dev \
  --namespace standalone-nexus-caller \
  --namespace hello-nexus-handler
```

In another terminal, create the endpoint that routes requests to the handler Worker:

```bash
temporal operator nexus endpoint create \
  --name standalone-nexus-endpoint \
  --target-namespace hello-nexus-handler \
  --target-task-queue hello-nexus-handler
```

Run both Cargo commands from `crates/sdk/`. Nexus support in the Rust SDK requires the
`experimental` feature.

Start the Hello Nexus handler Worker and leave it running:

```bash
TEMPORAL_NAMESPACE=hello-nexus-handler cargo run --features examples,experimental --example hello-nexus-handler
```

In another terminal, run the standalone starter:

```bash
TEMPORAL_NAMESPACE=standalone-nexus-caller cargo run --features examples,experimental --example standalone-nexus-starter
```

Example output:

```text
Synchronous result: Hello world from sync operation!
Result from existing handle: Hello world from sync operation!
Started workflow-backed operation: standalone-nexus-workflow-<id>
Workflow-backed result: Hello world from workflow run operation!
Visible operations:
  standalone-nexus-workflow-<id>: Completed
  standalone-nexus-sync-<id>: Completed
Total visible Nexus operations: 2
```

Visibility is eventually consistent, so new operations may not appear immediately. Each run
generates new operation IDs, so later runs also show operations from earlier runs.
