# Hello Nexus

This example shows how a Workflow calls a Nexus Service in another Namespace. The caller
and handler share a typed service definition:

- [`service.rs`](service.rs) defines the service, its two operations, and their input and output types.
- [`handler.rs`](handler.rs) registers the service and its backing Workflow. One operation returns
  a greeting directly; the other starts a Workflow whose result completes the operation.
- [`caller.rs`](caller.rs) runs a caller Worker and starts the caller Workflow. The Workflow uses
  `execute` to wait for the first result in one call, then uses `start` and the returned handle's
  `result` to wait for the workflow-backed operation.

To call the same service without a caller Workflow, see [Standalone Nexus Operations](../standalone_nexus/).

## Run the sample

Start a local Temporal server with `temporal server start-dev`. Then create the two Namespaces
and a Nexus Endpoint that routes requests to the handler's Namespace and Task Queue:

```bash
temporal operator namespace create --namespace hello-nexus-caller
temporal operator namespace create --namespace hello-nexus-handler
temporal operator nexus endpoint create \
  --name hello-nexus-endpoint \
  --target-namespace hello-nexus-handler \
  --target-task-queue hello-nexus-handler
```

Run both commands below from `crates/sdk/`. Nexus support in the Rust SDK requires the
`experimental` feature.

In one terminal, start the handler Worker and leave it running:

```bash
TEMPORAL_NAMESPACE=hello-nexus-handler cargo run --features examples,experimental --example hello-nexus-handler
```

In another terminal, run the caller. It prints both results and exits:

```bash
TEMPORAL_NAMESPACE=hello-nexus-caller cargo run --features examples,experimental --example hello-nexus-caller
```

Expected output:

```text
Hello world from sync operation!
Hello world from workflow run operation!
```
