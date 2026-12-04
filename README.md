![Temporal Rust SDK](https://raw.githubusercontent.com/temporalio/assets/main/files/w/rust.png)

# Temporal Rust SDK

[![crates.io](https://img.shields.io/crates/v/temporalio-sdk.svg)](https://crates.io/crates/temporalio-sdk)
[![docs.rs](https://docs.rs/temporalio-sdk/badge.svg)](https://docs.rs/temporalio-sdk)

See the [SDK README](crates/sdk/README.md) for usage and examples.

# Temporal Rust Client

[![crates.io](https://img.shields.io/crates/v/temporalio-sdk.svg)](https://crates.io/crates/temporalio-client)
[![docs.rs](https://docs.rs/temporalio-sdk/badge.svg)](https://docs.rs/temporalio-client)

See the [client README](crates/client/README.md) for usage and examples.

# Temporal Core SDK

Core SDK that can be used as a base for other Temporal SDKs. It is currently used as the base of:

- [TypeScript SDK](https://github.com/temporalio/sdk-typescript/)
- [Python SDK](https://github.com/temporalio/sdk-python/)
- [.NET SDK](https://github.com/temporalio/sdk-dotnet/)
- [Ruby SDK](https://github.com/temporalio/sdk-ruby/)

# Documentation

Rust & Core SDK documentation can be generated with `cargo doc --workspace --all-features`, output
will be placed in the `target/doc` directory.

[Architecture](ARCHITECTURE.md) doc provides some high-level information about how Core SDK works
and how language layers interact with it.

For the reasoning behind the Core SDK, see blog post:

- [Why Rust powers Temporal’s new Core SDK](https://temporal.io/blog/why-rust-powers-core-sdk).

# Development

You will need the `protoc` [protobuf compiler](https://grpc.io/docs/protoc-installation)
installed to build Core.

This repo is composed of multiple crates:

- temporalio-client `./crates/client` - Defines client(s) for interacting with the Temporal gRPC service.
- temporalio-common `./crates/common` - Common code & protobuf definitions
- temporalio-sdk-core `./crates/sdk-core` - The Core implementation.
- temporalio-sdk-core-c-bridge `./crates/sdk-core-c-bridge` - Provides C bindings for Core.
- temporalio-macros `./crates/macros` - Implements procedural macros used by core and the SDK.
- temporalio-sdk `./crates/sdk` - A Rust SDK built on top of Core.

Visualized (dev dependencies are in blue):

![Crate dependency graph](./arch_docs/diagrams/deps.svg)

All the following commands are enforced for each pull request:

## Building and testing

You can build and test the project using cargo:
`cargo build`
`cargo test --features experimental`

Run integ tests with `cargo integ-test`. By default it will start an ephemeral server. You can also
use an already-running server by passing `-s external`.

To run target-compatible integration tests against a client configured with
[envconfig](./crates/client/README.md), pass `-s envconfig` and select a test suitable for that
target:

```bash
TEMPORAL_ADDRESS=namespace.account.tmprl.cloud:7233 \
TEMPORAL_NAMESPACE=namespace.account \
TEMPORAL_API_KEY=... \
cargo integ-test -s envconfig -- \
  integ_tests::workflow_tests::timers::timer_workflow_workflow_driver --exact
```

`TEMPORAL_CONFIG_FILE` and `TEMPORAL_PROFILE` can select a TOML profile instead. The harness does
not start, configure, or clean up the target server or namespace in this mode.

Pass `--cloud` to skip integration tests that do not exercise a server, require a local server or
unavailable Cloud provisioning, or are not yet compatible with Temporal Cloud. Cloud filtering is
independent of server selection. Run the eligible tests through envconfig, or list the excluded
cases without connecting to a server:

```bash
cargo integ-test -s envconfig --cloud
cargo integ-test -s external --cloud -- --ignored --list
```

Tests are Cloud-eligible by default. An incompatible test must select a
`CloudTestExclusionReason` at the test function:

```rust
#[temporalio_macros::cloud_test_exclusion(
    crate::CloudTestExclusionReason::DoesNotUseServer
)]
#[tokio::test]
async fn example() {
    // ...
}
```

The supported categories are `DoesNotUseServer`, `RequiresLocalServer`, `RequiresOssOnlyApis`,
`RequiresCloudProvisioning`, and `NeedsCloudAdaptation`. An optional second string should only be
used when it adds information beyond the category. In Cloud mode exclusions become native ignored
tests, so `--ignored --list` lists the skipped cases.

Run load tests with `cargo test --features experimental --test heavy_tests`.

NOTE: Integration tests should pass locally, if running on MacOS and you see integration tests consistently failing
with an error that mentions `Too many open files`, this is likely due to `ulimit -n` being too low. You can raise
it temporarily (current shell) with `ulimit -n 65535`, or add it to your `~/.zshrc` file to apply to all shells.

### Speculative execution and Workflow Task lease tests

See the [speculative Activities and Timers design](arch_docs/speculative_activities_and_timers.md)
for checkpoint, replay, and handoff behavior.

Run these tests against the [handoff server branch](https://github.com/temporalio/temporal/tree/klassenq/local-activity-handoff)
built with the matching [API branch](https://github.com/temporalio/api/tree/klassenq/local-activity-handoff).
Enable `frontend.WorkerHeartbeatsEnabled` and `frontend.WorkerCommandsEnabled` on that test server.

```sh
TEMPORAL_SERVICE_ADDRESS=http://127.0.0.1:7233 \
  cargo integ-test --server-kind external workflow_task_lease speculative_activity_race
```

## Formatting

To format all code run:
`cargo fmt --all`

## Linting

We are using [clippy](https://github.com/rust-lang/rust-clippy) for linting.
We have a couple aliases for linting that make sure various targets are hit:
`cargo lint` and `cargo test-lint`.

## Debugging

The crate uses [tracing](https://github.com/tokio-rs/tracing) to help with debugging. To enable it
globally for tests, insert the below snippet at the start of the test. By default, tracing data is
output to stdout in a (reasonably) pretty manner.

```rust
crate::telemetry::telemetry_init_fallback();
```

The passed in options to initialization can be customized to export to an OTel collector, etc.

To run integ tests with OTel collection on, you can use `etc/integ-with-otel.sh`. You will want to
make sure you are running the collector via docker, which can be done like so:

`docker-compose -f etc/docker/docker-compose.yaml -f etc/docker/docker-compose-telem.yaml up`

If you are working on a language SDK, you are expected to initialize tracing early in your `main`
equivalent.

## Proto files

This repo uses a subtree for upstream protobuf files. The path `crates/protos/protos/api_upstream`
is a subtree. To update it, use:

`git pull --squash --rebase=false -s subtree -X subtree=crates/protos/protos/api_upstream ssh://git@github.com/temporalio/api.git main --allow-unrelated-histories`

Do not question why this git command is the way it is. It is not our place to interpret git's ways.
This same approach can be taken for updating `crates/protos/protos/api_cloud_upstream` from the
`api-cloud` repo.

The java testserver protos are also pulled from the sdk-java repo, but since we only need a
subdirectory of that repo, we just copy the files with read-tree:

```bash
# add sdk-java as a remote if you have not already
git remote add -f -t master --no-tags testsrv-protos git@github.com:temporalio/sdk-java.git
# delete existing protos
git rm -rf crates/protos/protos/testsrv_upstream
# pull from upstream & commit
git read-tree --prefix crates/protos/protos/testsrv_upstream -u testsrv-protos/master:temporal-test-server/src/main/proto
git commit
```

## Fetching Histories

Tests which would like to replay stored histories rely on that history being made available in
binary format. You can fetch histories in that format like so (from a local docker server):

`cargo run --bin histfetch {workflow_id} [{run_id}]`

You can change the `TEMPORAL_SERVICE_ADDRESS` env var to fetch from a different address.

## Style Guidelines

### Error handling

Any error which is returned from a public interface should be well-typed, and we use
[thiserror](https://github.com/dtolnay/thiserror) for that purpose.

Errors returned from things only used in testing are free to use
[anyhow](https://github.com/dtolnay/anyhow) for less verbosity.
