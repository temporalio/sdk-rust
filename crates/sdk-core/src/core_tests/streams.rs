//! Tests of the Stream calls of Workflow code. The tests run a Worker on a mock server, which
//! writes the History of each completion, so a replay Worker can replay the same run.

use crate::{
    StreamRuntimes, Worker, WorkerConfig, init_replay_worker,
    replay::{HistoryForReplay, ReplayWorkerInput},
    test_help::{stream_store::MemoryStore, test_worker_cfg},
    worker::client::mocks::mock_worker_client,
};
use futures_util::stream;
use std::{sync::Arc, time::Duration};
use temporalio_streams::{StreamRuntime, record::StoreLimits};

const STORE: &str = "mem";

/// Returns a runtime on a new Store for each name of `stores`. Each name gets its own runtime, so
/// the config passes the check that refuses one runtime under two names.
fn runtimes_of(stores: &[&str]) -> StreamRuntimes {
    StreamRuntimes::new(stores.iter().map(|name| {
        let runtime = StreamRuntime::new(Arc::new(MemoryStore::default()), StoreLimits::default());
        (name.to_string(), Arc::new(runtime))
    }))
}

fn start_worker(config: WorkerConfig, replay: bool) -> Result<(), String> {
    let started = if replay {
        let histories = stream::empty::<HistoryForReplay>();
        init_replay_worker(ReplayWorkerInput::new(config, histories)).map(drop)
    } else {
        let client = Arc::new(mock_worker_client());
        Worker::new(config, None, client, None, None, None).map(drop)
    };
    started.map_err(|error| error.to_string())
}

// The settings are public fields, so a test can change them after the builder checked them. Each
// kind of Worker checks them again when it starts, so no call runs with a value out of bounds.
#[rstest::rstest]
#[case::worker(false)]
#[case::replay_worker(true)]
#[tokio::test]
async fn stream_settings_out_of_bounds_fail_the_start_of_a_worker(#[case] replay: bool) {
    let mut config = test_worker_cfg().build().unwrap();
    config.stream_runtimes.settings.try_deadline = Duration::ZERO;
    assert_eq!(
        start_worker(config, replay),
        Err("The Stream setting `try_deadline` must be more than 0".to_string())
    );
}

#[rstest::rstest]
#[case::worker(false)]
#[case::replay_worker(true)]
#[tokio::test]
async fn a_store_name_over_4096_bytes_fails_the_start_of_a_worker(#[case] replay: bool) {
    let with_store = |name: &str| {
        let mut config = test_worker_cfg().build().unwrap();
        config.stream_runtimes = runtimes_of(&[STORE, name]);
        config
    };
    assert_eq!(start_worker(with_store(&"x".repeat(4096)), replay), Ok(()));
    assert_eq!(
        start_worker(with_store(&"x".repeat(4097)), replay),
        Err("The Store name of a Stream runtime has 4097 bytes, more than 4096".to_string())
    );
}

#[test]
fn a_store_name_over_4096_bytes_fails_the_build_of_a_worker_config() {
    let build = |name: &str| {
        let config = test_worker_cfg().stream_runtimes(runtimes_of(&[name]));
        config.build().map(drop)
    };
    assert_eq!(build(&"x".repeat(4096)), Ok(()));
    assert_eq!(
        build(&"x".repeat(4097)),
        Err("The Store name of a Stream runtime has 4097 bytes, more than 4096".to_string())
    );
}

/// Returns three runtimes, under `mem`, `other` and the empty name. If `shared`, the empty name
/// gets the runtime of `mem`, which the check must refuse.
fn runtimes_with_a_default(shared: bool) -> StreamRuntimes {
    let runtime = || {
        let store = Arc::new(MemoryStore::default());
        Arc::new(StreamRuntime::new(store, StoreLimits::default()))
    };
    let mem = runtime();
    let default = if shared { mem.clone() } else { runtime() };
    StreamRuntimes::new([
        (STORE.to_string(), mem),
        ("other".to_string(), runtime()),
        (String::new(), default),
    ])
}

const ONE_RUNTIME_UNDER_TWO_NAMES: &str = "The Stream runtime for Store `mem` is also registered \
                                           under the empty name. Register each runtime under one \
                                           name.";

// `stream_runtimes` is a public field, so a caller can replace it after the builder checked it.
// Each kind of Worker checks it again when it starts.
#[rstest::rstest]
#[case::worker(false)]
#[case::replay_worker(true)]
#[tokio::test]
async fn one_runtime_under_two_names_fails_the_start_of_a_worker(#[case] replay: bool) {
    let with_runtimes = |shared: bool| {
        let mut config = test_worker_cfg().build().unwrap();
        config.stream_runtimes = runtimes_with_a_default(shared);
        config
    };
    assert_eq!(start_worker(with_runtimes(false), replay), Ok(()));
    assert_eq!(
        start_worker(with_runtimes(true), replay),
        Err(ONE_RUNTIME_UNDER_TWO_NAMES.to_string())
    );
}

#[test]
fn one_runtime_under_two_names_fails_the_build_of_a_worker_config() {
    let build = |shared: bool| {
        let config = test_worker_cfg().stream_runtimes(runtimes_with_a_default(shared));
        config.build().map(drop)
    };
    assert_eq!(build(false), Ok(()));
    assert_eq!(build(true), Err(ONE_RUNTIME_UNDER_TWO_NAMES.to_string()));
}
