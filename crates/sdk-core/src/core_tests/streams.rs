//! Tests for Workflow Stream appends and flushes that a dev server can't run. Each test needs one
//! of these:
//!
//! - A pause inside the report of a failed Workflow Task.
//! - A History with Workflow Task chunking on.
//! - Many generated runs.
//!
//! The mock server writes each completion into History, so a replay Worker can replay the same run.

use crate::{
    StreamRuntimes, Worker, init_replay_worker,
    replay::{
        DEFAULT_ACTIVITY_TYPE, HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder,
        default_act_sched,
    },
    test_help::{
        MockPollCfg, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker, schedule_local_activity_cmd, start_timer_cmd,
        stream_store::{MemoryStore, append_cmd, flush_cmd},
        test_worker_cfg,
    },
    worker::{
        client::WorkflowTaskCompletion,
        streams::{marker_details, peeked_marker},
    },
};
use futures_util::stream;
use parking_lot::Mutex;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};
use temporalio_common::protos::{
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        activity_task::activity_task,
        external_data::StreamFlushMarkerData,
        workflow_activation::{
            WorkflowActivation, remove_from_cache::EvictionReason, resolve_stream_flush,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            ActivityCancellationType, CompleteWorkflowExecution, QueryResult, QuerySuccess,
            RequestCancelActivity, ScheduleActivity, UpdateResponse, query_result, update_response,
            workflow_command::Variant as Command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        command::v1::command::Attributes,
        common::v1::Payload,
        enums::v1::CommandType,
        failure::v1::Failure,
        history::v1::{MarkerRecordedEventAttributes, history_event},
        query::v1::WorkflowQuery,
        workflowservice::v1::{
            PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedResponse,
        },
    },
};
use temporalio_streams::{
    AnyReason, StreamError, StreamRuntime, StreamStore, attempt::attempt_key, record::StoreLimits,
};
use tokio::sync::Notify;

const STORE: &str = "mem";

fn runtimes(store: Arc<dyn StreamStore>) -> StreamRuntimes {
    let runtime = StreamRuntime::new(store, StoreLimits::default());
    StreamRuntimes::new([(STORE.to_string(), Arc::new(runtime))]).unwrap()
}

/// Prints the seed of a generated test if it panics while this guard is alive. Panics on Core's own
/// threads reach the test without the seed in their message.
struct SeedOnPanic(u64);

impl Drop for SeedOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("The test failed at seed {}", self.0);
        }
    }
}

/// A History that ends in the first Workflow Task. Its timeout leaves time for a slow test run.
fn history() -> TestHistoryBuilder {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_secs(60));
    t.add_workflow_task_scheduled_and_started();
    t
}

struct Run {
    worker: Worker,
    /// History built from the completions.
    history: Arc<Mutex<TestHistoryBuilder>>,
}

/// Starts a Worker that polls the Workflow Task at the end of `t`.
///
/// - `next` returns the Workflow Task that the mock server returns with each completion, if any.
/// - If `on_fail` is set, the test expects one failed Workflow Task. `on_fail` runs before the mock
///   server responds to the report of that failure.
fn start(
    t: TestHistoryBuilder,
    store: &Arc<MemoryStore>,
    mut next: impl FnMut(
        &WorkflowTaskCompletion,
        &mut TestHistoryBuilder,
    ) -> Option<PollWorkflowTaskQueueResponse>
    + Send
    + 'static,
    on_fail: Option<fn(&MemoryStore)>,
) -> Run {
    let history = Arc::new(Mutex::new(t.clone()));
    let written = history.clone();
    let mut cfg = MockPollCfg::from_resps(t, [ResponseType::AllHistory]);
    cfg.make_poll_stream_interminable = true;
    cfg.num_expected_completions = Some((0..).into());
    cfg.completion_mock_fn = Some(Box::new(move |completion| {
        let mut history = written.lock();
        write(&mut history, completion);
        Ok(RespondWorkflowTaskCompletedResponse {
            workflow_task: next(completion, &mut history),
            ..Default::default()
        })
    }));
    cfg.num_expected_fails = usize::from(on_fail.is_some());
    let failing = store.clone();
    cfg.expect_fail_wft_matcher = Box::new(move |_, cause, failure| {
        let on_fail = on_fail.unwrap_or_else(|| panic!("A task failed: {cause:?} {failure:?}"));
        on_fail(&failing);
        true
    });
    let mut mock = build_mock_pollers(cfg);
    let runtimes = runtimes(store.clone());
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.stream_runtimes = runtimes;
    });
    Run {
        worker: mock_worker(mock),
        history,
    }
}

/// Adds a new Workflow Task to `t` and returns it with the full History.
fn next_task(t: &mut TestHistoryBuilder) -> PollWorkflowTaskQueueResponse {
    t.add_workflow_task_scheduled_and_started();
    let mut task = hist_to_poll_resp(t, "fake_wf_id", ResponseType::AllHistory).resp;
    task.attempt = 1;
    task
}

/// Rewrites each Stream marker in `t` with `strip`, as a Core that writes fewer fields would.
fn strip_markers(t: &mut TestHistoryBuilder, strip: impl Fn(&mut StreamFlushMarkerData)) {
    for id in 1..=t.current_event_id() {
        t.modify_event(id, |event| {
            let Some(Ok(mut data)) = peeked_marker(event) else {
                return;
            };
            strip(&mut data);
            if let Some(history_event::Attributes::MarkerRecordedEventAttributes(marker)) =
                event.attributes.as_mut()
            {
                marker.details = marker_details(&data);
            }
        });
    }
}

/// Adds the events the server writes for `completion` to `history`.
fn write(history: &mut TestHistoryBuilder, completion: &WorkflowTaskCompletion) {
    history.add_workflow_task_completed();
    if let Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(event)) = history
        .last_event()
        .and_then(|event| event.attributes.as_mut())
    {
        event.sdk_metadata = Some(completion.sdk_metadata.clone());
    }
    let completed = history.current_event_id();
    for command in &completion.commands {
        match command.attributes.as_ref() {
            Some(Attributes::RecordMarkerCommandAttributes(marker)) => {
                history.add(MarkerRecordedEventAttributes {
                    marker_name: marker.marker_name.clone(),
                    details: marker.details.clone(),
                    workflow_task_completed_event_id: completed,
                    ..Default::default()
                });
            }
            Some(Attributes::StartTimerCommandAttributes(timer)) => {
                history.add_timer_started(timer.timer_id.clone());
            }
            Some(Attributes::CompleteWorkflowExecutionCommandAttributes(_)) => {
                history.add_workflow_execution_completed();
            }
            other => panic!("The mock server can't write {other:?}"),
        }
    }
}

/// Completes each activation of `worker` with the commands from `workflow` until the run is
/// evicted. Returns the jobs of each activation and the eviction reason.
async fn drive_until_evicted(
    worker: &Worker,
    mut workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> (Vec<Vec<Job>>, Option<EvictionReason>) {
    let mut jobs = vec![];
    let mut evicted = None;
    while let Ok(activation) = worker.poll_workflow_activation().await {
        let run_id = activation.run_id.clone();
        if let [job] = &activation.jobs[..]
            && let Some(Job::RemoveFromCache(eviction)) = &job.variant
        {
            evicted = Some(eviction.reason());
            let _ = worker
                .complete_workflow_activation(WorkflowActivationCompletion::empty(run_id))
                .await;
            break;
        }
        jobs.push(variants(&activation));
        let completion = WorkflowActivationCompletion::from_cmds(run_id, workflow(&activation));
        worker
            .complete_workflow_activation(completion)
            .await
            .unwrap();
    }
    (jobs, evicted)
}

/// Replays the full History `t` on a replay Worker backed by `store`, and returns the jobs of each
/// activation. The replay must reach the end of that History.
async fn replay(
    t: &TestHistoryBuilder,
    store: &Arc<MemoryStore>,
    workflow: impl FnMut(&WorkflowActivation) -> Vec<Command>,
) -> Vec<Vec<Job>> {
    let mut config = test_worker_cfg().build().unwrap();
    config.stream_runtimes = runtimes(store.clone());
    let t = HistoryForReplay::new(t.get_full_history_info().unwrap(), "fake_wf_id");
    let input = ReplayWorkerInput::new(config, stream::once(async move { t }));
    let worker = init_replay_worker(input).unwrap();
    let (jobs, evicted) = drive_until_evicted(&worker, workflow).await;
    worker.drain_pollers_and_shutdown_ref().await;
    assert_eq!(evicted, Some(EvictionReason::LangRequested), "{jobs:?}");
    jobs
}

fn append(seq: u32, id: &str) -> Command {
    append_cmd(STORE, seq, id)
}

fn flush(seq: u32, id: &str) -> Command {
    flush_cmd(STORE, seq, id)
}

fn local_activity(seq: u32) -> Command {
    let cancel = ActivityCancellationType::TryCancel;
    schedule_local_activity_cmd(seq, &seq.to_string(), cancel, Duration::from_secs(60))
}

fn complete() -> Command {
    CompleteWorkflowExecution { result: None }.into()
}

fn variants(activation: &WorkflowActivation) -> Vec<Job> {
    activation
        .jobs
        .iter()
        .filter_map(|job| job.variant.clone())
        .collect()
}

/// Returns an Activity that Workflow code cancels when it schedules it. The Activity leaves no
/// event, and its result arrives in a separate activation.
fn cancelled(seq: u32) -> [Command; 2] {
    let activity = ScheduleActivity {
        seq,
        activity_id: seq.to_string(),
        cancellation_type: ActivityCancellationType::TryCancel as i32,
        ..default_act_sched()
    };
    [activity.into(), RequestCancelActivity { seq }.into()]
}

// A run stops its Store calls before Core reports a failed Workflow Task to the server.
//
// Core evicts the run only after that report. If a Store call of the failed attempt could still
// write during the retry, the Stream would have its Record twice.
//
// An integration test can't check this, because it can't pause Core between the stop and the
// report.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_task_stops_its_store_calls_before_core_reports_it() {
    let store = MemoryStore::with_streams(&["a", "c"]).await;
    store.hold_stream("a");
    // Blocks the report. Stream "a" stays held, so the call of append 2 can only end when the run
    // stops its calls.
    let on_fail = |store: &MemoryStore| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while store.pending_calls() > 0 {
            assert!(
                Instant::now() < deadline,
                "The run didn't stop its Store calls"
            );
            std::thread::yield_now();
        }
    };
    let run = start(history(), &store, |_, _| None, Some(on_fail));
    let init = run.worker.poll_workflow_activation().await.unwrap();
    let commands = vec![append(1, "c"), flush(1, "c"), append(2, "a")];
    let completion = WorkflowActivationCompletion::from_cmds(init.run_id, commands);
    run.worker
        .complete_workflow_activation(completion)
        .await
        .unwrap();
    let resolved = run.worker.poll_workflow_activation().await.unwrap();
    assert_eq!(with_events(&[variants(&resolved)]), [["flush 1"]]);
    store.wait_until(|store| store.pending_calls() == 1).await;
    let failed = WorkflowActivationCompletion::fail(resolved.run_id, "boom".into(), None);
    run.worker
        .complete_workflow_activation(failed)
        .await
        .unwrap();
    let evicted = drive_until_evicted(&run.worker, |_| vec![]);
    let (jobs, _) = tokio::time::timeout(Duration::from_secs(30), evicted)
        .await
        .expect("The run was never evicted");
    assert!(jobs.is_empty(), "{jobs:?}");
    run.worker.drain_pollers_and_shutdown_ref().await;
}

// A replay of a History with Workflow Task chunking on delivers Local Activity results in the
// order of their markers. Another order would break the replay of a run that an older Core
// recorded.
//
// Workflow Task 1 has the markers of Local Activities 1 and 2 from activation 2, and of Local
// Activity 3 from activation 3. An older Core records this after Workflow code rejects an Update
// in activation 1. The replay delivers the three results together in activation 1, where the
// positions that they had in activations 2 and 3 clash.
//
// This Core turns chunking off, so an integration test can't make it record such a History. The
// test would have to write the same markers by hand, as this one does.
#[tokio::test]
async fn a_replay_with_chunking_keeps_the_order_of_local_activity_markers() {
    let store = MemoryStore::with_streams(&[]).await;
    let mut t = history();
    t.add_workflow_task_completed();
    for (seq, activation, position) in [(1, 2, 0), (2, 2, 1), (3, 3, 0)] {
        let id = seq.to_string();
        t.add_local_activity_marker(seq, &id, Some(Payload::default()), None, |data| {
            data.activity_type = DEFAULT_ACTIVITY_TYPE.to_string();
            data.activation_index = Some(activation);
            data.activation_sub_index = Some(position);
        });
    }
    t.add_workflow_execution_completed();
    let workflow = |activation: &WorkflowActivation| match &activation.jobs[0].variant {
        Some(Job::InitializeWorkflow(_)) => (1..=3).map(local_activity).collect(),
        _ => vec![complete()],
    };
    let jobs = replay(&t, &store, workflow).await;
    let delivered = [
        vec!["InitializeWorkflow"],
        vec!["local 1", "local 2", "local 3"],
    ];
    assert_eq!(with_events(&jobs), delivered);
}

/// Generates Workflow code as the commands for each activation that has a job other than a query
/// or an Update, in order. The last step completes the Workflow.
fn script(rng: &mut StdRng) -> Vec<Vec<Command>> {
    let (mut appends, mut flushes, mut locals, mut timers, mut activities) = (0, 0, 0, 0, 0);
    let steps = rng.random_range(3..=10);
    (1..=steps)
        .map(|step| {
            let mut commands = vec![];
            for _ in 0..rng.random_range(0..=3) {
                let id = format!("s{}", rng.random_range(0..3));
                match rng.random_range(0..13) {
                    0..=4 => {
                        appends += 1;
                        commands.push(append(appends, &id));
                    }
                    5..=7 => {
                        flushes += 1;
                        commands.push(flush(flushes, &id));
                    }
                    8..=10 => {
                        locals += 1;
                        commands.push(local_activity(locals));
                    }
                    11 => {
                        timers += 1;
                        commands.push(start_timer_cmd(timers, Duration::from_secs(1)));
                    }
                    _ => {
                        activities += 1;
                        commands.extend(cancelled(activities));
                    }
                }
            }
            if step == steps {
                // Next to the last command, a Local Activity could record its marker after it,
                // and a cancelled Activity would produce one more activation.
                commands.retain(|command| {
                    !matches!(
                        command,
                        Command::ScheduleLocalActivity(_)
                            | Command::ScheduleActivity(_)
                            | Command::RequestCancelActivity(_)
                    )
                });
                commands.push(complete());
            }
            commands
        })
        .collect()
}

/// Workflow code's progress through its script.
#[derive(Default)]
struct Progress {
    /// Index of the next script step.
    step: usize,
    /// Number of Local Activities still waiting for their results.
    running: usize,
    /// Script steps taken by each activation that leaves an event.
    taken: Vec<Vec<usize>>,
}

/// The activations of a run on the first Worker before a new Worker takes it over, and the script
/// steps each one takes.
struct Earlier {
    first: Vec<Vec<String>>,
    taken: Vec<Vec<usize>>,
    /// How many of those activations the new Worker has delivered again so far.
    at: usize,
}

/// Returns the commands of `script` for `activation`. It answers each query, rejects each Update,
/// and takes the next step for an activation with any other job.
///
/// The last step waits until every Local Activity has its result. See [`script`] for why.
///
/// On a new Worker of the run, an activation that repeats one from the `earlier` Worker
/// takes the same steps it took.
fn scripted(
    script: &[Vec<Command>],
    progress: &mut Progress,
    earlier: Option<&mut Earlier>,
    activation: &WorkflowActivation,
) -> Vec<Command> {
    let mut commands = vec![];
    let mut leaves_events = false;
    for job in &activation.jobs {
        match job.variant.as_ref() {
            Some(Job::QueryWorkflow(query)) => commands.push(
                QueryResult {
                    query_id: query.query_id.clone(),
                    variant: Some(query_result::Variant::Succeeded(QuerySuccess::default())),
                }
                .into(),
            ),
            Some(Job::DoUpdate(update)) => commands.push(
                UpdateResponse {
                    protocol_instance_id: update.protocol_instance_id.clone(),
                    response: Some(update_response::Response::Rejected(Failure::default())),
                }
                .into(),
            ),
            Some(Job::ResolveActivity(local)) if local.is_local => {
                progress.running -= 1;
                leaves_events = true;
            }
            _ => leaves_events = true,
        }
    }
    if !leaves_events {
        return commands;
    }
    let steps = match earlier {
        Some(earlier) if earlier.at < earlier.first.len() => {
            let jobs = with_events(&[variants(activation)]).concat();
            assert_eq!(jobs, earlier.first[earlier.at]);
            earlier.at += 1;
            earlier.taken[earlier.at - 1].clone()
        }
        _ => {
            let last = progress.step + 1 == script.len();
            match progress.step < script.len() && (!last || progress.running == 0) {
                true => vec![progress.step],
                false => vec![],
            }
        }
    };
    if let Some(step) = steps.last() {
        progress.step = step + 1;
    }
    let step_commands = steps.iter().flat_map(|step| &script[*step]);
    progress.running += step_commands
        .clone()
        .filter(|command| matches!(command, Command::ScheduleLocalActivity(_)))
        .count();
    commands.extend(step_commands.cloned());
    progress.taken.push(steps);
    commands
}

/// Returns the replay's commands for the next activation, which takes the `script` steps that the
/// first run took in its activation `at` (`taken`).
fn replayed(script: &[Vec<Command>], taken: &[Vec<usize>], at: &mut usize) -> Vec<Command> {
    let steps = &taken[*at];
    *at += 1;
    steps
        .iter()
        .flat_map(|step| script[*step].iter().cloned())
        .collect()
}

/// Summarizes a job as `flush 3`, `local 2`, `activity 1 cancelled`, or its variant name.
fn summary(job: &Job) -> String {
    match job {
        Job::ResolveStreamFlush(flush) => format!("flush {}", flush.seq),
        Job::ResolveActivity(local) if local.is_local => format!("local {}", local.seq),
        Job::ResolveActivity(activity) => format!("activity {} cancelled", activity.seq),
        other => format!("{other:?}")
            .split(['(', ' '])
            .next()
            .unwrap()
            .to_string(),
    }
}

/// Returns the job summaries of each activation that leaves an event in History, leaving out
/// queries and Updates.
fn with_events(jobs: &[Vec<Job>]) -> Vec<Vec<String>> {
    let kept = jobs.iter().map(|jobs| {
        jobs.iter()
            .filter(|job| !matches!(job, Job::QueryWorkflow(_) | Job::DoUpdate(_)))
            .map(summary)
            .collect::<Vec<_>>()
    });
    kept.filter(|jobs| !jobs.is_empty()).collect()
}

/// Completes each Local Activity of `worker` after a random number of yields, so its result and
/// the Store's responses reach the run in random order. Cancels complete immediately.
async fn complete_local_activities(worker: &Worker, rng: &mut StdRng) {
    while let Ok(task) = worker.poll_activity_task().await {
        let result = match task.variant {
            Some(activity_task::Variant::Cancel(_)) => {
                ActivityExecutionResult::cancel_from_details(None)
            }
            _ => {
                for _ in 0..rng.random_range(0..30) {
                    tokio::task::yield_now().await;
                }
                ActivityExecutionResult::ok(vec![1].into())
            }
        };
        let completion = ActivityTaskCompletion {
            task_token: task.task_token,
            result: Some(result),
        };
        worker.complete_activity_task(completion).await.unwrap();
    }
    std::future::pending().await
}

/// Cases the generated runs reached across all seeds.
#[derive(Debug, Default)]
struct Reached {
    flush_results: usize,
    failed_flushes: usize,
    /// Failed flushes that come after an append to their Stream in the same script step. Core
    /// delivers their failure in a new Workflow Task.
    failed_after_append: usize,
    queries: usize,
    updates: usize,
    /// Activations caused by cancelling an Activity whose command Core doesn't send.
    cancels: usize,
    /// Runs that move to a new Worker.
    taken_over: usize,
}

// Runs generated Workflow code, and checks these rules:
//
// - A replay delivers the jobs of the first run in the same order, and doesn't call the Store.
// - No Stream has the Record of an append twice.
// - If a delivered `FlushStream` succeeded, its Stream has the Records of the appends since the
//   previous `FlushStream` of the Stream.
// - The appends of a Workflow Task to a Stream have the `sequence` 1, 2, 3 and so on. An append
//   that a run sends again keeps its `sequence` and its Producer attempt.
//
// In half of the runs, the Store refuses some appends:
//
// - If the Store refuses none, each Stream has its Records in command order, and no `FlushStream`
//   fails. A Stream can miss only the last appends.
// - If it refuses some, the appends that Workflow code issues once it receives a failure are in a
//   later Workflow Task than the earlier appends to the Stream.
#[tokio::test]
async fn a_replay_gives_the_activations_of_the_first_run() {
    let ids = ["s0", "s1", "s2"];
    let mut reached = Reached::default();
    for seed in 0..100 {
        let _seed = SeedOnPanic(seed);
        let mut rng = StdRng::seed_from_u64(seed);
        let script = script(&mut rng);
        let store = MemoryStore::with_streams(&ids).await;
        let refuses = seed % 2 == 1;
        // Each Workflow Task has a Signal, and some have a query or an Update. A Workflow Task that
        // a completion forces has no new event. Once per run, the next Workflow Task may go to a
        // new Worker.
        let (handover, handed_over) = (Arc::new(Notify::new()), Arc::new(Mutex::new(false)));
        let server = {
            let (handover, handed_over) = (handover.clone(), handed_over.clone());
            let mut rng = StdRng::seed_from_u64(!seed);
            Arc::new(Mutex::new(
                move |completion: &WorkflowTaskCompletion, t: &mut TestHistoryBuilder| {
                    let last = completion.commands.last();
                    if last.is_some_and(|command| {
                        command.command_type() == CommandType::CompleteWorkflowExecution
                    }) {
                        return None;
                    }
                    let forced = completion.force_create_new_workflow_task;
                    if !forced {
                        t.add_we_signaled("go", vec![]);
                    }
                    let mut handed = handed_over.lock();
                    if !*handed && rng.random_bool(0.15) {
                        t.add_workflow_task_scheduled_and_started();
                        *handed = true;
                        handover.notify_one();
                        return None;
                    }
                    let mut task = next_task(t);
                    if rng.random_bool(0.3) {
                        let query = WorkflowQuery {
                            query_type: "q".to_string(),
                            ..Default::default()
                        };
                        task.queries
                            .insert(format!("q{}", t.current_event_id()), query);
                    }
                    if !forced && rng.random_bool(0.3) {
                        let update = format!("u{}", t.current_event_id());
                        task.add_update_request(update, t.current_event_id() - 1);
                    }
                    Some(task)
                },
            ))
        };
        let start = |t| {
            let server = server.clone();
            let next = move |completion: &WorkflowTaskCompletion, t: &mut TestHistoryBuilder| {
                (*server.lock())(completion, t)
            };
            start(t, &store, next, None)
        };
        let mut run = start(history());
        let (mut locals_rng, mut store_rng) = (
            StdRng::seed_from_u64(seed + 1),
            StdRng::seed_from_u64(seed + 2),
        );
        let (mut earlier, mut progress) = (None, Progress::default());
        let live = loop {
            let workflow = |activation: &WorkflowActivation| {
                let commands = scripted(&script, &mut progress, earlier.as_mut(), activation);
                for command in &commands {
                    let Command::AppendToStream(append) = command else {
                        continue;
                    };
                    // Hold some appends, so their flushes wait for the Store.
                    if rng.random_bool(0.3) {
                        store.hold_stream(&append.stream.as_ref().unwrap().id);
                    }
                    if refuses && rng.random_bool(0.5) {
                        store.refuse_next(StreamError::new(AnyReason::Unsupported, "Refused"));
                    }
                }
                commands
            };
            let run_id = run.history.lock().get_orig_run_id().to_string();
            let evict = async {
                handover.notified().await;
                run.worker.request_workflow_eviction(&run_id);
                std::future::pending().await
            };
            // Releases the held Streams a random number of yields after a call waits at a hold, so
            // the Store's responses reach the run in random order.
            let release = async {
                loop {
                    store.wait_until(|store| store.pending_calls() > 0).await;
                    for _ in 0..store_rng.random_range(0..30) {
                        tokio::task::yield_now().await;
                    }
                    for id in ids {
                        store.release_stream(id);
                    }
                }
            };
            let live = tokio::select! {
                (jobs, _) = drive_until_evicted(&run.worker, workflow) => jobs,
                () = complete_local_activities(&run.worker, &mut locals_rng) => unreachable!(),
                () = release => unreachable!(),
                () = evict => unreachable!(),
            };
            run.worker.drain_pollers_and_shutdown_ref().await;
            if !*handed_over.lock() || earlier.is_some() {
                break live;
            }
            reached.taken_over += 1;
            // A new Worker with an empty cache receives the Workflow Task the server held back.
            let taken = std::mem::take(&mut progress.taken);
            earlier = Some(Earlier {
                first: with_events(&live),
                taken,
                at: 0,
            });
            progress = Progress::default();
            let history = run.history.lock().clone();
            run = start(history);
        };
        for id in ids {
            store.release_stream(id);
        }
        let first = with_events(&live);
        // Maps the seq of each delivered flush to its activation, and to whether it failed.
        let mut delivered = HashMap::new();
        for job in live.iter().flatten() {
            if let Job::ResolveStreamFlush(flush) = job {
                let failed = matches!(flush.status, Some(resolve_stream_flush::Status::Failed(_)));
                let at = first.iter().position(|jobs| jobs.contains(&summary(job)));
                delivered.insert(flush.seq, (at.unwrap(), failed));
            }
        }
        // Maps the seq of each append to the Producer attempt and the `sequence` of its request.
        let mut sent = HashMap::new();
        for (request, _) in store.requests() {
            let body = request.records[0].body.clone().unwrap();
            let seq = u32::from_be_bytes(body.data.try_into().unwrap());
            let attempt = attempt_key(request.producer.unwrap().kind.as_ref());
            let request = (attempt, request.sequence);
            assert_eq!(
                *sent.entry(seq).or_insert(request),
                request,
                "seed {seed}: {seq}"
            );
        }
        for id in ids {
            // Returns the seq of `command` if it's an append to the Stream.
            let append_seq = |command: &Command| match command {
                Command::AppendToStream(append) if append.stream.as_ref().unwrap().id == id => {
                    Some(append.seq)
                }
                _ => None,
            };
            // The Producer attempts of the appends that `activations` issued to the Stream.
            let attempts = |activations: &[Vec<usize>]| -> HashSet<_> {
                let commands = activations.iter().flatten().flat_map(|step| &script[*step]);
                let sent = commands.filter_map(|command| sent.get(&append_seq(command)?));
                sent.map(|(attempt, _)| *attempt).collect()
            };
            let written = store.bodies(id);
            let (mut appended, mut reported) = (vec![], 0);
            for step in &script {
                let earlier = appended.len();
                for command in step {
                    appended.extend(append_seq(command));
                    let Command::FlushStream(flush) = command else {
                        continue;
                    };
                    let Some((at, failed)) = delivered.get(&flush.seq) else {
                        continue;
                    };
                    if flush.stream.as_ref().unwrap().id != id {
                        continue;
                    }
                    if *failed {
                        let (before, after) = progress.taken.split_at(*at);
                        assert!(
                            attempts(before).is_disjoint(&attempts(after)),
                            "seed {seed}: flush {} failed in the Workflow Task of an append",
                            flush.seq
                        );
                        reached.failed_flushes += 1;
                        reached.failed_after_append += usize::from(appended.len() > earlier);
                    } else {
                        let missing = appended[reported..]
                            .iter()
                            .find(|seq| !written.contains(seq));
                        assert_eq!(missing, None, "seed {seed}: flush {}", flush.seq);
                    }
                    reported = appended.len();
                }
            }
            let mut last = None;
            for (attempt, sequence) in appended.iter().filter_map(|seq| sent.get(seq)) {
                let position = match last {
                    Some((previous, position)) if previous == attempt => position + 1,
                    _ => 1,
                };
                assert_eq!(*sequence, position, "seed {seed}: {id}");
                last = Some((attempt, position));
            }
            let once: HashSet<_> = written.iter().collect();
            assert_eq!(
                once.len(),
                written.len(),
                "seed {seed}: {id} has {written:?}"
            );
            if !refuses {
                assert!(
                    appended.starts_with(&written),
                    "seed {seed}: {id} has {written:?} of {appended:?}"
                );
            }
        }
        assert!(refuses || delivered.values().all(|(_, failed)| !failed));
        // A marker may come without a count or a hash, and replay then has nothing to check it
        // against.
        let (counted, hashed) = (rng.random_bool(0.5), rng.random_bool(0.5));
        let mut history = run.history.lock().clone();
        strip_markers(&mut history, |marker| {
            marker.count = marker.count.filter(|_| counted);
            if !hashed {
                marker.seq_hash = vec![];
            }
        });
        let requests = store.requests().len();
        let mut at = 0;
        let workflow = |_: &WorkflowActivation| replayed(&script, &progress.taken, &mut at);
        let replayed = with_events(&replay(&history, &store, workflow).await);
        assert_eq!(store.requests().len(), requests, "seed {seed}");
        assert_eq!(replayed, first, "seed {seed}");

        for job in live.iter().flatten() {
            reached.flush_results += usize::from(matches!(job, Job::ResolveStreamFlush(_)));
            reached.queries += usize::from(matches!(job, Job::QueryWorkflow(_)));
            reached.updates += usize::from(matches!(job, Job::DoUpdate(_)));
            let cancel = matches!(job, Job::ResolveActivity(activity) if !activity.is_local);
            reached.cancels += usize::from(cancel);
        }
    }
    let Reached {
        flush_results,
        failed_flushes,
        failed_after_append,
        queries,
        updates,
        cancels,
        taken_over,
    } = reached;
    let counts = [
        flush_results,
        failed_flushes,
        failed_after_append,
        queries,
        updates,
        cancels,
        taken_over,
    ];
    assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
}
