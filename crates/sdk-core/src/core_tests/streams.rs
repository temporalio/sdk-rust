//! Tests of Workflow Streams that need a mock server.
//!
//! One test has appends and flushes with many generated runs, which would take too long on a dev
//! server. Its mock server writes each completion into History, so a replay Worker can replay the
//! same run.

use crate::{
    StreamRuntimes, Worker, init_replay_worker,
    internal_flags::CoreInternalFlags,
    replay::{HistoryForReplay, ReplayWorkerInput, TestHistoryBuilder, default_act_sched},
    test_help::{
        MockPollCfg, PollWFTRespExt, ResponseType, WorkerExt, build_mock_pollers,
        hist_to_poll_resp, mock_worker, query_ok, schedule_local_activity_cmd, start_timer_cmd,
        stream_store::{MemoryStore, append_cmd, flush_cmd},
        test_worker_cfg,
    },
    worker::{
        LEGACY_QUERY_ID,
        client::{WorkflowTaskCompletion, mocks::mock_worker_client},
        streams::{append_hash, record_marker, record_read_marker},
    },
};
use futures_util::stream;
use parking_lot::Mutex;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime},
};
use temporalio_common::protos::{
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        activity_task::activity_task,
        external_data::{
            StreamFailure, StreamFlushMarkerData, StreamFlushOffset, StreamReadDelivery,
            StreamReadEntry, StreamReadMarkerData, stream_flush_marker_data, stream_read_delivery,
        },
        workflow_activation::{
            WorkflowActivation, remove_from_cache::EvictionReason, resolve_stream_flush,
            workflow_activation_job::Variant as Job,
        },
        workflow_commands::{
            ActivityCancellationType, CancelStreamSubscription, CompleteWorkflowExecution,
            QueryResult, QuerySuccess, RequestCancelActivity, ScheduleActivity, SubscribeStream,
            UpdateResponse, query_result, update_response, workflow_command::Variant as Command,
        },
        workflow_completion::{AwaitedSubscriptions, Success, WorkflowActivationCompletion},
    },
    temporal::api::{
        command::v1::{RecordMarkerCommandAttributes, command::Attributes},
        common::v1::Payload,
        enums::v1::CommandType,
        failure::v1::Failure,
        history::v1::{MarkerRecordedEventAttributes, history_event},
        query::v1::WorkflowQuery,
        sdk::v1::StreamRef,
        workflowservice::v1::{
            PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedResponse,
        },
    },
};
use temporalio_streams::{
    AnyReason, StreamError, StreamRuntime, StreamStore, attempt::attempt_key,
    proto::StreamErrorReason, record::StoreLimits,
};
use tokio::sync::Notify;

const STORE: &str = "mem";

fn runtimes(store: Arc<dyn StreamStore>) -> StreamRuntimes {
    let runtime = StreamRuntime::new(store, StoreLimits::default());
    StreamRuntimes::new([(STORE.to_string(), Arc::new(runtime))]).unwrap()
}

/// Prints the seed of a generated test if it panics while this guard is alive. A panic on one of
/// Core's threads doesn't have the seed in its message.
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

/// Starts a Worker that polls the Workflow Task at the end of `t`. `next` returns the Workflow Task
/// that the mock server returns with each completion, if any.
fn start(
    t: TestHistoryBuilder,
    store: &Arc<MemoryStore>,
    mut next: impl FnMut(
        &WorkflowTaskCompletion,
        &mut TestHistoryBuilder,
    ) -> Option<PollWorkflowTaskQueueResponse>
    + Send
    + 'static,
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

/// Generates Workflow code. Each step has the commands for one activation that has a job other than
/// a query or an Update. The last step completes the Workflow.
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
                // The last step has no Local Activity, because its marker could come after the
                // command that completes the Workflow. It has no cancelled Activity, because that
                // would produce one more activation.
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
/// After a new Worker takes over the run, an activation that repeats one of `earlier` takes the
/// same steps as on the first Worker.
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
    queries: usize,
    updates: usize,
    /// Activations caused by cancelling an Activity whose command Core doesn't send.
    cancels: usize,
    /// Runs that a new Worker takes over.
    taken_over: usize,
}

// Runs generated Workflow code, and checks these rules:
//
// - A replay delivers the jobs of the first run in the same order, and doesn't call the Store.
// - Each Stream has its Records in command order, each one time. A Stream can miss only the last
//   appends.
// - If a delivered `FlushStream` succeeded, its Stream has the Records of all appends before it.
// - The Records of a Workflow Task in a Stream have the positions 1, 2, 3 and so on. A Record that
//   Core sends again keeps its position and its Producer attempt.
//
// In half of the runs, the Store refuses some appends and loses the response of others. In the
// other half, no `FlushStream` fails.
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
            start(t, &store, next)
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
                    match rng.random_range(0..4) {
                        0 if refuses => {
                            let refused = StreamError::new(AnyReason::Unsupported, "Refused");
                            store.refuse_stream(&append.stream.as_ref().unwrap().id, refused);
                        }
                        1 if refuses => store.lose_next_response(),
                        _ => {}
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
            // Releases the Streams and accepts their appends a random number of yields after a call
            // waits at a hold, so the Store's responses reach the run in random order.
            let release = async {
                loop {
                    store.wait_until(|store| store.pending_calls() > 0).await;
                    for _ in 0..store_rng.random_range(0..30) {
                        tokio::task::yield_now().await;
                    }
                    for id in ids {
                        store.accept_stream(id);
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
        // Maps the seq of each delivered flush to whether it failed.
        let mut delivered = HashMap::new();
        for job in live.iter().flatten() {
            if let Job::ResolveStreamFlush(flush) = job {
                let failed = matches!(flush.status, Some(resolve_stream_flush::Status::Failed(_)));
                delivered.insert(flush.seq, failed);
            }
        }
        // Maps the seq of each append to the Producer attempt and the position of its Record.
        let mut sent = HashMap::new();
        for (request, _) in store.requests() {
            let attempt = attempt_key(request.producer.unwrap().kind.as_ref());
            for (position, record) in (request.sequence..).zip(request.records) {
                let seq = u32::from_be_bytes(record.body.unwrap().data.try_into().unwrap());
                let record = (attempt, position);
                assert_eq!(
                    *sent.entry(seq).or_insert(record),
                    record,
                    "seed {seed}: {seq}"
                );
            }
        }
        for id in ids {
            // Returns the seq of `command` if it's an append to the Stream.
            let append_seq = |command: &Command| match command {
                Command::AppendToStream(append) if append.stream.as_ref().unwrap().id == id => {
                    Some(append.seq)
                }
                _ => None,
            };
            let written = store.bodies(id);
            let mut appended = vec![];
            for command in script.iter().flatten() {
                appended.extend(append_seq(command));
                let Command::FlushStream(flush) = command else {
                    continue;
                };
                if flush.stream.as_ref().unwrap().id != id {
                    continue;
                }
                if delivered.get(&flush.seq) == Some(&false) {
                    assert!(
                        written.starts_with(&appended),
                        "seed {seed}: flush {} succeeded with {written:?} of {appended:?}",
                        flush.seq
                    );
                }
            }
            let mut last = None;
            for (attempt, position) in appended.iter().filter_map(|seq| sent.get(seq)) {
                let expected = match last {
                    Some((previous, position)) if previous == attempt => position + 1,
                    _ => 1,
                };
                assert_eq!(*position, expected, "seed {seed}: {id}");
                last = Some((attempt, expected));
            }
            assert!(
                appended.starts_with(&written),
                "seed {seed}: {id} has {written:?} of {appended:?}"
            );
        }
        let failed = delivered.values().filter(|failed| **failed).count();
        assert!(refuses || failed == 0);
        reached.failed_flushes += failed;
        let history = run.history.lock().clone();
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
        queries,
        updates,
        cancels,
        taken_over,
    } = reached;
    let counts = [
        flush_results,
        failed_flushes,
        queries,
        updates,
        cancels,
        taken_over,
    ];
    assert!(counts.iter().all(|count| *count > 0), "{counts:?}");
}

/// Returns the command for subscription 1 to Stream `s`.
fn subscribe() -> Command {
    let stream = StreamRef {
        id: "s".to_string(),
        store: STORE.to_string(),
    };
    SubscribeStream {
        seq: 1,
        stream: Some(stream),
        ..Default::default()
    }
    .into()
}

/// Returns the marker of a Workflow Task in which the activation with this index gave a refusal to
/// subscription 1.
fn refusal_marker(activation_index: u64) -> RecordMarkerCommandAttributes {
    let refusal = StreamReadDelivery {
        activation_index,
        time: Some(SystemTime::UNIX_EPOCH.into()),
        result: Some(stream_read_delivery::Result::Failure(StreamFailure {
            reason: StreamErrorReason::NotFound.as_str_name().to_string(),
            message: "refused".to_string(),
        })),
    };
    record_read_marker(&StreamReadMarkerData {
        subscriptions: vec![StreamReadEntry {
            seq: 1,
            stream_id: "s".to_string(),
            store: STORE.to_string(),
            deliveries: vec![refusal],
            ..Default::default()
        }],
        ..Default::default()
    })
}

/// Returns the marker of a Workflow Task that had append 1 to Stream `s`, with one Record. If `seq`
/// isn't 0, it's the marker of flush `seq`, which got its result in the activation with this index.
fn append_marker(seq: u32, activation_index: u64) -> RecordMarkerCommandAttributes {
    record_marker(&StreamFlushMarkerData {
        seq,
        activation_index,
        stream_id: "s".to_string(),
        store: STORE.to_string(),
        result: Some(stream_flush_marker_data::Result::Flushed(
            StreamFlushOffset::default(),
        )),
        appended_through: 1,
        count: 1,
        append_hash: append_hash([(1, 1)]).to_vec(),
    })
}

// Core evicts a run that used a Stream after a legacy query whose History ends in an open Workflow
// Task. If the run stayed, it couldn't go on with the next task, because it already handled the
// activations of that Workflow Task, without the Stream marker of another Worker.
//
// 1. Workflow Task 2 is open. Workflow code handles its Signal `go` for the query.
// 2. Another Worker completes Workflow Task 2 with a Stream marker.
// 3. Workflow Task 3 comes to the first Worker, which has to replay Workflow Task 2.
//
// In the cases, Workflow code does this for the Signal `go`:
//
// - `read`: It goes on awaiting its subscription. On the other Worker, it then got a refusal.
// - `cancel`: It cancels its only subscription. On the other Worker, the refusal came with `go`.
// - `append`: It appends, and it has no subscription.
// - `flush`: It appends and flushes. On the other Worker, it then got the result of the flush.
//
// The server sends such a History if the Workflow Task starts after the dispatch of the query and
// before the poll that takes it. A dev server test can't see when a query is between the two.
#[rstest::rstest]
#[case::read(vec![subscribe()], vec![], &[1], refusal_marker(1), &["go", "read"])]
#[case::cancel(
    vec![subscribe()],
    vec![CancelStreamSubscription { seq: 1 }.into()],
    &[],
    refusal_marker(0),
    &["go, read"]
)]
#[case::append(vec![], vec![append(1, "s")], &[], append_marker(0, 0), &["go"])]
#[case::flush(
    vec![],
    vec![append(1, "s"), flush(1, "s")],
    &[],
    append_marker(1, 1),
    &["go", "flush"]
)]
#[tokio::test]
async fn a_run_replays_after_a_query_during_a_workflow_task(
    #[case] init: Vec<Command>,
    #[case] go: Vec<Command>,
    #[case] awaited: &[u32],
    #[case] marker: RecordMarkerCommandAttributes,
    #[case] replayed: &[&str],
) {
    let mut t = history();
    t.add_workflow_task_completed();
    t.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    t.add_we_signaled("go", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let mut query = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;
    query.previous_started_event_id = 3;
    query.started_event_id = 0;
    query.query = Some(WorkflowQuery::default());
    t.add_workflow_task_completed();
    let completed = t.current_event_id();
    t.add(MarkerRecordedEventAttributes {
        marker_name: marker.marker_name,
        details: marker.details,
        workflow_task_completed_event_id: completed,
        ..Default::default()
    });
    t.add_we_signaled("end", vec![]);
    t.add_workflow_task_scheduled_and_started();
    let next = hist_to_poll_resp(&t, "fake_wf_id", ResponseType::AllHistory).resp;

    let tasks = [query, next];
    let mut cfg = MockPollCfg::from_resp_batches("fake_wf_id", t, tasks, mock_worker_client());
    cfg.num_expected_legacy_query_resps = 1;
    let mut mock = build_mock_pollers(cfg);
    let runtimes = runtimes(MemoryStore::with_streams(&["s"]).await);
    mock.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.stream_runtimes = runtimes;
    });
    let worker = mock_worker(mock);
    let mut seen = vec![];
    while seen.last().is_none_or(|last| last != "end") {
        let activation = worker.poll_workflow_activation().await.unwrap();
        let jobs = variants(&activation);
        let names = jobs.iter().map(|job| match job {
            Job::InitializeWorkflow(_) => "init",
            Job::SignalWorkflow(signal) => &signal.signal_name,
            Job::QueryWorkflow(_) => "query",
            Job::ResolveStreamFlush(_) => "flush",
            Job::ResolveStreamRead(_) => "read",
            Job::RemoveFromCache(_) => "evict",
            other => panic!("unexpected job {other:?}"),
        });
        let names = Vec::from_iter(names);
        let commands = match names[0] {
            "init" => init.clone(),
            "go" => go.clone(),
            "query" => vec![query_ok(LEGACY_QUERY_ID, Payload::default())],
            "end" => vec![complete()],
            _ => vec![],
        };
        let mut success = Success::from_variants(commands);
        let seqs = match names[0] {
            "init" if !init.is_empty() => &[1],
            "go" => awaited,
            _ => &[],
        };
        success.awaited_subscriptions = Some(AwaitedSubscriptions {
            seqs: seqs.to_vec(),
        });
        let completion = WorkflowActivationCompletion {
            run_id: activation.run_id.clone(),
            status: Some(success.into()),
            ..Default::default()
        };
        let completed = worker.complete_workflow_activation(completion);
        completed.await.unwrap();
        seen.push(names.join(", "));
    }
    let expected = [
        &["init", "go", "query", "evict", "init"],
        replayed,
        &["end"],
    ]
    .concat();
    assert_eq!(seen, expected);
    worker.drain_pollers_and_shutdown().await;
}
