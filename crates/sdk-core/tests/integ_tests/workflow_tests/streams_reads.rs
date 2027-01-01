//! Stream reads of Workflow code against a dev server.
//!
//! A test takes the place of lang. It polls each activation, and completes it with the commands of
//! its Workflow code and the subscriptions that the code awaits.

use super::streams::{
    HEARTBEAT_TASK_TIMEOUT, STORE, TASK_TIMEOUT, TestRun, accept, append, bounded, complete,
    complete_update, count_of, eviction_reason, flush, flush_results, is_eviction, local_activity,
    reject, replay_worker, runtimes, start_with, start_with_two_workers, starter, summaries,
    summary, task_failure,
};
use crate::common::{CoreWfStarter, eventually};
use assert_matches::assert_matches;
use futures_util::future;
use rand::{RngExt, SeedableRng, rngs::StdRng};
use std::{
    array,
    collections::{BTreeMap, HashMap},
    mem,
    ops::{Deref, RangeInclusive},
    sync::Arc,
    time::{Duration, SystemTime},
};
use temporalio_client::{
    Client, NamespacedClient, UntypedQuery, UntypedSignal, UntypedWorkflow, UntypedWorkflowHandle,
    grpc::WorkflowService,
};
use temporalio_common::{
    data_converters::RawValue,
    protos::{
        constants::STREAM_READ_MARKER_NAME,
        coresdk::{
            FromJsonPayloadExt,
            activity_result::ActivityExecutionResult,
            external_data::{
                StreamFailure, StreamReadDelivery, StreamReadEntry, StreamReadMarkerData,
                stream_read_delivery::Result as ReadResult,
            },
            workflow_activation::{
                ResolveStreamFlush, ResolveStreamRead, WorkflowActivation,
                remove_from_cache::EvictionReason, resolve_stream_read::Status,
                workflow_activation_job::Variant as Job,
            },
            workflow_commands::{
                CancelStreamSubscription, CancelTimer, ModifyWorkflowProperties, StartTimer,
                SubscribeStream, workflow_command::Variant as Command,
            },
            workflow_completion::{
                AwaitedSubscriptions, Success, WorkflowActivationCompletion,
                workflow_activation_completion,
            },
        },
        temporal::api::{
            common::v1::{Memo, Payload, WorkflowExecution},
            enums::v1::{EventType, WorkflowTaskFailedCause},
            history::v1::{History, history_event::Attributes},
            sdk::v1::StreamRef,
            update::v1::UpdateRef,
            workflowservice::v1::{
                PauseWorkflowExecutionRequest, PollWorkflowExecutionUpdateRequest,
                UnpauseWorkflowExecutionRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_sdk_core::{
    PollError, StreamSettings, Worker,
    test_help::{
        query_ok,
        stream_store::{MemoryStore, seq_of},
    },
};
use temporalio_streams::{
    ReadError,
    proto::{DueWatch, ReadRecordsRequest, StreamErrorReason as Reason, StreamRecord},
};
use tokio::sync::{
    Mutex,
    mpsc::{self, UnboundedReceiver},
};
use tonic::IntoRequest;

/// The Workflow Task timeout of the tests that need several Workflow Tasks in one wait. Core
/// completes a Workflow Task at 80% of it.
const SHORT_TASK_TIMEOUT: Duration = Duration::from_secs(2);

/// A read window for the tests in which a run parks.
pub(super) const SHORT_WINDOW: Duration = Duration::from_millis(200);

/// A read window longer than the test.
const LONG_WINDOW: Duration = Duration::MAX;

/// What Workflow code does in one activation: the commands that it sends, and the subscriptions
/// that it awaits after them.
#[derive(Default, Clone)]
pub(super) struct Turn {
    commands: Vec<Command>,
    awaits: Vec<u32>,
}

impl From<Vec<Command>> for Turn {
    fn from(commands: Vec<Command>) -> Self {
        turn(commands, [])
    }
}

pub(super) fn turn(
    commands: impl IntoIterator<Item = Command>,
    awaits: impl IntoIterator<Item = u32>,
) -> Turn {
    Turn {
        commands: commands.into_iter().collect(),
        awaits: awaits.into_iter().collect(),
    }
}

fn subscribe_to(store: &str, seq: u32, id: &str) -> SubscribeStream {
    SubscribeStream {
        seq,
        stream: Some(StreamRef {
            id: id.to_string(),
            store: store.to_string(),
        }),
        ..Default::default()
    }
}

/// Returns the command for subscription `seq` to Stream `id` in [`STORE`], from its first Record.
pub(super) fn subscribe(seq: u32, id: &str) -> Command {
    subscribe_to(STORE, seq, id).into()
}

fn cancel(seq: u32) -> Command {
    CancelStreamSubscription { seq }.into()
}

fn start_timer(seq: u32, time: Duration) -> Command {
    StartTimer {
        seq,
        start_to_fire_timeout: Some(time.try_into().unwrap()),
    }
    .into()
}

/// Returns a command that Core sends to the server immediately.
fn upsert_memo() -> Command {
    ModifyWorkflowProperties {
        upserted_memo: Some(Memo {
            fields: HashMap::from([("read".to_string(), Payload::default())]),
        }),
    }
    .into()
}

/// Returns Workflow code that awaits subscription 1 to Stream `id`, and completes after it received
/// the Record with the number `last`.
fn reads_until(id: &str, last: u32) -> impl FnMut(&WorkflowActivation) -> Turn {
    let open = subscribe(1, id);
    move |activation| {
        if summary(activation).iter().any(|job| job == "init") {
            return turn([open.clone()], [1]);
        }
        if records([activation]).contains(&last) {
            return turn([complete()], []);
        }
        turn([], [1])
    }
}

/// Returns a wrapper around `workflow` that also answers Queries.
fn answers_queries(
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> impl FnMut(&WorkflowActivation) -> Turn {
    move |activation| match &activation.jobs[0].variant {
        Some(Job::QueryWorkflow(query)) => {
            turn([query_ok(&query.query_id, Payload::default())], [])
        }
        _ => workflow(activation),
    }
}

/// The lang side of one Worker. A background task polls continuously, as the SDKs do.
///
/// Core completes a Workflow Task without lang only during a poll. If a test dropped a poll, it
/// could lose that completion.
struct Lang {
    worker: Arc<Worker>,
    activations: Mutex<UnboundedReceiver<Result<WorkflowActivation, PollError>>>,
}

impl Lang {
    fn new(worker: Arc<Worker>) -> Self {
        let (sender, activations) = mpsc::unbounded_channel();
        let polled = worker.clone();
        tokio::spawn(async move {
            loop {
                let polled = polled.poll_workflow_activation().await;
                let ends = polled.is_err();
                if sender.send(polled).is_err() || ends {
                    return;
                }
            }
        });
        Self {
            worker,
            activations: Mutex::new(activations),
        }
    }

    async fn poll(&self) -> Result<WorkflowActivation, PollError> {
        let mut activations = self.activations.lock().await;
        let activation = bounded(activations.recv()).await.unwrap()?;
        println!("{activation}");
        Ok(activation)
    }
}

/// A Workflow on the dev server that reads Streams.
struct ReadRun {
    run: TestRun,
    lang: Lang,
}

impl ReadRun {
    fn new(run: TestRun) -> Self {
        let lang = Lang::new(run.core.clone());
        Self { run, lang }
    }

    /// Evicts the run, which must have no outstanding activation.
    async fn evict(&self) {
        self.core.request_workflow_eviction(&self.run_id);
        let evicted = step(&self.lang, |_| Turn::default()).await;
        assert!(is_eviction(&evicted), "{evicted}");
    }
}

impl Deref for ReadRun {
    type Target = TestRun;

    fn deref(&self) -> &TestRun {
        &self.run
    }
}

async fn start(name: &str, ids: &[&str]) -> (Arc<MemoryStore>, ReadRun) {
    let window = StreamSettings::default().read_window;
    start_with_window(name, ids, window, TASK_TIMEOUT).await
}

/// Starts a Workflow with the given read window and Workflow Task timeout.
async fn start_with_window(
    name: &str,
    ids: &[&str],
    read_window: Duration,
    task_timeout: Duration,
) -> (Arc<MemoryStore>, ReadRun) {
    let settings = StreamSettings::builder().read_window(read_window).build();
    let (store, run) = start_with(name, ids, settings, task_timeout).await;
    (store, ReadRun::new(run))
}

/// Completes the next activation with the turn that `workflow` returns for it. Returns the
/// activation.
async fn step(
    lang: &Lang,
    workflow: impl FnOnce(&WorkflowActivation) -> Turn,
) -> WorkflowActivation {
    let activation = lang.poll().await.unwrap();
    respond(&lang.worker, &activation.run_id, workflow(&activation)).await;
    activation
}

/// Completes the outstanding activation of run `run_id` with `turn`.
pub(super) async fn respond(worker: &Worker, run_id: &str, turn: Turn) {
    let mut success = Success::from_variants(turn.commands);
    success.awaited_subscriptions = Some(AwaitedSubscriptions { seqs: turn.awaits });
    let completion = WorkflowActivationCompletion {
        run_id: run_id.to_string(),
        status: Some(workflow_activation_completion::Status::Successful(success)),
        ..Default::default()
    };
    bounded(worker.complete_workflow_activation(completion))
        .await
        .unwrap();
}

/// Steps until `workflow` completes the Workflow or the run leaves the cache. Returns the
/// activations.
async fn drive(
    lang: &Lang,
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> Vec<WorkflowActivation> {
    let mut activations = vec![];
    loop {
        let mut ends = false;
        let activation = step(lang, |activation| {
            if is_eviction(activation) {
                ends = true;
                return Turn::default();
            }
            let turn = workflow(activation);
            ends = turn.commands.contains(&complete());
            turn
        })
        .await;
        activations.push(activation);
        if ends {
            return activations;
        }
    }
}

fn reads<'a>(
    activations: impl IntoIterator<Item = &'a WorkflowActivation>,
) -> Vec<ResolveStreamRead> {
    let jobs = activations
        .into_iter()
        .flat_map(|activation| &activation.jobs);
    jobs.filter_map(|job| match &job.variant {
        Some(Job::ResolveStreamRead(read)) => Some(read.clone()),
        _ => None,
    })
    .collect()
}

/// Returns the number in the body of each Record of each page, in the order of the pages.
fn pages<'a>(activations: impl IntoIterator<Item = &'a WorkflowActivation>) -> Vec<Vec<u32>> {
    let pages = reads(activations).into_iter();
    pages
        .filter_map(|read| match read.status {
            Some(Status::Records(page)) => Some(
                page.records
                    .iter()
                    .map(|record| seq_of(&record.body))
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

fn records<'a>(activations: impl IntoIterator<Item = &'a WorkflowActivation>) -> Vec<u32> {
    pages(activations).concat()
}

// Workflow code gets each Record of the Stream once and in order, across pages and Workflow Tasks.
//
// The Stream starts with more Records than fit in two pages. A client then appends one Record after
// the completion of each of Workflow Tasks 2 to 7.
//
// Core completes each Workflow Task at its limit, after 1.6 seconds, and asks for a new one. The
// new one comes in the response to the completion, until the run has had its slot for 8 seconds.
// Then it comes from a poll, so another run can use the slot first.
#[tokio::test]
async fn workflow_code_gets_the_records_in_order_across_pages_and_workflow_tasks() {
    let (store, run) =
        start_with_window("reads_in_order", &["s"], LONG_WINDOW, SHORT_TASK_TIMEOUT).await;
    store.append_from_client("s", 1..=600);
    let appends = async {
        for (number, tasks) in (601..=606).zip(2..) {
            run.wait_for_events(EventType::WorkflowTaskCompleted, tasks)
                .await;
            store.append_from_client("s", [number]);
        }
    };
    let ends = drive_to_end(&run, || reads_until("s", 606));
    let ((), activations) = tokio::join!(appends, ends);

    assert_eq!(records(&activations), Vec::from_iter(1..=606));
    let history = run.history().await;
    let started = history.events.iter().filter_map(|event| {
        let Some(Attributes::WorkflowTaskStartedEventAttributes(task)) = &event.attributes else {
            return None;
        };
        Some(task.request_id == "request-from-RespondWorkflowTaskCompleted")
    });
    // The first Workflow Task comes from a poll.
    let from_response = Vec::from_iter(started.skip(1));
    assert!(from_response.contains(&true), "{from_response:?}");
    assert!(from_response.contains(&false), "{from_response:?}");
}

// A page has at most `max_records` Records and `max_bytes` bytes. A larger Record comes alone, so
// it doesn't stop the subscription.
#[tokio::test]
async fn a_page_keeps_the_limits_of_its_subscription() {
    let (store, run) = start("read_page_limits", &["s", "t"]).await;
    store.append_from_client("s", 1..=5);
    let body = |size: usize| Payload::from([&9u32.to_be_bytes()[..], &vec![0; size]].concat());
    store.append_bodies("t", [body(10), body(10), body(1000), body(10)]);
    let by_count = SubscribeStream {
        max_records: 2,
        ..subscribe_to(STORE, 1, "s")
    };
    let by_size = SubscribeStream {
        max_bytes: 200,
        ..subscribe_to(STORE, 2, "t")
    };
    let mut received = 0;
    let activations = drive(&run.lang, |activation| {
        received += reads([activation]).len();
        match received {
            0 => turn([by_count.clone().into(), by_size.clone().into()], [1, 2]),
            6 => turn([complete()], []),
            _ => turn([], [1, 2]),
        }
    })
    .await;

    let sizes = |seq: u32| -> Vec<usize> {
        let reads = reads(&activations)
            .into_iter()
            .filter(|read| read.seq == seq);
        reads
            .map(|read| match read.status {
                Some(Status::Records(page)) => page.records.len(),
                other => panic!("expected Records, received {other:?}"),
            })
            .collect()
    };
    assert_eq!(sizes(1), [2, 2, 1]);
    assert_eq!(sizes(2), [2, 1, 1]);
}

// Core delivers a page only to a subscription that Workflow code awaits, and in the order of the
// `seq` if there are several. Both Streams have Records from the start.
//
// 1. Workflow code opens both subscriptions and awaits only the second one.
// 2. After its page, Workflow code awaits both.
// 3. Workflow code cancels the first one, and the Stream gets another Record. Workflow code gets
//    only the Record of the second Stream.
#[tokio::test]
async fn core_delivers_only_to_an_awaited_subscription() {
    let (store, run) = start("reads_awaited_only", &["s", "t"]).await;
    store.append_from_client("s", [1]);
    store.append_from_client("t", [2]);
    let init = step(&run.lang, |_| {
        turn([subscribe(1, "s"), subscribe(2, "t")], [2])
    })
    .await;
    let second = step(&run.lang, |_| {
        store.append_from_client("t", [3]);
        turn([], [1, 2])
    })
    .await;
    let mut both = vec![];
    while records(&both).len() < 2 {
        both.push(step(&run.lang, |_| turn([], [1, 2])).await);
    }
    run.signal("cancel").await;
    let cancelled = step(&run.lang, |_| {
        store.append_from_client("s", [4]);
        store.append_from_client("t", [5]);
        // A second cancel of the same subscription does nothing.
        turn([cancel(1), cancel(1)], [2])
    })
    .await;
    let last = step(&run.lang, |_| turn([complete()], [])).await;

    assert_eq!(summaries(&[init, second]), [["init"], ["read 2"]]);
    let mut received = records(&both);
    received.sort_unstable();
    assert_eq!(received, [1, 3]);
    assert_eq!(summary(&cancelled), ["signal cancel"]);
    assert_eq!(records([&last]), [5]);
}

// A refused read fails only its subscription. Workflow code gets the refusal and goes on, here with
// a subscription to another Stream.
#[tokio::test]
async fn a_refused_read_ends_its_subscription() {
    let (store, run) = start("read_refused", &["s"]).await;
    store.append_from_client("s", [1]);
    let activations = drive(&run.lang, |activation| match &summary(activation)[0][..] {
        "init" => turn([subscribe(1, "missing")], [1]),
        "read 1" => turn([subscribe(2, "s"), cancel(1)], [1, 2]),
        _ => turn([complete()], []),
    })
    .await;

    let [refused, page] = &reads(&activations)[..] else {
        panic!("{activations:?}");
    };
    let Some(Status::Failed(failure)) = &refused.status else {
        panic!("expected a refusal, received {refused:?}");
    };
    assert_eq!((refused.seq, failure.reason()), (1, Reason::NotFound));
    assert_eq!(page.seq, 2);
    assert_eq!(records(&activations), [1]);
    assert_eq!(
        count_of(&run.history().await, EventType::WorkflowTaskFailed),
        0
    );
}

// Checks that Core fails a Workflow Task if the Store doesn't support watches, and that Workflow
// code doesn't receive an error. A deploy can fix the Store. Core checks this before the first
// read, because the run can park for the first time long after the deploy.
//
// The first Workflow Task also has an append. Core completes it and fails the next one, so the
// retry doesn't append again.
#[tokio::test]
async fn a_store_without_watches_fails_a_workflow_task_after_its_appends() {
    let (store, run) = start("read_no_watches", &["s"]).await;
    store.have_no_watches();
    let commands = [append(1, "s"), subscribe(1, "s")];
    let activations = drive(&run.lang, |_| turn(commands.clone(), [1])).await;

    assert_eq!(summaries(&activations), [["init"], ["evict"]]);
    let history = run.history().await;
    let (cause, message) = task_failure(&history);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(message.contains("The Store has no watches"), "{message}");
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
    assert_eq!(store.bodies("s"), [1]);
    assert_eq!(store.reads(), []);
}

/// Returns the watch that the run left after the Record at `index` in Stream `id`.
fn watch_after(run: &TestRun, store: &MemoryStore, id: &str, index: usize) -> DueWatch {
    DueWatch {
        id: format!("{}/{}", run.run_id, run.starter.get_wf_id()),
        stream_id: id.to_string(),
        after_offset: store.offset(id, index),
    }
}

/// Steps through `count` activations of `run`, and then waits until the server has the completion
/// of `tasks` Workflow Tasks. Returns the activations.
async fn steps_until_parked(
    run: &ReadRun,
    count: usize,
    tasks: usize,
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> Vec<WorkflowActivation> {
    let mut activations = vec![];
    for _ in 0..count {
        activations.push(step(&run.lang, &mut workflow).await);
    }
    tokio::select! {
        () = run.wait_for_events(EventType::WorkflowTaskCompleted, tasks) => activations,
        activation = run.lang.poll() => panic!("expected no activation, received {activation:?}"),
    }
}

// A run that waits on a quiet Stream parks. It leaves a watch at its cursor, and its History gets
// no more events.
//
// A Signal then starts a Workflow Task. Core reads the Stream again in it. The first Signal finds
// no Record, and the run parks again without another read window. The second one finds a Record.
#[tokio::test]
async fn a_run_parks_on_a_quiet_stream_and_reads_again_in_its_next_workflow_task() {
    let (store, run) = start_with_window("read_parks", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.hold_watches();
    store.append_from_client("s", [1, 2]);
    let mut workflow = reads_until("s", 3);
    let first = steps_until_parked(&run, 2, 1, &mut workflow).await;
    assert_eq!(summaries(&first), [["init"], ["read 1"]]);
    assert_eq!(store.watches(), [watch_after(&run, &store, "s", 1)]);
    let parked = run.history().await;
    // If Core asked for a new Workflow Task, it did so in the same call, and its event would be
    // here already.
    assert_eq!(count_of(&parked, EventType::WorkflowTaskScheduled), 1);

    let reads = store.reads().len();
    run.signal("quiet").await;
    let quiet = steps_until_parked(&run, 1, 2, &mut workflow).await;
    assert_eq!(summaries(&quiet), [["signal quiet"]]);
    let waits = |read: &ReadRecordsRequest| {
        read.wait
            .is_some_and(|wait| wait != prost_types::Duration::default())
    };
    let quiet = store.reads().split_off(reads);
    assert!(!quiet.iter().any(waits));
    // The Store still has the first watch, so only the read shows that Core left one again.
    assert!(quiet.last().unwrap().watch.is_some());

    store.append_from_client("s", [3]);
    run.signal("record").await;
    let last = drive(&run.lang, workflow).await;
    assert_eq!(summaries(&last), [["signal record"], ["read 1"]]);
    assert_eq!(records(&last), [3]);
}

// A Local Activity keeps the Workflow Task open after the read window, and Core reads on until the
// limit of the Workflow Task. If the Local Activity ends before that, the run parks immediately.
#[tokio::test]
async fn a_run_parks_when_its_local_activity_ends() {
    let (store, run) =
        start_with_window("read_local_parks", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let code = |activation: &WorkflowActivation| match &summary(activation)[0][..] {
        "init" => turn([subscribe(1, "s"), local_activity(1)], [1]),
        _ => turn([], [1]),
    };
    step(&run.lang, code).await;
    let (_, task_token) = run.next_local_activity().await;
    let waits_long = |read: &ReadRecordsRequest| {
        let wait = read.wait.unwrap_or_default();
        Duration::try_from(wait).unwrap() > SHORT_WINDOW
    };
    store
        .wait_until(|store| store.reads().iter().any(waits_long))
        .await;
    let result = ActivityExecutionResult::ok(vec![1].into());
    run.end_local_activity(task_token, result).await;
    let last = steps_until_parked(&run, 1, 1, code).await;
    assert_eq!(summaries(&last), [["local 1"]]);
    assert_eq!(store.watches().len(), 1);
}

// A Record can come after the read window and before the watch. The last read then returns it, and
// Core delivers it in the same Workflow Task.
#[tokio::test]
async fn a_record_that_the_last_read_finds_keeps_the_workflow_task_open() {
    let (store, run) =
        start_with_window("read_last_finds", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.hold_last_reads("s");
    let appends = async {
        store
            .wait_until(|store| store.reads().iter().any(|read| read.watch.is_some()))
            .await;
        store.append_from_client("s", [1]);
        store.accept_reads("s");
    };
    let ((), activations) = tokio::join!(appends, drive(&run.lang, reads_until("s", 1)));

    assert_eq!(summaries(&activations), [["init"], ["read 1"]]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
    assert_eq!(store.watches(), []);
}

// A command for the server ends the wait for Records. Core immediately makes the last read, which
// leaves a watch in the Store, and completes the Workflow Task with the command.
//
// A Timer often limits a read, so its command waits for the end of the read window. Core then makes
// two reads, and the first one waits for a Record.
#[rstest::rstest]
#[case::command(upsert_memo(), LONG_WINDOW, 1)]
#[case::timer(start_timer(1, Duration::from_secs(3600)), SHORT_WINDOW, 2)]
#[case::far_timer(start_timer(1, Duration::from_secs(i64::MAX.unsigned_abs())), SHORT_WINDOW, 2)]
#[tokio::test]
async fn a_command_ends_the_wait_for_records_except_a_timer(
    #[case] command: Command,
    #[case] window: Duration,
    #[case] reads: usize,
) {
    let (store, run) = start_with_window("read_and_command", &["s"], window, TASK_TIMEOUT).await;
    let code = |_: &WorkflowActivation| turn([subscribe(1, "s"), command.clone()], [1]);
    steps_until_parked(&run, 1, 1, code).await;

    assert_eq!(store.reads().len(), reads);
    let [watch] = &store.watches()[..] else {
        panic!("expected one watch, found {:?}", store.watches());
    };
    assert!(watch.after_offset.is_empty());
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskScheduled), 1);
}

// Checks that Core keeps no page for a parked run if Workflow code doesn't await the subscription.
// The next read starts from the same position, so Workflow code receives each Record once.
//
// 1. Workflow code receives Record 1 of Stream `s` and then awaits only Stream `quiet`. The page
//    limit is one Record, and Core already reads the next page.
// 2. The run parks.
// 3. After a Signal, Workflow code awaits the first subscription again and receives Record 2.
//
// In the case `page`, Core has Record 2 when the run parks. In the case `read`, the read still waits
// for it, because a command ends the Workflow Task.
#[rstest::rstest]
#[case::page(1..=2, vec![], SHORT_WINDOW)]
#[case::read(1..=1, vec![upsert_memo()], LONG_WINDOW)]
#[tokio::test]
async fn a_parked_run_reads_an_unawaited_page_again(
    #[case] first: RangeInclusive<u32>,
    #[case] commands: Vec<Command>,
    #[case] window: Duration,
) {
    let (store, run) =
        start_with_window("read_unawaited", &["s", "quiet"], window, TASK_TIMEOUT).await;
    store.append_from_client("s", first.clone());
    let one_at_a_time = SubscribeStream {
        max_records: 1,
        ..subscribe_to(STORE, 1, "s")
    };
    let open = [one_at_a_time.into(), subscribe(2, "quiet")];
    let mut workflow = |activation: &WorkflowActivation| match &summary(activation)[0][..] {
        "init" => turn(open.clone(), [1]),
        "signal go" => turn([], [1]),
        _ if records([activation]) == [2] => turn([complete()], []),
        _ => turn(commands.clone(), [2]),
    };
    let parked = steps_until_parked(&run, 2, 1, &mut workflow).await;
    assert_eq!(records(&parked), [1]);

    store.append_from_client("s", first.end() + 1..=2);
    let reads = store.reads().len();
    run.signal("go").await;
    let last = drive(&run.lang, workflow).await;
    assert_eq!(summaries(&last), [["signal go"], ["read 1"]]);
    let reads = store.reads().split_off(reads);
    let again = reads.iter().find(|read| read.stream_id == "s");
    let again = again.expect("Core has to read the page again");
    assert_eq!(again.after_offset, store.offset("s", 0));
}

/// How a run leaves its Worker.
#[derive(Debug, PartialEq)]
enum Leaves {
    Evicted,
    EvictedDuringLastRead,
    WorkerShutDown,
}

// A run that leaves its Worker while it waits for Records ends the wait with a watch, so another
// Worker can go on. It leaves for one of these reasons:
//
// - An eviction. Lang gets it after Core completed the Workflow Task. The eviction can also come
//   while Core already makes the last read.
// - The shutdown of the Worker. It doesn't wait for the end of the read window.
#[rstest::rstest]
#[case::eviction(Leaves::Evicted, LONG_WINDOW)]
#[case::eviction_during_the_last_read(Leaves::EvictedDuringLastRead, SHORT_WINDOW)]
#[case::shutdown(Leaves::WorkerShutDown, LONG_WINDOW)]
#[tokio::test]
async fn a_run_that_leaves_its_worker_parks_with_a_watch(
    #[case] leaves: Leaves,
    #[case] window: Duration,
) {
    let (store, run) = start_with_window("read_leaves", &["s"], window, TASK_TIMEOUT).await;
    store.append_from_client("s", [1]);
    store.hold_last_reads("s");
    let mut workflow = reads_until("s", 2);
    step(&run.lang, &mut workflow).await;
    step(&run.lang, &mut workflow).await;
    // The first read returned Record 1. The second one waits for the next Record. With the short
    // window, a last read follows it.
    let last = leaves == Leaves::EvictedDuringLastRead;
    store
        .wait_until(|store| {
            let reads = store.reads();
            let current = reads
                .last()
                .is_some_and(|read| read.watch.is_some() == last);
            store.waiting_reads() == 1 && reads.len() >= 2 && current
        })
        .await;
    if leaves == Leaves::WorkerShutDown {
        store.accept_reads("s");
        run.core.initiate_shutdown();
        assert_matches!(run.lang.poll().await, Err(PollError::ShutDown));
    } else {
        run.core.request_workflow_eviction(&run.run_id);
        // Core returns this number after it handled the request for the eviction.
        run.core.cached_workflows().await;
        store.accept_reads("s");
        let evicted = step(&run.lang, |_| Turn::default()).await;
        assert!(is_eviction(&evicted), "{evicted}");
    }

    assert_eq!(store.watches(), [watch_after(&run, &store, "s", 0)]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskCompleted), 1);
    assert_eq!(count_of(&history, EventType::WorkflowTaskScheduled), 1);
}

/// Returns the time of the event at `index`.
fn time_of(history: &History, index: usize) -> SystemTime {
    let time = history.events[index].event_time.unwrap();
    time.try_into().unwrap()
}

/// Returns the data of the read markers of each completed Workflow Task in `history`.
fn read_markers(history: &History) -> Vec<Vec<StreamReadMarkerData>> {
    let mut tasks: Vec<Vec<StreamReadMarkerData>> = vec![];
    for event in &history.events {
        match &event.attributes {
            Some(Attributes::WorkflowTaskCompletedEventAttributes(_)) => tasks.push(vec![]),
            Some(Attributes::MarkerRecordedEventAttributes(marker))
                if marker.marker_name == STREAM_READ_MARKER_NAME =>
            {
                let data = &marker.details["data"].payloads[0];
                let marker = StreamReadMarkerData::from_json_payload(data).unwrap();
                tasks.last_mut().unwrap().push(marker);
            }
            _ => {}
        }
    }
    tasks
}

// Checks that History has a read marker for each Workflow Task that delivered a read result, and
// none for the others. The marker has the activation index of each delivery and a hash of the
// Records, but it doesn't contain any Record data.
//
// 1. The first Workflow Task delivers two pages of Stream `s`, in its second and third activation.
// 2. The second one delivers the refusal of a read from a Stream that doesn't exist.
// 3. The third one delivers nothing.
// 4. The last one delivers one more page of Stream `s`.
#[tokio::test]
async fn history_has_a_marker_for_each_workflow_task_that_delivered() {
    let (store, run) = start_with_window("read_marker", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.hold_watches();
    store.append_from_client("s", [1, 2, 3]);
    let two_at_a_time = SubscribeStream {
        max_records: 2,
        ..subscribe_to(STORE, 1, "s")
    };
    let mut workflow = |activation: &WorkflowActivation| match &summary(activation)[0][..] {
        "init" => turn([two_at_a_time.clone().into()], [1]),
        "signal missing" => turn([subscribe(2, "missing")], [2]),
        _ => turn([], [1]),
    };
    let one = steps_until_parked(&run, 3, 1, &mut workflow).await;
    run.signal("missing").await;
    let two = steps_until_parked(&run, 2, 2, &mut workflow).await;
    run.signal("nothing").await;
    steps_until_parked(&run, 1, 3, &mut workflow).await;
    store.append_from_client("s", [4]);
    run.signal("record").await;
    let four = steps_until_parked(&run, 2, 4, &mut workflow).await;

    let delivery = |activation: &WorkflowActivation, activation_index, result| StreamReadDelivery {
        activation_index,
        // The delivery sets the Workflow time.
        time: activation.timestamp,
        result: Some(result),
    };
    let [
        ResolveStreamRead {
            status: Some(Status::Failed(refusal)),
            ..
        },
    ] = &reads(&two)[..]
    else {
        panic!("expected a refusal, received {two:?}");
    };
    let refusal = StreamFailure {
        reason: refusal.reason().as_str_name().to_string(),
        message: refusal.message.clone(),
    };
    let entry = |seq, stream_id: &str, after_offset, deliveries| StreamReadEntry {
        seq,
        stream_id: stream_id.to_string(),
        store: STORE.to_string(),
        after_offset,
        deliveries,
        hash: vec![],
    };
    let pages = vec![
        delivery(&one[1], 1, ReadResult::Records(2)),
        delivery(&one[2], 2, ReadResult::Records(1)),
    ];
    let refused = vec![delivery(&two[1], 1, ReadResult::Failure(refusal))];
    let last_page = vec![delivery(&four[1], 1, ReadResult::Records(1))];
    let mut hashes = vec![];
    let entries = read_markers(&run.history().await).into_iter().map(|task| {
        let entries = task.into_iter().flat_map(|marker| marker.subscriptions);
        let entries = entries.map(|mut entry| {
            hashes.push(mem::take(&mut entry.hash).len());
            entry
        });
        entries.collect::<Vec<_>>()
    });
    assert_eq!(
        Vec::from_iter(entries),
        [
            vec![entry(1, "s", vec![], pages)],
            vec![entry(2, "missing", vec![], refused)],
            vec![],
            vec![entry(1, "s", store.offset("s", 2), last_page)],
        ]
    );
    // The hash has one version byte and 16 bytes, for any number of Records.
    assert_eq!(hashes, [17, 0, 17]);
}

/// The parts of an activation that a replay has to repeat: its jobs, its reads, its flush results
/// and its time.
type Repeated = (
    Vec<String>,
    Vec<ResolveStreamRead>,
    Vec<ResolveStreamFlush>,
    Option<prost_types::Timestamp>,
);

/// Returns the parts of `activations` that a replay has to repeat. It leaves out a rejected Update,
/// because History doesn't contain the Update.
fn repeated(activations: &[WorkflowActivation]) -> Vec<Repeated> {
    let activations = activations.iter().map(|activation| {
        let mut jobs = summary(activation);
        jobs.retain(|job| !job.starts_with("update reject"));
        (
            jobs,
            reads([activation]),
            flush_results([activation]),
            activation.timestamp,
        )
    });
    activations.filter(|(jobs, ..)| !jobs.is_empty()).collect()
}

/// Asserts that two runs have the same activations. A failure shows the first one that differs.
fn assert_repeats(run: &[Repeated], other: &[Repeated]) {
    for (index, (activation, other)) in run.iter().zip(other).enumerate() {
        assert_eq!(activation, other, "activation {index}");
    }
    assert_eq!(run.len(), other.len());
}

/// Replays `history` with `workflow` on a Worker that has `store`. Returns the activations before
/// the eviction, and its reason.
async fn replay(
    history: &History,
    store: &Arc<MemoryStore>,
    workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> (Vec<WorkflowActivation>, EvictionReason) {
    let worker = replay_worker(history, runtimes([(STORE, store.clone())]));
    until_evicted(&Lang::new(Arc::new(worker)), workflow).await
}

/// Completes each activation with `workflow` until the run leaves the cache. Returns
/// the activations before the eviction, and its reason.
async fn until_evicted(
    lang: &Lang,
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> (Vec<WorkflowActivation>, EvictionReason) {
    let mut activations = vec![];
    loop {
        let activation = step(lang, |activation| match is_eviction(activation) {
            true => Turn::default(),
            false => workflow(activation),
        })
        .await;
        if let Some(reason) = eviction_reason(&activation) {
            return (activations, reason);
        }
        activations.push(activation);
    }
}

/// Drives `run` until its Workflow completes. Returns the activations since the last eviction.
///
/// On a slow machine, a Workflow Task can time out, and the run then leaves the cache. New Workflow
/// code replays it, so the result has each activation of the Workflow in both cases.
async fn drive_to_end<Code: FnMut(&WorkflowActivation) -> Turn>(
    run: &ReadRun,
    code: impl Fn() -> Code,
) -> Vec<WorkflowActivation> {
    loop {
        let (activations, _) = until_evicted(&run.lang, code()).await;
        let history = run.history().await;
        if count_of(&history, EventType::WorkflowExecutionCompleted) == 1 {
            return activations;
        }
    }
}

/// Workflow code that chooses its commands with a random number generator. It makes the same
/// choices for the same activations, so a replay that delivers something else gives other commands.
struct RandomReader {
    rng: StdRng,
    /// The number of activations until the Workflow completes.
    turns: u32,
    /// The last `seq`. Each turn takes the next one for all of its new commands.
    last_seq: u32,
    open: BTreeMap<u32, &'static str>,
    awaited: Vec<u32>,
    /// The time of each Timer that the code started, by its `seq`.
    timers: BTreeMap<u32, Duration>,
    /// The `seq` of the last Timer, until it fires or the code cancels it.
    last_timer: Option<u32>,
    /// Where a new subscription can start. Each page that the Workflow receives adds the offset of
    /// its last Record.
    offsets: Vec<(&'static str, Vec<u8>)>,
}

impl RandomReader {
    fn new(seed: u64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            turns: 40,
            last_seq: 0,
            open: BTreeMap::new(),
            awaited: vec![],
            timers: BTreeMap::new(),
            last_timer: None,
            offsets: vec![("s", vec![]), ("t", vec![]), ("missing", vec![])],
        }
    }

    fn turn(&mut self, activation: &WorkflowActivation) -> Turn {
        let mut commands = vec![];
        let mut only_rejects = true;
        for job in activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref())
        {
            match job {
                Job::DoUpdate(update) if update.name.starts_with("reject") => {
                    commands.push(reject(&update.protocol_instance_id));
                    continue;
                }
                Job::DoUpdate(update) => {
                    let id = &update.protocol_instance_id;
                    commands.extend([accept(id), complete_update(id)]);
                }
                Job::ResolveStreamRead(read) => match &read.status {
                    Some(Status::Records(page)) => {
                        let last = page.records.last().unwrap().offset.clone();
                        self.offsets.push((self.open[&read.seq], last));
                    }
                    _ => {
                        self.open.remove(&read.seq);
                    }
                },
                Job::FireTimer(timer) => {
                    self.last_timer.take_if(|last| *last == timer.seq);
                }
                _ => {}
            }
            only_rejects = false;
        }
        // A replay doesn't have this activation, so it must not change the choices.
        if only_rejects {
            return turn(commands, self.awaited.clone());
        }
        self.turns -= 1;
        if self.turns == 0 {
            commands.push(complete());
            return turn(commands, []);
        }
        self.last_seq += 1;
        let seq = self.last_seq;
        if self.open.is_empty() || (self.open.len() < 4 && self.rng.random_bool(0.3)) {
            let from = self.rng.random_range(0..self.offsets.len());
            let (stream, after_offset) = self.offsets[from].clone();
            let subscribe = SubscribeStream {
                after_offset,
                max_records: self.rng.random_range(1..=4),
                ..subscribe_to(STORE, seq, stream)
            };
            commands.push(subscribe.into());
            self.open.insert(seq, stream);
        }
        if self.rng.random_bool(0.1) {
            commands.push(cancel(self.open.pop_first().unwrap().0));
        }
        if self.rng.random_bool(0.2) {
            commands.extend([append(seq, "out"), flush(seq, "out")]);
        }
        if self.rng.random_bool(0.3)
            && let Some(seq) = self.last_timer.take()
        {
            commands.push(CancelTimer { seq }.into());
        }
        if self.rng.random_bool(0.3) {
            let time = Duration::from_millis(self.rng.random_range(1..60));
            commands.push(start_timer(seq, time));
            self.timers.insert(seq, time);
            self.last_timer = Some(seq);
        }
        let rng = &mut self.rng;
        let open = self.open.keys().copied();
        self.awaited = open.filter(|_| rng.random_bool(0.7)).collect();
        turn(commands, self.awaited.clone())
    }
}

// A replay delivers the same results in the same activations as the first run, for random Workflow
// code. The code opens and cancels subscriptions to three Streams, awaits some of them, appends,
// flushes, and starts and cancels Timers.
//
// - While the code runs, clients append Records, and send Signals and Updates. The code rejects
//   about half of the Updates, and those leave no event.
// - The test evicts the run at random times. After each eviction, the replay gives the same
//   activations as before it.
// - A replay Worker gives them again at the end, and it leaves no watch in the Store. In all runs
//   together, the replay Workers make fewer Store calls than they deliver pages.
#[tokio::test]
async fn a_replay_repeats_the_reads_of_random_workflow_code() {
    let ran = (0..16).map(|seed| async move {
        let streams = ["s", "t", "out"];
        let name = format!("read_replay_{seed}");
        let window = Duration::from_millis(20);
        let (store, run) = start_with_window(&name, &streams, window, TASK_TIMEOUT).await;
        let clients = async {
            let mut rng = StdRng::seed_from_u64(seed);
            let mut number = 0;
            loop {
                number += 1;
                let stream = ["s", "t"][rng.random_range(0..2)];
                store.append_from_client(stream, number * 10..number * 10 + rng.random_range(0..6));
                if rng.random_bool(0.2) {
                    run.core.request_workflow_eviction(&run.run_id);
                }
                // The last Signal or Update fails, because the Workflow ends.
                if rng.random_bool(0.2) {
                    let _ = run.try_signal("go").await;
                }
                let update = ["accept", "reject"][rng.random_range(0..2)];
                let _ = run.update(&format!("{update} {number}")).await;
            }
        };
        let lang = async {
            let mut lives = vec![];
            let mut appends_again = false;
            loop {
                let mut code = RandomReader::new(seed);
                let (activations, reason) =
                    until_evicted(&run.lang, |activation| code.turn(activation)).await;
                let history = run.history().await;
                if count_of(&history, EventType::WorkflowExecutionCompleted) == 1 {
                    if !appends_again {
                        assert!(store.bodies("out").is_sorted(), "{:?}", store.bodies("out"));
                    }
                    return (lives, activations, history);
                }
                match reason {
                    EvictionReason::LangRequested => lives.push(activations),
                    // The server refuses the last completion if an Update came in the meantime. Its
                    // Workflow Task then isn't in History, and the retry appends again.
                    EvictionReason::UnhandledCommand => appends_again = true,
                    // The server can drop the first Workflow Task if it only rejects an Update, so
                    // Core evicts the run after it.
                    EvictionReason::Unspecified => assert_eq!(activations.len(), 1),
                    other => panic!("seed {seed}: unexpected eviction {other:?}"),
                }
            }
        };
        let (lives, last, history) = tokio::select! {
            lives = lang => lives,
            () = clients => unreachable!(),
        };

        let has = |activation: &WorkflowActivation, kind| {
            let jobs = summary(activation);
            jobs.iter().filter(|job| job.starts_with(kind)).count()
        };
        let all = lives.iter().flatten().chain(&last);
        for activation in all {
            let jobs = (has(activation, "update"), has(activation, "read"));
            assert!(jobs.0 == 0 || jobs.1 == 0, "{activation}");
        }
        let shared = last.iter().filter(|&next| has(next, "read") > 1).count();
        // The page could have come with the Update, because both are in the same Workflow Task.
        let waited = last.windows(2).filter(|pair| {
            let [update, page] = pair else {
                return false;
            };
            let same_task = update.history_length == page.history_length;
            same_task && has(update, "update") > 0 && has(page, "read") > 0
        });
        let waited = waited.count();
        let last = repeated(&last);
        for live in &lives {
            // An eviction can come before the end.
            let live = repeated(live);
            assert_repeats(&live, &last[..live.len()]);
        }
        let calls = store.reads().len();
        let mut code = RandomReader::new(seed);
        let (replayed, reason) = replay(&history, &store, |activation| code.turn(activation)).await;
        assert_eq!(reason, EvictionReason::LangRequested);
        assert_repeats(&repeated(&replayed), &last);
        let calls = store.reads().split_off(calls);
        assert!(calls.iter().all(|call| call.watch.is_none()));
        let shortened = history
            .events
            .iter()
            .filter(|event| match &event.attributes {
                Some(Attributes::TimerStartedEventAttributes(timer)) => {
                    let time = timer.start_to_fire_timeout.unwrap().try_into();
                    let seq = timer.timer_id.parse().unwrap();
                    Ok(code.timers[&seq]) != time
                }
                _ => false,
            });
        let pages = pages(&replayed).len();
        let shortened = shortened.count();
        [lives.len(), pages, calls.len(), shared, waited, shortened]
    });
    let ran = future::join_all(ran).await;
    let [evictions, pages, calls, shared, waited, shortened] =
        array::from_fn(|count| ran.iter().map(|run| run[count]).sum::<usize>());
    println!("{ran:?}");
    assert!(calls < pages, "{calls} calls for {pages} pages");
    // At least one of the random runs has to get into each of these cases. Otherwise, the test
    // doesn't check them.
    assert!(evictions > 0);
    assert!(shared > 0, "no activation had the pages of two reads");
    assert!(waited > 0, "no page waited for an Update");
    assert!(shortened > 0, "no Timer waited for a read");
}

// If the Stream doesn't have the Records of the first run any more, the replay fails the Workflow
// Task, and Workflow code doesn't run. Core doesn't report nondeterminism, because the code didn't
// change and that error could fail the Workflow. Once the Records are back, the run goes on.
#[rstest::rstest]
#[case::gone(
    |records: &mut Vec<StreamRecord>| drop(records.pop()),
    "received 2 Records in this Workflow Task, and Stream `s` has only 1 of them"
)]
#[case::changed(
    |records: &mut Vec<StreamRecord>| records[1].body = records[0].body.clone(),
    "Stream `s` returned other Records than Stream subscription 1 received in the first run"
)]
#[tokio::test]
async fn a_replay_without_the_records_of_the_first_run_fails_its_workflow_task(
    #[case] change: fn(&mut Vec<StreamRecord>),
    #[case] message: &str,
) {
    let (store, run) = start_with_window("read_lost", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.append_from_client("s", [1, 2]);
    steps_until_parked(&run, 2, 1, reads_until("s", 3)).await;
    run.evict().await;

    let records = store.records("s");
    store.tamper("s", change);
    run.signal("go").await;
    let (activations, _) = until_evicted(&run.lang, |_| panic!("Workflow code ran")).await;
    assert_eq!(activations, []);
    let (cause, failure) = task_failure(&run.history().await);
    assert_eq!(cause, WorkflowTaskFailedCause::StreamFailure);
    assert!(failure.contains(message), "{failure}");

    store.tamper("s", |changed| *changed = records);
    store.append_from_client("s", [3]);
    // The server retries immediately, so a retry can still find the changed Records.
    let received = bounded(async {
        loop {
            let received = pages(&drive(&run.lang, reads_until("s", 3)).await);
            if !received.is_empty() {
                return received;
            }
        }
    });
    assert_eq!(received.await, [vec![1, 2], vec![3]]);
}

// A short outage of the storage service during a replay doesn't fail the Workflow Task. Core reads
// again until the Store responds.
#[tokio::test]
async fn a_replay_waits_for_the_end_of_a_short_outage() {
    let (store, run) =
        start_with_window("read_outage_replay", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.append_from_client("s", [1]);
    steps_until_parked(&run, 2, 1, reads_until("s", 2)).await;
    run.evict().await;

    store.fail_reads(
        "s",
        ReadError::store_unavailable("The storage service is down"),
    );
    let calls = store.reads().len();
    run.signal("go").await;
    let outage = async {
        store
            .wait_until(|store| store.reads().len() == calls + 2)
            .await;
        store.accept_reads("s");
        store.append_from_client("s", [2]);
    };
    let ((), activations) = tokio::join!(outage, drive(&run.lang, reads_until("s", 2)));

    assert_eq!(records(&activations), [1, 2]);
    assert_eq!(
        count_of(&run.history().await, EventType::WorkflowTaskFailed),
        0
    );
}

/// One more run than Core replays from a Store at the same time.
const REPLAYS: usize = 5;

/// Starts [`REPLAYS`] Workflows on one Worker, and steps each one with `workflow` until it received
/// a Record. All runs then leave the cache. Returns the Store, the first run, and a handle for each
/// Workflow.
async fn start_for_replays(
    name: &str,
    task_timeout: Duration,
    mut workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> (
    Arc<MemoryStore>,
    ReadRun,
    Vec<UntypedWorkflowHandle<Client>>,
) {
    let (store, run) = start_with_window(name, &["s"], SHORT_WINDOW, task_timeout).await;
    store.append_from_client("s", [1]);
    let first = run.starter.get_wf_id();
    let mut workflows = vec![(first.to_string(), run.run_id.clone())];
    for index in 1..REPLAYS {
        let id = format!("{first}/{index}");
        let run_id = run.starter.start_wf_with_id(id.clone()).await;
        workflows.push((id, run_id));
    }
    let mut received = 0;
    while received < REPLAYS {
        received += records([&step(&run.lang, &mut workflow).await]).len();
    }
    let mut handles = vec![];
    for (id, run_id) in workflows {
        run.core.request_workflow_eviction(&run_id);
        let evicted = step(&run.lang, |_| Turn::default()).await;
        assert!(is_eviction(&evicted), "{evicted}");
        handles.push(run.client.get_workflow_handle(id));
    }
    (store, run, handles)
}

// Checks that Core replays at most 4 runs from a Store at the same time. If a run doesn't receive a
// replay permit before its Workflow Task times out, Core gives up the Workflow Task, because the
// server can start another attempt.
//
// 1. Each run received Record 1 in its first Workflow Task, and left the cache.
// 2. The Store holds its reads, and each run gets a Signal. Four replays wait for the Store, and
//    the fifth run leaves the cache.
// 3. The Store responds again. Each run gets both Records in order.
#[tokio::test]
async fn a_store_gets_the_reads_of_four_replays_at_a_time() {
    let mut code = |activation: &WorkflowActivation| match &records([activation])[..] {
        [1] => Turn::default(),
        [2] => turn([complete()], []),
        _ if summary(activation) == ["init"] => turn([subscribe(1, "s")], [1]),
        _ => turn([], [1]),
    };
    let timeout = Duration::from_secs(3);
    let (store, run, workflows) = start_for_replays("read_replays", timeout, &mut code).await;
    store.hold_reads("s");
    store.append_from_client("s", [2]);
    for workflow in &workflows {
        let signal = UntypedSignal::new("go");
        let sent = workflow.signal(signal, RawValue::empty(), Default::default());
        sent.await.unwrap();
    }
    let gave_up = tokio::select! {
        () = store.wait_until(|store| store.waiting_reads() == REPLAYS) => {
            panic!("Core replays {REPLAYS} runs at the same time")
        }
        activation = step(&run.lang, |_| Turn::default()) => activation,
    };
    let Some(Job::RemoveFromCache(eviction)) = &gave_up.jobs[0].variant else {
        panic!("expected an eviction, received {gave_up:?}");
    };
    let message = &eviction.message;
    assert!(message.contains("waited for its turn"), "{message}");
    assert_eq!(store.waiting_reads(), REPLAYS - 1);

    store.accept_reads("s");
    let mut received: HashMap<String, Vec<WorkflowActivation>> = HashMap::new();
    let mut ended = 0;
    while ended < REPLAYS {
        let activation = step(&run.lang, |activation| match is_eviction(activation) {
            true => Turn::default(),
            false => code(activation),
        })
        .await;
        let run_id = &activation.run_id;
        match eviction_reason(&activation) {
            Some(EvictionReason::WorkflowExecutionEnding) => {
                assert_eq!(records(&received[run_id]), [1, 2]);
                ended += 1;
            }
            // The Workflow Task timed out while the Store held the reads, so the run replays again.
            Some(_) => drop(received.remove(run_id)),
            None => received.entry(run_id.clone()).or_default().push(activation),
        }
    }
}

// Checks that a run that replayed for a Query releases its replay permit, even if it stays in the
// cache. Otherwise a few Queries could use up the replay permits of the Store.
#[tokio::test]
async fn a_replay_for_a_query_gives_its_turn_back() {
    let mut code = answers_queries(|activation| match &summary(activation)[0][..] {
        "init" => turn([subscribe(1, "s")], [1]),
        _ => Turn::default(),
    });
    let (_store, run, workflows) =
        start_for_replays("read_replay_turns", TASK_TIMEOUT, &mut code).await;
    for workflow in &workflows {
        let query = UntypedQuery::<UntypedWorkflow>::new("q");
        let answer = workflow.query(query, RawValue::empty(), Default::default());
        let lang = async {
            let mut activations = vec![];
            for _ in 0..3 {
                activations.push(step(&run.lang, &mut code).await);
            }
            activations
        };
        let (answer, replayed) = tokio::join!(answer, lang);
        answer.unwrap();
        assert_eq!(summaries(&replayed), [["init"], ["read 1"], ["query"]]);
    }
}

// Checks that a replay asks for smaller pages if the run read more than 16 Streams. Core keeps a
// page of each Stream in memory until the replay ends. With 17 Streams, the smallest request is for
// 64 MiB / 17.
#[tokio::test]
async fn a_replay_of_many_streams_asks_for_smaller_pages() {
    let ids: Vec<_> = (1..=17).map(|seq: u32| seq.to_string()).collect();
    let names: Vec<_> = ids.iter().map(String::as_str).collect();
    let (store, run) = start("read_many_streams", &names).await;
    for (id, number) in ids.iter().zip(1..) {
        store.append_from_client(id, [number]);
    }
    let code = || {
        let (ids, mut received) = (ids.clone(), 0);
        move |activation: &WorkflowActivation| {
            received += records([activation]).len();
            if received == ids.len() {
                return turn([complete()], []);
            }
            let opens = summary(activation) == ["init"];
            let subscriptions = ids.iter().zip(1..).filter(|_| opens);
            turn(subscriptions.map(|(id, seq)| subscribe(seq, id)), 1..=17)
        }
    };
    let activations = drive_to_end(&run, code).await;
    let calls = store.reads().len();
    let (replayed, _) = replay(&run.history().await, &store, code()).await;

    assert_repeats(&repeated(&activations), &repeated(&replayed));
    let sizes = store.reads().split_off(calls).into_iter();
    let smallest = sizes.map(|read| read.max_bytes).min();
    assert_eq!(smallest, Some(64 * 1024 * 1024 / 17));
}

// Checks that Core still delivers a page if the replay takes most of the Workflow Task. Otherwise a
// run that replays in each Workflow Task wouldn't receive another Record.
//
// The storage service is down at the start of the replay. The calls of the replay come after 0,
// 0.1, 0.3, 0.7, 1.5 and 2.5 seconds. The sixth one succeeds, after 80% of the Workflow Task
// timeout.
#[tokio::test]
async fn a_workflow_task_with_a_long_replay_delivers_a_page() {
    let timeout = Duration::from_secs(3);
    let (store, run) = start_with_window("read_long_replay", &["s"], SHORT_WINDOW, timeout).await;
    store.hold_watches();
    store.append_from_client("s", [1]);
    steps_until_parked(&run, 2, 1, reads_until("s", 2)).await;
    run.evict().await;

    store.append_from_client("s", [2]);
    let down = ReadError::store_unavailable("The storage is down");
    store.fail_reads("s", down);
    let calls = store.reads().len();
    let outage = async {
        store
            .wait_until(|store| store.reads().len() == calls + 5)
            .await;
        store.accept_reads("s");
    };
    run.signal("go").await;
    let ((), activations) = tokio::join!(outage, drive_to_end(&run, || reads_until("s", 2)));
    assert_eq!(pages(&activations), [[1], [2]]);
    let markers = read_markers(&run.history().await);
    assert!(markers.iter().all(|task| !task.is_empty()), "{markers:?}");
}

// A replay fails as nondeterministic if Workflow code changed its reads and can't receive a
// delivery of the first run.
//
// In the first run, Workflow code reads Records 1 and 2 of Stream `s` with subscription 1, one at a
// time, and completes.
#[tokio::test]
async fn a_replay_with_other_reads_is_nondeterministic() {
    let (store, run) = start("read_nondeterminism", &["s", "t"]).await;
    store.append_from_client("s", [1, 2]);
    store.append_from_client("t", [1, 2]);
    let one = |subscribe| SubscribeStream {
        max_records: 1,
        ..subscribe
    };
    let init = Command::from(one(subscribe_to(STORE, 1, "s")));
    let code = |turns: [Turn; 3]| {
        let mut turns = turns.into_iter();
        // The changed code can get another activation than the first run.
        move |_: &WorkflowActivation| turns.next().unwrap_or_default()
    };
    let first = [
        turn([init.clone()], [1]),
        turn([], [1]),
        turn([complete()], []),
    ];
    drive(&run.lang, code(first.clone())).await;
    let history = run.history().await;
    let (_, reason) = replay(&history, &store, code(first.clone())).await;
    assert_eq!(reason, EvictionReason::LangRequested);

    let opens = |subscribe: SubscribeStream| turn([one(subscribe).into()], [1]);
    let after_1 = SubscribeStream {
        after_offset: store.offset("s", 0),
        ..subscribe_to(STORE, 1, "s")
    };
    let [_, second, last] = first.clone();
    let changes = [
        (
            "another Stream",
            [
                opens(subscribe_to(STORE, 1, "t")),
                second.clone(),
                last.clone(),
            ],
        ),
        (
            "another offset",
            [opens(after_1), second.clone(), last.clone()],
        ),
        (
            "no subscription",
            [turn([], []), second.clone(), last.clone()],
        ),
        (
            "not awaited",
            [first[0].clone(), turn([], []), last.clone()],
        ),
        (
            "cancelled",
            [first[0].clone(), turn([cancel(1)], []), last.clone()],
        ),
        ("completes earlier", [first[0].clone(), last.clone(), last]),
    ];
    for (change, turns) in changes {
        println!("Replaying with {change}");
        let (_, reason) = replay(&history, &store, code(turns)).await;
        assert_eq!(reason, EvictionReason::Nondeterminism, "{change}");
    }
}

// A replay fails as nondeterministic if two deliveries to one subscription are due in the same
// activation. Lang gets at most one page of a subscription in an activation.
//
// 1. In the first run, Workflow code reads Records 1 and 2 of Stream `s`, one at a time. In the
//    same Workflow Task, it then gets the result of a flush and completes.
// 2. The changed code opens the subscription only after the flush, when both Records are due.
#[tokio::test]
async fn a_replay_that_opens_a_subscription_too_late_is_nondeterministic() {
    let (store, run) = start("read_opened_late", &["s", "out"]).await;
    store.append_from_client("s", [1, 2]);
    store.hold_stream("out");
    let open = Command::from(SubscribeStream {
        max_records: 1,
        ..subscribe_to(STORE, 1, "s")
    });
    let first = drive(&run.lang, |activation| match &summary(activation)[0][..] {
        "init" => turn([append(1, "out"), flush(1, "out"), open.clone()], [1]),
        "read 1" => {
            if records([activation]) == [2] {
                store.release_stream("out");
            }
            turn([], [1])
        }
        _ => turn([complete()], []),
    })
    .await;
    let expected = [["init"], ["read 1"], ["read 1"], ["flush 1"]];
    assert_eq!(summaries(&first), expected);

    let history = run.history().await;
    let changed = |activation: &WorkflowActivation| match &summary(activation)[0][..] {
        "init" => turn([append(1, "out"), flush(1, "out")], []),
        "flush 1" => turn([open.clone()], [1]),
        _ => turn([complete()], []),
    };
    let (_, reason) = replay(&history, &store, changed).await;
    assert_eq!(reason, EvictionReason::Nondeterminism);
}

// A replay also fails if a Workflow Task has only a delivery, as after a wake, and Workflow code
// didn't open the subscription. Workflow code gets no activation then, so no completion can find
// the change.
#[tokio::test]
async fn a_replay_without_the_subscription_of_a_wake_is_nondeterministic() {
    let (store, run) =
        start_with_window("read_lost_wake", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let mut code = reads_until("s", 2);
    steps_until_parked(&run, 1, 1, &mut code).await;
    store.append_from_client("s", [1]);
    steps_until_parked(&run, 1, 2, &mut code).await;
    store.append_from_client("s", [2]);
    drive(&run.lang, code).await;

    let history = run.history().await;
    let (replayed, reason) = replay(&history, &store, |_| Turn::default()).await;
    assert_eq!(summaries(&replayed), [["init"]]);
    assert_eq!(reason, EvictionReason::Nondeterminism);
}

// Checks that a Query doesn't change what a run reads, both for a cached run and for one that
// replays.
//
// A parked run answers a Query, reads a Record and leaves the cache. After a replay it answers
// another Query and reads the next Record.
#[tokio::test]
async fn a_query_does_not_disturb_the_reads_of_a_run() {
    let (store, run) = start_with_window("read_query", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.hold_watches();
    store.append_from_client("s", [1]);
    let mut code = answers_queries(reads_until("s", 3));
    steps_until_parked(&run, 2, 1, &mut code).await;
    let ((), queried) = tokio::join!(run.query(), step(&run.lang, &mut code));
    assert_eq!(summary(&queried), ["query"]);

    store.append_from_client("s", [2]);
    run.signal("go").await;
    let live = steps_until_parked(&run, 2, 2, &mut code).await;
    assert_eq!(summaries(&live), [["signal go"], ["read 1"]]);
    run.evict().await;

    let mut code = answers_queries(reads_until("s", 3));
    let calls = store.reads().len();
    let replayed = async {
        let mut activations = vec![];
        for _ in 0..5 {
            activations.push(step(&run.lang, &mut code).await);
        }
        activations
    };
    let ((), replayed) = tokio::join!(run.query(), replayed);
    let expected = [["init"], ["read 1"], ["signal go"], ["read 1"], ["query"]];
    assert_eq!(summaries(&replayed), expected);
    // The replay reads both Records in one call, and nothing else.
    assert_eq!(store.reads().len(), calls + 1);

    store.append_from_client("s", [3]);
    run.signal("go").await;
    let last = drive(&run.lang, code).await;
    assert_eq!(summaries(&last), [["signal go"], ["read 1"]]);
    assert_eq!(records(&last), [3]);
}

/// Completes one Workflow Task on the Worker of `other`, which then shuts down. Returns the
/// activations. The Worker has no cache, so the run leaves it after the Workflow Task.
async fn take_a_workflow_task(
    mut other: CoreWfStarter,
    workflow: impl FnMut(&WorkflowActivation) -> Turn,
) -> Vec<WorkflowActivation> {
    let lang = Lang::new(other.get_core_worker().await);
    let (activations, _) = until_evicted(&lang, workflow).await;
    lang.worker.initiate_shutdown();
    assert_matches!(lang.poll().await, Err(PollError::ShutDown));
    lang.worker.shutdown().await;
    activations
}

// If another Worker completed a Workflow Task of a cached run with a subscription, the cached run
// can't go on with its old cursor. Core evicts it and replays it for the same Workflow Task, and no
// Workflow Task fails.
//
// That Workflow Task waits in Core until lang handled the eviction. The Workflow time of a delivery
// counts that wait too.
#[tokio::test]
async fn a_cached_run_that_missed_a_read_replays_for_the_same_workflow_task() {
    let (store, run, slots, other) = start_with_two_workers("read_missed_task").await;
    let run = ReadRun::new(run);
    store.append_from_client("s", [1]);
    let mut cached = reads_until("s", 3);
    store.hold_watches();
    steps_until_parked(&run, 2, 1, &mut cached).await;

    store.append_from_client("s", [2]);
    run.signal("other").await;
    let taken = take_a_workflow_task(other, reads_until("s", 3)).await;
    assert_eq!(pages(&taken), [[1], [2]]);

    store.append_from_client("s", [3]);
    slots.grant_all();
    run.signal("go").await;
    let evicted = run.lang.poll().await.unwrap();
    assert!(is_eviction(&evicted), "{evicted}");
    let wait = Duration::from_millis(500);
    let next = tokio::time::timeout(wait, run.lang.poll()).await;
    assert!(next.is_err(), "expected no activation, received {next:?}");
    let handled = WorkflowActivationCompletion::empty(&evicted.run_id);
    let handled = run.core.complete_workflow_activation(handled);
    handled.await.unwrap();

    let retry = drive(&run.lang, reads_until("s", 3)).await;
    assert_eq!(pages(&retry), [[1], [2], [3]]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    let types = Vec::from_iter(history.events.iter().map(|event| event.event_type()));
    let started = types
        .iter()
        .rposition(|event| *event == EventType::WorkflowTaskStarted);
    let started = time_of(&history, started.unwrap());
    let delivered: SystemTime = retry.last().unwrap().timestamp.unwrap().try_into().unwrap();
    assert!(delivered >= started + wait, "{started:?}, {delivered:?}");
}

// Checks that a Query can replay a read that the cached run missed.
//
// The first Worker caches the run after Workflow Task 1, which doesn't open a subscription. Another
// Worker completes Workflow Task 2, where Workflow code opens a subscription and receives a Record.
// The first Worker then receives a Query without a Workflow Task.
#[tokio::test]
async fn a_query_replays_a_read_that_the_cached_run_missed() {
    let (store, run, slots, other) = start_with_two_workers("read_missed_query").await;
    let run = ReadRun::new(run);
    store.append_from_client("s", [1]);
    let mut code = answers_queries(|activation| match &summary(activation)[0][..] {
        "init" => Turn::default(),
        "signal other" => turn([subscribe(1, "s")], [1]),
        "signal end" => turn([complete()], []),
        _ => turn([], [1]),
    });
    steps_until_parked(&run, 1, 1, &mut code).await;
    run.signal("other").await;
    let taken = take_a_workflow_task(other, &mut code).await;
    let expected = [["init"], ["signal other"], ["read 1"]];
    assert_eq!(summaries(&taken), expected);

    slots.grant_all();
    let replayed = async {
        let mut activations = vec![];
        for _ in 0..3 {
            activations.push(step(&run.lang, &mut code).await);
        }
        activations
    };
    let ((), replayed) = tokio::join!(run.query(), replayed);
    let expected = [["signal other"], ["read 1"], ["query"]];
    assert_eq!(summaries(&replayed), expected);
    run.signal("end").await;
    let last = drive(&run.lang, code).await;
    assert_eq!(summaries(&last), [["signal end"]]);
}

// Checks that an append wakes a parked run, and that the Store removes the watch. History has the
// new Workflow Task and its read marker, but no event for the rejected Update.
#[tokio::test]
async fn an_append_wakes_a_parked_run() {
    let (store, run) = start_with_window("read_wake", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let mut workflow = reads_until("s", 3);
    steps_until_parked(&run, 1, 1, &mut workflow).await;
    store.append_from_client("s", [1]);
    let woken = steps_until_parked(&run, 1, 2, &mut workflow).await;
    assert_eq!(records(&woken), [1]);
    store
        .wait_until(|store| store.watches() == [watch_after(&run, store, "s", 0)])
        .await;

    store.append_from_client("s", [2, 3]);
    let last = drive(&run.lang, workflow).await;
    assert_eq!(pages(&last), [[2, 3]]);
    store.wait_until(|store| store.watches().is_empty()).await;
    let history = run.history().await;
    let events = history.events.iter().map(|event| event.event_type());
    let task = [
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
    ];
    let expected = [
        &[EventType::WorkflowExecutionStarted][..],
        &task,
        &task,
        &[EventType::MarkerRecorded],
        &task,
        &[
            EventType::MarkerRecorded,
            EventType::WorkflowExecutionCompleted,
        ],
    ];
    assert_eq!(Vec::from_iter(events), expected.concat());
}

// Checks that a wake leaves History unchanged if the Stream has no new Record. Core leaves another
// watch and doesn't send an activation to lang.
#[tokio::test]
async fn a_wake_for_nothing_leaves_no_event() {
    let (store, run) = start_with_window("read_no_wake", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    steps_until_parked(&run, 1, 1, reads_until("s", 1)).await;
    let (parked, reads) = (run.history().await, store.reads().len());
    let wake = async {
        assert!(run.update("__temporal_stream_wake").await.is_err());
    };
    tokio::select! {
        () = wake => {}
        activation = run.lang.poll() => panic!("expected no activation, received {activation:?}"),
    }

    assert_eq!(run.history().await, parked);
    // Core read again, and the last read left the watch.
    let last = store.reads()[reads..].last().cloned();
    assert!(last.is_some_and(|read| read.watch.is_some()));
}

/// When the second Worker starts, compared to the shutdown of the first one. The first one ran the
/// notifier.
#[derive(Debug, PartialEq)]
enum Follows {
    Overlaps,
    Later,
    /// The Activity of the notifier ended between the two Workers. The second one finds it on the
    /// server, and starts it again.
    AfterTheActivityEnded,
}

// Another Worker of the Task Queue runs the notifier after the first one shuts down. The second
// Worker parked no run itself.
#[rstest::rstest]
#[case::overlap(Follows::Overlaps)]
#[case::gap(Follows::Later)]
#[case::ended(Follows::AfterTheActivityEnded)]
#[tokio::test]
async fn another_worker_takes_the_notifier_after_a_shutdown(#[case] follows: Follows) {
    let store = MemoryStore::with_streams(&["s"]).await;
    let settings = StreamSettings::builder().read_window(SHORT_WINDOW).build();
    let runtimes = runtimes([(STORE, store.clone())]).with_settings(settings);
    let mut starter = starter("read_notifier_moves", runtimes.clone());
    // A Worker with Activities stops only while lang polls for them.
    starter.set_core_task_types(WorkerTaskTypes::workflow_only());
    let mut other_starter = starter.clone_no_worker();
    other_starter.set_core_cfg_mutator(move |config| config.stream_runtimes = runtimes.clone());
    let run = ReadRun::new(TestRun::start(starter).await);
    steps_until_parked(&run, 1, 1, reads_until("s", 1)).await;
    store.wait_until(|store| store.open_streams() == 1).await;

    let mut other = None;
    if follows == Follows::Overlaps {
        other = Some(Lang::new(other_starter.get_core_worker().await));
    }
    run.core.initiate_shutdown();
    assert_matches!(run.lang.poll().await, Err(PollError::ShutDown));
    bounded(run.core.shutdown()).await;
    if follows == Follows::AfterTheActivityEnded {
        let id = format!("temporal-sys/stream-notifier/{}", store.due_calls()[0]);
        let client = other_starter.get_core_client().await;
        let activity = client.get_untyped_activity_handle(id, None);
        activity.terminate(Default::default()).await.unwrap();
    }
    let other = match other {
        Some(other) => other,
        None => Lang::new(other_starter.get_core_worker().await),
    };
    store.append_from_client("s", [1]);
    let woken = drive(&other, reads_until("s", 1)).await;
    assert_eq!(summaries(&woken), [["init"], ["read 1"]]);
}

// If a run ends while it's parked, its watch stays in the Store. After the next append, the
// notifier finds that the run ended, and the Store removes the watch.
#[tokio::test]
async fn the_notifier_removes_the_watch_of_an_ended_run() {
    let (store, run) =
        start_with_window("read_run_ended", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    steps_until_parked(&run, 1, 1, reads_until("s", 1)).await;
    let mut starter = run.starter.clone_no_worker();
    let client = starter.get_core_client().await;
    let handle = client.get_workflow_handle::<UntypedWorkflow>(run.starter.get_wf_id());
    handle.terminate(Default::default()).await.unwrap();
    assert_eq!(store.watches().len(), 1);

    store.append_from_client("s", [1]);
    store.wait_until(|store| store.watches().is_empty()).await;
}

// Checks that a Record that arrives during a wake causes another wake immediately after the first
// one. The run doesn't wait until the Store sends the watch again.
//
// A client appends each Record as soon as Core leaves a watch. At that time, the wake for the
// Record before it is still waiting for the server to handle the completion.
#[tokio::test]
async fn a_record_that_comes_during_a_wake_does_not_wait() {
    let (store, run) =
        start_with_window("read_two_wakes", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let mut code = reads_until("s", 5);
    step(&run.lang, &mut code).await;
    store.wait_until(|store| store.watches().len() == 1).await;
    for record in 1..=5 {
        store.append_from_client("s", [record]);
        let woken = tokio::time::timeout(Duration::from_secs(5), step(&run.lang, &mut code));
        let woken = woken.await.expect("The wake comes within 5 seconds");
        assert_eq!(records([&woken]), [record]);
        if record < 5 {
            let parked = watch_after(&run, &store, "s", record as usize - 1);
            store
                .wait_until(|store| store.watches().contains(&parked))
                .await;
        }
    }
}

// A run can wait on two Stores. Each one has a separate notifier, and both can wake the run.
#[tokio::test]
async fn both_stores_of_a_worker_wake_a_run() {
    let stores = [
        MemoryStore::with_streams(&["s"]).await,
        MemoryStore::with_streams(&["s"]).await,
    ];
    let settings = StreamSettings::builder().read_window(SHORT_WINDOW).build();
    let runtimes = runtimes([(STORE, stores[0].clone()), ("other", stores[1].clone())]);
    let starter = starter("read_two_stores", runtimes.with_settings(settings));
    let run = ReadRun::new(TestRun::start(starter).await);
    let commands = [subscribe(1, "s"), subscribe_to("other", 2, "s").into()];
    step(&run.lang, |_| turn(commands, [1, 2])).await;
    for (store, read) in [(&stores[1], "read 2"), (&stores[0], "read 1")] {
        let parked = |store: &MemoryStore| store.watches().len() == 1;
        stores[0].wait_until(parked).await;
        stores[1].wait_until(parked).await;
        store.append_from_client("s", [1]);
        let woken = step(&run.lang, |_| turn([], [1, 2])).await;
        assert_eq!(summary(&woken), [read]);
    }
    assert_ne!(stores[0].due_calls(), stores[1].due_calls());
}

// Two Task Queues can share a Store. Each one has a separate notifier, which receives only the
// watches of its runs.
//
// One run on each Task Queue parks on the same Stream. One append then wakes both.
#[tokio::test]
async fn an_append_wakes_the_runs_of_two_task_queues() {
    let store = MemoryStore::with_streams(&["s"]).await;
    let settings = StreamSettings::builder().read_window(SHORT_WINDOW).build();
    let start = async |name| {
        let runtimes = runtimes([(STORE, store.clone())]).with_settings(settings);
        ReadRun::new(TestRun::start(starter(name, runtimes)).await)
    };
    let runs = [start("read_queue_1").await, start("read_queue_2").await];
    for run in &runs {
        steps_until_parked(run, 1, 1, reads_until("s", 1)).await;
    }
    let left = store.reads().into_iter().filter_map(|read| {
        let watch = read.watch?;
        let due = DueWatch {
            id: watch.id,
            stream_id: read.stream_id,
            after_offset: read.after_offset,
        };
        Some((watch.notifier, due))
    });
    let left: HashMap<_, _> = left.collect();
    assert_eq!(left.len(), 2, "{left:?}");

    store.append_from_client("s", [1]);
    for run in &runs {
        let woken = step(&run.lang, reads_until("s", 1)).await;
        assert_eq!(records([&woken]), [1]);
    }
    let sent = store.sent_watches();
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(HashMap::from_iter(sent), left);
}

// One append can wake more runs than the notifier wakes at the same time.
#[tokio::test]
async fn an_append_wakes_all_runs_that_wait_for_it() {
    const RUNS: usize = 130;
    let (store, run) =
        start_with_window("read_many_runs", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    for index in 1..RUNS {
        let id = format!("{}/{index}", run.starter.get_wf_id());
        run.starter.start_wf_with_id(id).await;
    }
    let mut code = reads_until("s", 1);
    let mut turn = |activation: &WorkflowActivation| match is_eviction(activation) {
        true => Turn::default(),
        false => code(activation),
    };
    for _ in 0..RUNS {
        step(&run.lang, &mut turn).await;
    }
    store
        .wait_until(|store| store.watches().len() == RUNS)
        .await;
    store.append_from_client("s", [1]);
    let mut woken = 0;
    while woken < RUNS {
        let activation = step(&run.lang, &mut turn).await;
        woken += records([&activation]).len();
    }
    store.wait_until(|store| store.watches().is_empty()).await;
}

// The notifier goes on after a failure of the Store, and the Worker still shuts down.
//
// - In the `disconnect` case, the stream of due watches returns an error.
// - In the `due_watches` and `remove_watches` cases, the Store panics in this call.
#[rstest::rstest]
#[case::disconnect(MemoryStore::disconnect)]
#[case::due_watches(|store: &MemoryStore| {
    store.panic_in_due_watches();
    store.disconnect();
})]
#[case::remove_watches(MemoryStore::panic_in_remove_watches)]
#[tokio::test]
async fn the_notifier_survives_a_failure_of_the_store(#[case] fail: fn(&MemoryStore)) {
    let (store, run) =
        start_with_window("read_store_fails", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let mut code = reads_until("s", 2);
    steps_until_parked(&run, 1, 1, &mut code).await;
    store.wait_until(|store| store.open_streams() == 1).await;
    fail(&store);
    for record in 1..=2 {
        store.append_from_client("s", [record]);
        assert_eq!(records([&step(&run.lang, &mut code).await]), [record]);
    }
    store.wait_until(|store| store.watches().is_empty()).await;
    let evicted = step(&run.lang, |_| Turn::default()).await;
    assert!(is_eviction(&evicted), "{evicted}");

    run.core.initiate_shutdown();
    let shutdown = async {
        // A Worker with Activities stops only while lang polls for them.
        let polled = tokio::join!(run.core.shutdown(), run.core.poll_activity_task());
        assert_matches!(polled.1, Err(PollError::ShutDown));
    };
    bounded(shutdown).await;
}

// If the server refuses a wake, the notifier doesn't remove the watch. The Store sends it again.
//
// The run has as many open Updates as the server allows, so the server refuses the wake. A Signal
// then lets Workflow code complete the Updates, and the next wake succeeds.
#[tokio::test]
async fn a_wake_that_the_server_refuses_comes_again() {
    const MAX_UPDATES: usize = 10;
    let (store, run) =
        start_with_window("read_refused_wake", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let mut open = vec![];
    let mut code = |activation: &WorkflowActivation| {
        let jobs = activation
            .jobs
            .iter()
            .filter_map(|job| job.variant.as_ref());
        let mut commands = vec![];
        for job in jobs {
            match job {
                Job::InitializeWorkflow(_) => commands.push(subscribe(1, "s")),
                Job::DoUpdate(update) => {
                    commands.push(accept(&update.protocol_instance_id));
                    open.push(update.protocol_instance_id.clone());
                }
                Job::SignalWorkflow(_) => {
                    commands.extend(open.drain(..).map(|update| complete_update(&update)));
                }
                _ => {}
            }
        }
        turn(commands, [1])
    };
    let updates = (0..MAX_UPDATES).map(|index| {
        let run = &run;
        async move { run.update(&format!("open {index}")).await.unwrap() }
    });
    let lang = async {
        let mut accepted = 0;
        while accepted < MAX_UPDATES {
            let activation = step(&run.lang, &mut code).await;
            let jobs = summary(&activation);
            accepted += jobs.iter().filter(|job| job.starts_with("update")).count();
        }
        run.wait_for_events(EventType::WorkflowExecutionUpdateAccepted, MAX_UPDATES)
            .await;
        store.append_from_client("s", [1]);
        // The client of Core repeats the call for about 10 seconds. The Store sends the watch the
        // second time during that, and the third time only because the wake failed.
        store
            .wait_until(|store| store.sent_watches().len() == 3)
            .await;
        run.signal("go").await;
        let signal = step(&run.lang, &mut code).await;
        let read = step(&run.lang, &mut code).await;
        assert_eq!(summaries(&[signal, read]), [["signal go"], ["read 1"]]);
        let parked = watch_after(&run, &store, "s", 0);
        store
            .wait_until(|store| store.watches() == [parked.clone()])
            .await;
    };
    tokio::join!(future::join_all(updates), lang);
}

/// Returns Workflow code that reads Stream `s` until it receives the Record with the number `last`.
/// For a backoff, it starts a Timer with a short time and awaits the subscription again after it.
fn waits_out_backoffs(last: u32) -> impl FnMut(&WorkflowActivation) -> Turn {
    let mut timers = 0;
    let mut awaits = vec![1];
    move |activation| {
        let mut commands = vec![];
        for job in summary(activation) {
            match &job[..] {
                "init" => commands.push(subscribe(1, "s")),
                "read 1" if matches!(reads([activation])[0].status, Some(Status::Backoff(_))) => {
                    timers += 1;
                    commands.push(start_timer(timers, Duration::from_secs(1)));
                    awaits.clear();
                }
                _ => awaits = vec![1],
            }
        }
        if records([activation]).contains(&last) {
            return turn([complete()], []);
        }
        turn(commands, awaits.clone())
    }
}

/// Returns the backoffs in `activations`, in seconds.
fn backoffs<'a>(activations: impl IntoIterator<Item = &'a WorkflowActivation>) -> Vec<i64> {
    let reads = reads(activations).into_iter();
    reads
        .filter_map(|read| match read.status {
            Some(Status::Backoff(backoff)) => Some(backoff.backoff_duration.unwrap().seconds),
            _ => None,
        })
        .collect()
}

// Checks that Workflow code receives a backoff and no error during an outage of the storage
// service. The backoff doubles until a read succeeds. The run waits for a Timer in the meantime,
// and the read then continues from its cursor. A replay gives the same backoffs without an outage.
//
// 1. The storage service is down from the start, and it's back after two backoffs.
// 2. It's down again after Record 1, and back after one backoff.
#[tokio::test]
async fn an_outage_gives_a_backoff_and_no_error() {
    let (store, run) =
        start_with_window("read_outage", &["s"], SHORT_WINDOW, SHORT_TASK_TIMEOUT).await;
    store.append_from_client("s", [1]);
    let down = || store.fail_reads("s", ReadError::store_unavailable("The storage is down"));
    down();
    let mut code = waits_out_backoffs(2);
    let mut given = 0;
    let live = drive(&run.lang, |activation| {
        if records([activation]) == [1] {
            down();
        }
        if !backoffs([activation]).is_empty() {
            given += 1;
            if given == 2 {
                store.accept_reads("s");
            }
            if given == 3 {
                store.accept_reads("s");
                store.append_from_client("s", [2]);
            }
        }
        code(activation)
    })
    .await;

    assert_eq!(backoffs(&live), [10, 20, 10]);
    assert_eq!(pages(&live), [[1], [2]]);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::WorkflowTaskFailed), 0);
    assert_eq!(count_of(&history, EventType::TimerFired), 3);
    let (replayed, _) = replay(&history, &store, waits_out_backoffs(2)).await;
    assert_eq!(repeated(&replayed), repeated(&live));
}

/// When a run leaves the cache in the test of its backoffs.
#[derive(Debug, PartialEq)]
enum Replays {
    Never,
    AfterThePark,
    InTheOutage,
}

// A run gets the same backoffs whether it stays in the cache or replays. A read that finds no
// Record resets the backoff, and it leaves nothing in History.
//
// 1. The storage service is down from the start. Workflow code gets a backoff of 10 seconds.
// 2. The storage service is back, and the Stream has no Record. The run parks.
// 3. In the `replayed_after_the_park` case, the run leaves the cache here.
// 4. The storage service is down again, and a Signal starts a Workflow Task. Workflow code gets a
//    backoff of 10 seconds.
// 5. In the `replayed_in_the_outage` case, the run leaves the cache here, while its Timer runs.
// 6. The storage service is still down when the Timer fires. Workflow code gets a backoff of 20
//    seconds.
#[rstest::rstest]
#[case::cached(Replays::Never)]
#[case::replayed_after_the_park(Replays::AfterThePark)]
#[case::replayed_in_the_outage(Replays::InTheOutage)]
#[tokio::test]
async fn a_replay_does_not_change_the_next_backoff(#[case] replays: Replays) {
    let (store, run) =
        start_with_window("read_backoffs", &["s"], SHORT_WINDOW, SHORT_TASK_TIMEOUT).await;
    let down = || store.fail_reads("s", ReadError::store_unavailable("The storage is down"));
    down();
    let mut code = waits_out_backoffs(1);
    let parked = steps_until_parked(&run, 3, 2, |activation| {
        if !backoffs([activation]).is_empty() {
            store.accept_reads("s");
        }
        code(activation)
    })
    .await;
    assert_eq!(summaries(&parked), [["init"], ["read 1"], ["timer 1"]]);
    let mut steps = 2;
    if replays == Replays::AfterThePark {
        run.evict().await;
        code = waits_out_backoffs(1);
        steps += parked.len();
    }

    down();
    run.signal("go").await;
    let mut last = vec![];
    for number in 1..=steps {
        let leaves = replays == Replays::InTheOutage && number == steps;
        let activation = step(&run.lang, |activation| {
            if leaves {
                // The Timer of the backoff must not fire before the run left the cache.
                run.core.request_workflow_eviction(&run.run_id);
            }
            code(activation)
        });
        last.push(activation.await);
    }
    if replays == Replays::InTheOutage {
        let evicted = step(&run.lang, |_| Turn::default()).await;
        assert!(is_eviction(&evicted), "{evicted}");
        code = waits_out_backoffs(1);
        last.clear();
    }
    let ends = drive(&run.lang, |activation| match backoffs([activation])[..] {
        [(20..)] => turn([complete()], []),
        _ => code(activation),
    });
    last.extend(ends.await);
    // A replay repeats the backoffs from the start.
    let expected: &[i64] = match replays {
        Replays::Never => &[10, 20],
        _ => &[10, 10, 20],
    };
    assert_eq!(backoffs(&last), expected);
}

// A Store that doesn't respond counts as an outage too.
//
// - In the `read` case, the Store doesn't answer the read.
// - In the `watch_check` case, it doesn't answer the `remove_watches` call that Core makes before
//   the first read of a Worker.
#[rstest::rstest]
#[case::read(|store: &MemoryStore| store.hold_reads("s"))]
#[case::watch_check(MemoryStore::hold_removals)]
#[tokio::test]
async fn a_store_that_does_not_respond_gives_a_backoff(#[case] hold: fn(&MemoryStore)) {
    let store = MemoryStore::with_streams(&["s"]).await;
    store.append_from_client("s", [1]);
    hold(&store);
    let settings = StreamSettings::builder().read_window(SHORT_WINDOW).build();
    let runtimes = runtimes([(STORE, store.clone())]).with_settings(settings);
    let mut starter = starter("read_no_response", runtimes);
    starter.workflow_options.task_timeout = Some(SHORT_TASK_TIMEOUT);
    let run = ReadRun::new(TestRun::start(starter).await);
    let mut code = waits_out_backoffs(1);
    let activations = drive(&run.lang, |activation| {
        if !backoffs([activation]).is_empty() {
            store.accept_reads("s");
            store.release_removals();
        }
        code(activation)
    })
    .await;

    assert_eq!(backoffs(&activations), [10]);
    assert_eq!(records(&activations), [1]);
}

// Checks that Core pauses between its reads if a Store ignores the wait of a read. Without the
// pause, Core would call the Store continuously during the read window.
#[tokio::test]
async fn a_store_that_ignores_the_wait_of_a_read_gets_pauses() {
    let window = Duration::from_millis(500);
    let (store, run) = start_with_window("read_no_wait", &["s"], window, TASK_TIMEOUT).await;
    store.ignore_waits();
    steps_until_parked(&run, 1, 1, reads_until("s", 1)).await;
    let calls = store.reads().len();
    assert!(calls <= 8, "{calls} calls");
}

// Checks that a Workflow Task delivers at most 16 MiB of Records, and that the next one delivers
// the rest. A replay needs all Records of a Workflow Task in memory.
#[tokio::test]
async fn a_workflow_task_delivers_a_limited_number_of_bytes() {
    let (store, run) = start("read_task_bytes", &["s"]).await;
    let body = |number: u32| Payload {
        metadata: HashMap::from([("padding".to_string(), vec![0; 1_500_000])]),
        data: number.to_be_bytes().to_vec(),
        ..Default::default()
    };
    store.append_bodies("s", (1..=14).map(body));
    let activations = drive(&run.lang, reads_until("s", 14)).await;

    // Two Records fit in a page of 4 MiB, and five pages in a Workflow Task.
    let expected: Vec<Vec<u32>> = (0..7)
        .map(|page| vec![2 * page + 1, 2 * page + 2])
        .collect();
    assert_eq!(pages(&activations), expected);
    let markers = read_markers(&run.history().await);
    let delivered = markers.iter().map(|task| {
        let entries = task.iter().flat_map(|marker| &marker.subscriptions);
        entries.map(|entry| entry.deliveries.len()).sum()
    });
    assert_eq!(Vec::<usize>::from_iter(delivered), [5, 2]);
}

// A pause during a Workflow Task loses nothing, also if Core asks for a new Workflow Task in the
// completion. The server refuses to create one for a paused Workflow.
//
// 1. Workflow code receives Record 1, and the Workflow is paused before lang completes the
//    activation. Workflow code awaits the next Record.
// 2. The Workflow Task ends at its limit. History gets the read marker.
// 3. After the unpause, the cached run gets Record 2.
#[tokio::test]
async fn a_pause_during_a_workflow_task_keeps_its_reads() {
    let (store, run) =
        start_with_window("read_pause", &["s"], LONG_WINDOW, HEARTBEAT_TASK_TIMEOUT).await;
    store.append_from_client("s", [1]);
    let mut code = reads_until("s", 2);
    step(&run.lang, &mut code).await;
    let page = run.lang.poll().await.unwrap();
    assert_eq!(records([&page]), [1]);
    let mut service = run.client.connection().workflow_service();
    let pause = PauseWorkflowExecutionRequest {
        namespace: run.client.namespace(),
        workflow_id: run.starter.get_wf_id().to_string(),
        run_id: run.run_id.clone(),
        request_id: "pause".to_string(),
        ..Default::default()
    };
    let paused = service.pause_workflow_execution(pause.into_request());
    paused.await.unwrap();
    respond(&run.core, &run.run_id, code(&page)).await;
    // The server doesn't long-poll the History of a paused Workflow.
    let paused = async || {
        let history = run.history().await;
        let is_paused = count_of(&history, EventType::WorkflowExecutionPaused) == 1;
        is_paused
            .then_some(history)
            .ok_or("The Workflow Task is open")
    };
    let history = tokio::select! {
        history = eventually(paused, TASK_TIMEOUT) => history.unwrap(),
        activation = run.lang.poll() => panic!("expected no activation, received {activation:?}"),
    };
    let types = history.events.iter().map(|event| event.event_type());
    let expected = [
        EventType::WorkflowExecutionStarted,
        EventType::WorkflowTaskScheduled,
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::MarkerRecorded,
        EventType::WorkflowExecutionPaused,
    ];
    assert_eq!(Vec::from_iter(types), expected);
    assert_eq!(read_markers(&history)[0].len(), 1);

    store.append_from_client("s", [2]);
    let unpause = UnpauseWorkflowExecutionRequest {
        namespace: run.client.namespace(),
        workflow_id: run.starter.get_wf_id().to_string(),
        run_id: run.run_id.clone(),
        request_id: "unpause".to_string(),
        ..Default::default()
    };
    let unpaused = service.unpause_workflow_execution(unpause.into_request());
    unpaused.await.unwrap();
    let resumed = drive(&run.lang, code).await;
    assert_eq!(summaries(&resumed), [["read 1"]]);
    assert_eq!(records(&resumed), [2]);
}

// If a Workflow Task failed, its retry gets smaller pages. Workflow code can fail because it takes
// too long for one page. With smaller pages, the retry can record some progress.
#[tokio::test]
async fn the_retry_of_a_workflow_task_gets_smaller_pages() {
    let (store, run) = start("read_retry", &["s"]).await;
    store.append_from_client("s", 1..=40);
    step(&run.lang, |_| turn([subscribe(1, "s")], [1])).await;
    let page = run.lang.poll().await.unwrap();
    assert_eq!(pages([&page]), [Vec::from_iter(1..=40)]);
    let cause = Some(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure);
    run.fail("Too slow", cause).await;
    let evicted = step(&run.lang, |_| Turn::default()).await;
    assert!(is_eviction(&evicted), "{evicted}");

    let retry = drive(&run.lang, reads_until("s", 40)).await;
    let expected = [
        Vec::from_iter(1..=16),
        Vec::from_iter(17..=32),
        Vec::from_iter(33..=40),
    ];
    assert_eq!(pages(&retry), expected);
}

// A run gets no Records while too many of its appends are pending. Otherwise Workflow code that
// appends something for each Record would reach `max_pending_append_bytes`.
//
// The Store holds the append of the run. At the limit of the Workflow Task, Workflow code gets a
// backoff and not the Record. The Store writes the append during the backoff, and then the Record
// arrives.
#[tokio::test]
async fn a_run_gets_no_records_while_too_many_of_its_appends_are_pending() {
    let settings = StreamSettings::builder()
        .read_window(SHORT_WINDOW)
        .max_pending_append_bytes(16)
        .build();
    let ids = ["s", "out"];
    let (store, run) = start_with("read_held", &ids, settings, SHORT_TASK_TIMEOUT).await;
    let run = ReadRun::new(run);
    store.append_from_client("s", [1]);
    store.hold_stream("out");
    let mut code = waits_out_backoffs(1);
    let activations = drive(&run.lang, |activation| {
        if !backoffs([activation]).is_empty() {
            assert!(store.reads().iter().all(|read| read.stream_id == "s"));
            store.release_stream("out");
        }
        let mut turn = code(activation);
        if summary(activation) == ["init"] {
            turn.commands.push(append(1, "out"));
        }
        turn
    })
    .await;

    let expected = [["init"], ["read 1"], ["timer 1"], ["read 1"]];
    assert_eq!(summaries(&activations), expected);
    assert_eq!(backoffs(&activations), [10]);
    assert_eq!(records(&activations), [1]);
    let markers = read_markers(&run.history().await);
    let Some(ReadResult::Backoff(backoff)) = &markers[0][0].subscriptions[0].deliveries[0].result
    else {
        panic!("expected a backoff, found {markers:?}");
    };
    let cause = backoff.cause.as_ref().unwrap();
    assert!(
        cause.message.contains("max_pending_append_bytes"),
        "{cause:?}"
    );
}

// Once the Store wrote enough appends, the Record that waited for them arrives in the same Workflow
// Task.
#[tokio::test]
async fn a_record_arrives_after_the_pending_appends_are_written() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(16)
        .build();
    let (store, run) = start_with("read_released", &["s", "out"], settings, TASK_TIMEOUT).await;
    let run = ReadRun::new(run);
    store.append_from_client("s", [1]);
    store.hold_stream("out");
    let releases = async {
        // The Store returned the Record of the first read.
        store
            .wait_until(|store| store.reads().len() == 1 && store.waiting_reads() == 0)
            .await;
        store.release_stream("out");
    };
    let mut code = reads_until("s", 1);
    let appends = |activation: &WorkflowActivation| {
        let mut turn = code(activation);
        if summary(activation) == ["init"] {
            turn.commands.push(append(1, "out"));
        } else {
            assert_eq!(store.bodies("out"), [1]);
        }
        turn
    };
    let ((), activations) = tokio::join!(releases, drive(&run.lang, appends));
    assert_eq!(records(&activations), [1]);
    let completed = count_of(&run.history().await, EventType::WorkflowTaskCompleted);
    assert_eq!(completed, 1);
}

// If a run holds appends, a read doesn't shorten the time that the Store has to make room for them.
// Core fails the Workflow Task if they still don't fit at its heartbeat, which comes after 24
// seconds here.
//
// The Workflow Task is a retry, so Core reads in it for 1 second only. After that, a Local Activity
// ends, and Workflow code gets its result in the same Workflow Task.
#[tokio::test]
async fn a_read_leaves_held_appends_the_time_until_the_heartbeat() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(16)
        .read_window(LONG_WINDOW)
        .build();
    let (store, run) = start_with("read_holds", &["s", "out"], settings, TASK_TIMEOUT).await;
    let run = ReadRun::new(run);
    store.hold_stream("out");
    let init = run.lang.poll().await.unwrap();
    assert_eq!(summary(&init), ["init"]);
    run.fail("Try again", None).await;
    assert!(is_eviction(&step(&run.lang, |_| Turn::default()).await));
    step(&run.lang, |_| {
        // Append 1 stays pending, so append 2 has no room.
        run.hand_over([append(1, "out")]);
        turn(
            [subscribe(1, "s"), append(2, "out"), local_activity(1)],
            [1],
        )
    })
    .await;
    let (_, task_token) = run.next_local_activity().await;
    store
        .wait_until(|store| store.reads().len() == 1 && store.waiting_reads() == 0)
        .await;
    let result = ActivityExecutionResult::ok(Payload::default());
    run.end_local_activity(task_token, result).await;
    let local = step(&run.lang, |_| turn([], [1])).await;
    assert_eq!(summary(&local), ["local 1"]);

    store.release_stream("out");
    store.append_from_client("s", [1]);
    drive(&run.lang, |_| turn([complete()], [])).await;
    assert_eq!(store.bodies("out"), [1, 2]);
    let failed = count_of(&run.history().await, EventType::WorkflowTaskFailed);
    assert_eq!(failed, 1);
}

// Once the Store made room for held appends, a Timer that limits a read ends the Workflow Task on
// time again. Without that, the Timer would wait until the read ends after 8 seconds.
#[tokio::test]
async fn a_timer_is_on_time_after_the_store_made_room() {
    let settings = StreamSettings::builder()
        .max_pending_append_bytes(16)
        .read_window(LONG_WINDOW)
        .build();
    let (store, run) = start_with("read_room", &["s", "out"], settings, TASK_TIMEOUT).await;
    let run = ReadRun::new(run);
    store.hold_stream("out");
    step(&run.lang, |_| {
        run.hand_over([append(1, "out")]);
        let timer = start_timer(1, Duration::from_millis(500));
        turn([subscribe(1, "s"), append(2, "out"), timer], [1])
    })
    .await;
    store.release_stream("out");
    let fired = step(&run.lang, |_| turn([complete()], [])).await;
    assert_eq!(summary(&fired), ["timer 1"]);
    let history = run.history().await;
    let held = time_of(&history, 3)
        .duration_since(time_of(&history, 2))
        .unwrap();
    assert!(held < Duration::from_secs(5), "{held:?}");
}

// A Timer is on time if Workflow code cancels its last subscription before the Workflow Task
// completes. The subscription held the command of the Timer until then.
//
// A Local Activity keeps the Workflow Task open until after the first read window. The Timer
// command waits at least that long.
#[tokio::test]
async fn a_timer_is_on_time_after_a_cancelled_read() {
    let (store, run) =
        start_with_window("read_timer_cancel", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    let time = Duration::from_secs(60);
    step(&run.lang, |_| {
        let commands = [subscribe(1, "s"), start_timer(1, time), local_activity(1)];
        turn(commands, [1])
    })
    .await;
    let (_, task_token) = run.next_local_activity().await;
    store.wait_until(|store| store.reads().len() == 2).await;
    let result = ActivityExecutionResult::ok(Payload::default());
    run.end_local_activity(task_token, result).await;
    step(&run.lang, |_| turn([cancel(1)], [])).await;

    run.wait_for_events(EventType::TimerStarted, 1).await;
    let events = run.history().await.events;
    let started = events.into_iter().find_map(|event| match event.attributes {
        Some(Attributes::TimerStartedEventAttributes(timer)) => timer.start_to_fire_timeout,
        _ => None,
    });
    let left: Duration = started.unwrap().try_into().unwrap();
    assert!(left <= time - SHORT_WINDOW, "{left:?}");
}

// A run keeps the order of its appends if a wake starts its Workflow Task after an eviction.
//
// Append 1 is still pending when the run leaves the cache. The next Workflow Task has only the
// wake, so the server can drop it, and Core holds append 1 after the replay. Then a Record arrives,
// and Workflow code issues append 2 for it. The Store must get append 1 first.
#[tokio::test]
async fn a_page_after_a_wake_sends_the_held_appends_first() {
    let ids = ["s", "out"];
    let (store, run) = start_with_window("read_after_wake", &ids, SHORT_WINDOW, TASK_TIMEOUT).await;
    store.hold_stream("out");
    let code = |activation: &WorkflowActivation| match &summary(activation)[0][..] {
        "init" => turn([append(1, "out"), subscribe(1, "s")], [1]),
        "read 1" => turn([append(2, "out"), flush(1, "out")], []),
        _ => turn([complete()], []),
    };
    steps_until_parked(&run, 1, 1, code).await;
    run.evict().await;
    assert!(store.bodies("out").is_empty());
    store.release_stream("out");

    store.append_from_client("s", [1]);
    let woken = drive(&run.lang, code).await;
    assert_eq!(summaries(&woken), [["init"], ["read 1"], ["flush 1"]]);
    assert_eq!(store.bodies("out"), [1, 2]);
}

// Checks that a Local Activity that is still waiting after a replay can start if only a wake
// started the Workflow Task.
//
// 1. The run leaves the cache while the Local Activity runs, so Core completes Workflow Task 1 and
//    asks for another one.
// 2. Lang fails the replay in Workflow Task 2. The Worker takes the retry only after the server has
//    the wake, so the retry has nothing else.
// 3. The server could drop a Workflow Task that only wakes the run. If it delivers a Record, the
//    Local Activity starts in it. If there's no Record, Core asks for another Workflow Task.
#[rstest::rstest]
#[case::no_record(&[], 3)]
#[case::a_record(&[1], 2)]
#[tokio::test]
async fn a_wake_starts_the_local_activity_that_waits_since_the_replay(
    #[case] records: &[u32],
    #[case] tasks: usize,
) {
    let (store, run, slots, mut other) = start_with_two_workers("read_wake_local").await;
    let run = ReadRun::new(run);
    let code = |activation: &WorkflowActivation| {
        let jobs = summary(activation);
        if jobs == ["init"] {
            return turn([subscribe(1, "s"), local_activity(1)], [1]);
        }
        match jobs.contains(&"local 1".to_string()) {
            true => turn([complete()], []),
            false => turn([], [1]),
        }
    };
    step(&run.lang, code).await;
    run.evict().await;
    run.lang.poll().await.unwrap();
    run.fail("Try again", None).await;
    assert!(is_eviction(&step(&run.lang, |_| Turn::default()).await));
    store.append_from_client("s", records.iter().copied());
    let mut client = other.get_core_client().await;
    let poll = PollWorkflowExecutionUpdateRequest {
        namespace: client.namespace(),
        update_ref: Some(UpdateRef {
            workflow_execution: Some(WorkflowExecution {
                workflow_id: run.starter.get_wf_id().to_string(),
                run_id: run.run_id.clone(),
            }),
            update_id: "__temporal_stream_wake".to_string(),
        }),
        ..Default::default()
    };
    let takes_the_wake = async {
        let known = async {
            let poll = || poll.clone().into_request();
            while client.poll_workflow_execution_update(poll()).await.is_err() {}
        };
        bounded(known).await;
        slots.grant_all();
        let (_, task_token) = run.next_local_activity().await;
        let result = ActivityExecutionResult::ok(vec![1].into());
        run.end_local_activity(task_token, result).await;
    };
    let wake = run.update("__temporal_stream_wake");
    let (wake, (), activations) = tokio::join!(wake, takes_the_wake, drive(&run.lang, code));
    assert!(wake.is_err());
    assert_eq!(pages(&activations).concat(), records);
    let jobs = summaries(&activations).concat();
    assert_eq!(jobs.last().unwrap(), "local 1");
    run.wait_for_events(EventType::WorkflowExecutionCompleted, 1)
        .await;
    let completed = count_of(&run.history().await, EventType::WorkflowTaskCompleted);
    assert_eq!(completed, tasks);
}

// A Timer that limits a read fires at the time that Workflow code asked for, although its command
// waits for the read.
//
// The read window is longer than the Timer. When the Timer is due, Core completes the Workflow Task
// with a Timer of 0 seconds. That Timer starts the next Workflow Task, so Core asks for no other
// one and leaves no watch.
#[tokio::test]
async fn a_timer_that_limits_a_read_fires_on_time() {
    let (store, run) = start_with_window("read_timer", &["s"], LONG_WINDOW, TASK_TIMEOUT).await;
    let time = Duration::from_millis(1500);
    let activations = drive(&run.lang, |activation| match &summary(activation)[0][..] {
        "init" => turn([subscribe(1, "s"), start_timer(1, time)], [1]),
        _ => turn([complete()], []),
    })
    .await;

    assert_eq!(summaries(&activations), [["init"], ["timer 1"]]);
    assert!(store.watches().is_empty());
    let history = run.history().await;
    let types = history.events.iter().map(|event| event.event_type());
    let expected = [
        EventType::WorkflowTaskStarted,
        EventType::WorkflowTaskCompleted,
        EventType::TimerStarted,
        EventType::TimerFired,
        EventType::WorkflowTaskScheduled,
    ];
    assert_eq!(Vec::from_iter(types)[2..7], expected);
    let held = time_of(&history, 3)
        .duration_since(time_of(&history, 2))
        .unwrap();
    // The Worker and the server measure the time from slightly different points.
    assert!(held >= time - Duration::from_millis(100), "{held:?}");
    let Some(Attributes::TimerStartedEventAttributes(timer)) = &history.events[4].attributes else {
        panic!("expected a Timer, found {:?}", history.events[4]);
    };
    let left = timer.start_to_fire_timeout.unwrap();
    assert_eq!(left, prost_types::Duration::default());
}

// A Timer that Workflow code cancelled in the same Workflow Task doesn't count. Otherwise the run
// would park with no watch, and nothing would wake it.
#[tokio::test]
async fn a_cancelled_timer_does_not_end_a_read() {
    let window = Duration::from_millis(500);
    let (store, run) = start_with_window("read_no_timer", &["s"], window, TASK_TIMEOUT).await;
    let timer = start_timer(1, Duration::from_millis(50));
    let commands = [subscribe(1, "s"), timer, CancelTimer { seq: 1 }.into()];
    steps_until_parked(&run, 1, 1, |_| turn(commands.clone(), [1])).await;

    assert_eq!(store.watches().len(), 1);
    let history = run.history().await;
    assert_eq!(count_of(&history, EventType::TimerStarted), 0);
}

// Core suggests Continue-As-New once a run has read more than 100,000 Records, because each replay
// reads them again. The suggestion starts in the next Workflow Task, and a replay has it in the
// same activations.
#[tokio::test]
async fn core_suggests_continue_as_new_after_many_records() {
    let (store, run) = start_with_window("read_many", &["s"], SHORT_WINDOW, TASK_TIMEOUT).await;
    store.append_from_client("s", 1..=100_001);
    let suggested = |activations: &[WorkflowActivation]| {
        let suggested = activations
            .iter()
            .map(|activation| activation.continue_as_new_suggested);
        Vec::from_iter(suggested)
    };
    let mut code = reads_until("s", 100_003);
    let mut live = vec![step(&run.lang, &mut code).await];
    for record in 100_001..=100_003 {
        while records(live.last()).last() != Some(&record) {
            live.push(step(&run.lang, &mut code).await);
        }
        if record == 100_003 {
            break;
        }
        let parked = watch_after(&run, &store, "s", record as usize - 1);
        store
            .wait_until(|store| store.watches().contains(&parked))
            .await;
        store.append_from_client("s", [record + 1]);
    }

    assert_eq!(pages(&live)[0].len(), 256);
    let after_limit = |activation| records([activation]).first() > Some(&100_001);
    let expected = Vec::from_iter(live.iter().map(after_limit));
    assert_eq!(suggested(&live), expected);
    let history = run.history().await;
    let (replayed, _) = replay(&history, &store, reads_until("s", 100_003)).await;
    assert_eq!(suggested(&replayed), expected);
}
