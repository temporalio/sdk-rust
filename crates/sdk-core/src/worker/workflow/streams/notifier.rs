//! Wakes the runs of a Task Queue that wait for Stream Records.
//!
//! When Workflow code waits for a Record of a quiet Stream, Core parks the run. It leaves a watch
//! in the Store and completes the Workflow Task. The server doesn't know about appends. So when the
//! next Record arrives, the Store sends the watch to a notifier, which wakes the run.
//!
//! Each Task Queue has one notifier for each Store. The rest of Core uses it only through the
//! [`Notifier`] trait. [`ActivityNotifier`] runs it in a standalone Activity, so the server chooses
//! one Worker for it and can move it to another Worker.
//!
//! # Example
//!
//! 1. A run reads Stream `orders` up to offset 5 and parks. Its watch has the offset 5, the id of
//!    the run and the id of the notifier.
//! 2. A client appends the Record with offset 6.
//! 3. The Store sends the watch on the `due_watches` stream of the notifier.
//! 4. The notifier sends an Update with the name [`WAKE_UPDATE`] to the run. The Update starts a
//!    Workflow Task, and Core reads Stream `orders` in it.
//! 5. Core rejects the Update when it completes the Workflow Task, so the Update adds no event to
//!    History. If the wake finds no Record and the run doesn't have other work, the server can drop
//!    the Workflow Task too.
//! 6. The notifier removes the watch with `remove_watches`. If it crashes before that, the Store
//!    sends the watch again after 10 seconds.

use super::store_response;
use crate::worker::{
    PollError, PollerBehavior, TaskPollers, Worker, WorkerConfig, WorkerVersioningStrategy,
    client::WorkerClient,
};
use futures_util::{
    FutureExt, StreamExt,
    future::{BoxFuture, Fuse, FusedFuture},
    stream::BoxStream,
};
use parking_lot::Mutex;
use prost_types::Duration as ProtoDuration;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, mem, pin::pin, sync::Arc, time::Duration};
use temporalio_client::grpc::WorkflowService;
use temporalio_common::{
    protos::{
        coresdk::{
            ActivityHeartbeat, ActivityTaskCompletion, activity_result::ActivityExecutionResult,
            activity_task::activity_task,
        },
        temporal::api::{
            common::v1::{ActivityType, RetryPolicy, WorkflowExecution},
            enums::v1::{ActivityIdConflictPolicy, UpdateWorkflowExecutionLifecycleStage as Stage},
            failure::v1::Failure,
            taskqueue::v1::TaskQueue,
            update::v1::{Input, Meta, Request, WaitPolicy},
            workflowservice::v1::{
                DescribeActivityExecutionRequest, StartActivityExecutionRequest,
                UpdateWorkflowExecutionRequest,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use temporalio_streams::{
    AnyError, AnyReason, StreamError, StreamRuntime, WatchError,
    proto::{DueWatch, DueWatchesRequest, RemoveWatchesRequest},
};
use tokio::{
    sync::{Notify, OnceCell},
    task::{JoinError, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tonic::{Code, IntoRequest, Status};
use tracing::{debug, warn};
use uuid::Uuid;

/// The name of the Update that wakes a run. Core rejects the Update and doesn't send it to lang.
/// Only a replay sends it to lang, if History has it as accepted.
pub(crate) const WAKE_UPDATE: &str = "__temporal_stream_wake";

/// The type of the notifier's Activity.
const ACTIVITY_TYPE: &str = "temporal-sys/stream-notifier";

/// How long the server waits for a heartbeat before it starts the Activity on another Worker. A
/// killed Worker delays the wakes by this time.
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
/// The start-to-close timeout of the Activity. The server needs one, and the Activity runs for as
/// long as a Worker has the Store, so it's 10 years.
const ACTIVITY_TIMEOUT: Duration = Duration::from_secs(10 * 365 * 24 * 60 * 60);
/// How often a Worker starts the Activity again, in case it ended.
const RESTART_INTERVAL: Duration = Duration::from_secs(60);

/// How long a Store waits before it sends a watch again that the notifier didn't remove.
const REDELIVER_AFTER: Duration = Duration::from_secs(10);
/// The pause between two streams of due watches. It doubles after each stream that wasn't healthy,
/// up to the maximum.
const FIRST_RETRY_PAUSE: Duration = Duration::from_millis(50);
const MAX_RETRY_PAUSE: Duration = Duration::from_secs(10);
/// A stream that sent no watch is healthy after this time.
const HEALTHY_AFTER: Duration = Duration::from_secs(10);
/// How long the notifier goes on without a healthy stream, or while each `remove_watches` call
/// fails. After that, another Worker can try.
const MAX_STORE_OUTAGE: Duration = Duration::from_secs(60);
/// How long the Store has for the response to a `remove_watches` call.
const REMOVE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the Store has to respond to the check, which is a `remove_watches` call with no watch.
/// The first live read of a Worker from the Store waits for the check.
const CHECK_TIMEOUT: Duration = Duration::from_secs(1);
/// The pause after a `remove_watches` call that failed.
const REMOVE_PAUSE: Duration = Duration::from_secs(1);

/// Maximum number of wakes at the same time.
const MAX_WAKES: usize = 100;
/// How long the server has for the response to a wake Update. The server responds after at most 20
/// seconds, even if no Worker handled the Update.
const WAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// How many times the notifier sends a wake if no Worker handles it. Without this limit, a run
/// whose Workers are gone would keep one of the [`MAX_WAKES`] places.
const MAX_WAKE_CALLS: usize = 2;
/// The number of watches waiting for their removal at which the notifier stops taking new watches.
/// The runs of the new watches then wake late. The limit keeps the memory of the Worker and the
/// `remove_watches` requests small while the Store is slow or down.
///
/// The watches of an open wake count only after the wake ends, and they can then exceed the limit.
/// A run has about one watch for each subscription. If they counted during the wake, one run with
/// many watches and a slow wake would delay the wakes of all other runs.
const MAX_HANDLED: usize = 1000;

/// Wakes the parked runs of one Task Queue that wait on one Store.
pub(crate) trait Notifier: Send + Sync {
    /// Runs in each Worker with the Store, until the Worker shuts down.
    fn serve(self: Arc<Self>) -> BoxFuture<'static, ()>;

    /// Starts the notifier if it isn't running, and returns its id. Each watch needs this id, so
    /// the first live read of the Worker from the Store waits until the notifier has started.
    ///
    /// Returns `Unsupported` if the Store doesn't support watches, or if the server refuses the
    /// call permanently. Returns `StoreUnavailable` if a retry can succeed.
    fn start(&self) -> BoxFuture<'_, Result<String, AnyError>>;
}

/// Returns the id of the watches of a run.
pub(super) fn watch_id(run_id: &str, workflow_id: &str) -> String {
    // The run id comes first, because a Workflow id can have a slash.
    format!("{run_id}/{workflow_id}")
}

/// A notifier in a standalone Activity with a fixed id.
///
/// Each Worker with the Store has an internal Worker that polls the Task Queue of the Activity.
/// Core handles the Activity itself and doesn't send it to lang. If the Worker that runs the
/// Activity shuts down, crashes or loses access to the Store, another Worker can take the next
/// attempt.
pub(crate) struct ActivityNotifier {
    /// The client of the internal Worker.
    client: Arc<dyn WorkerClient>,
    namespace: String,
    task_queue: String,
    store: String,
    runtime: Arc<StreamRuntime>,
    shutdown: CancellationToken,
    id: OnceCell<String>,
    /// Tells [`Notifier::serve`] that this Worker started the Activity, or that it runs it.
    started: Notify,
}

impl ActivityNotifier {
    pub(super) fn new(
        client: Arc<dyn WorkerClient>,
        namespace: String,
        task_queue: String,
        (store, runtime): (String, Arc<StreamRuntime>),
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            client,
            namespace,
            task_queue,
            store,
            runtime,
            shutdown,
            id: OnceCell::new(),
            started: Notify::new(),
        }
    }

    /// Returns the id of the notifier. It's a hash, so it has a fixed length and no character that
    /// a Store has to escape.
    async fn id(&self) -> Result<&str, Status> {
        let id = async || {
            let workers = self.client.workers();
            let namespace = workers.namespace_description_source(&self.namespace);
            let namespace = namespace
                .resolve(|| self.client.describe_namespace())
                .await?;
            // Two servers can share a Store, and both can have a Namespace `default`. So the hash
            // uses the id of the Namespace and not its name.
            let info = namespace.namespace_info.as_ref();
            let namespace = info.map_or(&self.namespace, |info| &info.id);
            let parts = [&namespace[..], &self.task_queue, &self.store];
            Ok(hash(parts.map(str::as_bytes)))
        };
        self.id.get_or_try_init(id).await.map(|id| &id[..])
    }

    /// Returns the id of the Activity, which is also the name of its Task Queue.
    async fn activity_id(&self) -> Result<String, Status> {
        Ok(format!("{ACTIVITY_TYPE}/{}", self.id().await?))
    }

    async fn start_activity(&self) -> Result<String, Status> {
        let activity_id = self.activity_id().await?;
        let request = StartActivityExecutionRequest {
            namespace: self.namespace.clone(),
            identity: self.client.identity(),
            request_id: Uuid::new_v4().to_string(),
            activity_id: activity_id.clone(),
            activity_type: Some(ActivityType {
                name: ACTIVITY_TYPE.to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: activity_id,
                ..Default::default()
            }),
            start_to_close_timeout: proto(ACTIVITY_TIMEOUT),
            heartbeat_timeout: proto(HEARTBEAT_TIMEOUT),
            retry_policy: Some(RetryPolicy {
                initial_interval: proto(Duration::from_secs(1)),
                backoff_coefficient: 1.0,
                ..Default::default()
            }),
            id_conflict_policy: ActivityIdConflictPolicy::UseExisting.into(),
            ..Default::default()
        };
        let mut connection = self.connection()?;
        connection
            .start_activity_execution(request.into_request())
            .await?;
        self.started.notify_one();
        Ok(self.id().await?.to_string())
    }

    fn connection(&self) -> Result<impl WorkflowService + use<>, Status> {
        let connection = self.client.connection();
        connection.ok_or_else(|| Status::unimplemented("The Worker's client has no connection"))
    }

    /// Starts the Activity once a minute, in case it ended. For example, an operator can terminate
    /// it. If the Activity is still running, the server keeps it.
    ///
    /// A Worker does this after it finds the Activity on the server, starts the Activity for a
    /// read, or runs an attempt of it. Until then, it looks for the Activity once a minute. So
    /// another Worker can take over after a deploy, and an application that only appends doesn't
    /// start a notifier.
    async fn keep_started(&self) {
        let known = async {
            loop {
                let described = async {
                    let request = DescribeActivityExecutionRequest {
                        namespace: self.namespace.clone(),
                        activity_id: self.activity_id().await?,
                        ..Default::default()
                    };
                    let mut connection = self.connection()?;
                    connection
                        .describe_activity_execution(request.into_request())
                        .await
                };
                match described.await {
                    Ok(_) => return,
                    Err(status) if stays(&status) => std::future::pending::<()>().await,
                    // Another Worker can still start the Activity after a `NotFound`.
                    Err(_) => tokio::time::sleep(RESTART_INTERVAL).await,
                }
            }
        };
        tokio::select! {
            () = known => {}
            () = self.started.notified() => tokio::time::sleep(RESTART_INTERVAL).await,
        }
        loop {
            if let Err(error) = self.start_activity().await {
                debug!(%error, store = %self.store, "Can't start the Stream notifier again");
            }
            tokio::time::sleep(RESTART_INTERVAL).await;
        }
    }

    /// Runs the attempts of the Activity that this Worker gets, one at a time.
    async fn run_attempts(self: &Arc<Self>) {
        loop {
            let worker = tokio::select! {
                worker = self.next_worker() => worker,
                () = self.shutdown.cancelled() => None,
            };
            let Some(worker) = worker else {
                return;
            };
            let worker = Arc::new(worker);
            // A shutdown, a Store outage or a refused poll cancels this token. In each case, the
            // next attempt has to run on another Worker.
            let stop = CancellationToken::new();
            let shut_down = async {
                tokio::select! {
                    () = self.shutdown.cancelled() => stop.cancel(),
                    () = stop.cancelled() => {}
                }
                worker.initiate_shutdown();
            };
            let ((), refused) = tokio::join!(shut_down, self.poll_activity(&worker, &stop));
            worker.shutdown().await;
            if refused {
                // Without this pause, a server that refuses each poll would get them in a fast
                // loop.
                let _ = tokio::time::timeout(MAX_RETRY_PAUSE, self.shutdown.cancelled()).await;
            }
        }
    }

    /// Returns the internal Worker that polls the Activity's Task Queue, once the Store responds. A
    /// Worker that can't reach the Store must not take the Activity from another one.
    ///
    /// Returns `None` if the Store has no watches, or if Core can't create the internal Worker.
    async fn next_worker(&self) -> Option<Worker> {
        loop {
            if let Ok(task_queue) = self.activity_id().await {
                match self.check_store().await {
                    Ok(()) => return self.activity_worker(task_queue),
                    Err(error) if error.reason == AnyReason::Unsupported => return None,
                    Err(_) => {}
                }
            }
            tokio::time::sleep(MAX_RETRY_PAUSE).await;
        }
    }

    fn activity_worker(&self, task_queue: String) -> Option<Worker> {
        let config = WorkerConfig::builder()
            .namespace(self.namespace.clone())
            .task_queue(task_queue)
            .task_types(WorkerTaskTypes::activity_only())
            .max_outstanding_activities(1_usize)
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(1_usize))
            .versioning_strategy(WorkerVersioningStrategy::None {
                build_id: "1.0".to_owned(),
            })
            .build()
            .expect("The options of the notifier's Worker are valid");
        let (client, pollers) = (self.client.clone(), TaskPollers::Real);
        Worker::new_with_pollers(config, None, client, pollers, None, None, true)
            .inspect_err(|error| warn!(%error, "Can't create the Worker of the Stream notifier"))
            .ok()
    }

    /// Runs the Activity tasks of `worker` until it has shut down. An attempt that can't go on
    /// cancels `stop`. Returns true if the server refused a poll.
    async fn poll_activity(
        self: &Arc<Self>,
        worker: &Arc<Worker>,
        stop: &CancellationToken,
    ) -> bool {
        let mut attempts = JoinSet::new();
        let mut refused = false;
        // The token that stops the current attempt.
        let mut attempt = CancellationToken::new();
        loop {
            let task = match worker.poll_activity_task().await {
                Ok(task) => task,
                Err(PollError::ShutDown) => break,
                // `Worker::shutdown` waits for a poll that returns `ShutDown`, so poll again.
                Err(error) => {
                    warn!(%error, store = %self.store, "The Stream notifier can't poll");
                    stop.cancel();
                    refused = true;
                    continue;
                }
            };
            match task.variant {
                // Any client can start an Activity on this Task Queue, and this Worker runs only
                // the notifier.
                Some(activity_task::Variant::Start(start))
                    if start.activity_type != ACTIVITY_TYPE =>
                {
                    let message =
                        format!("The Task Queue is reserved for the Activity type {ACTIVITY_TYPE}");
                    let failure = Failure::application_failure(message, true);
                    let completion = ActivityTaskCompletion {
                        task_token: task.task_token,
                        result: Some(ActivityExecutionResult::fail(failure)),
                    };
                    complete(worker, completion).await;
                }
                Some(activity_task::Variant::Start(_)) => {
                    self.started.notify_one();
                    attempt = CancellationToken::new();
                    let (notifier, worker) = (self.clone(), worker.clone());
                    let (attempt, stop) = (attempt.clone(), stop.clone());
                    attempts.spawn(async move {
                        let token = task.task_token;
                        let result = notifier.attempt(&worker, &token, &attempt, &stop).await;
                        let completion = ActivityTaskCompletion {
                            task_token: token,
                            result: Some(result),
                        };
                        complete(&worker, completion).await;
                    });
                }
                // Another attempt runs, or somebody cancelled the Activity.
                Some(activity_task::Variant::Cancel(_)) => attempt.cancel(),
                None => {}
            }
        }
        attempts.join_all().await;
        refused
    }

    /// Wakes runs until the attempt can't go on, and returns its result.
    async fn attempt(
        &self,
        worker: &Worker,
        task_token: &[u8],
        cancelled: &CancellationToken,
        stop: &CancellationToken,
    ) -> ActivityExecutionResult {
        // The Worker throttles these heartbeats, so the server receives fewer.
        let mut heartbeats = tokio::time::interval(HEARTBEAT_TIMEOUT / 10);
        let heartbeats = async {
            loop {
                heartbeats.tick().await;
                worker.record_activity_heartbeat(ActivityHeartbeat {
                    task_token: task_token.to_vec(),
                    details: vec![],
                });
            }
        };
        let ended = tokio::select! {
            () = heartbeats => unreachable!(),
            () = cancelled.cancelled() => return ActivityExecutionResult::cancel_from_details(None),
            () = stop.cancelled() => "The Worker stops the notifier".to_string(),
            error = self.wake_runs() => {
                warn!(%error, store = %self.store, "The Stream notifier moves to another Worker");
                stop.cancel();
                error.to_string()
            }
        };
        // The internal Worker must not poll any more when the server creates the next attempt.
        worker.initiate_shutdown();
        ActivityExecutionResult::fail(Failure::application_failure(ended, false))
    }

    /// Wakes the run of each due watch. Returns the last error if no stream was healthy for
    /// `MAX_STORE_OUTAGE`, or if each `remove_watches` call failed for that time.
    async fn wake_runs(&self) -> WatchError {
        let notifier = match self.id().await {
            Ok(id) => id.to_string(),
            Err(status) => return cant_start(&status),
        };
        let mut due = DueWatches::new(self.runtime.clone(), notifier.clone());
        let mut wakes = Wakes::default();
        // The watches that the notifier has to remove, and the call that removes some of them.
        let mut handled = vec![];
        let mut removal = pin!(Fuse::terminated());
        // The number of watches in that call.
        let mut removing = 0;
        // When the first `remove_watches` call failed after the last one that succeeded.
        let mut failing_since = None;
        loop {
            if removal.is_terminated() {
                let watches = mem::take(&mut handled);
                removing = watches.len();
                if removing > 0 {
                    removal.set(self.remove_handled(notifier.clone(), watches).fuse());
                }
            }
            let takes_watches =
                wakes.calls.len() < MAX_WAKES && handled.len() + removing < MAX_HANDLED;
            tokio::select! {
                watch = due.next(), if takes_watches => match watch {
                    Ok(watch) => wakes.add(self, watch),
                    Err(error) => return error,
                },
                Some(ended) = wakes.calls.join_next() => handled.extend(wakes.ended(self, ended)),
                removed = &mut removal, if !removal.is_terminated() => match removed {
                    Ok(()) => failing_since = None,
                    Err((watches, error)) => {
                        let since = *failing_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= MAX_STORE_OUTAGE {
                            return error;
                        }
                        handled.extend(watches);
                    }
                },
            }
        }
    }

    /// Removes `watches` from the Store. If the call fails, this returns them for the next call.
    async fn remove_handled(
        &self,
        notifier: String,
        watches: Vec<DueWatch>,
    ) -> Result<(), (Vec<DueWatch>, WatchError)> {
        let request = RemoveWatchesRequest { notifier, watches };
        let removed = self.runtime.remove_watches(&request);
        let removed = store_response("remove_watches", Some(REMOVE_TIMEOUT), removed).await;
        let Err(error) = removed else {
            return Ok(());
        };
        debug!(%error, store = %self.store, "The Store didn't remove the watches of woken runs");
        tokio::time::sleep(REMOVE_PAUSE).await;
        Err((request.watches, error))
    }

    /// Fails if the Store can't send a due watch to this Worker.
    async fn check_store(&self) -> Result<(), AnyError> {
        let id = self.id().await.map_err(|status| cant_start(&status))?;
        let nothing = RemoveWatchesRequest {
            notifier: id.to_string(),
            ..Default::default()
        };
        let removed = self.runtime.remove_watches(&nothing);
        let removed = store_response("remove_watches", Some(CHECK_TIMEOUT), removed).await;
        removed.map(drop)
    }

    /// Returns a future that wakes the run of `watch`. Its result is true if the run doesn't need
    /// the watch any more.
    fn wake(&self, watch: &DueWatch) -> impl Future<Output = bool> + Send + use<> {
        let connection = self.connection();
        let (namespace, identity) = (self.namespace.clone(), self.client.identity());
        let id = watch.id.clone();
        // The Store can send a watch again while its wake is still open. With the same id, the
        // server treats both as one Update. The hash includes the Store name, because two Stores
        // can have a Stream with the same id and offset, and each one needs a separate wake.
        let update_id = hash([
            self.store.as_bytes(),
            id.as_bytes(),
            watch.stream_id.as_bytes(),
            &watch.after_offset,
        ]);
        async move {
            let (Ok(mut connection), Some((run_id, workflow_id))) =
                (connection, id.split_once('/'))
            else {
                warn!(%id, "A Stream watch has no run that the notifier can wake");
                return true;
            };
            for _ in 0..MAX_WAKE_CALLS {
                let mut request = UpdateWorkflowExecutionRequest {
                    namespace: namespace.clone(),
                    workflow_execution: Some(WorkflowExecution {
                        workflow_id: workflow_id.to_string(),
                        run_id: run_id.to_string(),
                    }),
                    wait_policy: Some(WaitPolicy {
                        lifecycle_stage: Stage::Accepted.into(),
                    }),
                    request: Some(Request {
                        meta: Some(Meta {
                            update_id: update_id.clone(),
                            identity: identity.clone(),
                        }),
                        input: Some(Input {
                            name: WAKE_UPDATE.to_string(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
                .into_request();
                request.set_timeout(WAKE_TIMEOUT);
                match connection.update_workflow_execution(request).await {
                    Ok(response) if response.get_ref().stage() >= Stage::Accepted => return true,
                    // No Worker handled the Update yet.
                    Ok(_) => {}
                    // The run ended.
                    Err(status) if status.code() == Code::NotFound => return true,
                    Err(status)
                        if matches!(status.code(), Code::DeadlineExceeded | Code::Cancelled) => {}
                    Err(status) if stays(&status) => {
                        warn!(%status, %run_id, "The notifier can't wake a run for a Stream");
                        return false;
                    }
                    Err(status) => {
                        debug!(%status, %run_id, "Can't wake a run for a Stream now");
                        return false;
                    }
                }
            }
            debug!(%run_id, "No Worker handled the wake of a run for a Stream");
            false
        }
    }
}

impl Notifier for ActivityNotifier {
    fn serve(self: Arc<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            tokio::select! {
                () = self.keep_started() => {}
                () = self.run_attempts() => {}
            }
        })
    }

    fn start(&self) -> BoxFuture<'_, Result<String, AnyError>> {
        Box::pin(async {
            self.check_store().await?;
            let started = self.start_activity().await;
            started.map_err(|status| cant_start(&status))
        })
    }
}

async fn complete(worker: &Worker, completion: ActivityTaskCompletion) {
    if let Err(error) = worker.complete_activity_task(completion).await {
        warn!(%error, "Can't complete an Activity of the Stream notifier");
    }
}

/// Converts the error of a server call into the error of [`Notifier::start`].
fn cant_start(status: &Status) -> AnyError {
    let message = format!("Core can't start the notifier of the Store: {status}");
    if stays(status) {
        StreamError::new(AnyReason::Unsupported, message)
    } else {
        StreamError::store_unavailable(message)
    }
}

/// Returns the SHA-256 of `parts` in hex.
fn hash<const N: usize>(parts: [&[u8]; N]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        // Without the lengths, the parts `ab` and `c` give the same hash as `a` and `bc`.
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    let hash = hash.finalize();
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Returns true if a repeat of the call fails in the same way, until somebody changes the server.
fn stays(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Unimplemented | Code::PermissionDenied | Code::InvalidArgument
    )
}

fn proto(duration: Duration) -> Option<ProtoDuration> {
    duration.try_into().ok()
}

/// The due watches of one notifier. If a stream of the Store fails, they come from a new one.
struct DueWatches {
    runtime: Arc<StreamRuntime>,
    request: DueWatchesRequest,
    /// The open stream, and when it opened.
    stream: Option<(BoxStream<'static, Result<DueWatch, WatchError>>, Instant)>,
    /// When a stream was last healthy, or when the notifier started if no stream was healthy yet.
    healthy_at: Instant,
    /// When the next stream can open.
    open_at: Instant,
    pause: Duration,
}

impl DueWatches {
    fn new(runtime: Arc<StreamRuntime>, notifier: String) -> Self {
        Self {
            runtime,
            request: DueWatchesRequest {
                notifier,
                redeliver_after: proto(REDELIVER_AFTER),
            },
            stream: None,
            healthy_at: Instant::now(),
            open_at: Instant::now(),
            pause: FIRST_RETRY_PAUSE,
        }
    }

    /// Returns the next watch. Fails after `MAX_STORE_OUTAGE` without a healthy stream.
    async fn next(&mut self) -> Result<DueWatch, WatchError> {
        loop {
            let (stream, opened_at) = match &mut self.stream {
                Some(open) => open,
                closed => {
                    tokio::time::sleep_until(self.open_at).await;
                    let (runtime, request) = (self.runtime.clone(), self.request.clone());
                    // The call can panic too, so it has to run inside of the stream.
                    let stream = async move { runtime.due_watches(&request) }.flatten_stream();
                    closed.insert((stream.boxed(), Instant::now()))
                }
            };
            let next = stream.next().map(|next| {
                let ended = "The Store ended the stream of due watches";
                next.unwrap_or_else(|| Err(StreamError::store_unavailable(ended)))
            });
            let error = match store_response("due_watches", None, next).await {
                Ok(watch) => {
                    self.healthy_at = Instant::now();
                    self.pause = FIRST_RETRY_PAUSE;
                    return Ok(watch);
                }
                Err(error) => error,
            };
            if opened_at.elapsed() >= HEALTHY_AFTER {
                self.healthy_at = Instant::now();
                self.pause = FIRST_RETRY_PAUSE;
            }
            self.stream = None;
            if self.healthy_at.elapsed() >= MAX_STORE_OUTAGE {
                return Err(error);
            }
            debug!(%error, "The stream of due watches failed");
            self.open_at = Instant::now() + self.pause;
            self.pause = (self.pause * 2).min(MAX_RETRY_PAUSE);
        }
    }
}

/// The wakes that wait for the response of the server.
#[derive(Default)]
struct Wakes {
    /// Maps the `id` of the watches of each run to its wake.
    runs: HashMap<String, Wake>,
    /// Returns the `id`, and true if the run doesn't need the watches of the wake any more.
    calls: JoinSet<(String, bool)>,
}

struct Wake {
    /// The watches that were due before the call.
    watches: Vec<DueWatch>,
    /// The watches that became due during the call. The run could have parked before that, so they
    /// need another wake.
    later: Vec<DueWatch>,
}

impl Wakes {
    /// Wakes the run of `watch`. A run gets one wake at a time.
    fn add(&mut self, notifier: &ActivityNotifier, watch: DueWatch) {
        let Some(wake) = self.runs.get_mut(&watch.id) else {
            return self.start(notifier, vec![watch]);
        };
        // The Store sends a watch again if its wake takes long.
        if !wake.watches.contains(&watch) && !wake.later.contains(&watch) {
            wake.later.push(watch);
        }
    }

    /// Wakes the run of `watches`, which all have the same `id`.
    fn start(&mut self, notifier: &ActivityNotifier, watches: Vec<DueWatch>) {
        let Some(first) = watches.first() else {
            return;
        };
        let (id, wake) = (first.id.clone(), notifier.wake(first));
        let later = vec![];
        self.runs.insert(id.clone(), Wake { watches, later });
        self.calls.spawn(async move { (id, wake.await) });
    }

    /// Returns the watches that the notifier has to remove after a wake `ended`. If the wake
    /// failed, the Store sends its watches again.
    fn ended(
        &mut self,
        notifier: &ActivityNotifier,
        ended: Result<(String, bool), JoinError>,
    ) -> Vec<DueWatch> {
        // A wake doesn't panic, and nobody stops it.
        let Ok((id, handled)) = ended else {
            return vec![];
        };
        let Some(wake) = self.runs.remove(&id) else {
            return vec![];
        };
        self.start(notifier, wake.later);
        if handled { wake.watches } else { vec![] }
    }
}

/// The notifiers of a Worker, one for each Store.
#[derive(Default)]
pub(super) struct Notifiers {
    notifiers: HashMap<String, (Arc<dyn Notifier>, OnceCell<String>)>,
    /// The tasks that run [`Notifier::serve`].
    tasks: Mutex<JoinSet<()>>,
}

impl Notifiers {
    /// Runs each notifier until the Worker shuts down.
    pub(super) fn serve(notifiers: impl IntoIterator<Item = (String, Arc<dyn Notifier>)>) -> Self {
        let mut tasks = JoinSet::new();
        let notifiers = notifiers.into_iter().map(|(store, notifier)| {
            tasks.spawn(notifier.clone().serve());
            (store, (notifier, OnceCell::new()))
        });
        Self {
            notifiers: notifiers.collect(),
            tasks: Mutex::new(tasks),
        }
    }

    /// Returns the id of the notifier of `store`, after it started.
    pub(super) async fn started(&self, store: &str) -> Result<String, AnyError> {
        let Some((notifier, id)) = self.notifiers.get(store) else {
            return Err(StreamError::new(
                AnyReason::Unsupported,
                "This Worker can't wake a run for a Stream",
            ));
        };
        id.get_or_try_init(|| notifier.start()).await.cloned()
    }

    /// Waits until each [`Notifier::serve`] has returned.
    pub(super) async fn join(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock());
        tasks.join_all().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        test_help::stream_store::MemoryStore,
        worker::client::mocks::{MockManualWorkerClient, mock_manual_worker_client},
    };
    use futures_util::future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use temporalio_common::protos::temporal::api::workflowservice;
    use temporalio_streams::{
        proto::{ReadRecordsRequest, StreamWatch},
        record::StoreLimits,
    };
    use tokio::sync::mpsc;

    const MINUTE: Duration = Duration::from_secs(60);

    fn notifier_with(
        store: &Arc<MemoryStore>,
        mut client: MockManualWorkerClient,
    ) -> ActivityNotifier {
        client
            .expect_describe_namespace()
            .returning(|| async { Ok(Default::default()) }.boxed());
        client.expect_connection().returning(|| None);
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::default());
        ActivityNotifier::new(
            Arc::new(client),
            "default".to_string(),
            "orders".to_string(),
            ("redis".to_string(), Arc::new(runtime)),
            CancellationToken::new(),
        )
    }

    // Checks that the Worker gives up the notifier after a minute without a healthy stream.
    // Otherwise its heartbeats would keep the Activity running while no watch could reach it.
    //
    // A dev server test would have to wait a minute.
    #[tokio::test(start_paused = true)]
    async fn the_notifier_gives_up_after_a_minute_without_the_store() {
        let store = MemoryStore::with_streams(&[]).await;
        store.have_no_watches();
        let start = Instant::now();
        notifier_with(&store, mock_manual_worker_client())
            .wake_runs()
            .await;
        let ran = start.elapsed();
        assert!(ran >= MINUTE && ran <= MINUTE + MAX_RETRY_PAUSE, "{ran:?}");
        // The pauses grow, so a Store that comes back gets no burst of calls.
        let calls = store.due_calls().len();
        assert!(calls < 20, "{calls} calls");
    }

    // Checks that a minute of failed removals ends the attempt, and that a successful removal
    // restarts the minute. Without this limit, the Store would send each due watch again every 10
    // seconds, and the notifier would wake the run each time.
    //
    // A dev server test would have to wait a minute.
    #[tokio::test(start_paused = true)]
    async fn the_notifier_gives_up_after_a_minute_of_failed_removals() {
        let store = MemoryStore::with_streams(&["s"]).await;
        let notifier = notifier_with(&store, mock_manual_worker_client());
        let watch = StreamWatch {
            // This id has no run, so the notifier removes the watch without a call to the server.
            id: "none".to_string(),
            notifier: notifier.id().await.unwrap().to_string(),
        };
        let leave_due_watch = async |number| {
            let last = store.records("s").pop();
            let read = ReadRecordsRequest {
                stream_id: "s".to_string(),
                after_offset: last.map_or(vec![], |last| last.offset),
                watch: Some(watch.clone()),
                ..Default::default()
            };
            notifier.runtime.read_records(&read).await.unwrap();
            store.append_from_client("s", [number]);
        };
        store.hold_removals();
        leave_due_watch(1).await;
        let fail_again = async {
            tokio::time::sleep(MINUTE - REMOVE_TIMEOUT).await;
            store.release_removals();
            store.wait_until(|store| store.watches().is_empty()).await;
            store.hold_removals();
            leave_due_watch(2).await;
            Instant::now()
        };
        let wake_runs = async {
            let ended = tokio::time::timeout(10 * MINUTE, notifier.wake_runs()).await;
            ended.expect("The notifier has to give up");
            Instant::now()
        };
        let (failing_since, ended_at) = tokio::join!(fail_again, wake_runs);
        let ran = ended_at - failing_since;
        assert!(
            ran >= MINUTE && ran <= MINUTE + 2 * REMOVE_TIMEOUT,
            "{ran:?}"
        );
    }

    // Checks that the notifier stops taking watches when too many await removal and resumes once
    // the Store removes them.
    //
    // A dev server test would need a Workflow run per watch.
    #[tokio::test(start_paused = true)]
    async fn the_notifier_takes_no_watch_while_too_many_wait_for_their_removal() {
        let store = MemoryStore::with_streams(&["s"]).await;
        let notifier = notifier_with(&store, mock_manual_worker_client());
        for number in 0..3 * MAX_HANDLED {
            let read = ReadRecordsRequest {
                stream_id: "s".to_string(),
                watch: Some(StreamWatch {
                    // This id has no run, so the notifier needs no call to the server.
                    id: format!("none {number}"),
                    notifier: notifier.id().await.unwrap().to_string(),
                }),
                ..Default::default()
            };
            notifier.runtime.read_records(&read).await.unwrap();
        }
        store.append_from_client("s", [1]);
        store.hold_removals();
        let removals = async {
            // Until then, each call fails after `REMOVE_TIMEOUT`, and the notifier makes it again.
            tokio::time::sleep(MAX_STORE_OUTAGE - REMOVE_TIMEOUT).await;
            let sent = store.sent_watches().len();
            assert!(sent <= MAX_HANDLED + MAX_WAKES, "{sent} watches");
            store.release_removals();
            store.wait_until(|store| store.watches().is_empty()).await;
        };
        tokio::select! {
            error = notifier.wake_runs() => panic!("The notifier ended: {error}"),
            () = removals => {}
        }
    }

    // A Worker can shut down after the server refused the polls of its notifier. Until then, the
    // notifier tries again with pauses, because an operator can fix the access.
    //
    // An integration test can't make the dev server refuse a poll.
    #[tokio::test(start_paused = true)]
    async fn a_worker_shuts_down_after_a_refused_poll() {
        let store = MemoryStore::with_streams(&[]).await;
        let mut client = mock_manual_worker_client();
        let polls = Arc::new(AtomicUsize::new(0));
        let polled = polls.clone();
        client.expect_poll_activity_task().returning(move |_, _| {
            polled.fetch_add(1, Ordering::Relaxed);
            async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                Err(Status::permission_denied("No access"))
            }
            .boxed()
        });
        let notifier = Arc::new(notifier_with(&store, client));
        let shutdown = async {
            tokio::time::sleep(MINUTE).await;
            notifier.shutdown.cancel();
        };
        let served = tokio::time::timeout(2 * MINUTE, notifier.clone().serve());
        let (served, ()) = tokio::join!(served, shutdown);
        served.expect("The notifier has to end");
        // Each internal Worker makes two polls here, and a new one comes after 10 seconds.
        let polls = polls.load(Ordering::Relaxed);
        assert!((5..20).contains(&polls), "{polls} polls");
    }

    // Checks that a Worker looks for the Activity again if the server doesn't know it yet. Another
    // Worker can start the Activity for the first read and then stop. If this Worker looked only
    // once, nothing would start the Activity again after it ended.
    //
    // A dev server test would have to wait a minute. This test has no server. Its `NotFound` comes
    // from the lookup of the Namespace, which the Worker needs for the id of the Activity.
    #[tokio::test(start_paused = true)]
    async fn a_worker_looks_again_for_an_unknown_activity() {
        let store = MemoryStore::with_streams(&[]).await;
        let mut client = mock_manual_worker_client();
        let (call, mut calls) = mpsc::unbounded_channel();
        client.expect_describe_namespace().returning(move || {
            call.send(Instant::now()).unwrap();
            async { Err(Status::not_found("Unknown Namespace")) }.boxed()
        });
        let notifier = notifier_with(&store, client);
        let looks_again = async {
            let first = calls.recv().await.unwrap();
            calls.recv().await.unwrap() - first
        };
        let after = tokio::select! {
            () = notifier.keep_started() => unreachable!(),
            after = tokio::time::timeout(2 * MINUTE, looks_again) => after,
        };
        let after = after.expect("The Worker has to look for the Activity again");
        assert!(after >= RESTART_INTERVAL, "{after:?}");
    }

    // Checks that a Worker that ran the Activity starts it again, even if another Worker started it
    // first. That other Worker can shut down while runs still need wakes.
    //
    // A dev server test would have to wait a minute. The mock client has no connection, so each
    // call to the server fails after it asks for one.
    #[tokio::test(start_paused = true)]
    async fn a_worker_that_ran_the_activity_starts_it_again() {
        let store = MemoryStore::with_streams(&[]).await;
        let mut client = mock_manual_worker_client();
        let mut task = Some(workflowservice::v1::PollActivityTaskQueueResponse {
            task_token: vec![1],
            activity_type: Some(ActivityType {
                name: ACTIVITY_TYPE.to_string(),
            }),
            ..Default::default()
        });
        client
            .expect_poll_activity_task()
            .returning(move |_, _| match task.take() {
                Some(task) => async { Ok(task) }.boxed(),
                None => future::pending().boxed(),
            });
        client
            .expect_record_activity_heartbeat()
            .returning(|_, _| async { Ok(Default::default()) }.boxed());
        let (call, mut calls) = mpsc::unbounded_channel();
        client.expect_connection().returning(move || {
            call.send(Instant::now()).unwrap();
            None
        });
        let notifier = Arc::new(notifier_with(&store, client));
        let restarted = async {
            let described_at = calls.recv().await.unwrap();
            calls.recv().await.unwrap() - described_at
        };
        let after = tokio::select! {
            () = notifier.serve() => unreachable!(),
            after = tokio::time::timeout(2 * MINUTE, restarted) => after,
        };
        let after = after.expect("The Worker has to start the Activity again");
        assert!(after >= RESTART_INTERVAL, "{after:?}");
    }
}
