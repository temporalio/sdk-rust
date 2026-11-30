//! This module implements support for creating special core instances and workers which can be used
//! to replay canned histories. It should be used by Lang SDKs to provide replay capabilities to
//! users during testing.

mod history_info;

/// Pre-built test histories for common workflow patterns.
#[cfg(any(feature = "test-utilities", test))]
pub mod canned_histories;

#[cfg(any(feature = "test-utilities", test))]
mod history_builder;

pub use history_info::HistoryInfo;

use crate::{
    Worker, WorkerConfig,
    worker::{
        PollerBehavior, PostActivateHookData,
        client::mocks::{MockManualWorkerClient, mock_manual_worker_client},
    },
};
use futures_util::{FutureExt, Stream, StreamExt};
use parking_lot::Mutex;
use std::{
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
};
use temporalio_common::{
    protos::{
        TaskToken,
        coresdk::workflow_activation::remove_from_cache::EvictionReason,
        temporal::api::{
            common::v1::WorkflowExecution,
            history::v1::History,
            workflowservice::v1::{
                DescribeNamespaceResponse, PollWorkflowTaskQueueResponse,
                RespondWorkflowTaskCompletedResponse, RespondWorkflowTaskFailedResponse,
            },
        },
    },
    worker::WorkerTaskTypes,
};
use tokio::sync::{Mutex as TokioMutex, mpsc, mpsc::UnboundedSender};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::sync::CancellationToken;

#[cfg(any(feature = "test-utilities", test))]
pub use history_builder::{
    DEFAULT_ACTIVITY_TYPE, DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder, default_act_sched,
    default_wes_attribs,
};

/// Contains inputs to a replay worker
pub struct ReplayWorkerInput<I> {
    /// The worker's configuration. Some portions will be overridden to required values once the
    /// worker is instantiated.
    pub config: WorkerConfig,
    history_stream: I,
    /// If specified use this as the basis for the internal mocked client
    pub(crate) client_override: Option<MockManualWorkerClient>,
}

impl<I> ReplayWorkerInput<I>
where
    I: Stream<Item = HistoryForReplay> + Send + 'static,
{
    /// Build a replay worker
    pub fn new(config: WorkerConfig, history_stream: I) -> Self {
        Self {
            config,
            history_stream,
            client_override: None,
        }
    }

    pub(crate) fn into_core_worker(mut self) -> Result<Worker, anyhow::Error> {
        // Offline replay consumes supplied history and does not execute activities. Session
        // options are kept: workflows with session activities only replay on session workers.
        self.config.max_cached_workflows = 1;
        self.config.workflow_task_poller_behavior = Some(PollerBehavior::SimpleMaximum(1));
        self.config.task_types = WorkerTaskTypes::workflow_only();
        self.config.skip_client_worker_set_check = true;
        let historator = Historator::new(self.history_stream);
        let post_activate = historator.get_post_activate_hook();
        let shutdown_tok = historator.get_shutdown_setter();
        // Create a mock client which can be used by a replay worker to serve up canned histories.
        // It returns each entire History in one workflow task, and returns the next one only after
        // the one before it reports back. It does not send a History again after its workflow
        // task fails.
        //
        // When no Histories are left, it ends the worker and returns an empty response.
        let mut client = if let Some(c) = self.client_override {
            c
        } else {
            mock_manual_worker_client()
        };
        // Worker::run validates before polling. Installing this after an optional client override
        // lets a test-provided describe expectation take precedence over the fallback.
        client
            .expect_describe_namespace()
            .times(0..)
            .returning(|| async { Ok(DescribeNamespaceResponse::default()) }.boxed());

        let hist_allow_tx = historator.replay_done_tx.clone();
        let historator = Arc::new(TokioMutex::new(historator));

        // TODO: Should use `new_with_pollers` and avoid re-doing mocking stuff
        client.expect_poll_workflow_task().returning(move |_, _| {
            let historator = historator.clone();
            async move { Ok(historator.lock().await.next_poll_response().await) }.boxed()
        });

        client
            .expect_complete_workflow_task()
            .returning(move |_a, _b| {
                async move { Ok(RespondWorkflowTaskCompletedResponse::default()) }.boxed()
            });
        client
            .expect_fail_workflow_task()
            .returning(move |task, _, _| {
                hist_allow_tx.send(task.task_token).unwrap();
                async move { Ok(RespondWorkflowTaskFailedResponse::default()) }.boxed()
            });
        let mut worker = Worker::new(self.config, None, Arc::new(client), None, None, None)?;
        worker.set_post_activate_hook(post_activate);
        shutdown_tok(worker.shutdown_token());
        Ok(worker)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::{WorkerExt, test_worker_cfg};
    use futures_util::{FutureExt, stream};
    use temporalio_common::protos::{
        coresdk::{
            workflow_activation::workflow_activation_job,
            workflow_commands::{CompleteWorkflowExecution, ScheduleActivity},
            workflow_completion::WorkflowActivationCompletion,
        },
        temporal::api::{
            common::v1::ActivityType,
            enums::v1::EventType,
            history::v1::ActivityTaskScheduledEventAttributes,
            session::v1::{ActivitySessionOptions, activity_session_options},
        },
    };

    #[rstest::rstest]
    #[case::session_worker(true)]
    #[case::non_session_worker(false)]
    #[tokio::test]
    async fn replay_session_activity_requires_session_worker(#[case] session_worker: bool) {
        let mut history = canned_histories::single_activity("activity");
        history.add_workflow_task_completed();
        history.add_workflow_execution_completed();
        let mut client = mock_manual_worker_client();
        if session_worker {
            client.expect_fail_workflow_task().times(0);
        }
        let config = WorkerConfig::builder()
            .namespace("default")
            .task_queue("queue")
            .versioning_strategy(crate::WorkerVersioningStrategy::None {
                build_id: String::new(),
            })
            .task_types(WorkerTaskTypes::all())
            .max_cached_workflows(2_usize)
            .maybe_session_worker_options(session_worker.then(crate::SessionWorkerOptions::default))
            .build()
            .unwrap();
        let mut input = ReplayWorkerInput::new(config, stream::iter([history.into()]));
        input.client_override = Some(client);
        let worker = input.into_core_worker().unwrap();
        let start = worker.poll_workflow_activation().await.unwrap();
        assert!(start.is_replaying);
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                start.run_id,
                vec![
                    ScheduleActivity {
                        seq: 1,
                        activity_id: "activity".to_owned(),
                        activity_type: DEFAULT_ACTIVITY_TYPE.to_owned(),
                        session_options: Some(ActivitySessionOptions {
                            placement: Some(activity_session_options::Placement::WorkflowSession(
                                (),
                            )),
                        }),
                        ..Default::default()
                    }
                    .into(),
                ],
            ))
            .await
            .unwrap();
        if !session_worker {
            let evicted = worker.poll_workflow_activation().await.unwrap();
            assert_eq!(evicted.eviction_reason(), Some(EvictionReason::Fatal));
            assert_matches!(
                &evicted.jobs[0].variant,
                Some(workflow_activation_job::Variant::RemoveFromCache(r))
                    if r.message.contains("session_worker_options is not enabled")
            );
            worker
                .complete_workflow_activation(WorkflowActivationCompletion::empty(evicted.run_id))
                .await
                .unwrap();
            worker.drain_pollers_and_shutdown().await;
            return;
        }
        let resolved = worker.poll_workflow_activation().await.unwrap();
        assert!(matches!(
            resolved.jobs[0].variant,
            Some(workflow_activation_job::Variant::ResolveActivity(_))
        ));
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                resolved.run_id,
                vec![CompleteWorkflowExecution::default().into()],
            ))
            .await
            .unwrap();
        worker.drain_pollers_and_shutdown().await;
    }

    /// Placement is not compared on replay: a workflow that stopped using sessions replays on a
    /// worker without session options, even if its history recorded a session activity.
    #[tokio::test]
    async fn replay_recorded_session_activity_without_session_in_code() {
        let mut history = TestHistoryBuilder::default();
        history.add_by_type(EventType::WorkflowExecutionStarted);
        history.add_full_wf_task();
        let scheduled = history.add(ActivityTaskScheduledEventAttributes {
            activity_id: "activity".to_owned(),
            activity_type: Some(ActivityType {
                name: DEFAULT_ACTIVITY_TYPE.to_owned(),
            }),
            session_options: Some(ActivitySessionOptions {
                placement: Some(activity_session_options::Placement::WorkflowSession(())),
            }),
            ..Default::default()
        });
        let started = history.add_activity_task_started(scheduled);
        history.add_activity_task_completed(scheduled, started, Default::default());
        history.add_full_wf_task();
        history.add_workflow_execution_completed();
        let config = WorkerConfig::builder()
            .namespace("default")
            .task_queue("queue")
            .versioning_strategy(crate::WorkerVersioningStrategy::None {
                build_id: String::new(),
            })
            .task_types(WorkerTaskTypes::all())
            .max_cached_workflows(2_usize)
            .build()
            .unwrap();
        let mut input = ReplayWorkerInput::new(config, stream::iter([history.into()]));
        input.client_override = Some(mock_manual_worker_client());
        let worker = input.into_core_worker().unwrap();
        let start = worker.poll_workflow_activation().await.unwrap();
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                start.run_id,
                vec![
                    ScheduleActivity {
                        seq: 1,
                        activity_id: "activity".to_owned(),
                        activity_type: DEFAULT_ACTIVITY_TYPE.to_owned(),
                        ..Default::default()
                    }
                    .into(),
                ],
            ))
            .await
            .unwrap();
        let resolved = worker.poll_workflow_activation().await.unwrap();
        assert!(matches!(
            resolved.jobs[0].variant,
            Some(workflow_activation_job::Variant::ResolveActivity(_))
        ));
        worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                resolved.run_id,
                vec![CompleteWorkflowExecution::default().into()],
            ))
            .await
            .unwrap();
        worker.drain_pollers_and_shutdown().await;
    }

    #[tokio::test]
    async fn client_override_describe_namespace_precedes_fallback() {
        let mut client = mock_manual_worker_client();
        client
            .expect_describe_namespace()
            .times(1)
            .returning(|| async { Ok(DescribeNamespaceResponse::default()) }.boxed());

        let mut input = ReplayWorkerInput::new(test_worker_cfg().build().unwrap(), stream::empty());
        input.client_override = Some(client);

        input.into_core_worker().unwrap().validate().await.unwrap();
    }

    #[test]
    fn delivers_a_history_only_after_the_one_before_reports_back() {
        // The same History three times, so run ids can't tell the Histories apart.
        let history = HistoryForReplay::from(canned_histories::single_timer("1"));
        let mut historator = Historator::new(stream::iter(vec![history; 3]));
        let closer = CancellationToken::new();
        historator.get_shutdown_setter()(closer.clone());
        let report = historator.replay_done_tx.clone();
        let mut earlier_reports: Vec<TaskToken> = vec![];

        for _ in 0..3 {
            let resp = historator.next_poll_response().now_or_never().unwrap();
            let task_token = TaskToken::from(resp.task_token);
            // Earlier Histories report back again with each activation they complete.
            for earlier in &earlier_reports {
                report.send(earlier.clone()).unwrap();
            }
            assert!(historator.next_poll_response().now_or_never().is_none());
            assert!(!closer.is_cancelled());

            report.send(task_token.clone()).unwrap();
            earlier_reports.push(task_token);
        }
        assert_eq!(
            historator.next_poll_response().now_or_never(),
            Some(Default::default())
        );
        assert!(closer.is_cancelled());
    }
}

/// A history which will be used during replay verification. Since histories do not include the
/// workflow id, it must be manually attached.
#[derive(Debug, Clone)]
pub struct HistoryForReplay {
    hist: History,
    workflow_id: String,
}
impl HistoryForReplay {
    /// Create a new history from replay from something that looks like a history and a workflow id.
    pub fn new(history: impl Into<History>, workflow_id: impl Into<String>) -> Self {
        Self {
            hist: history.into(),
            workflow_id: workflow_id.into(),
        }
    }
}
#[cfg(any(feature = "test-utilities", test))]
impl From<TestHistoryBuilder> for HistoryForReplay {
    fn from(thb: TestHistoryBuilder) -> Self {
        thb.get_full_history_info().unwrap().into()
    }
}
#[cfg(any(feature = "test-utilities", test))]
impl From<HistoryInfo> for HistoryForReplay {
    fn from(histinfo: HistoryInfo) -> Self {
        HistoryForReplay::new(histinfo, "fake".to_owned())
    }
}

/// Allows lang to feed histories into the replayer one at a time. Simply drop the feeder to signal
/// to the worker that you're done and it should initiate shutdown.
pub struct HistoryFeeder {
    tx: mpsc::Sender<HistoryForReplay>,
}
/// The stream half of a [HistoryFeeder]
pub struct HistoryFeederStream {
    rcvr: mpsc::Receiver<HistoryForReplay>,
}

impl HistoryFeeder {
    /// Make a new history feeder, which will store at most `buffer_size` histories before `feed`
    /// blocks.
    ///
    /// Returns a feeder which will be used to feed in histories, and a stream you can pass to
    /// one of the replay worker init functions.
    pub fn new(buffer_size: usize) -> (Self, HistoryFeederStream) {
        let (tx, rcvr) = mpsc::channel(buffer_size);
        (Self { tx }, HistoryFeederStream { rcvr })
    }
    /// Feed a new history into the replayer, blocking if there is not room to accept another
    /// history.
    pub async fn feed(&self, history: HistoryForReplay) -> anyhow::Result<()> {
        self.tx.send(history).await?;
        Ok(())
    }
}

impl Stream for HistoryFeederStream {
    type Item = HistoryForReplay;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rcvr.poll_recv(cx)
    }
}

pub(crate) struct Historator {
    iter: Pin<Box<dyn Stream<Item = HistoryForReplay> + Send>>,
    allow_stream: UnboundedReceiverStream<TaskToken>,
    worker_closer: Arc<OnceLock<CancellationToken>>,
    dat: Arc<Mutex<HistoratorDat>>,
    replay_done_tx: UnboundedSender<TaskToken>,
    /// The task token of the History delivered last. That History's reports carry this token,
    /// which tells them apart from the reports of earlier Histories.
    last_delivered: Option<TaskToken>,
}
impl Historator {
    pub(crate) fn new(histories: impl Stream<Item = HistoryForReplay> + Send + 'static) -> Self {
        let dat = Arc::new(Mutex::new(HistoratorDat::default()));
        let (replay_done_tx, replay_done_rx) = mpsc::unbounded_channel();
        Self {
            iter: Box::pin(histories.fuse()),
            allow_stream: UnboundedReceiverStream::new(replay_done_rx),
            worker_closer: Arc::new(OnceLock::new()),
            dat,
            replay_done_tx,
            last_delivered: None,
        }
    }

    /// Delivers the next History once the one before it has reported back, or ends the worker
    /// when none are left.
    async fn next_poll_response(&mut self) -> PollWorkflowTaskQueueResponse {
        // Earlier Histories can report back again. Only a report from the last one shows Core took
        // it from the poll buffer, and ending the worker before that drops it.
        if let Some(last_delivered) = &self.last_delivered {
            while let Some(report) = self.allow_stream.next().await {
                if report == *last_delivered {
                    break;
                }
            }
        }

        if let Some(history) = self.next().await {
            let hist_info = HistoryInfo::from_owned_history(history.hist).unwrap();
            let execution = WorkflowExecution {
                workflow_id: history.workflow_id,
                run_id: hist_info.orig_run_id().to_string(),
            };
            let mut resp = hist_info.into_poll_wft_response();
            resp.workflow_execution = Some(execution);
            self.last_delivered = Some(resp.task_token.clone().into());
            resp
        } else {
            if let Some(wc) = self.worker_closer.get() {
                wc.cancel();
            }
            Default::default()
        }
    }

    /// Returns the post-activation hook. Its reports tell the poll when Core holds the History it
    /// delivered last.
    pub(crate) fn get_post_activate_hook(
        &self,
    ) -> impl Fn(&Worker, PostActivateHookData) + Send + Sync + use<> {
        let done_tx = self.replay_done_tx.clone();
        move |worker, data| {
            if !data.replaying {
                worker.request_wf_eviction(
                    data.run_id,
                    "Always evict workflows after replay",
                    EvictionReason::LangRequested,
                );
            }
            // Report every completion. A History that fails while replaying, like one with
            // nondeterminism set to fail the Workflow, never completes an activation after replay.
            if let Some(task_token) = data.task_token {
                done_tx.send(task_token.clone()).unwrap();
            }
        }
    }

    pub(crate) fn get_shutdown_setter(&self) -> impl FnOnce(CancellationToken) + 'static {
        let wc = self.worker_closer.clone();
        move |ct| {
            wc.set(ct).expect("Shutdown token must only be set once");
        }
    }
}

impl Stream for Historator {
    type Item = HistoryForReplay;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.iter.poll_next_unpin(cx) {
            Poll::Ready(Some(history)) => {
                history
                    .hist
                    .extract_run_id_from_start()
                    .expect(
                        "Histories provided for replay must contain run ids in their workflow \
                                 execution started events",
                    )
                    .to_string();
                Poll::Ready(Some(history))
            }
            Poll::Ready(None) => {
                self.dat.lock().all_dispatched = true;
                Poll::Ready(None)
            }
            o => o,
        }
    }
}

#[derive(Default)]
struct HistoratorDat {
    all_dispatched: bool,
}
