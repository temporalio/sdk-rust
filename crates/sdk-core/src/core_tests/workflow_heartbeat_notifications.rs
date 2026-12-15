use crate::{
    Worker,
    internal_flags::CoreInternalFlags,
    replay::TestHistoryBuilder,
    test_help::{
        ResponseType, WorkerExt, WorkerTestHelpers, hist_to_poll_resp, query_ok,
        schedule_local_activity_cmd, test_worker_cfg,
    },
    worker::client::{
        WorkflowTaskCompletion,
        mocks::{DEFAULT_TEST_CAPABILITIES, MockManualWorkerClient},
    },
};
use futures_util::FutureExt;
use prost::Message;
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use temporalio_client::worker::ClientWorkerSet;
use temporalio_common::protos::{
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        workflow_activation::{WorkflowActivation, workflow_activation_job::Variant},
        workflow_commands::{ActivityCancellationType, workflow_command},
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{Payload, WorkflowExecution},
        history::v1::History,
        namespace::v1::{NamespaceInfo, namespace_info::Capabilities},
        nexus::v1::{Request, StartOperationRequest, request, response, start_operation_response},
        nexusservices::workerservice::v1::{ExecuteCommandsRequest, ExecuteCommandsResponse},
        query::v1::WorkflowQuery,
        worker::v1::{
            WorkerCommand, WorkflowHeartbeatNotificationCommand,
            WorkflowHeartbeatNotificationResult, worker_command, worker_command_result,
            workflow_heartbeat_notification_result::Outcome,
        },
        workflowservice::v1::{
            DescribeNamespaceResponse, GetWorkflowExecutionHistoryResponse,
            PollNexusTaskQueueResponse, PollWorkflowTaskQueueResponse,
            RespondWorkflowTaskCompletedResponse,
        },
    },
};
use tokio::sync::{
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    oneshot,
};

const TIMEOUT: Duration = Duration::from_secs(5);

/// A worker whose client answers through channels, so tests can send worker commands over the
/// control queue, observe Workflow Task completions and release history pages.
struct Fixture {
    worker: Worker,
    execution: WorkflowExecution,
    commands: UnboundedSender<PollNexusTaskQueueResponse>,
    command_results: UnboundedReceiver<ExecuteCommandsResponse>,
    completions: UnboundedReceiver<WorkflowTaskCompletion>,
    polls: UnboundedSender<PollWorkflowTaskQueueResponse>,
    /// The Workflow Task returned by the next completion
    replacement: Arc<Mutex<Option<PollWorkflowTaskQueueResponse>>>,
    history_fetches: UnboundedReceiver<(
        Vec<u8>,
        oneshot::Sender<GetWorkflowExecutionHistoryResponse>,
    )>,
}

impl Fixture {
    fn new(first: PollWorkflowTaskQueueResponse) -> Self {
        let execution = first.workflow_execution.clone().unwrap();
        let mut client = MockManualWorkerClient::new();
        let workers = Arc::new(ClientWorkerSet::new());
        client.expect_workers().returning(move || workers.clone());
        client
            .expect_capabilities()
            .returning(|| Some(*DEFAULT_TEST_CAPABILITIES));
        client.expect_is_mock().return_const(false);
        client
            .expect_shutdown_worker()
            .returning(|_, _, _, _| async { Ok(Default::default()) }.boxed());
        client
            .expect_sdk_name_and_version()
            .returning(|| ("test-core".to_owned(), "0.0.0".to_owned()));
        client
            .expect_identity()
            .returning(|| "whn-worker".to_owned());
        client
            .expect_worker_grouping_key()
            .returning(uuid::Uuid::new_v4);
        client
            .expect_worker_instance_key()
            .returning(uuid::Uuid::new_v4);
        client
            .expect_set_heartbeat_client_fields()
            .returning(|_| ());
        client
            .expect_record_worker_heartbeat()
            .returning(|_, _| async { Ok(Default::default()) }.boxed());
        client.expect_describe_namespace().returning(|| {
            async {
                Ok(DescribeNamespaceResponse {
                    namespace_info: Some(NamespaceInfo {
                        capabilities: Some(Capabilities {
                            worker_heartbeats: true,
                            worker_commands: true,
                            ..Default::default()
                        }),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
            }
            .boxed()
        });

        let (history_tx, history_fetches) = unbounded_channel();
        client
            .expect_get_workflow_execution_history()
            .returning(move |_, _, token| {
                let (tx, rx) = oneshot::channel();
                history_tx.send((token, tx)).unwrap();
                async move { Ok(rx.await.unwrap()) }.boxed()
            });

        let (commands, command_rx) = unbounded_channel();
        let command_rx = Arc::new(tokio::sync::Mutex::new(command_rx));
        client
            .expect_poll_nexus_task()
            .returning(move |_, options| {
                assert!(options.worker_commands_queue);
                let rx = command_rx.clone();
                async move { Ok(rx.lock().await.recv().await.unwrap_or_default()) }.boxed()
            });
        let (result_tx, command_results) = unbounded_channel();
        client
            .expect_complete_nexus_task()
            .returning(move |_, response| {
                let Some(response::Variant::StartOperation(start)) = response.variant else {
                    panic!("expected command response");
                };
                let Some(start_operation_response::Variant::SyncSuccess(sync)) = start.variant
                else {
                    panic!("expected sync response");
                };
                let data = sync.payload.unwrap().data;
                result_tx
                    .send(ExecuteCommandsResponse::decode(data.as_slice()).unwrap())
                    .unwrap();
                async { Ok(Default::default()) }.boxed()
            });

        let (complete_tx, completions) = unbounded_channel();
        let replacement = Arc::new(Mutex::new(None));
        let next = replacement.clone();
        client
            .expect_complete_workflow_task()
            .returning(move |request, _| {
                complete_tx.send(request).unwrap();
                let workflow_task = next.lock().unwrap().take();
                async move {
                    Ok(RespondWorkflowTaskCompletedResponse {
                        workflow_task,
                        ..Default::default()
                    })
                }
                .boxed()
            });
        client
            .expect_respond_legacy_query()
            .returning(|_, _| async { Ok(Default::default()) }.boxed());

        let (polls, poll_rx) = unbounded_channel();
        let poll_rx = Arc::new(tokio::sync::Mutex::new(poll_rx));
        client.expect_poll_workflow_task().returning(move |_, _| {
            let rx = poll_rx.clone();
            async move { Ok(rx.lock().await.recv().await.unwrap_or_default()) }.boxed()
        });
        polls.send(first).unwrap();

        let mut config = test_worker_cfg().build().unwrap();
        config.max_cached_workflows = 1;
        config.task_types = temporalio_common::worker::WorkerTaskTypes {
            enable_workflows: true,
            enable_local_activities: true,
            enable_remote_activities: false,
            enable_nexus: false,
        };
        let worker = Worker::new(
            config,
            crate::sticky_q_name_for_worker("whn", 1),
            Arc::new(client),
            None,
            Some(Duration::from_secs(60)),
            None,
        )
        .unwrap();
        Self {
            worker,
            execution,
            commands,
            command_results,
            completions,
            polls,
            replacement,
            history_fetches,
        }
    }

    /// Sends one notification per token in a single worker command task.
    async fn notify(&mut self, tokens: &[Vec<u8>]) -> Vec<WorkflowHeartbeatNotificationResult> {
        let commands = tokens
            .iter()
            .map(|token| WorkerCommand {
                r#type: Some(worker_command::Type::WorkflowHeartbeatNotification(
                    WorkflowHeartbeatNotificationCommand {
                        task_token: token.clone(),
                        execution: Some(self.execution.clone()),
                    },
                )),
            })
            .collect();
        self.commands
            .send(PollNexusTaskQueueResponse {
                task_token: vec![99],
                request: Some(Request {
                    variant: Some(request::Variant::StartOperation(StartOperationRequest {
                        payload: Some(Payload {
                            data: ExecuteCommandsRequest { commands }.encode_to_vec(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap();
        let response = tokio::time::timeout(TIMEOUT, self.command_results.recv())
            .await
            .unwrap()
            .unwrap();
        response
            .results
            .into_iter()
            .map(|result| match result.r#type.unwrap() {
                worker_command_result::Type::WorkflowHeartbeatNotification(result) => result,
                other => panic!("unexpected result: {other:?}"),
            })
            .collect()
    }

    async fn poll_activation(&self) -> WorkflowActivation {
        tokio::time::timeout(TIMEOUT, self.worker.poll_workflow_activation())
            .await
            .unwrap()
            .unwrap()
    }

    async fn complete(
        &self,
        activation: &WorkflowActivation,
        commands: Vec<workflow_command::Variant>,
    ) {
        self.worker
            .complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
                activation.run_id.clone(),
                commands,
            ))
            .await
            .unwrap();
    }

    /// Waits for a completion that Core reports without lang having to complete an activation.
    async fn heartbeat_completion(&mut self) -> WorkflowTaskCompletion {
        tokio::time::timeout(TIMEOUT, async {
            tokio::select! {
                request = self.completions.recv() => request.unwrap(),
                activation = self.worker.poll_workflow_activation() => {
                    panic!("unexpected activation: {activation:?}")
                }
            }
        })
        .await
        .unwrap()
    }

    async fn finish_local_activity(&self, task_token: Vec<u8>) {
        self.worker
            .complete_activity_task(ActivityTaskCompletion {
                task_token,
                result: Some(ActivityExecutionResult::ok(vec![1].into())),
            })
            .await
            .unwrap();
    }
}

fn accepted() -> WorkflowHeartbeatNotificationResult {
    WorkflowHeartbeatNotificationResult {
        outcome: Outcome::Accepted.into(),
        current_task_token: vec![],
    }
}

fn mismatch(current_task_token: Vec<u8>) -> WorkflowHeartbeatNotificationResult {
    WorkflowHeartbeatNotificationResult {
        outcome: Outcome::TaskTokenMismatch.into(),
        current_task_token,
    }
}

fn history(wft_timeout: Duration) -> (TestHistoryBuilder, PollWorkflowTaskQueueResponse) {
    let mut history = TestHistoryBuilder::default();
    history.add_wfe_started_with_wft_timeout(wft_timeout);
    history.add_workflow_task_scheduled_and_started();
    let mut first = hist_to_poll_resp(&history, "whn", ResponseType::AllHistory).resp;
    first.task_token = vec![1];
    (history, first)
}

fn next_task(
    history: &TestHistoryBuilder,
    task_num: usize,
    token: u8,
) -> PollWorkflowTaskQueueResponse {
    let mut task = hist_to_poll_resp(history, "whn", ResponseType::ToTaskNum(task_num)).resp;
    task.task_token = vec![token];
    task
}

fn local_activity() -> workflow_command::Variant {
    schedule_local_activity_cmd(
        1,
        "1",
        ActivityCancellationType::TryCancel,
        Duration::from_secs(120),
    )
}

#[tokio::test]
async fn notification_heartbeats_task_and_delivers_signal_while_local_activity_runs() {
    let (mut history, first) = history(Duration::from_secs(60));
    let mut fixture = Fixture::new(first);
    let activation = fixture.poll_activation().await;
    fixture.complete(&activation, vec![local_activity()]).await;
    let activity = fixture.worker.poll_activity_task().await.unwrap();

    history.add_workflow_task_completed();
    history.add_we_signaled("interrupt", vec![]);
    history.add_workflow_task_scheduled_and_started();
    *fixture.replacement.lock().unwrap() = Some(next_task(&history, 2, 2));
    assert_eq!(
        fixture.notify(&[vec![1], vec![1], vec![8]]).await,
        [accepted(), accepted(), mismatch(vec![1])]
    );
    // The repeated notification must not produce a second heartbeat for the same task.
    let request = fixture.heartbeat_completion().await;
    assert_eq!(request.task_token, vec![1].into());
    assert!(request.force_create_new_workflow_task);
    assert!(request.notification_triggered_heartbeat);
    let signal = fixture.poll_activation().await;
    assert!(signal.jobs.iter().any(|job| matches!(
        &job.variant,
        Some(Variant::SignalWorkflow(signal)) if signal.signal_name == "interrupt"
    )));
    assert_eq!(fixture.notify(&[vec![1]]).await, [mismatch(vec![2])]);

    // Lang holds the signal activation, so its completion carries the heartbeat.
    assert_eq!(fixture.notify(&[vec![2]]).await, [accepted()]);
    fixture.complete(&signal, vec![]).await;
    let request = fixture.completions.recv().await.unwrap();
    assert_eq!(request.task_token, vec![2].into());
    assert!(request.force_create_new_workflow_task);
    assert!(request.notification_triggered_heartbeat);
    assert!(request.commands.is_empty());

    history.add_workflow_task_completed();
    history.add_workflow_task_scheduled_and_started();
    fixture.polls.send(next_task(&history, 3, 3)).unwrap();
    fixture.finish_local_activity(activity.task_token).await;
    let resolved = fixture.poll_activation().await;
    fixture.worker.complete_execution(&resolved.run_id).await;
    let request = fixture.completions.recv().await.unwrap();
    assert!(!request.force_create_new_workflow_task);
    assert!(!request.notification_triggered_heartbeat);
    fixture.worker.drain_pollers_and_shutdown().await;
}

#[derive(Clone, Copy, PartialEq)]
enum AfterNotification {
    CompleteWorkflow,
    ScheduleLocalActivity,
    ScheduleLocalActivityThenAnswerQuery,
}

/// A notification can arrive before the task has a local activity to wait on. The task then
/// completes normally, or heartbeats once lang schedules one. A completion that answers a query is
/// not reported as notification triggered.
#[rstest::rstest]
#[case::complete_workflow(AfterNotification::CompleteWorkflow)]
#[case::schedule_local_activity(AfterNotification::ScheduleLocalActivity)]
#[case::answer_query(AfterNotification::ScheduleLocalActivityThenAnswerQuery)]
#[tokio::test]
async fn notification_before_local_activity_is_scheduled(#[case] next: AfterNotification) {
    let (_, mut first) = history(Duration::from_secs(60));
    let answers_query = next == AfterNotification::ScheduleLocalActivityThenAnswerQuery;
    if answers_query {
        first.queries.insert(
            "query".to_owned(),
            WorkflowQuery {
                query_type: "state".to_owned(),
                ..Default::default()
            },
        );
    }
    let mut fixture = Fixture::new(first);
    let activation = fixture.poll_activation().await;
    assert_eq!(fixture.notify(&[vec![1]]).await, [accepted()]);
    let schedules_la = next != AfterNotification::CompleteWorkflow;
    let commands = if schedules_la {
        vec![local_activity()]
    } else {
        vec![workflow_command::Variant::CompleteWorkflowExecution(
            Default::default(),
        )]
    };
    fixture.complete(&activation, commands).await;
    if answers_query {
        let query = fixture.poll_activation().await;
        assert!(matches!(
            query.jobs.as_slice(),
            [job] if matches!(job.variant, Some(Variant::QueryWorkflow(_)))
        ));
        fixture
            .complete(&query, vec![query_ok("query", "state")])
            .await;
    }

    let request = tokio::time::timeout(TIMEOUT, fixture.completions.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(request.force_create_new_workflow_task, schedules_la);
    assert_eq!(
        request.notification_triggered_heartbeat,
        next == AfterNotification::ScheduleLocalActivity
    );
    assert_eq!(request.query_responses.len(), usize::from(answers_query));
    if schedules_la {
        let activity = fixture.worker.poll_activity_task().await.unwrap();
        fixture.finish_local_activity(activity.task_token).await;
    }
    fixture.worker.drain_pollers_and_shutdown().await;
}

/// The heartbeat request belongs to the notified task. Its replacement falls back to the timed
/// heartbeat at its own deadline.
#[tokio::test]
async fn replacement_after_notification_heartbeat_waits_for_its_own_deadline() {
    let (mut history, first) = history(Duration::from_secs(1));
    let mut fixture = Fixture::new(first);
    let activation = fixture.poll_activation().await;
    fixture.complete(&activation, vec![local_activity()]).await;
    history.add_workflow_task_completed();
    history.add_workflow_task_scheduled_and_started();
    *fixture.replacement.lock().unwrap() = Some(next_task(&history, 2, 2));

    assert_eq!(fixture.notify(&[vec![1]]).await, [accepted()]);
    let notified = fixture.heartbeat_completion().await;
    let notified_at = Instant::now();
    assert_eq!(notified.task_token, vec![1].into());
    assert!(notified.notification_triggered_heartbeat);

    let timed = fixture.heartbeat_completion().await;
    assert!(notified_at.elapsed() >= Duration::from_millis(100));
    assert_eq!(timed.task_token, vec![2].into());
    assert!(timed.force_create_new_workflow_task);
    assert!(!timed.notification_triggered_heartbeat);

    let activity = fixture.worker.poll_activity_task().await.unwrap();
    fixture.finish_local_activity(activity.task_token).await;
    fixture.worker.drain_pollers_and_shutdown().await;
}

/// A notification accepted while a cache-miss task replays must not report that task until replay
/// reaches live execution with a local activity running.
#[rstest::rstest]
#[case::chunked(false)]
#[case::unchunked(true)]
#[tokio::test]
async fn notification_during_replay_waits_for_running_local_activity(#[case] unchunked: bool) {
    let (mut history, _) = history(Duration::from_secs(60));
    history.add_workflow_task_completed();
    if unchunked {
        history.set_flags_first_wft(&[CoreInternalFlags::DisableWorkflowTaskChunking], &[]);
    }
    history.add_we_signaled("replayed", vec![]);
    history.add_full_wf_task();
    history.add_we_signaled("live", vec![]);
    history.add_workflow_task_scheduled_and_started();
    let mut first = hist_to_poll_resp(&history, "whn", ResponseType::AllHistory).resp;
    first.task_token = vec![1];
    let rest = first.history.as_mut().unwrap().events.split_off(4);
    first.next_page_token = vec![1];
    let mut fixture = Fixture::new(first);

    let initialize = {
        let activation = fixture.worker.poll_workflow_activation();
        tokio::pin!(activation);
        let (page_token, release_page) = tokio::select! {
            activation = &mut activation => {
                panic!("replay began before history was fetched: {activation:?}");
            }
            fetch = fixture.history_fetches.recv() => fetch.unwrap(),
        };
        assert_eq!(page_token, vec![1]);
        release_page
            .send(GetWorkflowExecutionHistoryResponse {
                history: Some(History { events: rest }),
                ..Default::default()
            })
            .unwrap();
        activation.await.unwrap()
    };
    assert!(initialize.is_replaying);
    assert_eq!(fixture.notify(&[vec![1]]).await, [accepted()]);
    fixture.complete(&initialize, vec![local_activity()]).await;

    let mut signals = vec![];
    let activity = loop {
        let activation = tokio::select! {
            biased;
            request = fixture.completions.recv() => {
                panic!("heartbeat reported before replay finished: {request:?}");
            }
            activation = fixture.worker.poll_workflow_activation() => activation.unwrap(),
        };
        for job in &activation.jobs {
            let Some(Variant::SignalWorkflow(signal)) = &job.variant else {
                panic!("unexpected replay job: {job:?}");
            };
            signals.push(signal.signal_name.clone());
        }
        if !activation.is_replaying {
            assert_eq!(signals, ["replayed", "live"]);
            let activity = fixture.worker.poll_activity_task().await.unwrap();
            fixture.complete(&activation, vec![]).await;
            break activity;
        }
        fixture.complete(&activation, vec![]).await;
    };
    let request = fixture.completions.recv().await.unwrap();
    assert_eq!(request.task_token, vec![1].into());
    assert!(request.force_create_new_workflow_task);
    assert!(request.notification_triggered_heartbeat);

    fixture.finish_local_activity(activity.task_token).await;
    fixture.worker.drain_pollers_and_shutdown().await;
}

#[tokio::test]
async fn legacy_query_task_rejects_notification() {
    let (_, mut first) = history(Duration::from_secs(60));
    first.query = Some(WorkflowQuery {
        query_type: "state".to_owned(),
        ..Default::default()
    });
    first.started_event_id = 0;
    let mut fixture = Fixture::new(first);
    let mut activation = fixture.poll_activation().await;
    assert_eq!(fixture.notify(&[vec![1]]).await, [mismatch(vec![])]);
    if !activation
        .jobs
        .iter()
        .any(|job| matches!(job.variant, Some(Variant::QueryWorkflow(_))))
    {
        fixture.complete(&activation, vec![]).await;
        activation = fixture.poll_activation().await;
    }
    let query_id = activation
        .jobs
        .iter()
        .find_map(|job| match &job.variant {
            Some(Variant::QueryWorkflow(query)) => Some(query.query_id.clone()),
            _ => None,
        })
        .unwrap();
    fixture
        .complete(&activation, vec![query_ok(query_id, "state")])
        .await;
    assert!(fixture.completions.try_recv().is_err());
    fixture.worker.drain_pollers_and_shutdown().await;
}
