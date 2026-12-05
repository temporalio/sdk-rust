use crate::{
    MetricsContext, WorkerConfig,
    abstractions::MeteredPermitDealer,
    pollers::{
        ActivityTaskOptions, LongPollBuffer, PollRateLimiter, PollerHeartbeatState,
        StickyPollerShared, StickyTaskPoller, sticky_poller_behavior,
    },
    telemetry::metrics::{activity_poller, activity_sticky_poller},
    worker::{ActivitySlotKind, NamespaceCapabilities, client::WorkerClient},
};
use std::sync::Arc;
use temporalio_common::protos::temporal::api::workflowservice::v1::PollActivityTaskQueueResponse;
use tokio_util::sync::CancellationToken;

/// Session workers split activity pollers evenly. Unlike workflow tasks, most activity work may
/// still arrive on the normal queue, so the workflow-tuned ratio would starve it.
const ACTIVITY_NONSTICKY_TO_STICKY_POLL_RATIO: f32 = 0.5;

#[allow(clippy::too_many_arguments)]
pub(crate) fn make_activity_poller(
    config: &WorkerConfig,
    sticky_queue: Option<&str>,
    client: &Arc<dyn WorkerClient>,
    metrics: &MetricsContext,
    shutdown_token: &CancellationToken,
    act_slots: &MeteredPermitDealer<ActivitySlotKind>,
    heartbeat_state: PollerHeartbeatState,
    sticky_heartbeat_state: PollerHeartbeatState,
    capabilities: Arc<NamespaceCapabilities>,
) -> StickyTaskPoller<PollActivityTaskQueueResponse, ActivitySlotKind> {
    let effective_behavior = crate::worker::resolve_effective_behavior(
        config.activity_task_poller_behavior,
        &capabilities,
    );
    let poller_shared =
        sticky_queue.map(|_| Arc::new(StickyPollerShared::new(act_slots.available_permits())));
    let rate_limiter = config
        .max_worker_activities_per_second
        .map(|rate| Arc::new(PollRateLimiter::new(rate)));
    let act_metrics = metrics.with_new_attrs([activity_poller()]);
    let single_session = config.is_single_session();
    let sticky_poller = sticky_queue.map(|sqn| {
        let sticky_metrics = metrics.with_new_attrs([activity_sticky_poller()]);
        LongPollBuffer::new_activity_task(
            client.clone(),
            config.task_queue.clone(),
            Some(sqn.to_owned()),
            if single_session {
                effective_behavior
            } else {
                sticky_poller_behavior(
                    effective_behavior,
                    ACTIVITY_NONSTICKY_TO_STICKY_POLL_RATIO,
                    true,
                )
            },
            act_slots.clone().into_sticky(),
            shutdown_token.child_token(),
            Some(move |np| sticky_metrics.record_num_pollers(np)),
            ActivityTaskOptions {
                rate_limiter: rate_limiter.clone(),
                // The server keeps a separate rate limit for each queue, set by that queue's polls.
                // This sticky queue is this worker's own, so the task-queue-wide limit only goes
                // on normal polls.
                max_tps: None,
                poller_shared: poller_shared.clone(),
                session_options: config.poll_session_options(),
            },
            sticky_heartbeat_state,
            capabilities.clone(),
        )
    });
    if single_session {
        // A single-session worker polls only its sticky queue.
        let sticky_poller = sticky_poller.expect("single-session workers have a sticky queue");
        return StickyTaskPoller::new(sticky_poller, None);
    }
    let normal_poller = LongPollBuffer::new_activity_task(
        client.clone(),
        config.task_queue.clone(),
        None,
        if sticky_queue.is_some() {
            sticky_poller_behavior(
                effective_behavior,
                ACTIVITY_NONSTICKY_TO_STICKY_POLL_RATIO,
                false,
            )
        } else {
            effective_behavior
        },
        act_slots.clone(),
        shutdown_token.child_token(),
        Some(move |np| act_metrics.record_num_pollers(np)),
        ActivityTaskOptions {
            rate_limiter,
            max_tps: config.max_task_queue_activities_per_second,
            poller_shared,
            session_options: config.poll_session_options(),
        },
        heartbeat_state,
        capabilities,
    );
    StickyTaskPoller::new(normal_poller, sticky_poller)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        abstractions::tests::fixed_size_permit_dealer,
        pollers::Poller,
        test_help::test_worker_cfg,
        worker::{PollerBehavior, client::mocks::mock_manual_worker_client},
    };
    use futures_util::FutureExt;
    use std::{future::pending, time::Duration};
    use tokio::{
        sync::mpsc::unbounded_channel,
        time::{Instant, timeout},
    };

    /// A session worker's normal and sticky activity pollers share its slots and rate limit, and
    /// only normal polls carry the task-queue-wide rate limit.
    #[tokio::test(start_paused = true)]
    async fn session_activity_pollers_share_slots_and_rate_limit() {
        // Records (sticky queue, time, task-queue rate limit) of each poll, and never answers.
        let (tx, mut rx) = unbounded_channel();
        let mut client = mock_manual_worker_client();
        client
            .expect_poll_activity_task()
            .returning(move |_, options| {
                let poll = (
                    options.sticky_queue_name,
                    Instant::now(),
                    options.max_tasks_per_sec,
                );
                tx.send(poll).unwrap();
                pending().boxed()
            });
        let client: Arc<dyn WorkerClient> = Arc::new(client);
        let config = test_worker_cfg()
            .activity_task_poller_behavior(PollerBehavior::SimpleMaximum(10))
            .max_worker_activities_per_second(2.0)
            .max_task_queue_activities_per_second(5.0)
            .build()
            .unwrap();
        // Ten pollers share two slots, so only two polls can start.
        let poller = make_activity_poller(
            &config,
            Some("sticky"),
            &client,
            &MetricsContext::no_op(),
            &CancellationToken::new(),
            &fixed_size_permit_dealer(2),
            PollerHeartbeatState::default(),
            PollerHeartbeatState::default(),
            Arc::new(NamespaceCapabilities::default()),
        );
        tokio::spawn(async move { poller.poll().await });
        let both_polls = async { (rx.recv().await.unwrap(), rx.recv().await.unwrap()) };
        let ((first_queue, first_at, first_tps), (second_queue, second_at, second_tps)) =
            timeout(Duration::from_secs(5), both_polls).await.unwrap();
        // One poll on each queue, spaced by the shared worker rate limit (2/s).
        assert_ne!(first_queue, second_queue);
        assert!(second_at.duration_since(first_at) >= Duration::from_millis(500));
        // Only the normal poll carries the task-queue-wide rate limit.
        assert_eq!(first_tps.is_none(), first_queue.is_some());
        assert_eq!(second_tps.is_none(), second_queue.is_some());
        // Both slots are held by those polls, so no third poll starts.
        assert!(timeout(Duration::from_secs(10), rx.recv()).await.is_err());
    }
}
