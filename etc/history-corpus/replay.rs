use anyhow::anyhow;
use futures::{FutureExt, future::BoxFuture};
use std::{
    env, fs,
    path::PathBuf,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering, Ordering::Relaxed},
    },
    time::Duration,
};
use temporalio_client::WorkflowHistory;
use temporalio_common::{
    UntypedActivity, UntypedWorkflow,
    data_converters::{
        DataConverter, DefaultFailureConverter, DefaultPayloadCodec, FailureConverter, MultiArgs2,
        PayloadCodec, PayloadConversionError, PayloadConverter, RawValue, SerializationContext,
        SerializationContextData, TemporalDeserializable, TemporalSerializable,
    },
    error::{IncomingError, OutgoingError},
    protos::{
        coresdk::{nexus::NexusOperationResult, workflow_activation::WorkflowActivation},
        temporal::api::{
            common::v1::{Payload, RetryPolicy},
            failure::v1::{Failure, failure::FailureInfo},
        },
    },
    search_attributes::{SearchAttributeKey, SearchAttributes},
};
use temporalio_macros::{activities, workflow, workflow_methods};
use temporalio_sdk::{
    ActivityCancellationType, ActivityExecutionError, ActivityOptions, ApplicationFailure,
    CancelExternalWorkflowError, CancellableFuture, ChildWorkflowCancellationType,
    ChildWorkflowExecutionError, ChildWorkflowOptions, ChildWorkflowStartError,
    ContinueAsNewOptions, EventGroup, LocalActivityOptions, MemoValue, NexusOperationOptions,
    ParentClosePolicy, RetryState, SyncWorkflowContext, TimeoutType, TimerOptions, TimerResult,
    WorkflowCancellationToken, WorkflowContext, WorkflowContextView, WorkflowResult,
    WorkflowSignalError, WorkflowTermination,
    activities::{ActivityContext, ActivityError},
    interceptors::WorkerInterceptor,
    workflow_interceptors::{
        CancellableWorkflowOutboundFuture, ExecuteWorkflowInput, ExecuteWorkflowResult,
        HandleSignalInput, HandleSignalResult, HandleUpdateInput, HandleUpdateResult,
        InitializeWorkflowInput, InitializeWorkflowOutput, ScheduleActivityInput,
        ScheduleActivityResult, ScheduleLocalActivityInput, StartChildWorkflowInput,
        StartChildWorkflowResult, StartTimerInput, WorkflowCancellationHandle, WorkflowInterceptor,
        WorkflowInterceptorConstructor, WorkflowInterceptorContext, WorkflowInterceptorFuture,
        WorkflowNext, WorkflowOutboundValue,
    },
    workflow_replayer::{WorkflowReplayer, WorkflowReplayerOptions},
};
use temporalio_sdk_core::{prost_dur, replay::DEFAULT_WORKFLOW_TYPE};
use tokio::{
    join,
    sync::{Barrier, Notify, Semaphore},
};
use tokio_util::sync::CancellationToken;

// HISTORY_WORKFLOWS

fn factory_replayer_say_hello() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SayHelloWorkflow>()?
        .build())
}

fn factory_continue_as_new_clear_search() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ClearSearchAttrsOnContinueAsNewWf>()?
        .build())
}

fn factory_local_activity_summary() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActivityWithSummaryWf>()?
        .build())
}

fn factory_activity_panic_retry() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityPanicRetryWorkflow>()?
        .build())
}

fn factory_child_untyped() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UntypedHappyParent>()?
        .register_workflow::<ChildWf>()?
        .build())
}

fn factory_child_start_serialization() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ChildStartSerializationFailParent>()?
        .register_workflow::<UnserializableStartInputChild>()?
        .build())
}

fn factory_child_signal_serialization() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ChildSignalSerializationFailParent>()?
        .register_workflow::<UnserializableSignalChild>()?
        .build())
}

fn factory_signal_with_start_headers() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SignalWithCreateWfReceiver>()?
        .register_workflow_interceptors(vec![WorkflowInterceptorConstructor::new(|_| {
            SignalHeaderWorkflowInterceptor
        })])
        .build())
}

fn factory_tracked_converter() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<DataConverterTestWorkflow>()?
        .build())
}

fn factory_tracked_xor_converter() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<DataConverterTestWorkflow>()?
        .data_converter(original_xor_converter(true))
        .build())
}

fn original_xor_converter(gate: bool) -> DataConverter {
    DataConverter::new(
        PayloadConverter::default(),
        DefaultFailureConverter::default(),
        Arc::new(XorCodec::new_with_metadata_gate(0x42, gate)),
    )
}

fn factory_describe_xor_converter() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<DescribeDataConverterWorkflow>()?
        .data_converter(original_xor_converter(true))
        .build())
}

fn factory_describe_ungated_xor_converter() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<DescribeDataConverterWorkflow>()?
        .data_converter(original_xor_converter(false))
        .build())
}

fn factory_cancellation_xor_converter() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancellationDetailsWorkflow>()?
        .data_converter(original_xor_converter(true))
        .build())
}

fn factory_heartbeat_xor_converter() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<HeartbeatDetailsWorkflow>()?
        .data_converter(original_xor_converter(true))
        .build())
}

fn original_failure_converter() -> DataConverter {
    DataConverter::new(
        PayloadConverter::default(),
        FailingFailureConverter,
        DefaultPayloadCodec,
    )
}

fn factory_failure_converter_workflow() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<WorkflowFailureFallbackWorkflow>()?
        .data_converter(original_failure_converter())
        .build())
}

fn factory_failure_converter_activity() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityPanicFallbackWorkflow>()?
        .data_converter(original_failure_converter())
        .build())
}

fn factory_failure_converter_handlers() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<QueryUpdateFailureFallbackWorkflow>()?
        .data_converter(original_failure_converter())
        .build())
}

fn factory_activity_deployment_stamp() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityHasDeploymentStampWf>()?
        .build())
}

fn factory_failed_cancellation_details() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<FailedCancellationDetailsWf>()?
        .build())
}

fn factory_cancellation_operations() -> anyhow::Result<WorkflowReplayerOptions> {
    let started = Arc::new(Semaphore::new(0));
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancellationPropagationParent>()?
        .register_workflow_with_factory::<CancellationPropagationChild, _>(move || {
            CancellationPropagationChild {
                started: started.clone(),
            }
        })?
        .build())
}

fn factory_no_runtime_heartbeat() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<NoRuntimeHeartbeatWf>()?
        .build())
}

fn factory_skip_worker_set_check() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SkipClientWorkerSetCheckWf>()?
        .build())
}

fn factory_heartbeat_sticky_miss() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<StickyCacheMissWf>()?
        .build())
}

fn factory_heartbeat_multiple_workers() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<MultiWorkersWf>()?
        .build())
}

fn factory_signal_serialization_failure() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SignalSerializationFailure>()?
        .build())
}

fn factory_activity_interceptor_error() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityFailureWorkflow>()?
        .build())
}

fn factory_activity_interceptor_panic() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityPanicWorkflow>()?
        .build())
}

fn factory_missing_activity() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<MissingActivityWorkflow>()?
        .build())
}

fn factory_non_retryable_activity() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<NonRetryableActivityFailureWorkflow>()?
        .build())
}

fn factory_abandon_before_start() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneActivityAbandonCancelledBeforeStarted>()?
        .build())
}

fn factory_abandon_after_complete() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneActivityAbandonCancelledAfterComplete>()?
        .build())
}

fn factory_graceful_activity_shutdown() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<GracefulShutdownWorkflow>()?
        .build())
}

fn factory_activity_local_timeout() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityLocalTimeoutWorkflow>()?
        .build())
}

fn factory_simple_plugin() -> anyhow::Result<WorkflowReplayerOptions> {
    let data_converter = DataConverter::new(
        PayloadConverter::default(),
        DefaultFailureConverter::default(),
        CountingPayloadCodec {
            encode_calls: Arc::new(AtomicUsize::new(0)),
            decode_calls: Arc::new(AtomicUsize::new(0)),
        },
    );
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SimplePluginWorkflow>()?
        .data_converter(data_converter)
        .worker_interceptor(CountingWorkerInterceptor {
            calls: Arc::new(AtomicUsize::new(0)),
        })
        .build())
}

fn factory_idle_activity_metric() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneActivity>()?
        .build())
}

fn factory_update_rejection() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UpdateRejectionSdkWf>()?
        .build())
}

fn factory_update_failure() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UpdateFailSdkWf>()?
        .build())
}

fn factory_unknown_update() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UnknownUpdateRejectedSdkWf>()?
        .build())
}

fn factory_update_timer_sequence() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UpdateTimerSequenceWf>()?
        .build())
}

fn factory_update_local_activities() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UpdateWithLocalActsWf>()?
        .build())
}

fn factory_activity_metrics() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityMetricsWf>()?
        .build())
}

fn factory_nexus_metrics() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<NexusMetricsWf>()?
        .detect_nondeterministic_futures(false)
        .build())
}

fn factory_evict_on_complete_metric() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<EvictOnCompleteWf>()?
        .build())
}

fn factory_custom_slot_metric() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CustomSlotSupplierWf>()?
        .build())
}

fn factory_sticky_label_metric() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<StickyQueueLabelStrategyWf>()?
        .build())
}

fn factory_resource_tuner_metric() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ResourceBasedTunerMetricsWf>()?
        .build())
}

fn factory_abandoned_child_resolves() -> anyhow::Result<WorkflowReplayerOptions> {
    let ready = Arc::new(Notify::new());
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<AbandonedChildResolvesPostCancelParent, _>(move || {
            AbandonedChildResolvesPostCancelParent {
                ready: ready.clone(),
            }
        })?
        .register_workflow::<AbandonedChildResolvesPostCancelChild>()?
        .build())
}

fn factory_child_cancel_reason() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelledChildGetsReasonParent>()?
        .register_workflow::<CancelledChildGetsReasonChild>()?
        .build())
}

fn factory_child_cancel_runtime_shape() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<RuntimeParentCancelsChildWf>()?
        .register_workflow::<GrandchildCancelled>()?
        .build())
}

fn factory_grandchild_cancellation() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<GrandchildCancellationWf>()?
        .register_workflow::<PropagatesChildCancellationWf>()?
        .register_workflow::<GrandchildCancelled>()?
        .build())
}

fn factory_reset_workflow() -> anyhow::Result<WorkflowReplayerOptions> {
    let notify = Arc::new(Notify::new());
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<ResetMeWf, _>(move || ResetMeWf {
            notify: notify.clone(),
            post_reset_received: false,
        })?
        .build())
}

fn factory_patch_marker_overflow() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ManyPatchesInOneWftWf>()?
        .build())
}

fn factory_cancel_child_before_started() -> anyhow::Result<WorkflowReplayerOptions> {
    let barr = Arc::new(Notify::new());
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<CancelChildBeforeStartedParent, _>(move || {
            CancelChildBeforeStartedParent { barr: barr.clone() }
        })?
        .register_workflow::<AbandonedChildBugReproChild>()?
        .build())
}

fn factory_cancel_child_result_future() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelResultFutureParent>()?
        .register_workflow::<CancelledChildGetsReasonChild>()?
        .build())
}

fn factory_external_then_child_cancel() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelExternalThenChildParent>()?
        .register_workflow::<CancelledChildGetsReasonChild>()?
        .register_workflow::<CancelExternalTarget>()?
        .build())
}

fn factory_event_group_persistence() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityEventGroupPersistsWf>()?
        .build())
}

fn factory_nexus_cancel_before_start() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<NexusCancelBeforeStartWf>()?
        .build())
}

fn factory_nexus_shutdown() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<NexusMustCompleteTaskWf>()?
        .build())
}

fn factory_resource_pollers() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ResourceBasedNonStickyWf>()?
        .build())
}

fn factory_completion_pagination() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<PaginatedCompletionWf>()?
        .build())
}

fn factory_oversize_activity_result() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<OversizeActResultWf, _>(|| OversizeActResultWf)?
        .build())
}

fn factory_oversize_activity_heartbeat() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<OversizeHbWf, _>(|| OversizeHbWf)?
        .build())
}

fn factory_warn_band_payload() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<WarnBandWf, _>(|| WarnBandWf)?
        .build())
}

fn factory_disabled_payload_limit() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow_with_factory::<DisabledOversizeWf, _>(|| DisabledOversizeWf)?
        .build())
}

fn factory_custom_slot_activity_workflow() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SlotSupplierWorkflow>()?
        .build())
}

fn factory_update_validator_panic() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<TaskFailureDuringValidationWf>()?
        .build())
}

fn factory_update_worker_restart() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<WorkerRestartedInMiddleOfUpdateWf>()?
        .build())
}

fn factory_update_activity_mismatch() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UpdateLostOnActivityMismatchWf>()?
        .build())
}

fn factory_update_with_start() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UpdateWithStartWf>()?
        .build())
}

fn factory_workflow_interceptor_order() -> anyhow::Result<WorkflowReplayerOptions> {
    let records = Arc::new(Mutex::new(Vec::new()));
    let outer_records = records.clone();
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InboundInterceptorOrderWorkflow>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(move |_| {
            RecordingWorkflowInterceptor {
                name: "outer",
                records: outer_records.clone(),
            }
        }))
        .workflow_interceptor(WorkflowInterceptorConstructor::new(move |_| {
            RecordingWorkflowInterceptor {
                name: "inner",
                records: records.clone(),
            }
        }))
        .build())
}

fn factory_workflow_init_interceptor() -> anyhow::Result<WorkflowReplayerOptions> {
    let received_input = Arc::new(AtomicUsize::new(0));
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InitInputInterceptorWorkflow>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(move |_| {
            InitInputMutationInterceptor {
                received_input: received_input.clone(),
            }
        }))
        .build())
}

fn factory_workflow_interceptor_timer() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ConstructionWakeWorkflow>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(|_| {
            SdkTimerBeforeNextInterceptor
        }))
        .build())
}

fn factory_workflow_handler_progress() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<AllHandlersFinishedWorkflow>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(|_| {
            PostHandlerTimerInterceptor
        }))
        .build())
}

fn factory_inbound_context_outbound() -> anyhow::Result<WorkflowReplayerOptions> {
    let events = Arc::new(Mutex::new(Vec::new()));
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InboundContextOutboundWorkflow>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(move |_| {
            InboundContextOutboundInterceptor {
                events: events.clone(),
            }
        }))
        .build())
}

fn factory_outbound_activity_interceptor() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OutboundActivityInterceptorWorkflow>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(|_| {
            OutboundActivityInterceptor
        }))
        .build())
}

fn factory_outbound_child_interceptor() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OutboundChildInterceptorParent>()?
        .register_workflow::<OutboundChildInterceptorChild>()?
        .workflow_interceptor(WorkflowInterceptorConstructor::new(|_| {
            OutboundChildInterceptor
        }))
        .build())
}

fn factory_la_cancel_immediate() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelImmediate>()?
        .build())
}

fn factory_la_cancel_after_start() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelAfterActStartsWf>()?
        .build())
}

fn factory_la_close_timeout() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<XToCloseTimeoutWf>()?
        .build())
}

fn factory_la_concurrent_backoff() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<TimerBackoffConcurrentWf>()?
        .build())
}

fn factory_la_timer_cancellation() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ReproNondeterminismWithTimerBugWf>()?
        .build())
}

fn factory_la_heartbeat_wakeup() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActivityWithHeartbeatOnlyCausesOneWakeupWf>()?
        .build())
}

fn factory_la_schedule_timeout_backoff() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ScheduleToCloseTimeoutAcrossTimerBackoff>()?
        .build())
}

fn factory_la_resolution_cancel_order() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LaResolveSameTimeAsOtherCancelWf>()?
        .build())
}

fn factory_la_heartbeat_updates() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LongLocalActivityWithUpdateWf>()?
        .build())
}

fn factory_la_incremental_resolutions() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<IncrementalLocalActivityResolutionWf>()?
        .build())
}

fn factory_la_heartbeat_activation_boundary() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<HeartbeatTimeoutOverlapWf>()?
        .build())
}

fn factory_la_out_of_order_markers() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OutOfOrderMarkerWorkflow>()?
        .build())
}

fn replay_factory(id: &str) -> anyhow::Result<WorkflowReplayer> {
    let options = match id {
        // HISTORY_FACTORY_BINDINGS
        _ => anyhow::bail!("Unknown history replay factory: {id}"),
    };
    Ok(WorkflowReplayer::new(options)?)
}

#[tokio::test]
async fn replay_history_corpus() {
    let paths: Vec<PathBuf> =
        serde_json::from_slice(&fs::read(env::var("TEMPORAL_HISTORY_CASE_LIST").unwrap()).unwrap())
            .unwrap();
    let mut results = Vec::new();
    for path in paths {
        let result: anyhow::Result<()> = async {
            let manifest: serde_json::Value =
                serde_json::from_slice(&fs::read(path.join("manifest.json"))?)?;
            let factory = manifest["replay_factory"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("Missing replay factory"))?;
            let history = WorkflowHistory::from_json(&fs::read(path.join("history.json"))?)?;
            replay_factory(factory)?.replay_workflow(history).await?;
            Ok(())
        }
        .await;
        results.push(serde_json::json!({
            "case": path,
            "passed": result.is_ok(),
            "error": result.err().map(|error| format!("{error:#}")),
        }));
    }
    fs::write(
        env::var("TEMPORAL_HISTORY_REPLAY_RESULTS").unwrap(),
        serde_json::to_vec_pretty(&results).unwrap(),
    )
    .unwrap();
    assert!(
        results.iter().all(|result| result["passed"] == true),
        "History replay failed: {results:#?}"
    );
}

fn factory_timers_single() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<TimerWf>()?
        .build())
}

fn factory_timers_parallel() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ParallelTimerWf>()?
        .build())
}

fn factory_activities_typed() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneActivityWorkflow>()?
        .build())
}

fn factory_activities_untyped() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<UntypedActivityWorkflow>()?
        .build())
}

fn factory_local_activity_echo() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneLocalActivityWf>()?
        .build())
}

fn factory_local_activity_long_timer() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActThenTimerThenWait>()?
        .build())
}

fn factory_local_activity_fanout() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActFanoutWf>()?
        .build())
}

fn factory_local_activity_retry_backoff() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActRetryTimerBackoff>()?
        .build())
}

fn factory_continue_as_new_chain() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ContinueAsNewWf>()?
        .build())
}

fn factory_continue_as_new_random() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ContinueAsNewRandomWf>()?
        .build())
}

fn factory_child_happy() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<HappyParent>()?
        .register_workflow::<ChildWf>()?
        .build())
}

fn factory_activities_multi_argument() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<MultiArgActivityWorkflow>()?
        .build())
}

fn factory_local_activity_concurrent_timer() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActConcurrentWithTimerWf>()?
        .build())
}

fn factory_local_activity_timer_before_result() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<LocalActThenTimerThenWaitResult>()?
        .build())
}

fn factory_patches_markers() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ChangesWf>()?
        .build())
}

fn factory_client_typed_signal() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_typed_update() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_typed_query() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_update_validation() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_async_signal() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_fallible_query() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_untyped_interaction() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_client_typed_interaction() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<InteractionWorkflow>()?
        .build())
}

fn factory_signals_missing() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SignalSender>()?
        .register_workflow::<SignalReceiver>()?
        .build())
}

fn factory_signals_external() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SignalSender>()?
        .register_workflow::<SignalReceiver>()?
        .build())
}

fn factory_signals_child() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SignalsChild>()?
        .register_workflow::<ChildSignalReceiver>()?
        .build())
}

fn factory_signals_cross_type() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CrossTypeSignalSender>()?
        .register_workflow::<CrossTypeSignalReceiver>()?
        .build())
}

fn factory_properties_memo() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<MemoUpserter>()?
        .build())
}

fn factory_search_attributes_upsert() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SearchAttrUpdater>()?
        .build())
}

fn factory_activities_inbound_order() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneActivityWorkflow>()?
        .build())
}

fn factory_activities_local_inbound() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneLocalActivityWorkflow>()?
        .build())
}

fn factory_activities_inbound_mutation() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OneActivityWorkflow>()?
        .build())
}

fn factory_client_static_metadata() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ImmediatelyCompletingWf>()?
        .build())
}

fn factory_client_visibility_instances() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<EmptyWorkflow>()?
        .build())
}

fn factory_nexus_basic_outcomes() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<NexusBasicWf>()?
        .build())
}

fn factory_converters_multi_payload_input() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<MultiArgs2Workflow>()?
        .build())
}

fn factory_converters_binary_null() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<BinaryNullWorkflow>()?
        .build())
}

fn factory_activities_async_completion() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(original_async_activity_completions::replay_options()?)
}

fn factory_timers_non_sticky() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<TimerWf>()?
        .build())
}

fn factory_determinism_random_streams() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<RandomReplayWf>()?
        .build())
}

fn factory_workflows_parallel_roots() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ParallelWorkflowsWf>()?
        .build())
}

fn factory_workflows_small_cache() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<SlowCompletesWf>()?
        .build())
}

fn factory_cancel_external() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelSender>()?
        .register_workflow::<CancelReceiver>()?
        .build())
}

fn factory_cancel_missing_external() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelSender>()?
        .register_workflow::<CancelReceiver>()?
        .build())
}

fn factory_cancel_workflow_details() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelledWithDetailsWf>()?
        .build())
}

fn factory_cancel_wait_condition() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<CancelledWf>()?
        .build())
}

fn factory_cancel_shielded() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ShieldedCancellationWf>()?
        .build())
}

fn factory_activities_heartbeat_timeout() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<ActivityDoesntHeartbeatHitsTimeoutThenCompletesWf>()?
        .build())
}

fn factory_eager_same_client() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<EagerWf>()?
        .build())
}

fn factory_eager_different_clients() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<EagerWf>()?
        .build())
}

fn factory_polling_limited_slots() -> anyhow::Result<WorkflowReplayerOptions> {
    Ok(WorkflowReplayerOptions::new()
        .register_workflow::<OnlyOneWorkflowSlotAndTwoPollers>()?
        .build())
}
