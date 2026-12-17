use super::{
    EventInfo, MachineError, NewMachineWithCommand, OnEventWrapper, StateMachine, TransitionResult,
    WFMachinesAdapter, WFMachinesError, fsm, workflow_machines::MachineResponse,
};
use crate::{
    abstractions::dbg_panic,
    internal_flags::CoreInternalFlags,
    worker::workflow::{
        CommandAnnotations, InternalFlagsRef, ProtoCommandExt, fatal, machines::HistEventData,
        nondeterminism,
    },
};
use itertools::Itertools;
use std::{
    convert::{TryFrom, TryInto},
    string::ToString,
};
use temporalio_common::protos::{
    coresdk::{
        child_workflow::{
            self as wfr, ChildWorkflowCancellationType, ChildWorkflowResult,
            child_workflow_result::Status as ChildWorkflowStatus,
        },
        workflow_activation::{
            ResolveChildWorkflowExecution, ResolveChildWorkflowExecutionStart,
            ResolveChildWorkflowExecutionStartCancelled, ResolveChildWorkflowExecutionStartFailure,
            ResolveChildWorkflowExecutionStartSuccess, resolve_child_workflow_execution_start,
        },
        workflow_commands::StartChildWorkflowExecution,
    },
    temporal::api::{
        command::v1::{
            Command as ProtoCommand, RequestCancelExternalWorkflowExecutionCommandAttributes,
            start_child_workflow_cmd_to_api,
        },
        common::v1::{Payload, Payloads, WorkflowExecution, WorkflowType},
        enums::v1::{
            CommandType, EventType, RetryState, StartChildWorkflowExecutionFailedCause, TimeoutType,
        },
        failure::v1::{self as failure, Failure, failure::FailureInfo},
        history::v1::{
            ChildWorkflowExecutionCanceledEventAttributes,
            ChildWorkflowExecutionCompletedEventAttributes,
            ChildWorkflowExecutionFailedEventAttributes,
            ChildWorkflowExecutionStartedEventAttributes,
            StartChildWorkflowExecutionFailedEventAttributes, history_event,
        },
    },
};

fsm! {
    pub(super) name ChildWorkflowMachine;
    command ChildWorkflowCommand;
    error WFMachinesError;
    shared_state SharedState;

    Created --(Schedule, on_schedule) --> StartCommandCreated;
    StartCommandCreated --(CommandStartChildWorkflowExecution) --> StartCommandCreated;
    StartCommandCreated --(StartChildWorkflowExecutionInitiated(ChildWorkflowInitiatedData),
        shared on_start_child_workflow_execution_initiated) --> StartEventRecorded;
    StartCommandCreated --(Cancel(String), shared on_cancelled) --> Cancelled;

    StartEventRecorded --(ChildWorkflowExecutionStarted(ChildWorkflowExecutionStartedEvent),
        shared on_child_workflow_execution_started) --> Started;
    StartEventRecorded --(StartChildWorkflowExecutionFailed(StartChildWorkflowExecutionFailedCause),
        on_start_child_workflow_execution_failed) --> StartFailed;
    // Cancel may arrive before ChildWorkflowExecutionStarted if the parent workflow is cancelled
    // while the child start is still in flight.
    StartEventRecorded --(Cancel(String), shared on_cancelled) --> StartEventRecorded;
    StartEventRecorded --(Cancel(String), shared on_cancelled) --> Cancelled;
    StartEventRecorded --(CommandRequestCancelExternalWorkflowExecution) --> StartEventRecorded;
    StartEventRecorded --(RequestCancelExternalWorkflowExecutionInitiated) --> StartEventRecorded;
    StartEventRecorded --(ExternalWorkflowExecutionCancelRequested,
        shared on_external_workflow_execution_cancel_requested) --> StartEventRecorded;
    StartEventRecorded --(ExternalWorkflowExecutionCancelRequested,
        shared on_external_workflow_execution_cancel_requested) --> Cancelled;
    StartEventRecorded --(RequestCancelExternalWorkflowExecutionFailed) --> StartEventRecorded;

    Started --(ChildWorkflowExecutionCompleted(Option<Payloads>),
        on_child_workflow_execution_completed) --> Completed;
    Started --(ChildWorkflowExecutionFailed(ChildWorkflowExecutionFailedEventAttributes),
        shared on_child_workflow_execution_failed) --> Failed;
    Started --(ChildWorkflowExecutionTimedOut(RetryState),
        shared on_child_workflow_execution_timed_out) --> TimedOut;
    Started --(ChildWorkflowExecutionCancelled(Option<Payloads>),
        on_child_workflow_execution_cancelled) --> Cancelled;
    Started --(ChildWorkflowExecutionTerminated,
        shared on_child_workflow_execution_terminated) --> Terminated;
    // If cancelled after started, we need to issue a cancel external workflow command, and then
    // the child workflow will resolve somehow, so we want to go back to started and wait for that
    // resolution.
    Started --(Cancel(String), shared on_cancelled) --> Started;
    // Abandon & try cancel modes may immediately move to cancelled
    Started --(Cancel(String), shared on_cancelled) --> Cancelled;
    Started --(CommandRequestCancelExternalWorkflowExecution) --> Started;
    Started --(RequestCancelExternalWorkflowExecutionInitiated) --> Started;
    Started --(ExternalWorkflowExecutionCancelRequested,
        shared on_external_workflow_execution_cancel_requested) --> Started;
    Started --(ExternalWorkflowExecutionCancelRequested,
        shared on_external_workflow_execution_cancel_requested) --> Cancelled;
    Started --(RequestCancelExternalWorkflowExecutionFailed) --> Started;

    // The child can resolve while the server is delivering the cancellation request, and
    // lang is never told whether delivery failed.
    Cancelled --(RequestCancelExternalWorkflowExecutionInitiated) --> Cancelled;
    Cancelled --(ExternalWorkflowExecutionCancelRequested) --> Cancelled;
    Cancelled --(RequestCancelExternalWorkflowExecutionFailed) --> Cancelled;
    Failed --(ExternalWorkflowExecutionCancelRequested) --> Failed;
    Failed --(RequestCancelExternalWorkflowExecutionFailed) --> Failed;
    StartFailed --(ExternalWorkflowExecutionCancelRequested) --> StartFailed;
    StartFailed --(RequestCancelExternalWorkflowExecutionFailed) --> StartFailed;
    TimedOut --(ExternalWorkflowExecutionCancelRequested) --> TimedOut;
    TimedOut --(RequestCancelExternalWorkflowExecutionFailed) --> TimedOut;
    Completed --(ExternalWorkflowExecutionCancelRequested) --> Completed;
    Completed --(RequestCancelExternalWorkflowExecutionFailed) --> Completed;
    Terminated --(ExternalWorkflowExecutionCancelRequested) --> Terminated;
    Terminated --(RequestCancelExternalWorkflowExecutionFailed) --> Terminated;

    // Ignore any spurious cancellations after resolution
    Cancelled --(Cancel(String)) --> Cancelled;
    // ChildWorkflowExecutionStarted may arrive after we cancelled from StartEventRecorded
    Cancelled --(ChildWorkflowExecutionStarted(ChildWorkflowExecutionStartedEvent)) --> Cancelled;
    Cancelled --(StartChildWorkflowExecutionFailed(StartChildWorkflowExecutionFailedCause)) --> Cancelled;
    Cancelled --(CommandRequestCancelExternalWorkflowExecution) --> Cancelled;
    Cancelled --(ChildWorkflowExecutionCancelled(Option<Payloads>),
        on_child_workflow_execution_cancelled) --> Cancelled;
    // Late terminal events cannot affect children whose result was resolved on cancellation.
    Cancelled --(ChildWorkflowExecutionCompleted(Option<Payloads>),
        shared on_child_workflow_execution_completed) --> Cancelled;
    Cancelled --(ChildWorkflowExecutionFailed(ChildWorkflowExecutionFailedEventAttributes),
        shared on_child_workflow_execution_failed) --> Cancelled;
    Cancelled --(ChildWorkflowExecutionTimedOut(RetryState),
        shared on_child_workflow_execution_timed_out) --> Cancelled;
    Cancelled --(ChildWorkflowExecutionTerminated,
        shared on_child_workflow_execution_terminated) --> Cancelled;
    Failed --(Cancel(String)) --> Failed;
    StartFailed --(Cancel(String)) --> StartFailed;
    TimedOut --(Cancel(String)) --> TimedOut;
    Completed --(Cancel(String)) --> Completed;
    Terminated --(Cancel(String)) --> Terminated;
}

pub(super) struct ChildWorkflowExecutionStartedEvent {
    workflow_execution: WorkflowExecution,
    started_event_id: i64,
}

#[derive(Debug, derive_more::Display)]
pub(super) enum ChildWorkflowCommand {
    #[display("Start")]
    Start(WorkflowExecution),
    #[display("Complete")]
    Complete(Option<Payloads>),
    #[display("Fail")]
    Fail(Failure),
    #[display("Cancel")]
    Cancel(Option<Payloads>),
    #[display("StartFail")]
    StartFail(StartChildWorkflowExecutionFailedCause),
    #[display("StartCancel")]
    StartCancel(Failure),
    #[display("CancelAfterStarted")]
    IssueCancelAfterStarted { reason: String },
}

pub(super) struct ChildWorkflowInitiatedData {
    event_id: i64,
    wf_type: String,
    wf_id: String,
    last_task_in_history: bool,
}

#[derive(Default, Clone)]
pub(super) struct Cancelled {
    seen_cancelled_event: bool,
}

fn completion_after_non_immediate_cancel_err() -> WFMachinesError {
    nondeterminism!(
        "Child workflows which don't resolve immediately on cancellation cannot complete after \
         being cancelled."
    )
}

impl Cancelled {
    fn ignores_late_outcome(&self, state: &SharedState) -> bool {
        // Cancellation can resolve the child in lang before its terminal event arrives.
        !self.seen_cancelled_event || state.resolves_immediately_on_cancel()
    }

    pub(super) fn on_child_workflow_execution_cancelled(
        self,
        _: Option<Payloads>,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        if self.seen_cancelled_event {
            ChildWorkflowMachineTransition::Err(fatal!(
                "Child workflow has already seen a ChildWorkflowExecutionCanceledEvent, and now \
                 another is being applied! This is a bug, please report."
            ))
        } else {
            ChildWorkflowMachineTransition::ok(
                [],
                Cancelled {
                    seen_cancelled_event: true,
                },
            )
        }
    }

    pub(super) fn on_child_workflow_execution_completed(
        self,
        state: &mut SharedState,
        _: Option<Payloads>,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        if !self.ignores_late_outcome(state) {
            return ChildWorkflowMachineTransition::Err(completion_after_non_immediate_cancel_err());
        }
        ChildWorkflowMachineTransition::ok([], self)
    }

    pub(super) fn on_child_workflow_execution_failed(
        self,
        state: &mut SharedState,
        _: ChildWorkflowExecutionFailedEventAttributes,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        if !self.ignores_late_outcome(state) {
            return ChildWorkflowMachineTransition::Err(completion_after_non_immediate_cancel_err());
        }
        ChildWorkflowMachineTransition::ok([], self)
    }

    pub(super) fn on_child_workflow_execution_timed_out(
        self,
        state: &mut SharedState,
        _: RetryState,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        if !self.ignores_late_outcome(state) {
            return ChildWorkflowMachineTransition::Err(completion_after_non_immediate_cancel_err());
        }
        ChildWorkflowMachineTransition::ok([], self)
    }

    pub(super) fn on_child_workflow_execution_terminated(
        self,
        state: &mut SharedState,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        if !self.ignores_late_outcome(state) {
            return ChildWorkflowMachineTransition::Err(completion_after_non_immediate_cancel_err());
        }
        ChildWorkflowMachineTransition::ok([], self)
    }
}

#[derive(Default, Clone)]
pub(super) struct Completed {}

#[derive(Default, Clone)]
pub(super) struct Created {}

impl Created {
    pub(super) fn on_schedule(self) -> ChildWorkflowMachineTransition<StartCommandCreated> {
        TransitionResult::default()
    }
}

#[derive(Default, Clone)]
pub(super) struct Failed {}

#[derive(Default, Clone)]
pub(super) struct StartCommandCreated {}

impl StartCommandCreated {
    pub(super) fn on_start_child_workflow_execution_initiated(
        self,
        state: &mut SharedState,
        event_dat: ChildWorkflowInitiatedData,
    ) -> ChildWorkflowMachineTransition<StartEventRecorded> {
        if state.internal_flags.borrow_mut().try_use(
            CoreInternalFlags::IdAndTypeDeterminismChecks,
            event_dat.last_task_in_history,
        ) {
            if event_dat.wf_id != state.workflow_id {
                return TransitionResult::Err(nondeterminism!(
                    "Child workflow id of scheduled event '{}' does not \
                     match child workflow id of command '{}'",
                    event_dat.wf_id,
                    state.workflow_id
                ));
            }
            if event_dat.wf_type != state.workflow_type {
                return TransitionResult::Err(nondeterminism!(
                    "Child workflow type of scheduled event '{}' does not \
                     match child workflow type of command '{}'",
                    event_dat.wf_type,
                    state.workflow_type
                ));
            }
        }
        state.initiated_event_id = event_dat.event_id;
        ChildWorkflowMachineTransition::default()
    }

    pub(super) fn on_cancelled(
        self,
        state: &mut SharedState,
        reason: String,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        state.cancelled_before_sent = true;
        ChildWorkflowMachineTransition::commands(vec![ChildWorkflowCommand::StartCancel(Failure {
            message: format!("Child Workflow Execution cancelled before scheduled: {reason}"),
            cause: Some(Box::new(Failure {
                failure_info: Some(FailureInfo::CanceledFailureInfo(
                    failure::CanceledFailureInfo {
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            failure_info: failure_info_from_state(state, RetryState::NonRetryableFailure),
            ..Default::default()
        })])
    }
}

#[derive(Default, Clone)]
pub(super) struct StartEventRecorded {}

impl StartEventRecorded {
    pub(super) fn on_external_workflow_execution_cancel_requested(
        self,
        state: &mut SharedState,
    ) -> ChildWorkflowMachineTransition<StartEventRecordedOrCancelled> {
        if state.resolve_on_cancel_request {
            TransitionResult::ok(
                [ChildWorkflowCommand::StartCancel(
                    state.cancellation_failure(None),
                )],
                StartEventRecordedOrCancelled::Cancelled(Default::default()),
            )
        } else {
            TransitionResult::ok([], StartEventRecordedOrCancelled::StartEventRecorded(self))
        }
    }

    pub(super) fn on_child_workflow_execution_started(
        self,
        state: &mut SharedState,
        event: ChildWorkflowExecutionStartedEvent,
    ) -> ChildWorkflowMachineTransition<Started> {
        state.started_event_id = event.started_event_id;
        state.run_id.clone_from(&event.workflow_execution.run_id);
        ChildWorkflowMachineTransition::commands(vec![ChildWorkflowCommand::Start(
            event.workflow_execution,
        )])
    }
    pub(super) fn on_start_child_workflow_execution_failed(
        self,
        cause: StartChildWorkflowExecutionFailedCause,
    ) -> ChildWorkflowMachineTransition<StartFailed> {
        ChildWorkflowMachineTransition::ok(
            vec![ChildWorkflowCommand::StartFail(cause)],
            StartFailed::default(),
        )
    }

    pub(super) fn on_cancelled(
        self,
        state: &mut SharedState,
        reason: String,
    ) -> ChildWorkflowMachineTransition<StartEventRecordedOrCancelled> {
        let dest = if state.resolves_immediately_on_cancel() {
            StartEventRecordedOrCancelled::Cancelled(Default::default())
        } else {
            StartEventRecordedOrCancelled::StartEventRecorded(Default::default())
        };
        TransitionResult::ok(
            [ChildWorkflowCommand::IssueCancelAfterStarted { reason }],
            dest,
        )
    }
}

#[derive(Default, Clone)]
pub(super) struct StartFailed {}

#[derive(Default, Clone)]
pub(super) struct Started {}

impl Started {
    pub(super) fn on_external_workflow_execution_cancel_requested(
        self,
        state: &mut SharedState,
    ) -> ChildWorkflowMachineTransition<StartedOrCancelled> {
        if state.resolve_on_cancel_request {
            TransitionResult::ok(
                [ChildWorkflowCommand::Cancel(None)],
                StartedOrCancelled::Cancelled(Default::default()),
            )
        } else {
            TransitionResult::ok([], StartedOrCancelled::Started(self))
        }
    }

    fn on_child_workflow_execution_completed(
        self,
        result: Option<Payloads>,
    ) -> ChildWorkflowMachineTransition<Completed> {
        ChildWorkflowMachineTransition::ok(
            vec![ChildWorkflowCommand::Complete(result)],
            Completed::default(),
        )
    }
    fn on_child_workflow_execution_failed(
        self,
        state: &mut SharedState,
        attrs: ChildWorkflowExecutionFailedEventAttributes,
    ) -> ChildWorkflowMachineTransition<Failed> {
        ChildWorkflowMachineTransition::ok(
            vec![ChildWorkflowCommand::Fail(Failure {
                message: "Child Workflow execution failed".to_owned(),
                failure_info: failure_info_from_state(state, attrs.retry_state()),
                cause: attrs.failure.map(Box::new),
                ..Default::default()
            })],
            Failed::default(),
        )
    }
    fn on_child_workflow_execution_timed_out(
        self,
        state: &mut SharedState,
        retry_state: RetryState,
    ) -> ChildWorkflowMachineTransition<TimedOut> {
        ChildWorkflowMachineTransition::ok(
            vec![ChildWorkflowCommand::Fail(Failure {
                message: "Child Workflow execution timed out".to_owned(),
                cause: Some(Box::new(Failure {
                    message: "Timed out".to_owned(),
                    failure_info: Some(FailureInfo::TimeoutFailureInfo(
                        failure::TimeoutFailureInfo {
                            last_heartbeat_details: None,
                            timeout_type: TimeoutType::StartToClose as i32,
                        },
                    )),
                    ..Default::default()
                })),
                failure_info: failure_info_from_state(state, retry_state),
                ..Default::default()
            })],
            TimedOut::default(),
        )
    }
    fn on_child_workflow_execution_cancelled(
        self,
        details: Option<Payloads>,
    ) -> ChildWorkflowMachineTransition<Cancelled> {
        ChildWorkflowMachineTransition::ok(
            vec![ChildWorkflowCommand::Cancel(details)],
            Cancelled {
                seen_cancelled_event: true,
            },
        )
    }
    fn on_child_workflow_execution_terminated(
        self,
        state: &mut SharedState,
    ) -> ChildWorkflowMachineTransition<Terminated> {
        ChildWorkflowMachineTransition::ok(
            vec![ChildWorkflowCommand::Fail(Failure {
                message: "Child Workflow execution terminated".to_owned(),
                cause: Some(Box::new(Failure {
                    message: "Terminated".to_owned(),
                    failure_info: Some(FailureInfo::TerminatedFailureInfo(
                        failure::TerminatedFailureInfo {
                            identity: Default::default(),
                        },
                    )),
                    ..Default::default()
                })),
                failure_info: failure_info_from_state(state, RetryState::NonRetryableFailure),
                ..Default::default()
            })],
            Terminated::default(),
        )
    }
    fn on_cancelled(
        self,
        state: &mut SharedState,
        reason: String,
    ) -> ChildWorkflowMachineTransition<StartedOrCancelled> {
        let dest = if state.resolves_immediately_on_cancel() {
            StartedOrCancelled::Cancelled(Default::default())
        } else {
            StartedOrCancelled::Started(Default::default())
        };
        TransitionResult::ok(
            [ChildWorkflowCommand::IssueCancelAfterStarted { reason }],
            dest,
        )
    }
}

#[derive(Default, Clone)]
pub(super) struct Terminated {}

#[derive(Default, Clone)]
pub(super) struct TimedOut {}

#[derive(Clone, Debug)]
pub(super) struct SharedState {
    initiated_event_id: i64,
    started_event_id: i64,
    lang_sequence_number: u32,
    namespace: String,
    workflow_id: String,
    run_id: String,
    workflow_type: String,
    cancelled_before_sent: bool,
    cancel_type: ChildWorkflowCancellationType,
    // Fixed when the cancel command is issued so a worker upgrade before the acknowledgment
    // cannot change replay.
    resolve_on_cancel_request: bool,
    internal_flags: InternalFlagsRef,
    annotations: CommandAnnotations,
}

impl SharedState {
    fn cancellation_failure(&self, details: Option<Payloads>) -> Failure {
        Failure {
            message: "Child Workflow execution cancelled".to_owned(),
            cause: Some(Box::new(Failure {
                failure_info: Some(FailureInfo::CanceledFailureInfo(
                    failure::CanceledFailureInfo {
                        details,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })),
            failure_info: failure_info_from_state(self, RetryState::NonRetryableFailure),
            ..Default::default()
        }
    }

    fn resolves_immediately_on_cancel(&self) -> bool {
        matches!(
            self.cancel_type,
            ChildWorkflowCancellationType::Abandon | ChildWorkflowCancellationType::TryCancel
        )
    }
}

impl ChildWorkflowMachine {
    /// Create a new child workflow and immediately schedule it.
    pub(super) fn new_scheduled(
        attribs: StartChildWorkflowExecution,
        internal_flags: InternalFlagsRef,
        use_compatible_version: bool,
        annotations: CommandAnnotations,
    ) -> NewMachineWithCommand {
        let mut s = Self::from_parts(
            Created {}.into(),
            SharedState {
                lang_sequence_number: attribs.seq,
                workflow_id: attribs.workflow_id.clone(),
                workflow_type: attribs.workflow_type.clone(),
                namespace: attribs.namespace.clone(),
                cancel_type: attribs.cancellation_type(),
                internal_flags,
                run_id: "".to_string(),
                initiated_event_id: 0,
                started_event_id: 0,
                cancelled_before_sent: false,
                resolve_on_cancel_request: false,
                annotations,
            },
        );
        OnEventWrapper::on_event_mut(&mut s, ChildWorkflowMachineEvents::Schedule)
            .expect("Scheduling child workflows doesn't fail");
        NewMachineWithCommand {
            command: start_child_workflow_cmd_to_api(attribs, use_compatible_version),
            machine: s.into(),
        }
    }

    fn resolve_cancelled_msg(&self, details: Option<Payloads>) -> ResolveChildWorkflowExecution {
        ResolveChildWorkflowExecution {
            seq: self.shared_state.lang_sequence_number,
            result: Some(ChildWorkflowResult {
                status: Some(ChildWorkflowStatus::Cancelled(wfr::Cancellation {
                    failure: Some(self.shared_state.cancellation_failure(details)),
                })),
            }),
        }
    }

    pub(super) fn cancel(
        &mut self,
        reason: String,
        annotations: CommandAnnotations,
        replaying: bool,
    ) -> Result<Vec<MachineResponse>, MachineError<WFMachinesError>> {
        self.shared_state.annotations.override_with(annotations);
        if self.shared_state.cancel_type == ChildWorkflowCancellationType::WaitCancellationRequested
            && matches!(
                self.state(),
                ChildWorkflowMachineState::StartEventRecorded(_)
                    | ChildWorkflowMachineState::Started(_)
            )
        {
            self.shared_state.resolve_on_cancel_request = self
                .shared_state
                .internal_flags
                .borrow_mut()
                .try_use(CoreInternalFlags::ChildWorkflowCancelOnRequest, !replaying);
        }
        let event = ChildWorkflowMachineEvents::Cancel(reason);
        let vec = OnEventWrapper::on_event_mut(self, event)?;
        let res = vec
            .into_iter()
            .map(|mc| match mc {
                c @ ChildWorkflowCommand::StartCancel(_)
                | c @ ChildWorkflowCommand::IssueCancelAfterStarted { .. } => {
                    self.adapt_response(c, None)
                }
                x => {
                    dbg_panic!("Invalid cancel event response {x:?}");
                    panic!("Invalid cancel event response {x:?}");
                }
            })
            .flatten_ok()
            .try_collect()?;
        Ok(res)
    }

    pub(super) fn was_cancelled_before_sent_to_server(&self) -> bool {
        self.shared_state.cancelled_before_sent
    }
}

impl TryFrom<HistEventData> for ChildWorkflowMachineEvents {
    type Error = WFMachinesError;

    fn try_from(e: HistEventData) -> Result<Self, Self::Error> {
        let last_task_in_history = e.current_task_is_last_in_history;
        let e = e.event;
        Ok(match EventType::try_from(e.event_type) {
            Ok(EventType::StartChildWorkflowExecutionInitiated) => {
                if let Some(
                    history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                        attrs,
                    ),
                ) = e.attributes
                {
                    Self::StartChildWorkflowExecutionInitiated(ChildWorkflowInitiatedData {
                        event_id: e.event_id,
                        wf_type: attrs.workflow_type.unwrap_or_default().name,
                        wf_id: attrs.workflow_id,
                        last_task_in_history,
                    })
                } else {
                    return Err(fatal!(
                        "StartChildWorkflowExecutionInitiated attributes were unset"
                    ));
                }
            }
            Ok(EventType::StartChildWorkflowExecutionFailed) => {
                if let Some(
                    history_event::Attributes::StartChildWorkflowExecutionFailedEventAttributes(
                        StartChildWorkflowExecutionFailedEventAttributes { cause, .. },
                    ),
                ) = e.attributes
                {
                    Self::StartChildWorkflowExecutionFailed(
                        StartChildWorkflowExecutionFailedCause::try_from(cause).map_err(|_| {
                            fatal!("Invalid StartChildWorkflowExecutionFailedCause")
                        })?,
                    )
                } else {
                    return Err(fatal!(
                        "StartChildWorkflowExecutionFailed attributes were unset"
                    ));
                }
            }
            Ok(EventType::ChildWorkflowExecutionStarted) => {
                if let Some(
                    history_event::Attributes::ChildWorkflowExecutionStartedEventAttributes(
                        ChildWorkflowExecutionStartedEventAttributes {
                            workflow_execution: Some(we),
                            ..
                        },
                    ),
                ) = e.attributes
                {
                    Self::ChildWorkflowExecutionStarted(ChildWorkflowExecutionStartedEvent {
                        workflow_execution: we,
                        started_event_id: e.event_id,
                    })
                } else {
                    return Err(fatal!(
                        "ChildWorkflowExecutionStarted attributes were unset or malformed"
                    ));
                }
            }
            Ok(EventType::ChildWorkflowExecutionCompleted) => {
                if let Some(
                    history_event::Attributes::ChildWorkflowExecutionCompletedEventAttributes(
                        ChildWorkflowExecutionCompletedEventAttributes { result, .. },
                    ),
                ) = e.attributes
                {
                    Self::ChildWorkflowExecutionCompleted(result)
                } else {
                    return Err(fatal!(
                        "ChildWorkflowExecutionCompleted attributes were unset or malformed"
                    ));
                }
            }
            Ok(EventType::ChildWorkflowExecutionFailed) => {
                if let Some(
                    history_event::Attributes::ChildWorkflowExecutionFailedEventAttributes(attrs),
                ) = e.attributes
                {
                    Self::ChildWorkflowExecutionFailed(attrs)
                } else {
                    return Err(fatal!("ChildWorkflowExecutionFailed attributes were unset"));
                }
            }
            Ok(EventType::ChildWorkflowExecutionTimedOut) => {
                if let Some(
                    history_event::Attributes::ChildWorkflowExecutionTimedOutEventAttributes(atts),
                ) = e.attributes
                {
                    Self::ChildWorkflowExecutionTimedOut(atts.retry_state())
                } else {
                    return Err(fatal!(
                        "ChildWorkflowExecutionTimedOut attributes were unset or malformed"
                    ));
                }
            }
            Ok(EventType::ChildWorkflowExecutionTerminated) => {
                Self::ChildWorkflowExecutionTerminated
            }
            Ok(EventType::ChildWorkflowExecutionCanceled) => {
                if let Some(
                    history_event::Attributes::ChildWorkflowExecutionCanceledEventAttributes(
                        ChildWorkflowExecutionCanceledEventAttributes { details, .. },
                    ),
                ) = e.attributes
                {
                    Self::ChildWorkflowExecutionCancelled(details)
                } else {
                    return Err(fatal!(
                        "ChildWorkflowExecutionCanceled attributes were unset"
                    ));
                }
            }
            Ok(EventType::RequestCancelExternalWorkflowExecutionInitiated) => {
                Self::RequestCancelExternalWorkflowExecutionInitiated
            }
            Ok(EventType::ExternalWorkflowExecutionCancelRequested) => {
                Self::ExternalWorkflowExecutionCancelRequested
            }
            Ok(EventType::RequestCancelExternalWorkflowExecutionFailed) => {
                Self::RequestCancelExternalWorkflowExecutionFailed
            }
            _ => {
                return Err(nondeterminism!(
                    "Child workflow machine does not handle this event: {e:?}"
                ));
            }
        })
    }
}

impl WFMachinesAdapter for ChildWorkflowMachine {
    fn adapt_response(
        &self,
        my_command: Self::Command,
        event_info: Option<EventInfo>,
    ) -> Result<Vec<MachineResponse>, WFMachinesError> {
        Ok(match my_command {
            ChildWorkflowCommand::Start(we) => {
                vec![
                    ResolveChildWorkflowExecutionStart {
                        seq: self.shared_state.lang_sequence_number,
                        status: Some(resolve_child_workflow_execution_start::Status::Succeeded(
                            ResolveChildWorkflowExecutionStartSuccess { run_id: we.run_id },
                        )),
                    }
                    .into(),
                ]
            }
            ChildWorkflowCommand::StartFail(cause) => {
                let cause = match cause {
                    StartChildWorkflowExecutionFailedCause::Unspecified => {
                        wfr::StartChildWorkflowExecutionFailedCause::Unspecified
                    }
                    StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists => {
                        wfr::StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists
                    }
                    StartChildWorkflowExecutionFailedCause::NamespaceNotFound => {
                        wfr::StartChildWorkflowExecutionFailedCause::NamespaceNotFound
                    }
                    StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride => {
                        wfr::StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride
                    }
                };
                vec![
                    ResolveChildWorkflowExecutionStart {
                        seq: self.shared_state.lang_sequence_number,
                        status: Some(resolve_child_workflow_execution_start::Status::Failed(
                            ResolveChildWorkflowExecutionStartFailure {
                                workflow_id: self.shared_state.workflow_id.clone(),
                                workflow_type: self.shared_state.workflow_type.clone(),
                                cause: cause as i32,
                            },
                        )),
                    }
                    .into(),
                ]
            }
            ChildWorkflowCommand::StartCancel(failure) => {
                vec![
                    ResolveChildWorkflowExecutionStart {
                        seq: self.shared_state.lang_sequence_number,
                        status: Some(resolve_child_workflow_execution_start::Status::Cancelled(
                            ResolveChildWorkflowExecutionStartCancelled {
                                failure: Some(failure),
                            },
                        )),
                    }
                    .into(),
                ]
            }
            ChildWorkflowCommand::Complete(result) => {
                vec![
                    ResolveChildWorkflowExecution {
                        seq: self.shared_state.lang_sequence_number,
                        result: Some(ChildWorkflowResult {
                            status: Some(ChildWorkflowStatus::Completed(wfr::Success {
                                result: convert_payloads(event_info, result)?,
                            })),
                        }),
                    }
                    .into(),
                ]
            }
            ChildWorkflowCommand::Fail(failure) => {
                vec![
                    ResolveChildWorkflowExecution {
                        seq: self.shared_state.lang_sequence_number,
                        result: Some(ChildWorkflowResult {
                            status: Some(ChildWorkflowStatus::Failed(wfr::Failure {
                                failure: Some(failure),
                            })),
                        }),
                    }
                    .into(),
                ]
            }
            ChildWorkflowCommand::Cancel(details) => {
                vec![self.resolve_cancelled_msg(details).into()]
            }
            ChildWorkflowCommand::IssueCancelAfterStarted { reason } => {
                let mut resps = vec![];
                if self.shared_state.cancel_type != ChildWorkflowCancellationType::Abandon {
                    #[allow(deprecated)]
                    resps.push(MachineResponse::IssueNewCommand(ProtoCommand::new(
                        RequestCancelExternalWorkflowExecutionCommandAttributes {
                            namespace: self.shared_state.namespace.clone(),
                            workflow_id: self.shared_state.workflow_id.clone(),
                            child_workflow_only: true,
                            reason,
                            ..Default::default()
                        }
                        .into(),
                        self.shared_state.annotations.clone(),
                    )))
                }
                if self.shared_state.resolves_immediately_on_cancel() {
                    resps.push(self.resolve_cancelled_msg(None).into())
                }
                resps
            }
        })
    }
}

impl TryFrom<CommandType> for ChildWorkflowMachineEvents {
    type Error = ();

    fn try_from(c: CommandType) -> Result<Self, Self::Error> {
        Ok(match c {
            CommandType::StartChildWorkflowExecution => Self::CommandStartChildWorkflowExecution,
            CommandType::RequestCancelExternalWorkflowExecution => {
                Self::CommandRequestCancelExternalWorkflowExecution
            }
            _ => return Err(()),
        })
    }
}

fn failure_info_from_state(state: &SharedState, retry_state: RetryState) -> Option<FailureInfo> {
    Some(FailureInfo::ChildWorkflowExecutionFailureInfo(
        failure::ChildWorkflowExecutionFailureInfo {
            namespace: state.namespace.clone(),
            workflow_type: Some(WorkflowType {
                name: state.workflow_type.clone(),
            }),
            initiated_event_id: state.initiated_event_id,
            started_event_id: state.started_event_id,
            retry_state: retry_state as i32,
            workflow_execution: Some(WorkflowExecution {
                workflow_id: state.workflow_id.clone(),
                run_id: state.run_id.clone(),
            }),
        },
    ))
}

fn convert_payloads(
    event_info: Option<EventInfo>,
    result: Option<Payloads>,
) -> Result<Option<Payload>, WFMachinesError> {
    result.map(TryInto::try_into).transpose().map_err(|pe| {
        fatal!("Not exactly one payload in child workflow result ({pe}) for event: {event_info:?}")
    })
}

#[cfg(test)]
mod test {
    use super::{super::TemporalStateMachine, *};
    use crate::internal_flags::InternalFlags;
    use rstest::rstest;
    use std::{cell::RefCell, mem::discriminant, rc::Rc};
    use temporalio_common::protos::{
        coresdk::workflow_activation::workflow_activation_job,
        temporal::api::{
            command::v1::command,
            deployment::v1::WorkerDeploymentVersion,
            history::v1::{HistoryEvent, StartChildWorkflowExecutionInitiatedEventAttributes},
            workflow::v1::{VersioningOverride, versioning_override},
        },
    };

    #[rstest]
    #[case::pinned(Some(versioning_override::Override::Pinned(
        versioning_override::PinnedOverride {
            behavior: versioning_override::PinnedOverrideBehavior::Pinned as i32,
            version: Some(WorkerDeploymentVersion {
                deployment_name: "child-deployment".into(),
                build_id: "child-build".into(),
            }),
        }
    )))]
    #[case::auto_upgrade(Some(versioning_override::Override::AutoUpgrade(true)))]
    #[case::one_time(Some(versioning_override::Override::OneTime(
        versioning_override::OneTimeOverride {
            target_deployment_version: Some(WorkerDeploymentVersion {
                deployment_name: "child-deployment".into(),
                build_id: "child-build".into(),
            }),
        }
    )))]
    #[case::unset(None)]
    fn child_versioning_override_command(
        #[case] override_variant: Option<versioning_override::Override>,
        #[values(false, true)] inherit_build_id: bool,
    ) {
        let versioning_override = override_variant.map(|r#override| VersioningOverride {
            r#override: Some(r#override),
            ..Default::default()
        });
        let NewMachineWithCommand {
            command,
            mut machine,
        } = ChildWorkflowMachine::new_scheduled(
            StartChildWorkflowExecution {
                seq: 7,
                namespace: "namespace".into(),
                workflow_id: "child-id".into(),
                workflow_type: "child-type".into(),
                task_queue: "child-queue".into(),
                versioning_override: versioning_override.clone(),
                ..Default::default()
            },
            Rc::new(RefCell::new(InternalFlags::default())),
            inherit_build_id,
            Default::default(),
        );
        let command::Attributes::StartChildWorkflowExecutionCommandAttributes(attrs) = command
        else {
            panic!("Expected child start command");
        };
        assert_eq!(attrs.versioning_override, versioning_override);
        #[allow(deprecated)]
        {
            assert_eq!(attrs.inherit_build_id, inherit_build_id);
        }
        assert_eq!(attrs.task_queue.unwrap().name, "child-queue");
        assert_eq!(attrs.workflow_id, "child-id");
        assert!(
            machine
                .handle_command(CommandType::StartChildWorkflowExecution)
                .unwrap()
                .is_empty()
        );
        assert!(machine
            .handle_event(HistEventData {
                event: HistoryEvent {
                    event_id: 10,
                    event_type: EventType::StartChildWorkflowExecutionInitiated as i32,
                    attributes: Some(history_event::Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                        StartChildWorkflowExecutionInitiatedEventAttributes {
                            workflow_id: attrs.workflow_id,
                            workflow_type: attrs.workflow_type,
                            versioning_override: attrs.versioning_override,
                            ..Default::default()
                        }
                    )),
                    ..Default::default()
                },
                replaying: true,
                current_task_is_last_in_history: true,
            })
            .unwrap()
            .is_empty());
    }

    #[rstest]
    #[case::already_exists(
        StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists,
        wfr::StartChildWorkflowExecutionFailedCause::WorkflowAlreadyExists
    )]
    #[case::namespace_not_found(
        StartChildWorkflowExecutionFailedCause::NamespaceNotFound,
        wfr::StartChildWorkflowExecutionFailedCause::NamespaceNotFound
    )]
    #[case::invalid_versioning_override(
        StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride,
        wfr::StartChildWorkflowExecutionFailedCause::InvalidVersioningOverride
    )]
    #[case::unspecified(
        StartChildWorkflowExecutionFailedCause::Unspecified,
        wfr::StartChildWorkflowExecutionFailedCause::Unspecified
    )]
    fn child_start_failure_activation(
        #[case] api_cause: StartChildWorkflowExecutionFailedCause,
        #[case] lang_cause: wfr::StartChildWorkflowExecutionFailedCause,
        #[values(false, true)] replaying: bool,
    ) {
        let mut machine = ChildWorkflowMachine::from_parts(
            StartEventRecorded {}.into(),
            SharedState {
                initiated_event_id: 10,
                started_event_id: 0,
                lang_sequence_number: 7,
                namespace: "namespace".into(),
                workflow_id: "child-id".into(),
                run_id: String::new(),
                workflow_type: "child-type".into(),
                cancelled_before_sent: false,
                resolve_on_cancel_request: false,
                cancel_type: ChildWorkflowCancellationType::WaitCancellationCompleted,
                internal_flags: Rc::new(RefCell::new(InternalFlags::default())),
                annotations: Default::default(),
            },
        );
        let responses = machine
            .handle_event(HistEventData {
                event: HistoryEvent {
                    event_id: 11,
                    event_type: EventType::StartChildWorkflowExecutionFailed as i32,
                    attributes: Some(
                        history_event::Attributes::StartChildWorkflowExecutionFailedEventAttributes(
                            StartChildWorkflowExecutionFailedEventAttributes {
                                initiated_event_id: 10,
                                cause: api_cause as i32,
                                ..Default::default()
                            },
                        ),
                    ),
                    ..Default::default()
                },
                replaying,
                current_task_is_last_in_history: true,
            })
            .unwrap();
        assert!(matches!(
            machine.state(),
            ChildWorkflowMachineState::StartFailed(_)
        ));
        let [MachineResponse::PushWFJob(job)] = responses.as_slice() else {
            panic!("Expected a single language activation job");
        };
        let workflow_activation_job::Variant::ResolveChildWorkflowExecutionStart(start) =
            &job.variant
        else {
            panic!("Expected child start resolution");
        };
        assert_eq!(start.seq, 7);
        let Some(resolve_child_workflow_execution_start::Status::Failed(failure)) = &start.status
        else {
            panic!("Expected failed child start resolution");
        };
        assert_eq!(failure.workflow_id, "child-id");
        assert_eq!(failure.workflow_type, "child-type");
        assert_eq!(failure.cause(), lang_cause);
    }

    #[test]
    fn cancel_after_started_targets_latest_run() {
        // The run id recorded at start may be stale after the child continues-as-new, so the
        // cancel request must not pin it.
        let mut machine = ChildWorkflowMachine::from_parts(
            Started {}.into(),
            SharedState {
                initiated_event_id: 10,
                started_event_id: 11,
                lang_sequence_number: 7,
                namespace: "namespace".into(),
                workflow_id: "child-id".into(),
                run_id: "first-run-id".into(),
                workflow_type: "child-type".into(),
                cancelled_before_sent: false,
                resolve_on_cancel_request: false,
                cancel_type: ChildWorkflowCancellationType::WaitCancellationCompleted,
                internal_flags: Rc::new(RefCell::new(InternalFlags::default())),
                annotations: Default::default(),
            },
        );
        let responses = machine
            .cancel("cancel reason".to_string(), Default::default(), false)
            .unwrap();
        let [MachineResponse::IssueNewCommand(cmd)] = responses.as_slice() else {
            panic!("Expected a single cancel command");
        };
        let Some(command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
            attrs,
        )) = &cmd.attributes
        else {
            panic!("Expected request cancel external command");
        };
        assert_eq!(attrs.workflow_id, "child-id");
        assert!(attrs.child_workflow_only);
        assert_eq!(attrs.run_id, "");
    }

    #[test]
    fn cancels_ignored_terminal() {
        for state in [
            ChildWorkflowMachineState::Cancelled(Cancelled {
                seen_cancelled_event: false,
            }),
            Failed {}.into(),
            StartFailed {}.into(),
            TimedOut {}.into(),
            Completed {}.into(),
            Terminated {}.into(),
        ] {
            let mut s = ChildWorkflowMachine::from_parts(
                state.clone(),
                SharedState {
                    initiated_event_id: 0,
                    started_event_id: 0,
                    lang_sequence_number: 0,
                    namespace: "".to_string(),
                    workflow_id: "".to_string(),
                    run_id: "".to_string(),
                    workflow_type: "".to_string(),
                    cancelled_before_sent: false,
                    resolve_on_cancel_request: false,
                    cancel_type: Default::default(),
                    internal_flags: Rc::new(RefCell::new(InternalFlags::default())),
                    annotations: Default::default(),
                },
            );
            let cmds = s
                .cancel("cancel reason".to_string(), Default::default(), false)
                .unwrap();
            assert_eq!(cmds.len(), 0);
            assert_eq!(discriminant(&state), discriminant(s.state()));
        }
    }

    #[rstest]
    #[case::abandon(ChildWorkflowCancellationType::Abandon)]
    #[case::try_cancel(ChildWorkflowCancellationType::TryCancel)]
    fn immediately_cancelled_ok_with_terminal_events(
        #[case] cancel_type: ChildWorkflowCancellationType,
    ) {
        let mut shared = SharedState {
            initiated_event_id: 0,
            started_event_id: 0,
            lang_sequence_number: 0,
            namespace: "".to_string(),
            workflow_id: "".to_string(),
            run_id: "".to_string(),
            workflow_type: "".to_string(),
            cancelled_before_sent: false,
            resolve_on_cancel_request: false,
            cancel_type,
            internal_flags: Rc::new(RefCell::new(InternalFlags::default())),
            annotations: Default::default(),
        };
        let state = Cancelled::default();
        let res = state.on_child_workflow_execution_completed(&mut shared, None);
        // Can't use assert_matches b/c not Debug.
        assert!(matches!(
            res,
            TransitionResult::Ok {
                commands,
                new_state: Cancelled { .. }
            }
            if commands.is_empty()
        ));
        let state = Cancelled::default();
        let res = state.on_child_workflow_execution_failed(&mut shared, Default::default());
        assert!(matches!(
            res,
            TransitionResult::Ok {
                commands,
                new_state: Cancelled { .. }
            }
            if commands.is_empty()
        ));
        let state = Cancelled::default();
        let res = state.on_child_workflow_execution_timed_out(&mut shared, Default::default());
        assert!(matches!(
            res,
            TransitionResult::Ok {
                commands,
                new_state: Cancelled { .. }
            }
            if commands.is_empty()
        ));
        let state = Cancelled::default();
        let res = state.on_child_workflow_execution_terminated(&mut shared);
        assert!(matches!(
            res,
            TransitionResult::Ok {
                commands,
                new_state: Cancelled { .. }
            }
            if commands.is_empty()
        ));
    }

    #[rstest]
    #[case::wait_cancellation_completed(
        ChildWorkflowCancellationType::WaitCancellationCompleted,
        discriminant(&ChildWorkflowMachineState::StartEventRecorded(Default::default()))
    )]
    #[case::try_cancel(
        ChildWorkflowCancellationType::TryCancel,
        discriminant(&ChildWorkflowMachineState::Cancelled(Default::default()))
    )]
    #[case::abandon(
        ChildWorkflowCancellationType::Abandon,
        discriminant(&ChildWorkflowMachineState::Cancelled(Default::default()))
    )]
    fn cancel_in_start_event_recorded(
        #[case] cancel_type: ChildWorkflowCancellationType,
        #[case] expected_state: std::mem::Discriminant<ChildWorkflowMachineState>,
    ) {
        let mut s = ChildWorkflowMachine::from_parts(
            StartEventRecorded {}.into(),
            SharedState {
                initiated_event_id: 1,
                started_event_id: 0,
                lang_sequence_number: 1,
                namespace: "".to_string(),
                workflow_id: "child-wf-id".to_string(),
                run_id: "".to_string(),
                workflow_type: "child".to_string(),
                cancelled_before_sent: false,
                resolve_on_cancel_request: false,
                cancel_type,
                internal_flags: Rc::new(RefCell::new(InternalFlags::default())),
                annotations: Default::default(),
            },
        );
        let cmds = s
            .cancel("parent cancelled".to_string(), Default::default(), false)
            .expect("Cancel in StartEventRecorded should not fail");
        assert!(
            !cmds.is_empty(),
            "Should produce commands for {cancel_type:?}"
        );
        assert_eq!(
            discriminant(s.state()),
            expected_state,
            "Unexpected state for {cancel_type:?}"
        );
    }
}
