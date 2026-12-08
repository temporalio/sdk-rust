use anyhow::{anyhow, bail};
use rand::random;
use std::borrow::Cow;
use temporalio_common::protos::{
    constants::{LOCAL_ACTIVITY_MARKER_NAME, PATCH_MARKER_NAME},
    temporal::api::{
        common::v1::WorkflowType,
        enums::v1::{EventType, TaskQueueKind, WorkflowHistoryFormat},
        history::v1::{
            History, HistoryEvent, WorkflowExecutionStartedEventAttributes, history_event,
        },
        taskqueue::v1::TaskQueue,
        workflowservice::v1::{GetWorkflowExecutionHistoryResponse, PollWorkflowTaskQueueResponse},
    },
};

/// Contains information about a validated history. Used for replay and other testing.
#[derive(Clone, Debug, PartialEq)]
pub struct HistoryInfo {
    previous_started_event_id: i64,
    workflow_task_started_event_id: i64,
    // This needs to stay private so the struct can't be instantiated outside of the constructor,
    // which enforces some invariants regarding history structure that need to be upheld.
    events: Vec<HistoryEvent>,
    wf_task_count: usize,
    wf_type: String,
    workflow_history_format: i32,
    wf_exe_started_attrs: WorkflowExecutionStartedEventAttributes,
}

type Result<T, E = anyhow::Error> = std::result::Result<T, E>;

impl HistoryInfo {
    /// Constructs a new instance, retaining only enough events to reach the provided workflow
    /// task number. If not provided, all events are retained.
    pub fn new_from_history(h: &History, to_wf_task_num: Option<usize>) -> Result<Self> {
        Self::from_events(Cow::Borrowed(&h.events), to_wf_task_num)
    }

    pub(super) fn from_owned_history(history: History) -> Result<Self> {
        Self::from_events(Cow::Owned(history.events), None)
    }

    fn from_events(events: Cow<'_, [HistoryEvent]>, to_wf_task_num: Option<usize>) -> Result<Self> {
        if events.is_empty() {
            bail!("History is empty!");
        }

        let is_all_hist = to_wf_task_num.is_none();
        let to_wf_task_num = to_wf_task_num.unwrap_or(usize::MAX);
        let recorded_history_format = events.iter().find_map(|event| match &event.attributes {
            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(attrs))
                if attrs.workflow_history_format != WorkflowHistoryFormat::Unspecified as i32 =>
            {
                Some(attrs.workflow_history_format)
            }
            _ => None,
        });
        let mut workflow_history_format = recorded_history_format.unwrap_or_default();
        let mut workflow_task_started_event_id = 0;
        let mut wf_task_count = 0;
        let mut history = events.iter().enumerate().peekable();
        let started_attrs = match &events.first().unwrap().attributes {
            Some(history_event::Attributes::WorkflowExecutionStartedEventAttributes(attrs)) => {
                attrs.clone()
            }
            _ => bail!("First event in history was not workflow execution started!"),
        };
        let wf_type = started_attrs
            .workflow_type
            .as_ref()
            .ok_or_else(|| anyhow!("No workflow type defined in execution started attributes"))?
            .name
            .clone();

        let (previous_started_event_id, event_count) = loop {
            let (index, event) = history.next().expect("History ends at a validated event");
            let next_event = history.peek().map(|(_, event)| *event);

            if event.event_type == EventType::WorkflowTaskStarted as i32 {
                let next_is_completed = if next_event
                    .is_some_and(|ne| ne.event_type() == EventType::WorkflowTaskCompleted)
                {
                    true
                } else if recorded_history_format != Some(WorkflowHistoryFormat::Legacy as i32) {
                    // Ordered tasks can record speculative commands and their results before completion.
                    let completed = events[index + 1..]
                        .iter()
                        .find(|next| match next.event_type() {
                            EventType::ActivityTaskScheduled
                            | EventType::ActivityTaskStarted
                            | EventType::ActivityTaskCompleted
                            | EventType::ActivityTaskFailed
                            | EventType::ActivityTaskTimedOut
                            | EventType::ActivityTaskCancelRequested
                            | EventType::ActivityTaskCanceled
                            | EventType::TimerStarted
                            | EventType::TimerCanceled
                            | EventType::TimerFired
                            | EventType::WorkflowExecutionUpdateAccepted
                            | EventType::WorkflowExecutionUpdateCompleted
                            | EventType::UpsertWorkflowSearchAttributes
                            | EventType::WorkflowPropertiesModified => false,
                            EventType::MarkerRecorded => !matches!(
                                &next.attributes,
                                Some(history_event::Attributes::MarkerRecordedEventAttributes(attrs))
                                    if matches!(attrs.marker_name.as_str(), PATCH_MARKER_NAME | LOCAL_ACTIVITY_MARKER_NAME)
                            ),
                            _ => true,
                        })
                        .is_some_and(|next| matches!(&next.attributes,
                            Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(attrs))
                                if attrs.started_event_id == event.event_id
                        ));
                    if completed && recorded_history_format.is_none() {
                        workflow_history_format = WorkflowHistoryFormat::CommandsAndEvents as i32;
                    }
                    completed
                } else {
                    false
                };
                let next_is_failed_or_timeout_or_term = next_event.is_some_and(|ne| {
                    matches!(
                        ne.event_type(),
                        EventType::WorkflowTaskFailed
                            | EventType::WorkflowTaskTimedOut
                            | EventType::WorkflowExecutionTerminated
                            | EventType::WorkflowExecutionTimedOut
                    )
                });

                if next_event.is_none() || next_is_completed {
                    let previous_started_event_id = workflow_task_started_event_id;
                    workflow_task_started_event_id = event.event_id;
                    if workflow_task_started_event_id == previous_started_event_id {
                        bail!(
                            "Latest wf started id {workflow_task_started_event_id} and previous \
                             one {previous_started_event_id} are equal!"
                        );
                    }
                    wf_task_count += 1;
                    if wf_task_count == to_wf_task_num || next_event.is_none() {
                        break (previous_started_event_id, index + 1);
                    }
                } else if next_event.is_some() && !next_is_failed_or_timeout_or_term {
                    bail!(
                        "Invalid history! Event {next_event:?} should be WFT \
                           completed, failed, or timed out - or WE terminated."
                    );
                }
            }

            if next_event.is_none() {
                if event.is_final_wf_execution_event() || is_all_hist {
                    // Since this is the end of execution, we are pretending that the SDK is
                    // replaying *complete* history, which would mean the previously started ID is
                    // in fact the last task.
                    break (workflow_task_started_event_id, index + 1);
                }
                // No more events
                if workflow_task_started_event_id != event.event_id {
                    bail!("History ends unexpectedly");
                }
            }
        };
        let mut events = events.into_owned();
        events.truncate(event_count);
        Ok(Self {
            previous_started_event_id,
            workflow_task_started_event_id,
            events,
            wf_task_count,
            wf_type,
            workflow_history_format,
            wf_exe_started_attrs: started_attrs,
        })
    }

    /// Remove events from the beginning of this history such that it looks like what would've been
    /// delivered on a sticky queue where the previously started task was the one before the last
    /// task in this history.
    pub fn make_incremental(&mut self) {
        let last_complete_ix = self
            .events
            .iter()
            .rposition(|he| he.event_type() == EventType::WorkflowTaskCompleted)
            .expect("Must be a WFT completed event in history");
        self.events.drain(0..last_complete_ix);
    }

    /// Returns a slice of all events in this history.
    pub fn events(&self) -> &[HistoryEvent] {
        &self.events
    }

    /// Consumes this instance and returns the underlying events.
    pub fn into_events(self) -> Vec<HistoryEvent> {
        self.events
    }

    /// Extract run id from the workflow execution started attributes.
    pub fn orig_run_id(&self) -> &str {
        &self.wf_exe_started_attrs.original_execution_run_id
    }

    /// Return total workflow task count in this history
    pub const fn wf_task_count(&self) -> usize {
        self.wf_task_count
    }

    /// Create a workflow task polling response containing all the events in this history and a
    /// randomly generated task token. Caller should attach a meaningful `workflow_execution` if
    /// needed.
    pub fn as_poll_wft_response(&self) -> PollWorkflowTaskQueueResponse {
        PollWorkflowTaskQueueResponse {
            history: Some(History {
                events: self.events.clone(),
            }),
            ..self.poll_wft_response()
        }
    }

    pub(super) fn into_poll_wft_response(self) -> PollWorkflowTaskQueueResponse {
        let mut response = self.poll_wft_response();
        response.history = Some(self.into());
        response
    }

    fn poll_wft_response(&self) -> PollWorkflowTaskQueueResponse {
        let task_token: [u8; 16] = random();
        PollWorkflowTaskQueueResponse {
            task_token: task_token.to_vec(),
            workflow_type: Some(WorkflowType {
                name: self.wf_type.clone(),
            }),
            workflow_execution_task_queue: Some(TaskQueue {
                name: self
                    .wf_exe_started_attrs
                    .task_queue
                    .as_ref()
                    .unwrap()
                    .name
                    .clone(),
                kind: TaskQueueKind::Normal as i32,
                normal_name: "".to_string(),
            }),
            previous_started_event_id: self.previous_started_event_id,
            started_event_id: self.workflow_task_started_event_id,
            workflow_history_format: self.workflow_history_format,
            // The server sets this to the time of the task's started event.
            started_time: self
                .events
                .iter()
                .find(|e| e.event_id == self.workflow_task_started_event_id)
                .and_then(|e| e.event_time),
            ..Default::default()
        }
    }

    /// Returns the last workflow task started event id
    pub fn previous_started_event_id(&self) -> i64 {
        self.previous_started_event_id
    }

    /// Returns the current workflow task started event id
    pub fn workflow_task_started_event_id(&self) -> i64 {
        self.workflow_task_started_event_id
    }
}

impl From<HistoryInfo> for History {
    fn from(i: HistoryInfo) -> Self {
        Self { events: i.events }
    }
}

impl From<HistoryInfo> for GetWorkflowExecutionHistoryResponse {
    fn from(i: HistoryInfo) -> Self {
        Self {
            history: Some(i.into()),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::replay::TestHistoryBuilder;
    use temporalio_common::protos::temporal::api::enums::v1::EventType;

    fn single_timer(timer_id: &str) -> TestHistoryBuilder {
        let mut t = TestHistoryBuilder::default();
        t.add_by_type(EventType::WorkflowExecutionStarted);
        t.add_full_wf_task();
        let timer_started_event_id = t.add_by_type(EventType::TimerStarted);
        t.add_timer_fired(timer_started_event_id, timer_id.to_string());
        t.add_workflow_task_scheduled_and_started();
        t
    }

    #[test]
    fn history_info_constructs_properly() {
        let t = single_timer("timer1");

        let history_info = t.get_history_info(1).unwrap();
        assert_eq!(3, history_info.events().len());
        let history_info = t.get_history_info(2).unwrap();
        assert_eq!(8, history_info.events().len());
    }

    #[test]
    fn incremental_works() {
        let t = single_timer("timer1");
        let hi = t.get_one_wft(2).unwrap();
        assert_eq!(hi.events().len(), 5);
        assert_eq!(hi.events()[0].event_id, 4);
    }
}
