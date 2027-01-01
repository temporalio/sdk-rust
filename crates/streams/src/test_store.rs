use crate::{
    AppendError, CreateError, DescribeError, ReadError, StreamRuntime, StreamStore, WatchError,
    proto::{
        ActivityAttempt, AppendRecordsRequest, AppendRecordsResponse, ClientProducer,
        CreateStreamRequest, CreateStreamResponse, DescribeStreamRequest, DescribeStreamResponse,
        DueWatch, DueWatchesRequest, LocalActivityAttempt, LocalActivityProducer, Producer,
        ReadRecordsRequest, ReadRecordsResponse, RemoveWatchesRequest, RemoveWatchesResponse,
        StandaloneActivityProducer, WorkflowActivityProducer, WorkflowProducer,
        WorkflowTaskAttempt, producer::Kind,
    },
    record::StoreLimits,
};
use futures_util::{
    future::{BoxFuture, ready},
    stream::{BoxStream, once},
};
use parking_lot::Mutex;
use prost_types::Timestamp;
use std::sync::Arc;

#[derive(Default)]
pub(crate) struct Answers {
    pub(crate) created: CreateStreamResponse,
    pub(crate) appended: AppendRecordsResponse,
    /// The refusal of each append, if any.
    pub(crate) refusal: Option<AppendError>,
    pub(crate) page: ReadRecordsResponse,
    pub(crate) described: DescribeStreamResponse,
    pub(crate) watch: DueWatch,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Received {
    Create,
    Append,
    Read(ReadRecordsRequest),
    Describe,
    DueWatches,
    RemoveWatches,
}

#[derive(Default)]
pub(crate) struct Scripted {
    pub(crate) answers: Mutex<Answers>,
    pub(crate) received: Mutex<Vec<Received>>,
}

impl StreamStore for Scripted {
    fn create_stream<'a>(
        &'a self,
        _request: &'a CreateStreamRequest,
        _request_id: &'a str,
    ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>> {
        self.received.lock().push(Received::Create);
        Box::pin(async move { Ok(self.answers.lock().created) })
    }

    fn append_records<'a>(
        &'a self,
        _request: &'a AppendRecordsRequest,
        _request_id: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>> {
        self.received.lock().push(Received::Append);
        Box::pin(async move {
            let answers = self.answers.lock();
            answers
                .refusal
                .clone()
                .map_or(Ok(answers.appended.clone()), Err)
        })
    }

    fn read_records<'a>(
        &'a self,
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>> {
        self.received.lock().push(Received::Read(request.clone()));
        Box::pin(async move { Ok(self.answers.lock().page.clone()) })
    }

    fn describe_stream<'a>(
        &'a self,
        _request: &'a DescribeStreamRequest,
    ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>> {
        self.received.lock().push(Received::Describe);
        Box::pin(async move { Ok(self.answers.lock().described.clone()) })
    }

    fn due_watches(
        &self,
        _request: &DueWatchesRequest,
    ) -> BoxStream<'static, Result<DueWatch, WatchError>> {
        self.received.lock().push(Received::DueWatches);
        Box::pin(once(ready(Ok(self.answers.lock().watch.clone()))))
    }

    fn remove_watches<'a>(
        &'a self,
        _request: &'a RemoveWatchesRequest,
    ) -> BoxFuture<'a, Result<RemoveWatchesResponse, WatchError>> {
        self.received.lock().push(Received::RemoveWatches);
        Box::pin(ready(Ok(RemoveWatchesResponse {})))
    }
}

pub(crate) fn runtime() -> (Arc<Scripted>, StreamRuntime) {
    let store = Arc::new(Scripted::default());
    (
        store.clone(),
        StreamRuntime::new(store, StoreLimits::default()),
    )
}

pub(crate) fn task(started_event_id: i64, attempt: i32, seconds: i64) -> WorkflowTaskAttempt {
    WorkflowTaskAttempt {
        started_event_id,
        attempt,
        started_time: Some(Timestamp { seconds, nanos: 0 }),
    }
}

/// Sets the text ids of `producer` to a namespace, a Workflow id, a run id, and an Activity id or
/// the id of a client. A kind takes the ids that it has.
pub(crate) fn set_ids(producer: &mut Producer, ids: [&str; 4]) {
    let [namespace, workflow_id, run_id, other] = ids.map(str::to_string);
    match producer.kind.as_mut().expect("The Producer has a kind") {
        Kind::Workflow(of) => {
            (of.namespace, of.workflow_id, of.run_id) = (namespace, workflow_id, run_id);
        }
        Kind::LocalActivity(of) => {
            (of.namespace, of.workflow_id, of.run_id) = (namespace, workflow_id, run_id);
            of.activity_id = other;
        }
        Kind::WorkflowActivity(of) => {
            (of.namespace, of.workflow_id, of.run_id) = (namespace, workflow_id, run_id);
            of.activity_id = other;
        }
        Kind::StandaloneActivity(of) => {
            (of.namespace, of.activity_id, of.run_id) = (namespace, other, run_id);
        }
        Kind::Client(of) => (of.namespace, of.id) = (namespace, other),
    }
}

/// Returns a Producer of `kind` with each of its text ids set.
pub(crate) fn producer(kind: Kind) -> Producer {
    let mut producer = Producer { kind: Some(kind) };
    set_ids(&mut producer, ["n", "w", "r", "a"]);
    producer
}

pub(crate) fn workflow(workflow_task_id: i64, attempt: Option<WorkflowTaskAttempt>) -> Producer {
    producer(Kind::Workflow(WorkflowProducer {
        workflow_task_id,
        attempt,
        ..Default::default()
    }))
}

pub(crate) fn local_activity(seq: u32, task: WorkflowTaskAttempt, attempt_number: i32) -> Producer {
    producer(Kind::LocalActivity(LocalActivityProducer {
        seq,
        attempt: Some(LocalActivityAttempt {
            task: Some(task),
            attempt: attempt_number,
        }),
        ..Default::default()
    }))
}

fn activity_attempt(seconds: i64, nanos: i32, attempt_number: i32) -> Option<ActivityAttempt> {
    Some(ActivityAttempt {
        attempt_scheduled_time: Some(Timestamp { seconds, nanos }),
        attempt: attempt_number,
    })
}

pub(crate) fn activity(seconds: i64, nanos: i32, attempt_number: i32) -> Producer {
    producer(Kind::WorkflowActivity(WorkflowActivityProducer {
        attempt: activity_attempt(seconds, nanos, attempt_number),
        ..Default::default()
    }))
}

/// Returns `producer`, which is a Producer of a Workflow's Activity, with the given scheduled event
/// id.
pub(crate) fn with_scheduled_event_id(mut producer: Producer, id: i64) -> Producer {
    match producer.kind.as_mut() {
        Some(Kind::WorkflowActivity(of)) => of.scheduled_event_id = id,
        kind => panic!("{kind:?} isn't a Workflow's Activity"),
    }
    producer
}

pub(crate) fn standalone_activity(seconds: i64, nanos: i32, attempt_number: i32) -> Producer {
    producer(Kind::StandaloneActivity(StandaloneActivityProducer {
        attempt: activity_attempt(seconds, nanos, attempt_number),
        ..Default::default()
    }))
}

pub(crate) fn client() -> Producer {
    producer(Kind::Client(ClientProducer::default()))
}
