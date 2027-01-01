use crate::{
    AnyError, AnyReason, AppendError, CreateError, DescribeError, ReadError, StreamError,
    StreamStore, WatchError,
    ids::{MAX_OFFSET_BYTES, validate_offset, validate_stream_id},
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, DueWatch, DueWatchesRequest,
        ReadRecordsRequest, ReadRecordsResponse, RemoveWatchesRequest, RemoveWatchesResponse,
        StreamIdConflictPolicy,
    },
    record::{StoreLimits, field_len},
};
use futures_util::{
    StreamExt,
    future::ready,
    stream::{BoxStream, once},
};
use prost::Message;
use prost_types::Duration;
use std::{fmt, sync::Arc};

/// Validates requests to a [`StreamStore`] and its individual responses against the Store
/// contract and the caller's [`StoreLimits`]. An SDK picks the runtime by the Store name of a
/// Stream ref and passes the Stream id. Set a deadline at the call site if needed.
///
/// An SDK uses the limits from its Stream config. A Store can wrap itself in a runtime with
/// [`StoreLimits::UNBOUNDED`] to validate requests independently of the caller's config.
pub struct StreamRuntime {
    store: Arc<dyn StreamStore>,
    limits: StoreLimits,
}

impl fmt::Debug for StreamRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamRuntime")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl StreamRuntime {
    /// Creates a runtime that calls `store`, and that refuses a batch or a Record over `limits`.
    pub fn new(store: Arc<dyn StreamStore>, limits: StoreLimits) -> Self {
        Self { store, limits }
    }

    /// Returns the limits of a batch and a Record.
    pub fn limits(&self) -> &StoreLimits {
        &self.limits
    }

    /// Returns true if `other` calls the same Store object.
    pub fn same_store(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.store, &other.store)
    }

    /// Create a Stream under the Store's [conflict and retry rules](StreamStore::create_stream).
    pub async fn create_stream(
        &self,
        request: &CreateStreamRequest,
        request_id: &str,
    ) -> Result<CreateStreamResponse, CreateError> {
        validate_stream_id(&request.stream_id)?;
        let policy = request.id_conflict_policy;
        if StreamIdConflictPolicy::try_from(policy).is_err() {
            return Err(StreamError::invalid_argument(format!(
                "The conflict policy {policy} is unknown"
            )));
        }
        let created = self.store.create_stream(request, request_id).await?;
        if !created.created && policy != StreamIdConflictPolicy::UseExisting as i32 {
            return Err(StreamError::store_corrupt(
                "The Store returned an existing Stream without the UseExisting policy",
            ));
        }
        Ok(created)
    }

    /// Appends a batch of at least one Record from one Producer.
    ///
    /// This method calls the Store before it returns the future, and not at the first poll. So
    /// concurrent appends to one Stream stay in call order, even if the caller polls their futures
    /// in another order.
    ///
    /// Give each batch a unique `request_id`, also across Producers and attempts, because a Store
    /// compares only the id. A Store has to remember the id only while it can still retry the
    /// request itself. If a client or an Activity appends a batch again, the Store can write it
    /// twice. The Records of a Workflow Producer have positions that start at `sequence`, so the
    /// Store recognizes the ones that Core sends again.
    ///
    /// A Store retries an append through an outage. If it returns `StoreUnavailable` instead, the
    /// runtime returns [`AnyReason::StoreCorrupt`]. The runtime also returns `StoreCorrupt` for an
    /// invalid response. The batch can be in the Stream then, because the runtime checks the
    /// response after the write.
    pub fn append_records<'a>(
        &'a self,
        request: &'a AppendRecordsRequest,
        request_id: &'a str,
    ) -> impl Future<Output = Result<AppendRecordsResponse, AppendError>> + Send + 'a {
        let appended = self
            .limits
            .validate_append(request)
            .map(|()| self.store.append_records(request, request_id));
        async move {
            let appended = appended?.await.map_err(|error| {
                if error.reason != AnyReason::StoreUnavailable.into() {
                    return error;
                }
                StreamError::store_corrupt(format!(
                    "The Store returned StoreUnavailable for an append instead of retrying it: {}",
                    error.message
                ))
            })?;
            // The offset is optional. A flush returns the last one the Store set, so only check
            // it when the Store set one.
            if !appended.last_offset.is_empty() {
                validate_offset(
                    &appended.last_offset,
                    "An offset from the Store",
                    AnyReason::StoreCorrupt,
                )?;
            }
            Ok(appended)
        }
    }

    /// Reads one page of Records after `after_offset`. A `max_records` or `max_bytes` of 0 leaves
    /// that size to the Store. If the Store returns more than the read asked for, the runtime trims
    /// the page to the caps of the read. The first Record is always kept, so a read makes progress
    /// whenever the Store has something to return. `max_bytes` counts each Record as the page
    /// encodes it, with the tag and the length of its field. The runtime checks only the Records
    /// that it keeps.
    ///
    /// If the request has a `watch`, the Store must return at least one Record or confirm that it
    /// keeps the watch. Otherwise the runtime returns [`AnyReason::Unsupported`].
    pub async fn read_records(
        &self,
        request: &ReadRecordsRequest,
    ) -> Result<ReadRecordsResponse, ReadError> {
        let page = self.read(request, false).await?;
        Ok(page.response)
    }

    /// Read a page and check for a Record beyond its limits. The runtime asks the Store for
    /// one extra Record. [`ReadPage::more`] is true only if the runtime trimmed a Record.
    /// Use [`Self::read_records`] when the caller does not need this information.
    pub async fn read_records_with_more(
        &self,
        request: &ReadRecordsRequest,
    ) -> Result<ReadPage, ReadError> {
        self.read(request, true).await
    }

    async fn read(
        &self,
        request: &ReadRecordsRequest,
        one_more: bool,
    ) -> Result<ReadPage, ReadError> {
        validate_stream_id(&request.stream_id)?;
        validate_offset(
            &request.after_offset,
            "The after_offset of the read",
            AnyReason::InvalidArgument,
        )?;
        if request.max_records < 0 {
            return Err(StreamError::invalid_argument(
                "max_records must be 0 or more",
            ));
        }
        if request.max_bytes < 0 {
            return Err(StreamError::invalid_argument("max_bytes must be 0 or more"));
        }
        validate_time("wait", request.wait)?;
        if let Some(watch) = &request.watch {
            let size = watch.id.len();
            if size == 0 || size > MAX_WATCH_ID_BYTES {
                return Err(StreamError::invalid_argument(format!(
                    "The id of the watch has {size} bytes, and it must have 1 to \
                     {MAX_WATCH_ID_BYTES}"
                )));
            }
            if watch.notifier.is_empty() {
                return Err(StreamError::invalid_argument("The watch has no notifier"));
            }
            if request.wait.is_some_and(|wait| wait != Duration::default()) {
                return Err(StreamError::invalid_argument(
                    "A read with a watch can't have a wait",
                ));
            }
        }
        let max_records = match request.max_records {
            0 => usize::MAX,
            max => max as usize,
        };
        let max_bytes = match request.max_bytes {
            0 => usize::MAX,
            max => usize::try_from(max).unwrap_or(usize::MAX),
        };
        let max_record_bytes = self.limits.max_record_bytes;
        let lookahead = one_more.then(|| ReadRecordsRequest {
            max_records: match request.max_records {
                0 => 0,
                max => max.saturating_add(1),
            },
            max_bytes: one_more_record_bytes(request.max_bytes, max_record_bytes),
            ..request.clone()
        });
        let page = self
            .store
            .read_records(lookahead.as_ref().unwrap_or(request))
            .await?;
        if request.watch.is_some() && page.records.is_empty() && !page.watched {
            return Err(StreamError::new(
                AnyReason::Unsupported,
                "The Store returned no Record and didn't keep the watch of the read",
            ));
        }
        fit_page(page, &request.after_offset, max_records, max_bytes)
    }

    /// Returns the due watches of one notifier. See [`StreamStore::due_watches`].
    pub fn due_watches(
        &self,
        request: &DueWatchesRequest,
    ) -> BoxStream<'static, Result<DueWatch, WatchError>> {
        let valid = validate_notifier(&request.notifier)
            .and_then(|()| validate_time("redeliver_after", request.redeliver_after));
        if let Err(error) = valid {
            return once(ready(Err(error))).boxed();
        }
        let watches = self.store.due_watches(request).map(|watch| {
            let watch = watch?;
            // The notifier sends the watch back to remove it, so a bad one would fail that call.
            validate_offset(
                &watch.after_offset,
                "The offset of a watch from the Store",
                AnyReason::StoreCorrupt,
            )?;
            Ok(watch)
        });
        watches.boxed()
    }

    /// Removes the watches that a notifier handled. See [`StreamStore::remove_watches`].
    pub async fn remove_watches(
        &self,
        request: &RemoveWatchesRequest,
    ) -> Result<RemoveWatchesResponse, WatchError> {
        validate_notifier(&request.notifier)?;
        self.store.remove_watches(request).await
    }

    /// Returns the offset of the newest Record of a Stream as `last_offset`.
    pub async fn describe_stream(
        &self,
        request: &DescribeStreamRequest,
    ) -> Result<DescribeStreamResponse, DescribeError> {
        validate_stream_id(&request.stream_id)?;
        let described = self.store.describe_stream(request).await?;
        validate_offset(
            &described.last_offset,
            "The last offset from the Store",
            AnyReason::StoreCorrupt,
        )?;
        Ok(described)
    }
}

/// A page of Records that a read gives its caller.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ReadPage {
    /// The Store's answer, trimmed to the caps of the read and checked.
    pub response: ReadRecordsResponse,
    /// True if the runtime trimmed at least one Record from the end of the page. If it's false, the
    /// Stream can still have more Records. The runtime asks the Store for one extra Record of up to
    /// `max_record_bytes`, so the Store can leave out a larger one.
    pub more: bool,
}

/// Maximum length of the id of a watch in bytes. Core builds the id from a Workflow id and a run
/// id, and the server limits a Workflow id to 1,000 bytes by default.
const MAX_WATCH_ID_BYTES: usize = 1100;

fn validate_notifier(notifier: &str) -> Result<(), AnyError> {
    if notifier.is_empty() {
        return Err(StreamError::invalid_argument("The request has no notifier"));
    }
    Ok(())
}

fn validate_time(field: &str, time: Option<Duration>) -> Result<(), AnyError> {
    let Some(Duration { seconds, nanos }) = time else {
        return Ok(());
    };
    if seconds < 0 || nanos < 0 {
        return Err(StreamError::invalid_argument(format!(
            "{field} must be 0 or more"
        )));
    }
    if seconds > 315_576_000_000 || nanos >= 1_000_000_000 {
        return Err(StreamError::invalid_argument(format!(
            "{field} exceeds the protobuf Duration range"
        )));
    }
    Ok(())
}

// The extra budget lets a full page include one more Record.
// Saturation avoids zero, which would remove the Store's limit.
fn one_more_record_bytes(max_bytes: i64, max_record_bytes: usize) -> i64 {
    if max_bytes == 0 {
        return 0;
    }
    let record = max_record_bytes.saturating_add(field_len(MAX_OFFSET_BYTES));
    let field = record.saturating_add(1 + prost::length_delimiter_len(record));
    max_bytes.saturating_add(i64::try_from(field).unwrap_or(i64::MAX))
}

fn fit_page(
    mut page: ReadRecordsResponse,
    after_offset: &[u8],
    max_records: usize,
    max_bytes: usize,
) -> Result<ReadPage, ReadError> {
    // The trim comes first, so a Record that the caller doesn't get can't fail the read.
    let mut bytes = 0;
    let mut keep = 0;
    for record in page.records.iter().take(max_records) {
        bytes += field_len(record.encoded_len());
        if keep > 0 && bytes > max_bytes {
            break;
        }
        keep += 1;
    }
    let more = keep < page.records.len();
    page.records.truncate(keep);
    let mut newest = after_offset;
    for (at, record) in page.records.iter().enumerate() {
        if record.offset.is_empty() {
            return Err(StreamError::store_corrupt(
                "The Store gave a Record with no offset",
            ));
        }
        validate_offset(
            &record.offset,
            "An offset from the Store",
            AnyReason::StoreCorrupt,
        )?;
        if record.offset.as_slice() <= newest {
            return Err(StreamError::store_corrupt(if at == 0 {
                "The Store gave a first Record with an offset that is not higher than the \
                 after_offset of the read"
                    .to_string()
            } else {
                format!(
                    "The Store gave Record {at} with an offset that is not higher than the one \
                     before it"
                )
            }));
        }
        // A later version of the API can add a kind of Producer, which this build decodes as a
        // Producer with no kind. So only a Record with no Producer at all breaks the contract.
        if record.producer.is_none() || record.body.is_none() {
            return Err(StreamError::store_corrupt(format!(
                "The Store gave Record {at} with no Producer or no body"
            )));
        }
        newest = &record.offset;
    }
    Ok(ReadPage {
        response: page,
        more,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AnyError, AppendReason,
        proto::{AppendRecord, DueWatch, StreamRecord, StreamWatch},
        record::DEFAULT_MAX_RECORD_BYTES,
        test_store::{Received, Scripted, client, runtime, task, workflow},
    };
    use std::fmt::Debug;
    use temporalio_common::protos::temporal::api::common::v1::Payload;

    fn record() -> AppendRecord {
        AppendRecord {
            body: Some(Payload::default()),
        }
    }

    fn valid_create() -> CreateStreamRequest {
        CreateStreamRequest {
            stream_id: "s".to_string(),
            id_conflict_policy: StreamIdConflictPolicy::UseExisting as i32,
        }
    }

    fn valid_append() -> AppendRecordsRequest {
        AppendRecordsRequest {
            stream_id: "s".to_string(),
            producer: Some(workflow(0, Some(task(3, 1, 0)))),
            records: vec![record(); 2],
            sequence: 1,
        }
    }

    fn valid_read() -> ReadRecordsRequest {
        ReadRecordsRequest {
            stream_id: "s".to_string(),
            ..Default::default()
        }
    }

    fn watching_read() -> ReadRecordsRequest {
        ReadRecordsRequest {
            watch: Some(StreamWatch {
                id: "w/r".to_string(),
                notifier: "n".to_string(),
            }),
            ..valid_read()
        }
    }

    fn valid_due() -> DueWatchesRequest {
        DueWatchesRequest {
            notifier: "n".to_string(),
            ..Default::default()
        }
    }

    fn valid_describe() -> DescribeStreamRequest {
        DescribeStreamRequest {
            stream_id: "s".to_string(),
        }
    }

    fn seconds(seconds: i64) -> Option<prost_types::Duration> {
        Some(prost_types::Duration { seconds, nanos: 0 })
    }

    fn page(offsets: &[&str]) -> ReadRecordsResponse {
        let record = |offset: &&str| StreamRecord {
            producer: Some(client()),
            body: Some(Payload::default()),
            offset: offset.as_bytes().to_vec(),
        };
        ReadRecordsResponse {
            records: offsets.iter().map(record).collect(),
            watched: false,
        }
    }

    fn expect<T, R>(result: Result<T, StreamError<R>>, answer: T, corrupt: Option<&str>)
    where
        T: PartialEq + Debug,
        R: From<AnyReason> + PartialEq + Debug,
    {
        match corrupt {
            None => assert_eq!(result, Ok(answer)),
            Some(message) => assert_eq!(result, Err(StreamError::store_corrupt(message))),
        }
    }

    // Checks that the runtime calls the Store before the first poll of the future. The Store writes
    // concurrent appends to one Stream in call order, so that order can't depend on the polls.
    #[test]
    fn an_append_calls_the_store_before_its_first_poll() {
        let (store, runtime) = runtime();
        let request = valid_append();
        let unpolled = runtime.append_records(&request, "r");
        assert_eq!(*store.received.lock(), [Received::Append]);
        drop(unpolled);
    }

    #[tokio::test]
    async fn a_bad_request_fails_before_the_store() {
        let store = Arc::new(Scripted::default());
        let limits = StoreLimits::default().with_max_batch_records(2);
        let runtime = StreamRuntime::new(store.clone(), limits.unwrap());
        let create = async |change: fn(&mut CreateStreamRequest)| {
            let mut request = valid_create();
            change(&mut request);
            runtime
                .create_stream(&request, "r")
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        };
        let append = async |change: fn(&mut AppendRecordsRequest)| {
            let mut request = valid_append();
            change(&mut request);
            runtime
                .append_records(&request, "r")
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        };
        let read = async |change: fn(&mut ReadRecordsRequest)| {
            let mut request = valid_read();
            change(&mut request);
            runtime
                .read_records(&request)
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        };
        let describe = async |change: fn(&mut DescribeStreamRequest)| {
            let mut request = valid_describe();
            change(&mut request);
            runtime
                .describe_stream(&request)
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        };
        let watching = async |change: fn(&mut ReadRecordsRequest)| {
            let mut request = watching_read();
            change(&mut request);
            runtime
                .read_records(&request)
                .await
                .map(drop)
                .map_err(|e| e.to_string())
        };
        let due = async |change: fn(&mut DueWatchesRequest)| {
            let mut request = valid_due();
            change(&mut request);
            let watch = runtime.due_watches(&request).next().await.unwrap();
            watch.map(drop).map_err(|e| e.to_string())
        };
        let remove = async || {
            let removed = runtime.remove_watches(&Default::default()).await;
            removed.map(drop).map_err(|e| e.to_string())
        };
        let invalid = |message: &str| AnyError::invalid_argument(message).to_string();
        let no_id = || invalid("The Stream id is empty");
        let cases = [
            (create(|r| r.stream_id.clear()).await, no_id()),
            (
                create(|r| r.id_conflict_policy = 99).await,
                invalid("The conflict policy 99 is unknown"),
            ),
            (append(|r| r.stream_id.clear()).await, no_id()),
            (
                append(|r| r.producer = None).await,
                invalid("The request has no Producer"),
            ),
            (
                append(|r| r.producer = Some(workflow(0, None))).await,
                invalid("The Producer has no Workflow Task attempt"),
            ),
            (
                append(|r| r.sequence = 0).await,
                invalid(
                    "The append of a Workflow Producer has the sequence 0, and it must be 1 or \
                     more",
                ),
            ),
            (
                append(|r| r.producer = Some(client())).await,
                invalid("The append has the sequence 1, and only a Workflow Producer sets one"),
            ),
            (
                append(|r| r.records.clear()).await,
                invalid("The batch has no Record"),
            ),
            (
                append(|r| r.records[1].body = None).await,
                invalid("Record 1 of the batch has no body"),
            ),
            (
                append(|r| r.records.push(record())).await,
                AppendError::operation(
                    AppendReason::TooLarge,
                    "The batch has 3 Records, more than 2",
                )
                .to_string(),
            ),
            (read(|r| r.stream_id.clear()).await, no_id()),
            (
                read(|r| r.after_offset = vec![0; 1025]).await,
                invalid("The after_offset of the read has 1025 bytes, more than 1024"),
            ),
            (
                read(|r| r.max_records = -1).await,
                invalid("max_records must be 0 or more"),
            ),
            (
                read(|r| r.max_bytes = -1).await,
                invalid("max_bytes must be 0 or more"),
            ),
            (
                read(|r| r.wait = seconds(-1)).await,
                invalid("wait must be 0 or more"),
            ),
            (
                read(|r| {
                    r.wait = Some(prost_types::Duration {
                        seconds: 0,
                        nanos: 1_000_000_000,
                    })
                })
                .await,
                invalid("wait exceeds the protobuf Duration range"),
            ),
            (
                read(|r| r.wait = seconds(315_576_000_001)).await,
                invalid("wait exceeds the protobuf Duration range"),
            ),
            (describe(|r| r.stream_id.clear()).await, no_id()),
            (
                watching(|r| r.wait = seconds(1)).await,
                invalid("A read with a watch can't have a wait"),
            ),
            (
                watching(|r| r.watch.as_mut().unwrap().id = "a".repeat(1101)).await,
                invalid("The id of the watch has 1101 bytes, and it must have 1 to 1100"),
            ),
            (
                watching(|r| r.watch.as_mut().unwrap().notifier.clear()).await,
                invalid("The watch has no notifier"),
            ),
            (
                due(|r| r.notifier.clear()).await,
                invalid("The request has no notifier"),
            ),
            (
                due(|r| r.redeliver_after = seconds(-1)).await,
                invalid("redeliver_after must be 0 or more"),
            ),
            (remove().await, invalid("The request has no notifier")),
        ];
        for (result, error) in cases {
            assert_eq!(result, Err(error));
        }
        assert!(store.received.lock().is_empty());

        let longest_wait = ReadRecordsRequest {
            wait: Some(prost_types::Duration {
                seconds: 315_576_000_000,
                nanos: 999_999_999,
            }),
            ..valid_read()
        };
        runtime.read_records(&longest_wait).await.unwrap();
    }

    #[tokio::test]
    async fn only_use_existing_can_return_an_existing_stream() {
        let (store, runtime) = runtime();
        for (policy, created, valid) in [
            (StreamIdConflictPolicy::Unspecified, true, true),
            (StreamIdConflictPolicy::Unspecified, false, false),
            (StreamIdConflictPolicy::Fail, true, true),
            (StreamIdConflictPolicy::Fail, false, false),
            (StreamIdConflictPolicy::UseExisting, true, true),
            (StreamIdConflictPolicy::UseExisting, false, true),
        ] {
            store.answers.lock().created = CreateStreamResponse { created };
            let request = CreateStreamRequest {
                id_conflict_policy: policy.into(),
                ..valid_create()
            };
            let result = runtime.create_stream(&request, "r").await;
            if valid {
                assert_eq!(result.unwrap(), CreateStreamResponse { created });
            } else {
                assert_eq!(result.unwrap_err().reason, AnyReason::StoreCorrupt.into());
            }
        }
    }

    #[tokio::test]
    async fn a_lookahead_adds_one_record_without_overflowing_the_caps() {
        let store = Arc::new(Scripted::default());
        let runtime = StreamRuntime::new(store.clone(), StoreLimits::UNBOUNDED);
        let bounded = StreamRuntime::new(store.clone(), StoreLimits::default());
        for (runtime, max_records, max_bytes, store_records, store_bytes) in [
            // The lookahead must fit the largest Record, including its offset.
            (&bounded, 3, 7, 4, 7 + 1_573_895),
            (&runtime, 0, 0, 0, 0),
            (&runtime, 0, 1, 0, i64::MAX),
            (&runtime, 1, 0, 2, 0),
            (&runtime, i32::MAX - 1, i64::MAX - 1, i32::MAX, i64::MAX),
            (&runtime, i32::MAX, i64::MAX, i32::MAX, i64::MAX),
        ] {
            let read = ReadRecordsRequest {
                max_records,
                max_bytes,
                ..valid_read()
            };
            runtime.read_records_with_more(&read).await.unwrap();
            let Some(Received::Read(sent)) = store.received.lock().pop() else {
                panic!("expected a Store read");
            };
            assert_eq!(
                (sent.max_records, sent.max_bytes),
                (store_records, store_bytes)
            );
        }
    }

    #[tokio::test]
    async fn a_page_keeps_its_first_record_and_ends_at_the_first_cap_it_reaches() {
        let (store, runtime) = runtime();
        let mut answer = page(&["a", "b", "c"]);
        answer.records[1].body.as_mut().unwrap().data = vec![0; 128];
        let first_two = ReadRecordsResponse {
            records: answer.records[..2].to_vec(),
            watched: false,
        };
        let bytes = first_two.encoded_len() as i64;
        store.answers.lock().page = answer.clone();
        for (max_records, max_bytes, count, more) in [
            (0, 0, 3, false),
            (3, 0, 3, false),
            (0, 1, 1, true),
            (3, bytes - 1, 1, true),
            (3, bytes, 2, true),
            (3, bytes + 1, 2, true),
            (1, bytes, 1, true),
        ] {
            let read = ReadRecordsRequest {
                max_records,
                max_bytes,
                ..valid_read()
            };
            let response = ReadRecordsResponse {
                records: answer.records[..count].to_vec(),
                watched: false,
            };
            assert_eq!(runtime.read_records(&read).await, Ok(response.clone()));
            assert_eq!(
                runtime.read_records_with_more(&read).await,
                Ok(ReadPage { response, more })
            );
        }

        store.answers.lock().page = page(&[]);
        let empty = runtime.read_records_with_more(&valid_read()).await.unwrap();
        assert_eq!(
            empty,
            ReadPage {
                response: page(&[]),
                more: false
            }
        );
    }

    #[tokio::test]
    async fn a_discarded_record_cannot_fail_a_read() {
        let (store, runtime) = runtime();
        let read = ReadRecordsRequest {
            max_records: 1,
            ..valid_read()
        };
        let mut answer = page(&["a", "b"]);
        answer.records[1].body = None;
        store.answers.lock().page = answer;
        let response = page(&["a"]);
        assert_eq!(runtime.read_records(&read).await, Ok(response.clone()));
        assert_eq!(
            runtime.read_records_with_more(&read).await,
            Ok(ReadPage {
                response,
                more: true
            })
        );
        assert!(runtime.read_records_with_more(&valid_read()).await.is_err());
    }

    // Checks that the runtime refuses an empty page for a read with a watch if the Store didn't
    // keep the watch. A Store that doesn't know watches ignores the field and returns such a page.
    // Core would then stop reading, and the next append wouldn't wake the run.
    #[tokio::test]
    async fn a_read_with_a_watch_returns_a_record_or_the_store_keeps_the_watch() {
        let (store, runtime) = runtime();
        let unsupported = StreamError::new(
            AnyReason::Unsupported,
            "The Store returned no Record and didn't keep the watch of the read",
        );
        for (offsets, watched, valid) in [
            (&["a"][..], false, true),
            (&[], true, true),
            (&[], false, false),
        ] {
            let answer = ReadRecordsResponse {
                watched,
                ..page(offsets)
            };
            store.answers.lock().page = answer.clone();
            let expected = if valid {
                Ok(answer)
            } else {
                Err(unsupported.clone())
            };
            assert_eq!(runtime.read_records(&watching_read()).await, expected);
        }
    }

    // Checks that the runtime turns `StoreUnavailable` for an append into `StoreCorrupt`, because a
    // Store must retry an append through an outage. The runtime passes each other refusal through.
    #[tokio::test]
    async fn an_outage_that_the_store_returns_for_an_append_is_corrupt() {
        let (store, runtime) = runtime();
        for reason in enum_iterator::all::<AppendReason>() {
            let refusal = StreamError::new(reason, "Refused");
            store.answers.lock().refusal = Some(refusal.clone());
            let expected = if reason == AnyReason::StoreUnavailable.into() {
                StreamError::store_corrupt(
                    "The Store returned StoreUnavailable for an append instead of retrying it: \
                     Refused",
                )
            } else {
                refusal
            };
            let result = runtime.append_records(&valid_append(), "r").await;
            assert_eq!(result, Err(expected), "{reason:?}");
        }
    }

    #[tokio::test]
    async fn an_answer_that_breaks_the_contract_is_corrupt() {
        let (store, runtime) = runtime();
        let longest = "a".repeat(1024);
        let long = "a".repeat(1025);
        let long_offset = "An offset from the Store has 1025 bytes, more than 1024";
        let long_last = "The last offset from the Store has 1025 bytes, more than 1024";
        let first = "The Store gave a first Record with an offset that is not higher than the \
                     after_offset of the read";
        let second = "The Store gave Record 1 with an offset that is not higher than the one \
                      before it";
        let incomplete = "The Store gave Record 1 with no Producer or no body";
        let broken = |change: fn(&mut StreamRecord)| {
            let mut answer = page(&["a", "b"]);
            change(&mut answer.records[1]);
            answer
        };
        let large = broken(|r| r.body.as_mut().unwrap().data = vec![0; DEFAULT_MAX_RECORD_BYTES]);
        let reads = [
            ("", page(&["a", "b"]), None),
            ("a", page(&["b"]), None),
            ("m", page(&[]), None),
            ("", page(&[&longest]), None),
            (
                "",
                broken(|r| r.producer.as_mut().unwrap().kind = None),
                None,
            ),
            (
                "",
                page(&[""]),
                Some("The Store gave a Record with no offset"),
            ),
            ("", page(&[&long]), Some(long_offset)),
            ("a", page(&["a"]), Some(first)),
            ("", page(&["b", "a"]), Some(second)),
            ("", page(&["a", "a"]), Some(second)),
            ("", broken(|r| r.producer = None), Some(incomplete)),
            ("", broken(|r| r.body = None), Some(incomplete)),
            // The limit for a Record is for appends only.
            ("", large, None),
        ];
        for (after_offset, answer, corrupt) in reads {
            store.answers.lock().page = answer.clone();
            let read = ReadRecordsRequest {
                after_offset: after_offset.as_bytes().to_vec(),
                ..valid_read()
            };
            expect(runtime.read_records(&read).await, answer, corrupt);
        }
        let appends = [
            ("b", None),
            (longest.as_str(), None),
            // The Store may set no offset, and the runtime passes it through.
            ("", None),
            (long.as_str(), Some(long_offset)),
        ];
        for (last_offset, corrupt) in appends {
            let answer = AppendRecordsResponse {
                last_offset: last_offset.as_bytes().to_vec(),
            };
            store.answers.lock().appended = answer.clone();
            expect(
                runtime.append_records(&valid_append(), "r").await,
                answer,
                corrupt,
            );
        }
        let describes = [
            ("", None),
            (longest.as_str(), None),
            (long.as_str(), Some(long_last)),
        ];
        for (last_offset, corrupt) in describes {
            let answer = DescribeStreamResponse {
                last_offset: last_offset.as_bytes().to_vec(),
            };
            store.answers.lock().described = answer.clone();
            expect(
                runtime.describe_stream(&valid_describe()).await,
                answer,
                corrupt,
            );
        }
        let long_watch = "The offset of a watch from the Store has 1025 bytes, more than 1024";
        for (after_offset, corrupt) in [("a", None), (long.as_str(), Some(long_watch))] {
            let watch = DueWatch {
                after_offset: after_offset.as_bytes().to_vec(),
                ..Default::default()
            };
            store.answers.lock().watch = watch.clone();
            let received = runtime.due_watches(&valid_due()).next().await;
            expect(received.unwrap(), watch, corrupt);
        }
    }
}
