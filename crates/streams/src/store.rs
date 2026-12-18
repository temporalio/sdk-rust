use crate::{
    AppendConsumer, AppendError, AppendQueue, CreateError, DescribeError, ReadError,
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, ReadRecordsRequest, ReadRecordsResponse,
    },
};
use futures_util::future::BoxFuture;

/// A Store for Temporal Streams. The SDK resolves a Stream ref to a Store and passes it the
/// Stream id. A Nexus operation carries the create or append request id in its envelope. These
/// methods take it as a separate argument. See the [Store request and response messages][wire].
///
/// Each method borrows its request for the duration of the call, so a caller that resends an
/// append doesn't copy its Records for every try. A Store that needs the request after the call
/// returns, such as in a spawned task, clones what it keeps.
///
/// [wire]: https://github.com/temporalio/api/tree/34151f8/temporal/api/streamservice/v1
///
/// # Record order
///
/// Write the entire batch atomically. Keep its Records consecutive and in request order.
/// Each Record has a nonempty offset. Offsets sort bytewise and fit in
/// [`MAX_OFFSET_BYTES`](crate::ids::MAX_OFFSET_BYTES). After a call returns an offset, no append
/// may insert a Record at or before it, including an append in flight when the call returned.
/// Keep each Record unchanged until its Stream expires.
///
/// [`producer_key`](crate::attempt::producer_key) identifies a Producer.
/// [`attempt_key`](crate::attempt::attempt_key) identifies and orders attempts of that Producer.
/// Each Workflow Task has its own Producer. Its retries can replace earlier attempts' output
/// for readers while preserving output from other Workflow Tasks.
/// A Store may fence older attempts. Always keep the Producer and attempt with the Record.
///
/// # Concurrent calls and failures
///
/// A waiting read must let other calls append. A caller can drop a future at any await. The call
/// may still take effect. Handle a resend even when the first try is still running. Reuse a
/// connection only after consuming its pending response.
///
/// Return [`AnyReason::StoreUnavailable`](crate::AnyReason::StoreUnavailable) for an outage that
/// a later try may resolve. For a Store that declines [`Self::consume_appends`], Core resends the
/// appends of Workflow code through an outage, and refuses an append only once the outage has
/// lasted a deadline and a `FlushStream` of Workflow code waits for it. A read outage at the read
/// limit or final check fails the Workflow Task.
///
/// # Runtime checks
///
/// [`StreamRuntime`](crate::StreamRuntime) checks each request before dispatch. A Store can rely
/// on these properties when called through the runtime.
///
/// - A Stream id has 1 to [`MAX_STREAM_ID_BYTES`](crate::ids::MAX_STREAM_ID_BYTES) bytes.
///   Request ids have no length limit.
/// - A read has a valid offset length, nonnegative page limits and a nonnegative wait.
/// - A create has a known conflict policy.
/// - An append has a complete Producer, at least one Record and a body for each Record.
///   [`StoreLimits::validate_append`](crate::record::StoreLimits::validate_append) checks the
///   Producer and the caller's size limits. A Store with lower limits must check its own.
///
/// The runtime checks response offsets and the presence of a body and Producer on each Record
/// it returns. A malformed response gives [`StoreCorrupt`](crate::AnyReason::StoreCorrupt).
/// A Record over the caller's limit gives [`Unsupported`](crate::AnyReason::Unsupported).
/// The Store remains responsible for guarantees that span calls, including resend detection
/// and returning every Record in order.
pub trait StreamStore: Send + Sync + 'static {
    /// Create a Stream and return `created = true`. For an existing id, check these cases in order.
    ///
    /// 1. If the Stream has expired, return [`Expired`](crate::CreateReason::Expired).
    /// 2. If the nonempty `request_id` matches the original create, return `created = true` again.
    /// 3. With `UseExisting`, return `created = false`. With `Fail` or no policy, return
    ///    [`CreateReason::AlreadyExists`](crate::CreateReason::AlreadyExists).
    ///
    /// A Store may eventually forget an expired Stream. Calls then return `NotFound` and a new
    /// create can succeed.
    fn create_stream<'a>(
        &'a self,
        request: &'a CreateStreamRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<CreateStreamResponse, CreateError>>;

    /// Append one batch from one Producer. Return its last Record's offset, or leave it empty.
    ///
    /// 1. Return [`AppendReason::NotFound`](crate::AppendReason::NotFound) or
    ///    [`AppendReason::Expired`](crate::AppendReason::Expired) for a missing or expired Stream.
    /// 2. If the Producer, attempt and nonempty `request_id` match a batch that the Store
    ///    remembers, return its original response. Do not compare the Records or extend Retention.
    /// 3. A Store that fences must reject an older attempt after a newer one wrote. Return
    ///    [`AppendReason::Fenced`](crate::AppendReason::Fenced).
    /// 4. Otherwise write the batch and restart Retention.
    ///
    /// For a Workflow Producer, remember the request ids of its latest attempt on each Stream,
    /// with their last offsets, until a later attempt of that Producer writes or the Store's
    /// retention of an idle Producer ends. After one Worker replaced another, Core sends the
    /// appends of an attempt again with their request ids, and it can be any of them. For any
    /// other Producer, keep a configurable window of recent batches per Stream, which should
    /// hold more than one batch. A retry outside that window can write again. An empty request
    /// id always bypasses resend detection.
    fn append_records<'a>(
        &'a self,
        request: &'a AppendRecordsRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>>;

    /// Takes over the appends to one Stream, or gives `queue` back. A Store that takes it chooses
    /// how to write the appends, for example several of one Producer in one request, and how to
    /// retry. [`AppendQueue`] has the contract of a consumer.
    ///
    /// The caller polls the returned future, so spawn nothing for it. The caller stops it by
    /// dropping the future. The default gives the queue back, and the caller then writes the
    /// appends with [`Self::append_records`].
    fn consume_appends<'a>(&'a self, queue: AppendQueue) -> AppendConsumer<'a> {
        AppendConsumer::Declined(queue)
    }

    /// Read one page after `after_offset`. Return the Records in Stream order with the body and
    /// Producer of each append.
    ///
    /// Respect `max_records` and `max_bytes` when set. Zero leaves the limit to the Store. Keep
    /// the first Record even if it alone exceeds `max_bytes`. The runtime counts the encoded
    /// Record with its field tag and length. It trims excess Records and may request an extra
    /// Record to learn whether another page is ready.
    ///
    /// Resume after the last returned Record. An empty page leaves `after_offset` unchanged.
    /// Accept any offset returned by a read, append or describe. Return
    /// [`ReadReason::OffsetTooHigh`](crate::ReadReason::OffsetTooHigh) only for an offset beyond
    /// the end of the Stream.
    ///
    /// If no Record is ready, wait for a Record or until `wait` expires. With zero or no wait,
    /// return immediately.
    fn read_records<'a>(
        &'a self,
        request: &'a ReadRecordsRequest,
    ) -> BoxFuture<'a, Result<ReadRecordsResponse, ReadError>>;

    /// Return an empty `last_offset` for an empty Stream. Otherwise return the newest Record's
    /// offset.
    fn describe_stream<'a>(
        &'a self,
        request: &'a DescribeStreamRequest,
    ) -> BoxFuture<'a, Result<DescribeStreamResponse, DescribeError>>;
}
