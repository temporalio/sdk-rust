use crate::{
    AppendError, CreateError, DescribeError, ReadError,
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
/// Return [`AnyReason::StoreUnavailable`](crate::AnyReason::StoreUnavailable) from a create, a
/// describe or a read for an outage that a retry may resolve. A Store retries an append through an
/// outage instead (see [`Self::append_records`]). A read outage at the read limit or final check
/// fails the Workflow Task.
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
/// - An append has a complete Producer, at least one Record and a body for each Record. A
///   Workflow Producer has a `sequence` of 1 or more, and any other Producer has 0.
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
    /// 2. If the nonempty `request_id` matches a batch that the Store remembers, return its
    ///    original response. Do not compare the Records or extend Retention.
    /// 3. A Store that fences must reject an older attempt after a newer one wrote. Return
    ///    [`AppendReason::Fenced`](crate::AppendReason::Fenced).
    /// 4. For a Workflow Producer, follow the `sequence` rule below.
    /// 5. Otherwise write the batch and restart Retention.
    ///
    /// # Repeated appends
    ///
    /// A Store gets an append a second time in three cases:
    ///
    /// - The Store sends its own request again, for example through an outage. The request id
    ///   identifies the batch. Remember the request ids of the batches that the Store can still
    ///   send again, with their responses.
    /// - Core replays a Workflow, for example on a new Worker, and sends an append again that
    ///   History has no result for. The append has the same Producer, attempt and `sequence` as in
    ///   the first run. This can be long after the first try, so the `sequence` identifies the
    ///   batch.
    /// - Core sends an append again after the Store returned an error for it. The append has the
    ///   same request id, Producer, attempt and `sequence`.
    ///
    /// No other caller sends an append again. An empty request id matches no batch.
    ///
    /// # The `sequence` rule
    ///
    /// The `sequence` of a Workflow Producer's append is its position among the appends of its
    /// Workflow Task attempt to the Stream, starting at 1. For each attempt on a Stream, keep the
    /// first and the highest `sequence` that the Store wrote, and the offset of the batch with the
    /// highest one.
    ///
    /// - If the Store has no values for the attempt, write the batch.
    /// - If the `sequence` is one more than the highest, write the batch.
    /// - If the `sequence` is from the first to the highest, the Store wrote the batch before.
    ///   Write nothing and return success. Return the kept offset for the highest `sequence`, and
    ///   an empty offset for a lower one.
    /// - For any other `sequence`, return
    ///   [`AppendReason::OutOfSequence`](crate::AppendReason::OutOfSequence).
    ///
    /// The batches that a Store wrote for an attempt then have no missing `sequence` between
    /// them. The first one can have a `sequence` above 1. A run that starts with a Workflow reset
    /// is a new Producer, and it sends only the appends that History has no result for.
    ///
    /// Keep the values until the Store's retention of an idle Producer ends. A Store that fences
    /// can keep them for the newest attempt only, because it refuses the older attempts.
    ///
    /// # Concurrent calls
    ///
    /// Core calls this method for an append of Workflow code after the Store wrote each earlier
    /// append of the run to the Stream. The exception is one Workflow Task attempt: after the Store
    /// wrote one of its appends, Core makes the calls for the rest of that attempt without waiting
    /// for the results. If a call returns an error, Core makes the same call again later, and it
    /// makes no new call for a later append of the run to the Stream until the Store wrote that
    /// one. A Store handles these cases:
    ///
    /// - Order: Write the calls for one Stream in the order of the calls. The order is fixed when
    ///   the caller calls this method, not when it first polls the future.
    /// - Batching: A Store can send several waiting calls in one request. It still recognizes a
    ///   repeat of each call by itself, by its request id or its `sequence`, because a replay can
    ///   send the same appends again in other groups.
    /// - Refusal: Return the refusal for one call, and continue with the calls after it. Keep
    ///   nothing about the refused call, not its request id and not its `sequence`, because Core
    ///   makes the call again with the same values. If the Store already wrote a call of the same
    ///   Workflow Task attempt to the Stream, the `sequence` rule then refuses the later ones, and
    ///   Core makes those calls again after the refused one.
    /// - Outage: Keep the waiting calls and retry them. Their futures stay pending until the Store
    ///   writes or refuses them. If the Store returned `StoreUnavailable` instead, a later call
    ///   could reach the Stream before an earlier one, so `StreamRuntime::append_records` turns
    ///   that error into `StoreCorrupt`.
    /// - Drop: If the caller drops the future of a call, don't write that call, unless the Store
    ///   already sent the request for it. Core drops the calls of a run newest first, so the Store
    ///   doesn't write a later call without the earlier ones.
    ///
    /// A Store that doesn't batch can queue each call for its Stream when the caller makes the
    /// call, and keep the call in that queue while it retries.
    fn append_records<'a>(
        &'a self,
        request: &'a AppendRecordsRequest,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<AppendRecordsResponse, AppendError>>;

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
