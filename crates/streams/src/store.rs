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
    /// A Store gets the same Records a second time in three cases:
    ///
    /// - The Store sends its own request again, for example through an outage. The request id
    ///   identifies the batch. Remember the request ids of the batches that the Store can still
    ///   send again, with their responses.
    /// - Core replays a Workflow, for example on a new Worker, and sends the Records again that
    ///   History has no result for. They have the same Producer, attempt and positions as in the
    ///   first run, but a replay can group them in other calls. This can be long after the first
    ///   try, so the positions identify the Records, not the request id.
    /// - Core makes a call again after the Store returned an error for it. The call starts at the
    ///   same Record. It can have more Records at its end, and then it has another request id.
    ///
    /// No other caller sends an append again. An empty request id matches no batch.
    ///
    /// # The `sequence` rule
    ///
    /// The `sequence` of a Workflow Producer's append is the position of its first Record among the
    /// Records that its Workflow Task attempt appends to the Stream. The first position is 1. An
    /// append with `n` Records has the positions `sequence` to `sequence + n - 1`.
    ///
    /// For each attempt on a Stream, keep the first and the last position that the Store wrote, and
    /// the offset of the Record at the last position.
    ///
    /// - If the Store has no values for the attempt, write the Records.
    /// - If the append starts at the position after the last, write the Records.
    /// - If the append starts from the first to the last position and ends after the last, write
    ///   only the Records after the last position.
    /// - If the append starts at or after the first position and ends at or before the last, write
    ///   nothing and return success. Return the kept offset if the append ends at the last
    ///   position, and an empty offset if it ends before.
    /// - For any other append, return
    ///   [`AppendReason::OutOfSequence`](crate::AppendReason::OutOfSequence). It starts before the
    ///   first position, or it leaves a gap after the last.
    ///
    /// For example, the Store wrote the positions 1 to 3 of an attempt, and the Worker crashed
    /// before History had the result. The next Worker sends the positions 1 to 6 in one call. The
    /// Store writes only the Records at the positions 4 to 6.
    ///
    /// The Records that a Store wrote for an attempt then have no missing position between them.
    /// The first one can have a position above 1. A run that starts with a Workflow reset is a new
    /// Producer, and it sends only the Records that History has no result for.
    ///
    /// Keep the values until the Store's retention of an idle Producer ends. A Store that fences
    /// can keep them for the newest attempt only, because it refuses the older attempts.
    ///
    /// # Concurrent calls
    ///
    /// Core makes one call at a time for the appends of a run to a Stream, and it makes the next
    /// call after the Store wrote the Records of the call. A call can have the Records of several
    /// appends of one Workflow Task attempt, up to the [`StoreLimits`](crate::record::StoreLimits)
    /// of the runtime. If a call returns an error, Core makes it again later. The new call starts
    /// at the same Record, and it can have more Records.
    ///
    /// Clients, Activities and other runs can append to the same Stream at the same time. A Store
    /// handles these cases:
    ///
    /// - Order: Write the calls for one Stream in the order of the calls. The order is fixed when
    ///   the caller calls this method, not when it first polls the future.
    /// - Batching: A Store can send several waiting calls in one request. It still recognizes a
    ///   repeat of each call by itself, by its request id or its positions.
    /// - Refusal: Return the refusal for one call, and continue with the calls after it. Write none
    ///   of its Records. Keep nothing about the refused call, not its request id and not its
    ///   positions, because Core sends the same Records again.
    /// - Outage: Keep the waiting calls and retry them. Their futures stay pending until the Store
    ///   writes or refuses them. If the Store returned `StoreUnavailable` instead, a later call
    ///   could reach the Stream before an earlier one, so `StreamRuntime::append_records` turns
    ///   that error into `StoreCorrupt`.
    /// - Drop: If the caller drops the future of a call, don't write that call, unless the Store
    ///   already sent the request for it.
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
