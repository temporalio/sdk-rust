use crate::{
    AnyReason, AppendError, CreateError, DescribeError, ReadError, StreamError, WatchError,
    proto::{
        AppendRecordsRequest, AppendRecordsResponse, CreateStreamRequest, CreateStreamResponse,
        DescribeStreamRequest, DescribeStreamResponse, DueWatch, DueWatchesRequest,
        ReadRecordsRequest, ReadRecordsResponse, RemoveWatchesRequest, RemoveWatchesResponse,
    },
};
use futures_util::{
    future::{BoxFuture, ready},
    stream::{BoxStream, once},
};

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
/// Write the Records of a batch atomically. Keep them consecutive and in request order.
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
/// If a retry may resolve an outage, return
/// [`AnyReason::StoreUnavailable`](crate::AnyReason::StoreUnavailable), and the caller tries the
/// call again. An append is different. The Store itself retries it through an outage (see
/// [`Self::append_records`]).
///
/// # Runtime checks
///
/// [`StreamRuntime`](crate::StreamRuntime) checks each request before dispatch. A Store can rely
/// on these properties when called through the runtime.
///
/// - A Stream id has 1 to [`MAX_STREAM_ID_BYTES`](crate::ids::MAX_STREAM_ID_BYTES) bytes.
///   Request ids have no length limit.
/// - A read has a valid offset length, nonnegative page limits and a nonnegative wait. A read with
///   a watch has no wait.
/// - A `due_watches` request has a notifier and a nonnegative `redeliver_after`. A
///   `remove_watches` request has a notifier.
/// - A create has a known conflict policy.
/// - An append has a complete Producer, at least one Record and a body for each Record. A
///   Workflow Producer has a `sequence` of 1 or more, and any other Producer has 0.
///   [`StoreLimits::validate_append`](crate::record::StoreLimits::validate_append) checks the
///   Producer and the caller's size limits. A Store with lower limits must check its own.
///
/// The runtime checks response offsets and the presence of a body and Producer on each Record
/// it returns. A malformed response gives [`StoreCorrupt`](crate::AnyReason::StoreCorrupt).
/// If a read with a watch returns no Record and the Store didn't keep the watch, the read gives
/// [`Unsupported`](crate::AnyReason::Unsupported).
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
    ///   first run. The replay can come long after the first try, and it can group the Records in
    ///   other calls, so the positions identify the Records, not the request id.
    /// - Core sends the Records of the oldest append again after the Store returned an error for
    ///   their call. If the refused call had more appends, the new call has another request id.
    ///
    /// No other caller sends an append again. An empty request id matches no batch. A nonempty one
    /// identifies one batch, so a Store can match it without the Producer or the attempt.
    ///
    /// # The `sequence` rule
    ///
    /// The Records that one Workflow Task attempt appends to a Stream have the positions 1, 2, 3
    /// and so on. `sequence` is the position of the first Record of the batch.
    ///
    /// For each attempt on a Stream, keep the positions of the first and the last Record that the
    /// Store wrote. With them, the Store writes each Record one time, also when it gets the Record
    /// again in another batch. For example, a Store wrote Records 1 to 3 of an attempt. Then it
    /// gets one of these batches.
    ///
    /// - For Records 4 to 5, it writes both.
    /// - For Records 2 to 5, it writes only 4 and 5.
    /// - For Records 1 to 3, it writes nothing and returns success.
    /// - For Records 5 to 6, it returns
    ///   [`AppendReason::OutOfSequence`](crate::AppendReason::OutOfSequence), because Record 4 is
    ///   missing.
    ///
    /// The first Record that a Store writes for an attempt can have a position above 1, for example
    /// after a Workflow reset. If a batch starts before that Record, return `OutOfSequence`.
    ///
    /// Keep the offset of the last Record too. If the Store writes nothing for a batch that ends at
    /// the last Record, return that offset. If the batch ends before it, return an empty offset.
    ///
    /// Write the Records of a batch and update these values in one atomic step. If a Store fails
    /// between the two, a repeat of the batch writes its Records a second time.
    ///
    /// Keep the values until the Store's retention of an idle Producer ends. A Store that fences
    /// can keep them for the newest attempt only, because it refuses the older attempts.
    ///
    /// # Concurrent calls
    ///
    /// Core makes one call at a time for the appends of a run to a Stream, and it makes the next
    /// call after the Store wrote the Records of the call before it. A call can have the Records of
    /// several appends of one Workflow Task attempt, up to the
    /// [`StoreLimits`](crate::record::StoreLimits) of the runtime.
    ///
    /// After a refusal, Core makes the call again with only the Records of the oldest append.
    ///
    /// Clients, Activities and other runs can append to the same Stream at the same time. A Store
    /// handles these cases:
    ///
    /// - Order: Write the calls for one Stream in the order of the calls. The order is fixed when
    ///   the caller calls this method, not when it first polls the future.
    /// - Batching: A Store can send several waiting calls in one request. It still recognizes a
    ///   repeat of each call separately, by its request id or its positions.
    /// - Refusal: Return the refusal, write none of the call's Records, and continue with the calls
    ///   after it. Keep neither the request id nor the positions of the refused call, because Core
    ///   sends the same Records again.
    /// - Outage: Keep the waiting calls and retry them. Their futures stay pending until the Store
    ///   writes or refuses them. If the Store returned `StoreUnavailable` for a call instead, the
    ///   calls after it could reach the Stream first, so `StreamRuntime::append_records` turns that
    ///   error into `StoreCorrupt`.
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
    ///
    /// If no Record is ready and the request has a `watch`, keep the watch, set `watched` and
    /// return immediately. See [`Self::due_watches`].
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

    /// Send the due watches of one notifier, until the caller drops the stream.
    ///
    /// A watch says that a Workflow run waits for the next Record of a Stream. Core leaves one with
    /// its last read before the run stops waiting in the Worker. A watch is due when its Stream has
    /// a Record after the offset of that read. The notifier then wakes the run.
    ///
    /// Only a read in Workflow code needs this method and [`Self::remove_watches`]. The defaults
    /// return [`Unsupported`](crate::AnyReason::Unsupported), and clients and Activities can still
    /// use the Store.
    ///
    /// # No lost wake
    ///
    /// A read that keeps a watch and an append can't miss each other. Either the read returns the
    /// Record, or this method sends the watch. A Store has two ways to do that:
    ///
    /// - An append writes its Records and marks its Stream as due in one atomic step. The read also
    ///   has to check for a Record and write the watch in one atomic step. So the append finds the
    ///   watch, or the read finds the Record.
    /// - An append leaves no mark. While a stream of watches is open, the Store compares the
    ///   offsets of the watches with their Streams on a timer. The read can check for a Record and
    ///   write the watch in two steps, in either order.
    ///
    /// A watch can also become due while no stream is open. So a new stream first sends each watch
    /// that is already due.
    ///
    /// A read must find the Records of each append that returned before the read started.
    ///
    /// # How often a Store sends a watch
    ///
    /// The `id`, the Stream and the offset together identify a watch. Keep the watch until a
    /// [`Self::remove_watches`] request has it, because a notifier can crash after it received the
    /// watch. Wait for `redeliver_after` before you send it again, also on another stream. If the
    /// request has no `redeliver_after`, wait for 10 seconds.
    ///
    /// For example, a run left a watch on Stream `orders` after offset 5:
    ///
    /// 1. At 12:00:00, a client appends the Record with offset 6. The Store sends the watch.
    /// 2. The Worker of the notifier crashes. Another Worker opens a stream at 12:00:04.
    /// 3. At 12:00:10, the Store sends the watch again, on the new stream.
    /// 4. The notifier wakes the run and removes the watch.
    ///
    /// Two Workers can each have a stream of the same notifier for a short time. Send a watch on
    /// only one of them.
    ///
    /// Two Workers can also have the same run for a short time. So if the run leaves a watch after
    /// offset 6 before the notifier removes the one after offset 5, keep both.
    ///
    /// When a Stream expires, the Store can drop its watches that aren't due. An expiry makes no
    /// watch due. So a run that waits for a Record of that Stream gets the refusal of its read only
    /// in its next Workflow Task.
    ///
    /// # Many watches and failures
    ///
    /// If more watches are due than the notifier takes, the Streams take turns. Don't read more
    /// than 100 watches ahead of the notifier.
    ///
    /// The stream stays open while the Store works. If the Store loses its connection, send an
    /// error, and the notifier opens a new stream. If only one Stream or a part of the storage
    /// service fails, still send the watches of the others.
    fn due_watches(
        &self,
        _request: &DueWatchesRequest,
    ) -> BoxStream<'static, Result<DueWatch, WatchError>> {
        Box::pin(once(ready(Err(no_watches()))))
    }

    /// Remove the watches that a notifier handled. Ignore a watch that the Store doesn't have.
    ///
    /// If the request has no watch, check that the Store responds, and that this process has what
    /// [`Self::due_watches`] needs. In a Store on Redis, that's the right to subscribe to a
    /// channel. Core makes this call before the first read of a Worker, and before a Worker runs
    /// the notifier.
    fn remove_watches<'a>(
        &'a self,
        _request: &'a RemoveWatchesRequest,
    ) -> BoxFuture<'a, Result<RemoveWatchesResponse, WatchError>> {
        Box::pin(ready(Err(no_watches())))
    }
}

fn no_watches() -> WatchError {
    StreamError::new(
        AnyReason::Unsupported,
        "This Store has no due_watches, which a read in Workflow code needs",
    )
}
