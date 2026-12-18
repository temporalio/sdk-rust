//! The queue of the appends to one Stream, with the flushes between them. Each append has its
//! Producer, and one queue can hold the appends of several, such as the Workflow Tasks of one run.
//!
//! The caller pushes into a [`StreamAppender`], and a consumer reads the [`AppendQueue`] in push
//! order. [`StreamRuntime::open_appender`](crate::StreamRuntime::open_appender) opens the two
//! ends, and [`StreamRuntime::consume_appends`](crate::StreamRuntime::consume_appends) offers the
//! queue to the Store, which consumes it or gives it back.
//!
//! An append that fails the check before the push returns its refusal, and the queue never
//! receives it. The answer of a later flush has the first refusal of the Store and the offset of
//! the last Record written. A refused append doesn't stop the later ones.

use crate::{
    AnyError, AnyReason, AppendError, ids::validate_offset, proto::AppendRecordsRequest,
    record::StoreLimits,
};
use futures_channel::{mpsc, oneshot};
use futures_util::{Stream, future::BoxFuture};
use std::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Opens a queue. The caller's end checks each append against `limits`.
pub(crate) fn open(limits: StoreLimits) -> (StreamAppender, AppendQueue) {
    let (items, received) = mpsc::unbounded();
    (
        StreamAppender { items, limits },
        AppendQueue { items: received },
    )
}

/// The caller's end of an [`AppendQueue`].
///
/// Dropping it ends the queue. The consumer still reads the items already pushed, and then its
/// reads end.
pub struct StreamAppender {
    items: mpsc::UnboundedSender<AppendItem>,
    limits: StoreLimits,
}

impl StreamAppender {
    /// Pushes one append. It's checked as
    /// [`StreamRuntime::append_records`](crate::StreamRuntime::append_records) checks a request.
    ///
    /// # Errors
    ///
    /// Returns the refusal of a request that fails the check, and pushes nothing.
    pub fn append(
        &self,
        request: AppendRecordsRequest,
        request_id: String,
    ) -> Result<(), AppendError> {
        self.limits.validate_append(&request)?;
        let item = AppendItem::Append {
            request,
            request_id,
        };
        // A send fails only once the consumer has ended. The next flush then reports
        // `FlushDropped`.
        let _ = self.items.unbounded_send(item);
        Ok(())
    }

    /// Pushes a flush. The returned future resolves once the consumer has written or refused
    /// every append pushed before it.
    pub fn flush(&self) -> PendingFlush {
        let (answer, pending) = oneshot::channel();
        // A send to a consumer that has ended drops `answer`, so `pending` resolves as dropped.
        let _ = self
            .items
            .unbounded_send(AppendItem::Flush(FlushAnswer(answer)));
        PendingFlush(pending)
    }
}

impl fmt::Debug for StreamAppender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamAppender").finish_non_exhaustive()
    }
}

/// The consumer's end of a queue, a [`Stream`] of [`AppendItem`]s in push order. The reads end
/// once the caller has dropped its end and the consumer has read every item pushed before.
///
/// A consumer
///
/// - writes the appends in queue order, also across its retries,
/// - answers the flushes in queue order, each once every append before it is written or refused.
///   An answer has the last offset that the Store returned, and the first refusal, among the
///   appends between its flush and the previous flush,
/// - goes on with the later appends after a refusal,
/// - may resend an append through an outage, and when it stops, refuses that append and every
///   later append of the queue with the same [`StoreUnavailable`](AnyReason::StoreUnavailable)
///   refusal, with no request to the Store. Until History has the refusal, a later Worker sends
///   the refused append again, so a later append written now would come before it in the Stream.
///   The refusal doesn't say that the Records are absent, since the Store can still write a try
///   that it didn't answer in time,
/// - never holds an append with no end if a Store owns it, since a `FlushStream` of Workflow code
///   may wait behind it and only Core can tell that flush from its own. Core doesn't bound the
///   resends of such a consumer,
/// - detects a resend of each append by its Producer, attempt and own request id, also when it
///   writes several appends in one request. After a takeover the same appends arrive with other
///   batch borders.
///
/// ```
/// use futures_util::StreamExt;
/// use temporalio_streams::{
///     AnyReason, AppendError, AppendItem, AppendQueue, AppendReason, Flushed,
/// };
/// # use temporalio_streams::proto::AppendRecordsRequest;
///
/// /// Writes one batch and returns the offset of its last Record, or an empty offset when the
/// /// Store sets none. It resends the batch through an outage up to its own bound, and then
/// /// returns the `StoreUnavailable` refusal.
/// async fn write(
///     request: &AppendRecordsRequest,
///     request_id: &str,
/// ) -> Result<Vec<u8>, AppendError> {
///     // ...
/// #   unimplemented!()
/// }
///
/// async fn consume(mut queue: AppendQueue) {
///     let (mut last_offset, mut refusal) = (None, None);
///     let mut outage: Option<AppendError> = None;
///     while let Some(item) = queue.next().await {
///         match item {
///             AppendItem::Append {
///                 request,
///                 request_id,
///             } => {
///                 let written = match &outage {
///                     Some(refused) => Err(refused.clone()),
///                     None => write(&request, &request_id).await,
///                 };
///                 match written {
///                     Ok(offset) if !offset.is_empty() => last_offset = Some(offset),
///                     Ok(_) => {}
///                     Err(refused) => {
///                         if refused.reason == AppendReason::Other(AnyReason::StoreUnavailable) {
///                             outage = Some(refused.clone());
///                         }
///                         _ = refusal.get_or_insert(refused);
///                     }
///                 }
///             }
///             AppendItem::Flush(answer) => {
///                 answer.answer(Flushed::new(last_offset.take(), refusal.take()));
///             }
///         }
///     }
/// }
/// ```
pub struct AppendQueue {
    items: mpsc::UnboundedReceiver<AppendItem>,
}

impl Stream for AppendQueue {
    type Item = AppendItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<AppendItem>> {
        Pin::new(&mut self.get_mut().items).poll_next(cx)
    }
}

impl fmt::Debug for AppendQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppendQueue").finish_non_exhaustive()
    }
}

/// One item of an [`AppendQueue`].
#[derive(Debug)]
// An item is pushed once, so its size costs one copy.
#[allow(clippy::large_enum_variant)]
pub enum AppendItem {
    /// One batch of one Producer. It passed the checks of
    /// [`StreamRuntime::append_records`](crate::StreamRuntime::append_records).
    Append {
        /// The batch.
        request: AppendRecordsRequest,
        /// The request id that every try of this append passes to the Store.
        request_id: String,
    },
    /// A flush, to answer once every append before it is written or refused.
    Flush(FlushAnswer),
}

/// The way to answer one flush. [`Self::answer`] takes `self`, so a flush has one answer. A flush
/// that is dropped with no answer reaches the caller as [`FlushDropped`], which isn't an answer.
pub struct FlushAnswer(oneshot::Sender<Flushed>);

impl FlushAnswer {
    /// Answers the flush with the last offset that the Store returned, and the first refusal,
    /// among the appends between this flush and the previous one.
    ///
    /// An empty offset, or one over [`MAX_OFFSET_BYTES`](crate::ids::MAX_OFFSET_BYTES), breaks
    /// the contract. The caller then receives no offset and, unless the answer has a refusal
    /// already, a [`StoreCorrupt`](AnyReason::StoreCorrupt) refusal.
    pub fn answer(self, flushed: Flushed) {
        let corrupt = match flushed.last_offset.as_deref() {
            None => None,
            Some([]) => Some(AnyError::store_corrupt(
                "The Store answered a flush with an empty offset",
            )),
            Some(offset) => {
                validate_offset(offset, "An offset from the Store", AnyReason::StoreCorrupt).err()
            }
        };
        let flushed = match corrupt {
            None => flushed,
            Some(corrupt) => Flushed::new(None, flushed.refusal.or(Some(corrupt.into()))),
        };
        // The caller may have dropped its end, and then nobody waits for the answer.
        let _ = self.0.send(flushed);
    }
}

impl fmt::Debug for FlushAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushAnswer").finish_non_exhaustive()
    }
}

/// The result of the appends between one flush and the previous flush of the same queue.
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct Flushed {
    /// The last offset that the Store returned, or none if it returned none.
    pub last_offset: Option<Vec<u8>>,
    /// The first refusal, or none if no append was refused. A refused append doesn't stop the
    /// later ones, so both fields can be set.
    pub refusal: Option<AppendError>,
}

impl Flushed {
    /// Takes the last offset that the Store returned and the first refusal, either of which can
    /// be none.
    pub fn new(last_offset: Option<Vec<u8>>, refusal: Option<AppendError>) -> Self {
        Self {
            last_offset,
            refusal,
        }
    }
}

/// A flush that is waiting for its answer.
#[must_use = "only the answer of a flush reports the refusals of the appends before it"]
pub struct PendingFlush(oneshot::Receiver<Flushed>);

impl Future for PendingFlush {
    type Output = Result<Flushed, FlushDropped>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0)
            .poll(cx)
            .map_err(|oneshot::Canceled| FlushDropped)
    }
}

impl fmt::Debug for PendingFlush {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingFlush").finish_non_exhaustive()
    }
}

/// The consumer ended with no answer to the flush. The appends before the flush may or may not
/// be written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("The consumer of the append queue ended with no answer to the flush")]
pub struct FlushDropped;

/// What a Store does with a queue that
/// [`StreamStore::consume_appends`](crate::StreamStore::consume_appends) offers it.
pub enum AppendConsumer<'a> {
    /// The Store consumes the queue. The caller polls the future, and dropping it stops the
    /// Store's writes.
    Taken(BoxFuture<'a, ()>),
    /// The Store gives the queue back, and the caller consumes it.
    Declined(AppendQueue),
}

impl fmt::Debug for AppendConsumer<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AppendConsumer::Taken(_) => f.write_str("Taken"),
            AppendConsumer::Declined(_) => f.write_str("Declined"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppendReason;
    use futures_util::{FutureExt, StreamExt};

    #[test]
    fn an_answer_with_a_bad_offset_is_a_corrupt_refusal() {
        let corrupt = |message: &str| Some(AppendError::store_corrupt(message));
        let empty = corrupt("The Store answered a flush with an empty offset");
        let long = corrupt("An offset from the Store has 1025 bytes, more than 1024");
        let longest = Some(vec![7; 1024]);
        let fenced = || AppendError::operation(AppendReason::Fenced, "A later attempt wrote");
        let cases = [
            (
                Flushed::new(longest.clone(), None),
                Flushed::new(longest, None),
            ),
            (Flushed::new(Some(vec![]), None), Flushed::new(None, empty)),
            (
                Flushed::new(Some(vec![7; 1025]), None),
                Flushed::new(None, long),
            ),
            // The first refusal stays the one of the window.
            (
                Flushed::new(Some(vec![]), Some(fenced())),
                Flushed::new(None, Some(fenced())),
            ),
        ];
        for (answered, received) in cases {
            let (appender, mut queue) = open(StoreLimits::default());
            let pending = appender.flush();
            let Some(Some(AppendItem::Flush(answer))) = queue.next().now_or_never() else {
                panic!("The queue has no flush ready");
            };
            answer.answer(answered.clone());
            assert_eq!(pending.now_or_never(), Some(Ok(received)), "{answered:?}");
        }
    }
}
