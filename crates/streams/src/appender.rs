//! The queue of the appends to one Stream, with the flushes between them. Each append names its
//! Producer, and one queue can hold the appends of several, such as the Workflow Tasks of one run.
//!
//! The caller pushes into a [`StreamAppender`], and a consumer reads the [`AppendQueue`] in push
//! order. [`StreamRuntime::open_appender`](crate::StreamRuntime::open_appender) opens the two
//! ends, and [`StreamRuntime::consume_appends`](crate::StreamRuntime::consume_appends) offers the
//! queue to the Store, which consumes it or gives it back.
//!
//! An append returns nothing. The answer of a later flush carries its refusal, if any, and the
//! offset of the last Record written. A refused append doesn't stop the later ones.

use crate::{
    AnyError, AnyReason, AppendError, ids::validate_offset, proto::AppendRecordsRequest,
    record::StoreLimits,
};
use futures_channel::{mpsc, oneshot};
use futures_util::{Stream, future::BoxFuture};
use parking_lot::Mutex;
use std::{
    fmt,
    future::Future,
    mem,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, ready},
};

/// Opens a queue. The caller's end checks each append against `limits`.
pub(crate) fn open(limits: StoreLimits) -> (StreamAppender, AppendQueue) {
    let (items, received) = mpsc::unbounded();
    let shared = Arc::new(Shared {
        closed: AtomicBool::new(false),
        outage: Mutex::new(None),
    });
    let appender = StreamAppender {
        items,
        shared: shared.clone(),
        limits,
    };
    let queue = AppendQueue {
        items: received,
        shared,
        read_since_flush: 0,
        earlier: vec![],
    };
    (appender, queue)
}

/// What the two ends of a queue share.
struct Shared {
    /// Set when the caller drops its end. The channel can still hold items then.
    closed: AtomicBool,
    outage: Mutex<Option<String>>,
}

/// What the caller pushes. A refused append takes its place in the queue, so the refusal comes
/// back in queue order.
enum Pushed {
    Append {
        request: AppendRecordsRequest,
        request_id: String,
    },
    Refused(AppendError),
    Flush(oneshot::Sender<Flushed>),
}

/// The caller's end of an [`AppendQueue`].
///
/// Dropping it ends the consumer's reads, also when items are still queued, and those items are
/// never written. A caller that gives up on its appends sends them again on a later attempt of
/// its Producer, and a Store must not write them twice.
pub struct StreamAppender {
    items: mpsc::UnboundedSender<Pushed>,
    shared: Arc<Shared>,
    limits: StoreLimits,
}

impl StreamAppender {
    /// Pushes one append. It's checked as
    /// [`StreamRuntime::append_records`](crate::StreamRuntime::append_records) checks a request.
    /// A request that fails the check never reaches the consumer, and the answer of the next
    /// flush carries the refusal.
    pub fn append(&self, request: AppendRecordsRequest, request_id: String) {
        let item = match self.limits.validate_append(&request) {
            Ok(()) => Pushed::Append {
                request,
                request_id,
            },
            Err(refusal) => Pushed::Refused(refusal),
        };
        // A send fails only once the consumer has ended. The next flush then reports
        // `FlushDropped`.
        let _ = self.items.unbounded_send(item);
    }

    /// Pushes a flush. The returned future resolves once the consumer has written or refused
    /// every append pushed before it.
    pub fn flush(&self) -> PendingFlush {
        let (answer, pending) = oneshot::channel();
        // A send to a consumer that has ended drops `answer`, so `pending` resolves as dropped.
        let _ = self.items.unbounded_send(Pushed::Flush(answer));
        PendingFlush(pending)
    }

    /// The failure of the consumer's last try while it waits to retry, if the consumer shows it.
    pub fn outage(&self) -> Option<String> {
        self.shared.outage.lock().clone()
    }
}

impl Drop for StreamAppender {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
    }
}

impl fmt::Debug for StreamAppender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamAppender").finish_non_exhaustive()
    }
}

/// The consumer's end of a queue, a [`Stream`] of [`AppendItem`]s in push order. The reads end
/// once the caller has dropped its end.
///
/// A consumer:
///
/// - writes the appends in queue order, also across its retries,
/// - answers the flushes in queue order, each once every append before it is written or refused,
///   with the offset of the last Record written since its previous answer and the first refusal
///   since then,
/// - goes on with the later appends after a refusal,
/// - never answers a flush with an outage. It keeps trying, and it can show the failure to the
///   caller with [`Self::set_outage`] while it waits.
///
/// ```
/// use futures_util::StreamExt;
/// use temporalio_streams::{AppendError, AppendItem, AppendQueue, Flushed};
/// # use temporalio_streams::proto::AppendRecordsRequest;
///
/// /// Writes one batch, retrying an outage until the Store answers, and returns the offset of its
/// /// last Record.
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
///     while let Some(item) = queue.next().await {
///         match item {
///             AppendItem::Append {
///                 request,
///                 request_id,
///             } => match write(&request, &request_id).await {
///                 Ok(offset) => last_offset = Some(offset),
///                 Err(refused) => _ = refusal.get_or_insert(refused),
///             },
///             AppendItem::Flush(answer) => {
///                 answer.answer(Flushed::new(last_offset.take(), refusal.take()));
///             }
///         }
///     }
/// }
/// ```
pub struct AppendQueue {
    items: mpsc::UnboundedReceiver<Pushed>,
    shared: Arc<Shared>,
    /// Appends that the consumer read since the last flush that it read.
    read_since_flush: usize,
    /// What the answer of the next flush carries from before that flush, in queue order.
    earlier: Vec<Earlier>,
}

impl AppendQueue {
    /// Shows `failure` to the caller while the consumer waits to retry a try that failed. Core
    /// fails a Workflow Task whose queue shows an outage at the task heartbeat. A consumer that
    /// never shows one makes its tasks complete at their heartbeats through an outage, and the
    /// appends carry over to the next task. The task that ends the Workflow fails at its
    /// heartbeat instead.
    pub fn set_outage(&self, failure: impl fmt::Display) {
        *self.shared.outage.lock() = Some(failure.to_string());
    }

    /// Clears the failure of [`Self::set_outage`], once a try has an answer.
    pub fn clear_outage(&self) {
        *self.shared.outage.lock() = None;
    }
}

impl Stream for AppendQueue {
    type Item = AppendItem;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<AppendItem>> {
        let queue = self.get_mut();
        loop {
            let Some(pushed) = ready!(Pin::new(&mut queue.items).poll_next(cx)) else {
                return Poll::Ready(None);
            };
            if queue.shared.closed.load(Ordering::Acquire) {
                return Poll::Ready(None);
            }
            match pushed {
                Pushed::Append {
                    request,
                    request_id,
                } => {
                    queue.read_since_flush += 1;
                    return Poll::Ready(Some(AppendItem::Append {
                        request,
                        request_id,
                    }));
                }
                Pushed::Refused(refusal) if queue.read_since_flush > 0 => {
                    // An answer covers every append since the previous answer. This flush puts
                    // the refusals of the appends that the consumer read before this refusal.
                    let (answer, pending) = oneshot::channel();
                    queue.earlier.push(Earlier::Answer(pending));
                    queue.earlier.push(Earlier::Refused(refusal));
                    queue.read_since_flush = 0;
                    return Poll::Ready(Some(AppendItem::Flush(FlushAnswer {
                        answer,
                        earlier: vec![],
                    })));
                }
                Pushed::Refused(refusal) => queue.earlier.push(Earlier::Refused(refusal)),
                Pushed::Flush(answer) => {
                    queue.read_since_flush = 0;
                    let earlier = mem::take(&mut queue.earlier);
                    return Poll::Ready(Some(AppendItem::Flush(FlushAnswer { answer, earlier })));
                }
            }
        }
    }
}

impl fmt::Debug for AppendQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppendQueue").finish_non_exhaustive()
    }
}

/// One item of an [`AppendQueue`].
#[derive(Debug)]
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
pub struct FlushAnswer {
    answer: oneshot::Sender<Flushed>,
    earlier: Vec<Earlier>,
}

impl FlushAnswer {
    /// Answers the flush with the offset of the last Record written since the previous answer
    /// and the first refusal since then.
    ///
    /// An empty offset, or one over [`MAX_OFFSET_BYTES`](crate::ids::MAX_OFFSET_BYTES), breaks
    /// the contract. The caller then receives no offset and, unless the answer has a refusal
    /// already, a [`StoreCorrupt`](AnyReason::StoreCorrupt) refusal.
    pub fn answer(self, flushed: Flushed) {
        let Self { answer, earlier } = self;
        let parts = earlier.into_iter().filter_map(Earlier::received);
        let mut whole = Flushed::default();
        for part in parts.chain([checked(flushed)]) {
            whole.refusal = whole.refusal.or(part.refusal);
            whole.last_offset = part.last_offset.or(whole.last_offset);
        }
        // The caller may have dropped its end, and then nobody waits for the answer.
        let _ = answer.send(whole);
    }
}

impl fmt::Debug for FlushAnswer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlushAnswer").finish_non_exhaustive()
    }
}

/// What a flush answer carries from before its flush.
enum Earlier {
    /// The answer to a flush that the queue gave the consumer on its own.
    Answer(oneshot::Receiver<Flushed>),
    /// A refusal of the check before the push.
    Refused(AppendError),
}

impl Earlier {
    fn received(self) -> Option<Flushed> {
        match self {
            // Every append before the later flush is written or refused, so the consumer has
            // answered this flush unless it answered out of order or dropped it. Its later answer
            // then covers the appends of this one, as the answer since its previous one.
            Earlier::Answer(mut pending) => match pending.try_recv() {
                Ok(Some(answered)) => Some(answered),
                Ok(None) | Err(oneshot::Canceled) => None,
            },
            Earlier::Refused(refusal) => Some(Flushed::new(None, Some(refusal))),
        }
    }
}

fn checked(flushed: Flushed) -> Flushed {
    let corrupt = match flushed.last_offset.as_deref() {
        None => return flushed,
        Some([]) => AnyError::store_corrupt("The Store answered a flush with an empty offset"),
        Some(offset) => {
            match validate_offset(offset, "An offset from the Store", AnyReason::StoreCorrupt) {
                Ok(()) => return flushed,
                Err(corrupt) => corrupt,
            }
        }
    };
    Flushed::new(None, flushed.refusal.or(Some(corrupt.into())))
}

/// What one flush covers: the appends since the previous answer of the same queue.
#[derive(Clone, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct Flushed {
    /// The offset of the last Record written, or none if no Record was written.
    pub last_offset: Option<Vec<u8>>,
    /// The first refusal, or none if no append was refused. A refused append doesn't stop the
    /// later ones, so both fields can be set.
    pub refusal: Option<AppendError>,
}

impl Flushed {
    /// Takes the offset of the last Record written and the first refusal, either of which can be
    /// none.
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
/// [`StreamStore::consume_appends`](crate::StreamStore::consume_appends) offers it. Declining
/// isn't a failure, so this isn't a `Result`.
pub enum AppendConsumer<'a> {
    /// The Store consumes the queue. The caller runs the future on its own task, and dropping it
    /// stops the Store's writes.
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
    use crate::{
        AppendReason, StreamRuntime,
        proto::AppendRecord,
        test_store::{Scripted, task, workflow},
    };
    use futures_util::{FutureExt, StreamExt};
    use temporalio_common::protos::temporal::api::common::v1::Payload;

    fn request(records: usize) -> AppendRecordsRequest {
        AppendRecordsRequest {
            stream_id: "s".to_string(),
            producer: Some(workflow(0, Some(task(3, 1, 0)))),
            records: vec![
                AppendRecord {
                    body: Some(Payload::default()),
                };
                records
            ],
        }
    }

    /// The next item, which the queue must have ready.
    fn next(queue: &mut AppendQueue) -> Option<AppendItem> {
        queue
            .next()
            .now_or_never()
            .expect("The queue has an item ready")
    }

    fn append_id(item: Option<AppendItem>) -> String {
        match item {
            Some(AppendItem::Append { request_id, .. }) => request_id,
            other => panic!("expected an append, received {other:?}"),
        }
    }

    fn flush(item: Option<AppendItem>) -> FlushAnswer {
        match item {
            Some(AppendItem::Flush(answer)) => answer,
            other => panic!("expected a flush, received {other:?}"),
        }
    }

    fn offset(text: &str) -> Option<Vec<u8>> {
        Some(text.as_bytes().to_vec())
    }

    fn fenced() -> AppendError {
        AppendError::operation(AppendReason::Fenced, "A later attempt wrote")
    }

    #[test]
    fn a_consumer_reads_the_items_in_push_order_and_answers_each_flush_in_its_place() {
        let (appender, mut queue) = open(StoreLimits::default());
        appender.append(request(1), "1".to_string());
        appender.append(request(2), "2".to_string());
        let mut first = appender.flush();
        appender.append(request(1), "3".to_string());
        let second = appender.flush();
        assert_eq!(append_id(next(&mut queue)), "1");
        assert_eq!(append_id(next(&mut queue)), "2");
        let answer = flush(next(&mut queue));
        assert_eq!((&mut first).now_or_never(), None);
        answer.answer(Flushed::new(offset("b"), None));
        assert_eq!(
            first.now_or_never(),
            Some(Ok(Flushed::new(offset("b"), None)))
        );
        assert_eq!(append_id(next(&mut queue)), "3");
        // A refused append doesn't stop the later ones, so an answer can have both values.
        flush(next(&mut queue)).answer(Flushed::new(offset("c"), Some(fenced())));
        let both = Flushed::new(offset("c"), Some(fenced()));
        assert_eq!(second.now_or_never(), Some(Ok(both)));
        assert!(queue.next().now_or_never().is_none());
    }

    // A caller that drops its end gives up on its appends and sends them again on a later
    // attempt. An append still in the queue must then not be written.
    #[test]
    fn a_dropped_appender_ends_the_reads_with_items_still_queued() {
        let (appender, mut queue) = open(StoreLimits::default());
        appender.append(request(1), "1".to_string());
        appender.append(request(1), "2".to_string());
        let pending = appender.flush();
        assert_eq!(append_id(next(&mut queue)), "1");
        drop(appender);
        assert!(next(&mut queue).is_none());
        drop(queue);
        assert_eq!(pending.now_or_never(), Some(Err(FlushDropped)));
    }

    #[test]
    fn a_flush_with_no_answer_is_dropped() {
        let (appender, mut queue) = open(StoreLimits::default());
        let pending = appender.flush();
        drop(flush(next(&mut queue)));
        assert_eq!(pending.now_or_never(), Some(Err(FlushDropped)));
        drop(queue);
        let after_the_consumer = appender.flush();
        assert_eq!(after_the_consumer.now_or_never(), Some(Err(FlushDropped)));
    }

    #[test]
    fn an_answer_with_a_bad_offset_is_a_corrupt_refusal() {
        let corrupt = |message: &str| Some(AppendError::store_corrupt(message));
        let empty = corrupt("The Store answered a flush with an empty offset");
        let long = corrupt("An offset from the Store has 1025 bytes, more than 1024");
        let longest = Some(vec![7; 1024]);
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
            flush(next(&mut queue)).answer(answered.clone());
            assert_eq!(pending.now_or_never(), Some(Ok(received)), "{answered:?}");
        }
    }

    // The check refuses an append before the consumer sees it. Its refusal must take its place
    // among the refusals of the consumer, so a flush reports the first refusal in queue order.
    #[test]
    fn a_refused_append_reaches_no_consumer_and_keeps_its_place_in_the_answers() {
        let no_record = AppendError::invalid_argument("The batch has no Record");
        let (appender, mut queue) = open(StoreLimits::default());
        appender.append(request(0), "1".to_string());
        let pending = appender.flush();
        flush(next(&mut queue)).answer(Flushed::default());
        let refused = Flushed::new(None, Some(no_record.clone()));
        assert_eq!(pending.now_or_never(), Some(Ok(refused)));

        // Appends 1 and 3 reach the consumer, and append 2 has no Record. The consumer answers
        // its own flush before append 3, and the flush after append 3.
        let cases = [
            (
                Flushed::new(None, Some(fenced())),
                offset("c"),
                Some(fenced()),
                offset("c"),
            ),
            (
                Flushed::new(offset("a"), None),
                None,
                Some(no_record.clone()),
                offset("a"),
            ),
            (
                Flushed::new(offset("a"), None),
                offset("c"),
                Some(no_record),
                offset("c"),
            ),
        ];
        for (before_3, after_3, refusal, last_offset) in cases {
            let (appender, mut queue) = open(StoreLimits::default());
            appender.append(request(1), "1".to_string());
            appender.append(request(0), "2".to_string());
            appender.append(request(1), "3".to_string());
            let pending = appender.flush();
            assert_eq!(append_id(next(&mut queue)), "1");
            flush(next(&mut queue)).answer(before_3.clone());
            assert_eq!(append_id(next(&mut queue)), "3");
            flush(next(&mut queue)).answer(Flushed::new(after_3, None));
            let received = Flushed::new(last_offset, refusal);
            assert_eq!(pending.now_or_never(), Some(Ok(received)), "{before_3:?}");
        }
    }

    #[test]
    fn the_caller_sees_the_outage_of_the_consumer_until_it_clears() {
        let (appender, queue) = open(StoreLimits::default());
        assert_eq!(appender.outage(), None);
        queue.set_outage("stream_store_unavailable: The Store is down");
        let outage = appender.outage();
        assert_eq!(
            outage.as_deref(),
            Some("stream_store_unavailable: The Store is down")
        );
        queue.clear_outage();
        assert_eq!(appender.outage(), None);
    }

    #[test]
    fn a_store_gives_the_queue_back_by_default() {
        let runtime = StreamRuntime::new(Arc::new(Scripted::default()), StoreLimits::default());
        let (appender, queue) = runtime.open_appender();
        let AppendConsumer::Declined(mut queue) = runtime.consume_appends(queue) else {
            panic!("The Store took the queue");
        };
        appender.append(request(1), "1".to_string());
        assert_eq!(append_id(next(&mut queue)), "1");
    }
}
