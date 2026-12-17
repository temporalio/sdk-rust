//! Stores large payloads in external storage and fetches them back.
//!
//! Outbound, a payload at or above the configured size threshold is handed to a storage driver and
//! replaced by a reference to what the driver stored. Inbound, references are swapped back for the
//! payloads they point at. [`store_in`] and [`retrieve_in`] run either direction over whole
//! messages, visiting every payload-bearing field except search attributes, which the server has to
//! be able to read.
//!
//! These passes only handle plain references. Applying the payload codec to references is done
//! around them, by [`super::reference_codec`].

use futures::{
    FutureExt,
    future::{self, BoxFuture},
    stream::{self, FuturesUnordered, StreamExt, TryStreamExt},
};
use std::{collections::HashMap, sync::Arc, time::Instant};

use prost::Message;
use temporalio_common_wasm::data_converters::{
    ExternalStorage, StorageDriver, StorageDriverClaim, StorageDriverError, StorageDriverLimiter,
    StorageDriverPermit, StorageDriverRetrieveContext, StorageDriverSelectContext,
    StorageDriverStoreContext, StorageDriverTargetInfo,
};

use crate::{
    data_converters::ExternalStorageError,
    external_storage::{
        StorageOperationMetrics, StorageOperationTotals,
        references::{create_reference_payload, is_plain_reference, parse_reference},
    },
    payload_visitor::{PayloadFieldCollectable, transformable_fields},
    protos::temporal::api::common::v1::Payload,
};

/// Replace every eligible payload in several outbound messages with a reference, storing each
/// message's payloads for its own target. Does nothing when no external storage is configured.
///
/// The metrics cover every store that finished, even when another failed. On error the messages
/// are left partly processed and must not be used.
pub(crate) async fn store_in<M: PayloadFieldCollectable + Send + ?Sized>(
    storage: Option<&ExternalStorage>,
    messages: Vec<(&mut M, Option<&StorageDriverTargetInfo>)>,
    namespace: Option<&str>,
) -> (
    Option<StorageOperationMetrics>,
    Result<(), ExternalStorageError>,
) {
    match storage {
        Some(storage) => {
            ExternalStorageRunner::new(storage, namespace)
                .store_in(messages)
                .await
        }
        None => (None, Ok(())),
    }
}

/// Replace every reference in an inbound message with the payload it points at. With no external
/// storage configured, a reference is an error rather than something to hand to application code
/// as though it were the application's own data.
///
/// On error the message is left partly processed and must not be used.
pub(crate) async fn retrieve_in<M: PayloadFieldCollectable + Send>(
    storage: Option<&ExternalStorage>,
    message: &mut M,
) -> Result<Option<StorageOperationMetrics>, ExternalStorageError> {
    match storage {
        Some(storage) => {
            ExternalStorageRunner::new(storage, None)
                .retrieve_in(message)
                .await
        }
        None => crate::external_storage::references::reject_references_in(message).map(|()| None),
    }
}

impl StorageOperationTotals {
    /// A pass that moved nothing has no metrics, so time spent only walking a message is not
    /// reported.
    fn into_metrics(self, start: Instant) -> Option<StorageOperationMetrics> {
        (self.payload_count > 0).then(|| StorageOperationMetrics {
            totals: self,
            start,
            end: Instant::now(),
        })
    }
}

struct UnboundedLimiter;

impl<Item: Sync> StorageDriverLimiter<Item> for UnboundedLimiter {
    fn acquire<'a>(
        &'a self,
        _item: &'a Item,
    ) -> BoxFuture<'a, Result<StorageDriverPermit, StorageDriverError>> {
        Box::pin(future::ready(Ok(StorageDriverPermit::new(Box::new(())))))
    }
}

/// Drives external storage for the payloads reachable from one activation or request.
///
/// A worker completion holds many commands, and parts of one command can offload to different
/// targets, so the caller hands `store_in` every part with its own target, and one limit covers
/// them all. A uniform message, such as a client request, goes in alone with its one target.
pub(crate) struct ExternalStorageRunner<'a> {
    storage: &'a ExternalStorage,
    namespace: Option<&'a str>,
    store_limiter: Arc<dyn StorageDriverLimiter<Payload>>,
    retrieve_limiter: Arc<dyn StorageDriverLimiter<StorageDriverClaim>>,
}

impl<'a> ExternalStorageRunner<'a> {
    pub(crate) fn new(storage: &'a ExternalStorage, namespace: Option<&'a str>) -> Self {
        Self {
            storage,
            namespace,
            store_limiter: Arc::new(UnboundedLimiter),
            retrieve_limiter: Arc::new(UnboundedLimiter),
        }
    }

    /// Replace every eligible payload in several messages with a reference, storing each message's
    /// payloads for its own target.
    ///
    /// The metrics cover every store that finished, even when another failed. On error the messages
    /// are left partly processed and must not be used.
    pub(crate) async fn store_in<M: PayloadFieldCollectable + Send + ?Sized>(
        &self,
        messages: Vec<(&mut M, Option<&StorageDriverTargetInfo>)>,
    ) -> (
        Option<StorageOperationMetrics>,
        Result<(), ExternalStorageError>,
    ) {
        let start = Instant::now();
        let mut totals = StorageOperationTotals::default();
        // Boxed and collected first so the stream holds no closures, without which the compiler
        // cannot prove a caller's future is `Send`.
        let stores: Vec<_> = messages
            .into_iter()
            .flat_map(|(message, target)| {
                transformable_fields(message).map(move |field| {
                    store_payloads(
                        field.into_payloads_mut(),
                        self.storage,
                        self.namespace,
                        target,
                        &self.store_limiter,
                    )
                    .boxed()
                })
            })
            .collect();
        let mut stored =
            stream::iter(stores).buffer_unordered(self.storage.max_operations_per_message());
        let result = async {
            while let Some(field_totals) = stored.try_next().await? {
                totals.add(field_totals);
            }
            Ok(())
        }
        .await;
        (totals.into_metrics(start), result)
    }

    /// Replace every reference in a message with the payload it points at.
    ///
    /// On error the message is left partly processed and must not be used.
    pub(crate) async fn retrieve_in<M: PayloadFieldCollectable + Send>(
        &self,
        message: &mut M,
    ) -> Result<Option<StorageOperationMetrics>, ExternalStorageError> {
        let start = Instant::now();
        let mut totals = StorageOperationTotals::default();
        // Boxed and collected first so the stream holds no closures, without which the compiler
        // cannot prove a caller's future is `Send`.
        let retrieves: Vec<_> = transformable_fields(message)
            .map(|field| {
                retrieve_payloads(
                    field.into_payloads_mut(),
                    self.storage,
                    &self.retrieve_limiter,
                )
                .boxed()
            })
            .collect();
        let mut retrieved =
            stream::iter(retrieves).buffer_unordered(self.storage.max_operations_per_message());
        while let Some(field_totals) = retrieved.try_next().await? {
            totals.add(field_totals);
        }
        Ok(totals.into_metrics(start))
    }
}

/// Replace every reference with the payload the driver returns for it.
async fn retrieve_payloads(
    payloads: &mut [Payload],
    storage: &ExternalStorage,
    limiter: &Arc<dyn StorageDriverLimiter<StorageDriverClaim>>,
) -> Result<StorageOperationTotals, ExternalStorageError> {
    let mut by_driver: HashMap<String, (Vec<usize>, Vec<StorageDriverClaim>)> = HashMap::new();
    for (index, payload) in payloads.iter().enumerate() {
        if !is_plain_reference(payload) {
            continue;
        }
        let reference = parse_reference(payload)?;
        let (indices, claims) = by_driver.entry(reference.driver_name).or_default();
        indices.push(index);
        claims.push(StorageDriverClaim::new(reference.claim_data));
    }

    let mut totals = StorageOperationTotals {
        driver_names: by_driver.keys().cloned().collect(),
        ..Default::default()
    };

    // Resolve every driver first, so an unregistered name fails before any request is made.
    let mut work = Vec::with_capacity(by_driver.len());
    for (driver_name, group) in by_driver {
        let driver = storage
            .driver(&driver_name)
            .ok_or_else(|| ExternalStorageError::UnregisteredDriver(driver_name.clone()))?;
        work.push((driver_name, driver, group));
    }

    let mut pending: FuturesUnordered<_> = work
        .into_iter()
        .map(|(driver_name, driver, (indices, claims))| {
            let context = StorageDriverRetrieveContext::builder()
                .limiter(Arc::clone(limiter))
                .build();
            async move {
                let retrieved = driver
                    .retrieve(&context, claims)
                    .await
                    .map_err(ExternalStorageError::from)?;
                if retrieved.len() != indices.len() {
                    return Err(ExternalStorageError::DriverContract {
                        driver: driver_name,
                        requested: indices.len(),
                        returned: retrieved.len(),
                    });
                }
                Ok(indices.into_iter().zip(retrieved))
            }
        })
        .collect();

    while let Some(retrieved) = pending.try_next().await? {
        for (index, payload) in retrieved {
            totals.payload_count += 1;
            totals.total_size_bytes += payload.encoded_len() as u64;
            payloads[index] = payload;
        }
    }
    Ok(totals)
}

/// One driver and the payloads it takes: each payload's index and its pre-offload proto size.
type DriverGroup = (Arc<dyn StorageDriver>, Vec<(usize, i64)>);

/// Replace every eligible payload with a reference.
async fn store_payloads(
    payloads: &mut [Payload],
    storage: &ExternalStorage,
    namespace: Option<&str>,
    target: Option<&StorageDriverTargetInfo>,
    limiter: &Arc<dyn StorageDriverLimiter<Payload>>,
) -> Result<StorageOperationTotals, ExternalStorageError> {
    let select_context = StorageDriverSelectContext::builder()
        .maybe_target(target.cloned())
        .maybe_namespace(namespace.map(str::to_owned))
        .build();

    let mut by_driver: HashMap<String, DriverGroup> = HashMap::new();
    for (index, payload) in payloads.iter().enumerate() {
        let size = payload.encoded_len();
        if size < storage.payload_size_threshold() {
            continue;
        }
        let Some(driver) = storage
            .driver_selector()
            .select_driver(&select_context, payload)?
        else {
            continue;
        };
        // Checked by identity, so a driver built to look like a registered one is rejected.
        if !storage
            .driver(driver.name())
            .is_some_and(|registered| Arc::ptr_eq(registered, &driver))
        {
            return Err(ExternalStorageError::UnregisteredSelection(
                driver.name().to_owned(),
            ));
        }
        by_driver
            .entry(driver.name().to_owned())
            .or_insert_with(|| (Arc::clone(&driver), Vec::new()))
            .1
            .push((index, size as i64));
    }

    let totals = StorageOperationTotals {
        payload_count: by_driver
            .values()
            .map(|(_, group)| group.len() as u64)
            .sum(),
        total_size_bytes: by_driver
            .values()
            .flat_map(|(_, group)| group.iter().map(|&(_, size)| size as u64))
            .sum(),
        driver_names: by_driver.keys().cloned().collect(),
    };

    let mut pending: FuturesUnordered<_> = by_driver
        .into_iter()
        .map(|(driver_name, (driver, group))| {
            // Moved out rather than cloned because payloads can be large. Selection is complete by
            // now, so a selection error never leaves an emptied slot behind.
            let to_store: Vec<_> = group
                .iter()
                .map(|&(index, _)| std::mem::take(&mut payloads[index]))
                .collect();
            let context = StorageDriverStoreContext::builder()
                .maybe_target(target.cloned())
                .maybe_namespace(namespace.map(str::to_owned))
                .limiter(Arc::clone(limiter))
                .build();
            async move {
                let claims = driver
                    .store(&context, to_store)
                    .await
                    .map_err(ExternalStorageError::from)?;
                if claims.len() != group.len() {
                    return Err(ExternalStorageError::DriverContract {
                        driver: driver_name,
                        requested: group.len(),
                        returned: claims.len(),
                    });
                }
                let mut replaced = Vec::with_capacity(group.len());
                for ((index, size), claim) in group.into_iter().zip(claims) {
                    let reference = create_reference_payload(&driver_name, claim.claim_data, size)?;
                    replaced.push((index, reference));
                }
                Ok::<_, ExternalStorageError>(replaced)
            }
        })
        .collect();

    while let Some(replaced) = pending.try_next().await? {
        for (index, reference) in replaced {
            payloads[index] = reference;
        }
    }
    Ok(totals)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{
        external_storage::references::create_reference_payload,
        protos::temporal::api::{
            common::v1::{Header, Memo, Payloads, SearchAttributes},
            workflowservice::v1::SignalWithStartWorkflowExecutionRequest,
        },
    };
    use futures::future::{self, BoxFuture};
    use std::{
        collections::BTreeSet,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
    };
    use temporalio_common_wasm::data_converters::{
        StorageDriver, StorageDriverError, StorageDriverPermit, StorageDriverSelector,
        StorageDriverSelectorError,
    };

    /// Echoes each claim back as a payload (and each payload as a claim), recording the batch
    /// sizes it was called with. The in-flight counters let one test observe overlap.
    struct RecordingDriver {
        name: &'static str,
        batches: Arc<Mutex<Vec<usize>>>,
        // Released once every driver sharing it is in a request, so one test can prove overlap.
        barrier: Arc<tokio::sync::Barrier>,
    }

    impl RecordingDriver {
        // The common case: a one-party barrier that releases at once, so the driver does not wait.
        // The overlap test shares a wider barrier across drivers instead.
        fn new(name: &'static str, batches: Arc<Mutex<Vec<usize>>>) -> Self {
            Self {
                name,
                batches,
                barrier: Arc::new(tokio::sync::Barrier::new(1)),
            }
        }
    }

    impl StorageDriver for RecordingDriver {
        fn name(&self) -> &str {
            self.name
        }
        fn driver_type(&self) -> &str {
            "test.recordingdriver"
        }
        fn store(
            &self,
            _context: &temporalio_common_wasm::data_converters::StorageDriverStoreContext,
            payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            self.batches.lock().unwrap().push(payloads.len());
            let barrier = Arc::clone(&self.barrier);
            Box::pin(async move {
                // Block until every driver sharing this barrier is also in a request, proving the
                // requests overlap. A one-party barrier releases immediately.
                barrier.wait().await;
                Ok(payloads
                    .into_iter()
                    .map(|p| {
                        StorageDriverClaim::new(HashMap::from([(
                            "key".to_owned(),
                            String::from_utf8(p.data).unwrap(),
                        )]))
                    })
                    .collect())
            })
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            self.batches.lock().unwrap().push(claims.len());
            let barrier = Arc::clone(&self.barrier);
            Box::pin(async move {
                // Block until every driver sharing this barrier is also in a request, proving the
                // requests overlap. A one-party barrier releases immediately.
                barrier.wait().await;
                Ok(claims
                    .into_iter()
                    .map(|c| Payload {
                        metadata: HashMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
                        data: c.claim_data["key"].clone().into_bytes(),
                        external_payloads: vec![],
                    })
                    .collect())
            })
        }
    }

    struct PassThroughLimiter;
    impl<Item: Sync> StorageDriverLimiter<Item> for PassThroughLimiter {
        fn acquire<'a>(
            &'a self,
            _item: &'a Item,
        ) -> BoxFuture<'a, Result<StorageDriverPermit, StorageDriverError>> {
            Box::pin(future::ready(Ok(StorageDriverPermit::new(Box::new(())))))
        }
    }

    fn storage(name: &'static str, batches: Arc<Mutex<Vec<usize>>>) -> ExternalStorage {
        ExternalStorage::new(Arc::new(RecordingDriver::new(name, batches))).unwrap()
    }

    /// Never selects a driver. Retrieval ignores the selector, so this stands in where
    /// `with_selector` needs an argument it will not use.
    struct NeverSelects;
    impl temporalio_common_wasm::data_converters::StorageDriverSelector for NeverSelects {
        fn select_driver(
            &self,
            _context: &temporalio_common_wasm::data_converters::StorageDriverSelectContext,
            _payload: &Payload,
        ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError> {
            Ok(None)
        }
    }

    fn limiter() -> Arc<dyn StorageDriverLimiter<StorageDriverClaim>> {
        Arc::new(PassThroughLimiter)
    }

    fn reference(driver: &str, key: &str) -> Payload {
        create_reference_payload(
            driver,
            HashMap::from([("key".to_owned(), key.to_owned())]),
            99,
        )
        .unwrap()
    }

    fn inline(data: &str) -> Payload {
        Payload {
            metadata: HashMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
            data: data.as_bytes().to_vec(),
            external_payloads: vec![],
        }
    }

    #[tokio::test]
    async fn references_are_replaced_and_inline_payloads_untouched() {
        let batches = Arc::new(Mutex::new(vec![]));
        let storage = storage("mem", Arc::clone(&batches));
        let mut payloads = vec![
            inline("first"),
            reference("mem", "a"),
            inline("third"),
            reference("mem", "b"),
        ];

        retrieve_payloads(&mut payloads, &storage, &limiter())
            .await
            .unwrap();

        assert_eq!(payloads[0].data, b"first", "inline payload untouched");
        assert_eq!(payloads[1].data, b"a");
        assert_eq!(payloads[2].data, b"third", "inline payload untouched");
        assert_eq!(payloads[3].data, b"b");
        // One call for the driver, carrying both of its claims, not one call per payload.
        assert_eq!(*batches.lock().unwrap(), vec![2]);
    }

    #[tokio::test]
    async fn fields_are_processed_concurrently_up_to_the_per_message_limit() {
        let driver = PeakDriver::default();
        let storage = ExternalStorage::new(Arc::new(driver.clone()))
            .unwrap()
            .with_payload_size_threshold(0);
        let limit = storage.max_operations_per_message();
        let runner = ExternalStorageRunner::new(&storage, None);
        // Each memo entry is its own field.
        let mut memo = Memo {
            fields: (0..limit + 2).map(|i| (i.to_string(), sized(1))).collect(),
        };

        let (_, result) = runner.store_in(vec![(&mut memo, None)]).await;
        result.unwrap();
        assert_eq!(driver.peak.swap(0, Ordering::SeqCst), limit);
        runner.retrieve_in(&mut memo).await.unwrap();
        assert_eq!(driver.peak.load(Ordering::SeqCst), limit);
    }

    #[tokio::test]
    async fn two_drivers_retrieve_concurrently() {
        // Both drivers share this barrier, so each retrieve blocks until the other is also
        // running — only possible if they overlap. The timeout fails a sequential regression
        // instead of hanging on it.
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let make = |name: &'static str| -> Arc<dyn StorageDriver> {
            Arc::new(RecordingDriver {
                name,
                batches: Arc::new(Mutex::new(vec![])),
                barrier: Arc::clone(&barrier),
            })
        };
        let storage =
            ExternalStorage::with_selector(vec![make("a"), make("b")], Arc::new(NeverSelects))
                .unwrap();
        let mut payloads = vec![reference("a", "one"), reference("b", "two")];

        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            retrieve_payloads(&mut payloads, &storage, &limiter()),
        )
        .await
        .expect("drivers did not run concurrently")
        .unwrap();

        assert_eq!(payloads[0].data, b"one");
        assert_eq!(payloads[1].data, b"two");
    }

    /// Records the most requests it has had in flight at once. Each request yields once before
    /// finishing, so every request started together is in flight together.
    #[derive(Clone, Default)]
    struct PeakDriver {
        in_flight: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }

    impl PeakDriver {
        fn request<T: Send + 'static>(
            &self,
            results: Vec<T>,
        ) -> BoxFuture<'static, Result<Vec<T>, StorageDriverError>> {
            let this = self.clone();
            Box::pin(async move {
                let now = this.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                this.peak.fetch_max(now, Ordering::SeqCst);
                tokio::task::yield_now().await;
                this.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(results)
            })
        }
    }

    impl StorageDriver for PeakDriver {
        fn name(&self) -> &str {
            "peak"
        }
        fn driver_type(&self) -> &str {
            "test.peakdriver"
        }
        fn store(
            &self,
            _context: &StorageDriverStoreContext,
            payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            self.request(
                payloads
                    .iter()
                    .map(|_| StorageDriverClaim::new(HashMap::new()))
                    .collect(),
            )
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            self.request(claims.iter().map(|_| sized(1)).collect())
        }
    }

    struct StoringDriver {
        name: &'static str,
        stored: Arc<Mutex<Vec<Payload>>>,
    }

    impl StorageDriver for StoringDriver {
        fn name(&self) -> &str {
            self.name
        }
        fn driver_type(&self) -> &str {
            "test.storingdriver"
        }
        fn store(
            &self,
            _context: &StorageDriverStoreContext,
            payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            let stored = Arc::clone(&self.stored);
            Box::pin(async move {
                let mut held = stored.lock().unwrap();
                let claims = payloads
                    .into_iter()
                    .map(|p| {
                        held.push(p);
                        StorageDriverClaim::new(HashMap::from([(
                            "key".to_owned(),
                            format!("k{}", held.len() - 1),
                        )]))
                    })
                    .collect();
                Ok(claims)
            })
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            _claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            Box::pin(future::ready(Ok(vec![])))
        }
    }

    /// Fails every request with an I/O error.
    struct FailingDriver;

    impl FailingDriver {
        async fn fail<T>() -> Result<T, StorageDriverError> {
            Err(StorageDriverError::Other(
                std::io::Error::other("bucket unreachable").into(),
            ))
        }
    }

    impl StorageDriver for FailingDriver {
        fn name(&self) -> &str {
            "mem"
        }
        fn driver_type(&self) -> &str {
            "test.failing"
        }
        fn store(
            &self,
            _context: &StorageDriverStoreContext,
            _payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            Box::pin(Self::fail())
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            _claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            Box::pin(Self::fail())
        }
    }

    /// Returns an empty batch regardless of input, so store and retrieve both violate the
    /// one-result-per-input contract.
    struct MiscountingDriver {
        name: &'static str,
    }
    impl StorageDriver for MiscountingDriver {
        fn name(&self) -> &str {
            self.name
        }
        fn driver_type(&self) -> &str {
            "test.miscounting"
        }
        fn store(
            &self,
            _context: &StorageDriverStoreContext,
            _payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            Box::pin(future::ready(Ok(vec![])))
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            _claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            Box::pin(future::ready(Ok(vec![])))
        }
    }

    /// Routes each payload to the driver keyed by its first data byte, declining any other.
    struct SelectByFirstByte(HashMap<u8, Arc<dyn StorageDriver>>);
    impl StorageDriverSelector for SelectByFirstByte {
        fn select_driver(
            &self,
            _context: &StorageDriverSelectContext,
            payload: &Payload,
        ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError> {
            Ok(payload
                .data
                .first()
                .and_then(|b| self.0.get(b))
                .map(Arc::clone))
        }
    }

    /// Returns the one driver it was built with, whether or not that driver is registered.
    struct FixedSelector(Arc<dyn StorageDriver>);
    impl StorageDriverSelector for FixedSelector {
        fn select_driver(
            &self,
            _context: &StorageDriverSelectContext,
            _payload: &Payload,
        ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError> {
            Ok(Some(Arc::clone(&self.0)))
        }
    }

    struct FailingSelector;
    impl StorageDriverSelector for FailingSelector {
        fn select_driver(
            &self,
            _context: &StorageDriverSelectContext,
            _payload: &Payload,
        ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError> {
            Err(StorageDriverSelectorError::Other(
                std::io::Error::other("no bucket for this namespace").into(),
            ))
        }
    }

    fn store_limiter() -> Arc<dyn StorageDriverLimiter<Payload>> {
        Arc::new(PassThroughLimiter)
    }

    fn filled(byte: u8, bytes: usize) -> Payload {
        Payload {
            metadata: HashMap::from([("encoding".to_owned(), b"json/plain".to_vec())]),
            data: vec![byte; bytes],
            external_payloads: vec![],
        }
    }

    fn sized(bytes: usize) -> Payload {
        filled(b'x', bytes)
    }

    fn storage_with_threshold(
        threshold: usize,
        stored: Arc<Mutex<Vec<Payload>>>,
    ) -> ExternalStorage {
        ExternalStorage::new(Arc::new(StoringDriver {
            name: "mem",
            stored,
        }))
        .unwrap()
        .with_payload_size_threshold(threshold)
    }

    #[tokio::test]
    async fn a_payload_at_the_threshold_is_offloaded_and_a_smaller_one_is_not() {
        let small = sized(8);
        let at_threshold = sized(64);
        let threshold = at_threshold.encoded_len();
        assert!(small.encoded_len() < threshold);
        let stored = Arc::new(Mutex::new(vec![]));
        let storage = storage_with_threshold(threshold, Arc::clone(&stored));
        let mut payloads = vec![small.clone(), at_threshold.clone()];

        store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap();

        assert_eq!(payloads[0], small, "below the threshold, left inline");
        assert!(
            crate::external_storage::references::is_plain_reference(&payloads[1]),
            "only the one at the threshold was offloaded"
        );
        // What the driver was handed is byte-identical to what history would have held inline.
        assert_eq!(stored.lock().unwrap()[0], at_threshold);
    }

    #[tokio::test]
    async fn the_reference_records_the_pre_offload_size() {
        let stored = Arc::new(Mutex::new(vec![]));
        let storage = storage_with_threshold(1, Arc::clone(&stored));
        let payload = sized(100);
        let size = payload.encoded_len() as i64;
        let mut payloads = vec![payload];

        store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap();

        assert_eq!(payloads[0].external_payloads[0].size_bytes, size);
    }

    #[tokio::test]
    async fn a_driver_the_selector_invented_is_rejected() {
        let stored = Arc::new(Mutex::new(vec![]));
        let registered: Arc<dyn StorageDriver> = Arc::new(StoringDriver {
            name: "mem",
            stored: Arc::clone(&stored),
        });
        // Same name, different instance.
        let impostor: Arc<dyn StorageDriver> = Arc::new(StoringDriver {
            name: "mem",
            stored: Arc::clone(&stored),
        });
        let storage =
            ExternalStorage::with_selector(vec![registered], Arc::new(FixedSelector(impostor)))
                .unwrap()
                .with_payload_size_threshold(1);
        let mut payloads = vec![sized(50)];

        let err = store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            ExternalStorageError::UnregisteredSelection(name) if name == "mem"
        ));
    }

    #[tokio::test]
    async fn a_store_driver_returning_the_wrong_number_of_claims_is_an_error() {
        let driver: Arc<dyn StorageDriver> = Arc::new(MiscountingDriver { name: "mem" });
        let storage = ExternalStorage::with_selector(
            vec![Arc::clone(&driver)],
            Arc::new(FixedSelector(driver)),
        )
        .unwrap()
        .with_payload_size_threshold(1);
        let mut payloads = vec![sized(50)];

        let err = store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            ExternalStorageError::DriverContract {
                driver,
                requested: 1,
                returned: 0,
            } if driver == "mem"
        ));
    }

    #[tokio::test]
    async fn a_driver_failure_is_reported_with_the_drivers_error() {
        let storage = ExternalStorage::new(Arc::new(FailingDriver))
            .unwrap()
            .with_payload_size_threshold(1);

        let store_err = store_payloads(&mut [sized(50)], &storage, None, None, &store_limiter())
            .await
            .unwrap_err();
        let retrieve_err = retrieve_payloads(&mut [reference("mem", "a")], &storage, &limiter())
            .await
            .unwrap_err();

        for err in [store_err, retrieve_err] {
            let ExternalStorageError::Driver(StorageDriverError::Other(source)) = &err else {
                panic!("got {err:?}");
            };
            assert!(source.downcast_ref::<std::io::Error>().is_some());
            assert_eq!(source.to_string(), "bucket unreachable");
        }
    }

    #[tokio::test]
    async fn a_selector_failure_fails_the_store_with_the_selectors_error() {
        let stored = Arc::new(Mutex::new(vec![]));
        let driver: Arc<dyn StorageDriver> = Arc::new(StoringDriver {
            name: "mem",
            stored: Arc::clone(&stored),
        });
        let storage = ExternalStorage::with_selector(vec![driver], Arc::new(FailingSelector))
            .unwrap()
            .with_payload_size_threshold(1);
        let mut payloads = vec![sized(50)];

        let err = store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap_err();

        let ExternalStorageError::Selector(StorageDriverSelectorError::Other(source)) = &err else {
            panic!("got {err:?}");
        };
        assert!(source.downcast_ref::<std::io::Error>().is_some());
        assert_eq!(source.to_string(), "no bucket for this namespace");
        assert!(stored.lock().unwrap().is_empty());
        assert_eq!(payloads, vec![sized(50)]);
    }

    #[tokio::test]
    async fn a_retrieve_driver_returning_the_wrong_number_of_payloads_is_an_error() {
        let storage = ExternalStorage::new(Arc::new(MiscountingDriver { name: "mem" })).unwrap();
        let mut payloads = vec![reference("mem", "a")];

        let err = retrieve_payloads(&mut payloads, &storage, &limiter())
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            ExternalStorageError::DriverContract {
                driver,
                requested: 1,
                returned: 0,
            } if driver == "mem"
        ));
    }

    #[tokio::test]
    async fn a_payload_the_selector_declines_stays_inline() {
        let stored = Arc::new(Mutex::new(vec![]));
        let driver: Arc<dyn StorageDriver> = Arc::new(StoringDriver { name: "a", stored });
        // Routes a payload beginning with b'a' and declines one beginning with b'z'.
        let storage = ExternalStorage::with_selector(
            vec![Arc::clone(&driver)],
            Arc::new(SelectByFirstByte(HashMap::from([(b'a', driver)]))),
        )
        .unwrap()
        .with_payload_size_threshold(1);
        let declined = filled(b'z', 50);
        let mut payloads = vec![filled(b'a', 50), declined.clone()];

        store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap();

        assert!(
            is_plain_reference(&payloads[0]),
            "the routed payload was offloaded"
        );
        assert_eq!(
            payloads[1], declined,
            "the declined payload was left inline"
        );
    }

    #[tokio::test]
    async fn each_pass_reports_the_payloads_bytes_and_drivers_it_moved() {
        let a: Arc<dyn StorageDriver> = Arc::new(RecordingDriver::new("a", Default::default()));
        let b: Arc<dyn StorageDriver> = Arc::new(RecordingDriver::new("b", Default::default()));
        let size = filled(b'a', 50).encoded_len();
        let storage = ExternalStorage::with_selector(
            vec![Arc::clone(&a), Arc::clone(&b)],
            Arc::new(SelectByFirstByte(HashMap::from([(b'a', a), (b'b', b)]))),
        )
        .unwrap()
        .with_payload_size_threshold(size);
        let runner = ExternalStorageRunner::new(&storage, None);
        let mut message = Payloads {
            payloads: vec![
                filled(b'a', 50),
                filled(b'b', 50),
                filled(b'b', 50),
                filled(b'a', 1),
            ],
        };
        // The payload under the threshold stays inline, so it is not counted.
        let expected = StorageOperationTotals {
            payload_count: 3,
            total_size_bytes: 3 * size as u64,
            driver_names: BTreeSet::from(["a".to_owned(), "b".to_owned()]),
        };

        let (stored, result) = runner.store_in(vec![(&mut message, None)]).await;
        result.unwrap();
        assert_eq!(stored.unwrap().totals, expected);
        let retrieved = runner.retrieve_in(&mut message).await.unwrap().unwrap();
        assert_eq!(retrieved.totals, expected);

        let mut under_threshold = Payloads {
            payloads: vec![filled(b'a', 1)],
        };
        let (nothing_to_store, result) = runner.store_in(vec![(&mut under_threshold, None)]).await;
        result.unwrap();
        assert_eq!(nothing_to_store, None);
    }

    #[tokio::test]
    async fn payloads_are_grouped_by_driver_and_restored_in_order() {
        let batches_a = Arc::new(Mutex::new(vec![]));
        let batches_b = Arc::new(Mutex::new(vec![]));
        let make =
            |name: &'static str, batches: &Arc<Mutex<Vec<usize>>>| -> Arc<dyn StorageDriver> {
                Arc::new(RecordingDriver::new(name, Arc::clone(batches)))
            };
        let a = make("a", &batches_a);
        let b = make("b", &batches_b);
        let storage = ExternalStorage::with_selector(
            vec![Arc::clone(&a), Arc::clone(&b)],
            Arc::new(SelectByFirstByte(HashMap::from([(b'a', a), (b'b', b)]))),
        )
        .unwrap()
        .with_payload_size_threshold(1);
        // Interleaved, so grouping by driver and restoring to original order both matter.
        let mut payloads = vec![
            filled(b'a', 50),
            filled(b'b', 50),
            filled(b'a', 50),
            filled(b'b', 50),
        ];

        store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap();

        for p in &payloads {
            assert!(is_plain_reference(p));
        }
        // One call per driver, each carrying that driver's two payloads.
        assert_eq!(*batches_a.lock().unwrap(), vec![2]);
        assert_eq!(*batches_b.lock().unwrap(), vec![2]);
        // References landed back on the positions they came from.
        let driver_at = |i: usize| parse_reference(&payloads[i]).unwrap().driver_name;
        assert_eq!(driver_at(0), "a");
        assert_eq!(driver_at(1), "b");
        assert_eq!(driver_at(2), "a");
        assert_eq!(driver_at(3), "b");
    }

    #[tokio::test]
    async fn a_threshold_of_zero_offloads_every_payload() {
        let stored = Arc::new(Mutex::new(vec![]));
        let storage = storage_with_threshold(0, Arc::clone(&stored));
        let mut payloads = vec![sized(1), sized(8)];

        store_payloads(&mut payloads, &storage, None, None, &store_limiter())
            .await
            .unwrap();

        assert!(is_plain_reference(&payloads[0]));
        assert!(is_plain_reference(&payloads[1]));
        assert_eq!(stored.lock().unwrap().len(), 2);
    }

    /// Holds what it stores, under the name `mem`, so it can be retrieved again.
    pub(in crate::external_storage) struct RoundTripDriver {
        pub(in crate::external_storage) stored: Arc<Mutex<HashMap<String, Payload>>>,
    }

    impl StorageDriver for RoundTripDriver {
        fn name(&self) -> &str {
            "mem"
        }
        fn driver_type(&self) -> &str {
            "test.roundtrip"
        }
        fn store(
            &self,
            _context: &StorageDriverStoreContext,
            payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            let stored = Arc::clone(&self.stored);
            Box::pin(async move {
                let mut held = stored.lock().unwrap();
                Ok(payloads
                    .into_iter()
                    .map(|p| {
                        let key = format!("k{}", held.len());
                        held.insert(key.clone(), p);
                        StorageDriverClaim::new(HashMap::from([("key".to_owned(), key)]))
                    })
                    .collect())
            })
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            let stored = Arc::clone(&self.stored);
            Box::pin(async move {
                let held = stored.lock().unwrap();
                claims
                    .into_iter()
                    .map(|c| {
                        held.get(&c.claim_data["key"]).cloned().ok_or_else(|| {
                            StorageDriverError::Other("stored payload not found".into())
                        })
                    })
                    .collect()
            })
        }
    }

    #[tokio::test]
    async fn a_message_makes_the_round_trip_through_the_runner() {
        let stored = Arc::new(Mutex::new(HashMap::new()));
        let driver: Arc<dyn StorageDriver> = Arc::new(RoundTripDriver {
            stored: Arc::clone(&stored),
        });
        let storage = ExternalStorage::with_selector(
            vec![Arc::clone(&driver)],
            Arc::new(FixedSelector(driver)),
        )
        .unwrap()
        .with_payload_size_threshold(1);
        let runner = ExternalStorageRunner::new(&storage, None);
        let mut request = request_with_large_payloads();
        let before = request.clone();

        let (_, result) = runner.store_in(vec![(&mut request, None)]).await;
        result.unwrap();
        assert!(is_plain_reference(
            &request.input.as_ref().unwrap().payloads[0]
        ));

        runner.retrieve_in(&mut request).await.unwrap();

        // Every field is back to what it was, search attributes included because they never left.
        assert_eq!(request, before);
    }

    #[tokio::test]
    async fn the_runner_reports_a_driver_it_does_not_know() {
        let batches = Arc::new(Mutex::new(vec![]));
        let storage = storage("mem", Arc::clone(&batches));
        let runner = ExternalStorageRunner::new(&storage, None);
        // A reference to the registered driver sits beside the unknown one.
        let mut request = SignalWithStartWorkflowExecutionRequest {
            input: Some(Payloads {
                payloads: vec![reference("mem", "a"), reference("nope", "b")],
            }),
            ..Default::default()
        };

        let err = runner.retrieve_in(&mut request).await.unwrap_err();

        assert!(matches!(
            err,
            ExternalStorageError::UnregisteredDriver(name) if name == "nope"
        ));
        // Drivers are resolved before any request, so the registered one was never called.
        assert!(batches.lock().unwrap().is_empty());
    }

    // ---- over a real message graph ----

    /// A request with a reference in every payload-bearing field the walk reaches, including
    /// search attributes, which must be left alone.
    fn request_with_references() -> SignalWithStartWorkflowExecutionRequest {
        SignalWithStartWorkflowExecutionRequest {
            input: Some(Payloads {
                payloads: vec![reference("mem", "input-0"), reference("mem", "input-1")],
            }),
            signal_input: Some(Payloads {
                payloads: vec![reference("mem", "signal-0")],
            }),
            memo: Some(Memo {
                fields: HashMap::from([("m".to_owned(), reference("mem", "memo-0"))]),
            }),
            header: Some(Header {
                fields: HashMap::from([("h".to_owned(), reference("mem", "header-0"))]),
            }),
            search_attributes: Some(SearchAttributes {
                indexed_fields: HashMap::from([("s".to_owned(), reference("mem", "sa-0"))]),
            }),
            ..Default::default()
        }
    }

    /// The same request, but with payloads large enough to store rather than references.
    fn request_with_large_payloads() -> SignalWithStartWorkflowExecutionRequest {
        SignalWithStartWorkflowExecutionRequest {
            input: Some(Payloads {
                payloads: vec![filled(b'a', 500), filled(b'b', 500)],
            }),
            signal_input: Some(Payloads {
                payloads: vec![filled(b'c', 500)],
            }),
            memo: Some(Memo {
                fields: HashMap::from([("m".to_owned(), filled(b'd', 500))]),
            }),
            header: Some(Header {
                fields: HashMap::from([("h".to_owned(), filled(b'e', 500))]),
            }),
            search_attributes: Some(SearchAttributes {
                indexed_fields: HashMap::from([("s".to_owned(), filled(b'f', 500))]),
            }),
            ..Default::default()
        }
    }

    async fn run_store_pass(
        request: &mut SignalWithStartWorkflowExecutionRequest,
        stored: Arc<Mutex<Vec<Payload>>>,
    ) {
        let storage = storage_with_threshold(1, stored);
        let runner = ExternalStorageRunner::new(&storage, None);
        let (_, result) = runner.store_in(vec![(request, None)]).await;
        result.unwrap();
    }

    #[tokio::test]
    async fn every_other_payload_bearing_field_is_stored() {
        let stored = Arc::new(Mutex::new(vec![]));
        let mut request = request_with_large_payloads();
        let search_attributes = request.search_attributes.clone();

        run_store_pass(&mut request, Arc::clone(&stored)).await;

        for payload in [
            &request.input.as_ref().unwrap().payloads[0],
            &request.input.as_ref().unwrap().payloads[1],
            &request.signal_input.as_ref().unwrap().payloads[0],
            &request.memo.as_ref().unwrap().fields["m"],
            &request.header.as_ref().unwrap().fields["h"],
        ] {
            assert!(is_plain_reference(payload));
        }
        // The five stored payloads, and not the search attribute.
        assert_eq!(stored.lock().unwrap().len(), 5);
        // The server indexes search attributes literally, so they are left exactly as they were.
        assert_eq!(request.search_attributes, search_attributes);
    }

    #[tokio::test]
    async fn every_other_payload_bearing_field_is_retrieved() {
        let batches = Arc::new(Mutex::new(vec![]));
        let storage = storage("mem", Arc::clone(&batches));
        let runner = ExternalStorageRunner::new(&storage, None);
        let mut request = request_with_references();
        let search_attributes = request.search_attributes.clone();

        runner.retrieve_in(&mut request).await.unwrap();

        // Search attributes are indexed literally, so they are left untouched and still reference
        // external storage afterward.
        assert_eq!(request.search_attributes, search_attributes);
        assert!(crate::external_storage::references::is_plain_reference(
            &request.search_attributes.as_ref().unwrap().indexed_fields["s"]
        ));
        let input = request.input.unwrap().payloads;
        assert_eq!(input[0].data, b"input-0");
        assert_eq!(input[1].data, b"input-1");
        assert_eq!(request.signal_input.unwrap().payloads[0].data, b"signal-0");
        assert_eq!(request.memo.unwrap().fields["m"].data, b"memo-0");
        assert_eq!(request.header.unwrap().fields["h"].data, b"header-0");

        // One call per driver per payload-bearing field: input (2 claims), signal_input, memo,
        // header. Search attributes are skipped, so there is no fifth call.
        let mut sizes = batches.lock().unwrap().clone();
        sizes.sort_unstable();
        assert_eq!(sizes, vec![1, 1, 1, 2]);
    }

    #[tokio::test]
    async fn with_no_storage_configured_messages_pass_through() {
        let mut request = request_with_large_payloads();
        let before = request.clone();

        let (_, stored) = store_in(None, vec![(&mut request, None)], None).await;
        stored.unwrap();
        retrieve_in(None, &mut request).await.unwrap();

        assert_eq!(request, before);
    }
}
