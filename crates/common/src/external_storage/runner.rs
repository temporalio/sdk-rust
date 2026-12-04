//! Stores large payloads in external storage and fetches them back.
//!
//! Outbound, a payload at or above the configured size threshold is handed to a storage driver and
//! replaced by a reference to what the driver stored. Inbound, references are swapped back for the
//! payloads they point at. [`store_in`] and [`retrieve_in`] run either direction over a whole message,
//! visiting every payload-bearing field except search attributes, which the server has to be able
//! to read.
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
#[cfg(feature = "payload-cache")]
use temporalio_common_wasm::data_converters::NamespacedPayloadCache;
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

/// Replace every eligible payload in an outbound message with a reference. Does nothing when no
/// external storage is configured.
///
/// On error the message is left partly processed and must not be used.
pub(crate) async fn store_in<M: PayloadFieldCollectable + Send>(
    storage: Option<&ExternalStorage>,
    message: &mut M,
    namespace: Option<&str>,
    target: Option<&StorageDriverTargetInfo>,
) -> Result<Option<StorageOperationMetrics>, ExternalStorageError> {
    match storage {
        Some(storage) => {
            ExternalStorageRunner::new(storage, namespace)
                .store_in(message, target)
                .await
        }
        None => Ok(None),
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

const CACHE_KEY_PREFIX: &str = "v0/temporal/extstore/";

/// The payload cache key for a stored payload's claim within a namespace. Each part is prefixed
/// with its UTF-8 byte length, and claim entries are ordered by the UTF-8 bytes of their keys.
fn claim_cache_key(
    namespace: &str,
    driver_name: &str,
    claim_data: &HashMap<String, String>,
) -> String {
    fn push_length_prefixed(key: &mut String, value: &str) {
        key.push_str(&value.len().to_string());
        key.push(':');
        key.push_str(value);
    }
    let mut entries: Vec<_> = claim_data.iter().collect();
    entries.sort_unstable_by_key(|(claim_key, _)| *claim_key);
    let mut key = CACHE_KEY_PREFIX.to_owned();
    push_length_prefixed(&mut key, namespace);
    push_length_prefixed(&mut key, driver_name);
    for (claim_key, claim_value) in entries {
        push_length_prefixed(&mut key, claim_key);
        push_length_prefixed(&mut key, claim_value);
    }
    key
}

/// The payload cache bound to the external storage, if any. Cache failures are never errors: a
/// failed lookup is a miss and a failed write is ignored.
#[derive(Clone, Copy)]
struct BoundCache<'a> {
    #[cfg(feature = "payload-cache")]
    cache: Option<&'a NamespacedPayloadCache>,
    #[cfg(not(feature = "payload-cache"))]
    _storage: std::marker::PhantomData<&'a ExternalStorage>,
}

impl<'a> BoundCache<'a> {
    fn new(storage: &'a ExternalStorage) -> Self {
        #[cfg(feature = "payload-cache")]
        return Self {
            cache: storage.payload_cache(),
        };
        #[cfg(not(feature = "payload-cache"))]
        {
            let _ = storage;
            Self {
                _storage: std::marker::PhantomData,
            }
        }
    }

    fn is_enabled(&self) -> bool {
        #[cfg(feature = "payload-cache")]
        return self.cache.is_some();
        #[cfg(not(feature = "payload-cache"))]
        false
    }

    /// The cache key for a claim, or `None` when there is no cache to look it up in.
    fn key(&self, driver_name: &str, claim_data: &HashMap<String, String>) -> Option<String> {
        #[cfg(feature = "payload-cache")]
        let namespace = self.cache.map(|cache| cache.namespace.as_str());
        #[cfg(not(feature = "payload-cache"))]
        let namespace: Option<&str> = None;
        namespace.map(|namespace| claim_cache_key(namespace, driver_name, claim_data))
    }

    async fn get(&self, key: &str) -> Option<Payload> {
        #[cfg(feature = "payload-cache")]
        if let Some(cache) = self.cache {
            return cache.cache.get(key).await.ok().flatten();
        }
        let _ = key;
        None
    }

    async fn set(&self, key: &str, payload: &Payload) {
        #[cfg(feature = "payload-cache")]
        if let Some(cache) = self.cache {
            let _ = cache.cache.set(key, payload).await;
        }
        let _ = (key, payload);
    }
}

/// Drives external storage for the payloads reachable from one activation or request.
///
/// A worker completion holds many commands that offload to different targets, so the caller
/// matches on the command and calls `store_in` once for each part of a command that has its own
/// target. A uniform message, such as a client request, is a single call.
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

    /// Replace every eligible payload in a message with a reference.
    ///
    /// On error the message is left partly processed and must not be used.
    pub(crate) async fn store_in<M: PayloadFieldCollectable + Send>(
        &self,
        message: &mut M,
        target: Option<&StorageDriverTargetInfo>,
    ) -> Result<Option<StorageOperationMetrics>, ExternalStorageError> {
        let start = Instant::now();
        let mut totals = StorageOperationTotals::default();
        // Boxed and collected first so the stream holds no closures, without which the compiler
        // cannot prove a caller's future is `Send`.
        let stores: Vec<_> = transformable_fields(message)
            .map(|field| {
                store_payloads(
                    field.into_payloads_mut(),
                    self.storage,
                    self.namespace,
                    target,
                    &self.store_limiter,
                )
                .boxed()
            })
            .collect();
        let mut stored =
            stream::iter(stores).buffer_unordered(self.storage.max_operations_per_message());
        while let Some(field_totals) = stored.try_next().await? {
            totals.add(field_totals);
        }
        Ok(totals.into_metrics(start))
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

/// One driver's references: each payload's index and cache key, and the claims to retrieve.
type ReferenceGroup = (Vec<(usize, Option<String>)>, Vec<StorageDriverClaim>);

/// Replace every reference with the payload the cache or the driver returns for it. Only cache
/// misses are requested from drivers, and only those count toward the returned totals.
async fn retrieve_payloads(
    payloads: &mut [Payload],
    storage: &ExternalStorage,
    limiter: &Arc<dyn StorageDriverLimiter<StorageDriverClaim>>,
) -> Result<StorageOperationTotals, ExternalStorageError> {
    let cache = BoundCache::new(storage);
    let mut by_driver: HashMap<String, ReferenceGroup> = HashMap::new();
    for (index, payload) in payloads.iter().enumerate() {
        if !is_plain_reference(payload) {
            continue;
        }
        let reference = parse_reference(payload)?;
        let cache_key = cache.key(&reference.driver_name, &reference.claim_data);
        let (indices, claims) = by_driver.entry(reference.driver_name).or_default();
        indices.push((index, cache_key));
        claims.push(StorageDriverClaim::new(reference.claim_data));
    }

    // Resolve every driver first, so an unregistered name fails before any request is made.
    let mut work = Vec::with_capacity(by_driver.len());
    for (driver_name, group) in by_driver {
        let driver = storage
            .driver(&driver_name)
            .ok_or_else(|| ExternalStorageError::UnregisteredDriver(driver_name.clone()))?;
        work.push((driver_name, driver, group));
    }

    let cache_hits = future::join_all(work.iter().map(|(_, _, (indices, _))| {
        future::join_all(indices.iter().map(|(_, cache_key)| async move {
            match cache_key {
                Some(key) => cache.get(key).await,
                None => None,
            }
        }))
    }))
    .await;
    for ((_, _, (indices, claims)), group_hits) in work.iter_mut().zip(cache_hits) {
        let mut misses = Vec::with_capacity(indices.len());
        let mut missed_claims = Vec::with_capacity(claims.len());
        for ((entry, claim), hit) in indices.drain(..).zip(claims.drain(..)).zip(group_hits) {
            match hit {
                Some(payload) => payloads[entry.0] = payload,
                None => {
                    misses.push(entry);
                    missed_claims.push(claim);
                }
            }
        }
        *indices = misses;
        *claims = missed_claims;
    }
    work.retain(|(_, _, (indices, _))| !indices.is_empty());

    let mut totals = StorageOperationTotals {
        driver_names: work
            .iter()
            .map(|(driver_name, _, _)| driver_name.clone())
            .collect(),
        ..Default::default()
    };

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
                let mut placed = Vec::with_capacity(indices.len());
                for ((index, cache_key), payload) in indices.into_iter().zip(retrieved) {
                    if let Some(key) = cache_key {
                        cache.set(&key, &payload).await;
                    }
                    placed.push((index, payload));
                }
                Ok(placed)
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
    let cache = BoundCache::new(storage);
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
            let cache_copies: Vec<_> = to_store
                .iter()
                .map(|payload| cache.is_enabled().then(|| payload.clone()))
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
                for (((index, size), claim), cache_copy) in
                    group.into_iter().zip(claims).zip(cache_copies)
                {
                    let cache_key = cache.key(&driver_name, &claim.claim_data);
                    let reference = create_reference_payload(&driver_name, claim.claim_data, size)?;
                    if let (Some(key), Some(payload)) = (cache_key, cache_copy) {
                        cache.set(&key, &payload).await;
                    }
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

        runner.store_in(&mut memo, None).await.unwrap();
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

        let stored = runner.store_in(&mut message, None).await.unwrap().unwrap();
        assert_eq!(stored.totals, expected);
        let retrieved = runner.retrieve_in(&mut message).await.unwrap().unwrap();
        assert_eq!(retrieved.totals, expected);

        let nothing_to_store = runner
            .store_in(
                &mut Payloads {
                    payloads: vec![filled(b'a', 1)],
                },
                None,
            )
            .await
            .unwrap();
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

        runner.store_in(&mut request, None).await.unwrap();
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
        runner.store_in(request, None).await.unwrap();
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

        store_in(None, &mut request, None, None).await.unwrap();
        retrieve_in(None, &mut request).await.unwrap();

        assert_eq!(request, before);
    }

    #[test]
    fn the_cache_key_is_built_from_the_namespace_driver_and_sorted_claim() {
        let claim = |entries: &[(&str, &str)]| -> HashMap<String, String> {
            entries
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect()
        };
        assert_eq!(
            claim_cache_key(
                "my-ns",
                "aws-s3",
                &claim(&[("key", "1"), ("bucket", "abc")])
            ),
            "v0/temporal/extstore/5:my-ns6:aws-s36:bucket3:abc3:key1:1"
        );
        assert_eq!(
            claim_cache_key("ns", "d", &claim(&[("k", "é")])),
            "v0/temporal/extstore/2:ns1:d1:k2:é"
        );
        assert_eq!(
            claim_cache_key("ns", "d", &claim(&[("\u{FF01}", "a"), ("\u{1D11E}", "b")])),
            "v0/temporal/extstore/2:ns1:d3:\u{FF01}1:a4:\u{1D11E}1:b"
        );
        assert_ne!(
            claim_cache_key("ns", "s3", &claim(&[("a", "1:b1:2")])),
            claim_cache_key("ns", "s3", &claim(&[("a", "1"), ("b", "2")]))
        );
    }

    #[cfg(feature = "payload-cache")]
    mod payload_cache {
        use super::*;
        use crate::data_converters::DataConverter;
        use anyhow::anyhow;
        use temporalio_common_wasm::data_converters::{
            InMemoryPayloadCache, PayloadCache, PayloadCacheError,
        };

        /// An in-memory cache that counts its calls.
        #[derive(Default)]
        struct CountingCache {
            inner: InMemoryPayloadCache,
            gets: AtomicUsize,
        }

        impl PayloadCache for CountingCache {
            fn get<'a>(
                &'a self,
                key: &'a str,
            ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
                self.gets.fetch_add(1, Ordering::SeqCst);
                self.inner.get(key)
            }
            fn set<'a>(
                &'a self,
                key: &'a str,
                payload: &'a Payload,
            ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
                self.inner.set(key, payload)
            }
        }

        struct FailingCache;

        impl PayloadCache for FailingCache {
            fn get<'a>(
                &'a self,
                _key: &'a str,
            ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
                Box::pin(future::ready(Err(anyhow!("cache unreachable").into())))
            }
            fn set<'a>(
                &'a self,
                _key: &'a str,
                _payload: &'a Payload,
            ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
                Box::pin(future::ready(Err(anyhow!("cache unreachable").into())))
            }
        }

        /// Every lookup waits until the barrier's other parties are also looking up, then misses.
        struct BarrierCache(tokio::sync::Barrier);

        impl PayloadCache for BarrierCache {
            fn get<'a>(
                &'a self,
                _key: &'a str,
            ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
                Box::pin(async move {
                    self.0.wait().await;
                    Ok(None)
                })
            }
            fn set<'a>(
                &'a self,
                _key: &'a str,
                _payload: &'a Payload,
            ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
                Box::pin(future::ready(Ok(true)))
            }
        }

        /// Records each write only after yielding several times, so a write the runner did not
        /// wait for would not be recorded yet when the operation returns.
        #[derive(Default)]
        struct SlowWriteCache {
            written: Mutex<Vec<String>>,
        }

        impl PayloadCache for SlowWriteCache {
            fn get<'a>(
                &'a self,
                _key: &'a str,
            ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
                Box::pin(future::ready(Ok(None)))
            }
            fn set<'a>(
                &'a self,
                key: &'a str,
                _payload: &'a Payload,
            ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
                Box::pin(async move {
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                    self.written.lock().unwrap().push(key.to_owned());
                    Ok(true)
                })
            }
        }

        /// The recording driver with a threshold of zero, so every payload is offloaded, with the
        /// cache bound for namespace `ns` the way the client binds it.
        fn cached_converter(
            batches: Arc<Mutex<Vec<usize>>>,
            cache: Arc<dyn PayloadCache>,
        ) -> DataConverter {
            namespaced_converter(batches, cache, "ns")
        }

        /// [`cached_converter`] with the cache bound for `namespace`.
        fn namespaced_converter(
            batches: Arc<Mutex<Vec<usize>>>,
            cache: Arc<dyn PayloadCache>,
            namespace: &str,
        ) -> DataConverter {
            DataConverter::default()
                .with_external_storage(storage("mem", batches).with_payload_size_threshold(0))
                .with_payload_cache(Some(NamespacedPayloadCache {
                    cache,
                    namespace: namespace.to_owned(),
                }))
        }

        fn mem_key(key: &str) -> String {
            claim_cache_key(
                "ns",
                "mem",
                &HashMap::from([("key".to_owned(), key.to_owned())]),
            )
        }

        #[tokio::test]
        async fn an_upload_fills_the_cache_so_reading_it_back_skips_the_driver() {
            let batches = Arc::new(Mutex::new(vec![]));
            let cache = Arc::new(CountingCache::default());
            let converter = cached_converter(Arc::clone(&batches), cache.clone());
            let storage = converter.external_storage().unwrap();
            let original = inline("large");
            let mut payloads = vec![original.clone()];

            store_payloads(&mut payloads, storage, None, None, &store_limiter())
                .await
                .unwrap();
            let totals = retrieve_payloads(&mut payloads, storage, &limiter())
                .await
                .unwrap();

            assert_eq!(payloads[0], original);
            assert_eq!(
                *batches.lock().unwrap(),
                vec![1],
                "only the store reached the driver"
            );
            assert_eq!(totals.payload_count, 0, "a hit is not a download");
            assert!(totals.driver_names.is_empty());
        }

        #[tokio::test]
        async fn a_miss_is_downloaded_and_cached() {
            let batches = Arc::new(Mutex::new(vec![]));
            let cache = Arc::new(CountingCache::default());
            let converter = cached_converter(Arc::clone(&batches), cache.clone());
            let storage = converter.external_storage().unwrap();

            let mut first = vec![reference("mem", "a")];
            retrieve_payloads(&mut first, storage, &limiter())
                .await
                .unwrap();
            let mut second = vec![reference("mem", "a")];
            retrieve_payloads(&mut second, storage, &limiter())
                .await
                .unwrap();

            assert_eq!(first[0].data, b"a");
            assert_eq!(second, first);
            assert_eq!(
                *batches.lock().unwrap(),
                vec![1],
                "the second read was a hit"
            );
            assert_eq!(
                cache.inner.get(&mem_key("a")).await.unwrap(),
                Some(first[0].clone())
            );
        }

        #[tokio::test]
        async fn a_partial_hit_downloads_only_the_misses() {
            let batches = Arc::new(Mutex::new(vec![]));
            let cache = Arc::new(CountingCache::default());
            cache
                .inner
                .set(&mem_key("a"), &inline("cached a"))
                .await
                .unwrap();
            let converter = cached_converter(Arc::clone(&batches), cache.clone());
            let storage = converter.external_storage().unwrap();
            let mut payloads = vec![reference("mem", "a"), reference("mem", "b")];

            let totals = retrieve_payloads(&mut payloads, storage, &limiter())
                .await
                .unwrap();

            assert_eq!(payloads[0].data, b"cached a");
            assert_eq!(payloads[1].data, b"b");
            assert_eq!(*batches.lock().unwrap(), vec![1], "one claim requested");
            assert_eq!(totals.payload_count, 1);
        }

        #[tokio::test]
        async fn a_payload_cached_in_one_namespace_is_downloaded_in_another() {
            let batches = Arc::new(Mutex::new(vec![]));
            let cache: Arc<dyn PayloadCache> = Arc::new(InMemoryPayloadCache::default());
            let in_a = namespaced_converter(Arc::clone(&batches), Arc::clone(&cache), "ns-a");
            let in_b = namespaced_converter(Arc::clone(&batches), Arc::clone(&cache), "ns-b");
            let mut payloads = vec![inline("large")];

            store_payloads(
                &mut payloads,
                in_a.external_storage().unwrap(),
                None,
                None,
                &store_limiter(),
            )
            .await
            .unwrap();
            let totals =
                retrieve_payloads(&mut payloads, in_b.external_storage().unwrap(), &limiter())
                    .await
                    .unwrap();

            assert!(
                cache
                    .get(&claim_cache_key(
                        "ns-a",
                        "mem",
                        &HashMap::from([("key".to_owned(), "large".to_owned())]),
                    ))
                    .await
                    .unwrap()
                    .is_some()
            );
            assert_eq!(payloads[0].data, b"large");
            assert_eq!(
                *batches.lock().unwrap(),
                vec![1, 1],
                "the read reached the driver"
            );
            assert_eq!(totals.payload_count, 1);
        }

        #[tokio::test]
        async fn a_failing_cache_never_fails_the_operation() {
            let batches = Arc::new(Mutex::new(vec![]));
            let converter = cached_converter(Arc::clone(&batches), Arc::new(FailingCache));
            let storage = converter.external_storage().unwrap();
            let original = inline("large");
            let mut payloads = vec![original.clone()];

            store_payloads(&mut payloads, storage, None, None, &store_limiter())
                .await
                .unwrap();
            retrieve_payloads(&mut payloads, storage, &limiter())
                .await
                .unwrap();

            assert_eq!(payloads[0].data, b"large");
            assert_eq!(
                *batches.lock().unwrap(),
                vec![1, 1],
                "the read fell back to the driver"
            );
        }

        #[tokio::test]
        async fn lookups_run_concurrently() {
            let batches = Arc::new(Mutex::new(vec![]));
            let cache = Arc::new(BarrierCache(tokio::sync::Barrier::new(2)));
            let converter = cached_converter(Arc::clone(&batches), cache);
            let storage = converter.external_storage().unwrap();
            let mut payloads = vec![reference("mem", "a"), reference("mem", "b")];

            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                retrieve_payloads(&mut payloads, storage, &limiter()),
            )
            .await
            .expect("lookups did not run concurrently")
            .unwrap();

            assert_eq!(payloads[0].data, b"a");
            assert_eq!(payloads[1].data, b"b");
        }

        #[tokio::test]
        async fn writes_finish_before_the_operation_returns() {
            let cache = Arc::new(SlowWriteCache::default());
            let converter = cached_converter(Arc::new(Mutex::new(vec![])), cache.clone());
            let storage = converter.external_storage().unwrap();
            let mut stored = vec![inline("x")];
            let mut retrieved = vec![reference("mem", "y")];

            store_payloads(&mut stored, storage, None, None, &store_limiter())
                .await
                .unwrap();
            retrieve_payloads(&mut retrieved, storage, &limiter())
                .await
                .unwrap();

            assert_eq!(
                *cache.written.lock().unwrap(),
                vec![mem_key("x"), mem_key("y")]
            );
        }

        #[tokio::test]
        async fn an_unregistered_driver_fails_before_any_lookup() {
            let cache = Arc::new(CountingCache::default());
            let converter = cached_converter(Arc::new(Mutex::new(vec![])), cache.clone());
            let storage = converter.external_storage().unwrap();
            let mut payloads = vec![reference("mem", "a"), reference("other", "b")];

            let result = retrieve_payloads(&mut payloads, storage, &limiter()).await;

            assert!(matches!(
                result,
                Err(ExternalStorageError::UnregisteredDriver(name)) if name == "other"
            ));
            assert_eq!(cache.gets.load(Ordering::SeqCst), 0);
        }
    }
}
