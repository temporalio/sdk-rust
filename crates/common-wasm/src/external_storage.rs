//! External storage contracts: offloading large payloads to a user-supplied driver instead of
//! sending them inline to the Temporal server. A small reference takes each payload's place.
//!
//! This module is private. The contracts are published from [`crate::data_converters`], beside the
//! [`DataConverter`](crate::data_converters::DataConverter) the configuration hangs off, which is
//! the only reason they are defined in this crate: drivers are implemented and invoked outside of
//! WASM, by the worker and client, never from workflow code. The reference wire format lives in
//! `temporalio-common`, alongside the payload visitor and the proto JSON support it needs.

#[cfg(feature = "payload-cache")]
use crate::data_converters::NamespacedPayloadCache;
use crate::protos::temporal::api::common::v1::Payload;
use futures::future::BoxFuture;
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

const DEFAULT_PAYLOAD_SIZE_THRESHOLD: usize = 256 * 1024;

/// What a driver returns for a stored payload, used to retrieve it later. The SDK wraps it in the
/// reference that replaces the payload on the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct StorageDriverClaim {
    /// Data the driver needs to retrieve the payload. This is written into history, so it must
    /// contain everything required for retrieval and must not contain secrets.
    pub claim_data: HashMap<String, String>,
}

impl StorageDriverClaim {
    /// Create a claim from the data a driver needs to retrieve the payload later.
    pub fn new(claim_data: HashMap<String, String>) -> Self {
        Self { claim_data }
    }
}

/// Identity of the workflow a payload is being stored on behalf of. Also used for workflow
/// activities, which store against their owning workflow rather than themselves.
#[derive(Clone, Debug, Default, PartialEq, Eq, bon::Builder)]
#[builder(state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct StorageDriverWorkflowInfo {
    /// Workflow namespace.
    pub namespace: String,
    /// Workflow id, when known.
    pub id: Option<String>,
    /// Run id, when known. Absent when the run is not yet determined, such as when starting a child
    /// workflow or continuing as new.
    pub run_id: Option<String>,
    /// Workflow type name, when known. Named `workflow_type` because `type` is a reserved word.
    pub workflow_type: Option<String>,
}

/// Identity of a standalone activity a payload is being stored on behalf of.
#[derive(Clone, Debug, Default, PartialEq, Eq, bon::Builder)]
#[builder(state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct StorageDriverActivityInfo {
    /// Activity namespace.
    pub namespace: String,
    /// Activity id, when known.
    pub id: Option<String>,
    /// Run id, when known.
    pub run_id: Option<String>,
    /// Activity type name, when known. Named `activity_type` because `type` is a reserved word.
    pub activity_type: Option<String>,
}

/// Identity of a Nexus operation a payload is being stored on behalf of. It has no namespace, since
/// the caller and the handler of an operation can be in different namespaces.
#[derive(Clone, Debug, Default, PartialEq, Eq, bon::Builder)]
#[builder(state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct StorageDriverNexusInfo {
    /// Endpoint name, when known. A handler may not be given the endpoint it was called through.
    pub endpoint: Option<String>,
    /// Service name, when known.
    pub service: Option<String>,
    /// Operation name, when known.
    pub operation: Option<String>,
}

/// The workflow, standalone activity or Nexus operation a payload is being stored on behalf of.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StorageDriverTargetInfo {
    /// Stored on behalf of a workflow.
    Workflow(StorageDriverWorkflowInfo),
    /// Stored on behalf of a standalone activity.
    Activity(StorageDriverActivityInfo),
    /// Stored on behalf of a Nexus operation.
    Nexus(StorageDriverNexusInfo),
}

/// Held for the duration of one storage request. The limit is released when this is dropped.
#[must_use = "the permit is released as soon as it is dropped; bind it for the whole request"]
pub struct StorageDriverPermit {
    _guard: Box<dyn Send>,
}

impl StorageDriverPermit {
    /// Wrap whatever a limiter uses to hold the permit.
    pub fn new(guard: Box<dyn Send>) -> Self {
        Self { _guard: guard }
    }
}

impl fmt::Debug for StorageDriverPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageDriverPermit")
            .finish_non_exhaustive()
    }
}

/// Bounds how many external storage requests are in flight at once. The SDK supplies one on
/// [`StorageDriverStoreContext`] and [`StorageDriverRetrieveContext`]; a driver calls it rather
/// than implementing it.
///
/// The SDK cannot see the requests a driver makes, so the limit works only if the driver acquires
/// a permit for each request.
pub trait StorageDriverLimiter<Item>: Send + Sync {
    /// Acquire a permit for one request, waiting until the limits allow it.
    ///
    /// Holding a single permit across a fan out satisfies the signature while quietly defeating
    /// the limit. Do not acquire more than one permit for a given request: at the limit, every
    /// holder would be waiting for a permit only another holder can release.
    ///
    /// `item` is what the request covers, a payload when storing and a claim when retrieving.
    fn acquire<'a>(
        &'a self,
        item: &'a Item,
    ) -> BoxFuture<'a, Result<StorageDriverPermit, StorageDriverError>>;
}

const DEFAULT_MAX_DRIVER_OPERATIONS: usize = 64;
const DEFAULT_MAX_OPERATIONS_PER_MESSAGE: usize = 8;

fn check_limit(value: usize, name: &str) -> Result<(), ExternalStorageConfigError> {
    if value == 0 {
        return Err(ExternalStorageConfigError(format!(
            "{name} must be at least 1"
        )));
    }
    Ok(())
}

/// The external storage configuration is not usable.
#[derive(Debug, thiserror::Error)]
#[error("Invalid external storage configuration: {0}")]
pub struct ExternalStorageConfigError(String);

/// Limits on how many external storage requests may be in flight at once.
// Crate-private, along with the methods that set and read it, until the SDK enforces these limits.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) struct ExternalStorageConcurrency {
    /// Maximum requests in flight at once across every driver registered on the owning
    /// [`ExternalStorage`]. Each worker and each client gets its own concurrency limit of this
    /// size. Defaults to 64.
    pub max_driver_operations: usize,
    /// Maximum requests in flight at once on behalf of a single message, such as one activation,
    /// activity task, Nexus operation, or client request. Every message gets its own concurrency
    /// limit of this size, which stops a message carrying many large payloads from starving the
    /// rest. Defaults to 8.
    pub max_operations_per_message: usize,
}

impl Default for ExternalStorageConcurrency {
    fn default() -> Self {
        Self {
            max_driver_operations: DEFAULT_MAX_DRIVER_OPERATIONS,
            max_operations_per_message: DEFAULT_MAX_OPERATIONS_PER_MESSAGE,
        }
    }
}

#[bon::bon]
impl ExternalStorageConcurrency {
    /// Create concurrency limits. Each must be at least 1, and each defaults when omitted.
    #[allow(dead_code)]
    #[builder]
    pub(crate) fn new(
        #[builder(default = DEFAULT_MAX_DRIVER_OPERATIONS)] max_driver_operations: usize,
        #[builder(default = DEFAULT_MAX_OPERATIONS_PER_MESSAGE)] max_operations_per_message: usize,
    ) -> Result<Self, ExternalStorageConfigError> {
        check_limit(max_driver_operations, "max_driver_operations")?;
        check_limit(max_operations_per_message, "max_operations_per_message")?;
        Ok(Self {
            max_driver_operations,
            max_operations_per_message,
        })
    }
}

/// Context given to [`StorageDriver::store`].
#[derive(Clone, bon::Builder)]
#[builder(state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct StorageDriverStoreContext {
    /// The workflow, standalone activity or Nexus operation the payloads are being stored on behalf
    /// of. `None` when the SDK cannot tell, such as when an activity is completed through the
    /// client by its task token.
    pub target: Option<StorageDriverTargetInfo>,
    /// The namespace of the client or worker performing the store. `None` when it is not known.
    pub namespace: Option<String>,
    /// Limiter for this driver's store requests.
    pub limiter: Arc<dyn StorageDriverLimiter<Payload>>,
}

impl fmt::Debug for StorageDriverStoreContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageDriverStoreContext")
            .field("target", &self.target)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

/// Context given to [`StorageDriverSelector::select_driver`].
#[derive(Clone, Debug, Default, bon::Builder)]
#[builder(state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct StorageDriverSelectContext {
    /// The workflow, standalone activity or Nexus operation the payload is being stored on behalf
    /// of. `None` when the SDK cannot tell, such as when an activity is completed through the
    /// client by its task token.
    pub target: Option<StorageDriverTargetInfo>,
    /// The namespace of the client or worker performing the store. `None` when it is not known.
    pub namespace: Option<String>,
}

/// Context given to [`StorageDriver::retrieve`].
///
/// This deliberately carries no target. A payload must be retrievable from its
/// [`StorageDriverClaim`] alone, since the same payload can be read from a different execution than
/// the one that stored it.
#[derive(Clone, bon::Builder)]
#[builder(state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct StorageDriverRetrieveContext {
    /// Limiter for this driver's retrieve requests.
    pub limiter: Arc<dyn StorageDriverLimiter<StorageDriverClaim>>,
}

impl fmt::Debug for StorageDriverRetrieveContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageDriverRetrieveContext")
            .finish_non_exhaustive()
    }
}

/// Returned as errors from storage drivers.
///
/// To return a driver's own error type with `?`, implement
/// `From<YourError> for StorageDriverError`. Otherwise, wrap an error with
/// `StorageDriverError::Other(error.into())`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StorageDriverError {
    /// Any driver failure.
    #[error(transparent)]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

/// Stores and retrieves payloads in an external storage system.
///
/// Implementations are called concurrently and must be thread safe.
pub trait StorageDriver: Send + Sync {
    /// Name of this driver instance, unique among the drivers registered on one [`ExternalStorage`].
    /// This is written into history alongside every payload the driver stores and routes retrieval
    /// back to the same driver, so renaming a deployed driver makes everything it stored
    /// unretrievable.
    fn name(&self) -> &str;

    /// Identifier for this driver implementation, for example `aws.s3driver`. Unlike [`Self::name`]
    /// this is identical across every instance of the same implementation and across SDK languages.
    /// Named `driver_type` because `type` is a reserved word.
    fn driver_type(&self) -> &str;

    /// Store the given payloads, returning one claim per payload in the same order.
    fn store(
        &self,
        context: &StorageDriverStoreContext,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>>;

    /// Retrieve the payloads for the given claims, returning one payload per claim in the same
    /// order.
    fn retrieve(
        &self,
        context: &StorageDriverRetrieveContext,
        claims: Vec<StorageDriverClaim>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>>;
}

/// Returned as errors from storage driver selectors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StorageDriverSelectorError {
    /// Any selector failure.
    #[error(transparent)]
    Other(#[from] Box<dyn std::error::Error + Send + Sync>),
}

/// Chooses which driver stores a payload, or returns `None` to pass the payload through.
pub trait StorageDriverSelector: Send + Sync {
    /// Select the driver for this payload.
    ///
    /// Return an error when no registered driver suits the payload and it must not stay inline.
    /// The store then fails with
    /// [`ExternalStorageError::Selector`](crate::data_converters::ExternalStorageError::Selector)
    /// instead of writing the payload to history.
    fn select_driver(
        &self,
        context: &StorageDriverSelectContext,
        payload: &Payload,
    ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError>;
}

/// Configuration for offloading large payloads to an external storage system instead of sending
/// them inline to the Temporal server.
///
/// A payload at or above [`Self::payload_size_threshold`] is handed to a [`StorageDriver`] and
/// replaced on the wire by a small reference to what the driver stored. Workers and clients swap
/// references back for the payloads they point at when they read them, except that a workflow's
/// fetched history is returned as stored, references included. References are encoded with the
/// payload codec, like any other payload. Configure it with
/// [`DataConverter::with_external_storage`](crate::data_converters::DataConverter::with_external_storage).
/// Drivers are called by the worker and the client, never from workflow code.
///
/// Validated when constructed rather than when used, so a misconfiguration surfaces at startup
/// instead of on the first payload large enough to offload.
///
/// # Limitations
///
/// This API is experimental and may change without notice. For now:
///
/// - Up to 8 of a message's payload fields are stored or retrieved at once. Storage requests are not
///   otherwise limited.
/// - Replaying a workflow stores its payloads again.
#[derive(Clone)]
pub struct ExternalStorage {
    drivers: Vec<Arc<dyn StorageDriver>>,
    driver_selector: Arc<dyn StorageDriverSelector>,
    payload_size_threshold: usize,
    concurrency: ExternalStorageConcurrency,
    encode_references: bool,
    #[cfg(feature = "payload-cache")]
    payload_cache: Option<NamespacedPayloadCache>,
}

impl fmt::Debug for ExternalStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalStorage")
            .field(
                "drivers",
                &self.drivers.iter().map(|d| d.name()).collect::<Vec<_>>(),
            )
            .field("payload_size_threshold", &self.payload_size_threshold)
            .field("concurrency", &self.concurrency)
            .finish_non_exhaustive()
    }
}

impl ExternalStorage {
    /// Configure external storage with a single driver that stores every eligible payload.
    pub fn new(driver: Arc<dyn StorageDriver>) -> Result<Self, ExternalStorageConfigError> {
        let selected = Arc::clone(&driver);
        Self::with_selector(vec![driver], Arc::new(SingleDriverSelector(selected)))
    }

    /// Configure external storage with a selector choosing among several drivers.
    ///
    /// A selector is required here rather than optional, so that registering several drivers with
    /// no way to route between them cannot be expressed at all.
    pub fn with_selector(
        drivers: Vec<Arc<dyn StorageDriver>>,
        driver_selector: Arc<dyn StorageDriverSelector>,
    ) -> Result<Self, ExternalStorageConfigError> {
        if drivers.is_empty() {
            return Err(ExternalStorageConfigError(
                "at least one driver is required".to_owned(),
            ));
        }
        let mut names = HashSet::with_capacity(drivers.len());
        for driver in &drivers {
            let name = driver.name();
            // The name is the routing key written into history, so a driver without one can never
            // be resolved on the retrieval side.
            if name.is_empty() {
                return Err(ExternalStorageConfigError(
                    "driver name cannot be empty".to_owned(),
                ));
            }
            if !names.insert(name) {
                return Err(ExternalStorageConfigError(format!(
                    "multiple drivers given with name '{name}'"
                )));
            }
        }
        Ok(Self {
            drivers,
            driver_selector,
            payload_size_threshold: DEFAULT_PAYLOAD_SIZE_THRESHOLD,
            concurrency: ExternalStorageConcurrency::default(),
            encode_references: true,
            #[cfg(feature = "payload-cache")]
            payload_cache: None,
        })
    }

    /// Set the minimum encoded payload size, in bytes, that is offloaded. Payloads at or above this
    /// size are offloaded; smaller ones are left inline. Zero offloads every payload. Defaults to
    /// 256 KiB.
    #[must_use]
    pub fn with_payload_size_threshold(mut self, payload_size_threshold: usize) -> Self {
        self.payload_size_threshold = payload_size_threshold;
        self
    }

    /// Set the limits on how many storage requests may be in flight at once.
    #[allow(dead_code)]
    #[must_use]
    pub(crate) fn with_concurrency(mut self, concurrency: ExternalStorageConcurrency) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Set whether the references that replace offloaded payloads are encoded with the payload
    /// codec. Defaults to on. SDK releases that predate encoded references cannot read them: Rust
    /// before v1.4.0, Go before v1.53.0, Java before v1.42.0, Python before 1.38.0, TypeScript
    /// before v1.28.0, .NET before 1.23.0 and Ruby before v1.13.0.
    ///
    /// For testing only, and may be removed without notice. Turning it off writes the plain,
    /// unmarked references that histories written by earlier releases hold.
    #[doc(hidden)]
    #[must_use]
    pub fn with_encoded_references(mut self, encode_references: bool) -> Self {
        self.encode_references = encode_references;
        self
    }

    /// Whether the references that replace offloaded payloads are encoded with the payload codec.
    #[doc(hidden)]
    pub fn encodes_references(&self) -> bool {
        self.encode_references
    }

    /// The limits on how many storage requests may be in flight at once.
    #[allow(dead_code)]
    pub(crate) fn concurrency(&self) -> &ExternalStorageConcurrency {
        &self.concurrency
    }

    /// How many of one message's payload fields may be stored or retrieved at once.
    // Hidden rather than crate-private because the SDK applies it from another crate. Remove once
    // the concurrency configuration is public.
    #[doc(hidden)]
    pub fn max_operations_per_message(&self) -> usize {
        self.concurrency.max_operations_per_message
    }

    #[cfg(feature = "payload-cache")]
    #[must_use]
    pub(crate) fn with_payload_cache(
        mut self,
        payload_cache: Option<NamespacedPayloadCache>,
    ) -> Self {
        self.payload_cache = payload_cache;
        self
    }

    /// The payload cache the runner reads and writes, if one is bound.
    #[cfg(feature = "payload-cache")]
    #[doc(hidden)]
    pub fn payload_cache(&self) -> Option<&NamespacedPayloadCache> {
        self.payload_cache.as_ref()
    }

    /// The registered drivers.
    pub fn drivers(&self) -> &[Arc<dyn StorageDriver>] {
        &self.drivers
    }

    /// The selector choosing which driver stores each payload.
    pub fn driver_selector(&self) -> &Arc<dyn StorageDriverSelector> {
        &self.driver_selector
    }

    /// The minimum encoded payload size, in bytes, that is offloaded.
    pub fn payload_size_threshold(&self) -> usize {
        self.payload_size_threshold
    }

    /// The driver registered under the given name, if any.
    pub fn driver(&self, name: &str) -> Option<&Arc<dyn StorageDriver>> {
        self.drivers.iter().find(|d| d.name() == name)
    }
}

struct SingleDriverSelector(Arc<dyn StorageDriver>);

impl StorageDriverSelector for SingleDriverSelector {
    fn select_driver(
        &self,
        _context: &StorageDriverSelectContext,
        _payload: &Payload,
    ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError> {
        Ok(Some(Arc::clone(&self.0)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future;

    struct FakeDriver(&'static str);

    impl StorageDriver for FakeDriver {
        fn name(&self) -> &str {
            self.0
        }
        fn driver_type(&self) -> &str {
            "test.fakedriver"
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

    struct NullSelector;

    impl StorageDriverSelector for NullSelector {
        fn select_driver(
            &self,
            _context: &StorageDriverSelectContext,
            _payload: &Payload,
        ) -> Result<Option<Arc<dyn StorageDriver>>, StorageDriverSelectorError> {
            Ok(None)
        }
    }

    fn driver(name: &'static str) -> Arc<dyn StorageDriver> {
        Arc::new(FakeDriver(name))
    }

    #[test]
    fn concurrency_defaults_to_the_spec_values_and_each_limit_overrides_alone() {
        // The spec's defaults; `#[non_exhaustive]` makes the builder the only way to set one limit
        // without restating the other.
        let defaults = ExternalStorageConcurrency::default();
        assert_eq!(defaults.max_driver_operations, 64);
        assert_eq!(defaults.max_operations_per_message, 8);
        assert_eq!(
            ExternalStorage::new(Arc::new(FakeDriver("mem")))
                .unwrap()
                .concurrency(),
            &defaults
        );

        let only_shared = ExternalStorageConcurrency::builder()
            .max_driver_operations(10)
            .build()
            .unwrap();
        assert_eq!(only_shared.max_driver_operations, 10);
        assert_eq!(only_shared.max_operations_per_message, 8);

        let only_message = ExternalStorageConcurrency::builder()
            .max_operations_per_message(2)
            .build()
            .unwrap();
        assert_eq!(only_message.max_driver_operations, 64);
        assert_eq!(only_message.max_operations_per_message, 2);
    }

    #[test]
    fn a_limit_of_zero_is_rejected() {
        assert!(matches!(
            ExternalStorageConcurrency::builder()
                .max_driver_operations(0)
                .build(),
            Err(ExternalStorageConfigError(_))
        ));
        assert!(matches!(
            ExternalStorageConcurrency::builder()
                .max_operations_per_message(0)
                .build(),
            Err(ExternalStorageConfigError(_))
        ));
    }

    #[test]
    fn configuration_is_validated_when_built() {
        assert!(matches!(
            ExternalStorage::with_selector(vec![], Arc::new(NullSelector)),
            Err(ExternalStorageConfigError(_))
        ));
        assert!(matches!(
            ExternalStorage::with_selector(vec![driver("")], Arc::new(NullSelector)),
            Err(ExternalStorageConfigError(_))
        ));
        assert!(matches!(
            ExternalStorage::with_selector(
                vec![driver("dup"), driver("dup")],
                Arc::new(NullSelector)
            ),
            Err(ExternalStorageConfigError(_))
        ));
    }
}
