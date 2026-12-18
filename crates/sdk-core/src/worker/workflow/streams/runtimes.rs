//! A Worker's Stream runtimes by Store name, and the settings for Core's writes to each Store.

use crate::worker::workflow::WFMachinesError;
use std::{collections::HashMap, sync::Arc, time::Duration};
use temporalio_streams::{StreamRuntime, proto::sdk::StreamRef};

/// Maximum Store name length in bytes. Markers in History include the Store name, so this keeps
/// them small. A call with a longer name fails its Workflow Task, and [`StreamRuntimes::new`]
/// rejects such names up front.
const MAX_STORE_NAME_BYTES: usize = 4096;

/// Errors from building [`StreamRuntimes`] or changing their [`StreamSettings`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StreamRuntimesError {
    /// A Store name is longer than 4096 bytes.
    #[error(
        "The Store name of a Stream runtime has {bytes} bytes, more than {max}",
        max = MAX_STORE_NAME_BYTES
    )]
    StoreNameTooLong {
        /// The length of the longest Store name.
        bytes: usize,
    },
    /// One runtime is registered under two Store names. Appends are ordered per Store name, so this
    /// could reorder appends to one Stream.
    #[error(
        "The Stream runtime for Store `{name}` is also registered under {first}. Register each \
         runtime under one name."
    )]
    RuntimeUnderTwoNames {
        /// The later of the two names, in sorted order.
        name: String,
        /// The earlier name, quoted, or "the empty name".
        first: String,
    },
    /// `retry_initial_interval` is zero, which would retry in a tight loop, or exceeds
    /// `retry_max_interval`.
    #[error(
        "The Stream setting `retry_initial_interval` must be more than 0 and at most \
         `retry_max_interval`"
    )]
    RetryInitialInterval,
    /// `try_deadline` is zero, which would time out every try immediately.
    #[error("The Stream setting `try_deadline` must be more than 0")]
    TryDeadline,
    /// `max_concurrent_requests` is zero, which would stop every append, or above the most that a
    /// semaphore can count.
    #[error(
        "The Stream setting `max_concurrent_requests` must be more than 0 and at most \
         `tokio::sync::Semaphore::MAX_PERMITS`"
    )]
    MaxConcurrentRequests,
    /// The settings are for a Store that has no runtime.
    #[error("This Worker has no Stream runtime for {store}")]
    UnknownStore {
        /// The Store name, quoted, or "the empty name".
        store: String,
    },
}

/// A Worker's Stream runtimes keyed by Store name, plus the settings for Core's writes to each
/// Store. A Stream command with no Store name uses the runtime registered under the empty name.
/// Each Store uses its own settings if it has them, and the Worker's settings if not.
///
/// Core checks each value when it's set, and nothing changes one later.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    settings: StreamSettings,
    store_settings: Arc<HashMap<String, StreamSettings>>,
}

impl StreamRuntimes {
    /// Creates runtimes keyed by Store name, with default settings. If a name repeats, the last
    /// runtime wins.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::StoreNameTooLong`] for a Store name over 4096 bytes, or
    /// [`StreamRuntimesError::RuntimeUnderTwoNames`] if one runtime is registered under two names.
    pub fn new(
        runtimes: impl IntoIterator<Item = (String, Arc<StreamRuntime>)>,
    ) -> Result<Self, StreamRuntimesError> {
        let runtimes: HashMap<_, _> = runtimes.into_iter().collect();
        let longest = runtimes.keys().map(String::len).max().unwrap_or(0);
        if longest > MAX_STORE_NAME_BYTES {
            return Err(StreamRuntimesError::StoreNameTooLong { bytes: longest });
        }
        // Sorted so the error reports the same pair regardless of map order.
        let mut sorted: Vec<_> = runtimes.iter().collect();
        sorted.sort_unstable_by_key(|(name, _)| *name);
        let mut first_names = HashMap::with_capacity(sorted.len());
        for (name, runtime) in sorted {
            if let Some(first) = first_names.insert(Arc::as_ptr(runtime), name) {
                let first = if first.is_empty() {
                    "the empty name".to_string()
                } else {
                    format!("`{first}`")
                };
                return Err(StreamRuntimesError::RuntimeUnderTwoNames {
                    name: name.clone(),
                    first,
                });
            }
        }
        Ok(Self {
            runtimes: Arc::new(runtimes),
            settings: StreamSettings::default(),
            store_settings: Default::default(),
        })
    }

    /// Sets the settings of every Store that has no settings of its own.
    ///
    /// # Errors
    ///
    /// Returns the [`StreamRuntimesError`] for the first out-of-range setting.
    pub fn with_settings(mut self, settings: StreamSettings) -> Result<Self, StreamRuntimesError> {
        settings.check()?;
        self.settings = settings;
        Ok(self)
    }

    /// Sets all the settings of one Store. The Store doesn't use the settings from
    /// [`Self::with_settings`], not even for fields that `settings` leaves at their defaults. To
    /// change one field, start from [`Self::settings`] for the Store.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::UnknownStore`] if no runtime is registered under `store`,
    /// or the [`StreamRuntimesError`] for the first out-of-range setting.
    pub fn with_store_settings(
        mut self,
        store: &str,
        settings: StreamSettings,
    ) -> Result<Self, StreamRuntimesError> {
        if !self.runtimes.contains_key(store) {
            let store = if store.is_empty() {
                "the empty name".to_string()
            } else {
                format!("the Store `{store:.256}`")
            };
            return Err(StreamRuntimesError::UnknownStore { store });
        }
        settings.check()?;
        Arc::make_mut(&mut self.store_settings).insert(store.to_string(), settings);
        Ok(self)
    }

    /// The names of the registered Stores.
    pub(crate) fn stores(&self) -> impl Iterator<Item = &str> {
        self.runtimes.keys().map(String::as_str)
    }

    /// The runtime registered for `store`, if any.
    pub fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// The settings for Core's writes to `store`, or the Worker's settings if `store` has none of
    /// its own.
    pub fn settings(&self, store: &str) -> StreamSettings {
        self.store_settings
            .get(store)
            .copied()
            .unwrap_or(self.settings)
    }

    /// Fails unless the Worker has a runtime for the Store of `stream`. An empty Store name
    /// selects the runtime registered under the empty name.
    pub(crate) fn check_store(&self, stream: &StreamRef) -> Result<(), WFMachinesError> {
        let store = &stream.store;
        if self.runtimes.contains_key(store) {
            return Ok(());
        }
        let message = if store.is_empty() {
            "A Stream command with no Store name needs a Stream runtime under the empty name"
                .to_string()
        } else {
            // Store names in commands aren't length-checked, so only the start goes in the message.
            format!("This Worker has no Stream runtime for the Store `{store:.256}`")
        };
        Err(WFMachinesError::Stream(message))
    }
}

/// Settings for Core's consumer of the append queues of a Store, which writes a queue that the
/// Store gives back. They set how it retries an append and how many requests the Worker has in
/// flight to that Store. [`StreamRuntimes::with_settings`] sets them for every Store that has no
/// settings of its own, and [`StreamRuntimes::with_store_settings`] sets them for one Store.
///
/// An append is retried when the Store returns
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable) or doesn't
/// respond within `try_deadline`, until the Store answers or Core refuses it at `outage_deadline`.
/// As for a running Local Activity, the Workflow Task completes at its heartbeat while an append
/// is unanswered, and the appends continue in the next one. The command that ends the Workflow
/// waits for the appends before it until the heartbeat. The Workflow then ends, and the appends
/// that the Store hasn't answered may be missing from their Streams, as a running Local Activity
/// is given up there.
#[derive(Clone, Copy, Debug, PartialEq, Eq, bon::Builder)]
#[non_exhaustive]
pub struct StreamSettings {
    /// Wait after the first failed try, 100 ms by default, doubling after each further failure.
    /// Each wait is randomized by up to 20% so appends that failed together don't retry together.
    /// Must be nonzero and at most `retry_max_interval`.
    #[builder(default = Duration::from_millis(100))]
    pub retry_initial_interval: Duration,
    /// Maximum wait between tries, before jitter, 2 s by default.
    #[builder(default = Duration::from_secs(2))]
    pub retry_max_interval: Duration,
    /// How long each try waits for the Store, 5 s by default. Must be nonzero.
    #[builder(default = Duration::from_secs(5))]
    pub try_deadline: Duration,
    /// How long an append is resent through an outage before Core may refuse it, 1 minute by
    /// default. The outage starts when the first failed try of the append ends. A failed try after
    /// this long refuses the append with `StoreUnavailable` if a `FlushStream` of its Stream waits
    /// for an answer, since that `FlushStream` reports the refusal to Workflow code. A
    /// `FlushStream` waits from the completion that issues it. With none waiting, the append is
    /// resent until the Store answers. The later appends up to that
    /// `FlushStream` receive the same refusal, and the appends after it wait until History has the
    /// refusal. Zero refuses an append at its first failed try while a `FlushStream` waits.
    #[builder(default = Duration::from_secs(60))]
    pub outage_deadline: Duration,
    /// The most requests that the Worker has in flight to one Store at once, 100 by default. A try
    /// over the limit waits for a free slot, and a try that waits to retry gives its slot back.
    /// Must be nonzero and at most
    /// [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS).
    #[builder(default = 100)]
    pub max_concurrent_requests: usize,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl StreamSettings {
    fn check(&self) -> Result<(), StreamRuntimesError> {
        let first = self.retry_initial_interval;
        if first.is_zero() || first > self.retry_max_interval {
            return Err(StreamRuntimesError::RetryInitialInterval);
        }
        if self.try_deadline.is_zero() {
            return Err(StreamRuntimesError::TryDeadline);
        }
        let requests = self.max_concurrent_requests;
        if requests == 0 || requests > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(StreamRuntimesError::MaxConcurrentRequests);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use temporalio_streams::record::StoreLimits;

    #[test]
    fn one_runtime_under_two_names_is_refused() {
        let runtime = || {
            let store = Arc::new(MemoryStore::default());
            Arc::new(StreamRuntime::new(store, StoreLimits::default()))
        };
        let shared = runtime();
        let two_names = [(String::new(), shared.clone()), ("mem".to_string(), shared)];
        let error = StreamRuntimes::new(two_names).unwrap_err();
        assert_eq!(
            error,
            StreamRuntimesError::RuntimeUnderTwoNames {
                name: "mem".to_string(),
                first: "the empty name".to_string(),
            }
        );
        assert_eq!(
            error.to_string(),
            "The Stream runtime for Store `mem` is also registered under the empty name. Register \
             each runtime under one name."
        );
        let two_runtimes = [(String::new(), runtime()), ("mem".to_string(), runtime())];
        assert!(StreamRuntimes::new(two_runtimes).is_ok());
        // A repeated name keeps the last runtime.
        let later = runtime();
        let repeated = [
            ("mem".to_string(), runtime()),
            ("mem".to_string(), later.clone()),
        ];
        let runtimes = StreamRuntimes::new(repeated).unwrap();
        assert!(Arc::ptr_eq(runtimes.get("mem").unwrap(), &later));
    }
}
