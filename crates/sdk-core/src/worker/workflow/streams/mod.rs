use std::{collections::HashMap, sync::Arc, time::Duration};
use temporalio_streams::StreamRuntime;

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
}

/// A Worker's Stream runtimes keyed by Store name, plus the settings for its Stream calls. A live
/// call with no Store name uses the runtime registered under the empty name.
///
/// Core checks each value when it's set, and nothing changes one later.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    settings: StreamSettings,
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
        })
    }

    /// The runtime registered for `store`, if any.
    pub fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// Retry settings for Stream calls.
    pub fn settings(&self) -> StreamSettings {
        self.settings
    }
}

/// Retry settings for a Worker's Stream calls. A call is retried when the Store returns
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable) or doesn't
/// respond within `try_deadline`. If a call is still retrying when its Workflow Task heartbeats,
/// Core fails the task rather than completing it, since a forced new task would only add events
/// to History while the Store is down. The server retries the failed task later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSettings {
    /// Wait after the first failed try, 100 ms by default, doubling after each further failure.
    /// Each wait is randomized by up to 20% so calls that failed together don't retry together.
    /// Must be nonzero and at most `retry_max_interval`.
    pub retry_initial_interval: Duration,
    /// Maximum wait between tries, before jitter, 2 s by default.
    pub retry_max_interval: Duration,
    /// How long each try waits for the Store, 5 s by default. Must be nonzero.
    pub try_deadline: Duration,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self {
            retry_initial_interval: Duration::from_millis(100),
            retry_max_interval: Duration::from_secs(2),
            try_deadline: Duration::from_secs(5),
        }
    }
}

#[cfg(any(feature = "test-utilities", test))]
impl StreamRuntimes {
    /// Replaces the retry settings. Only available to tests.
    ///
    /// # Errors
    ///
    /// Returns the [`StreamRuntimesError`] for the first out-of-range setting.
    pub fn with_settings(mut self, settings: StreamSettings) -> Result<Self, StreamRuntimesError> {
        let first = settings.retry_initial_interval;
        if first.is_zero() || first > settings.retry_max_interval {
            return Err(StreamRuntimesError::RetryInitialInterval);
        }
        if settings.try_deadline.is_zero() {
            return Err(StreamRuntimesError::TryDeadline);
        }
        self.settings = settings;
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use temporalio_streams::record::StoreLimits;

    #[test]
    fn a_store_name_over_4096_bytes_is_refused() {
        let new = |names: &[String]| {
            StreamRuntimes::new(names.iter().map(|name| {
                let store = Arc::new(MemoryStore::default());
                let runtime = StreamRuntime::new(store, StoreLimits::default());
                (name.clone(), Arc::new(runtime))
            }))
            .map(drop)
        };
        let too_long = |bytes| Err(StreamRuntimesError::StoreNameTooLong { bytes });
        assert_eq!(new(&["x".repeat(4096), String::new()]), Ok(()));
        // The limit is in bytes, so 2049 two-byte characters exceed it.
        assert_eq!(new(&["é".repeat(2049)]), too_long(4098));
        let names = ["x".repeat(4097), "x".repeat(5000), "mem".to_string()];
        assert_eq!(new(&names), too_long(5000));
        assert_eq!(
            too_long(4097).unwrap_err().to_string(),
            "The Store name of a Stream runtime has 4097 bytes, more than 4096"
        );
    }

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

    #[test]
    fn a_setting_out_of_its_bounds_is_refused() {
        let with = |settings| StreamRuntimes::default().with_settings(settings).map(drop);
        let settings = StreamSettings::default();
        assert_eq!(with(settings), Ok(()));
        let first_at_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval,
            ..settings
        };
        assert_eq!(with(first_at_max), Ok(()));
        let zero_first = StreamSettings {
            retry_initial_interval: Duration::ZERO,
            ..settings
        };
        assert_eq!(
            with(zero_first),
            Err(StreamRuntimesError::RetryInitialInterval)
        );
        let first_above_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval + Duration::from_millis(1),
            ..settings
        };
        assert_eq!(
            with(first_above_max),
            Err(StreamRuntimesError::RetryInitialInterval)
        );
        let zero_deadline = StreamSettings {
            try_deadline: Duration::ZERO,
            ..settings
        };
        assert_eq!(with(zero_deadline), Err(StreamRuntimesError::TryDeadline));
    }
}
