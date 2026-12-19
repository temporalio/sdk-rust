//! A Worker's Stream runtimes by Store name, and the settings for Core's calls to each Store.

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
    /// The settings are for a Store that has no runtime.
    #[error("This Worker has no Stream runtime for {store}")]
    UnknownStore {
        /// The Store name, quoted, or "the empty name".
        store: String,
    },
}

/// A Worker's Stream runtimes keyed by Store name, plus the settings for Core's calls to each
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
    pub fn with_settings(mut self, settings: StreamSettings) -> Self {
        self.settings = settings;
        self
    }

    /// Sets all the settings of one Store. The Store doesn't use the settings from
    /// [`Self::with_settings`], not even for fields that `settings` leaves at their defaults. To
    /// change one field, start from [`Self::settings`] for the Store.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::UnknownStore`] if no runtime is registered under `store`.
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
        Arc::make_mut(&mut self.store_settings).insert(store.to_string(), settings);
        Ok(self)
    }

    /// The runtime registered for `store`, if any.
    pub fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// The settings for Core's calls to `store`, or the Worker's settings if `store` has none of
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

/// Settings for Core's calls to a Store for the appends of Workflow code.
/// [`StreamRuntimes::with_settings`] sets them for every Store that has no settings of its own,
/// and [`StreamRuntimes::with_store_settings`] sets them for one Store.
///
/// The Store retries an append through an outage. As for a running Local Activity, the Workflow
/// Task completes at its heartbeat while an append is pending, and the append continues in the
/// next Workflow Task. At the end of the Workflow, the command that ends it waits for the pending
/// appends until the heartbeat. The Workflow then ends, and the appends that have no result may be
/// missing from their Streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq, bon::Builder)]
#[non_exhaustive]
pub struct StreamSettings {
    /// How long Core waits for the Store before it fails a `FlushStream`, 1 minute by default.
    /// Core gives up on a Stream only when a `FlushStream` waits for one of its pending appends,
    /// and the Store hasn't responded on that Stream for this long. The clock starts at the oldest
    /// pending append, and it restarts at each result. Core then fails the appends up to that
    /// `FlushStream` with `StoreUnavailable`, and the later appends wait until History has the
    /// result of that `FlushStream`. If no `FlushStream` waits, Core waits until the Store
    /// responds.
    #[builder(default = Duration::from_secs(60))]
    pub outage_deadline: Duration,
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self::builder().build()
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
