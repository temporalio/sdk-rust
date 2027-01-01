//! A Worker's Stream runtimes by Store name, and the settings for Core's calls to each Store.

use super::replay::MAX_REPLAYS;
use crate::worker::workflow::WFMachinesError;
use std::{collections::HashMap, sync::Arc, time::Duration};
use temporalio_streams::{StreamRuntime, proto::sdk::StreamRef};
use tokio::sync::Semaphore;

/// Maximum length of a Store name in bytes. Markers in History include the Store name, so this
/// limit keeps them small.
///
/// [`StreamRuntimes::new`] rejects a longer name, so a command with a longer Store name finds no
/// runtime and fails its Workflow Task.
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
    /// One Store is registered under two Store names. Core orders and counts the appends to a
    /// Stream per Store name, so the Store could receive two appends to one Stream out of order,
    /// or take one of them for a repeat of the other and not write it.
    #[error(
        "The Store of the Stream runtime `{name}` is also registered under {first}. Register each \
         Store under one name."
    )]
    StoreUnderTwoNames {
        /// The second Store name in sorted order.
        name: String,
        /// The first Store name in sorted order, quoted, or "the empty name".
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
/// Store.
///
/// A Stream command with no Store name uses the runtime registered under the empty name. Each
/// Store uses its own settings if it has them, and the Worker's settings if not.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    settings: StreamSettings,
    store_settings: Arc<HashMap<String, StreamSettings>>,
    /// Replay permits per Store. See [`MAX_REPLAYS`].
    replay_turns: Arc<HashMap<String, Arc<Semaphore>>>,
}

impl StreamRuntimes {
    /// Creates runtimes keyed by Store name, with default settings. If a name repeats, Core keeps
    /// the last runtime.
    ///
    /// # Errors
    ///
    /// Returns [`StreamRuntimesError::StoreNameTooLong`] for a Store name over 4096 bytes, or
    /// [`StreamRuntimesError::StoreUnderTwoNames`] if two names have the same Store object, in one
    /// runtime or in two.
    pub fn new(
        runtimes: impl IntoIterator<Item = (String, Arc<StreamRuntime>)>,
    ) -> Result<Self, StreamRuntimesError> {
        let runtimes: HashMap<_, _> = runtimes.into_iter().collect();
        let longest = runtimes.keys().map(String::len).max().unwrap_or(0);
        if longest > MAX_STORE_NAME_BYTES {
            return Err(StreamRuntimesError::StoreNameTooLong { bytes: longest });
        }
        // Sort the names, so the error reports the same pair for any map order.
        let mut sorted: Vec<_> = runtimes.iter().collect();
        sorted.sort_unstable_by_key(|(name, _)| *name);
        for (index, &(name, runtime)) in sorted.iter().enumerate() {
            let mut earlier = sorted[..index].iter();
            if let Some((first, _)) = earlier.find(|(_, other)| other.same_store(runtime)) {
                let first = if first.is_empty() {
                    "the empty name".to_string()
                } else {
                    format!("`{first}`")
                };
                return Err(StreamRuntimesError::StoreUnderTwoNames {
                    name: name.clone(),
                    first,
                });
            }
        }
        let names = runtimes.keys().cloned();
        let replay_turns = names.map(|name| (name, Arc::new(Semaphore::new(MAX_REPLAYS))));
        Ok(Self {
            replay_turns: Arc::new(replay_turns.collect()),
            runtimes: Arc::new(runtimes),
            settings: StreamSettings::default(),
            store_settings: Default::default(),
        })
    }

    /// Sets the default settings for all Stores. [`Self::with_store_settings`] overrides them for
    /// one Store.
    pub fn with_settings(mut self, settings: StreamSettings) -> Self {
        self.settings = settings;
        self
    }

    /// Replaces all settings for one Store.
    ///
    /// This overrides [`Self::with_settings`] even for fields left at their defaults. To change
    /// one field, start from the Store's current [`Self::settings`].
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

    /// Returns the name and the runtime of each Store.
    pub(crate) fn stores(&self) -> impl Iterator<Item = (&String, &Arc<StreamRuntime>)> {
        self.runtimes.iter()
    }

    /// Returns the runtime registered under `store`, if any.
    pub fn get(&self, store: &str) -> Option<&Arc<StreamRuntime>> {
        self.runtimes.get(store)
    }

    /// Returns the replay semaphore for `store` if it has a runtime.
    pub(super) fn replay_turns(&self, store: &str) -> Option<&Arc<Semaphore>> {
        self.replay_turns.get(store)
    }

    /// Returns the settings for Core's calls to `store`, or the Worker's settings if `store` has no
    /// separate ones.
    pub fn settings(&self, store: &str) -> StreamSettings {
        self.store_settings
            .get(store)
            .copied()
            .unwrap_or(self.settings)
    }

    /// Returns the runtime for the Store of `stream`, or an error if the Worker has none. An empty
    /// Store name selects the runtime registered under the empty name.
    pub(crate) fn check_store(
        &self,
        stream: &StreamRef,
    ) -> Result<&StreamRuntime, WFMachinesError> {
        let store = &stream.store;
        if let Some(runtime) = self.runtimes.get(store) {
            return Ok(runtime);
        }
        let message = if store.is_empty() {
            "A Stream command with no Store name needs a Stream runtime under the empty name"
                .to_string()
        } else {
            // A Store name in a command can have any length, so the message shows only its start.
            format!("This Worker has no Stream runtime for the Store `{store:.256}`")
        };
        Err(WFMachinesError::Stream(message))
    }
}

/// Settings for Core's calls to a Store for the appends and reads of Workflow code.
/// [`StreamRuntimes::with_settings`] sets them for every Store that has no separate settings, and
/// [`StreamRuntimes::with_store_settings`] sets them for one Store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, bon::Builder)]
#[non_exhaustive]
pub struct StreamSettings {
    /// How long Core waits for a response to the oldest pending append of a Stream before it fails
    /// the `FlushStream` commands that wait for the append. Defaults to 1 minute.
    ///
    /// The `FlushStream` commands fail with `StoreUnavailable`. The appends stay pending.
    ///
    /// The deadline restarts when the Store writes the oldest pending append, and when Core sends
    /// a refused one again. A new `FlushStream` doesn't restart it.
    #[builder(default = Duration::from_secs(60))]
    pub outage_deadline: Duration,
    /// The maximum encoded size in bytes of a run's pending appends to the Store, with their
    /// Records, Stream ids and Producers. Defaults to 64 MiB.
    ///
    /// If the run already has pending appends to the Store, new appends that would exceed the limit
    /// wait for room. Without other pending appends, new appends can exceed the limit, so the run
    /// can make progress. After a replay, Core sends the appends that have no result in History
    /// without waiting for room, because their Workflow Tasks already completed.
    ///
    /// The wait keeps the Workflow Task open. It also delays the other unsent appends of the
    /// activation, including those to other Stores. If the appends still don't fit at the Workflow
    /// Task heartbeat, Core fails the Workflow Task with `StreamFailure`.
    ///
    /// A `FlushStream` can still fail during the wait, if Core already sent the oldest pending
    /// append of its Stream and the Store refuses it or doesn't respond to it. Workflow code can
    /// then end the Workflow, and Core drops the waiting appends.
    #[builder(default = 64 * 1024 * 1024)]
    pub max_pending_append_bytes: usize,
    /// How long Core keeps the Workflow Task open while Workflow code waits for a Record of a quiet
    /// Stream. Defaults to 2 seconds.
    ///
    /// The window starts when Workflow code starts to wait for a Record, and restarts after each
    /// page. At its end, Core leaves a watch in the Store and completes the Workflow Task. The next
    /// Record then wakes the run with a new Workflow Task.
    ///
    /// A run has one window for all of its subscriptions. A wait or a page can extend it, but
    /// doesn't shorten it. For example, if a run waits for Records from a Store with a window of 2
    /// seconds and from a Store with a window of 30 seconds, Core waits up to 30 seconds for both.
    /// That takes several Workflow Tasks, because reads keep each one open for at most 8 seconds.
    ///
    /// The open Workflow Task occupies a slot of the Worker and delays the Signals, Updates,
    /// Activity results and Queries of the run. With a shorter window, the run waits without a
    /// Workflow Task more often, and each Record that wakes it costs a new Workflow Task.
    #[builder(default = Duration::from_secs(2))]
    pub read_window: Duration,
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
    fn one_store_under_two_names_is_refused() {
        let runtime = |store: &Arc<MemoryStore>| {
            Arc::new(StreamRuntime::new(store.clone(), StoreLimits::default()))
        };
        let (store, other) = (Arc::default(), Arc::default());
        let first = runtime(&store);
        // The second name has the same runtime, or another runtime of the same Store.
        for second in [first.clone(), runtime(&store)] {
            let two_names = [(String::new(), first.clone()), ("mem".to_string(), second)];
            let error = StreamRuntimes::new(two_names).unwrap_err();
            assert_eq!(
                error,
                StreamRuntimesError::StoreUnderTwoNames {
                    name: "mem".to_string(),
                    first: "the empty name".to_string(),
                }
            );
        }
        let two_stores = [(String::new(), first), ("mem".to_string(), runtime(&other))];
        assert!(StreamRuntimes::new(two_stores).is_ok());
    }
}
