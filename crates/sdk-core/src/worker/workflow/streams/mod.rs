use std::{collections::HashMap, sync::Arc, time::Duration};
use temporalio_streams::StreamRuntime;

/// The maximum length of a Store name, in bytes. Each marker in History holds the Store name of
/// its call, and the bound keeps the marker small. A call with a longer name fails its Workflow
/// Task. A Worker with a longer runtime name doesn't start, so the user finds out before any call.
const MAX_STORE_NAME_BYTES: usize = 4096;

/// A Worker's Stream runtimes, keyed by the name of the Store that each one serves, and the
/// settings of its Stream calls. A live call with no Store name uses the runtime under the empty
/// name, or the only runtime if there's just one.
#[derive(Clone, Debug, Default)]
pub struct StreamRuntimes {
    runtimes: Arc<HashMap<String, Arc<StreamRuntime>>>,
    /// The retry settings of the Stream calls.
    pub settings: StreamSettings,
}

impl StreamRuntimes {
    /// Creates the runtimes, keyed by Store name, with the default settings. Give each runtime one
    /// name, or the Worker won't start.
    pub fn new(runtimes: impl IntoIterator<Item = (String, Arc<StreamRuntime>)>) -> Self {
        Self {
            runtimes: Arc::new(runtimes.into_iter().collect()),
            settings: StreamSettings::default(),
        }
    }

    /// Both the config builder and the Worker call this, because a caller can change the config
    /// after the builder checked it.
    pub(crate) fn check(&self) -> Result<(), String> {
        let longest = self.runtimes.keys().map(String::len).max().unwrap_or(0);
        if longest > MAX_STORE_NAME_BYTES {
            return Err(format!(
                "The Store name of a Stream runtime has {longest} bytes, more than \
                 {MAX_STORE_NAME_BYTES}"
            ));
        }
        // Core orders the appends of a Stream per Store name, so a runtime under two names could
        // get two appends to one Stream out of order. Sort the names, so the error names the same
        // pair for any order of the map.
        let mut runtimes: Vec<_> = self.runtimes.iter().collect();
        runtimes.sort_unstable_by_key(|(name, _)| *name);
        let mut first_names = HashMap::with_capacity(runtimes.len());
        for (name, runtime) in runtimes {
            if let Some(first) = first_names.insert(Arc::as_ptr(runtime), name) {
                let first = if first.is_empty() {
                    "the empty name".to_string()
                } else {
                    format!("`{first}`")
                };
                return Err(format!(
                    "The Stream runtime for Store `{name}` is also registered under {first}. \
                     Register each runtime under one name."
                ));
            }
        }
        self.settings.check()
    }
}

/// The retry settings of a Worker's Stream calls. A call tries again when the Store reports
/// [`AnyReason::StoreUnavailable`](temporalio_streams::AnyReason::StoreUnavailable), or gives no
/// answer within `try_deadline`. If the call still waits to try again at the heartbeat of its
/// Workflow Task, completing the task would force a new one, which only adds events to History
/// while the Store stays down. So Core fails the task instead, and the server retries it later.
/// SDKs keep the defaults, and only tests change them. A Worker with a setting that isn't valid
/// fails to start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSettings {
    /// The wait after the first failed try, 100 ms by default. Each later wait doubles. Core picks
    /// the actual wait at random within 20 % of it, so calls that failed together don't all retry
    /// together. It must be more than 0 and at most `retry_max_interval`.
    pub(crate) retry_initial_interval: Duration,
    /// The maximum wait between two tries before its random part, 2 s by default.
    pub(crate) retry_max_interval: Duration,
    /// How long one try waits for the Store, 5 s by default. It must be more than 0.
    pub(crate) try_deadline: Duration,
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

impl StreamSettings {
    /// Refuses a zero first wait, which would retry in a tight loop, and a first wait above the
    /// maximum. Also refuses a zero deadline, which would end each try before the Store can answer.
    pub(crate) fn check(&self) -> Result<(), String> {
        let first = self.retry_initial_interval;
        if first.is_zero() || first > self.retry_max_interval {
            return Err(
                "The Stream setting `retry_initial_interval` must be more than 0 and at most \
                 `retry_max_interval`"
                    .to_string(),
            );
        }
        if self.try_deadline.is_zero() {
            return Err("The Stream setting `try_deadline` must be more than 0".to_string());
        }
        Ok(())
    }
}

#[cfg(any(feature = "test-utilities", test))]
impl StreamSettings {
    /// Sets how long one try waits for the Store.
    pub fn set_try_deadline(&mut self, try_deadline: Duration) {
        self.try_deadline = try_deadline;
    }

    /// Sets the wait after the first failed try and the maximum wait between two tries.
    pub fn set_retry_intervals(&mut self, initial: Duration, max: Duration) {
        self.retry_initial_interval = initial;
        self.retry_max_interval = max;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_help::stream_store::MemoryStore;
    use temporalio_streams::record::StoreLimits;

    #[test]
    fn the_check_refuses_a_store_name_over_4096_bytes() {
        let check = |names: &[String]| {
            let runtimes = StreamRuntimes::new(names.iter().map(|name| {
                let store = Arc::new(MemoryStore::default());
                let runtime = StreamRuntime::new(store, StoreLimits::default());
                (name.clone(), Arc::new(runtime))
            }));
            runtimes.check()
        };
        let too_long = |bytes: usize| {
            Err(format!(
                "The Store name of a Stream runtime has {bytes} bytes, more than 4096"
            ))
        };
        assert_eq!(check(&["x".repeat(4096), String::new()]), Ok(()));
        // The bound is in bytes, as in a marker, so 2049 two-byte characters are over it.
        assert_eq!(check(&["é".repeat(2049)]), too_long(4098));
        let names = ["x".repeat(4097), "x".repeat(5000), "mem".to_string()];
        assert_eq!(check(&names), too_long(5000));
    }

    #[test]
    fn the_check_refuses_one_runtime_under_two_names() {
        let runtime = || {
            let store = Arc::new(MemoryStore::default());
            Arc::new(StreamRuntime::new(store, StoreLimits::default()))
        };
        let check = |runtimes: &[(&str, &Arc<StreamRuntime>)]| {
            let runtimes = runtimes.iter();
            StreamRuntimes::new(
                runtimes.map(|&(name, runtime)| (name.to_string(), runtime.clone())),
            )
            .check()
        };
        let (mem, other) = (runtime(), runtime());
        assert_eq!(check(&[("", &mem), ("other", &other)]), Ok(()));
        assert_eq!(
            check(&[("mem", &mem), ("", &mem), ("other", &other)]),
            Err(
                "The Stream runtime for Store `mem` is also registered under the empty name. \
                 Register each runtime under one name."
                    .to_string()
            )
        );
        // The check sorts the names, so the message is the same for any order of the map.
        assert_eq!(
            check(&[("c", &mem), ("b", &other), ("a", &mem), ("d", &other)]),
            Err(
                "The Stream runtime for Store `c` is also registered under `a`. Register each \
                 runtime under one name."
                    .to_string()
            )
        );
    }

    #[test]
    fn the_settings_check_refuses_each_value_out_of_its_bounds() {
        let settings = StreamSettings::default();
        assert_eq!(settings.check(), Ok(()));
        let first_at_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval,
            ..settings
        };
        assert_eq!(first_at_max.check(), Ok(()));
        let retry = Err(
            "The Stream setting `retry_initial_interval` must be more than 0 and at most \
             `retry_max_interval`"
                .to_string(),
        );
        let zero_first = StreamSettings {
            retry_initial_interval: Duration::ZERO,
            ..settings
        };
        assert_eq!(zero_first.check(), retry);
        let first_above_max = StreamSettings {
            retry_initial_interval: settings.retry_max_interval + Duration::from_millis(1),
            ..settings
        };
        assert_eq!(first_above_max.check(), retry);
        let zero_deadline = StreamSettings {
            try_deadline: Duration::ZERO,
            ..settings
        };
        assert_eq!(
            zero_deadline.check(),
            Err("The Stream setting `try_deadline` must be more than 0".to_string())
        );
    }
}
