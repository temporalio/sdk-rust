//! A payload cache contract and an in-memory implementation. External storage is currently the
//! cache's only user.
//!
//! Published from [`crate::data_converters`]. Compiled only with the `payload-cache` feature.

use crate::protos::temporal::api::common::v1::Payload;
use futures::future::{self, BoxFuture};
use lru::LruCache;
use parking_lot::Mutex;
use prost::Message;
use std::{fmt, sync::Arc};

const DEFAULT_MAX_TOTAL_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_MAX_ENTRIES: usize = 10_000;

/// Returned as errors from payload caches.
#[derive(Debug)]
#[non_exhaustive]
pub enum PayloadCacheError {
    /// Any cache failure.
    Other(anyhow::Error),
}

impl PayloadCacheError {
    /// The error the cache reported.
    pub fn into_source(self) -> anyhow::Error {
        match self {
            Self::Other(source) => source,
        }
    }
}

impl<E> From<E> for PayloadCacheError
where
    E: Into<anyhow::Error>,
{
    fn from(source: E) -> Self {
        Self::Other(source.into())
    }
}

/// A cache of payloads under opaque string keys. Set one on the client with
/// `ClientOptions::payload_cache`.
///
/// External storage is currently the cache's only user. It writes each payload it stores or
/// retrieves, and reads the cache before downloading. Its keys derive from a namespace, driver
/// name, and claim, and its values are payloads after the payload codec, so they are encrypted if
/// the codec encrypts.
///
/// Implementations are called concurrently and must be thread safe. They should not fail or panic:
/// the SDK treats an error from [`Self::get`] as a miss and ignores an error from [`Self::set`].
/// The SDK waits for each call to finish.
///
/// **Experimental:** This API may change or be removed.
pub trait PayloadCache: Send + Sync {
    /// Return the payload stored under `key`, or `None` on a miss.
    fn get<'a>(&'a self, key: &'a str)
    -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>>;

    /// Store `payload` under `key`, returning whether the cache accepted it. An implementation
    /// that keeps the payload must copy it.
    fn set<'a>(
        &'a self,
        key: &'a str,
        payload: &'a Payload,
    ) -> BoxFuture<'a, Result<bool, PayloadCacheError>>;
}

/// A payload cache and the namespace its cache keys are built for.
#[doc(hidden)]
#[derive(Clone)]
pub struct NamespacedPayloadCache {
    /// The cache to store and look up payloads in.
    pub cache: Arc<dyn PayloadCache>,
    /// The namespace included in every cache key.
    pub namespace: String,
}

/// An in-memory [`PayloadCache`] that evicts the least recently used payloads to stay within a
/// total size and an entry count. Sizes are the payloads' encoded proto lengths.
///
/// A payload larger than the total size is declined, as is every payload when the entry limit is
/// zero. Each [`get`](PayloadCache::get) returns a separate copy.
///
/// **Experimental:** This API may change or be removed.
pub struct InMemoryPayloadCache {
    max_total_bytes: usize,
    max_entries: usize,
    state: Mutex<InMemoryState>,
}

struct InMemoryState {
    entries: LruCache<String, Arc<[u8]>>,
    total_bytes: usize,
}

#[bon::bon]
impl InMemoryPayloadCache {
    /// Create a cache. Each limit defaults when omitted: 64 MiB in total and 10,000 entries.
    #[builder]
    pub fn new(
        #[builder(default = DEFAULT_MAX_TOTAL_BYTES)] max_total_bytes: usize,
        #[builder(default = DEFAULT_MAX_ENTRIES)] max_entries: usize,
    ) -> Self {
        Self {
            max_total_bytes,
            max_entries,
            state: Mutex::new(InMemoryState {
                entries: LruCache::unbounded(),
                total_bytes: 0,
            }),
        }
    }
}

impl Default for InMemoryPayloadCache {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl fmt::Debug for InMemoryPayloadCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryPayloadCache")
            .field("max_total_bytes", &self.max_total_bytes)
            .field("max_entries", &self.max_entries)
            .finish_non_exhaustive()
    }
}

impl PayloadCache for InMemoryPayloadCache {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
        let encoded = self.state.lock().entries.get(key).cloned();
        let result = match encoded {
            Some(encoded) => Payload::decode(&*encoded)
                .map(Some)
                .map_err(PayloadCacheError::from),
            None => Ok(None),
        };
        Box::pin(future::ready(result))
    }

    fn set<'a>(
        &'a self,
        key: &'a str,
        payload: &'a Payload,
    ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
        let encoded: Arc<[u8]> = payload.encode_to_vec().into();
        let size = encoded.len();
        if size > self.max_total_bytes || self.max_entries == 0 {
            return Box::pin(future::ready(Ok(false)));
        }
        let mut state = self.state.lock();
        if let Some(replaced) = state.entries.pop(key) {
            state.total_bytes -= replaced.len();
        }
        while state.entries.len() >= self.max_entries
            || state.total_bytes + size > self.max_total_bytes
        {
            let Some((_, evicted)) = state.entries.pop_lru() else {
                break;
            };
            state.total_bytes -= evicted.len();
        }
        state.entries.put(key.to_owned(), encoded);
        state.total_bytes += size;
        Box::pin(future::ready(Ok(true)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn payload(data: &[u8]) -> Payload {
        Payload {
            metadata: HashMap::from([("encoding".to_owned(), b"binary/plain".to_vec())]),
            data: data.to_vec(),
            external_payloads: vec![],
        }
    }

    async fn contains(cache: &InMemoryPayloadCache, key: &str) -> bool {
        cache.get(key).await.unwrap().is_some()
    }

    #[tokio::test]
    async fn returns_what_was_stored_and_none_on_a_miss() {
        let cache = InMemoryPayloadCache::default();
        let stored = payload(b"hello");

        assert!(cache.set("k", &stored).await.unwrap());

        assert_eq!(cache.get("k").await.unwrap(), Some(stored));
        assert_eq!(cache.get("missing").await.unwrap(), None);
    }

    #[tokio::test]
    async fn each_get_returns_an_independent_copy() {
        let cache = InMemoryPayloadCache::default();
        cache.set("k", &payload(b"hello")).await.unwrap();

        let mut first = cache.get("k").await.unwrap().unwrap();
        first.data.clear();

        assert_eq!(cache.get("k").await.unwrap(), Some(payload(b"hello")));
    }

    #[tokio::test]
    async fn declines_a_payload_larger_than_the_total_budget() {
        let small = payload(b"a");
        let cache = InMemoryPayloadCache::builder()
            .max_total_bytes(small.encoded_len())
            .build();

        assert!(cache.set("small", &small).await.unwrap());
        assert!(!cache.set("big", &payload(b"ab")).await.unwrap());
        assert!(contains(&cache, "small").await);
        assert!(!contains(&cache, "big").await);
    }

    #[tokio::test]
    async fn zero_limits_decline_everything() {
        let no_entries = InMemoryPayloadCache::builder().max_entries(0).build();
        assert!(!no_entries.set("k", &payload(b"a")).await.unwrap());

        let no_bytes = InMemoryPayloadCache::builder().max_total_bytes(0).build();
        assert!(!no_bytes.set("k", &payload(b"a")).await.unwrap());
    }

    #[tokio::test]
    async fn evicts_least_recently_used_entries_to_stay_within_the_byte_budget() {
        let size = payload(b"1").encoded_len();
        let cache = InMemoryPayloadCache::builder()
            .max_total_bytes(size * 2)
            .build();
        cache.set("a", &payload(b"1")).await.unwrap();
        cache.set("b", &payload(b"2")).await.unwrap();
        assert!(contains(&cache, "a").await);

        cache.set("c", &payload(b"3")).await.unwrap();

        assert!(contains(&cache, "a").await);
        assert!(!contains(&cache, "b").await);
        assert!(contains(&cache, "c").await);
    }

    #[tokio::test]
    async fn evicts_least_recently_used_entries_to_stay_within_the_entry_limit() {
        let cache = InMemoryPayloadCache::builder().max_entries(2).build();
        cache.set("a", &payload(b"1")).await.unwrap();
        cache.set("b", &payload(b"2")).await.unwrap();
        cache.set("c", &payload(b"3")).await.unwrap();

        assert!(!contains(&cache, "a").await);
        assert!(contains(&cache, "b").await);
        assert!(contains(&cache, "c").await);
    }

    #[tokio::test]
    async fn replacing_a_key_does_not_count_its_old_size() {
        let size = payload(b"1").encoded_len();
        let cache = InMemoryPayloadCache::builder()
            .max_total_bytes(size * 2)
            .build();
        cache.set("a", &payload(b"1")).await.unwrap();
        cache.set("b", &payload(b"2")).await.unwrap();

        cache.set("b", &payload(b"3")).await.unwrap();

        assert!(contains(&cache, "a").await);
        assert_eq!(cache.get("b").await.unwrap(), Some(payload(b"3")));
    }
}
