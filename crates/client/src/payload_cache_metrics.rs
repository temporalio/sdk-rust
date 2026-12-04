//! Metrics for payload cache lookups and writes.

use futures_util::future::BoxFuture;
use prost::Message;
use std::sync::Arc;
use temporalio_common::{
    data_converters::{DataConverter, NamespacedPayloadCache, PayloadCache, PayloadCacheError},
    protos::temporal::api::common::v1::Payload,
    telemetry::metrics::{
        Counter, MetricAttributes, MetricKeyValue, MetricParameters, TemporalMeter,
    },
};

const KEY_NAMESPACE: &str = "namespace";
const KEY_TASK_QUEUE: &str = "task_queue";
const KEY_REASON: &str = "reason";
const REASON_DECLINED: &str = "declined";
const REASON_ERROR: &str = "error";

/// Bind a payload cache to a data converter, replacing any bound before. The cache's keys include
/// `namespace`. Its lookups and writes are counted on `meter`, tagged with `namespace` and, if
/// given, `task_queue`. `None` turns caching off. With no meter, nothing is counted.
///
/// `meter` must be Core's Temporal meter, which applies the runtime's metric prefix.
#[doc(hidden)]
pub fn bind_payload_cache(
    data_converter: DataConverter,
    cache: Option<Arc<dyn PayloadCache>>,
    meter: Option<TemporalMeter>,
    namespace: &str,
    task_queue: Option<&str>,
) -> DataConverter {
    let cache = cache.map(|cache| NamespacedPayloadCache {
        cache: with_metrics(cache, meter, namespace, task_queue),
        namespace: namespace.to_owned(),
    });
    data_converter.with_payload_cache(cache)
}

fn with_metrics(
    cache: Arc<dyn PayloadCache>,
    meter: Option<TemporalMeter>,
    namespace: &str,
    task_queue: Option<&str>,
) -> Arc<dyn PayloadCache> {
    let Some(mut meter) = meter else {
        return cache;
    };
    let mut tags = vec![MetricKeyValue::new(KEY_NAMESPACE, namespace.to_owned())];
    if let Some(task_queue) = task_queue {
        tags.push(MetricKeyValue::new(KEY_TASK_QUEUE, task_queue.to_owned()));
    }
    meter.merge_attributes(tags.into());
    Arc::new(MeteredPayloadCache::new(cache, &meter))
}

struct MeteredPayloadCache {
    inner: Arc<dyn PayloadCache>,
    hits: Counter,
    hit_bytes: Counter,
    rejections: Counter,
    default_attributes: MetricAttributes,
    declined_attributes: MetricAttributes,
    error_attributes: MetricAttributes,
}

impl MeteredPayloadCache {
    fn new(inner: Arc<dyn PayloadCache>, meter: &TemporalMeter) -> Self {
        let default_attributes = meter.get_default_attributes().clone();
        let with_reason = |reason: &str| {
            meter.extend_attributes(
                default_attributes.clone(),
                [MetricKeyValue::new(KEY_REASON, reason.to_owned())].into(),
            )
        };
        Self {
            hits: meter.counter(MetricParameters {
                name: "payload_cache_lookup_hit".into(),
                description: "Payload cache lookups that returned a payload".into(),
                unit: "".into(),
            }),
            hit_bytes: meter.counter(MetricParameters {
                name: "payload_cache_lookup_hit_bytes".into(),
                description: "Total payload bytes returned by cache lookups".into(),
                unit: "By".into(),
            }),
            rejections: meter.counter(MetricParameters {
                name: "payload_cache_rejection".into(),
                description: "Payloads the cache declined to store, tagged by reason".into(),
                unit: "".into(),
            }),
            declined_attributes: with_reason(REASON_DECLINED),
            error_attributes: with_reason(REASON_ERROR),
            default_attributes,
            inner,
        }
    }
}

impl PayloadCache for MeteredPayloadCache {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
        Box::pin(async move {
            let result = self.inner.get(key).await;
            if let Ok(Some(payload)) = &result {
                self.hits.add(1, &self.default_attributes);
                self.hit_bytes
                    .add(payload.encoded_len() as u64, &self.default_attributes);
            }
            result
        })
    }

    fn set<'a>(
        &'a self,
        key: &'a str,
        payload: &'a Payload,
    ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
        Box::pin(async move {
            let result = self.inner.set(key, payload).await;
            match &result {
                Ok(true) => {}
                Ok(false) => self.rejections.add(1, &self.declined_attributes),
                Err(_) => self.rejections.add(1, &self.error_attributes),
            }
            result
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Client, ClientOptions, Connection, ConnectionOptions, NamespacedClient,
        callback_based::CallbackBasedGrpcService,
    };
    use anyhow::anyhow;
    use futures_util::future;
    use std::{
        collections::HashMap,
        sync::{
            Mutex,
            atomic::{AtomicBool, Ordering},
        },
    };
    use temporalio_common::{
        data_converters::{
            DataConverter, ExternalStorage, InMemoryPayloadCache, StorageDriver,
            StorageDriverClaim, StorageDriverError, StorageDriverRetrieveContext,
            StorageDriverStoreContext,
        },
        telemetry::{
            TaskQueueLabelStrategy,
            metrics::{
                CoreMeter, CounterBase, Gauge, GaugeF64, Histogram, HistogramDuration,
                HistogramF64, MetricAttributable, NewAttributes, NoOpCoreMeter, UpDownCounter,
            },
        },
    };
    use tonic::Status;
    use url::Url;

    type Adds = Arc<Mutex<Vec<(String, HashMap<String, String>, u64)>>>;

    /// Records counter increments with their labels. Other instruments are discarded.
    #[derive(Debug, Default)]
    struct RecordingMeter {
        adds: Adds,
    }

    struct RecordingCounter {
        name: String,
        adds: Adds,
    }

    struct BoundCounter {
        name: String,
        labels: HashMap<String, String>,
        adds: Adds,
    }

    impl MetricAttributable<Box<dyn CounterBase>> for RecordingCounter {
        fn with_attributes(
            &self,
            attributes: &MetricAttributes,
        ) -> Result<Box<dyn CounterBase>, Box<dyn std::error::Error>> {
            let MetricAttributes::NoOp(labels) = attributes else {
                panic!("RecordingMeter only creates NoOp attributes");
            };
            Ok(Box::new(BoundCounter {
                name: self.name.clone(),
                labels: (**labels).clone(),
                adds: self.adds.clone(),
            }))
        }
    }

    impl CounterBase for BoundCounter {
        fn adds(&self, value: u64) {
            self.adds
                .lock()
                .unwrap()
                .push((self.name.clone(), self.labels.clone(), value));
        }
    }

    impl CoreMeter for RecordingMeter {
        fn new_attributes(&self, attribs: NewAttributes) -> MetricAttributes {
            NoOpCoreMeter.new_attributes(attribs)
        }
        fn extend_attributes(
            &self,
            existing: MetricAttributes,
            attribs: NewAttributes,
        ) -> MetricAttributes {
            NoOpCoreMeter.extend_attributes(existing, attribs)
        }
        fn counter(&self, params: MetricParameters) -> Counter {
            Counter::new(Arc::new(RecordingCounter {
                name: params.name.to_string(),
                adds: self.adds.clone(),
            }))
        }
        fn histogram(&self, params: MetricParameters) -> Histogram {
            NoOpCoreMeter.histogram(params)
        }
        fn histogram_f64(&self, params: MetricParameters) -> HistogramF64 {
            NoOpCoreMeter.histogram_f64(params)
        }
        fn histogram_duration(&self, params: MetricParameters) -> HistogramDuration {
            NoOpCoreMeter.histogram_duration(params)
        }
        fn gauge(&self, params: MetricParameters) -> Gauge {
            NoOpCoreMeter.gauge(params)
        }
        fn gauge_f64(&self, params: MetricParameters) -> GaugeF64 {
            NoOpCoreMeter.gauge_f64(params)
        }
        fn up_down_counter(&self, params: MetricParameters) -> UpDownCounter {
            NoOpCoreMeter.up_down_counter(params)
        }
    }

    fn recording_meter() -> (Arc<RecordingMeter>, TemporalMeter) {
        let recording = Arc::new(RecordingMeter::default());
        let meter = TemporalMeter::new(
            recording.clone(),
            NewAttributes::default(),
            TaskQueueLabelStrategy::UseNormal,
        );
        (recording, meter)
    }

    struct UnusedDriver;

    impl StorageDriver for UnusedDriver {
        fn name(&self) -> &str {
            "unused"
        }
        fn driver_type(&self) -> &str {
            "test.unused"
        }
        fn store(
            &self,
            _context: &StorageDriverStoreContext,
            _payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>> {
            unimplemented!()
        }
        fn retrieve(
            &self,
            _context: &StorageDriverRetrieveContext,
            _claims: Vec<StorageDriverClaim>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
            unimplemented!()
        }
    }

    /// Fails every write while `failing` is set, and otherwise delegates.
    struct SometimesFailingCache {
        inner: InMemoryPayloadCache,
        failing: AtomicBool,
    }

    impl PayloadCache for SometimesFailingCache {
        fn get<'a>(
            &'a self,
            key: &'a str,
        ) -> BoxFuture<'a, Result<Option<Payload>, PayloadCacheError>> {
            self.inner.get(key)
        }
        fn set<'a>(
            &'a self,
            key: &'a str,
            payload: &'a Payload,
        ) -> BoxFuture<'a, Result<bool, PayloadCacheError>> {
            if self.failing.load(Ordering::SeqCst) {
                return Box::pin(future::ready(Err(anyhow!("cache unreachable").into())));
            }
            self.inner.set(key, payload)
        }
    }

    fn payload(data: &[u8]) -> Payload {
        Payload {
            metadata: HashMap::new(),
            data: data.to_vec(),
            external_payloads: vec![],
        }
    }

    fn tags(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[tokio::test]
    async fn hits_and_rejections_are_counted_with_their_tags() {
        let original = Arc::new(SometimesFailingCache {
            inner: InMemoryPayloadCache::builder().max_total_bytes(100).build(),
            failing: AtomicBool::new(false),
        });
        let (recording, meter) = recording_meter();
        let cache = with_metrics(original.clone(), Some(meter), "ns", Some("tq"));
        let stored = payload(b"hello");

        assert!(cache.set("k", &stored).await.unwrap());
        assert_eq!(cache.get("k").await.unwrap(), Some(stored.clone()));
        assert_eq!(cache.get("missing").await.unwrap(), None);
        original.failing.store(true, Ordering::SeqCst);
        assert!(cache.set("k", &stored).await.is_err());
        let declined = payload(&[0; 200]);
        original.failing.store(false, Ordering::SeqCst);
        assert!(!cache.set("big", &declined).await.unwrap());

        assert_eq!(original.inner.get("k").await.unwrap(), Some(stored.clone()));
        let base = [("namespace", "ns"), ("task_queue", "tq")];
        assert_eq!(
            *recording.adds.lock().unwrap(),
            vec![
                ("payload_cache_lookup_hit".to_owned(), tags(&base), 1),
                (
                    "payload_cache_lookup_hit_bytes".to_owned(),
                    tags(&base),
                    stored.encoded_len() as u64
                ),
                (
                    "payload_cache_rejection".to_owned(),
                    tags(&[base[0], base[1], ("reason", "error")]),
                    1
                ),
                (
                    "payload_cache_rejection".to_owned(),
                    tags(&[base[0], base[1], ("reason", "declined")]),
                    1
                ),
            ]
        );
    }

    #[test]
    fn without_a_meter_the_cache_is_returned_unchanged() {
        let original: Arc<dyn PayloadCache> = Arc::new(InMemoryPayloadCache::default());

        let cache = with_metrics(original.clone(), None, "ns", Some("tq"));

        assert!(Arc::ptr_eq(&cache, &original));
    }

    #[tokio::test]
    async fn a_client_counts_its_cache_use_tagged_with_its_namespace_only() {
        let (recording, meter) = recording_meter();
        let service_override = CallbackBasedGrpcService {
            callback: Arc::new(|_| Box::pin(async { Err(Status::unimplemented("")) })),
        };
        let connection = Connection::connect(
            ConnectionOptions::new(Url::parse("http://localhost:7233").unwrap())
                .skip_get_system_info(true)
                .service_override(service_override)
                .dns_load_balancing(None)
                .metrics_meter(meter)
                .build(),
        )
        .await
        .unwrap();
        let original: Arc<dyn PayloadCache> = Arc::new(InMemoryPayloadCache::default());
        let options = ClientOptions::new("ns")
            .data_converter(
                DataConverter::default()
                    .with_external_storage(ExternalStorage::new(Arc::new(UnusedDriver)).unwrap()),
            )
            .payload_cache(Some(original.clone()))
            .build();
        let stored = payload(b"hello");
        original.set("k", &stored).await.unwrap();

        let client = Client::new(connection, options).unwrap();
        let cache = client.data_converter().payload_cache().unwrap();
        assert_eq!(cache.cache.get("k").await.unwrap(), Some(stored.clone()));

        assert!(Arc::ptr_eq(
            client.options().payload_cache.as_ref().unwrap(),
            &original
        ));
        assert_eq!(
            *recording.adds.lock().unwrap(),
            vec![
                (
                    "payload_cache_lookup_hit".to_owned(),
                    tags(&[("namespace", "ns")]),
                    1
                ),
                (
                    "payload_cache_lookup_hit_bytes".to_owned(),
                    tags(&[("namespace", "ns")]),
                    stored.encoded_len() as u64
                ),
            ]
        );
    }
}
