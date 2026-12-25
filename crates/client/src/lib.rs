#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)] // error if there are missing docs

//! This crate contains client implementations that can be used to contact the Temporal service.
//!
//! It implements auto-retry behavior and metrics collection.

#[macro_use]
extern crate tracing;

mod activity;
mod async_activity_handle;
pub mod callback_based;
mod dns;
/// Configuration loading from environment variables and TOML files.
#[cfg(feature = "envconfig")]
pub mod envconfig;
pub mod errors;
pub mod grpc;
/// Interceptors for high-level client operations.
pub mod interceptors;
mod metrics;
#[cfg(feature = "experimental")]
pub mod nexus;
#[cfg(feature = "experimental")]
pub use nexus::{
    NexusOperationCountOptions, NexusOperationListOptions, NexusOperationStartOptions,
};
mod options_structs;
#[cfg(feature = "experimental")]
mod payload_cache_metrics;
#[cfg(feature = "experimental")]
/// Experimental APIs for configuring clients with reusable plugins.
pub mod plugins;
mod proxy;
mod replaceable;
pub mod request_extensions;
mod retry;
mod rpc_options;
/// Schedule operations: create, describe, update, pause, trigger, backfill, list, and delete.
pub mod schedules;
#[cfg(test)]
mod test_helpers;
#[cfg(test)]
mod tls_tests;
pub mod worker;
mod workflow_handle;
mod workflow_status;

#[cfg(feature = "experimental")]
#[doc(hidden)]
pub mod __internal {
    use crate::{Client, WorkflowStartOptions, errors::NexusRequestIdAlreadyUsed};
    use parking_lot::Mutex;
    use std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };
    use temporalio_common::protos::temporal::api::{
        common::v1::Link, nexus::v1::PropagatedSerializationContext,
    };

    pub(super) struct NexusLinks {
        request_id: String,
        request_id_used: AtomicBool,
        serialization_context: PropagatedSerializationContext,
        inbound: Vec<Link>,
        outbound: Arc<Mutex<Vec<Link>>>,
    }

    pub async fn scope_nexus_links<T, F: Future<Output = T>>(
        mut client: Client,
        request_id: String,
        serialization_context: PropagatedSerializationContext,
        inbound: Vec<Link>,
        outbound: Arc<Mutex<Vec<Link>>>,
        handler: impl FnOnce(Client) -> F,
    ) -> T {
        let links = Arc::new(NexusLinks {
            request_id,
            request_id_used: AtomicBool::new(false),
            serialization_context,
            inbound,
            outbound,
        });
        // Clones can send linked requests from spawned tasks without keeping the scope alive.
        client.nexus_links = Arc::downgrade(&links);
        let result = handler(client).await;
        drop(links);
        result
    }

    fn current_nexus_links(client: &impl crate::NamespacedClient) -> Option<Arc<NexusLinks>> {
        client.__sdk_client()?.nexus_links.upgrade()
    }

    pub(crate) fn claim_nexus_request_id(
        client: &impl crate::NamespacedClient,
        request_id: &mut String,
    ) -> Result<(), NexusRequestIdAlreadyUsed> {
        if let Some(nexus) = current_nexus_links(client)
            && !nexus.request_id.is_empty()
        {
            // Even if the RPC fails, it may have reached the server. Don't give another call the
            // same deduplication key and risk having it silently dropped.
            if nexus.request_id_used.swap(true, Ordering::Relaxed) {
                return Err(NexusRequestIdAlreadyUsed);
            }
            request_id.clone_from(&nexus.request_id);
        }
        Ok(())
    }

    /// The server hands this to the started execution's worker, which returns the execution's
    /// result and failure to the Nexus caller under it.
    pub(super) fn nexus_serialization_context(
        client: &impl crate::NamespacedClient,
    ) -> Option<PropagatedSerializationContext> {
        current_nexus_links(client).map(|nexus| nexus.serialization_context.clone())
    }

    pub(crate) fn forward_nexus_request_links(
        client: &impl crate::NamespacedClient,
        request_links: &mut Vec<Link>,
    ) {
        if let Some(nexus) = current_nexus_links(client) {
            for link in &nexus.inbound {
                if !request_links.contains(link) {
                    request_links.push(link.clone());
                }
            }
        }
    }

    pub(super) fn with_nexus_start_links(
        client: &impl crate::NamespacedClient,
        mut options: WorkflowStartOptions,
    ) -> WorkflowStartOptions {
        // The start request builder needs the links to configure UseExisting conflict handling.
        forward_nexus_request_links(client, &mut options.links);
        options
    }

    pub(crate) fn capture_nexus_response_link(
        client: &impl crate::NamespacedClient,
        response_link: Option<Link>,
    ) {
        if let Some(link) = response_link
            && let Some(links) = current_nexus_links(client)
        {
            links.outbound.lock().push(link);
        }
    }
}

pub use crate::{proxy::HttpConnectProxyOptions, request_extensions::PayloadErrorLimits};
#[cfg(feature = "experimental")]
use __internal::{
    capture_nexus_response_link, claim_nexus_request_id, nexus_serialization_context,
    with_nexus_start_links,
};
pub use activity::*;
pub use async_activity_handle::{
    ActivityHeartbeatResponse, ActivityIdentifier, AsyncActivityHandle,
};
pub(crate) use retry::CallType;
#[doc(hidden)]
pub use retry::jittered;

pub use interceptors::{
    BackfillScheduleInput, CancelWorkflowInput, ClientInterceptor, CompleteAsyncActivityInput,
    CountWorkflowsInput, CountWorkflowsOutput, CreateScheduleInput, CreateScheduleOutput,
    DeleteScheduleInput, DescribeScheduleInput, DescribeScheduleOutput, DescribeWorkflowInput,
    DescribeWorkflowOutput, FailAsyncActivityInput, FetchWorkflowHistoryPageInput,
    FetchWorkflowHistoryPageOutput, HasArgs, HeartbeatAsyncActivityInput, ListSchedulesPageInput,
    ListSchedulesPageOutput, ListWorkflowsPageInput, ListWorkflowsPageOutput, Next,
    PauseScheduleInput, PollWorkflowUpdateInput, PollWorkflowUpdateOutput, QueryWorkflowInput,
    QueryWorkflowOutput, ReportAsyncActivityCancellationInput, SendScheduleUpdateInput,
    SignalWithStartWorkflowInput, SignalWorkflowInput, StartWorkflowInput, StartWorkflowOutput,
    StartWorkflowUpdateInput, StartWorkflowUpdateOutput, TemporalClientValue,
    TerminateWorkflowInput, TriggerScheduleInput, UnpauseScheduleInput, UpdateScheduleInput,
    UpdateWithStartWorkflowInput, UpdateWithStartWorkflowOutput,
};
pub use metrics::{LONG_REQUEST_LATENCY_HISTOGRAM_NAME, REQUEST_LATENCY_HISTOGRAM_NAME};
pub use options_structs::*;
#[cfg(feature = "experimental")]
#[doc(hidden)]
pub use payload_cache_metrics::bind_payload_cache;
#[cfg(feature = "experimental")]
pub use plugins::{
    ClientPlugin, ErasedClientPlugin, PluginApplyError, PluginError, PluginTarget, WorkerPluginData,
};
pub use replaceable::SharedReplaceableClient;
pub use retry::RetryOptions;
pub use rpc_options::{RpcMetadata, RpcMetadataError, RpcOptions};
pub use temporalio_common::{Memo, RetryPolicy, VersioningOverride};
pub use url::Url;
/// Potentially dangerous TLS related functionality.
pub mod danger {
    /// Re-export the `ServerCertVerifier` trait so that users can implement custom TLS
    /// server certificate verification without depending on `tokio-rustls` directly,
    /// while explicitly acknowledging the danger in the import path.
    pub use tokio_rustls::rustls::client::danger::ServerCertVerifier;
}
#[cfg(feature = "dynamic-tls")]
/// Re-export of [`tokio_rustls::rustls::SignatureScheme`] — parameter type
/// of [`ResolvesClientCert::resolve`].
pub use tokio_rustls::rustls::SignatureScheme;
#[cfg(feature = "dynamic-tls")]
/// Re-export the `ResolvesClientCert` trait and supporting types so that users
/// can implement dynamic client certificate resolution without depending on
/// `tokio-rustls` directly.
///
/// This enables transparent certificate rotation for mTLS connections (e.g.,
/// short-lived certs issued by Vault and rotated on disk by a sidecar).
///
/// Implementors will also need [`CertifiedKey`] and [`SignatureScheme`].
pub use tokio_rustls::rustls::client::ResolvesClientCert;
#[cfg(feature = "dynamic-tls")]
/// Re-export of [`tokio_rustls::rustls::sign::CertifiedKey`] — the return type
/// of [`ResolvesClientCert::resolve`].
pub use tokio_rustls::rustls::sign::CertifiedKey;
pub use tonic;
pub use workflow_handle::{
    UntypedQuery, UntypedSignal, UntypedUpdate, UntypedWorkflow, UntypedWorkflowHandle,
    WorkflowExecutionDescription, WorkflowExecutionInfo, WorkflowExecutionResult, WorkflowHandle,
    WorkflowHistory, WorkflowHistoryError, WorkflowResultDetails, WorkflowUpdateHandle,
};
pub use workflow_status::WorkflowExecutionStatus;

use crate::{
    grpc::{
        AttachMetricLabels, CloudService, HealthService, OperatorService, TestService,
        WorkflowService,
    },
    metrics::{ChannelOrGrpcOverride, GrpcMetricSvc, MetricsContext},
    request_extensions::RequestExt,
    worker::ClientWorkerSet,
};
use errors::*;
use futures_util::{
    future::{BoxFuture, try_join},
    stream,
    stream::Stream,
};
use http::Uri;
use parking_lot::RwLock;
#[cfg(feature = "dynamic-tls")]
use rustls::{ClientConfig, RootCertStore, crypto};
use std::{
    collections::{HashMap, VecDeque},
    error::Error,
    fmt::Debug,
    pin::Pin,
    str::FromStr,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::{Duration, SystemTime},
};
#[cfg(feature = "experimental")]
use temporalio_common::telemetry::metrics::TemporalMeter;
use temporalio_common::{
    ActivityDefinition, HasWorkflowDefinition, SignalDefinition, UntypedActivity, UpdateDefinition,
    data_converters::{
        ActivitySerializationContext, DataConverter, SerializationContext,
        SerializationContextData, WorkflowSerializationContext,
    },
    external_storage::{StoreTarget, retrieve_external_payloads, store_external_payloads},
    payload_visitor::decode_payloads,
    protos::{
        coresdk::IntoPayloadsExt,
        grpc::health::v1::health_client::HealthClient,
        proto_ts_to_system_time,
        temporal::api::{
            cloud::cloudservice::v1::cloud_service_client::CloudServiceClient,
            common::v1::{ActivityType, Memo as ProtoMemo, Payloads, WorkflowType},
            enums::v1::{
                ActivityIdConflictPolicy as ProtoActivityIdConflictPolicy,
                ActivityIdReusePolicy as ProtoActivityIdReusePolicy, TaskQueueKind,
                UpdateWorkflowExecutionLifecycleStage,
                WorkflowIdConflictPolicy as ProtoWorkflowIdConflictPolicy,
                WorkflowIdReusePolicy as ProtoWorkflowIdReusePolicy,
            },
            operatorservice::v1::operator_service_client::OperatorServiceClient,
            sdk::v1::UserMetadata,
            taskqueue::v1::TaskQueue,
            testservice::v1::test_service_client::TestServiceClient,
            workflow::v1 as workflow,
            workflowservice::v1::{
                count_workflow_executions_response,
                execute_multi_operation_request::operation::Operation as MultiOperationRequest,
                execute_multi_operation_response::response::Response as MultiOperationResponse,
                workflow_service_client::WorkflowServiceClient, *,
            },
        },
    },
    search_attributes::{SearchAttributeError, SearchAttributeValue, SearchAttributes},
};
use tonic::{
    Code, IntoRequest,
    body::Body,
    client::GrpcService,
    codec::CompressionEncoding,
    codegen::InterceptedService,
    metadata::{
        AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataKey, BinaryMetadataValue, MetadataMap,
        MetadataValue,
    },
    service::Interceptor,
    transport::{Certificate, Endpoint, Identity},
};
use tower::ServiceBuilder;
use uuid::Uuid;

static CLIENT_NAME_HEADER_KEY: &str = "client-name";
static CLIENT_VERSION_HEADER_KEY: &str = "client-version";
static TEMPORAL_NAMESPACE_HEADER_KEY: &str = "temporal-namespace";

#[doc(hidden)]
/// Key used to communicate when a GRPC message is too large
pub static MESSAGE_TOO_LARGE_KEY: &str = "message-too-large";
#[doc(hidden)]
/// Key used to indicate a error was returned by the retryer because of the short-circuit predicate
pub static ERROR_RETURNED_DUE_TO_SHORT_CIRCUIT: &str = "short-circuit";

/// The server times out polls after 60 seconds. Set our timeout to be slightly beyond that.
const LONG_POLL_TIMEOUT: Duration = Duration::from_secs(70);
const OTHER_CALL_TIMEOUT: Duration = Duration::from_secs(30);
const VERSION: &str = env!("CARGO_PKG_VERSION");

/// A connection to the Temporal service.
///
/// Cloning a connection is cheap (single Arc increment). The underlying connection is shared
/// between clones.
#[derive(Clone, Debug)]
pub struct Connection {
    inner: Arc<ConnectionInner>,
}

#[derive(Clone, derive_more::Debug)]
struct ConnectionInner {
    #[debug(skip)]
    service: TemporalServiceClient,
    retry_options: RetryOptions,
    identity: String,
    headers: Arc<RwLock<ClientHeaders>>,
    client_name: String,
    client_version: String,
    /// Capabilities as read from the `get_system_info` RPC call made on client connection
    capabilities: Option<get_system_info_response::Capabilities>,
    workers: Arc<ClientWorkerSet>,
    _dns_task: Option<Arc<dns::DnsReresolutionHandle>>,
    /// Configured payload/memo size warning thresholds (bytes); `0` disables that warning.
    payloads_warn_size: usize,
    memo_warn_size: usize,
    #[cfg(feature = "experimental")]
    metrics_meter: Option<TemporalMeter>,
}

/// Resolve a user-configured warning threshold (bytes) into the internal representation. `0`
/// disables the warning (`None`); so does a value that doesn't fit in `usize` on this platform (a
/// threshold larger than any addressable payload could never fire anyway), with a warning logged.
/// `option` names the configured field, for diagnostics.
fn resolve_warn_threshold(option: &'static str, bytes: u64) -> usize {
    usize::try_from(bytes).unwrap_or_else(|_| {
        warn!(
            option,
            configured_bytes = bytes,
            "Configured payload size warning threshold exceeds the maximum addressable size on this \
             platform; disabling this warning"
        );
        0
    })
}

impl Connection {
    /// Connect to a Temporal service.
    pub async fn connect(mut options: ConnectionOptions) -> Result<Self, ClientConnectError> {
        if options.service_override.is_some() {
            options.grpc_compression = GrpcCompression::None;
        }

        let first_result = Self::connect_once(&options).await;
        if options.grpc_compression == GrpcCompression::Gzip
            && let Err(ClientConnectError::SystemInfoCallError(status)) = &first_result
            && status.code() == Code::Unimplemented
            && {
                let msg = status.message().to_lowercase();
                msg.contains("decompress")
                    || msg.contains("grpc-encoding")
                    || msg.contains("compressor")
            }
        {
            options.grpc_compression = GrpcCompression::None;
            return Self::connect_once(&options).await;
        }
        first_result
    }

    async fn connect_once(options: &ConnectionOptions) -> Result<Self, ClientConnectError> {
        let dns_lb_opts = dns::validate_and_get_dns_lb(options)?.cloned();
        let (service, dns_task) = if let Some(service_override) = options.service_override.clone() {
            (
                GrpcMetricSvc {
                    inner: ChannelOrGrpcOverride::GrpcOverride(service_override),
                    metrics: options.metrics_meter.clone().map(MetricsContext::new),
                    disable_errcode_label: options.disable_error_code_metric_tags,
                },
                None,
            )
        } else if let Some(dns_opts) = &dns_lb_opts {
            let (channel, sender) = dns::create_balanced_channel(options).await?;
            let handle = dns::spawn_dns_reresolution(
                sender,
                options.target.clone(),
                options.tls_options.clone(),
                options.keep_alive.clone(),
                options.override_origin.clone(),
                dns_opts.resolution_interval,
                options.connect_timeout,
            );
            (
                ServiceBuilder::new()
                    .layer_fn(move |channel| GrpcMetricSvc {
                        inner: ChannelOrGrpcOverride::Channel(channel),
                        metrics: options.metrics_meter.clone().map(MetricsContext::new),
                        disable_errcode_label: options.disable_error_code_metric_tags,
                    })
                    .service(channel),
                Some(handle),
            )
        } else {
            let endpoint = Endpoint::from_shared(options.target.to_string())?;
            let endpoint = if let Some(timeout) = options.connect_timeout {
                endpoint.connect_timeout(timeout)
            } else {
                endpoint
            };
            let tls_result = add_tls_to_channel(options.tls_options.as_ref(), endpoint).await?;

            #[cfg(feature = "dynamic-tls")]
            let (channel, custom_connector_info) = match tls_result {
                TlsConfigResult::Standard(ep) => (
                    ep,
                    None::<(Arc<tokio_rustls::rustls::ClientConfig>, String)>,
                ),
                TlsConfigResult::CustomConnector {
                    endpoint: ep,
                    rustls_config,
                    domain,
                } => (ep, Some((rustls_config, domain))),
            };
            #[cfg(not(feature = "dynamic-tls"))]
            let channel = match tls_result {
                TlsConfigResult::Standard(ep) => ep,
            };

            let channel = if let Some(keep_alive) = options.keep_alive.as_ref() {
                channel
                    .keep_alive_while_idle(true)
                    .http2_keep_alive_interval(keep_alive.interval)
                    .keep_alive_timeout(keep_alive.timeout)
            } else {
                channel
            };
            let channel = if let Some(origin) = options.override_origin.clone() {
                channel.origin(origin)
            } else {
                channel
            };
            // Validate that proxy and dynamic cert resolver aren't combined
            #[cfg(feature = "dynamic-tls")]
            if options.http_connect_proxy.is_some() && custom_connector_info.is_some() {
                return Err(ClientConnectError::InvalidConfig(
                    "client_cert_resolver is not yet supported with http_connect_proxy. \
                     Use static client_tls_options when using a proxy, or remove the proxy."
                        .to_owned(),
                ));
            }
            // Connect, using a custom TLS connector if dynamic cert resolution is needed
            let channel = if let Some(proxy) = options.http_connect_proxy.as_ref() {
                proxy.connect_endpoint(&channel).await?
            } else {
                #[cfg(feature = "dynamic-tls")]
                if let Some((rustls_config, domain)) = custom_connector_info {
                    let server_name =
                        tokio_rustls::rustls::pki_types::ServerName::try_from(domain.as_str())
                            .map_err(|e| {
                                ClientConnectError::InvalidConfig(format!(
                                    "Invalid TLS domain name '{domain}': {e}"
                                ))
                            })?
                            .to_owned();
                    let connector = DynamicTlsConnector {
                        tls: tokio_rustls::TlsConnector::from(rustls_config),
                        domain: Arc::new(server_name),
                    };
                    channel.connect_with_connector(connector).await?
                } else {
                    channel.connect().await?
                }
                #[cfg(not(feature = "dynamic-tls"))]
                channel.connect().await?
            };
            (
                ServiceBuilder::new()
                    .layer_fn(move |channel| GrpcMetricSvc {
                        inner: ChannelOrGrpcOverride::Channel(channel),
                        metrics: options.metrics_meter.clone().map(MetricsContext::new),
                        disable_errcode_label: options.disable_error_code_metric_tags,
                    })
                    .service(channel),
                None,
            )
        };

        let headers = Arc::new(RwLock::new(ClientHeaders {
            user_headers: parse_ascii_headers(options.headers.clone().unwrap_or_default())?,
            user_binary_headers: parse_binary_headers(
                options.binary_headers.clone().unwrap_or_default(),
            )?,
            api_key: options.api_key.clone(),
        }));
        let interceptor = ServiceCallInterceptor {
            client_name: options.client_name.clone(),
            client_version: options.client_version.clone(),
            headers: headers.clone(),
        };
        let svc = InterceptedService::new(service, interceptor);
        let mut svc_client = TemporalServiceClient::new(svc, options.grpc_compression);

        let capabilities = if !options.skip_get_system_info {
            match svc_client
                .get_system_info(GetSystemInfoRequest::default().into_request())
                .await
            {
                Ok(sysinfo) => sysinfo.into_inner().capabilities,
                Err(status) => match status.code() {
                    Code::Unimplemented
                        if {
                            let msg = status.message().to_lowercase();
                            msg.contains("unknown method")
                                || msg.contains("unknown service")
                                || msg.contains("method not found")
                                || (msg.contains("getsysteminfo")
                                    && (msg.contains("is unimplemented")
                                        || msg.contains("not implement")))
                        } =>
                    {
                        None
                    }
                    _ => return Err(ClientConnectError::SystemInfoCallError(status)),
                },
            }
        } else {
            None
        };
        #[cfg(feature = "experimental")]
        let payloads_warn_size = options.payload_limits.payloads_warn_size;
        #[cfg(not(feature = "experimental"))]
        let payloads_warn_size = options_structs::DEFAULT_PAYLOADS_WARN_SIZE;
        #[cfg(feature = "experimental")]
        let memo_warn_size = options.payload_limits.memo_warn_size;
        #[cfg(not(feature = "experimental"))]
        let memo_warn_size = options_structs::DEFAULT_MEMO_WARN_SIZE;
        Ok(Self {
            inner: Arc::new(ConnectionInner {
                service: svc_client,
                retry_options: options.retry_options.clone(),
                identity: options.identity.clone(),
                headers,
                client_name: options.client_name.clone(),
                client_version: options.client_version.clone(),
                capabilities,
                workers: Arc::new(ClientWorkerSet::new()),
                _dns_task: dns_task,
                payloads_warn_size: resolve_warn_threshold(
                    "payloads_warn_size",
                    payloads_warn_size,
                ),
                memo_warn_size: resolve_warn_threshold("memo_warn_size", memo_warn_size),
                #[cfg(feature = "experimental")]
                metrics_meter: options.metrics_meter.clone(),
            }),
        })
    }

    /// Set API key, overwriting any previous one.
    pub fn set_api_key(&self, api_key: Option<String>) {
        self.inner.headers.write().api_key = api_key;
    }

    /// Set HTTP request headers overwriting previous headers.
    ///
    /// This will not affect headers set via [ConnectionOptions::binary_headers].
    ///
    /// # Errors
    ///
    /// Will return an error if any of the provided keys or values are not valid gRPC metadata.
    /// If an error is returned, the previous headers will remain unchanged.
    pub fn set_headers(&self, headers: HashMap<String, String>) -> Result<(), InvalidHeaderError> {
        self.inner.headers.write().user_headers = parse_ascii_headers(headers)?;
        Ok(())
    }

    /// Set binary HTTP request headers overwriting previous headers.
    ///
    /// This will not affect headers set via [ConnectionOptions::headers].
    ///
    /// # Errors
    ///
    /// Will return an error if any of the provided keys are not valid gRPC binary metadata keys.
    /// If an error is returned, the previous headers will remain unchanged.
    pub fn set_binary_headers(
        &self,
        binary_headers: HashMap<String, Vec<u8>>,
    ) -> Result<(), InvalidHeaderError> {
        self.inner.headers.write().user_binary_headers = parse_binary_headers(binary_headers)?;
        Ok(())
    }

    /// Returns the value used for the `client-name` header by this connection.
    pub fn client_name(&self) -> &str {
        &self.inner.client_name
    }

    /// Returns the value used for the `client-version` header by this connection.
    pub fn client_version(&self) -> &str {
        &self.inner.client_version
    }

    /// Returns the server capabilities we (may have) learned about when establishing an initial
    /// connection
    pub fn capabilities(&self) -> Option<&get_system_info_response::Capabilities> {
        self.inner.capabilities.as_ref()
    }

    /// Get a mutable reference to the retry options.
    ///
    /// Note: If this connection has been cloned, this will copy-on-write to avoid
    /// affecting other clones.
    pub fn retry_options_mut(&mut self) -> &mut RetryOptions {
        &mut Arc::make_mut(&mut self.inner).retry_options
    }

    /// Get a reference to the connection identity.
    pub fn identity(&self) -> &str {
        &self.inner.identity
    }

    /// Get a mutable reference to the connection identity.
    ///
    /// Note: If this connection has been cloned, this will copy-on-write to avoid
    /// affecting other clones.
    pub fn identity_mut(&mut self) -> &mut String {
        &mut Arc::make_mut(&mut self.inner).identity
    }

    /// Returns a reference to a registry with workers using this client instance.
    pub fn workers(&self) -> Arc<ClientWorkerSet> {
        self.inner.workers.clone()
    }

    /// Returns the client-wide key.
    pub fn worker_grouping_key(&self) -> Uuid {
        self.inner.workers.worker_grouping_key()
    }

    /// Get the underlying workflow service client for making raw gRPC calls.
    pub fn workflow_service(&self) -> Box<dyn WorkflowService> {
        self.inner.service.workflow_service()
    }

    /// Get the underlying operator service client for making raw gRPC calls.
    pub fn operator_service(&self) -> Box<dyn OperatorService> {
        self.inner.service.operator_service()
    }

    /// Get the underlying cloud service client for making raw gRPC calls.
    pub fn cloud_service(&self) -> Box<dyn CloudService> {
        self.inner.service.cloud_service()
    }

    /// Get the underlying test service client for making raw gRPC calls.
    pub fn test_service(&self) -> Box<dyn TestService> {
        self.inner.service.test_service()
    }

    /// Get the underlying health service client for making raw gRPC calls.
    pub fn health_service(&self) -> Box<dyn HealthService> {
        self.inner.service.health_service()
    }
}

#[derive(Debug)]
struct ClientHeaders {
    user_headers: HashMap<AsciiMetadataKey, AsciiMetadataValue>,
    user_binary_headers: HashMap<BinaryMetadataKey, BinaryMetadataValue>,
    api_key: Option<String>,
}

impl ClientHeaders {
    fn apply_to_metadata(&self, metadata: &mut MetadataMap) {
        for (key, val) in self.user_headers.iter() {
            // Only if not already present
            if !metadata.contains_key(key) {
                metadata.insert(key, val.clone());
            }
        }
        for (key, val) in self.user_binary_headers.iter() {
            // Only if not already present
            if !metadata.contains_key(key) {
                metadata.insert_bin(key, val.clone());
            }
        }
        if let Some(api_key) = &self.api_key {
            // Only if not already present
            if !metadata.contains_key("authorization")
                && let Ok(val) = format!("Bearer {api_key}").parse()
            {
                metadata.insert("authorization", val);
            }
        }
    }
}

/// Result of TLS configuration: either standard tonic TLS was applied to the endpoint,
/// or a custom rustls config is needed for dynamic certificate resolution.
#[derive(Debug)]
enum TlsConfigResult {
    /// Standard tonic TLS was applied, endpoint is ready to connect normally.
    Standard(Endpoint),
    /// A custom rustls::ClientConfig is needed. The endpoint has no TLS configured;
    /// the caller must use `connect_with_connector` with a custom TLS connector.
    ///
    /// Experimental API subject to change
    #[cfg(feature = "dynamic-tls")]
    CustomConnector {
        endpoint: Endpoint,
        rustls_config: Arc<tokio_rustls::rustls::ClientConfig>,
        domain: String,
    },
}

/// If TLS is configured, set the appropriate options on the provided channel and return it.
/// Passes it through if TLS options not set.
///
/// When `client_cert_resolver` is set, tonic's built-in TLS cannot be used (it only supports
/// static client certificates). In that case, we return `TlsConfigResult::CustomConnector`
/// with a manually-built `rustls::ClientConfig` that the caller must use with
/// `connect_with_connector`.
async fn add_tls_to_channel(
    tls_options: Option<&TlsOptions>,
    mut channel: Endpoint,
) -> Result<TlsConfigResult, ClientConnectError> {
    if let Some(tls_cfg) = tls_options {
        if tls_cfg.server_cert_verifier.is_some() && tls_cfg.server_root_ca_cert.is_some() {
            return Err(ClientConnectError::InvalidConfig(
                "Cannot set both `server_root_ca_cert` and `server_cert_verifier`".to_owned(),
            ));
        }

        #[cfg(feature = "dynamic-tls")]
        if tls_cfg.client_tls_options.is_some() && tls_cfg.client_cert_resolver.is_some() {
            return Err(ClientConnectError::InvalidConfig(
                "Cannot set both `client_tls_options` and `client_cert_resolver`. \
                 Use `client_tls_options` for static certificates or \
                 `client_cert_resolver` for dynamic certificate resolution, but not both."
                    .to_owned(),
            ));
        }

        // Extract the domain for SNI / :authority header
        let domain_override = tls_cfg.domain.clone();
        if let Some(domain) = &domain_override {
            let uri: Uri = format!("https://{domain}").parse()?;
            channel = channel.origin(uri);
        }

        // Dynamic certificate resolver path: build rustls::ClientConfig manually
        #[cfg(feature = "dynamic-tls")]
        if let Some(resolver) = &tls_cfg.client_cert_resolver {
            let rustls_config = build_custom_rustls_config(tls_cfg, Some(resolver.clone()))?;
            // Strip brackets from IPv6 literals (e.g. "[::1]" -> "::1")
            // since ServerName::try_from expects raw IP addresses
            let sni_domain = domain_override
                .or_else(|| {
                    channel
                        .uri()
                        .host()
                        .map(|h| h.trim_matches(|c| c == '[' || c == ']').to_owned())
                })
                .ok_or_else(|| {
                    ClientConnectError::InvalidConfig(
                        "Cannot determine TLS server name for dynamic cert resolution: \
                         set 'domain' in TlsOptions or use a URL with a hostname"
                            .to_owned(),
                    )
                })?;
            return Ok(TlsConfigResult::CustomConnector {
                endpoint: channel,
                rustls_config: Arc::new(rustls_config),
                domain: sni_domain,
            });
        }

        // Standard tonic TLS path
        let mut tls = tonic::transport::ClientTlsConfig::new();

        if tls_cfg.server_cert_verifier.is_none() {
            if let Some(root_cert) = &tls_cfg.server_root_ca_cert {
                let server_root_ca_cert = Certificate::from_pem(root_cert);
                tls = tls.ca_certificate(server_root_ca_cert);
            } else {
                tls = tls.with_native_roots();
            }
        }

        if let Some(domain) = &tls_cfg.domain {
            tls = tls.domain_name(domain);
        }

        if let Some(client_opts) = &tls_cfg.client_tls_options {
            let client_identity =
                Identity::from_pem(&client_opts.client_cert, &client_opts.client_private_key);
            tls = tls.identity(client_identity);
        }

        let endpoint = if let Some(verifier) = &tls_cfg.server_cert_verifier {
            channel
                .tls_config_with_verifier(tls, verifier.clone())
                .map_err(ClientConnectError::from)?
        } else {
            channel.tls_config(tls).map_err(ClientConnectError::from)?
        };
        return Ok(TlsConfigResult::Standard(endpoint));
    }
    Ok(TlsConfigResult::Standard(channel))
}

#[cfg(feature = "dynamic-tls")]
/// Build a `rustls::ClientConfig` manually for the dynamic certificate resolver path.
///
/// This replicates the logic that tonic normally handles internally but uses
/// `with_client_cert_resolver` instead of `with_client_auth_cert`.
fn build_custom_rustls_config(
    tls_cfg: &TlsOptions,
    client_cert_resolver: Option<Arc<dyn tokio_rustls::rustls::client::ResolvesClientCert>>,
) -> Result<tokio_rustls::rustls::ClientConfig, ClientConnectError> {
    let provider = crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(crypto::aws_lc_rs::default_provider()));

    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| {
            ClientConnectError::InvalidConfig(format!("Failed to configure TLS protocols: {e}"))
        })?;

    // Configure server certificate verification
    let builder = if let Some(verifier) = &tls_cfg.server_cert_verifier {
        builder
            .dangerous()
            .with_custom_certificate_verifier(verifier.clone())
    } else {
        use std::io::Cursor;
        use tokio_rustls::rustls::pki_types::{CertificateDer, pem::PemObject as _};

        let mut roots = RootCertStore::empty();
        if let Some(ca_cert) = &tls_cfg.server_root_ca_cert {
            let certs: Vec<CertificateDer<'static>> =
                CertificateDer::pem_reader_iter(&mut Cursor::new(ca_cert))
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| {
                        ClientConnectError::InvalidConfig(format!(
                            "Failed to parse CA certificate PEM: {e}"
                        ))
                    })?;
            roots.add_parsable_certificates(certs);
            if roots.is_empty() {
                return Err(ClientConnectError::InvalidConfig(
                    "None of the provided CA certificates could be parsed. \
                     Ensure the PEM data contains valid X.509 certificates."
                        .to_owned(),
                ));
            }
        } else {
            // Use native OS root certificates (same logic as tonic's with_native_roots)
            let native_result = rustls_native_certs::load_native_certs();
            if !native_result.errors.is_empty() {
                warn!(
                    "errors occurred when loading native certs: {:?}",
                    native_result.errors
                );
            }
            if native_result.certs.is_empty() {
                return Err(ClientConnectError::InvalidConfig(
                    "No native TLS root certificates found".to_owned(),
                ));
            }
            roots.add_parsable_certificates(native_result.certs);
            if roots.is_empty() {
                return Err(ClientConnectError::InvalidConfig(
                    "Native TLS root certificates were found but none could be parsed".to_owned(),
                ));
            }
        }
        builder.with_root_certificates(roots)
    };

    // Configure client authentication
    let mut config = if let Some(resolver) = client_cert_resolver {
        builder.with_client_cert_resolver(resolver)
    } else {
        builder.with_no_client_auth()
    };

    // Set ALPN to h2 for HTTP/2 (required by gRPC)
    config.alpn_protocols.push(b"h2".to_vec());

    Ok(config)
}

#[cfg(feature = "dynamic-tls")]
/// Default TCP connect timeout for the dynamic TLS connector.
/// Matches a reasonable timeout for production use; the built-in tonic connector
/// uses `Endpoint::connect_timeout()` which we cannot access from a custom connector.
const DYNAMIC_TLS_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

#[cfg(feature = "dynamic-tls")]
/// A custom connector that wraps a TCP connector with TLS using a custom
/// `rustls::ClientConfig` (needed for dynamic cert resolution).
#[derive(Clone)]
struct DynamicTlsConnector {
    tls: tokio_rustls::TlsConnector,
    domain: Arc<tokio_rustls::rustls::pki_types::ServerName<'static>>,
}

#[cfg(feature = "dynamic-tls")]
impl std::fmt::Debug for DynamicTlsConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicTlsConnector")
            .field("domain", &self.domain)
            .finish()
    }
}

#[cfg(feature = "dynamic-tls")]
impl tower::Service<Uri> for DynamicTlsConnector {
    type Response = hyper_util::rt::TokioIo<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;
    type Error = Box<dyn std::error::Error + Send + Sync>;
    type Future =
        Pin<Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let tls = self.tls.clone();
        let domain = self.domain.clone();

        Box::pin(async move {
            let host = uri
                .host()
                .ok_or_else(|| -> Box<dyn std::error::Error + Send + Sync> {
                    format!("URI has no host for TLS connection: {uri}").into()
                })?;
            let port = uri.port_u16().unwrap_or(443);
            // Use (host, port) tuple to correctly handle IPv6 addresses
            // (e.g. "::1" would break if formatted as "::1:443")
            let addr_display = format!("{}:{}", host, port);

            debug!(target: "temporal_client", %uri, addr = %addr_display, "DynamicTlsConnector: establishing TCP+TLS connection");

            // Use a timeout to prevent hanging on unreachable hosts.
            // Tonic's built-in connector respects Endpoint::connect_timeout(),
            // but custom connectors must handle timeouts themselves.
            let tcp = tokio::time::timeout(
                DYNAMIC_TLS_CONNECT_TIMEOUT,
                tokio::net::TcpStream::connect((host, port)),
            )
            .await
            .map_err(|_| -> Box<dyn std::error::Error + Send + Sync> {
                format!(
                    "TCP connect to {addr_display} timed out after {}s",
                    DYNAMIC_TLS_CONNECT_TIMEOUT.as_secs()
                )
                .into()
            })?
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                format!("TCP connect to {addr_display} failed: {e}").into()
            })?;

            // Disable Nagle's algorithm for low-latency gRPC messaging
            tcp.set_nodelay(true)?;

            let tls_stream = tls.connect(domain.as_ref().to_owned(), tcp).await?;
            debug!(target: "temporal_client", addr = %addr_display, "DynamicTlsConnector: TLS handshake complete");
            Ok(hyper_util::rt::TokioIo::new(tls_stream))
        })
    }
}

fn parse_ascii_headers(
    headers: HashMap<String, String>,
) -> Result<HashMap<AsciiMetadataKey, AsciiMetadataValue>, InvalidHeaderError> {
    let mut parsed_headers = HashMap::with_capacity(headers.len());
    for (k, v) in headers.into_iter() {
        let key = match AsciiMetadataKey::from_str(&k) {
            Ok(key) => key,
            Err(err) => {
                return Err(InvalidHeaderError::InvalidAsciiHeaderKey {
                    key: k,
                    source: err,
                });
            }
        };
        let value = match MetadataValue::from_str(&v) {
            Ok(value) => value,
            Err(err) => {
                return Err(InvalidHeaderError::InvalidAsciiHeaderValue {
                    key: k,
                    value: v,
                    source: err,
                });
            }
        };
        parsed_headers.insert(key, value);
    }

    Ok(parsed_headers)
}

fn parse_binary_headers(
    headers: HashMap<String, Vec<u8>>,
) -> Result<HashMap<BinaryMetadataKey, BinaryMetadataValue>, InvalidHeaderError> {
    let mut parsed_headers = HashMap::with_capacity(headers.len());
    for (k, v) in headers.into_iter() {
        let key = match BinaryMetadataKey::from_str(&k) {
            Ok(key) => key,
            Err(err) => {
                return Err(InvalidHeaderError::InvalidBinaryHeaderKey {
                    key: k,
                    source: err,
                });
            }
        };
        let value = BinaryMetadataValue::from_bytes(&v);
        parsed_headers.insert(key, value);
    }

    Ok(parsed_headers)
}

/// Interceptor which attaches common metadata (like "client-name") to every outgoing call
#[derive(Clone)]
pub struct ServiceCallInterceptor {
    client_name: String,
    client_version: String,
    /// Only accessed as a reader
    headers: Arc<RwLock<ClientHeaders>>,
}

impl Interceptor for ServiceCallInterceptor {
    /// This function will get called on each outbound request. Returning a `Status` here will
    /// cancel the request and have that status returned to the caller.
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        let metadata = request.metadata_mut();
        if !metadata.contains_key(CLIENT_NAME_HEADER_KEY) {
            metadata.insert(
                CLIENT_NAME_HEADER_KEY,
                self.client_name
                    .parse()
                    .unwrap_or_else(|_| MetadataValue::from_static("")),
            );
        }
        if !metadata.contains_key(CLIENT_VERSION_HEADER_KEY) {
            metadata.insert(
                CLIENT_VERSION_HEADER_KEY,
                self.client_version
                    .parse()
                    .unwrap_or_else(|_| MetadataValue::from_static("")),
            );
        }
        self.headers.read().apply_to_metadata(metadata);
        request.set_default_timeout(OTHER_CALL_TIMEOUT);

        Ok(request)
    }
}

/// Aggregates various services exposed by the Temporal server
#[derive(Clone)]
pub struct TemporalServiceClient {
    workflow_svc_client: Box<dyn WorkflowService>,
    operator_svc_client: Box<dyn OperatorService>,
    cloud_svc_client: Box<dyn CloudService>,
    test_svc_client: Box<dyn TestService>,
    health_svc_client: Box<dyn HealthService>,
}

/// We up the limit on incoming messages from server from the 4Mb default to 128Mb. If for
/// whatever reason this needs to be changed by the user, we support overriding it via env var.
fn get_decode_max_size() -> usize {
    static _DECODE_MAX_SIZE: OnceLock<usize> = OnceLock::new();
    *_DECODE_MAX_SIZE.get_or_init(|| {
        std::env::var("TEMPORAL_MAX_INCOMING_GRPC_BYTES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(128 * 1024 * 1024)
    })
}

impl TemporalServiceClient {
    fn new<T>(svc: T, compression: GrpcCompression) -> Self
    where
        T: GrpcService<Body> + Send + Sync + Clone + 'static,
        T::ResponseBody: tonic::codegen::Body<Data = tonic::codegen::Bytes> + Send + 'static,
        T::Error: Into<tonic::codegen::StdError>,
        <T::ResponseBody as tonic::codegen::Body>::Error: Into<tonic::codegen::StdError> + Send,
        <T as GrpcService<Body>>::Future: Send,
    {
        // The generated service clients don't share a trait exposing the compression setters, so
        // a macro applies the same configuration to each concrete client type.
        macro_rules! configure {
            ($client:expr) => {{
                let client = $client.max_decoding_message_size(get_decode_max_size());
                match compression {
                    GrpcCompression::Gzip => client
                        .send_compressed(CompressionEncoding::Gzip)
                        .accept_compressed(CompressionEncoding::Gzip),
                    GrpcCompression::None => client,
                }
            }};
        }

        let workflow_svc_client = Box::new(configure!(WorkflowServiceClient::new(svc.clone())));
        let operator_svc_client = Box::new(configure!(OperatorServiceClient::new(svc.clone())));
        let cloud_svc_client = Box::new(configure!(CloudServiceClient::new(svc.clone())));
        let test_svc_client = Box::new(configure!(TestServiceClient::new(svc.clone())));
        let health_svc_client = Box::new(configure!(HealthClient::new(svc.clone())));

        Self {
            workflow_svc_client,
            operator_svc_client,
            cloud_svc_client,
            test_svc_client,
            health_svc_client,
        }
    }

    /// Create a service client from implementations of the individual underlying services. Useful
    /// for mocking out service implementations.
    pub fn from_services(
        workflow: Box<dyn WorkflowService>,
        operator: Box<dyn OperatorService>,
        cloud: Box<dyn CloudService>,
        test: Box<dyn TestService>,
        health: Box<dyn HealthService>,
    ) -> Self {
        Self {
            workflow_svc_client: workflow,
            operator_svc_client: operator,
            cloud_svc_client: cloud,
            test_svc_client: test,
            health_svc_client: health,
        }
    }

    /// Get the underlying workflow service client
    pub fn workflow_service(&self) -> Box<dyn WorkflowService> {
        self.workflow_svc_client.clone()
    }
    /// Get the underlying operator service client
    pub fn operator_service(&self) -> Box<dyn OperatorService> {
        self.operator_svc_client.clone()
    }
    /// Get the underlying cloud service client
    pub fn cloud_service(&self) -> Box<dyn CloudService> {
        self.cloud_svc_client.clone()
    }
    /// Get the underlying test service client
    pub fn test_service(&self) -> Box<dyn TestService> {
        self.test_svc_client.clone()
    }
    /// Get the underlying health service client
    pub fn health_service(&self) -> Box<dyn HealthService> {
        self.health_svc_client.clone()
    }
}

/// Contains an instance of a namespace-bound client for interacting with the Temporal server.
/// Cheap to clone.
#[derive(Clone, Debug)]
pub struct Client {
    connection: Connection,
    options: Arc<ClientOptions>,
    #[cfg(feature = "experimental")]
    nexus_links: std::sync::Weak<__internal::NexusLinks>,
}

impl Client {
    /// Connect to a Temporal service and create a namespace-bound client, applying registered
    /// plugins to connection and client options in registration order.
    pub async fn connect(
        connection_options: ConnectionOptions,
        client_options: ClientOptions,
    ) -> Result<Self, ClientConnectError> {
        #[cfg(feature = "experimental")]
        let mut connection_options = connection_options;
        #[cfg(feature = "experimental")]
        plugins::apply_connection_plugins(&client_options, &mut connection_options)?;
        let connection = Connection::connect(connection_options).await?;
        Ok(Self::new(connection, client_options)?)
    }

    /// Create a new client from a connection and options.
    ///
    /// Registered client plugins are applied here. Connection plugin hooks only run when using
    /// [`Client::connect`].
    pub fn new(connection: Connection, options: ClientOptions) -> Result<Self, ClientNewError> {
        #[cfg(feature = "experimental")]
        let mut options = options;
        #[cfg(feature = "experimental")]
        plugins::apply_client_plugins(&mut options)?;
        #[cfg(feature = "experimental")]
        {
            options.data_converter = bind_payload_cache(
                options.data_converter.clone(),
                options.payload_cache.clone(),
                connection.inner.metrics_meter.clone(),
                &options.namespace,
                None,
            );
        }
        Ok(Client {
            connection,
            options: Arc::new(options),
            #[cfg(feature = "experimental")]
            nexus_links: std::sync::Weak::new(),
        })
    }

    /// Return the options this client was initialized with
    pub fn options(&self) -> &ClientOptions {
        &self.options
    }

    /// Return this client's options mutably.
    ///
    /// Note: If this client has been cloned, this will copy-on-write to avoid affecting other
    /// clones. The payload cache is fixed when the client is created: changing it here has no
    /// effect, and replacing the data converter here turns caching off.
    pub fn options_mut(&mut self) -> &mut ClientOptions {
        Arc::make_mut(&mut self.options)
    }

    /// Returns a reference to the underlying connection
    pub fn connection(&self) -> &Connection {
        &self.connection
    }

    /// Returns a mutable reference to the underlying connection
    pub fn connection_mut(&mut self) -> &mut Connection {
        &mut self.connection
    }
}

// High-level workflow operations on Client.
// These forward to the internal WorkflowClientTrait blanket impl which is
// available because Client implements WorkflowService + NamespacedClient + Clone.
impl Client {
    /// Start a workflow execution.
    ///
    /// Returns a [`WorkflowHandle`] that can be used to interact with the workflow
    /// (e.g., get its result, send signals, query, etc.).
    pub async fn start_workflow<W>(
        &self,
        workflow: W,
        input: W::Input,
        options: WorkflowStartOptions,
    ) -> Result<WorkflowHandle<Self, W>, WorkflowStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
    {
        WorkflowClientTrait::start_workflow(self, workflow, input, options).await
    }

    /// Atomically signal a workflow as it starts.
    ///
    /// The workflow receives the signal before its first workflow task.
    pub async fn signal_with_start_workflow<W, S>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        signal: S,
        signal_input: S::Input,
        options: WorkflowStartOptions,
    ) -> Result<WorkflowHandle<Self, W>, WorkflowStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
        S: SignalDefinition<Workflow = W::Run>,
        S::Input: Send,
    {
        WorkflowClientTrait::signal_with_start_workflow(
            self,
            workflow,
            workflow_input,
            signal,
            signal_input,
            options,
        )
        .await
    }

    /// Start a workflow and send it an update as a single atomic operation.
    ///
    /// Returns once the update has been accepted by the workflow, yielding a
    /// [`WorkflowUpdateHandle`] that can be used to wait for the update result.
    pub async fn start_update_with_start_workflow<W, U>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        update: U,
        update_input: U::Input,
        options: WorkflowUpdateWithStartOptions,
    ) -> Result<WorkflowUpdateHandle<Self, U::Output>, WorkflowUpdateWithStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
        U: UpdateDefinition<Workflow = W::Run>,
        U::Input: Send,
    {
        WorkflowClientTrait::start_update_with_start_workflow(
            self,
            workflow,
            workflow_input,
            update,
            update_input,
            options,
            UpdateWorkflowExecutionLifecycleStage::Accepted,
        )
        .await
    }

    /// Start a workflow and send it an update as a single atomic operation, waiting for the
    /// update to complete and returning its result.
    ///
    /// See [Client::start_update_with_start_workflow] for details on option requirements.
    pub async fn execute_update_with_start_workflow<W, U>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        update: U,
        update_input: U::Input,
        options: WorkflowUpdateWithStartOptions,
    ) -> Result<U::Output, WorkflowUpdateWithStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
        U: UpdateDefinition<Workflow = W::Run>,
        U::Input: Send,
    {
        WorkflowClientTrait::execute_update_with_start_workflow(
            self,
            workflow,
            workflow_input,
            update,
            update_input,
            options,
        )
        .await
    }

    /// Get a handle to an existing workflow.
    ///
    /// For untyped access, use `get_workflow_handle::<UntypedWorkflow>(...)`.
    pub fn get_workflow_handle<W: HasWorkflowDefinition>(
        &self,
        workflow_id: impl Into<String>,
    ) -> WorkflowHandle<Self, W> {
        WorkflowClientTrait::get_workflow_handle(self, workflow_id)
    }

    /// List workflows matching a query.
    ///
    /// Returns a stream that lazily paginates through results.
    /// Use `limit` in options to cap the number of results returned.
    pub fn list_workflows(
        &self,
        query: impl Into<String>,
        opts: WorkflowListOptions,
    ) -> ListWorkflowsStream {
        WorkflowClientTrait::list_workflows(self, query, opts)
    }

    /// Count workflows matching a query.
    pub async fn count_workflows(
        &self,
        query: impl Into<String>,
        opts: WorkflowCountOptions,
    ) -> Result<WorkflowExecutionCount, ClientError> {
        WorkflowClientTrait::count_workflows(self, query, opts).await
    }

    /// Get a handle to complete an activity asynchronously.
    ///
    /// An activity returning `ActivityError::WillCompleteAsync` can be completed with this handle.
    ///
    /// To get a handle to a standalone activity that can be used to wait for result and manage
    /// the execution, see [`get_activity_handle`](Self::get_activity_handle).
    pub fn get_async_activity_handle(
        &self,
        identifier: ActivityIdentifier,
    ) -> AsyncActivityHandle<Self> {
        WorkflowClientTrait::get_async_activity_handle(self, identifier)
    }

    /// Start a standalone activity.
    ///
    /// Returns [`ActivityHandle`] that can be used to wait for result or to perform other
    /// operations on the activity.
    pub async fn start_activity<A>(
        &self,
        activity: A,
        input: A::Input,
        options: ActivityStartOptions,
    ) -> Result<ActivityHandle<Self, A>, StartActivityError>
    where
        A: ActivityDefinition,
    {
        WorkflowClientTrait::start_activity(self, activity, input, options).await
    }

    /// Get a handle to an existing standalone activity execution. If `run_id` is not specified,
    /// the handle always targets the latest execution with matching ID.
    ///
    /// Note that the validity of the handle is not checked until a method is called on it.
    /// If invalid ID or run ID is used, the method will return `NotFound` error.
    ///
    /// To get an untyped handle, use [`get_untyped_activity_handle`](Self::get_untyped_activity_handle).
    ///
    /// To get a handle that can be used to complete an activity asynchronously,
    /// see [`get_async_activity_handle`](Self::get_async_activity_handle).
    pub fn get_activity_handle<A>(
        &self,
        activity: A,
        id: impl Into<String>,
        run_id: Option<String>,
    ) -> ActivityHandle<Self, A>
    where
        Self: Sized,
        A: ActivityDefinition,
    {
        WorkflowClientTrait::get_activity_handle(self, activity, id, run_id)
    }

    /// Get an untyped handle to an existing standalone activity execution. If `run_id` is not
    /// specified, the handle always targets the latest execution with matching ID.
    ///
    /// Note that the validity of the handle is not checked until a method is called on it.
    /// If invalid ID or run ID is used, the method will return `NotFound` error.
    ///
    /// To get a typed handle, use [`get_activity_handle`](Self::get_activity_handle).
    ///
    /// To get a handle that can be used to complete an activity asynchronously,
    /// see [`get_async_activity_handle`](Self::get_async_activity_handle).
    pub fn get_untyped_activity_handle(
        &self,
        id: impl Into<String>,
        run_id: Option<String>,
    ) -> ActivityHandle<Self, UntypedActivity>
    where
        Self: Sized,
    {
        WorkflowClientTrait::get_untyped_activity_handle(self, id, run_id)
    }

    /// List activities matching a query. Returns a stream that lazily paginates through results.
    pub fn list_activities(
        &self,
        query: impl Into<String>,
        options: ActivityListOptions,
    ) -> ListActivitiesStream {
        WorkflowClientTrait::list_activities(self, query, options)
    }

    /// Count activities matching a query.
    pub async fn count_activities(
        &self,
        query: impl Into<String>,
        options: ActivityCountOptions,
    ) -> Result<ActivityExecutionCount, ClientError> {
        WorkflowClientTrait::count_activities(self, query, options).await
    }
}

impl NamespacedClient for Client {
    fn namespace(&self) -> String {
        self.options.namespace.clone()
    }

    fn identity(&self) -> String {
        self.connection.identity().to_owned()
    }

    fn data_converter(&self) -> &DataConverter {
        &self.options.data_converter
    }

    fn client_interceptors(&self) -> &[Arc<dyn ClientInterceptor>] {
        &self.options.client_interceptors
    }

    #[cfg(feature = "experimental")]
    fn __sdk_client(&self) -> Option<&Client> {
        Some(self)
    }
}

/// Enum to help reference a namespace by either the namespace name or the namespace id
#[derive(Clone)]
pub enum Namespace {
    /// Namespace name
    Name(String),
    /// Namespace id
    Id(String),
}

/// This trait provides higher-level friendlier interaction with the server.
/// See the [WorkflowService] trait for a lower-level client.
pub(crate) trait WorkflowClientTrait: NamespacedClient {
    /// Start a workflow execution.
    fn start_workflow<W>(
        &self,
        workflow: W,
        input: W::Input,
        options: WorkflowStartOptions,
    ) -> impl Future<Output = Result<WorkflowHandle<Self, W>, WorkflowStartError>>
    where
        Self: Sized,
        W: HasWorkflowDefinition,
        W::Input: Send;

    /// Start a workflow and atomically send it a signal.
    fn signal_with_start_workflow<W, S>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        signal: S,
        signal_input: S::Input,
        options: WorkflowStartOptions,
    ) -> impl Future<Output = Result<WorkflowHandle<Self, W>, WorkflowStartError>>
    where
        Self: Sized,
        W: HasWorkflowDefinition,
        W::Input: Send,
        S: SignalDefinition<Workflow = W::Run>,
        S::Input: Send;

    /// Start a workflow and send it an update as a single atomic operation, returning once the
    /// update reaches the requested wait stage.
    fn start_update_with_start_workflow<W, U>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        update: U,
        update_input: U::Input,
        options: WorkflowUpdateWithStartOptions,
        wait_stage: UpdateWorkflowExecutionLifecycleStage,
    ) -> impl Future<Output = Result<WorkflowUpdateHandle<Self, U::Output>, WorkflowUpdateWithStartError>>
    where
        Self: Sized,
        W: HasWorkflowDefinition,
        W::Input: Send,
        U: UpdateDefinition<Workflow = W::Run>,
        U::Input: Send;

    /// Start a workflow and send it an update as a single atomic operation, waiting for the
    /// update to complete and returning its result.
    fn execute_update_with_start_workflow<W, U>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        update: U,
        update_input: U::Input,
        options: WorkflowUpdateWithStartOptions,
    ) -> impl Future<Output = Result<U::Output, WorkflowUpdateWithStartError>>
    where
        Self: Sized,
        W: HasWorkflowDefinition,
        W::Input: Send,
        U: UpdateDefinition<Workflow = W::Run>,
        U::Input: Send;

    /// Get a handle to an existing workflow. `run_id` may be left blank to specify the most recent
    /// execution having the provided `workflow_id`.
    ///
    /// For untyped access, use `get_workflow_handle::<UntypedWorkflow>(...)`.
    ///
    /// See also [WorkflowHandle::new], for specifying namespace or first_execution_run_id.
    fn get_workflow_handle<W: HasWorkflowDefinition>(
        &self,
        workflow_id: impl Into<String>,
    ) -> WorkflowHandle<Self, W>
    where
        Self: Sized;

    /// List workflows matching a query.
    /// Returns a stream that lazily paginates through results.
    /// Use `limit` in options to cap the number of results returned.
    fn list_workflows(
        &self,
        query: impl Into<String>,
        opts: WorkflowListOptions,
    ) -> ListWorkflowsStream;

    /// Count workflows matching a query.
    fn count_workflows(
        &self,
        query: impl Into<String>,
        opts: WorkflowCountOptions,
    ) -> impl Future<Output = Result<WorkflowExecutionCount, ClientError>>;

    /// Get a handle to complete an activity asynchronously.
    ///
    /// An activity returning `ActivityError::WillCompleteAsync` can be completed with this handle.
    fn get_async_activity_handle(
        &self,
        identifier: ActivityIdentifier,
    ) -> AsyncActivityHandle<Self>
    where
        Self: Sized;

    /// Start a standalone activity.
    fn start_activity<A>(
        &self,
        activity: A,
        input: A::Input,
        options: ActivityStartOptions,
    ) -> impl Future<Output = Result<ActivityHandle<Self, A>, StartActivityError>>
    where
        Self: Sized,
        A: ActivityDefinition;

    /// Get a handle to a previously started standalone activity.
    fn get_activity_handle<A>(
        &self,
        activity: A,
        id: impl Into<String>,
        run_id: Option<String>,
    ) -> ActivityHandle<Self, A>
    where
        Self: Sized,
        A: ActivityDefinition;

    /// Get an untyped handle to a previously started standalone activity.
    fn get_untyped_activity_handle(
        &self,
        id: impl Into<String>,
        run_id: Option<String>,
    ) -> ActivityHandle<Self, UntypedActivity>
    where
        Self: Sized;

    /// List activities matching a query. Returns a stream that lazily paginates through results.
    fn list_activities(
        &self,
        query: impl Into<String>,
        _options: ActivityListOptions,
    ) -> ListActivitiesStream;

    /// Count activities matching a query.
    fn count_activities(
        &self,
        query: impl Into<String>,
        _options: ActivityCountOptions,
    ) -> impl Future<Output = Result<ActivityExecutionCount, ClientError>>;
}

/// A client that is bound to a namespace
pub trait NamespacedClient {
    /// Returns the namespace this client is bound to
    fn namespace(&self) -> String;
    /// Returns the client identity
    fn identity(&self) -> String;
    /// Returns the data converter for serializing/deserializing payloads.
    /// Default implementation returns a static default converter.
    fn data_converter(&self) -> &DataConverter {
        static DEFAULT: OnceLock<DataConverter> = OnceLock::new();
        DEFAULT.get_or_init(DataConverter::default)
    }
    /// Returns the interceptors used for high-level client operations.
    ///
    /// # Warning
    ///
    /// This provider exists so SDK-owned client handles can carry interceptor configuration
    /// through the high-level client blanket implementation. Custom client implementations should
    /// normally retain the default empty chain unless they deliberately provide the same plumbing.
    fn client_interceptors(&self) -> &[Arc<dyn ClientInterceptor>] {
        &[]
    }

    #[cfg(feature = "experimental")]
    #[doc(hidden)]
    fn __sdk_client(&self) -> Option<&Client> {
        None
    }
}

/// A workflow execution returned from list operations.
/// This represents information about a workflow present in visibility.
#[derive(Debug, Clone)]
pub struct WorkflowExecution {
    raw: workflow::WorkflowExecutionInfo,
    data_converter: DataConverter,
}

impl WorkflowExecution {
    fn new_with_data_converter(
        raw: workflow::WorkflowExecutionInfo,
        data_converter: DataConverter,
    ) -> Self {
        Self {
            raw,
            data_converter,
        }
    }

    /// The workflow ID.
    pub fn id(&self) -> &str {
        self.raw
            .execution
            .as_ref()
            .map(|e| e.workflow_id.as_str())
            .unwrap_or("")
    }

    /// The run ID.
    pub fn run_id(&self) -> &str {
        self.raw
            .execution
            .as_ref()
            .map(|e| e.run_id.as_str())
            .unwrap_or("")
    }

    /// The workflow type name.
    pub fn workflow_type(&self) -> &str {
        self.raw
            .r#type
            .as_ref()
            .map(|t| t.name.as_str())
            .unwrap_or("")
    }

    /// The current status of the workflow execution.
    pub fn status(&self) -> WorkflowExecutionStatus {
        WorkflowExecutionStatus::from_raw(self.raw.status)
    }

    /// When the workflow was created.
    pub fn start_time(&self) -> Option<SystemTime> {
        self.raw
            .start_time
            .as_ref()
            .and_then(proto_ts_to_system_time)
    }

    /// When the workflow run started or should start.
    pub fn execution_time(&self) -> Option<SystemTime> {
        self.raw
            .execution_time
            .as_ref()
            .and_then(proto_ts_to_system_time)
    }

    /// When the workflow was closed, if closed.
    pub fn close_time(&self) -> Option<SystemTime> {
        self.raw
            .close_time
            .as_ref()
            .and_then(proto_ts_to_system_time)
    }

    /// The task queue the workflow runs on.
    pub fn task_queue(&self) -> &str {
        &self.raw.task_queue
    }

    /// Number of events in history.
    pub fn history_length(&self) -> i64 {
        self.raw.history_length
    }

    /// Workflow memo decoded with the client's payload converter.
    pub fn memo(&self) -> Memo {
        Memo::from_raw(
            self.raw.memo.clone(),
            self.data_converter.payload_converter().clone(),
            SerializationContextData::Workflow(WorkflowSerializationContext::new()),
        )
    }

    /// Parent workflow ID, if this is a child workflow.
    pub fn parent_id(&self) -> Option<&str> {
        self.raw
            .parent_execution
            .as_ref()
            .map(|e| e.workflow_id.as_str())
    }

    /// Parent run ID, if this is a child workflow.
    pub fn parent_run_id(&self) -> Option<&str> {
        self.raw
            .parent_execution
            .as_ref()
            .map(|e| e.run_id.as_str())
    }

    /// Search attributes on the workflow.
    pub fn search_attributes(&self) -> SearchAttributes {
        self.raw
            .search_attributes
            .as_ref()
            .map(SearchAttributes::from_proto)
            .unwrap_or_default()
    }

    /// Access the raw proto for additional fields not exposed via accessors.
    pub fn raw(&self) -> &workflow::WorkflowExecutionInfo {
        &self.raw
    }

    /// Consume the wrapper and return the raw proto.
    pub fn into_raw(self) -> workflow::WorkflowExecutionInfo {
        self.raw
    }
}

/// A stream of workflow executions from a list query.
/// Internally paginates through results from the server.
pub struct ListWorkflowsStream {
    inner: Pin<Box<dyn Stream<Item = Result<WorkflowExecution, ClientError>> + Send>>,
}

impl ListWorkflowsStream {
    fn new(
        inner: Pin<Box<dyn Stream<Item = Result<WorkflowExecution, ClientError>> + Send>>,
    ) -> Self {
        Self { inner }
    }
}

impl Stream for ListWorkflowsStream {
    type Item = Result<WorkflowExecution, ClientError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// Result of a workflow count operation.
///
/// If the query includes a group-by clause, `groups` will contain the aggregated
/// counts and `count` will be the sum of all group counts.
#[derive(Debug, Clone)]
pub struct WorkflowExecutionCount {
    count: usize,
    groups: Vec<WorkflowCountAggregationGroup>,
}

impl WorkflowExecutionCount {
    pub(crate) fn from_response(resp: CountWorkflowExecutionsResponse) -> Self {
        Self {
            count: resp.count as usize,
            groups: resp
                .groups
                .into_iter()
                .map(WorkflowCountAggregationGroup::from_proto)
                .collect(),
        }
    }

    /// The approximate number of workflows matching the query.
    /// If grouping was applied, this is the sum of all group counts.
    pub fn count(&self) -> usize {
        self.count
    }

    /// The groups if the query had a group-by clause, or empty if not.
    pub fn groups(&self) -> &[WorkflowCountAggregationGroup] {
        &self.groups
    }
}

/// Aggregation group from a workflow count query with a group-by clause.
#[derive(Debug, Clone)]
pub struct WorkflowCountAggregationGroup {
    raw: count_workflow_executions_response::AggregationGroup,
}

impl WorkflowCountAggregationGroup {
    fn from_proto(proto: count_workflow_executions_response::AggregationGroup) -> Self {
        Self { raw: proto }
    }

    /// Retrieve a typed group value at `index`.
    ///
    ///  Returns `None` if the index is out of bounds or deserialization fails.
    ///  Use [`Self::try_get`] for explicit error handling.
    pub fn get<T: SearchAttributeValue>(&self, index: usize) -> Option<T> {
        self.try_get(index).ok().flatten()
    }

    /// Retrieve a typed group value at `index`, preserving deserialization
    /// errors.
    ///
    /// Returns `Ok(None)` if the index is out of bounds and `Err` if the
    /// payload cannot be deserialized.
    pub fn try_get<T: SearchAttributeValue>(
        &self,
        index: usize,
    ) -> Result<Option<T>, SearchAttributeError> {
        match self.raw.group_values.get(index) {
            Some(payload) => T::from_search_attribute_payload(payload).map(Some),
            None => Ok(None),
        }
    }

    /// The approximate number of workflows matching for this group.
    pub fn count(&self) -> usize {
        self.raw.count as usize
    }
}

// Keep the common fields used by start RPC variants in one place so their option handling does
// not drift as new fields are added.
fn build_start_workflow_request(
    client: &impl NamespacedClient,
    workflow_type: String,
    input: Option<Payloads>,
    memo: Option<ProtoMemo>,
    user_metadata: Option<UserMetadata>,
    options: WorkflowStartOptions,
) -> StartWorkflowExecutionRequest {
    let request_eager_execution = options.enable_eager_workflow_start;
    let on_conflict_options = (options.id_conflict_policy == WorkflowIdConflictPolicy::UseExisting
        && (!options.completion_callbacks.is_empty() || !options.links.is_empty()))
    .then_some(
        temporalio_common::protos::temporal::api::workflow::v1::OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: !options.completion_callbacks.is_empty(),
            attach_links: !options.links.is_empty(),
        },
    );
    StartWorkflowExecutionRequest {
        namespace: client.namespace(),
        input,
        workflow_id: options.workflow_id,
        workflow_type: Some(WorkflowType {
            name: workflow_type,
        }),
        task_queue: Some(TaskQueue {
            name: options.task_queue,
            kind: TaskQueueKind::Unspecified as i32,
            normal_name: String::new(),
        }),
        identity: client.identity(),
        request_id: Uuid::new_v4().to_string(),
        workflow_id_reuse_policy: ProtoWorkflowIdReusePolicy::from(options.id_reuse_policy) as i32,
        workflow_id_conflict_policy: ProtoWorkflowIdConflictPolicy::from(options.id_conflict_policy)
            as i32,
        workflow_execution_timeout: options
            .execution_timeout
            .and_then(|duration| duration.try_into().ok()),
        workflow_run_timeout: options
            .run_timeout
            .and_then(|duration| duration.try_into().ok()),
        workflow_task_timeout: options
            .task_timeout
            .and_then(|duration| duration.try_into().ok()),
        search_attributes: options
            .search_attributes
            .map(|attributes| attributes.into_proto()),
        cron_schedule: options.cron_schedule.unwrap_or_default(),
        request_eager_execution,
        retry_policy: options.retry_policy.map(Into::into),
        links: options.links,
        completion_callbacks: options.completion_callbacks,
        on_conflict_options,
        priority: Some(options.priority.into()),
        versioning_override: options.versioning_override.map(Into::into),
        memo,
        header: options.header,
        user_metadata,
        ..Default::default()
    }
}

impl<T> WorkflowClientTrait for T
where
    T: WorkflowService + NamespacedClient + Clone + Send + Sync + 'static,
{
    async fn start_workflow<W>(
        &self,
        workflow: W,
        input: W::Input,
        options: WorkflowStartOptions,
    ) -> Result<WorkflowHandle<Self, W>, WorkflowStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
    {
        let namespace = self.namespace();
        let interceptor_output = interceptors::call_start_workflow(
            self.client_interceptors(),
            StartWorkflowInput::new(workflow.name().to_owned(), input, options),
            Next::new({
                let client = (*self).clone();
                move |input: StartWorkflowInput| -> BoxFuture<
                    '_,
                    Result<StartWorkflowOutput, WorkflowStartError>,
                > {
                    let mut client = client;
                    Box::pin(async move {
                        let (workflow_type, args, options, rpc_options) = input.into_parts();
                        let data_converter = client.data_converter().clone();
                        let context_data =
                            SerializationContextData::Workflow(WorkflowSerializationContext::new());
                        let unencoded_payloads = {
                            let payload_converter = data_converter.payload_converter();
                            let context =
                                SerializationContext::new(&context_data, payload_converter);
                            args.serialize_payloads(&context)
                        };
                        drop(args);

                        let payloads = data_converter
                            .codec()
                            .encode(&context_data, unencoded_payloads?)
                            .await?;
                        let workflow_id = options.workflow_id.clone();
                        let memo = options.encoded_memo(&data_converter).await?;
                        let user_metadata = options.encoded_user_metadata(&data_converter).await?;
                        #[cfg(feature = "experimental")]
                        let options = with_nexus_start_links(&client, options);
                        let mut request = build_start_workflow_request(
                            &client,
                            workflow_type,
                            payloads.into_payloads(),
                            memo,
                            user_metadata,
                            options,
                        );
                        let target = StoreTarget::workflow(
                            &request.namespace,
                            &request.workflow_id,
                            "",
                            request
                                .workflow_type
                                .as_ref()
                                .map_or("", |workflow_type| workflow_type.name.as_str()),
                        );
                        store_external_payloads(&mut request, &data_converter, &context_data, &client.namespace(), Some(target)).await?;
                        #[cfg(feature = "experimental")]
                        claim_nexus_request_id(&client, &mut request.request_id)?;
                        #[cfg(feature = "experimental")]
                        {
                            request.propagated_nexus_serialization_context =
                                nexus_serialization_context(&client);
                        }
                        let mut request = request.into_request();
                        rpc_options.apply_to(&mut request);
                        let response = client
                            .start_workflow_execution(request)
                            .await
                            .map_err(WorkflowStartError::from_status)?
                            .into_inner();

                        #[cfg(feature = "experimental")]
                        capture_nexus_response_link(&client, response.link);
                        Ok(StartWorkflowOutput::new(workflow_id, response.run_id))
                    })
                }
            }),
        )
        .await?;
        let StartWorkflowOutput {
            workflow_id,
            run_id,
        } = interceptor_output;

        Ok(WorkflowHandle::new(
            self.clone(),
            WorkflowExecutionInfo {
                namespace,
                workflow_id,
                run_id: Some(run_id.clone()),
                first_execution_run_id: Some(run_id),
            },
        ))
    }

    async fn signal_with_start_workflow<W, S>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        signal: S,
        signal_input: S::Input,
        options: WorkflowStartOptions,
    ) -> Result<WorkflowHandle<Self, W>, WorkflowStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
        S: SignalDefinition<Workflow = W::Run>,
        S::Input: Send,
    {
        let namespace = self.namespace();
        let interceptor_output = interceptors::call_signal_with_start_workflow(
            self.client_interceptors(),
            SignalWithStartWorkflowInput::new(
                workflow.name().to_owned(),
                workflow_input,
                signal.name().to_owned(),
                signal_input,
                options,
            ),
            Next::new({
                let client = (*self).clone();
                move |input: SignalWithStartWorkflowInput| -> BoxFuture<
                    '_,
                    Result<StartWorkflowOutput, WorkflowStartError>,
                > {
                    let mut client = client;
                    Box::pin(async move {
                        let (
                            workflow_type,
                            workflow_args,
                            signal_name,
                            signal_args,
                            options,
                            rpc_options,
                        ) = input.into_parts();
                        let data_converter = client.data_converter().clone();
                        let payload_converter = data_converter.payload_converter();
                        let context_data = SerializationContextData::Workflow(
                            WorkflowSerializationContext::new(),
                        );
                        let context = SerializationContext::new(&context_data, payload_converter);
                        let workflow_payloads = workflow_args.serialize_payloads(&context);
                        let signal_payloads = signal_args.serialize_payloads(&context);
                        drop(workflow_args);
                        drop(signal_args);
                        let workflow_payloads = data_converter
                            .codec()
                            .encode(&context_data, workflow_payloads?)
                            .await?;
                        let signal_payloads = data_converter
                            .codec()
                            .encode(&context_data, signal_payloads?)
                            .await?;
                        let workflow_id = options.workflow_id.clone();
                        let memo = options.encoded_memo(&data_converter).await?;
                        let user_metadata = options.encoded_user_metadata(&data_converter).await?;
                        #[cfg(feature = "experimental")]
                        let options = with_nexus_start_links(&client, options);
                        let mut start_request = build_start_workflow_request(
                            &client,
                            workflow_type,
                            workflow_payloads.into_payloads(),
                            memo,
                            user_metadata,
                            options,
                        );
                        if let Some(task_queue) = &mut start_request.task_queue {
                            task_queue.kind = TaskQueueKind::Normal as i32;
                        }
                        let mut request = SignalWithStartWorkflowExecutionRequest {
                            namespace: start_request.namespace,
                            workflow_id: start_request.workflow_id,
                            workflow_type: start_request.workflow_type,
                            task_queue: start_request.task_queue,
                            input: start_request.input,
                            workflow_execution_timeout: start_request.workflow_execution_timeout,
                            workflow_run_timeout: start_request.workflow_run_timeout,
                            workflow_task_timeout: start_request.workflow_task_timeout,
                            identity: start_request.identity,
                            request_id: start_request.request_id,
                            workflow_id_reuse_policy: start_request.workflow_id_reuse_policy,
                            workflow_id_conflict_policy: start_request.workflow_id_conflict_policy,
                            signal_name,
                            signal_input: Some(Payloads {
                                payloads: signal_payloads,
                            }),
                            retry_policy: start_request.retry_policy,
                            cron_schedule: start_request.cron_schedule,
                            memo: start_request.memo,
                            search_attributes: start_request.search_attributes,
                            header: start_request.header,
                            workflow_start_delay: start_request.workflow_start_delay,
                            user_metadata: start_request.user_metadata,
                            links: start_request.links,
                            versioning_override: start_request.versioning_override,
                            priority: start_request.priority,
                            time_skipping_config: start_request.time_skipping_config,
                            ..Default::default()
                        };
                        let target = StoreTarget::workflow(
                            &request.namespace,
                            &request.workflow_id,
                            "",
                            request
                                .workflow_type
                                .as_ref()
                                .map_or("", |workflow_type| workflow_type.name.as_str()),
                        );
                        store_external_payloads(&mut request, &data_converter, &context_data, &client.namespace(), Some(target)).await?;
                        #[cfg(feature = "experimental")]
                        claim_nexus_request_id(&client, &mut request.request_id)?;
                        let mut request = request.into_request();
                        rpc_options.apply_to(&mut request);
                        let response = WorkflowService::signal_with_start_workflow_execution(
                            &mut client,
                            request,
                        )
                        .await?
                        .into_inner();
                        #[cfg(feature = "experimental")]
                        capture_nexus_response_link(&client, response.signal_link);
                        Ok(StartWorkflowOutput::new(workflow_id, response.run_id))
                    })
                }
            }),
        )
        .await?;
        let StartWorkflowOutput {
            workflow_id,
            run_id,
        } = interceptor_output;

        Ok(WorkflowHandle::new(
            self.clone(),
            WorkflowExecutionInfo {
                namespace,
                workflow_id,
                run_id: Some(run_id.clone()),
                first_execution_run_id: Some(run_id),
            },
        ))
    }

    async fn start_update_with_start_workflow<W, U>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        update: U,
        update_input: U::Input,
        options: WorkflowUpdateWithStartOptions,
        wait_stage: UpdateWorkflowExecutionLifecycleStage,
    ) -> Result<WorkflowUpdateHandle<Self, U::Output>, WorkflowUpdateWithStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
        U: UpdateDefinition<Workflow = W::Run>,
        U::Input: Send,
    {
        let output = interceptors::call_update_with_start_workflow(
            self.client_interceptors(),
            UpdateWithStartWorkflowInput::new(
                workflow.name().to_owned(),
                workflow_input,
                update.name().to_owned(),
                update_input,
                options,
            ),
            Next::new({
                let client = (*self).clone();
                move |input: UpdateWithStartWorkflowInput| -> BoxFuture<
                    '_,
                    Result<UpdateWithStartWorkflowOutput, WorkflowUpdateWithStartError>,
                > {
                    let mut client = client;
                    Box::pin(async move {
                        let UpdateWithStartWorkflowInput {
                            workflow_type,
                            update_name,
                            options,
                            rpc_options,
                            workflow_args,
                            update_args,
                        } = input;
                        let (start_options, update_id, update_header) = options.into_parts();

                        let data_converter = client.data_converter().clone();
                        let context_data =
                            SerializationContextData::Workflow(WorkflowSerializationContext::new());
                        let (unencoded_workflow_payloads, unencoded_update_payloads) = {
                            let payload_converter = data_converter.payload_converter();
                            let context =
                                SerializationContext::new(&context_data, payload_converter);
                            (
                                workflow_args.serialize_payloads(&context),
                                update_args.serialize_payloads(&context),
                            )
                        };
                        drop(workflow_args);
                        drop(update_args);
                        // The codec may do expensive work per call (e.g. remote encryption), so
                        // encode both payload sets concurrently.
                        let (workflow_payloads, update_payloads) = try_join(
                            data_converter
                                .codec()
                                .encode(&context_data, unencoded_workflow_payloads?),
                            data_converter
                                .codec()
                                .encode(&context_data, unencoded_update_payloads?),
                        )
                        .await?;

                        let namespace = client.namespace();
                        let workflow_id = start_options.workflow_id.clone();
                        let memo = start_options.encoded_memo(&data_converter).await?;
                        let user_metadata =
                            start_options.encoded_user_metadata(&data_converter).await?;
                        let start_request = build_start_workflow_request(
                            &client,
                            workflow_type,
                            workflow_payloads.into_payloads(),
                            memo,
                            user_metadata,
                            start_options,
                        );
                        let target = StoreTarget::workflow(
                            &namespace,
                            &workflow_id,
                            "",
                            start_request
                                .workflow_type
                                .as_ref()
                                .map_or("", |workflow_type| workflow_type.name.as_str()),
                        );

                        let update_id = update_id.unwrap_or_else(|| Uuid::new_v4().to_string());
                        let update_request = workflow_handle::build_update_workflow_request(
                            namespace.clone(),
                            client.identity(),
                            workflow_id.clone(),
                            String::new(),
                            update_id.clone(),
                            update_name,
                            update_header,
                            update_payloads,
                            wait_stage,
                        );

                        let mut request = ExecuteMultiOperationRequest {
                            namespace,
                            operations: vec![
                                execute_multi_operation_request::Operation {
                                    operation: Some(MultiOperationRequest::StartWorkflow(
                                        start_request,
                                    )),
                                },
                                execute_multi_operation_request::Operation {
                                    operation: Some(MultiOperationRequest::UpdateWorkflow(
                                        update_request,
                                    )),
                                },
                            ],
                            resource_id: workflow_id.clone(),
                        };
                        store_external_payloads(
                            &mut request,
                            &data_converter,
                            &context_data,
                            &client.namespace(),
                            Some(target),
                        )
                        .await?;

                        let (start_response, update_response) = loop {
                            let mut rpc_request = request.clone().into_request();
                            rpc_options.apply_to(&mut rpc_request);
                            let mut response =
                                WorkflowService::execute_multi_operation(&mut client, rpc_request)
                                    .await
                                    .map_err(WorkflowUpdateWithStartError::from_status)?
                                    .into_inner();
                            retrieve_external_payloads(
                                &mut response,
                                &data_converter,
                                &context_data,
                            )
                            .await?;

                            let [start_response, update_response]: [_; 2] =
                                response.responses.try_into().map_err(|_| {
                                    WorkflowUpdateWithStartError::Other(
                                        "Server response did not include exactly two operation \
                                         responses"
                                            .into(),
                                    )
                                })?;
                            let (
                                Some(MultiOperationResponse::StartWorkflow(start_response)),
                                Some(MultiOperationResponse::UpdateWorkflow(update_response)),
                            ) = (start_response.response, update_response.response)
                            else {
                                return Err(WorkflowUpdateWithStartError::Other(
                                    "Server response did not include start and update operation \
                                     responses in request order"
                                        .into(),
                                ));
                            };

                            if update_response.stage
                                < UpdateWorkflowExecutionLifecycleStage::Accepted as i32
                            {
                                continue;
                            }
                            break (start_response, update_response);
                        };

                        let run_id = update_response
                            .update_ref
                            .as_ref()
                            .and_then(|reference| reference.workflow_execution.as_ref())
                            .map(|execution| execution.run_id.clone())
                            .filter(|run_id| !run_id.is_empty())
                            .or_else(|| {
                                (!start_response.run_id.is_empty()).then_some(start_response.run_id)
                            });
                        Ok(UpdateWithStartWorkflowOutput::new(
                            workflow_id,
                            update_id,
                            run_id,
                            update_response.outcome,
                        ))
                    })
                }
            }),
        )
        .await?;
        Ok(WorkflowUpdateHandle::new(
            self.clone(),
            output.update_id,
            output.workflow_id,
            output.run_id,
            output.known_outcome,
        ))
    }

    async fn execute_update_with_start_workflow<W, U>(
        &self,
        workflow: W,
        workflow_input: W::Input,
        update: U,
        update_input: U::Input,
        options: WorkflowUpdateWithStartOptions,
    ) -> Result<U::Output, WorkflowUpdateWithStartError>
    where
        W: HasWorkflowDefinition,
        W::Input: Send,
        U: UpdateDefinition<Workflow = W::Run>,
        U::Input: Send,
    {
        let rpc_options = options.rpc_options.clone();
        let update_handle = WorkflowClientTrait::start_update_with_start_workflow(
            self,
            workflow,
            workflow_input,
            update,
            update_input,
            options,
            UpdateWorkflowExecutionLifecycleStage::Completed,
        )
        .await?;
        let result = update_handle
            .get_result(rpc_options)
            .await
            .map_err(WorkflowUpdateWithStartError::Update)?;
        Ok(result)
    }

    fn get_workflow_handle<W: HasWorkflowDefinition>(
        &self,
        workflow_id: impl Into<String>,
    ) -> WorkflowHandle<Self, W>
    where
        Self: Sized,
    {
        WorkflowHandle::new(
            self.clone(),
            WorkflowExecutionInfo {
                namespace: self.namespace(),
                workflow_id: workflow_id.into(),
                run_id: None,
                first_execution_run_id: None,
            },
        )
    }

    fn list_workflows(
        &self,
        query: impl Into<String>,
        opts: WorkflowListOptions,
    ) -> ListWorkflowsStream {
        let client = self.clone();
        let namespace = self.namespace();
        let query = query.into();
        let limit = opts.limit;
        let rpc_options = opts.rpc_options;

        // State: (next_page_token, buffer, yielded_count, exhausted)
        let initial_state = (Vec::new(), VecDeque::new(), 0, false);

        let stream = stream::unfold(
            initial_state,
            move |(mut next_page_token, mut buffer, mut yielded, mut exhausted)| {
                let client = client.clone();
                let namespace = namespace.clone();
                let query = query.clone();
                let rpc_options = rpc_options.clone();

                async move {
                    if let Some(l) = limit
                        && yielded >= l
                    {
                        return None;
                    }

                    while buffer.is_empty() && !exhausted {
                        let namespace = namespace.clone();
                        let response = interceptors::call_list_workflows_page(
                            client.client_interceptors(),
                            ListWorkflowsPageInput {
                                query: query.clone(),
                                next_page_token: next_page_token.clone(),
                                rpc_options: rpc_options.clone(),
                            },
                            Next::new({
                                let mut rpc_client = client.clone();
                                move |input: ListWorkflowsPageInput| -> BoxFuture<
                                    '_,
                                    Result<ListWorkflowsPageOutput, ClientError>,
                                > {
                                    Box::pin(async move {
                                        let mut request = ListWorkflowExecutionsRequest {
                                            namespace,
                                            page_size: 0,
                                            next_page_token: input.next_page_token,
                                            query: input.query,
                                        }
                                        .into_request();
                                        input.rpc_options.apply_to(&mut request);
                                        let mut response =
                                            WorkflowService::list_workflow_executions(
                                                &mut rpc_client,
                                                request,
                                            )
                                            .await?
                                            .into_inner();
                                        let context_data = SerializationContextData::Workflow(
                                            WorkflowSerializationContext::new(),
                                        );
                                        retrieve_external_payloads(
                                            &mut response,
                                            rpc_client.data_converter(),
                                            &context_data,
                                        )
                                        .await?;
                                        Ok(ListWorkflowsPageOutput::new(
                                            response.executions,
                                            response.next_page_token,
                                        ))
                                    })
                                }
                            }),
                        )
                        .await;

                        match response {
                            Ok(mut output) => {
                                let new_exhausted = output.next_page_token.is_empty();
                                let new_token = output.next_page_token;

                                let data_converter = client.data_converter().clone();
                                for execution in &mut output.executions {
                                    if let Some(memo) = execution.memo.as_mut()
                                        && let Err(err) = decode_payloads(
                                            memo,
                                            data_converter.codec(),
                                            &SerializationContextData::Workflow(
                                                WorkflowSerializationContext::new(),
                                            ),
                                        )
                                        .await
                                    {
                                        return Some((
                                            Err(ClientError::from(err)),
                                            (new_token, buffer, yielded, true),
                                        ));
                                    }
                                }
                                buffer = output
                                    .executions
                                    .into_iter()
                                    .map(|raw| {
                                        WorkflowExecution::new_with_data_converter(
                                            raw,
                                            data_converter.clone(),
                                        )
                                    })
                                    .collect();

                                next_page_token = new_token;
                                exhausted = new_exhausted;
                            }
                            Err(e) => {
                                return Some((Err(e), (next_page_token, buffer, yielded, true)));
                            }
                        }
                    }

                    buffer.pop_front().map(|exec| {
                        yielded += 1;
                        (Ok(exec), (next_page_token, buffer, yielded, exhausted))
                    })
                }
            },
        );

        ListWorkflowsStream::new(Box::pin(stream))
    }

    async fn count_workflows(
        &self,
        query: impl Into<String>,
        opts: WorkflowCountOptions,
    ) -> Result<WorkflowExecutionCount, ClientError> {
        let output = interceptors::call_count_workflows(
            self.client_interceptors(),
            CountWorkflowsInput {
                query: query.into(),
                options: opts,
            },
            Next::new({
                let mut client = (*self).clone();
                move |input: CountWorkflowsInput| -> BoxFuture<
                    '_,
                    Result<CountWorkflowsOutput, ClientError>,
                > {
                    Box::pin(async move {
                        let mut request = CountWorkflowExecutionsRequest {
                            namespace: client.namespace(),
                            query: input.query,
                        }
                        .into_request();
                        input.options.rpc_options.apply_to(&mut request);
                        let response = WorkflowService::count_workflow_executions(
                            &mut client,
                            request,
                        )
                        .await?
                        .into_inner();
                        Ok(CountWorkflowsOutput::new(response))
                    })
                }
            }),
        )
        .await?;

        Ok(WorkflowExecutionCount::from_response(output.response))
    }

    fn get_async_activity_handle(&self, identifier: ActivityIdentifier) -> AsyncActivityHandle<Self>
    where
        Self: Sized,
    {
        AsyncActivityHandle::new(self.clone(), identifier)
    }

    async fn start_activity<A>(
        &self,
        activity: A,
        input: A::Input,
        options: ActivityStartOptions,
    ) -> Result<ActivityHandle<Self, A>, StartActivityError>
    where
        Self: Sized,
        A: ActivityDefinition,
    {
        let mut client = self.clone();
        let dc = client.data_converter();
        let sc = &SerializationContextData::Activity(ActivitySerializationContext::new());

        let user_metadata = {
            let summary = match &options.summary {
                Some(summary) => Some(dc.to_payload(sc, summary).await?),
                None => None,
            };
            let details = match &options.static_details {
                Some(details) => Some(dc.to_payload(sc, details).await?),
                None => None,
            };
            (summary.is_some() || details.is_some()).then_some(UserMetadata { summary, details })
        };

        let mut request = StartActivityExecutionRequest {
            namespace: client.namespace(),
            identity: client.identity(),
            request_id: Uuid::new_v4().to_string(),
            activity_id: options.id.clone(),
            activity_type: Some(ActivityType {
                name: activity.name().to_string(),
            }),
            task_queue: Some(TaskQueue {
                name: options.task_queue,
                kind: TaskQueueKind::Normal.into(),
                normal_name: "".to_string(),
            }),
            schedule_to_close_timeout: try_into_or_box_err(
                options.close_timeouts.schedule_to_close(),
                StartActivityError::Other,
            )?,
            schedule_to_start_timeout: try_into_or_box_err(
                options.schedule_to_start_timeout,
                StartActivityError::Other,
            )?,
            start_to_close_timeout: try_into_or_box_err(
                options.close_timeouts.start_to_close(),
                StartActivityError::Other,
            )?,
            heartbeat_timeout: try_into_or_box_err(
                options.heartbeat_timeout,
                StartActivityError::Other,
            )?,
            retry_policy: options.retry_policy.map(Into::into),
            input: dc.to_payloads(sc, &input).await?.into_payloads(),
            id_reuse_policy: ProtoActivityIdReusePolicy::from(options.id_reuse_policy).into(),
            id_conflict_policy: ProtoActivityIdConflictPolicy::from(options.id_conflict_policy)
                .into(),
            search_attributes: options.search_attributes.map(SearchAttributes::into_proto),
            header: options.header,
            user_metadata,
            priority: Some(options.priority.into()),
            start_delay: try_into_or_box_err(options.start_delay, StartActivityError::Other)?,
            ..Default::default()
        };
        let target = StoreTarget::activity(
            &request.namespace,
            &request.activity_id,
            "",
            request
                .activity_type
                .as_ref()
                .map_or("", |activity_type| activity_type.name.as_str()),
        );
        store_external_payloads(&mut request, dc, sc, &client.namespace(), Some(target)).await?;
        let resp = client
            .start_activity_execution(request.into_request())
            .await?
            .into_inner();

        Ok(ActivityHandle::new(
            client,
            options.id,
            (!resp.run_id.is_empty()).then_some(resp.run_id),
        ))
    }

    fn get_activity_handle<A>(
        &self,
        _activity: A,
        id: impl Into<String>,
        run_id: Option<String>,
    ) -> ActivityHandle<Self, A>
    where
        Self: Sized,
        A: ActivityDefinition,
    {
        ActivityHandle::new(self.clone(), id.into(), run_id)
    }

    fn get_untyped_activity_handle(
        &self,
        id: impl Into<String>,
        run_id: Option<String>,
    ) -> ActivityHandle<Self, UntypedActivity>
    where
        Self: Sized,
    {
        ActivityHandle::new(self.clone(), id.into(), run_id)
    }

    fn list_activities(
        &self,
        query: impl Into<String>,
        _options: ActivityListOptions,
    ) -> ListActivitiesStream {
        let client = self.clone();
        let namespace = client.namespace();
        let query = query.into();

        ListActivitiesStream::new(stream::unfold(
            Some(vec![]), // empty token for initial query, None if done
            move |next_page_token| {
                let mut client = client.clone();
                let namespace = namespace.clone();
                let query = query.clone();

                async move {
                    // making it more visible that we're terminating stream here
                    #[allow(clippy::question_mark)]
                    let Some(token): Option<Vec<u8>> = next_page_token else {
                        return None;
                    };

                    match WorkflowService::list_activity_executions(
                        &mut client,
                        ListActivityExecutionsRequest {
                            namespace,
                            page_size: 0, // Use server default
                            next_page_token: token.clone(),
                            query,
                        }
                        .into_request(),
                    )
                    .await
                    .map(|r| r.into_inner())
                    {
                        Ok(resp) => Some((
                            Ok(resp.executions),
                            (!resp.next_page_token.is_empty()).then_some(resp.next_page_token),
                        )),
                        Err(e) => Some((Err(e.into()), Some(token))),
                    }
                }
            },
        ))
    }

    async fn count_activities(
        &self,
        query: impl Into<String>,
        _options: ActivityCountOptions,
    ) -> Result<ActivityExecutionCount, ClientError> {
        let mut client = self.clone();
        let resp = client
            .count_activity_executions(
                CountActivityExecutionsRequest {
                    namespace: client.namespace(),
                    query: query.into(),
                }
                .into_request(),
            )
            .await?
            .into_inner();
        Ok(ActivityExecutionCount::from_response(resp))
    }
}

macro_rules! dbg_panic {
  ($($arg:tt)*) => {
      use tracing::error;
      error!($($arg)*);
      debug_assert!(false, $($arg)*);
  };
}
pub(crate) use dbg_panic;

fn try_into_or_box_err<A, B, E, MapErr>(val: Option<A>, map_err: MapErr) -> Result<Option<B>, E>
where
    A: TryInto<B>,
    <A as TryInto<B>>::Error: Error + Send + Sync + 'static,
    MapErr: FnOnce(Box<dyn Error + Send + Sync + 'static>) -> E,
{
    val.map(TryInto::try_into)
        .transpose()
        .map_err(|e| map_err(Box::from(e)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callback_based::CallbackBasedGrpcService;
    #[cfg(feature = "experimental")]
    use crate::callback_based::GrpcSuccessResponse;
    #[cfg(feature = "experimental")]
    use prost::Message;
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Instant,
    };
    #[cfg(feature = "experimental")]
    use temporalio_common::data_converters::RawValue;
    use temporalio_common::search_attributes::SearchAttributeKey;
    use tonic::{Status, metadata::Ascii};
    use url::Url;

    #[test]
    fn count_aggregation_group_gets_typed_value() {
        let attrs = SearchAttributes::new([SearchAttributeKey::int("group").value_set(42)]);
        let group = WorkflowCountAggregationGroup {
            raw: count_workflow_executions_response::AggregationGroup {
                group_values: vec![attrs.raw_payload("group").unwrap().clone()],
                count: 1,
            },
        };

        assert_eq!(group.get::<i64>(0), Some(42));
        assert_eq!(group.get::<i64>(1), None);
        assert!(group.try_get::<String>(0).is_err());
        assert_eq!(group.try_get::<i64>(1).unwrap(), None);
    }

    fn connection_options_for_system_info_test(
        service_override: CallbackBasedGrpcService,
    ) -> ConnectionOptions {
        ConnectionOptions::new(Url::parse("http://localhost:7233").unwrap())
            .service_override(service_override)
            .dns_load_balancing(None)
            .build()
    }

    #[cfg(feature = "experimental")]
    #[rstest::rstest]
    #[case::start("StartWorkflowExecution")]
    #[case::signal_with_start("SignalWithStartWorkflowExecution")]
    #[tokio::test]
    async fn nexus_start_claims_the_request_id_for_starts_and_signals(#[case] first_rpc: &str) {
        let requests = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let mut options = connection_options_for_system_info_test(CallbackBasedGrpcService {
            callback: Arc::new({
                let requests = requests.clone();
                move |request| {
                    let (request_id, proto) = match request.rpc.as_str() {
                        "StartWorkflowExecution" => (
                            StartWorkflowExecutionRequest::decode(request.proto)
                                .unwrap()
                                .request_id,
                            StartWorkflowExecutionResponse {
                                run_id: "run".to_owned(),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        ),
                        "SignalWithStartWorkflowExecution" => (
                            SignalWithStartWorkflowExecutionRequest::decode(request.proto)
                                .unwrap()
                                .request_id,
                            SignalWithStartWorkflowExecutionResponse {
                                run_id: "run".to_owned(),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                        ),
                        "SignalWorkflowExecution" => (
                            SignalWorkflowExecutionRequest::decode(request.proto)
                                .unwrap()
                                .request_id,
                            SignalWorkflowExecutionResponse::default().encode_to_vec(),
                        ),
                        rpc => panic!("unexpected RPC: {rpc}"),
                    };
                    requests.lock().push((request.rpc, request_id));
                    Box::pin(async move {
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }
            }),
        });
        options.skip_get_system_info = true;
        let client = Client::new(
            Connection::connect(options).await.unwrap(),
            ClientOptions::new("test").build(),
        )
        .unwrap();

        __internal::scope_nexus_links(
            client,
            "nexus-request".to_owned(),
            Default::default(),
            Vec::new(),
            Arc::default(),
            |client| async move {
                let start = |options| {
                    client.start_workflow(
                        UntypedWorkflow::new("workflow"),
                        RawValue::empty(),
                        options,
                    )
                };
                let signal_with_start = |options| {
                    client.signal_with_start_workflow(
                        UntypedWorkflow::new("workflow"),
                        RawValue::empty(),
                        UntypedSignal::new("signal"),
                        RawValue::empty(),
                        options,
                    )
                };
                let opts = || WorkflowStartOptions::new("queue", "workflow-id").build();
                if first_rpc == "StartWorkflowExecution" {
                    start(opts()).await.unwrap();
                } else {
                    signal_with_start(opts()).await.unwrap();
                }
                assert!(matches!(
                    start(opts()).await,
                    Err(WorkflowStartError::NexusRequestIdAlreadyUsed(_))
                ));
                assert!(matches!(
                    signal_with_start(opts()).await,
                    Err(WorkflowStartError::NexusRequestIdAlreadyUsed(_))
                ));
                let handle = client
                    .clone()
                    .get_workflow_handle::<UntypedWorkflow>("workflow-id");
                assert!(matches!(
                    handle
                        .signal(
                            UntypedSignal::new("signal"),
                            RawValue::empty(),
                            Default::default()
                        )
                        .await,
                    Err(WorkflowInteractionError::NexusRequestIdAlreadyUsed(_))
                ));
                handle
                    .signal(
                        UntypedSignal::new("signal"),
                        RawValue::empty(),
                        WorkflowSignalOptions::builder()
                            .request_id("explicit-signal".to_owned())
                            .build(),
                    )
                    .await
                    .unwrap();
            },
        )
        .await;
        assert_eq!(
            requests
                .lock()
                .iter()
                .map(|(rpc, id)| (rpc.as_str(), id.as_str()))
                .collect::<Vec<_>>(),
            [
                (first_rpc, "nexus-request"),
                ("SignalWorkflowExecution", "explicit-signal"),
            ]
        );
    }

    #[test]
    fn applies_headers() {
        // Initial header set
        let headers = Arc::new(RwLock::new(ClientHeaders {
            user_headers: HashMap::new(),
            user_binary_headers: HashMap::new(),
            api_key: Some("my-api-key".to_owned()),
        }));
        headers.clone().write().user_headers.insert(
            "my-meta-key".parse().unwrap(),
            "my-meta-val".parse().unwrap(),
        );
        headers.clone().write().user_binary_headers.insert(
            "my-bin-meta-key-bin".parse().unwrap(),
            vec![1, 2, 3].try_into().unwrap(),
        );
        let mut interceptor = ServiceCallInterceptor {
            client_name: "cute-kitty".to_string(),
            client_version: "0.1.0".to_string(),
            headers: headers.clone(),
        };

        // Confirm on metadata
        let req = interceptor.call(tonic::Request::new(())).unwrap();
        assert_eq!(req.metadata().get("my-meta-key").unwrap(), "my-meta-val");
        assert_eq!(
            req.metadata().get("authorization").unwrap(),
            "Bearer my-api-key"
        );
        assert_eq!(
            req.metadata().get_bin("my-bin-meta-key-bin").unwrap(),
            vec![1, 2, 3].as_slice()
        );

        // Overwrite at request time
        let mut req = tonic::Request::new(());
        req.metadata_mut()
            .insert("my-meta-key", "my-meta-val2".parse().unwrap());
        req.metadata_mut()
            .insert("authorization", "my-api-key2".parse().unwrap());
        req.metadata_mut()
            .insert_bin("my-bin-meta-key-bin", vec![4, 5, 6].try_into().unwrap());
        let req = interceptor.call(req).unwrap();
        assert_eq!(req.metadata().get("my-meta-key").unwrap(), "my-meta-val2");
        assert_eq!(req.metadata().get("authorization").unwrap(), "my-api-key2");
        assert_eq!(
            req.metadata().get_bin("my-bin-meta-key-bin").unwrap(),
            vec![4, 5, 6].as_slice()
        );

        // Overwrite auth on header
        headers.clone().write().user_headers.insert(
            "authorization".parse().unwrap(),
            "my-api-key3".parse().unwrap(),
        );
        let req = interceptor.call(tonic::Request::new(())).unwrap();
        assert_eq!(req.metadata().get("my-meta-key").unwrap(), "my-meta-val");
        assert_eq!(req.metadata().get("authorization").unwrap(), "my-api-key3");

        // Remove headers and auth and confirm gone
        headers.clone().write().user_headers.clear();
        headers.clone().write().user_binary_headers.clear();
        headers.clone().write().api_key.take();
        let req = interceptor.call(tonic::Request::new(())).unwrap();
        assert!(!req.metadata().contains_key("my-meta-key"));
        assert!(!req.metadata().contains_key("authorization"));
        assert!(!req.metadata().contains_key("my-bin-meta-key-bin"));

        // Timeout header not overriden
        let mut req = tonic::Request::new(());
        req.metadata_mut()
            .insert("grpc-timeout", "1S".parse().unwrap());
        let req = interceptor.call(req).unwrap();
        assert_eq!(
            req.metadata().get("grpc-timeout").unwrap(),
            "1S".parse::<MetadataValue<Ascii>>().unwrap()
        );
    }

    #[test]
    fn invalid_ascii_header_key() {
        let invalid_headers = {
            let mut h = HashMap::new();
            h.insert("x-binary-key-bin".to_owned(), "value".to_owned());
            h
        };

        let result = parse_ascii_headers(invalid_headers);
        assert!(result.is_err());
        assert_eq!(
            result.err().unwrap().to_string(),
            "Invalid ASCII header key 'x-binary-key-bin': invalid gRPC metadata key name"
        );
    }

    #[test]
    fn invalid_ascii_header_value() {
        let invalid_headers = {
            let mut h = HashMap::new();
            // Nul bytes are valid UTF-8, but not valid ascii gRPC headers:
            h.insert("x-ascii-key".to_owned(), "\x00value".to_owned());
            h
        };

        let result = parse_ascii_headers(invalid_headers);
        assert!(result.is_err());
        assert_eq!(
            result.err().unwrap().to_string(),
            "Invalid ASCII header value for key 'x-ascii-key': failed to parse metadata value"
        );
    }

    #[test]
    fn invalid_binary_header_key() {
        let invalid_headers = {
            let mut h = HashMap::new();
            h.insert("x-ascii-key".to_owned(), vec![1, 2, 3]);
            h
        };

        let result = parse_binary_headers(invalid_headers);
        assert!(result.is_err());
        assert_eq!(
            result.err().unwrap().to_string(),
            "Invalid binary header key 'x-ascii-key': invalid gRPC metadata key name"
        );
    }

    #[test]
    fn keep_alive_defaults() {
        let opts = ConnectionOptions::new(Url::parse("https://smolkitty").unwrap())
            .identity("enchicat".to_string())
            .client_name("cute-kitty".to_string())
            .client_version("0.1.0".to_string())
            .build();
        assert_eq!(
            opts.keep_alive.clone().unwrap().interval,
            ClientKeepAliveOptions::default().interval
        );
        assert_eq!(
            opts.keep_alive.clone().unwrap().timeout,
            ClientKeepAliveOptions::default().timeout
        );

        // Can be explicitly set to None
        let opts = ConnectionOptions::new(Url::parse("https://smolkitty").unwrap())
            .identity("enchicat".to_string())
            .client_name("cute-kitty".to_string())
            .client_version("0.1.0".to_string())
            .keep_alive(None)
            .build();
        dbg!(&opts.keep_alive);
        assert!(opts.keep_alive.is_none());
    }

    #[rstest::rstest]
    #[case(
        "unknown method GetSystemInfo for service temporal.api.workflowservice.v1.WorkflowService"
    )]
    #[case("Method temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo is unimplemented")]
    #[case(
        "The server does not implement the method /temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
    )]
    #[tokio::test]
    async fn get_system_info_missing_method_falls_back_to_empty_capabilities(
        #[case] message: &'static str,
    ) {
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();
        let service_override = CallbackBasedGrpcService {
            callback: Arc::new(move |req| {
                let attempts = attempts_clone.clone();
                Box::pin(async move {
                    assert_eq!(req.rpc, "GetSystemInfo");
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(Status::unimplemented(message))
                })
            }),
        };

        let connection =
            Connection::connect(connection_options_for_system_info_test(service_override))
                .await
                .unwrap();

        assert!(connection.capabilities().is_none());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[cfg(feature = "experimental")]
    mod payload_cache {
        use super::*;
        use futures_util::future::BoxFuture;
        use temporalio_common::{
            data_converters::{
                ExternalStorage, InMemoryPayloadCache, PayloadCache, StorageDriver,
                StorageDriverClaim, StorageDriverError, StorageDriverRetrieveContext,
                StorageDriverStoreContext,
            },
            protos::temporal::api::common::v1::Payload,
        };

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
            ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>>
            {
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

        async fn connection() -> Connection {
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(|_| Box::pin(async { Err(Status::unimplemented("")) })),
            };
            let options = ConnectionOptions::new(Url::parse("http://localhost:7233").unwrap())
                .skip_get_system_info(true)
                .service_override(service_override)
                .dns_load_balancing(None)
                .build();
            Connection::connect(options).await.unwrap()
        }

        fn options_with_storage() -> ClientOptionsBuilder<client_options_builder::SetDataConverter>
        {
            ClientOptions::new("ns").data_converter(
                DataConverter::default()
                    .with_external_storage(ExternalStorage::new(Arc::new(UnusedDriver)).unwrap()),
            )
        }

        #[tokio::test]
        async fn the_client_uses_the_cache_set_on_its_options() {
            let cache: Arc<dyn PayloadCache> = Arc::new(InMemoryPayloadCache::default());
            let options = options_with_storage()
                .payload_cache(Some(Arc::clone(&cache)))
                .build();

            let client = Client::new(connection().await, options).unwrap();

            let bound = client.data_converter().payload_cache().unwrap();
            assert!(Arc::ptr_eq(&bound.cache, &cache));
            assert_eq!(bound.namespace, "ns");
        }

        #[tokio::test]
        async fn caching_is_off_unless_a_cache_is_set() {
            let client = Client::new(connection().await, options_with_storage().build()).unwrap();

            assert!(client.data_converter().payload_cache().is_none());
        }

        #[tokio::test]
        async fn a_client_built_from_another_clients_options_rebinds_the_cache() {
            let cache: Arc<dyn PayloadCache> = Arc::new(InMemoryPayloadCache::default());
            let first = Client::new(
                connection().await,
                options_with_storage()
                    .payload_cache(Some(Arc::clone(&cache)))
                    .build(),
            )
            .unwrap();
            let mut options = first.options().clone();
            options.payload_cache = None;

            let second = Client::new(connection().await, options).unwrap();

            assert!(second.data_converter().payload_cache().is_none());
        }
    }

    #[tokio::test]
    async fn get_system_info_non_missing_unimplemented_fails_connect() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_clone = attempts.clone();
        let service_override = CallbackBasedGrpcService {
            callback: Arc::new(move |req| {
                let attempts = attempts_clone.clone();
                Box::pin(async move {
                    assert_eq!(req.rpc, "GetSystemInfo");
                    attempts.fetch_add(1, Ordering::SeqCst);
                    Err(Status::unimplemented("backend temporarily unimplemented"))
                })
            }),
        };

        let err =
            match Connection::connect(connection_options_for_system_info_test(service_override))
                .await
            {
                Ok(_) => panic!("connection should fail"),
                Err(err) => err,
            };

        assert!(matches!(
            err,
            ClientConnectError::SystemInfoCallError(status)
                if status.code() == Code::Unimplemented
                    && status.message() == "backend temporarily unimplemented"
        ));
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn connect_timeout_bounds_connection_attempt() {
        let url = Url::parse("http://10.255.255.1:7233").unwrap();
        let opts = ConnectionOptions::new(url)
            .connect_timeout(Duration::from_millis(500))
            .build();
        let start = Instant::now();
        let result = Connection::connect(opts).await;
        assert!(result.is_err(), "connection should fail");
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    mod tls_custom_verifier_tests {
        use super::*;
        use tokio_rustls::rustls::{
            DigitallySignedStruct, Error as RustlsError, SignatureScheme,
            client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
            pki_types::{CertificateDer, ServerName, UnixTime},
        };

        /// A minimal mock verifier for testing. In production, users would
        /// implement real certificate pinning or custom validation here.
        #[derive(Debug)]
        struct MockVerifier;

        impl ServerCertVerifier for MockVerifier {
            fn verify_server_cert(
                &self,
                _end_entity: &CertificateDer<'_>,
                _intermediates: &[CertificateDer<'_>],
                _server_name: &ServerName<'_>,
                _ocsp_response: &[u8],
                _now: UnixTime,
            ) -> Result<ServerCertVerified, RustlsError> {
                Ok(ServerCertVerified::assertion())
            }

            fn verify_tls12_signature(
                &self,
                _message: &[u8],
                _cert: &CertificateDer<'_>,
                _dss: &DigitallySignedStruct,
            ) -> Result<HandshakeSignatureValid, RustlsError> {
                Ok(HandshakeSignatureValid::assertion())
            }

            fn verify_tls13_signature(
                &self,
                _message: &[u8],
                _cert: &CertificateDer<'_>,
                _dss: &DigitallySignedStruct,
            ) -> Result<HandshakeSignatureValid, RustlsError> {
                Ok(HandshakeSignatureValid::assertion())
            }

            fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
                vec![
                    SignatureScheme::ECDSA_NISTP256_SHA256,
                    SignatureScheme::RSA_PSS_SHA256,
                ]
            }
        }

        #[tokio::test]
        async fn add_tls_to_channel_with_custom_verifier() {
            let tls_opts = TlsOptions::builder()
                .server_cert_verifier(Arc::new(MockVerifier))
                .domain("test.temporal.io".to_string())
                .build();
            let endpoint = tonic::transport::Channel::from_static("https://test.temporal.io:7233");
            let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
            assert!(
                matches!(&result, Ok(TlsConfigResult::Standard(_))),
                "add_tls_to_channel should succeed with a custom verifier: {:?}",
                result.err()
            );
        }

        #[tokio::test]
        async fn add_tls_to_channel_with_verifier_and_ca_cert_fails() {
            // When both server_cert_verifier and server_root_ca_cert are set,
            // add_tls_to_channel should fail with InvalidConfig.
            let tls_opts = TlsOptions::builder()
                .server_root_ca_cert(b"some-ca-cert-bytes".to_vec())
                .server_cert_verifier(Arc::new(MockVerifier))
                .domain("test.temporal.io".to_string())
                .build();
            let endpoint = tonic::transport::Channel::from_static("https://test.temporal.io:7233");
            let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
            assert!(
                matches!(result, Err(ClientConnectError::InvalidConfig(_))),
                "add_tls_to_channel should fail with InvalidConfig when both CA cert and verifier are set: {:?}",
                result
            );
        }

        #[tokio::test]
        async fn add_tls_to_channel_without_verifier_still_works() {
            // Regression test: the original PEM path must still work.
            let tls_opts = TlsOptions::builder()
                .domain("test.temporal.io".to_string())
                .build();
            let endpoint = tonic::transport::Channel::from_static("https://test.temporal.io:7233");
            let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
            assert!(
                matches!(&result, Ok(TlsConfigResult::Standard(_))),
                "add_tls_to_channel should succeed without a verifier (native roots): {:?}",
                result.err()
            );
        }

        // --- Dynamic client cert resolver tests ---

        #[cfg(feature = "dynamic-tls")]
        mod dynamic_cert_tests {
            use super::*;

            /// A mock `ResolvesClientCert` that always returns None (no client cert).
            /// Used to test the plumbing without requiring real certificates.
            #[derive(Debug)]
            struct MockClientCertResolver;

            impl tokio_rustls::rustls::client::ResolvesClientCert for MockClientCertResolver {
                fn resolve(
                    &self,
                    _acceptable_issuers: &[&[u8]],
                    _sigschemes: &[tokio_rustls::rustls::SignatureScheme],
                ) -> Option<Arc<tokio_rustls::rustls::sign::CertifiedKey>> {
                    None // No client cert available — server may reject, but plumbing works
                }

                fn has_certs(&self) -> bool {
                    false
                }
            }

            #[tokio::test]
            async fn add_tls_with_client_cert_resolver_returns_custom_connector() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_cert_resolver: Some(resolver),
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let endpoint =
                    tonic::transport::Channel::from_static("https://test.temporal.io:7233");
                let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
                match result {
                    Ok(TlsConfigResult::CustomConnector {
                        domain,
                        rustls_config,
                        ..
                    }) => {
                        assert_eq!(domain, "test.temporal.io");
                        // Verify ALPN is set to h2
                        assert_eq!(rustls_config.alpn_protocols, vec![b"h2".to_vec()]);
                    }
                    other => panic!(
                        "Expected TlsConfigResult::CustomConnector, got {:?}",
                        other.err()
                    ),
                }
            }

            #[tokio::test]
            async fn add_tls_with_client_cert_resolver_inherits_domain_from_endpoint() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_cert_resolver: Some(resolver),
                    // No explicit domain — should be derived from the endpoint URI
                    ..Default::default()
                };
                let endpoint =
                    tonic::transport::Channel::from_static("https://my-server.example.com:7233");
                let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
                match result {
                    Ok(TlsConfigResult::CustomConnector { domain, .. }) => {
                        assert_eq!(domain, "my-server.example.com");
                    }
                    other => panic!(
                        "Expected TlsConfigResult::CustomConnector, got {:?}",
                        other.err()
                    ),
                }
            }

            #[tokio::test]
            async fn add_tls_with_resolver_and_custom_verifier() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_cert_resolver: Some(resolver),
                    server_cert_verifier: Some(Arc::new(MockVerifier)),
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let endpoint =
                    tonic::transport::Channel::from_static("https://test.temporal.io:7233");
                let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
                assert!(
                    matches!(&result, Ok(TlsConfigResult::CustomConnector { .. })),
                    "Should succeed when combining cert resolver with custom server verifier: {:?}",
                    result.err()
                );
            }

            #[tokio::test]
            async fn add_tls_with_resolver_and_custom_ca_cert() {
                // Use a valid PEM-formatted CA certificate
                let ca_pem = include_bytes!("../tests/testdata/ca.pem");
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_cert_resolver: Some(resolver),
                    server_root_ca_cert: Some(ca_pem.to_vec()),
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let endpoint =
                    tonic::transport::Channel::from_static("https://test.temporal.io:7233");
                let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
                assert!(
                    matches!(&result, Ok(TlsConfigResult::CustomConnector { .. })),
                    "Should succeed when combining cert resolver with custom CA cert: {:?}",
                    result.err()
                );
            }

            #[tokio::test]
            async fn add_tls_both_static_and_dynamic_client_cert_fails() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_tls_options: Some(ClientTlsOptions {
                        client_cert: b"some-cert".to_vec(),
                        client_private_key: b"some-key".to_vec(),
                    }),
                    client_cert_resolver: Some(resolver),
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let endpoint =
                    tonic::transport::Channel::from_static("https://test.temporal.io:7233");
                let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
                assert!(
                    matches!(result, Err(ClientConnectError::InvalidConfig(msg)) if msg.contains("client_tls_options") && msg.contains("client_cert_resolver")),
                    "Should fail with InvalidConfig when both static and dynamic client certs are set"
                );
            }

            #[tokio::test]
            async fn add_tls_no_options_returns_standard_passthrough() {
                let endpoint = tonic::transport::Channel::from_static("http://localhost:7233");
                let result = add_tls_to_channel(None, endpoint).await;
                assert!(
                    matches!(&result, Ok(TlsConfigResult::Standard(_))),
                    "Should return Standard when no TLS options are set"
                );
            }

            #[test]
            fn build_custom_rustls_config_with_resolver() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let config = build_custom_rustls_config(&tls_opts, Some(resolver));
                assert!(config.is_ok(), "Should build config: {:?}", config.err());
                let config = config.unwrap();
                assert_eq!(config.alpn_protocols, vec![b"h2".to_vec()]);
            }

            #[test]
            fn build_custom_rustls_config_without_resolver() {
                let tls_opts = TlsOptions {
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let config = build_custom_rustls_config(&tls_opts, None);
                assert!(config.is_ok(), "Should build config: {:?}", config.err());
            }

            #[test]
            fn build_custom_rustls_config_with_custom_verifier_and_resolver() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    server_cert_verifier: Some(Arc::new(MockVerifier)),
                    domain: Some("test.temporal.io".to_string()),
                    ..Default::default()
                };
                let config = build_custom_rustls_config(&tls_opts, Some(resolver));
                assert!(
                    config.is_ok(),
                    "Should build config with custom verifier + resolver: {:?}",
                    config.err()
                );
            }

            #[test]
            fn tls_options_debug_shows_custom_for_resolver() {
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_cert_resolver: Some(resolver),
                    ..Default::default()
                };
                let debug_str = format!("{:?}", tls_opts);
                assert!(
                    debug_str.contains("\"<custom>\""),
                    "Debug should show <custom> for client_cert_resolver: {debug_str}"
                );
                assert!(
                    debug_str.contains("client_cert_resolver"),
                    "Debug should contain field name: {debug_str}"
                );
            }

            #[test]
            fn tls_options_default_has_no_resolver() {
                let tls_opts = TlsOptions::default();
                assert!(tls_opts.client_cert_resolver.is_none());
                assert!(tls_opts.client_tls_options.is_none());
                assert!(tls_opts.server_cert_verifier.is_none());
            }

            #[tokio::test]
            async fn add_tls_resolver_with_ip_host_uses_ip_as_domain() {
                // When no explicit domain is set, the host from the URI is used for SNI.
                // This verifies the .or_else() fallback works correctly.
                let resolver = Arc::new(MockClientCertResolver);
                let tls_opts = TlsOptions {
                    client_cert_resolver: Some(resolver),
                    // No domain set — should fall back to URI host
                    ..Default::default()
                };
                let endpoint = tonic::transport::Channel::from_static("https://192.168.1.100:7233");
                let result = add_tls_to_channel(Some(&tls_opts), endpoint).await;
                match result {
                    Ok(TlsConfigResult::CustomConnector { domain, .. }) => {
                        assert_eq!(domain, "192.168.1.100");
                    }
                    other => panic!(
                        "Expected CustomConnector with IP domain, got {:?}",
                        other.err()
                    ),
                }
            }
        }
    }

    mod start_workflow_interceptor_tests {
        use super::*;
        use crate::{request_extensions::RetryConfigForCall, test_helpers::XorCodec};
        use parking_lot::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use temporalio_common::{
            MemoValues, SignalDefinition, WorkerDeploymentVersion,
            data_converters::{
                DefaultFailureConverter, PayloadCodec, PayloadConversionError, PayloadConverter,
                SerializationContext, SerializationContextData, TemporalDeserializable,
                TemporalSerializable,
            },
            protos::temporal::api::{
                common::v1::{Link, Memo as ProtoMemo, Payload, Priority as ProtoPriority},
                workflow::v1::VersioningOverride as ProtoVersioningOverride,
            },
        };
        use temporalio_macros::{workflow, workflow_methods};
        use temporalio_workflow::{SyncWorkflowContext, WorkflowContext, WorkflowResult};
        use tonic::{Request, Response};

        #[workflow]
        #[derive(Default)]
        struct TestWorkflow;

        #[workflow_methods]
        impl TestWorkflow {
            #[run]
            async fn run(
                _ctx: &mut WorkflowContext<Self>,
                _input: Vec<String>,
            ) -> WorkflowResult<()> {
                Ok(())
            }

            #[signal]
            fn test_signal(&mut self, _ctx: &mut SyncWorkflowContext<Self>, _input: Vec<String>) {}
        }

        #[derive(Default)]
        struct RecordedStart {
            calls: usize,
            workflow_type: String,
            memo: Option<ProtoMemo>,
            user_metadata: Option<UserMetadata>,
            payloads: Vec<Payload>,
            signal_name: String,
            signal_payloads: Vec<Payload>,
            identity: String,
            links: Vec<Link>,
            priority: Option<ProtoPriority>,
            versioning_override: Option<ProtoVersioningOverride>,
            ascii_metadata: Option<String>,
            binary_metadata: Option<Vec<u8>>,
            grpc_timeout: Option<String>,
            retry_options: Option<RetryOptions>,
        }

        struct CountingCodec {
            encode_calls: Arc<AtomicUsize>,
        }

        impl PayloadCodec for CountingCodec {
            fn encode(
                &self,
                _context: &SerializationContextData,
                payloads: Vec<Payload>,
            ) -> futures_util::future::BoxFuture<
                'static,
                Result<Vec<Payload>, PayloadConversionError>,
            > {
                self.encode_calls.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move { Ok(payloads) })
            }

            fn decode(
                &self,
                _context: &SerializationContextData,
                payloads: Vec<Payload>,
            ) -> futures_util::future::BoxFuture<
                'static,
                Result<Vec<Payload>, PayloadConversionError>,
            > {
                Box::pin(async move { Ok(payloads) })
            }
        }

        #[derive(Clone)]
        struct MockStartWorkflowClient {
            recorded: Arc<Mutex<RecordedStart>>,
            data_converter: DataConverter,
        }

        impl NamespacedClient for MockStartWorkflowClient {
            fn namespace(&self) -> String {
                "test-namespace".to_owned()
            }

            fn identity(&self) -> String {
                "test-identity".to_owned()
            }

            fn data_converter(&self) -> &DataConverter {
                &self.data_converter
            }
        }

        impl WorkflowService for MockStartWorkflowClient {
            fn start_workflow_execution(
                &mut self,
                request: Request<StartWorkflowExecutionRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<StartWorkflowExecutionResponse>, tonic::Status>,
            > {
                let ascii_metadata = request
                    .metadata()
                    .get("call-meta")
                    .map(|value| value.to_str().unwrap().to_owned());
                let binary_metadata = request
                    .metadata()
                    .get_bin("call-meta-bin")
                    .map(|value| value.to_bytes().unwrap().to_vec());
                let grpc_timeout = request
                    .metadata()
                    .get("grpc-timeout")
                    .map(|value| value.to_str().unwrap().to_owned());
                let retry_options = request
                    .extensions()
                    .get::<RetryConfigForCall>()
                    .map(|config| config.0.clone());
                let request = request.into_inner();
                let mut recorded = self.recorded.lock();
                recorded.calls += 1;
                recorded.workflow_type = request.workflow_type.unwrap().name;
                recorded.memo = request.memo;
                recorded.user_metadata = request.user_metadata;
                recorded.payloads = request.input.unwrap_or_default().payloads;
                recorded.identity = request.identity;
                recorded.links = request.links;
                recorded.priority = request.priority;
                recorded.versioning_override = request.versioning_override;
                recorded.ascii_metadata = ascii_metadata;
                recorded.binary_metadata = binary_metadata;
                recorded.grpc_timeout = grpc_timeout;
                recorded.retry_options = retry_options;

                Box::pin(async {
                    Ok(Response::new(StartWorkflowExecutionResponse {
                        run_id: "server-run-id".to_owned(),
                        ..Default::default()
                    }))
                })
            }

            fn signal_with_start_workflow_execution(
                &mut self,
                request: Request<SignalWithStartWorkflowExecutionRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<SignalWithStartWorkflowExecutionResponse>, tonic::Status>,
            > {
                let ascii_metadata = request
                    .metadata()
                    .get("call-meta")
                    .map(|value| value.to_str().unwrap().to_owned());
                let binary_metadata = request
                    .metadata()
                    .get_bin("call-meta-bin")
                    .map(|value| value.to_bytes().unwrap().to_vec());
                let grpc_timeout = request
                    .metadata()
                    .get("grpc-timeout")
                    .map(|value| value.to_str().unwrap().to_owned());
                let retry_options = request
                    .extensions()
                    .get::<RetryConfigForCall>()
                    .map(|config| config.0.clone());
                let request = request.into_inner();
                let mut recorded = self.recorded.lock();
                recorded.calls += 1;
                recorded.workflow_type = request.workflow_type.unwrap().name;
                recorded.memo = request.memo;
                recorded.user_metadata = request.user_metadata;
                recorded.payloads = request.input.unwrap_or_default().payloads;
                recorded.signal_name = request.signal_name;
                recorded.signal_payloads = request.signal_input.unwrap_or_default().payloads;
                recorded.identity = request.identity;
                recorded.links = request.links;
                recorded.priority = request.priority;
                recorded.versioning_override = request.versioning_override;
                recorded.ascii_metadata = ascii_metadata;
                recorded.binary_metadata = binary_metadata;
                recorded.grpc_timeout = grpc_timeout;
                recorded.retry_options = retry_options;

                Box::pin(async {
                    Ok(Response::new(SignalWithStartWorkflowExecutionResponse {
                        run_id: "signal-server-run-id".to_owned(),
                        ..Default::default()
                    }))
                })
            }
        }

        #[derive(Clone)]
        struct InterceptedClient {
            inner: MockStartWorkflowClient,
            interceptors: Vec<Arc<dyn ClientInterceptor>>,
        }

        impl NamespacedClient for InterceptedClient {
            fn namespace(&self) -> String {
                self.inner.namespace()
            }

            fn identity(&self) -> String {
                self.inner.identity()
            }

            fn data_converter(&self) -> &DataConverter {
                self.inner.data_converter()
            }

            fn client_interceptors(&self) -> &[Arc<dyn ClientInterceptor>] {
                &self.interceptors
            }
        }

        impl WorkflowService for InterceptedClient {
            fn start_workflow_execution(
                &mut self,
                request: Request<StartWorkflowExecutionRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<StartWorkflowExecutionResponse>, tonic::Status>,
            > {
                self.inner.start_workflow_execution(request)
            }

            fn signal_with_start_workflow_execution(
                &mut self,
                request: Request<SignalWithStartWorkflowExecutionRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<SignalWithStartWorkflowExecutionResponse>, tonic::Status>,
            > {
                self.inner.signal_with_start_workflow_execution(request)
            }
        }

        struct OrderedInterceptor {
            name: &'static str,
            events: Arc<Mutex<Vec<String>>>,
            encode_calls: Arc<AtomicUsize>,
        }

        impl ClientInterceptor for OrderedInterceptor {
            fn start_workflow<'a>(
                &'a self,
                mut input: StartWorkflowInput,
                next: Next<
                    'a,
                    StartWorkflowInput,
                    BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>>,
                >,
            ) -> BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>> {
                Box::pin(async move {
                    assert_eq!(self.encode_calls.load(Ordering::SeqCst), 0);
                    self.events.lock().push(format!("{}-pre", self.name));
                    tokio::task::yield_now().await;
                    if self.name == "outer" {
                        input
                            .args_mut::<Vec<String>>()
                            .unwrap()
                            .push("mutated".to_owned());
                    } else {
                        assert_eq!(
                            input.args_ref::<Vec<String>>().unwrap(),
                            &["initial".to_owned(), "mutated".to_owned()]
                        );
                        input.replace_args("replacement".to_owned());
                        input.workflow_type = "replacement-workflow".to_owned();
                    }
                    let result = next.run(input).await;
                    tokio::task::yield_now().await;
                    self.events.lock().push(format!("{}-post", self.name));
                    result
                })
            }
        }

        struct ShortCircuitInterceptor;

        impl ClientInterceptor for ShortCircuitInterceptor {
            fn start_workflow<'a>(
                &'a self,
                input: StartWorkflowInput,
                _next: Next<
                    'a,
                    StartWorkflowInput,
                    BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>>,
                >,
            ) -> BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>> {
                assert_eq!(
                    input.args_ref::<Vec<String>>().unwrap(),
                    &["initial".to_owned()]
                );
                Box::pin(async {
                    Ok(StartWorkflowOutput::new(
                        "short-circuit-workflow-id",
                        "short-circuit-run-id",
                    ))
                })
            }
        }

        struct CountingInput {
            conversion_calls: Arc<AtomicUsize>,
        }

        impl TemporalSerializable for CountingInput {
            fn to_payloads(
                &self,
                _context: &SerializationContext<'_>,
            ) -> Result<Vec<Payload>, PayloadConversionError> {
                self.conversion_calls.fetch_add(1, Ordering::SeqCst);
                Ok(vec![Payload::default()])
            }
        }

        struct ConversionTimingInterceptor {
            conversion_calls: Arc<AtomicUsize>,
        }

        impl ClientInterceptor for ConversionTimingInterceptor {
            fn start_workflow<'a>(
                &'a self,
                mut input: StartWorkflowInput,
                next: Next<
                    'a,
                    StartWorkflowInput,
                    BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>>,
                >,
            ) -> BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>> {
                input.replace_args(CountingInput {
                    conversion_calls: self.conversion_calls.clone(),
                });
                let future = next.run(input);
                assert_eq!(self.conversion_calls.load(Ordering::SeqCst), 0);
                future
            }
        }

        struct ReplacingSignalWithStartInterceptor;

        impl ClientInterceptor for ReplacingSignalWithStartInterceptor {
            fn signal_with_start_workflow<'a>(
                &'a self,
                mut input: SignalWithStartWorkflowInput,
                next: Next<
                    'a,
                    SignalWithStartWorkflowInput,
                    BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>>,
                >,
            ) -> BoxFuture<'a, Result<StartWorkflowOutput, WorkflowStartError>> {
                assert_eq!(
                    input.workflow_args_ref::<Vec<String>>().unwrap(),
                    &["workflow".to_owned()]
                );
                assert_eq!(
                    input.signal_args_ref::<Vec<String>>().unwrap(),
                    &["signal".to_owned()]
                );
                input.replace_workflow_args(vec!["replaced-workflow".to_owned()]);
                input.replace_signal_args(vec!["replaced-signal".to_owned()]);
                next.run(input)
            }
        }

        struct FailingSignal;

        impl SignalDefinition for FailingSignal {
            type Workflow = test_workflow::Run;
            type Input = FailingSignalInput;

            fn name(&self) -> &str {
                "failing-signal"
            }
        }

        struct FailingSignalInput;

        impl TemporalDeserializable for FailingSignalInput {}

        impl TemporalSerializable for FailingSignalInput {
            fn to_payloads(
                &self,
                _context: &SerializationContext<'_>,
            ) -> Result<Vec<Payload>, PayloadConversionError> {
                Err(PayloadConversionError::WrongEncoding)
            }
        }

        fn mock_client(
            interceptors: Vec<Arc<dyn ClientInterceptor>>,
            encode_calls: Arc<AtomicUsize>,
        ) -> (InterceptedClient, Arc<Mutex<RecordedStart>>) {
            let recorded = Arc::new(Mutex::new(RecordedStart::default()));
            let data_converter = DataConverter::new(
                PayloadConverter::default(),
                DefaultFailureConverter::default(),
                CountingCodec {
                    encode_calls: encode_calls.clone(),
                },
            );
            (
                InterceptedClient {
                    inner: MockStartWorkflowClient {
                        recorded: recorded.clone(),
                        data_converter,
                    },
                    interceptors,
                },
                recorded,
            )
        }

        /// A mock client whose data converter uses `codec`, for asserting on what reaches the
        /// wire.
        fn mock_client_with_codec(
            codec: impl PayloadCodec + Send + Sync + 'static,
        ) -> (MockStartWorkflowClient, Arc<Mutex<RecordedStart>>) {
            let recorded = Arc::new(Mutex::new(RecordedStart::default()));
            let data_converter = DataConverter::new(
                PayloadConverter::default(),
                DefaultFailureConverter::default(),
                codec,
            );
            (
                MockStartWorkflowClient {
                    recorded: recorded.clone(),
                    data_converter,
                },
                recorded,
            )
        }

        /// Decode a sent memo the same way `describe`/`list` do, and read it back.
        async fn read_back(sent: ProtoMemo) -> Memo {
            let mut sent = sent;
            decode_payloads(
                &mut sent,
                &XorCodec,
                &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
            )
            .await
            .unwrap();
            Memo::from_raw(
                Some(sent),
                PayloadConverter::default(),
                SerializationContextData::Workflow(WorkflowSerializationContext::new()),
            )
        }

        #[rstest::rstest]
        #[case::unset(None)]
        #[case::pinned(Some(VersioningOverride::Pinned(
            WorkerDeploymentVersion::builder().deployment_name("deployment").build_id("build").build()
        )))]
        #[case::auto_upgrade(Some(VersioningOverride::AutoUpgrade))]
        #[case::one_time(Some(VersioningOverride::OneTime(
            WorkerDeploymentVersion::builder().deployment_name("deployment").build_id("build").build()
        )))]
        #[tokio::test]
        async fn start_workflow_sends_versioning_override(
            #[case] versioning_override: Option<VersioningOverride>,
            #[values(false, true)] signal_with_start: bool,
        ) {
            let (client, recorded) = mock_client_with_codec(XorCodec);
            let options = WorkflowStartOptions::new("task-queue", "workflow-id")
                .maybe_versioning_override(versioning_override.clone())
                .build();
            if signal_with_start {
                client
                    .signal_with_start_workflow(
                        TestWorkflow::run,
                        vec!["initial".to_owned()],
                        TestWorkflow::test_signal,
                        vec!["signal".to_owned()],
                        options,
                    )
                    .await
                    .unwrap();
            } else {
                client
                    .start_workflow(TestWorkflow::run, vec!["initial".to_owned()], options)
                    .await
                    .unwrap();
            }
            let recorded = recorded.lock();
            assert_eq!(recorded.calls, 1);
            assert_eq!(
                recorded.versioning_override,
                versioning_override.map(Into::into)
            );
        }

        #[tokio::test]
        async fn start_workflow_encodes_memo_with_payload_converter_and_codec() {
            let (client, recorded) = mock_client_with_codec(XorCodec);
            let mut memo = MemoValues::new();
            memo.insert("memo-key", "memo-value".to_owned());

            client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id")
                        .memo(memo)
                        .build(),
                )
                .await
                .unwrap();

            let sent = recorded.lock().memo.clone().expect("memo should be sent");
            assert_eq!(
                read_back(sent).await.get::<String>("memo-key").unwrap(),
                Some("memo-value".to_owned())
            );
        }

        #[rstest::rstest]
        #[tokio::test]
        async fn start_workflow_encodes_user_metadata_with_codec(
            #[values(false, true)] signal_with_start: bool,
        ) {
            let (client, recorded) = mock_client_with_codec(XorCodec);
            let options = WorkflowStartOptions::new("task-queue", "workflow-id")
                .static_summary("workflow summary".to_owned())
                .static_details("workflow details".to_owned())
                .build();
            if signal_with_start {
                client
                    .signal_with_start_workflow(
                        TestWorkflow::run,
                        vec!["initial".to_owned()],
                        TestWorkflow::test_signal,
                        vec!["signal".to_owned()],
                        options,
                    )
                    .await
                    .unwrap();
            } else {
                client
                    .start_workflow(TestWorkflow::run, vec!["initial".to_owned()], options)
                    .await
                    .unwrap();
            }

            let sent = recorded
                .lock()
                .user_metadata
                .clone()
                .expect("user metadata should be sent");
            let converter = client.data_converter();
            let context = SerializationContextData::Workflow(WorkflowSerializationContext::new());
            assert_eq!(
                converter
                    .from_payload::<String>(&context, sent.summary.unwrap())
                    .await
                    .unwrap(),
                "workflow summary"
            );
            assert_eq!(
                converter
                    .from_payload::<String>(&context, sent.details.unwrap())
                    .await
                    .unwrap(),
                "workflow details"
            );
        }

        #[tokio::test]
        async fn signal_with_start_workflow_encodes_memo() {
            let (client, recorded) = mock_client_with_codec(XorCodec);
            let mut memo = MemoValues::new();
            memo.insert("memo-key", "memo-value".to_owned());

            client
                .signal_with_start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    TestWorkflow::test_signal,
                    vec!["signal".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id")
                        .memo(memo)
                        .build(),
                )
                .await
                .unwrap();

            let sent = recorded.lock().memo.clone().expect("memo should be sent");
            assert_eq!(
                read_back(sent).await.get::<String>("memo-key").unwrap(),
                Some("memo-value".to_owned())
            );
        }

        #[tokio::test]
        async fn start_workflow_without_memo_sends_none() {
            let (client, recorded) = mock_client_with_codec(XorCodec);

            client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id").build(),
                )
                .await
                .unwrap();

            assert_eq!(recorded.lock().memo, None);
        }

        #[tokio::test]
        async fn start_workflow_reports_memo_serialization_errors() {
            #[derive(Debug)]
            struct FailingMemoValue;

            impl TemporalSerializable for FailingMemoValue {
                fn to_payload(
                    &self,
                    _ctx: &SerializationContext<'_>,
                ) -> Result<Payload, PayloadConversionError> {
                    Err(PayloadConversionError::EncodingError(
                        std::io::Error::other("memo serialization failure").into(),
                    ))
                }
            }

            let (client, recorded) = mock_client_with_codec(XorCodec);
            let mut memo = MemoValues::new();
            memo.insert("invalid", FailingMemoValue);

            let err = client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id")
                        .memo(memo)
                        .build(),
                )
                .await
                .map(|_| ())
                .expect_err("memo serialization errors should be surfaced");

            assert!(
                matches!(err, WorkflowStartError::PayloadConversion(_)),
                "expected a payload conversion error, got {err:?}"
            );
            assert!(
                err.to_string().contains("memo serialization failure"),
                "error should surface the underlying cause, got {err}"
            );
            // The request must not have been sent.
            assert_eq!(recorded.lock().calls, 0);
        }

        #[tokio::test]
        async fn interceptors_order_mutate_replace_and_defer_conversion() {
            let events = Arc::new(Mutex::new(Vec::new()));
            let encode_calls = Arc::new(AtomicUsize::new(0));
            let interceptors: Vec<Arc<dyn ClientInterceptor>> = vec![
                Arc::new(OrderedInterceptor {
                    name: "outer",
                    events: events.clone(),
                    encode_calls: encode_calls.clone(),
                }),
                Arc::new(OrderedInterceptor {
                    name: "inner",
                    events: events.clone(),
                    encode_calls: encode_calls.clone(),
                }),
            ];
            let (client, recorded) = mock_client(interceptors, encode_calls.clone());

            let handle = client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id").build(),
                )
                .await
                .unwrap();

            assert_eq!(
                events.lock().as_slice(),
                ["outer-pre", "inner-pre", "inner-post", "outer-post"]
            );
            assert_eq!(encode_calls.load(Ordering::SeqCst), 1);
            assert_eq!(handle.run_id(), Some("server-run-id"));
            let payloads = {
                let recorded = recorded.lock();
                assert_eq!(recorded.calls, 1);
                assert_eq!(recorded.workflow_type, "replacement-workflow");
                recorded.payloads.clone()
            };
            let replacement: String = client
                .data_converter()
                .from_payloads(
                    &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
                    payloads,
                )
                .await
                .unwrap();
            assert_eq!(replacement, "replacement");
        }

        #[tokio::test]
        async fn interceptor_can_short_circuit() {
            let encode_calls = Arc::new(AtomicUsize::new(0));
            let (client, recorded) = mock_client(
                vec![Arc::new(ShortCircuitInterceptor)],
                encode_calls.clone(),
            );
            let handle = client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "ignored-workflow-id").build(),
                )
                .await
                .unwrap();

            assert_eq!(handle.info().workflow_id, "short-circuit-workflow-id");
            assert_eq!(handle.run_id(), Some("short-circuit-run-id"));
            assert_eq!(recorded.lock().calls, 0);
            assert_eq!(encode_calls.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn payload_conversion_waits_for_next_future_poll() {
            let conversion_calls = Arc::new(AtomicUsize::new(0));
            let encode_calls = Arc::new(AtomicUsize::new(0));
            let recorded = Arc::new(Mutex::new(RecordedStart::default()));
            let data_converter = DataConverter::new(
                PayloadConverter::UseWrappers,
                DefaultFailureConverter::default(),
                CountingCodec {
                    encode_calls: encode_calls.clone(),
                },
            );
            let client = InterceptedClient {
                inner: MockStartWorkflowClient {
                    recorded: recorded.clone(),
                    data_converter,
                },
                interceptors: vec![Arc::new(ConversionTimingInterceptor {
                    conversion_calls: conversion_calls.clone(),
                })],
            };

            client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id").build(),
                )
                .await
                .unwrap();

            assert_eq!(conversion_calls.load(Ordering::SeqCst), 1);
            assert_eq!(encode_calls.load(Ordering::SeqCst), 1);
            assert_eq!(recorded.lock().calls, 1);
        }

        #[tokio::test]
        async fn custom_client_defaults_to_empty_chain() {
            let recorded = Arc::new(Mutex::new(RecordedStart::default()));
            let client = MockStartWorkflowClient {
                recorded: recorded.clone(),
                data_converter: DataConverter::default(),
            };
            assert!(client.client_interceptors().is_empty());

            client
                .start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id").build(),
                )
                .await
                .unwrap();
            assert_eq!(recorded.lock().calls, 1);
        }

        #[tokio::test]
        async fn rpc_options_reach_the_request() {
            let (client, recorded) = mock_client(Vec::new(), Arc::new(AtomicUsize::new(0)));
            let mut metadata = RpcMetadata::new();
            metadata.insert("call-meta", "call-value").unwrap();
            metadata
                .insert_binary("call-meta-bin", vec![0, 255])
                .unwrap();
            let rpc_options = RpcOptions::builder()
                .metadata(metadata)
                .timeout(Duration::from_millis(250))
                .retry_options(RetryOptions::no_retries())
                .build();
            let mut options = WorkflowStartOptions::new("task-queue", "workflow-id").build();
            options.rpc_options = rpc_options.clone();

            client
                .start_workflow(TestWorkflow::run, vec!["initial".to_owned()], options)
                .await
                .unwrap();

            {
                let recorded = recorded.lock();
                assert_eq!(recorded.ascii_metadata.as_deref(), Some("call-value"));
                assert_eq!(recorded.binary_metadata.as_deref(), Some(&[0, 255][..]));
                assert_eq!(recorded.grpc_timeout.as_deref(), Some("250000u"));
                assert_eq!(recorded.retry_options, Some(RetryOptions::no_retries()));
            }

            let mut options = WorkflowStartOptions::new("task-queue", "signal-workflow-id").build();
            options.rpc_options = rpc_options;
            let handle = client
                .signal_with_start_workflow(
                    TestWorkflow::run,
                    vec!["initial".to_owned()],
                    TestWorkflow::test_signal,
                    vec!["signal".to_owned()],
                    options,
                )
                .await
                .unwrap();

            let recorded = recorded.lock();
            assert_eq!(recorded.calls, 2);
            assert_eq!(recorded.ascii_metadata.as_deref(), Some("call-value"));
            assert_eq!(recorded.binary_metadata.as_deref(), Some(&[0, 255][..]));
            assert_eq!(recorded.grpc_timeout.as_deref(), Some("250000u"));
            assert_eq!(recorded.retry_options, Some(RetryOptions::no_retries()));
            assert_eq!(recorded.signal_name, "test_signal");
            assert_eq!(recorded.signal_payloads.len(), 1);
            assert_eq!(handle.run_id(), Some("signal-server-run-id"));
        }

        #[tokio::test]
        async fn signal_with_start_interceptor_can_replace_both_argument_sets() {
            let (client, recorded) = mock_client(
                vec![Arc::new(ReplacingSignalWithStartInterceptor)],
                Arc::new(AtomicUsize::new(0)),
            );

            client
                .signal_with_start_workflow(
                    TestWorkflow::run,
                    vec!["workflow".to_owned()],
                    TestWorkflow::test_signal,
                    vec!["signal".to_owned()],
                    WorkflowStartOptions::new("task-queue", "workflow-id").build(),
                )
                .await
                .unwrap();

            let data_converter = DataConverter::default();
            let (workflow_payloads, signal_payloads) = {
                let recorded = recorded.lock();
                (recorded.payloads.clone(), recorded.signal_payloads.clone())
            };
            assert_eq!(
                data_converter
                    .from_payloads::<Vec<String>>(
                        &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
                        workflow_payloads,
                    )
                    .await
                    .unwrap(),
                vec!["replaced-workflow".to_owned()]
            );
            assert_eq!(
                data_converter
                    .from_payloads::<Vec<String>>(
                        &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
                        signal_payloads,
                    )
                    .await
                    .unwrap(),
                vec!["replaced-signal".to_owned()]
            );
        }

        #[tokio::test]
        async fn signal_with_start_payload_conversion_failure_does_not_call_service() {
            let (client, recorded) = mock_client(Vec::new(), Arc::new(AtomicUsize::new(0)));

            let result = client
                .signal_with_start_workflow(
                    TestWorkflow::run,
                    vec!["workflow".to_owned()],
                    FailingSignal,
                    FailingSignalInput,
                    WorkflowStartOptions::new("task-queue", "workflow-id").build(),
                )
                .await;

            assert!(matches!(
                result,
                Err(WorkflowStartError::PayloadConversion(_))
            ));
            assert_eq!(recorded.lock().calls, 0);
        }

        #[test]
        fn rpc_metadata_combines_with_and_overrides_connection_defaults() {
            let headers = Arc::new(RwLock::new(ClientHeaders {
                user_headers: HashMap::from([
                    (
                        "shared-meta".parse().unwrap(),
                        "connection-value".parse().unwrap(),
                    ),
                    (
                        "connection-meta".parse().unwrap(),
                        "connection-only".parse().unwrap(),
                    ),
                ]),
                user_binary_headers: HashMap::from([
                    (
                        "shared-meta-bin".parse().unwrap(),
                        BinaryMetadataValue::from_bytes(&[1]),
                    ),
                    (
                        "connection-meta-bin".parse().unwrap(),
                        BinaryMetadataValue::from_bytes(&[2]),
                    ),
                ]),
                api_key: None,
            }));
            let mut service_interceptor = ServiceCallInterceptor {
                client_name: "test-client".to_owned(),
                client_version: "test-version".to_owned(),
                headers,
            };
            let mut rpc_options = RpcOptions::default();
            rpc_options
                .metadata
                .insert("shared-meta", "call-value")
                .unwrap();
            rpc_options
                .metadata
                .insert("call-meta", "call-only")
                .unwrap();
            rpc_options
                .metadata
                .insert_binary("shared-meta-bin", vec![3])
                .unwrap();
            rpc_options
                .metadata
                .insert_binary("call-meta-bin", vec![4])
                .unwrap();
            let mut request = Request::new(());
            rpc_options.apply_to(&mut request);

            let request = service_interceptor.call(request).unwrap();
            assert_eq!(request.metadata().get("shared-meta").unwrap(), "call-value");
            assert_eq!(request.metadata().get("call-meta").unwrap(), "call-only");
            assert_eq!(
                request.metadata().get("connection-meta").unwrap(),
                "connection-only"
            );
            assert_eq!(
                request.metadata().get_bin("shared-meta-bin").unwrap(),
                &[3][..]
            );
            assert_eq!(
                request.metadata().get_bin("call-meta-bin").unwrap(),
                &[4][..]
            );
            assert_eq!(
                request.metadata().get_bin("connection-meta-bin").unwrap(),
                &[2][..]
            );
        }
    }

    mod update_with_start_tests {
        use super::*;
        use assert_matches::assert_matches;
        use parking_lot::Mutex;
        use std::collections::VecDeque;
        use temporalio_common::{
            UpdateDefinition, WorkerDeploymentVersion, WorkflowDefinition,
            data_converters::{GenericPayloadConverter, PayloadConverter},
            protos::temporal::api::{
                common::v1::{
                    Header, Payload, Payloads, WorkflowExecution as ProtoWorkflowExecution,
                },
                enums::v1::{
                    UpdateWorkflowExecutionLifecycleStage,
                    WorkflowIdConflictPolicy as ProtoWorkflowIdConflictPolicy,
                },
                update::v1::{
                    Input as UpdateInput, Meta as UpdateMeta, Outcome, Request as UpdateRequest,
                    UpdateRef, WaitPolicy, outcome,
                },
            },
        };
        use tonic::{Request, Response};

        struct TestWorkflow;

        impl WorkflowDefinition for TestWorkflow {
            type Input = String;
            type Output = ();

            fn name(&self) -> &str {
                "test-workflow"
            }
        }

        impl HasWorkflowDefinition for TestWorkflow {
            type Run = Self;
        }

        struct TestUpdate;

        impl UpdateDefinition for TestUpdate {
            type Workflow = TestWorkflow;
            type Input = String;
            type Output = String;

            fn name(&self) -> &str {
                "test-update"
            }
        }

        fn successful_multi_operation_response(
            stage: UpdateWorkflowExecutionLifecycleStage,
        ) -> ExecuteMultiOperationResponse {
            let outcome = (stage == UpdateWorkflowExecutionLifecycleStage::Completed).then(|| {
                let payload_converter = PayloadConverter::default();
                let result_payloads =
                    payload_converter
                        .to_payloads(
                            &SerializationContext::new(
                                &SerializationContextData::Workflow(
                                    WorkflowSerializationContext::new(),
                                ),
                                &payload_converter,
                            ),
                            &"update-result".to_owned(),
                        )
                        .unwrap();
                Outcome {
                    value: Some(outcome::Value::Success(Payloads {
                        payloads: result_payloads,
                    })),
                }
            });
            ExecuteMultiOperationResponse {
                responses: vec![
                    execute_multi_operation_response::Response {
                        response: Some(MultiOperationResponse::StartWorkflow(
                            StartWorkflowExecutionResponse {
                                run_id: "started-run-id".to_owned(),
                                first_execution_run_id: "first-run-id".to_owned(),
                                started: true,
                                ..Default::default()
                            },
                        )),
                    },
                    execute_multi_operation_response::Response {
                        response: Some(MultiOperationResponse::UpdateWorkflow(
                            UpdateWorkflowExecutionResponse {
                                update_ref: Some(UpdateRef {
                                    workflow_execution: Some(ProtoWorkflowExecution {
                                        workflow_id: "workflow-id".to_owned(),
                                        run_id: "update-run-id".to_owned(),
                                    }),
                                    update_id: "server-update-id".to_owned(),
                                }),
                                outcome,
                                stage: stage as i32,
                                ..Default::default()
                            },
                        )),
                    },
                ],
            }
        }

        #[derive(Clone)]
        struct MockMultiOperationClient {
            recorded: Arc<Mutex<Option<ExecuteMultiOperationRequest>>>,
            responses: Arc<Mutex<VecDeque<ExecuteMultiOperationResponse>>>,
            call_count: Arc<Mutex<usize>>,
            interceptors: Vec<Arc<dyn ClientInterceptor>>,
        }

        impl MockMultiOperationClient {
            fn new(
                interceptors: Vec<Arc<dyn ClientInterceptor>>,
                responses: impl IntoIterator<Item = ExecuteMultiOperationResponse>,
            ) -> Self {
                Self {
                    recorded: Arc::new(Mutex::new(None)),
                    responses: Arc::new(Mutex::new(responses.into_iter().collect())),
                    call_count: Arc::new(Mutex::new(0)),
                    interceptors,
                }
            }
        }

        impl NamespacedClient for MockMultiOperationClient {
            fn namespace(&self) -> String {
                "test-namespace".to_owned()
            }

            fn identity(&self) -> String {
                "test-identity".to_owned()
            }

            fn client_interceptors(&self) -> &[Arc<dyn ClientInterceptor>] {
                &self.interceptors
            }
        }

        impl WorkflowService for MockMultiOperationClient {
            fn poll_workflow_execution_update(
                &mut self,
                _: Request<PollWorkflowExecutionUpdateRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<PollWorkflowExecutionUpdateResponse>, tonic::Status>,
            > {
                panic!("unexpected poll RPC: outcome was returned by execute_multi_operation");
            }

            fn execute_multi_operation(
                &mut self,
                request: Request<ExecuteMultiOperationRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<ExecuteMultiOperationResponse>, tonic::Status>,
            > {
                *self.recorded.lock() = Some(request.into_inner());
                *self.call_count.lock() += 1;
                let response = self.responses.lock().pop_front().unwrap_or_else(|| {
                    successful_multi_operation_response(
                        UpdateWorkflowExecutionLifecycleStage::Completed,
                    )
                });
                Box::pin(async { Ok(Response::new(response)) })
            }
        }

        fn update_with_start_options(
            conflict_policy: WorkflowIdConflictPolicy,
        ) -> WorkflowUpdateWithStartOptions {
            WorkflowUpdateWithStartOptions::new("task-queue", "workflow-id", conflict_policy)
                .build()
        }

        #[rstest::rstest]
        #[case::unset(None)]
        #[case::pinned(Some(VersioningOverride::Pinned(
            WorkerDeploymentVersion::builder().deployment_name("deployment").build_id("build").build()
        )))]
        #[case::auto_upgrade(Some(VersioningOverride::AutoUpgrade))]
        #[case::one_time(Some(VersioningOverride::OneTime(
            WorkerDeploymentVersion::builder().deployment_name("deployment").build_id("build").build()
        )))]
        #[tokio::test]
        async fn update_with_start_builds_multi_operation_request(
            #[case] versioning_override: Option<VersioningOverride>,
        ) {
            let client = MockMultiOperationClient::new(Vec::new(), []);
            let recorded = client.recorded.clone();

            let start_header = Header {
                fields: HashMap::from([("start-header".to_owned(), Payload::default())]),
            };
            let update_header = Header {
                fields: HashMap::from([("update-header".to_owned(), Payload::default())]),
            };
            let update_handle = client
                .start_update_with_start_workflow(
                    TestWorkflow,
                    "workflow-input".to_owned(),
                    TestUpdate,
                    "update-input".to_owned(),
                    WorkflowUpdateWithStartOptions::new(
                        "task-queue",
                        "workflow-id",
                        WorkflowIdConflictPolicy::UseExisting,
                    )
                    .update_id("my-update-id".to_owned())
                    .start_header(start_header.clone())
                    .update_header(update_header.clone())
                    .maybe_versioning_override(versioning_override.clone())
                    .build(),
                    UpdateWorkflowExecutionLifecycleStage::Accepted,
                )
                .await
                .unwrap();

            let payload_converter = PayloadConverter::default();
            let context_data =
                SerializationContextData::Workflow(WorkflowSerializationContext::new());
            let context = SerializationContext::new(&context_data, &payload_converter);
            let workflow_payloads = payload_converter
                .to_payloads(&context, &"workflow-input".to_owned())
                .unwrap();
            let update_payloads = payload_converter
                .to_payloads(&context, &"update-input".to_owned())
                .unwrap();

            let request = recorded.lock().take().unwrap();
            let request_id = assert_matches!(
                &request.operations[0].operation,
                Some(execute_multi_operation_request::operation::Operation::StartWorkflow(r)) => r
            )
            .request_id
            .clone();
            assert_eq!(
                request,
                ExecuteMultiOperationRequest {
                    namespace: "test-namespace".to_owned(),
                    operations: vec![
                        execute_multi_operation_request::Operation {
                            operation: Some(MultiOperationRequest::StartWorkflow(
                                StartWorkflowExecutionRequest {
                                    namespace: "test-namespace".to_owned(),
                                    workflow_id: "workflow-id".to_owned(),
                                    workflow_type: Some(WorkflowType {
                                        name: "test-workflow".to_owned(),
                                    }),
                                    task_queue: Some(TaskQueue {
                                        name: "task-queue".to_owned(),
                                        ..Default::default()
                                    }),
                                    input: Some(Payloads {
                                        payloads: workflow_payloads,
                                    }),
                                    request_id,
                                    identity: "test-identity".to_owned(),
                                    workflow_id_conflict_policy:
                                        ProtoWorkflowIdConflictPolicy::UseExisting as i32,
                                    header: Some(start_header),
                                    priority: Some(Default::default()),
                                    versioning_override: versioning_override.map(Into::into),
                                    ..Default::default()
                                },
                            )),
                        },
                        execute_multi_operation_request::Operation {
                            operation: Some(MultiOperationRequest::UpdateWorkflow(
                                UpdateWorkflowExecutionRequest {
                                    namespace: "test-namespace".to_owned(),
                                    workflow_execution: Some(ProtoWorkflowExecution {
                                        workflow_id: "workflow-id".to_owned(),
                                        run_id: String::new(),
                                    }),
                                    wait_policy: Some(WaitPolicy {
                                        lifecycle_stage:
                                            UpdateWorkflowExecutionLifecycleStage::Accepted as i32,
                                    }),
                                    request: Some(UpdateRequest {
                                        meta: Some(UpdateMeta {
                                            update_id: "my-update-id".to_owned(),
                                            identity: "test-identity".to_owned(),
                                        }),
                                        input: Some(UpdateInput {
                                            header: Some(update_header),
                                            name: "test-update".to_owned(),
                                            args: Some(Payloads {
                                                payloads: update_payloads,
                                            }),
                                        }),
                                        ..Default::default()
                                    }),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    resource_id: "workflow-id".to_owned(),
                }
            );

            assert_eq!(update_handle.id(), "my-update-id");
            assert_eq!(update_handle.workflow_run_id(), Some("update-run-id"));
            // The outcome came back with the multi-operation response, so no poll RPC is needed
            // (the mock would fail it).
            let result: String = update_handle
                .get_result(RpcOptions::default())
                .await
                .unwrap();
            assert_eq!(result, "update-result");
        }

        #[tokio::test]
        async fn execute_update_with_start_requests_completion() {
            let client = MockMultiOperationClient::new(Vec::new(), []);
            let result = client
                .execute_update_with_start_workflow(
                    TestWorkflow,
                    "workflow-input".to_owned(),
                    TestUpdate,
                    "update-input".to_owned(),
                    update_with_start_options(WorkflowIdConflictPolicy::Fail),
                )
                .await
                .unwrap();

            assert_eq!(result, "update-result");
            assert_eq!(*client.call_count.lock(), 1);
            let recorded = client.recorded.lock();
            let Some(MultiOperationRequest::UpdateWorkflow(request)) =
                &recorded.as_ref().unwrap().operations[1].operation
            else {
                panic!("expected update operation");
            };
            assert_eq!(
                request.wait_policy.as_ref().unwrap().lifecycle_stage,
                UpdateWorkflowExecutionLifecycleStage::Completed as i32,
            );
        }

        #[tokio::test]
        async fn update_with_start_retries_until_update_is_accepted() {
            let client = MockMultiOperationClient::new(
                Vec::new(),
                [
                    successful_multi_operation_response(
                        UpdateWorkflowExecutionLifecycleStage::Unspecified,
                    ),
                    successful_multi_operation_response(
                        UpdateWorkflowExecutionLifecycleStage::Accepted,
                    ),
                ],
            );
            let call_count = client.call_count.clone();

            let update_handle = client
                .start_update_with_start_workflow(
                    TestWorkflow,
                    "workflow-input".to_owned(),
                    TestUpdate,
                    "update-input".to_owned(),
                    update_with_start_options(WorkflowIdConflictPolicy::Fail),
                    UpdateWorkflowExecutionLifecycleStage::Accepted,
                )
                .await
                .unwrap();

            assert_eq!(*call_count.lock(), 2);
            assert_eq!(update_handle.workflow_run_id(), Some("update-run-id"));
        }

        #[tokio::test]
        async fn update_with_start_rejects_malformed_operation_responses() {
            let mut missing_response = successful_multi_operation_response(
                UpdateWorkflowExecutionLifecycleStage::Accepted,
            );
            missing_response.responses[0] = execute_multi_operation_response::Response::default();
            let mut extra_response = successful_multi_operation_response(
                UpdateWorkflowExecutionLifecycleStage::Accepted,
            );
            extra_response
                .responses
                .push(execute_multi_operation_response::Response::default());
            let mut wrong_order = successful_multi_operation_response(
                UpdateWorkflowExecutionLifecycleStage::Accepted,
            );
            wrong_order.responses.swap(0, 1);

            for response in [missing_response, extra_response, wrong_order] {
                let client = MockMultiOperationClient::new(Vec::new(), [response]);
                let result = client
                    .start_update_with_start_workflow(
                        TestWorkflow,
                        "workflow-input".to_owned(),
                        TestUpdate,
                        "update-input".to_owned(),
                        update_with_start_options(WorkflowIdConflictPolicy::Fail),
                        UpdateWorkflowExecutionLifecycleStage::Accepted,
                    )
                    .await;
                assert!(matches!(
                    result,
                    Err(WorkflowUpdateWithStartError::Other(_))
                ));
            }
        }

        #[tokio::test]
        async fn update_with_start_interceptor_can_mutate_args() {
            struct ReplaceArgsInterceptor;

            impl ClientInterceptor for ReplaceArgsInterceptor {
                fn update_with_start_workflow<'a>(
                    &'a self,
                    mut input: UpdateWithStartWorkflowInput,
                    next: Next<
                        'a,
                        UpdateWithStartWorkflowInput,
                        BoxFuture<
                            'a,
                            Result<UpdateWithStartWorkflowOutput, WorkflowUpdateWithStartError>,
                        >,
                    >,
                ) -> BoxFuture<
                    'a,
                    Result<UpdateWithStartWorkflowOutput, WorkflowUpdateWithStartError>,
                > {
                    assert_eq!(
                        input.workflow_args_ref::<String>().unwrap(),
                        "workflow-input"
                    );
                    input.replace_workflow_args("replaced-workflow-input".to_owned());
                    *input.update_args_mut::<String>().unwrap() =
                        "replaced-update-input".to_owned();
                    next.run(input)
                }
            }

            let client = MockMultiOperationClient::new(vec![Arc::new(ReplaceArgsInterceptor)], []);
            let recorded = client.recorded.clone();

            client
                .start_update_with_start_workflow(
                    TestWorkflow,
                    "workflow-input".to_owned(),
                    TestUpdate,
                    "update-input".to_owned(),
                    update_with_start_options(WorkflowIdConflictPolicy::Fail),
                    UpdateWorkflowExecutionLifecycleStage::Accepted,
                )
                .await
                .unwrap();

            let request = recorded.lock().take().unwrap();
            let start_request = assert_matches!(
                &request.operations[0].operation,
                Some(execute_multi_operation_request::operation::Operation::StartWorkflow(r)) => r
            );
            let workflow_input: String = client
                .data_converter()
                .from_payloads(
                    &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
                    start_request.input.clone().unwrap().payloads,
                )
                .await
                .unwrap();
            assert_eq!(workflow_input, "replaced-workflow-input");
            let update_request = assert_matches!(
                &request.operations[1].operation,
                Some(execute_multi_operation_request::operation::Operation::UpdateWorkflow(r)) => r
            );
            let update_input: String = client
                .data_converter()
                .from_payloads(
                    &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
                    update_request
                        .request
                        .clone()
                        .unwrap()
                        .input
                        .unwrap()
                        .args
                        .unwrap()
                        .payloads,
                )
                .await
                .unwrap();
            assert_eq!(update_input, "replaced-update-input");
        }
    }

    mod list_workflows_tests {
        use super::*;
        use crate::test_helpers::{FailingCodec, XorCodec};
        use futures_util::{FutureExt, StreamExt};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use temporalio_common::{
            data_converters::{DefaultFailureConverter, PayloadConverter},
            protos::temporal::api::common::v1::{
                Memo as ProtoMemo, Payload, WorkflowExecution as ProtoWorkflowExecution,
            },
        };
        use tonic::{Request, Response};

        #[derive(Clone)]
        struct MockListWorkflowsClient {
            call_count: Arc<AtomicUsize>,
            // Returns this many workflows per page
            page_size: usize,
            empty_first_page: bool,
            // Total workflows available
            total_workflows: usize,
            data_converter: DataConverter,
            memo_payload: Option<Payload>,
            interceptors: Vec<Arc<dyn ClientInterceptor>>,
        }

        impl NamespacedClient for MockListWorkflowsClient {
            fn namespace(&self) -> String {
                "test-namespace".to_string()
            }
            fn identity(&self) -> String {
                "test-identity".to_string()
            }
            fn data_converter(&self) -> &DataConverter {
                &self.data_converter
            }
            fn client_interceptors(&self) -> &[Arc<dyn ClientInterceptor>] {
                &self.interceptors
            }
        }

        struct CountingListInterceptor {
            calls: Arc<AtomicUsize>,
        }

        impl ClientInterceptor for CountingListInterceptor {
            fn list_workflows_page<'a>(
                &'a self,
                input: ListWorkflowsPageInput,
                next: Next<
                    'a,
                    ListWorkflowsPageInput,
                    BoxFuture<'a, Result<ListWorkflowsPageOutput, ClientError>>,
                >,
            ) -> BoxFuture<'a, Result<ListWorkflowsPageOutput, ClientError>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                next.run(input)
            }
        }

        impl WorkflowService for MockListWorkflowsClient {
            fn list_workflow_executions(
                &mut self,
                request: Request<ListWorkflowExecutionsRequest>,
            ) -> futures_util::future::BoxFuture<
                '_,
                Result<Response<ListWorkflowExecutionsResponse>, tonic::Status>,
            > {
                let call = self.call_count.fetch_add(1, Ordering::SeqCst);
                let req = request.into_inner();

                if self.empty_first_page {
                    if call == 0 {
                        assert!(req.next_page_token.is_empty());
                        return async {
                            Ok(Response::new(ListWorkflowExecutionsResponse {
                                executions: vec![],
                                next_page_token: b"0".to_vec(),
                            }))
                        }
                        .boxed();
                    }
                    assert_eq!(req.next_page_token, b"0");
                }

                // Determine offset from page token
                let offset: usize = if req.next_page_token.is_empty() {
                    0
                } else {
                    String::from_utf8(req.next_page_token)
                        .unwrap()
                        .parse()
                        .unwrap()
                };

                let remaining = self.total_workflows.saturating_sub(offset);
                let count = remaining.min(self.page_size);
                let new_offset = offset + count;

                let executions: Vec<_> = (offset..offset + count)
                    .map(|i| workflow::WorkflowExecutionInfo {
                        execution: Some(ProtoWorkflowExecution {
                            workflow_id: format!("wf-{i}"),
                            run_id: format!("run-{i}"),
                        }),
                        r#type: Some(WorkflowType {
                            name: "TestWorkflow".to_string(),
                        }),
                        task_queue: "test-queue".to_string(),
                        memo: self.memo_payload.clone().map(|payload| ProtoMemo {
                            fields: HashMap::from([("memo-key".to_owned(), payload)]),
                        }),
                        ..Default::default()
                    })
                    .collect();

                let next_page_token = if new_offset < self.total_workflows {
                    new_offset.to_string().into_bytes()
                } else {
                    vec![]
                };

                async move {
                    Ok(Response::new(ListWorkflowExecutionsResponse {
                        executions,
                        next_page_token,
                    }))
                }
                .boxed()
            }
        }

        #[tokio::test]
        async fn list_workflows_paginates_through_all_results() {
            let call_count = Arc::new(AtomicUsize::new(0));
            let interceptor_calls = Arc::new(AtomicUsize::new(0));
            let client = MockListWorkflowsClient {
                call_count: call_count.clone(),
                page_size: 3,
                empty_first_page: false,
                total_workflows: 10,
                data_converter: DataConverter::default(),
                memo_payload: None,
                interceptors: vec![Arc::new(CountingListInterceptor {
                    calls: interceptor_calls.clone(),
                })],
            };

            let stream = client.list_workflows("", WorkflowListOptions::default());
            let results: Vec<_> = stream.collect().await;

            assert_eq!(results.len(), 10);
            for (i, result) in results.iter().enumerate() {
                let wf = result.as_ref().unwrap();
                assert_eq!(wf.id(), format!("wf-{i}"));
                assert_eq!(wf.run_id(), format!("run-{i}"));
            }
            // Should have made 4 calls: pages of 3, 3, 3, 1
            assert_eq!(call_count.load(Ordering::SeqCst), 4);
            assert_eq!(interceptor_calls.load(Ordering::SeqCst), 4);
        }

        #[tokio::test]
        async fn list_workflows_continues_after_empty_page() {
            let call_count = Arc::new(AtomicUsize::new(0));
            let client = MockListWorkflowsClient {
                call_count: call_count.clone(),
                page_size: 2,
                empty_first_page: true,
                total_workflows: 2,
                data_converter: DataConverter::default(),
                memo_payload: None,
                interceptors: Vec::new(),
            };

            let opts = WorkflowListOptions::builder().limit(1).build();
            let mut stream = client.list_workflows("", opts);

            assert_eq!(stream.next().await.unwrap().unwrap().id(), "wf-0");
            assert!(stream.next().await.is_none());
            assert_eq!(call_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn list_workflows_respects_limit() {
            let call_count = Arc::new(AtomicUsize::new(0));
            let client = MockListWorkflowsClient {
                call_count: call_count.clone(),
                page_size: 3,
                empty_first_page: false,
                total_workflows: 10,
                data_converter: DataConverter::default(),
                memo_payload: None,
                interceptors: Vec::new(),
            };

            let opts = WorkflowListOptions::builder().limit(5).build();
            let stream = client.list_workflows("", opts);
            let results: Vec<_> = stream.collect().await;

            assert_eq!(results.len(), 5);
            for (i, result) in results.iter().enumerate() {
                let wf = result.as_ref().unwrap();
                assert_eq!(wf.id(), format!("wf-{i}"));
            }
            // Should have made 2 calls: 1 page of 3, then 2 more from next page
            assert_eq!(call_count.load(Ordering::SeqCst), 2);
        }

        #[tokio::test]
        async fn list_workflows_limit_less_than_page_size() {
            let call_count = Arc::new(AtomicUsize::new(0));
            let client = MockListWorkflowsClient {
                call_count: call_count.clone(),
                page_size: 10,
                empty_first_page: false,
                total_workflows: 100,
                data_converter: DataConverter::default(),
                memo_payload: None,
                interceptors: Vec::new(),
            };

            let opts = WorkflowListOptions::builder().limit(3).build();
            let stream = client.list_workflows("", opts);
            let results: Vec<_> = stream.collect().await;

            assert_eq!(results.len(), 3);
            // Only 1 call needed since limit < page_size
            assert_eq!(call_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn list_workflows_empty_results() {
            let call_count = Arc::new(AtomicUsize::new(0));
            let client = MockListWorkflowsClient {
                call_count: call_count.clone(),
                page_size: 10,
                empty_first_page: false,
                total_workflows: 0,
                data_converter: DataConverter::default(),
                memo_payload: None,
                interceptors: Vec::new(),
            };

            let stream = client.list_workflows("", WorkflowListOptions::default());
            let results: Vec<_> = stream.collect().await;

            assert_eq!(results.len(), 0);
            assert_eq!(call_count.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn list_workflows_exposes_typed_memo() {
            let data_converter = DataConverter::new(
                PayloadConverter::default(),
                DefaultFailureConverter::default(),
                XorCodec,
            );
            let memo_payload = data_converter
                .to_payload(
                    &SerializationContextData::Workflow(WorkflowSerializationContext::new()),
                    &"memo-value".to_owned(),
                )
                .await
                .unwrap();
            let client = MockListWorkflowsClient {
                call_count: Arc::new(AtomicUsize::new(0)),
                page_size: 1,
                empty_first_page: false,
                total_workflows: 1,
                data_converter,
                memo_payload: Some(memo_payload),
                interceptors: Vec::new(),
            };

            let workflow = client
                .list_workflows("", WorkflowListOptions::default())
                .next()
                .await
                .unwrap()
                .unwrap();

            assert_eq!(
                workflow.memo().get::<String>("memo-key").unwrap(),
                Some("memo-value".to_owned())
            );
        }

        #[tokio::test]
        async fn list_workflows_yields_codec_error_then_ends() {
            let client = MockListWorkflowsClient {
                call_count: Arc::new(AtomicUsize::new(0)),
                page_size: 1,
                empty_first_page: false,
                total_workflows: 1,
                data_converter: DataConverter::new(
                    PayloadConverter::default(),
                    DefaultFailureConverter::default(),
                    FailingCodec,
                ),
                memo_payload: Some(Payload::default()),
                interceptors: Vec::new(),
            };
            let mut stream = client.list_workflows("", WorkflowListOptions::default());

            let err = stream.next().await.unwrap().unwrap_err();

            assert!(matches!(err, ClientError::PayloadConversion(_)));
            assert!(stream.next().await.is_none());
        }
    }
}
