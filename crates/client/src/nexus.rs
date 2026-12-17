//! Experimental, typed Temporal-managed Nexus executions outside workflows.
//!
//! These APIs call Temporal's standalone Nexus execution RPCs, not Nexus HTTP endpoints.
//! They require a server with standalone Nexus execution support and a registered endpoint.
//! Dropping a future or handle does not cancel a durable execution.
//!
//! ```
//! use nexus_rpc::service;
//! use temporalio_client::{Client, nexus::*};
//! #[service]
//! trait Payments {
//!     #[operation]
//!     fn charge(input: String) -> String;
//! }
//! async fn charge(client: &Client) -> Result<String, NexusClientError> {
//!     let payments = client.nexus_client(Payments, "payments-endpoint");
//!     let handle = payments
//!         .start(
//!             Payments::charge,
//!             "order".into(),
//!             NexusOperationStartOptions::new("order-123").build(),
//!         )
//!         .await?;
//!     // Persist both IDs to reconnect to this exact execution after a process restart.
//!     let resumed = client.get_nexus_operation_handle::<String>(
//!         handle.operation_id(),
//!         handle.run_id().map(str::to_owned),
//!     )?;
//!     resumed.result().await
//! }
//! # fn main() {}
//! ```

pub use nexus_rpc::{NexusOperation, NexusService};
pub use temporalio_common::error::NexusOperationError;

use crate::{Client, NamespacedClient, Next, RpcOptions, grpc::WorkflowService, interceptors};
use futures_util::{
    FutureExt, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use std::{marker::PhantomData, time::Duration};
use temporalio_common::{
    data_converters::{
        GenericPayloadConverter, NexusOperationDecodeHint, NexusSerializationContext,
        PayloadConversionError, RawValue, SerializationContext, SerializationContextData,
        TemporalDeserializable, TemporalSerializable,
    },
    external_storage::{StoreTarget, retrieve_external_payloads, store_external_payloads},
    payload_visitor::{decode_payloads, encode_payloads},
    protos::{
        temporal::api::{
            enums::v1::{
                NexusOperationExecutionStatus, NexusOperationIdConflictPolicy,
                NexusOperationIdReusePolicy, NexusOperationWaitStage,
            },
            errordetails::v1::NexusOperationExecutionAlreadyStartedFailure,
            nexus::v1::NexusOperationExecutionListInfo,
            sdk::v1::UserMetadata,
            workflowservice::v1::{
                CountNexusOperationExecutionsRequest, DescribeNexusOperationExecutionRequest,
                DescribeNexusOperationExecutionResponse, ListNexusOperationExecutionsRequest,
                PollNexusOperationExecutionRequest, RequestCancelNexusOperationExecutionRequest,
                StartNexusOperationExecutionRequest, TerminateNexusOperationExecutionRequest,
                poll_nexus_operation_execution_response::Outcome,
            },
        },
        utilities::decode_status_detail,
    },
    search_attributes::SearchAttributes,
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

/// Errors from the standalone Nexus API.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum NexusClientError {
    /// A Temporal RPC failed.
    #[error("Nexus RPC failed: {0}")]
    Rpc(#[from] tonic::Status),
    /// An existing execution has the same ID and the reuse or conflict policy prevents starting.
    #[error("Nexus operation {operation_id:?} already started with run ID: {run_id:?}")]
    AlreadyStarted {
        /// Caller-assigned operation ID.
        operation_id: String,
        /// Run ID of the conflicting execution, if reported by the server.
        run_id: Option<String>,
        /// The original gRPC status.
        #[source]
        source: tonic::Status,
    },
    /// Input, output, or failure payload conversion failed.
    #[error("Nexus payload conversion failed: {0}")]
    Serialization(#[from] PayloadConversionError),
    /// The operation completed unsuccessfully.
    #[error("{source} (operation ID: {operation_id}, run ID: {run_id})")]
    Operation {
        /// Caller-assigned operation ID.
        operation_id: String,
        /// Run ID of the failed execution.
        run_id: String,
        /// The operation failure and its decoded cause.
        #[source]
        source: NexusOperationError,
    },
    /// The server returned an inconsistent or incomplete response.
    #[error("Malformed Nexus response: {0}")]
    MalformedResponse(&'static str),
    /// The operation ID or an explicitly supplied run ID is empty.
    #[error("Nexus operation ID and any supplied run ID must not be empty")]
    InvalidExecutionId,
    /// A supplied timeout cannot be represented in the Temporal API.
    #[error("Nexus {0} timeout is out of range")]
    InvalidTimeout(&'static str),
}

/// Options for starting a standalone Nexus execution.
#[derive(Debug, Clone, bon::Builder)]
#[builder(start_fn = new, on(String, into))]
#[non_exhaustive]
pub struct NexusOperationStartOptions {
    /// Caller-assigned ID, unique in the namespace subject to reuse/conflict policies.
    #[builder(start_fn)]
    pub operation_id: String,
    /// Maximum total execution time, including retries.
    pub schedule_to_close_timeout: Option<Duration>,
    /// Maximum time until the handler starts or synchronously completes.
    pub schedule_to_start_timeout: Option<Duration>,
    /// Maximum time after an asynchronous handler starts.
    pub start_to_close_timeout: Option<Duration>,
    /// Policy for a previously closed operation with the same ID. Defaults to allowing duplicates.
    #[builder(default = NexusOperationIdReusePolicy::AllowDuplicate)]
    pub id_reuse_policy: NexusOperationIdReusePolicy,
    /// Policy for an already running operation with the same ID. Defaults to failing the start.
    #[builder(default = NexusOperationIdConflictPolicy::Fail)]
    pub id_conflict_policy: NexusOperationIdConflictPolicy,
    /// Indexed attributes. These are not passed through payload codecs.
    pub search_attributes: Option<SearchAttributes>,
    /// Fixed UI summary, encoded as JSON and passed through the configured payload codec.
    pub static_summary: Option<String>,
    /// Fixed UI details, encoded as JSON and passed through the configured payload codec.
    pub static_details: Option<String>,
    /// Controls for the start RPC.
    #[builder(default)]
    pub rpc_options: RpcOptions,
}

/// Options for listing standalone Nexus executions.
#[derive(Debug, Clone, Default, bon::Builder)]
#[non_exhaustive]
pub struct NexusOperationListOptions {
    /// Maximum number of executions requested per page, or zero to use the server default.
    #[builder(default)]
    pub page_size: i32,
    /// Controls for each list page RPC.
    #[builder(default)]
    pub rpc_options: RpcOptions,
}

/// Options for counting standalone Nexus executions.
#[derive(Debug, Clone, Default, bon::Builder)]
#[non_exhaustive]
pub struct NexusOperationCountOptions {
    /// Controls for the count RPC.
    #[builder(default)]
    pub rpc_options: RpcOptions,
}

/// A standalone Nexus execution returned by a visibility query.
#[derive(Clone, Debug)]
pub struct NexusOperationExecution(NexusOperationExecutionListInfo);

impl NexusOperationExecution {
    /// Caller-assigned operation ID.
    pub fn operation_id(&self) -> &str {
        &self.0.operation_id
    }

    /// Exact server-assigned run ID.
    pub fn run_id(&self) -> &str {
        &self.0.run_id
    }

    /// Execution status at the time of the visibility query.
    pub fn status(&self) -> NexusOperationExecutionStatus {
        self.0.status()
    }

    /// Access the underlying visibility record.
    pub fn raw(&self) -> &NexusOperationExecutionListInfo {
        &self.0
    }
}

/// A description of a standalone Nexus operation with codec-decoded payloads.
#[derive(Clone, Debug)]
pub struct NexusOperationExecutionDescription(DescribeNexusOperationExecutionResponse);

impl NexusOperationExecutionDescription {
    /// Exact server-assigned run ID.
    pub fn run_id(&self) -> &str {
        &self.0.run_id
    }

    /// Access the complete description, including links and any input, outcome, or metadata.
    pub fn raw(&self) -> &DescribeNexusOperationExecutionResponse {
        &self.0
    }
}

/// Approximate count of standalone Nexus executions matching a visibility query.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct NexusOperationExecutionCount {
    /// Approximate total, or the sum of the group counts when grouping was used.
    pub count: i64,
    /// Individual group counts when the query includes `GROUP BY`.
    pub groups: Vec<NexusOperationCountGroup>,
}

/// An aggregation group from a standalone Nexus visibility count.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct NexusOperationCountGroup {
    /// Approximate number of matching executions in this group.
    pub count: i64,
    /// Group values in the order of the `GROUP BY` fields.
    pub values: RawValue,
}

/// A typed client for a single Nexus service.
///
/// An operation from another service is rejected:
///
/// ```compile_fail
/// use nexus_rpc::service;
/// use temporalio_client::{Client, nexus::*};
/// #[service]
/// trait Payments { #[operation] fn charge(input: String) -> String; }
/// #[service]
/// trait Shipping { #[operation] fn ship(input: String) -> String; }
/// async fn wrong(client: &Client) {
///     let payments = client.nexus_client(Payments, "ep");
///     payments.execute(Shipping::ship, String::new(), NexusOperationStartOptions::new("id").build()).await;
/// }
/// # fn main() {}
/// ```
///
/// Inputs and outputs are determined by the operation:
///
/// ```compile_fail
/// use nexus_rpc::service;
/// use temporalio_client::{Client, nexus::*};
/// #[service]
/// trait Payments { #[operation] fn charge(input: String) -> String; }
/// async fn wrong(client: &Client) {
///     let payments = client.nexus_client(Payments, "ep");
///     payments.execute(Payments::charge, 42u32, NexusOperationStartOptions::new("id").build()).await;
/// }
/// # fn main() {}
/// ```
#[derive(Debug)]
pub struct NexusClient<S> {
    client: Client,
    endpoint: String,
    service: PhantomData<fn() -> S>,
}

impl Client {
    /// Bind this namespace client to a typed Nexus service and registered endpoint.
    pub fn nexus_client<S: NexusService>(
        &self,
        _service: S,
        endpoint: impl Into<String>,
    ) -> NexusClient<S> {
        NexusClient {
            client: self.clone(),
            endpoint: endpoint.into(),
            service: PhantomData,
        }
    }

    /// Get a handle to an existing standalone Nexus operation without making an RPC.
    ///
    /// Supply a run ID to target that exact run, or `None` to target the latest run. Specify
    /// the expected result type as `Output`, or use [`RawValue`] if the type is unknown.
    pub fn get_nexus_operation_handle<Output>(
        &self,
        operation_id: impl Into<String>,
        run_id: Option<String>,
    ) -> Result<NexusOperationHandle<Output>, NexusClientError> {
        let operation_id = operation_id.into();
        if operation_id.is_empty() || run_id.as_ref().is_some_and(String::is_empty) {
            return Err(NexusClientError::InvalidExecutionId);
        }
        Ok(NexusOperationHandle {
            client: self.clone(),
            operation_id,
            run_id,
            output: PhantomData,
        })
    }

    /// List standalone Nexus operations in this namespace that match a visibility query.
    ///
    /// The stream fetches pages lazily. An empty query matches all visible operations.
    pub fn list_nexus_operations(
        &self,
        query: impl Into<String>,
        options: NexusOperationListOptions,
    ) -> BoxStream<'static, Result<NexusOperationExecution, NexusClientError>> {
        let client = self.clone();
        let query = query.into();
        stream::try_unfold(Some(Vec::new()), move |next_page_token| {
            let client = client.clone();
            let query = query.clone();
            let options = options.clone();
            async move {
                let Some(next_page_token) = next_page_token else {
                    return Ok(None);
                };
                let response = interceptors::call_list_nexus_operations_page(
                    client.client_interceptors(),
                    interceptors::ListNexusOperationsPageInput {
                        query,
                        page_size: options.page_size,
                        next_page_token,
                        rpc_options: options.rpc_options,
                    },
                    Next::new(|input: interceptors::ListNexusOperationsPageInput| {
                        let mut client = client.clone();
                        async move {
                            let mut request =
                                tonic::Request::new(ListNexusOperationExecutionsRequest {
                                    namespace: client.namespace(),
                                    query: input.query,
                                    page_size: input.page_size,
                                    next_page_token: input.next_page_token,
                                });
                            input.rpc_options.apply_to(&mut request);
                            let response = client
                                .list_nexus_operation_executions(request)
                                .await?
                                .into_inner();
                            Ok(interceptors::ListNexusOperationsPageOutput {
                                operations: response
                                    .operations
                                    .into_iter()
                                    .map(NexusOperationExecution)
                                    .collect(),
                                next_page_token: response.next_page_token,
                            })
                        }
                        .boxed()
                    }),
                )
                .await?;
                let token =
                    (!response.next_page_token.is_empty()).then_some(response.next_page_token);
                Ok::<_, NexusClientError>(Some((
                    stream::iter(response.operations.into_iter().map(Ok)),
                    token,
                )))
            }
        })
        .try_flatten()
        .boxed()
    }

    /// Count standalone Nexus operations in this namespace that match a visibility query.
    ///
    /// A `GROUP BY` clause returns individual group counts in addition to the approximate total.
    pub async fn count_nexus_operations(
        &self,
        query: impl Into<String>,
        options: NexusOperationCountOptions,
    ) -> Result<NexusOperationExecutionCount, NexusClientError> {
        interceptors::call_count_nexus_operations(
            self.client_interceptors(),
            interceptors::CountNexusOperationsInput {
                query: query.into(),
                options,
            },
            Next::new(|input: interceptors::CountNexusOperationsInput| {
                async move {
                    let mut request = tonic::Request::new(CountNexusOperationExecutionsRequest {
                        namespace: self.namespace(),
                        query: input.query,
                    });
                    input.options.rpc_options.apply_to(&mut request);
                    let response = self
                        .clone()
                        .count_nexus_operation_executions(request)
                        .await?
                        .into_inner();
                    Ok(NexusOperationExecutionCount {
                        count: response.count,
                        groups: response
                            .groups
                            .into_iter()
                            .map(|group| NexusOperationCountGroup {
                                count: group.count,
                                values: RawValue::new(group.group_values),
                            })
                            .collect(),
                    })
                }
                .boxed()
            }),
        )
        .await
    }
}

impl<S> Clone for NexusClient<S> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            endpoint: self.endpoint.clone(),
            service: PhantomData,
        }
    }
}

fn context() -> SerializationContextData {
    SerializationContextData::Nexus(NexusSerializationContext::new())
}

impl<S: NexusService> NexusClient<S> {
    /// Schedule a durable execution. This returns after Temporal accepts it, without waiting
    /// for the handler. Use [`NexusOperationHandle::operation_token`] to wait for handler start.
    pub async fn start<O>(
        &self,
        operation: O,
        input: O::Input,
        options: NexusOperationStartOptions,
    ) -> Result<NexusOperationHandle<O::Output>, NexusClientError>
    where
        O: NexusOperation<Service = S>,
        O::Input: TemporalSerializable + Send + 'static,
        O::Output: TemporalDeserializable + 'static,
    {
        let response = interceptors::call_start_nexus_operation(
            self.client.client_interceptors(),
            interceptors::StartNexusOperationInput {
                endpoint: self.endpoint.clone(),
                service: S::name().to_owned(),
                operation: operation.name().to_owned(),
                options,
                headers: Default::default(),
                args: Box::new(input),
            },
            Next::new(|input: interceptors::StartNexusOperationInput| {
                async move {
                    let converter = self.client.data_converter();
                    let context = context();
                    if input.options.operation_id.is_empty() {
                        return Err(NexusClientError::InvalidExecutionId);
                    }
                    let payload = input.serialize_arg(&SerializationContext::new(
                        &context,
                        converter.payload_converter(),
                    ))?;
                    let payloads = converter.codec().encode(&context, vec![payload]).await?;
                    let [payload] = payloads
                        .try_into()
                        .map_err(|_| PayloadConversionError::WrongEncoding)?;
                    let options = input.options;
                    let operation_id = options.operation_id;
                    let json_converter =
                        temporalio_common::data_converters::PayloadConverter::default();
                    let json_context = SerializationContext::new(&context, &json_converter);
                    let summary = options
                        .static_summary
                        .as_ref()
                        .map(|s| json_converter.to_payload(&json_context, s))
                        .transpose()?;
                    let details = options
                        .static_details
                        .as_ref()
                        .map(|s| json_converter.to_payload(&json_context, s))
                        .transpose()?;
                    let mut user_metadata = (summary.is_some() || details.is_some())
                        .then_some(UserMetadata { summary, details });
                    if let Some(metadata) = &mut user_metadata {
                        encode_payloads(metadata, converter.codec(), &context).await?;
                    }
                    let mut request = StartNexusOperationExecutionRequest {
                        namespace: self.client.namespace(),
                        identity: self.client.identity(),
                        request_id: Uuid::new_v4().to_string(),
                        operation_id: operation_id.clone(),
                        endpoint: input.endpoint,
                        service: input.service,
                        operation: input.operation,
                        nexus_header: input.headers,
                        input: Some(payload),
                        schedule_to_close_timeout: options
                            .schedule_to_close_timeout
                            .map(TryInto::try_into)
                            .transpose()
                            .map_err(|_| NexusClientError::InvalidTimeout("schedule-to-close"))?,
                        schedule_to_start_timeout: options
                            .schedule_to_start_timeout
                            .map(TryInto::try_into)
                            .transpose()
                            .map_err(|_| NexusClientError::InvalidTimeout("schedule-to-start"))?,
                        start_to_close_timeout: options
                            .start_to_close_timeout
                            .map(TryInto::try_into)
                            .transpose()
                            .map_err(|_| NexusClientError::InvalidTimeout("start-to-close"))?,
                        id_reuse_policy: options.id_reuse_policy as i32,
                        id_conflict_policy: options.id_conflict_policy as i32,
                        search_attributes: options
                            .search_attributes
                            .map(SearchAttributes::into_proto),
                        user_metadata,
                        ..Default::default()
                    };
                    let target =
                        StoreTarget::nexus(&request.endpoint, &request.service, &request.operation);
                    store_external_payloads(
                        &mut request,
                        converter,
                        &context,
                        &self.client.namespace(),
                        Some(target),
                    )
                    .await?;
                    let mut request = tonic::Request::new(request);
                    options.rpc_options.apply_to(&mut request);
                    let response = self
                        .client
                        .clone()
                        .start_nexus_operation_execution(request)
                        .await
                        .map_err(|source| {
                            if source.code() == tonic::Code::AlreadyExists
                                && let Some(detail) =
                                    decode_status_detail::<
                                        NexusOperationExecutionAlreadyStartedFailure,
                                    >(source.details())
                            {
                                return NexusClientError::AlreadyStarted {
                                    operation_id: operation_id.clone(),
                                    run_id: (!detail.run_id.is_empty()).then_some(detail.run_id),
                                    source,
                                };
                            }
                            NexusClientError::Rpc(source)
                        })?
                        .into_inner();
                    Ok(interceptors::StartNexusOperationOutput {
                        operation_id,
                        run_id: response.run_id,
                    })
                }
                .boxed()
            }),
        )
        .await?;
        if response.run_id.is_empty() {
            return Err(NexusClientError::MalformedResponse(
                "start returned an empty run ID",
            ));
        }
        self.client
            .get_nexus_operation_handle(response.operation_id, Some(response.run_id))
    }

    /// Schedule an execution and await its typed result.
    pub async fn execute<O>(
        &self,
        operation: O,
        input: O::Input,
        options: NexusOperationStartOptions,
    ) -> Result<O::Output, NexusClientError>
    where
        O: NexusOperation<Service = S>,
        O::Input: TemporalSerializable + Send + 'static,
        O::Output: TemporalDeserializable + 'static,
    {
        self.start(operation, input, options).await?.result().await
    }
}

/// A durable execution reference. Dropping it does not cancel the operation.
#[derive(Debug)]
pub struct NexusOperationHandle<Output = RawValue> {
    client: Client,
    operation_id: String,
    run_id: Option<String>,
    output: PhantomData<fn() -> Output>,
}

impl<Output> Clone for NexusOperationHandle<Output> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            operation_id: self.operation_id.clone(),
            run_id: self.run_id.clone(),
            output: PhantomData,
        }
    }
}

impl<Output> NexusOperationHandle<Output> {
    /// Caller-assigned operation ID.
    pub fn operation_id(&self) -> &str {
        &self.operation_id
    }
    /// Exact server-assigned run ID, or `None` if this handle targets the latest run.
    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    async fn poll(
        &self,
        stage: NexusOperationWaitStage,
        options: RpcOptions,
    ) -> Result<interceptors::PollNexusOperationOutput, NexusClientError> {
        let mut run_id = self.run_id.clone();
        loop {
            let response = interceptors::call_poll_nexus_operation(
                self.client.client_interceptors(),
                interceptors::PollNexusOperationInput {
                    operation_id: self.operation_id.clone(),
                    run_id: run_id.clone(),
                    wait_stage: stage,
                    rpc_options: options.clone(),
                },
                Next::new(|input: interceptors::PollNexusOperationInput| {
                    async move {
                        let mut request = tonic::Request::new(PollNexusOperationExecutionRequest {
                            namespace: self.client.namespace(),
                            operation_id: input.operation_id,
                            run_id: input.run_id.unwrap_or_default(),
                            wait_stage: input.wait_stage as i32,
                        });
                        input.rpc_options.apply_to(&mut request);
                        let mut response = self
                            .client
                            .clone()
                            .poll_nexus_operation_execution(request)
                            .await?
                            .into_inner();
                        let wait_stage = NexusOperationWaitStage::try_from(response.wait_stage)
                            .map_err(|_| {
                                NexusClientError::MalformedResponse("unknown wait stage")
                            })?;
                        let converter = self.client.data_converter();
                        retrieve_external_payloads(&mut response, converter, &context()).await?;
                        decode_payloads(&mut response, converter.codec(), &context()).await?;
                        let outcome = match response.outcome {
                            Some(Outcome::Result(payload)) => {
                                Some(Ok(RawValue::new(vec![payload])))
                            }
                            Some(Outcome::Failure(failure)) => Some(Err(converter.to_error(
                                &context(),
                                failure,
                                NexusOperationDecodeHint::Failed,
                            )?)),
                            None => None,
                        };
                        Ok(interceptors::PollNexusOperationOutput {
                            run_id: response.run_id,
                            wait_stage,
                            operation_token: (!response.operation_token.is_empty())
                                .then_some(response.operation_token),
                            outcome,
                        })
                    }
                    .boxed()
                }),
            )
            .await?;
            if response.run_id.is_empty()
                || run_id.as_ref().is_some_and(|id| id != &response.run_id)
            {
                return Err(NexusClientError::MalformedResponse(
                    "poll returned a different run ID",
                ));
            }
            if response.wait_stage as i32 >= stage as i32 {
                return Ok(response);
            }
            // An ID can be reused while waiting; keep polling the run selected by the first RPC.
            run_id = Some(response.run_id);
        }
    }

    /// Wait for handler start and return its token, or `None` for a synchronous operation.
    /// A closed unsuccessful operation is returned as an operation error.
    pub async fn operation_token(&self) -> Result<Option<String>, NexusClientError> {
        self.operation_token_with_options(RpcOptions::default())
            .await
    }

    /// Wait for handler start with per-poll RPC controls.
    pub async fn operation_token_with_options(
        &self,
        options: RpcOptions,
    ) -> Result<Option<String>, NexusClientError> {
        let response = self.poll(NexusOperationWaitStage::Started, options).await?;
        if let Some(Err(source)) = response.outcome {
            return Err(self.operation_error(response.run_id, source));
        }
        Ok(response.operation_token)
    }

    fn operation_error(&self, run_id: String, source: NexusOperationError) -> NexusClientError {
        NexusClientError::Operation {
            operation_id: self.operation_id.clone(),
            run_id,
            source,
        }
    }

    /// Request cancellation. Completion remains observable through `result`.
    pub async fn cancel(&self) -> Result<(), NexusClientError> {
        self.cancel_with_options("", RpcOptions::default()).await
    }

    /// Request cancellation with a recorded reason and per-call RPC controls.
    pub async fn cancel_with_options(
        &self,
        reason: impl Into<String>,
        options: RpcOptions,
    ) -> Result<(), NexusClientError> {
        interceptors::call_cancel_nexus_operation(
            self.client.client_interceptors(),
            interceptors::CancelNexusOperationInput {
                operation_id: self.operation_id.clone(),
                run_id: self.run_id.clone(),
                reason: reason.into(),
                rpc_options: options,
            },
            Next::new(|input: interceptors::CancelNexusOperationInput| {
                async move {
                    let mut request =
                        tonic::Request::new(RequestCancelNexusOperationExecutionRequest {
                            namespace: self.client.namespace(),
                            operation_id: input.operation_id,
                            run_id: input.run_id.unwrap_or_default(),
                            identity: self.client.identity(),
                            request_id: Uuid::new_v4().to_string(),
                            reason: input.reason,
                        });
                    input.rpc_options.apply_to(&mut request);
                    self.client
                        .clone()
                        .request_cancel_nexus_operation_execution(request)
                        .await?;
                    Ok(())
                }
                .boxed()
            }),
        )
        .await
    }

    /// Terminate the execution without waiting for the Nexus handler to finish.
    pub async fn terminate(&self) -> Result<(), NexusClientError> {
        self.terminate_with_options("", RpcOptions::default()).await
    }

    /// Terminate the execution with a recorded reason and per-call RPC controls.
    pub async fn terminate_with_options(
        &self,
        reason: impl Into<String>,
        options: RpcOptions,
    ) -> Result<(), NexusClientError> {
        interceptors::call_terminate_nexus_operation(
            self.client.client_interceptors(),
            interceptors::TerminateNexusOperationInput {
                operation_id: self.operation_id.clone(),
                run_id: self.run_id.clone(),
                reason: reason.into(),
                rpc_options: options,
            },
            Next::new(|input: interceptors::TerminateNexusOperationInput| {
                async move {
                    let mut request =
                        tonic::Request::new(TerminateNexusOperationExecutionRequest {
                            namespace: self.client.namespace(),
                            operation_id: input.operation_id,
                            run_id: input.run_id.unwrap_or_default(),
                            identity: self.client.identity(),
                            request_id: Uuid::new_v4().to_string(),
                            reason: input.reason,
                        });
                    input.rpc_options.apply_to(&mut request);
                    self.client
                        .clone()
                        .terminate_nexus_operation_execution(request)
                        .await?;
                    Ok(())
                }
                .boxed()
            }),
        )
        .await
    }

    /// Describe the execution, including codec-decoded input and outcome.
    pub async fn describe(&self) -> Result<NexusOperationExecutionDescription, NexusClientError> {
        self.describe_with_options(RpcOptions::default()).await
    }

    /// Describe the execution with per-call RPC controls.
    pub async fn describe_with_options(
        &self,
        options: RpcOptions,
    ) -> Result<NexusOperationExecutionDescription, NexusClientError> {
        interceptors::call_describe_nexus_operation(
            self.client.client_interceptors(),
            interceptors::DescribeNexusOperationInput {
                operation_id: self.operation_id.clone(),
                run_id: self.run_id.clone(),
                rpc_options: options,
            },
            Next::new(|input: interceptors::DescribeNexusOperationInput| {
                async move {
                    let mut request = tonic::Request::new(DescribeNexusOperationExecutionRequest {
                        namespace: self.client.namespace(),
                        operation_id: input.operation_id,
                        run_id: input.run_id.clone().unwrap_or_default(),
                        include_input: true,
                        include_outcome: true,
                        ..Default::default()
                    });
                    input.rpc_options.apply_to(&mut request);
                    let mut response = self
                        .client
                        .clone()
                        .describe_nexus_operation_execution(request)
                        .await?
                        .into_inner();
                    if response.run_id.is_empty()
                        || input
                            .run_id
                            .as_ref()
                            .is_some_and(|id| id != &response.run_id)
                    {
                        return Err(NexusClientError::MalformedResponse(
                            "describe returned a different run ID",
                        ));
                    }
                    let converter = self.client.data_converter();
                    retrieve_external_payloads(&mut response, converter, &context()).await?;
                    decode_payloads(&mut response, converter.codec(), &context()).await?;
                    Ok(NexusOperationExecutionDescription(response))
                }
                .boxed()
            }),
        )
        .await
    }
}

impl<Output: TemporalDeserializable + 'static> NexusOperationHandle<Output> {
    /// Wait for completion and decode the result with the configured data converter.
    pub async fn result(&self) -> Result<Output, NexusClientError> {
        self.result_with_options(RpcOptions::default()).await
    }

    /// Wait for completion with per-poll RPC controls.
    pub async fn result_with_options(
        &self,
        options: RpcOptions,
    ) -> Result<Output, NexusClientError> {
        let response = self.poll(NexusOperationWaitStage::Closed, options).await?;
        let converter = self.client.data_converter();
        match response.outcome {
            Some(Ok(value)) => {
                let [payload] = value
                    .payloads
                    .try_into()
                    .map_err(|_| PayloadConversionError::WrongEncoding)?;
                Ok(converter.payload_converter().from_payload(
                    &SerializationContext::new(&context(), converter.payload_converter()),
                    payload,
                )?)
            }
            Some(Err(source)) => Err(self.operation_error(response.run_id, source)),
            None => Err(NexusClientError::MalformedResponse(
                "closed execution has no outcome",
            )),
        }
    }

    /// Alias for [`Self::result`].
    pub async fn get_result(&self) -> Result<Output, NexusClientError> {
        self.result().await
    }
}
