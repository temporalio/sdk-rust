//! Handle for completing activities asynchronously via a client.

use crate::{
    CompleteAsyncActivityInput, FailAsyncActivityInput, HeartbeatAsyncActivityInput,
    NamespacedClient, Next, ReportAsyncActivityCancellationInput, RpcOptions, TemporalClientValue,
    errors::AsyncActivityError, grpc::WorkflowService, interceptors,
};
use futures_util::future::BoxFuture;
use temporalio_common::{
    data_converters::{
        ActivitySerializationContext, SerializationContext, SerializationContextData,
        TemporalSerializable,
    },
    error::{ApplicationFailure, OutgoingActivityError, OutgoingError},
    external_storage::{StoreTarget, store_external_payloads},
    payload_visitor::encode_payloads,
    protos::{
        TaskToken,
        temporal::api::{
            common::v1::Payloads,
            nexus::v1::PropagatedSerializationContext,
            workflowservice::v1::{
                RecordActivityTaskHeartbeatByIdRequest, RecordActivityTaskHeartbeatByIdResponse,
                RecordActivityTaskHeartbeatRequest, RecordActivityTaskHeartbeatResponse,
                RespondActivityTaskCanceledByIdRequest, RespondActivityTaskCanceledRequest,
                RespondActivityTaskCompletedByIdRequest, RespondActivityTaskCompletedRequest,
                RespondActivityTaskFailedByIdRequest, RespondActivityTaskFailedRequest,
            },
        },
    },
};
use tonic::IntoRequest;

async fn encode_optional_value(
    value: Option<Box<dyn TemporalClientValue>>,
    data_converter: &temporalio_common::data_converters::DataConverter,
    context_data: &SerializationContextData,
) -> Result<Option<Payloads>, AsyncActivityError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let unencoded_payloads = {
        let payload_converter = data_converter.payload_converter();
        let context = SerializationContext::new(context_data, payload_converter);
        value.serialize_payloads(&context)?
    };
    drop(value);
    let payloads = data_converter
        .codec()
        .encode(context_data, unencoded_payloads)
        .await?;
    Ok(Some(Payloads { payloads }))
}

/// The key proxies route activity RPCs by: the owning workflow, or the activity itself when it is
/// standalone. Matches the Go SDK.
fn activity_resource_id(workflow_id: &str, activity_id: &str) -> String {
    if !workflow_id.is_empty() {
        format!("workflow:{workflow_id}")
    } else if !activity_id.is_empty() {
        format!("activity:{activity_id}")
    } else {
        String::new()
    }
}

/// Identifies an async activity for completion outside a worker.
#[derive(Debug, Clone)]
pub enum ActivityIdentifier {
    /// Identify activity by its task token
    TaskToken(TaskToken),
    /// Identify workflow activity by workflow and activity IDs.
    ByIdWorkflow {
        /// ID of the workflow that scheduled this activity.
        workflow_id: String,
        /// Run ID of the workflow (optional - if not provided, targets the latest run).
        run_id: String,
        /// ID of the activity to complete.
        activity_id: String,
    },
    /// Identify standalone activity by activity ID.
    ByIdStandalone {
        /// ID of the activity to complete.
        activity_id: String,
        /// Run ID of the activity (optional - if not provided, targets the latest run).
        run_id: String,
    },
}

impl ActivityIdentifier {
    /// Create an identifier from a task token.
    pub fn from_task_token(token: TaskToken) -> Self {
        Self::TaskToken(token)
    }

    /// Create an identifier from workflow and activity IDs. Use an empty run id to target the
    /// latest workflow execution.
    pub fn by_id_workflow(
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        activity_id: impl Into<String>,
    ) -> Self {
        Self::ByIdWorkflow {
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            activity_id: activity_id.into(),
        }
    }

    /// Create an identifier from standalone activity ID. Use an empty run id to target the
    /// latest activity execution.
    pub fn by_id_standalone(activity_id: impl Into<String>, run_id: impl Into<String>) -> Self {
        Self::ByIdStandalone {
            activity_id: activity_id.into(),
            run_id: run_id.into(),
        }
    }

    /// Returns tuple of (workflow_id, run_id, activity_id).
    fn into_parts(self) -> Option<(String, String, String)> {
        match self {
            Self::TaskToken(_) => None,
            Self::ByIdWorkflow {
                workflow_id,
                run_id,
                activity_id,
            } => Some((workflow_id, run_id, activity_id)),
            Self::ByIdStandalone {
                activity_id,
                run_id,
            } => Some((String::new(), run_id, activity_id)),
        }
    }
}

/// Handle for completing activities asynchronously (outside the worker).
pub struct AsyncActivityHandle<CT> {
    client: CT,
    identifier: ActivityIdentifier,
    nexus_context: Option<PropagatedSerializationContext>,
}

impl<CT> AsyncActivityHandle<CT> {
    /// Create a new async activity handle.
    pub fn new(client: CT, identifier: ActivityIdentifier) -> Self {
        Self {
            client,
            identifier,
            nexus_context: None,
        }
    }

    /// Return a handle which identifies the original Nexus operation in activity reporting RPCs.
    pub fn with_nexus_serialization_context(
        mut self,
        context: PropagatedSerializationContext,
    ) -> Self {
        self.nexus_context = Some(context);
        self
    }

    /// Get the identifier for this activity.
    pub fn identifier(&self) -> &ActivityIdentifier {
        &self.identifier
    }

    /// Get a reference to the underlying client.
    pub fn client(&self) -> &CT {
        &self.client
    }
}

impl<CT: WorkflowService + NamespacedClient + Clone> AsyncActivityHandle<CT> {
    /// Complete the activity with a successful result.
    pub async fn complete<T>(
        &self,
        result: Option<T>,
        rpc_options: RpcOptions,
    ) -> Result<(), AsyncActivityError>
    where
        T: TemporalSerializable + Send + 'static,
    {
        interceptors::call_complete_async_activity(
            self.client.client_interceptors(),
            CompleteAsyncActivityInput::new(self.identifier.clone(), result, rpc_options),
            Next::new({
                let mut client = self.client.clone();
                let nexus_context = self.nexus_context.clone();
                move |input: CompleteAsyncActivityInput| -> BoxFuture<
                    '_,
                    Result<(), AsyncActivityError>,
                > {
                    Box::pin(async move {
                        let (identifier, result, rpc_options) = input.into_parts();
                        let context_data = SerializationContextData::Activity(ActivitySerializationContext::new());
                        let result = encode_optional_value(result, client.data_converter(), &context_data).await?;
                        if let ActivityIdentifier::TaskToken(token) = identifier {
                            let mut request = RespondActivityTaskCompletedRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                task_token: token.into_inner(),
                                result,
                                identity: client.identity(),
                                namespace: client.namespace(),
                                ..Default::default()
                            };
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), None).await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            WorkflowService::respond_activity_task_completed(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?;
                        } else {
                            let (workflow_id, run_id, activity_id) = identifier.into_parts().unwrap();
                            let resource_id = activity_resource_id(&workflow_id, &activity_id);
                            let mut request = RespondActivityTaskCompletedByIdRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                namespace: client.namespace(),
                                workflow_id,
                                run_id,
                                activity_id,
                                result,
                                identity: client.identity(),
                                resource_id,
                            };
                            let target = StoreTarget::activity_by_id(
                                &request.namespace,
                                &request.workflow_id,
                                &request.run_id,
                                &request.activity_id,
                            );
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), Some(target))
                                .await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            WorkflowService::respond_activity_task_completed_by_id(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?;
                        }
                        Ok(())
                    })
                }
            }),
        )
        .await
    }

    /// Fail the activity with a failure.
    pub async fn fail<E, T>(
        &self,
        failure: E,
        last_heartbeat_details: Option<T>,
        rpc_options: RpcOptions,
    ) -> Result<(), AsyncActivityError>
    where
        E: Into<ApplicationFailure>,
        T: TemporalSerializable + Send + 'static,
    {
        interceptors::call_fail_async_activity(
            self.client.client_interceptors(),
            FailAsyncActivityInput::new(
                self.identifier.clone(),
                failure.into(),
                last_heartbeat_details,
                rpc_options,
            ),
            Next::new({
                let mut client = self.client.clone();
                let nexus_context = self.nexus_context.clone();
                move |input: FailAsyncActivityInput| -> BoxFuture<
                    '_,
                    Result<(), AsyncActivityError>,
                > {
                    Box::pin(async move {
                        let (identifier, application_failure, details, rpc_options) =
                            input.into_parts();
                        let context_data = SerializationContextData::Activity(ActivitySerializationContext::new());
                        let data_converter = client.data_converter().clone();
                        let mut failure = data_converter.to_failure(
                            &context_data,
                            OutgoingError::Activity(OutgoingActivityError::Application(Box::new(
                                application_failure,
                            ))),
                        );
                        encode_payloads(
                            &mut failure,
                            data_converter.codec(),
                            &context_data,
                        )
                        .await?;
                        let last_heartbeat_details =
                            encode_optional_value(details, &data_converter, &context_data).await?;
                        if let ActivityIdentifier::TaskToken(token) = identifier {
                            let mut request = RespondActivityTaskFailedRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                task_token: token.into_inner(),
                                failure: Some(failure),
                                identity: client.identity(),
                                namespace: client.namespace(),
                                last_heartbeat_details,
                                ..Default::default()
                            };
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), None).await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            WorkflowService::respond_activity_task_failed(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?;
                        } else {
                            let (workflow_id, run_id, activity_id) = identifier.into_parts().unwrap();
                            let resource_id = activity_resource_id(&workflow_id, &activity_id);
                            let mut request = RespondActivityTaskFailedByIdRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                namespace: client.namespace(),
                                workflow_id,
                                run_id,
                                activity_id,
                                failure: Some(failure),
                                identity: client.identity(),
                                last_heartbeat_details,
                                resource_id,
                                ..Default::default()
                            };
                            let target = StoreTarget::activity_by_id(
                                &request.namespace,
                                &request.workflow_id,
                                &request.run_id,
                                &request.activity_id,
                            );
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), Some(target))
                                .await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            WorkflowService::respond_activity_task_failed_by_id(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?;
                        }
                        Ok(())
                    })
                }
            }),
        )
        .await
    }

    /// Reports the activity as canceled.
    pub async fn report_cancelation<T>(
        &self,
        details: Option<T>,
        rpc_options: RpcOptions,
    ) -> Result<(), AsyncActivityError>
    where
        T: TemporalSerializable + Send + 'static,
    {
        interceptors::call_report_async_activity_cancellation(
            self.client.client_interceptors(),
            ReportAsyncActivityCancellationInput::new(
                self.identifier.clone(),
                details,
                rpc_options,
            ),
            Next::new({
                let mut client = self.client.clone();
                let nexus_context = self.nexus_context.clone();
                move |input: ReportAsyncActivityCancellationInput| -> BoxFuture<
                    '_,
                    Result<(), AsyncActivityError>,
                > {
                    Box::pin(async move {
                        let (identifier, details, rpc_options) = input.into_parts();
                        let context_data = SerializationContextData::Activity(ActivitySerializationContext::new());
                        let details = encode_optional_value(details, client.data_converter(), &context_data).await?;
                        if let ActivityIdentifier::TaskToken(token) = identifier {
                            let mut request = RespondActivityTaskCanceledRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                task_token: token.into_inner(),
                                details,
                                identity: client.identity(),
                                namespace: client.namespace(),
                                ..Default::default()
                            };
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), None).await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            WorkflowService::respond_activity_task_canceled(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?;
                        } else {
                            let (workflow_id, run_id, activity_id) = identifier.into_parts().unwrap();
                            let resource_id = activity_resource_id(&workflow_id, &activity_id);
                            let mut request = RespondActivityTaskCanceledByIdRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                namespace: client.namespace(),
                                workflow_id,
                                run_id,
                                activity_id,
                                details,
                                identity: client.identity(),
                                resource_id,
                                ..Default::default()
                            };
                            let target = StoreTarget::activity_by_id(
                                &request.namespace,
                                &request.workflow_id,
                                &request.run_id,
                                &request.activity_id,
                            );
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), Some(target))
                                .await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            WorkflowService::respond_activity_task_canceled_by_id(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?;
                        }
                        Ok(())
                    })
                }
            }),
        )
        .await
    }

    /// Record a heartbeat for the activity.
    ///
    /// Heartbeats let the server know the activity is still running and can carry
    /// progress information. The response indicates if cancellation has been requested.
    pub async fn heartbeat<T>(
        &self,
        details: Option<T>,
        rpc_options: RpcOptions,
    ) -> Result<ActivityHeartbeatResponse, AsyncActivityError>
    where
        T: TemporalSerializable + Send + 'static,
    {
        interceptors::call_heartbeat_async_activity(
            self.client.client_interceptors(),
            HeartbeatAsyncActivityInput::new(self.identifier.clone(), details, rpc_options),
            Next::new({
                let mut client = self.client.clone();
                let nexus_context = self.nexus_context.clone();
                move |input: HeartbeatAsyncActivityInput| -> BoxFuture<
                    '_,
                    Result<ActivityHeartbeatResponse, AsyncActivityError>,
                > {
                    Box::pin(async move {
                        let (identifier, details, rpc_options) = input.into_parts();
                        let context_data = SerializationContextData::Activity(ActivitySerializationContext::new());
                        let details = encode_optional_value(details, client.data_converter(), &context_data).await?;
                        if let ActivityIdentifier::TaskToken(token) = identifier {
                            let mut request = RecordActivityTaskHeartbeatRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                task_token: token.into_inner(),
                                details,
                                identity: client.identity(),
                                namespace: client.namespace(),
                                resource_id: Default::default(),
                            };
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), None).await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            let response = WorkflowService::record_activity_task_heartbeat(
                                &mut client,
                                request,
                            )
                            .await
                            .map_err(AsyncActivityError::from_status)?
                            .into_inner();
                            Ok(ActivityHeartbeatResponse::from(response))
                        } else {
                            let (workflow_id, run_id, activity_id) = identifier.into_parts().unwrap();
                            let resource_id = activity_resource_id(&workflow_id, &activity_id);
                            let mut request = RecordActivityTaskHeartbeatByIdRequest {
                                propagated_nexus_serialization_context: nexus_context,
                                namespace: client.namespace(),
                                workflow_id,
                                run_id,
                                activity_id,
                                details,
                                identity: client.identity(),
                                resource_id,
                            };
                            let target = StoreTarget::activity_by_id(
                                &request.namespace,
                                &request.workflow_id,
                                &request.run_id,
                                &request.activity_id,
                            );
                            store_external_payloads(&mut request, client.data_converter(), &context_data, &client.namespace(), Some(target))
                                .await?;
                            let mut request = request.into_request();
                            rpc_options.apply_to(&mut request);
                            let response =
                                WorkflowService::record_activity_task_heartbeat_by_id(
                                    &mut client,
                                    request,
                                )
                                .await
                                .map_err(AsyncActivityError::from_status)?
                                .into_inner();
                            Ok(ActivityHeartbeatResponse::from(response))
                        }
                    })
                }
            }),
        )
        .await
    }
}

/// Response from a heartbeat call.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ActivityHeartbeatResponse {
    /// True if the activity has been asked to cancel itself.
    pub cancel_requested: bool,
    /// True if the activity is paused.
    pub activity_paused: bool,
    /// True if the activity was reset.
    pub activity_reset: bool,
}

impl From<RecordActivityTaskHeartbeatResponse> for ActivityHeartbeatResponse {
    fn from(resp: RecordActivityTaskHeartbeatResponse) -> Self {
        Self {
            cancel_requested: resp.cancel_requested,
            activity_paused: resp.activity_paused,
            activity_reset: resp.activity_reset,
        }
    }
}

impl From<RecordActivityTaskHeartbeatByIdResponse> for ActivityHeartbeatResponse {
    fn from(resp: RecordActivityTaskHeartbeatByIdResponse) -> Self {
        Self {
            cancel_requested: resp.cancel_requested,
            activity_paused: resp.activity_paused,
            activity_reset: resp.activity_reset,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use rstest::rstest;
    use std::sync::Arc;
    use temporalio_common::protos::temporal::api::workflowservice::v1::{
        RespondActivityTaskCanceledByIdResponse, RespondActivityTaskCompletedByIdResponse,
        RespondActivityTaskFailedByIdResponse,
    };
    use tonic::{Request, Response, Status};

    #[derive(Clone, Default)]
    struct RecordingClient {
        sent: Arc<Mutex<Vec<(&'static str, String)>>>,
    }

    impl NamespacedClient for RecordingClient {
        fn namespace(&self) -> String {
            "test-namespace".to_owned()
        }

        fn identity(&self) -> String {
            "test-identity".to_owned()
        }
    }

    impl WorkflowService for RecordingClient {
        fn respond_activity_task_completed_by_id(
            &mut self,
            request: Request<RespondActivityTaskCompletedByIdRequest>,
        ) -> BoxFuture<'_, Result<Response<RespondActivityTaskCompletedByIdResponse>, Status>>
        {
            self.sent
                .lock()
                .push(("completed", request.into_inner().resource_id));
            Box::pin(async { Ok(Response::new(Default::default())) })
        }

        fn respond_activity_task_failed_by_id(
            &mut self,
            request: Request<RespondActivityTaskFailedByIdRequest>,
        ) -> BoxFuture<'_, Result<Response<RespondActivityTaskFailedByIdResponse>, Status>>
        {
            self.sent
                .lock()
                .push(("failed", request.into_inner().resource_id));
            Box::pin(async { Ok(Response::new(Default::default())) })
        }

        fn respond_activity_task_canceled_by_id(
            &mut self,
            request: Request<RespondActivityTaskCanceledByIdRequest>,
        ) -> BoxFuture<'_, Result<Response<RespondActivityTaskCanceledByIdResponse>, Status>>
        {
            self.sent
                .lock()
                .push(("canceled", request.into_inner().resource_id));
            Box::pin(async { Ok(Response::new(Default::default())) })
        }

        fn record_activity_task_heartbeat_by_id(
            &mut self,
            request: Request<RecordActivityTaskHeartbeatByIdRequest>,
        ) -> BoxFuture<'_, Result<Response<RecordActivityTaskHeartbeatByIdResponse>, Status>>
        {
            self.sent
                .lock()
                .push(("heartbeat", request.into_inner().resource_id));
            Box::pin(async { Ok(Response::new(Default::default())) })
        }
    }

    #[rstest]
    #[case::workflow_activity(
        ActivityIdentifier::by_id_workflow("wf-1", "", "act-1"),
        "workflow:wf-1"
    )]
    #[case::standalone_activity(
        ActivityIdentifier::by_id_standalone("act-1", ""),
        "activity:act-1"
    )]
    #[tokio::test]
    async fn by_id_requests_carry_resource_id(
        #[case] identifier: ActivityIdentifier,
        #[case] expected: &str,
    ) {
        let client = RecordingClient::default();
        let handle = AsyncActivityHandle::new(client.clone(), identifier);

        handle
            .complete(None::<()>, RpcOptions::default())
            .await
            .unwrap();
        handle
            .fail(
                ApplicationFailure::new(anyhow::anyhow!("boom")),
                None::<()>,
                RpcOptions::default(),
            )
            .await
            .unwrap();
        handle
            .report_cancelation(None::<()>, RpcOptions::default())
            .await
            .unwrap();
        handle
            .heartbeat(None::<()>, RpcOptions::default())
            .await
            .unwrap();

        assert_eq!(
            *client.sent.lock(),
            [
                ("completed", expected.to_owned()),
                ("failed", expected.to_owned()),
                ("canceled", expected.to_owned()),
                ("heartbeat", expected.to_owned()),
            ]
        );
    }
}
