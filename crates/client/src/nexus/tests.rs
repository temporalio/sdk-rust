use super::*;
use crate::{
    ClientInterceptor, ClientOptions, ConnectionOptions,
    callback_based::{CallbackBasedGrpcService, GrpcRequest, GrpcSuccessResponse},
    interceptors::{StartNexusOperationInput, StartNexusOperationOutput},
    test_helpers::XorCodec,
};
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use prost::Message;
use std::sync::Arc;
use temporalio_common::{
    data_converters::{DataConverter, DefaultFailureConverter, PayloadCodec, PayloadConverter},
    error::IncomingError,
    protos::temporal::api::{
        common::v1::Payload,
        failure::v1::{
            ApplicationFailureInfo, CanceledFailureInfo, Failure, NexusHandlerFailureInfo,
            failure::FailureInfo,
        },
        nexus::v1::NexusOperationExecutionInfo,
        workflowservice::v1::{
            CountNexusOperationExecutionsResponse, ListNexusOperationExecutionsResponse,
            PollNexusOperationExecutionResponse, RequestCancelNexusOperationExecutionResponse,
            StartNexusOperationExecutionResponse, count_nexus_operation_executions_response,
            describe_nexus_operation_execution_response,
        },
    },
    search_attributes::SearchAttributeKey,
};

#[nexus_rpc::service]
trait Payments {
    #[operation]
    fn charge(input: String) -> String;
}

async fn client(
    callback: impl Fn(GrpcRequest) -> Vec<u8> + Send + Sync + 'static,
    converter: DataConverter,
    interceptors: Vec<Arc<dyn ClientInterceptor>>,
) -> Client {
    let mut options = ConnectionOptions::new("http://localhost:7233".parse::<url::Url>().unwrap())
        .dns_load_balancing(None)
        .service_override(CallbackBasedGrpcService {
            callback: Arc::new(move |request| {
                let proto = callback(request);
                Box::pin(async move {
                    Ok(GrpcSuccessResponse {
                        headers: Default::default(),
                        proto,
                    })
                })
            }),
        })
        .identity("test-client")
        .build();
    options.skip_get_system_info = true;
    Client::connect(
        options,
        ClientOptions::new("test-namespace")
            .data_converter(converter)
            .client_interceptors(interceptors)
            .build(),
    )
    .await
    .unwrap()
}

struct Headers;

impl ClientInterceptor for Headers {
    fn start_nexus_operation<'a>(
        &'a self,
        mut input: StartNexusOperationInput,
        next: Next<
            'a,
            StartNexusOperationInput,
            BoxFuture<'a, Result<StartNexusOperationOutput, NexusClientError>>,
        >,
    ) -> BoxFuture<'a, Result<StartNexusOperationOutput, NexusClientError>> {
        input.headers.insert("trace".into(), "span".into());
        next.run(input)
    }
}

struct CheckedCodec(Arc<Mutex<(usize, usize)>>);

impl PayloadCodec for CheckedCodec {
    fn encode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        assert!(matches!(context, SerializationContextData::Nexus(_)));
        self.0.lock().0 += 1;
        XorCodec.encode(context, payloads)
    }

    fn decode(
        &self,
        context: &SerializationContextData,
        payloads: Vec<Payload>,
    ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
        assert!(matches!(context, SerializationContextData::Nexus(_)));
        self.0.lock().1 += 1;
        XorCodec.decode(context, payloads)
    }
}

#[rstest::rstest]
#[tokio::test]
async fn request_codec_and_run_pinned_result(#[values(false, true)] latest_run: bool) {
    let converter = PayloadConverter::default();
    let plain = converter
        .to_payload(
            &SerializationContext::new(&context(), &converter),
            &"order".to_owned(),
        )
        .unwrap();
    let encoded = XorCodec
        .encode(&context(), vec![plain.clone()])
        .await
        .unwrap()
        .pop()
        .unwrap();
    let calls = Arc::new(Mutex::new((0, 0)));
    let poll_count = Arc::new(Mutex::new(0));
    let client = client(
        {
            let poll_count = poll_count.clone();
            move |request| match request.rpc.as_str() {
                "StartNexusOperationExecution" => {
                    assert_eq!(request.headers.get("call-meta").unwrap(), "value");
                    let request =
                        StartNexusOperationExecutionRequest::decode(request.proto).unwrap();
                    assert_eq!(
                        (&*request.namespace, &*request.identity),
                        ("test-namespace", "test-client")
                    );
                    assert_eq!(
                        (&*request.endpoint, &*request.service, &*request.operation),
                        ("endpoint", "Payments", "charge")
                    );
                    assert_eq!(request.operation_id, "charge-123");
                    assert!(!request.request_id.is_empty());
                    assert_eq!(request.input, Some(encoded.clone()));
                    assert_eq!(request.nexus_header["trace"], "span");
                    assert_eq!(request.schedule_to_close_timeout.unwrap().seconds, 60);
                    assert_eq!(
                        request.id_conflict_policy,
                        NexusOperationIdConflictPolicy::UseExisting as i32
                    );
                    assert_eq!(request.search_attributes.unwrap().indexed_fields.len(), 1);
                    StartNexusOperationExecutionResponse {
                        run_id: "run-1".into(),
                        started: false,
                    }
                    .encode_to_vec()
                }
                "PollNexusOperationExecution" => {
                    let request =
                        PollNexusOperationExecutionRequest::decode(request.proto).unwrap();
                    let mut count = poll_count.lock();
                    assert_eq!(
                        (&*request.operation_id, &*request.run_id),
                        (
                            "charge-123",
                            if latest_run && *count == 0 {
                                ""
                            } else {
                                "run-1"
                            }
                        )
                    );
                    assert_eq!(request.wait_stage, NexusOperationWaitStage::Closed as i32);
                    *count += 1;
                    PollNexusOperationExecutionResponse {
                        run_id: "run-1".into(),
                        wait_stage: if *count == 1 {
                            NexusOperationWaitStage::Started
                        } else {
                            NexusOperationWaitStage::Closed
                        } as i32,
                        outcome: (*count == 2).then(|| Outcome::Result(encoded.clone())),
                        ..Default::default()
                    }
                    .encode_to_vec()
                }
                other => panic!("unexpected RPC {other}"),
            }
        },
        DataConverter::new(
            PayloadConverter::default(),
            DefaultFailureConverter::default(),
            CheckedCodec(calls.clone()),
        ),
        vec![Arc::new(Headers)],
    )
    .await;
    let mut rpc_options = RpcOptions::default();
    rpc_options.metadata.insert("call-meta", "value").unwrap();
    let payments = client.nexus_client(Payments, "endpoint");
    let handle = payments
        .start(
            Payments::charge,
            "order".into(),
            NexusOperationStartOptions::new("charge-123")
                .schedule_to_close_timeout(Duration::from_secs(60))
                .id_conflict_policy(NexusOperationIdConflictPolicy::UseExisting)
                .search_attributes(SearchAttributes::new([SearchAttributeKey::keyword(
                    "order",
                )
                .value_set("123".into())]))
                .rpc_options(rpc_options)
                .build(),
        )
        .await
        .unwrap();
    assert_eq!(handle.operation_id(), "charge-123");
    assert_eq!(handle.run_id(), Some("run-1"));
    let resumed = client
        .get_nexus_operation_handle::<String>(
            handle.operation_id(),
            (!latest_run).then(|| handle.run_id().unwrap().to_owned()),
        )
        .unwrap();
    assert_eq!(resumed.result().await.unwrap(), "order");
    assert_eq!(*poll_count.lock(), 2);
    assert_eq!(*calls.lock(), (1, 1));
}

#[tokio::test]
async fn start_and_describe_apply_codec_to_json_ui_metadata() {
    let converter = PayloadConverter::default();
    let plain = converter
        .to_payload(
            &SerializationContext::new(&context(), &converter),
            &"order".to_owned(),
        )
        .unwrap();
    let encoded = XorCodec
        .encode(&context(), vec![plain.clone()])
        .await
        .unwrap()
        .pop()
        .unwrap();
    let encoded_metadata = Arc::new(Mutex::new(None));
    let calls = Arc::new(Mutex::new((0, 0)));
    let client = client(
        {
            let encoded_metadata = encoded_metadata.clone();
            move |request| {
                if request.rpc == "StartNexusOperationExecution" {
                    let request =
                        StartNexusOperationExecutionRequest::decode(request.proto).unwrap();
                    let metadata = request.user_metadata.unwrap();
                    for payload in [
                        metadata.summary.as_ref().unwrap(),
                        metadata.details.as_ref().unwrap(),
                    ] {
                        assert_eq!(payload, &encoded);
                    }
                    *encoded_metadata.lock() = Some(metadata);
                    return StartNexusOperationExecutionResponse {
                        run_id: "run".into(),
                        started: true,
                    }
                    .encode_to_vec();
                }
                assert_eq!(request.rpc, "DescribeNexusOperationExecution");
                let request =
                    DescribeNexusOperationExecutionRequest::decode(request.proto).unwrap();
                assert!(request.include_input && request.include_outcome);
                assert_eq!(
                    (&*request.operation_id, &*request.run_id),
                    ("operation", "run")
                );
                DescribeNexusOperationExecutionResponse {
                    run_id: "run".into(),
                    info: Some(NexusOperationExecutionInfo {
                        user_metadata: encoded_metadata.lock().take(),
                        ..Default::default()
                    }),
                    input: Some(encoded.clone()),
                    outcome: Some(
                        describe_nexus_operation_execution_response::Outcome::Result(
                            encoded.clone(),
                        ),
                    ),
                    ..Default::default()
                }
                .encode_to_vec()
            }
        },
        DataConverter::new(
            PayloadConverter::default(),
            DefaultFailureConverter::default(),
            CheckedCodec(calls.clone()),
        ),
        vec![],
    )
    .await;
    let handle = client
        .nexus_client(Payments, "endpoint")
        .start(
            Payments::charge,
            "order".into(),
            NexusOperationStartOptions::new("operation")
                .static_summary("order")
                .static_details("order")
                .build(),
        )
        .await
        .unwrap();
    let description = handle.describe().await.unwrap();
    let response = description.raw();
    assert_eq!(response.input, Some(plain.clone()));
    assert_eq!(
        response.outcome,
        Some(describe_nexus_operation_execution_response::Outcome::Result(plain.clone())),
    );
    let metadata = response
        .info
        .as_ref()
        .unwrap()
        .user_metadata
        .as_ref()
        .unwrap();
    assert_eq!(metadata.summary.as_ref(), Some(&plain));
    assert_eq!(metadata.details.as_ref(), Some(&plain));
    assert_eq!(*calls.lock(), (3, 4));
}

#[tokio::test]
async fn cancellation_retains_failure_and_targets_exact_run() {
    let failure = Failure {
        message: "cancelled by caller".into(),
        failure_info: Some(FailureInfo::CanceledFailureInfo(
            CanceledFailureInfo::default(),
        )),
        ..Default::default()
    };
    let client = client(
        {
            let failure = failure.clone();
            move |request| match request.rpc.as_str() {
                "RequestCancelNexusOperationExecution" => {
                    let request =
                        RequestCancelNexusOperationExecutionRequest::decode(request.proto).unwrap();
                    assert_eq!(
                        (&*request.operation_id, &*request.run_id, &*request.reason),
                        ("operation", "run", "stop")
                    );
                    assert!(!request.request_id.is_empty());
                    RequestCancelNexusOperationExecutionResponse {}.encode_to_vec()
                }
                "PollNexusOperationExecution" => PollNexusOperationExecutionResponse {
                    run_id: "run".into(),
                    wait_stage: NexusOperationWaitStage::Closed as i32,
                    outcome: Some(Outcome::Failure(failure.clone())),
                    ..Default::default()
                }
                .encode_to_vec(),
                other => panic!("unexpected RPC {other}"),
            }
        },
        DataConverter::default(),
        vec![],
    )
    .await;
    let handle = client
        .get_nexus_operation_handle::<RawValue>("operation", Some("run".into()))
        .unwrap();
    handle
        .cancel_with_options("stop", RpcOptions::default())
        .await
        .unwrap();
    let NexusClientError::Operation {
        operation_id,
        run_id,
        source,
    } = handle.result().await.unwrap_err()
    else {
        panic!("expected operation failure")
    };
    assert_eq!(
        (operation_id.as_str(), run_id.as_str()),
        ("operation", "run")
    );
    assert!(source.as_cancelled().is_some());
    assert_eq!(source.operation_failure().unwrap().failure(), &failure);
}

#[tokio::test]
async fn failure_retains_handler_and_application_causes() {
    let client = client(
        |request| {
            assert_eq!(request.rpc, "PollNexusOperationExecution");
            let request = PollNexusOperationExecutionRequest::decode(request.proto).unwrap();
            assert!(request.run_id.is_empty());
            PollNexusOperationExecutionResponse {
                run_id: "run".into(),
                wait_stage: NexusOperationWaitStage::Closed as i32,
                outcome: Some(Outcome::Failure(Failure {
                    message: "handler rejected the input".into(),
                    failure_info: Some(FailureInfo::NexusHandlerFailureInfo(
                        NexusHandlerFailureInfo {
                            r#type: "BAD_REQUEST".into(),
                            ..Default::default()
                        },
                    )),
                    cause: Some(Box::new(Failure {
                        message: "amount must be positive".into(),
                        failure_info: Some(FailureInfo::ApplicationFailureInfo(
                            ApplicationFailureInfo::default(),
                        )),
                        ..Default::default()
                    })),
                    ..Default::default()
                })),
                ..Default::default()
            }
            .encode_to_vec()
        },
        DataConverter::default(),
        vec![],
    )
    .await;
    let handle = client
        .get_nexus_operation_handle::<RawValue>("operation", None)
        .unwrap();
    let NexusClientError::Operation { source, run_id, .. } = handle.result().await.unwrap_err()
    else {
        panic!("expected operation failure");
    };
    assert_eq!(run_id, "run");
    let Some(IncomingError::NexusHandler(handler)) = source.operation_failure().unwrap().cause()
    else {
        panic!("expected a Nexus handler error");
    };
    let Some(IncomingError::Application(application)) = handler.cause() else {
        panic!("expected an application error");
    };
    assert_eq!(
        application.failure().unwrap().message,
        "amount must be positive"
    );
}

#[tokio::test]
async fn rejects_run_drift_and_missing_terminal_outcome() {
    let client = client(
        move |request| {
            let request = PollNexusOperationExecutionRequest::decode(request.proto).unwrap();
            PollNexusOperationExecutionResponse {
                run_id: if request.operation_id == "drift" {
                    "new-run"
                } else {
                    "run"
                }
                .into(),
                wait_stage: NexusOperationWaitStage::Closed as i32,
                ..Default::default()
            }
            .encode_to_vec()
        },
        DataConverter::default(),
        vec![],
    )
    .await;
    for id in ["drift", "missing-outcome"] {
        let handle = client
            .get_nexus_operation_handle::<RawValue>(id, Some("run".into()))
            .unwrap();
        assert!(matches!(
            handle.result().await,
            Err(NexusClientError::MalformedResponse(_))
        ));
    }
}

#[tokio::test]
async fn visibility_lists_across_empty_pages_and_preserves_count_groups() {
    let client = client(
        |request| match request.rpc.as_str() {
            "ListNexusOperationExecutions" => {
                assert_eq!(request.headers["call-meta"], "value");
                let request = ListNexusOperationExecutionsRequest::decode(request.proto).unwrap();
                assert_eq!(request.namespace, "test-namespace");
                assert_eq!(request.query, "Service = 'Payments'");
                assert_eq!(request.page_size, 1);
                let (id, next_page_token) = match request.next_page_token.as_slice() {
                    b"" => (Some("first"), b"page-2".to_vec()),
                    b"page-2" => (None, b"page-3".to_vec()),
                    b"page-3" => (Some("last"), vec![]),
                    token => panic!("unexpected page token {token:?}"),
                };
                ListNexusOperationExecutionsResponse {
                    operations: id
                        .map(|id| NexusOperationExecutionListInfo {
                            operation_id: id.into(),
                            ..Default::default()
                        })
                        .into_iter()
                        .collect(),
                    next_page_token,
                }
                .encode_to_vec()
            }
            "CountNexusOperationExecutions" => {
                assert_eq!(request.headers["call-meta"], "value");
                let request = CountNexusOperationExecutionsRequest::decode(request.proto).unwrap();
                assert_eq!(request.namespace, "test-namespace");
                assert_eq!(request.query, "GROUP BY ExecutionStatus");
                CountNexusOperationExecutionsResponse {
                    count: 2,
                    groups: vec![
                        count_nexus_operation_executions_response::AggregationGroup {
                            count: 2,
                            group_values: vec![Payload {
                                data: b"\"Completed\"".to_vec(),
                                ..Default::default()
                            }],
                        },
                    ],
                }
                .encode_to_vec()
            }
            other => panic!("unexpected RPC {other}"),
        },
        DataConverter::default(),
        vec![],
    )
    .await;
    let mut rpc_options = RpcOptions::default();
    rpc_options.metadata.insert("call-meta", "value").unwrap();
    let ids: Vec<_> = client
        .list_nexus_operations(
            "Service = 'Payments'",
            NexusOperationListOptions::builder()
                .page_size(1)
                .rpc_options(rpc_options.clone())
                .build(),
        )
        .map_ok(|execution| execution.operation_id().to_owned())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(ids, ["first", "last"]);
    let count = client
        .count_nexus_operations(
            "GROUP BY ExecutionStatus",
            NexusOperationCountOptions::builder()
                .rpc_options(rpc_options)
                .build(),
        )
        .await
        .unwrap();
    assert_eq!(count.count, 2);
    assert_eq!(count.groups[0].count, 2);
    assert_eq!(count.groups[0].values.payloads[0].data, b"\"Completed\"");
}
