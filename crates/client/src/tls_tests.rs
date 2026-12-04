use crate::{Connection, ConnectionOptions, TlsOptions, grpc::WorkflowService};
use http::{Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Bytes, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rcgen::generate_simple_self_signed;
use std::{convert::Infallible, sync::Arc, time::Duration};
use temporalio_common::protos::temporal::api::workflowservice::v1::GetSystemInfoRequest;
use tokio::net::TcpListener;
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        NamedGroup, ServerConfig, SupportedProtocolVersion,
        crypto::{SupportedKxGroup, aws_lc_rs},
        pki_types::PrivatePkcs8KeyDer,
        version::{TLS12, TLS13},
    },
};
use tonic::IntoRequest;

#[rstest::rstest]
#[case::prefers_hybrid(None, &TLS13, NamedGroup::X25519MLKEM768)]
#[case::x25519_fallback(Some(aws_lc_rs::kx_group::X25519), &TLS13, NamedGroup::X25519)]
#[case::p256_fallback(Some(aws_lc_rs::kx_group::SECP256R1), &TLS13, NamedGroup::secp256r1)]
#[case::p384_fallback(Some(aws_lc_rs::kx_group::SECP384R1), &TLS13, NamedGroup::secp384r1)]
#[case::tls12_fallback(Some(aws_lc_rs::kx_group::SECP384R1), &TLS12, NamedGroup::secp384r1)]
#[tokio::test]
async fn tls_negotiates_hybrid_with_classical_fallback(
    #[case] only_group: Option<&'static dyn SupportedKxGroup>,
    #[case] version: &'static SupportedProtocolVersion,
    #[case] expected_group: NamedGroup,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        let identity = generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let mut provider = aws_lc_rs::default_provider();
        provider.kx_groups = only_group.map_or_else(
            || {
                vec![
                    aws_lc_rs::kx_group::X25519,
                    aws_lc_rs::kx_group::X25519MLKEM768,
                ]
            },
            |group| vec![group],
        );
        let mut server_config = ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![identity.cert.der().clone()],
                PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der()).into(),
            )
            .unwrap();
        server_config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = TlsAcceptor::from(Arc::new(server_config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let stream = acceptor.accept(stream).await.unwrap();
            let tls = stream.get_ref().1;
            assert_eq!(tls.protocol_version(), Some(version.version));
            assert_eq!(
                tls.negotiated_key_exchange_group().unwrap().name(),
                expected_group
            );
            hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(
                    TokioIo::new(stream),
                    service_fn(
                        |request: hyper::Request<hyper::body::Incoming>| async move {
                            assert_eq!(
                                request.uri().path(),
                                "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo"
                            );
                            Ok::<_, Infallible>(
                                Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/grpc")
                                    .header("grpc-status", "0")
                                    .body(Full::new(Bytes::from_static(&[0; 5])))
                                    .unwrap(),
                            )
                        },
                    ),
                )
                .await
                .unwrap();
        });
        let mut connection = Connection::connect(
            ConnectionOptions::new(format!("https://{addr}").parse::<url::Url>().unwrap())
                .tls_options(
                    TlsOptions::builder()
                        .domain("localhost".to_owned())
                        .server_root_ca_cert(identity.cert.pem().into_bytes())
                        .build(),
                )
                .build(),
        )
        .await
        .unwrap();
        connection
            .get_system_info(GetSystemInfoRequest::default().into_request())
            .await
            .unwrap();
        drop(connection);
        server.await.unwrap();
    })
    .await
    .expect("TLS handshake and RPCs must complete");
}
