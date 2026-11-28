use std::{env, path::PathBuf};

#[cfg(feature = "vendored-protox")]
use prost::Message;
use tonic_prost_build::Config;

static ALWAYS_SERDE: &str = "#[cfg_attr(not(feature = \"serde_serialize\"), \
                               derive(::serde::Serialize, ::serde::Deserialize))]";

static SERDE_ATTR: &str =
    "#[cfg_attr(feature = \"serde_serialize\", derive(::serde::Serialize, ::serde::Deserialize))]";

/// Package prefixes that get conditional serde derive via type_attribute.
/// Packages under `temporal.api` are listed individually to exclude the pbjson packages
/// (temporal.api.common, temporal.api.enums, temporal.api.failure), which get their
/// Serialize/Deserialize impls from generated .serde.rs files.
///
/// If you add a new proto package, add its prefix here unless it is also
/// added to the pbjson_build list below.
const SERDE_DERIVE_PREFIXES: &[&str] = &[
    ".coresdk",
    ".grpc",
    ".temporal.api.activity",
    ".temporal.api.batch",
    ".temporal.api.callback",
    ".temporal.api.cloud",
    ".temporal.api.command",
    ".temporal.api.compute",
    ".temporal.api.deployment",
    ".temporal.api.filter",
    ".temporal.api.history",
    ".temporal.api.namespace",
    ".temporal.api.nexus",
    ".temporal.api.nexusoperation",
    ".temporal.api.nexusservices",
    ".temporal.api.operatorservice",
    ".temporal.api.protocol",
    ".temporal.api.query",
    ".temporal.api.replication",
    ".temporal.api.rules",
    ".temporal.api.schedule",
    ".temporal.api.stream",
    ".temporal.api.streamservice",
    ".temporal.api.taskqueue",
    ".temporal.api.testservice",
    ".temporal.api.update",
    ".temporal.api.version",
    ".temporal.api.worker",
    ".temporal.api.workflow",
    ".temporal.api.workflowservice",
];

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=./protos");
    let out = PathBuf::from(env::var("OUT_DIR").unwrap());
    let descriptor_file = out.join("descriptors.bin");
    println!("cargo:descriptor_path={}", descriptor_file.display());
    let protos = &[
        "./protos/local/temporal/sdk/core/core_interface.proto",
        "./protos/api_upstream/temporal/api/sdk/v1/external_storage.proto",
        "./protos/api_upstream/temporal/api/sdk/v1/workflow_metadata.proto",
        "./protos/api_upstream/temporal/api/sdk/v1/stream.proto",
        "./protos/api_upstream/temporal/api/workflowservice/v1/service.proto",
        "./protos/api_upstream/temporal/api/nexusservices/workerservice/v1/request_response.proto",
        "./protos/api_upstream/temporal/api/operatorservice/v1/service.proto",
        "./protos/api_upstream/temporal/api/streamservice/v1/request_response.proto",
        "./protos/api_upstream/temporal/api/errordetails/v1/message.proto",
        "./protos/api_cloud_upstream/temporal/api/cloud/cloudservice/v1/service.proto",
        "./protos/testsrv_upstream/temporal/api/testservice/v1/service.proto",
        "./protos/grpc/health/v1/health.proto",
        "./protos/google/rpc/status.proto",
    ];
    let includes = &[
        "./protos/api_upstream",
        "./protos/api_cloud_upstream",
        "./protos/local",
        "./protos/testsrv_upstream",
        "./protos/grpc",
        "./protos",
    ];
    let mut builder = tonic_prost_build::configure()
        // Workflow guests need message structs, while the native common crate enables this
        // feature to preserve the generated clients it re-exports today.
        .build_server(false)
        .build_client(env::var_os("CARGO_FEATURE_GRPC_CLIENTS").is_some())
        // Make conversions easier for some types
        .type_attribute(
            "temporal.api.history.v1.HistoryEvent.attributes",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "temporal.api.history.v1.History",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "temporal.api.command.v1.Command.attributes",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "temporal.api.common.v1.WorkflowType",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "temporal.api.common.v1.Header",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "temporal.api.common.v1.Memo",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "temporal.api.enums.v1.SignalExternalWorkflowExecutionFailedCause",
            "#[derive(::derive_more::Display)]",
        )
        .type_attribute(
            "temporal.api.enums.v1.CancelExternalWorkflowExecutionFailedCause",
            "#[derive(::derive_more::Display)]",
        )
        .type_attribute(
            "coresdk.workflow_commands.WorkflowCommand.variant",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.workflow_commands.QueryResult.variant",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.workflow_activation.workflow_activation_job",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.workflow_activation.WorkflowActivationJob.variant",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.workflow_completion.WorkflowActivationCompletion.status",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.activity_result.ActivityExecutionResult.status",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.activity_result.ActivityResolution.status",
            "#[derive(::derive_more::From)]",
        )
        .type_attribute(
            "coresdk.activity_task.ActivityCancelReason",
            "#[derive(::derive_more::Display)]",
        )
        .type_attribute("coresdk.Task.variant", "#[derive(::derive_more::From)]")
        .type_attribute(
            "coresdk.workflow_commands.WorkflowCommand.variant",
            "#[derive(::derive_more::Display)]",
        )
        .field_attribute(
            "temporal.api.streamservice.v1.ReadRecordsRequest.after_offset",
            r#"#[cfg_attr(feature = "serde_serialize", serde(alias = "from_offset"))]"#,
        )
        // All external data is useful to be able to JSON serialize, so it can render in web UI
        .type_attribute(".coresdk.external_data", ALWAYS_SERDE)
        .field_attribute(
            "coresdk.external_data.LocalActivityMarkerData.complete_time",
            "#[serde(with = \"sdk_helpers::opt_timestamp\")]",
        )
        .field_attribute(
            "coresdk.external_data.LocalActivityMarkerData.original_schedule_time",
            "#[serde(with = \"sdk_helpers::opt_timestamp\")]",
        )
        .field_attribute(
            "coresdk.external_data.LocalActivityMarkerData.backoff",
            "#[serde(with = \"sdk_helpers::opt_duration\")]",
        )
        // A person reads a Stream marker's JSON in the web UI, so an offset or a digest is hex.
        .field_attribute(
            "coresdk.external_data.StreamAppendOffsets.first_offset",
            "#[serde(with = \"sdk_helpers::hex_bytes\")]",
        )
        .field_attribute(
            "coresdk.external_data.StreamAppendOffsets.last_offset",
            "#[serde(with = \"sdk_helpers::hex_bytes\")]",
        )
        .field_attribute(
            "coresdk.workflow_commands.ReadStream.after_offset",
            r#"#[cfg_attr(feature = "serde_serialize", serde(alias = "from_offset"))]"#,
        )
        // History retains the original JSON key so workers can replay each other's markers.
        .field_attribute(
            "coresdk.external_data.StreamReadResult.after_offset",
            r#"#[serde(rename = "from_offset", with = "sdk_helpers::hex_bytes")]"#,
        )
        .field_attribute(
            "coresdk.external_data.StreamReadPage.digest",
            "#[serde(with = \"sdk_helpers::hex_bytes\")]",
        )
        .field_attribute(
            "coresdk.external_data.StreamReadPage.last_offset",
            "#[serde(with = \"sdk_helpers::hex_bytes\")]",
        )
        .skip_debug(["temporal.api.common.v1.Payload"]);

    for prefix in SERDE_DERIVE_PREFIXES {
        builder = builder.type_attribute(*prefix, SERDE_ATTR);
    }
    // A Stream marker's JSON has its `oneof` cases in snake case. This attribute is added after the
    // loop above, which adds the serde derive. A serde attribute before the derive is a warning.
    builder = builder.type_attribute(
        "coresdk.external_data.StreamAppendResult.result",
        "#[serde(rename_all = \"snake_case\")]",
    );
    builder = builder.type_attribute(
        "coresdk.external_data.StreamReadResult.result",
        "#[serde(rename_all = \"snake_case\")]",
    );

    #[cfg(feature = "vendored-protox")]
    {
        let descriptors = protox::compile(protos, includes)?;
        std::fs::write(&descriptor_file, descriptors.encode_to_vec())?;
        builder = builder.skip_protoc_run();
    }

    builder
        .file_descriptor_set_path(&descriptor_file)
        .compile_with_config(
            {
                let mut c = Config::new();
                c.enable_type_names();
                c
            },
            protos,
            includes,
        )?;

    // TODO [rust-sdk-branch]: support normal JSON and proto JSON serialization
    let descriptors = std::fs::read(&descriptor_file)?;
    pbjson_build::Builder::new()
        .register_descriptors(&descriptors)?
        .build(&[
            ".temporal.api.failure",
            ".temporal.api.common",
            ".temporal.api.enums",
            ".temporal.api.sdk",
        ])?;

    // Workflow arguments can contain ProtoJSON written before the cursor was renamed.
    // pbjson does not expose field aliases. Extend only this request's generated input match.
    let sdk_serde = out.join("temporal.api.sdk.v1.serde.rs");
    let mut code = std::fs::read_to_string(&sdk_serde)?;
    let start = code
        .find("impl<'de> serde::Deserialize<'de> for ReadRecordsRequest {")
        .ok_or("Missing SDK ReadRecordsRequest deserializer")?;
    let (body, _) = code[start..]
        .split_once("\n}")
        .ok_or("Incomplete SDK ReadRecordsRequest deserializer")?;
    let field = body
        .find(r#""afterOffset" | "after_offset" => Ok(GeneratedField::AfterOffset)"#)
        .ok_or("Missing SDK ReadRecordsRequest.after_offset input names")?;
    code.insert_str(start + field, r#""fromOffset" | "from_offset" | "#);
    std::fs::write(sdk_serde, code)?;

    Ok(())
}
