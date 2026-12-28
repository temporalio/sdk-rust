use crate::common::CoreWfStarter;
use temporalio_client::{
    NamespacedClient, WorkflowDescribeOptions, WorkflowExecutionInfo, WorkflowStartOptions,
};
use temporalio_common::protos::{
    coresdk::FromJsonPayloadExt,
    temporal::api::{
        command::v1::{Command, command},
        enums::v1::EventType,
    },
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{MemoValue, WorkflowContext, WorkflowResult};
use temporalio_sdk_core::{
    replay::{DEFAULT_WORKFLOW_TYPE, TestHistoryBuilder},
    test_help::MockPollCfg,
};
use uuid::Uuid;

static FIELD_A: &str = "cat_name";
static FIELD_B: &str = "cute_level";
static REMOVED_FIELD: &str = "temporary";

#[workflow]
#[derive(Default)]
struct MemoUpserter;

#[workflow_methods]
impl MemoUpserter {
    #[run(name = "can_upsert_memo")]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.upsert_memo([
            (FIELD_A, Some(MemoValue::new("enchi".to_string()))),
            (FIELD_B, Some(MemoValue::new(9001))),
            (REMOVED_FIELD, Some(MemoValue::new(true))),
        ])?;
        assert_eq!(ctx.memo().get::<bool>(REMOVED_FIELD)?, Some(true));

        ctx.upsert_memo([(REMOVED_FIELD, None)])?;
        assert!(!ctx.memo().contains_key(REMOVED_FIELD));
        Ok(())
    }
}

#[tokio::test]
async fn sends_modify_wf_props() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"edits":[["\n    worker.run_until_done().await.unwrap();","\n    let capture_run_id = run_id.clone();\n    worker.run_until_done().await.unwrap();"]],"kind":"executions","roots":[["wf_id.to_string()","capture_run_id"]]},"factory":"factory_properties_memo","id":"properties.memo","initial_roots":1,"instances":1,"workflow_sources":{},"workflows":["MemoUpserter"]}"###,
    );
    let wf_name = "can_upsert_memo";
    let wf_id = Uuid::new_v4();
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<MemoUpserter>()
        .unwrap();
    let mut worker = starter.worker().await;
    let task_queue = starter.get_task_queue().to_owned();
    let run_id = worker
        .submit_wf(
            wf_name,
            vec![],
            WorkflowStartOptions::new(task_queue, wf_id.to_string()).build(),
        )
        .await
        .unwrap();
    let capture_run_id = run_id.clone();
    worker.run_until_done().await.unwrap();

    let client = starter.get_core_client().await;
    let description = WorkflowExecutionInfo::builder()
        .namespace(client.namespace())
        .workflow_id(wf_id.to_string())
        .maybe_run_id(Some(run_id))
        .build()
        .bind_untyped(client.clone())
        .describe(WorkflowDescribeOptions::default())
        .await
        .unwrap();
    assert_eq!(
        description.memo().get::<String>(FIELD_A).unwrap(),
        Some("enchi".to_string())
    );
    assert_eq!(
        description.memo().get::<usize>(FIELD_B).unwrap(),
        Some(9001)
    );
    assert!(!description.memo().contains_key(REMOVED_FIELD));
    history_case
        .export_for_id(&starter, &wf_id.to_string(), &capture_run_id)
        .await
        .unwrap();
}

#[workflow]
#[derive(Default)]
struct ModifyPropsWf;

#[workflow_methods]
impl ModifyPropsWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.upsert_memo([
            ("foo", Some(MemoValue::new(1_u8))),
            ("bar", Some(MemoValue::new(2_u8))),
        ])?;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn workflow_modify_props() {
    let mut t = TestHistoryBuilder::default();
    t.add_by_type(EventType::WorkflowExecutionStarted);
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let (k1, k2) = ("foo", "bar");

    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts.then(|wft| {
            assert_matches!(
                wft.commands.as_slice(),
                [Command {
                    attributes: Some(
                        command::Attributes::ModifyWorkflowPropertiesCommandAttributes(msg)
                    ),
                    ..
                }, ..] => {
                    let fields = &msg.upserted_memo.as_ref().unwrap().fields;
                    let payload1 = fields.get(k1).unwrap();
                    let payload2 = fields.get(k2).unwrap();
                    assert_eq!(u8::from_json_payload(payload1).unwrap(), 1);
                    assert_eq!(u8::from_json_payload(payload2).unwrap(), 2);
                    assert_eq!(fields.len(), 2);
                }
            );
        });
    });

    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options.register_workflow::<ModifyPropsWf>().unwrap();
    });
    worker.run().await.unwrap();
}
