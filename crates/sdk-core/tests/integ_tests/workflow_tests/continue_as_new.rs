use crate::common::{CoreWfStarter, SEARCH_ATTR_TXT};
use std::{sync::Arc, time::Duration};
use temporalio_client::WorkflowStartOptions;
use temporalio_common::{
    protos::temporal::api::{
        command::v1::command::Attributes,
        enums::v1::{
            CommandType, ContinueAsNewVersioningBehavior as ProtoContinueAsNewVersioningBehavior,
        },
        history::v1::history_event,
    },
    search_attributes::{SearchAttributeKey, SearchAttributes},
};
use temporalio_macros::{workflow, workflow_methods};
use temporalio_sdk::{
    ContinueAsNewOptions, ContinueAsNewVersioningBehavior, WorkflowContext, WorkflowResult,
};
use temporalio_sdk_core::{
    TunerHolder,
    replay::{DEFAULT_WORKFLOW_TYPE, canned_histories},
    test_help::MockPollCfg,
};

const SA_TXT: SearchAttributeKey<String> = SearchAttributeKey::text(SEARCH_ATTR_TXT);

#[workflow]
#[derive(Default)]
struct ContinueAsNewWf;

#[workflow_methods]
impl ContinueAsNewWf {
    #[run]
    async fn run(ctx: &mut WorkflowContext<Self>, run_ct: u8) -> WorkflowResult<()> {
        ctx.timer(Duration::from_millis(500)).await;
        if run_ct < 5 {
            ctx.continue_as_new(run_ct + 1, ContinueAsNewOptions::default())?;
        }
        Ok(())
    }
}

#[tokio::test]
async fn continue_as_new_happy_path() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"additional":[],"kind":"submitted"},"factory":"factory_continue_as_new_chain","id":"continue_as_new.chain","initial_roots":1,"instances":1,"workflow_sources":{},"workflows":["ContinueAsNewWf"]}"###,
    );
    let wf_name = "continue_as_new_happy_path";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<ContinueAsNewWf>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let capture_handle = worker
        .submit_workflow(
            ContinueAsNewWf::run,
            1u8,
            WorkflowStartOptions::new(task_queue, wf_name.to_string()).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    history_case
        .export(&starter, Some(capture_handle.info()))
        .await
        .unwrap();
}

#[workflow]
#[derive(Default)]
struct ContinueAsNewRandomWf;

#[workflow_methods]
impl ContinueAsNewRandomWf {
    #[run]
    async fn run(
        ctx: &mut WorkflowContext<Self>,
        previous_value: Option<u64>,
    ) -> WorkflowResult<(u64, u64)> {
        let value = ctx.random_stream("continue-as-new-test").random::<u64>();
        if ctx.info().continued_from_run_id().is_none() {
            ctx.continue_as_new(Some(value), ContinueAsNewOptions::default())?;
        }
        Ok((
            previous_value.expect("first run should pass its stream value"),
            value,
        ))
    }
}

#[tokio::test]
async fn continue_as_new_reseeds_named_random_streams() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"handle","handle":"handle"},"factory":"factory_continue_as_new_random","id":"continue_as_new.random_streams","initial_roots":1,"instances":1,"workflows":["ContinueAsNewRandomWf"]}"###,
    );
    let wf_name = "continue_as_new_reseeds_named_random_streams";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<ContinueAsNewRandomWf>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let handle = worker
        .submit_workflow(
            ContinueAsNewRandomWf::run,
            None,
            WorkflowStartOptions::new(task_queue, wf_name).build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    let (first_value, continued_value) = handle.get_result(Default::default()).await.unwrap();
    assert_ne!(
        first_value, continued_value,
        "continue-as-new should independently seed named streams"
    );
    history_case
        .export(&starter, Some(handle.info()))
        .await
        .unwrap();
}

#[tokio::test]
async fn continue_as_new_multiple_concurrent() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"loop","edits":[["\n    for name in wf_names.clone() {\n        worker\n","\n    let mut capture_roots = Vec::new();\n    for name in wf_names.clone() {\n        let capture_handle = worker\n"],["\n            .unwrap();\n    }\n    worker.run_until_done()","\n            .unwrap();\n        capture_roots.push((capture_handle.info().workflow_id.clone(), capture_handle.info().run_id.clone().expect(\"successful start has a run ID\")));\n    }\n    worker.run_until_done()"]],"iterator":"&capture_roots","binding":"(workflow_id, run_id)","workflow_id":"workflow_id","run_id":"run_id"},"factory":"factory_continue_as_new_chain","id":"continue_as_new.concurrent_chains","initial_roots":20,"instances":1,"workflows":["ContinueAsNewWf"]}"###,
    );
    let wf_name = "continue_as_new_multiple_concurrent";
    let mut starter = CoreWfStarter::new(wf_name);
    starter.sdk_config.max_cached_workflows = 5_usize;
    starter.set_core_tuner(Arc::new(TunerHolder::fixed_size(5, 1, 1, 1)));
    starter
        .sdk_config
        .register_workflow::<ContinueAsNewWf>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let wf_names = (1..=20).map(|i| format!("{wf_name}-{i}"));
    let mut capture_roots = Vec::new();
    for name in wf_names.clone() {
        let capture_handle = worker
            .submit_workflow(
                ContinueAsNewWf::run,
                1u8,
                WorkflowStartOptions::new(task_queue.clone(), name).build(),
            )
            .await
            .unwrap();
        capture_roots.push((
            capture_handle.info().workflow_id.clone(),
            capture_handle
                .info()
                .run_id
                .clone()
                .expect("successful start has a run ID"),
        ));
    }
    worker.run_until_done().await.unwrap();
    for (workflow_id, run_id) in &capture_roots {
        history_case
            .export_for_id(&starter, workflow_id, run_id)
            .await
            .unwrap();
    }
}

#[workflow]
#[derive(Default)]
struct WfWithTimer;

#[workflow_methods]
impl WfWithTimer {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    #[allow(
        unreachable_code,
        reason = "The trailing return is needed before Rust 1.100"
    )]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        ctx.timer(Duration::from_millis(500)).await;
        ctx.continue_as_new(
            (),
            ContinueAsNewOptions::builder()
                .initial_versioning_behavior(ContinueAsNewVersioningBehavior::AutoUpgrade)
                .build(),
        )?;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn wf_completing_with_continue_as_new() {
    let t = canned_histories::timer_then_continue_as_new("1");
    let mut mock_cfg = MockPollCfg::from_hist_builder(t);
    mock_cfg.completion_asserts_from_expectations(|mut asserts| {
        asserts
            .then(|wft| {
                assert_eq!(wft.commands.len(), 1);
                assert_matches!(wft.commands[0].command_type(), CommandType::StartTimer);
            })
            .then(move |wft| {
                assert_eq!(wft.commands.len(), 1);
                assert_matches!(
                    wft.commands[0].command_type(),
                    CommandType::ContinueAsNewWorkflowExecution
                );
                assert_matches!(
                    wft.commands[0].attributes.as_ref().unwrap(),
                    Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(can_attrs)
                        if can_attrs.initial_versioning_behavior == ProtoContinueAsNewVersioningBehavior::AutoUpgrade as i32
                );
            });
    });

    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options.register_workflow::<WfWithTimer>().unwrap();
    });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct ContinueAsNewSuggestedWf;

#[workflow_methods]
impl ContinueAsNewSuggestedWf {
    #[run(name = DEFAULT_WORKFLOW_TYPE)]
    #[allow(
        unreachable_code,
        reason = "The trailing return is needed before Rust 1.100"
    )]
    async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
        // First WFT: flag should be false
        assert!(!ctx.continue_as_new_suggested());
        assert!(!ctx.target_worker_deployment_version_changed());
        ctx.timer(Duration::from_millis(500)).await;
        // Second WFT: flag should be true (set on WFT started event 8)
        assert!(ctx.continue_as_new_suggested());
        assert!(ctx.target_worker_deployment_version_changed());
        ctx.continue_as_new((), ContinueAsNewOptions::default())?;
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(crate::CloudTestExclusionReason::DoesNotUseServer)]
#[tokio::test]
async fn continue_as_new_suggested_flag_exposed() {
    let mut t = canned_histories::timer_then_continue_as_new("1");
    // Modify the second WFT started event (event 8) to suggest continue-as-new
    t.modify_event(8, |he| {
        if let Some(history_event::Attributes::WorkflowTaskStartedEventAttributes(ref mut attrs)) =
            he.attributes
        {
            attrs.suggest_continue_as_new = true;
            attrs.target_worker_deployment_version_changed = true;
        }
    });

    let mock_cfg = MockPollCfg::from_hist_builder(t);
    let mut worker = crate::common::build_fake_sdk_with_options(mock_cfg, |options| {
        options
            .register_workflow::<ContinueAsNewSuggestedWf>()
            .unwrap();
    });
    worker.run().await.unwrap();
}

#[workflow]
#[derive(Default)]
struct ClearSearchAttrsOnContinueAsNewWf;

#[workflow_methods]
impl ClearSearchAttrsOnContinueAsNewWf {
    #[run(name = "clear_search_attrs_on_continue_as_new")]
    async fn run(ctx: &mut WorkflowContext<Self>, first_run: bool) -> WorkflowResult<()> {
        if first_run {
            let mut opts = ContinueAsNewOptions::default();
            opts.search_attributes = Some(SearchAttributes::default());
            ctx.continue_as_new(false, opts)?;
        }

        assert!(ctx.search_attributes().is_empty());
        Ok(())
    }
}

#[temporalio_macros::cloud_test_exclusion(
    crate::CloudTestExclusionReason::RequiresCloudProvisioning,
    "Uses a custom search attribute that isolated Cloud CI does not provision."
)]
#[tokio::test]
async fn clear_search_attributes_on_continue_as_new() {
    let history_case = crate::common::HistoryCase::new(
        r###"{"capture":{"kind":"submitted","additional":[]},"factory":"factory_continue_as_new_clear_search","id":"continue_as_new.clear_search_attributes","initial_roots":1,"instances":1,"workflows":["ClearSearchAttrsOnContinueAsNewWf"]}"###,
    );
    let wf_name = "clear_search_attrs_on_continue_as_new";
    let mut starter = CoreWfStarter::new(wf_name);
    starter
        .sdk_config
        .register_workflow::<ClearSearchAttrsOnContinueAsNewWf>()
        .unwrap();
    let mut worker = starter.worker().await;

    let task_queue = starter.get_task_queue().to_owned();
    let capture_handle = worker
        .submit_workflow(
            ClearSearchAttrsOnContinueAsNewWf::run,
            true,
            WorkflowStartOptions::new(task_queue, wf_name.to_string())
                .search_attributes(SearchAttributes::new([SA_TXT.value_set("hello".into())]))
                .build(),
        )
        .await
        .unwrap();
    worker.run_until_done().await.unwrap();
    history_case
        .export(&starter, Some(capture_handle.info()))
        .await
        .unwrap();
}
