//! This module implements traits defined in the client to dispatch a
//! WFT to a worker bypassing the server.
//! This enables latency optimizations such as Eager Workflow Start.

use crate::{
    abstractions::{MeteredPermitDealer, OwnedMeteredSemPermit},
    protosext::ValidPollWFTQResponse,
    worker::{WorkflowSlotKind, workflow::wft_poller::validate_wft},
};
use parking_lot::Mutex;
use slotmap::{DefaultKey, SlotMap};
use std::sync::Arc;
use temporalio_client::worker::Slot as SlotTrait;
use temporalio_common::{
    protos::temporal::api::workflowservice::v1::PollWorkflowTaskQueueResponse,
    worker::WorkerDeploymentOptions,
};
use tokio::sync::mpsc::UnboundedSender;
use tonic::Status;

type WFTStreamSender = UnboundedSender<
    Result<
        (
            ValidPollWFTQResponse,
            OwnedMeteredSemPermit<WorkflowSlotKind>,
        ),
        Status,
    >,
>;

// Client RPCs can outlive shutdown, so the Worker owns unaccepted permits.
type PendingSlots = Mutex<Option<SlotMap<DefaultKey, OwnedMeteredSemPermit<WorkflowSlotKind>>>>;

struct Slot {
    key: DefaultKey,
    pending: Arc<PendingSlots>,
    external_wft_tx: WFTStreamSender,
}

impl Drop for Slot {
    fn drop(&mut self) {
        // Permit release callbacks must not run while the reservation table is locked.
        let unused = self
            .pending
            .lock()
            .as_mut()
            .and_then(|slots| slots.remove(self.key));
        drop(unused);
    }
}

impl SlotTrait for Slot {
    fn schedule_wft(
        self: Box<Self>,
        task: PollWorkflowTaskQueueResponse,
    ) -> Result<(), anyhow::Error> {
        let wft = validate_wft(task)?;
        let sent = {
            let mut pending = self.pending.lock();
            let permit = pending
                .as_mut()
                .and_then(|slots| slots.remove(self.key))
                .ok_or_else(|| anyhow::anyhow!("Worker stopped accepting eager Workflow tasks"))?;
            // A concurrent close must see either the pending reservation or an already queued task.
            self.external_wft_tx.send(Ok((wft, permit)))
        };
        sent.map_err(|_| anyhow::anyhow!("Worker stopped accepting eager Workflow tasks"))
    }
}

#[derive(derive_more::Debug)]
#[debug("SlotProvider {{ namespace:{namespace}, task_queue: {task_queue} }}")]
pub(super) struct SlotProvider {
    namespace: String,
    task_queue: String,
    pending: Arc<PendingSlots>,
    wft_semaphore: MeteredPermitDealer<WorkflowSlotKind>,
    external_wft_tx: WFTStreamSender,
    deployment_options: Option<WorkerDeploymentOptions>,
}

impl SlotProvider {
    pub(super) fn new(
        namespace: String,
        task_queue: String,
        wft_semaphore: MeteredPermitDealer<WorkflowSlotKind>,
        external_wft_tx: WFTStreamSender,
        deployment_options: Option<WorkerDeploymentOptions>,
    ) -> Self {
        Self {
            namespace,
            task_queue,
            pending: Arc::new(Mutex::new(Some(SlotMap::new()))),
            wft_semaphore,
            external_wft_tx,
            deployment_options,
        }
    }
    pub(super) fn namespace(&self) -> &str {
        &self.namespace
    }
    pub(super) fn task_queue(&self) -> &str {
        &self.task_queue
    }
    pub(super) fn try_reserve_wft_slot(&self) -> Option<Box<dyn SlotTrait + Send>> {
        if self.pending.lock().is_none() {
            return None;
        }
        let permit = self.wft_semaphore.try_acquire_owned().ok()?;
        let key = self.pending.lock().as_mut()?.insert(permit);
        Some(Box::new(Slot {
            key,
            pending: self.pending.clone(),
            external_wft_tx: self.external_wft_tx.clone(),
        }))
    }

    pub(super) fn close(&self) {
        let unused = self.pending.lock().take();
        drop(unused);
    }
    pub(super) fn deployment_options(&self) -> Option<WorkerDeploymentOptions> {
        self.deployment_options.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::abstractions::tests::fixed_size_permit_dealer;
    use temporalio_common::protos::temporal::api::{
        common::v1::{WorkflowExecution, WorkflowType},
        history::v1::History,
        taskqueue::v1::TaskQueue,
    };
    use tokio::sync::mpsc::unbounded_channel;

    // make validate_wft() happy
    fn new_validatable_response() -> PollWorkflowTaskQueueResponse {
        PollWorkflowTaskQueueResponse {
            task_token: vec![1, 3, 3, 7],
            workflow_execution_task_queue: Some(TaskQueue::default()),
            workflow_execution: Some(WorkflowExecution::default()),
            workflow_type: Some(WorkflowType::default()),
            history: Some(History::default()),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn closing_keeps_accepted_eager_tasks_and_rejects_late_responses() {
        let wft_semaphore = fixed_size_permit_dealer(2);
        let (external_wft_tx, mut external_wft_rx) = unbounded_channel();

        let provider = SlotProvider::new(
            "my_namespace".to_string(),
            "my_queue".to_string(),
            wft_semaphore,
            external_wft_tx,
            None,
        );

        let slot = provider
            .try_reserve_wft_slot()
            .expect("failed to reserve slot");
        let late = provider.try_reserve_wft_slot().unwrap();
        slot.schedule_wft(new_validatable_response()).unwrap();
        provider.close();

        assert!(late.schedule_wft(new_validatable_response()).is_err());
        assert!(provider.try_reserve_wft_slot().is_none());
        let (task, _permit) = external_wft_rx.recv().await.unwrap().unwrap();
        assert_eq!(task.task_token.into_inner(), vec![1, 3, 3, 7]);
        assert!(external_wft_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn channel_closes_when_provider_drops() {
        let (external_wft_tx, mut external_wft_rx) = unbounded_channel();
        {
            let external_wft_tx = external_wft_tx;
            let wft_semaphore = fixed_size_permit_dealer(2);
            let provider = SlotProvider::new(
                "my_namespace".to_string(),
                "my_queue".to_string(),
                wft_semaphore,
                external_wft_tx,
                None,
            );
            assert!(provider.try_reserve_wft_slot().is_some());
        }
        assert!(external_wft_rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn unused_slots_reclaimed() {
        let wft_semaphore = fixed_size_permit_dealer(2);
        {
            let wft_semaphore = wft_semaphore.clone();
            let (external_wft_tx, _) = unbounded_channel();
            let provider = SlotProvider::new(
                "my_namespace".to_string(),
                "my_queue".to_string(),
                wft_semaphore.clone(),
                external_wft_tx,
                None,
            );
            let slot = provider.try_reserve_wft_slot();
            assert!(slot.is_some());
            assert_eq!(wft_semaphore.available_permits(), Some(1));
            // drop slot without using it
        }
        assert_eq!(wft_semaphore.available_permits(), Some(2));
    }
}
