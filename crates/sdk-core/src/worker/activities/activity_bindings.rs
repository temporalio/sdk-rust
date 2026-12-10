use parking_lot::RwLock;
use std::{borrow::Borrow, sync::Arc};
use temporalio_client::worker::WorkerHeartbeatGroup;
use temporalio_common::protos::{TaskToken, temporal::api::worker::v1::task_binding::Operation};
use uuid::Uuid;

/// Reports which activity task attempts this worker is responsible for to its heartbeat group, so
/// the server can reschedule them if the group's heartbeat lease expires.
pub(crate) struct ActivityBindings {
    worker_instance_key: Uuid,
    group: RwLock<Arc<WorkerHeartbeatGroup>>,
}

impl ActivityBindings {
    pub(crate) fn new(worker_instance_key: Uuid, group: Arc<WorkerHeartbeatGroup>) -> Self {
        Self {
            worker_instance_key,
            group: RwLock::new(group),
        }
    }

    /// The worker received the attempt, whether or not lang has picked it up yet.
    pub(crate) fn received(&self, task_token: &[u8]) {
        self.record(Operation::Add, task_token);
    }

    /// The worker is no longer responsible for the attempt's outcome.
    pub(crate) fn released(&self, task_token: &TaskToken) {
        self.record(Operation::Remove, task_token.borrow());
    }

    /// Start or stop recording changes, following whether the namespace supports them.
    pub(crate) fn set_enabled(&self, enabled: bool) {
        self.group.read().set_bindings_enabled(enabled);
    }

    /// Point future changes at the group of a replacement client.
    pub(crate) fn set_group(&self, group: Arc<WorkerHeartbeatGroup>) {
        *self.group.write() = group;
    }

    fn record(&self, operation: Operation, task_token: &[u8]) {
        if task_token.is_empty() {
            return;
        }
        self.group
            .read()
            .record(self.worker_instance_key, operation, task_token.to_vec());
    }
}
