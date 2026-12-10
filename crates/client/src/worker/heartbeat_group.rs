use parking_lot::Mutex;
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};
use temporalio_common::protos::temporal::api::{
    enums::v1::WorkerStatus,
    worker::v1::{
        HeartbeatVersion, TaskBinding, TaskBindingDelta, WorkerActivityInfo, WorkerHeartbeat,
        task_binding::Operation, worker_activity_info::Report,
    },
};
use uuid::Uuid;

/// Protocol state for one worker heartbeat group: the request version, the last acknowledgment,
/// and each worker's activity binding changes the server has not yet acknowledged.
///
/// Owned by the connection's [super::ClientWorkerSet] rather than by any worker, so the version
/// sequence survives the shared heartbeat worker being torn down and recreated, and a worker's
/// unacknowledged changes are kept for the group's next request after it unregisters.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct WorkerHeartbeatGroup {
    state: Mutex<GroupState>,
}

#[derive(Debug, Default)]
struct GroupState {
    bindings_enabled: bool,
    /// The API allows one request at a time per group. When the last worker leaves, the old
    /// heartbeat loop can still be finishing a request when a new worker starts another loop.
    report_outstanding: bool,
    /// Version of the last request sent, assigned by Core. Increases even when a request fails.
    last_version: i64,
    /// Opaque token the server returned in its last `ACCEPTED` response, sent back to it on every
    /// request.
    last_ack_token: Vec<u8>,
    workers: HashMap<Uuid, WorkerBindings>,
}

#[derive(Debug, Default)]
struct WorkerBindings {
    /// Changes not yet covered by an `ACCEPTED` response, in the order they happened. Every
    /// request resends all of them, so they keep accumulating until the server acknowledges one.
    unacked: VecDeque<TaskBinding>,
    /// Set when the worker unregisters with changes still unacknowledged. With no heartbeat of its
    /// own, its changes are sent in a `SHUTDOWN` heartbeat the group adds, and the entry is removed
    /// once they are acknowledged.
    departed: bool,
}

impl WorkerHeartbeatGroup {
    /// Start or stop recording binding changes and versioning heartbeat requests.
    ///
    /// Disabling drops unacknowledged changes. The version and ack token are kept, so versions keep
    /// increasing if bindings are enabled again.
    pub fn set_bindings_enabled(&self, enabled: bool) {
        let mut state = self.state.lock();
        state.bindings_enabled = enabled;
        if !enabled {
            state.workers.clear();
        }
    }

    /// Append a binding change for a worker. Ignored while bindings are disabled.
    pub fn record(&self, worker_instance_key: Uuid, operation: Operation, task_token: Vec<u8>) {
        let mut state = self.state.lock();
        if !state.bindings_enabled {
            return;
        }
        state
            .workers
            .entry(worker_instance_key)
            .or_default()
            .unacked
            .push_back(TaskBinding {
                operation: operation as i32,
                task_token,
            });
    }

    /// Mark a worker as unregistered. Its unacknowledged changes are included in the group's later
    /// requests until the server acknowledges them.
    pub fn worker_departed(&self, worker_instance_key: Uuid) {
        let mut state = self.state.lock();
        // Workers with no recorded changes have no entry.
        let Some(worker) = state.workers.get_mut(&worker_instance_key) else {
            return;
        };
        if worker.unacked.is_empty() {
            state.workers.remove(&worker_instance_key);
        } else {
            worker.departed = true;
        }
    }

    /// Start the next binding report, using the group's next version.
    ///
    /// Returns `None` while bindings are disabled or the previous report is still in flight. Send
    /// that heartbeat without a version or binding changes.
    pub fn prepare_report(self: &Arc<Self>) -> Option<BindingReport> {
        let mut state = self.state.lock();
        if !state.bindings_enabled || state.report_outstanding {
            return None;
        }
        state.report_outstanding = true;
        state.last_version += 1;
        let version = HeartbeatVersion {
            current_version: state.last_version,
            last_ack_token: state.last_ack_token.clone(),
        };
        let workers = state
            .workers
            .iter()
            .filter(|(_, worker)| !worker.unacked.is_empty())
            .map(|(key, worker)| {
                (
                    *key,
                    PendingDelta {
                        bindings: worker.unacked.iter().cloned().collect(),
                        sent: worker.unacked.len(),
                        departed: worker.departed,
                    },
                )
            })
            .collect();
        Some(BindingReport {
            group: self.clone(),
            version,
            workers,
        })
    }
}

/// The binding portion of one heartbeat request.
#[doc(hidden)]
#[derive(Debug)]
pub struct BindingReport {
    group: Arc<WorkerHeartbeatGroup>,
    version: HeartbeatVersion,
    workers: HashMap<Uuid, PendingDelta>,
}

#[derive(Debug)]
struct PendingDelta {
    bindings: Vec<TaskBinding>,
    sent: usize,
    departed: bool,
}

impl BindingReport {
    /// The version to send with this request.
    pub fn version(&self) -> HeartbeatVersion {
        self.version.clone()
    }

    /// Attach each worker's changes to its heartbeat, and add a shutdown heartbeat for each
    /// unregistered worker that still has unacknowledged changes.
    pub fn attach(&mut self, heartbeats: &mut Vec<WorkerHeartbeat>) {
        let mut attached = HashMap::with_capacity(self.workers.len());
        for heartbeat in heartbeats.iter_mut() {
            let Ok(key) = Uuid::parse_str(&heartbeat.worker_instance_key) else {
                continue;
            };
            if let Some(mut delta) = self.workers.remove(&key) {
                heartbeat.activity_info = Some(delta.take_info());
                attached.insert(key, delta);
            }
        }
        for (key, mut delta) in self.workers.drain() {
            // A registered worker has no heartbeat here if it started, and recorded its first
            // changes, after the heartbeat callbacks ran. Leaving it out of the report keeps
            // its changes unacked, so the next request carries them.
            if !delta.departed {
                continue;
            }
            heartbeats.push(WorkerHeartbeat {
                worker_instance_key: key.to_string(),
                status: WorkerStatus::Shutdown as i32,
                activity_info: Some(delta.take_info()),
                ..Default::default()
            });
            attached.insert(key, delta);
        }
        self.workers = attached;
    }

    /// Record that the server durably accepted this report, dropping the changes it carried.
    pub fn accept(self, ack_token: Vec<u8>) {
        let mut state = self.group.state.lock();
        state.last_ack_token = ack_token;
        for (key, delta) in &self.workers {
            let Some(worker) = state.workers.get_mut(key) else {
                continue;
            };
            // Changes recorded while this request was in flight sit behind the ones it carried.
            let sent = delta.sent.min(worker.unacked.len());
            worker.unacked.drain(..sent);
        }
        state
            .workers
            .retain(|_, worker| !worker.departed || !worker.unacked.is_empty());
    }
}

impl Drop for BindingReport {
    fn drop(&mut self) {
        self.group.state.lock().report_outstanding = false;
    }
}

impl PendingDelta {
    fn take_info(&mut self) -> WorkerActivityInfo {
        WorkerActivityInfo {
            report: Some(Report::Delta(TaskBindingDelta {
                bindings: std::mem::take(&mut self.bindings),
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn heartbeat_for(key: Uuid) -> WorkerHeartbeat {
        WorkerHeartbeat {
            worker_instance_key: key.to_string(),
            ..Default::default()
        }
    }

    fn sent_bindings(heartbeat: &WorkerHeartbeat) -> Vec<(Operation, Vec<u8>)> {
        let Some(WorkerActivityInfo {
            report: Some(Report::Delta(delta)),
        }) = &heartbeat.activity_info
        else {
            return vec![];
        };
        delta
            .bindings
            .iter()
            .map(|b| (b.operation(), b.task_token.clone()))
            .collect()
    }

    fn enabled_group() -> Arc<WorkerHeartbeatGroup> {
        let group = Arc::new(WorkerHeartbeatGroup::default());
        group.set_bindings_enabled(true);
        group
    }

    fn send(
        group: &Arc<WorkerHeartbeatGroup>,
        keys: &[Uuid],
    ) -> (BindingReport, Vec<WorkerHeartbeat>) {
        let mut report = group.prepare_report().unwrap();
        let mut heartbeats = keys.iter().map(|k| heartbeat_for(*k)).collect();
        report.attach(&mut heartbeats);
        (report, heartbeats)
    }

    #[test]
    fn disabled_group_sends_no_version_and_records_nothing() {
        let group = Arc::new(WorkerHeartbeatGroup::default());
        let worker = Uuid::new_v4();
        group.record(worker, Operation::Add, b"a".to_vec());
        assert!(group.prepare_report().is_none());

        group.set_bindings_enabled(true);
        let (_, heartbeats) = send(&group, &[worker]);
        assert!(heartbeats[0].activity_info.is_none());
    }

    #[test]
    fn unacknowledged_changes_are_resent_until_accepted() {
        let group = enabled_group();
        let worker = Uuid::new_v4();

        group.record(worker, Operation::Add, b"a".to_vec());
        let (first, heartbeats) = send(&group, &[worker]);
        assert_eq!(first.version().current_version, 1);
        assert!(first.version().last_ack_token.is_empty());
        assert_eq!(
            sent_bindings(&heartbeats[0]),
            [(Operation::Add, b"a".to_vec())]
        );
        // The request failed.
        drop(first);

        // The unacknowledged add is resent ahead of newer changes, including the removal of
        // that same task.
        group.record(worker, Operation::Remove, b"a".to_vec());
        group.record(worker, Operation::Add, b"b".to_vec());
        let (second, heartbeats) = send(&group, &[worker]);
        assert_eq!(second.version().current_version, 2);
        assert_eq!(
            sent_bindings(&heartbeats[0]),
            [
                (Operation::Add, b"a".to_vec()),
                (Operation::Remove, b"a".to_vec()),
                (Operation::Add, b"b".to_vec()),
            ]
        );

        // A change recorded while the request is in flight is not covered by its acknowledgment.
        group.record(worker, Operation::Remove, b"b".to_vec());
        second.accept(b"ack-2".to_vec());
        let (third, heartbeats) = send(&group, &[worker]);
        assert_eq!(third.version().last_ack_token, b"ack-2");
        assert_eq!(
            sent_bindings(&heartbeats[0]),
            [(Operation::Remove, b"b".to_vec())]
        );
    }

    #[test]
    fn one_report_outstanding_at_a_time() {
        let group = enabled_group();
        let first = group.prepare_report().unwrap();
        assert!(
            group.prepare_report().is_none(),
            "a second report must wait for the first"
        );

        drop(first);
        let second = group.prepare_report().unwrap();
        assert_eq!(second.version().current_version, 2);
    }

    #[test]
    fn version_continues_across_reports_without_changes() {
        let group = enabled_group();
        let versions: Vec<_> = (0..3)
            .map(|_| group.prepare_report().unwrap().version().current_version)
            .collect();
        assert_eq!(versions, [1, 2, 3]);
    }

    #[test]
    fn disabling_drops_changes_and_keeps_the_version() {
        let group = enabled_group();
        let worker = Uuid::new_v4();
        let (report, _) = send(&group, &[worker]);
        report.accept(b"ack".to_vec());
        group.record(worker, Operation::Add, b"a".to_vec());

        group.set_bindings_enabled(false);
        assert!(group.prepare_report().is_none());
        group.record(worker, Operation::Add, b"b".to_vec());

        group.set_bindings_enabled(true);
        let (report, heartbeats) = send(&group, &[worker]);
        assert_eq!(report.version().current_version, 2);
        assert_eq!(report.version().last_ack_token, b"ack");
        assert!(sent_bindings(&heartbeats[0]).is_empty());
    }

    #[test]
    fn departed_worker_reports_until_accepted() {
        let group = enabled_group();
        let departed = Uuid::new_v4();
        let live = Uuid::new_v4();
        group.record(departed, Operation::Remove, b"a".to_vec());
        group.worker_departed(departed);

        let (report, heartbeats) = send(&group, &[live]);
        let shutdown = heartbeats
            .iter()
            .find(|hb| hb.worker_instance_key == departed.to_string())
            .expect("departed worker still reports its changes");
        assert_eq!(shutdown.status(), WorkerStatus::Shutdown);
        assert_eq!(
            sent_bindings(shutdown),
            [(Operation::Remove, b"a".to_vec())]
        );

        report.accept(b"ack".to_vec());
        let (_, heartbeats) = send(&group, &[live]);
        assert_eq!(heartbeats.len(), 1);
    }

    #[test]
    fn registered_worker_without_heartbeat_keeps_its_changes() {
        let group = enabled_group();
        let not_started = Uuid::new_v4();
        group.record(not_started, Operation::Add, b"a".to_vec());

        let (report, heartbeats) = send(&group, &[]);
        assert!(heartbeats.is_empty());
        report.accept(b"ack".to_vec());

        let (_, heartbeats) = send(&group, &[not_started]);
        assert_eq!(
            sent_bindings(&heartbeats[0]),
            [(Operation::Add, b"a".to_vec())]
        );
    }
}
