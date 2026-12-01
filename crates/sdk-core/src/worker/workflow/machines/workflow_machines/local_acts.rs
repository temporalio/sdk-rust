use super::super::local_activity_state_machine::ResolveDat;
use crate::{
    protosext::{CompleteLocalActivityData, ValidScheduleLA},
    worker::{
        ExecutingLAId, LocalActRequest, NewLocalAct, workflow::activation_order::ResultActivation,
    },
};
use std::{
    collections::{BTreeSet, HashSet, VecDeque},
    time::SystemTime,
};
use temporalio_common::protos::{
    coresdk::external_data::LocalActivityMarkerData, temporal::api::common::v1::WorkflowExecution,
};

#[derive(Default)]
pub(super) struct LocalActivityData {
    /// Seq #s of first attempts that the current WFT scheduled and that have no result yet. When
    /// the WFT completes, Core records their origin, so a replay can give them the same origin.
    pending_origins: BTreeSet<u32>,
    /// Queued local activity requests which need to be executed
    new_requests: Vec<ValidScheduleLA>,
    /// Queued cancels that need to be dispatched
    cancel_requests: Vec<ExecutingLAId>,
    /// Seq #s of local activities which we have sent to be executed but have not yet resolved
    executing: HashSet<u32>,
    /// Local activity resolutions in the order their markers were found while looking ahead at the
    /// next WFT.
    preresolutions: VecDeque<CompleteLocalActivityData>,
    /// Set true if the workflow is terminating
    am_terminating: bool,
}

impl LocalActivityData {
    /// Notes a first attempt that the current WFT scheduled. If it has no result when the WFT
    /// completes, the completion records its origin.
    pub(super) fn add_pending_origin(&mut self, seq: u32) {
        self.pending_origins.insert(seq);
    }

    /// The result marker of the local activity records its origin, so the WFT completion
    /// doesn't have to.
    pub(super) fn remove_pending_origin(&mut self, seq: u32) {
        self.pending_origins.remove(&seq);
    }

    /// Takes the seq #s whose origin the WFT completion must record.
    pub(super) fn take_pending_origins(&mut self) -> BTreeSet<u32> {
        std::mem::take(&mut self.pending_origins)
    }

    pub(super) fn enqueue(&mut self, act: ValidScheduleLA) {
        self.new_requests.push(act);
    }

    pub(super) fn enqueue_cancel(&mut self, cancel: ExecutingLAId) {
        self.cancel_requests.push(cancel);
    }

    pub(super) fn done_executing(&mut self, seq: u32) {
        // This seems nonsense, but can happen during abandonment
        self.new_requests.retain(|req| req.seq != seq);
        self.executing.remove(&seq);
    }

    /// Drain all requests to execute or cancel LAs. Additional info is passed in to be able to
    /// augment the data this struct has to form complete request data.
    pub(super) fn take_all_reqs(
        &mut self,
        wf_type: &str,
        wf_id: &str,
        run_id: &str,
    ) -> Vec<LocalActRequest> {
        if self.am_terminating {
            return vec![LocalActRequest::CancelAllInRun(run_id.to_string())];
        }

        self.cancel_requests
            .drain(..)
            .map(LocalActRequest::Cancel)
            .chain(self.new_requests.drain(..).map(|sa| {
                self.executing.insert(sa.seq);
                LocalActRequest::New(NewLocalAct {
                    schedule_time: SystemTime::now(),
                    // `ManagedRun` sets this when it dispatches the request.
                    workflow_task: None,
                    schedule_cmd: sa,
                    workflow_type: wf_type.to_string(),
                    workflow_exec_info: WorkflowExecution {
                        workflow_id: wf_id.to_string(),
                        run_id: run_id.to_string(),
                    },
                })
            }))
            .collect()
    }

    /// Returns all outstanding local activities, whether executing or requested and in the queue
    pub(super) fn outstanding_la_count(&self) -> usize {
        if self.am_terminating {
            return 0;
        }
        self.executing.len() + self.new_requests.len()
    }

    pub(super) fn insert_peeked_marker(&mut self, dat: CompleteLocalActivityData) {
        self.preresolutions.push_back(dat);
    }

    pub(super) fn take_preresolution(&mut self, seq: u32) -> Option<ResolveDat> {
        let idx = self
            .preresolutions
            .iter()
            .position(|item| item.marker_dat.seq == seq)?;
        let item = self
            .preresolutions
            .remove(idx)
            .expect("This index was just found to contain seq");
        Some(item.into())
    }

    /// Returns the marker of the next peeked resolution.
    pub(super) fn next_resolution(&self) -> Option<&LocalActivityMarkerData> {
        self.preresolutions.front().map(|item| &item.marker_dat)
    }

    pub(super) fn has_held_preresolution(&self, seq: u32, group: ResultActivation) -> bool {
        self.preresolutions.iter().any(|item| {
            item.marker_dat.seq == seq && group.holds_local(item.marker_dat.activation_index)
        })
    }

    pub(super) fn remove_from_queue(&mut self, seq: u32) -> Option<ValidScheduleLA> {
        self.new_requests
            .iter()
            .position(|req| req.seq == seq)
            .map(|i| self.new_requests.remove(i))
    }

    /// Store that this workflow is terminating, and thus no new LA requests need be processed,
    /// and any executing LAs should not prevent us from shutting down.
    pub(super) fn indicate_terminating(&mut self) {
        self.am_terminating = true;
    }
}
