//! Utilities for and tracking of internal versions which alter history in incompatible ways
//! so that we can use older code paths for workflows executed on older core versions.

use std::{
    collections::{BTreeSet, HashSet},
    sync::LazyLock,
};
use temporalio_common::protos::temporal::api::{
    history::v1::WorkflowTaskCompletedEventAttributes, sdk::v1::WorkflowTaskCompletedMetadata,
    workflowservice::v1::get_system_info_response,
};

type CoreReleaseLine = (u64, u64);

static CORE_RELEASE_LINE: LazyLock<CoreReleaseLine> = LazyLock::new(|| {
    (
        env!("CARGO_PKG_VERSION_MAJOR").parse().unwrap(),
        env!("CARGO_PKG_VERSION_MINOR").parse().unwrap(),
    )
});

/// This enumeration contains internal flags that may result in incompatible history changes with
/// older workflows, or other breaking changes.
///
/// When a flag has existed long enough that the version it was introduced in is no longer supported, it
/// may be removed from the enum. *Importantly*, all variants must be given explicit values, such
/// that removing older variants does not create any change in existing values. Removed flag
/// variants must be reserved forever (a-la protobuf), and should be called out in a comment.
#[allow(unreachable_pub)] // re-exported in test_help::integ_helpers
#[repr(u32)]
#[derive(PartialEq, Eq, PartialOrd, Ord, Hash, Copy, Clone, Debug, enum_iterator::Sequence)]
pub enum CoreInternalFlags {
    /// In this flag additional checks were added to a number of state machines to ensure that
    /// the ID and type of activities, local activities, and child workflows match during replay.
    IdAndTypeDeterminismChecks = 1,
    /// Introduced automatically upserting search attributes for each patched call, and
    /// nondeterminism checks for upserts.
    UpsertSearchAttributeOnPatch = 2,
    /// Prior to this flag, we truncated commands received from lang at the
    /// first terminal (i.e. workflow-terminating) command. With this flag, we
    /// reorder commands such that all non-terminal commands come first,
    /// followed by the first terminal command, if any (it's possible that
    /// multiple workflow coroutines generated a terminal command). This has the
    /// consequence that all non-terminal commands are sent to the server, even
    /// if in the sequence delivered by lang they came after a terminal command.
    /// See <https://github.com/temporalio/features/issues/481>.
    MoveTerminalCommands = 3,
    /// Detects service and operation changes when replaying Nexus operation schedules.
    NexusOperationDeterminismChecks = 4,
    /// Recorded on the first successful workflow task completion to preserve task boundaries on
    /// replay, without activating lang for tasks that have no jobs.
    DisableWorkflowTaskChunking = 5,
    /// Resolves child workflows using WaitCancellationRequested on the server acknowledgment.
    ChildWorkflowCancelOnRequest = 6,
    /// We received a value higher than this code can understand.
    TooHigh = u32::MAX,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InternalFlags {
    can_write_sdk_metadata: bool,
    core: BTreeSet<CoreInternalFlags>,
    lang: BTreeSet<u32>,
    core_since_last_complete: HashSet<CoreInternalFlags>,
    lang_since_last_complete: HashSet<u32>,
    last_sdk_name: String,
    last_sdk_version: String,
    sdk_name: String,
    sdk_version: String,
}

impl InternalFlags {
    pub(crate) fn new(
        server_capabilities: &get_system_info_response::Capabilities,
        sdk_name: String,
        sdk_version: String,
    ) -> Self {
        Self {
            can_write_sdk_metadata: server_capabilities.sdk_metadata,
            core: Default::default(),
            lang: Default::default(),
            core_since_last_complete: Default::default(),
            lang_since_last_complete: Default::default(),
            last_sdk_name: "".to_string(),
            last_sdk_version: "".to_string(),
            sdk_name,
            sdk_version,
        }
    }

    pub(crate) fn add_from_complete(&mut self, e: &WorkflowTaskCompletedEventAttributes) {
        if let Some(metadata) = e.sdk_metadata.as_ref() {
            self.core.extend(
                metadata
                    .core_used_flags
                    .iter()
                    .map(|u| CoreInternalFlags::from_u32(*u)),
            );
            self.lang.extend(metadata.lang_used_flags.iter());
            if !metadata.sdk_name.is_empty() {
                self.last_sdk_name = metadata.sdk_name.clone();
            }
            if !metadata.sdk_version.is_empty() {
                self.last_sdk_version = metadata.sdk_version.clone();
            }
        }
    }

    pub(crate) fn add_lang_used(&mut self, flags: impl IntoIterator<Item = u32>) {
        if self.can_write_sdk_metadata {
            self.lang_since_last_complete.extend(flags);
        }
    }

    /// Returns true if the workflow may use the flag.
    ///
    /// During replay, pass `should_record = false`: only flags already recorded in history
    /// may be used. On a live task that will use the flagged behavior, pass `true` to allow
    /// adopting an eligible flag and queuing it for recording if the server supports SDK metadata.
    pub(crate) fn try_use(&mut self, flag: CoreInternalFlags, should_record: bool) -> bool {
        if self.core.contains(&flag) {
            true
        } else if should_record && self.can_write_sdk_metadata && flag.allows_new_adoption() {
            self.core_since_last_complete.insert(flag);
            true
        } else {
            false
        }
    }

    /// Queues legacy flags for eager recording on a live task. Unlike `try_use`, this has no
    /// read-only mode and must not be called during replay. Adopt new flags via `try_use` only
    /// when needed, so unrelated workflows can still replay on older SDKs.
    pub(crate) fn write_legacy_flags(&mut self) {
        if self.can_write_sdk_metadata {
            self.core_since_last_complete.extend([
                CoreInternalFlags::IdAndTypeDeterminismChecks,
                CoreInternalFlags::UpsertSearchAttributeOnPatch,
                CoreInternalFlags::MoveTerminalCommands,
                CoreInternalFlags::NexusOperationDeterminismChecks,
            ]);
        }
    }

    /// Return a partially filled sdk metadata message containing core and lang flags added since
    /// the last WFT complete. The returned value can be combined with other data before sending the
    /// WFT complete.
    pub(crate) fn gather_for_wft_complete(&mut self) -> WorkflowTaskCompletedMetadata {
        if !self.can_write_sdk_metadata {
            return WorkflowTaskCompletedMetadata::default();
        }
        // Flags only count as recorded once seen in history, since the server may discard this
        // completion (ex: a rejected update on a speculative task) without persisting it.
        let core_newly_used: Vec<_> = self
            .core_since_last_complete
            .iter()
            .filter(|f| !self.core.contains(f))
            .map(|p| *p as u32)
            .collect();
        let lang_newly_used: Vec<_> = self
            .lang_since_last_complete
            .iter()
            .filter(|f| !self.lang.contains(f))
            .copied()
            .collect();
        let sdk_name = if self.last_sdk_name != self.sdk_name {
            self.sdk_name.clone()
        } else {
            "".to_string()
        };
        let sdk_version = if self.last_sdk_version != self.sdk_version {
            self.sdk_version.clone()
        } else {
            "".to_string()
        };
        WorkflowTaskCompletedMetadata {
            core_used_flags: core_newly_used,
            lang_used_flags: lang_newly_used,
            sdk_name,
            sdk_version,
            local_execution_activations: Vec::new(),
        }
    }

    /// Lang flags recorded in history
    pub(crate) fn all_lang(&self) -> impl Iterator<Item = u32> + '_ {
        self.lang.iter().copied()
    }

    /// Lang flags live and query activations may rely on. Includes flags lang already reported for
    /// this run that history has not confirmed yet, because the run's in-memory state was already
    /// shaped by them and activations like queries can arrive before the completion that records
    /// them is seen.
    pub(crate) fn all_lang_for_activation(&self) -> impl Iterator<Item = u32> + use<> {
        self.all_lang()
            .chain(self.lang_since_last_complete.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
    }

    pub(crate) fn last_sdk_version(&self) -> Option<&str> {
        if !self.last_sdk_version.is_empty() {
            Some(&self.last_sdk_version)
        } else {
            None
        }
    }
}

impl CoreInternalFlags {
    /// For new flags, specify the `(major, minor)` of the first Core release that should adopt
    /// the flag, normally the next minor release after introduction. `None` leaves adoption
    /// ungated by version.
    fn adoption_target(self) -> Option<CoreReleaseLine> {
        match self {
            Self::IdAndTypeDeterminismChecks
            | Self::UpsertSearchAttributeOnPatch
            | Self::MoveTerminalCommands
            | Self::NexusOperationDeterminismChecks
            | Self::TooHigh => None,
            Self::DisableWorkflowTaskChunking => Some((0, 13)),
            Self::ChildWorkflowCancelOnRequest => Some((0, 15)),
        }
    }

    pub(crate) fn allows_new_adoption(self) -> bool {
        self.allows_new_adoption_at(*CORE_RELEASE_LINE)
    }

    fn allows_new_adoption_at(self, current: CoreReleaseLine) -> bool {
        !matches!(self, Self::TooHigh)
            && self
                .adoption_target()
                .is_none_or(|target| current >= target)
    }

    fn from_u32(v: u32) -> Self {
        match v {
            1 => Self::IdAndTypeDeterminismChecks,
            2 => Self::UpsertSearchAttributeOnPatch,
            3 => Self::MoveTerminalCommands,
            4 => Self::NexusOperationDeterminismChecks,
            5 => Self::DisableWorkflowTaskChunking,
            6 => Self::ChildWorkflowCancelOnRequest,
            _ => Self::TooHigh,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use temporalio_common::protos::temporal::api::workflowservice::v1::get_system_info_response::Capabilities;

    impl Default for InternalFlags {
        fn default() -> Self {
            Self::new(&Capabilities::default(), "".to_string(), "".to_string())
        }
    }

    #[test]
    fn chunking_flag_becomes_eligible_at_its_target_release() {
        let flag = CoreInternalFlags::DisableWorkflowTaskChunking;
        assert!(!flag.allows_new_adoption_at((0, 12)));
        assert!(flag.allows_new_adoption_at((0, 13)));
        assert!(flag.allows_new_adoption_at((0, 14)));
        assert!(flag.allows_new_adoption_at((1, 0)));
    }

    #[test]
    fn metadata_disabled_honors_flags_from_history() {
        let mut f = InternalFlags::new(
            &Capabilities::default(),
            "name".to_string(),
            "ver".to_string(),
        );
        f.add_from_complete(&WorkflowTaskCompletedEventAttributes {
            sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                core_used_flags: vec![1],
                lang_used_flags: vec![2],
                sdk_name: "".to_string(),
                sdk_version: "".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });

        assert!(f.try_use(CoreInternalFlags::IdAndTypeDeterminismChecks, false));
        assert!(f.try_use(CoreInternalFlags::IdAndTypeDeterminismChecks, true));
        assert!(f.all_lang().any(|flag| flag == 2));
    }

    #[test]
    fn metadata_disabled_does_not_record_new_flags() {
        let mut f = InternalFlags::new(
            &Capabilities::default(),
            "name".to_string(),
            "ver".to_string(),
        );
        f.add_lang_used([1]);

        assert!(!f.try_use(CoreInternalFlags::IdAndTypeDeterminismChecks, true));

        f.write_legacy_flags();
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.core_used_flags.as_slice(), &[]);
        assert_matches!(gathered.lang_used_flags.as_slice(), &[]);
        assert_eq!(f.all_lang_for_activation().count(), 0);
    }

    #[test]
    fn all_have_u32_from_impl() {
        let all_known = enum_iterator::all::<CoreInternalFlags>()
            .filter(|f| !matches!(f, CoreInternalFlags::TooHigh));
        for flag in all_known {
            let as_u32 = flag as u32;
            assert_eq!(CoreInternalFlags::from_u32(as_u32), flag);
        }
    }

    #[test]
    fn only_writes_new_flags_and_sdk_info() {
        let mut f = InternalFlags::new(
            &Capabilities {
                sdk_metadata: true,
                ..Default::default()
            },
            "name".to_string(),
            "ver".to_string(),
        );
        f.add_lang_used([1]);
        f.try_use(CoreInternalFlags::IdAndTypeDeterminismChecks, true);
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.core_used_flags.as_slice(), &[1]);
        assert_matches!(gathered.lang_used_flags.as_slice(), &[1]);
        assert_matches!(gathered.sdk_name.as_str(), "name");
        assert_matches!(gathered.sdk_version.as_str(), "ver");

        // The previous completion may have been discarded, so its flags are still owed and must not
        // look established to replay
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.core_used_flags.as_slice(), &[1]);
        assert_matches!(gathered.lang_used_flags.as_slice(), &[1]);
        assert!(!f.try_use(CoreInternalFlags::IdAndTypeDeterminismChecks, false));
        assert_eq!(f.all_lang().count(), 0);
        // Activations still see what lang already relied on
        assert!(f.all_lang_for_activation().eq([1]));

        // History recorded flag 2 but not the flag 1 that was sent
        f.add_from_complete(&WorkflowTaskCompletedEventAttributes {
            sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                core_used_flags: vec![2],
                lang_used_flags: vec![2],
                sdk_name: "name".to_string(),
                sdk_version: "ver".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        f.add_lang_used([2]);
        f.try_use(CoreInternalFlags::UpsertSearchAttributeOnPatch, true);
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.core_used_flags.as_slice(), &[1]);
        assert_matches!(gathered.lang_used_flags.as_slice(), &[1]);
        assert!(gathered.sdk_name.is_empty());
        assert!(gathered.sdk_version.is_empty());
        assert!(f.try_use(CoreInternalFlags::UpsertSearchAttributeOnPatch, false));
        assert!(f.all_lang().eq([2]));
        assert!(f.all_lang_for_activation().eq([1, 2]));

        f.add_from_complete(&WorkflowTaskCompletedEventAttributes {
            sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                core_used_flags: vec![1],
                lang_used_flags: vec![1],
                ..Default::default()
            }),
            ..Default::default()
        });
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.core_used_flags.as_slice(), &[]);
        assert_matches!(gathered.lang_used_flags.as_slice(), &[]);
        assert!(f.try_use(CoreInternalFlags::IdAndTypeDeterminismChecks, false));
        assert!(f.all_lang().eq([1, 2]));

        f.add_from_complete(&WorkflowTaskCompletedEventAttributes {
            sdk_metadata: Some(WorkflowTaskCompletedMetadata::default()),
            ..Default::default()
        });
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.core_used_flags.as_slice(), &[]);
        assert_matches!(gathered.lang_used_flags.as_slice(), &[]);
        assert!(gathered.sdk_name.is_empty());
        assert!(gathered.sdk_version.is_empty());

        f.add_from_complete(&WorkflowTaskCompletedEventAttributes {
            sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                sdk_name: "other sdk".to_string(),
                sdk_version: "other ver".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        let gathered = f.gather_for_wft_complete();
        assert_matches!(gathered.sdk_name.as_str(), "name");
        assert_matches!(gathered.sdk_version.as_str(), "ver");

        f.add_from_complete(&WorkflowTaskCompletedEventAttributes {
            sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                sdk_name: "name".to_string(),
                sdk_version: "ver2".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });
        let gathered = f.gather_for_wft_complete();
        assert!(gathered.sdk_name.is_empty());
        assert_matches!(gathered.sdk_version.as_str(), "ver");
    }
}
