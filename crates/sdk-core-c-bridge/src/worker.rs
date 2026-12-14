use crate::{
    ByteArray, ByteArrayRef, ByteArrayRefArray, UserDataHandle, catch_panic, client::Connection,
    runtime::Runtime,
};
use anyhow::{Context, bail};
use crossbeam_utils::atomic::AtomicCell;
use prost::Message;
use std::{
    collections::{HashMap, HashSet},
    num::NonZero,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::{
        ActivityHeartbeat, ActivityTaskCompletion, nexus::NexusTaskCompletion,
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        enums::v1::VersioningBehavior as ProtoVersioningBehavior, history::v1::History,
    },
};
use temporalio_sdk_core::{
    PollError, SlotInfoTrait, SlotKind, SlotMarkUsedContext, SlotReleaseContext,
    SlotReservationContext, SlotSupplierPermit, WorkerConfig, WorkflowErrorType,
    replay::{HistoryForReplay, ReplayWorkerInput},
};
use tokio::sync::{
    Notify,
    mpsc::{Sender, channel},
};
use tokio_stream::wrappers::ReceiverStream;

#[repr(C)]
pub struct WorkerOptions {
    pub namespace: ByteArrayRef,
    pub task_queue: ByteArrayRef,
    pub versioning_strategy: WorkerVersioningStrategy,
    pub identity_override: ByteArrayRef,
    pub max_cached_workflows: u32,
    pub tuner: TunerHolder,
    pub task_types: WorkerTaskTypes,
    pub sticky_queue_schedule_to_start_timeout_millis: u64,
    pub max_heartbeat_throttle_interval_millis: u64,
    pub default_heartbeat_throttle_interval_millis: u64,
    pub max_activities_per_second: f64,
    pub max_task_queue_activities_per_second: f64,
    pub graceful_shutdown_period_millis: u64,
    pub workflow_task_poller_behavior: PollerBehavior,
    pub nonsticky_to_sticky_poll_ratio: f32,
    pub activity_task_poller_behavior: PollerBehavior,
    pub nexus_task_poller_behavior: PollerBehavior,
    pub nondeterminism_as_workflow_fail: bool,
    pub nondeterminism_as_workflow_fail_for_types: ByteArrayRefArray,
    pub plugins: PluginInfoArray,
    pub storage_drivers: ByteArrayRefArray,
    /// If set, the worker won't proactively fail completions whose payloads exceed the namespace
    /// error limits; oversized payloads are sent and the server enforces the limit.
    /// NOTE: Experimental
    pub disable_payload_error_limit: bool,
    /// Maximum number of activity slots that may be reserved for eager execution when completing
    /// a workflow task. Zero disables eager activity execution.
    pub max_eager_activity_reservations_per_workflow_task: u32,
}

#[repr(C)]
pub struct PluginInfo {
    pub name: ByteArrayRef,
    /// Empty if the plugin does not report a version.
    pub version: ByteArrayRef,
}

#[repr(C)]
pub struct PluginInfoArray {
    /// Plugin entries read during worker construction; ownership remains with the caller.
    pub data: *const PluginInfo,
    pub size: libc::size_t,
}

impl PluginInfoArray {
    pub fn empty() -> PluginInfoArray {
        PluginInfoArray {
            data: std::ptr::null(),
            size: 0,
        }
    }

    fn to_slice(&self) -> &[PluginInfo] {
        // A null pointer is not a valid slice pointer even for a zero length.
        if self.size == 0 {
            &[]
        } else {
            unsafe { std::slice::from_raw_parts(self.data, self.size) }
        }
    }
}

#[repr(C)]
pub struct WorkerTaskTypes {
    pub enable_workflows: bool,
    pub enable_local_activities: bool,
    pub enable_remote_activities: bool,
    pub enable_nexus: bool,
}

impl From<&WorkerTaskTypes> for temporalio_common::worker::WorkerTaskTypes {
    fn from(t: &WorkerTaskTypes) -> Self {
        Self {
            enable_workflows: t.enable_workflows,
            enable_local_activities: t.enable_local_activities,
            enable_remote_activities: t.enable_remote_activities,
            enable_nexus: t.enable_nexus,
        }
    }
}

#[repr(C)]
pub struct PollerBehaviorSimpleMaximum {
    pub simple_maximum: usize,
}

#[repr(C)]
pub struct PollerBehaviorAutoscaling {
    pub minimum: usize,
    pub maximum: usize,
    pub initial: usize,
}

// Only one of simple_maximum and autoscaling can be present.
#[repr(C)]
pub struct PollerBehavior {
    pub simple_maximum: *const PollerBehaviorSimpleMaximum,
    pub autoscaling: *const PollerBehaviorAutoscaling,
}

impl PollerBehavior {
    /// Converts an FFI poller behavior into an optional core poller behavior. Both fields null
    /// means the poller was left unset by lang: core applies the default behavior and treats the
    /// poller as eligible for automatic enrollment into poller autoscaling.
    fn to_core(&self) -> anyhow::Result<Option<temporalio_sdk_core::PollerBehavior>> {
        if !self.simple_maximum.is_null() && !self.autoscaling.is_null() {
            bail!("simple_maximum and autoscaling cannot both be non-null values");
        }
        if let Some(sm) = unsafe { self.simple_maximum.as_ref() } {
            Ok(Some(temporalio_sdk_core::PollerBehavior::SimpleMaximum(
                sm.simple_maximum,
            )))
        } else if let Some(a) = unsafe { self.autoscaling.as_ref() } {
            Ok(Some(temporalio_sdk_core::PollerBehavior::Autoscaling {
                minimum: a.minimum,
                maximum: a.maximum,
                initial: a.initial,
            }))
        } else {
            Ok(None)
        }
    }
}

#[repr(C)]
pub enum WorkerVersioningStrategy {
    None(WorkerVersioningNone),
    DeploymentBased(WorkerDeploymentOptions),
    LegacyBuildIdBased(LegacyBuildIdBasedStrategy),
}

#[repr(C)]
pub struct WorkerVersioningNone {
    pub build_id: ByteArrayRef,
}

#[repr(C)]
pub struct WorkerDeploymentOptions {
    pub version: WorkerDeploymentVersion,
    pub use_worker_versioning: bool,
    pub default_versioning_behavior: i32,
}

#[repr(C)]
pub struct LegacyBuildIdBasedStrategy {
    pub build_id: ByteArrayRef,
}

#[repr(C)]
pub struct WorkerDeploymentVersion {
    pub deployment_name: ByteArrayRef,
    pub build_id: ByteArrayRef,
}

#[repr(C)]
pub struct TunerHolder {
    pub workflow_slot_supplier: SlotSupplier,
    pub activity_slot_supplier: SlotSupplier,
    pub local_activity_slot_supplier: SlotSupplier,
    pub nexus_task_slot_supplier: SlotSupplier,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub enum SlotSupplier {
    FixedSize(FixedSizeSlotSupplier),
    ResourceBased(ResourceBasedSlotSupplier),
    Custom(CustomSlotSupplierCallbacksImpl),
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct FixedSizeSlotSupplier {
    pub num_slots: usize,
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ResourceBasedSlotSupplier {
    pub minimum_slots: usize,
    pub maximum_slots: usize,
    pub ramp_throttle_ms: u64,
    pub tuner_options: ResourceBasedTunerOptions,
}

struct CustomSlotSupplier<SK> {
    inner: CustomSlotSupplierCallbacksImpl,
    _pd: std::marker::PhantomData<SK>,
}

unsafe impl<SK> Send for CustomSlotSupplier<SK> {}
unsafe impl<SK> Sync for CustomSlotSupplier<SK> {}

pub type CustomSlotSupplierReserveCallback = unsafe extern "C" fn(
    ctx: *const SlotReserveCtx,
    completion_ctx: *const SlotReserveCompletionCtx,
    user_data: *mut libc::c_void,
);
pub type CustomSlotSupplierCancelReserveCallback = unsafe extern "C" fn(
    completion_ctx: *const SlotReserveCompletionCtx,
    user_data: *mut libc::c_void,
);
pub type CustomSlotSupplierTryReserveCallback =
    unsafe extern "C" fn(ctx: *const SlotReserveCtx, user_data: *mut libc::c_void) -> usize;
pub type CustomSlotSupplierMarkUsedCallback =
    unsafe extern "C" fn(ctx: *const SlotMarkUsedCtx, user_data: *mut libc::c_void);
pub type CustomSlotSupplierReleaseCallback =
    unsafe extern "C" fn(ctx: *const SlotReleaseCtx, user_data: *mut libc::c_void);
pub type CustomSlotSupplierAvailableSlotsCallback =
    Option<unsafe extern "C" fn(available_slots: *mut usize, user_data: *mut libc::c_void) -> bool>;
pub type CustomSlotSupplierFreeCallback =
    unsafe extern "C" fn(userimpl: *const CustomSlotSupplierCallbacks);

#[repr(C)]
#[derive(Clone, Copy)]
pub struct CustomSlotSupplierCallbacksImpl(pub *const CustomSlotSupplierCallbacks);

#[repr(C)]
pub struct CustomSlotSupplierCallbacks {
    /// Called to initiate asynchronous slot reservation. `ctx` contains information about
    /// reservation request. The pointer is only valid for the duration of the function call; the
    /// implementation should copy the data out of it for later use, and return as soon as possible.
    ///
    /// When slot is reserved, the implementation should call [`temporal_core_complete_async_reserve`]
    /// with the same `completion_ctx` as passed to this function. Reservation cannot be cancelled
    /// by Lang, but it can be cancelled by Core through [`cancel_reserve`](Self::cancel_reserve)
    /// callback. If reservation was cancelled, [`temporal_core_complete_async_cancel_reserve`]
    /// should be called instead.
    ///
    /// Slot reservation cannot error. The implementation should recover from errors and keep trying
    /// to reserve a slot until it eventually succeeds, or until reservation is cancelled by Core.
    pub reserve: CustomSlotSupplierReserveCallback,
    /// Called to cancel slot reservation. `completion_ctx` specifies which reservation is being
    /// cancelled; the matching [`reserve`](Self::reserve) call was made with the same `completion_ctx`.
    /// After cancellation, the implementation should call [`temporal_core_complete_async_cancel_reserve`]
    /// with the same `completion_ctx`. Calling [`temporal_core_complete_async_reserve`] is not
    /// needed after cancellation.
    pub cancel_reserve: CustomSlotSupplierCancelReserveCallback,
    /// Called to try an immediate slot reservation. The callback should return 0 if immediate
    /// reservation is not currently possible, or permit ID if reservation was successful. Permit ID
    /// is arbitrary, but must be unique among live reservations as it's later used for [`mark_used`](Self::mark_used)
    /// and [`release`](Self::release) callbacks.
    pub try_reserve: CustomSlotSupplierTryReserveCallback,
    /// Called after successful reservation to mark slot as used. See [`SlotSupplier`](temporalio_sdk_core::SlotSupplier)
    /// trait for details.
    pub mark_used: CustomSlotSupplierMarkUsedCallback,
    /// Called to free a previously reserved slot.
    pub release: CustomSlotSupplierReleaseCallback,
    /// Called to retrieve the number of available slots if known. If the implementation knows how
    /// many slots are available at the moment, it should set the value behind the `available_slots`
    /// pointer and return true. If that number is unknown, it should return false.
    ///
    /// This function pointer can be set to null. It will be treated as if the number of available
    /// slots is never known.
    pub available_slots: CustomSlotSupplierAvailableSlotsCallback,
    /// Called when the slot supplier is being dropped. All resources should be freed.
    pub free: CustomSlotSupplierFreeCallback,
    /// Passed as an extra argument to the callbacks.
    pub user_data: *mut libc::c_void,
}

impl CustomSlotSupplierCallbacksImpl {
    fn into_ss<SK: SlotKind + Send + Sync + 'static>(
        self,
    ) -> Arc<dyn temporalio_sdk_core::SlotSupplier<SlotKind = SK> + Send + Sync + 'static> {
        Arc::new(CustomSlotSupplier {
            inner: self,
            _pd: Default::default(),
        })
    }
}
impl Drop for CustomSlotSupplierCallbacks {
    fn drop(&mut self) {
        unsafe {
            (self.free)(&*self);
        }
    }
}

#[repr(C)]
pub enum SlotKindType {
    WorkflowSlotKindType,
    ActivitySlotKindType,
    LocalActivitySlotKindType,
    NexusSlotKindType,
}

#[repr(C)]
pub struct SlotReserveCtx {
    pub slot_type: SlotKindType,
    pub task_queue: ByteArrayRef,
    pub worker_identity: ByteArrayRef,
    pub worker_build_id: ByteArrayRef,
    pub is_sticky: bool,
}
unsafe impl Send for SlotReserveCtx {}

#[repr(C)]
pub enum SlotInfo {
    WorkflowSlotInfo {
        workflow_type: ByteArrayRef,
        is_sticky: bool,
    },
    ActivitySlotInfo {
        activity_type: ByteArrayRef,
    },
    LocalActivitySlotInfo {
        activity_type: ByteArrayRef,
    },
    NexusSlotInfo {
        operation: ByteArrayRef,
        service: ByteArrayRef,
    },
}

#[repr(C)]
pub struct SlotMarkUsedCtx {
    pub slot_info: SlotInfo,
    /// Lang-issued permit ID.
    pub slot_permit: usize,
}

#[repr(C)]
pub struct SlotReleaseCtx {
    pub slot_info: *const SlotInfo,
    /// Lang-issued permit ID.
    pub slot_permit: usize,
}

pub struct SlotReserveCompletionCtx {
    state: AtomicCell<SlotReserveOperationState>,
    notify: Notify,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotReserveOperationState {
    Pending,
    Cancelled,
    Completed(NonZero<usize>),
}

struct CancelReserveGuard<'a, SK: SlotKind + Send + Sync> {
    slot_supplier: &'a CustomSlotSupplier<SK>,
    completion_ctx: Arc<SlotReserveCompletionCtx>,
    completed: bool,
}

impl<'a, SK: SlotKind + Send + Sync> Drop for CancelReserveGuard<'a, SK> {
    fn drop(&mut self) {
        // do not cancel if already completed
        if !self.completed {
            let state = self
                .completion_ctx
                .state
                .swap(SlotReserveOperationState::Cancelled);
            unsafe {
                let inner = &*self.slot_supplier.inner.0;
                match state {
                    SlotReserveOperationState::Cancelled => {
                        // This situation should never happen, but on the other hand, it doesn't
                        // result in any unsafety, deadlock or leak. It's safe to ignore it, but in
                        // debug builds we'd like to know it happened.
                        debug_assert!(false, "slot reservation cancelled twice")
                    }
                    SlotReserveOperationState::Pending => {
                        (inner.cancel_reserve)(Arc::as_ptr(&self.completion_ctx), inner.user_data)
                    }
                    SlotReserveOperationState::Completed(slot_permit) => (inner.release)(
                        &SlotReleaseCtx {
                            slot_info: std::ptr::null(),
                            slot_permit: slot_permit.into(),
                        },
                        inner.user_data,
                    ),
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl<SK: SlotKind + Send + Sync> temporalio_sdk_core::SlotSupplier for CustomSlotSupplier<SK> {
    type SlotKind = SK;

    async fn reserve_slot(&self, ctx: &dyn SlotReservationContext) -> SlotSupplierPermit {
        let ctx = Self::convert_reserve_ctx(ctx);
        let completion_ctx = Arc::new(SlotReserveCompletionCtx {
            state: AtomicCell::new(SlotReserveOperationState::Pending),
            notify: Notify::new(),
        });
        unsafe {
            let inner = &*self.inner.0;
            (inner.reserve)(&ctx, Arc::into_raw(completion_ctx.clone()), inner.user_data);
        }
        let mut guard = CancelReserveGuard {
            slot_supplier: self,
            completion_ctx,
            completed: false,
        };
        // if the future is dropped before this await resolves, the guard is dropped which triggers cancellation
        guard.completion_ctx.notify.notified().await;
        guard.completed = true;
        match guard.completion_ctx.state.load() {
            SlotReserveOperationState::Completed(permit_id) => {
                SlotSupplierPermit::with_user_data::<usize>(permit_id.get())
            }
            other => panic!("Unexpected slot reservation state: expected Completed, got {other:?}"),
        }
    }

    fn try_reserve_slot(&self, ctx: &dyn SlotReservationContext) -> Option<SlotSupplierPermit> {
        let ctx = Self::convert_reserve_ctx(ctx);
        let permit_id = unsafe { ((*self.inner.0).try_reserve)(&ctx, (*self.inner.0).user_data) };
        if permit_id == 0 {
            None
        } else {
            Some(SlotSupplierPermit::with_user_data::<usize>(permit_id))
        }
    }

    fn mark_slot_used(&self, ctx: &dyn SlotMarkUsedContext<SlotKind = Self::SlotKind>) {
        let ctx = SlotMarkUsedCtx {
            slot_info: Self::convert_slot_info(ctx.info().downcast()),
            slot_permit: ctx
                .permit()
                .user_data::<usize>()
                .copied()
                .expect("permit user data should be usize"),
        };
        unsafe {
            let inner = &*self.inner.0;
            (inner.mark_used)(&ctx, inner.user_data);
        }
    }

    fn release_slot(&self, ctx: &dyn SlotReleaseContext<SlotKind = Self::SlotKind>) {
        let mut info_ptr = std::ptr::null();
        let converted_slot_info = ctx.info().map(|i| Self::convert_slot_info(i.downcast()));
        if let Some(ref converted) = converted_slot_info {
            info_ptr = converted;
        }
        let ctx = SlotReleaseCtx {
            slot_info: info_ptr,
            slot_permit: ctx
                .permit()
                .user_data::<usize>()
                .copied()
                .expect("permit user data should be usize"),
        };
        unsafe {
            let inner = &*self.inner.0;
            (inner.release)(&ctx, inner.user_data);
        }
    }

    fn available_slots(&self) -> Option<usize> {
        unsafe {
            let inner = &*self.inner.0;
            inner.available_slots.and_then(|f| {
                let mut available_slots = 0;
                f(&mut available_slots, inner.user_data).then_some(available_slots)
            })
        }
    }
}

impl<SK: SlotKind + Send + Sync> CustomSlotSupplier<SK> {
    fn convert_reserve_ctx(ctx: &dyn SlotReservationContext) -> SlotReserveCtx {
        SlotReserveCtx {
            slot_type: match SK::kind() {
                temporalio_sdk_core::SlotKindType::Workflow => SlotKindType::WorkflowSlotKindType,
                temporalio_sdk_core::SlotKindType::Activity => SlotKindType::ActivitySlotKindType,
                temporalio_sdk_core::SlotKindType::LocalActivity => {
                    SlotKindType::LocalActivitySlotKindType
                }
                temporalio_sdk_core::SlotKindType::Nexus => SlotKindType::NexusSlotKindType,
            },
            task_queue: ctx.task_queue().into(),
            worker_identity: ctx.worker_identity().into(),
            worker_build_id: if let Some(vers) = ctx.worker_deployment_version() {
                vers.build_id.as_str().into()
            } else {
                ByteArrayRef::empty()
            },
            is_sticky: ctx.is_sticky(),
        }
    }

    fn convert_slot_info(info: temporalio_sdk_core::SlotInfo) -> SlotInfo {
        match info {
            temporalio_sdk_core::SlotInfo::Workflow(w) => SlotInfo::WorkflowSlotInfo {
                workflow_type: w.workflow_type.as_str().into(),
                is_sticky: w.is_sticky,
            },
            temporalio_sdk_core::SlotInfo::Activity(a) => SlotInfo::ActivitySlotInfo {
                activity_type: a.activity_type.as_str().into(),
            },
            temporalio_sdk_core::SlotInfo::LocalActivity(a) => SlotInfo::LocalActivitySlotInfo {
                activity_type: a.activity_type.as_str().into(),
            },
            temporalio_sdk_core::SlotInfo::Nexus(n) => SlotInfo::NexusSlotInfo {
                operation: n.operation.as_str().into(),
                service: n.service.as_str().into(),
            },
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct ResourceBasedTunerOptions {
    pub target_memory_usage: f64,
    pub target_cpu_usage: f64,
}

pub struct Worker {
    // Clones of this must be dropped before waking lang: finalize_shutdown() takes sole ownership
    // via Arc::try_unwrap, which fails if this clone is still alive when the woken thread calls it.
    // (notify-after-release)
    // Lang may still call in after finalize_shutdown takes this, e.g. when a local activity that
    // Core stopped tracking on eviction finishes late. Every extern fn here is non-unwinding, so
    // such a call must fail softly rather than panic and abort the whole process.
    worker: Mutex<Option<Arc<temporalio_sdk_core::Worker>>>,
    runtime: Runtime,
}

impl Worker {
    fn new(worker: temporalio_sdk_core::Worker, runtime: Runtime) -> Self {
        Self {
            worker: Mutex::new(Some(Arc::new(worker))),
            runtime,
        }
    }

    fn lock_core_worker(&self) -> MutexGuard<'_, Option<Arc<temporalio_sdk_core::Worker>>> {
        // A poisoned lock only means a panic elsewhere; the Option itself is never left torn.
        self.worker.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn core_worker(&self) -> Option<Arc<temporalio_sdk_core::Worker>> {
        self.lock_core_worker().clone()
    }

    fn finalized_error(&self) -> *const ByteArray {
        self.runtime
            .clone()
            .alloc_utf8("Worker has already been finalized")
            .into_raw()
            .cast_const()
    }
}

/// Only runtime or fail will be non-null. Whichever is must be freed when done.
#[repr(C)]
pub struct WorkerOrFail {
    pub worker: *mut Worker,
    pub fail: *const ByteArray,
}

pub struct WorkerReplayPusher {
    tx: Sender<HistoryForReplay>,
}

#[repr(C)]
pub struct WorkerReplayerOrFail {
    pub worker: *mut Worker,
    pub worker_replay_pusher: *mut WorkerReplayPusher,
    pub fail: *const ByteArray,
}

#[repr(C)]
pub struct WorkerReplayPushResult {
    pub fail: *const ByteArray,
}

/// Should be called at the top of any C bridge call that will need to use the tokio runtime from
/// the Core runtime provided as an argument. Also sets up tracing for the duration of the scope in
/// which the call was made.
macro_rules! enter_sync {
    ($runtime:expr) => {
        let _trace_guard = $runtime
            .core
            .telemetry()
            .trace_subscriber()
            .map(|s| tracing::subscriber::set_default(s));
        let _guard = $runtime.core.tokio_handle().enter();
    };
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_new(
    connection: *mut Connection,
    options: *const WorkerOptions,
) -> WorkerOrFail {
    let connection = unsafe { &mut *connection };
    enter_sync!(connection.runtime);
    let options = unsafe { &*options };

    let (worker, fail) = match options.try_into() {
        Err(err) => (
            std::ptr::null_mut(),
            connection
                .runtime
                .alloc_utf8(&format!("Invalid options: {err}"))
                .into_raw()
                .cast_const(),
        ),
        Ok(config) => {
            match temporalio_sdk_core::init_worker(
                &connection.runtime.core,
                config,
                connection.core.clone(),
            ) {
                Err(err) => (
                    std::ptr::null_mut(),
                    connection
                        .runtime
                        .alloc_utf8(&format!("Worker start failed: {err}"))
                        .into_raw()
                        .cast_const(),
                ),
                Ok(worker) => (
                    Box::into_raw(Box::new(Worker::new(worker, connection.runtime.clone()))),
                    std::ptr::null(),
                ),
            }
        }
    };
    WorkerOrFail { worker, fail }
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_free(worker: *mut Worker) {
    if worker.is_null() {
        return;
    }
    unsafe {
        let _ = Box::from_raw(worker);
    }
}

/// If fail is present, it must be freed.
pub type WorkerCallback =
    unsafe extern "C" fn(user_data: *mut libc::c_void, fail: *const ByteArray);

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_validate(
    worker: *mut Worker,
    user_data: *mut libc::c_void,
    callback: WorkerCallback,
) {
    let worker = unsafe { &*worker };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), worker.finalized_error());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let fail = catch_panic(async {
            match core_worker.validate().await {
                Ok(_) => std::ptr::null(),
                Err(err) => worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Worker validation failed: {err}"))
                    .into_raw()
                    .cast_const(),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            worker
                .runtime
                .clone()
                .alloc_utf8(&format!("Worker validation panicked: {panic}"))
                .into_raw()
                .cast_const()
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), fail);
        }
    });
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_replace_client(
    worker: *mut Worker,
    new_connection: *mut Connection,
) -> *const ByteArray {
    let worker = unsafe { &*worker };
    enter_sync!(worker.runtime);
    let Some(core_worker) = worker.core_worker() else {
        return worker.finalized_error();
    };
    let client = unsafe { &*new_connection };

    match core_worker.replace_client(client.core.clone()) {
        Ok(()) => std::ptr::null(),
        Err(err) => worker
            .runtime
            .clone()
            .alloc_utf8(&format!("Replace client failed: {err}"))
            .into_raw()
            .cast_const(),
    }
}

/// If success or fail are present, they must be freed. They will both be null
/// if this is a result of a poll shutdown.
pub type WorkerPollCallback = unsafe extern "C" fn(
    user_data: *mut libc::c_void,
    success: *const ByteArray,
    fail: *const ByteArray,
);

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_poll_workflow_activation(
    worker: *mut Worker,
    user_data: *mut libc::c_void,
    callback: WorkerPollCallback,
) {
    let worker = unsafe { &*worker };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), std::ptr::null(), std::ptr::null());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let (success, fail) = catch_panic(async {
            match core_worker.poll_workflow_activation().await {
                Ok(act) => (
                    ByteArray::from_vec(act.encode_to_vec())
                        .into_raw()
                        .cast_const(),
                    std::ptr::null(),
                ),
                Err(PollError::ShutDown) => (std::ptr::null(), std::ptr::null()),
                Err(err) => (
                    std::ptr::null(),
                    worker
                        .runtime
                        .clone()
                        .alloc_utf8(&format!("Workflow polling failure: {err}"))
                        .into_raw()
                        .cast_const(),
                ),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            (
                std::ptr::null(),
                worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Workflow polling panicked: {panic}"))
                    .into_raw()
                    .cast_const(),
            )
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), success, fail);
        }
    });
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_poll_activity_task(
    worker: *mut Worker,
    user_data: *mut libc::c_void,
    callback: WorkerPollCallback,
) {
    let worker = unsafe { &*worker };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), std::ptr::null(), std::ptr::null());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let (success, fail) = catch_panic(async {
            match core_worker.poll_activity_task().await {
                Ok(act) => (
                    ByteArray::from_vec(act.encode_to_vec())
                        .into_raw()
                        .cast_const(),
                    std::ptr::null(),
                ),
                Err(PollError::ShutDown) => (std::ptr::null(), std::ptr::null()),
                Err(err) => (
                    std::ptr::null(),
                    worker
                        .runtime
                        .clone()
                        .alloc_utf8(&format!("Activity polling failure: {err}"))
                        .into_raw()
                        .cast_const(),
                ),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            (
                std::ptr::null(),
                worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Activity polling panicked: {panic}"))
                    .into_raw()
                    .cast_const(),
            )
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), success, fail);
        }
    });
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_poll_nexus_task(
    worker: *mut Worker,
    user_data: *mut libc::c_void,
    callback: WorkerPollCallback,
) {
    let worker = unsafe { &*worker };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), std::ptr::null(), std::ptr::null());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let (success, fail) = catch_panic(async {
            match core_worker.poll_nexus_task().await {
                Ok(task) => (
                    ByteArray::from_vec(task.encode_to_vec())
                        .into_raw()
                        .cast_const(),
                    std::ptr::null(),
                ),
                Err(PollError::ShutDown) => (std::ptr::null(), std::ptr::null()),
                Err(err) => (
                    std::ptr::null(),
                    worker
                        .runtime
                        .clone()
                        .alloc_utf8(&format!("Nexus polling failure: {err}"))
                        .into_raw()
                        .cast_const(),
                ),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            (
                std::ptr::null(),
                worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Nexus polling panicked: {panic}"))
                    .into_raw()
                    .cast_const(),
            )
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), success, fail);
        }
    });
}

/// Accepts a protobuf-encoded `coresdk.workflow_completion.WorkflowActivationCompletion`.
///
/// Child workflow versioning overrides are carried in
/// `coresdk.workflow_commands.StartChildWorkflowExecution.versioning_override`, so language SDKs
/// can configure child routing without a separate C ABI option. Requires Temporal Server 1.32.0
/// or later.
#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_complete_workflow_activation(
    worker: *mut Worker,
    completion: ByteArrayRef,
    user_data: *mut libc::c_void,
    callback: WorkerCallback,
) {
    let worker = unsafe { &*worker };
    let completion = match WorkflowActivationCompletion::decode(completion.to_slice()) {
        Ok(completion) => completion,
        Err(err) => {
            unsafe {
                callback(
                    user_data,
                    worker
                        .runtime
                        .clone()
                        .alloc_utf8(&format!("Workflow task decode failure: {err}"))
                        .into_raw(),
                );
            }
            return;
        }
    };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), worker.finalized_error());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let fail = catch_panic(async {
            match core_worker.complete_workflow_activation(completion).await {
                Ok(_) => std::ptr::null(),
                Err(err) => worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Workflow completion failure: {err}"))
                    .into_raw()
                    .cast_const(),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            worker
                .runtime
                .clone()
                .alloc_utf8(&format!("Workflow completion panicked: {panic}"))
                .into_raw()
                .cast_const()
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), fail);
        }
    });
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_complete_activity_task(
    worker: *mut Worker,
    completion: ByteArrayRef,
    user_data: *mut libc::c_void,
    callback: WorkerCallback,
) {
    let worker = unsafe { &*worker };
    let completion = match ActivityTaskCompletion::decode(completion.to_slice()) {
        Ok(completion) => completion,
        Err(err) => {
            unsafe {
                callback(
                    user_data,
                    worker
                        .runtime
                        .clone()
                        .alloc_utf8(&format!("Activity task decode failure: {err}"))
                        .into_raw(),
                );
            }
            return;
        }
    };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), worker.finalized_error());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let fail = catch_panic(async {
            match core_worker.complete_activity_task(completion).await {
                Ok(_) => std::ptr::null(),
                Err(err) => worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Activity completion failure: {err}"))
                    .into_raw()
                    .cast_const(),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            worker
                .runtime
                .clone()
                .alloc_utf8(&format!("Activity completion panicked: {panic}"))
                .into_raw()
                .cast_const()
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), fail);
        }
    });
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_complete_nexus_task(
    worker: *mut Worker,
    completion: ByteArrayRef,
    user_data: *mut libc::c_void,
    callback: WorkerCallback,
) {
    let worker = unsafe { &*worker };
    let completion = match NexusTaskCompletion::decode(completion.to_slice()) {
        Ok(completion) => completion,
        Err(err) => {
            unsafe {
                callback(
                    user_data,
                    worker
                        .runtime
                        .clone()
                        .alloc_utf8(&format!("Nexus task decode failure: {err}"))
                        .into_raw(),
                );
            }
            return;
        }
    };
    let user_data = UserDataHandle(user_data);
    let Some(core_worker) = worker.core_worker() else {
        unsafe {
            callback(user_data.into(), worker.finalized_error());
        }
        return;
    };
    worker.runtime.core.tokio_handle().spawn(async move {
        let fail = catch_panic(async {
            match core_worker.complete_nexus_task(completion).await {
                Ok(_) => std::ptr::null(),
                Err(err) => worker
                    .runtime
                    .clone()
                    .alloc_utf8(&format!("Nexus completion failure: {err}"))
                    .into_raw()
                    .cast_const(),
            }
        })
        .await
        .unwrap_or_else(|panic| {
            worker
                .runtime
                .clone()
                .alloc_utf8(&format!("Nexus completion panicked: {panic}"))
                .into_raw()
                .cast_const()
        });
        drop(core_worker);
        unsafe {
            callback(user_data.into(), fail);
        }
    });
}

/// Returns error if any. Must be freed if returned.
#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_record_activity_heartbeat(
    worker: *mut Worker,
    heartbeat: ByteArrayRef,
) -> *const ByteArray {
    let worker = unsafe { &*worker };
    enter_sync!(worker.runtime);
    match ActivityHeartbeat::decode(heartbeat.to_slice()) {
        Ok(heartbeat) => match worker.core_worker() {
            Some(core_worker) => {
                core_worker.record_activity_heartbeat(heartbeat);
                std::ptr::null()
            }
            None => worker.finalized_error(),
        },
        Err(err) => worker
            .runtime
            .clone()
            .alloc_utf8(&format!("Activity heartbeat decode failure: {err}"))
            .into_raw(),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_request_workflow_eviction(
    worker: *mut Worker,
    run_id: ByteArrayRef,
) {
    let worker = unsafe { &*worker };
    enter_sync!(worker.runtime);
    if let Some(core_worker) = worker.core_worker() {
        core_worker.request_workflow_eviction(run_id.to_str());
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_initiate_shutdown(worker: *mut Worker) {
    let worker = unsafe { &*worker };
    enter_sync!(worker.runtime);
    if let Some(core_worker) = worker.core_worker() {
        core_worker.initiate_shutdown();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_finalize_shutdown(
    worker: *mut Worker,
    user_data: *mut libc::c_void,
    callback: WorkerCallback,
) {
    let worker = unsafe { &*worker };
    let user_data = UserDataHandle(user_data);
    worker.runtime.core.tokio_handle().spawn(async move {
        // This should be the only reference remaining to the worker so try_unwrap will work.
        let core_worker = {
            let mut guard = worker.lock_core_worker();
            let Some(arc) = guard.take() else {
                drop(guard);
                unsafe {
                    callback(user_data.into(), worker.finalized_error());
                }
                return;
            };
            match Arc::try_unwrap(arc) {
                Ok(core_worker) => core_worker,
                Err(arc) => {
                    let refs = Arc::strong_count(&arc);
                    // Put it back so lang calls still in flight keep reaching a live worker.
                    *guard = Some(arc);
                    drop(guard);
                    unsafe {
                        callback(
                            user_data.into(),
                            worker
                                .runtime
                                .clone()
                                .alloc_utf8(&format!(
                                    "Cannot finalize, expected 1 reference, got {refs}"
                                ))
                                .into_raw(),
                        );
                    }
                    return;
                }
            }
        };
        let fail = catch_panic(async {
            core_worker.finalize_shutdown().await;
            std::ptr::null()
        })
        .await
        .unwrap_or_else(|panic| {
            worker
                .runtime
                .clone()
                .alloc_utf8(&format!("Worker finalization panicked: {panic}"))
                .into_raw()
                .cast_const()
        });
        unsafe {
            callback(user_data.into(), fail);
        }
    });
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_replayer_new(
    runtime: *mut Runtime,
    options: *const WorkerOptions,
) -> WorkerReplayerOrFail {
    let runtime = unsafe { &mut *runtime };
    enter_sync!(runtime);
    let options = unsafe { &*options };

    let (worker, worker_replay_pusher, fail) = match options.try_into() {
        Err(err) => (
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            runtime
                .alloc_utf8(&format!("Invalid options: {err}"))
                .into_raw()
                .cast_const(),
        ),
        Ok(config) => {
            let (tx, rx) = channel(1);
            match temporalio_sdk_core::init_replay_worker(ReplayWorkerInput::new(
                config,
                ReceiverStream::new(rx),
            )) {
                Err(err) => (
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    runtime
                        .alloc_utf8(&format!("Worker replay init failed: {err}"))
                        .into_raw()
                        .cast_const(),
                ),
                Ok(worker) => (
                    Box::into_raw(Box::new(Worker::new(worker, runtime.clone()))),
                    Box::into_raw(Box::new(WorkerReplayPusher { tx })),
                    std::ptr::null(),
                ),
            }
        }
    };
    WorkerReplayerOrFail {
        worker,
        worker_replay_pusher,
        fail,
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_replay_pusher_free(
    worker_replay_pusher: *mut WorkerReplayPusher,
) {
    unsafe {
        let _ = Box::from_raw(worker_replay_pusher);
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_worker_replay_push(
    worker: *mut Worker,
    worker_replay_pusher: *mut WorkerReplayPusher,
    workflow_id: ByteArrayRef,
    history: ByteArrayRef,
) -> WorkerReplayPushResult {
    let worker = unsafe { &mut *worker };
    let worker_replay_pusher = unsafe { &*worker_replay_pusher };
    let workflow_id = workflow_id.to_string();
    match History::decode(history.to_slice()) {
        Err(err) => {
            return WorkerReplayPushResult {
                fail: worker
                    .runtime
                    .alloc_utf8(&format!("Worker replay init failed: {err}"))
                    .into_raw()
                    .cast_const(),
            };
        }
        Ok(history) => worker.runtime.core.tokio_handle().spawn(async move {
            // Intentionally ignoring error here
            let _ = worker_replay_pusher
                .tx
                .send(HistoryForReplay::new(history, workflow_id))
                .await;
        }),
    };
    WorkerReplayPushResult {
        fail: std::ptr::null(),
    }
}

/// Completes asynchronous slot reservation started by a call to [`CustomSlotSupplierCallbacks::reserve`].
///
/// `completion_ctx` must be the same as the one passed to the matching [`reserve`](CustomSlotSupplierCallbacks::reserve)
/// call. `permit_id` is arbitrary, but must be unique among live reservations as it's later used
/// for [`mark_used`](CustomSlotSupplierCallbacks::mark_used) and [`release`](CustomSlotSupplierCallbacks::release)
/// callbacks.
///
/// This function returns true if the reservation was completed successfully, or false if the
/// reservation was cancelled before completion. If this function returns false, the implementation
/// should call [`temporal_core_complete_async_cancel_reserve`] with the same `completion_ctx`.
///
/// **Caution:** if this function returns true, `completion_ctx` gets freed. Afterwards, calling
/// either [`temporal_core_complete_async_reserve`] or [`temporal_core_complete_async_cancel_reserve`]
/// with the same `completion_ctx` will cause **memory corruption!**
#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_complete_async_reserve(
    completion_ctx: *const SlotReserveCompletionCtx,
    permit_id: usize,
) -> bool {
    if completion_ctx.is_null() {
        panic!("completion_ctx is null");
    }
    let permit_id =
        NonZero::new(permit_id).expect("permit_id cannot be 0 on successful reservation");
    let prev_state = unsafe {
        // Not turning completion_ctx into Arc yet as we only want to deallocate it on success
        (*completion_ctx).state.compare_exchange(
            SlotReserveOperationState::Pending,
            SlotReserveOperationState::Completed(permit_id),
        )
    };
    match prev_state {
        Ok(_) => {
            let completion_ctx = unsafe { Arc::from_raw(completion_ctx) };
            completion_ctx.notify.notify_one();
            true
        }
        Err(SlotReserveOperationState::Cancelled) => false,
        Err(SlotReserveOperationState::Completed(prev_permit_id)) => {
            panic!(
                "temporal_core_complete_async_reserve called twice for the same reservation - first permit ID {prev_permit_id}, second permit ID {permit_id}"
            )
        }
        Err(SlotReserveOperationState::Pending) => unreachable!(),
    }
}

/// Completes cancellation of asynchronous slot reservation.
///
/// Cancellation can only be initiated by Core. It's done by calling [`CustomSlotSupplierCallbacks::cancel_reserve`]
/// after an earlier call to [`CustomSlotSupplierCallbacks::reserve`].
///
/// `completion_ctx` must be the same as the one passed to the matching [`cancel_reserve`](CustomSlotSupplierCallbacks::cancel_reserve)
/// call.
///
/// This function returns true on successful cancellation, or false if cancellation was not
/// requested for the given `completion_ctx`. A false value indicates there's likely a logic bug in
/// the implementation where it doesn't correctly wait for [`cancel_reserve`](CustomSlotSupplierCallbacks::cancel_reserve)
/// callback to be called.
///
/// **Caution:** if this function returns true, `completion_ctx` gets freed. Afterwards, calling
/// either [`temporal_core_complete_async_reserve`] or [`temporal_core_complete_async_cancel_reserve`]
/// with the same `completion_ctx` will cause **memory corruption!**
#[unsafe(no_mangle)]
pub extern "C" fn temporal_core_complete_async_cancel_reserve(
    completion_ctx: *const SlotReserveCompletionCtx,
) -> bool {
    if completion_ctx.is_null() {
        panic!("completion_ctx is null");
    }
    let state = unsafe { (*completion_ctx).state.load() };
    match state {
        SlotReserveOperationState::Cancelled => {
            drop(unsafe { Arc::from_raw(completion_ctx) });
            true
        }
        SlotReserveOperationState::Pending => false,
        SlotReserveOperationState::Completed(permit_id) => {
            panic!(
                "temporal_core_complete_async_cancel_reserve called on completed reservation - permit ID {permit_id}"
            )
        }
    }
}

impl TryFrom<&WorkerOptions> for temporalio_sdk_core::WorkerConfig {
    type Error = anyhow::Error;

    fn try_from(opt: &WorkerOptions) -> anyhow::Result<Self> {
        let converted_tuner: temporalio_sdk_core::TunerHolder = (&opt.tuner).try_into()?;
        WorkerConfig::builder()
            .namespace(opt.namespace.to_str())
            .task_queue(opt.task_queue.to_str())
            .versioning_strategy({
                match &opt.versioning_strategy {
                    WorkerVersioningStrategy::None(n) => {
                        temporalio_sdk_core::WorkerVersioningStrategy::None {
                            build_id: n.build_id.to_string(),
                        }
                    }
                    WorkerVersioningStrategy::DeploymentBased(dopts) => {
                        let dvb = match dopts.default_versioning_behavior {
                            0 => None,
                            v => {
                                if let Ok(behavior) = ProtoVersioningBehavior::try_from(v) {
                                    Some(behavior.into())
                                } else {
                                    bail!("Invalid default versioning behavior {}", v)
                                }
                            }
                        };
                        temporalio_sdk_core::WorkerVersioningStrategy::WorkerDeploymentBased(
                            temporalio_common::worker::WorkerDeploymentOptions::new(
                                temporalio_common::worker::WorkerDeploymentVersion::builder()
                                    .deployment_name(dopts.version.deployment_name.to_string())
                                    .build_id(dopts.version.build_id.to_string())
                                    .build(),
                            )
                            .use_worker_versioning(dopts.use_worker_versioning)
                            .maybe_default_versioning_behavior(dvb)
                            .build(),
                        )
                    }
                    WorkerVersioningStrategy::LegacyBuildIdBased(l) => {
                        temporalio_sdk_core::WorkerVersioningStrategy::LegacyBuildIdBased {
                            build_id: l.build_id.to_string(),
                        }
                    }
                }
            })
            .maybe_client_identity_override(opt.identity_override.to_option_string())
            .max_cached_workflows(opt.max_cached_workflows as usize)
            .tuner(Arc::new(converted_tuner))
            .task_types(temporalio_common::worker::WorkerTaskTypes::from(
                &opt.task_types,
            ))
            .sticky_queue_schedule_to_start_timeout(Duration::from_millis(
                opt.sticky_queue_schedule_to_start_timeout_millis,
            ))
            .max_heartbeat_throttle_interval(Duration::from_millis(
                opt.max_heartbeat_throttle_interval_millis,
            ))
            .default_heartbeat_throttle_interval(Duration::from_millis(
                opt.default_heartbeat_throttle_interval_millis,
            ))
            .maybe_max_worker_activities_per_second(if opt.max_activities_per_second == 0.0 {
                None
            } else {
                Some(opt.max_activities_per_second)
            })
            .maybe_max_task_queue_activities_per_second(
                if opt.max_task_queue_activities_per_second == 0.0 {
                    None
                } else {
                    Some(opt.max_task_queue_activities_per_second)
                },
            )
            .max_eager_activity_reservations_per_workflow_task(
                opt.max_eager_activity_reservations_per_workflow_task as usize,
            )
            // Even though grace period is optional, if it is not set then the
            // auto-cancel-activity behavior or shutdown will not occur, so we
            // always set it even if 0.
            .graceful_shutdown_period(Duration::from_millis(opt.graceful_shutdown_period_millis))
            .maybe_workflow_task_poller_behavior(opt.workflow_task_poller_behavior.to_core()?)
            .nonsticky_to_sticky_poll_ratio(opt.nonsticky_to_sticky_poll_ratio)
            .maybe_activity_task_poller_behavior(opt.activity_task_poller_behavior.to_core()?)
            .maybe_nexus_task_poller_behavior(opt.nexus_task_poller_behavior.to_core()?)
            .workflow_failure_errors(if opt.nondeterminism_as_workflow_fail {
                HashSet::from([WorkflowErrorType::Nondeterminism])
            } else {
                HashSet::new()
            })
            .workflow_types_to_failure_errors(
                opt.nondeterminism_as_workflow_fail_for_types
                    .to_str_vec()
                    .into_iter()
                    .map(|s| {
                        (
                            s.to_owned(),
                            HashSet::from([WorkflowErrorType::Nondeterminism]),
                        )
                    })
                    .collect::<HashMap<String, HashSet<WorkflowErrorType>>>(),
            )
            .plugins(
                opt.plugins
                    .to_slice()
                    .iter()
                    .map(|plugin| {
                        temporalio_common::protos::temporal::api::worker::v1::PluginInfo {
                            name: plugin.name.to_string(),
                            version: plugin.version.to_option_string().unwrap_or_default(),
                        }
                    })
                    .collect::<HashSet<_>>(),
            )
            .storage_drivers(
                opt.storage_drivers
                    .to_str_vec()
                    .into_iter()
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .map(|r#type| {
                        temporalio_common::protos::temporal::api::worker::v1::StorageDriverInfo {
                            r#type: r#type.to_owned(),
                        }
                    })
                    .collect::<HashSet<_>>(),
            )
            .disable_payload_error_limit(opt.disable_payload_error_limit)
            .build()
            .map_err(|err| anyhow::anyhow!(err))
    }
}

impl TryFrom<&TunerHolder> for temporalio_sdk_core::TunerHolder {
    type Error = anyhow::Error;

    fn try_from(holder: &TunerHolder) -> anyhow::Result<Self> {
        // Verify all resource-based options are the same if any are set
        let maybe_wf_resource_opts =
            if let SlotSupplier::ResourceBased(ref ss) = holder.workflow_slot_supplier {
                Some(&ss.tuner_options)
            } else {
                None
            };
        let maybe_act_resource_opts =
            if let SlotSupplier::ResourceBased(ref ss) = holder.activity_slot_supplier {
                Some(&ss.tuner_options)
            } else {
                None
            };
        let maybe_local_act_resource_opts =
            if let SlotSupplier::ResourceBased(ref ss) = holder.local_activity_slot_supplier {
                Some(&ss.tuner_options)
            } else {
                None
            };
        let maybe_nexus_resource_opts =
            if let SlotSupplier::ResourceBased(ref ss) = holder.nexus_task_slot_supplier {
                Some(&ss.tuner_options)
            } else {
                None
            };
        let all_resource_opts = [
            maybe_wf_resource_opts,
            maybe_act_resource_opts,
            maybe_local_act_resource_opts,
            maybe_nexus_resource_opts,
        ];
        let mut set_resource_opts = all_resource_opts.iter().flatten();
        let first = set_resource_opts.next();
        let all_are_same = if let Some(first) = first {
            set_resource_opts.all(|elem| elem == first)
        } else {
            true
        };
        if !all_are_same {
            bail!("All resource-based slot suppliers must have the same ResourceBasedTunerOptions",);
        }

        temporalio_sdk_core::TunerHolderOptions::builder()
            .workflow_slot_options(holder.workflow_slot_supplier.try_into()?)
            .activity_slot_options(holder.activity_slot_supplier.try_into()?)
            .local_activity_slot_options(holder.local_activity_slot_supplier.try_into()?)
            .nexus_slot_options(holder.nexus_task_slot_supplier.try_into()?)
            .maybe_resource_based_config(first.map(|f| {
                temporalio_sdk_core::ResourceBasedTunerConfig::Options(
                    temporalio_sdk_core::ResourceBasedSlotsOptions::builder()
                        .target_mem_usage(f.target_memory_usage)
                        .target_cpu_usage(f.target_cpu_usage)
                        .build(),
                )
            }))
            .build()
            .map_err(|e| anyhow::anyhow!("Failed building tuner holder options: {}", e))?
            .build_tuner_holder()
            .context("Failed building tuner holder")
    }
}

impl<SK: SlotKind + Send + Sync + 'static> TryFrom<SlotSupplier>
    for temporalio_sdk_core::SlotSupplierOptions<SK>
{
    type Error = anyhow::Error;

    fn try_from(
        supplier: SlotSupplier,
    ) -> anyhow::Result<temporalio_sdk_core::SlotSupplierOptions<SK>> {
        Ok(match supplier {
            SlotSupplier::FixedSize(fs) => temporalio_sdk_core::SlotSupplierOptions::FixedSize {
                slots: fs.num_slots,
            },
            SlotSupplier::ResourceBased(ss) => {
                temporalio_sdk_core::SlotSupplierOptions::ResourceBased(
                    temporalio_sdk_core::ResourceSlotOptions::new(
                        ss.minimum_slots,
                        ss.maximum_slots,
                        Duration::from_millis(ss.ramp_throttle_ms),
                    ),
                )
            }
            SlotSupplier::Custom(cs) => {
                temporalio_sdk_core::SlotSupplierOptions::Custom(cs.into_ss())
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ByteArrayRef;

    fn fixed_slot_supplier(num_slots: usize) -> SlotSupplier {
        SlotSupplier::FixedSize(FixedSizeSlotSupplier { num_slots })
    }

    fn simple_poller_behavior(max: usize) -> PollerBehavior {
        let simple = Box::leak(Box::new(PollerBehaviorSimpleMaximum {
            simple_maximum: max,
        }));
        PollerBehavior {
            simple_maximum: simple as *const _,
            autoscaling: std::ptr::null(),
        }
    }

    #[test]
    fn ffi_poller_behavior_opt_maps_unset_to_none() {
        let unset = PollerBehavior {
            simple_maximum: std::ptr::null(),
            autoscaling: std::ptr::null(),
        };
        assert!(unset.to_core().unwrap().is_none());
    }

    #[test]
    fn ffi_poller_behavior_opt_maps_configured_behaviors() {
        assert_eq!(
            simple_poller_behavior(3).to_core().unwrap(),
            Some(temporalio_sdk_core::PollerBehavior::SimpleMaximum(3)),
        );
        let autoscaling = Box::leak(Box::new(PollerBehaviorAutoscaling {
            minimum: 2,
            maximum: 20,
            initial: 4,
        }));
        let pb = PollerBehavior {
            simple_maximum: std::ptr::null(),
            autoscaling: autoscaling as *const _,
        };
        assert_eq!(
            pb.to_core().unwrap(),
            Some(temporalio_sdk_core::PollerBehavior::Autoscaling {
                minimum: 2,
                maximum: 20,
                initial: 4,
            }),
        );
    }

    #[test]
    fn ffi_poller_behavior_opt_rejects_both_set() {
        let simple = Box::leak(Box::new(PollerBehaviorSimpleMaximum { simple_maximum: 1 }));
        let autoscaling = Box::leak(Box::new(PollerBehaviorAutoscaling {
            minimum: 1,
            maximum: 2,
            initial: 1,
        }));
        let pb = PollerBehavior {
            simple_maximum: simple as *const _,
            autoscaling: autoscaling as *const _,
        };
        assert!(pb.to_core().is_err());
    }

    fn base_worker_options(
        namespace: &str,
        task_queue: &str,
        versioning_strategy: WorkerVersioningStrategy,
    ) -> WorkerOptions {
        WorkerOptions {
            namespace: namespace.into(),
            task_queue: task_queue.into(),
            versioning_strategy,
            identity_override: ByteArrayRef::empty(),
            max_cached_workflows: 10,
            tuner: TunerHolder {
                workflow_slot_supplier: fixed_slot_supplier(10),
                activity_slot_supplier: fixed_slot_supplier(10),
                local_activity_slot_supplier: fixed_slot_supplier(10),
                nexus_task_slot_supplier: fixed_slot_supplier(10),
            },
            task_types: WorkerTaskTypes {
                enable_workflows: true,
                enable_local_activities: true,
                enable_remote_activities: true,
                enable_nexus: false,
            },
            sticky_queue_schedule_to_start_timeout_millis: 0,
            max_heartbeat_throttle_interval_millis: 60_000,
            default_heartbeat_throttle_interval_millis: 1_000,
            max_activities_per_second: 0.0,
            max_task_queue_activities_per_second: 0.0,
            graceful_shutdown_period_millis: 0,
            workflow_task_poller_behavior: simple_poller_behavior(2),
            nonsticky_to_sticky_poll_ratio: 0.2,
            activity_task_poller_behavior: simple_poller_behavior(2),
            nexus_task_poller_behavior: simple_poller_behavior(2),
            nondeterminism_as_workflow_fail: false,
            nondeterminism_as_workflow_fail_for_types: crate::ByteArrayRefArray::empty(),
            plugins: PluginInfoArray::empty(),
            storage_drivers: crate::ByteArrayRefArray::empty(),
            disable_payload_error_limit: false,
            max_eager_activity_reservations_per_workflow_task: 3,
        }
    }

    #[test]
    fn deployment_based_versioning_off_with_unspecified_behavior_converts_to_none() {
        // Regression test: when use_worker_versioning=false, the C bridge sends
        // default_versioning_behavior=0 (Unspecified). This must map to None, not
        // Some(Unspecified).
        let opts = base_worker_options(
            "default",
            "test-queue",
            WorkerVersioningStrategy::DeploymentBased(WorkerDeploymentOptions {
                version: WorkerDeploymentVersion {
                    deployment_name: "my-deployment".into(),
                    build_id: "1.0".into(),
                },
                use_worker_versioning: false,
                default_versioning_behavior: 0,
            }),
        );
        let config = temporalio_sdk_core::WorkerConfig::try_from(&opts).expect(
            "default_versioning_behavior=0 with use_worker_versioning=false should be accepted",
        );
        assert_eq!(
            config.versioning_strategy.default_versioning_behavior(),
            None,
            "default_versioning_behavior should be None after converting from i32 value 0"
        );
    }

    struct CallbackWaiter {
        runtime: *mut Runtime,
        tx: std::sync::mpsc::Sender<CallbackOutcome>,
    }

    #[derive(Debug)]
    struct CallbackOutcome {
        success: bool,
        fail: Option<String>,
    }

    fn take_byte_array_string(runtime: *mut Runtime, bytes: *const ByteArray) -> Option<String> {
        if bytes.is_null() {
            return None;
        }
        let s = unsafe {
            String::from_utf8_lossy(std::slice::from_raw_parts((*bytes).data, (*bytes).size))
                .into_owned()
        };
        crate::runtime::temporal_core_byte_array_free(runtime, bytes);
        Some(s)
    }

    unsafe extern "C" fn worker_callback(user_data: *mut libc::c_void, fail: *const ByteArray) {
        let waiter = unsafe { Box::from_raw(user_data as *mut CallbackWaiter) };
        let fail = take_byte_array_string(waiter.runtime, fail);
        let _ = waiter.tx.send(CallbackOutcome {
            success: false,
            fail,
        });
    }

    unsafe extern "C" fn poll_callback(
        user_data: *mut libc::c_void,
        success: *const ByteArray,
        fail: *const ByteArray,
    ) {
        let waiter = unsafe { Box::from_raw(user_data as *mut CallbackWaiter) };
        let success = take_byte_array_string(waiter.runtime, success).is_some();
        let fail = take_byte_array_string(waiter.runtime, fail);
        let _ = waiter.tx.send(CallbackOutcome { success, fail });
    }

    fn call_and_wait(
        runtime: *mut Runtime,
        call: impl FnOnce(*mut libc::c_void),
    ) -> CallbackOutcome {
        let (tx, rx) = std::sync::mpsc::channel();
        call(Box::into_raw(Box::new(CallbackWaiter { runtime, tx })) as *mut libc::c_void);
        rx.recv_timeout(Duration::from_secs(30))
            .expect("callback was not invoked")
    }

    fn finalize(runtime: *mut Runtime, worker: *mut Worker) -> Option<String> {
        call_and_wait(runtime, |ud| {
            temporal_core_worker_finalize_shutdown(worker, ud, worker_callback)
        })
        .fail
    }

    fn poll_activity(runtime: *mut Runtime, worker: *mut Worker) -> CallbackOutcome {
        call_and_wait(runtime, |ud| {
            temporal_core_worker_poll_activity_task(worker, ud, poll_callback)
        })
    }

    fn poll_workflow(runtime: *mut Runtime, worker: *mut Worker) -> CallbackOutcome {
        call_and_wait(runtime, |ud| {
            temporal_core_worker_poll_workflow_activation(worker, ud, poll_callback)
        })
    }

    // Lang can legitimately call into a worker after finalizing it (e.g. a local activity that
    // Core stopped tracking on eviction completes late). These calls are non-unwinding extern fns,
    // so any panic there aborts the host process instead of surfacing as an error.
    #[test]
    fn worker_calls_after_finalize_fail_instead_of_aborting() {
        // Frees through the FFI on drop so a failed assertion doesn't leak the runtime (and its
        // tokio threads) for the rest of the test binary. Declaration order makes the worker drop
        // before the runtime it was created from.
        struct FreeOnDrop<T>(*mut T, extern "C" fn(*mut T));
        impl<T> Drop for FreeOnDrop<T> {
            fn drop(&mut self) {
                if !self.0.is_null() {
                    (self.1)(self.0);
                }
            }
        }

        let crate::runtime::RuntimeOrFail { runtime, fail } =
            crate::runtime::temporal_core_runtime_new(&crate::runtime::RuntimeOptions {
                telemetry: std::ptr::null(),
                worker_heartbeat_interval_millis: 0,
                runtime_info: crate::runtime::RuntimeInfoArray {
                    data: std::ptr::null(),
                    size: 0,
                },
                disable_environment_info: false,
            });
        let _runtime_guard = FreeOnDrop(runtime, crate::runtime::temporal_core_runtime_free);
        assert_eq!(take_byte_array_string(runtime, fail), None);

        let mut opts = base_worker_options(
            "default",
            "finalize-test-queue",
            WorkerVersioningStrategy::None(WorkerVersioningNone {
                build_id: "test".into(),
            }),
        );
        opts.task_types.enable_remote_activities = false;
        opts.task_types.enable_local_activities = false;
        let WorkerReplayerOrFail {
            worker,
            worker_replay_pusher,
            fail,
        } = temporal_core_worker_replayer_new(runtime, &opts);
        let _worker_guard = FreeOnDrop(worker, temporal_core_worker_free);
        let pusher_guard = FreeOnDrop(
            worker_replay_pusher,
            temporal_core_worker_replay_pusher_free,
        );
        assert_eq!(take_byte_array_string(runtime, fail), None);

        // Closing the history stream lets the replayer's workflow poll reach shutdown, which
        // finalize requires before it can complete.
        drop(pusher_guard);
        temporal_core_worker_initiate_shutdown(worker);
        let shutdown_poll = poll_workflow(runtime, worker);
        assert!(!shutdown_poll.success && shutdown_poll.fail.is_none());

        // A reference still held elsewhere must fail finalize without leaving the worker gone.
        let extra_ref = unsafe { &*worker }.core_worker().expect("worker present");
        let fail = finalize(runtime, worker).expect("finalize should fail with an extra ref");
        assert!(fail.contains("expected 1 reference"), "{fail}");
        assert!(unsafe { &*worker }.core_worker().is_some());
        drop(extra_ref);

        assert_eq!(finalize(runtime, worker), None);
        assert!(unsafe { &*worker }.core_worker().is_none());

        let completion = ActivityTaskCompletion {
            task_token: b"late-task-token".to_vec(),
            result: None,
        }
        .encode_to_vec();
        let outcome = call_and_wait(runtime, |ud| {
            temporal_core_worker_complete_activity_task(
                worker,
                (&completion).into(),
                ud,
                worker_callback,
            )
        });
        assert!(
            outcome
                .fail
                .as_deref()
                .unwrap_or_default()
                .contains("already been finalized"),
            "{outcome:?}"
        );

        let heartbeat = ActivityHeartbeat {
            task_token: b"late-task-token".to_vec(),
            details: vec![],
        }
        .encode_to_vec();
        let fail = take_byte_array_string(
            runtime,
            temporal_core_worker_record_activity_heartbeat(worker, (&heartbeat).into()),
        );
        assert!(
            fail.as_deref()
                .unwrap_or_default()
                .contains("already been finalized"),
            "{fail:?}"
        );

        for outcome in [
            poll_activity(runtime, worker),
            poll_workflow(runtime, worker),
        ] {
            assert!(!outcome.success && outcome.fail.is_none(), "{outcome:?}");
        }

        temporal_core_worker_request_workflow_eviction(worker, "some-run".into());
        temporal_core_worker_initiate_shutdown(worker);

        let fail = finalize(runtime, worker).expect("second finalize should fail");
        assert!(fail.contains("already been finalized"), "{fail}");
    }
}
